//! No S3 route waits on a silent client past one bound (#1191).
//!
//! A client that sends a request head and part of the body it declared, then sends nothing and
//! keeps its connection open, is answered `400 RequestTimeout` once it has sent nothing for 30 s,
//! whichever operation it asked for and however that route reads its body, and the request changes
//! nothing. UploadPart has had that bound since #1194 (`s3_multipart_parts.rs`, (E)); before
//! #1191 every other route waited for as long as the client stayed connected.
//!
//! * [`a_client_that_goes_quiet_is_timed_out_on_every_route_and_changes_nothing`]: the ten
//!   operations that read a body beside UploadPart, PutObject in each payload form, and an
//!   `aws-chunked` PutObject whose framing is whole but shorter than its `Content-Length`. Then
//!   each of those requests is sent whole and succeeds, so nothing but the silence refused it.
//! * [`a_put_that_goes_quiet_after_a_stored_chunk_replaces_nothing`]: the same, of a PutObject
//!   that has already leased a storage chunk when its client falls silent.
//! * [`a_slow_client_that_keeps_sending_is_never_cut_off`]: the bound is on silence, not on the
//!   time a body takes.
//! * [`a_torn_body_keeps_the_answer_of_its_route`]: a connection that ends early is not a quiet
//!   client, and keeps the answer each route gave it before the bound.
//!
//! Every request goes over a loopback socket to the real router, SigV4 verifier, decoder, gateway
//! and write path, over redb in memory and chunks on a temp dir. The test keeps its own handle on
//! that metadata store, so "changes nothing" is judged on every record in it. The 30 s is real
//! time, since a paused clock fires timers early beside real sockets; all the quiet clients wait
//! it out together. Only API the base has is used, so against the base the first two tests fail by
//! assertion, the first naming every route that never answered.

#![forbid(unsafe_code)]

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::join_all;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign_with_payload_hash_and_headers, signing_key_for, Credentials,
    StreamingContext,
};
use wyrd_gateway_s3::streaming::sign_chunk;
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The bucket the object and multipart verbs work in, an empty one to delete, and one that does
/// not exist until it is created.
const BUCKET: &str = "/wyrd-bucket";
const EMPTY: &str = "/wyrd-empty";
const FRESH: &str = "/wyrd-fresh";

/// How long the front door waits on a client that sends nothing.
const IDLE: Duration = Duration::from_secs(30);
/// The latest a quiet client may be let go, measured as [`IDLE`] is, from its last byte: the bound,
/// and slack for a busy machine. An answer past it kept some longer bound than the one stated.
const LATEST: Duration = Duration::from_secs(45);
/// How long a client here waits, once it has gone quiet, for its answer and for the server to
/// close. A route with no bound does neither, and fails its leg at this cap instead of hanging the
/// test. It is past [`LATEST`], so that a bound that is only too long is reported as one.
const PATIENCE: Duration = Duration::from_secs(60);
/// The gap between the two pieces a quiet client sends. A bound on the whole body, started at its
/// first byte, would answer this much too early.
const PAUSE: Duration = Duration::from_secs(5);
/// The gaps between the pieces of a slow body: each well short of [`IDLE`], together past it.
const SLOW_GAP: Duration = Duration::from_secs(12);
const SLOW_PIECES: usize = 4;
/// How long anything that waits on no pause of ours may take: a connect, one write, the answer to
/// a request sent whole.
const PROMPT: Duration = Duration::from_secs(30);

/// `step`, which fails the test instead of hanging it if it is not done within [`PROMPT`].
async fn prompt<T>(what: &str, step: impl Future<Output = T>) -> T {
    tokio::time::timeout(PROMPT, step)
        .await
        .unwrap_or_else(|_| panic!("{what}: not done within {PROMPT:?}"))
}

// ---- the served gateway -----------------------------------------------------------------------

/// The gateway's metadata store, which the test reads too: every call goes to the one redb store.
#[derive(Clone)]
struct Shared(Arc<RedbMetadataStore>);

#[async_trait]
impl MetadataStore for Shared {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.0.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.0.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.0.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.0.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.commit(batch).await
    }
}

/// A gateway serving on loopback, and the test's handle on its metadata store.
struct Served {
    addr: SocketAddr,
    store: Shared,
    /// The serving task, cancelled when this is dropped. The chunk store's directory is its own,
    /// so it is removed only once the task no longer serves.
    server: JoinHandle<()>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway on loopback with the production chunk size (1 MiB), the multipart reaper declared
/// (without it the multipart verbs answer `503` before their body is read), and [`BUCKET`] and
/// [`EMPTY`] created over S3.
async fn start() -> Served {
    let dir = tempfile::tempdir().expect("temp dir");
    let store = Shared(Arc::new(RedbMetadataStore::in_memory().expect("redb")));
    let gateway = Arc::new(Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let mut config = S3Config::new(vec![credentials()]);
    config.multipart_reaper_deployed = true;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _dir = dir;
        S3Gateway::new(gateway, config)
            .serve(listener)
            .await
            .expect("serve");
    });
    // Before anything else is awaited, so that a set-up that fails cancels the task too.
    let served = Served {
        addr,
        store,
        server,
    };
    for bucket in [BUCKET, EMPTY] {
        served.done("PUT", bucket, "", b"").await;
    }
    served
}

impl Served {
    /// Every record in the metadata store.
    async fn records(&self) -> Vec<(Vec<u8>, Bytes)> {
        self.store.scan(b"").await.expect("read every record")
    }

    /// Send a signed `method` on `path` with `body`, which must answer `200`.
    async fn done(&self, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
        let request = Request::new(self.addr, method, path, query, Form::Signed, &[], body);
        let reply = send_whole(self.addr, &request).await;
        assert_eq!(reply.status, 200, "{method} {path}?{query}: {}", reply.text);
        reply
    }

    /// GET `path`, whatever it answers.
    async fn get(&self, path: &str) -> Reply {
        let request = Request::new(self.addr, "GET", path, "", Form::Signed, &[], b"");
        send_whole(self.addr, &request).await
    }

    /// CreateMultipartUpload of `path`: its upload id.
    async fn create_upload(&self, path: &str) -> String {
        let reply = self.done("POST", path, "uploads", b"").await;
        reply.element("UploadId").expect("an upload id")
    }
}

// ---- requests ---------------------------------------------------------------------------------

/// How a request's body is sent and signed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    /// Under its own digest.
    Signed,
    /// `UNSIGNED-PAYLOAD`.
    Unsigned,
    /// Signed `aws-chunked`: one chunk holding all of it, then the terminating chunk.
    AwsChunked,
}

/// A signed request, valid when sent whole.
struct Request {
    method: String,
    /// The request target: the path, and the query if there is one.
    target: String,
    headers: Vec<(String, String)>,
    /// The body as it goes on the wire, `aws-chunked` framing included.
    body: Vec<u8>,
}

impl Request {
    fn new(
        addr: SocketAddr,
        method: &str,
        path: &str,
        query: &str,
        form: Form,
        extra: &[(&str, &str)],
        content: &[u8],
    ) -> Self {
        // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
        // checks a signature's freshness against; no lifecycle under test reads it (#619).
        #[allow(clippy::disallowed_methods)]
        let amz_date = format_amz_date(SystemTime::now());
        let decoded_len = content.len().to_string();
        let mut signed_extra = extra.to_vec();
        let payload = match form {
            Form::Signed => sha256_hex(content),
            Form::Unsigned => "UNSIGNED-PAYLOAD".to_string(),
            Form::AwsChunked => {
                signed_extra.push(("content-encoding", "aws-chunked"));
                signed_extra.push(("x-amz-decoded-content-length", &decoded_len));
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD".to_string()
            }
        };
        let signed = sign_with_payload_hash_and_headers(
            method,
            path,
            query,
            &addr.to_string(),
            &amz_date,
            &payload,
            &signed_extra,
            &credentials(),
            REGION,
            "s3",
        );
        let body = if form == Form::AwsChunked {
            framed(&signed.authorization, &amz_date, content)
        } else {
            content.to_vec()
        };
        let mut headers = vec![
            ("host".to_string(), addr.to_string()),
            ("authorization".to_string(), signed.authorization),
            ("x-amz-date".to_string(), signed.amz_date),
            ("x-amz-content-sha256".to_string(), signed.content_sha256),
        ];
        for (name, value) in signed_extra {
            headers.push((name.to_string(), value.to_string()));
        }
        Self {
            method: method.to_string(),
            target: if query.is_empty() {
                path.to_string()
            } else {
                format!("{path}?{query}")
            },
            headers,
            body,
        }
    }

    /// The request head, declaring a body of `declared` bytes. With `close`, it asks the server to
    /// close the connection once it has answered; without, that is left to the server.
    fn head(&self, declared: usize, close: bool) -> Vec<u8> {
        let mut head = format!("{} {} HTTP/1.1\r\n", self.method, self.target);
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if close {
            head.push_str("connection: close\r\n");
        }
        head.push_str(&format!("content-length: {declared}\r\n\r\n"));
        head.into_bytes()
    }
}

/// `content` framed as signed `aws-chunked`: one chunk of all of it (none if it is empty), then
/// the terminating chunk, each signature chained off the request's.
fn framed(authorization: &str, amz_date: &str, content: &[u8]) -> Vec<u8> {
    let (_, seed) = authorization
        .rsplit_once("Signature=")
        .expect("the Authorization header ends in its signature");
    let date = &amz_date[..8];
    let ctx = StreamingContext {
        seed_signature: seed.to_string(),
        signing_key: signing_key_for(SECRET_KEY, date, REGION, "s3"),
        date_time: amz_date.to_string(),
        scope: format!("{date}/{REGION}/s3/aws4_request"),
        signed: true,
        trailer: None,
        decoded_content_length: Some(content.len() as u64),
    };
    let mut framed = Vec::new();
    let mut previous = ctx.seed_signature.clone();
    let chunks = [content, b""];
    for data in &chunks[usize::from(content.is_empty())..] {
        previous = sign_chunk(&ctx, &previous, data);
        framed.extend_from_slice(
            format!("{:x};chunk-signature={previous}\r\n", data.len()).as_bytes(),
        );
        framed.extend_from_slice(data);
        framed.extend_from_slice(b"\r\n");
    }
    framed
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `len` bytes that differ from one `seed` to the next.
fn object(seed: usize, len: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 7 + seed) % 251) as u8).collect()
}

// ---- answers ----------------------------------------------------------------------------------

/// An answer: its status, its head as text, and its body.
struct Reply {
    status: u16,
    head: String,
    text: String,
    body: Vec<u8>,
}

impl Reply {
    /// The whole response in `raw`.
    fn parse(raw: &[u8]) -> Self {
        let split = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .unwrap_or_else(|| panic!("no whole head in {:?}", String::from_utf8_lossy(raw)));
        let head = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut reply = Self {
            status: head
                .split(' ')
                .nth(1)
                .and_then(|code| code.parse().ok())
                .unwrap_or_else(|| panic!("no status in {head:?}")),
            head,
            text: String::new(),
            body: Vec::new(),
        };
        // The framing must prove the body whole: its declared length, or a chunked body's last
        // chunk.
        let rest = &raw[split + 4..];
        reply.body = match reply.header("content-length") {
            Some(length) => {
                assert_eq!(length, rest.len().to_string(), "{}", reply.head);
                rest.to_vec()
            }
            None if reply.header("transfer-encoding") == Some("chunked") => dechunked(rest),
            None => {
                assert!(rest.is_empty() && reply.status == 204, "{}", reply.head);
                Vec::new()
            }
        };
        reply.text = String::from_utf8_lossy(&reply.body).into_owned();
        reply
    }

    /// The text of the body's first `<name>` element, if any.
    fn element(&self, name: &str) -> Option<String> {
        let (_, rest) = self.text.split_once(&format!("<{name}>"))?;
        let (value, _) = rest.split_once(&format!("</{name}>"))?;
        Some(value.to_string())
    }

    /// The value of the header `name`, if it is sent.
    fn header(&self, name: &str) -> Option<&str> {
        self.head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    }

    /// The status and the S3 error code.
    fn answer(&self) -> (u16, Option<String>) {
        (self.status, self.element("Code"))
    }
}

/// A client's connection to the gateway. Each step on it that waits on the server is bounded, so
/// a server that stops accepting, reading or answering fails the test instead of hanging it.
struct Client(TcpStream);

impl Client {
    /// Connect, and send `head`.
    async fn open(addr: SocketAddr, head: &[u8]) -> Self {
        let stream = prompt("connect", TcpStream::connect(addr)).await;
        let mut client = Self(stream.expect("connect"));
        client.send(head).await.expect("send the head");
        client
    }

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        prompt("send", self.0.write_all(bytes)).await
    }

    /// Close the sending half, as a client that breaks off does.
    async fn close_sending(&mut self) -> io::Result<()> {
        prompt("close the sending half", self.0.shutdown()).await
    }

    /// The answer, once the server has closed the connection: `None` if it has not within
    /// `patience`, whether it answered or not.
    async fn answer(mut self, patience: Duration) -> Option<Reply> {
        let mut raw = Vec::new();
        // A server that answers before it has read the whole body may reset the connection rather
        // than close it: what arrived before the reset is the answer.
        let _ = tokio::time::timeout(patience, self.0.read_to_end(&mut raw))
            .await
            .ok()?;
        Some(Reply::parse(&raw))
    }
}

/// The content of the chunked response body `raw`, which must end with its last chunk.
fn dechunked(mut raw: &[u8]) -> Vec<u8> {
    let mut content = Vec::new();
    loop {
        let line = raw
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("a chunk size line");
        let size = std::str::from_utf8(&raw[..line]).expect("a chunk size in ASCII");
        let size = usize::from_str_radix(size, 16).expect("a chunk size in hex");
        raw = &raw[line + 2..];
        assert_eq!(&raw[size..size + 2], b"\r\n", "a chunk ends in CRLF");
        content.extend_from_slice(&raw[..size]);
        raw = &raw[size + 2..];
        if size == 0 {
            assert!(raw.is_empty(), "nothing after the last chunk");
            return content;
        }
    }
}

/// Send `request` whole and read its answer.
async fn send_whole(addr: SocketAddr, request: &Request) -> Reply {
    send_paced(addr, request, 1, Duration::ZERO).await
}

/// Send `request` whole, its body in `pieces` even pieces `gap` apart, and read its answer.
async fn send_paced(addr: SocketAddr, request: &Request, pieces: usize, gap: Duration) -> Reply {
    let mut client = Client::open(addr, &request.head(request.body.len(), true)).await;
    let piece = request.body.len().div_ceil(pieces).max(1);
    for (at, piece) in request.body.chunks(piece).enumerate() {
        if at > 0 {
            tokio::time::sleep(gap).await;
        }
        // A server that answered early may have closed: what it sent is the answer.
        if client.send(piece).await.is_err() {
            break;
        }
    }
    client.answer(PROMPT).await.unwrap_or_else(|| {
        panic!(
            "{} {}: not answered and closed within {PROMPT:?}",
            request.method, request.target
        )
    })
}

// ---- one request per route --------------------------------------------------------------------

/// A request on one of the routes, and how its client falls silent partway.
struct Leg {
    /// The operation, and the payload form where it has more than one leg.
    what: &'static str,
    request: Request,
    /// How many body bytes the head declares, and how many the client sends.
    declared: usize,
    sent: usize,
    /// The status of the request sent whole.
    whole: u16,
    /// The answer when the connection ends where the client falls silent.
    torn: (u16, &'static str),
}

impl Leg {
    /// `request`, declared at its own length, of which the client sends half.
    fn half(what: &'static str, request: Request, whole: u16, torn: (u16, &'static str)) -> Self {
        let declared = request.body.len();
        assert!(declared >= 2, "{what}: a body to send half of");
        Self {
            what,
            request,
            declared,
            sent: declared / 2,
            whole,
            torn,
        }
    }

    /// Connect, and send the head and the bytes this client sends, in two pieces `gap` apart. The
    /// connection stays open, and nothing asks the server to close it; the instant is the one just
    /// before the last byte was sent.
    async fn send_part(&self, addr: SocketAddr, gap: Duration) -> (Client, Instant) {
        let mut client = Client::open(addr, &self.request.head(self.declared, false)).await;
        let (first, last) = self.request.body[..self.sent].split_at(self.sent / 2);
        client.send(first).await.expect("send the first piece");
        tokio::time::sleep(gap).await;
        let quiet_from = Instant::now();
        client.send(last).await.expect("send the last piece");
        (client, quiet_from)
    }

    /// What is wrong with how the server let go of this quiet client: nothing, if it answered
    /// `400 RequestTimeout` and closed the connection once the client, silent since `quiet_from`,
    /// had sent nothing for [`IDLE`], and by [`LATEST`].
    async fn fault(&self, client: Client, quiet_from: Instant) -> Option<String> {
        let what = self.what;
        let Some(reply) = client.answer(PATIENCE).await else {
            return Some(format!(
                "{what}: not answered and closed within {PATIENCE:?} of its last byte"
            ));
        };
        let waited = quiet_from.elapsed();
        if reply.answer() != (400, Some("RequestTimeout".to_string())) {
            return Some(format!("{what}: {} {}", reply.status, reply.text));
        }
        let in_time = (IDLE..=LATEST).contains(&waited);
        (!in_time).then(|| {
            format!(
                "{what}: answered {waited:?} after its last byte, not from {IDLE:?} to {LATEST:?}"
            )
        })
    }
}

/// One request on each route that reads a body beside UploadPart, with what each needs already in
/// `served`. Each succeeds when it is sent whole, in this order.
async fn one_per_route(served: &Served) -> Vec<Leg> {
    let addr = served.addr;
    let at = |key: &str| format!("{BUCKET}/{key}");
    for key in ["held", "held-too", "doomed", "source"] {
        served.done("PUT", &at(key), "", &object(1, 300)).await;
    }
    let aborted = served.create_upload(&at("aborted")).await;
    let completed = served.create_upload(&at("completed")).await;
    let part = served
        .done(
            "PUT",
            &at("completed"),
            &format!("partNumber=1&uploadId={completed}"),
            &object(2, 300),
        )
        .await;
    let etag = part.header("etag").expect("the part's ETag").to_string();

    let new = |method: &str, path: &str, query: &str, form, extra: &[(&str, &str)], body: &[u8]| {
        Request::new(addr, method, path, query, form, extra, body)
    };
    let signed = |method: &str, path: &str, query: &str, body: &[u8]| {
        new(method, path, query, Form::Signed, &[], body)
    };
    // The verbs that take no body, sent one all the same: it must arrive whole and as signed.
    let unused = object(3, 100);
    let torn = (400, "IncompleteBody");
    // A single-shot PutObject that breaks off is answered as a fault of the gateway's own. Whether
    // it should be is not this bound's question (#1218).
    let torn_put = (500, "InternalError");

    let short = new(
        "PUT",
        &at("held-too"),
        "",
        Form::AwsChunked,
        &[],
        &object(4, 1000),
    );
    let mut legs =
        vec![
        Leg::half(
            "PutObject, signed",
            signed("PUT", &at("held"), "", &object(5, 1000)),
            200,
            torn_put,
        ),
        Leg::half(
            "PutObject, aws-chunked",
            new("PUT", &at("new-framed"), "", Form::AwsChunked, &[], &object(6, 1000)),
            200,
            torn,
        ),
        Leg::half(
            "PutObject, unsigned",
            new("PUT", &at("new-unsigned"), "", Form::Unsigned, &[], &object(7, 1000)),
            200,
            torn_put,
        ),
        // Every byte of its framing is sent, the terminating chunk among them, and ten more are
        // declared.
        Leg {
            what: "PutObject, aws-chunked, framing shorter than its Content-Length",
            declared: short.body.len() + 10,
            sent: short.body.len(),
            request: short,
            whole: 200,
            torn,
        },
        Leg::half(
            "DeleteObjects",
            signed(
                "POST",
                BUCKET,
                "delete",
                b"<Delete><Object><Key>doomed</Key></Object></Delete>",
            ),
            200,
            (400, "MalformedXML"),
        ),
        // A copy's body must be empty, and an `aws-chunked` client still frames that nothing.
        Leg::half(
            "CopyObject",
            new(
                "PUT",
                &at("copied"),
                "",
                Form::AwsChunked,
                &[("x-amz-copy-source", &at("source"))],
                b"",
            ),
            200,
            torn,
        ),
        Leg::half(
            "CreateBucket",
            signed(
                "PUT",
                FRESH,
                "",
                b"<CreateBucketConfiguration><LocationConstraint>us-east-1</LocationConstraint>\
                  </CreateBucketConfiguration>",
            ),
            200,
            torn,
        ),
        Leg::half("DeleteBucket", signed("DELETE", EMPTY, "", &unused), 204, torn),
        Leg::half(
            "CreateMultipartUpload",
            signed("POST", &at("created"), "uploads", &unused),
            200,
            torn,
        ),
        Leg::half(
            "AbortMultipartUpload",
            signed(
                "DELETE",
                &at("aborted"),
                &format!("uploadId={aborted}"),
                &unused,
            ),
            204,
            torn,
        ),
        Leg::half(
            "ListParts",
            signed(
                "GET",
                &at("completed"),
                &format!("uploadId={completed}"),
                &unused,
            ),
            200,
            torn,
        ),
        Leg::half(
            "ListMultipartUploads",
            signed("GET", BUCKET, "uploads", &unused),
            200,
            torn,
        ),
    ];
    legs.push(Leg::half(
        "CompleteMultipartUpload",
        signed(
            "POST",
            &at("completed"),
            &format!("uploadId={completed}"),
            format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag>\
                 </Part></CompleteMultipartUpload>"
            )
            .as_bytes(),
        ),
        200,
        torn,
    ));
    legs
}

// ---- the tests --------------------------------------------------------------------------------

/// Every route that reads a body answers a client that has gone quiet `400 RequestTimeout`, 30 s
/// after the last byte it sent, neither before that nor long after, with its connection still
/// open, and no record in the store changes. The same requests then succeed when they are sent
/// whole.
#[tokio::test]
async fn a_client_that_goes_quiet_is_timed_out_on_every_route_and_changes_nothing() {
    let served = start().await;
    let legs = one_per_route(&served).await;
    let before = served.records().await;

    let faults = join_all(legs.iter().map(|leg| async {
        let (client, quiet_from) = leg.send_part(served.addr, PAUSE).await;
        leg.fault(client, quiet_from).await
    }))
    .await;
    let wrong: Vec<String> = faults.into_iter().flatten().collect();
    assert!(
        wrong.is_empty(),
        "each quiet client is answered 400 RequestTimeout once it has sent nothing for {IDLE:?}:\
         \n{}",
        wrong.join("\n")
    );
    assert!(
        served.records().await == before,
        "no quiet request may change a record of the store"
    );

    for leg in &legs {
        let reply = send_whole(served.addr, &leg.request).await;
        assert_eq!(
            reply.status, leg.whole,
            "{}, sent whole: {}",
            leg.what, reply.text
        );
    }
    assert!(
        served.records().await != before,
        "sent whole, the same requests do change the store"
    );
}

/// A PutObject over an object that exists, whose client falls silent once the first of its three
/// 1 MiB storage chunks is leased, is refused as any quiet client is, and the object stays as it
/// was. The leased chunk is garbage for the custodian, as every PutObject that fails partway
/// leaves, so here the store may keep records the request wrote.
#[tokio::test]
async fn a_put_that_goes_quiet_after_a_stored_chunk_replaces_nothing() {
    let served = start().await;
    let path = format!("{BUCKET}/large");
    let old = object(10, 300);
    served.done("PUT", &path, "", &old).await;
    let new = object(11, 3 * 1024 * 1024);
    let leg = Leg::half(
        "PutObject, past its first storage chunk",
        Request::new(served.addr, "PUT", &path, "", Form::Signed, &[], &new),
        200,
        (500, "InternalError"),
    );
    let leases = || async {
        served
            .store
            .scan(b"pending:")
            .await
            .expect("read the leases")
    };
    let before = leases().await;

    let (client, quiet_from) = leg.send_part(served.addr, Duration::ZERO).await;
    prompt("lease a storage chunk of the half sent", async {
        while leases().await == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(leg.fault(client, quiet_from).await, None);
    let stored = served.get(&path).await;
    assert_eq!(stored.status, 200, "GET {path}: {}", stored.text);
    assert!(stored.body == old, "GET {path}: the object it had");

    let reply = send_whole(served.addr, &leg.request).await;
    assert_eq!(reply.status, leg.whole, "sent whole: {}", reply.text);
    assert!(served.get(&path).await.body == new, "GET {path}: replaced");
}

/// A client that keeps sending, with 12 s between pieces and 36 s in all, is served: PutObject
/// single-shot, PutObject as one `aws-chunked` chunk that is de-framed only once its last byte is
/// there, and DeleteObjects, whose body is buffered. Both objects are far smaller than one 1 MiB
/// storage chunk, so their first lease is taken only once the body has ended.
#[tokio::test]
async fn a_slow_client_that_keeps_sending_is_never_cut_off() {
    let served = start().await;
    let addr = served.addr;
    let (plain, chunked, doomed) = (
        format!("{BUCKET}/plain"),
        format!("{BUCKET}/chunked"),
        format!("{BUCKET}/doomed"),
    );
    served.done("PUT", &doomed, "", &object(8, 300)).await;
    let body = object(9, 20_000);
    let delete: &[u8] = b"<Delete><Object><Key>doomed</Key></Object></Delete>";
    let requests = [
        Request::new(addr, "PUT", &plain, "", Form::Signed, &[], &body),
        Request::new(addr, "PUT", &chunked, "", Form::AwsChunked, &[], &body),
        Request::new(addr, "POST", BUCKET, "delete", Form::Signed, &[], delete),
    ];

    let started = Instant::now();
    let replies = join_all(
        requests
            .iter()
            .map(|request| send_paced(addr, request, SLOW_PIECES, SLOW_GAP)),
    )
    .await;
    assert!(started.elapsed() > IDLE, "{:?}", started.elapsed());
    for (request, reply) in requests.iter().zip(&replies) {
        assert_eq!(
            reply.status, 200,
            "a slow {} {}: {}",
            request.method, request.target, reply.text
        );
    }
    for path in [&plain, &chunked] {
        let stored = served.get(path).await;
        assert_eq!(stored.status, 200, "GET {path}: {}", stored.text);
        assert!(stored.body == body, "GET {path}: the bytes that were sent");
    }
    assert_eq!(
        served.get(&doomed).await.answer(),
        (404, Some("NoSuchKey".to_string())),
        "the slow DeleteObjects deleted its key"
    );
}

/// A connection the client closes for sending partway through its body is a torn body, not a quiet
/// client: it is answered at once, as each route answered it before the bound, and changes
/// nothing.
#[tokio::test]
async fn a_torn_body_keeps_the_answer_of_its_route() {
    let served = start().await;
    let legs = one_per_route(&served).await;
    let before = served.records().await;
    for leg in &legs {
        let (mut client, _) = leg.send_part(served.addr, Duration::ZERO).await;
        client
            .close_sending()
            .await
            .expect("close the sending half");
        let reply = client.answer(PROMPT).await.unwrap_or_else(|| {
            panic!(
                "{}, torn: not answered and closed within {PROMPT:?}",
                leg.what
            )
        });
        let (status, code) = leg.torn;
        assert_eq!(
            reply.answer(),
            (status, Some(code.to_string())),
            "{}, torn: {}",
            leg.what,
            reply.text
        );
    }
    assert!(
        served.records().await == before,
        "no torn request may change a record of the store"
    );
}
