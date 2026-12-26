//! CreateBucket (`PUT /{bucket}`) and HeadBucket (`HEAD /{bucket}`) on the S3 wire surface
//! (#1221, ADR-0046 decisions 1, 2, 4 and 6), served in-process through
//! `wyrd_server::cli::serve_s3` over a real `Gateway` on a redb store in memory, with signed raw
//! HTTP requests and a handle on the store the test reads records through.
//!
//! The legs, each on a fresh store:
//!
//! * (A) a create writes a `bucket:photos` record that decodes to the name and a creation time;
//! * (B) a second create answers `409 BucketAlreadyOwnedByYou` and leaves the record's bytes as
//!   they were (the record is immutable);
//! * (C) two creates whose commits are held until both have read the record absent: exactly one
//!   `200`, one `409`, one record, and it is the winner's bytes — the race only the create's
//!   `require_absent` decides; and a create whose commit the store cannot settle
//!   (`CommitUnknownResult`), or whose read fails, is `500 InternalError` — never `200` or
//!   `409` — and a head on a failing read is `500` too;
//! * (D) a name S3's rules forbid, a reserved prefix or suffix (`-an`) included, is
//!   `400 InvalidBucketName` and writes nothing;
//! * (E) a `LocationConstraint` naming the configured region creates, another region is
//!   `400 IllegalLocationConstraintException`, and a body that is not the XML `400 MalformedXML`;
//!   naming no region (an empty body, no constraint) asks for `us-east-1`, so a gateway in
//!   another region refuses it; a body or configuration text of whitespace that is Unicode's but
//!   not XML's is `MalformedXML`, never read as no configuration;
//!   the legacy `EU` names `eu-west-1`; the configuration is read from the de-framed bytes under
//!   `UNSIGNED-PAYLOAD` and `aws-chunked` too; and a body that did not arrive whole and as signed
//!   (or past the cap) creates nothing;
//! * (F) an option this gateway does not implement — Object Lock, a query key naming another
//!   bucket operation, `<Tags>` — is `501 NotImplemented` and writes nothing;
//! * (G) HeadBucket is `200` with `x-amz-bucket-region` on an existing bucket and `404` on an
//!   absent one, each declaring `content-length: 0`;
//! * (H) a bucket created over S3, with no seeded record, lists as an empty `200`.
//!
//! Every response is parsed strictly: its framing must prove the body whole (a `content-length`
//! equal to the bytes received, or a chunked body ending exactly at its final CRLF), so a torn
//! answer cannot pass for the expected one.
//!
//! The test imports only symbols the base already has, and decodes the record as JSON itself,
//! so on the base (where both verbs answer `400 InvalidRequest`) every leg fails by assertion.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_s3::crypto::{hex, hmac_sha256, sha256};
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign, sign_with_payload_hash_and_headers, signing_key_for, Credentials,
    SignedHeaders,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_traits::{
    CommitOutcome, CommitUnknownResult, MetadataStore, Result, ScanPage, WriteBatch,
};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
/// The region the gateway is configured with.
const REGION: &str = "us-east-1";
/// A region the gateway is not configured with.
const OTHER_REGION: &str = "eu-west-1";
/// The most bytes a CreateBucket body may carry on the wire.
const CREATE_BODY_CAP: usize = 4096;
/// The `x-amz-content-sha256` of an `aws-chunked` body with no trailer.
const STREAMING: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
/// SHA-256 of the empty string, the fixed `Hash("")` line of every chunk string-to-sign.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// How long (C)'s held commits wait for both creates to read the record before they are let go
/// anyway — and the leg then fails on the overlap it could not force.
const OVERLAP_WAIT: Duration = Duration::from_secs(10);

// ---- the store the test keeps a handle on ---------------------------------------------------

/// How the store fails a bucket-record call, for the leg that checks a create or head the store
/// cannot settle claims nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Fault {
    /// None: every call is forwarded and answered as redb answers it.
    #[default]
    None,
    /// A bucket-record commit is not applied and answers `CommitUnknownResult`.
    UnknownNotApplied,
    /// A bucket-record commit is applied, then answers `CommitUnknownResult`: the client of a
    /// real backend whose commit landed after its RPC timed out.
    UnknownApplied,
    /// A read of a `bucket:` key fails.
    ReadFails,
}

/// What (C)'s hold has seen, and the fault the store is set to.
#[derive(Default)]
struct Hold {
    /// How bucket-record calls fail, if they do.
    fault: Fault,
    /// Hold commits that put a `bucket:` record until `absent_reads` reaches this.
    release_at: Option<usize>,
    /// Reads of a `bucket:` key that found nothing, since the store was made.
    absent_reads: usize,
    /// Whether every held commit was released by the reads, not by the timeout.
    overlap_forced: bool,
    /// Each `bucket:` commit, as the record value it puts and the outcome the store gave it.
    bucket_commits: Vec<(Bytes, Option<CommitOutcome>)>,
}

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads directly. For (C) it holds every commit that writes a bucket
/// record until the configured number of creates have read that record absent, then lets them
/// all go together. It answers nothing itself, except the [`Fault`] it is set to.
#[derive(Clone)]
struct Held {
    inner: Arc<RedbMetadataStore>,
    hold: Arc<Mutex<Hold>>,
    /// The count of absent bucket reads, for held commits to wait on. Published under the
    /// `hold` lock, so the value only ever grows.
    reads: watch::Sender<usize>,
}

fn lock(hold: &Mutex<Hold>) -> MutexGuard<'_, Hold> {
    hold.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn is_bucket_key(key: &[u8]) -> bool {
    key.starts_with(b"bucket:")
}

impl Held {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            hold: Arc::new(Mutex::new(Hold::default())),
            reads: watch::channel(0).0,
        }
    }

    /// Hold each bucket-record commit until `creates` more reads have found the record absent,
    /// counted from now.
    fn hold_until_absent_reads(&self, creates: usize) {
        let mut hold = lock(&self.hold);
        hold.release_at = Some(hold.absent_reads + creates);
        hold.overlap_forced = true;
    }

    /// Fail bucket-record calls as `fault` says, from now on.
    fn fail(&self, fault: Fault) {
        lock(&self.hold).fault = fault;
    }

    /// Every `bucket:` record in the store, read straight from redb.
    async fn bucket_records(&self) -> Vec<(Vec<u8>, Bytes)> {
        self.inner
            .scan(b"bucket:")
            .await
            .expect("scan bucket records")
    }

    /// The `bucket:{name}` record's bytes, read straight from redb.
    async fn record(&self, name: &str) -> Option<Bytes> {
        self.inner
            .get(format!("bucket:{name}").as_bytes())
            .await
            .expect("read the bucket record")
    }
}

#[async_trait]
impl MetadataStore for Held {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if is_bucket_key(key) && lock(&self.hold).fault == Fault::ReadFails {
            return Err(std::io::Error::other("the test store fails bucket reads").into());
        }
        let found = self.inner.get(key).await?;
        if is_bucket_key(key) && found.is_none() {
            let mut hold = lock(&self.hold);
            hold.absent_reads += 1;
            // Published while the count is locked, so two reads publish in the order they
            // counted: a later count is never overwritten by an earlier one.
            self.reads.send_replace(hold.absent_reads);
        }
        Ok(found)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let Some(value) = batch
            .puts
            .iter()
            .find(|(key, _)| is_bucket_key(key))
            .map(|(_, value)| value.clone())
        else {
            return self.inner.commit(batch).await;
        };
        let release_at = lock(&self.hold).release_at;
        if let Some(wanted) = release_at {
            let mut reads = self.reads.subscribe();
            let released =
                tokio::time::timeout(OVERLAP_WAIT, reads.wait_for(|seen| *seen >= wanted)).await;
            if !matches!(released, Ok(Ok(_))) {
                lock(&self.hold).overlap_forced = false;
            }
        }
        let index = {
            let mut hold = lock(&self.hold);
            hold.bucket_commits.push((value, None));
            hold.bucket_commits.len() - 1
        };
        let fault = lock(&self.hold).fault;
        if fault == Fault::UnknownNotApplied {
            return Err(unknown_result().into());
        }
        let outcome = self.inner.commit(batch).await?;
        lock(&self.hold).bucket_commits[index].1 = Some(outcome);
        if fault == Fault::UnknownApplied {
            return Err(unknown_result().into());
        }
        Ok(outcome)
    }
}

/// The error a backend returns for a commit it cannot say landed or not.
fn unknown_result() -> CommitUnknownResult {
    CommitUnknownResult {
        backend: "test",
        code: None,
        detail: "the test store does not say whether the commit landed".to_string(),
        may_still_commit: false,
    }
}

// ---- the served gateway -----------------------------------------------------------------------

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway serving on loopback over a fresh store, and the test's handle on that store.
struct Served {
    addr: SocketAddr,
    /// The region the gateway is configured with, which every request is signed for.
    region: &'static str,
    store: Held,
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway.
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Serve a fresh gateway configured for `region` through `serve_s3` over `store`, and wait until
/// it answers.
async fn start_in(store: Held, region: &'static str) -> Served {
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway = Arc::new(Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        serve_s3(
            gateway,
            vec![credentials()],
            region.to_string(),
            listener,
            None,
        )
        .await
        .expect("serve_s3");
    });
    let served = Served {
        addr,
        region,
        store,
        server,
        _dir: dir,
    };
    // `serve_s3` recovers the store before it serves: once an object GET is answered, the
    // start-up is done. The object path answers the same on the base and after the fix.
    let probe = served.send("GET", "/probe/no-such-key", "", b"", &[]).await;
    assert_eq!(probe.status, 404, "the start-up probe: {}", probe.text());
    served
}

async fn start() -> Served {
    start_in(Held::new(), REGION).await
}

/// A `CreateBucketConfiguration` constraining the bucket to `region`.
fn config(region: &str) -> String {
    format!(
        "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>"
    )
}

impl Served {
    async fn put_bucket(&self, name: &str) -> Reply {
        self.put_bucket_with(name, b"", &[]).await
    }

    async fn put_bucket_with(&self, name: &str, body: &[u8], extra: &[(&str, &str)]) -> Reply {
        self.send("PUT", &format!("/{name}"), "", body, extra).await
    }

    async fn head_bucket(&self, name: &str) -> Reply {
        self.send("HEAD", &format!("/{name}"), "", b"", &[]).await
    }

    /// Sign `body` for this gateway's region.
    fn sign(&self, method: &str, path: &str, query: &str, body: &[u8]) -> SignedHeaders {
        sign(
            method,
            path,
            query,
            &self.addr.to_string(),
            &amz_date(),
            body,
            &credentials(),
            self.region,
            "s3",
        )
    }

    /// Sign the seed of a request whose `x-amz-content-sha256` is `payload_hash`, signing the
    /// headers `signed` beside it, for this gateway's region.
    fn sign_seed(
        &self,
        method: &str,
        path: &str,
        query: &str,
        payload_hash: &str,
        signed: &[(&str, &str)],
        date: &str,
    ) -> SignedHeaders {
        sign_with_payload_hash_and_headers(
            method,
            path,
            query,
            &self.addr.to_string(),
            date,
            payload_hash,
            signed,
            &credentials(),
            self.region,
            "s3",
        )
    }

    /// Send one SigV4-signed `method` on `path` with `query`, `body` and the unsigned headers
    /// `extra`, and read and strictly parse the whole response.
    async fn send(
        &self,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
        extra: &[(&str, &str)],
    ) -> Reply {
        let signed = self.sign(method, path, query, body);
        let length = body.len().to_string();
        let mut headers = vec![("content-length", length.as_str())];
        headers.extend_from_slice(extra);
        let head = head(self.addr, method, path, query, &signed, &headers);
        let raw = exchange(self.addr, &head, body, false).await;
        parsed(&raw, method, path, query)
    }

    /// `PUT /{name}` carrying `content` under `mode`, and its strictly parsed answer.
    async fn put_bucket_as(&self, name: &str, content: &[u8], mode: Mode) -> Reply {
        let path = format!("/{name}");
        let (head, framed) = self.framed_put(&path, content, mode);
        let raw = exchange(self.addr, &head, &framed, false).await;
        parsed(&raw, "PUT", &path, "")
    }

    /// The head and the wire bytes of a `PUT` on `path` carrying `content` under `mode`.
    fn framed_put(&self, path: &str, content: &[u8], mode: Mode) -> (String, Vec<u8>) {
        match mode {
            Mode::Unsigned => {
                let signed = self.sign_seed("PUT", path, "", "UNSIGNED-PAYLOAD", &[], &amz_date());
                let length = content.len().to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &signed,
                    &[("content-length", &length)],
                );
                (head, content.to_vec())
            }
            Mode::AwsChunked { chunk_key_secret } => {
                let date = amz_date();
                let decoded = content.len().to_string();
                let signed_headers = [("x-amz-decoded-content-length", decoded.as_str())];
                let seed = self.sign_seed("PUT", path, "", STREAMING, &signed_headers, &date);
                let seed_signature = seed
                    .authorization
                    .rsplit("Signature=")
                    .next()
                    .expect("authorization carries a Signature=")
                    .to_string();
                let signer = ChunkSigner {
                    signing_key: signing_key_for(chunk_key_secret, &date[..8], self.region, "s3"),
                    date_time: date.clone(),
                    scope: format!("{}/{}/s3/aws4_request", &date[..8], self.region),
                };
                let framed = signer.frame(&seed_signature, content, 64);
                let length = framed.len().to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &seed,
                    &[
                        signed_headers[0],
                        ("content-encoding", "aws-chunked"),
                        ("content-length", &length),
                    ],
                );
                (head, framed)
            }
        }
    }

    /// No `bucket:` record exists at all.
    async fn assert_no_record(&self, context: &str) {
        let records = self.store.bucket_records().await;
        assert!(
            records.is_empty(),
            "{context}: a refused create wrote {:?}",
            records
                .iter()
                .map(|(key, _)| String::from_utf8_lossy(key).into_owned())
                .collect::<Vec<_>>()
        );
    }
}

/// How a CreateBucket body travels, beyond the signed digest [`Served::send`] uses.
#[derive(Debug, Clone, Copy)]
enum Mode {
    /// `x-amz-content-sha256: UNSIGNED-PAYLOAD`, the bytes as they are.
    Unsigned,
    /// `aws-chunked` framing under `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, its chunks signed with a
    /// key derived from `chunk_key_secret` (the real secret, or a wrong one).
    AwsChunked { chunk_key_secret: &'static str },
}

/// `aws-chunked` with every chunk signed correctly.
const AWS_CHUNKED: Mode = Mode::AwsChunked {
    chunk_key_secret: SECRET_KEY,
};

/// The material a client's chunk signer holds (as `s3_aws_chunked_body_end.rs`'s).
struct ChunkSigner {
    signing_key: [u8; 32],
    date_time: String,
    scope: String,
}

impl ChunkSigner {
    /// The SigV4 chunk signature for `data` chained from `previous` (AWS "Transferring Payload
    /// in Multiple Chunks"), written from the public `crypto` primitives.
    fn sign(&self, previous: &str, data: &[u8]) -> String {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            self.date_time,
            self.scope,
            previous,
            EMPTY_SHA256,
            hex(&sha256(data))
        );
        hex(&hmac_sha256(&self.signing_key, string_to_sign.as_bytes()))
    }

    /// Frame `content` in `chunk`-byte signed chunks, then the terminating zero-length chunk
    /// `0;chunk-signature=…\r\n\r\n`.
    fn frame(&self, seed: &str, content: &[u8], chunk: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut prev = seed.to_string();
        for data in content.chunks(chunk) {
            prev = self.sign(&prev, data);
            out.extend_from_slice(
                format!("{:x};chunk-signature={prev}\r\n", data.len()).as_bytes(),
            );
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        }
        prev = self.sign(&prev, b"");
        out.extend_from_slice(format!("0;chunk-signature={prev}\r\n\r\n").as_bytes());
        out
    }
}

// ---- the wire -----------------------------------------------------------------------------------

/// One HTTP response: its status, its headers, and its de-framed body.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The text of the body's first `<name>` element, if any.
    fn element(&self, name: &str) -> Option<String> {
        let text = self.text();
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = text.find(&open)? + open.len();
        let end = start + text[start..].find(&close)?;
        Some(text[start..end].to_string())
    }

    /// Fail unless this is exactly `status` with S3 error code `code` (`None`: no error code).
    fn expect(&self, status: u16, code: Option<&str>, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, code),
            "{context}: {}",
            self.text()
        );
    }
}

fn amz_date() -> String {
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now)
}

fn wall_millis() -> u64 {
    // wall-clock exempt (test crate): (A) checks the record's creation time falls within the
    // request, on the wall clock the gateway stamps it from.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    now.duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_millis() as u64
}

/// The head of a request signed as `signed`, with the headers `headers` beside the signed ones,
/// ending in its blank line.
fn head(
    addr: SocketAddr,
    method: &str,
    path: &str,
    query: &str,
    signed: &SignedHeaders,
    headers: &[(&str, &str)],
) -> String {
    let target = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let mut head = format!(
        "{method} {target} HTTP/1.1\r\nhost: {addr}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
         x-amz-content-sha256: {}\r\nconnection: close\r\n",
        signed.authorization, signed.amz_date, signed.content_sha256,
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    head
}

/// Write `head` and `body` to a fresh connection, shut its write half if `shut` says so, and read
/// every byte the server sends before it closes. Bounded: a server that never closes fails the
/// test instead of hanging it.
async fn exchange(addr: SocketAddr, head: &str, body: &[u8], shut: bool) -> Vec<u8> {
    let talk = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(head.as_bytes()).await.expect("write head");
        stream.write_all(body).await.expect("write body");
        if shut {
            stream.shutdown().await.expect("shut the write half");
        }
        let mut raw = Vec::new();
        // A server that refuses a torn body may reset the connection rather than close it: what
        // arrived before the reset is the answer.
        let _ = stream.read_to_end(&mut raw).await;
        raw
    };
    tokio::time::timeout(HTTP_TIMEOUT, talk)
        .await
        .unwrap_or_else(|_| panic!("no end of the response within {HTTP_TIMEOUT:?}: {head}"))
}

/// `raw` parsed as the answer to `method` on `path`, or the test fails naming the request.
fn parsed(raw: &[u8], method: &str, path: &str, query: &str) -> Reply {
    parse_response(raw, method == "HEAD").unwrap_or_else(|e| {
        panic!(
            "{method} {path}?{query}: {e}\nraw response: {}",
            String::from_utf8_lossy(raw)
        )
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A HEAD,
/// `204` or `304` has no body at all. The rules of `s3_multipart_sessions.rs`'s parser; a test
/// crate has no shared module to put it in.
fn parse_response(raw: &[u8], head_only: bool) -> std::result::Result<Reply, String> {
    let head_end = find(raw, b"\r\n\r\n").ok_or("no end of the header section")?;
    let head = std::str::from_utf8(&raw[..head_end]).map_err(|e| format!("head: {e}"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("empty response")?;
    let mut parts = status_line.splitn(3, ' ');
    if !matches!(parts.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
        return Err(format!("status line `{status_line}`: bad version"));
    }
    let status = parts
        .next()
        .filter(|code| code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("status line `{status_line}`: bad status code"))?;
    let mut headers = Vec::new();
    let mut content_length = None;
    let mut chunked = false;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| format!("header line `{line}` has no colon"))?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some()
                || value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(format!("bad or repeated content-length `{value}`"));
            }
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|e| format!("content-length `{value}`: {e}"))?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(format!(
                    "unsupported or repeated transfer-encoding `{value}`"
                ));
            }
            chunked = true;
        }
        headers.push((name.to_string(), value.to_string()));
    }
    let rest = &raw[head_end + 4..];
    let bodyless = head_only || status == 204 || status == 304;
    let body = if bodyless {
        if !rest.is_empty() {
            return Err(format!("{} bytes after a bodyless response", rest.len()));
        }
        Vec::new()
    } else {
        match (chunked, content_length) {
            (true, Some(_)) => return Err("both chunked and content-length".to_string()),
            (true, None) => decode_chunked(rest)?,
            (false, Some(declared)) => {
                if rest.len() != declared {
                    return Err(format!(
                        "content-length declared {declared} bytes, received {}",
                        rest.len()
                    ));
                }
                rest.to_vec()
            }
            (false, None) => {
                return Err("neither content-length nor chunked: body length unprovable".into())
            }
        }
    };
    Ok(Reply {
        status,
        headers,
        body,
    })
}

/// Decode a chunked body that must end exactly at the final CRLF.
fn decode_chunked(mut rest: &[u8]) -> std::result::Result<Vec<u8>, String> {
    let mut body = Vec::new();
    loop {
        let line_end = find(rest, b"\r\n").ok_or("chunk-size line without CRLF (truncated)")?;
        let line =
            std::str::from_utf8(&rest[..line_end]).map_err(|e| format!("chunk size: {e}"))?;
        let size_hex = line.split(';').next().unwrap_or_default();
        if size_hex.is_empty() || !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("bad chunk-size line `{line}`"));
        }
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|e| format!("chunk-size line `{line}`: {e}"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        let framed = size
            .checked_add(2)
            .filter(|&framed| rest.len() >= framed)
            .ok_or_else(|| format!("chunk of {size} bytes truncated"))?;
        if &rest[size..framed] != b"\r\n" {
            return Err("chunk data not followed by CRLF".to_string());
        }
        body.extend_from_slice(&rest[..size]);
        rest = &rest[framed..];
    }
    loop {
        let line_end =
            find(rest, b"\r\n").ok_or("chunked body lacks its final CRLF (truncated)")?;
        if line_end == 0 {
            rest = &rest[2..];
            break;
        }
        rest = &rest[line_end + 2..];
    }
    if !rest.is_empty() {
        return Err(format!("{} bytes after the chunked body", rest.len()));
    }
    Ok(body)
}

/// The `bucket:{name}` record's JSON, which must hold exactly a `name` and a `created_millis`:
/// the name, and the creation time.
fn decode_record(bytes: &[u8]) -> (String, u64) {
    let value: serde_json::Value = serde_json::from_slice(bytes).unwrap_or_else(|e| {
        panic!(
            "the bucket record is not JSON ({e}): {}",
            String::from_utf8_lossy(bytes)
        )
    });
    let object = value
        .as_object()
        .expect("the bucket record is a JSON object");
    let mut fields: Vec<&str> = object.keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(fields, ["created_millis", "name"], "the record's fields");
    let name = object["name"].as_str().expect("`name` is a string");
    let created = object["created_millis"]
        .as_u64()
        .expect("`created_millis` is an unsigned integer");
    (name.to_string(), created)
}

// ---- the legs -------------------------------------------------------------------------------

/// (A) A create on a fresh store answers `200` and writes the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_create_writes_the_bucket_record() {
    let served = start().await;
    let before = wall_millis();
    let reply = served.put_bucket("photos").await;
    let after = wall_millis();
    reply.expect(200, None, "PUT /photos on a fresh store");
    assert!(
        reply.body.is_empty(),
        "a create answers no body: {}",
        reply.text()
    );
    let record = served
        .store
        .record("photos")
        .await
        .expect("PUT /photos wrote no bucket:photos record");
    let (name, created) = decode_record(&record);
    assert_eq!(name, "photos");
    assert!(
        (before..=after).contains(&created),
        "created_millis {created} is not within the request ({before}..={after})"
    );
    // Exactly the one record.
    assert_eq!(served.store.bucket_records().await.len(), 1);
}

/// (B) A second create answers `409 BucketAlreadyOwnedByYou` and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_create_again_is_already_owned_and_leaves_the_record() {
    let served = start().await;
    served
        .put_bucket("photos")
        .await
        .expect(200, None, "the first PUT /photos");
    let first = served.store.record("photos").await.expect("the record");
    // A later create would stamp a later time: make sure it could.
    tokio::time::sleep(Duration::from_millis(5)).await;
    served.put_bucket("photos").await.expect(
        409,
        Some("BucketAlreadyOwnedByYou"),
        "the second PUT /photos",
    );
    let second = served.store.record("photos").await.expect("the record");
    assert_eq!(
        first, second,
        "the record's bytes changed under a second create"
    );
}

/// (C) Two concurrent creates, each held at its commit until both have read the record absent:
/// exactly one wins, and the record is the winner's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_concurrent_creates_with_the_overlap_forced_admit_exactly_one() {
    let store = Held::new();
    let served = start_in(store.clone(), REGION).await;
    store.hold_until_absent_reads(2);
    let (one, two) = tokio::join!(served.put_bucket("photos"), served.put_bucket("photos"));
    let overlap_forced = lock(&store.hold).overlap_forced;
    assert!(
        overlap_forced,
        "the two creates did not both read the record absent before committing"
    );
    let mut answers = [
        (one.status, one.element("Code")),
        (two.status, two.element("Code")),
    ];
    answers.sort();
    assert_eq!(
        answers,
        [
            (200, None),
            (409, Some("BucketAlreadyOwnedByYou".to_string()))
        ],
        "the two concurrent creates: {} | {}",
        one.text(),
        two.text()
    );
    let records = store.bucket_records().await;
    assert_eq!(records.len(), 1, "one record");
    let commits = lock(&store.hold).bucket_commits.clone();
    let winners: Vec<&Bytes> = commits
        .iter()
        .filter(|(_, outcome)| *outcome == Some(CommitOutcome::Committed))
        .map(|(value, _)| value)
        .collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly one committed create: {commits:?}"
    );
    assert_eq!(
        &records[0].1, winners[0],
        "the record is the winner's bytes"
    );
}

/// (C) A create whose commit the store cannot settle (`CommitUnknownResult`) answers
/// `500 InternalError`, whether the record landed or not: never `200` (it may not have landed)
/// and never `409 BucketAlreadyOwnedByYou` (no other create won). HeadBucket then answers what
/// the record says. A store whose bucket read fails answers `500 InternalError` to a create,
/// which then commits nothing, and to a head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_create_or_head_the_store_cannot_settle_is_an_internal_error() {
    // The commit is not applied.
    let served = start().await;
    served.store.fail(Fault::UnknownNotApplied);
    served.put_bucket("photos").await.expect(
        500,
        Some("InternalError"),
        "PUT /photos, commit unknown, not applied",
    );
    served.store.fail(Fault::None);
    served
        .assert_no_record("a commit that was not applied")
        .await;
    let head = served.head_bucket("photos").await;
    assert_eq!(
        (head.status, head.header("content-length")),
        (404, Some("0")),
        "HEAD /photos after a commit that was not applied"
    );

    // The commit is applied, and the store still cannot say so.
    let served = start().await;
    served.store.fail(Fault::UnknownApplied);
    served.put_bucket("photos").await.expect(
        500,
        Some("InternalError"),
        "PUT /photos, commit unknown, applied",
    );
    served.store.fail(Fault::None);
    let record = served
        .store
        .record("photos")
        .await
        .expect("the applied commit wrote the record");
    assert_eq!(decode_record(&record).0, "photos");
    let head = served.head_bucket("photos").await;
    assert_eq!(
        (head.status, head.header("content-length")),
        (200, Some("0")),
        "HEAD /photos after a commit that was applied"
    );
    served.put_bucket("photos").await.expect(
        409,
        Some("BucketAlreadyOwnedByYou"),
        "PUT /photos once the applied record is readable",
    );

    // The bucket read fails.
    let served = start().await;
    served.store.fail(Fault::ReadFails);
    served.put_bucket("photos").await.expect(
        500,
        Some("InternalError"),
        "PUT /photos, bucket read fails",
    );
    // A HEAD answer carries no body, so no S3 code to check: the status is the answer.
    let head = served.head_bucket("photos").await;
    assert_eq!(head.status, 500, "HEAD /photos, bucket read fails");
    served.store.fail(Fault::None);
    served.assert_no_record("a create whose read failed").await;
}

/// (D) Every name S3's rules forbid is `400 InvalidBucketName`, and nothing is written —
/// including a name ending in a suffix S3 reserves for buckets that are not general-purpose
/// ones (`-an`: an account-regional namespace). A name that only ends in a reserved suffix's
/// letters is allowed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_names_s3_forbids_are_invalid_bucket_names() {
    let served = start().await;
    let too_long = "a".repeat(64);
    for name in [
        "ab",
        too_long.as_str(),
        "Photos",
        "my_photos",
        "192.168.5.4",
        "-photos",
        "photos-",
        ".photos",
        "photos.",
        "pho..tos",
        "xn--photos",
        "sthree-photos",
        "amzn-s3-demo-photos",
        "photos-s3alias",
        "photos--ol-s3",
        "photos.mrap",
        "photos--x-s3",
        "photos--table-s3",
        "photos-an",
    ] {
        served.put_bucket(name).await.expect(
            400,
            Some("InvalidBucketName"),
            &format!("PUT /{name}"),
        );
    }
    served.assert_no_record("a refused name").await;
    served.put_bucket("photos-and").await.expect(
        200,
        None,
        "PUT /photos-and, which no reserved suffix ends",
    );
    assert!(
        served.store.record("photos-and").await.is_some(),
        "PUT /photos-and wrote no record"
    );
}

/// (E) The `CreateBucketConfiguration` body: the configured region creates, another region is
/// refused, and a body that is not the XML is malformed — the refusals writing nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_location_constraint_is_the_configured_region() {
    let served = start().await;
    served
        .put_bucket_with("elsewhere", config(OTHER_REGION).as_bytes(), &[])
        .await
        .expect(
            400,
            Some("IllegalLocationConstraintException"),
            "a constraint naming another region",
        );
    served.assert_no_record("another region").await;
    served
        .put_bucket_with("malformed", b"<CreateBucketConfiguration><Location", &[])
        .await
        .expect(400, Some("MalformedXML"), "a body that is not XML");
    served
        .put_bucket_with("malformed", b"<Wrong>us-east-1</Wrong>", &[])
        .await
        .expect(
            400,
            Some("MalformedXML"),
            "a body that is not the configuration",
        );
    served.assert_no_record("a malformed body").await;
    served
        .put_bucket_with("here", config(REGION).as_bytes(), &[])
        .await
        .expect(200, None, "a constraint naming the configured region");
    let record = served.store.record("here").await.expect("the record");
    assert_eq!(decode_record(&record).0, "here");
}

/// (E) S3's legacy `EU` constraint names `eu-west-1`: a gateway configured for `eu-west-1`
/// creates under it (and under the region's own name), and one configured for another region
/// refuses it as it refuses `eu-west-1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_the_eu_alias_names_eu_west_1() {
    let eu = start_in(Held::new(), "eu-west-1").await;
    eu.put_bucket_with("photos", config("EU").as_bytes(), &[])
        .await
        .expect(200, None, "`EU` on a gateway in eu-west-1");
    let record = eu.store.record("photos").await.expect("the record");
    assert_eq!(decode_record(&record).0, "photos");
    eu.put_bucket_with("albums", config("eu-west-1").as_bytes(), &[])
        .await
        .expect(200, None, "`eu-west-1` on a gateway in eu-west-1");
    let head = eu.head_bucket("photos").await;
    assert_eq!(head.status, 200, "HEAD /photos in eu-west-1");
    assert_eq!(head.header("x-amz-bucket-region"), Some("eu-west-1"));

    let us = start().await;
    us.put_bucket_with("photos", config("EU").as_bytes(), &[])
        .await
        .expect(
            400,
            Some("IllegalLocationConstraintException"),
            "`EU` on a gateway in us-east-1",
        );
    us.assert_no_record("`EU` in us-east-1").await;
}

/// (E) A create that names no region asks for `us-east-1`, as S3 reads it: on a gateway
/// configured for another region, an empty body, a configuration with no `<LocationConstraint>`
/// and an empty `<LocationConstraint/>` are each `400 IllegalLocationConstraintException` and
/// write nothing — never a bucket in a region the client did not ask for. Naming the region
/// creates there, and on a `us-east-1` gateway a configuration naming none creates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_naming_no_region_asks_for_us_east_1() {
    let eu = start_in(Held::new(), OTHER_REGION).await;
    let unnamed: [(&str, &[u8]); 4] = [
        ("an empty body", b""),
        (
            "a configuration with no constraint",
            b"<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>",
        ),
        (
            "a configuration of whitespace",
            b"<CreateBucketConfiguration>\n  </CreateBucketConfiguration>",
        ),
        (
            "an empty constraint",
            b"<CreateBucketConfiguration><LocationConstraint/></CreateBucketConfiguration>",
        ),
    ];
    for (what, body) in unnamed {
        eu.put_bucket_with("photos", body, &[]).await.expect(
            400,
            Some("IllegalLocationConstraintException"),
            &format!("{what} on a gateway in {OTHER_REGION}"),
        );
        eu.assert_no_record(&format!("{what} in {OTHER_REGION}"))
            .await;
        assert_eq!(
            eu.head_bucket("photos").await.status,
            404,
            "{what}: HEAD /photos after the refused create"
        );
    }
    eu.put_bucket_with("photos", config(OTHER_REGION).as_bytes(), &[])
        .await
        .expect(200, None, "naming the gateway's region");
    let record = eu.store.record("photos").await.expect("the record");
    assert_eq!(decode_record(&record).0, "photos");

    let us = start().await;
    us.put_bucket_with("photos", b"<CreateBucketConfiguration/>", &[])
        .await
        .expect(200, None, "a configuration with no constraint in us-east-1");
    let record = us.store.record("photos").await.expect("the record");
    assert_eq!(decode_record(&record).0, "photos");
}

/// (E) Only XML's whitespace (space, tab, CR, LF) stands for no configuration. A body of
/// whitespace that is Unicode's but not XML's is no document, and such text inside the
/// configuration is content where the configuration allows none: each is `400 MalformedXML`
/// and writes nothing. A body of XML whitespace still creates, as the empty body does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_body_of_unicode_whitespace_is_malformed() {
    let served = start().await;
    for space in ["\u{a0}", "\u{85}", "\u{2028}", "\u{3000}", "\u{b}"] {
        served
            .put_bucket_with("photos", space.as_bytes(), &[])
            .await
            .expect(400, Some("MalformedXML"), &format!("the body {space:?}"));
        let inside = format!("<CreateBucketConfiguration>{space}</CreateBucketConfiguration>");
        served
            .put_bucket_with("photos", inside.as_bytes(), &[])
            .await
            .expect(400, Some("MalformedXML"), &format!("the body {inside:?}"));
        served
            .assert_no_record(&format!("Unicode whitespace {space:?}"))
            .await;
    }
    served
        .put_bucket_with("photos", b" \t\r\n", &[])
        .await
        .expect(200, None, "a body of XML whitespace");
    let record = served.store.record("photos").await.expect("the record");
    assert_eq!(decode_record(&record).0, "photos");
}

/// (E) The configuration is read from the bytes the body carries once de-framed, in every
/// payload mode: under `UNSIGNED-PAYLOAD` and as `aws-chunked`, another region is `400
/// IllegalLocationConstraintException` (still-framed bytes would be `MalformedXML`) and writes
/// nothing, and the configured region creates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_the_configuration_is_read_de_framed_in_every_payload_mode() {
    let served = start().await;
    for (mode, name) in [(Mode::Unsigned, "unsigned"), (AWS_CHUNKED, "chunked")] {
        served
            .put_bucket_as(name, config(OTHER_REGION).as_bytes(), mode)
            .await
            .expect(
                400,
                Some("IllegalLocationConstraintException"),
                &format!("{mode:?}: a constraint naming another region"),
            );
        assert_eq!(
            served.store.record(name).await,
            None,
            "{mode:?}: a refused create wrote its record"
        );
        served
            .put_bucket_as(name, config(REGION).as_bytes(), mode)
            .await
            .expect(
                200,
                None,
                &format!("{mode:?}: a constraint naming the configured region"),
            );
        let record = served.store.record(name).await.expect("the record");
        assert_eq!(decode_record(&record).0, name, "{mode:?}");
    }
}

/// How one broken CreateBucket request frames its body.
#[derive(Debug, Clone, Copy)]
enum Broken {
    /// Signed as the empty body, sent a configuration the gateway would create from.
    DigestMismatch,
    /// `UNSIGNED-PAYLOAD`, a whole configuration sent under a `Content-Length` ten bytes longer,
    /// then the write half shut.
    Truncated,
    /// `UNSIGNED-PAYLOAD`, `Transfer-Encoding: chunked` with a malformed chunk-size line.
    BadChunkSize,
    /// `UNSIGNED-PAYLOAD`, `Transfer-Encoding: chunked` carrying the whole configuration in one
    /// chunk and no last chunk, then the write half shut.
    ChunkedCutShort,
    /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` and a body that is not `aws-chunked` framing.
    NotAwsChunked,
    /// `aws-chunked`, the seed signed correctly and every chunk signed with the wrong key.
    BadChunkSignature,
    /// A correctly signed configuration padded to one byte over the cap.
    OverCap,
}

impl Served {
    /// `PUT /photos` broken as `broken` says, carrying a configuration naming the configured
    /// region (one this gateway creates from when it arrives whole), and the raw answer.
    async fn put_broken(&self, broken: Broken) -> Vec<u8> {
        let path = "/photos";
        let content = config(self.region);
        let content = content.as_bytes();
        match broken {
            Broken::DigestMismatch => {
                let signed = self.sign("PUT", path, "", b"");
                let length = content.len().to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &signed,
                    &[("content-length", &length)],
                );
                exchange(self.addr, &head, content, false).await
            }
            Broken::Truncated => {
                let signed = self.sign_seed("PUT", path, "", "UNSIGNED-PAYLOAD", &[], &amz_date());
                let length = (content.len() + 10).to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &signed,
                    &[("content-length", &length)],
                );
                exchange(self.addr, &head, content, true).await
            }
            Broken::BadChunkSize | Broken::ChunkedCutShort => {
                let signed = self.sign_seed("PUT", path, "", "UNSIGNED-PAYLOAD", &[], &amz_date());
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &signed,
                    &[("transfer-encoding", "chunked")],
                );
                let (size, shut) = match broken {
                    Broken::BadChunkSize => ("zz".to_string(), false),
                    _ => (format!("{:x}", content.len()), true),
                };
                let mut body = format!("{size}\r\n").into_bytes();
                body.extend_from_slice(content);
                body.extend_from_slice(b"\r\n");
                if !shut {
                    body.extend_from_slice(b"0\r\n\r\n");
                }
                exchange(self.addr, &head, &body, shut).await
            }
            Broken::NotAwsChunked => {
                let decoded = content.len().to_string();
                let signed_headers = [("x-amz-decoded-content-length", decoded.as_str())];
                let seed = self.sign_seed("PUT", path, "", STREAMING, &signed_headers, &amz_date());
                let length = content.len().to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &seed,
                    &[
                        signed_headers[0],
                        ("content-encoding", "aws-chunked"),
                        ("content-length", &length),
                    ],
                );
                exchange(self.addr, &head, content, false).await
            }
            Broken::BadChunkSignature => {
                let mode = Mode::AwsChunked {
                    chunk_key_secret: "not-the-secret-the-seed-was-signed-with",
                };
                let (head, framed) = self.framed_put(path, content, mode);
                exchange(self.addr, &head, &framed, false).await
            }
            Broken::OverCap => {
                let mut body = content.to_vec();
                body.resize(CREATE_BODY_CAP + 1, b' ');
                let signed = self.sign("PUT", path, "", &body);
                let length = body.len().to_string();
                let head = head(
                    self.addr,
                    "PUT",
                    path,
                    "",
                    &signed,
                    &[("content-length", &length)],
                );
                exchange(self.addr, &head, &body, false).await
            }
        }
    }
}

/// (E) A CreateBucket whose body did not arrive whole and as signed, or is past the cap, creates
/// nothing: each carries a configuration the gateway would create from, and each is refused —
/// a digest that does not match `400 XAmzContentSHA256Mismatch`, a body that is not
/// `aws-chunked` framing `400 InvalidRequest`, a chunk signature that does not verify `403
/// SignatureDoesNotMatch`, a body one byte over the cap `400 MaxMessageLengthExceeded`, and a
/// torn transport no `2xx` — with no record written. The same configuration padded to exactly
/// the cap, whole and signed, creates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_body_not_whole_and_as_signed_creates_nothing() {
    let served = start().await;
    let cases = [
        (
            Broken::DigestMismatch,
            Some((400, "XAmzContentSHA256Mismatch")),
        ),
        (Broken::Truncated, None),
        (Broken::BadChunkSize, None),
        (Broken::ChunkedCutShort, None),
        (Broken::NotAwsChunked, Some((400, "InvalidRequest"))),
        (
            Broken::BadChunkSignature,
            Some((403, "SignatureDoesNotMatch")),
        ),
        (Broken::OverCap, Some((400, "MaxMessageLengthExceeded"))),
    ];
    for (broken, answer) in cases {
        let context = format!("PUT /photos, {broken:?}");
        let raw = served.put_broken(broken).await;
        match answer {
            Some((status, code)) => {
                parsed(&raw, "PUT", "/photos", "").expect(status, Some(code), &context)
            }
            None => assert!(
                !raw.starts_with(b"HTTP/1.1 2") && !raw.starts_with(b"HTTP/1.0 2"),
                "{context}: no 2xx answer, got {}",
                String::from_utf8_lossy(&raw)
            ),
        }
        served.assert_no_record(&context).await;
    }

    // The positive control: the same configuration, padded to exactly the cap, whole and signed.
    let mut body = config(REGION).into_bytes();
    body.resize(CREATE_BODY_CAP, b' ');
    served.put_bucket_with("photos", &body, &[]).await.expect(
        200,
        None,
        "a configuration of exactly the cap",
    );
    let record = served.store.record("photos").await.expect("the record");
    assert_eq!(decode_record(&record).0, "photos");
}

/// (F) An option this gateway does not implement is refused `501`, never ignored, and nothing is
/// written: Object Lock, the account-regional bucket namespace, a query key naming another bucket
/// operation (one the route's denylist does not name), and a configuration's `<Tags>`. A
/// namespace value S3 does not define is `400 InvalidArgument`, and writes nothing either. The
/// operation name an SDK may add (`x-id=CreateBucket`) and the global namespace, which every
/// bucket here is in, are not such options: those creates are served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f_unsupported_options_are_refused_not_ignored() {
    let served = start().await;
    served
        .put_bucket_with(
            "photos",
            b"",
            &[("x-amz-bucket-object-lock-enabled", "true")],
        )
        .await
        .expect(501, Some("NotImplemented"), "PUT /photos with Object Lock");
    served.assert_no_record("Object Lock").await;
    // The account-regional namespace, asked for with an ordinary name and with a name of the
    // form that namespace uses (which ends in the reserved `-an`): the namespace is refused,
    // never a bucket created in the global one.
    for name in ["photos", "photos-111122223333-us-east-1-an"] {
        served
            .put_bucket_with(name, b"", &[("x-amz-bucket-namespace", "account-regional")])
            .await
            .expect(
                501,
                Some("NotImplemented"),
                &format!("PUT /{name} in the account-regional namespace"),
            );
        served
            .assert_no_record(&format!("{name}, account-regional"))
            .await;
    }
    for value in ["Account-Regional", "regional", ""] {
        served
            .put_bucket_with("photos", b"", &[("x-amz-bucket-namespace", value)])
            .await
            .expect(
                400,
                Some("InvalidArgument"),
                &format!("PUT /photos with x-amz-bucket-namespace: {value:?}"),
            );
        served
            .assert_no_record(&format!("x-amz-bucket-namespace: {value:?}"))
            .await;
    }
    for query in ["metadataJournalTable", "metadataInventoryTable", "abac"] {
        served.send("PUT", "/photos", query, b"", &[]).await.expect(
            501,
            Some("NotImplemented"),
            &format!("PUT /photos?{query}"),
        );
        served.assert_no_record(query).await;
    }
    // A key XML 1.0 cannot carry is refused the same way, and is not echoed into the document.
    let control = served.send("PUT", "/photos", "%01", b"", &[]).await;
    control.expect(501, Some("NotImplemented"), "PUT /photos?%01");
    assert!(
        !control.body.contains(&0x01),
        "the refusal echoed a control character: {:?}",
        control.text()
    );
    served.assert_no_record("%01").await;
    let tagged = format!(
        "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <LocationConstraint>{REGION}</LocationConstraint>\
         <Tags><Tag><Key>team</Key><Value>media</Value></Tag></Tags>\
         </CreateBucketConfiguration>"
    );
    served
        .put_bucket_with("photos", tagged.as_bytes(), &[])
        .await
        .expect(501, Some("NotImplemented"), "a configuration with <Tags>");
    served.assert_no_record("<Tags>").await;

    served
        .send("PUT", "/photos", "x-id=CreateBucket", b"", &[])
        .await
        .expect(200, None, "PUT /photos?x-id=CreateBucket");
    assert!(served.store.record("photos").await.is_some());
    served
        .put_bucket_with("albums", b"", &[("x-amz-bucket-namespace", "global")])
        .await
        .expect(200, None, "PUT /albums in the global namespace");
    assert!(served.store.record("albums").await.is_some());
}

/// (G) HeadBucket: `200` with the region on an existing bucket, `404` on an absent one; each
/// declares `content-length: 0`, so neither carries an error document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g_head_answers_from_the_record() {
    let served = start().await;
    let absent = served.head_bucket("photos").await;
    assert_eq!(
        (absent.status, absent.header("content-length")),
        (404, Some("0")),
        "HEAD /photos before any create"
    );
    served
        .put_bucket("photos")
        .await
        .expect(200, None, "PUT /photos");
    let present = served.head_bucket("photos").await;
    assert_eq!(
        (present.status, present.header("content-length")),
        (200, Some("0")),
        "HEAD /photos after its create"
    );
    assert_eq!(present.header("x-amz-bucket-region"), Some(REGION));
    let other = served.head_bucket("albums").await;
    assert_eq!(
        (other.status, other.header("content-length")),
        (404, Some("0")),
        "HEAD /albums, never created"
    );
}

/// (H) The record a create writes is the one listing reads: a bucket created over S3 lists as an
/// empty `200`, not `404 NoSuchBucket`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h_a_created_bucket_lists_as_empty() {
    let served = start().await;
    served
        .send("GET", "/photos", "list-type=2", b"", &[])
        .await
        .expect(404, Some("NoSuchBucket"), "listing before the create");
    served
        .put_bucket("photos")
        .await
        .expect(200, None, "PUT /photos");
    let listing = served.send("GET", "/photos", "list-type=2", b"", &[]).await;
    listing.expect(200, None, "listing the created bucket");
    assert_eq!(listing.element("Name").as_deref(), Some("photos"));
    assert_eq!(listing.element("KeyCount").as_deref(), Some("0"));
    assert!(
        !listing.text().contains("<Contents>"),
        "an empty bucket lists no objects: {}",
        listing.text()
    );
}
