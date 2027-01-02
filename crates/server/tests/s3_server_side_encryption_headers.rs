//! A write that asks the S3 gateway for server-side encryption is refused `501 NotImplemented`,
//! never stored in the clear behind a success (issue #1295).
//!
//! Every leg drives the production path: a loopback HTTP listener, `sigv4::verify`, the S3
//! dispatch, and a `Gateway` over redb and the fs chunk store. "Every write" is the six that
//! store object data: PutObject, CopyObject, CreateMultipartUpload, UploadPart, UploadPartCopy
//! and CompleteMultipartUpload. The legs:
//!
//! * (a) every write with every header of the family, signed or not, changes nothing: not the
//!   object, not the open uploads, not their parts, not the chunk store;
//! * (b) the header's presence decides: an empty, malformed or repeated one is refused too, and
//!   no answer repeats a value;
//! * (c) the refusal comes from the head: a client that sends no body byte gets it too;
//! * (d) the multipart writes are refused the same where the deployment does not serve multipart;
//! * (e) a refused Complete succeeds when sent again without the header;
//! * (f) a stock `aws-sdk-s3` client is refused;
//! * (g) the same writes without the header are served, and so is every other operation with it.
//!
//! It names nothing the fix adds, so on the base tree it compiles and fails by assertion: every
//! write below is carried out there, but for those of (c), which time out, and (d), which answer
//! `503`. Leg (g) passes before the fix and after it.

#![forbid(unsafe_code)]
// wall-clock exempt (test crate): SigV4 request dates against a live in-process server use real
// wall time; nothing here mixes clock sources within one asserted lifecycle (#619).
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::ServerSideEncryption;
use aws_sdk_s3::Client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_s3::crypto;
use wyrd_gateway_s3::sigv4::{format_amz_date, sign_with_payload_hash_and_headers, Credentials};
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";
const BUCKET: &str = "wyrd-bucket";

/// Upper bound on one request: a gateway that waits for a body this client withholds fails the
/// test, not hangs it.
const DEADLINE: Duration = Duration::from_secs(15);

/// How every header of the family begins, and the algorithm header's whole name.
const PREFIX: &str = "x-amz-server-side-encryption";
/// The header that carries the client's secret key, and a stand-in for one: base64 of 32 bytes.
const CUSTOMER_KEY: &str = "x-amz-server-side-encryption-customer-key";
const CUSTOMER_KEY_VALUE: &str = "c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2U=";

/// The family, as clients send it: both algorithms, every header S3 defines on a write, and a
/// name it does not define.
const FAMILY: [(&str, &str); 9] = [
    (PREFIX, "AES256"),
    (PREFIX, "aws:kms"),
    (
        "x-amz-server-side-encryption-aws-kms-key-id",
        "arn:aws:kms:us-east-1:111122223333:key/example",
    ),
    ("x-amz-server-side-encryption-context", "e30="),
    ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
    ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
    (CUSTOMER_KEY, CUSTOMER_KEY_VALUE),
    (
        "x-amz-server-side-encryption-customer-key-MD5",
        "MDEyMzQ1Njc4OWFiY2RlZg==",
    ),
    ("x-amz-server-side-encryption-some-later-name", "a value"),
];

/// The object and the staged part the refused writes meet, and what they would store.
const OLD: &[u8] = b"one";
const PART: &[u8] = b"a part";
const NEW: &[u8] = b"two, and longer";
/// The object the two copies read.
const SOURCE: &[u8] = b"the source of a copy";

/// A write that stores object data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Write {
    PutObject,
    CopyObject,
    CreateMultipartUpload,
    UploadPart,
    UploadPartCopy,
    CompleteMultipartUpload,
}

const WRITES: [Write; 6] = [
    Write::PutObject,
    Write::CopyObject,
    Write::CreateMultipartUpload,
    Write::UploadPart,
    Write::UploadPartCopy,
    Write::CompleteMultipartUpload,
];

/// A key, and the upload open on it with [`PART`] as its part 1.
struct Target {
    path: String,
    upload_id: String,
    /// The body of the Complete that publishes the upload.
    part_list: String,
}

impl Target {
    /// `write` on this key, as a client sends it with no header of the family. Each would succeed
    /// and change what [`State`] holds.
    fn request(&self, write: Write) -> Request {
        let source = format!("/{BUCKET}/source");
        let part_two = format!("partNumber=2&uploadId={}", self.upload_id);
        match write {
            Write::PutObject => Request::new("PUT", &self.path).body(NEW),
            Write::CopyObject => {
                Request::new("PUT", &self.path).signed("x-amz-copy-source", &source)
            }
            Write::CreateMultipartUpload => Request::new("POST", &self.path).query("uploads"),
            Write::UploadPart => Request::new("PUT", &self.path).query(&part_two).body(NEW),
            Write::UploadPartCopy => Request::new("PUT", &self.path)
                .query(&part_two)
                .signed("x-amz-copy-source", &source),
            Write::CompleteMultipartUpload => Request::new("POST", &self.path)
                .query(&format!("uploadId={}", self.upload_id))
                .body(self.part_list.as_bytes()),
        }
    }
}

/// A gateway serving S3 on loopback, with [`BUCKET`] created over S3. The directory is its chunk
/// store: one subdirectory per chunk.
struct Served {
    addr: SocketAddr,
    /// The serving task, cancelled when this is dropped.
    server: JoinHandle<()>,
    dir: tempfile::TempDir,
}

impl Drop for Served {
    /// Cancel the server on every exit path, an assertion failure included, before the fields
    /// drop and remove its directory. `#[tokio::test]` runs one thread, which is here, so the
    /// aborted task is never polled again: it serves nothing once its directory is going.
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A gateway that serves the multipart verbs if `multipart_reaper_deployed`.
async fn start(multipart_reaper_deployed: bool) -> Served {
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway = Arc::new(Gateway::new(
        RedbMetadataStore::in_memory().expect("redb"),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let mut config = S3Config::new(vec![Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }]);
    config.multipart_reaper_deployed = multipart_reaper_deployed;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        S3Gateway::new(gateway, config)
            .serve(listener)
            .await
            .expect("serve");
    });
    let served = Served { addr, server, dir };
    served
        .serve(Request::new("PUT", &format!("/{BUCKET}")))
        .await;
    served
}

/// A gateway that serves every write, holding the copies' source, and two keys to write to: one
/// that holds [`OLD`] and one that holds no object, each with an open upload.
async fn start_with_targets() -> (Served, [Target; 2]) {
    let served = start(true).await;
    let (held, free) = (format!("/{BUCKET}/held"), format!("/{BUCKET}/free"));
    for (path, body) in [(&format!("/{BUCKET}/source"), SOURCE), (&held, OLD)] {
        served.serve(Request::new("PUT", path).body(body)).await;
    }
    let targets = [served.open(&held).await, served.open(&free).await];
    (served, targets)
}

/// One request to sign and send.
#[derive(Clone)]
struct Request {
    method: String,
    path: String,
    query: String,
    /// In `SignedHeaders`.
    signed: Vec<(String, String)>,
    /// Sent beside the signed ones, outside the signature.
    unsigned: Vec<(String, String)>,
    body: Vec<u8>,
    /// The `x-amz-content-sha256` to claim, or the body's own digest.
    payload_hash: Option<String>,
    /// Declare the body's length and send none of it.
    withhold_body: bool,
}

impl Request {
    fn new(method: &str, path: &str) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            query: String::new(),
            signed: Vec::new(),
            unsigned: Vec::new(),
            body: Vec::new(),
            payload_hash: None,
            withhold_body: false,
        }
    }

    fn query(mut self, query: &str) -> Self {
        self.query = query.to_string();
        self
    }

    fn signed(mut self, name: &str, value: &str) -> Self {
        self.signed.push((name.to_string(), value.to_string()));
        self
    }

    fn unsigned(mut self, name: &str, value: &str) -> Self {
        self.unsigned.push((name.to_string(), value.to_string()));
        self
    }

    fn body(mut self, body: &[u8]) -> Self {
        self.body = body.to_vec();
        self
    }

    fn payload_hash(mut self, claimed: &str) -> Self {
        self.payload_hash = Some(claimed.to_string());
        self
    }

    fn withhold_body(mut self) -> Self {
        assert!(!self.body.is_empty(), "there is a body to withhold");
        self.withhold_body = true;
        self
    }

    /// The bytes that go on the wire.
    fn wire(&self, addr: SocketAddr) -> Vec<u8> {
        let extra: Vec<(&str, &str)> = self
            .signed
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let digest = self
            .payload_hash
            .clone()
            .unwrap_or_else(|| crypto::hex(&crypto::sha256(&self.body)));
        let signed = sign_with_payload_hash_and_headers(
            &self.method,
            &self.path,
            &self.query,
            &addr.to_string(),
            &format_amz_date(SystemTime::now()),
            &digest,
            &extra,
            &Credentials {
                access_key_id: ACCESS_KEY.to_string(),
                secret_access_key: SECRET_KEY.to_string(),
            },
            REGION,
            "s3",
        );
        let target = if self.query.is_empty() {
            self.path.clone()
        } else {
            format!("{}?{}", self.path, self.query)
        };
        let mut wire = format!(
            "{} {target} HTTP/1.1\r\nhost: {addr}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
             x-amz-content-sha256: {}\r\nconnection: close\r\ncontent-length: {}\r\n",
            self.method,
            signed.authorization,
            signed.amz_date,
            signed.content_sha256,
            self.body.len(),
        );
        for (name, value) in self.signed.iter().chain(&self.unsigned) {
            wire.push_str(&format!("{name}: {value}\r\n"));
        }
        wire.push_str("\r\n");
        let mut wire = wire.into_bytes();
        if !self.withhold_body {
            wire.extend_from_slice(&self.body);
        }
        wire
    }
}

/// One response.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    }

    /// The text of the body's first `<name>` element.
    fn element(&self, name: &str) -> Option<String> {
        let text = self.text();
        let (_, rest) = text.split_once(&format!("<{name}>"))?;
        let (value, _) = rest.split_once(&format!("</{name}>"))?;
        Some(value.to_string())
    }

    /// Fail unless this is the refusal of the header `name`, and `value` is nowhere in it.
    fn expect_refused(&self, name: &str, value: &str, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (501, Some("NotImplemented")),
            "{context}: {}",
            self.text()
        );
        let message = self.element("Message").expect("an error has a message");
        assert!(
            message.contains(&format!("`{}`", name.to_ascii_lowercase())),
            "{context}: the message names the header: {message}"
        );
        assert!(
            value.is_empty()
                || !(self.text().contains(value)
                    || self.headers.iter().any(|(_, sent)| sent.contains(value))),
            "{context}: the answer repeats the header's value: {}",
            self.text()
        );
    }
}

/// What a client can see of a key.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    status: u16,
    etag: Option<String>,
    modified: Option<String>,
    body: Vec<u8>,
}

/// Everything a refused write must leave as it was: each target's object and the parts of its
/// upload, the bucket's open uploads, and the chunks on disk.
#[derive(Debug, PartialEq, Eq)]
struct State {
    objects: Vec<Seen>,
    parts: Vec<String>,
    uploads: String,
    chunks: BTreeSet<String>,
}

impl Served {
    /// Send `request` and read its whole answer.
    async fn send(&self, request: Request) -> Reply {
        let what = format!("{} {}?{}", request.method, request.path, request.query);
        let wire = request.wire(self.addr);
        let talk = async {
            let mut stream = TcpStream::connect(self.addr).await.expect("connect");
            // Head and body go in one write, so the gateway has read this small body with the
            // head and does not reset the connection over it when it answers from the head. The
            // stream stays open, so a withheld body is one still to come, not one cut short.
            stream.write_all(&wire).await.expect("write the request");
            let mut raw = Vec::new();
            stream.read_to_end(&mut raw).await.expect("read the answer");
            raw
        };
        let raw = tokio::time::timeout(DEADLINE, talk)
            .await
            .unwrap_or_else(|_| panic!("no answer within {DEADLINE:?} to {what}"));
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or_else(|| panic!("no response head to {what}"));
        let text = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut lines = text.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse().ok())
            .expect("a status line");
        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_string(), value.trim().to_string()))
            .collect();
        let mut reply = Reply {
            status,
            headers,
            body: raw[split + 4..].to_vec(),
        };
        if reply.header("transfer-encoding").is_some() {
            reply.body = dechunk(&reply.body);
        } else if let Some(declared) = reply.header("content-length") {
            if request.method != "HEAD" {
                assert_eq!(declared, reply.body.len().to_string(), "{what}: whole");
            }
        }
        reply
    }

    /// Send `request` and fail unless it is served, `200` or `204`.
    async fn serve(&self, request: Request) -> Reply {
        let what = format!("{} {}?{}", request.method, request.path, request.query);
        let reply = self.send(request).await;
        assert!(
            matches!(reply.status, 200 | 204),
            "{what}: {} {}",
            reply.status,
            reply.text()
        );
        reply
    }

    /// What a GET of `path` shows.
    async fn see(&self, path: &str) -> Seen {
        let reply = self.send(Request::new("GET", path)).await;
        if reply.status == 200 {
            return Seen {
                status: 200,
                etag: Some(reply.header("etag").expect("an ETag")),
                modified: Some(reply.header("last-modified").expect("a Last-Modified")),
                body: reply.body,
            };
        }
        assert_eq!(
            (reply.status, reply.element("Code").as_deref()),
            (404, Some("NoSuchKey")),
            "GET {path}"
        );
        Seen {
            status: 404,
            etag: None,
            modified: None,
            body: Vec::new(),
        }
    }

    /// Open an upload at `path` and stage [`PART`] as its part 1.
    async fn open(&self, path: &str) -> Target {
        let created = self
            .serve(Request::new("POST", path).query("uploads"))
            .await;
        let upload_id = created.element("UploadId").expect("an upload id");
        let part = Request::new("PUT", path)
            .query(&format!("partNumber=1&uploadId={upload_id}"))
            .body(PART);
        let etag = self.serve(part).await.header("etag").expect("its ETag");
        Target {
            path: path.to_string(),
            upload_id,
            part_list: format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag>\
                 </Part></CompleteMultipartUpload>"
            ),
        }
    }

    async fn state(&self, targets: &[Target]) -> State {
        let uploads = Request::new("GET", &format!("/{BUCKET}")).query("uploads");
        let mut state = State {
            objects: Vec::new(),
            parts: Vec::new(),
            uploads: self.serve(uploads).await.text(),
            chunks: self.chunk_dirs(),
        };
        for target in targets {
            state.objects.push(self.see(&target.path).await);
            let parts =
                Request::new("GET", &target.path).query(&format!("uploadId={}", target.upload_id));
            state.parts.push(self.serve(parts).await.text());
        }
        state
    }

    /// The chunk directories on disk.
    fn chunk_dirs(&self) -> BTreeSet<String> {
        std::fs::read_dir(self.dir.path())
            .expect("the chunk store's directory")
            .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
            .filter(|name| name.len() == 32 && name.bytes().all(|b| b.is_ascii_hexdigit()))
            .collect()
    }

    /// A stock `aws-sdk-s3` client of this gateway.
    fn sdk(&self) -> Client {
        let config =
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .region(Region::new(REGION))
                .endpoint_url(format!("http://{}", self.addr))
                .credentials_provider(aws_sdk_s3::config::Credentials::new(
                    ACCESS_KEY, SECRET_KEY, None, None, "static",
                ))
                .http_client(aws_smithy_http_client::Builder::new().build_http())
                .force_path_style(true)
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                .stalled_stream_protection(
                    aws_sdk_s3::config::StalledStreamProtectionConfig::disabled(),
                )
                .build();
        Client::from_conf(config)
    }
}

/// The content of an HTTP/1.1 chunked body; fails the test unless it arrived whole.
fn dechunk(mut rest: &[u8]) -> Vec<u8> {
    let mut content = Vec::new();
    loop {
        let line = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("a chunk's size line");
        let size = std::str::from_utf8(&rest[..line]).expect("a chunk's size");
        let size = usize::from_str_radix(size, 16).expect("a chunk's size");
        rest = &rest[line + 2..];
        if size == 0 {
            assert_eq!(rest, b"\r\n", "the chunked body's end");
            return content;
        }
        content.extend_from_slice(rest.get(..size).expect("a whole chunk"));
        rest = rest[size..].strip_prefix(b"\r\n").expect("a chunk's CRLF");
    }
}

/// (a): on a key that holds an object and on one that holds none, each with an open upload, and
/// whether or not the signature covers the header.
#[tokio::test]
async fn every_write_that_asks_for_encryption_is_refused_and_changes_nothing() {
    let (served, targets) = start_with_targets().await;
    let before = served.state(&targets).await;
    assert_eq!(
        (&before.objects[0].body[..], before.objects[1].status),
        (OLD, 404)
    );
    assert!(
        before.chunks.len() >= 4,
        "the source, the held object and two parts are in the chunk store: {:?}",
        before.chunks
    );
    for write in WRITES {
        for target in &targets {
            for (name, value) in FAMILY {
                let context = format!("{write:?} on {} with {name}: {value}", target.path);
                let request = target.request(write);
                served
                    .send(request.clone().signed(name, value))
                    .await
                    .expect_refused(name, value, &context);
                served
                    .send(request.unsigned(name, value))
                    .await
                    .expect_refused(name, value, &format!("{context}, unsigned"));
            }
            let after = served.state(&targets).await;
            assert_eq!(after, before, "{write:?} on {}", target.path);
        }
    }
}

/// (b): the header's presence decides, so a value it cannot have is refused, not skipped.
#[tokio::test]
async fn a_header_whose_value_cannot_be_read_is_refused_all_the_same() {
    let (served, targets) = start_with_targets().await;
    let before = served.state(&targets).await;
    for write in WRITES {
        for name in [PREFIX, CUSTOMER_KEY] {
            for sent in [&[""][..], &["n\u{f6}t, \"a value"], &["AES256", "AES256"]] {
                let request = sent
                    .iter()
                    .fold(targets[0].request(write), |request, value| {
                        request.unsigned(name, value)
                    });
                served.send(request).await.expect_refused(
                    name,
                    sent[0],
                    &format!("{write:?} with {name}: {sent:?}"),
                );
            }
        }
    }
    assert_eq!(served.state(&targets).await, before);
}

/// (c): the answer comes from the head, in every payload form, to a client that declares a body
/// and sends none of it.
#[tokio::test]
async fn every_write_that_asks_for_encryption_is_refused_before_its_body_arrives() {
    let (served, targets) = start_with_targets().await;
    let before = served.state(&targets).await;
    for write in WRITES {
        let request = targets[0]
            .request(write)
            .body(NEW)
            .signed(PREFIX, "AES256")
            .withhold_body();
        for (form, request) in [
            ("signed", request.clone()),
            ("unsigned", request.clone().payload_hash("UNSIGNED-PAYLOAD")),
            (
                "aws-chunked",
                request
                    .payload_hash("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
                    .signed("x-amz-decoded-content-length", "3"),
            ),
        ] {
            served.send(request).await.expect_refused(
                PREFIX,
                "AES256",
                &format!("{write:?}, {form} payload"),
            );
        }
    }
    assert_eq!(served.state(&targets).await, before);
}

/// (d): the answer does not depend on whether the deployment serves the multipart verbs, which
/// would answer `503` here, a status clients retry.
#[tokio::test]
async fn the_multipart_writes_are_refused_before_the_deployment_gates() {
    let served = start(false).await;
    let target = Target {
        path: format!("/{BUCKET}/free"),
        upload_id: "any".to_string(),
        part_list: "any".to_string(),
    };
    for write in &WRITES[2..] {
        let plain = served.send(target.request(*write)).await;
        assert_eq!(plain.status, 503, "{write:?}: {}", plain.text());
        served
            .send(target.request(*write).signed(PREFIX, "AES256"))
            .await
            .expect_refused(PREFIX, "AES256", &format!("{write:?}"));
    }
}

/// (e): the refusal does not fence the upload.
#[tokio::test]
async fn a_refused_complete_succeeds_when_sent_again_without_the_header() {
    let (served, targets) = start_with_targets().await;
    for target in &targets {
        let complete = target.request(Write::CompleteMultipartUpload);
        served
            .send(complete.clone().signed(CUSTOMER_KEY, CUSTOMER_KEY_VALUE))
            .await
            .expect_refused(CUSTOMER_KEY, CUSTOMER_KEY_VALUE, &target.path);
        served.serve(complete).await;
        assert_eq!(served.see(&target.path).await.body, PART, "{}", target.path);
    }
}

/// Fail unless `answer` is the refusal, as an SDK reports it, with `value` nowhere in it.
fn expect_sdk_refused<T, E>(answer: Result<T, SdkError<E>>, value: &str)
where
    T: std::fmt::Debug,
    E: std::error::Error + ProvideErrorMetadata + 'static,
{
    let refused = answer.expect_err("a write that asks for encryption must not succeed");
    let shown = DisplayErrorContext(&refused).to_string();
    assert_eq!(
        (
            refused.raw_response().map(|r| r.status().as_u16()),
            refused.code()
        ),
        (Some(501), Some("NotImplemented")),
        "{shown}"
    );
    let message = refused.message().expect("an error has a message");
    assert!(message.contains(PREFIX), "{message}");
    assert!(!message.contains(value), "{message}");
}

/// (f): the requests a stock SDK makes to ask for SSE-S3, SSE-KMS and SSE-C.
#[tokio::test]
async fn a_stock_sdk_that_asks_for_encryption_is_refused() {
    let (served, targets) = start_with_targets().await;
    let before = served.state(&targets).await;
    let client = served.sdk();
    let calls = async {
        let put = || client.put_object().bucket(BUCKET).key("held");
        let sse_s3 = put()
            .server_side_encryption(ServerSideEncryption::Aes256)
            .body(ByteStream::from_static(NEW));
        expect_sdk_refused(sse_s3.send().await, "AES256");
        let sse_c = put()
            .sse_customer_algorithm("AES256")
            .sse_customer_key(CUSTOMER_KEY_VALUE)
            .sse_customer_key_md5("MDEyMzQ1Njc4OWFiY2RlZg==")
            .body(ByteStream::from_static(NEW));
        expect_sdk_refused(sse_c.send().await, CUSTOMER_KEY_VALUE);
        let sse_kms = client
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("held")
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .ssekms_key_id("example-key");
        expect_sdk_refused(sse_kms.send().await, "example-key");
        let copy = client
            .copy_object()
            .bucket(BUCKET)
            .key("held")
            .copy_source(format!("{BUCKET}/source"))
            .server_side_encryption(ServerSideEncryption::Aes256);
        expect_sdk_refused(copy.send().await, "AES256");
    };
    tokio::time::timeout(DEADLINE, calls)
        .await
        .expect("an answer within the deadline");
    assert_eq!(served.state(&targets).await, before);
}

/// (g): without the header each write is served, so each refusal above is the header's doing.
/// Green before the fix and after it.
#[tokio::test]
async fn the_same_writes_without_the_header_are_served() {
    let (served, targets) = start_with_targets().await;
    for target in &targets {
        // Complete last: it ends the upload the two part writes add to.
        for write in WRITES {
            let before = served.chunk_dirs();
            served.serve(target.request(write)).await;
            let stored = match write {
                Write::PutObject => NEW,
                Write::CopyObject => SOURCE,
                Write::CompleteMultipartUpload => PART,
                Write::CreateMultipartUpload => continue,
                Write::UploadPart | Write::UploadPartCopy => {
                    assert_ne!(served.chunk_dirs(), before, "{write:?} stores a part");
                    continue;
                }
            };
            assert_eq!(served.see(&target.path).await.body, stored, "{write:?}");
        }
    }
}

/// (g): an operation that stores no object data is answered as it is without the header. Green
/// before the fix and after it.
#[tokio::test]
async fn an_operation_that_stores_no_data_is_served_with_the_header() {
    let (served, [held, _]) = start_with_targets().await;
    let bucket = format!("/{BUCKET}");
    let upload = format!("uploadId={}", held.upload_id);
    for request in [
        Request::new("GET", &held.path),
        Request::new("HEAD", &held.path),
        Request::new("GET", &bucket).query("list-type=2"),
        Request::new("GET", &bucket).query("uploads"),
        Request::new("GET", &held.path).query(&upload),
        Request::new("DELETE", &held.path).query(&upload),
        Request::new("DELETE", &held.path),
    ] {
        served
            .serve(
                request
                    .signed(PREFIX, "AES256")
                    .signed(CUSTOMER_KEY, CUSTOMER_KEY_VALUE),
            )
            .await;
    }
    assert_eq!(served.see(&held.path).await.status, 404, "the DELETE ran");
}
