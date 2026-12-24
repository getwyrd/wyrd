//! A write that carries a condition the S3 gateway does not serve yet is refused `501
//! NotImplemented`, never carried out with the condition ignored (issue #1294).
//!
//! Every leg drives the production path: a loopback HTTP listener, `sigv4::verify`, the S3
//! dispatch, and a `Gateway` over redb and the fs chunk store. The legs:
//!
//! * (a) a PUT with a condition changes nothing, on a key that holds an object and on one that
//!   holds none;
//! * (b) the answer is the same for a condition that would hold and one that would not, and for a
//!   value that is empty, malformed or sent twice;
//! * (c) the refusal comes from the head: a client that sends no body byte gets it too;
//! * (d) a condition outside `SignedHeaders`, and one a stock `aws-sdk-s3` sends, are refused;
//! * (e) a CompleteMultipartUpload with a condition is refused, its body sent or withheld, and the
//!   upload can still be listed and completed;
//! * (f) a DeleteObject with a condition removes nothing;
//! * (g) the same writes without a condition are served.
//!
//! It names nothing the fix adds, so on the base tree it compiles and fails by assertion: every
//! write below is carried out there, but for those that withhold their body, which time out.

#![forbid(unsafe_code)]
// wall-clock exempt (test crate): SigV4 request dates against a live in-process server use real
// wall time; nothing here mixes clock sources within one asserted lifecycle (#619).
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata};
use aws_sdk_s3::primitives::ByteStream;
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

/// The conditions a PUT, a Complete and a DELETE can carry, and the two of a DELETE alone.
const COMMON: [&str; 3] = ["if-match", "if-none-match", "if-unmodified-since"];
const DELETE_ONLY: [&str; 2] = ["x-amz-if-match-last-modified-time", "x-amz-if-match-size"];

const PAST: &str = "Sun, 06 Nov 1994 08:49:37 GMT";
const FUTURE: &str = "Fri, 01 Jan 2100 00:00:00 GMT";

/// The object the refused writes meet, and what they would leave in its place.
const OLD: &[u8] = b"one";
const NEW: &[u8] = b"two, and longer";

/// Values of the condition `name`, for an object tagged `etag` (quoted): on a key that holds that
/// object, and on one that holds none, some hold and some do not.
fn values(name: &str, etag: &str) -> Vec<String> {
    let values: &[&str] = match name {
        "if-match" | "if-none-match" => &["*", etag, "\"stale\""],
        "if-unmodified-since" | "x-amz-if-match-last-modified-time" => &[PAST, FUTURE],
        "x-amz-if-match-size" => &["3", "999"],
        other => panic!("no values for {other}"),
    };
    values.iter().map(|value| value.to_string()).collect()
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

async fn start() -> Served {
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
    // Leg (e) completes multipart uploads, so the multipart verbs must serve.
    config.multipart_reaper_deployed = true;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        S3Gateway::new(gateway, config)
            .serve(listener)
            .await
            .expect("serve");
    });
    let served = Served { addr, server, dir };
    let reply = served
        .send(Request::new("PUT", &format!("/{BUCKET}")))
        .await;
    assert_eq!(reply.status, 200, "CreateBucket: {}", reply.text());
    served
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

    /// Fail unless this is the refusal of the condition `name`.
    fn expect_refused(&self, name: &str, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (501, Some("NotImplemented")),
            "{context}: {}",
            self.text()
        );
        let message = self.element("Message").expect("an error has a message");
        assert!(
            message.contains(&format!("`{name}`")),
            "{context}: the message names the header: {message}"
        );
    }
}

/// What a client can see of a key: everything a refused write must leave as it was.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    status: u16,
    code: Option<String>,
    etag: Option<String>,
    content_type: Option<String>,
    modified: Option<String>,
    body: Vec<u8>,
}

impl Seen {
    fn absent() -> Self {
        Self {
            status: 404,
            code: Some("NoSuchKey".to_string()),
            etag: None,
            content_type: None,
            modified: None,
            body: Vec::new(),
        }
    }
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
            assert_eq!(declared, reply.body.len().to_string(), "{what}: whole");
        }
        reply
    }

    /// What a GET of `path` shows.
    async fn see(&self, path: &str) -> Seen {
        let reply = self.send(Request::new("GET", path)).await;
        if reply.status != 200 {
            return Seen {
                status: reply.status,
                code: reply.element("Code"),
                ..Seen::absent()
            };
        }
        Seen {
            status: 200,
            code: None,
            etag: Some(reply.header("etag").expect("an ETag")),
            content_type: Some(reply.header("content-type").expect("a content type")),
            modified: Some(reply.header("last-modified").expect("a Last-Modified")),
            body: reply.body,
        }
    }

    /// Store [`OLD`] at `path` with no condition; answers what a GET of it shows.
    async fn store_old(&self, path: &str) -> Seen {
        let put = Request::new("PUT", path)
            .unsigned("content-type", "text/x-old")
            .body(OLD);
        let reply = self.send(put).await;
        assert_eq!(reply.status, 200, "PUT {path}: {}", reply.text());
        let seen = self.see(path).await;
        assert_eq!(seen.body, OLD, "PUT {path} stored the object");
        assert_eq!(seen.content_type.as_deref(), Some("text/x-old"));
        seen
    }

    /// Open an upload at `path` and send its one part, [`NEW`]; answers its id and the body of
    /// the Complete that publishes it.
    async fn upload(&self, path: &str) -> (String, String) {
        let created = self.send(Request::new("POST", path).query("uploads")).await;
        assert_eq!(created.status, 200, "Create: {}", created.text());
        let id = created.element("UploadId").expect("an upload id");
        let part = Request::new("PUT", path)
            .query(&format!("partNumber=1&uploadId={id}"))
            .body(NEW);
        let part = self.send(part).await;
        assert_eq!(part.status, 200, "UploadPart: {}", part.text());
        let etag = part.header("etag").expect("a part's ETag");
        let list = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part>\
             </CompleteMultipartUpload>"
        );
        (id, list)
    }

    /// The chunk directories on disk.
    fn chunk_dirs(&self) -> BTreeSet<String> {
        std::fs::read_dir(self.dir.path())
            .expect("the chunk store's directory")
            .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
            .filter(|name| name.len() == 32 && name.bytes().all(|b| b.is_ascii_hexdigit()))
            .collect()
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

fn complete(path: &str, id: &str, list: &str) -> Request {
    Request::new("POST", path)
        .query(&format!("uploadId={id}"))
        .body(list.as_bytes())
}

fn put_new(path: &str) -> Request {
    Request::new("PUT", path)
        .unsigned("content-type", "text/x-new")
        .body(NEW)
}

/// (a), (b), (d): on a key that holds an object and on one that holds none, whether the condition
/// would hold or not, and whether or not the signature covers it.
#[tokio::test]
async fn a_put_with_a_condition_is_refused_and_stores_nothing() {
    let served = start().await;
    let (held, free) = (format!("/{BUCKET}/held"), format!("/{BUCKET}/free"));
    let before = served.store_old(&held).await;
    let etag = before.etag.clone().expect("an ETag");
    let chunks = served.chunk_dirs();
    assert!(
        !chunks.is_empty(),
        "the stored object is in the chunk store"
    );
    for name in COMMON {
        for value in values(name, &etag) {
            for path in [&held, &free] {
                let context = format!("PUT {path} with {name}: {value}");
                served
                    .send(put_new(path).signed(name, &value))
                    .await
                    .expect_refused(name, &context);
                served
                    .send(put_new(path).unsigned(name, &value))
                    .await
                    .expect_refused(name, &format!("{context}, unsigned"));
                assert_eq!(served.see(&held).await, before, "{context}");
                assert_eq!(served.see(&free).await, Seen::absent(), "{context}");
                assert_eq!(served.chunk_dirs(), chunks, "{context}: no chunk is added");
            }
        }
    }
}

/// (b): the header's presence decides, so a value no condition can have is refused, not skipped.
#[tokio::test]
async fn a_condition_whose_value_cannot_be_read_is_refused_all_the_same() {
    let served = start().await;
    let path = format!("/{BUCKET}/held");
    let before = served.store_old(&path).await;
    for name in COMMON.into_iter().chain(DELETE_ONLY) {
        let empty = [(name, "")];
        let malformed = [(name, "\"unclosed, , tomorrow")];
        let twice = [(name, "\"a\""), (name, "\"b\"")];
        for sent in [&empty[..], &malformed[..], &twice[..]] {
            let with = |request: Request| {
                sent.iter().fold(request, |request, (name, value)| {
                    request.unsigned(name, value)
                })
            };
            if COMMON.contains(&name) {
                served
                    .send(with(put_new(&path)))
                    .await
                    .expect_refused(name, &format!("PUT with {sent:?}"));
            }
            served
                .send(with(Request::new("DELETE", &path)))
                .await
                .expect_refused(name, &format!("DELETE with {sent:?}"));
            assert_eq!(served.see(&path).await, before, "{sent:?}");
        }
    }
}

/// (c): the answer comes from the head, in every payload form, to a client that sends no body.
#[tokio::test]
async fn a_put_with_a_condition_is_refused_before_its_body_arrives() {
    let served = start().await;
    let path = format!("/{BUCKET}/free");
    for name in COMMON {
        let put = put_new(&path).signed(name, "*").withhold_body();
        for (form, put) in [
            ("signed", put.clone()),
            ("unsigned", put.clone().payload_hash("UNSIGNED-PAYLOAD")),
            (
                "aws-chunked",
                put.payload_hash("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
                    .signed("x-amz-decoded-content-length", "3"),
            ),
        ] {
            served
                .send(put)
                .await
                .expect_refused(name, &format!("{form} payload, {name}"));
        }
    }
    assert_eq!(served.see(&path).await, Seen::absent());
}

/// (d): the request a stock SDK makes for "create only".
#[tokio::test]
async fn a_stock_sdk_put_with_if_none_match_is_refused() {
    let served = start().await;
    let path = format!("/{BUCKET}/held");
    let before = served.store_old(&path).await;
    let config = aws_sdk_s3::Config::builder()
        .behavior_version_latest()
        .region(Region::new(REGION))
        .endpoint_url(format!("http://{}", served.addr))
        .credentials_provider(aws_sdk_s3::config::Credentials::new(
            ACCESS_KEY, SECRET_KEY, None, None, "static",
        ))
        .http_client(aws_smithy_http_client::Builder::new().build_http())
        .force_path_style(true)
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
        .stalled_stream_protection(aws_sdk_s3::config::StalledStreamProtectionConfig::disabled())
        .build();
    let put = Client::from_conf(config)
        .put_object()
        .bucket(BUCKET)
        .key("held")
        .if_none_match("*")
        .body(ByteStream::from_static(NEW))
        .send();
    let refused = tokio::time::timeout(DEADLINE, put)
        .await
        .expect("an answer within the deadline")
        .expect_err("a create-only PUT on a key that holds an object must not succeed");
    assert_eq!(
        (
            refused.raw_response().map(|r| r.status().as_u16()),
            refused.code()
        ),
        (Some(501), Some("NotImplemented")),
        "{}",
        DisplayErrorContext(&refused)
    );
    assert_eq!(served.see(&path).await, before);
}

/// (e): with the part list sent.
#[tokio::test]
async fn a_complete_with_a_condition_is_refused_and_leaves_the_upload_open() {
    refused_completes_leave_the_upload_open(false).await;
}

/// (e): with the part list declared and withheld, so the answer comes from the head.
#[tokio::test]
async fn a_complete_with_a_condition_is_refused_before_its_body_arrives() {
    refused_completes_leave_the_upload_open(true).await;
}

/// The refusal leaves the key as it was, one that holds an object and one that holds none, and
/// does not fence the upload, which the same Complete without the header then publishes.
async fn refused_completes_leave_the_upload_open(withhold_body: bool) {
    let served = start().await;
    for name in COMMON {
        for held in [false, true] {
            let path = format!("/{BUCKET}/{name}-{held}");
            let context = format!("Complete {path}");
            let before = if held {
                served.store_old(&path).await
            } else {
                served.see(&path).await
            };
            let (id, list) = served.upload(&path).await;
            let etag = before.etag.clone().unwrap_or("\"none\"".to_string());
            for value in values(name, &etag) {
                let mut request = complete(&path, &id, &list).signed(name, &value);
                if withhold_body {
                    request = request.withhold_body();
                }
                served
                    .send(request)
                    .await
                    .expect_refused(name, &format!("{context}, {value}"));
            }
            assert_eq!(served.see(&path).await, before, "{context}");

            let parts = Request::new("GET", &path).query(&format!("uploadId={id}"));
            let parts = served.send(parts).await;
            assert_eq!(parts.status, 200, "{context}: {}", parts.text());
            assert_eq!(parts.element("PartNumber").as_deref(), Some("1"));

            let reply = served.send(complete(&path, &id, &list)).await;
            assert_eq!(reply.status, 200, "{context}: {}", reply.text());
            assert_eq!(served.see(&path).await.body, NEW, "{context}");
        }
    }
}

/// (f): on a key that holds an object and on one that holds none.
#[tokio::test]
async fn a_delete_with_a_condition_is_refused_and_removes_nothing() {
    let served = start().await;
    let (held, free) = (format!("/{BUCKET}/held"), format!("/{BUCKET}/free"));
    let before = served.store_old(&held).await;
    let etag = before.etag.clone().expect("an ETag");
    for name in COMMON.into_iter().chain(DELETE_ONLY) {
        for value in values(name, &etag) {
            for path in [&held, &free] {
                let context = format!("DELETE {path} with {name}: {value}");
                served
                    .send(Request::new("DELETE", path).signed(name, &value))
                    .await
                    .expect_refused(name, &context);
                assert_eq!(served.see(&held).await, before, "{context}");
            }
        }
    }
}

/// (g): with no condition the same three writes are served. Green before the fix and after it.
#[tokio::test]
async fn the_same_writes_without_a_condition_are_served() {
    let served = start().await;
    let path = format!("/{BUCKET}/held");
    served.store_old(&path).await;
    let reply = served.send(put_new(&path)).await;
    assert_eq!(reply.status, 200, "PUT: {}", reply.text());
    assert_eq!(served.see(&path).await.body, NEW);

    let reply = served.send(Request::new("DELETE", &path)).await;
    assert_eq!(reply.status, 204, "DELETE: {}", reply.text());
    assert_eq!(served.see(&path).await, Seen::absent());

    let (id, list) = served.upload(&path).await;
    let reply = served.send(complete(&path, &id, &list)).await;
    assert_eq!(reply.status, 200, "Complete: {}", reply.text());
    assert_eq!(served.see(&path).await.body, NEW);
}
