//! CopyObject over the real S3 wire (issue #766): `PUT /{bucket}/{key}` with
//! `x-amz-copy-source`, the server-side copy behind `aws s3 mv` and `aws s3 cp s3://… s3://…`.
//!
//! Every leg drives the production path: a loopback HTTP listener, `sigv4::verify`, the S3 PUT
//! arm, and a `Gateway` over redb and the fs chunk store, with the default RS(6,3) durability.
//! The legs, by the brief's success criterion:
//!
//! * (a) a copy to another key and to another bucket answers `200` with a `<CopyObjectResult>`
//!   and the destination reads back the source's bytes, for an empty object, one of several
//!   chunks, and one CompleteMultipartUpload published; the source is unchanged;
//! * (b) the `ETag` and `LastModified` of the answer are those a HEAD of the destination shows
//!   (the *stored* time, which the wire caps and rounds, is pinned in `crates/server/src/lib.rs`);
//! * (c) the metadata directive decides the destination's `Content-Type`;
//! * (d) a copy onto itself is refused however it is spelled, and served with `REPLACE`;
//! * (e) missing, versioned and malformed sources;
//! * (f) the four `x-amz-copy-source-if-*` conditions, a failed one `412`, never `304`, and a
//!   date that cannot be read `400`, never ignored;
//! * (g) a source over the single-PUT ceiling;
//! * (h) every refusal, and a copy whose source fails partway, leaves the destination exactly as
//!   it was, whether it held an object or not.
//!
//! Beside them: a copy header the signature does not cover is refused `403`, and a copy with a
//! request body is refused rather than stored.
//!
//! It names nothing the fix adds, so on the base tree it compiles and fails by assertion: every
//! copy answers `501` there.

#![forbid(unsafe_code)]
// wall-clock exempt (test crate): SigV4 request dates against a live in-process server use real
// wall time; nothing here mixes clock sources within one asserted lifecycle (#619).
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_smithy_types::date_time::Format;
use aws_smithy_types::DateTime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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

/// The chunk size of every gateway here. A single PUT holds at most 158 chunks, so the ceiling
/// is 158 × 64 KiB = 10,354,688 bytes: two 5 MiB parts, the smallest S3 takes, pass it.
const CHUNK: usize = 64 * 1024;
/// The smallest part S3 takes before the last.
const MIN_PART: usize = 5 * 1024 * 1024;
/// The bucket most legs work in, and a second one to copy into.
const BUCKET: &str = "wyrd-bucket";
const OTHER: &str = "other-bucket";
/// Upper bound on one request: a gateway that never answers fails the test, not hangs it.
const DEADLINE: Duration = Duration::from_secs(60);

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway serving S3 on loopback, with [`BUCKET`] and [`OTHER`] created over S3. The
/// directory is its chunk store: one subdirectory per chunk.
struct Served {
    addr: SocketAddr,
    dir: tempfile::TempDir,
}

async fn start() -> Served {
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway = Arc::new(
        Gateway::new(
            RedbMetadataStore::in_memory().expect("redb"),
            FsChunkStore::open(dir.path()).expect("fs store"),
            MemCoordination::new(),
        )
        .with_chunk_size(CHUNK),
    );
    let mut config = S3Config::new(vec![credentials()]);
    // Leg (a) copies an object a multipart upload published, so the multipart verbs must serve.
    config.multipart_reaper_deployed = true;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        S3Gateway::new(gateway, config)
            .serve(listener)
            .await
            .expect("serve");
    });
    let served = Served { addr, dir };
    for bucket in [BUCKET, OTHER] {
        let reply = served
            .send(Request::new("PUT", &format!("/{bucket}")))
            .await;
        assert_eq!(reply.status, 200, "CreateBucket {bucket}: {}", reply.text());
    }
    served
}

/// One request to sign and send.
#[derive(Clone)]
struct Request {
    method: String,
    path: String,
    query: String,
    /// In `SignedHeaders`: the name, the value signed, and the value sent.
    signed: Vec<(String, String, String)>,
    /// Sent beside the signed ones, outside the signature.
    unsigned: Vec<(String, String)>,
    body: Vec<u8>,
    /// The `x-amz-content-sha256` to claim, or the body's own digest.
    payload_hash: Option<String>,
    /// Whether to send `Content-Length`.
    declare_length: bool,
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
            declare_length: true,
        }
    }

    /// A copy of `source`, as `x-amz-copy-source` spells it, into `path`.
    fn copy(source: &str, path: &str) -> Self {
        Self::new("PUT", path).signed("x-amz-copy-source", source)
    }

    fn query(mut self, query: &str) -> Self {
        self.query = query.to_string();
        self
    }

    fn signed(self, name: &str, value: &str) -> Self {
        self.altered(name, value, value)
    }

    /// Sign `name` with one value and send it with another, as someone on the path can.
    fn altered(mut self, name: &str, signed: &str, sent: &str) -> Self {
        self.signed
            .push((name.to_string(), signed.to_string(), sent.to_string()));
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

    fn without_length(mut self) -> Self {
        self.declare_length = false;
        self
    }

    /// The request head as it goes on the wire, ending in its blank line.
    fn head(&self, addr: SocketAddr) -> String {
        let extra: Vec<(&str, &str)> = self
            .signed
            .iter()
            .map(|(name, signed, _)| (name.as_str(), signed.as_str()))
            .collect();
        let digest = self
            .payload_hash
            .clone()
            .unwrap_or_else(|| sha256_hex(&self.body));
        let signed = sign_with_payload_hash_and_headers(
            &self.method,
            &self.path,
            &self.query,
            &addr.to_string(),
            &format_amz_date(SystemTime::now()),
            &digest,
            &extra,
            &credentials(),
            REGION,
            "s3",
        );
        let target = if self.query.is_empty() {
            self.path.clone()
        } else {
            format!("{}?{}", self.path, self.query)
        };
        let mut head = format!(
            "{} {target} HTTP/1.1\r\nhost: {addr}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
             x-amz-content-sha256: {}\r\nconnection: close\r\n",
            self.method, signed.authorization, signed.amz_date, signed.content_sha256,
        );
        let signed = self.signed.iter().map(|(name, _, sent)| (name, sent));
        let unsigned = self.unsigned.iter().map(|(name, value)| (name, value));
        for (name, value) in signed.chain(unsigned) {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if self.declare_length {
            head.push_str(&format!("content-length: {}\r\n", self.body.len()));
        }
        head.push_str("\r\n");
        head
    }
}

/// One response, its body as far as it arrived, de-chunked.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// Whether the body reached the end its framing marks.
    whole: bool,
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

    /// The length the response declared for its body.
    fn declared(&self) -> Option<usize> {
        self.header("content-length").and_then(|v| v.parse().ok())
    }

    /// The text of the body's first `<name>` element, with the one entity an ETag needs decoded.
    fn element(&self, name: &str) -> Option<String> {
        let text = self.text();
        let (_, rest) = text.split_once(&format!("<{name}>"))?;
        let (value, _) = rest.split_once(&format!("</{name}>"))?;
        Some(value.replace("&quot;", "\""))
    }

    /// Fail unless this is the error `status` with S3 code `code`.
    fn expect_error(&self, status: u16, code: &str, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, Some(code)),
            "{context}: {}",
            self.text()
        );
    }

    /// Fail unless this is a successful copy; answers its `ETag` (quoted) and `LastModified`.
    fn expect_copied(&self, context: &str) -> (String, String) {
        assert_eq!(self.status, 200, "{context}: {}", self.text());
        assert!(
            self.text().contains("<CopyObjectResult"),
            "{context}: the answer is a CopyObjectResult: {}",
            self.text()
        );
        (
            self.element("ETag").expect("the answer names an ETag"),
            self.element("LastModified")
                .expect("the answer names a LastModified"),
        )
    }
}

/// What a client can see of an object: everything a refused copy must leave as it was.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    status: u16,
    etag: Option<String>,
    content_type: Option<String>,
    modified: Option<String>,
    body: Vec<u8>,
}

impl Served {
    /// Send `request` and read its whole answer. A body cut short of its framing fails the test.
    async fn send(&self, request: Request) -> Reply {
        let what = format!("{} {}?{}", request.method, request.path, request.query);
        let reply = self.send_and_read_to_the_end(request).await;
        assert!(reply.whole, "{what}: the whole answer arrived");
        reply
    }

    /// Send `request` and read what the gateway sends until it closes, however far that is.
    async fn send_and_read_to_the_end(&self, request: Request) -> Reply {
        let head = request.head(self.addr);
        let talk = async {
            let mut stream = TcpStream::connect(self.addr).await.expect("connect");
            stream.write_all(head.as_bytes()).await.expect("write head");
            // A gateway that refuses from the head may close before the body is written, and a
            // failed read ends the answer: what arrived before either is the answer.
            let _ = stream.write_all(&request.body).await;
            let mut raw = Vec::new();
            let _ = stream.read_to_end(&mut raw).await;
            raw
        };
        let raw = tokio::time::timeout(DEADLINE, talk)
            .await
            .unwrap_or_else(|_| panic!("no answer within {DEADLINE:?} to {head}"));
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or_else(|| panic!("no response head to {head}"));
        let text = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut lines = text.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse().ok())
            .expect("a status line");
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_string(), value.trim().to_string()))
            .collect();
        let mut reply = Reply {
            status,
            headers,
            body: raw[split + 4..].to_vec(),
            whole: true,
        };
        if reply.header("transfer-encoding").is_some() {
            (reply.body, reply.whole) = dechunk(&reply.body);
        } else if request.method != "HEAD" {
            reply.whole = reply.declared().is_none_or(|n| n == reply.body.len());
        }
        reply
    }

    /// PUT `body` at `path`, declaring `content_type`; answers its ETag, quoted.
    async fn put(&self, path: &str, content_type: Option<&str>, body: &[u8]) -> String {
        let mut request = Request::new("PUT", path).body(body);
        if let Some(content_type) = content_type {
            request = request.unsigned("content-type", content_type);
        }
        let reply = self.send(request).await;
        assert_eq!(reply.status, 200, "PUT {path}: {}", reply.text());
        reply.header("etag").expect("a PUT's ETag").to_string()
    }

    /// Publish `parts` as one object at `path` through a multipart upload; answers its ETag.
    async fn put_multipart(&self, path: &str, content_type: &str, parts: &[&[u8]]) -> String {
        let created = self
            .send(
                Request::new("POST", path)
                    .query("uploads")
                    .unsigned("content-type", content_type),
            )
            .await;
        assert_eq!(created.status, 200, "Create: {}", created.text());
        let id = created.element("UploadId").expect("an upload id");
        let mut complete = String::from("<CompleteMultipartUpload>");
        for (i, part) in parts.iter().enumerate() {
            let number = i + 1;
            let reply = self
                .send(
                    Request::new("PUT", path)
                        .query(&format!("partNumber={number}&uploadId={id}"))
                        .body(part),
                )
                .await;
            assert_eq!(reply.status, 200, "part {number}: {}", reply.text());
            complete.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
                reply.header("etag").expect("a part's ETag")
            ));
        }
        complete.push_str("</CompleteMultipartUpload>");
        let reply = self
            .send(
                Request::new("POST", path)
                    .query(&format!("uploadId={id}"))
                    .body(complete.as_bytes()),
            )
            .await;
        assert_eq!(reply.status, 200, "Complete: {}", reply.text());
        reply.element("ETag").expect("the object's ETag")
    }

    async fn see(&self, path: &str) -> Seen {
        let reply = self.send(Request::new("GET", path)).await;
        let found = reply.status == 200;
        assert!(found || reply.status == 404, "GET {path}: {}", reply.text());
        let header = |name| reply.header(name).map(str::to_string).filter(|_| found);
        Seen {
            status: reply.status,
            etag: header("etag"),
            content_type: header("content-type"),
            modified: header("last-modified"),
            body: if found { reply.body } else { Vec::new() },
        }
    }

    async fn head(&self, path: &str) -> Reply {
        let reply = self.send(Request::new("HEAD", path)).await;
        assert_eq!(reply.status, 200, "HEAD {path}");
        reply
    }

    /// The chunk directories on disk, sorted by chunk id.
    fn chunk_dirs(&self) -> BTreeSet<String> {
        chunk_dirs(self.dir.path())
    }
}

fn chunk_dirs(root: &Path) -> BTreeSet<String> {
    std::fs::read_dir(root)
        .expect("the chunk store's directory")
        .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
        .filter(|name| name.len() == 32 && name.bytes().all(|b| b.is_ascii_hexdigit()))
        .collect()
}

/// The content of an HTTP/1.1 chunked body as far as it arrived, and whether it is whole: each
/// chunk ends in its CRLF, and the zero chunk is followed by the CRLF that ends the body and by
/// nothing else. The gateway sends no trailers and no chunk extensions, so either is not whole.
fn dechunk(mut rest: &[u8]) -> (Vec<u8>, bool) {
    let mut content = Vec::new();
    loop {
        let Some(line) = rest.windows(2).position(|w| w == b"\r\n") else {
            return (content, false);
        };
        let size = std::str::from_utf8(&rest[..line])
            .ok()
            .filter(|size| size.bytes().all(|b| b.is_ascii_hexdigit()))
            .and_then(|size| usize::from_str_radix(size, 16).ok());
        let Some(size) = size else {
            return (content, false);
        };
        rest = &rest[line + 2..];
        if size == 0 {
            return (content, rest == b"\r\n");
        }
        let arrived = rest.len().min(size);
        content.extend_from_slice(&rest[..arrived]);
        // A chunk cut short leaves nothing here, so it fails as a wrong terminator does.
        let Some(next) = rest[arrived..].strip_prefix(b"\r\n") else {
            return (content, false);
        };
        rest = next;
    }
}

/// [`Served::send`] calls an answer whole on [`dechunk`]'s word, so that must not come cheap.
#[test]
fn a_chunked_body_is_whole_only_with_every_terminator() {
    for (raw, content, whole) in [
        ("0\r\n\r\n", "", true),
        (
            "3\r\nabc\r\nA\r\n0123456789\r\n0\r\n\r\n",
            "abc0123456789",
            true,
        ),
        // The CRLF after the zero chunk is missing, or cut, or is something else.
        ("3\r\nabc\r\n0\r\n", "abc", false),
        ("3\r\nabc\r\n0\r\n\r", "abc", false),
        ("3\r\nabc\r\n0\r\nxx", "abc", false),
        ("3\r\nabc\r\n0\r\n\r\nmore", "abc", false),
        // The CRLF after a data chunk is missing, or cut.
        ("3\r\nabcxx0\r\n\r\n", "abc", false),
        ("3\r\nabc\r", "abc", false),
        ("3\r\nabc", "abc", false),
        // The body stops inside a chunk or before one, or a line names no size.
        ("3\r\nab", "ab", false),
        ("3\r\nabc\r\n", "abc", false),
        ("", "", false),
        ("+3\r\nabc\r\n0\r\n\r\n", "", false),
        ("\r\n\r\n", "", false),
    ] {
        assert_eq!(
            dechunk(raw.as_bytes()),
            (content.as_bytes().to_vec(), whole),
            "{raw:?}"
        );
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    crypto::hex(&crypto::sha256(bytes))
}

/// `len` bytes that differ from chunk to chunk and from `seed` to `seed`, so a chunk lost,
/// repeated or out of order reads back wrong.
fn body(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8) ^ ((i / CHUNK) as u8).wrapping_mul(31) ^ seed)
        .collect()
}

/// The instant an `<LastModified>` and a `Last-Modified` header name, in epoch seconds.
fn iso_secs(value: &str) -> i64 {
    DateTime::from_str(value, Format::DateTime)
        .unwrap_or_else(|e| panic!("{value} is an RFC 3339 time: {e}"))
        .secs()
}

fn http_secs(value: &str) -> i64 {
    DateTime::from_str(value, Format::HttpDate)
        .unwrap_or_else(|e| panic!("{value} is an HTTP date: {e}"))
        .secs()
}

/// `path` as `x-amz-copy-source` names it when it needs no encoding.
fn at(bucket: &str, key: &str) -> String {
    format!("/{bucket}/{key}")
}

// ---- (a), (b): a copy and its answer ------------------------------------------------------------

#[tokio::test]
async fn a_copy_reads_back_the_sources_bytes_and_answers_what_head_shows() {
    let served = start().await;
    let several = body(1, 3 * CHUNK + 17);
    let first_part = body(2, MIN_PART);
    let last_part = body(3, 1_000);
    let assembled = [first_part.as_slice(), last_part.as_slice()].concat();

    served
        .put(&at(BUCKET, "empty"), Some("text/plain"), b"")
        .await;
    served
        .put(&at(BUCKET, "several"), Some("image/png"), &several)
        .await;
    let multipart_etag = served
        .put_multipart(
            &at(BUCKET, "assembled"),
            "video/mp4",
            &[&first_part, &last_part],
        )
        .await;

    for (key, content_type, bytes) in [
        ("empty", "text/plain", Vec::new()),
        ("several", "image/png", several),
        ("assembled", "video/mp4", assembled),
    ] {
        let source = at(BUCKET, key);
        let source_before = served.see(&source).await;
        assert_eq!(source_before.body, bytes, "{key}: the source as stored");

        for destination in [at(BUCKET, &format!("copies/{key}")), at(OTHER, key)] {
            let context = format!("{source} to {destination}");
            // Twice: a create, then an overwrite of what the first copy made.
            for round in ["create", "overwrite"] {
                let context = format!("{context}, {round}");
                let reply = served.send(Request::copy(&source, &destination)).await;
                let (etag, modified) = reply.expect_copied(&context);
                assert_eq!(
                    reply.header("content-type"),
                    Some("application/xml"),
                    "{context}"
                );

                let copy = served.see(&destination).await;
                assert_eq!(copy.status, 200, "{context}");
                assert!(copy.body == bytes, "{context}: the source's bytes");
                assert_eq!(copy.content_type.as_deref(), Some(content_type));

                // The ETag is that of a single PUT of these bytes, quoted as PUT quotes it, so
                // it is not a multipart source's.
                assert_eq!(etag, format!("\"{}\"", sha256_hex(&bytes)), "{context}");
                if key == "assembled" {
                    assert_ne!(etag, multipart_etag, "{context}");
                }

                let head = served.head(&destination).await;
                assert_eq!(head.header("etag"), Some(etag.as_str()), "{context}");
                assert_eq!(head.declared(), Some(bytes.len()), "{context}");
                assert_eq!(
                    iso_secs(&modified),
                    http_secs(head.header("last-modified").expect("Last-Modified")),
                    "{context}: the answer and a HEAD name one time"
                );
            }
        }
        assert_eq!(
            served.see(&source).await,
            source_before,
            "{key}: a copy leaves its source as it was"
        );
    }
}

/// The copy owns its bytes, which is what makes `mv` (a copy, then a delete of the source) safe.
/// A DELETE only unlinks the source; its chunks go when they are reclaimed, later. So the test
/// takes them off the disk itself: whatever the copy reads back after that is its own.
#[tokio::test]
async fn a_copy_outlives_its_source() {
    let served = start().await;
    let bytes = body(4, 2 * CHUNK + 5);
    let empty = served.chunk_dirs();
    served
        .put(&at(BUCKET, "from"), Some("text/csv"), &bytes)
        .await;
    let before = served.chunk_dirs();
    let of_the_source: Vec<&String> = before.difference(&empty).collect();
    assert_eq!(of_the_source.len(), 3, "one directory per chunk");
    served
        .send(Request::copy(&at(BUCKET, "from"), &at(BUCKET, "to")))
        .await
        .expect_copied("the copy of a move");
    let written = served.chunk_dirs().difference(&before).count();
    assert_eq!(
        written, 3,
        "the copy wrote chunks of its own, sharing none of the source's"
    );

    let deleted = served
        .send(Request::new("DELETE", &at(BUCKET, "from")))
        .await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());
    assert_eq!(served.see(&at(BUCKET, "from")).await.status, 404);
    for chunk in of_the_source {
        std::fs::remove_dir_all(served.dir.path().join(chunk)).expect("reclaim a source chunk");
    }
    let copy = served.see(&at(BUCKET, "to")).await;
    assert!(
        copy.body == bytes,
        "the copy reads back whole with the source's chunks gone"
    );
    assert_eq!(copy.content_type.as_deref(), Some("text/csv"));
}

/// A stock SDK's CopyObject: it signs what it sends, and reads the answer with its own parser.
#[tokio::test]
async fn a_stock_sdk_copies_and_reads_the_answer() {
    let served = start().await;
    let bytes = body(5, CHUNK + 1);
    served.put(&at(BUCKET, "from"), None, &bytes).await;

    let config = aws_sdk_s3::config::Builder::new()
        .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new(REGION))
        .endpoint_url(format!("http://{}", served.addr))
        .credentials_provider(aws_credential_types::Credentials::new(
            ACCESS_KEY, SECRET_KEY, None, None, "static",
        ))
        .force_path_style(true)
        .http_client(aws_smithy_http_client::Builder::new().build_http())
        .build();
    let client = aws_sdk_s3::Client::from_conf(config);
    let copied = tokio::time::timeout(
        DEADLINE,
        client
            .copy_object()
            .bucket(OTHER)
            .key("to")
            .copy_source(format!("{BUCKET}/from"))
            .send(),
    )
    .await
    .expect("an answer in time")
    .expect("the SDK reads the copy as a success");
    let result = copied.copy_object_result().expect("a CopyObjectResult");
    let head = served.head(&at(OTHER, "to")).await;
    assert_eq!(result.e_tag(), head.header("etag"));
    assert_eq!(
        result.last_modified().map(DateTime::secs),
        head.header("last-modified").map(http_secs)
    );
    assert!(served.see(&at(OTHER, "to")).await.body == bytes);
}

// ---- (c): the metadata directive ----------------------------------------------------------------

#[tokio::test]
async fn the_metadata_directive_decides_the_content_type() {
    let served = start().await;
    let source = at(BUCKET, "typed");
    let bytes = body(6, 100);
    served.put(&source, Some("text/html"), &bytes).await;

    for (directive, declared, want) in [
        (None, None, "text/html"),
        (None, Some("image/gif"), "text/html"),
        (Some("COPY"), None, "text/html"),
        (Some("COPY"), Some("image/gif"), "text/html"),
        (Some("REPLACE"), Some("image/gif"), "image/gif"),
        // What a PUT that declares none reads back as.
        (Some("REPLACE"), None, "application/octet-stream"),
    ] {
        let context = format!("directive {directive:?}, Content-Type {declared:?}");
        let mut request = Request::copy(&source, &at(BUCKET, "typed-copy"));
        if let Some(directive) = directive {
            request = request.signed("x-amz-metadata-directive", directive);
        }
        if let Some(declared) = declared {
            request = request.signed("content-type", declared);
        }
        served.send(request).await.expect_copied(&context);
        let copy = served.see(&at(BUCKET, "typed-copy")).await;
        assert_eq!(copy.content_type.as_deref(), Some(want), "{context}");
        assert_eq!(copy.body, bytes, "{context}");
    }
}

// ---- (d): a copy onto itself --------------------------------------------------------------------

#[tokio::test]
async fn a_copy_onto_itself_needs_replace_however_it_is_spelled() {
    let served = start().await;
    let path = at(BUCKET, "dir/same%20key");
    let bytes = body(7, CHUNK + 9);
    served.put(&path, Some("text/plain"), &bytes).await;
    let before = served.see(&path).await;

    let spellings = [
        "/wyrd-bucket/dir/same%20key",
        "wyrd-bucket/dir/same%20key",
        "wyrd-bucket/dir/%73ame%20key",
        "/%77yrd-bucket/dir%2Fsame%20key",
        "%2Fwyrd-bucket%2Fdir%2Fsame%20key",
    ];
    for spelling in spellings {
        for directive in [None, Some("COPY")] {
            let mut request = Request::copy(spelling, &path).unsigned("content-type", "image/gif");
            if let Some(directive) = directive {
                request = request.signed("x-amz-metadata-directive", directive);
            }
            let context = format!("{spelling} onto itself, directive {directive:?}");
            served
                .send(request)
                .await
                .expect_error(400, "InvalidRequest", &context);
            assert_eq!(served.see(&path).await, before, "{context}");
        }
    }
    for spelling in spellings {
        let request = Request::copy(spelling, &path)
            .signed("x-amz-metadata-directive", "REPLACE")
            .unsigned("content-type", "image/gif");
        let context = format!("{spelling} onto itself with REPLACE");
        served.send(request).await.expect_copied(&context);
        let after = served.see(&path).await;
        assert!(after.body == bytes, "{context}: the bytes are unchanged");
        assert_eq!(
            after.content_type.as_deref(),
            Some("image/gif"),
            "{context}"
        );
    }
}

// ---- (e): how a source is named -----------------------------------------------------------------

/// The source is decoded exactly once, after its query is taken off, and split at its first `/`.
#[tokio::test]
async fn a_source_is_named_by_its_percent_encoded_path() {
    let served = start().await;
    for (n, (stored_at, spellings)) in [
        // `+` is a plus, never a space.
        (
            "/wyrd-bucket/a%2Bb",
            vec!["/wyrd-bucket/a+b", "wyrd-bucket/a%2Bb"],
        ),
        ("/wyrd-bucket/a%20b", vec!["/wyrd-bucket/a%20b"]),
        // An encoded `?` belongs to the key, even before what looks like a version.
        (
            "/wyrd-bucket/q%3FversionId=1",
            vec!["wyrd-bucket/q%3FversionId=1"],
        ),
        // Decoded once: `%2520` names the key `x%20y`.
        ("/wyrd-bucket/x%2520y", vec!["/wyrd-bucket/x%2520y"]),
        (
            "/wyrd-bucket/d/%C3%A9/f",
            vec!["/wyrd-bucket/d/%C3%A9/f", "wyrd-bucket%2Fd%2F%c3%a9%2Ff"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = body(n as u8, 50 + n);
        served.put(stored_at, None, &bytes).await;
        for spelling in spellings {
            let destination = at(OTHER, "named");
            served
                .send(Request::copy(spelling, &destination))
                .await
                .expect_copied(spelling);
            assert_eq!(
                served.see(&destination).await.body,
                bytes,
                "{spelling} names the object stored at {stored_at}"
            );
        }
    }
}

// ---- (f): conditions on the source --------------------------------------------------------------

#[tokio::test]
async fn the_source_conditions_are_honoured_and_fail_as_412() {
    let served = start().await;
    let source = at(BUCKET, "conditional");
    let destination = at(BUCKET, "conditional-copy");
    let bytes = body(8, CHUNK + 3);
    let etag = served.put(&source, Some("text/plain"), &bytes).await;
    let shown = served.head(&source).await;
    let modified = shown.header("last-modified").expect("Last-Modified");
    const LONG_AGO: &str = "Sun, 06 Nov 1994 08:49:37 GMT";
    const OTHER_TAG: &str = "\"0badc0de\"";
    let matches = "x-amz-copy-source-if-match";
    let none_match = "x-amz-copy-source-if-none-match";
    let modified_since = "x-amz-copy-source-if-modified-since";
    let unmodified_since = "x-amz-copy-source-if-unmodified-since";

    let cases: Vec<(Vec<(&str, &str)>, bool)> = vec![
        (vec![(matches, &etag)], true),
        (vec![(matches, OTHER_TAG)], false),
        (vec![(none_match, OTHER_TAG)], true),
        (vec![(none_match, &etag)], false),
        (vec![(modified_since, LONG_AGO)], true),
        (vec![(modified_since, modified)], false),
        (vec![(unmodified_since, modified)], true),
        (vec![(unmodified_since, LONG_AGO)], false),
        // S3 documents both pairs: a match outranks the date beside it, either way.
        (vec![(matches, &etag), (unmodified_since, LONG_AGO)], true),
        (vec![(none_match, &etag), (modified_since, LONG_AGO)], false),
    ];
    for (conditions, holds) in cases {
        let context = format!("{conditions:?}");
        served
            .put(&destination, Some("text/css"), b"the earlier content")
            .await;
        let before = served.see(&destination).await;
        let mut request = Request::copy(&source, &destination);
        for (name, value) in &conditions {
            request = request.signed(name, value);
        }
        let reply = served.send(request).await;
        if holds {
            reply.expect_copied(&context);
            assert!(served.see(&destination).await.body == bytes, "{context}");
        } else {
            reply.expect_error(412, "PreconditionFailed", &context);
            assert_eq!(served.see(&destination).await, before, "{context}");
        }
    }
}

/// A date the gateway cannot read refuses the copy, where a GET would ignore it: ignored, it
/// would let the copy overwrite its destination on a condition nobody judged. That holds for one
/// the client sent malformed, and for one re-spaced on the path, which leaves the signature valid
/// because SigV4 signs a run of whitespace as one space.
#[tokio::test]
async fn a_date_condition_that_cannot_be_read_refuses_the_copy() {
    let served = start().await;
    let source = at(BUCKET, "dated");
    let etag = served.put(&source, Some("text/plain"), b"bytes").await;
    let shown = served.head(&source).await;
    let modified = shown.header("last-modified").expect("Last-Modified");
    let held = at(BUCKET, "held");
    let absent = at(BUCKET, "absent");
    served
        .put(&held, Some("text/css"), b"the earlier content")
        .await;

    // Each date is one its condition fails on, so a copy that ignored it would be a wrong one.
    // The ETag condition is the one that outranks it, and it holds.
    for (name, date, (outranked_by, tag)) in [
        (
            "x-amz-copy-source-if-modified-since",
            modified,
            ("x-amz-copy-source-if-none-match", "\"0badc0de\""),
        ),
        (
            "x-amz-copy-source-if-unmodified-since",
            "Sun, 06 Nov 1994 08:49:37 GMT",
            ("x-amz-copy-source-if-match", etag.as_str()),
        ),
    ] {
        for destination in [&held, &absent] {
            let before = served.see(destination).await;
            assert_eq!(before.status, if *destination == held { 200 } else { 404 });
            let copy = Request::copy(&source, destination);

            let context = format!("{name}: {date}, into {destination}");
            served
                .send(copy.clone().signed(name, date))
                .await
                .expect_error(412, "PreconditionFailed", &context);

            let malformed = [
                "1994-11-06T08:49:37Z",
                "Sun, 6 Nov 1994 08:49:37 GMT",
                "Sun, 06 Nov 1994 08:49:37 +0000",
                "Sun, 06 Nov 1994 08:49:37 UTC",
                "Wed, 30 Feb 1994 08:49:37 GMT",
                "784111777",
                "",
            ];
            let respaced = [
                date.replacen(' ', "  ", 1),
                date.replace(' ', "  "),
                date.replacen(' ', "\t", 1),
            ];
            let mut refused: Vec<(String, Request)> = Vec::new();
            for value in malformed {
                refused.push((format!("{value:?}"), copy.clone().signed(name, value)));
            }
            for sent in &respaced {
                refused.push((
                    format!("{date:?} sent as {sent:?}"),
                    copy.clone().altered(name, date, sent),
                ));
            }
            refused.push((
                "malformed beside a condition that outranks it".to_string(),
                copy.clone()
                    .signed(name, malformed[0])
                    .signed(outranked_by, tag),
            ));
            for (what, request) in refused {
                let context = format!("{name}: {what}, into {destination}");
                served
                    .send(request)
                    .await
                    .expect_error(400, "InvalidArgument", &context);
                assert_eq!(served.see(destination).await, before, "{context}");
            }
        }
    }
}

// ---- (e), (h): refusals leave the destination as it was -----------------------------------------

#[tokio::test]
async fn a_refused_copy_leaves_the_destination_as_it_was() {
    let served = start().await;
    let source = at(BUCKET, "source");
    served
        .put(&source, Some("text/plain"), &body(9, CHUNK + 1))
        .await;
    let versioned = format!("{source}?versionId=3");
    let null_version = format!("{source}?versionId=null");
    let queried = format!("{source}?acl");

    // Each builds its request for the destination path it is given.
    type Refused<'a> = (&'a str, Box<dyn Fn(&str) -> Request + 'a>, u16, &'a str);
    fn named(source: &str) -> Box<dyn Fn(&str) -> Request + '_> {
        Box::new(move |to| Request::copy(source, to))
    }
    let refusals: Vec<Refused> = vec![
        ("no such key", named("/wyrd-bucket/none"), 404, "NoSuchKey"),
        ("no such bucket", named("/absent/k"), 404, "NoSuchBucket"),
        ("a version", named(&versioned), 501, "NotImplemented"),
        (
            "a null version",
            named(&null_version),
            501,
            "NotImplemented",
        ),
        ("another query", named(&queried), 400, "InvalidArgument"),
        ("no key", named("/wyrd-bucket"), 400, "InvalidArgument"),
        (
            "an empty key",
            named("/wyrd-bucket/"),
            400,
            "InvalidArgument",
        ),
        ("no bucket", named("//source"), 400, "InvalidArgument"),
        ("empty", named(""), 400, "InvalidArgument"),
        ("a slash", named("/"), 400, "InvalidArgument"),
        (
            "a bad escape",
            named("/wyrd-bucket/%zz"),
            400,
            "InvalidArgument",
        ),
        (
            "a cut escape",
            named("/wyrd-bucket/a%2"),
            400,
            "InvalidArgument",
        ),
        (
            "not UTF-8",
            named("/wyrd-bucket/%FF"),
            400,
            "InvalidArgument",
        ),
        (
            "a raw space",
            named("/wyrd-bucket/a b"),
            400,
            "InvalidArgument",
        ),
        (
            "an unknown directive",
            Box::new(|to| Request::copy(&source, to).signed("x-amz-metadata-directive", "MERGE")),
            400,
            "InvalidArgument",
        ),
        (
            "a directive in another case",
            Box::new(|to| Request::copy(&source, to).signed("x-amz-metadata-directive", "replace")),
            400,
            "InvalidArgument",
        ),
        (
            "a range of the source, which only UploadPartCopy takes",
            Box::new(|to| {
                Request::copy(&source, to).signed("x-amz-copy-source-range", "bytes=0-9")
            }),
            501,
            "NotImplemented",
        ),
        (
            "a body",
            Box::new(|to| Request::copy(&source, to).body(b"not a copy")),
            400,
            "InvalidRequest",
        ),
        (
            "a large body",
            Box::new(|to| Request::copy(&source, to).body(&body(10, 200_000))),
            400,
            "InvalidRequest",
        ),
        (
            "an unsigned body",
            Box::new(|to| {
                Request::copy(&source, to)
                    .body(b"not a copy")
                    .payload_hash("UNSIGNED-PAYLOAD")
            }),
            400,
            "InvalidRequest",
        ),
        (
            "an empty body signed as another",
            Box::new(|to| Request::copy(&source, to).payload_hash(&sha256_hex(b"other"))),
            400,
            "XAmzContentSHA256Mismatch",
        ),
    ];

    let held = at(BUCKET, "held");
    let absent = at(BUCKET, "absent");
    served
        .put(&held, Some("text/css"), b"the earlier content")
        .await;
    for destination in [&held, &absent] {
        let before = served.see(destination).await;
        assert_eq!(before.status, if *destination == held { 200 } else { 404 });
        for (what, request, status, code) in &refusals {
            let context = format!("{what}, into {destination}");
            served
                .send(request(destination))
                .await
                .expect_error(*status, code, &context);
            assert_eq!(served.see(destination).await, before, "{context}");
        }
    }
}

/// The destination is held to the PUT's own rules, in the PUT's order.
#[tokio::test]
async fn a_destination_a_put_refuses_is_refused_for_a_copy() {
    let served = start().await;
    let source = at(BUCKET, "source");
    served.put(&source, None, b"bytes").await;
    let long_key = "k".repeat(1_025);
    for (path, status, code) in [
        ("/absent/k".to_string(), 404, "NoSuchBucket"),
        ("/wyrd-bucket%2Fa/k".to_string(), 400, "InvalidBucketName"),
        (at(BUCKET, &long_key), 400, "KeyTooLongError"),
        // The bucket name before the key length.
        (format!("/b%2Fa/{long_key}"), 400, "InvalidBucketName"),
    ] {
        served
            .send(Request::copy(&source, &path))
            .await
            .expect_error(status, code, &path);
    }
    assert_eq!(served.see(&at(BUCKET, "a/k")).await.status, 404);
}

/// A copy needs no `Content-Length`: it has no body to declare one for.
#[tokio::test]
async fn a_copy_that_declares_no_length_is_served() {
    let served = start().await;
    served.put(&at(BUCKET, "source"), None, b"bytes").await;
    served
        .send(Request::copy(&at(BUCKET, "source"), &at(BUCKET, "to")).without_length())
        .await
        .expect_copied("no Content-Length");
    assert_eq!(served.see(&at(BUCKET, "to")).await.body, b"bytes");
}

// ---- unsigned copy headers ----------------------------------------------------------------------

/// Anyone on the path can add a header to a signed request. One that turns a PUT into a copy, or
/// changes the copy it makes, is refused when the signature does not cover it, and so is a second
/// value of one it covers, since only the first is signed.
#[tokio::test]
async fn a_copy_header_outside_the_signature_is_refused() {
    let served = start().await;
    let source = at(BUCKET, "source");
    let etag = served.put(&source, Some("text/plain"), b"bytes").await;
    let destination = at(BUCKET, "to");
    served
        .put(&destination, Some("text/css"), b"the earlier content")
        .await;
    let before = served.see(&destination).await;
    const FUTURE: &str = "Fri, 31 Dec 9999 23:59:59 GMT";

    let plain_put = Request::new("PUT", &destination).body(b"an ordinary PUT");
    let copy = Request::copy(&source, &destination);
    for (name, value) in [
        ("x-amz-copy-source-if-match", etag.as_str()),
        ("x-amz-copy-source-if-none-match", "\"0badc0de\""),
        (
            "x-amz-copy-source-if-modified-since",
            "Sun, 06 Nov 1994 08:49:37 GMT",
        ),
        ("x-amz-copy-source-if-unmodified-since", FUTURE),
        ("x-amz-metadata-directive", "REPLACE"),
    ] {
        for (what, request) in [
            ("unsigned", copy.clone().unsigned(name, value)),
            (
                "repeated",
                copy.clone().signed(name, value).unsigned(name, value),
            ),
        ] {
            let context = format!("{name}, {what}");
            let reply = served.send(request).await;
            reply.expect_error(403, "AccessDenied", &context);
            assert_eq!(served.see(&destination).await, before, "{context}");
        }
    }
    for (what, request) in [
        (
            "a source added to a PUT",
            plain_put.clone().unsigned("x-amz-copy-source", &source),
        ),
        (
            "a directive added to a PUT",
            plain_put.unsigned("x-amz-metadata-directive", "REPLACE"),
        ),
        (
            "a second source",
            copy.unsigned("x-amz-copy-source", "/wyrd-bucket/none"),
        ),
    ] {
        let reply = served.send(request).await;
        reply.expect_error(403, "AccessDenied", what);
        assert_eq!(served.see(&destination).await, before, "{what}");
    }
}

// ---- (g): a source over the ceiling -------------------------------------------------------------

/// Two 5 MiB parts are 160 chunks, two more than one flat map holds: a multipart upload publishes
/// them and a single PUT, which a copy is, cannot.
#[tokio::test]
async fn a_source_over_the_single_put_ceiling_is_refused() {
    let served = start().await;
    let source = at(BUCKET, "large");
    let part = body(11, MIN_PART);
    served
        .put_multipart(&source, "video/mp4", &[&part, &part])
        .await;
    let held = at(BUCKET, "held");
    served.put(&held, Some("text/css"), b"earlier").await;
    let chunks = served.chunk_dirs();
    for destination in [held, at(BUCKET, "absent")] {
        let before = served.see(&destination).await;
        served
            .send(Request::copy(&source, &destination))
            .await
            .expect_error(400, "EntityTooLarge", &destination);
        assert_eq!(served.see(&destination).await, before, "{destination}");
    }
    assert_eq!(served.chunk_dirs(), chunks, "refused before any byte moved");
}

// ---- (h): a source that fails partway -----------------------------------------------------------

/// The source's last chunk is gone from disk, all nine fragments of it, so its earlier chunks
/// read and are written to the destination's new version before the copy fails. The answer is the
/// gateway's fault, never the client's, and the destination never sees any of it.
#[tokio::test]
async fn a_copy_whose_source_fails_partway_leaves_the_destination_as_it_was() {
    let served = start().await;
    let held = at(BUCKET, "held");
    let absent = at(BUCKET, "absent");
    served
        .put(&held, Some("text/css"), &body(12, 2 * CHUNK + 1))
        .await;

    let source = at(BUCKET, "source");
    let bytes = body(13, 16 * CHUNK);
    let before_source = served.chunk_dirs();
    served.put(&source, Some("text/plain"), &bytes).await;
    let after_source = served.chunk_dirs();
    // One gateway mints chunk ids in rising order, so the source's last chunk sorts last.
    let added: Vec<&String> = after_source.difference(&before_source).collect();
    assert_eq!(added.len(), 16, "one directory per chunk of the source");
    let last = served.dir.path().join(added[15]);
    assert_eq!(
        std::fs::read_dir(&last).expect("the last chunk").count(),
        9,
        "RS(6,3): losing up to three fragments would only be repaired"
    );
    std::fs::remove_dir_all(&last).expect("lose the source's last chunk");

    // The fixture does what it says: a plain GET delivers the source's first chunk, and then
    // ends short of the length it declared.
    let torn = served
        .send_and_read_to_the_end(Request::new("GET", &source))
        .await;
    assert_eq!(torn.status, 200);
    assert!(!torn.whole, "the source does not read to its end");
    assert_eq!(torn.declared(), Some(bytes.len()));
    assert!(
        (CHUNK..bytes.len()).contains(&torn.body.len()),
        "the source reads partway: {} of {} bytes",
        torn.body.len(),
        bytes.len()
    );
    assert!(
        torn.body[..CHUNK] == bytes[..CHUNK],
        "its first chunk whole"
    );

    for destination in [&held, &absent] {
        let before = served.see(destination).await;
        assert_eq!(before.status, if *destination == held { 200 } else { 404 });
        let chunks = served.chunk_dirs();
        served
            .send(Request::copy(&source, destination))
            .await
            // Too few fragments to rebuild a chunk is `503 ServiceUnavailable` since #464: the
            // gateway cannot tell servers that are down from fragments that are gone, and says
            // the retryable one. Still a `5xx`, the gateway's fault.
            .expect_error(503, "ServiceUnavailable", destination);
        assert!(
            served.chunk_dirs().len() > chunks.len(),
            "{destination}: the copy failed after it had written some of the source"
        );
        assert_eq!(served.see(destination).await, before, "{destination}");
    }
}

/// A condition on the destination is refused, not ignored: ignored, the copy would overwrite the
/// object the client asked to spare.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_with_a_destination_condition_is_refused_and_changes_nothing() {
    let served = start().await;
    for path in [format!("/{BUCKET}/src"), format!("/{BUCKET}/dst")] {
        let reply = served
            .send(Request::new("PUT", &path).body(path.as_bytes()))
            .await;
        assert_eq!(reply.status, 200, "{}", reply.text());
    }
    for (name, value) in [
        ("if-none-match", "*"),
        ("if-match", "\"stale\""),
        ("if-unmodified-since", "Tue, 14 Nov 2023 22:13:19 GMT"),
    ] {
        let copy =
            Request::copy(&format!("/{BUCKET}/src"), &format!("/{BUCKET}/dst")).signed(name, value);
        let reply = served.send(copy).await;
        assert_eq!(reply.status, 501, "{name}: {}", reply.text());
        let left = served
            .send(Request::new("GET", &format!("/{BUCKET}/dst")))
            .await;
        assert_eq!(left.body, format!("/{BUCKET}/dst").as_bytes(), "{name}");
    }
}
