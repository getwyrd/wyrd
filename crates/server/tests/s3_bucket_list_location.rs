//! ListBuckets (`GET /`) and GetBucketLocation (`GET /{bucket}?location`) on the S3 wire
//! surface (#1222, ADR-0046 decision 4), served in-process through `wyrd_server::cli::serve_s3`
//! over a real `Gateway` on a redb store in memory, with signed raw HTTP requests. Every bucket
//! is created over S3 by #1221's CreateBucket, never seeded; the test keeps a handle on the store
//! to read the records the answers must agree with.
//!
//! The legs:
//!
//! * (A) ListBuckets names exactly the buckets created (`ccc`, `aaa`, `bbb`, in that order), sorted
//!   `aaa`, `bbb`, `ccc`, each with the `CreationDate` its record holds, under an `Owner` that is
//!   the same on every call; with no bucket it is a `200` with an empty `Buckets`. A real SDK
//!   reads the same list, and its paginator walks it a page at a time;
//! * (B) objects and a multipart session in the store are never buckets, and `abc` and `abcd`
//!   are listed once each; a listing the store cannot finish, or a record that is not what its
//!   key says, is `500 InternalError`, never a partial or invented list. A stored name no S3
//!   CreateBucket would take is listed as stored when XML can carry it, and is `500
//!   InternalError` when it cannot or is empty, never a malformed document or an empty token;
//! * (C) `max-buckets` and `continuation-token` are never silently ignored: a page of one plus a
//!   token that resumes without loss or repetition, or `501 NotImplemented` naming the parameter;
//!   a token alone gets S3's default page of 10,000; a truncated page whose last name is too long
//!   for its token to be sent back is `500 InternalError`, and the longest name a token carries
//!   is paged past by a real SDK; the service path refuses every key it does not take (a
//!   subresource, a multipart key, a filter, a malformed or repeated page key);
//! * (D) GetBucketLocation names the configured region (empty for `us-east-1`), answers
//!   `404 NoSuchBucket` on an absent bucket, and answers `?%6Cocation` as `?location`; a real
//!   SDK reads the region; a bucket record the store cannot read is `500 InternalError`, never
//!   `404 NoSuchBucket`;
//! * (E) `?acl`, `?policy` and `?versioning` stay `501 NotImplemented` (regression guard);
//! * (F) `location` never outranks another selector: beside a denylisted key it is that key's
//!   `501`, beside a multipart key or ListObjectsV2's `list-type` `400 InvalidArgument`, beside
//!   any other key but `x-id` (one no list names, such as `abac`) `501` naming that key, and on
//!   another method or an object path `501`; no answer in (F) is a location document;
//! * (G) both reads are refused `403` when the request is unsigned, malformed, signed with an
//!   unknown key or a wrong secret, signed for another request, or stale, with no bucket document
//!   and no read of a bucket record before the signature is checked (a regression guard: the
//!   dispatcher authenticates first on the base too).
//!
//! The store hands back a scan of the bucket records in reverse key order, an order its trait
//! allows (`MetadataStore::scan` leaves the order unspecified), so the listing's own sort is what
//! puts the buckets in order. Every response is parsed strictly: its framing must prove the body
//! whole, so a torn answer cannot pass for the expected one. Every exchange is bounded by
//! [`HTTP_TIMEOUT`], the SDK's included. The test imports only symbols the base already has, so on
//! the base every red leg fails by assertion, never by a build error.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{Credentials as SdkCredentials, Region};
use aws_sdk_s3::Client;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_core::{MultipartCreateAnswer, MultipartGateway};
use wyrd_gateway_s3::checksum;
use wyrd_gateway_s3::sigv4::{format_amz_date, sign, Credentials, SignedHeaders};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
/// S3's default region, whose location constraint S3 renders empty.
const US_EAST_1: &str = "us-east-1";
/// Another region, whose location constraint S3 renders by name.
const EU_WEST_1: &str = "eu-west-1";

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

// ---- the store the test keeps a handle on ---------------------------------------------------

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads directly. A scan of the `bucket:` prefix comes back in reverse key
/// order, which the trait allows, so no listing is sorted by the store's accident. Set to fail, it
/// fails every such scan, as a store whose scan passes its cap does, or every read of one
/// `bucket:` record, as a store that cannot be reached does. It counts every read of a `bucket:`
/// record or prefix, so a test can tell whether a request reached the bucket records at all.
#[derive(Clone)]
struct Shared {
    inner: Arc<RedbMetadataStore>,
    fail_bucket_scans: Arc<AtomicBool>,
    fail_bucket_gets: Arc<AtomicBool>,
    bucket_reads: Arc<AtomicUsize>,
}

impl Shared {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            fail_bucket_scans: Arc::new(AtomicBool::new(false)),
            fail_bucket_gets: Arc::new(AtomicBool::new(false)),
            bucket_reads: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// How many reads of a `bucket:` record or prefix the gateway has made so far.
    fn bucket_reads(&self) -> usize {
        self.bucket_reads.load(Ordering::SeqCst)
    }

    fn count_bucket_read(&self, key_or_prefix: &[u8]) {
        if key_or_prefix.starts_with(b"bucket:") {
            self.bucket_reads.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Every record in the store, read straight from redb.
    async fn all_records(&self) -> Vec<(Vec<u8>, Bytes)> {
        self.inner.scan(b"").await.expect("scan the store")
    }

    /// The `bucket:{name}` record's creation time, read straight from redb.
    async fn created_millis(&self, name: &str) -> u64 {
        let bytes = self
            .inner
            .get(format!("bucket:{name}").as_bytes())
            .await
            .expect("read the bucket record")
            .unwrap_or_else(|| panic!("no record for bucket {name}"));
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("the record is JSON");
        assert_eq!(value["name"].as_str(), Some(name), "the record's name");
        value["created_millis"]
            .as_u64()
            .expect("`created_millis` is an unsigned integer")
    }

    /// Write `value` under `key` straight into redb, as a record from outside the S3 surface.
    async fn put_raw(&self, key: &str, value: &str) {
        let batch = WriteBatch::new().put(
            key.as_bytes().to_vec(),
            Bytes::copy_from_slice(value.as_bytes()),
        );
        let outcome = self.inner.commit(batch).await.expect("commit");
        assert_eq!(outcome, CommitOutcome::Committed);
    }

    /// Write a bucket record for each of `names` straight into redb, in one commit, as a restore
    /// or a hand edit would: the two fields [`created_millis`](Self::created_millis) reads off a
    /// record CreateBucket wrote, under the key that names it, with any name, S3's naming rules
    /// unchecked.
    async fn put_buckets(&self, names: &[String]) {
        let mut batch = WriteBatch::new();
        for name in names {
            let record =
                serde_json::json!({ "name": name, "created_millis": 1_700_000_000_000u64 });
            batch = batch.put(
                format!("bucket:{name}").into_bytes(),
                Bytes::from(record.to_string()),
            );
        }
        let outcome = self.inner.commit(batch).await.expect("commit");
        assert_eq!(outcome, CommitOutcome::Committed);
    }
}

#[async_trait]
impl MetadataStore for Shared {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.count_bucket_read(key);
        if key.starts_with(b"bucket:") && self.fail_bucket_gets.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("the test store cannot be read").into());
        }
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.count_bucket_read(prefix);
        if !prefix.starts_with(b"bucket:") {
            return self.inner.scan(prefix).await;
        }
        if self.fail_bucket_scans.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("the test store's scan passed its cap").into());
        }
        let mut records = self.inner.scan(prefix).await?;
        records.reverse();
        Ok(records)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.count_bucket_read(prefix);
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

// ---- the served gateway -----------------------------------------------------------------------

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

type TestGateway = Gateway<Shared, FsChunkStore, MemCoordination>;

/// A gateway serving on loopback over a fresh store, and the test's handles on it.
struct Served {
    addr: SocketAddr,
    /// The region the gateway is configured with, which every request is signed for.
    region: &'static str,
    store: Shared,
    gateway: Arc<TestGateway>,
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway.
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Serve a fresh gateway configured for `region` through `serve_s3`, and wait until it answers.
async fn start_in(region: &'static str) -> Served {
    let store = Shared::new();
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway = Arc::new(Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let serving = Arc::clone(&gateway);
    let server = tokio::spawn(async move {
        serve_s3(
            serving,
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
        gateway,
        server,
        _dir: dir,
    };
    // `serve_s3` recovers the store before it serves: once an object GET is answered, the
    // start-up is done. The object path answers the same on the base and after the fix.
    let probe = served.send("GET", "/probe/no-such-key", "", b"").await;
    assert_eq!(probe.status, 404, "the start-up probe: {}", probe.text());
    served
}

async fn start() -> Served {
    start_in(US_EAST_1).await
}

impl Served {
    /// A stock `aws-sdk-s3` client on this gateway, signing for its region: path-style, static
    /// credentials, plaintext, retries and stalled-stream protection off, and every operation,
    /// each page of a paginator included, bounded at [`HTTP_TIMEOUT`]. Its XML parser reads an
    /// answer as an SDK does, strictly, decoding character references and refusing a character
    /// XML 1.0 cannot carry. Mirrors `s3_multipart_complete.rs::sdk_client`.
    fn sdk(&self) -> Client {
        let timeouts = TimeoutConfig::builder()
            .operation_timeout(HTTP_TIMEOUT)
            .build();
        let config =
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .region(Region::new(self.region))
                .endpoint_url(format!("http://{}", self.addr))
                .credentials_provider(SdkCredentials::new(
                    ACCESS_KEY, SECRET_KEY, None, None, "static",
                ))
                .http_client(aws_smithy_http_client::Builder::new().build_http())
                .force_path_style(true)
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                .stalled_stream_protection(
                    aws_sdk_s3::config::StalledStreamProtectionConfig::disabled(),
                )
                .timeout_config(timeouts)
                .build();
        Client::from_conf(config)
    }

    /// Every bucket name an SDK's ListBuckets paginator collects with pages of `page_size`, page
    /// by page, or the first page it could not get.
    async fn sdk_pages(&self, page_size: i32) -> std::result::Result<Vec<Vec<String>>, String> {
        let mut pages = self
            .sdk()
            .list_buckets()
            .into_paginator()
            .page_size(page_size)
            .send();
        let mut names = Vec::new();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| format!("{e:?}"))?;
            names.push(
                page.buckets()
                    .iter()
                    .map(|bucket| bucket.name().unwrap_or_default().to_string())
                    .collect(),
            );
            assert!(names.len() <= 100, "the paginator does not stop: {names:?}");
        }
        Ok(names)
    }

    /// Create `name` over S3 (#1221's CreateBucket), in this gateway's region.
    async fn create(&self, name: &str) {
        let body = if self.region == US_EAST_1 {
            String::new()
        } else {
            format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
                self.region
            )
        };
        let reply = self
            .send("PUT", &format!("/{name}"), "", body.as_bytes())
            .await;
        reply.expect(200, None, &format!("create bucket {name}"));
    }

    async fn get(&self, path: &str, query: &str) -> Reply {
        self.send("GET", path, query, b"").await
    }

    /// Send one SigV4-signed `method` on `path` with `query` and `body`, and read and strictly
    /// parse the whole response.
    async fn send(&self, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
        let signed = sign(
            method,
            path,
            query,
            &self.addr.to_string(),
            &amz_date(),
            body,
            &credentials(),
            self.region,
            "s3",
        );
        let length = body.len().to_string();
        let head = head(
            self.addr,
            method,
            path,
            query,
            &signed,
            &[("content-length", &length)],
        );
        let raw = exchange(self.addr, &head, body).await;
        parse_response(&raw, method == "HEAD").unwrap_or_else(|e| {
            panic!(
                "{method} {path}?{query}: {e}\nraw response: {}",
                String::from_utf8_lossy(&raw)
            )
        })
    }

    /// Send a bodiless GET on `path` with `query`, authenticated as `forgery` says, never as a
    /// client holding the gateway's credentials would, and read and strictly parse the response.
    async fn send_forged(&self, path: &str, query: &str, forgery: Forgery) -> Reply {
        let host = self.addr.to_string();
        let sign_as = |method: &str, date: &str, credentials: &Credentials| {
            sign(
                method,
                path,
                query,
                &host,
                date,
                b"",
                credentials,
                self.region,
                "s3",
            )
        };
        let wrong = |access_key_id: &str, secret_access_key: &str| Credentials {
            access_key_id: access_key_id.to_string(),
            secret_access_key: secret_access_key.to_string(),
        };
        let signed = match forgery {
            Forgery::Unsigned => None,
            Forgery::Malformed => {
                let mut signed = sign_as("GET", &amz_date(), &credentials());
                signed.authorization = "AWS4-HMAC-SHA256 Credential=, Signature=00".to_string();
                Some(signed)
            }
            Forgery::UnknownKey => Some(sign_as(
                "GET",
                &amz_date(),
                &wrong("AKIDNOTAKEYTHISGATEWAYHOLDS", SECRET_KEY),
            )),
            Forgery::WrongSecret => Some(sign_as(
                "GET",
                &amz_date(),
                &wrong(ACCESS_KEY, "not-the-secret-this-gateway-holds"),
            )),
            Forgery::OtherRequest => Some(sign_as("HEAD", &amz_date(), &credentials())),
            Forgery::Stale => Some(sign_as("GET", &stale_amz_date(), &credentials())),
        };
        let target = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        let mut head = format!(
            "GET {target} HTTP/1.1\r\nhost: {host}\r\ncontent-length: 0\r\nconnection: close\r\n"
        );
        if let Some(signed) = signed {
            head.push_str(&format!(
                "authorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n",
                signed.authorization, signed.amz_date, signed.content_sha256,
            ));
        }
        head.push_str("\r\n");
        let raw = exchange(self.addr, &head, b"").await;
        parse_response(&raw, false).unwrap_or_else(|e| {
            panic!(
                "{forgery:?} GET {target}: {e}\nraw response: {}",
                String::from_utf8_lossy(&raw)
            )
        })
    }
}

/// How (G) authenticates a request that must be refused.
#[derive(Clone, Copy, Debug)]
enum Forgery {
    /// No `Authorization` header and no SigV4 header at all: an anonymous request.
    Unsigned,
    /// An `Authorization` header SigV4's grammar does not take.
    Malformed,
    /// Signed with an access key id the gateway does not hold.
    UnknownKey,
    /// Signed with the gateway's access key id and a secret that is not its.
    WrongSecret,
    /// Signed correctly for another request (a HEAD of the same target), then sent as a GET.
    OtherRequest,
    /// Signed correctly, an hour ago: outside SigV4's freshness window.
    Stale,
}

impl Forgery {
    const ALL: [Forgery; 6] = [
        Forgery::Unsigned,
        Forgery::Malformed,
        Forgery::UnknownKey,
        Forgery::WrongSecret,
        Forgery::OtherRequest,
        Forgery::Stale,
    ];

    /// The S3 code the gateway refuses this request with.
    fn code(self) -> &'static str {
        match self {
            Forgery::Unsigned => "AccessDenied",
            Forgery::Malformed => "AuthorizationHeaderMalformed",
            Forgery::UnknownKey => "InvalidAccessKeyId",
            Forgery::WrongSecret | Forgery::OtherRequest => "SignatureDoesNotMatch",
            Forgery::Stale => "RequestTimeTooSkewed",
        }
    }
}

// ---- the answers ------------------------------------------------------------------------------

struct Reply {
    status: u16,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The text of the body's first `<name>` element, if any.
    fn element(&self, name: &str) -> Option<String> {
        element(&self.text(), name)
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

    /// Whether the body is a GetBucketLocation or ListBuckets document.
    fn is_bucket_document(&self) -> bool {
        let text = self.text();
        text.contains("<LocationConstraint") || text.contains("<ListAllMyBucketsResult")
    }
}

/// The text of `text`'s first `<name>` element, if any.
fn element(text: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let start = text.find(&open)? + open.len();
    let end = start + text[start..].find(&close)?;
    Some(text[start..end].to_string())
}

/// One `<Bucket>` of a `ListAllMyBucketsResult`.
#[derive(Debug, PartialEq, Eq)]
struct Listed {
    name: String,
    creation_date: Option<String>,
}

/// A `200` ListBuckets answer, read strictly: its root, its `Owner`'s `ID`, its buckets in
/// document order, and its `ContinuationToken`, if any.
struct Listing {
    owner: String,
    buckets: Vec<Listed>,
    token: Option<String>,
}

impl Listing {
    fn names(&self) -> Vec<&str> {
        self.buckets.iter().map(|b| b.name.as_str()).collect()
    }
}

fn listing(reply: &Reply, context: &str) -> Listing {
    reply.expect(200, None, context);
    let text = reply.text();
    assert!(
        text.contains("<ListAllMyBucketsResult"),
        "{context}: not a ListAllMyBucketsResult: {text}"
    );
    let owner = element(&text, "Owner")
        .and_then(|owner| element(&owner, "ID"))
        .unwrap_or_else(|| panic!("{context}: no <Owner><ID>: {text}"));
    let section = if text.contains("<Buckets/>") {
        String::new()
    } else {
        element(&text, "Buckets").unwrap_or_else(|| panic!("{context}: no <Buckets>: {text}"))
    };
    let mut buckets = Vec::new();
    let mut rest = section.as_str();
    while let Some(start) = rest.find("<Bucket>") {
        let after = &rest[start + "<Bucket>".len()..];
        let end = after
            .find("</Bucket>")
            .unwrap_or_else(|| panic!("{context}: an unclosed <Bucket>: {text}"));
        let one = &after[..end];
        buckets.push(Listed {
            name: element(one, "Name").unwrap_or_else(|| panic!("{context}: no <Name>: {one}")),
            creation_date: element(one, "CreationDate"),
        });
        rest = &after[end + "</Bucket>".len()..];
    }
    Listing {
        owner,
        buckets,
        token: element(&text, "ContinuationToken"),
    }
}

/// The `LocationConstraint` of a `200` GetBucketLocation answer: the element's text, which is
/// empty for `us-east-1`.
fn location(reply: &Reply, context: &str) -> String {
    reply.expect(200, None, context);
    let text = reply.text();
    let start = text
        .find("<LocationConstraint")
        .unwrap_or_else(|| panic!("{context}: not a LocationConstraint document: {text}"));
    let rest = &text[start..];
    let open_end = rest.find('>').expect("the element's start tag ends");
    if rest[..open_end].ends_with('/') {
        return String::new();
    }
    let inner = &rest[open_end + 1..];
    let close = inner
        .find("</LocationConstraint>")
        .unwrap_or_else(|| panic!("{context}: an unclosed LocationConstraint: {text}"));
    inner[..close].to_string()
}

/// `epoch_millis` as the RFC 3339 instant S3 renders a `CreationDate` in, to the whole second.
fn rfc3339(epoch_millis: u64) -> String {
    let secs = epoch_millis / 1_000;
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    // Howard Hinnant's civil-from-days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.000Z",
        sod / 3_600,
        (sod % 3_600) / 60,
        sod % 60
    )
}

/// `value` percent-encoded for a query string: everything but RFC 3986's unreserved characters.
fn query_encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

// ---- the wire -------------------------------------------------------------------------------

fn amz_date() -> String {
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now)
}

/// A SigV4 request date an hour old, outside the 15-minute window the gateway accepts.
fn stale_amz_date() -> String {
    // wall-clock exempt (test crate): as `amz_date`, the real clock the gateway checks a
    // signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now - Duration::from_secs(60 * 60))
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

/// Write `head` and `body` to a fresh connection and read every byte the server sends before it
/// closes. Bounded: a server that never closes fails the test instead of hanging it.
async fn exchange(addr: SocketAddr, head: &str, body: &[u8]) -> Vec<u8> {
    let talk = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(head.as_bytes()).await.expect("write head");
        stream.write_all(body).await.expect("write body");
        let mut raw = Vec::new();
        let _ = stream.read_to_end(&mut raw).await;
        raw
    };
    tokio::time::timeout(HTTP_TIMEOUT, talk)
        .await
        .unwrap_or_else(|_| panic!("no end of the response within {HTTP_TIMEOUT:?}: {head}"))
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A HEAD,
/// `204` or `304` has no body at all. The rules of `s3_bucket_create_head.rs`'s parser; a test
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
    Ok(Reply { status, body })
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

// ---- the legs -------------------------------------------------------------------------------

/// (A) With no bucket, ListBuckets is a `200` with an empty `Buckets`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_no_buckets_lists_empty() {
    let served = start().await;
    let listed = listing(&served.get("/", "").await, "(A) no buckets");
    assert!(
        listed.buckets.is_empty(),
        "(A) no buckets: {:?}",
        listed.buckets
    );
    assert!(listed.token.is_none(), "(A) no buckets: no token");
    assert!(!listed.owner.is_empty(), "(A) the owner has an ID");
}

/// (A) Buckets created `ccc`, `aaa`, `bbb` list sorted, each with its record's creation time,
/// under one owner on every call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_buckets_list_sorted_with_their_creation_dates() {
    let served = start().await;
    for name in ["ccc", "aaa", "bbb"] {
        served.create(name).await;
    }
    let first = listing(&served.get("/", "").await, "(A) first call");
    assert_eq!(first.names(), ["aaa", "bbb", "ccc"], "(A) sorted by name");
    assert!(first.token.is_none(), "(A) one page: no token");
    for bucket in &first.buckets {
        let created = served.store.created_millis(&bucket.name).await;
        assert_eq!(
            bucket.creation_date.as_deref(),
            Some(rfc3339(created).as_str()),
            "(A) {}'s CreationDate is its record's",
            bucket.name
        );
    }
    let second = listing(&served.get("/", "").await, "(A) second call");
    assert_eq!(second.names(), first.names(), "(A) the same list again");
    assert_eq!(
        second.owner, first.owner,
        "(A) the owner is the same on every call"
    );
    assert!(!first.owner.is_empty(), "(A) the owner has an ID");
}

/// (A) A real SDK parses the same listing, dates included, and its paginator walks it a page of
/// one at a time, to the end, without loss or repetition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_a_real_sdk_reads_the_listing_page_by_page() {
    let served = start().await;
    for name in ["ccc", "aaa", "bbb"] {
        served.create(name).await;
    }
    let listed = served
        .sdk()
        .list_buckets()
        .send()
        .await
        .expect("(A) the SDK's ListBuckets");
    let names: Vec<&str> = listed
        .buckets()
        .iter()
        .map(|bucket| bucket.name().unwrap_or_default())
        .collect();
    assert_eq!(
        names,
        ["aaa", "bbb", "ccc"],
        "(A) the SDK reads them sorted"
    );
    for bucket in listed.buckets() {
        let name = bucket.name().unwrap_or_default();
        let created = served.store.created_millis(name).await;
        let read = bucket
            .creation_date()
            .unwrap_or_else(|| panic!("(A) {name} has a CreationDate"));
        assert_eq!(
            read.secs(),
            i64::try_from(created / 1_000).expect("a creation time in range"),
            "(A) {name}'s CreationDate is its record's, to the second"
        );
    }
    assert!(
        listed.continuation_token().is_none(),
        "(A) one page: no token"
    );
    assert!(
        listed.owner().and_then(|owner| owner.id()).is_some(),
        "(A) the SDK reads an owner ID"
    );
    let pages = served.sdk_pages(1).await.expect("(A) the SDK's pages");
    assert_eq!(
        pages,
        [["aaa"], ["bbb"], ["ccc"]],
        "(A) the SDK's paginator, one bucket a page"
    );
}

/// (B) Objects and a multipart session are never buckets, and a bucket whose name is a prefix of
/// another's is listed once, beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_only_bucket_records_are_buckets() {
    let served = start().await;
    served.create("abc").await;
    served.create("abcd").await;
    for path in ["/abc/object", "/abc/nested/key", "/abcd/x"] {
        let put = served.send("PUT", path, "", b"bytes").await;
        put.expect(200, None, &format!("(B) PUT {path}"));
    }
    let before = served.store.all_records().await.len();
    let created = served
        .gateway
        .create_multipart_upload("abc", "upload/key", None)
        .await
        .expect("create a multipart upload");
    assert!(
        matches!(created, MultipartCreateAnswer::Created { .. }),
        "(B) the multipart session was created: {created:?}"
    );
    // The fixture holds what must not be listed: records beside the two bucket records, the
    // multipart session's among them.
    let records = served.store.all_records().await;
    assert!(
        records.len() > before,
        "(B) the multipart session wrote records"
    );
    let others = records
        .iter()
        .filter(|(key, _)| !key.starts_with(b"bucket:"))
        .count();
    assert!(
        others > 0,
        "(B) the store holds records that are not buckets"
    );
    let listed = listing(&served.get("/", "").await, "(B)");
    assert_eq!(
        listed.names(),
        ["abc", "abcd"],
        "(B) exactly the buckets, once each"
    );
}

/// (B) A listing the store cannot finish is an error, never a partial or empty list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_listing_the_store_cannot_finish_is_an_internal_error() {
    let served = start().await;
    served.create("aaa").await;
    served.store.fail_bucket_scans.store(true, Ordering::SeqCst);
    let reply = served.get("/", "").await;
    reply.expect(500, Some("InternalError"), "(B) the scan failed");
    assert!(
        !reply.is_bucket_document(),
        "(B) no listing: {}",
        reply.text()
    );
}

/// (B) A record that is not what its key says fails the listing: it is neither listed under
/// either name nor skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_record_unlike_its_key_is_an_internal_error() {
    let served = start().await;
    served.create("aaa").await;
    served
        .store
        .put_raw("bucket:zzz", r#"{"name":"yyy","created_millis":0}"#)
        .await;
    let reply = served.get("/", "").await;
    reply.expect(
        500,
        Some("InternalError"),
        "(B) a record naming another bucket",
    );
    assert!(
        !reply.is_bucket_document(),
        "(B) no listing: {}",
        reply.text()
    );
}

/// (B) A stored name S3's naming rules forbid, written outside the S3 surface, is listed as it is
/// stored when XML can carry it: escaped so an SDK reads back exactly that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_stored_name_xml_can_carry_reads_back_as_stored() {
    let served = start().await;
    served.create("aaa").await;
    let stored = ["a&b", "c<d>\"e'", "cr\rlf\ttab"];
    served.store.put_buckets(&stored.map(str::to_string)).await;
    let listed = served
        .sdk()
        .list_buckets()
        .send()
        .await
        .expect("(B) the SDK's ListBuckets parses the listing");
    let names: Vec<&str> = listed
        .buckets()
        .iter()
        .map(|bucket| bucket.name().unwrap_or_default())
        .collect();
    assert_eq!(
        names,
        ["a&b", "aaa", "c<d>\"e'", "cr\rlf\ttab"],
        "(B) every name reads back as stored, in name order"
    );
}

/// (B) A stored name no ListBuckets page can carry, one holding a character XML 1.0 cannot carry
/// or the empty one, fails the page that would name it: never a `200` an SDK cannot parse, never
/// the bucket left out, and never a page that ends in an empty token, which an SDK reads as the
/// last page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_stored_name_no_page_can_carry_is_an_internal_error() {
    for stored in ["a\u{1}b", ""] {
        let served = start().await;
        served.create("aaa").await;
        served.create("bbb").await;
        served.store.put_buckets(&[stored.to_string()]).await;
        let context = format!("(B) a bucket named {stored:?}");
        for query in ["", "max-buckets=1"] {
            let reply = served.get("/", query).await;
            reply.expect(500, Some("InternalError"), &format!("{context}, ?{query}"));
            assert!(
                !reply.is_bucket_document() && !reply.body.contains(&0x01),
                "{context}, ?{query}: {}",
                reply.text()
            );
        }
        let pages = served.sdk_pages(1).await;
        assert!(
            pages.is_err(),
            "{context}: the SDK's paginator ends in an error, never in a short list: {pages:?}"
        );
    }
}

/// (C) `max-buckets` and `continuation-token` are served or refused, never ignored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_paging_parameters_are_never_silently_ignored() {
    let served = start().await;
    for name in ["aaa", "bbb", "ccc"] {
        served.create(name).await;
    }
    let first = served.get("/", "max-buckets=1").await;
    if first.status == 501 {
        first.expect(501, Some("NotImplemented"), "(C) max-buckets refused");
        assert!(
            first.text().contains("max-buckets"),
            "(C) the refusal names max-buckets: {}",
            first.text()
        );
        let token = served.get("/", "continuation-token=YWFh").await;
        token.expect(
            501,
            Some("NotImplemented"),
            "(C) continuation-token refused",
        );
        assert!(
            token.text().contains("continuation-token"),
            "(C) the refusal names continuation-token: {}",
            token.text()
        );
        return;
    }
    // Served: walk every page, one bucket each, following the tokens.
    let mut page = listing(&first, "(C) page 1");
    let mut seen = Vec::new();
    let mut pages = 1;
    loop {
        assert_eq!(page.buckets.len(), 1, "(C) page {pages} holds one bucket");
        seen.extend(page.names().into_iter().map(str::to_string));
        let Some(token) = page.token.take() else {
            break;
        };
        assert!(pages < 3, "(C) a page after the last bucket: token {token}");
        pages += 1;
        let query = format!("continuation-token={}&max-buckets=1", query_encode(&token));
        page = listing(&served.get("/", &query).await, &format!("(C) page {pages}"));
    }
    assert_eq!(seen, ["aaa", "bbb", "ccc"], "(C) no loss, no repetition");
    // A token alone resumes too, to the end.
    let first = listing(&served.get("/", "max-buckets=1").await, "(C) again");
    let token = first.token.expect("(C) a token after the first page");
    let rest = listing(
        &served
            .get("/", &format!("continuation-token={}", query_encode(&token)))
            .await,
        "(C) token alone",
    );
    assert_eq!(
        rest.names(),
        ["bbb", "ccc"],
        "(C) the token resumes after aaa"
    );
    // A token this gateway cannot have issued is never read as "from the top".
    let bogus = served.get("/", "continuation-token=not%20a%20token").await;
    assert!(
        matches!(bogus.status, 400 | 501),
        "(C) a bogus token is refused: {} {}",
        bogus.status,
        bogus.text()
    );
    assert!(!bogus.is_bucket_document(), "(C) {}", bogus.text());
}

/// (C) A request that resumes from a token without a `max-buckets` gets S3's default page of
/// 10,000 and a token past it, never the whole rest of the list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_token_alone_gets_a_page_of_ten_thousand() {
    const BUCKETS: usize = 10_002;
    let served = start().await;
    let all: Vec<String> = (0..BUCKETS).map(|i| format!("b{i:05}")).collect();
    served.store.put_buckets(&all).await;
    let first = listing(
        &served.get("/", "max-buckets=1").await,
        "(C) the first page",
    );
    assert_eq!(first.names(), [all[0].as_str()], "(C) the first page");
    let token = first
        .token
        .clone()
        .expect("(C) a token after the first page");
    let second = listing(
        &served
            .get("/", &format!("continuation-token={}", query_encode(&token)))
            .await,
        "(C) a token alone",
    );
    assert_eq!(
        second.buckets.len(),
        10_000,
        "(C) a token alone gets a page of 10,000"
    );
    let token = second
        .token
        .clone()
        .expect("(C) a token after a page of 10,000 with one bucket left");
    let third = listing(
        &served
            .get("/", &format!("continuation-token={}", query_encode(&token)))
            .await,
        "(C) the last page",
    );
    assert!(third.token.is_none(), "(C) the last page has no token");
    let seen: Vec<&str> = [first.names(), second.names(), third.names()].concat();
    assert_eq!(seen, all, "(C) every bucket once, in order");
}

/// (C) Every truncated page a client receives can be resumed by following its token, or is
/// refused. The token carries the page's last name, and it must fit the next request's query
/// string, so a name longer than 1,024 bytes (the longest name S3 itself takes in a query
/// string), written outside the S3 surface as a restore or a hand edit would, cannot end a
/// truncated page: that page is `500 InternalError`, never a `200` whose token a client cannot
/// send back. The longest name a token carries ends a page whose token the real SDK's paginator
/// follows to the next bucket. An over-long name is still listed on any page it does not end,
/// and by a request that does not page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_page_no_token_can_resume_after_is_refused() {
    let longest = "a".repeat(1_024);
    let too_long = "b".repeat(1_025);
    let huge = "c".repeat(50_000);

    // The longest name a token carries: the SDK follows its token to the next bucket.
    let served = start().await;
    served.create("zzz").await;
    served
        .store
        .put_buckets(std::slice::from_ref(&longest))
        .await;
    let pages = served.sdk_pages(1).await.expect("(C) the SDK's pages");
    assert_eq!(
        pages,
        [[longest.as_str()], ["zzz"]],
        "(C) the SDK pages past a 1,024-byte name"
    );
    let first = listing(
        &served.get("/", "max-buckets=1").await,
        "(C) a page ending at a 1,024-byte name",
    );
    let token = first.token.expect("(C) a token after the 1,024-byte name");
    let rest = listing(
        &served
            .get(
                "/",
                &format!("continuation-token={}&max-buckets=1", query_encode(&token)),
            )
            .await,
        "(C) resumed after the 1,024-byte name",
    );
    assert_eq!(
        (rest.names(), rest.token.as_deref()),
        (vec!["zzz"], None),
        "(C) the token resumes"
    );
    drop(served);

    // Past it: the pages that would end at a 1,025-byte or a 50,000-byte name are refused.
    let served = start().await;
    served.create("zzz").await;
    served
        .store
        .put_buckets(&[longest.clone(), too_long.clone(), huge.clone()])
        .await;
    let all = [longest.as_str(), too_long.as_str(), huge.as_str(), "zzz"];
    for (query, ends_at) in [
        ("max-buckets=2".to_string(), "the 1,025-byte name"),
        ("max-buckets=3".to_string(), "the 50,000-byte name"),
        (
            format!("continuation-token={}&max-buckets=1", query_encode(&token)),
            "the 1,025-byte name, resumed",
        ),
        (
            format!("continuation-token={}&max-buckets=2", query_encode(&token)),
            "the 50,000-byte name, resumed",
        ),
    ] {
        let context = format!("(C) a page ending at {ends_at}");
        let reply = served.get("/", &query).await;
        reply.expect(500, Some("InternalError"), &context);
        assert!(!reply.is_bucket_document(), "{context}: {}", reply.text());
    }
    let pages = served.sdk_pages(1).await;
    assert!(
        matches!(&pages, Err(why) if why.contains("InternalError")),
        "(C) the SDK's paginator ends in the refusal, never in a short list: {pages:?}"
    );
    // A page those names do not end is served, and so is every request that does not page.
    let one = listing(&served.get("/", "max-buckets=1").await, "(C) page of one");
    assert_eq!(one.names(), [longest.as_str()], "(C) page of one");
    assert!(one.token.is_some(), "(C) page of one carries its token");
    for query in ["max-buckets=4", ""] {
        let whole = listing(&served.get("/", query).await, &format!("(C) ?{query}"));
        assert_eq!(whole.names(), all, "(C) ?{query}: every bucket");
        assert!(whole.token.is_none(), "(C) ?{query}: one page, no token");
    }
    let listed = served
        .sdk()
        .list_buckets()
        .send()
        .await
        .expect("(C) the SDK's unpaged ListBuckets");
    let names: Vec<&str> = listed
        .buckets()
        .iter()
        .map(|bucket| bucket.name().unwrap_or_default())
        .collect();
    assert_eq!(names, all, "(C) the SDK reads every bucket");
    // A token naming a name past the bound is one this gateway never issues.
    let forged = checksum::base64_encode(too_long.as_bytes());
    let reply = served
        .get(
            "/",
            &format!("continuation-token={}", query_encode(&forged)),
        )
        .await;
    reply.expect(
        400,
        Some("InvalidArgument"),
        "(C) a token past the bound is refused",
    );
}

/// (C) The service path refuses every key it does not take: a subresource, `location` and a
/// multipart key as the classifier answers them anywhere, an unimplemented filter `501` naming
/// it, and a malformed or repeated page key `400`. None is answered with the listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_the_service_path_refuses_what_it_does_not_take() {
    let served = start().await;
    served.create("aaa").await;
    served.create("bbb").await;
    // (query, status, code, a word the message must name)
    let cases: [(&str, u16, &str, &str); 17] = [
        ("acl", 501, "NotImplemented", "acl"),
        ("%61cl", 501, "NotImplemented", "acl"),
        ("location", 501, "NotImplemented", "location"),
        ("%6Cocation", 501, "NotImplemented", "location"),
        ("uploads", 400, "InvalidArgument", "uploads"),
        ("uploadId=u", 400, "InvalidArgument", "uploadId"),
        ("prefix=a", 501, "NotImplemented", "prefix"),
        ("prefix=", 501, "NotImplemented", "prefix"),
        (
            "bucket-region=us-east-1",
            501,
            "NotImplemented",
            "bucket-region",
        ),
        ("max-buckets=0", 400, "InvalidArgument", "max-buckets"),
        ("max-buckets=10001", 400, "InvalidArgument", "max-buckets"),
        ("max-buckets=%2B1", 400, "InvalidArgument", "max-buckets"),
        ("max-buckets=01", 400, "InvalidArgument", "max-buckets"),
        (
            "max-buckets=1&max-buckets=2",
            400,
            "InvalidArgument",
            "max-buckets",
        ),
        (
            "continuation-token=",
            400,
            "InvalidArgument",
            "continuation-token",
        ),
        (
            "continuation-token=not%20a%20token",
            400,
            "InvalidArgument",
            "continuation-token",
        ),
        (
            "continuation-token=YWFh&continuation-token=YmJi",
            400,
            "InvalidArgument",
            "continuation-token",
        ),
    ];
    for (query, status, code, named) in cases {
        let context = format!("(C) GET /?{query}");
        let reply = served.get("/", query).await;
        reply.expect(status, Some(code), &context);
        let message = reply.element("Message").unwrap_or_default();
        assert!(
            message.contains(named),
            "{context}: the message names `{named}`: {message}"
        );
        assert!(!reply.is_bucket_document(), "{context}: {}", reply.text());
    }
}

/// (D) GetBucketLocation in `us-east-1`: an empty constraint, the encoded key alike, and
/// `NoSuchBucket` on an absent bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_location_in_us_east_1_is_empty() {
    let served = start().await;
    served.create("aaa").await;
    let plain = served.get("/aaa", "location").await;
    assert_eq!(
        location(&plain, "(D) ?location"),
        "",
        "(D) us-east-1 is empty"
    );
    let encoded = served.get("/aaa", "%6Cocation").await;
    assert_eq!(
        location(&encoded, "(D) ?%6Cocation"),
        "",
        "(D) the encoded key is the same request"
    );
    let slash = served.get("/aaa/", "location").await;
    assert_eq!(location(&slash, "(D) /aaa/?location"), "");
    let absent = served.get("/zzz", "location").await;
    absent.expect(404, Some("NoSuchBucket"), "(D) an absent bucket");
    let absent = served.get("/zzz", "%6Cocation").await;
    absent.expect(404, Some("NoSuchBucket"), "(D) an absent bucket, encoded");
}

/// (D) GetBucketLocation elsewhere names the configured region.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_location_names_the_configured_region() {
    let served = start_in(EU_WEST_1).await;
    served.create("aaa").await;
    let reply = served.get("/aaa", "location").await;
    assert_eq!(location(&reply, "(D) eu-west-1"), EU_WEST_1);
    let absent = served.get("/zzz", "location").await;
    absent.expect(404, Some("NoSuchBucket"), "(D) an absent bucket");
}

/// (D) A real SDK reads the location: the configured region by name, and no constraint for
/// `us-east-1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_real_sdk_reads_the_location() {
    for (region, expected) in [(EU_WEST_1, EU_WEST_1), (US_EAST_1, "")] {
        let served = start_in(region).await;
        served.create("aaa").await;
        let read = served
            .sdk()
            .get_bucket_location()
            .bucket("aaa")
            .send()
            .await
            .unwrap_or_else(|e| panic!("(D) the SDK's GetBucketLocation in {region}: {e:?}"));
        assert_eq!(
            read.location_constraint().map_or("", |c| c.as_str()),
            expected,
            "(D) the SDK reads the location in {region}"
        );
    }
}

/// (D) A bucket record the store cannot read is an error, never `NoSuchBucket`: the client must
/// not be told an existing bucket is absent, nor an absent one, while the store cannot say.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_location_the_store_cannot_read_is_an_internal_error() {
    let served = start().await;
    served.create("aaa").await;
    served.store.fail_bucket_gets.store(true, Ordering::SeqCst);
    for path in ["/aaa", "/zzz"] {
        let context = format!("(D) GET {path}?location, the read failed");
        let reply = served.get(path, "location").await;
        reply.expect(500, Some("InternalError"), &context);
        assert!(!reply.is_bucket_document(), "{context}: {}", reply.text());
    }
    served.store.fail_bucket_gets.store(false, Ordering::SeqCst);
    let reply = served.get("/aaa", "location").await;
    assert_eq!(
        location(&reply, "(D) the read succeeds again"),
        "",
        "(D) us-east-1 is empty"
    );
}

/// (E) The other bucket subresources stay refused (a regression guard, green on the base too).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_other_subresources_stay_refused() {
    let served = start().await;
    served.create("aaa").await;
    for query in ["acl", "policy", "versioning"] {
        let reply = served.get("/aaa", query).await;
        reply.expect(501, Some("NotImplemented"), &format!("(E) ?{query}"));
        assert!(
            !reply.is_bucket_document(),
            "(E) ?{query}: {}",
            reply.text()
        );
    }
}

/// (F) `location` never outranks another selector (a denylisted key, a multipart key,
/// ListObjectsV2's `list-type`, or a key no list names, in any spelling), nor reaches another
/// method or an object path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f_location_never_outranks_another_selector() {
    let served = start().await;
    served.create("aaa").await;
    let put = served.send("PUT", "/aaa/k", "", b"bytes").await;
    put.expect(200, None, "(F) PUT /aaa/k");
    // (method, path, query, status, code)
    let cases: [(&str, &str, &str, u16, &str); 22] = [
        ("GET", "/aaa", "location&acl", 501, "NotImplemented"),
        ("GET", "/aaa", "acl&location", 501, "NotImplemented"),
        ("GET", "/aaa", "location&%61cl", 501, "NotImplemented"),
        ("GET", "/aaa", "%6Cocation&acl", 501, "NotImplemented"),
        ("GET", "/aaa", "location&uploads", 400, "InvalidArgument"),
        ("GET", "/aaa", "uploads&location", 400, "InvalidArgument"),
        (
            "GET",
            "/aaa",
            "%6Cocation&upload%73",
            400,
            "InvalidArgument",
        ),
        (
            "GET",
            "/aaa",
            "location&list-type=2",
            400,
            "InvalidArgument",
        ),
        (
            "GET",
            "/aaa",
            "list-type=2&location",
            400,
            "InvalidArgument",
        ),
        (
            "GET",
            "/aaa",
            "location&%6Cist-type=2",
            400,
            "InvalidArgument",
        ),
        (
            "GET",
            "/aaa",
            "%6Cocation&list-type=2",
            400,
            "InvalidArgument",
        ),
        // A key no list names beside it: a bucket configuration S3 added after the denylist
        // was written. GetBucketLocation takes no such key, so it is refused, never ignored.
        ("GET", "/aaa", "location&abac", 501, "NotImplemented"),
        ("GET", "/aaa", "abac&location", 501, "NotImplemented"),
        ("GET", "/aaa", "location&session", 501, "NotImplemented"),
        ("GET", "/aaa", "location&%73ession", 501, "NotImplemented"),
        (
            "GET",
            "/aaa",
            "%6Cocation&metadataConfiguration",
            501,
            "NotImplemented",
        ),
        (
            "GET",
            "/aaa",
            "location&x-id=GetBucketLocation&abac",
            501,
            "NotImplemented",
        ),
        // One that is not printable ASCII is refused all the same, in a well-formed document.
        ("GET", "/aaa", "location&a%01b", 501, "NotImplemented"),
        ("PUT", "/aaa", "location", 501, "NotImplemented"),
        ("DELETE", "/aaa", "location", 501, "NotImplemented"),
        ("GET", "/aaa/k", "location", 501, "NotImplemented"),
        ("POST", "/aaa", "delete&location", 501, "NotImplemented"),
    ];
    // Every row is sent before any is judged, so a failure names every row answered wrong,
    // not only the first.
    let mut wrong = Vec::new();
    for (method, path, query, status, code) in cases {
        let reply = served.send(method, path, query, b"").await;
        let answer = (reply.status, reply.element("Code"));
        if answer != (status, Some(code.to_string()))
            || reply.is_bucket_document()
            || reply.body.contains(&0x01)
        {
            wrong.push(format!(
                "{method} {path}?{query}: wanted {status} {code} and no bucket document or \
                 echoed control character, got {}",
                reply.text()
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "(F) {} of {} rows answered wrong:\n{}",
        wrong.len(),
        cases.len(),
        wrong.join("\n")
    );
    // The bucket and the object are still there: nothing above wrote or deleted.
    let listed = listing(&served.get("/", "").await, "(F) afterwards");
    assert_eq!(listed.names(), ["aaa"], "(F) the bucket is intact");
    let get = served.get("/aaa/k", "").await;
    assert_eq!(
        (get.status, get.body.as_slice()),
        (200, &b"bytes"[..]),
        "(F) the object is intact"
    );
}

/// (G) Neither read reaches the bucket records before the request's signature is checked: an
/// unsigned, malformed, unknown-key, wrong-secret, other-request or stale request for either is
/// `403` with SigV4's code for its fault, carries no bucket document, and makes no read of a
/// `bucket:` record or prefix, so it learns neither which buckets exist nor whether one does. A
/// regression guard (the dispatcher authenticates first on the base too); the signed requests
/// at the end prove the store's count sees the reads the refused requests must not make.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g_an_unauthenticated_read_is_refused_before_any_bucket_read() {
    let served = start().await;
    served.create("aaa").await;
    // ListBuckets whole and paged, and GetBucketLocation on a bucket that exists and one that
    // does not, so a refusal cannot differ by the bucket's existence.
    let requests = [
        ("/", ""),
        ("/", "max-buckets=1"),
        ("/aaa", "location"),
        ("/zzz", "location"),
    ];
    for (path, query) in requests {
        for forgery in Forgery::ALL {
            let context = format!("(G) {forgery:?} GET {path}?{query}");
            let before = served.store.bucket_reads();
            let reply = served.send_forged(path, query, forgery).await;
            reply.expect(403, Some(forgery.code()), &context);
            assert!(!reply.is_bucket_document(), "{context}: {}", reply.text());
            assert_eq!(
                served.store.bucket_reads(),
                before,
                "{context}: a bucket record was read before the signature was checked"
            );
        }
    }
    // Signed, ListBuckets and GetBucketLocation do read the bucket records, and answer.
    let before = served.store.bucket_reads();
    let listed = listing(&served.get("/", "").await, "(G) signed GET /");
    assert_eq!(listed.names(), ["aaa"], "(G) signed GET /");
    assert!(
        served.store.bucket_reads() > before,
        "(G) a signed ListBuckets reads the bucket records"
    );
    let before = served.store.bucket_reads();
    let reply = served.get("/aaa", "location").await;
    assert_eq!(location(&reply, "(G) signed GET /aaa?location"), "");
    assert!(
        served.store.bucket_reads() > before,
        "(G) a signed GetBucketLocation reads the bucket record"
    );
    let reply = served.get("/zzz", "location").await;
    reply.expect(404, Some("NoSuchBucket"), "(G) signed GET /zzz?location");
}
