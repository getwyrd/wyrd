//! The S3 object verbs honour the bucket record (#1223, ADR-0046 decisions 2 and 4), served
//! in-process through `wyrd_server::cli::serve_s3` over a real `Gateway` on a redb store in
//! memory, with signed raw HTTP requests, buckets created over S3 by CreateBucket (#1221), and a
//! handle on the store the test reads records through.
//!
//! The legs, each on a fresh store:
//!
//! * (A) in a bucket that was never created (`no-bucket`): a PUT is `404 NoSuchBucket` and writes
//!   nothing — no dirent, no inode, no write lease; a GET, a ranged GET, a DELETE and a bulk
//!   delete naming keys are `404 NoSuchBucket`; a HEAD is `404` with an empty body (hyper drops a
//!   HEAD body, so no S3 code is on the wire to check), and at the `ObjectGateway` seam the S3
//!   layer calls it fails with the same gateway error as a DELETE there;
//! * (B) in a bucket that exists (`photos`) the object verbs answer as before: a PUT `200`, a GET
//!   of an absent key `404 NoSuchKey`, a HEAD of one `404` with an empty body (at the seam: no
//!   object, no error), a DELETE of one `204`, and a PUT, GET, DELETE round trip; a PUT whose
//!   commit loses to a racing writer is `409 OperationAborted` and publishes nothing, so a lost
//!   commit names the bucket missing only when its record is gone;
//! * (C) the precondition is on each commit, not only on a read before it: a store wrapper
//!   removes `bucket:photos` through the store handle just before one chosen commit, and the
//!   request answers `404 NoSuchBucket` with the store as it was —
//!   (C1) the commit of a PUT that creates: no dirent and no inode for the new key;
//!   (C2) the commit of a PUT that overwrites: the dirent, the inode and the bytes a GET serves
//!   are the old object's, and no grace record or retirement obligation was written;
//!   (C3) the commit of a DELETE: the dirent and the inode are unchanged, and no grace record or
//!   retirement obligation was written — whether it is the commit of the DELETE's first attempt
//!   or, after the store answered every earlier attempt `Conflict` as racing writers would, of
//!   its last, when no attempt is left to read the record again.
//!   An implementation that reads the record first and commits without a precondition on its
//!   bytes in the same batch publishes (or removes) the object here and fails the leg;
//! * (E) a bucket segment that decodes to contain `/` (`/photos%2Fsub/k`, which names the flat
//!   object `photos/sub/k` in `photos`) is `400 InvalidBucketName` on GET, HEAD (no body), DELETE,
//!   bulk delete and PUT, and the object is left as it was: the object verbs find a key's bucket
//!   at its first `/`, so without the refusal a read or delete through that path would act in
//!   `photos`, while bulk delete checks a bucket called `photos/sub`.
//!
//! Every response is parsed strictly: its framing must prove the body whole (a `content-length`
//! equal to the bytes received, or a chunked body ending exactly at its final CRLF), so a torn
//! answer cannot pass for the expected one.
//!
//! The test uses only symbols the base already has: CreateBucket over the wire, core's key
//! helpers to read the store, and the `ObjectGateway` seam and its `GatewayError`. On a base
//! without the precondition a PUT into an absent bucket answers `200`, a GET `NoSuchKey`, a
//! DELETE `204` and a HEAD at the seam `Ok(None)`, so (A), (C1), (C2) and both (C3) legs fail by
//! assertion; (B) is green there too. (E) fails there by assertion as well: a GET of
//! `/photos%2Fsub/k` answers `200` with the object's bytes.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{dirent_key, inode_key, ORPHAN_PREFIX};
use wyrd_gateway_core::{GatewayError, ObjectGateway};
use wyrd_gateway_s3::sigv4::{format_amz_date, sign, Credentials, SignedHeaders};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The bucket the test creates over S3.
const BUCKET: &str = "photos";
/// A bucket name S3 allows that no leg ever creates.
const NO_BUCKET: &str = "no-bucket";
/// The prefix every retirement obligation is keyed under (`retire:bytes:…`, `retire:records:…`).
const RETIRE_PREFIX: &[u8] = b"retire:";
/// The prefix of every write lease (`pending:<chunk>`).
const PENDING_PREFIX: &[u8] = b"pending:";
/// Every object key sits under the root inode (the flat `{bucket}/{key}` encoding).
const ROOT: u64 = 0;

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

// ---- the store the test keeps a handle on ---------------------------------------------------

/// Picks the commits a [`Plan`] acts on.
type Pick = Box<dyn Fn(&WriteBatch) -> bool + Send + Sync>;

/// What the store does to the commits its [`Pick`] chooses, in order.
struct Plan {
    pick: Pick,
    /// How many chosen commits to answer `Conflict` without applying them first: what each would
    /// answer had a racing writer changed a record it requires just before it. Nothing of those
    /// commits is written, as nothing of a lost compare-and-set is.
    refuse: usize,
    /// Whether to remove `bucket:photos` through the inner store just before the chosen commit
    /// after those, then send that commit on unchanged. The plan is spent once that is done.
    remove: bool,
}

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads directly. Armed with a [`Plan`], it acts on the commits the plan's
/// pick chooses: it answers the first `refuse` of them `Conflict`, then removes `bucket:photos`
/// just before the next and sends that one on. Every other call is forwarded unchanged.
#[derive(Clone)]
struct Hooked {
    inner: Arc<RedbMetadataStore>,
    plan: Arc<Mutex<Option<Plan>>>,
    /// How many commits the armed plan's pick has chosen.
    chosen: Arc<AtomicUsize>,
    /// How many times the hook removed the record.
    fired: Arc<AtomicUsize>,
}

/// What [`Hooked`] does with one commit.
enum Act {
    Forward,
    Refuse,
    RemoveThenForward,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn bucket_record_key(name: &str) -> Vec<u8> {
    format!("bucket:{name}").into_bytes()
}

impl Hooked {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            plan: Arc::new(Mutex::new(None)),
            chosen: Arc::new(AtomicUsize::new(0)),
            fired: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Arm `plan` in place of any earlier one, counting its chosen commits and removals from 0.
    fn arm(&self, plan: Option<Plan>) {
        let mut armed = lock(&self.plan);
        *armed = plan;
        self.chosen.store(0, Ordering::SeqCst);
        self.fired.store(0, Ordering::SeqCst);
    }

    /// Remove `bucket:photos` just before the next commit `pick` chooses, once.
    fn remove_bucket_before(&self, pick: impl Fn(&WriteBatch) -> bool + Send + Sync + 'static) {
        self.arm(Some(Plan {
            pick: Box::new(pick),
            refuse: 0,
            remove: true,
        }));
    }

    fn chosen(&self) -> usize {
        self.chosen.load(Ordering::SeqCst)
    }

    fn fired(&self) -> usize {
        self.fired.load(Ordering::SeqCst)
    }

    async fn read(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.expect("read a record")
    }

    /// The keys of every record under `prefix`, read straight from redb.
    async fn keys(&self, prefix: &[u8]) -> Vec<String> {
        let mut keys: Vec<String> = self
            .inner
            .scan(prefix)
            .await
            .expect("scan records")
            .into_iter()
            .map(|(key, _)| String::from_utf8_lossy(&key).into_owned())
            .collect();
        keys.sort();
        keys
    }

    /// The inode id the dirent of `name` names, read straight from redb.
    async fn inode_of(&self, name: &str) -> u64 {
        let dirent = self
            .read(&dirent_key(ROOT, name))
            .await
            .unwrap_or_else(|| panic!("no dirent for {name}"));
        let text = std::str::from_utf8(&dirent).expect("a dirent is JSON text");
        text.strip_prefix("{\"inode\":")
            .and_then(|rest| rest.strip_suffix('}'))
            .and_then(|id| id.parse().ok())
            .unwrap_or_else(|| panic!("not a dirent record: {text}"))
    }
}

#[async_trait]
impl MetadataStore for Hooked {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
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
        let act = {
            let mut armed = lock(&self.plan);
            match armed.as_mut() {
                Some(plan) if (plan.pick)(&batch) => {
                    self.chosen.fetch_add(1, Ordering::SeqCst);
                    if plan.refuse > 0 {
                        plan.refuse -= 1;
                        Act::Refuse
                    } else if plan.remove {
                        *armed = None;
                        Act::RemoveThenForward
                    } else {
                        Act::Forward
                    }
                }
                _ => Act::Forward,
            }
        };
        match act {
            Act::Forward => {}
            Act::Refuse => return Ok(CommitOutcome::Conflict),
            Act::RemoveThenForward => {
                let removal = WriteBatch::new().delete(bucket_record_key(BUCKET));
                let removed = self.inner.commit(removal).await?;
                assert_eq!(
                    removed,
                    CommitOutcome::Committed,
                    "remove the bucket record"
                );
                self.fired.fetch_add(1, Ordering::SeqCst);
            }
        }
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

/// The gateway `serve_s3` serves: the production composition root over the test's store.
type ServedGateway = Gateway<Hooked, FsChunkStore, MemCoordination>;

/// A gateway serving on loopback over a fresh store, and the test's handles on that store and on
/// the gateway it serves.
struct Served {
    addr: SocketAddr,
    store: Hooked,
    gateway: Arc<ServedGateway>,
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway.
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Serve a fresh gateway through `serve_s3`, and wait until it answers.
async fn start() -> Served {
    let store = Hooked::new();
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
            REGION.to_string(),
            listener,
            None,
        )
        .await
        .expect("serve_s3");
    });
    let served = Served {
        addr,
        store,
        gateway,
        server,
        _dir: dir,
    };
    // `serve_s3` recovers the store before it serves: once a HeadBucket is answered, the
    // start-up is done. HeadBucket of an absent bucket is `404` on the base and after the fix.
    let probe = served.send("HEAD", "/probe", "", b"", &[]).await;
    assert_eq!(probe.status, 404, "the start-up probe: {}", probe.text());
    served
}

/// A fresh gateway with `photos` created over S3.
async fn start_with_bucket() -> Served {
    let served = start().await;
    served
        .send("PUT", &format!("/{BUCKET}"), "", b"", &[])
        .await
        .expect(200, None, "CreateBucket photos");
    assert!(
        served
            .store
            .read(&bucket_record_key(BUCKET))
            .await
            .is_some(),
        "CreateBucket wrote the photos record"
    );
    served
}

impl Served {
    async fn put(&self, bucket: &str, key: &str, body: &[u8]) -> Reply {
        self.send("PUT", &format!("/{bucket}/{key}"), "", body, &[])
            .await
    }

    async fn get(&self, bucket: &str, key: &str) -> Reply {
        self.send("GET", &format!("/{bucket}/{key}"), "", b"", &[])
            .await
    }

    async fn head(&self, bucket: &str, key: &str) -> Reply {
        self.send("HEAD", &format!("/{bucket}/{key}"), "", b"", &[])
            .await
    }

    async fn delete(&self, bucket: &str, key: &str) -> Reply {
        self.send("DELETE", &format!("/{bucket}/{key}"), "", b"", &[])
            .await
    }

    /// Bulk DeleteObjects naming `keys`: `POST /{bucket}?delete`, its body digest signed.
    async fn delete_objects(&self, bucket: &str, keys: &[&str]) -> Reply {
        let mut body = String::from("<Delete>");
        for key in keys {
            body.push_str(&format!("<Object><Key>{key}</Key></Object>"));
        }
        body.push_str("</Delete>");
        self.send(
            "POST",
            &format!("/{bucket}"),
            "delete",
            body.as_bytes(),
            &[],
        )
        .await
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
        let signed = sign(
            method,
            path,
            query,
            &self.addr.to_string(),
            &amz_date(),
            body,
            &credentials(),
            REGION,
            "s3",
        );
        let length = body.len().to_string();
        let mut headers = vec![("content-length", length.as_str())];
        headers.extend_from_slice(extra);
        let head = request_head(self.addr, method, path, query, &signed, &headers);
        let raw = exchange(self.addr, &head, body).await;
        parse_response(&raw, method == "HEAD").unwrap_or_else(|e| {
            panic!(
                "{method} {path}?{query}: {e}\nraw response: {}",
                String::from_utf8_lossy(&raw)
            )
        })
    }

    /// Fail unless nothing was written for `name`: no dirent, no inode at all, and no write
    /// lease at all (the fresh store held none before the request).
    async fn assert_nothing_written(&self, name: &str, context: &str) {
        assert_eq!(
            self.store.read(&dirent_key(ROOT, name)).await,
            None,
            "{context}: a dirent for {name} was written"
        );
        assert_eq!(
            self.store.keys(b"inode:").await,
            Vec::<String>::new(),
            "{context}: an inode was written"
        );
        assert_eq!(
            self.store.keys(PENDING_PREFIX).await,
            Vec::<String>::new(),
            "{context}: a write lease was taken"
        );
    }

    /// Fail if any grace record or retirement obligation exists.
    async fn assert_nothing_retired(&self, context: &str) {
        assert_eq!(
            self.store.keys(ORPHAN_PREFIX).await,
            Vec::<String>::new(),
            "{context}: a grace record was written"
        );
        assert_eq!(
            self.store.keys(RETIRE_PREFIX).await,
            Vec::<String>::new(),
            "{context}: a retirement obligation was written"
        );
    }
}

// ---- the wire -----------------------------------------------------------------------------------

/// One HTTP response: its status and its de-framed body.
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

    /// Fail unless this is a `404` HEAD answer: the status, and no body at all.
    fn expect_head_not_found(&self, context: &str) {
        assert_eq!(self.status, 404, "{context}: {}", self.text());
        assert!(
            self.body.is_empty(),
            "{context}: a HEAD answered a body: {}",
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

/// The head of a request signed as `signed`, with the headers `headers` beside the signed ones,
/// ending in its blank line.
fn request_head(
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

// ---- (A) a bucket that was never created ----------------------------------------------------------

/// (A) A PUT into a bucket that was never created is `404 NoSuchBucket`, and nothing is written:
/// no dirent, no inode, no write lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_put_into_a_bucket_never_created_is_no_such_bucket_and_writes_nothing() {
    let served = start().await;
    served
        .put(NO_BUCKET, "k", b"bytes for a bucket that does not exist")
        .await
        .expect(404, Some("NoSuchBucket"), "PUT /no-bucket/k");
    served
        .assert_nothing_written(&format!("{NO_BUCKET}/k"), "PUT /no-bucket/k")
        .await;
    // A bucket of that name was never written either: the PUT created no bucket.
    assert_eq!(
        served.store.read(&bucket_record_key(NO_BUCKET)).await,
        None,
        "PUT /no-bucket/k wrote a bucket record"
    );
}

/// (A) Every read and delete in a bucket that was never created names the bucket as missing:
/// GET, a ranged GET, DELETE and a bulk delete naming keys are `404 NoSuchBucket`; HEAD is `404`
/// with an empty body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reads_and_deletes_in_a_bucket_never_created_are_no_such_bucket() {
    let served = start().await;
    served
        .get(NO_BUCKET, "k")
        .await
        .expect(404, Some("NoSuchBucket"), "GET /no-bucket/k");
    served
        .send(
            "GET",
            &format!("/{NO_BUCKET}/k"),
            "",
            b"",
            &[("range", "bytes=0-3")],
        )
        .await
        .expect(404, Some("NoSuchBucket"), "ranged GET /no-bucket/k");
    served
        .head(NO_BUCKET, "k")
        .await
        .expect_head_not_found("HEAD /no-bucket/k");
    served
        .delete(NO_BUCKET, "k")
        .await
        .expect(404, Some("NoSuchBucket"), "DELETE /no-bucket/k");
    served
        .delete_objects(NO_BUCKET, &["k", "other"])
        .await
        .expect(404, Some("NoSuchBucket"), "POST /no-bucket?delete");

    // The wire shows a HEAD only its `404`, which an absent key in an existing bucket answers
    // too (leg B), so the HEAD is asked again at the seam the S3 layer calls. It must fail — an
    // absent key answers `Ok(None)` — and with the very gateway error DELETE fails with, which
    // the wire answers `404 NoSuchBucket` (above).
    let key = format!("{NO_BUCKET}/k");
    let head = match ObjectGateway::head_object(&*served.gateway, &key).await {
        Ok(found) => panic!(
            "HEAD no-bucket/k at the seam succeeded (object found: {}), so it named no missing \
             bucket",
            found.is_some()
        ),
        Err(err) => err,
    };
    let delete = match ObjectGateway::delete_object(&*served.gateway, &key).await {
        Ok(removed) => panic!("DELETE no-bucket/k at the seam succeeded (removed: {removed})"),
        Err(err) => err,
    };
    let head_error = head.downcast_ref::<GatewayError>();
    assert!(
        head_error.is_some(),
        "HEAD no-bucket/k at the seam failed with no gateway error: {head}"
    );
    assert_eq!(
        head_error,
        delete.downcast_ref::<GatewayError>(),
        "HEAD and DELETE of no-bucket/k at the seam fail differently: {head} / {delete}"
    );
}

// ---- (B) a bucket that exists ---------------------------------------------------------------------

/// (B) In a bucket that exists the object verbs answer as they did: an absent key is
/// `NoSuchKey` (HEAD: `404`, no body), deleting it `204`, and a PUT, GET, DELETE round trip
/// stores, serves and removes the object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_an_existing_bucket_serves_its_objects_as_before() {
    let served = start_with_bucket().await;
    served
        .get(BUCKET, "absent")
        .await
        .expect(404, Some("NoSuchKey"), "GET /photos/absent");
    served
        .head(BUCKET, "absent")
        .await
        .expect_head_not_found("HEAD /photos/absent");
    // At the seam that HEAD is a missing object, not an error: what tells it apart from a HEAD
    // in a bucket that does not exist (leg A).
    let absent = ObjectGateway::head_object(&*served.gateway, &format!("{BUCKET}/absent"))
        .await
        .unwrap_or_else(|err| panic!("HEAD photos/absent at the seam failed: {err}"));
    assert!(
        absent.is_none(),
        "HEAD photos/absent at the seam found an object"
    );
    served
        .delete(BUCKET, "absent")
        .await
        .expect(204, None, "DELETE /photos/absent");

    let bytes = b"a photo, stored in a bucket that exists";
    served
        .put(BUCKET, "k", bytes)
        .await
        .expect(200, None, "PUT /photos/k");
    let got = served.get(BUCKET, "k").await;
    got.expect(200, None, "GET /photos/k");
    assert_eq!(got.body, bytes, "GET /photos/k serves the bytes PUT stored");
    let head = served.head(BUCKET, "k").await;
    assert_eq!(head.status, 200, "HEAD /photos/k");
    served
        .delete(BUCKET, "k")
        .await
        .expect(204, None, "DELETE /photos/k");
    served
        .get(BUCKET, "k")
        .await
        .expect(404, Some("NoSuchKey"), "GET /photos/k after its DELETE");
    // A bulk delete in the bucket answers its `200` result, as it did.
    served
        .delete_objects(BUCKET, &["k"])
        .await
        .expect(200, None, "POST /photos?delete");
}

/// (B) A PUT in a bucket that exists whose commit loses to a racing writer is `409
/// OperationAborted`, as it was, and publishes nothing: a lost commit names the bucket missing
/// only when its record is gone, never while it holds.
///
/// The store stands in for the racing writer by answering the commit that would bind the new key
/// `Conflict`, as (C3, last attempt) does, and leaves the bucket record alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_put_that_loses_its_commit_in_an_existing_bucket_is_a_conflict() {
    let served = start_with_bucket().await;
    let name = format!("{BUCKET}/new");
    let dirent = dirent_key(ROOT, &name);
    let chosen = dirent.clone();
    served.store.arm(Some(Plan {
        pick: Box::new(move |batch: &WriteBatch| batch.puts.iter().any(|(key, _)| *key == chosen)),
        refuse: 1,
        remove: false,
    }));

    served
        .put(BUCKET, "new", b"bytes a racing writer beats to the commit")
        .await
        .expect(
            409,
            Some("OperationAborted"),
            "PUT /photos/new losing its commit",
        );
    assert_eq!(
        (served.store.chosen(), served.store.fired()),
        (1, 0),
        "the PUT never reached the commit that creates photos/new, so the leg tested nothing"
    );
    assert!(
        served
            .store
            .read(&bucket_record_key(BUCKET))
            .await
            .is_some(),
        "the leg removed the photos record, so it tested a missing bucket"
    );
    assert_eq!(
        served.store.read(&dirent).await,
        None,
        "PUT /photos/new published a dirent from a commit it lost"
    );
    assert_eq!(
        served.store.keys(b"inode:").await,
        Vec::<String>::new(),
        "PUT /photos/new published an inode from a commit it lost"
    );
}

// ---- (C) the bucket goes between the read and the commit ----------------------------------------

/// (C1) A PUT that creates: the bucket record is removed just before the commit that would write
/// the new key's dirent. The PUT is `404 NoSuchBucket`, and no dirent and no inode exist for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c1_a_creating_put_whose_bucket_goes_before_its_commit_writes_nothing() {
    let served = start_with_bucket().await;
    let name = format!("{BUCKET}/new");
    let dirent = dirent_key(ROOT, &name);
    let chosen = dirent.clone();
    served
        .store
        .remove_bucket_before(move |batch| batch.puts.iter().any(|(key, _)| *key == chosen));

    served
        .put(
            BUCKET,
            "new",
            b"bytes whose bucket goes before they are published",
        )
        .await
        .expect(404, Some("NoSuchBucket"), "PUT /photos/new");
    assert_eq!(
        served.store.fired(),
        1,
        "the PUT never reached the commit that creates photos/new, so the leg tested nothing"
    );
    assert_eq!(
        served.store.read(&dirent).await,
        None,
        "PUT /photos/new published a dirent in a bucket that was gone"
    );
    assert_eq!(
        served.store.keys(b"inode:").await,
        Vec::<String>::new(),
        "PUT /photos/new published an inode in a bucket that was gone"
    );
}

/// (C2) A PUT that overwrites: with `photos/k` written, the bucket record is removed just before
/// the commit that would swap `k`'s inode. The PUT is `404 NoSuchBucket`; the dirent, the inode
/// and the bytes GET serves are the old object's, and no grace record or retirement obligation
/// for the old generation was written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c2_an_overwrite_whose_bucket_goes_before_its_commit_keeps_the_old_object() {
    let served = start_with_bucket().await;
    let old = b"the old photo";
    served
        .put(BUCKET, "k", old)
        .await
        .expect(200, None, "PUT /photos/k (the old object)");
    let name = format!("{BUCKET}/k");
    let dirent = dirent_key(ROOT, &name);
    let inode = inode_key(served.store.inode_of(&name).await);
    let dirent_before = served.store.read(&dirent).await;
    let inode_before = served.store.read(&inode).await;
    assert!(inode_before.is_some(), "the old object's inode");
    served.assert_nothing_retired("before the overwrite").await;

    let chosen = inode.clone();
    served
        .store
        .remove_bucket_before(move |batch| batch.puts.iter().any(|(key, _)| *key == chosen));
    served
        .put(BUCKET, "k", b"new bytes that must never be published")
        .await
        .expect(404, Some("NoSuchBucket"), "PUT /photos/k (the overwrite)");
    assert_eq!(
        served.store.fired(),
        1,
        "the PUT never reached the commit that overwrites photos/k, so the leg tested nothing"
    );
    assert_eq!(
        served.store.read(&dirent).await,
        dirent_before,
        "the overwrite changed the dirent"
    );
    assert_eq!(
        served.store.read(&inode).await,
        inode_before,
        "the overwrite changed the inode"
    );
    served.assert_nothing_retired("the refused overwrite").await;

    // With the bucket gone a GET names it missing; created again, the bucket serves the old
    // object's bytes, never the refused overwrite's.
    served.get(BUCKET, "k").await.expect(
        404,
        Some("NoSuchBucket"),
        "GET /photos/k with the bucket gone",
    );
    served
        .send("PUT", &format!("/{BUCKET}"), "", b"", &[])
        .await
        .expect(200, None, "CreateBucket photos again");
    let got = served.get(BUCKET, "k").await;
    got.expect(200, None, "GET /photos/k");
    assert_eq!(got.body, old, "GET /photos/k serves the old object's bytes");
}

/// (C3) A DELETE: with `photos/k` written, the bucket record is removed just before the commit
/// that would unbind `k`. The DELETE is `404 NoSuchBucket`; the dirent and the inode are
/// unchanged, and no grace record or retirement obligation for the object was written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_a_delete_whose_bucket_goes_before_its_commit_removes_nothing() {
    let served = start_with_bucket().await;
    served
        .put(
            BUCKET,
            "k",
            b"a photo nobody may delete once its bucket is gone",
        )
        .await
        .expect(200, None, "PUT /photos/k");
    let name = format!("{BUCKET}/k");
    let dirent = dirent_key(ROOT, &name);
    let inode = inode_key(served.store.inode_of(&name).await);
    let dirent_before = served.store.read(&dirent).await;
    let inode_before = served.store.read(&inode).await;
    assert!(inode_before.is_some(), "the object's inode");
    served.assert_nothing_retired("before the delete").await;

    let chosen = dirent.clone();
    served
        .store
        .remove_bucket_before(move |batch| batch.deletes.contains(&chosen));
    served
        .delete(BUCKET, "k")
        .await
        .expect(404, Some("NoSuchBucket"), "DELETE /photos/k");
    assert_eq!(
        served.store.fired(),
        1,
        "the DELETE never reached the commit that unbinds photos/k, so the leg tested nothing"
    );
    assert_eq!(
        served.store.read(&dirent).await,
        dirent_before,
        "the DELETE changed the dirent"
    );
    assert_eq!(
        served.store.read(&inode).await,
        inode_before,
        "the DELETE changed the inode"
    );
    served.assert_nothing_retired("the refused delete").await;
}

/// (C3, last attempt) A DELETE retries a lost commit, so the bucket record can go just before
/// the commit of its **last** attempt, after which no attempt is left to read the record again.
/// That DELETE is `404 NoSuchBucket` too, never the `409 OperationAborted` of a DELETE that lost
/// every attempt to racing writers, and it removes nothing.
///
/// The store stands in for racing overwrites by answering the DELETE's commits `Conflict`. First
/// it answers all of them, which counts the attempts a DELETE makes and pins that answer to
/// `409`; then all but the last, and it removes the bucket record just before the last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_a_delete_whose_bucket_goes_before_its_last_attempt_removes_nothing() {
    let served = start_with_bucket().await;
    let old = b"a photo that outlasts every attempt to delete it";
    served
        .put(BUCKET, "k", old)
        .await
        .expect(200, None, "PUT /photos/k");
    let name = format!("{BUCKET}/k");
    let dirent = dirent_key(ROOT, &name);
    let inode = inode_key(served.store.inode_of(&name).await);
    let dirent_before = served.store.read(&dirent).await;
    let inode_before = served.store.read(&inode).await;
    assert!(inode_before.is_some(), "the object's inode");
    served.assert_nothing_retired("before the deletes").await;
    let unbinds = |dirent: Vec<u8>| -> Pick {
        Box::new(move |batch: &WriteBatch| batch.deletes.contains(&dirent))
    };

    // Every attempt loses: the DELETE gives up with `409 OperationAborted` and removes nothing.
    served.store.arm(Some(Plan {
        pick: unbinds(dirent.clone()),
        refuse: usize::MAX,
        remove: false,
    }));
    served.delete(BUCKET, "k").await.expect(
        409,
        Some("OperationAborted"),
        "DELETE /photos/k losing every attempt",
    );
    let attempts = served.store.chosen();
    assert!(
        attempts >= 2,
        "a DELETE that loses its commit made {attempts} attempt(s), so no attempt is the last \
         after an earlier one"
    );
    assert_eq!(
        (
            served.store.read(&dirent).await,
            served.store.read(&inode).await
        ),
        (dirent_before.clone(), inode_before.clone()),
        "a DELETE that lost every attempt changed the object"
    );
    served
        .assert_nothing_retired("the DELETE that lost every attempt")
        .await;

    // All but the last attempt lose; the bucket record goes just before the last one's commit.
    served.store.arm(Some(Plan {
        pick: unbinds(dirent.clone()),
        refuse: attempts - 1,
        remove: true,
    }));
    served.delete(BUCKET, "k").await.expect(
        404,
        Some("NoSuchBucket"),
        "DELETE /photos/k whose bucket goes before its last attempt",
    );
    assert_eq!(
        (served.store.chosen(), served.store.fired()),
        (attempts, 1),
        "the bucket record was not removed just before the last attempt's commit, so the leg \
         tested nothing"
    );
    assert_eq!(
        served.store.read(&dirent).await,
        dirent_before,
        "the DELETE changed the dirent"
    );
    assert_eq!(
        served.store.read(&inode).await,
        inode_before,
        "the DELETE changed the inode"
    );
    served.assert_nothing_retired("the refused delete").await;

    // Created again, the bucket serves the object the DELETE did not remove.
    served
        .send("PUT", &format!("/{BUCKET}"), "", b"", &[])
        .await
        .expect(200, None, "CreateBucket photos again");
    let got = served.get(BUCKET, "k").await;
    got.expect(200, None, "GET /photos/k");
    assert_eq!(got.body, old, "GET /photos/k serves the object's bytes");
}

// ---- (E) a `/` in the decoded bucket ------------------------------------------------------------

/// (E) `/photos%2Fsub/k` names the flat object `photos/sub/k`, which is in `photos`, but its
/// bucket segment decodes to `photos/sub`, which no bucket can be called. Every object verb and a
/// bulk delete refuse it `400 InvalidBucketName` (a HEAD: `400`, no body) and touch nothing, so
/// no verb reads or deletes in `photos` through a bucket name that is not `photos`. The object
/// stays reachable as `/photos/sub/k`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_slash_in_the_decoded_bucket_is_refused_by_every_object_verb() {
    let served = start_with_bucket().await;
    let bytes = b"a photo under a key with a slash in it";
    served
        .put(BUCKET, "sub/k", bytes)
        .await
        .expect(200, None, "PUT /photos/sub/k");

    let aliased = format!("{BUCKET}%2Fsub");
    served
        .get(&aliased, "k")
        .await
        .expect(400, Some("InvalidBucketName"), "GET /photos%2Fsub/k");
    let head = served.head(&aliased, "k").await;
    assert_eq!(
        (head.status, head.body.is_empty()),
        (400, true),
        "HEAD /photos%2Fsub/k: {}",
        head.text()
    );
    served.delete(&aliased, "k").await.expect(
        400,
        Some("InvalidBucketName"),
        "DELETE /photos%2Fsub/k",
    );
    served.delete_objects(&aliased, &["k"]).await.expect(
        400,
        Some("InvalidBucketName"),
        "POST /photos%2Fsub?delete",
    );
    served.put(&aliased, "k", b"other bytes").await.expect(
        400,
        Some("InvalidBucketName"),
        "PUT /photos%2Fsub/k",
    );

    let got = served.get(BUCKET, "sub/k").await;
    got.expect(200, None, "GET /photos/sub/k after the refused requests");
    assert_eq!(
        got.body, bytes,
        "the refused requests left photos/sub/k as it was"
    );
}
