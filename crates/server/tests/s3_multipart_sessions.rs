//! **S3 multipart session verbs** (issue #668, the second child of #508): `CreateMultipartUpload`
//! and `AbortMultipartUpload` answer exactly the cell of proposal 0016's decision-3 table for the
//! session's state (`0016:973-979`), change nothing until the request has arrived whole and as
//! signed, leave an aborted session's teardown to the custodian's reaper (`0016:575`), and never
//! abandon a commit once sent because a request was dropped.
//!
//! Every gateway here is served in-process by the production entry point
//! `wyrd_server::cli::serve_s3`, over a real `Gateway` on a redb store in memory and chunks on a
//! temp dir. The test keeps its own handle on that store through [`Watched`], which forwards every
//! call to it, logs the call, and on request holds one chosen commit. Nothing else is stubbed: the
//! router, the SigV4 verifier, the gateway, core's Create and Abort and, in (C), the custodian's
//! record-only reaper pass all run as they do in production. The deployment declares the
//! multipart reaper (`WYRD_S3_MULTIPART_REAPER_DEPLOYED=true`, set once per process before any
//! gateway starts and never changed), so the verbs serve. Every answer is checked as an exact
//! status and an exact S3 error code.
//!
//! * **(A) Create**: [`create_answers_an_upload_id_and_installs_an_open_wall_clock_session`],
//!   [`a_create_past_a_size_limit_is_refused_and_writes_nothing`],
//!   [`a_full_ledger_answers_503_slow_down_and_writes_nothing`],
//!   [`ten_concurrent_creates_on_an_empty_store_all_succeed`], and the key identity in the XML,
//!   (D): [`a_create_names_its_key_exactly_or_leaves_it_out`].
//! * **(B) Abort, state by state**: [`abort_answers_the_cell_of_each_session_state`].
//! * **(C) Abort's teardown is the reaper's**: [`abort_fences_and_the_reaper_tears_down`].
//! * **(E) An upload id acts only on its own target**:
//!   [`an_upload_id_acts_only_on_its_own_target`].
//! * **(W) Nothing changes until the request has arrived whole and as signed**:
//!   [`a_body_that_is_not_whole_and_as_signed_changes_nothing`]. The body cap the gateway holds a
//!   Create or Abort to is **4,096 bytes**, counted on the wire (`MAX_SESSION_BODY_BYTES` in
//!   `crates/gateway-s3/src/multipart.rs`); W5 sends 4,097.
//! * **(H) A dropped request never drops a commit that may have been sent**:
//!   [`a_dropped_create_still_settles_its_admission_commit`],
//!   [`a_dropped_abort_still_settles_its_fence`], [`a_commit_left_in_doubt_answers_500`].
//!
//! The reaper gate and its alarm are tested in `s3_multipart_durability_gate.rs`, a binary of its
//! own, because that test changes the variable this one holds fixed.
//!
//! Waits are deadlines on a polled condition, never a fixed sleep. On the base (before #668) every
//! test fails by assertion, never by a build error, because this file uses only API the base
//! already has: Create and Abort answer `501 NotImplemented` there, and (H) finds no commit to hold.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use aws_credential_types::Credentials as SdkCredentials;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::DisplayErrorContext;
use aws_sdk_s3::Client;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::MAX_VALUE_BYTES;
use wyrd_core::multipart::{
    decode_admission_record, decode_session_record, mpu_key, Budget, SessionRecord, SessionState,
    UploadId, MPUCTL_KEY, WALL_CLOCK_SOURCE,
};
use wyrd_custodian::{
    reconcile_step, Custodian, FencedZone, ReaperContext, ReaperPolicy, Reconciled,
};
use wyrd_gateway_core::{MultipartCreateAnswer, MultipartGateway};
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign, sign_with_payload_hash_and_headers, Credentials, SignedHeaders,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    BoxError, CommitOutcome, CommitUnknownResult, MetadataStore, Result, ScanPage, WriteBatch,
};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The variable a deployment declares its multipart reaper with.
const REAPER_DECLARATION: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// The bucket every test addresses, and the object (B) must leave in place.
const BUCKET: &str = "b";
const K: &str = "/b/k";
const K_BYTES: &[u8] = b"k: the bytes no multipart request may touch";

/// The body cap the gateway holds a Create or Abort to, in bytes on the wire (module doc).
const SESSION_BODY_CAP: usize = 4096;

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a polled condition may take to hold.
const DEADLINE: Duration = Duration::from_secs(30);
/// How long a poll waits between two looks.
const POLL: Duration = Duration::from_millis(10);
/// The most reaper passes (C) allows the teardown.
const REAPER_PASSES: usize = 8;

/// An upload id never issued here, of the well-formed shape, and one that is not an upload id.
const UNKNOWN_ID: &str = "fedcba9876543210fedcba9876543210";
const MALFORMED_ID: &str = "zz";

type Backend = Gateway<Watched, FsChunkStore, MemCoordination>;

// ---- the store the test keeps a handle on ---------------------------------------------------

/// One store call [`Watched`] saw, in the order it saw them.
#[derive(Debug, Clone)]
enum Call {
    /// A point read, and what it found.
    Get { key: Vec<u8>, found: Option<Bytes> },
    /// A prefix read.
    Scan,
    /// A paged prefix read.
    ScanPage,
    /// A commit, as the keys it puts.
    Commit { puts: Vec<Vec<u8>> },
    /// The test released the held commit.
    Released,
    /// The held commit's future ran to its return.
    HeldReturned,
    /// The held commit's future was dropped before it returned.
    HeldDropped,
}

/// A commit the test asked [`Watched`] to hold. Once released, its batch is committed to the redb
/// store and the answer is that the outcome is unknown and the batch out of flight
/// (`may_still_commit: false`). A plain `Committed` would end core's call with no further read
/// (`create.rs:462`), so it would prove nothing about who settles the commit.
struct Trap {
    /// Told the held batch once the commit is held.
    held: oneshot::Sender<WriteBatch>,
    /// The test's release.
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
struct Watch {
    calls: Vec<Call>,
    trap: Option<Trap>,
    /// Answer every commit `CommitUnknownResult { may_still_commit: true }`, unapplied.
    doubting: bool,
}

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads directly. It logs every call the gateway makes, and can hold one
/// chosen commit until the test releases it.
#[derive(Clone)]
struct Watched {
    inner: Arc<RedbMetadataStore>,
    watch: Arc<Mutex<Watch>>,
}

/// Logs how a held commit's future ended: run to its return, or dropped before it.
struct HeldCommit {
    watch: Arc<Mutex<Watch>>,
    returned: bool,
}

impl Drop for HeldCommit {
    fn drop(&mut self) {
        let call = if self.returned {
            Call::HeldReturned
        } else {
            Call::HeldDropped
        };
        lock(&self.watch).calls.push(call);
    }
}

fn lock(watch: &Mutex<Watch>) -> MutexGuard<'_, Watch> {
    watch.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unknown(may_still_commit: bool) -> BoxError {
    Box::new(CommitUnknownResult {
        backend: "test",
        code: None,
        detail: "the test's store wrapper".to_string(),
        may_still_commit,
    })
}

impl Watched {
    fn new(inner: RedbMetadataStore) -> Self {
        Self {
            inner: Arc::new(inner),
            watch: Arc::default(),
        }
    }

    fn log(&self, call: Call) {
        lock(&self.watch).calls.push(call);
    }

    /// Where the log stands now.
    fn mark(&self) -> usize {
        lock(&self.watch).calls.len()
    }

    /// Every call logged since `mark`.
    fn calls_since(&self, mark: usize) -> Vec<Call> {
        lock(&self.watch).calls[mark..].to_vec()
    }

    /// The keys each commit logged since `mark` puts, one entry per commit.
    fn commits_since(&self, mark: usize) -> Vec<Vec<Vec<u8>>> {
        self.calls_since(mark)
            .into_iter()
            .filter_map(|call| match call {
                Call::Commit { puts } => Some(puts),
                _ => None,
            })
            .collect()
    }

    /// Hold the next commit: the receiver hears its batch once it is held, and the sender
    /// releases it.
    fn hold_next_commit(&self) -> (oneshot::Receiver<WriteBatch>, oneshot::Sender<()>) {
        let (held, on_held) = oneshot::channel();
        let (release, on_release) = oneshot::channel();
        lock(&self.watch).trap = Some(Trap {
            held,
            release: on_release,
        });
        (on_held, release)
    }

    /// From now on, answer every commit as possibly still landing, and apply none.
    fn doubt_every_commit(&self) {
        lock(&self.watch).doubting = true;
    }

    /// The held commit's future: it waits for the release, then applies the batch inside this
    /// future and answers that the outcome is unknown.
    async fn held(&self, batch: WriteBatch, trap: Trap) -> Result<CommitOutcome> {
        let mut guard = HeldCommit {
            watch: Arc::clone(&self.watch),
            returned: false,
        };
        let _ = trap.held.send(batch.clone());
        let release = trap.release.await;
        self.log(Call::Released);
        let answer = match release {
            Err(_) => Err("the test went away without releasing a held commit".into()),
            Ok(()) => match self.inner.commit(batch).await {
                Ok(CommitOutcome::Committed) => Err(unknown(false)),
                other => {
                    Err(format!("a held batch did not apply at its release: {other:?}").into())
                }
            },
        };
        guard.returned = true;
        answer
    }

    // ---- the test's own reads and writes, straight to the redb store (not logged) ----

    /// Every `mpu:` session record.
    async fn sessions(&self) -> Vec<(Vec<u8>, Bytes)> {
        self.inner.scan(b"mpu:").await.expect("scan mpu:")
    }

    /// The `mpuctl` admission ledger's bytes.
    async fn ledger(&self) -> Option<Bytes> {
        self.inner.get(MPUCTL_KEY).await.expect("read mpuctl")
    }

    /// `mpuctl.count`, `0` while no ledger exists.
    async fn count(&self) -> u64 {
        self.ledger().await.map_or(0, |bytes| {
            decode_admission_record(&bytes)
                .expect("a canonical admission ledger")
                .count()
        })
    }

    /// Every session record and the ledger, to compare before and after a request.
    async fn snapshot(&self) -> (Vec<(Vec<u8>, Bytes)>, Option<Bytes>) {
        (self.sessions().await, self.ledger().await)
    }

    /// The session record of `upload_id`, if any.
    async fn session(&self, upload_id: &str) -> Option<Bytes> {
        self.inner
            .get(&session_key(upload_id))
            .await
            .expect("read the session")
    }

    /// The decoded session record of `upload_id`, which must exist.
    async fn record(&self, upload_id: &str) -> SessionRecord {
        let bytes = self
            .session(upload_id)
            .await
            .unwrap_or_else(|| panic!("upload {upload_id} has no mpu: record"));
        decode_session_record(&bytes).expect("a canonical session record")
    }

    /// Commit `batch` straight to the redb store, which must take it.
    async fn plant(&self, batch: WriteBatch, what: &str) {
        let outcome = self.inner.commit(batch).await.expect(what);
        assert_eq!(outcome, CommitOutcome::Committed, "{what}");
    }

    async fn seed_bucket(&self, name: &str) {
        let key = format!("bucket:{name}").into_bytes();
        let value = format!("{{\"name\":\"{name}\",\"created_millis\":0}}").into_bytes();
        self.plant(WriteBatch::new().put(key, value), "commit bucket marker")
            .await;
    }

    /// Plant upload `upload_id`'s session, `Open@0` as Create wrote it, at `epoch` with `attempts`
    /// and the state `state` spells for its record, as the canonical bytes core decodes. Returns
    /// the planted bytes.
    async fn restate(
        &self,
        upload_id: &str,
        epoch: u64,
        attempts: u32,
        state: impl FnOnce(&SessionRecord) -> String,
    ) -> Bytes {
        let open = self.session(upload_id).await.expect("a session to plant");
        let record = decode_session_record(&open).expect("a canonical session record");
        let text = std::str::from_utf8(&open).expect("a session record is JSON text");
        let tail = "\"epoch\":0,\"attempts\":0,\"state\":{\"kind\":\"Open\"}}";
        let head = text
            .strip_suffix(tail)
            .unwrap_or_else(|| panic!("not the Open@0 record Create writes: {text}"));
        let planted = Bytes::from(format!(
            "{head}\"epoch\":{epoch},\"attempts\":{attempts},\"state\":{}}}",
            state(&record)
        ));
        let decoded = decode_session_record(&planted).expect("the planted record is canonical");
        assert_eq!(decoded.epoch(), epoch);
        let batch = WriteBatch::new()
            .require(session_key(upload_id), open)
            .put(session_key(upload_id), planted.clone());
        self.plant(batch, &format!("plant upload {upload_id}"))
            .await;
        planted
    }
}

#[async_trait]
impl MetadataStore for Watched {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let found = self.inner.get(key).await?;
        self.log(Call::Get {
            key: key.to_vec(),
            found: found.clone(),
        });
        Ok(found)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.log(Call::Scan);
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.log(Call::ScanPage);
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let (doubting, trap) = {
            let mut watch = lock(&self.watch);
            watch.calls.push(Call::Commit {
                puts: batch.puts.iter().map(|(key, _)| key.clone()).collect(),
            });
            (watch.doubting, watch.trap.take())
        };
        if doubting {
            return Err(unknown(true));
        }
        match trap {
            Some(trap) => self.held(batch, trap).await,
            None => self.inner.commit(batch).await,
        }
    }
}

// ---- the served gateway -----------------------------------------------------------------------

/// Declare the multipart reaper for this process, once, before any gateway reads it
/// (`std::env::set_var`, as `log_env_directive.rs` sets `RUST_LOG`). Nothing here changes it after.
fn declare_the_reaper() {
    static DECLARED: Once = Once::new();
    DECLARED.call_once(|| std::env::set_var(REAPER_DECLARATION, "true"));
}

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway serving on loopback, and the test's handles on it.
struct Served {
    addr: SocketAddr,
    /// The gateway's store, which the test reads and plants records in.
    store: Watched,
    /// The gateway itself, for the calls (H) makes at the adapter boundary.
    gateway: Arc<Backend>,
    /// The serving task, cancelled when this is dropped.
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway.
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Serve a fresh gateway through `serve_s3`, with bucket `b` marked, and wait until it answers.
async fn start() -> Served {
    declare_the_reaper();
    let dir = tempfile::tempdir().expect("temp dir");
    let store = Watched::new(RedbMetadataStore::in_memory().expect("redb"));
    store.seed_bucket(BUCKET).await;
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
    // `serve_s3` recovers the store before it serves, so once a request is answered nothing of
    // the start-up is left to commit under a held-commit trap.
    let probe = send(addr, "GET", "/b/no-such-key", "", b"").await;
    assert_eq!(probe.status, 404, "the probe GET: {}", probe.text());
    served
}

impl Served {
    /// `CreateMultipartUpload` of the object at `path`, which must succeed: its upload id.
    async fn create(&self, path: &str) -> String {
        let reply = send(self.addr, "POST", path, "uploads", b"").await;
        assert_eq!(
            (reply.status, reply.element("Code")),
            (200, None),
            "CreateMultipartUpload {path}: {}",
            reply.text()
        );
        let upload_id = reply
            .element("UploadId")
            .unwrap_or_else(|| panic!("no <UploadId> in {}", reply.text()));
        assert_upload_id(&upload_id);
        upload_id
    }

    /// `AbortMultipartUpload` of `upload_id` on the object at `path`.
    async fn abort(&self, path: &str, upload_id: &str) -> Reply {
        send(
            self.addr,
            "DELETE",
            path,
            &format!("uploadId={upload_id}"),
            b"",
        )
        .await
    }

    /// A plain PUT of `bytes` at `path`, which must store them: its ETag.
    async fn put(&self, path: &str, bytes: &[u8]) -> String {
        let reply = send(self.addr, "PUT", path, "", bytes).await;
        assert_eq!(reply.status, 200, "PUT {path}: {}", reply.text());
        reply.header("etag").expect("a stored PUT answers an ETag")
    }

    /// Object `k` still answers HEAD `200` with the ETag its PUT answered.
    async fn assert_k_intact(&self, etag: &str, context: &str) {
        let head = send(self.addr, "HEAD", K, "", b"").await;
        assert_eq!(
            (head.status, head.header("etag").as_deref()),
            (200, Some(etag)),
            "after {context}, HEAD {K}"
        );
    }
}

/// A real `aws-sdk-s3` client pointed at the loopback gateway, with retries off so every answer
/// is the gateway's first.
fn sdk_client(addr: SocketAddr) -> Client {
    let http_client = aws_smithy_http_client::Builder::new().build_http();
    let config = aws_sdk_s3::Config::builder()
        .behavior_version_latest()
        .region(Region::new(REGION))
        .endpoint_url(format!("http://{addr}"))
        .credentials_provider(SdkCredentials::new(
            ACCESS_KEY, SECRET_KEY, None, None, "static",
        ))
        .http_client(http_client)
        .force_path_style(true)
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
        .stalled_stream_protection(aws_sdk_s3::config::StalledStreamProtectionConfig::disabled())
        .build();
    Client::from_conf(config)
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

    /// The value of the first header named `name`, if any.
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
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

    /// Fail unless this is `status` with S3 error code `code` (`None`: no error body).
    fn expect(&self, status: u16, code: Option<&str>, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, code),
            "{context}: {}",
            self.text()
        );
    }
}

/// The real clock's reading in milliseconds since the Unix epoch.
fn wall_millis() -> u64 {
    // wall-clock exempt (test crate): the window (A) checks a session's stamp against, and the
    // time (C)'s manual clock starts at, are the deployment wall clock the gateway stamps from.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    now.duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_millis() as u64
}

/// The `x-amz-date` of a request signed now.
fn amz_date() -> String {
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now)
}

/// Send one SigV4-signed request, with no headers beyond the signed ones.
async fn send(addr: SocketAddr, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
    send_with(addr, method, path, query, body, &[]).await
}

/// Send one SigV4-signed `method` on `path` with `query`, `body` and the unsigned headers `extra`,
/// and read the whole response. `path` and `query` go on the wire exactly as given and are signed
/// as given.
async fn send_with(
    addr: SocketAddr,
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
        &addr.to_string(),
        &amz_date(),
        body,
        &credentials(),
        REGION,
        "s3",
    );
    let length = body.len().to_string();
    let mut headers = vec![("content-length", length.as_str())];
    headers.extend_from_slice(extra);
    let raw = exchange(
        addr,
        &head(addr, method, path, query, &signed, &headers),
        body,
        false,
    )
    .await;
    parse_response(&raw, method == "HEAD").unwrap_or_else(|e| {
        panic!(
            "{method} {path}?{query}: {e}\nraw response: {}",
            String::from_utf8_lossy(&raw)
        )
    })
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

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A HEAD,
/// `204` or `304` has no body at all. The rules of `s3_multipart_routing.rs`'s parser; a test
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

// ---- helpers ------------------------------------------------------------------------------------

fn session_key(upload_id: &str) -> Vec<u8> {
    mpu_key(&UploadId::new(upload_id).expect("a well-formed upload id"))
}

/// The upload id an admission batch installs: the one `mpu:` key it puts.
fn upload_id_of(batch: &WriteBatch) -> String {
    let ids: Vec<String> = batch
        .puts
        .iter()
        .filter_map(|(key, _)| key.strip_prefix(b"mpu:"))
        .map(|id| String::from_utf8(id.to_vec()).expect("an upload id is text"))
        .collect();
    assert_eq!(ids.len(), 1, "a batch putting one session: {ids:?}");
    ids.into_iter().next().expect("one id")
}

/// 32 lowercase hex characters: the upload id grammar (`0016:350`).
fn assert_upload_id(upload_id: &str) {
    assert!(
        upload_id.len() == 32
            && upload_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "an upload id is 32 lowercase hex characters, got {upload_id:?}"
    );
}

fn is_open(record: &SessionRecord) -> bool {
    matches!(record.state(), SessionState::Open {})
}

fn is_aborting(record: &SessionRecord) -> bool {
    matches!(record.state(), SessionState::Aborting {})
}

/// Every byte of `s` outside the RFC 3986 unreserved set, percent-encoded: how a key rides in a
/// request path.
fn encode(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

/// Poll `probe` until it answers `Some`, failing at [`DEADLINE`].
async fn eventually<T, F, Fut>(what: &str, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(found) = probe().await {
            return found;
        }
        assert!(Instant::now() < deadline, "{what}: not within {DEADLINE:?}");
        tokio::time::sleep(POLL).await;
    }
}

/// The canonical bytes of an `mpuctl` ledger counting `count` sessions under `profile`, checked
/// by the decoder core uses, which refuses any other spelling.
fn ledger_bytes(count: u64, profile: &Budget) -> Bytes {
    let profile_json = serde_json::to_string(profile).expect("a profile is JSON");
    let bytes = Bytes::from(format!(
        "{{\"count\":{count},\"max_sessions\":{},\"profile\":{profile_json}}}",
        profile.max_sessions()
    ));
    let decoded = decode_admission_record(&bytes).expect("a canonical ledger");
    assert_eq!(
        (decoded.count(), decoded.profile()),
        (count, profile),
        "the planted ledger"
    );
    bytes
}

/// The `Completing` state of a fence at `epoch`, publishing to the session's own target.
fn completing(record: &SessionRecord, epoch: u64) -> String {
    let name = serde_json::to_string(record.object()).expect("a name is a JSON string");
    format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":{},\"segments_written\":0,\
         \"publish_target\":{{\"parent\":{},\"name\":{name},\"epoch\":{epoch}}}}}",
        record.created_at_millis() + 1,
        record.parent()
    )
}

/// A `Completed` state, published as some generation of some inode.
fn completed(record: &SessionRecord) -> String {
    format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\"{}-1\",\
         \"completed_at_millis\":{},\"complete_fingerprint\":\"{}\"}}}}",
        "ab".repeat(32),
        record.created_at_millis() + 2,
        "cd".repeat(32)
    )
}

// ---- (A) Create ---------------------------------------------------------------------------------

/// **(A)** A Create over `aws-sdk-s3` answers an upload id of 32 lowercase hex characters, and
/// the session it installs is `Open`, named for the bucket and key, carries the declared
/// `Content-Type`, and is stamped under the wall clock's name with a time inside the test's own
/// wall-clock window: the clock the deployed reaper judges sessions by
/// (`crates/server/src/custodian.rs`, `reaper_pass`). The ledger counts it.
#[tokio::test]
async fn create_answers_an_upload_id_and_installs_an_open_wall_clock_session() {
    let served = start().await;
    let before = wall_millis();
    let created = sdk_client(served.addr)
        .create_multipart_upload()
        .bucket(BUCKET)
        .key("k")
        .content_type("text/plain")
        .send()
        .await
        .unwrap_or_else(|err| panic!("CreateMultipartUpload: {}", DisplayErrorContext(&err)));
    let after = wall_millis();
    let upload_id = created.upload_id().expect("the answer names an upload id");
    assert_upload_id(upload_id);
    assert_eq!(created.bucket(), Some(BUCKET));
    assert_eq!(created.key(), Some("k"));

    let record = served.store.record(upload_id).await;
    assert!(is_open(&record), "a new session is Open: {record:?}");
    assert_eq!(record.object(), "b/k");
    assert_eq!(record.content_type(), Some("text/plain"));
    assert_eq!(
        record.clock_source(),
        WALL_CLOCK_SOURCE,
        "stamped under the clock the deployed reaper reads"
    );
    assert!(
        (before..=after).contains(&record.created_at_millis()),
        "created at {} ms, inside the test's wall-clock window {before}..={after}",
        record.created_at_millis()
    );
    assert_eq!(served.store.sessions().await.len(), 1);
    assert_eq!(served.store.count().await, 1, "mpuctl counts the session");
}

/// **(A)** A Create whose session record could not reach its later states inside the metadata
/// value ceiling (a short key, a 100,000-byte ASCII Content-Type) is `400 MetadataTooLarge`,
/// naming the measured bytes and the limit; a key of 1,024 bytes creates a session and one of
/// 1,025 bytes is `400 KeyTooLongError`. A refused Create writes nothing: no `mpu:` record, and
/// `mpuctl` byte-identical.
#[tokio::test]
async fn a_create_past_a_size_limit_is_refused_and_writes_nothing() {
    let served = start().await;
    // The ledger exists before the refusals, so "unchanged" compares a real count.
    served.create("/b/first").await;

    let before = served.store.snapshot().await;
    let content_type = format!("text/{}", "x".repeat(MAX_VALUE_BYTES - "text/".len()));
    assert_eq!(content_type.len(), 100_000);
    let reply = send_with(
        served.addr,
        "POST",
        "/b/k",
        "uploads",
        b"",
        &[("content-type", &content_type)],
    )
    .await;
    reply.expect(400, Some("MetadataTooLarge"), "a 100,000-byte Content-Type");
    let message = reply.element("Message").expect("a message");
    let numbers: Vec<usize> = message
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|run| run.parse().ok())
        .collect();
    assert!(
        numbers.contains(&MAX_VALUE_BYTES) && numbers.iter().any(|&n| n > MAX_VALUE_BYTES),
        "the message names the limit ({MAX_VALUE_BYTES}) and the measured bytes past it: \
         {message:?}"
    );
    assert_eq!(
        served.store.snapshot().await,
        before,
        "a refused Create writes nothing"
    );

    let longest = "é".repeat(512);
    assert_eq!(longest.len(), 1024);
    let upload_id = served.create(&format!("/b/{}", encode(&longest))).await;
    let record = served.store.record(&upload_id).await;
    assert_eq!(record.object(), format!("b/{longest}"));
    assert!(is_open(&record));
    assert_eq!(served.store.count().await, 2);

    let before = served.store.snapshot().await;
    let too_long = format!("{longest}a");
    assert_eq!(too_long.len(), 1025);
    let reply = send(
        served.addr,
        "POST",
        &format!("/b/{}", encode(&too_long)),
        "uploads",
        b"",
    )
    .await;
    reply.expect(400, Some("KeyTooLongError"), "a 1,025-byte key");
    assert_eq!(
        served.store.snapshot().await,
        before,
        "a refused Create writes nothing"
    );
}

/// **(A)** With the ledger planted at its cap (`count == max_sessions`, the shipped profile), a
/// Create is `503 SlowDown` and writes nothing.
#[tokio::test]
async fn a_full_ledger_answers_503_slow_down_and_writes_nothing() {
    let served = start().await;
    let shipped = Budget::shipped();
    let full = ledger_bytes(shipped.max_sessions(), &shipped);
    served
        .store
        .plant(
            WriteBatch::new()
                .require_absent(MPUCTL_KEY.to_vec())
                .put(MPUCTL_KEY.to_vec(), full.to_vec()),
            "plant a full ledger",
        )
        .await;

    let before = served.store.snapshot().await;
    let reply = send(served.addr, "POST", "/b/one-more", "uploads", b"").await;
    reply.expect(503, Some("SlowDown"), "a Create past max_sessions");
    assert_eq!(
        served.store.snapshot().await,
        before,
        "a refused Create writes nothing"
    );
    assert_eq!(served.store.ledger().await, Some(full), "mpuctl unchanged");
}

/// **(A)** Ten Creates at once on an empty store, as aws-cli's default concurrency sends them,
/// all succeed: the ledger's bootstrap and its compare-and-set serialize them, and none is
/// refused for contention.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_concurrent_creates_on_an_empty_store_all_succeed() {
    let served = start().await;
    assert_eq!(
        served.store.ledger().await,
        None,
        "the store starts with no ledger"
    );
    let client = sdk_client(served.addr);
    let creates: Vec<_> = (0..10)
        .map(|i| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .create_multipart_upload()
                    .bucket(BUCKET)
                    .key(format!("c{i}"))
                    .send()
                    .await
            })
        })
        .collect();
    let mut upload_ids = BTreeSet::new();
    for (i, create) in creates.into_iter().enumerate() {
        let created = create
            .await
            .expect("the create task")
            .unwrap_or_else(|err| panic!("create c{i}: {}", DisplayErrorContext(&err)));
        let upload_id = created.upload_id().expect("an upload id");
        assert_upload_id(upload_id);
        upload_ids.insert(upload_id.to_string());
    }
    assert_eq!(upload_ids.len(), 10, "ten distinct uploads");
    for upload_id in &upload_ids {
        assert!(is_open(&served.store.record(upload_id).await));
    }
    assert_eq!(served.store.sessions().await.len(), 10);
    assert_eq!(served.store.count().await, 10);
}

/// **(A, D) Key identity in the XML.** A key holding a carriage return, alone or before a line
/// feed, comes back in `InitiateMultipartUploadResult` exactly as it was sent: the raw body holds
/// no carriage-return byte (a raw one would read back as a line feed, XML 1.0 §2.11), and the
/// SDK's parsed key is the key sent. A key holding U+0001, which no XML 1.0 document can carry
/// (the `Char` production, §2.2), still creates its session, and the answer leaves the name out
/// rather than alter it: the body is exactly the well-formed document naming the bucket and the
/// upload id and nothing else, with no U+0001 byte, the SDK's key is `None`, and the session
/// targets the key as sent.
#[tokio::test]
async fn a_create_names_its_key_exactly_or_leaves_it_out() {
    let served = start().await;
    let client = sdk_client(served.addr);

    for key in ["cr\rkey", "crlf\r\nkey"] {
        let path = format!("/b/{}", encode(key));
        let reply = send(served.addr, "POST", &path, "uploads", b"").await;
        reply.expect(200, None, &format!("Create of {key:?}"));
        assert!(
            !reply.body.contains(&b'\r'),
            "no carriage-return byte in the answer to {key:?}: {:?}",
            reply.text()
        );
        let upload_id = reply.element("UploadId").expect("an upload id");
        assert_eq!(
            served.store.record(&upload_id).await.object(),
            format!("b/{key}")
        );

        let created = client
            .create_multipart_upload()
            .bucket(BUCKET)
            .key(key)
            .send()
            .await
            .unwrap_or_else(|err| panic!("SDK Create of {key:?}: {}", DisplayErrorContext(&err)));
        assert_eq!(created.key(), Some(key), "the SDK reads the key sent");
        assert_eq!(
            served
                .store
                .record(created.upload_id().expect("an upload id"))
                .await
                .object(),
            format!("b/{key}")
        );
    }

    let key = "ctl\u{1}key";
    let reply = send(
        served.addr,
        "POST",
        &format!("/b/{}", encode(key)),
        "uploads",
        b"",
    )
    .await;
    reply.expect(200, None, "Create of a key holding U+0001");
    let upload_id = reply.element("UploadId").expect("an upload id");
    assert_upload_id(&upload_id);
    assert!(
        !reply.body.contains(&0x01),
        "no U+0001 byte: {:?}",
        reply.text()
    );
    assert_eq!(
        reply.element("Key"),
        None,
        "no <Key> element: {:?}",
        reply.text()
    );
    assert_eq!(
        reply.text(),
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Bucket>b</Bucket><UploadId>{upload_id}</UploadId>\
             </InitiateMultipartUploadResult>"
        ),
        "exactly the well-formed document with the name left out"
    );
    let record = served.store.record(&upload_id).await;
    assert!(is_open(&record));
    assert_eq!(
        record.object(),
        "b/ctl\u{1}key",
        "the session targets the key as sent"
    );

    let created = client
        .create_multipart_upload()
        .bucket(BUCKET)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|err| panic!("SDK Create of {key:?}: {}", DisplayErrorContext(&err)));
    assert_eq!(created.key(), None, "the SDK reads no key");
    let upload_id = created.upload_id().expect("an upload id");
    assert_eq!(
        served.store.record(upload_id).await.object(),
        "b/ctl\u{1}key"
    );
}

// ---- (B) Abort, state by state ----------------------------------------------------------------

/// One planted state of (B): what it is, its `attempts`, its record's `state` spelled from the
/// session a real Create made, and the status and code an Abort of it answers. Each is planted at
/// epoch 1.
struct Cell {
    state: &'static str,
    attempts: u32,
    plant: fn(&SessionRecord) -> String,
    answer: (u16, Option<&'static str>),
}

/// **(B)** Abort answers the decision-3 cell of the state it finds (`0016:977`): `Open` is `204`
/// (the fence), `Aborting` is `204` again, `Completing` is `409 OperationAborted` and `Completed`
/// is `404 NoSuchUpload`; an unknown or a malformed id is `404 NoSuchUpload`. Each planted record
/// is byte-identical afterwards, and object `k` answers HEAD `200` after every Abort.
///
/// The `Aborting`, `Completing` and `Completed` sessions are planted as canonical bytes over a
/// session a real Create made, so the ledger counts them.
#[tokio::test]
async fn abort_answers_the_cell_of_each_session_state() {
    let served = start().await;
    let etag = served.put(K, K_BYTES).await;

    let upload = served.create(K).await;
    served
        .abort(K, &upload)
        .await
        .expect(204, None, "Abort of an Open session");
    assert!(
        is_aborting(&served.store.record(&upload).await),
        "the fence moved the session to Aborting"
    );
    served
        .assert_k_intact(&etag, "Abort of an Open session")
        .await;

    for cell in [
        Cell {
            state: "Aborting",
            attempts: 0,
            plant: |_| "{\"kind\":\"Aborting\"}".to_string(),
            answer: (204, None),
        },
        Cell {
            state: "Completing",
            attempts: 1,
            plant: |record| completing(record, 1),
            answer: (409, Some("OperationAborted")),
        },
        Cell {
            state: "Completed",
            attempts: 1,
            plant: completed,
            answer: (404, Some("NoSuchUpload")),
        },
    ] {
        let upload = served.create(K).await;
        let planted = served
            .store
            .restate(&upload, 1, cell.attempts, cell.plant)
            .await;
        let context = format!("Abort of a {} session", cell.state);
        let (status, code) = cell.answer;
        served
            .abort(K, &upload)
            .await
            .expect(status, code, &context);
        assert_eq!(
            served.store.session(&upload).await,
            Some(planted),
            "{context}: the record is byte-identical"
        );
        served.assert_k_intact(&etag, &context).await;
    }

    for (upload_id, what) in [
        (UNKNOWN_ID, "an unknown id"),
        (MALFORMED_ID, "a malformed id"),
    ] {
        let before = served.store.snapshot().await;
        served.abort(K, upload_id).await.expect(
            404,
            Some("NoSuchUpload"),
            &format!("Abort of {what}"),
        );
        assert_eq!(served.store.snapshot().await, before, "Abort of {what}");
        served
            .assert_k_intact(&etag, &format!("Abort of {what}"))
            .await;
    }
}

// ---- (C) Abort's teardown is the reaper's -----------------------------------------------------

/// **(C)** An Abort answers `204` once its fence lands and sends nothing more: the session is
/// `Aborting` with its `retire:bytes:` obligation present, `mpuctl.count` is unchanged, and a
/// second Abort answers `204` writing nothing, so across both the store logged exactly one commit
/// after the Create, the fence. The teardown is the reaper's (`0016:575`): the deployed reaper's
/// record-only pass (`reconcile_step` with only its reaper input, as the operator one-shot and the
/// no-fleet custodian run it) removes the session within a few passes, the count returns to its
/// value before the Create, and the upload id is then `404 NoSuchUpload`.
#[tokio::test]
async fn abort_fences_and_the_reaper_tears_down() {
    let served = start().await;
    // A session that stays, so the count compared is a real ledger's.
    served.create("/b/stays").await;
    let prior = served.store.count().await;
    let upload = served.create(K).await;
    assert_eq!(served.store.count().await, prior + 1);

    let mark = served.store.mark();
    served
        .abort(K, &upload)
        .await
        .expect(204, None, "Abort of an Open session");
    let record = served.store.record(&upload).await;
    assert!(is_aborting(&record), "fenced to Aborting: {record:?}");
    let obligation = format!("retire:bytes:s:{upload}:");
    let obligations = served
        .store
        .inner
        .scan(obligation.as_bytes())
        .await
        .expect("scan the obligation");
    assert_eq!(
        obligations.len(),
        1,
        "the fence installed its teardown obligation: {obligations:?}"
    );
    assert_eq!(served.store.count().await, prior + 1, "still counted");

    served
        .abort(K, &upload)
        .await
        .expect(204, None, "a second Abort of the same upload");
    let commits = served.store.commits_since(mark);
    assert_eq!(
        commits.len(),
        1,
        "exactly one commit across both Aborts, the fence: {commits:?}"
    );
    assert!(
        commits[0].contains(&session_key(&upload))
            && commits[0]
                .iter()
                .any(|key| key.starts_with(obligation.as_bytes())),
        "the one commit is the fence, putting the session and its obligation: {commits:?}"
    );

    // The deployed reaper's record-only pass over the same store.
    let coordination = MemCoordination::new();
    let custodian = Custodian::elect(&coordination, "zone-668-abort")
        .await
        .expect("leader election over the in-memory coordination seam");
    let mut zone = FencedZone::new();
    zone.install(custodian.leadership());
    let clock = ManualClock::new(wall_millis());
    let policy = ReaperPolicy::default();
    let reaper = ReaperContext {
        meta: served.store.inner.as_ref(),
        clock: &clock,
        clock_source: WALL_CLOCK_SOURCE,
        policy: &policy,
    };
    let mut passes = 0;
    while served.store.session(&upload).await.is_some() {
        assert!(
            passes < REAPER_PASSES,
            "the reaper removed the session within {REAPER_PASSES} passes"
        );
        let step = reconcile_step(
            &zone,
            &custodian,
            None,
            None,
            None,
            None,
            Some(&reaper),
            clock.now_millis(),
        )
        .await
        .expect("a reaper pass");
        assert_ne!(step, Reconciled::Blocked, "pass {passes} was refused");
        passes += 1;
    }
    assert_eq!(
        served.store.count().await,
        prior,
        "the count is back to its value before the Create"
    );
    served.abort(K, &upload).await.expect(
        404,
        Some("NoSuchUpload"),
        "Abort after the reaper's terminal delete",
    );
}

// ---- (E) An upload id acts only on its own target --------------------------------------------

/// **(E)** An Abort naming upload `U` acts only on the bucket and key `U` was created for: on
/// another key or another bucket it is `404 NoSuchUpload`, and `U` stays `Open`. A bucket segment
/// that decodes to a name with a slash is `400 InvalidBucketName` (#667's guard), even where
/// bucket and key together spell `U`'s object, and writes nothing.
#[tokio::test]
async fn an_upload_id_acts_only_on_its_own_target() {
    let served = start().await;
    served.store.seed_bucket("b2").await;

    let upload = served.create(K).await;
    for path in ["/b/other", "/b2/k"] {
        served.abort(path, &upload).await.expect(
            404,
            Some("NoSuchUpload"),
            &format!("Abort of {K}'s upload on {path}"),
        );
        assert!(
            is_open(&served.store.record(&upload).await),
            "after an Abort on {path}, the upload is still Open"
        );
    }

    let nested = served.create("/b/a/k").await;
    let before = served.store.snapshot().await;
    served.abort("/b%2Fa/k", &nested).await.expect(
        400,
        Some("InvalidBucketName"),
        "Abort of /b/a/k's upload on /b%2Fa/k",
    );
    assert!(is_open(&served.store.record(&nested).await));
    assert_eq!(
        served.store.snapshot().await,
        before,
        "no session record changed or appeared"
    );
}

// ---- (W) Nothing changes until the request has arrived whole and as signed ---------------------

/// How one (W) case frames its request.
#[derive(Debug, Clone, Copy)]
enum Torn {
    /// W1: signed as the empty body, sent `x` with `Content-Length: 1`.
    DigestMismatch,
    /// W2: `Content-Length: 10`, three bytes sent, then the write half shut.
    Truncated,
    /// W3: `Transfer-Encoding: chunked` with a malformed chunk-size line.
    BadChunkSize,
    /// W4: `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, `x-amz-decoded-content-length: 0`, and a body
    /// that is not `aws-chunked` framing.
    NotAwsChunked,
    /// W5: a correctly signed body one byte over the cap.
    OverCap,
}

/// Send `method` on `path` with `query`, framed as `torn` says, and return the raw bytes the
/// server sent before it closed.
async fn send_torn(addr: SocketAddr, method: &str, path: &str, query: &str, torn: Torn) -> Vec<u8> {
    let host = addr.to_string();
    let date = amz_date();
    let signed = |body: &[u8]| {
        sign(
            method,
            path,
            query,
            &host,
            &date,
            body,
            &credentials(),
            REGION,
            "s3",
        )
    };
    match torn {
        Torn::DigestMismatch => {
            let head = head(
                addr,
                method,
                path,
                query,
                &signed(b""),
                &[("content-length", "1")],
            );
            exchange(addr, &head, b"x", false).await
        }
        Torn::Truncated => {
            let head = head(
                addr,
                method,
                path,
                query,
                &signed(b"0123456789"),
                &[("content-length", "10")],
            );
            exchange(addr, &head, b"012", true).await
        }
        Torn::BadChunkSize => {
            let head = head(
                addr,
                method,
                path,
                query,
                &signed(b"abc"),
                &[("transfer-encoding", "chunked")],
            );
            exchange(addr, &head, b"zz\r\nabc\r\n0\r\n\r\n", false).await
        }
        Torn::NotAwsChunked => {
            let decoded = [("x-amz-decoded-content-length", "0")];
            let streaming = sign_with_payload_hash_and_headers(
                method,
                path,
                query,
                &host,
                &date,
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                &decoded,
                &credentials(),
                REGION,
                "s3",
            );
            let body = b"this is not aws-chunked framing";
            let length = body.len().to_string();
            let head = head(
                addr,
                method,
                path,
                query,
                &streaming,
                &[
                    decoded[0],
                    ("content-encoding", "aws-chunked"),
                    ("content-length", &length),
                ],
            );
            exchange(addr, &head, body, false).await
        }
        Torn::OverCap => {
            let body = vec![b'x'; SESSION_BODY_CAP + 1];
            let length = body.len().to_string();
            let head = head(
                addr,
                method,
                path,
                query,
                &signed(&body),
                &[("content-length", &length)],
            );
            exchange(addr, &head, &body, false).await
        }
    }
}

/// Send `method` on `path` with `query` and an intact empty body under `UNSIGNED-PAYLOAD`.
async fn send_unsigned(addr: SocketAddr, method: &str, path: &str, query: &str) -> Reply {
    let signed = sign_with_payload_hash_and_headers(
        method,
        path,
        query,
        &addr.to_string(),
        &amz_date(),
        "UNSIGNED-PAYLOAD",
        &[],
        &credentials(),
        REGION,
        "s3",
    );
    let head = head(
        addr,
        method,
        path,
        query,
        &signed,
        &[("content-length", "0")],
    );
    let raw = exchange(addr, &head, b"", false).await;
    parse_response(&raw, false).unwrap_or_else(|e| {
        panic!(
            "{method} {path}?{query}: {e}\nraw response: {}",
            String::from_utf8_lossy(&raw)
        )
    })
}

/// **(W)** Create on `/b/k2` and Abort of a live upload `U`, each with a body that did not arrive
/// whole and as signed, change nothing: no new `mpu:` record, `mpuctl` byte-identical, and `U`
/// still `Open`, byte-identical. A digest that does not match (W1) is `400
/// XAmzContentSHA256Mismatch`, a truncated body (W2) and a malformed chunk-size line (W3) get no
/// `2xx`, a streaming body that is not `aws-chunked` framing (W4) is `400 InvalidRequest`, and a
/// body one byte over the cap (W5) is `400 MaxMessageLengthExceeded`. An intact empty body under
/// `UNSIGNED-PAYLOAD` is served as a signed one is.
#[tokio::test]
async fn a_body_that_is_not_whole_and_as_signed_changes_nothing() {
    let served = start().await;
    let upload = served.create(K).await;
    let abort_query = format!("uploadId={upload}");
    let targets = [
        ("POST", "/b/k2", "uploads", "Create on /b/k2"),
        ("DELETE", K, abort_query.as_str(), "Abort of U"),
    ];
    let cases = [
        (
            Torn::DigestMismatch,
            Some((400, "XAmzContentSHA256Mismatch")),
        ),
        (Torn::Truncated, None),
        (Torn::BadChunkSize, None),
        (Torn::NotAwsChunked, Some((400, "InvalidRequest"))),
        (Torn::OverCap, Some((400, "MaxMessageLengthExceeded"))),
    ];
    for (method, path, query, verb) in targets {
        for (torn, answer) in cases {
            let context = format!("{verb}, {torn:?}");
            let before = served.store.snapshot().await;
            let u_before = served.store.session(&upload).await;
            let raw = send_torn(served.addr, method, path, query, torn).await;
            match answer {
                Some((status, code)) => parse_response(&raw, false)
                    .unwrap_or_else(|e| {
                        panic!("{context}: {e}\nraw: {}", String::from_utf8_lossy(&raw))
                    })
                    .expect(status, Some(code), &context),
                None => assert!(
                    !raw.starts_with(b"HTTP/1.1 2") && !raw.starts_with(b"HTTP/1.0 2"),
                    "{context}: no 2xx answer, got {}",
                    String::from_utf8_lossy(&raw)
                ),
            }
            assert_eq!(
                served.store.snapshot().await,
                before,
                "{context}: no session record and no ledger byte changed"
            );
            assert_eq!(
                served.store.session(&upload).await,
                u_before,
                "{context}: U byte-identical"
            );
            assert!(
                is_open(&served.store.record(&upload).await),
                "{context}: U still Open"
            );
        }
    }

    // The positive control: an intact empty body under `UNSIGNED-PAYLOAD` is served.
    let created = send_unsigned(served.addr, "POST", "/b/k2", "uploads").await;
    created.expect(200, None, "Create under UNSIGNED-PAYLOAD");
    let other = created.element("UploadId").expect("an upload id");
    assert!(is_open(&served.store.record(&other).await));
    send_unsigned(served.addr, "DELETE", K, &abort_query)
        .await
        .expect(204, None, "Abort under UNSIGNED-PAYLOAD");
    assert!(is_aborting(&served.store.record(&upload).await));
}

// ---- (H) A dropped request never drops a commit that may have been sent ----------------------

/// **(H)** A Create whose request future is dropped while its admission commit is in flight still
/// settles that commit: released as applied-but-unknown, the commit's own future runs to its
/// return, core reads `mpu:<id>` after the release to settle it, and the session is installed and
/// counted.
#[tokio::test]
async fn a_dropped_create_still_settles_its_admission_commit() {
    let served = start().await;
    let before = served.store.count().await;
    let mark = served.store.mark();
    let (held, release) = served.store.hold_next_commit();

    let mut request = Box::pin(served.gateway.create_multipart_upload(BUCKET, "k", None));
    let batch = tokio::select! {
        answer = &mut request => panic!(
            "Create answered {:?} with no admission commit held",
            answer.map_err(|err| err.to_string())
        ),
        held = held => held.expect("the held batch"),
        () = tokio::time::sleep(DEADLINE) => panic!("no admission commit within {DEADLINE:?}"),
    };
    drop(request);
    let upload_id = upload_id_of(&batch);
    assert!(
        release.send(()).is_ok(),
        "the held admission commit was dropped with the request"
    );

    let key = session_key(&upload_id);
    eventually("the dropped Create's settling read", || async {
        let calls = served.store.calls_since(mark);
        let released = calls.iter().position(|c| matches!(c, Call::Released))?;
        let settled = calls[released..]
            .iter()
            .any(|c| matches!(c, Call::Get { key: read, .. } if *read == key));
        settled.then_some(())
    })
    .await;
    eventually("the held commit's future to end", || async {
        let calls = served.store.calls_since(mark);
        calls
            .iter()
            .any(|c| matches!(c, Call::HeldReturned | Call::HeldDropped))
            .then_some(calls)
    })
    .await;
    let calls = served.store.calls_since(mark);
    assert!(
        calls.iter().any(|c| matches!(c, Call::HeldReturned))
            && !calls.iter().any(|c| matches!(c, Call::HeldDropped)),
        "the held commit's future ran to its return: {calls:?}"
    );
    assert!(is_open(&served.store.record(&upload_id).await));
    assert_eq!(served.store.count().await, before + 1);
}

/// **(H)** The same for an Abort, holding its fence: released as applied-but-unknown, the
/// fence's future runs to its return, and core's settling read of `mpu:<id>` after the release
/// returns bytes that decode to `Aborting`. The session stays `Aborting`: nothing after the fence
/// is the gateway's.
#[tokio::test]
async fn a_dropped_abort_still_settles_its_fence() {
    let served = start().await;
    let upload_id = match served
        .gateway
        .create_multipart_upload(BUCKET, "k", None)
        .await
        .expect("create")
    {
        MultipartCreateAnswer::Created { upload_id } => upload_id,
        refused => panic!("Create answered {refused:?}"),
    };
    let mark = served.store.mark();
    let (held, release) = served.store.hold_next_commit();

    let mut request = Box::pin(
        served
            .gateway
            .abort_multipart_upload(BUCKET, "k", &upload_id),
    );
    let batch = tokio::select! {
        answer = &mut request => panic!(
            "Abort answered {:?} with no fence held",
            answer.map_err(|err| err.to_string())
        ),
        held = held => held.expect("the held batch"),
        () = tokio::time::sleep(DEADLINE) => panic!("no fence commit within {DEADLINE:?}"),
    };
    drop(request);
    let key = session_key(&upload_id);
    assert!(
        batch.puts.iter().any(|(put, _)| *put == key),
        "the held commit is the fence, putting the session"
    );
    assert!(
        release.send(()).is_ok(),
        "the held fence was dropped with the request"
    );

    let settling = eventually("the dropped Abort's settling read", || async {
        let calls = served.store.calls_since(mark);
        let released = calls.iter().position(|c| matches!(c, Call::Released))?;
        calls[released..].iter().find_map(|c| match c {
            Call::Get { key: read, found } if *read == key => Some(found.clone()),
            _ => None,
        })
    })
    .await;
    let settling = settling.expect("the settling read found the session");
    let settled = decode_session_record(&settling).expect("a canonical session record");
    assert!(
        is_aborting(&settled),
        "the settling read found the fenced session, got {:?}",
        settled.state()
    );
    eventually("the held fence's future to end", || async {
        let calls = served.store.calls_since(mark);
        calls
            .iter()
            .any(|c| matches!(c, Call::HeldReturned | Call::HeldDropped))
            .then_some(())
    })
    .await;
    let calls = served.store.calls_since(mark);
    assert!(
        calls.iter().any(|c| matches!(c, Call::HeldReturned))
            && !calls.iter().any(|c| matches!(c, Call::HeldDropped)),
        "the held fence's future ran to its return: {calls:?}"
    );
    assert!(is_aborting(&served.store.record(&upload_id).await));
}

/// **(H)** Over the wire, with every commit answered `CommitUnknownResult { may_still_commit:
/// true }` and none applied, Create and Abort each answer `500 InternalError`: a batch that may
/// still land is never answered as a protocol outcome.
#[tokio::test]
async fn a_commit_left_in_doubt_answers_500() {
    let served = start().await;
    let upload_id = served.create(K).await;
    served.store.doubt_every_commit();

    let before = served.store.snapshot().await;
    let mark = served.store.mark();
    send(served.addr, "POST", "/b/other", "uploads", b"")
        .await
        .expect(
            500,
            Some("InternalError"),
            "Create with its commit in doubt",
        );
    served.abort(K, &upload_id).await.expect(
        500,
        Some("InternalError"),
        "Abort with its fence in doubt",
    );
    assert_eq!(
        served.store.snapshot().await,
        before,
        "no doubted batch was applied"
    );
    assert!(is_open(&served.store.record(&upload_id).await));

    // Each answer came from core's in-doubt ending, not from a refusal before any commit: each
    // verb sent at least one commit, and every commit was answered unknown.
    let sessions_put: Vec<Vec<u8>> = served
        .store
        .commits_since(mark)
        .into_iter()
        .flatten()
        .filter(|key| key.starts_with(b"mpu:"))
        .collect();
    let fenced = session_key(&upload_id);
    assert!(
        sessions_put.iter().any(|key| *key != fenced),
        "Create sent an admission commit"
    );
    assert!(sessions_put.contains(&fenced), "Abort sent a fence commit");
}
