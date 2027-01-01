//! **S3 CompleteMultipartUpload, end to end** (issue #670, the last child of #508): a Complete
//! publishes exactly the parts its client named, in part-number order, under the settled
//! multipart ETag, from a body that arrived whole and authenticated, on the target its upload was
//! created for; and it answers every other state of the upload as proposal 0016's table does.
//! Once published, the upload's part records are drained and the bytes it no longer names are
//! orphan-marked, while nothing it published is.
//!
//! Every gateway here is served in-process by the production entry point
//! `wyrd_server::cli::serve_s3`, over a real `Gateway` on a redb store in memory and chunks on a
//! temp dir, with the chunk size lowered to 64 KiB, so a 5 MiB part spans 80 chunks and a
//! three-part object more than one metadata value holds (a segmented publication). The test keeps
//! its own handle on that store through [`Watched`], which forwards every call to it and logs the
//! call; on request it holds Complete's fence commit or answers every commit as possibly still
//! landing. Nothing else is stubbed: the router, the SigV4 verifier, the `aws-chunked` decoder,
//! the gateway, core's Complete and the custodian's retirement drain all run as in production.
//! Every answer is checked as an exact status and an exact S3 error code.
//!
//! * **(A) Round trip**: [`a_multipart_upload_round_trips_byte_identical_under_the_settled_etag`].
//! * **(B) The aws-cli v2 body**: [`a_complete_body_carrying_checksum_children_publishes`].
//! * **(C) The body is the request**: [`a_complete_body_that_is_not_well_formed_is_malformed_xml`]
//!   and [`a_complete_body_is_authenticated_before_anything_publishes`]; and a body its client
//!   left outside the signature (#1459):
//!   [`a_complete_sent_unsigned_payload_publishes_only_what_the_upload_holds`].
//! * **The answer table**: [`complete_refusals_on_an_open_upload_publish_nothing`],
//!   [`a_completed_upload_answers_only_an_identical_retry`],
//!   [`a_completing_upload_answers_operation_aborted_or_entity_too_small`] and, for an ETag no
//!   recorded part can carry, [`an_etag_no_part_can_carry_is_answered_by_state_then_order`].
//! * **(D) After publication**:
//!   [`publication_drains_its_part_records_and_orphans_only_bytes_it_no_longer_names`].
//! * **(E) Target and alias**: [`an_upload_id_completes_only_its_own_target`].
//! * **(F) The restored image**, the gate failing closed on a record it cannot read included:
//!   [`an_unfinished_restore_fence_generation_refuses_every_multipart_verb`].
//! * **(G) Behind the reaper gate**: [`complete_is_served_only_once_the_reaper_is_declared`]. Every
//!   gateway start goes through [`serve`], which holds a file-local lock while it sets or removes
//!   `WYRD_S3_MULTIPART_REAPER_DEPLOYED` and until the `serve_s3` it starts has answered a
//!   request, and `serve_s3` reads the variable before it serves anything. So no test changes the
//!   variable under another's start. Every gateway but (G)'s undeclared one is served with it
//!   `true`.
//! * **(H) A Complete once sent runs to its end**: [`a_dropped_complete_still_publishes`],
//!   [`a_complete_whose_fence_stays_in_doubt_publishes_nothing`],
//!   [`a_complete_left_in_doubt_answers_500`] and [`a_complete_core_stops_answers_500`].
//!
//! Waits are deadlines on a polled condition, never a fixed sleep. On the base (#1194, before
//! #670) every test fails by assertion, never by a build error, because this file uses only API
//! the base already has: Complete answers `501 NotImplemented` there and the seam's Complete
//! answers `NotImplemented` at once, so no fence is ever held.

#![forbid(unsafe_code)]

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use aws_credential_types::Credentials as SdkCredentials;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::DisplayErrorContext;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_sdk_s3::Client;
use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self, dirent_key, inode_key, orphan_key, ChunkRef, DirentRecord, InodeRecord, ORPHAN_PREFIX,
};
use wyrd_core::multipart::{
    decode_fence_generation, decode_part_record, decode_session_record, mpu_key, part_key,
    FenceGeneration, PartNumber, SessionRecord, SessionState, UploadId, MAX_MAP_CHUNKS,
    MPUFENCE_KEY,
};
use wyrd_gateway_core::{MultipartCompleteAnswer, MultipartGateway, NamedParts};
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign_with_payload_hash_and_headers, signing_key_for, Credentials,
    SignedHeaders, StreamingContext,
};
use wyrd_gateway_s3::streaming::{sign_chunk, sign_trailer};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_traits::{
    BoxError, CommitOutcome, CommitUnknownResult, FragmentId, MetadataStore, Result, ScanPage,
    WriteBatch,
};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The variable a deployment declares its multipart reaper with.
const REAPER_DECLARATION: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// The bucket every test addresses, a second one (E) names, and the object most uploads target.
const BUCKET: &str = "b";
const OTHER_BUCKET: &str = "b2";
const K: &str = "/b/k";

/// The chunk size every gateway here splits a part into, lowered from the production 1 MiB.
const CHUNK: usize = 64 * 1024;
const MIB: usize = 1024 * 1024;
/// S3's smallest **non-final** part: 5 MiB.
const MIN_PART: usize = 5 * MIB;

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a polled condition may take to hold.
const DEADLINE: Duration = Duration::from_secs(30);
/// How long a poll waits between two looks.
const POLL: Duration = Duration::from_millis(10);

/// Where the gateway logs a Complete it answered `500`.
const MULTIPART_TARGET: &str = "wyrd.gateway.multipart";

/// The gateway's persisted inode counter, which `alloc_inode` advances by one commit per id.
const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";

/// The S3 namespace a stock SDK puts on a `<CompleteMultipartUpload>` body.
const S3_NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

type Backend = Gateway<Watched, FsChunkStore, MemCoordination>;

// ---- the log capture ----------------------------------------------------------------------------

/// One event the process-wide log capture saw: its target, its level and its fields as text.
#[derive(Debug, Clone)]
struct Captured {
    target: String,
    level: Level,
    fields: Vec<(String, String)>,
}

impl Captured {
    fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(found, _)| found == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Collects every event's fields as text: a string as it is, anything else as its `Debug`.
#[derive(Default)]
struct Fields(Vec<(String, String)>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .push((field.name().to_string(), format!("{value:?}")));
    }
}

/// The log capture: a `tracing` layer that keeps every event it is handed, from every test.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Captured>>>);

impl<S: Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let metadata = event.metadata();
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Captured {
                target: metadata.target().to_string(),
                level: *metadata.level(),
                fields: fields.0,
            });
    }
}

impl Capture {
    /// Every event at `error` on the gateway's multipart target naming upload `upload_id`.
    fn errors_naming(&self, upload_id: &str) -> Vec<Captured> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|event| {
                event.level == Level::ERROR
                    && event.target == MULTIPART_TARGET
                    && event.field("upload_id") == Some(upload_id)
            })
            .cloned()
            .collect()
    }
}

/// **The process's one log capture**, installed as its global subscriber by the first call, which
/// every gateway start makes before it builds anything ([`serve`]): `tracing` caches each
/// callsite's interest the first time it is hit, so a callsite hit before the capture is in place
/// could stay off for the whole binary. Tests share it and find their own events by upload id.
fn capture() -> &'static Capture {
    static CAPTURE: OnceLock<Capture> = OnceLock::new();
    CAPTURE.get_or_init(|| {
        let capture = Capture::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(capture.clone()),
        )
        .expect("this binary's only global subscriber");
        capture
    })
}

// ---- the store the test keeps a handle on ---------------------------------------------------

/// One store call [`Watched`] saw, in the order it saw them.
#[derive(Debug, Clone)]
enum Call {
    /// A point read.
    Get { key: Vec<u8> },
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

/// How a held commit answers once the test releases it. Either way its batch is first applied to
/// the redb store, inside the held commit's own future.
#[derive(Debug, Clone, Copy)]
enum Release {
    /// A plain `Committed`: core goes on from a fence it owns.
    Committed,
    /// `CommitUnknownResult { may_still_commit: false }`: the outcome is unknown and the batch is
    /// out of flight, so core settles it by a read.
    Unknown,
}

/// A commit the test asked [`Watched`] to hold: the next one that puts the key `on`.
struct Trap {
    on: Vec<u8>,
    answer: Release,
    /// Told the held batch once the commit is held.
    held: oneshot::Sender<WriteBatch>,
    /// The test's release.
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
struct Watch {
    calls: Vec<Call>,
    trap: Option<Trap>,
    /// Answer every commit but the inode counter's `CommitUnknownResult { may_still_commit: true
    /// }`, unapplied.
    doubting: bool,
    /// Answer every read of this key with an error.
    unreadable: Option<Vec<u8>>,
}

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads directly. It logs every call the gateway makes, and on request
/// holds one chosen commit or doubts every commit.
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

    /// Hold the next commit that puts `key`, answering `answer` once released: the receiver hears
    /// its batch once it is held, and the sender releases it.
    fn hold_next_commit_putting(
        &self,
        key: Vec<u8>,
        answer: Release,
    ) -> (oneshot::Receiver<WriteBatch>, oneshot::Sender<()>) {
        let (held, on_held) = oneshot::channel();
        let (release, on_release) = oneshot::channel();
        lock(&self.watch).trap = Some(Trap {
            on: key,
            answer,
            held,
            release: on_release,
        });
        (on_held, release)
    }

    /// From now on, answer every commit as possibly still landing, and apply none — all but a
    /// commit that only advances the gateway's inode counter, which is applied as sent. Complete
    /// mints the published object's inode before core's first commit; were that commit doubted,
    /// Complete would answer 500 before core ran, and the test would prove nothing about core's
    /// commits.
    fn doubt_every_commit(&self) {
        lock(&self.watch).doubting = true;
    }

    /// From now on, fail every read of `key` (`None`: of no key), logged as a read.
    fn fail_reads_of(&self, key: Option<&[u8]>) {
        lock(&self.watch).unreadable = key.map(<[u8]>::to_vec);
    }

    /// The held commit's future: it waits for the release, then applies the batch inside this
    /// future and answers as the trap asked.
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
            Ok(()) => match (self.inner.commit(batch).await, trap.answer) {
                (Ok(CommitOutcome::Committed), Release::Committed) => Ok(CommitOutcome::Committed),
                (Ok(CommitOutcome::Committed), Release::Unknown) => Err(unknown(false)),
                (other, _) => {
                    Err(format!("a held batch did not apply at its release: {other:?}").into())
                }
            },
        };
        guard.returned = true;
        answer
    }

    // ---- the test's own reads and writes, straight to the redb store (not logged) ----

    async fn raw_get(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.expect("read the store")
    }

    async fn raw_scan(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Bytes)> {
        self.inner.scan(prefix).await.expect("scan the store")
    }

    /// The decoded session record of `upload_id`, which must exist.
    async fn record(&self, upload_id: &str) -> SessionRecord {
        let bytes = self
            .raw_get(&session_key(upload_id))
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

    /// Plant upload `upload_id`'s session, `Open@0` as Create wrote it, at `epoch` in the state
    /// `state` spells for its record, as the canonical bytes core decodes.
    async fn restate(
        &self,
        upload_id: &str,
        epoch: u64,
        state: impl FnOnce(&SessionRecord) -> String,
    ) {
        let open = self
            .raw_get(&session_key(upload_id))
            .await
            .expect("a session to plant");
        let record = decode_session_record(&open).expect("a canonical session record");
        let text = std::str::from_utf8(&open).expect("a session record is JSON text");
        let tail = "\"epoch\":0,\"attempts\":0,\"state\":{\"kind\":\"Open\"}}";
        let head = text
            .strip_suffix(tail)
            .unwrap_or_else(|| panic!("not the Open@0 record Create writes: {text}"));
        let planted = Bytes::from(format!(
            "{head}\"epoch\":{epoch},\"attempts\":1,\"state\":{}}}",
            state(&record)
        ));
        let decoded = decode_session_record(&planted).expect("the planted record is canonical");
        assert_eq!(decoded.epoch(), epoch);
        let batch = WriteBatch::new()
            .require(session_key(upload_id), open)
            .put(session_key(upload_id), planted);
        self.plant(batch, &format!("plant upload {upload_id}"))
            .await;
    }

    /// The chunks of the object `name` (`<bucket>/<key>`) as its inode's flat chunk map lists
    /// them; the object must exist and be flat.
    async fn object_chunks(&self, name: &str) -> Vec<ChunkRef> {
        let dirent = self
            .raw_get(&dirent_key(0, name))
            .await
            .unwrap_or_else(|| panic!("no dirent for {name}"));
        let DirentRecord { inode } = metadata::decode(&dirent).expect("a dirent record");
        let record = self
            .raw_get(&inode_key(inode))
            .await
            .unwrap_or_else(|| panic!("no inode {inode} for {name}"));
        let record: InodeRecord = metadata::decode(&record).expect("an inode record");
        record
            .chunk_map
            .as_flat()
            .unwrap_or_else(|| panic!("{name} is published flat"))
            .to_vec()
    }

    /// The chunks part `part_number` of `upload_id` is recorded with now; it must be staged.
    async fn part_chunks(&self, upload_id: &str, part_number: u32) -> Vec<ChunkRef> {
        let number = PartNumber::new(part_number).expect("a part number");
        let record = self
            .raw_get(&part_key(&upload_id_of(upload_id), number))
            .await
            .unwrap_or_else(|| panic!("no part {part_number} of {upload_id}"));
        let record = decode_part_record(&record).expect("a canonical part record");
        record.chunks().to_vec()
    }
}

#[async_trait]
impl MetadataStore for Watched {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if lock(&self.watch).unreadable.as_deref() == Some(key) {
            self.log(Call::Get { key: key.to_vec() });
            return Err("the test's store wrapper failed this read".into());
        }
        let found = self.inner.get(key).await?;
        self.log(Call::Get { key: key.to_vec() });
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
        let (doubted, trap) = {
            let mut watch = lock(&self.watch);
            watch.calls.push(Call::Commit {
                puts: batch.puts.iter().map(|(key, _)| key.clone()).collect(),
            });
            let trapped = watch
                .trap
                .as_ref()
                .is_some_and(|trap| batch.puts.iter().any(|(key, _)| *key == trap.on));
            let trap = if trapped { watch.trap.take() } else { None };
            let counter = batch.puts.len() == 1 && batch.puts[0].0 == NEXT_INODE_KEY;
            (watch.doubting && !counter, trap)
        };
        if doubted {
            return Err(unknown(true));
        }
        match trap {
            Some(trap) => self.held(batch, trap).await,
            None => self.inner.commit(batch).await,
        }
    }
}

// ---- the served gateway -----------------------------------------------------------------------

/// Whether the deployment a gateway is served in declares the multipart reaper.
#[derive(Debug, Clone, Copy)]
enum Reaper {
    Declared,
    Undeclared,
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
    /// The chunk store's directory, which must outlive every gateway over it.
    dir: Arc<tempfile::TempDir>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A fresh store with buckets `b` and `b2`, served at [`CHUNK`] with the reaper declared.
async fn start() -> Served {
    capture();
    let dir = Arc::new(tempfile::tempdir().expect("temp dir"));
    let store = Watched::new(RedbMetadataStore::in_memory().expect("redb"));
    store.seed_bucket(BUCKET).await;
    store.seed_bucket(OTHER_BUCKET).await;
    serve(store, dir, Reaper::Declared).await
}

/// **The one way this file starts a gateway**: over `store` and the chunks under `dir`, split at
/// [`CHUNK`], served through `serve_s3` in a deployment that declares the reaper or not, and
/// answering by the time this returns. `serve_s3` reads `WYRD_S3_MULTIPART_REAPER_DEPLOYED` once,
/// first, before it serves anything, so this holds a file-local lock from setting or removing the
/// variable until the gateway has answered a request, after that read.
async fn serve(store: Watched, dir: Arc<tempfile::TempDir>, reaper: Reaper) -> Served {
    capture();
    static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let starting = STARTING.lock().await;
    match reaper {
        Reaper::Declared => std::env::set_var(REAPER_DECLARATION, "true"),
        Reaper::Undeclared => std::env::remove_var(REAPER_DECLARATION),
    }
    let gateway = Arc::new(
        Gateway::new(
            store.clone(),
            FsChunkStore::open(dir.path()).expect("fs store"),
            MemCoordination::new(),
        )
        .with_chunk_size(CHUNK),
    );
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
        dir,
    };
    let probe = send(addr, "GET", "/b/no-such-key", "", b"").await;
    assert_eq!(probe.status, 404, "the probe GET: {}", probe.text());
    drop(starting);
    served
}

impl Served {
    /// `CreateMultipartUpload` of the object at `path`, which must succeed: its upload id.
    async fn create(&self, path: &str) -> String {
        let reply = send(self.addr, "POST", path, "uploads", b"").await;
        reply.expect(200, None, &format!("CreateMultipartUpload {path}"));
        reply
            .element("UploadId")
            .unwrap_or_else(|| panic!("no <UploadId> in {}", reply.text()))
    }

    /// `UploadPart` of `bytes` as part `part_number` of `upload_id` on `path`, which must
    /// succeed: its ETag as answered, quoted.
    async fn upload(&self, path: &str, upload_id: &str, part_number: u32, bytes: &[u8]) -> String {
        let query = format!("partNumber={part_number}&uploadId={upload_id}");
        let reply = send(self.addr, "PUT", path, &query, bytes).await;
        reply.expect(
            200,
            None,
            &format!("UploadPart {part_number} of {upload_id}"),
        );
        reply
            .header("etag")
            .expect("an UploadPart answers its ETag")
    }

    /// `CompleteMultipartUpload` of `upload_id` on `path` with the body `xml`, signed over it.
    async fn complete(&self, path: &str, upload_id: &str, xml: &[u8]) -> Reply {
        send(
            self.addr,
            "POST",
            path,
            &format!("uploadId={upload_id}"),
            xml,
        )
        .await
    }

    /// `AbortMultipartUpload` of `upload_id` on `path`.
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

    /// A GET of `path`'s bytes, which must answer `200`.
    async fn get_bytes(&self, path: &str) -> Vec<u8> {
        let reply = send(self.addr, "GET", path, "", b"").await;
        reply.expect(200, None, &format!("GET {path}"));
        reply.body
    }

    /// Fail unless `path` holds no object.
    async fn assert_absent(&self, path: &str, context: &str) {
        send(self.addr, "GET", path, "", b"").await.expect(
            404,
            Some("NoSuchKey"),
            &format!("{context}: GET {path}"),
        );
    }

    /// Fail unless `upload_id`'s session is still `Open`.
    async fn assert_open(&self, upload_id: &str, context: &str) {
        let record = self.store.record(upload_id).await;
        assert!(
            matches!(record.state(), SessionState::Open {}),
            "{context}: upload {upload_id} is still open, got {:?}",
            record.state()
        );
    }
}

/// A real `aws-sdk-s3` client pointed at the loopback gateway, with retries off so every answer
/// is the gateway's first, and every operation bounded at [`HTTP_TIMEOUT`].
fn sdk_client(addr: SocketAddr) -> Client {
    let http_client = aws_smithy_http_client::Builder::new().build_http();
    let timeouts = TimeoutConfig::builder()
        .operation_timeout(HTTP_TIMEOUT)
        .build();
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
        .timeout_config(timeouts)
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
        element_in(&self.text(), name)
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

    /// Fail unless this is the `<Message>` of an error that names `what`.
    fn expect_message_naming(&self, what: &str, context: &str) {
        let message = self
            .element("Message")
            .unwrap_or_else(|| panic!("{context}: no <Message> in {}", self.text()));
        assert!(
            message.contains(what),
            "{context}: the message names {what}: {message:?}"
        );
    }

    /// The ETag a `CompleteMultipartUploadResult` names, its quotes kept: `"<hex>-<n>"`.
    fn published_etag(&self, context: &str) -> String {
        self.expect(200, None, context);
        assert!(
            self.text().contains("<CompleteMultipartUploadResult"),
            "{context}: a CompleteMultipartUploadResult: {}",
            self.text()
        );
        self.element("ETag")
            .unwrap_or_else(|| panic!("{context}: no <ETag> in {}", self.text()))
            .replace("&quot;", "\"")
            .replace("&#34;", "\"")
    }
}

/// The text of the first `<name>` element of `text`, if any.
fn element_in(text: &str, name: &str) -> Option<String> {
    elements_in(text, name).into_iter().next()
}

/// The text of every `<name>` element of `text`, in document order.
fn elements_in(text: &str, name: &str) -> Vec<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        found.push(after[..end].to_string());
        rest = &after[end + close.len()..];
    }
    found
}

/// An ETag as the wire quotes it, `"<hex>"`, with its one pair of quotes removed, as the seam's
/// `NamedParts` carries it.
fn unquoted(etag: &str) -> String {
    etag.strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
        .unwrap_or_else(|| panic!("not a quoted ETag: {etag}"))
        .to_string()
}

/// The `x-amz-date` of a request signed now.
fn amz_date() -> String {
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now)
}

/// Send one SigV4-signed request whose payload hash is `body`'s own.
async fn send(addr: SocketAddr, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
    send_signed(addr, method, path, query, &sha256_hex(body), &[], body).await
}

/// Send `method` on `path` with `query`, signed as carrying a payload that hashes to
/// `payload_hash` and with the headers `signed_extra` signed beside the usual ones, then send
/// `body` (whatever it hashes to) and read the whole response.
async fn send_signed(
    addr: SocketAddr,
    method: &str,
    path: &str,
    query: &str,
    payload_hash: &str,
    signed_extra: &[(&str, &str)],
    body: &[u8],
) -> Reply {
    let signed = sign_with_payload_hash_and_headers(
        method,
        path,
        query,
        &addr.to_string(),
        &amz_date(),
        payload_hash,
        signed_extra,
        &credentials(),
        REGION,
        "s3",
    );
    let length = body.len().to_string();
    let mut headers = vec![("content-length", length.as_str())];
    headers.extend_from_slice(signed_extra);
    let raw = exchange(
        addr,
        &head(addr, method, path, query, &signed, &headers),
        body,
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

/// Write `head` and `body` to a fresh connection and read every byte the server sends before it
/// closes. Bounded: a server that never closes fails the test instead of hanging it.
async fn exchange(addr: SocketAddr, head: &str, body: &[u8]) -> Vec<u8> {
    let talk = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(head.as_bytes()).await.expect("write head");
        // A server that answers before it has read the whole body may close or reset the
        // connection under the write: what it sent before that is the answer.
        let _ = stream.write_all(body).await;
        let mut raw = Vec::new();
        let _ = stream.read_to_end(&mut raw).await;
        raw
    };
    tokio::time::timeout(HTTP_TIMEOUT, talk)
        .await
        .unwrap_or_else(|_| panic!("no end of the response within {HTTP_TIMEOUT:?}: {head}"))
}

/// How a Complete body is framed `aws-chunked`.
#[derive(Debug, Clone, Copy)]
enum Chunked {
    /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, every chunk signed; `tampered` names a chunk whose
    /// signature is not the one its bytes sign.
    Signed { tampered: Option<usize> },
    /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` with an `x-amz-checksum-crc32` trailer whose
    /// value is the body's own or not.
    SignedTrailer { right: bool },
    /// `STREAMING-UNSIGNED-PAYLOAD-TRAILER` declaring an `x-amz-checksum-crc32` trailer, which the
    /// body carries (with the right value) or leaves out.
    UnsignedTrailer { sent: bool },
    /// `STREAMING-UNSIGNED-PAYLOAD-TRAILER` with no `x-amz-trailer` header.
    UnsignedUndeclared,
}

/// Send `xml` as the `aws-chunked` body of a Complete of `upload_id` on `path`, framed in chunks
/// of `frame` bytes as `chunked` says, declaring `declared` de-framed bytes.
async fn send_chunked(
    addr: SocketAddr,
    path: &str,
    upload_id: &str,
    xml: &[u8],
    frame: usize,
    chunked: Chunked,
    declared: usize,
) -> Reply {
    let query = format!("uploadId={upload_id}");
    let amz_date = amz_date();
    let date = &amz_date[..8];
    let (payload_hash, signed_chunks, trailer) = match chunked {
        Chunked::Signed { .. } => ("STREAMING-AWS4-HMAC-SHA256-PAYLOAD", true, false),
        Chunked::SignedTrailer { .. } => ("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", true, true),
        Chunked::UnsignedTrailer { .. } => ("STREAMING-UNSIGNED-PAYLOAD-TRAILER", false, true),
        Chunked::UnsignedUndeclared => ("STREAMING-UNSIGNED-PAYLOAD-TRAILER", false, false),
    };
    let declared = declared.to_string();
    let mut extra = vec![
        ("content-encoding", "aws-chunked"),
        ("x-amz-decoded-content-length", declared.as_str()),
    ];
    if trailer {
        extra.push(("x-amz-trailer", "x-amz-checksum-crc32"));
    }
    let signed = sign_with_payload_hash_and_headers(
        "POST",
        path,
        &query,
        &addr.to_string(),
        &amz_date,
        payload_hash,
        &extra,
        &credentials(),
        REGION,
        "s3",
    );
    let (_, seed) = signed
        .authorization
        .rsplit_once("Signature=")
        .expect("the Authorization header ends in its signature");
    let ctx = StreamingContext {
        seed_signature: seed.to_string(),
        signing_key: signing_key_for(SECRET_KEY, date, REGION, "s3"),
        date_time: amz_date.clone(),
        scope: format!("{date}/{REGION}/s3/aws4_request"),
        signed: signed_chunks,
        trailer: None,
        decoded_content_length: None,
    };
    let tampered = match chunked {
        Chunked::Signed { tampered } => tampered,
        _ => None,
    };
    let mut framed = Vec::new();
    let mut previous = ctx.seed_signature.clone();
    for (index, data) in xml.chunks(frame).enumerate() {
        if signed_chunks {
            let signature = sign_chunk(&ctx, &previous, data);
            let sent = if tampered == Some(index) {
                sign_chunk(&ctx, &previous, b"other bytes")
            } else {
                signature.clone()
            };
            framed.extend_from_slice(
                format!("{:x};chunk-signature={sent}\r\n", data.len()).as_bytes(),
            );
            previous = signature;
        } else {
            framed.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
        }
        framed.extend_from_slice(data);
        framed.extend_from_slice(b"\r\n");
    }
    if signed_chunks {
        previous = sign_chunk(&ctx, &previous, b"");
        framed.extend_from_slice(format!("0;chunk-signature={previous}\r\n").as_bytes());
    } else {
        framed.extend_from_slice(b"0\r\n");
    }
    let crc = base64(&crc32(xml).to_be_bytes());
    let value = match chunked {
        Chunked::SignedTrailer { right: false } => base64(&(crc32(xml) ^ 1).to_be_bytes()),
        _ => crc,
    };
    let sends_trailer = matches!(
        chunked,
        Chunked::SignedTrailer { .. } | Chunked::UnsignedTrailer { sent: true }
    );
    if sends_trailer {
        framed.extend_from_slice(format!("x-amz-checksum-crc32:{value}\r\n").as_bytes());
        if signed_chunks {
            let canonical = format!("x-amz-checksum-crc32:{value}\n");
            let signature = sign_trailer(&ctx, &previous, &canonical);
            framed.extend_from_slice(format!("x-amz-trailer-signature:{signature}\r\n").as_bytes());
        }
    }
    framed.extend_from_slice(b"\r\n");
    let length = framed.len().to_string();
    let mut headers = vec![("content-length", length.as_str())];
    headers.extend_from_slice(&extra);
    let raw = exchange(
        addr,
        &head(addr, "POST", path, &query, &signed, &headers),
        &framed,
    )
    .await;
    parse_response(&raw, false).unwrap_or_else(|e| {
        panic!(
            "aws-chunked Complete ({chunked:?}): {e}\nraw response: {}",
            String::from_utf8_lossy(&raw)
        )
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A HEAD,
/// `204` or `304` has no body at all.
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
    let body = if head_only || status == 204 || status == 304 {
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

/// `len` bytes of a pattern seeded by `seed`: two seeds give two different bodies.
fn body(seed: u8, len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ u64::from(seed).wrapping_mul(0x0100_0000_01b3);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The lowercase-hex SHA-256 of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// **The independently computed oracle for a published multipart ETag**: lowercase hex of the
/// SHA-256 over the raw 32-byte SHA-256 digests of the parts, in ascending part-number order,
/// then `-` and the count of parts, quoted. Computed here from the part bodies, never from
/// anything the gateway answers, so a composition over the hex text, with separators or with the
/// part numbers mixed in would each fail it. Never an MD5 (ADR-0047).
fn expected_etag(bodies_in_part_order: &[&[u8]]) -> String {
    let mut outer = Sha256::new();
    for body in bodies_in_part_order {
        outer.update(Sha256::digest(body));
    }
    format!(
        "\"{}-{}\"",
        hex(&outer.finalize()),
        bodies_in_part_order.len()
    )
}

/// A `<CompleteMultipartUpload>` body naming `parts` as `(part number, ETag as answered)`, in the
/// order given, each `<Part>` with its members in the order a stock SDK writes them (`ETag`
/// first, `PartNumber` last) and the quotes of each ETag escaped as the SDK escapes them.
fn complete_xml(parts: &[(u32, &str)]) -> Vec<u8> {
    let mut xml = format!("<CompleteMultipartUpload xmlns=\"{S3_NAMESPACE}\">");
    for (number, etag) in parts {
        xml.push_str(&format!(
            "<Part><ETag>{}</ETag><PartNumber>{number}</PartNumber></Part>",
            etag.replace('"', "&quot;")
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml.into_bytes()
}

/// The reflected CRC-32 (IEEE) of `data`, bit by bit: an oracle independent of the gateway's
/// table-driven one.
fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFF_u32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Standard base64, padded.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for group in bytes.chunks(3) {
        let n = group
            .iter()
            .enumerate()
            .fold(0_u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..4 {
            if i <= group.len() {
                out.push(char::from(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn upload_id_of(upload_id: &str) -> UploadId {
    UploadId::new(upload_id).expect("a well-formed upload id")
}

fn session_key(upload_id: &str) -> Vec<u8> {
    mpu_key(&upload_id_of(upload_id))
}

/// Every `orphan:` position of `chunks`: one per fragment, on the server its placement names.
fn positions(chunks: &[ChunkRef]) -> Vec<Vec<u8>> {
    chunks
        .iter()
        .flat_map(|chunk| {
            chunk.placement.iter().enumerate().map(|(index, dserver)| {
                let index = u16::try_from(index).expect("a fragment index");
                orphan_key(
                    *dserver,
                    FragmentId {
                        chunk: chunk.id,
                        index,
                    },
                )
            })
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

/// An open upload on `/b/k` holding `parts` as `(part number, bytes)`: its id and each part's
/// ETag as answered, in the order given.
async fn staged(served: &Served, parts: &[(u32, &[u8])]) -> (String, Vec<String>) {
    let upload_id = served.create(K).await;
    let mut etags = Vec::new();
    for (number, bytes) in parts {
        etags.push(served.upload(K, &upload_id, *number, bytes).await);
    }
    (upload_id, etags)
}

// ---- (A) round trip -----------------------------------------------------------------------------

/// **(A)** Create, then three parts uploaded with `aws-sdk-s3` **out of order** (3, 1, 2): part 1
/// is 5 MiB + 7 B, so a non-final part that is not a whole number of chunks, part 2 exactly
/// 5 MiB, and part 3, the final one, 1,000 bytes. The SDK's Complete answers the settled ETag,
/// quoted, and a GET answers the three parts concatenated in part-number order, byte for byte.
/// The object spans 162 chunks, past what one flat chunk map holds, so it is published segmented.
#[tokio::test]
async fn a_multipart_upload_round_trips_byte_identical_under_the_settled_etag() {
    let served = start().await;
    let s3 = sdk_client(served.addr);
    let upload_id = s3
        .create_multipart_upload()
        .bucket(BUCKET)
        .key("k")
        .send()
        .await
        .unwrap_or_else(|err| panic!("CreateMultipartUpload: {}", DisplayErrorContext(&err)))
        .upload_id()
        .expect("an upload id")
        .to_string();

    let one = body(1, MIN_PART + 7);
    let two = body(2, MIN_PART);
    let three = body(3, 1000);
    let mut etags = std::collections::BTreeMap::new();
    for (number, bytes) in [(3, &three), (1, &one), (2, &two)] {
        let etag = s3
            .upload_part()
            .bucket(BUCKET)
            .key("k")
            .upload_id(&upload_id)
            .part_number(number)
            .body(ByteStream::from(bytes.clone()))
            .send()
            .await
            .unwrap_or_else(|err| panic!("UploadPart {number}: {}", DisplayErrorContext(&err)))
            .e_tag()
            .expect("an ETag")
            .to_string();
        etags.insert(number, etag);
    }
    let completed = CompletedMultipartUpload::builder()
        .set_parts(Some(
            etags
                .iter()
                .map(|(number, etag)| {
                    CompletedPart::builder()
                        .part_number(*number)
                        .e_tag(etag)
                        .build()
                })
                .collect(),
        ))
        .build();
    let published = s3
        .complete_multipart_upload()
        .bucket(BUCKET)
        .key("k")
        .upload_id(&upload_id)
        .multipart_upload(completed)
        .send()
        .await
        .unwrap_or_else(|err| panic!("CompleteMultipartUpload: {}", DisplayErrorContext(&err)));
    assert_eq!(
        published.e_tag(),
        Some(expected_etag(&[&one, &two, &three]).as_str()),
        "the published ETag is the settled composition over the parts in part-number order"
    );
    assert_eq!(published.bucket(), Some(BUCKET));
    assert_eq!(published.key(), Some("k"));

    let got = s3
        .get_object()
        .bucket(BUCKET)
        .key("k")
        .send()
        .await
        .unwrap_or_else(|err| panic!("GetObject: {}", DisplayErrorContext(&err)));
    assert_eq!(
        got.e_tag(),
        Some(expected_etag(&[&one, &two, &three]).as_str()),
        "the object reads back under the ETag Complete answered"
    );
    let bytes = got
        .body
        .collect()
        .await
        .expect("the object's bytes")
        .into_bytes();
    let mut expected = one.clone();
    expected.extend_from_slice(&two);
    expected.extend_from_slice(&three);
    assert!(
        bytes.as_ref() == expected.as_slice(),
        "the object is the parts concatenated in part-number order, byte for byte ({} bytes, \
         expected {})",
        bytes.len(),
        expected.len()
    );
}

// ---- (B) the aws-cli v2 body --------------------------------------------------------------------

/// **(B)** The body aws-cli v2 sends: each `<Part>` carries `Checksum*` children beside its ETag
/// and part number, and the document is indented. It publishes as the bare form does.
#[tokio::test]
async fn a_complete_body_carrying_checksum_children_publishes() {
    let served = start().await;
    let one = body(11, MIN_PART);
    let two = body(12, 300);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    let mut xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUpload xmlns=\"{S3_NAMESPACE}\">\n");
    for (number, (etag, bytes)) in [(1, (&etags[0], &one)), (2, (&etags[1], &two))] {
        xml.push_str(&format!(
            "  <Part>\n    <ETag>{}</ETag>\n    <ChecksumCRC32>{}</ChecksumCRC32>\n    \
             <ChecksumCRC32C>AAAAAA==</ChecksumCRC32C>\n    \
             <ChecksumSHA1>2jmj7l5rSw0yVb/vlWAYkK/YBwk=</ChecksumSHA1>\n    \
             <ChecksumSHA256>{}</ChecksumSHA256>\n    <PartNumber>{number}</PartNumber>\n  \
             </Part>\n",
            etag.replace('"', "&quot;"),
            base64(&crc32(bytes).to_be_bytes()),
            base64(&Sha256::digest(bytes)),
        ));
    }
    xml.push_str("</CompleteMultipartUpload>\n");
    let reply = served.complete(K, &upload_id, xml.as_bytes()).await;
    assert_eq!(
        reply.published_etag("Complete with Checksum* children"),
        expected_etag(&[&one, &two])
    );
    let mut expected = one.clone();
    expected.extend_from_slice(&two);
    assert!(served.get_bytes(K).await == expected, "the published bytes");
}

// ---- (C) the body is the request ----------------------------------------------------------------

/// **(C)** A body that is not a well-formed `<CompleteMultipartUpload>` naming at least one part,
/// each by exactly one part number and one ETag, is `400 MalformedXML`, and so is one past the
/// body cap, refused as it is read. None publishes, and the upload stays open: a valid Complete
/// then publishes.
#[tokio::test]
async fn a_complete_body_that_is_not_well_formed_is_malformed_xml() {
    let served = start().await;
    let one = body(21, MIN_PART);
    let two = body(22, 10);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    let (e1, e2) = (
        etags[0].replace('"', "&quot;"),
        etags[1].replace('"', "&quot;"),
    );
    let part = |inner: &str| format!("<CompleteMultipartUpload>{inner}</CompleteMultipartUpload>");
    let cases: Vec<(String, Vec<u8>)> = vec![
        ("an empty body".into(), Vec::new()),
        (
            "a truncated document".into(),
            format!("<CompleteMultipartUpload><Part><ETag>{e1}</ETag>").into_bytes(),
        ),
        ("not XML".into(), b"part 1 then part 2".to_vec()),
        (
            "another root".into(),
            format!("<Delete><Part><ETag>{e1}</ETag><PartNumber>1</PartNumber></Part></Delete>")
                .into_bytes(),
        ),
        ("no part".into(), part("").into_bytes()),
        (
            "a part with no ETag".into(),
            part("<Part><PartNumber>1</PartNumber></Part>").into_bytes(),
        ),
        (
            "a part with no part number".into(),
            part(&format!("<Part><ETag>{e1}</ETag></Part>")).into_bytes(),
        ),
        (
            "a part with two part numbers".into(),
            part(&format!(
                "<Part><ETag>{e1}</ETag><PartNumber>1</PartNumber><PartNumber>2</PartNumber></Part>"
            ))
            .into_bytes(),
        ),
        (
            "a part number that is not decimal digits".into(),
            part(&format!(
                "<Part><ETag>{e1}</ETag><PartNumber>+1</PartNumber></Part>"
            ))
            .into_bytes(),
        ),
        (
            "an element inside an ETag".into(),
            part(&format!(
                "<Part><ETag>{e1}<b/></ETag><PartNumber>1</PartNumber></Part>"
            ))
            .into_bytes(),
        ),
        (
            "a DTD".into(),
            format!(
                "<!DOCTYPE CompleteMultipartUpload [<!ENTITY e \"{e1}\">]>{}",
                part("<Part><ETag>&e;</ETag><PartNumber>1</PartNumber></Part>")
            )
            .into_bytes(),
        ),
        // The valid list, padded with whitespace between its parts past the cap: only the cap
        // refuses it, as it is read, so a front door that buffered it whole would publish.
        (
            "past the body cap".into(),
            part(&format!(
                "<Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part>{}\
                 <Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part>",
                " ".repeat(9 * MIB)
            ))
            .into_bytes(),
        ),
    ];
    for (what, xml) in cases {
        let reply = served.complete(K, &upload_id, &xml).await;
        reply.expect(
            400,
            Some("MalformedXML"),
            &format!("a Complete body that is {what}"),
        );
        served.assert_absent(K, &what).await;
        served.assert_open(&upload_id, &what).await;
    }
    let xml = part(&format!(
        "<Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part>"
    ));
    let reply = served.complete(K, &upload_id, xml.as_bytes()).await;
    assert_eq!(
        reply.published_etag("the valid Complete after the refused ones"),
        expected_etag(&[&one, &two])
    );
}

/// **(C)** The body names what is published, so a body its client signed must arrive as signed
/// before anything is. A body swapped for another valid part list after it was signed is `400
/// XAmzContentSHA256Mismatch`; a signed `aws-chunked` body with a chunk that does not verify is
/// `403 SignatureDoesNotMatch`, and with a wrong checksum trailer `400 BadDigest`; one whose
/// de-framed length is not the one it declares is `400 InvalidRequest`; and an unsigned trailer
/// stream (`STREAMING-UNSIGNED-PAYLOAD-TRAILER` with its declared trailer sent or not) is `400
/// InvalidRequest`, from Complete's own arm. An unsigned trailer
/// stream that declares no trailer is refused by the shared verifier, `403
/// AuthorizationHeaderMalformed`. None publishes and the upload stays open; then the original
/// XML, as signed, publishes. On two more uploads, signed `aws-chunked` with its checksum
/// trailer and without one each publish.
#[tokio::test]
async fn a_complete_body_is_authenticated_before_anything_publishes() {
    let served = start().await;
    let addr = served.addr;
    let one = body(31, MIN_PART);
    let two = body(32, 77);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    // The XML the client signs, and another valid part list swapped in for it.
    let original = complete_xml(&[(1, &etags[0]), (2, &etags[1])]);
    let swapped = complete_xml(&[(1, &etags[0])]);
    let query = format!("uploadId={upload_id}");

    let reply = send_signed(
        addr,
        "POST",
        K,
        &query,
        &sha256_hex(&original),
        &[],
        &swapped,
    )
    .await;
    reply.expect(
        400,
        Some("XAmzContentSHA256Mismatch"),
        "a body swapped after it was signed",
    );
    served.assert_absent(K, "the swapped body").await;
    served.assert_open(&upload_id, "the swapped body").await;

    let len = original.len();
    let refused = [
        (
            Chunked::Signed { tampered: Some(1) },
            len,
            403,
            "SignatureDoesNotMatch",
        ),
        (
            Chunked::SignedTrailer { right: false },
            len,
            400,
            "BadDigest",
        ),
        (
            Chunked::Signed { tampered: None },
            len + 1,
            400,
            "InvalidRequest",
        ),
        (
            Chunked::SignedTrailer { right: true },
            len - 1,
            400,
            "InvalidRequest",
        ),
        (
            Chunked::UnsignedTrailer { sent: true },
            len,
            400,
            "InvalidRequest",
        ),
        (
            Chunked::UnsignedTrailer { sent: false },
            len,
            400,
            "InvalidRequest",
        ),
        (
            Chunked::UnsignedUndeclared,
            len,
            403,
            "AuthorizationHeaderMalformed",
        ),
    ];
    for (chunked, declared, status, code) in refused {
        let context = format!("{chunked:?} declaring {declared} of {len} bytes");
        let reply = send_chunked(addr, K, &upload_id, &original, 64, chunked, declared).await;
        reply.expect(status, Some(code), &context);
        served.assert_absent(K, &context).await;
        served.assert_open(&upload_id, &context).await;
    }

    // The original XML, as signed, publishes.
    let reply = send(addr, "POST", K, &query, &original).await;
    assert_eq!(
        reply.published_etag("the original XML, as signed"),
        expected_etag(&[&one, &two])
    );
    let expected = [one.as_slice(), two.as_slice()].concat();
    assert!(served.get_bytes(K).await == expected, "the published bytes");

    // Signed `aws-chunked`, with its checksum trailer and without one.
    for (seed, chunked) in [
        (33, Chunked::SignedTrailer { right: true }),
        (34, Chunked::Signed { tampered: None }),
    ] {
        let last = body(seed, 5);
        let (id, etags) = staged(&served, &[(1, &one), (2, &last)]).await;
        let xml = complete_xml(&[(1, &etags[0]), (2, &etags[1])]);
        let reply = send_chunked(addr, K, &id, &xml, 100, chunked, xml.len()).await;
        assert_eq!(
            reply.published_etag(&format!("{chunked:?}")),
            expected_etag(&[&one, &last])
        );
        let expected = [one.as_slice(), last.as_slice()].concat();
        assert!(served.get_bytes(K).await == expected, "the published bytes");
    }
}

/// **(C)** A Complete sent `UNSIGNED-PAYLOAD` (#1459), as stock aws-cli v2 sends every one: the
/// part list is outside the signature, and is served. What it can publish is what core validates
/// of any list. Naming an ETag the upload never recorded, a part number it does not hold, or a
/// part under another part's ETag is `400 InvalidPart`; parts out of order `400
/// InvalidPartOrder`; a body that is no part list `400 MalformedXML`; one past the body cap `400
/// MalformedXML`. None publishes and the upload stays open. Then the list in aws-cli's own
/// spelling (indented, ETags unquoted, the `x-amz-mp-object-size` header it adds) publishes, and
/// the object reads back byte for byte.
#[tokio::test]
async fn a_complete_sent_unsigned_payload_publishes_only_what_the_upload_holds() {
    let served = start().await;
    let addr = served.addr;
    let one = body(51, MIN_PART);
    let two = body(52, MIN_PART + 3);
    let three = body(53, 77);
    let (upload_id, e) = staged(&served, &[(1, &one), (2, &two), (3, &three)]).await;
    let query = format!("uploadId={upload_id}");
    // The ETag of bytes that were never uploaded to this upload.
    let never = sha256_hex(&body(54, 77));

    let mut oversize = complete_xml(&[(1, &e[0]), (2, &e[1]), (3, &e[2])]);
    oversize.resize(9 * MIB, b' ');
    let refused = [
        (
            complete_xml(&[(1, &e[0]), (2, &e[1]), (3, &never)]),
            "InvalidPart",
            "an ETag the upload never recorded",
        ),
        (
            complete_xml(&[(1, &e[0]), (2, &e[1]), (7, &e[2])]),
            "InvalidPart",
            "a part number the upload does not hold",
        ),
        (
            complete_xml(&[(1, &e[0]), (2, &e[0])]),
            "InvalidPart",
            "a part named with another part's ETag",
        ),
        (
            complete_xml(&[(2, &e[1]), (1, &e[0])]),
            "InvalidPartOrder",
            "a list out of order",
        ),
        (
            b"<CompleteMultipartUpload><Part/></CompleteMultipartUpload>".to_vec(),
            "MalformedXML",
            "a body that is no part list",
        ),
        (oversize, "MalformedXML", "a body past the cap"),
    ];
    for (xml, code, what) in refused {
        let what = format!("UNSIGNED-PAYLOAD, {what}");
        let reply = send_signed(addr, "POST", K, &query, "UNSIGNED-PAYLOAD", &[], &xml).await;
        reply.expect(400, Some(code), &what);
        served.assert_absent(K, &what).await;
        served.assert_open(&upload_id, &what).await;
    }

    // The body as aws-cli 2.44.8 writes it.
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <CompleteMultipartUpload xmlns=\"{S3_NAMESPACE}\">\n"
    );
    for (number, etag) in e.iter().enumerate() {
        xml.push_str(&format!(
            "    <Part>\n        <ETag>{}</ETag>\n         <PartNumber>{}</PartNumber>\n    \
             </Part>\n",
            unquoted(etag),
            number + 1
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    let size = (one.len() + two.len() + three.len()).to_string();
    let reply = send_signed(
        addr,
        "POST",
        K,
        &query,
        "UNSIGNED-PAYLOAD",
        &[("x-amz-mp-object-size", size.as_str())],
        xml.as_bytes(),
    )
    .await;
    assert_eq!(
        reply.published_etag("UNSIGNED-PAYLOAD, the list as aws-cli writes it"),
        expected_etag(&[&one, &two, &three])
    );
    let expected = [one.as_slice(), two.as_slice(), three.as_slice()].concat();
    assert!(served.get_bytes(K).await == expected, "the published bytes");
}

// ---- the answer table ---------------------------------------------------------------------------

/// The table's `Open` cells that refuse. A part never uploaded, or named with another part's
/// ETag, is `400 InvalidPart`, and a list out of order `400 InvalidPartOrder`: core's answers,
/// which the S3 front door forwards. A non-final part under 5 MiB is `400 EntityTooSmall`, the
/// front door's own check. None publishes and the upload stays usable: a Complete naming parts of
/// legal size then publishes. On a second upload, listed while its parts were of legal size, a
/// part uploaded again one byte short of 5 MiB is `400 EntityTooSmall` too. The minimum is the
/// front door's alone: that same list sent straight to the gateway's `complete_multipart_upload`,
/// with no S3 request, publishes.
#[tokio::test]
async fn complete_refusals_on_an_open_upload_publish_nothing() {
    let served = start().await;
    let one = body(41, MIN_PART);
    let two = body(42, MIN_PART);
    let three = body(43, 900);
    let four = body(44, 10);
    let (upload_id, e) = staged(&served, &[(1, &one), (2, &two), (3, &three), (4, &four)]).await;

    let cases = [
        (
            complete_xml(&[(1, &e[0]), (7, &e[1])]),
            "InvalidPart",
            "a part never uploaded",
        ),
        (
            complete_xml(&[(1, &e[0]), (2, &e[0])]),
            "InvalidPart",
            "a part named with another part's ETag",
        ),
        (
            complete_xml(&[(2, &e[1]), (1, &e[0])]),
            "InvalidPartOrder",
            "a list out of order",
        ),
        (
            complete_xml(&[(1, &e[0]), (3, &e[2]), (2, &e[1])]),
            "InvalidPartOrder",
            "a short non-final part in a list out of order",
        ),
        (
            complete_xml(&[(3, &e[2]), (7, &e[3])]),
            "InvalidPart",
            "a short non-final part beside one never uploaded",
        ),
        (
            complete_xml(&[(1, &e[0]), (3, &e[2]), (4, &e[3])]),
            "EntityTooSmall",
            "a non-final part of 900 bytes",
        ),
        (
            complete_xml(&[(3, &e[2]), (4, &e[3])]),
            "EntityTooSmall",
            "a first part of 900 bytes",
        ),
    ];
    for (xml, code, what) in cases {
        let reply = served.complete(K, &upload_id, &xml).await;
        reply.expect(400, Some(code), what);
        served.assert_absent(K, what).await;
        served.assert_open(&upload_id, what).await;
    }
    let reply = served
        .complete(
            K,
            &upload_id,
            &complete_xml(&[(1, &e[0]), (2, &e[1]), (3, &e[2])]),
        )
        .await;
    assert_eq!(
        reply.published_etag("parts of legal size, after the refusals"),
        expected_etag(&[&one, &two, &three])
    );
    let first = [one.as_slice(), two.as_slice(), three.as_slice()].concat();
    assert!(served.get_bytes(K).await == first, "the published bytes");

    // A second upload, listed while its parts are of legal size; then part 2 is uploaded again,
    // one byte short of 5 MiB, and the Complete names the part as it is now.
    let (second, e) = staged(&served, &[(1, &one), (2, &two), (3, &three)]).await;
    let listing = send(served.addr, "GET", K, &format!("uploadId={second}"), b"").await;
    listing.expect(200, None, "ListParts before the replacement");
    assert_eq!(
        elements_in(&listing.text(), "Size"),
        [
            MIN_PART.to_string(),
            MIN_PART.to_string(),
            "900".to_string()
        ],
        "the listing the client saw was valid"
    );
    let smaller = body(45, MIN_PART - 1);
    let replaced = served.upload(K, &second, 2, &smaller).await;
    let reply = served
        .complete(
            K,
            &second,
            &complete_xml(&[(1, &e[0]), (2, &replaced), (3, &e[2])]),
        )
        .await;
    reply.expect(
        400,
        Some("EntityTooSmall"),
        "part 2 replaced, 1 byte short of 5 MiB",
    );
    assert!(
        served.get_bytes(K).await == first,
        "the key still answers what it answered before"
    );
    served.assert_open(&second, "the replaced part").await;

    // The seam has no minimum: the same list straight to the gateway publishes.
    let named = NamedParts::new(vec![
        (1, unquoted(&e[0])),
        (2, unquoted(&replaced)),
        (3, unquoted(&e[2])),
    ])
    .expect("a list naming parts");
    let answer = served
        .gateway
        .complete_multipart_upload(BUCKET, "k", &second, named)
        .await
        .expect("Complete answers a value");
    let MultipartCompleteAnswer::Published(publication) = answer else {
        panic!("the gateway's Complete publishes a short non-final part: {answer:?}");
    };
    assert_eq!(
        format!("\"{}\"", publication.etag),
        expected_etag(&[&one, &smaller, &three])
    );
    let expected = [one.as_slice(), smaller.as_slice(), three.as_slice()].concat();
    assert!(served.get_bytes(K).await == expected, "the published bytes");
}

/// The table's `Completed` cell and the one after an Abort: an identical Complete retried inside
/// the tombstone window answers `200` with the ETag recorded at publication, a Complete reusing
/// the id with another list `404 NoSuchUpload`, and a Complete of an aborted upload `404
/// NoSuchUpload`.
#[tokio::test]
async fn a_completed_upload_answers_only_an_identical_retry() {
    let served = start().await;
    let one = body(51, MIN_PART);
    let two = body(52, 64);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    let both = complete_xml(&[(1, &etags[0]), (2, &etags[1])]);
    let published = served
        .complete(K, &upload_id, &both)
        .await
        .published_etag("the first Complete");
    assert_eq!(published, expected_etag(&[&one, &two]));

    let retried = served.complete(K, &upload_id, &both).await;
    assert_eq!(
        retried.published_etag("an identical retry"),
        published,
        "an identical retry answers the recorded ETag"
    );
    let reply = served
        .complete(K, &upload_id, &complete_xml(&[(1, &etags[0])]))
        .await;
    reply.expect(404, Some("NoSuchUpload"), "the same id with another list");
    let record = served.store.record(&upload_id).await;
    assert!(
        matches!(record.state(), SessionState::Completed { .. }),
        "the upload is a Completed tombstone: {:?}",
        record.state()
    );

    let (aborted, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    served.abort(K, &aborted).await.expect(204, None, "Abort");
    let reply = served
        .complete(
            K,
            &aborted,
            &complete_xml(&[(1, &etags[0]), (2, &etags[1])]),
        )
        .await;
    reply.expect(404, Some("NoSuchUpload"), "Complete after Abort");
    assert!(
        served.get_bytes(K).await == [one.as_slice(), two.as_slice()].concat(),
        "the object is still the one the first upload published"
    );
}

/// The table's `Completing` cell, on a session planted `Completing` with a frozen part set of a
/// 5 MiB part and two short ones: a Complete naming the frozen parts validly, and one naming a
/// part outside the set, are `409 OperationAborted`; one naming the frozen parts with a short
/// non-final part is `400 EntityTooSmall`, the S3 front door's own check, which runs before
/// Complete. The session stays `Completing` and nothing publishes.
#[tokio::test]
async fn a_completing_upload_answers_operation_aborted_or_entity_too_small() {
    let served = start().await;
    let one = body(61, MIN_PART);
    let two = body(62, 100);
    let three = body(63, 200);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two), (3, &three)]).await;
    served
        .store
        .restate(&upload_id, 1, |record| completing(record, 1))
        .await;
    let cases = [
        (
            complete_xml(&[(1, &etags[0]), (2, &etags[1])]),
            409,
            "OperationAborted",
            "the frozen parts, validly",
        ),
        (
            complete_xml(&[(1, &etags[0]), (9, &etags[1])]),
            409,
            "OperationAborted",
            "a part outside the frozen set",
        ),
        (
            complete_xml(&[(2, &etags[1]), (3, &etags[2])]),
            400,
            "EntityTooSmall",
            "the frozen parts with a short non-final part",
        ),
    ];
    for (xml, status, code, what) in cases {
        let reply = served.complete(K, &upload_id, &xml).await;
        reply.expect(status, Some(code), what);
        let record = served.store.record(&upload_id).await;
        assert!(
            matches!(record.state(), SessionState::Completing { .. }) && record.epoch() == 1,
            "{what}: the session stays Completing@1, got {:?}@{}",
            record.state(),
            record.epoch()
        );
        served.assert_absent(K, what).await;
    }
}

/// Send a Complete of `upload_id` on `/b/k` with the body `xml`, which must answer `status` and
/// `code` with no inode id spent (no commit advances the counter) and the session as it was.
async fn refused_without_an_inode(
    served: &Served,
    upload_id: &str,
    xml: &[u8],
    (status, code): (u16, &str),
    what: &str,
) {
    let session = served.store.raw_get(&session_key(upload_id)).await;
    let counter = served.store.raw_get(NEXT_INODE_KEY).await;
    let mark = served.store.mark();
    served
        .complete(K, upload_id, xml)
        .await
        .expect(status, Some(code), what);
    let calls = served.store.calls_since(mark);
    assert!(
        !calls.iter().any(
            |c| matches!(c, Call::Commit { puts } if puts.iter().any(|k| k == NEXT_INODE_KEY))
        ),
        "{what}: no inode id is minted: {calls:?}"
    );
    assert_eq!(
        served.store.raw_get(NEXT_INODE_KEY).await,
        counter,
        "{what}: the inode counter"
    );
    assert_eq!(
        served.store.raw_get(&session_key(upload_id)).await,
        session,
        "{what}: the session is as it was"
    );
}

/// A part named by an ETag no recorded part can carry, one that is not 64 lowercase hex
/// characters, is answered as core answers a list naming another digest, in core's order, and
/// without core: the session's state first, then the list's order, then `InvalidPart`. On an
/// `Open` upload a staged part's ETag in uppercase is `400 InvalidPart`, and in a list out of
/// order `400 InvalidPartOrder`; on a `Completing` upload an MD5-shaped ETag is `409
/// OperationAborted`; on a `Completed` one `404 NoSuchUpload`. None spends an inode id, touches
/// the session or publishes.
#[tokio::test]
async fn an_etag_no_part_can_carry_is_answered_by_state_then_order() {
    let served = start().await;
    let one = body(151, MIN_PART);
    let two = body(152, 40);
    let md5_shaped = "\"d41d8cd98f00b204e9800998ecf8427e\"";

    let (open, e) = staged(&served, &[(1, &one), (2, &two)]).await;
    let upper = e[0].to_uppercase();
    assert_ne!(upper, e[0], "the ETag has a hex letter to raise");
    for (xml, answer, what) in [
        (
            complete_xml(&[(1, &upper), (2, &e[1])]),
            (400, "InvalidPart"),
            "a staged part's ETag in uppercase",
        ),
        (
            complete_xml(&[(2, &e[1]), (1, &upper)]),
            (400, "InvalidPartOrder"),
            "the same, out of order",
        ),
    ] {
        refused_without_an_inode(&served, &open, &xml, answer, what).await;
        served.assert_absent(K, what).await;
    }

    let (fenced, e) = staged(&served, &[(1, &one), (2, &two)]).await;
    served
        .store
        .restate(&fenced, 1, |record| completing(record, 1))
        .await;
    let xml = complete_xml(&[(1, &e[0]), (2, md5_shaped)]);
    let what = "an MD5-shaped ETag on a Completing upload";
    refused_without_an_inode(&served, &fenced, &xml, (409, "OperationAborted"), what).await;
    served.assert_absent(K, what).await;

    let (completed, e) = staged(&served, &[(1, &one), (2, &two)]).await;
    served
        .complete(K, &completed, &complete_xml(&[(1, &e[0]), (2, &e[1])]))
        .await
        .published_etag("the Complete that leaves a tombstone");
    let xml = complete_xml(&[(1, md5_shaped)]);
    let what = "an MD5-shaped ETag on a Completed upload";
    refused_without_an_inode(&served, &completed, &xml, (404, "NoSuchUpload"), what).await;
    assert!(
        served.get_bytes(K).await == [one.as_slice(), two.as_slice()].concat(),
        "the object is the one the tombstone's Complete published"
    );
}

// ---- (D) after publication ----------------------------------------------------------------------

/// **(D)** A Complete over an existing object that names parts 1 and 3 of an upload holding 1, 2
/// (uploaded twice) and 3: once published and drained within a deadline, the session is a
/// `Completed` tombstone; no `part:` or `psum:` record of the upload is left, nor any obligation
/// the upload or the superseded object owed; every fragment of the object it replaced, and of
/// each version of the unnamed part 2, carries its `orphan:` mark, each read off its chunks
/// before the replacement or the Complete; and no fragment of the object it published does. The
/// admission slot is not asserted.
#[tokio::test]
async fn publication_drains_its_part_records_and_orphans_only_bytes_it_no_longer_names() {
    let served = start().await;
    let prior = body(70, 200 * 1024);
    send(served.addr, "PUT", K, "", &prior).await.expect(
        200,
        None,
        "the PUT of the object the upload replaces",
    );
    let replaced = served.store.object_chunks("b/k").await;
    assert_eq!(replaced.len(), 4, "the prior object spans four chunks");

    let one = body(71, MIN_PART);
    let two = body(72, CHUNK);
    let two_again = body(73, CHUNK + 1);
    let three = body(74, 512);
    let upload_id = served.create(K).await;
    let e1 = served.upload(K, &upload_id, 1, &one).await;
    served.upload(K, &upload_id, 2, &two).await;
    let superseded = served.store.part_chunks(&upload_id, 2).await;
    served.upload(K, &upload_id, 2, &two_again).await;
    let unnamed = served.store.part_chunks(&upload_id, 2).await;
    assert_eq!(
        (superseded.len(), unnamed.len()),
        (1, 2),
        "part 2 spans one chunk, then two"
    );
    let e3 = served.upload(K, &upload_id, 3, &three).await;

    let reply = served
        .complete(K, &upload_id, &complete_xml(&[(1, &e1), (3, &e3)]))
        .await;
    assert_eq!(
        reply.published_etag("Complete naming parts 1 and 3"),
        expected_etag(&[&one, &three]),
        "the ETag composes exactly the parts the client named"
    );
    assert!(
        served.get_bytes(K).await == [one.as_slice(), three.as_slice()].concat(),
        "the object is the named parts, in order"
    );
    let published = served.store.object_chunks("b/k").await;
    let published_inode = {
        let dirent = served
            .store
            .raw_get(&dirent_key(0, "b/k"))
            .await
            .expect("a dirent");
        metadata::decode::<DirentRecord>(&dirent)
            .expect("a dirent record")
            .inode
    };

    let id = upload_id.clone();
    let store = served.store.clone();
    let owed_prefixes = [
        format!("part:{id}:").into_bytes(),
        format!("psum:{id}:").into_bytes(),
        format!("retire:records:s:{id}:").into_bytes(),
        format!("retire:bytes:s:{id}:").into_bytes(),
        format!("retire:bytes:g:{published_inode}:").into_bytes(),
    ];
    let wanted = positions(&replaced);
    eventually("the post-Complete drain", || {
        let store = store.clone();
        let owed_prefixes = owed_prefixes.clone();
        let wanted = wanted.clone();
        async move {
            for prefix in &owed_prefixes {
                if !store.raw_scan(prefix).await.is_empty() {
                    return None;
                }
            }
            for position in &wanted {
                store.raw_get(position).await?;
            }
            Some(())
        }
    })
    .await;

    let record = served.store.record(&upload_id).await;
    assert!(
        matches!(record.state(), SessionState::Completed { .. }),
        "the session is a Completed tombstone: {:?}",
        record.state()
    );
    let marks: Vec<Vec<u8>> = served
        .store
        .raw_scan(ORPHAN_PREFIX)
        .await
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    for position in positions(&published) {
        assert!(
            !marks.contains(&position),
            "a fragment of the published object is orphan-marked: {}",
            String::from_utf8_lossy(&position)
        );
    }
    for (what, chunks) in [
        ("the replaced object", &replaced),
        ("part 2 as first uploaded", &superseded),
        (
            "part 2 as last uploaded, which the Complete did not name",
            &unnamed,
        ),
    ] {
        for position in positions(chunks) {
            assert!(
                marks.contains(&position),
                "a fragment of {what} is orphan-marked: {}",
                String::from_utf8_lossy(&position)
            );
        }
    }
}

// ---- (E) target and alias -----------------------------------------------------------------------

/// **(E)** An upload id completes only the object its upload was created for: a Complete naming
/// it on `/b/other` or on `/b2/k` is `404 NoSuchUpload` and publishes nothing, and the upload
/// then publishes on `/b/k`. A live upload on `/b/a/k` completed through the alias `/b%2Fa/k` is
/// `400 InvalidBucketName`, and stays open.
#[tokio::test]
async fn an_upload_id_completes_only_its_own_target() {
    let served = start().await;
    let one = body(81, MIN_PART);
    let two = body(82, 3);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    let xml = complete_xml(&[(1, &etags[0]), (2, &etags[1])]);
    for path in ["/b/other", "/b2/k"] {
        let reply = served.complete(path, &upload_id, &xml).await;
        reply.expect(404, Some("NoSuchUpload"), &format!("Complete on {path}"));
        served.assert_absent(path, path).await;
        served.assert_open(&upload_id, path).await;
    }
    assert_eq!(
        served
            .complete(K, &upload_id, &xml)
            .await
            .published_etag("Complete on its own target"),
        expected_etag(&[&one, &two])
    );

    let aliased = served.create("/b/a/k").await;
    let e1 = served.upload("/b/a/k", &aliased, 1, &one).await;
    let reply = served
        .complete("/b%2Fa/k", &aliased, &complete_xml(&[(1, &e1)]))
        .await;
    reply.expect(400, Some("InvalidBucketName"), "Complete through the alias");
    served.assert_absent("/b/a/k", "the alias").await;
    served.assert_open(&aliased, "the alias").await;
}

// ---- (F) the restored image ---------------------------------------------------------------------

/// One multipart request the restored-image leg sends, and the status it answers when served.
struct Verb {
    method: &'static str,
    path: &'static str,
    query: String,
    payload: Vec<u8>,
    operation: &'static str,
    served: u16,
}

/// One request of each multipart verb, against uploads on which each would succeed: a Create, an
/// UploadPart of part 2 of `upload` and its ListParts, the bucket's ListMultipartUploads, a
/// Complete of `upload` naming its part 1 (ETag `etag`), and an Abort of `doomed`.
fn six_verbs(upload: &str, etag: &str, doomed: &str) -> Vec<Verb> {
    let verb = |method, path, query: String, payload, operation, served| Verb {
        method,
        path,
        query,
        payload,
        operation,
        served,
    };
    let with_id = format!("uploadId={upload}");
    vec![
        verb(
            "POST",
            K,
            "uploads".into(),
            Vec::new(),
            "CreateMultipartUpload",
            200,
        ),
        verb(
            "PUT",
            K,
            format!("partNumber=2&{with_id}"),
            body(9, 9),
            "UploadPart",
            200,
        ),
        verb("GET", K, with_id.clone(), Vec::new(), "ListParts", 200),
        verb(
            "GET",
            "/b",
            "uploads".into(),
            Vec::new(),
            "ListMultipartUploads",
            200,
        ),
        verb(
            "POST",
            K,
            with_id,
            complete_xml(&[(1, etag)]),
            "CompleteMultipartUpload",
            200,
        ),
        verb(
            "DELETE",
            K,
            format!("uploadId={doomed}"),
            Vec::new(),
            "AbortMultipartUpload",
            204,
        ),
    ]
}

/// What the S3 front door makes of the restore-fence record one (F) case leaves.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Gate {
    /// A pass began and has not completed: `503 ServiceUnavailable`, naming the restore.
    Unfinished,
    /// The record cannot be read as one: `500 InternalError`, never taken for absent or complete.
    Unreadable,
    /// Absent, or its generation complete: every verb serves.
    Serves,
}

/// What one (F) case leaves at `mpufence`.
enum Record {
    Value(Bytes),
    Absent,
    /// No record, and every read of the key fails.
    ReadFails,
}

/// **(F)** While the store's restore-fence record says a post-restore pass began and has not
/// completed, every multipart verb is `503 ServiceUnavailable` naming that condition, after one
/// read of the record and nothing else, and object PUT, GET and DELETE serve as before. The gate
/// fails closed: a record that does not decode (generation 0, which no pass writes, or bytes that
/// are no fence record at all) and a read of it that fails each refuse every multipart verb `500
/// InternalError` the same way, with no session touched and nothing published. With the
/// generation recorded complete, and with no record at all, every multipart verb serves. Each
/// fence record is planted as the canonical bytes the restore pass writes.
#[tokio::test]
async fn an_unfinished_restore_fence_generation_refuses_every_multipart_verb() {
    let served = start().await;
    let first = FenceGeneration::next(None).expect("generation 1");
    let second = FenceGeneration::next(Some(&first)).expect("generation 2");
    let canonical = |generation: FenceGeneration| {
        let bytes = metadata::encode(&generation);
        assert_eq!(
            decode_fence_generation(&bytes).expect("the restore pass's own spelling"),
            generation
        );
        Record::Value(bytes)
    };
    let torn = |bytes: &[u8]| {
        assert!(decode_fence_generation(bytes).is_err(), "no fence record");
        Record::Value(Bytes::copy_from_slice(bytes))
    };
    let one = body(91, 1000);
    let cases = [
        (
            "generation 2, not complete",
            canonical(second),
            Gate::Unfinished,
        ),
        (
            "generation 0",
            torn(br#"{"generation":0,"complete":false}"#),
            Gate::Unreadable,
        ),
        (
            "bytes that are not JSON",
            torn(b"restored"),
            Gate::Unreadable,
        ),
        ("a failing read", Record::ReadFails, Gate::Unreadable),
        (
            "generation 2, complete",
            canonical(second.completed()),
            Gate::Serves,
        ),
        ("no record", Record::Absent, Gate::Serves),
    ];
    // Every case's uploads are staged before any record is planted: a gated case refuses the
    // Create and UploadPart that staging sends.
    let mut uploads = Vec::new();
    for _ in &cases {
        let (upload, etags) = staged(&served, &[(1, &one)]).await;
        uploads.push((upload, etags, served.create(K).await));
    }
    for ((case, record, gate), (upload, etags, doomed)) in cases.into_iter().zip(uploads) {
        let batch = WriteBatch::new();
        let batch = match record {
            Record::Value(bytes) => batch.put(MPUFENCE_KEY.to_vec(), bytes),
            Record::Absent => batch.delete(MPUFENCE_KEY.to_vec()),
            Record::ReadFails => {
                served.store.fail_reads_of(Some(MPUFENCE_KEY));
                batch.delete(MPUFENCE_KEY.to_vec())
            }
        };
        served.store.plant(batch, case).await;
        let sessions = [
            served.store.raw_get(&session_key(&upload)).await,
            served.store.raw_get(&session_key(&doomed)).await,
        ];
        for verb in six_verbs(&upload, &etags[0], &doomed) {
            let context = format!("{} with {case}", verb.operation);
            let mark = served.store.mark();
            let reply = send(
                served.addr,
                verb.method,
                verb.path,
                &verb.query,
                &verb.payload,
            )
            .await;
            match gate {
                Gate::Serves => {
                    reply.expect(verb.served, None, &context);
                    continue;
                }
                Gate::Unfinished => {
                    reply.expect(503, Some("ServiceUnavailable"), &context);
                    reply.expect_message_naming(verb.operation, &context);
                    reply.expect_message_naming("restore", &context);
                }
                Gate::Unreadable => reply.expect(500, Some("InternalError"), &context),
            }
            let calls = served.store.calls_since(mark);
            assert!(
                matches!(calls.as_slice(), [Call::Get { key }] if *key == MPUFENCE_KEY),
                "{context}: one read of the restore-fence record and nothing else: {calls:?}"
            );
        }
        served.store.fail_reads_of(None);
        if gate == Gate::Serves {
            assert!(
                served.get_bytes(K).await == one,
                "{case}: the Complete published its upload"
            );
            continue;
        }
        assert_eq!(
            [
                served.store.raw_get(&session_key(&upload)).await,
                served.store.raw_get(&session_key(&doomed)).await,
            ],
            sessions,
            "{case}: no session was touched"
        );
        served.assert_absent(K, case).await;
        send(served.addr, "PUT", "/b/plain", "", b"plain bytes")
            .await
            .expect(200, None, &format!("PutObject with {case}"));
        assert_eq!(served.get_bytes("/b/plain").await, b"plain bytes");
        send(served.addr, "DELETE", "/b/plain", "", b"")
            .await
            .expect(204, None, &format!("DeleteObject with {case}"));
    }
}

// ---- (G) behind the reaper gate -----------------------------------------------------------------

/// **(G)** A front door whose deployment does not declare the multipart reaper refuses Complete
/// `503 ServiceUnavailable` naming the variable, before it reads anything of the upload; a front
/// door over the same store that declares it publishes the upload.
#[tokio::test]
async fn complete_is_served_only_once_the_reaper_is_declared() {
    let declared = start().await;
    let one = body(101, MIN_PART);
    let two = body(102, 1);
    let (upload_id, etags) = staged(&declared, &[(1, &one), (2, &two)]).await;
    let xml = complete_xml(&[(1, &etags[0]), (2, &etags[1])]);

    let undeclared = serve(
        declared.store.clone(),
        Arc::clone(&declared.dir),
        Reaper::Undeclared,
    )
    .await;
    let mark = undeclared.store.mark();
    let reply = undeclared.complete(K, &upload_id, &xml).await;
    reply.expect(
        503,
        Some("ServiceUnavailable"),
        "Complete with no reaper declared",
    );
    reply.expect_message_naming(REAPER_DECLARATION, "the gate's refusal");
    reply.expect_message_naming("CompleteMultipartUpload", "the gate's refusal");
    let calls = undeclared.store.calls_since(mark);
    assert!(
        !calls
            .iter()
            .any(|call| matches!(call, Call::Get { key } if *key == session_key(&upload_id))),
        "the gate refuses before the upload is read: {calls:?}"
    );
    declared.assert_open(&upload_id, "the gated Complete").await;
    declared.assert_absent(K, "the gated Complete").await;

    assert_eq!(
        declared
            .complete(K, &upload_id, &xml)
            .await
            .published_etag("Complete on the declared front door"),
        expected_etag(&[&one, &two])
    );
}

// ---- (H) a Complete once sent runs to its end -----------------------------------------------------

/// An upload on `/b/k` of two 5 MiB parts and a 1,000-byte one, the list naming all three, and
/// its parts' bytes in order. 161 chunks, more than one flat chunk map holds, so a publication of
/// it writes `seg:` records before its flip.
async fn ready(served: &Served, seed: u8) -> (String, NamedParts, Vec<u8>) {
    let parts = [
        body(seed, MIN_PART),
        body(seed.wrapping_add(1), MIN_PART),
        body(seed.wrapping_add(2), 1000),
    ];
    let chunks: usize = parts.iter().map(|part| part.len().div_ceil(CHUNK)).sum();
    assert!(
        chunks > MAX_MAP_CHUNKS as usize,
        "{chunks} chunks publish segmented"
    );
    let (upload_id, etags) =
        staged(served, &[(1, &parts[0]), (2, &parts[1]), (3, &parts[2])]).await;
    let named = (1..=3).zip(etags.iter().map(|etag| unquoted(etag)));
    let named = NamedParts::new(named.collect()).expect("a list naming parts");
    (upload_id, named, parts.concat())
}

/// Call the gateway's Complete, hold its fence commit, and drop the call while the commit is held:
/// the held batch.
async fn drop_while_fenced(
    served: &Served,
    upload_id: &str,
    named: NamedParts,
    held: oneshot::Receiver<WriteBatch>,
) -> WriteBatch {
    let mut request = Box::pin(MultipartGateway::complete_multipart_upload(
        &*served.gateway,
        BUCKET,
        "k",
        upload_id,
        named,
    ));
    let batch = tokio::select! {
        answer = &mut request => panic!(
            "Complete answered {:?} with no fence held",
            answer.map_err(|err| err.to_string())
        ),
        held = held => held.expect("the held batch"),
        () = tokio::time::sleep(DEADLINE) => panic!("no fence commit within {DEADLINE:?}"),
    };
    drop(request);
    batch
}

/// **(H)** A Complete whose call is dropped while its fence commit is in flight still publishes:
/// released as applied and `Committed`, the fence's own future runs to its return, the commits
/// after it go through, and within a deadline the session is `Completed` and the object reads
/// back byte for byte, published segmented (its `seg:` records are in the store).
#[tokio::test]
async fn a_dropped_complete_still_publishes() {
    let served = start().await;
    let (upload_id, named, bytes) = ready(&served, 111).await;
    let mark = served.store.mark();
    let (held, release) = served
        .store
        .hold_next_commit_putting(session_key(&upload_id), Release::Committed);
    let batch = drop_while_fenced(&served, &upload_id, named, held).await;
    assert!(
        batch
            .preconditions
            .iter()
            .any(|pc| pc.key == session_key(&upload_id)),
        "the held commit is the fence, conditioned on the session"
    );
    assert!(
        release.send(()).is_ok(),
        "the held fence was dropped with the call"
    );

    let store = served.store.clone();
    let id = upload_id.clone();
    eventually("the dropped Complete's publication", || {
        let store = store.clone();
        let id = id.clone();
        async move {
            let bytes = store.raw_get(&session_key(&id)).await?;
            let record = decode_session_record(&bytes).ok()?;
            matches!(record.state(), SessionState::Completed { .. }).then_some(())
        }
    })
    .await;
    assert!(served.get_bytes(K).await == bytes, "the published bytes");
    assert!(
        !served.store.raw_scan(b"seg:").await.is_empty(),
        "this upload publishes segmented, so (H2)'s fixture would write seg: records"
    );
    let calls = served.store.calls_since(mark);
    assert!(
        calls.iter().any(|c| matches!(c, Call::HeldReturned))
            && !calls.iter().any(|c| matches!(c, Call::HeldDropped)),
        "the held fence's future ran to its return: {calls:?}"
    );
}

/// **(H)** The same, released as applied but with its outcome unknown and out of flight
/// (`may_still_commit: false`): core settles it by reading the session after the release and
/// finds its own fence, which it never takes for ownership, so nothing publishes. The fence's
/// future runs to its return, and the detached Complete ends in doubt, logged with the upload id
/// and `may_still_commit = false`. Only then, with nothing left running, the checks: no segment
/// record is written (the fixture would write them, as (H1) shows), no object is bound to the
/// key, and the session stays `Completing` at the fence's epoch, for the reaper's rollback.
#[tokio::test]
async fn a_complete_whose_fence_stays_in_doubt_publishes_nothing() {
    let served = start().await;
    let (upload_id, named, _) = ready(&served, 121).await;
    let mark = served.store.mark();
    let key = session_key(&upload_id);
    let (held, release) = served
        .store
        .hold_next_commit_putting(key.clone(), Release::Unknown);
    drop_while_fenced(&served, &upload_id, named, held).await;
    assert!(
        release.send(()).is_ok(),
        "the held fence was dropped with the call"
    );

    let store = served.store.clone();
    let settled = eventually("the settling read after the release", || {
        let store = store.clone();
        let key = key.clone();
        async move {
            let calls = store.calls_since(mark);
            let released = calls.iter().position(|c| matches!(c, Call::Released))?;
            let read = calls[released..]
                .iter()
                .any(|c| matches!(c, Call::Get { key: read, .. } if *read == key));
            let ended = calls
                .iter()
                .any(|c| matches!(c, Call::HeldReturned | Call::HeldDropped));
            (read && ended).then_some(calls)
        }
    })
    .await;
    assert!(
        settled.iter().any(|c| matches!(c, Call::HeldReturned))
            && !settled.iter().any(|c| matches!(c, Call::HeldDropped)),
        "the held fence's future ran to its return: {settled:?}"
    );
    // The adapter logs core's answer as the detached Complete's last act, so once the log is
    // there the task has ended and nothing can still flip.
    let logged = eventually("the detached Complete's end, in doubt", || {
        let logged = capture().errors_naming(&upload_id);
        async move { (!logged.is_empty()).then_some(logged) }
    })
    .await;
    assert!(
        logged
            .iter()
            .all(|event| event.field("may_still_commit") == Some("false")),
        "core's in-doubt answer, about the fence released out of flight: {logged:?}"
    );
    let record = served.store.record(&upload_id).await;
    assert!(
        matches!(record.state(), SessionState::Completing { .. }) && record.epoch() == 1,
        "the session stays Completing at the fence's epoch, got {:?}@{}",
        record.state(),
        record.epoch()
    );
    assert!(
        served.store.raw_scan(b"seg:").await.is_empty(),
        "no segment record was written"
    );
    assert!(
        served.store.raw_get(&dirent_key(0, "b/k")).await.is_none(),
        "no object is bound to the key"
    );
}

/// **(H)** A Complete core stops is `500 InternalError` as well, never a protocol answer, logged
/// with its upload id: here an open upload whose record names a clock other than the gateway's,
/// on which core stops before it fences. The list names one part, so the S3 layer's part-size
/// check, which needs two, reads nothing first. Nothing is written to the session.
#[tokio::test]
async fn a_complete_core_stops_answers_500() {
    let served = start().await;
    let one = body(141, 5);
    let (upload_id, etags) = staged(&served, &[(1, &one)]).await;
    let key = session_key(&upload_id);
    let open = served.store.raw_get(&key).await.expect("a session");
    let text = std::str::from_utf8(&open).expect("a session record is JSON text");
    let foreign = text.replacen("\"clock_source\":\"wall\"", "\"clock_source\":\"other\"", 1);
    assert_ne!(foreign, text, "Create stamps the wall clock: {text}");
    decode_session_record(foreign.as_bytes()).expect("the planted record is canonical");
    let batch = WriteBatch::new()
        .require(key.clone(), open)
        .put(key.clone(), foreign.clone());
    served.store.plant(batch, "plant another clock").await;
    let reply = served
        .complete(K, &upload_id, &complete_xml(&[(1, &etags[0])]))
        .await;
    reply.expect(
        500,
        Some("InternalError"),
        "Complete on another clock's upload",
    );
    assert!(
        !capture().errors_naming(&upload_id).is_empty(),
        "the stopped Complete is logged with its upload id"
    );
    assert_eq!(
        served.store.raw_get(&key).await.as_deref(),
        Some(foreign.as_bytes()),
        "nothing was written to the session"
    );
    served.assert_absent(K, "the stopped Complete").await;
}

/// **(H)** Over the wire, with every commit answered `CommitUnknownResult { may_still_commit:
/// true }` and none applied, Complete answers `500 InternalError`, never a protocol answer, logs
/// the upload id, and leaves the upload open with nothing published. The one commit applied is
/// the inode counter's (see [`Watched::doubt_every_commit`]), so the answer comes from core's
/// fence commit in doubt.
#[tokio::test]
async fn a_complete_left_in_doubt_answers_500() {
    let served = start().await;
    let one = body(131, MIN_PART);
    let two = body(132, 2);
    let (upload_id, etags) = staged(&served, &[(1, &one), (2, &two)]).await;
    served.store.doubt_every_commit();
    let mark = served.store.mark();
    let reply = served
        .complete(
            K,
            &upload_id,
            &complete_xml(&[(1, &etags[0]), (2, &etags[1])]),
        )
        .await;
    reply.expect(
        500,
        Some("InternalError"),
        "Complete with its fence in doubt",
    );
    assert!(
        served
            .store
            .calls_since(mark)
            .iter()
            .any(|c| matches!(c, Call::Commit { puts } if puts.contains(&session_key(&upload_id)))),
        "the answer came from a fence commit in doubt, not from a refusal before it"
    );
    assert!(
        !capture().errors_naming(&upload_id).is_empty(),
        "the Complete in doubt is logged with its upload id"
    );
    served.assert_open(&upload_id, "the doubted fence").await;
    served.assert_absent(K, "the doubted fence").await;
}
