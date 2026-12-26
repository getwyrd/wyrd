//! **The inode allocator does not trust its counter** (#1247, parent #687).
//!
//! `cli::alloc_inode` hands out the ids every create path commits under (the CLI `put`, the S3
//! gateway's PUT and multipart Complete). Before #1247 it returned whatever `meta:next_inode`
//! said: an absent counter answered `1`, a stale one answered an id below a live object (so the
//! create answered `Conflict` and the write failed), unparsable bytes failed every allocation,
//! and `u64::MAX` overflowed `id + 1`. It also handed out ids an outstanding
//! `retire:bytes:g:<id>:<v>` obligation is keyed by, and the startup seed retried a lost
//! compare-and-set without a bound.
//!
//! Each leg damages the counter, or the store around it, the way the brief names (A)-(G), and
//! drives only API public before the fix: `wyrd_server::cli::{alloc_inode, cluster_store_put,
//! cluster_store_get, seed_next_inode_floor}`, `wyrd_server::Gateway::{new, recover}`, over redb
//! on disk, `FsChunkStore` and `MemCoordination`. Where a leg needs a fault the backend does not
//! produce (a commit that always conflicts, lands with an unknown result, or is slow), a wrapper
//! forwards every call to the real redb store and injects only that fault.

#![forbid(unsafe_code)]

use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{inode_key, EcScheme};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::{alloc_inode, cluster_store_get, cluster_store_put, seed_next_inode_floor};
use wyrd_server::logging::{dispatch, LogConfig};
use wyrd_server::Gateway;
use wyrd_traits::{
    CommitOutcome, CommitUnknownResult, MetadataStore, Result, ScanPage, WriteBatch,
};

/// The counter's key (`cli::NEXT_INODE_KEY` was crate-private before #1247).
const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";
/// Every object key binds under inode 0.
const ROOT: u64 = 0;
/// The allocation retry budget (`ALLOC_INODE_BUDGET` in `cli.rs` before #1247), mirrored:
/// leg (G) measures the allocator against it.
const BUDGET: Duration = Duration::from_secs(2);
/// The audit seam and the `outcome` values the counter's writers report on it.
const AUDIT_ACTION: &str = "unreadable-next-inode-counter";
const REPLACED_BY_ALLOCATION: &str = "replaced-by-this-allocation";
const REPLACED_BY_RECOVERY: &str = "replaced-by-this-recovery";
const OUTCOME_UNKNOWN: &str = "outcome-unknown";
const LEFT_IN_PLACE: &str = "left-in-place";
const SUPERSEDED: &str = "superseded-by-a-concurrent-writer";
/// How long a client waits on a held commit before it hangs up, dropping the request future.
/// On paused time, so no leg waits for it in real time.
const HANG_UP: Duration = Duration::from_millis(200);
/// How long a job under [`within`] may take before the test calls it hung. A harness deadline,
/// not a lifecycle clock: nothing under test is compared to it.
const HUNG: Duration = Duration::from_secs(20);
/// The most audit output [`Capture`] keeps, so a writer that loops forever (the seed before
/// #1247) fills a bounded buffer rather than the test's memory.
const CAPTURE_LIMIT: usize = 1 << 20;

// ---- fixture -----------------------------------------------------------------------------------

/// A redb store and a chunk directory on disk.
struct Fixture {
    _dir: tempfile::TempDir,
    db: PathBuf,
    frags: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let db = dir.path().join("meta.redb");
        let frags = dir.path().join("frags");
        Self {
            _dir: dir,
            db,
            frags,
        }
    }

    fn meta(&self) -> RedbMetadataStore {
        RedbMetadataStore::open(&self.db).expect("open redb")
    }

    fn chunks(&self) -> FsChunkStore {
        FsChunkStore::open(&self.frags).expect("open the fs chunk store")
    }
}

/// Store `key` through the CLI cluster path's production composition.
async fn put(
    meta: &impl MetadataStore,
    chunks: &FsChunkStore,
    key: &str,
    body: &[u8],
) -> CommitOutcome {
    cluster_store_put(meta, chunks, key, body, 1 << 20, EcScheme::None)
        .await
        .unwrap_or_else(|err| panic!("PUT {key}: {err}"))
}

async fn get(meta: &impl MetadataStore, chunks: &FsChunkStore, key: &str) -> Option<Vec<u8>> {
    cluster_store_get(meta, chunks, key)
        .await
        .unwrap_or_else(|err| panic!("GET {key}: {err}"))
}

/// The id `key` is bound to.
async fn inode_of(meta: &impl MetadataStore, key: &str) -> u64 {
    wyrd_core::read::resolve(meta, ROOT, key)
        .await
        .expect("resolve")
        .unwrap_or_else(|| panic!("{key} is bound"))
}

async fn set(meta: &impl MetadataStore, key: Vec<u8>, value: &[u8]) {
    meta.commit(WriteBatch::new().put(key, Bytes::copy_from_slice(value)))
        .await
        .expect("seed a raw value");
}

async fn set_counter(meta: &impl MetadataStore, value: &[u8]) {
    set(meta, NEXT_INODE_KEY.to_vec(), value).await;
}

async fn raw(meta: &impl MetadataStore, key: &[u8]) -> Option<Bytes> {
    meta.get(key).await.expect("raw read")
}

/// The counter as a number; `None` when absent or not a number.
async fn counter(meta: &impl MetadataStore) -> Option<u64> {
    let bytes = raw(meta, NEXT_INODE_KEY).await?;
    std::str::from_utf8(&bytes).ok()?.parse().ok()
}

/// Whether durable state is keyed by `id`: its `inode:` record, or a generation obligation.
async fn occupied(meta: &impl MetadataStore, id: u64) -> bool {
    let obligations = meta
        .scan(format!("retire:bytes:g:{id}:").as_bytes())
        .await
        .expect("scan obligations");
    raw(meta, &inode_key(id)).await.is_some() || !obligations.is_empty()
}

/// Allocate, asserting the id is neither the root nor occupied at hand-out.
async fn allocate_free(meta: &impl MetadataStore, what: &str) -> u64 {
    let id = alloc_inode(meta)
        .await
        .unwrap_or_else(|err| panic!("{what}: the allocation must succeed: {err}"));
    assert_ne!(id, ROOT, "{what}: the allocator handed out the root id");
    assert!(
        !occupied(meta, id).await,
        "{what}: the allocator handed out id {id}, which durable state is keyed by"
    );
    id
}

/// After a damaged counter: `a` and `b` read back and the counter is readable and above both.
async fn assert_both_intact(meta: &impl MetadataStore, chunks: &FsChunkStore, what: &str) {
    assert_eq!(
        get(meta, chunks, "a").await.as_deref(),
        Some(&b"first"[..]),
        "{what}: a"
    );
    assert_eq!(
        get(meta, chunks, "b").await.as_deref(),
        Some(&b"second"[..]),
        "{what}: b"
    );
    let (a, b) = (inode_of(meta, "a").await, inode_of(meta, "b").await);
    assert_ne!(a, b, "{what}: two objects share one id");
    let next = counter(meta).await;
    assert!(
        next.is_some_and(|next| next > a.max(b)),
        "{what}: the counter must end readable and above every committed id ({a}, {b}), got \
         {next:?}"
    );
}

// ---- (A), (B): absent and stale counters --------------------------------------------------------

/// **(A)** With `meta:next_inode` deleted, a new key's PUT commits under a free id.
/// Pre-fix RED: the absent counter answers `1`, `a`'s id, and `b` answers `Conflict`.
#[tokio::test]
async fn a_put_commits_after_the_counter_is_deleted() {
    let fx = Fixture::new();
    let (meta, chunks) = (fx.meta(), fx.chunks());
    assert_eq!(
        put(&meta, &chunks, "a", b"first").await,
        CommitOutcome::Committed
    );
    meta.commit(WriteBatch::new().delete(NEXT_INODE_KEY.to_vec()))
        .await
        .expect("delete the counter");

    assert_eq!(
        put(&meta, &chunks, "b", b"second").await,
        CommitOutcome::Committed,
        "with the counter absent, b must commit: the allocator walks past a's id"
    );
    assert_both_intact(&meta, &chunks, "absent counter").await;
}

/// **(B)** With the counter lowered to a live id, a new key's PUT commits, past a whole run of
/// live ids. Pre-fix RED: the counter's id is `a`'s, and `b` answers `Conflict`.
#[tokio::test]
async fn a_put_commits_after_the_counter_is_lowered_to_a_live_id() {
    let fx = Fixture::new();
    let (meta, chunks) = (fx.meta(), fx.chunks());
    assert_eq!(
        put(&meta, &chunks, "a", b"first").await,
        CommitOutcome::Committed
    );
    for filler in ["c", "d", "e"] {
        assert_eq!(
            put(&meta, &chunks, filler, b"filler").await,
            CommitOutcome::Committed
        );
    }
    let a = inode_of(&meta, "a").await;
    set_counter(&meta, a.to_string().as_bytes()).await;

    assert_eq!(
        put(&meta, &chunks, "b", b"second").await,
        CommitOutcome::Committed,
        "with the counter at a live id, b must commit: the allocator walks past the live run"
    );
    assert_both_intact(&meta, &chunks, "stale counter").await;
    for filler in ["c", "d", "e"] {
        assert_eq!(
            get(&meta, &chunks, filler).await.as_deref(),
            Some(&b"filler"[..])
        );
    }
}

// ---- (C): an outstanding retirement obligation --------------------------------------------------

/// **(C)** An id with no `inode:` record but an outstanding `retire:bytes:g:<id>:<v>` is not
/// handed out. Re-issued, the id restarts at version 1, and the new object's own retirement at
/// `retire:bytes:g:<id>:1` would collide with the deleted object's. The key is spelled here
/// (`retire:bytes:` + `g:<inode>:<version>`, `crates/core/src/multipart/keys.rs`), because the
/// test drives only the allocator's public surface. Pre-fix RED: the counter's id is handed out.
#[tokio::test]
async fn an_id_with_an_outstanding_retirement_is_not_handed_out() {
    const OBLIGATED: u64 = 7;
    let fx = Fixture::new();
    let (meta, chunks) = (fx.meta(), fx.chunks());
    assert_eq!(
        put(&meta, &chunks, "a", b"first").await,
        CommitOutcome::Committed
    );

    // An obligation of id 70 says nothing about id 7: the range ends in `:`.
    set(&meta, b"retire:bytes:g:70:1".to_vec(), b"obligation of 70").await;
    set_counter(&meta, OBLIGATED.to_string().as_bytes()).await;
    assert_eq!(
        allocate_free(&meta, "a neighbour's obligation").await,
        OBLIGATED,
        "an obligation keyed by another id does not hold this one"
    );

    let obligation = format!("retire:bytes:g:{OBLIGATED}:1").into_bytes();
    set(
        &meta,
        obligation.clone(),
        b"the deleted object's bytes obligation",
    )
    .await;
    set_counter(&meta, OBLIGATED.to_string().as_bytes()).await;
    let id = allocate_free(&meta, "an outstanding obligation").await;
    assert_ne!(id, OBLIGATED, "the obligated id was handed out");

    set_counter(&meta, OBLIGATED.to_string().as_bytes()).await;
    assert_eq!(
        put(&meta, &chunks, "b", b"second").await,
        CommitOutcome::Committed
    );
    assert_ne!(
        inode_of(&meta, "b").await,
        OBLIGATED,
        "b was created under the obligated id"
    );
    assert_eq!(
        raw(&meta, &obligation).await.as_deref(),
        Some(&b"the deleted object's bytes obligation"[..]),
        "the obligation is untouched"
    );
    assert_both_intact(&meta, &chunks, "outstanding obligation").await;
}

// ---- (D): no successor --------------------------------------------------------------------------

/// **(D)** A stray `inode:<u64::MAX>` and a counter at or near `u64::MAX`: allocation starts
/// again from 1 and hands out the first free id. No panic, no `0`, no occupied id. Recovery
/// over that store returns `Ok` and the next PUT commits. Pre-fix RED: `id + 1` overflows,
/// which panics in this debug build (and is `0`, the root, in release).
#[tokio::test]
async fn a_counter_with_no_successor_starts_again_from_one() {
    let fx = Fixture::new();
    {
        let (meta, chunks) = (fx.meta(), fx.chunks());
        assert_eq!(
            put(&meta, &chunks, "a", b"first").await,
            CommitOutcome::Committed
        );
        let a = inode_of(&meta, "a").await;
        assert_eq!(a, 1);
        // A real record, copied to the ids with no successor and one below it.
        let record = raw(&meta, &inode_key(a)).await.expect("a's record");
        set(&meta, inode_key(u64::MAX), &record).await;
        set(&meta, inode_key(u64::MAX - 1), &record).await;

        set_counter(&meta, u64::MAX.to_string().as_bytes()).await;
        assert_eq!(
            allocate_free(&meta, "counter at u64::MAX").await,
            2,
            "the walk starts again from 1 and hands out the first free id"
        );
        set_counter(&meta, (u64::MAX - 1).to_string().as_bytes()).await;
        assert_eq!(
            allocate_free(&meta, "counter at u64::MAX - 1, occupied").await,
            2,
            "past the last id with a successor the walk goes back to 1, never to 0"
        );
        set_counter(&meta, u64::MAX.to_string().as_bytes()).await;
    }

    let gateway = Gateway::new(fx.meta(), fx.chunks(), MemCoordination::new());
    gateway
        .recover()
        .await
        .expect("recover over a stray inode:<u64::MAX> must return Ok");
    gateway
        .put_object("bucket/after", b"after recovery")
        .await
        .expect("after recovery over a stray inode:<u64::MAX>, a new-key PUT commits");
    assert_eq!(
        gateway
            .get_object("bucket/after")
            .await
            .expect("GET")
            .as_deref(),
        Some(&b"after recovery"[..])
    );
    assert_eq!(
        gateway.get_object("a").await.expect("GET a").as_deref(),
        Some(&b"first"[..])
    );
}

/// **(D)** The same end of the id space with **no** stray record. The counter reaches
/// `u64::MAX` the ordinary way, by handing out `u64::MAX - 1`, and nothing is keyed by
/// `u64::MAX`, so a walk that started at or stepped onto it would find it free and hand it out
/// (the counter after it is `u64::MAX + 1`). The second and third allocations each decide one
/// guard: the counter at `u64::MAX` must restart the walk, and the walk past `u64::MAX - 1`
/// must go back to 1. A readable counter survives recovery over a record at `u64::MAX - 1`,
/// which names no id to resume from. Pre-fix RED: the second allocation computes
/// `u64::MAX + 1`.
#[tokio::test]
async fn the_last_ids_never_overflow_the_counter_without_a_stray_record() {
    let fx = Fixture::new();
    let last = u64::MAX - 1;
    {
        let (meta, chunks) = (fx.meta(), fx.chunks());
        assert_eq!(
            put(&meta, &chunks, "a", b"first").await,
            CommitOutcome::Committed
        );
        assert_eq!(inode_of(&meta, "a").await, 1);

        set_counter(&meta, last.to_string().as_bytes()).await;
        assert_eq!(
            allocate_free(&meta, "counter at a free u64::MAX - 1").await,
            last,
            "the last id with a successor is handed out like any other"
        );
        assert_eq!(counter(&meta).await, Some(u64::MAX));
        assert_eq!(
            allocate_free(&meta, "counter at u64::MAX, nothing keyed by it").await,
            2,
            "a counter with no successor starts the walk again from 1, even when nothing is \
             keyed by u64::MAX"
        );

        let record = raw(&meta, &inode_key(1)).await.expect("a's record");
        set(&meta, inode_key(last), &record).await;
        set_counter(&meta, last.to_string().as_bytes()).await;
        assert_eq!(
            allocate_free(&meta, "counter at an occupied u64::MAX - 1").await,
            2,
            "past u64::MAX - 1 the walk goes back to 1, never on to u64::MAX (nothing was \
             created under the 2 handed out before)"
        );
        assert_eq!(counter(&meta).await, Some(3));
    }

    {
        let gateway = Gateway::new(fx.meta(), fx.chunks(), MemCoordination::new());
        gateway
            .recover()
            .await
            .expect("recover over a record at u64::MAX - 1 must return Ok");
        gateway
            .put_object("bucket/after", b"after recovery")
            .await
            .expect("after recovery over a record at u64::MAX - 1, a new-key PUT commits");
        assert_eq!(
            gateway
                .get_object("bucket/after")
                .await
                .expect("GET")
                .as_deref(),
            Some(&b"after recovery"[..])
        );
    }
    assert_eq!(
        inode_of(&fx.meta(), "bucket/after").await,
        3,
        "recovery leaves a readable counter where it was rather than sending it to u64::MAX"
    );
}

// ---- audit capture -----------------------------------------------------------------------------

/// A bounded `MakeWriter` over a shared buffer (`crates/server/tests/log_span_correlation.rs`).
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Capture {
    fn contents(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut kept = self.0.lock().unwrap();
        let room = CAPTURE_LIMIT.saturating_sub(kept.len());
        kept.extend_from_slice(&buf[..buf.len().min(room)]);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'w> tracing_subscriber::fmt::MakeWriter<'w> for Capture {
    type Writer = Self;
    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

/// Run `job` on a tokio runtime of its own thread with the audit seam captured, failing rather
/// than hanging when it has not returned within [`HUNG`]. Mirrors `within` in
/// `crates/server/tests/gateway_recover_totality.rs`: the subscriber is installed on the
/// worker thread, because `tracing`'s default dispatch is thread-local.
fn within<T, F>(job: impl FnOnce() -> F + Send + 'static) -> (T, String)
where
    T: Send + 'static,
    F: std::future::Future<Output = T>,
{
    captured(false, job)
}

/// [`within`] on paused tokio time: the clock moves only while every task waits, so a leg over
/// redb (whose calls run inline and take no tokio time) decides on the allocator's own backoffs
/// alone, the same way on every run.
fn within_paused<T, F>(job: impl FnOnce() -> F + Send + 'static) -> (T, String)
where
    T: Send + 'static,
    F: std::future::Future<Output = T>,
{
    captured(true, job)
}

fn captured<T, F>(paused: bool, job: impl FnOnce() -> F + Send + 'static) -> (T, String)
where
    T: Send + 'static,
    F: std::future::Future<Output = T>,
{
    let capture = Capture::default();
    let sink = capture.clone();
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let dispatch = dispatch(
            &LogConfig::new(Some("warn"), None).expect("log config"),
            sink,
            tracing_subscriber::layer::Identity::new(),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(paused)
            .build()
            .expect("tokio runtime");
        let outcome = tracing::dispatcher::with_default(&dispatch, || runtime.block_on(job()));
        let _ = tx.send(outcome);
    });
    let outcome = match rx.recv_timeout(HUNG) {
        Ok(outcome) => outcome,
        Err(RecvTimeoutError::Timeout) => panic!(
            "the job did not return within {HUNG:?}: an allocation or a seed must finish in \
             bounded time"
        ),
        Err(RecvTimeoutError::Disconnected) => panic!("the worker thread panicked"),
    };
    worker.join().expect("join the worker thread");
    (outcome, capture.contents())
}

// ---- wrappers over the real store --------------------------------------------------------------

/// One call on the counter key, as [`Faulty`] saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CounterCall {
    Get(Option<Bytes>),
    Commit,
}

/// What [`Faulty`] does to a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Forward it.
    None,
    /// Answer `Conflict` without applying it, as if a writer moved a precondition first.
    Conflict,
    /// Apply a batch that replaces these exact counter bytes, then answer
    /// `CommitUnknownResult`: the replacement landed and the writer cannot know it.
    LandThenUnknown(&'static [u8]),
    /// Apply a batch that replaces these exact counter bytes, then never answer: the reply is
    /// still on its way when the client hangs up and the writer's future is dropped.
    LandThenHold(&'static [u8]),
    /// Answer `Conflict` to a conditional commit, as [`Fault::Conflict`] does, but to one that
    /// puts the counter only after a peer wrote fresh unparsable bytes over it (`torn-0001`,
    /// `torn-0002`, ...): every compare-and-set loses to a writer that replaced the very bytes
    /// it required, the last one included.
    ConflictUnderAPeer,
}

/// The bytes [`Fault::ConflictUnderAPeer`]'s peer writes on its `n`th turn. Fixed width, so no
/// value is a substring of another in the captured audit.
fn torn(n: u64) -> Bytes {
    Bytes::from(format!("torn-{n:04}"))
}

/// The real redb store, with a switchable [`Fault`] on commits and a record of the counter
/// calls: how many, the last one, every batch that replaced counter bytes and every one that
/// lost to [`Fault::ConflictUnderAPeer`]'s peer, by the bytes it required, and whether a commit
/// is held. Bounded memory however many calls a looping writer makes, except the two lists,
/// which only the legs whose writer stops on its own use.
#[derive(Clone)]
struct Faulty {
    inner: Arc<RedbMetadataStore>,
    fault: Arc<Mutex<Fault>>,
    last_counter_call: Arc<Mutex<Option<CounterCall>>>,
    counter_commits: Arc<Mutex<u64>>,
    replaced_under: Arc<Mutex<Vec<Bytes>>>,
    lost_under: Arc<Mutex<Vec<Bytes>>>,
    held: Arc<Mutex<bool>>,
}

impl Faulty {
    fn new(inner: RedbMetadataStore, fault: Fault) -> Self {
        Self {
            inner: Arc::new(inner),
            fault: Arc::new(Mutex::new(fault)),
            last_counter_call: Arc::default(),
            counter_commits: Arc::default(),
            replaced_under: Arc::default(),
            lost_under: Arc::default(),
            held: Arc::default(),
        }
    }

    fn set_fault(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
    }

    /// The bytes `batch` requires the counter to hold, when it puts the counter.
    fn counter_guard(batch: &WriteBatch) -> Option<Option<Bytes>> {
        if !batch.puts.iter().any(|(key, _)| key == NEXT_INODE_KEY) {
            return None;
        }
        batch
            .preconditions
            .iter()
            .find(|pre| pre.key == NEXT_INODE_KEY)
            .map(|pre| pre.expected.clone())
    }
}

#[async_trait::async_trait]
impl MetadataStore for Faulty {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let read = self.inner.get(key).await?;
        if key == NEXT_INODE_KEY {
            *self.last_counter_call.lock().unwrap() = Some(CounterCall::Get(read.clone()));
        }
        Ok(read)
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
        let guard = Self::counter_guard(&batch);
        let mut turn = 0;
        if guard.is_some() {
            *self.last_counter_call.lock().unwrap() = Some(CounterCall::Commit);
            let mut commits = self.counter_commits.lock().unwrap();
            *commits += 1;
            turn = *commits;
        }
        let fault = *self.fault.lock().unwrap();
        let outcome = match fault {
            Fault::Conflict if !batch.preconditions.is_empty() => {
                return Ok(CommitOutcome::Conflict)
            }
            Fault::ConflictUnderAPeer if !batch.preconditions.is_empty() => {
                if let Some(required) = guard {
                    self.lost_under
                        .lock()
                        .unwrap()
                        .push(required.unwrap_or_default());
                    let peer = WriteBatch::new().put(NEXT_INODE_KEY.to_vec(), torn(turn));
                    self.inner.commit(peer).await?;
                }
                return Ok(CommitOutcome::Conflict);
            }
            Fault::LandThenHold(bytes) if guard == Some(Some(Bytes::from_static(bytes))) => {
                let landed = self.inner.commit(batch).await?;
                assert_eq!(landed, CommitOutcome::Committed, "the replacement lands");
                self.replaced_under
                    .lock()
                    .unwrap()
                    .push(Bytes::from_static(bytes));
                *self.held.lock().unwrap() = true;
                return std::future::pending().await;
            }
            Fault::LandThenUnknown(bytes) if guard == Some(Some(Bytes::from_static(bytes))) => {
                let landed = self.inner.commit(batch).await?;
                assert_eq!(
                    landed,
                    CommitOutcome::Committed,
                    "the injected replacement lands"
                );
                self.replaced_under
                    .lock()
                    .unwrap()
                    .push(Bytes::from_static(bytes));
                return Err(CommitUnknownResult {
                    backend: "redb (test wrapper)",
                    code: None,
                    detail: "the reply was lost after the batch applied".to_owned(),
                    may_still_commit: false,
                }
                .into());
            }
            _ => self.inner.commit(batch).await?,
        };
        if let (CommitOutcome::Committed, Some(Some(bytes))) = (outcome, guard) {
            self.replaced_under.lock().unwrap().push(bytes);
        }
        Ok(outcome)
    }
}

// ---- (E): an unparsable counter ---------------------------------------------------------------

/// **(E)** Unparsable counter bytes are replaced by compare-and-set on the exact bytes read,
/// and the replacement is attributed on the audit seam. When that replacement lands but answers
/// `CommitUnknownResult`, the event still fires and says the outcome is unknown. Pre-fix RED:
/// every allocation fails on the parse, and nothing is attributed.
#[test]
fn an_unparsable_counter_is_replaced_and_attributed() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    let db = fx.db.clone();
    let frags = fx.frags.clone();
    let ((), audit) = within(move || async move {
        let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::None);
        let chunks = FsChunkStore::open(&frags).expect("fs");
        assert_eq!(
            put(&store, &chunks, "a", b"first").await,
            CommitOutcome::Committed
        );
        set_counter(&*store.inner, DAMAGE).await;

        let id = allocate_free(&store, "an unparsable counter").await;
        assert!(
            store
                .replaced_under
                .lock()
                .unwrap()
                .contains(&Bytes::from_static(DAMAGE)),
            "the counter is replaced under a compare-and-set on the exact bytes read"
        );
        assert!(
            counter(&store).await.is_some_and(|next| next > id),
            "the replaced counter is readable and past the id handed out"
        );
    });
    assert!(
        audit.contains(AUDIT_ACTION) && audit.contains("not-a-number"),
        "the replaced bytes are attributed on the audit seam; captured: {audit}"
    );
    assert!(
        audit.contains(REPLACED_BY_ALLOCATION),
        "and the event says this allocation replaced them; captured: {audit}"
    );
    assert!(
        audit.matches(AUDIT_ACTION).count() == 1 && !audit.contains(OUTCOME_UNKNOWN),
        "once: a writer that saw its replacement confirmed reports nothing more when it ends; \
         captured: {audit}"
    );
}

/// **(E), unknown outcome** (round-1 finding 3): the replacing commit lands and answers
/// `CommitUnknownResult`. The allocation returns that error as it is, the event fires and names
/// the outcome as unknown, and the next allocation finds the repaired counter.
#[test]
fn a_counter_replacement_with_an_unknown_result_is_still_attributed() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    let db = fx.db.clone();
    let frags = fx.frags.clone();
    let (first, audit) = within(move || async move {
        let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::None);
        let chunks = FsChunkStore::open(&frags).expect("fs");
        assert_eq!(
            put(&store, &chunks, "a", b"first").await,
            CommitOutcome::Committed
        );
        set_counter(&*store.inner, DAMAGE).await;

        store.set_fault(Fault::LandThenUnknown(DAMAGE));
        let first = alloc_inode(&store).await;
        let landed = store
            .replaced_under
            .lock()
            .unwrap()
            .contains(&Bytes::from_static(DAMAGE));
        store.set_fault(Fault::None);
        assert!(
            landed,
            "the replacement was attempted under the exact bytes read"
        );
        assert!(
            counter(&store).await.is_some(),
            "the replacement landed: the counter is readable"
        );
        allocate_free(&store, "after the unknown result").await;
        first.map_err(|err| err.is::<CommitUnknownResult>())
    });
    assert_eq!(
        first,
        Err(true),
        "the allocation whose replacement answered an unknown result returns that error, \
         neither an id nor another error"
    );
    assert!(
        audit.contains(AUDIT_ACTION) && audit.contains("not-a-number"),
        "the replacement is attributed even though its commit answered an error; captured: \
         {audit}"
    );
    assert!(
        audit.contains(OUTCOME_UNKNOWN) && !audit.contains(REPLACED_BY_ALLOCATION),
        "and the event names the outcome as unknown, not as a replacement it cannot confirm; \
         captured: {audit}"
    );
}

/// What a writer reports when its future was dropped while the commit replacing unparsable
/// bytes was held: the replacement landed, and the bytes it replaced are attributed once, as
/// an unknown outcome, never as a replacement the writer saw confirmed, and never not at all.
fn assert_dropped_mid_replacement(
    hung_up: bool,
    held: bool,
    after: Option<u64>,
    audit: &str,
    replaced: &str,
) {
    assert!(
        hung_up,
        "the writer was still waiting on its commit's reply when the client hung up"
    );
    assert!(
        held,
        "so it was dropped inside the commit that replaced the bytes"
    );
    assert!(
        after.is_some(),
        "the replacement landed: the counter parses, and the damaged bytes are gone"
    );
    assert_eq!(
        audit.matches(AUDIT_ACTION).count(),
        1,
        "the bytes the dropped writer replaced are attributed once; captured: {audit}"
    );
    assert!(
        audit.contains("not-a-number") && audit.contains(OUTCOME_UNKNOWN),
        "the event names the bytes and an unknown outcome: the writer never saw the reply; \
         captured: {audit}"
    );
    assert!(
        !audit.contains(replaced),
        "and it claims no replacement it never saw confirmed; captured: {audit}"
    );
}

/// **(E), a dropped allocation** (round-1 finding 3, when the writer is cancelled rather than
/// answered): the commit replacing unparsable bytes lands, and the client hangs up before its
/// reply arrives, which drops the allocation's future mid-commit. The bytes are still attributed,
/// once, as an unknown outcome. Pre-fix RED: the allocation fails on the parse before any commit
/// and attributes nothing.
#[test]
fn a_replacement_in_flight_when_the_allocation_is_dropped_is_still_attributed() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    let db = fx.db.clone();
    let ((hung_up, held, after), audit) = within_paused(move || async move {
        let store = Faulty::new(
            RedbMetadataStore::open(&db).expect("redb"),
            Fault::LandThenHold(DAMAGE),
        );
        set_counter(&*store.inner, DAMAGE).await;
        let hung_up = tokio::time::timeout(HANG_UP, alloc_inode(&store))
            .await
            .is_err();
        let held = *store.held.lock().unwrap();
        (hung_up, held, counter(&*store.inner).await)
    });
    assert_dropped_mid_replacement(hung_up, held, after, &audit, REPLACED_BY_ALLOCATION);
}

/// **(E), a dropped seed**: the same over startup recovery's seed, a future its caller can drop
/// mid-commit like any other. Pre-fix RED: the seed attributed only after its commit answered,
/// so a seed dropped mid-commit attributes nothing.
#[test]
fn a_replacement_in_flight_when_the_seed_is_dropped_is_still_attributed() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    let db = fx.db.clone();
    let ((hung_up, held, after), audit) = within_paused(move || async move {
        let store = Faulty::new(
            RedbMetadataStore::open(&db).expect("redb"),
            Fault::LandThenHold(DAMAGE),
        );
        set_counter(&*store.inner, DAMAGE).await;
        let hung_up = tokio::time::timeout(HANG_UP, seed_next_inode_floor(&store, 5))
            .await
            .is_err();
        let held = *store.held.lock().unwrap();
        (hung_up, held, counter(&*store.inner).await)
    });
    assert_dropped_mid_replacement(hung_up, held, after, &audit, REPLACED_BY_RECOVERY);
}

// ---- (F): a bounded seed ------------------------------------------------------------------------

/// **(F)** Over a store whose every conditional commit answers `Conflict` and whose counter
/// does not parse, `Gateway::recover` returns `Ok(())` in bounded time and leaves the bytes as
/// they were. Its audit outcome says "left in place" only after a re-read saw them so (round-1
/// finding 4): the last counter call before it returns is a read that found them. Then the
/// fault goes off and, through the same wrapper, a new key's PUT commits, reads back, and leaves
/// the counter a number above every committed id. Pre-fix RED: the seed retries forever.
#[test]
fn the_startup_seed_is_bounded_under_perpetual_conflict() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    {
        let rt = tokio::runtime::Runtime::new().expect("tokio");
        rt.block_on(async {
            let (meta, chunks) = (fx.meta(), fx.chunks());
            assert_eq!(
                put(&meta, &chunks, "a", b"first").await,
                CommitOutcome::Committed
            );
            set_counter(&meta, DAMAGE).await;
        });
    }
    let db = fx.db.clone();
    let frags = fx.frags.clone();
    let ((recovered, last_call, commits, bytes_after), audit) = within(move || async move {
        let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::Conflict);
        let gateway = Gateway::new(
            store.clone(),
            FsChunkStore::open(&frags).expect("fs"),
            MemCoordination::new(),
        );
        let recovered = gateway.recover().await.map_err(|err| err.to_string());
        drop(gateway);
        let last_call = store.last_counter_call.lock().unwrap().clone();
        let commits = *store.counter_commits.lock().unwrap();
        let bytes_after = raw(&*store.inner, NEXT_INODE_KEY).await;
        (recovered, last_call, commits, bytes_after)
    });
    recovered.expect("recover returns Ok(()) under perpetual conflict, in bounded time");
    assert_eq!(
        bytes_after.as_deref(),
        Some(DAMAGE),
        "the seed that gave up leaves the counter bytes as they were"
    );
    assert!(commits > 0, "the seed tried to replace the bytes");
    assert_eq!(
        last_call,
        Some(CounterCall::Get(Some(Bytes::from_static(DAMAGE)))),
        "after its last lost compare-and-set the seed re-reads the counter before it reports"
    );
    assert!(
        audit.contains(AUDIT_ACTION) && audit.contains(LEFT_IN_PLACE),
        "the event says the bytes were left in place; captured: {audit}"
    );
    assert_eq!(
        audit.matches(AUDIT_ACTION).count(),
        1,
        "one stored value, one attribution, however many attempts; captured: {audit}"
    );

    let db = fx.db.clone();
    let frags = fx.frags.clone();
    let (ids, _) = within(move || async move {
        let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::None);
        let chunks = FsChunkStore::open(&frags).expect("fs");
        assert_eq!(
            put(&store, &chunks, "new", b"after the seed gave up").await,
            CommitOutcome::Committed,
            "with the fault off, a new key's PUT commits through the same wrapper"
        );
        assert_eq!(
            get(&store, &chunks, "new").await.as_deref(),
            Some(&b"after the seed gave up"[..])
        );
        assert_eq!(
            get(&store, &chunks, "a").await.as_deref(),
            Some(&b"first"[..])
        );
        let ids = (inode_of(&store, "a").await, inode_of(&store, "new").await);
        (ids, counter(&store).await)
    });
    let ((a, new), next) = ids;
    assert!(
        next.is_some_and(|next| next > a.max(new)),
        "the counter afterwards parses as a number above every committed id ({a}, {new}), got \
         {next:?}"
    );
}

/// The seed driven directly, with the same perpetual conflict, returns in bounded time too.
#[test]
fn seed_next_inode_floor_is_bounded_under_perpetual_conflict() {
    let fx = Fixture::new();
    let db = fx.db.clone();
    let (outcome, _) = within(move || async move {
        let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::Conflict);
        set_counter(&*store.inner, b"\x00torn").await;
        seed_next_inode_floor(&store, 5)
            .await
            .map_err(|err| err.to_string())
    });
    outcome.expect("the seed returns Ok(()) under perpetual conflict");
}

/// **(F), the allocator's own give-up** (round-1 finding 4 on the allocator's path, not the
/// seed's): over a store whose every conditional commit answers `Conflict` and whose counter
/// does not parse, `alloc_inode` keeps losing its claim until its next backoff would run past
/// the budget, and gives up with budget left. It reports the bytes "left in place" only after a
/// re-read saw them so: the last counter call before it returns is a read that found them, and
/// the one stored value is attributed once. Paused time, so the give-up always lands with budget
/// left and the re-read is always the branch taken. Pre-fix RED: the allocation fails on the
/// parse, makes no commit and attributes nothing.
#[test]
fn an_allocation_that_gives_up_re_reads_before_reporting_bytes_left_in_place() {
    const DAMAGE: &[u8] = b"not-a-number";
    let fx = Fixture::new();
    let db = fx.db.clone();
    let ((gave_up, took, last_call, commits, bytes_after), audit) =
        within_paused(move || async move {
            let store = Faulty::new(RedbMetadataStore::open(&db).expect("redb"), Fault::Conflict);
            set_counter(&*store.inner, DAMAGE).await;
            let started = Instant::now();
            let gave_up = alloc_inode(&store).await.map_err(|err| err.to_string());
            let took = started.elapsed();
            let last_call = store.last_counter_call.lock().unwrap().clone();
            let commits = *store.counter_commits.lock().unwrap();
            let bytes_after = raw(&*store.inner, NEXT_INODE_KEY).await;
            (gave_up, took, last_call, commits, bytes_after)
        });
    assert!(
        commits > 1,
        "the allocation kept trying to claim an id over the bytes, got {commits} commit(s)"
    );
    let err = gave_up.expect_err("every claim lost: the allocation gives up");
    assert!(
        err.contains("could not allocate an inode"),
        "it gives up on the budget, not on the bytes; got: {err}"
    );
    assert!(
        took < BUDGET,
        "it gave up with budget left (its next backoff would have run past it), so the re-read \
         is a call it may still start; took {took:?}"
    );
    assert_eq!(
        bytes_after.as_deref(),
        Some(DAMAGE),
        "no claim landed, so the bytes are as they were"
    );
    assert_eq!(
        last_call,
        Some(CounterCall::Get(Some(Bytes::from_static(DAMAGE)))),
        "after its last lost compare-and-set the allocation re-reads the counter before it \
         reports"
    );
    assert!(
        audit.contains(AUDIT_ACTION) && audit.contains(LEFT_IN_PLACE),
        "the event says the bytes were left in place; captured: {audit}"
    );
    assert!(
        !audit.contains(OUTCOME_UNKNOWN),
        "the re-read saw the bytes, so the outcome is known; captured: {audit}"
    );
    assert_eq!(
        audit.matches(AUDIT_ACTION).count(),
        1,
        "one stored value, one attribution, however many attempts; captured: {audit}"
    );
}

/// What a writer that lost every compare-and-set to [`Fault::ConflictUnderAPeer`] reports: each
/// value it tried to replace, once, as superseded, since the peer replaced every one. The last
/// one included, which only the writer's re-read on giving up can learn: a re-read that
/// ignored what it found would report those bytes left in place, though they are gone. The
/// peer's last bytes, which the writer never tried to replace, are not attributed to it.
fn assert_each_lost_value_is_superseded(
    lost_under: &[Bytes],
    last_call: Option<CounterCall>,
    now: Option<Bytes>,
    audit: &str,
) {
    assert!(
        lost_under.len() > 1,
        "the writer kept trying to replace the bytes, got {} compare-and-set(s)",
        lost_under.len()
    );
    assert_eq!(
        last_call,
        Some(CounterCall::Get(now.clone())),
        "after its last lost compare-and-set the writer re-reads the counter before it reports"
    );
    assert_ne!(
        now.as_ref(),
        lost_under.last(),
        "and that re-read found the peer's bytes, not the ones it last tried to replace"
    );
    for value in lost_under {
        let value = String::from_utf8_lossy(value);
        assert_eq!(
            audit.matches(&*value).count(),
            1,
            "every value the writer tried to replace is attributed once, {value} too; \
             captured: {audit}"
        );
    }
    if let Some(now) = &now {
        let now = String::from_utf8_lossy(now);
        assert!(
            !audit.contains(&*now),
            "the peer's last bytes, {now}, are not this writer's to attribute; captured: {audit}"
        );
    }
    assert_eq!(
        audit.matches(AUDIT_ACTION).count(),
        lost_under.len(),
        "one attribution per value tried, no more; captured: {audit}"
    );
    assert_eq!(
        audit.matches(SUPERSEDED).count(),
        lost_under.len(),
        "each is reported superseded, the last one too; captured: {audit}"
    );
    assert!(
        !audit.contains(LEFT_IN_PLACE) && !audit.contains(OUTCOME_UNKNOWN),
        "none is reported left in place or unknown: the re-read found every one replaced; \
         captured: {audit}"
    );
}

/// **(F), what the seed's re-read decides** (round-1 finding 4): a peer replaces the unparsable
/// bytes under every compare-and-set the seed makes, the last one included. The seed gives up
/// and re-reads, finds the peer's bytes, and so reports the bytes it last tried to replace as
/// superseded, not left in place. Pre-fix RED: the seed never gives up.
#[test]
fn the_seed_reports_bytes_a_peer_replaced_before_its_re_read_as_superseded() {
    let fx = Fixture::new();
    let db = fx.db.clone();
    let ((seeded, lost_under, last_call, now), audit) = within(move || async move {
        let store = Faulty::new(
            RedbMetadataStore::open(&db).expect("redb"),
            Fault::ConflictUnderAPeer,
        );
        set_counter(&*store.inner, &torn(0)).await;
        let seeded = seed_next_inode_floor(&store, 5)
            .await
            .map_err(|err| err.to_string());
        let lost_under = store.lost_under.lock().unwrap().clone();
        let last_call = store.last_counter_call.lock().unwrap().clone();
        let now = raw(&*store.inner, NEXT_INODE_KEY).await;
        (seeded, lost_under, last_call, now)
    });
    seeded.expect("the seed returns Ok(()) when every compare-and-set loses");
    assert_each_lost_value_is_superseded(&lost_under, last_call, now, &audit);
}

/// **(F), what the allocation's re-read decides**: the same over `alloc_inode`'s own give-up.
/// Paused time, as in the leg above, so it gives up with budget left and re-reads. Pre-fix RED:
/// the allocation fails on the parse and makes no compare-and-set.
#[test]
fn an_allocation_reports_bytes_a_peer_replaced_before_its_re_read_as_superseded() {
    let fx = Fixture::new();
    let db = fx.db.clone();
    let ((gave_up, took, lost_under, last_call, now), audit) = within_paused(move || async move {
        let store = Faulty::new(
            RedbMetadataStore::open(&db).expect("redb"),
            Fault::ConflictUnderAPeer,
        );
        set_counter(&*store.inner, &torn(0)).await;
        let started = Instant::now();
        let gave_up = alloc_inode(&store).await.map_err(|err| err.to_string());
        let took = started.elapsed();
        let lost_under = store.lost_under.lock().unwrap().clone();
        let last_call = store.last_counter_call.lock().unwrap().clone();
        let now = raw(&*store.inner, NEXT_INODE_KEY).await;
        (gave_up, took, lost_under, last_call, now)
    });
    assert_each_lost_value_is_superseded(&lost_under, last_call, now, &audit);
    let err = gave_up.expect_err("every claim lost: the allocation gives up");
    assert!(
        err.contains("could not allocate an inode"),
        "it gives up on the budget, not on the bytes; got: {err}"
    );
    assert!(
        took < BUDGET,
        "it gave up with budget left, so the re-read is a call it may still start; took {took:?}"
    );
}

// ---- (G): the retry budget ----------------------------------------------------------------------

/// Which store call [`Slow`] saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    /// A read of the counter.
    Counter,
    /// A read of an `inode:` record.
    Inode,
    /// A scan (the obligation range).
    Scan,
    Commit,
}

/// The real redb store on paused tokio time: every read takes `read_delay`, every commit what
/// `commit` says, and every call's start and end are recorded, so a leg can check that no call
/// of any kind starts once the budget is spent.
struct Slow {
    inner: RedbMetadataStore,
    origin: Instant,
    /// Each call, with its start and end measured from `origin`.
    calls: Mutex<Vec<(Op, Duration, Duration)>>,
    /// The `inode:<id>` keys read, in order.
    probed: Mutex<Vec<u64>>,
    read_delay: Duration,
    /// How a commit that starts at this offset from `origin` behaves.
    commit: Box<dyn Fn(Duration) -> SlowCommit + Send + Sync>,
}

enum SlowCommit {
    /// Wait, then answer `Conflict` without applying.
    Conflict(Duration),
    /// Wait, then forward.
    Forward(Duration),
}

impl Slow {
    fn new(
        inner: RedbMetadataStore,
        read_delay: Duration,
        commit: impl Fn(Duration) -> SlowCommit + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner,
            origin: Instant::now(),
            calls: Mutex::default(),
            probed: Mutex::default(),
            read_delay,
            commit: Box::new(commit),
        }
    }

    fn calls(&self) -> Vec<(Op, Duration, Duration)> {
        self.calls.lock().unwrap().clone()
    }

    fn commit_starts(&self) -> Vec<Duration> {
        let calls = self.calls.lock().unwrap();
        calls
            .iter()
            .filter(|(op, ..)| *op == Op::Commit)
            .map(|(_, start, _)| *start)
            .collect()
    }

    /// Run `call` after `delay`, recording it as `op`.
    async fn timed<T>(
        &self,
        op: Op,
        delay: Duration,
        call: impl std::future::Future<Output = T>,
    ) -> T {
        let start = self.origin.elapsed();
        tokio::time::sleep(delay).await;
        let out = call.await;
        let end = self.origin.elapsed();
        self.calls.lock().unwrap().push((op, start, end));
        out
    }
}

#[async_trait::async_trait]
impl MetadataStore for Slow {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let op = match key.strip_prefix(b"inode:") {
            Some(id) => {
                let id = std::str::from_utf8(id).unwrap().parse().unwrap();
                self.probed.lock().unwrap().push(id);
                Op::Inode
            }
            None if key == NEXT_INODE_KEY => Op::Counter,
            None => panic!("the allocator read an unexpected key"),
        };
        self.timed(op, self.read_delay, self.inner.get(key)).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.timed(Op::Scan, self.read_delay, self.inner.scan(prefix))
            .await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let call = self.inner.scan_page(prefix, after, limit);
        self.timed(Op::Scan, self.read_delay, call).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        match (self.commit)(self.origin.elapsed()) {
            SlowCommit::Conflict(delay) => {
                let lost = std::future::ready(Ok(CommitOutcome::Conflict));
                self.timed(Op::Commit, delay, lost).await
            }
            SlowCommit::Forward(delay) => {
                self.timed(Op::Commit, delay, self.inner.commit(batch))
                    .await
            }
        }
    }
}

/// No call in `calls` starts once the budget is spent.
fn assert_none_start_after_the_budget(calls: &[(Op, Duration, Duration)]) {
    assert!(
        calls.iter().all(|(_, start, _)| *start < BUDGET),
        "no store call, read or commit, starts once the budget is spent: {calls:?}"
    );
}

/// Leg (G)'s contended commits take this long and lose.
const CONTENDED: Duration = Duration::from_millis(100);
/// A commit that starts within this much of the budget's end takes [`STRADDLING`] and lands.
/// Wider than the gap between two contended commits (100 ms plus a 64 ms backoff at most), so
/// one commit always starts inside it.
const LAST_WINDOW: Duration = Duration::from_millis(400);
/// Longer than [`LAST_WINDOW`], so that commit ends after the budget.
const STRADDLING: Duration = Duration::from_millis(1_000);

/// **(G)** Under paused tokio time, every commit loses until one starts just before the budget
/// ends and takes longer than the time left. The decision (#687, 2026-12-17) is that the budget
/// is a **retry** budget: no commit starts after it is spent, and that last commit runs to its
/// end. So the allocation succeeds after the budget, and returns no later than the budget plus
/// that commit's delay. Green on the base too, which checked the budget before each backoff; it
/// guards the moved allocator, whose walk and progress writes add commits.
#[tokio::test(start_paused = true)]
async fn no_commit_starts_after_the_budget_and_one_in_flight_runs_to_its_end() {
    let fx = Fixture::new();
    let store = Slow::new(fx.meta(), Duration::ZERO, |start| {
        if start < BUDGET - LAST_WINDOW {
            SlowCommit::Conflict(CONTENDED)
        } else {
            SlowCommit::Forward(STRADDLING)
        }
    });
    let began = Instant::now();
    let id = alloc_inode(&store).await;
    let took = began.elapsed();

    assert_none_start_after_the_budget(&store.calls());
    let starts = store.commit_starts();
    assert!(
        starts.iter().any(|start| *start >= BUDGET - LAST_WINDOW),
        "a commit started in the budget's last {LAST_WINDOW:?}: {starts:?}"
    );
    id.expect("the commit in flight at the budget's end lands, and the allocation succeeds");
    assert!(took > BUDGET, "it succeeded after the budget ({took:?})");
    assert!(
        took <= BUDGET + STRADDLING,
        "an allocation returns no later than the budget plus its last commit ({took:?})"
    );
}

/// **(G), the walk.** A run of occupied ids longer than one budget can walk, with every read
/// slow: the allocation gives up, no store call (its progress writes included) starts after the
/// budget, and it returns no later than the budget plus one store call. What it walked in time is
/// in the counter, so the next allocation goes on from there and hands out the first free id.
/// Pre-fix RED: the first allocation hands out id 1, which is occupied.
#[tokio::test(start_paused = true)]
async fn a_walk_longer_than_the_budget_keeps_its_progress() {
    const OCCUPIED: u64 = 60;
    const READ: Duration = Duration::from_millis(50);
    const COMMIT: Duration = Duration::from_millis(30);
    let fx = Fixture::new();
    let meta = fx.meta();
    for id in 1..=OCCUPIED {
        set(&meta, inode_key(id), b"an object's record").await;
    }
    let store = Slow::new(meta, READ, |_| SlowCommit::Forward(COMMIT));

    let began = Instant::now();
    let first = alloc_inode(&store).await;
    let took = began.elapsed();
    if let Ok(id) = first {
        assert!(
            id > OCCUPIED,
            "the first allocation handed out occupied id {id}"
        );
    }
    assert_none_start_after_the_budget(&store.calls());
    assert!(
        took <= BUDGET + READ.max(COMMIT),
        "the allocation returns no later than the budget plus one store call ({took:?})"
    );
    assert!(
        first.is_err(),
        "{OCCUPIED} slow reads do not fit one budget"
    );
    let resumed = counter(&store.inner)
        .await
        .expect("the walk's progress is in the counter");
    assert!(
        resumed > 1,
        "the first allocation left its progress in the counter"
    );

    store.probed.lock().unwrap().clear();
    let second = alloc_inode(&store)
        .await
        .expect("the second allocation finishes the walk");
    assert_eq!(second, OCCUPIED + 1, "the first free id");
    let probed = store.probed.lock().unwrap().clone();
    assert!(
        probed.iter().all(|id| *id >= resumed),
        "the second allocation does not walk ids below the first one's progress ({resumed}): \
         {probed:?}"
    );
}

/// **(G), slow reads.** Every call takes `delay`, on an empty store. Whichever read is in flight
/// when the budget runs out (the counter's, the `inode:` record's, or the obligation scan's) is
/// the last call: no read and no commit starts after it, and the allocation returns no later than
/// the budget plus that one call. Pre-fix RED: with 3 s reads the base allocator starts its
/// commit after the counter read, 1 s past the budget.
#[tokio::test(start_paused = true)]
async fn no_read_starts_after_the_budget() {
    for (delay, crossing) in [
        (Duration::from_millis(3_000), Op::Counter),
        (Duration::from_millis(1_500), Op::Inode),
        (Duration::from_millis(800), Op::Scan),
    ] {
        let fx = Fixture::new();
        let store = Slow::new(fx.meta(), delay, move |_| SlowCommit::Forward(delay));
        let began = Instant::now();
        let allocated = alloc_inode(&store).await;
        let took = began.elapsed();

        let calls = store.calls();
        assert_none_start_after_the_budget(&calls);
        assert!(
            calls
                .iter()
                .any(|(op, start, end)| *op == crossing && *start < BUDGET && *end > BUDGET),
            "with {delay:?} calls, the {crossing:?} read is in flight when the budget runs out: \
             {calls:?}"
        );
        assert!(
            took <= BUDGET + delay,
            "with {delay:?} calls the allocation returns no later than the budget plus one call \
             ({took:?}, {calls:?})"
        );
        if let Ok(id) = allocated {
            assert!(
                !occupied(&store.inner, id).await,
                "handed out occupied id {id}"
            );
        }
    }
}
