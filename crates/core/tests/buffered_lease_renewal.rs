//! Issue #560: a buffered create whose data phase outlasts the pending-lease TTL while it keeps
//! making progress must still commit, and one that stalls must stop and fail closed.
//!
//! The whole-object helpers (`write::write_new_object` / `write::write_new_object_placed`, which
//! back `wyrd put`) used to stamp every chunk's lease once, at `now + ttl`, write every fragment,
//! and only then commit through the lease-conditional create (#490), evaluated at the commit
//! instant. Nothing extended the leases in between, so any data phase longer than the TTL
//! committed over a lapsed lease and answered `Conflict`, however steadily it progressed, and a
//! retry failed the same way. They now keep their leases by the streaming path's rule: each chunk
//! is leased as it is dispatched, and as chunks complete the leases are renewed a TTL ahead of
//! the clock once half a TTL has passed since they were last stamped.
//!
//! The backend here is slow: every fragment write advances one shared logical clock (the clock
//! the helper reads through `now_fn`), as a slow D server would. Under `EcScheme::None` each
//! chunk is one fragment, so each fragment write completes one chunk, the progress point the
//! lease rule counts. `FsChunkStore` finishes a write on its first poll, so the chunks complete
//! one at a time, each a write's worth of logical time after the last.
//!
//! BINDING assertions:
//!  * **progress keeps the leases** — eight chunks, each a quarter TTL apart (two TTLs of data
//!    phase in all), commit through both helpers; the object reads back byte-identical and its
//!    pending entries are released;
//!  * **the bound is half a TTL** — chunks completing one millisecond less than half a TTL apart,
//!    out of phase with the lease stamp, still commit;
//!  * **a stall stops the write** — when the first chunk's write takes a full TTL, the renewal at
//!    that chunk finds its lease lapsed, and the write stops there: no chunk past the ones already
//!    in flight is leased or written, and those are waited out, so every chunk it leased was
//!    written by the time it answers. The create answers `Conflict`, nothing is published, the
//!    lapsed lease is not revived, and the sweep reclaims what was left;
//!  * **a renewal counts only if it lands before the deadline** — a renewal judged in time whose
//!    batch lands at the earliest lease's expiry may have extended a lease the custodian GC had
//!    already read as expired, so the write stops there and neither helper publishes, although
//!    every chunk was leased and written and the late batch left every lease live for a commit;
//!    one that lands a millisecond earlier keeps the write going to its commit;
//!  * **the commit still judges the leases at its own instant** (#490) — a one-chunk create whose
//!    clock reads 0 at its lease and at its progress point, so no renewal comes due, and the
//!    lease's expiry only at the commit, answers `Conflict` through both helpers, publishes
//!    nothing and leaves its lease for the sweep; one whose commit reads a millisecond earlier
//!    publishes.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_core::metadata::{self, EcScheme, PendingEntry};
use wyrd_core::placement::Topology;
use wyrd_core::{read, write};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, FragmentId, Health, MetadataStore, PlacementChunkStore,
    Result, ScanPage, WriteBatch,
};

const ROOT: u64 = 0;
/// The pending-lease lifetime the helpers stamp.
const TTL: u64 = 30_000;
/// Logical time one fragment write takes on the slow backend: a quarter TTL, inside the
/// half-TTL bound between progress points that keeps a writer's leases live.
const STEP: u64 = TTL / 4;
/// Chunk size and chunk count: eight one-fragment chunks, so the data phase takes
/// `CHUNKS * STEP` = two TTLs of logical time.
const CHUNK: usize = 16;
const CHUNKS: usize = 8;
const KEY: &str = "slow";

/// The object body: `chunks` chunks of [`CHUNK`] bytes.
fn payload(chunks: usize) -> Vec<u8> {
    (0..CHUNK * chunks).map(|i| i as u8).collect()
}

/// A fresh chunk-id minter starting just above `base`.
fn ids_from(base: u128) -> impl FnMut() -> ChunkId {
    let mut n = base;
    move || {
        n += 1;
        n
    }
}

/// A slow backend over a real [`FsChunkStore`]: every fragment write advances the shared logical
/// clock by the time it takes, the first by `first` and every later one by `step`, until `slow`
/// writes have been made; the writes after those take no time. The writes are counted.
struct SlowChunks {
    inner: FsChunkStore,
    clock: Arc<AtomicU64>,
    first: u64,
    step: u64,
    slow: usize,
    puts: AtomicUsize,
}

impl SlowChunks {
    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ChunkStore for SlowChunks {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        let took = match self.puts.fetch_add(1, Ordering::SeqCst) {
            n if n >= self.slow => 0,
            0 => self.first,
            _ => self.step,
        };
        self.inner
            .put_fragment(id, fragment, deadline_millis)
            .await?;
        self.clock.fetch_add(took, Ordering::SeqCst);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.inner.health().await
    }
}

impl PlacementChunkStore for SlowChunks {}

/// A redb store, a slow backend whose first fragment write takes `first` and every later one
/// `step`, and the logical clock both share, starting at 0.
fn backends(
    first: u64,
    step: u64,
) -> (
    RedbMetadataStore,
    SlowChunks,
    Arc<AtomicU64>,
    tempfile::TempDir,
) {
    backends_slow_for(first, step, usize::MAX)
}

/// [`backends`] whose backend takes time for its first `slow` fragment writes only.
fn backends_slow_for(
    first: u64,
    step: u64,
    slow: usize,
) -> (
    RedbMetadataStore,
    SlowChunks,
    Arc<AtomicU64>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let chunks = SlowChunks {
        inner: FsChunkStore::open(dir.path().join("frags")).unwrap(),
        clock: Arc::clone(&clock),
        first,
        step,
        slow,
        puts: AtomicUsize::new(0),
    };
    let meta = RedbMetadataStore::in_memory().unwrap();
    (meta, chunks, clock, dir)
}

/// The helper's `now_fn`: a read of the shared logical clock (`Fn + Send + Sync`).
fn reader(clock: &Arc<AtomicU64>) -> impl Fn() -> u64 + Send + Sync {
    let clock = Arc::clone(clock);
    move || clock.load(Ordering::SeqCst)
}

/// A buffered create of `chunks` chunks through `write_new_object`, on the shared clock.
async fn create(
    meta: &RedbMetadataStore,
    store: &SlowChunks,
    clock: &Arc<AtomicU64>,
    chunks: usize,
    base: u128,
) -> CommitOutcome {
    write::write_new_object(
        meta,
        store,
        ROOT,
        KEY,
        1,
        &payload(chunks),
        CHUNK,
        EcScheme::None,
        reader(clock),
        TTL,
        ids_from(base),
    )
    .await
    .unwrap()
}

/// What a create of `chunks` chunks that kept its leases must leave: a data phase no single
/// stamp could cover, the object published and byte-identical, and its pending entries released.
async fn assert_published(
    meta: &RedbMetadataStore,
    store: &SlowChunks,
    clock: &AtomicU64,
    chunks: usize,
) {
    assert!(
        clock.load(Ordering::SeqCst) >= 2 * TTL,
        "the data phase ran two TTLs of logical time, so a single stamp could not have covered it"
    );
    assert_eq!(store.puts(), chunks, "one fragment write per chunk");
    assert_eq!(
        read::read_path(meta, store, ROOT, KEY)
            .await
            .unwrap()
            .as_deref(),
        Some(&payload(chunks)[..]),
        "the committed object reads back byte-identical"
    );
    assert!(
        meta.scan(b"pending:").await.unwrap().is_empty(),
        "a winning commit releases every pending entry"
    );
}

/// `write_new_object`: eight chunks a quarter TTL apart keep their leases through a two-TTL data
/// phase and commit.
#[test]
fn slow_buffered_create_that_keeps_progressing_commits() {
    block_on(async {
        let (meta, chunks, clock, _dir) = backends(STEP, STEP);

        let outcome = create(&meta, &chunks, &clock, CHUNKS, 100).await;

        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "a buffered create that progresses every quarter TTL must keep its leases live \
             through the commit — a single stamp at the start lapsed after one TTL"
        );
        assert_published(&meta, &chunks, &clock, CHUNKS).await;
    });
}

/// `write_new_object_placed`, over a one-server topology: the same slow data phase commits.
#[test]
fn slow_buffered_placed_create_that_keeps_progressing_commits() {
    block_on(async {
        let (meta, chunks, clock, _dir) = backends(STEP, STEP);
        // A trivial one-server topology: EcScheme::None places a single fragment.
        let mut topo = Topology::default();
        topo.register(0, "A");

        let outcome = write::write_new_object_placed(
            &meta,
            &chunks,
            ROOT,
            KEY,
            1,
            &payload(CHUNKS),
            CHUNK,
            EcScheme::None,
            &topo,
            reader(&clock),
            TTL,
            ids_from(200),
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "the placed helper keeps its leases by the same rule"
        );
        assert_published(&meta, &chunks, &clock, CHUNKS).await;
    });
}

/// The promise is "less than half a TTL apart", not a quarter: chunks completing one millisecond
/// short of half a TTL apart keep their leases. The first chunk completes an eighth of a TTL in,
/// so every later one lands out of phase with the stamp, and a renewal that waited longer than
/// half a TTL to come due would meet a lease already lapsed.
#[test]
fn chunks_just_under_half_a_ttl_apart_keep_their_leases() {
    block_on(async {
        const UNDER_HALF: u64 = TTL / 2 - 1;
        const SPACED: usize = 6;
        let (meta, chunks, clock, _dir) = backends(TTL / 8, UNDER_HALF);

        let outcome = create(&meta, &chunks, &clock, SPACED, 400).await;

        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "chunks completing less than half a TTL apart must keep every lease live"
        );
        assert_published(&meta, &chunks, &clock, SPACED).await;
    });
}

/// A stall of a full TTL on the first chunk's write: the renewal at that chunk finds its lease
/// lapsed, so the write stops there and fails closed. Of an object three times the eight chunks
/// a buffered write keeps in flight, it leases and writes no chunk past the ones in flight when
/// the lease lapsed, and it waits those out, so every chunk it leased was written before it
/// answered. Nothing is published, the lapsed lease is not revived, and the sweep reclaims what
/// the write left.
#[test]
fn stalled_buffered_create_stops_at_the_lapsed_lease_and_fails_closed() {
    block_on(async {
        const STALLED: usize = 24;
        let (meta, chunks, clock, _dir) = backends(TTL, STEP);

        let outcome = create(&meta, &chunks, &clock, STALLED, 300).await;

        assert_eq!(
            outcome,
            CommitOutcome::Conflict,
            "a stall of a full TTL lapses the lease and the create fails closed"
        );
        assert!(
            chunks.puts() < STALLED,
            "the write stops at the lapsed lease: {} of {STALLED} chunks written",
            chunks.puts()
        );
        assert_eq!(
            read::resolve(&meta, ROOT, KEY).await.unwrap(),
            None,
            "the refused create publishes nothing under the key"
        );

        let now = clock.load(Ordering::SeqCst);
        let pending = meta.scan(b"pending:").await.unwrap();
        assert!(
            !pending.is_empty(),
            "the refused create leaves its leases as leased garbage for the sweep"
        );
        assert_eq!(
            pending.len(),
            chunks.puts(),
            "every chunk the write leased was written before it answered: none was left in flight"
        );
        for (key, value) in &pending {
            let entry: PendingEntry = metadata::decode(value).unwrap();
            assert!(
                entry.lease_expiry_millis <= now,
                "a lapsed lease is never revived ({} expires at {} > now {now})",
                key.escape_ascii(),
                entry.lease_expiry_millis,
            );
        }
        let reclaimed = write::sweep_expired_leases(&meta, now).await.unwrap();
        assert_eq!(
            reclaimed.len(),
            pending.len(),
            "the sweep reclaims every lease the refused create left"
        );
        assert!(meta.scan(b"pending:").await.unwrap().is_empty());
    });
}

/// A redb store over which the write's first lease **renewal** takes `delay` of the shared
/// logical clock to land: its batch is applied only once the clock has advanced, as a slow
/// metadata commit lands after the instant it was issued at. A renewal is the one batch whose
/// every put rewrites a `pending:` entry it also requires as read (`metadata::renew_pending`):
/// a lease is a blind put and the create puts the inode and its dirent.
struct LateRenewal {
    inner: RedbMetadataStore,
    clock: Arc<AtomicU64>,
    delay: u64,
    delayed: AtomicBool,
}

impl LateRenewal {
    fn new(clock: &Arc<AtomicU64>, delay: u64) -> Self {
        Self {
            inner: RedbMetadataStore::in_memory().unwrap(),
            clock: Arc::clone(clock),
            delay,
            delayed: AtomicBool::new(false),
        }
    }
}

/// Whether `batch` is a lease renewal: it puts only `pending:` entries, each required as read.
fn is_renewal(batch: &WriteBatch) -> bool {
    !batch.puts.is_empty()
        && batch.deletes.is_empty()
        && batch.puts.iter().all(|(key, _)| {
            key.starts_with(b"pending:")
                && batch
                    .preconditions
                    .iter()
                    .any(|pre| &pre.key == key && pre.expected.is_some())
        })
}

#[async_trait]
impl MetadataStore for LateRenewal {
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
        if is_renewal(&batch) && !self.delayed.swap(true, Ordering::SeqCst) {
            self.clock.fetch_add(self.delay, Ordering::SeqCst);
        }
        self.inner.commit(batch).await
    }
}

/// A buffered create through `helper` of [`CHUNKS`] chunks a quarter TTL apart whose first renewal
/// takes `delay` to land, over a backend whose fragment writes take time for the first `slow` of
/// them only. Every chunk is leased at 0, so the earliest lease lapses at `TTL`; the renewal comes
/// due when the second chunk completes, at `TTL / 2`, and lands at `TTL / 2 + delay`.
async fn create_with_late_renewal(
    helper: Helper,
    delay: u64,
    slow: usize,
    base: u128,
) -> (
    CommitOutcome,
    LateRenewal,
    SlowChunks,
    Arc<AtomicU64>,
    tempfile::TempDir,
) {
    let (_, chunks, clock, dir) = backends_slow_for(STEP, STEP, slow);
    let meta = LateRenewal::new(&clock, delay);
    let outcome = match helper {
        Helper::Plain => {
            write::write_new_object(
                &meta,
                &chunks,
                ROOT,
                KEY,
                1,
                &payload(CHUNKS),
                CHUNK,
                EcScheme::None,
                reader(&clock),
                TTL,
                ids_from(base),
            )
            .await
        }
        Helper::Placed => {
            // A trivial one-server topology: EcScheme::None places a single fragment.
            let mut topo = Topology::default();
            topo.register(0, "A");
            write::write_new_object_placed(
                &meta,
                &chunks,
                ROOT,
                KEY,
                1,
                &payload(CHUNKS),
                CHUNK,
                EcScheme::None,
                &topo,
                reader(&clock),
                TTL,
                ids_from(base),
            )
            .await
        }
    }
    .unwrap();
    (outcome, meta, chunks, clock, dir)
}

/// A renewal judged at `TTL / 2`, with every lease live, whose batch lands at `TTL`, the earliest
/// lease's expiry. By then the custodian GC may have read that lease as expired and begun deleting
/// its chunk's fragments, and its pending entry, which GC deletes last, still matched the batch's
/// preconditions. So the renewal does not count: the write stops there, and the create answers
/// `Conflict` and publishes nothing, leaving the entries the late batch extended for the sweep.
///
/// Every chunk was leased before the renewal, and the chunks still in flight then are written at
/// once, so the write ends with every chunk written and, thanks to the late batch, every lease
/// live past the clock. A commit there would pass its lease guard and publish; only the helper's
/// own stop at the late renewal keeps it from committing.
async fn assert_late_renewal_stops_the_create(helper: Helper, base: u128) {
    let (outcome, meta, chunks, clock, _dir) =
        create_with_late_renewal(helper, TTL / 2, 2, base).await;

    assert_eq!(
        outcome,
        CommitOutcome::Conflict,
        "a renewal that landed at the deadline may have extended a lapsed lease"
    );
    assert_eq!(
        read::resolve(&meta, ROOT, KEY).await.unwrap(),
        None,
        "the refused create publishes nothing under the key"
    );
    assert_eq!(
        chunks.puts(),
        CHUNKS,
        "the chunks in flight at the late renewal are written before the write answers"
    );
    let now = clock.load(Ordering::SeqCst);
    let pending = meta.scan(b"pending:").await.unwrap();
    assert_eq!(
        pending.len(),
        CHUNKS,
        "every lease taken is left for the sweep"
    );
    for (key, value) in &pending {
        let entry: PendingEntry = metadata::decode(value).unwrap();
        assert!(
            entry.lease_expiry_millis > now,
            "the late batch left {} live until {} past the clock's {now}, so a commit would have \
             passed its lease guard",
            key.escape_ascii(),
            entry.lease_expiry_millis,
        );
    }
    let reclaimed = write::sweep_expired_leases(&meta, now + TTL).await.unwrap();
    assert_eq!(
        reclaimed.len(),
        pending.len(),
        "the sweep reclaims them once the late batch's expiry has passed"
    );
}

/// `write_new_object` stops at a renewal that landed at its deadline and does not commit.
#[test]
fn a_renewal_that_lands_at_the_deadline_stops_the_write() {
    block_on(assert_late_renewal_stops_the_create(Helper::Plain, 500));
}

/// `write_new_object_placed` stops at a renewal that landed at its deadline and does not commit.
#[test]
fn a_renewal_that_lands_at_the_deadline_stops_the_placed_write() {
    block_on(assert_late_renewal_stops_the_create(Helper::Placed, 550));
}

/// The same renewal landing one millisecond before the deadline counts: every lease was live when
/// it landed, so the write goes on, renewing as it goes, and commits.
#[test]
fn a_renewal_that_lands_just_before_the_deadline_keeps_the_write_going() {
    block_on(async {
        let (outcome, meta, chunks, clock, _dir) =
            create_with_late_renewal(Helper::Plain, TTL / 2 - 1, usize::MAX, 600).await;

        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "a renewal that landed while every lease was live keeps the write going"
        );
        assert_eq!(chunks.puts(), CHUNKS, "one fragment write per chunk");
        assert!(
            clock.load(Ordering::SeqCst) >= 2 * TTL,
            "the data phase ran past two TTLs"
        );
        assert_eq!(
            read::read_path(&meta, &chunks, ROOT, KEY)
                .await
                .unwrap()
                .as_deref(),
            Some(&payload(CHUNKS)[..]),
            "the committed object reads back byte-identical"
        );
        assert!(
            meta.scan(b"pending:").await.unwrap().is_empty(),
            "a winning commit releases every pending entry"
        );
    });
}

/// The two buffered helpers, so the late-renewal and commit-instant legs run through both.
#[derive(Clone, Copy)]
enum Helper {
    Plain,
    Placed,
}

/// The clock of a one-chunk create that reaches `commit_at` only at its commit. A one-chunk create
/// reads its clock three times: at the chunk's lease, at the chunk's progress point, and at the
/// commit. This clock reads 0 the first two times, so the lease expires at `TTL` and no renewal
/// comes due, and `commit_at` from the third reading on. Its readings are counted, so a test can
/// check that the commit took the third.
fn commit_instant_clock(commit_at: u64) -> (impl Fn() -> u64 + Send + Sync, Arc<AtomicUsize>) {
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    let clock = move || {
        if counted.fetch_add(1, Ordering::SeqCst) < 2 {
            0
        } else {
            commit_at
        }
    };
    (clock, reads)
}

/// A one-chunk buffered create through `helper` whose clock reaches `commit_at` only at the
/// commit ([`commit_instant_clock`]), over a backend that takes no logical time. Returns the
/// outcome, the number of clock readings, and the stores.
async fn create_committing_at(
    helper: Helper,
    commit_at: u64,
    base: u128,
) -> (
    CommitOutcome,
    usize,
    RedbMetadataStore,
    SlowChunks,
    tempfile::TempDir,
) {
    let (meta, chunks, _, dir) = backends(0, 0);
    let (now_fn, reads) = commit_instant_clock(commit_at);
    let outcome = match helper {
        Helper::Plain => {
            write::write_new_object(
                &meta,
                &chunks,
                ROOT,
                KEY,
                1,
                &payload(1),
                CHUNK,
                EcScheme::None,
                now_fn,
                TTL,
                ids_from(base),
            )
            .await
        }
        Helper::Placed => {
            // A trivial one-server topology: EcScheme::None places a single fragment.
            let mut topo = Topology::default();
            topo.register(0, "A");
            write::write_new_object_placed(
                &meta,
                &chunks,
                ROOT,
                KEY,
                1,
                &payload(1),
                CHUNK,
                EcScheme::None,
                &topo,
                now_fn,
                TTL,
                ids_from(base),
            )
            .await
        }
    }
    .unwrap();
    (outcome, reads.load(Ordering::SeqCst), meta, chunks, dir)
}

/// Every lease is live through the data phase and the last progress point, and lapses only at the
/// commit's own reading, `TTL`, the sweep's reap boundary. The commit must judge the lease at that
/// reading, not at an earlier one: the create answers `Conflict`, publishes nothing, and leaves its
/// lease, as stamped and never renewed, for the sweep.
async fn assert_lapse_at_the_commit_fails_closed(helper: Helper, base: u128) {
    let (outcome, reads, meta, chunks, _dir) = create_committing_at(helper, TTL, base).await;

    assert_eq!(
        outcome,
        CommitOutcome::Conflict,
        "a lease that lapses at the commit instant must refuse the create, even though it was \
         live at the last progress point"
    );
    assert_eq!(
        reads, 3,
        "the clock is read at the lease, at the progress point and at the commit, so the commit \
         judged the lease at the expiry reading"
    );
    assert_eq!(chunks.puts(), 1, "the data phase wrote its one chunk");
    assert_eq!(
        read::resolve(&meta, ROOT, KEY).await.unwrap(),
        None,
        "the refused create publishes nothing under the key"
    );
    let pending = meta.scan(b"pending:").await.unwrap();
    assert_eq!(
        pending.len(),
        1,
        "the refused commit leaves its lease for the sweep"
    );
    let entry: PendingEntry = metadata::decode(&pending[0].1).unwrap();
    assert_eq!(
        entry.lease_expiry_millis, TTL,
        "the lease is the one stamped at 0: no renewal came due, so the refusal is the commit's"
    );
    let reclaimed = write::sweep_expired_leases(&meta, TTL).await.unwrap();
    assert_eq!(
        reclaimed.len(),
        1,
        "the sweep reclaims the lease at its expiry"
    );
    assert!(meta.scan(b"pending:").await.unwrap().is_empty());
}

/// The boundary's other side: the commit reads one millisecond short of the lease's expiry, so the
/// create publishes, reads back byte-identical, and releases its lease.
async fn assert_commit_just_inside_the_lease_publishes(helper: Helper, base: u128) {
    let (outcome, reads, meta, chunks, _dir) = create_committing_at(helper, TTL - 1, base).await;

    assert_eq!(
        outcome,
        CommitOutcome::Committed,
        "one millisecond inside the lease, the commit must land"
    );
    assert_eq!(
        reads, 3,
        "the clock is read at the lease, at the progress point and at the commit"
    );
    assert_eq!(
        read::read_path(&meta, &chunks, ROOT, KEY)
            .await
            .unwrap()
            .as_deref(),
        Some(&payload(1)[..]),
        "the committed object reads back byte-identical"
    );
    assert!(
        meta.scan(b"pending:").await.unwrap().is_empty(),
        "a winning commit releases its pending entry"
    );
}

/// `write_new_object` judges its lease at the commit's own instant (#490).
#[test]
fn a_lease_that_lapses_at_the_commit_instant_refuses_the_create() {
    block_on(assert_lapse_at_the_commit_fails_closed(Helper::Plain, 700));
}

/// `write_new_object_placed` judges its lease at the commit's own instant (#490).
#[test]
fn a_lease_that_lapses_at_the_commit_instant_refuses_the_placed_create() {
    block_on(assert_lapse_at_the_commit_fails_closed(Helper::Placed, 800));
}

/// `write_new_object` publishes when its commit reads one millisecond inside the lease.
#[test]
fn a_commit_just_inside_the_lease_publishes() {
    block_on(assert_commit_just_inside_the_lease_publishes(
        Helper::Plain,
        900,
    ));
}

/// `write_new_object_placed` publishes when its commit reads one millisecond inside the lease.
#[test]
fn a_placed_commit_just_inside_the_lease_publishes() {
    block_on(assert_commit_just_inside_the_lease_publishes(
        Helper::Placed,
        1000,
    ));
}
