//! Issue #1274: when a metadata call fails in the middle of a buffered PUT's data phase, the PUT
//! must not answer while a call it made to the chunk store is still open.
//!
//! `write::lease_and_write` keeps up to eight chunks in flight. It waited them out when a lease
//! renewal was *refused*, but a lease or a renewal that returned an *error* ended it at once and
//! dropped their writes. A dropped network write can still land on its D server after the client
//! was told that the PUT had failed.
//!
//! The chunk store here finishes a write only after several polls, waking itself each time, and
//! records every call: made, answered or dropped. The metadata store fails on cue. The schedule is
//! fixed: chunk 0 completes while every other chunk of the window is still being written, so the
//! fault always meets calls that are open.
//!
//! BINDING assertions, for chunks of 1, 3 and 31 fragments:
//!  * **the wait** — after a failed renewal read, a failed renewal commit or a failed lease, every
//!    call made has answered when the write returns;
//!  * **the stop** — nothing is leased and no fragment write begins after the fault, not even the
//!    rest of a chunk that was partly begun. `try_join_all` polls more than 30 futures in batches,
//!    so a chunk of 31 fragments is partly begun when the fault strikes;
//!  * **the answer** — it is the metadata error, also when a write waited for fails too, and that
//!    failure costs no other chunk its wait: only calls for the failing chunk's own fragments are
//!    dropped;
//!  * **unchanged** — a refused renewal still answers `Conflict` after writing out every chunk it
//!    had leased, and a fragment write that fails with no metadata fault is still returned at once,
//!    with no wait for another chunk.
//!
//! When a failed fragment write ends its own chunk depends on the chunk's size, as the function's
//! doc says. A chunk of up to 30 fragments ends at once. `try_join_all` takes the answers of a
//! larger one in fragment order, so a chunk of 31 first waits for the fragments numbered below the
//! failed one. The tests fail fragment 1 while fragment 0 is still being written, and expect the
//! call for fragment 0 dropped in the one case and answered in the other.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::EcScheme;
use wyrd_core::write::{self, WritePlan, BUFFERED_WRITE_WINDOW};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, FragmentId, Health, MetadataStore, PlacementChunkStore,
    Result, ScanPage, WriteBatch,
};

const TTL: u64 = 30_000;
/// Three windows of chunks, so a write that goes on past its fault has chunks left to lease.
const CHUNKS: usize = 3 * BUFFERED_WRITE_WINDOW;
/// Bytes per chunk.
const CHUNK: usize = 64;

const ONE: EcScheme = EcScheme::None;
const THREE: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
/// One fragment more than `try_join_all` polls in a single pass.
const WIDE: EcScheme = EcScheme::ReedSolomon { k: 20, m: 11 };

const METADATA_ERROR: &str = "injected metadata fault";
const FRAGMENT_ERROR: &str = "injected fragment fault";

/// The fragments of one chunk under `scheme`.
fn fragments(scheme: EcScheme) -> usize {
    match scheme {
        EcScheme::None => 1,
        EcScheme::ReedSolomon { k, m } => usize::from(k) + usize::from(m),
    }
}

/// Which metadata call misbehaves, and how.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cue {
    /// None does.
    Never,
    /// The lease of this chunk returns an error.
    Lease(usize),
    /// The first renewal's read of the leases returns an error.
    RenewalRead,
    /// The first renewal's commit returns an error.
    RenewalCommit,
    /// The first renewal's commit answers `Conflict`, as one that lost its race with GC does.
    Refusal,
}

/// What happened, in the order the assertions need it.
#[derive(Default)]
struct Log {
    /// Every fragment write begun, in order.
    begun: Vec<FragmentId>,
    /// The fragment writes that answered, with `Ok` or with an error.
    answered: BTreeSet<FragmentId>,
    /// The chunks leased, in order.
    leased: Vec<ChunkId>,
    /// Metadata calls made after the cue was given.
    metadata_after_cue: usize,
    /// How many fragment writes had begun, and which were open, when the cue was given.
    at_cue: Option<(usize, BTreeSet<FragmentId>)>,
    /// The fragment writes open when one was failed on purpose.
    at_failure: Option<BTreeSet<FragmentId>>,
}

impl Log {
    fn open(&self) -> BTreeSet<FragmentId> {
        self.begun
            .iter()
            .filter(|id| !self.answered.contains(id))
            .copied()
            .collect()
    }

    /// The metadata store misbehaves now.
    fn cue(&mut self) {
        self.at_cue = Some((self.begun.len(), self.open()));
    }
}

type Shared = Arc<Mutex<Log>>;

/// Assert when chunk 1, whose fragment 1 failed while its fragment 0 was still being written, ended:
/// at once, unless it has more than 30 fragments. Then it ended once fragment 0 had answered.
fn assert_when_the_failing_chunk_ended(scheme: EcScheme, log: &Log, case: &str) {
    let below = FragmentId { chunk: 1, index: 0 };
    let at_failure = log.at_failure.as_ref().expect("the write failed");
    assert!(
        at_failure.contains(&below),
        "{case}: fragment 0 was open when fragment 1 failed"
    );
    assert_eq!(
        log.open().contains(&below),
        scheme != WIDE,
        "{case}: whether the call for fragment 0 was dropped"
    );
}

/// Pending once, waking the task from inside the poll, as a resource that yields does.
async fn yield_once() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// When a fragment write is made to fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fails {
    /// As soon as it is polled again.
    AtOnce,
    /// Only once the metadata store has misbehaved, so the write is waited for when it fails.
    AfterCue,
}

/// A chunk store whose writes yield before they answer. Of chunk 0's writes the first two yield
/// three times and the rest answer at once; every other chunk's writes yield ten times. So chunk 0
/// completes first, with the rest of the window begun and still open. A store that is `instant`
/// answers every write on its first poll instead.
struct YieldingChunks {
    log: Shared,
    instant: bool,
    /// The write to fail, `(chunk, fragment index)`, and when.
    fails: Option<(ChunkId, u16, Fails)>,
}

#[async_trait]
impl ChunkStore for YieldingChunks {
    async fn put_fragment(
        &self,
        id: FragmentId,
        _fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.log.lock().unwrap().begun.push(id);
        if let Some((chunk, index, when)) = self.fails {
            if (chunk, index) == (id.chunk, id.index) {
                yield_once().await;
                while when == Fails::AfterCue && self.log.lock().unwrap().at_cue.is_none() {
                    yield_once().await;
                }
                let mut log = self.log.lock().unwrap();
                log.answered.insert(id);
                log.at_failure = Some(log.open());
                return Err(FRAGMENT_ERROR.into());
            }
        }
        let yields = match (self.instant, id.chunk, id.index) {
            (true, _, _) => 0,
            (false, 0, 0 | 1) => 3,
            (false, 0, _) => 0,
            (false, _, _) => 10,
        };
        for _ in 0..yields {
            yield_once().await;
        }
        self.log.lock().unwrap().answered.insert(id);
        Ok(())
    }

    async fn get_fragment(&self, _id: FragmentId) -> Result<Option<Bytes>> {
        Ok(None)
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        Ok(Vec::new())
    }

    async fn delete_fragment(&self, _id: FragmentId) -> Result<()> {
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

impl PlacementChunkStore for YieldingChunks {}

/// A redb store that misbehaves once, at its [`Cue`]. The data phase reads only to renew, and
/// commits only to lease (a blind put) or to renew (a put of every entry, each required as read).
struct CuedMeta {
    inner: RedbMetadataStore,
    log: Shared,
    cue: Cue,
}

impl CuedMeta {
    /// Record a metadata call; whether it is one made after the cue.
    fn called(&self) {
        let mut log = self.log.lock().unwrap();
        if log.at_cue.is_some() {
            log.metadata_after_cue += 1;
        }
    }

    fn fail<T>(&self) -> Result<T> {
        self.log.lock().unwrap().cue();
        Err(METADATA_ERROR.into())
    }
}

#[async_trait]
impl MetadataStore for CuedMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.called();
        if self.cue == Cue::RenewalRead {
            return self.fail();
        }
        self.inner.get_many(keys).await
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
        self.called();
        let is_renewal = !batch.preconditions.is_empty();
        if is_renewal {
            match self.cue {
                Cue::RenewalCommit => return self.fail(),
                Cue::Refusal => {
                    self.log.lock().unwrap().cue();
                    return Ok(CommitOutcome::Conflict);
                }
                _ => {}
            }
        } else {
            let chunk = self.log.lock().unwrap().leased.len();
            if self.cue == Cue::Lease(chunk) {
                return self.fail();
            }
            self.log.lock().unwrap().leased.push(chunk as ChunkId);
        }
        self.inner.commit(batch).await
    }
}

/// The plan written: chunk ids are their index, so chunk 0 is the one that completes first.
fn plan(scheme: EcScheme) -> WritePlan {
    let data: Vec<u8> = (0..CHUNK * CHUNKS).map(|i| i as u8).collect();
    let mut next: ChunkId = 0;
    write::plan_write(&data, CHUNK, scheme, || {
        next += 1;
        next - 1
    })
    .unwrap()
}

/// Run `lease_and_write` over the two stores. Its clock reads 0 until the first chunk's writes are
/// done and half a TTL from then on, so the first renewal comes due when chunk 0 completes.
fn run(
    scheme: EcScheme,
    cue: Cue,
    instant: bool,
    fails: Option<(ChunkId, u16, Fails)>,
) -> (Result<CommitOutcome>, Log) {
    let log = Shared::default();
    let chunks = YieldingChunks {
        log: Arc::clone(&log),
        instant,
        fails,
    };
    let meta = CuedMeta {
        inner: RedbMetadataStore::in_memory().unwrap(),
        log: Arc::clone(&log),
        cue,
    };
    let clock = || {
        let log = log.lock().unwrap();
        let done = log.answered.iter().filter(|id| id.chunk == 0).count();
        if done == fragments(scheme) {
            TTL / 2
        } else {
            0
        }
    };
    let answer = block_on(write::lease_and_write(
        &meta,
        &chunks,
        &plan(scheme),
        clock,
        TTL,
    ));
    drop((meta, chunks));
    let log = Arc::into_inner(log).unwrap().into_inner().unwrap();
    (answer, log)
}

/// The three metadata calls that can fail while other chunks are being written. The lease is the
/// first one past the window, taken when chunk 0 has completed.
const FAULTS: [Cue; 3] = [
    Cue::RenewalRead,
    Cue::RenewalCommit,
    Cue::Lease(BUFFERED_WRITE_WINDOW),
];

/// The write answered the metadata error and did nothing more once the call had failed: it made no
/// metadata call, leased no chunk past the window, and began no fragment write.
fn assert_stopped_at_the_fault(answer: Result<CommitOutcome>, log: &Log, case: &str) {
    let error = answer.expect_err(case).to_string();
    assert_eq!(error, METADATA_ERROR, "{case}: the answer");
    assert_eq!(
        log.metadata_after_cue, 0,
        "{case}: metadata calls after the fault"
    );
    assert_eq!(
        log.leased.len(),
        BUFFERED_WRITE_WINDOW,
        "{case}: chunks leased"
    );
    let (begun, _) = log.at_cue.as_ref().expect(case);
    assert_eq!(
        log.begun.len(),
        *begun,
        "{case}: {} fragment writes began after the fault",
        log.begun.len() - begun,
    );
}

/// (a), (b) and (d): a renewal whose read or commit fails, and a lease that fails, each while the
/// rest of the window is being written. Every fragment write begun has answered on return.
#[test]
fn a_failed_metadata_call_waits_for_every_write_begun() {
    for scheme in [ONE, THREE, WIDE] {
        for cue in FAULTS {
            let case = format!("{cue:?}, {} fragment(s)", fragments(scheme));
            let (answer, log) = run(scheme, cue, false, None);

            assert_stopped_at_the_fault(answer, &log, &case);
            let (begun, open) = log.at_cue.as_ref().unwrap();
            let others: BTreeSet<ChunkId> = open.iter().map(|id| id.chunk).collect();
            assert_eq!(
                others.len(),
                BUFFERED_WRITE_WINDOW - 1,
                "{case}: the fault met every other chunk of the window with writes open"
            );
            assert_eq!(
                (log.begun.len(), log.answered.len()),
                (*begun, *begun),
                "{case}: fragment writes (begun, answered) when the write returned"
            );
            assert_eq!(
                log.begun.len() < BUFFERED_WRITE_WINDOW * fragments(scheme),
                scheme == WIDE,
                "{case}: only a chunk of more than 30 fragments was partly begun at the fault"
            );
        }
    }
}

/// (d): what has not begun when the metadata call fails never begins. With a store that answers on
/// the first poll, chunk 0 completes before any other chunk of the window has been polled; and a
/// lease that fails while the first window is filled finds nothing begun at all.
#[test]
fn a_failed_metadata_call_begins_no_leased_chunk() {
    for scheme in [ONE, THREE, WIDE] {
        for cue in FAULTS {
            let case = format!("{cue:?}, {} fragment(s)", fragments(scheme));
            let (answer, log) = run(scheme, cue, true, None);
            assert_stopped_at_the_fault(answer, &log, &case);
            assert!(
                log.begun.iter().all(|id| id.chunk == 0),
                "{case}: only chunk 0 was written, not {:?}",
                log.begun
            );
            assert_eq!(log.answered.len(), fragments(scheme), "{case}");
        }

        let (answer, log) = run(scheme, Cue::Lease(3), false, None);
        assert_eq!(answer.unwrap_err().to_string(), METADATA_ERROR);
        assert_eq!(log.leased.len(), 3);
        assert_eq!(log.begun, [], "no chunk leased before the fault is begun");
    }
}

/// (c): a fragment write that is waited for fails too. The answer is still the metadata error, and
/// every write of every other chunk has answered: only the failing chunk's own are dropped.
#[test]
fn a_write_failing_in_the_wait_costs_no_other_chunk_its_wait() {
    for scheme in [THREE, WIDE] {
        for cue in FAULTS {
            let case = format!("{cue:?}, {} fragments", fragments(scheme));
            let (answer, log) = run(scheme, cue, false, Some((1, 1, Fails::AfterCue)));

            assert_stopped_at_the_fault(answer, &log, &case);
            let elsewhere = log.at_failure.as_ref().expect("the write failed");
            assert!(
                elsewhere.iter().any(|id| id.chunk != 1),
                "{case}: writes of other chunks were open when it failed"
            );
            let dropped = log.open();
            assert!(
                dropped.iter().all(|id| id.chunk == 1),
                "{case}: a write outside the failing chunk was dropped: {dropped:?}"
            );
            assert_when_the_failing_chunk_ended(scheme, &log, &case);
        }
    }
}

/// (e): a refused renewal still answers `Conflict`, and only once every chunk it had leased is
/// written, those it had not begun included. It leases nothing more.
#[test]
fn a_refused_renewal_still_writes_out_its_window() {
    for scheme in [ONE, THREE, WIDE] {
        for instant in [false, true] {
            let case = format!("instant: {instant}, {} fragment(s)", fragments(scheme));
            let (answer, log) = run(scheme, Cue::Refusal, instant, None);
            assert_eq!(answer.expect(&case), CommitOutcome::Conflict, "{case}");
            assert_eq!(log.metadata_after_cue, 0, "{case}");
            assert_eq!(log.leased.len(), BUFFERED_WRITE_WINDOW, "{case}");
            let window = BUFFERED_WRITE_WINDOW * fragments(scheme);
            assert_eq!(
                (log.begun.len(), log.answered.len()),
                (window, window),
                "{case}: fragment writes (begun, answered)"
            );
        }
    }
}

/// (e): a fragment write that fails with no metadata fault is returned as soon as its chunk has
/// ended, with the other chunks' writes still open: both while the write is running and in the wait
/// after a refused renewal.
#[test]
fn a_failed_fragment_write_is_still_returned_at_once() {
    for (scheme, index) in [(ONE, 0), (THREE, 1), (WIDE, 1)] {
        for (cue, when) in [(Cue::Never, Fails::AtOnce), (Cue::Refusal, Fails::AfterCue)] {
            let case = format!("{cue:?}, {} fragment(s)", fragments(scheme));
            let (answer, log) = run(scheme, cue, false, Some((1, index, when)));
            let error = answer.expect_err(&case).to_string();
            assert_eq!(error, FRAGMENT_ERROR, "{case}: the answer");
            assert!(
                log.open().iter().any(|id| id.chunk != 1),
                "{case}: it did not wait for the other chunks"
            );
            if scheme != ONE {
                assert_when_the_failing_chunk_ended(scheme, &log, &case);
            }
        }
    }
}

/// The control: with no fault the same write runs to its end.
#[test]
fn without_a_fault_every_chunk_is_leased_and_written() {
    for scheme in [ONE, THREE, WIDE] {
        let (answer, log) = run(scheme, Cue::Never, false, None);
        assert_eq!(answer.unwrap(), CommitOutcome::Committed);
        assert_eq!(log.leased.len(), CHUNKS);
        assert_eq!(log.answered.len(), CHUNKS * fragments(scheme));
        assert_eq!(log.begun.len(), log.answered.len());
    }
}
