//! What each `wyrd-custodian` reader does with a value a store refuses to return because it is past
//! the value ceiling (#1281): a [`ValueCeilingExceeded`], raised by `get`, `scan` and `scan_page`,
//! that names the oversized rows and carries the read's others.
//!
//! The rule under test: an oversized row takes the branch an **undecodable** value under the same
//! key takes, and every other row is handled as if the oversized one had not been there. So a
//! [`Case`] seeds one store, names one damaged key, and runs the public entry points —
//! [`reconcile_step`], [`backfill::reconcile`], [`reconcile_after_restore`], the
//! [`desired_state`](wyrd_custodian::desired_state) queries — with that key holding, in turn
//! ([`Stands`]):
//!
//! * a short value that does not decode: the outcome the case is held to;
//! * 100,001 bytes that do not decode, on in-memory redb, which refuses them itself (#1282);
//! * the same bytes on the same redb behind a wrapper that refuses them with the typed error,
//!   whatever redb itself answers.
//!
//! **Equal** means the whole [`Outcome`] but its message texts: what each entry point answered,
//! every counter, every event it emitted, every row the store holds afterwards and every fragment on
//! the fleet. Each case then states the parts of it that matter by name, so two
//! runs that are equally wrong do not pass.
//!
//! [`on_both_stores`] makes two tests of each case, one a store, each held to the short value.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt::Debug;
use std::slice::from_ref;
use std::sync::{Arc, Mutex, Once};

use async_trait::async_trait;
use bytes::Bytes;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::erasure;
use wyrd_core::metadata::{
    self as md, desired_dserver_key, encode_orphan_mark, inode_key, orphan_key, pending_key,
    seg_key, seggrp_key, vacated_key, ChunkMap, ChunkRef, EcScheme, InodeId, InodeRecord,
    InodeState, OrphanMark, SegmentGroup, SegmentNonce, SegmentRecord, SegmentRef, SegmentedMap,
};
use wyrd_core::multipart::{
    decode_admission_record, decode_owned_entry, decode_part_record, decode_retire_obligation,
    decode_session_record, decode_slot_record, mpu_key, part_key, psum_key, retire_key, sidx_key,
    Budget, Digest, OwnedEntry, PartNumber, PartSummary, RetireMode, RetireToken, StagedPlacement,
    UploadId, MPUCTL_KEY, MPUFENCE_KEY, WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_core::repair::repair_key;
use wyrd_core::write::encode_ec_fragment;
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::orphan_identity::{Marker, LAP_KEY, MARKER_KEY};
use wyrd_custodian::reaper::{REAPER_CURSOR_KEY, SESSIONS_PER_PASS};
use wyrd_custodian::restore::{SegmentFault, SessionUnsettled};
use wyrd_custodian::retirement::{drain_publication, LEDGER_CURSOR_KEY, RECORDS_CURSOR_KEY};
use wyrd_custodian::{
    backfill, draining_servers, reconcile_after_restore, reconcile_step, reconciliation_status,
    BackfillContext, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReaperContext,
    ReaperPolicy, RebalanceContext, ReconcileError, Reconciled, ReconstructionContext,
    RestoreReport, ScrubContext, Tombstone,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, DServerId, FragmentId, Health,
    MetadataStore, OversizedValue, Result as StoreResult, ScanPage, ValueCeilingExceeded,
    WriteBatch,
};

/// The ceiling, spelled out so that a change to the shipped constant fails here.
const CEILING: usize = 100_000;
const _: () = assert!(CEILING == wyrd_traits::MAX_VALUE_BYTES);

/// Where every case's clock starts: past the reaper's longest window.
const T0: u64 = 10_000_000_000;
/// An upload created then, and idle since, is abandoned; it is not yet past its residency ceiling.
const IDLE: u64 = T0 - 8 * 24 * 60 * 60 * 1_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// The late-write deadline (`gc::LATE_WRITE_DEADLINE_MILLIS`), stated here: how long GC keeps its
/// own observed mark at an empty position before it sweeps it (#1100).
const LATE_WRITE: u64 = 41_000;
/// Two data fragments and one parity: three positions a chunk.
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
const CHUNK_LEN: u64 = 64;
/// The D servers of every fleet here, each in its own failure domain.
const SERVERS: [DServerId; 5] = [1, 2, 3, 4, 5];

type Row = (Vec<u8>, Bytes);
type Position = (DServerId, FragmentId);

// ─────────────────────────────── what stands under the key ───────────────────────────────

/// What a run's damaged key holds, and what the store makes of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stands {
    /// A short value that does not decode: what every other run is held to.
    Short,
    /// One byte past the ceiling, on plain redb, whatever it answers.
    Returned,
    /// One byte past the ceiling, on a store that refuses it for certain.
    Refused,
}

impl Stands {
    /// No record of any namespace, and no position or decimal either.
    fn value(self) -> Bytes {
        Bytes::from(match self {
            Self::Short => vec![b'x'; 12],
            Self::Returned | Self::Refused => vec![b'x'; CEILING + 1],
        })
    }

    /// How many reads of this value its store refuses out of one: found out by reading it, so
    /// nothing here depends on which redb does.
    async fn refusals(self) -> usize {
        let store = Store {
            redb: RedbMetadataStore::in_memory().unwrap(),
            refuses: self == Self::Refused,
            page: usize::MAX,
            raced: Mutex::new(VecDeque::new()),
            unknown: false,
            clock: ManualClock::new(T0),
        };
        let probe = WriteBatch::new().put(b"probe".to_vec(), self.value());
        assert_eq!(store.commit(probe).await.unwrap(), CommitOutcome::Committed);
        usize::from(store.get(b"probe").await.is_err())
    }
}

/// Each case, a function of what stands under its key, as two tests.
macro_rules! on_both_stores {
    ($($case:ident),* $(,)?) => {$(
        mod $case {
            #[tokio::test]
            async fn on_a_store_that_refuses_it() {
                super::$case(super::Stands::Refused).await;
            }

            #[tokio::test]
            async fn on_a_store_that_returns_it() {
                super::$case(super::Stands::Returned).await;
            }
        }
    )*};
}

// ─────────────────────────────── the store ───────────────────────────────

/// In-memory redb and, when it `refuses`, behind it: a read that meets a value past the ceiling is
/// refused with the typed error, carrying the rows it would have returned beside it. Otherwise
/// every answer is redb's own.
struct Store {
    redb: RedbMetadataStore,
    refuses: bool,
    /// The most rows one `scan_page` returns, however many it was asked for.
    page: usize,
    /// Other writers' batches, each landed once the one before it has.
    raced: Mutex<VecDeque<Racer>>,
    /// Whether the commit the last batch lands before does not, and answers that its outcome is
    /// unknown.
    unknown: bool,
    /// The clock every pass reads.
    clock: ManualClock,
}

/// Another writer's batch, landed just before the first commit that writes `key` — or before the
/// first `get` of it, whichever comes first, when it lands `under_a_read` too. The clock then moves
/// on by `millis`.
#[derive(Clone)]
struct Racer {
    key: Vec<u8>,
    batch: WriteBatch,
    under_a_read: bool,
    millis: u64,
}

/// `rows` and their cursor, or the refusal of the read that met them.
fn refuse_oversized(rows: Vec<Row>, next: Option<Vec<u8>>) -> StoreResult<ScanPage> {
    let (oversized, admissible): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|(_, value)| value.len() > CEILING);
    if oversized.is_empty() {
        return Ok((admissible, next));
    }
    let oversized = oversized
        .into_iter()
        .map(|(key, value)| OversizedValue {
            key,
            bytes: value.len(),
        })
        .collect();
    Err(Box::new(ValueCeilingExceeded {
        ceiling: CEILING,
        oversized,
        admissible,
        next,
    }))
}

impl Store {
    /// Land the next writer's batch if this read or write, which `reaches` it, is the one it comes
    /// just before; whether it was the last.
    async fn land_first(&self, reaches: impl Fn(&Racer) -> bool) -> StoreResult<bool> {
        let (first, last) = {
            let mut raced = self.raced.lock().unwrap();
            if !raced.front().is_some_and(reaches) {
                return Ok(false);
            }
            (raced.pop_front().expect("one is there"), raced.is_empty())
        };
        let landed = self.redb.commit(first.batch).await?;
        assert_eq!(landed, CommitOutcome::Committed);
        self.clock.advance(first.millis);
        Ok(last)
    }
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.land_first(|raced| raced.under_a_read && raced.key == key)
            .await?;
        let found = self.redb.get(key).await?;
        if !self.refuses {
            return Ok(found);
        }
        let rows = found.map(|value| (key.to_vec(), value));
        let (rows, _) = refuse_oversized(rows.into_iter().collect(), None)?;
        Ok(rows.into_iter().next().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<Row>> {
        let rows = self.redb.scan(prefix).await?;
        if !self.refuses {
            return Ok(rows);
        }
        refuse_oversized(rows, None).map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        let limit = limit.min(self.page);
        let (rows, next) = self.redb.scan_page(prefix, after, limit).await?;
        if !self.refuses {
            return Ok((rows, next));
        }
        refuse_oversized(rows, next)
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        if self.land_first(|raced| touches(&batch, &raced.key)).await? && self.unknown {
            return Err(Box::new(CommitUnknownResult {
                backend: "test",
                code: None,
                detail: "the batch is out of flight".to_owned(),
                may_still_commit: false,
            }));
        }
        self.redb.commit(batch).await
    }
}

/// Whether `batch` writes `key`.
fn touches(batch: &WriteBatch, key: &[u8]) -> bool {
    batch.puts.iter().any(|(put, _)| put == key) || batch.deletes.iter().any(|gone| gone == key)
}

// ─────────────────────────────── the fleet ───────────────────────────────

type Disks = BTreeMap<DServerId, HashMap<FragmentId, Bytes>>;

/// The D servers, in process.
#[derive(Clone)]
struct Fleet(Arc<Mutex<Disks>>);

struct Server {
    id: DServerId,
    fleet: Fleet,
}

impl Server {
    fn held<T>(&self, read: impl FnOnce(&mut HashMap<FragmentId, Bytes>) -> T) -> T {
        read(self.fleet.0.lock().unwrap().entry(self.id).or_default())
    }
}

#[async_trait]
impl ChunkStore for Server {
    async fn put_fragment(&self, id: FragmentId, bytes: Bytes, _: Option<u64>) -> StoreResult<()> {
        self.held(|held| held.insert(id, bytes));
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        Ok(self.held(|held| held.get(&id).cloned()))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let mut held: Vec<_> = self.held(|held| held.keys().copied().collect());
        held.sort_by_key(|frag| (frag.chunk, frag.index));
        Ok(held)
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        self.held(|held| held.remove(&id));
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the audit seam ───────────────────────────────

/// One event: its fields by name, `target` among them.
type Event = BTreeMap<String, String>;

/// Every event a pass emitted, in order.
#[derive(Clone, Default)]
struct Audit(Arc<Mutex<Vec<Event>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Audit {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let target = event.metadata().target();
        let mut fields = Fields(BTreeMap::from([("target".to_owned(), target.to_owned())]));
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

struct Fields(Event);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Audit {
    fn dispatch(&self) -> Dispatch {
        // An enabled default for the whole process, so no callsite is first met with none and
        // disabled for every later test.
        static ENABLED: Once = Once::new();
        ENABLED.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        Dispatch::new(tracing_subscriber::registry().with(self.clone()))
    }
}

/// `event` without what may differ between two values that both do not decode: the message, the
/// decoder's words or the store's, and the value or its length.
fn without_texts(mut event: Event) -> Event {
    const TEXTS: [&str; 7] = [
        "message", "fault", "detail", "error", "cursor", "stored", "len",
    ];
    // The post-restore pass spells a session's whole cause, a decoder's words included.
    let spelled = event["target"] == "wyrd.custodian.restore.audit";
    event.retain(|field, _| {
        let cause = spelled && field == "cause";
        !cause && !TEXTS.contains(&field.as_str())
    });
    event
}

/// A record's name as the audit seam spells it.
fn name(key: &[u8]) -> String {
    String::from_utf8(key.to_vec()).expect("every key a case names is ASCII")
}

// ─────────────────────────────── a case ───────────────────────────────

/// One call of a public entry point, or an instant that passes between two.
#[derive(Clone, Debug)]
enum Call {
    /// A GC pass over the whole fleet, expired leases deferred as the deployed loop defers them.
    Gc,
    /// A GC pass that may reclaim what an expired lease left.
    GcReclaimingLeases,
    Scrub,
    /// A reconstruction step — the retirement leg and the orphan-identity cleanup with it — over
    /// the fleet without `down`.
    Repair {
        down: Vec<DServerId>,
    },
    /// That step over the whole fleet, with the reaper in it.
    Reap,
    Rebalance,
    Backfill,
    Restore,
    Status(DServerId),
    Draining,
    /// The gateway's drain of what upload `n`'s Complete left owed, and of what the version it
    /// superseded owes.
    DrainPublication(u64, Option<(InodeId, u64)>),
    /// The clock moves on.
    Wait(u64),
}

const REPAIR: Call = Call::Repair { down: Vec::new() };

/// One store and one fleet, the key that is damaged, and what is called over them.
#[derive(Clone)]
struct Case {
    key: Vec<u8>,
    /// A second key holding the same damaged value.
    also: Option<Vec<u8>>,
    rows: Vec<Row>,
    fragments: Vec<(DServerId, FragmentId, Bytes)>,
    /// Whether the damaged value arrives only just before the first `get` of `key` or commit
    /// writing it, over whatever `rows` hold there: after the listing a pass planned from.
    raced: bool,
    /// What other writers do under a pass that has read the damaged value, in order: each its batch,
    /// landed just before the first commit that writes a key.
    overtaken: Vec<Racer>,
    /// Whether the commit the last of those writers, or the damaged value, lands before answers that
    /// its outcome is unknown.
    unknown: bool,
    /// The most rows the store returns in one page.
    page: usize,
    calls: Vec<Call>,
}

/// What one run left behind.
#[derive(Debug)]
struct Outcome {
    /// What each call answered; an error is only that it was one.
    answers: Vec<String>,
    /// Every counter, summed over the run.
    counters: BTreeMap<String, u64>,
    /// Every event without its texts ([`without_texts`]), sorted: a pass that walks a hash map
    /// emits in no fixed order.
    events: Vec<Event>,
    /// Every row the store holds afterwards, the damaged value as [`DAMAGED`].
    rows: BTreeMap<String, String>,
    fragments: BTreeSet<(DServerId, ChunkId, u16)>,
    /// How many vacated marks a move named as left there unread, and how many as left without the
    /// mark they needed: the events a refused value has that an undecodable one, whose bytes the
    /// move pins instead, has not. Not in `events`.
    vacated_marks_left: usize,
    vacated_marks_unsettled: usize,
}

const DAMAGED: &str = "<the damaged value>";

impl Case {
    /// A case over `key` with nothing seeded but a certified orphan-identity marker, so GC
    /// reclaims marked fragments and a step's cleanup leg reads two keys and stops.
    fn damaging(key: Vec<u8>) -> Self {
        let marker = Marker::new(None, 0).expect("generation none is a marker's");
        Self {
            key,
            also: None,
            rows: vec![(MARKER_KEY.to_vec(), Bytes::from(marker.encode()))],
            fragments: Vec::new(),
            raced: false,
            overtaken: Vec::new(),
            unknown: false,
            page: usize::MAX,
            calls: Vec::new(),
        }
    }

    fn row(mut self, (key, value): (Vec<u8>, Bytes)) -> Self {
        self.rows.push((key, value));
        self
    }

    fn rows(self, rows: impl IntoIterator<Item = Row>) -> Self {
        rows.into_iter().fold(self, Self::row)
    }

    /// Without the marker, so a step's cleanup leg walks a lap.
    fn uncertified(mut self) -> Self {
        self.rows.retain(|(key, _)| key != MARKER_KEY);
        self
    }

    /// `chunk`'s fragments where its placement names them.
    fn on_disk(mut self, chunk: &ChunkRef) -> Self {
        for (index, dserver) in chunk.fragments() {
            let frag = frag(chunk.id, index);
            self.fragments
                .push((dserver, frag, fragment(chunk.id, index)));
        }
        self
    }

    /// One fragment on one server, whatever places it there.
    fn stray(mut self, (dserver, frag): Position) -> Self {
        self.fragments
            .push((dserver, frag, fragment(frag.chunk, frag.index)));
        self
    }

    /// A healthy committed object of one chunk, its fragments in place.
    fn object(self, inode: InodeId, chunk: &ChunkRef) -> Self {
        self.row(committed(inode, from_ref(chunk))).on_disk(chunk)
    }

    /// A fragment nothing references, under a mark whose grace has run.
    fn garbage(self, at: Position) -> Self {
        self.row(marked(at)).stray(at)
    }

    /// The damaged value lands under a pass rather than before the calls.
    fn landing_under_a_pass(mut self) -> Self {
        self.raced = true;
        self
    }

    /// Another writer's `batch` lands just before the first commit that writes `key`, after every
    /// writer named before it.
    fn overtaken_at(mut self, key: &[u8], batch: WriteBatch) -> Self {
        self.overtaken.push(Racer {
            key: key.to_vec(),
            batch,
            under_a_read: false,
            millis: 0,
        });
        self
    }

    /// The same, or before the first `get` of `key` if that comes first, and the clock moves on by
    /// `millis` once it has landed.
    fn overtaken_at_a_read(mut self, key: &[u8], batch: WriteBatch, millis: u64) -> Self {
        self.overtaken.push(Racer {
            key: key.to_vec(),
            batch,
            under_a_read: true,
            millis,
        });
        self
    }

    fn calling(mut self, calls: impl IntoIterator<Item = Call>) -> Self {
        self.calls.extend(calls);
        self
    }

    /// One run.
    async fn run(&self, stands: Stands) -> Outcome {
        let damage = (self.key.clone(), stands.value());
        let redb = RedbMetadataStore::in_memory().unwrap();
        for rows in self.rows.chunks(400) {
            let mut batch = WriteBatch::new();
            batch.puts.extend(rows.iter().cloned());
            assert_eq!(redb.commit(batch).await.unwrap(), CommitOutcome::Committed);
        }
        let mut damaging = WriteBatch::new();
        damaging.puts.push(damage.clone());
        let also = self.also.iter().map(|key| (key.clone(), stands.value()));
        damaging.puts.extend(also);
        let mut raced = VecDeque::from(self.overtaken.clone());
        if self.raced {
            raced.push_front(Racer {
                key: self.key.clone(),
                batch: damaging,
                under_a_read: true,
                millis: 0,
            });
        } else {
            let landed = redb.commit(damaging).await.unwrap();
            assert_eq!(landed, CommitOutcome::Committed);
        }
        let mut disks: Disks = SERVERS.map(|id| (id, HashMap::new())).into();
        for (dserver, frag, bytes) in &self.fragments {
            let disk = disks.get_mut(dserver).expect("a server of the fleet");
            disk.insert(*frag, bytes.clone());
        }
        let clock = ManualClock::new(T0);
        let run = Run {
            store: Store {
                redb,
                refuses: stands == Stands::Refused,
                page: self.page,
                raced: Mutex::new(raced),
                unknown: self.unknown,
                clock: clock.clone(),
            },
            fleet: Fleet(Arc::new(Mutex::new(disks))),
            clock,
        };
        let audit = Audit::default();
        let mut answers = Vec::new();
        for call in &self.calls {
            answers.push(run.call(call).with_subscriber(audit.dispatch()).await);
        }
        assert!(
            run.store.raced.lock().unwrap().is_empty(),
            "nothing reached the key another writer was to land under"
        );
        run.outcome(answers, &audit, &damage.1).await
    }

    /// The outcome with `stands` under the key, equal to the one a short undecodable value has.
    async fn same_as_undecodable(&self, stands: Stands) -> Outcome {
        let expected = self.run(Stands::Short).await;
        let outcome = self.run(stands).await;
        let key = name(&self.key);
        assert_eq!(outcome.answers, expected.answers, "{stands:?} {key}");
        assert_eq!(outcome.counters, expected.counters, "{stands:?} {key}");
        assert_eq!(outcome.rows, expected.rows, "{stands:?} {key}");
        assert_eq!(outcome.fragments, expected.fragments, "{stands:?} {key}");
        assert_eq!(outcome.events, expected.events, "{stands:?} {key}");
        outcome
    }
}

/// One run's store, fleet and clock.
struct Run {
    store: Store,
    fleet: Fleet,
    clock: ManualClock,
}

/// A leadership term over the in-memory coordination seam.
async fn elect() -> (FencedZone, Custodian) {
    let coord = MemCoordination::new();
    let custodian = Custodian::elect(&coord, "zone-oversized-values")
        .await
        .expect("leader election");
    let mut zone = FencedZone::new();
    zone.install(custodian.leadership());
    (zone, custodian)
}

/// What a call answered, an error only as one: its text is the store's in one run and the
/// decoder's in another.
fn answered<T: Debug, E>(answer: Result<T, E>) -> String {
    answer.map_or_else(|_| "failed".to_owned(), |answer| format!("{answer:?}"))
}

/// `report` without the words of a decoder or a store in it.
fn reported(mut report: RestoreReport) -> RestoreReport {
    for unsettled in &mut report.sessions_unsettled {
        if let SessionUnsettled::ValueUndecodable { fault } = &mut unsettled.cause {
            fault.clear();
        }
    }
    for unaccounted in &mut report.segments_unaccounted {
        if let SegmentFault::Undecodable { fault } = &mut unaccounted.fault {
            fault.clear();
        }
    }
    report
}

impl Run {
    async fn call(&self, call: &Call) -> String {
        let now = self.clock.now_millis();
        let servers = SERVERS.map(|id| Server {
            id,
            fleet: self.fleet.clone(),
        });
        let whole: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|server| (server.id, server as &dyn ChunkStore))
            .collect();
        let gc = |expired_pending| GcContext {
            meta: &self.store,
            fleet: &whole,
            grace_window_millis: GRACE,
            expired_pending,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        match call {
            Call::Gc | Call::GcReclaimingLeases => {
                let (zone, custodian) = elect().await;
                let ctx = gc(match call {
                    Call::Gc => ExpiredPendingPolicy::Defer,
                    _ => ExpiredPendingPolicy::Reclaim,
                });
                answered(
                    reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
                        .await,
                )
            }
            Call::Scrub => {
                let (zone, custodian) = elect().await;
                let ctx = ScrubContext {
                    meta: &self.store,
                    fleet: &whole,
                };
                answered(
                    reconcile_step(&zone, &custodian, None, Some(&ctx), None, None, None, now)
                        .await,
                )
            }
            Call::Repair { down } => {
                let fleet: Vec<_> = whole
                    .iter()
                    .copied()
                    .filter(|(id, _)| !down.contains(id))
                    .collect();
                answered(self.step(&fleet, None).await)
            }
            Call::Reap => {
                let policy = ReaperPolicy::default();
                let reaper = ReaperContext {
                    meta: &self.store,
                    clock: &self.clock,
                    clock_source: WALL_CLOCK_SOURCE,
                    policy: &policy,
                };
                answered(self.step(&whole, Some(&reaper)).await)
            }
            Call::Rebalance => {
                let (zone, custodian) = elect().await;
                let ctx = RebalanceContext {
                    meta: &self.store,
                    fleet: &whole,
                    topology: &topology(&whole),
                    clock: &self.clock,
                    write_window_millis: W_WRITE_MILLIS,
                };
                answered(
                    reconcile_step(&zone, &custodian, None, None, None, Some(&ctx), None, now)
                        .await,
                )
            }
            Call::Backfill => {
                answered(backfill::reconcile(&BackfillContext { meta: &self.store }).await)
            }
            Call::Restore => {
                let ctx = gc(ExpiredPendingPolicy::Defer);
                answered(reconcile_after_restore(&ctx, now).await.map(reported))
            }
            Call::Status(dserver) => answered(reconciliation_status(&self.store, *dserver).await),
            Call::Draining => answered(draining_servers(&self.store).await),
            Call::DrainPublication(n, superseded) => answered(
                drain_publication(&self.store, &self.clock, &upload(*n), *superseded).await,
            ),
            Call::Wait(millis) => {
                self.clock.advance(*millis);
                String::new()
            }
        }
    }

    /// One reconstruction step over `fleet`, as the deployed loop builds it.
    async fn step(
        &self,
        fleet: &[(DServerId, &dyn ChunkStore)],
        reaper: Option<&ReaperContext<'_>>,
    ) -> Result<Reconciled, ReconcileError> {
        let (zone, custodian) = elect().await;
        let ctx = ReconstructionContext {
            meta: &self.store,
            fleet,
            topology: &topology(fleet),
            unreachable: &[],
            clock: &self.clock,
            staged_write_window_millis: W_WRITE_MILLIS,
            operator_fleet_size: SERVERS.len(),
            tombstone: Tombstone::Retain,
        };
        let now = self.clock.now_millis();
        reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, reaper, now).await
    }

    /// Every row redb holds, and the cursor of the page they came in. It returns no value past the
    /// ceiling, but it compares one: a commit that requires `damage`, and writes nothing, lands only
    /// over exactly those bytes.
    async fn rows(&self, damage: &Bytes) -> ScanPage {
        let redb = &self.store.redb;
        let fault = match redb.scan_page(b"", None, 60_000).await {
            Ok(page) => return page,
            Err(fault) => fault,
        };
        let refusal = fault.downcast::<ValueCeilingExceeded>().unwrap();
        let mut rows = refusal.admissible;
        for OversizedValue { key, bytes } in refusal.oversized {
            let required = WriteBatch::new().require(key.clone(), damage.clone());
            let compared = redb.commit(required).await.unwrap();
            let name = name(&key);
            assert_eq!(
                compared,
                CommitOutcome::Committed,
                "{name}: {bytes} other bytes"
            );
            rows.push((key, damage.clone()));
        }
        (rows, refusal.next)
    }

    async fn outcome(self, answers: Vec<String>, audit: &Audit, damage: &Bytes) -> Outcome {
        let events: Vec<Event> = audit.0.lock().unwrap().drain(..).collect();
        let mut counters: BTreeMap<String, u64> = BTreeMap::new();
        for (field, value) in events.iter().flatten() {
            if let Some(counter) = field.strip_prefix("monotonic_counter.") {
                *counters.entry(counter.to_owned()).or_default() +=
                    value.parse::<u64>().expect("a counter counts");
            }
        }
        let (rows, more) = self.rows(damage).await;
        assert!(more.is_none(), "a case's rows fit one page");
        let shown = |value: &Bytes| {
            if value == damage {
                DAMAGED.to_owned()
            } else {
                without_draws(value)
            }
        };
        let rows = rows
            .iter()
            .map(|(key, value)| (key.escape_ascii().to_string(), shown(value)))
            .collect();
        let disks = self.fleet.0.lock().unwrap();
        let fragments = disks
            .iter()
            .flat_map(|(&dserver, held)| held.keys().map(move |f| (dserver, f.chunk, f.index)))
            .collect();
        let mut events: Vec<Event> = events.into_iter().map(without_texts).collect();
        events.sort();
        let mut left = |action: &str| {
            let before = events.len();
            events.retain(|event| event.get("action").map(String::as_str) != Some(action));
            before - events.len()
        };
        let vacated_marks_left = left("unreadable-vacated-mark");
        let vacated_marks_unsettled = left("unsettled-vacated-mark");
        Outcome {
            answers,
            counters,
            events,
            rows,
            fragments,
            vacated_marks_left,
            vacated_marks_unsettled,
        }
    }
}

/// A stored value as text, without what the pass that wrote it drew at random: a lap's incarnation
/// and a move's event nonce, each 16 hexadecimal digits, which no other field here is.
fn without_draws(value: &[u8]) -> String {
    let text = value.escape_ascii().to_string();
    let hex = |c: char| matches!(c, '0'..='9' | 'a'..='f');
    let mut kept = String::new();
    let mut rest = text.as_str();
    while let Some(start) = rest.find(hex) {
        let (before, from) = rest.split_at(start);
        let (run, after) = from.split_at(from.find(|c| !hex(c)).unwrap_or(from.len()));
        kept.push_str(before);
        kept.push_str(if run.len() == 16 { "<drawn>" } else { run });
        rest = after;
    }
    kept + rest
}

impl Outcome {
    /// What call `n` answered, from 0.
    #[track_caller]
    fn answered(&self, n: usize, expected: Reconciled) {
        assert_eq!(self.answers[n], format!("{expected:?}"), "call {n}");
    }

    /// `action` names the row at `key` in `field`, and nothing else.
    #[track_caller]
    fn names_only(&self, action: &str, field: &str, key: &[u8]) {
        let events = self.events_of(action);
        let all: BTreeSet<_> = events
            .iter()
            .map(|event| event.get(field).cloned())
            .collect();
        assert_eq!(all, BTreeSet::from([Some(name(key))]), "{action}");
    }

    fn events_of(&self, action: &str) -> Vec<&Event> {
        let of = |event: &&Event| event.get("action").map(String::as_str) == Some(action);
        self.events.iter().filter(of).collect()
    }

    /// Call `n` was not ended by an error.
    #[track_caller]
    fn answers_ok(&self, n: usize) {
        assert_ne!(self.answers[n], "failed", "call {n}");
    }

    fn counter(&self, counter: &str) -> u64 {
        self.counters.get(counter).copied().unwrap_or_default()
    }

    fn holds(&self, (dserver, frag): Position) -> bool {
        self.fragments.contains(&(dserver, frag.chunk, frag.index))
    }

    /// The value at `key` afterwards, as [`Outcome::rows`] shows it.
    fn value(&self, key: &[u8]) -> Option<&str> {
        let key = key.escape_ascii().to_string();
        self.rows.get(&key).map(String::as_str)
    }

    /// The damaged row was left as it is.
    #[track_caller]
    fn left(&self, key: &[u8]) {
        assert_eq!(self.value(key), Some(DAMAGED), "{}", name(key));
    }
}

// ─────────────────────────────── records ───────────────────────────────

const fn frag(chunk: ChunkId, index: u16) -> FragmentId {
    FragmentId { chunk, index }
}

/// An RS(2,1) chunk on `placement`.
fn chunk(id: ChunkId, placement: [DServerId; 3]) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: CHUNK_LEN,
        placement: placement.to_vec(),
    }
}

/// Fragment `index` of the RS(2,1) chunk `id`, as the write path encodes it: every chunk here holds
/// the bytes `0..64`.
fn fragment(id: ChunkId, index: u16) -> Bytes {
    let data: Vec<u8> = (0..CHUNK_LEN as u8).collect();
    let shards = erasure::encode(2, 1, &data).unwrap();
    encode_ec_fragment(id, index, 2, 1, &shards[usize::from(index)])
}

/// Every position `chunk` names.
fn positions(chunk: &ChunkRef) -> Vec<Position> {
    chunk
        .fragments()
        .map(|(index, dserver)| (dserver, frag(chunk.id, index)))
        .collect()
}

/// The row of a committed object of `chunks`.
fn committed(inode: InodeId, chunks: &[ChunkRef]) -> Row {
    let record = InodeRecord {
        size: chunks.iter().map(|chunk| chunk.len).sum(),
        chunk_map: ChunkMap::Flat(chunks.to_vec()),
        state: InodeState::Committed,
        version: 1,
        modified: None,
        etag: None,
        content_type: None,
    };
    (inode_key(inode), md::encode(&record))
}

/// The row of a mark at `at` whose grace ran out long ago.
fn marked((dserver, frag): Position) -> Row {
    let mark = OrphanMark::legacy(1_000);
    (orphan_key(dserver, frag), encode_orphan_mark(&mark))
}

/// GC's own observed mark, stamped by a pass at `millis`, spelled out: a persisted format. It is
/// what a pass leaves in place of a legacy mark, which it never deletes on the writer's stamp
/// (#1100), and what the fragment-less sweep deletes a late-write deadline after the stamp.
fn observed(millis: u64) -> Bytes {
    Bytes::from(format!(
        r#"{{"orphaned_at_millis":{millis},"event":"gc-observed"}}"#
    ))
}

/// The row of an observed mark at `at` whose late-write deadline ran out long ago: one the sweep
/// deletes if nothing is beneath it.
fn observed_long_ago((dserver, frag): Position) -> Row {
    (orphan_key(dserver, frag), observed(1_000))
}

fn topology(fleet: &[(DServerId, &dyn ChunkStore)]) -> Topology {
    let mut topology = Topology::default();
    for (id, _) in fleet {
        topology.register(*id, format!("domain-{id}"));
    }
    topology
}

/// A drain the operator asked for.
fn draining(dserver: DServerId) -> Row {
    (
        desired_dserver_key(dserver),
        Bytes::from_static(b"draining"),
    )
}

/// A lease that ran out long ago.
fn expired_lease(chunk: ChunkId) -> Row {
    let entry = md::PendingEntry {
        lease_expiry_millis: 1_000,
        owner: None,
        staged: None,
    };
    (pending_key(chunk), md::encode(&entry))
}

/// A repair owed to `chunk`.
fn queued(chunk: ChunkId) -> Row {
    (repair_key(chunk), Bytes::from_static(b"1"))
}

/// `value`, a record its codec takes and spells the same way.
fn canonical(value: String, respelled: impl FnOnce(&[u8]) -> Bytes) -> Bytes {
    assert_eq!(respelled(value.as_bytes()), value.as_bytes());
    Bytes::from(value)
}

fn json(bytes: Bytes) -> String {
    String::from_utf8(bytes.to_vec()).expect("a record is text")
}

fn upload(n: u64) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).unwrap()
}

const OPEN: &str = r#"{"kind":"Open"}"#;
/// Upload 2 inside a Complete that has published nothing.
const UPLOAD_2_COMPLETING: &str = r#"{"kind":"Completing","fenced_at_millis":900,"segments_written":0,"publish_target":{"parent":0,"name":"object-2","epoch":1}}"#;
const ABORTING: &str = r#"{"kind":"Aborting"}"#;

/// Upload `n`'s session record in `state`, at epoch 1, created at `created`.
fn session_created(n: u64, state: &str, created: u64) -> Row {
    let value = format!(
        "{{\"parent\":0,\"object\":\"object-{n}\",\"created_at_millis\":{created},\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{:032x}\",\"epoch\":1,\"attempts\":1,\
         \"state\":{state}}}",
        0x5e60_0000 + n
    );
    let value = canonical(value, |v| md::encode(&decode_session_record(v).unwrap()));
    (mpu_key(&upload(n)), value)
}

fn session(n: u64, state: &str) -> Row {
    session_created(n, state, T0)
}

/// Part 1 of upload `n`, over `chunks`: its `part:` record.
fn staged_part(n: u64, chunks: &[ChunkRef]) -> Row {
    numbered_part(n, 1, chunks)
}

fn numbered_part(n: u64, number: u32, chunks: &[ChunkRef]) -> Row {
    let value = format!(
        "{{\"chunks\":{},\"len\":{},\"digest\":\"{}\",\"committed_at_millis\":1500,\
         \"session_epoch\":1}}",
        json(md::encode(&chunks)),
        CHUNK_LEN * chunks.len() as u64,
        Digest::from_bytes([0x3c; 32])
    );
    let value = canonical(value, |v| md::encode(&decode_part_record(v).unwrap()));
    (part_key(&upload(n), part(number)), value)
}

/// The group of segments upload `n`'s attempt under `epoch` writes.
fn segment_group(n: u64, epoch: u64) -> SegmentGroup {
    let nonce = SegmentNonce::new(format!("{:032x}", 0x5e60_0000 + n)).unwrap();
    SegmentGroup::from_nonce(nonce, epoch)
}

/// Segment `index` of `group`, holding `chunk`.
fn segment(group: &SegmentGroup, index: u32, chunk: &ChunkRef) -> Row {
    let record = SegmentRecord::new(vec![chunk.clone()], u64::from(index) * CHUNK_LEN).unwrap();
    (seg_key(group, index).unwrap(), md::encode(&record))
}

/// The two rows of a committed object whose map is the one segment of `group`, which holds `chunk`:
/// its root, and that segment.
fn segmented(inode: InodeId, group: &SegmentGroup, chunk: &ChunkRef) -> [Row; 2] {
    let table = vec![SegmentRef {
        index: 0,
        byte_offset: 0,
        byte_len: chunk.len,
    }];
    let (key, flat) = committed(inode, from_ref(chunk));
    let root = InodeRecord {
        chunk_map: ChunkMap::Segmented(SegmentedMap::new(group.clone(), table).unwrap()),
        ..md::decode(&flat).unwrap()
    };
    [(key, md::encode(&root)), segment(group, 0, chunk)]
}

/// The token of what upload `n` owes for its attempt under `epoch`.
fn owed_by(n: u64, epoch: u64) -> RetireToken {
    RetireToken::Session {
        upload_id: upload(n),
        epoch,
        part: None,
    }
}

/// What `token` owes in `mode`, spelled as `payload`.
fn obligation(mode: RetireMode, token: &RetireToken, payload: &str) -> Row {
    let key = retire_key(mode, token);
    let value = canonical(payload.to_owned(), |v| {
        md::encode(&decode_retire_obligation(&key, v).unwrap().2)
    });
    (key, value)
}

/// What a superseded version of `inode` owes: the marks of `chunks`.
fn superseded(inode: InodeId, chunks: &[ChunkRef]) -> Row {
    let payload = format!(
        "{{\"generation\":{{\"inode\":{inode},\"version\":1,\"chunks\":{}}}}}",
        json(md::encode(&chunks))
    );
    obligation(RetireMode::Bytes, &generation(inode), &payload)
}

fn generation(inode: InodeId) -> RetireToken {
    RetireToken::Generation { inode, version: 1 }
}

fn group_json(group: &SegmentGroup) -> String {
    format!(
        "{{\"nonce\":\"{}\",\"epoch\":{}}}",
        group.nonce(),
        group.epoch()
    )
}

/// The admission ledger with `count` uploads admitted, under the shipped profile.
fn ledger(count: u64) -> Row {
    let profile = Budget::shipped();
    let value = format!(
        "{{\"count\":{count},\"max_sessions\":{},\"profile\":{}}}",
        profile.max_sessions(),
        json(md::encode(&profile))
    );
    let value = canonical(value, |v| md::encode(&decode_admission_record(v).unwrap()));
    (MPUCTL_KEY.to_vec(), value)
}

/// Slot `index` of upload `n`, held by an attempt whose lease ran out long ago.
fn slot(n: u64, index: u32) -> Row {
    let value = format!(
        "{{\"part_number\":{},\"attempt_id\":\"{:032x}\",\"reserved_at_millis\":{IDLE},\
         \"lease_expiry_millis\":{}}}",
        index + 1,
        0xa77e_0000 + index,
        IDLE + 1
    );
    let value = canonical(value, |v| md::encode(&decode_slot_record(v).unwrap()));
    let key = format!("slot:{}:{index:06}", upload(n)).into_bytes();
    (key, value)
}

/// The summary of part `number` of upload `n`, committed when it went idle.
fn summary(n: u64, number: u32) -> Row {
    let summary = PartSummary {
        chunks: 1,
        len: CHUNK_LEN,
        digest: Digest::from_bytes([0x3c; 32]),
        committed_at_millis: IDLE,
    };
    (psum_key(&upload(n), part(number)), md::encode(&summary))
}

/// The owned entry of `chunk`, staged by part 2 of upload `n` at its placement.
fn owned(n: u64, chunk: &ChunkRef) -> Row {
    let staged = StagedPlacement::new(chunk.scheme, chunk.placement.clone()).unwrap();
    let entry = OwnedEntry::new(upload(n), T0 + 10_000, staged).to_pending();
    let key = sidx_key(&upload(n), part(2), chunk.id);
    let value = md::encode(&entry);
    decode_owned_entry(&key, &value).expect("an owned entry");
    (key, value)
}

// ─────────────────────────────── GC ───────────────────────────────

/// Garbage below and above the damaged row of every GC case, by D server, so whichever key is
/// damaged a pass that lost the rows beside it reclaims less.
const GARBAGE: [Position; 2] = [(1, frag(0x10, 0)), (5, frag(0x90, 0))];

/// The live object whose chunk no pass may touch.
fn live() -> ChunkRef {
    chunk(0x50, [2, 3, 4])
}

impl Outcome {
    /// Both pieces of [`GARBAGE`] are gone, or both are still there.
    #[track_caller]
    fn garbage_reclaimed(&self, reclaimed: bool) {
        for at in GARBAGE {
            assert_eq!(self.holds(at), !reclaimed, "{at:?}");
        }
        for at in positions(&live()) {
            assert!(self.holds(at), "{at:?} is live");
        }
    }
}

/// A damaged `key` beside a live object and [`GARBAGE`].
fn beside_garbage(key: Vec<u8>) -> Case {
    GARBAGE
        .into_iter()
        .fold(Case::damaging(key).object(10, &live()), Case::garbage)
}

/// A committed root GC cannot read: named, and nothing in the fleet is reclaimed while the reading
/// is partial.
async fn gc_holds_everything_over_an_object(stands: Stands) {
    let key = inode_key(20);
    let case = beside_garbage(key.clone())
        .object(30, &chunk(0x51, [2, 3, 4]))
        .calling([Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-chunk-map", "inode", &key);
    assert_eq!(outcome.counter("gc_unresolvable_records"), 1);
    outcome.garbage_reclaimed(false);
    outcome.left(&key);
}

/// A lease GC cannot read keeps its chunk; the expired ones on both sides are reclaimed.
async fn gc_leaves_a_lease(stands: Stands) {
    let key = pending_key(0x60);
    let chunks = [0x59, 0x60, 0x61].map(|id| chunk(id, [1, 2, 3]));
    let case = beside_garbage(key.clone())
        .rows([expired_lease(0x59), expired_lease(0x61)])
        .calling([Call::GcReclaimingLeases]);
    let case = chunks.iter().fold(case, Case::on_disk);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.names_only("unreadable-pending-entry", "entry", &key);
    outcome.left(&key);
    for (chunk, kept) in chunks.iter().zip([false, true, false]) {
        for at in positions(chunk) {
            assert_eq!(outcome.holds(at), kept, "{at:?}");
        }
        let lease = outcome.value(&pending_key(chunk.id));
        assert_eq!(lease.is_some(), kept, "the lease of {:#x}", chunk.id);
    }
}

/// A mark GC cannot read keeps its fragment; the ledger beside it is walked to its end.
async fn gc_leaves_a_mark(stands: Stands) {
    let at = (3, frag(0x40, 0));
    let key = orphan_key(at.0, at.1);
    let case = beside_garbage(key.clone()).stray(at).calling([Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.names_only("unreadable-orphan-mark", "mark", &key);
    outcome.garbage_reclaimed(true);
    assert!(outcome.holds(at), "the damaged mark's fragment");
    outcome.left(&key);
}

/// A committed part GC cannot read makes the staged class incomplete: nothing in the fleet is
/// reclaimed.
async fn gc_holds_everything_over_a_part(stands: Stands) {
    let (key, _) = staged_part(2, &[]);
    let case = beside_garbage(key.clone())
        .rows([1, 2, 3].map(|n| session(n, OPEN)))
        .row(staged_part(1, &[chunk(0x71, [1, 2, 3])]))
        .row(staged_part(3, &[chunk(0x73, [1, 2, 3])]))
        .calling([Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-staged-record", "record", &key);
    assert_eq!(outcome.counter("gc_unresolvable_staged_records"), 1);
    outcome.garbage_reclaimed(false);
    outcome.left(&key);
}

/// An owned entry GC cannot read, under a key that names its chunk, holds that chunk whole: every
/// fragment bearing its id, wherever it is and whatever its mark. The entries on both sides hold
/// the positions they name and no more, and the garbage is reclaimed.
async fn gc_holds_an_owned_chunk_whole(stands: Stands) {
    let damaged = chunk(0x72, [1, 2, 3]);
    let beside = [chunk(0x71, [1, 2, 3]), chunk(0x73, [1, 2, 3])];
    let (key, _) = owned(2, &damaged);
    let off_placement = |chunk: &ChunkRef| (4, frag(chunk.id, 0));
    let mut case = beside_garbage(key.clone())
        .rows([1, 2, 3].map(|n| session(n, OPEN)))
        .rows([owned(1, &beside[0]), owned(3, &beside[1])])
        .calling([Call::Gc]);
    for chunk in beside.iter().chain([&damaged]) {
        for at in positions(chunk).into_iter().chain([off_placement(chunk)]) {
            case = case.garbage(at);
        }
    }
    let outcome = case.same_as_undecodable(stands).await;

    outcome.names_only("untrusted-staged-record", "record", &key);
    outcome.garbage_reclaimed(true);
    for at in positions(&damaged)
        .into_iter()
        .chain([off_placement(&damaged)])
    {
        assert!(outcome.holds(at), "{at:?} of the damaged entry's chunk");
    }
    for chunk in &beside {
        assert!(positions(chunk).into_iter().all(|at| outcome.holds(at)));
        assert!(!outcome.holds(off_placement(chunk)), "{:#x}", chunk.id);
    }
    outcome.left(&key);
}

/// An owned entry whose key names no chunk leaves nothing to hold but everything.
async fn gc_holds_everything_over_an_owned_key_that_names_no_chunk(stands: Stands) {
    let key = [
        b"sidx:".as_slice(),
        upload(2).as_str().as_bytes(),
        b":000002:junk",
    ]
    .concat();
    let case = beside_garbage(key.clone())
        .rows([1, 2, 3].map(|n| session(n, OPEN)))
        .calling([Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-staged-record", "record", &key);
    outcome.garbage_reclaimed(false);
}

/// GC's place in the `orphan:` ledger: one it cannot use restarts the walk from the head, so the
/// garbage of both ends goes, and is replaced.
async fn gc_replaces_its_cursor(stands: Stands) {
    let key = b"gc:orphan-cursor".to_vec();
    let case = beside_garbage(key.clone()).calling([Call::Gc, Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.garbage_reclaimed(true);
    assert_eq!(outcome.value(&key), Some(""), "back at the head");
    assert_eq!(outcome.events_of("unusable-orphan-cursor").len(), 1, "once");
}

/// A `retire:bytes:` obligation is one whatever it holds: the marks of its own event wait for its
/// drain, and so does every expired lease.
async fn gc_waits_for_an_obligation(stands: Stands) {
    let token = generation(9);
    let key = retire_key(RetireMode::Bytes, &token);
    let evidenced = (4, frag(0x40, 0));
    let leased = chunk(0x60, [1, 2, 3]);
    let mark = OrphanMark::structured(1_000, token.to_string()).unwrap();
    let case = beside_garbage(key.clone())
        .row((
            orphan_key(evidenced.0, evidenced.1),
            encode_orphan_mark(&mark),
        ))
        .stray(evidenced)
        .row(expired_lease(leased.id))
        .on_disk(&leased)
        .calling([Call::GcReclaimingLeases]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.garbage_reclaimed(true);
    assert!(outcome.holds(evidenced), "the obligation's own mark");
    assert!(positions(&leased).into_iter().all(|at| outcome.holds(at)));
    assert!(outcome.value(&pending_key(leased.id)).is_some());
}

/// The gate in front of every marked reclaim stays shut while either record it reads is damaged.
async fn gc_keeps_its_gate_shut(stands: Stands) {
    for key in [MARKER_KEY, MPUFENCE_KEY] {
        let case = beside_garbage(key.to_vec()).calling([Call::Gc]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.garbage_reclaimed(false);
        let unproven = |event: &&&Event| event["reason"] == "orphan-identity-unproven";
        let held = outcome.events_of("skip").iter().filter(unproven).count();
        assert_eq!(held, GARBAGE.len(), "{}", name(key));
        outcome.left(key);
    }
}

/// A mark that is damaged between GC's read of it and GC's own write there is another writer's:
/// neither the reclaim of its fragment nor GC's write to a mark over nothing goes through, and the
/// marks beside it are settled as if alone. That write is one of two (#1100). An observed mark past
/// its late-write deadline is swept: the marks beside the damaged one are gone. A legacy mark is
/// never deleted on its writer's stamp, however old: it is replaced by the pass's observed mark, so
/// the two beside the damaged one hold that, each is audited `observe-mark`, and the one that lost
/// is audited as changed.
async fn gc_loses_a_mark_to_a_damaged_one(stands: Stands) {
    let raced = (3, frag(0x40, 0));
    let key = orphan_key(raced.0, raced.1);
    let bare = [(1, frag(0x20, 0)), (5, frag(0x80, 0))];
    for swept in [true, false] {
        let mark = if swept { observed_long_ago } else { marked };
        let case = beside_garbage(key.clone())
            .rows(bare.map(mark))
            .row(mark(raced))
            .landing_under_a_pass()
            .calling([Call::Gc]);
        for case in [case.clone(), case.stray(raced)] {
            let fragment = case.fragments.iter().any(|(id, f, _)| (*id, *f) == raced);
            let outcome = case.same_as_undecodable(stands).await;

            outcome.left(&key);
            assert_eq!(outcome.holds(raced), fragment);
            outcome.garbage_reclaimed(true);
            let left = without_draws(&observed(T0));
            let left = (!swept).then_some(left.as_str());
            for (dserver, frag) in bare {
                assert_eq!(outcome.value(&orphan_key(dserver, frag)), left);
            }
            // Two marks beside the damaged one, each swept or each observed, and never both.
            let (sweeps, observations) = if swept { (2, 0) } else { (0, 2) };
            assert_eq!(outcome.events_of("sweep-mark").len(), sweeps);
            assert_eq!(outcome.counter("gc_orphan_marks_observed"), observations);
            let observed_at: Vec<_> = outcome
                .events_of("observe-mark")
                .iter()
                .map(|event| event["dserver"].as_str())
                .collect();
            assert_eq!(observed_at, ["1", "5"][..observations as usize]);
            if !fragment {
                let lost: Vec<_> = outcome
                    .events_of("skip-mark")
                    .iter()
                    .map(|event| (event["dserver"].as_str(), event["reason"].as_str()))
                    .collect();
                assert_eq!(lost, [("3", "mark-changed")], "swept {swept}");
            }
        }
    }
}

/// A sweep whose outcome the store cannot report is settled by reading its marks again: one that is
/// damaged by then is another writer's, and says nothing of the ones beside it, which are there and
/// so were not swept. The marks are GC's own observed ones, past their late-write deadline: the
/// sweep deletes no other mark that names no event (#1100).
async fn gc_settles_an_unknown_sweep_past_a_damaged_mark(stands: Stands) {
    let raced = (3, frag(0x40, 0));
    let key = orphan_key(raced.0, raced.1);
    let bare = [(1, frag(0x20, 0)), (5, frag(0x80, 0))];
    let case = Case {
        unknown: true,
        ..beside_garbage(key.clone())
    };
    let case = case
        .rows(bare.map(observed_long_ago))
        .row(observed_long_ago(raced))
        .landing_under_a_pass()
        .calling([Call::Gc]);
    let outcome = case.same_as_undecodable(stands).await;

    let skipped: BTreeSet<_> = outcome
        .events
        .iter()
        .filter_map(|event| {
            Some((
                event.get("dserver")?.as_str(),
                event.get("reason")?.as_str(),
            ))
        })
        .collect();
    for skip in [
        ("1", "mark-unchanged"),
        ("3", "mark-changed"),
        ("5", "mark-unchanged"),
    ] {
        assert!(skipped.contains(&skip), "{skip:?} in {skipped:?}");
    }
    let there = without_draws(&observed(1_000));
    for (dserver, frag) in bare {
        let mark = outcome.value(&orphan_key(dserver, frag));
        assert_eq!(mark, Some(there.as_str()), "byte for byte");
    }
    outcome.left(&key);
}

/// The same lost answer over legacy marks, which a pass replaces with its observed mark and does not
/// delete (#1100). Nothing was deleted, so there is nothing to settle: the pass ends with the error,
/// and reads no mark again. Each key holds the legacy mark or the observed one, and the next pass
/// reads which: here the commit did not land, so that pass observes the two beside the damaged one,
/// and leaves the damaged one as it is.
async fn gc_settles_nothing_after_an_unknown_observation(stands: Stands) {
    let raced = (3, frag(0x40, 0));
    let key = orphan_key(raced.0, raced.1);
    let bare = [(1, frag(0x20, 0)), (5, frag(0x80, 0))];
    let case = Case {
        unknown: true,
        ..beside_garbage(key.clone())
    };
    let case = case
        .rows(bare.map(marked))
        .row(marked(raced))
        .landing_under_a_pass();
    let legacy = without_draws(&marked(raced).1);

    let ended = case.clone().calling([Call::Gc]);
    let ended = ended.same_as_undecodable(stands).await;
    assert_eq!(ended.answers, ["failed"], "the pass ends with the error");
    assert!(
        ended.events_of("skip-mark").is_empty(),
        "no mark is settled"
    );
    assert!(
        ended.events_of("observe-mark").is_empty(),
        "none is claimed"
    );
    assert_eq!(ended.counter("gc_orphan_marks_observed"), 0);
    for (dserver, frag) in bare {
        let mark = ended.value(&orphan_key(dserver, frag));
        assert_eq!(mark, Some(legacy.as_str()), "byte for byte");
    }
    ended.left(&key);

    let next = case.calling([Call::Gc, Call::Gc]);
    let next = next.same_as_undecodable(stands).await;
    next.answers_ok(1);
    assert_eq!(next.counter("gc_orphan_marks_observed"), 2);
    let left = without_draws(&observed(T0));
    for (dserver, frag) in bare {
        let mark = next.value(&orphan_key(dserver, frag));
        assert_eq!(mark, Some(left.as_str()), "observed by the next pass");
    }
    next.left(&key);
}

on_both_stores![
    gc_settles_an_unknown_sweep_past_a_damaged_mark,
    gc_settles_nothing_after_an_unknown_observation,
    gc_holds_everything_over_an_object,
    gc_leaves_a_lease,
    gc_leaves_a_mark,
    gc_holds_everything_over_a_part,
    gc_holds_an_owned_chunk_whole,
    gc_holds_everything_over_an_owned_key_that_names_no_chunk,
    gc_replaces_its_cursor,
    gc_waits_for_an_obligation,
    gc_keeps_its_gate_shut,
    gc_loses_a_mark_to_a_damaged_one,
];

// ─────────────────────────────── scrub, backfill, drain status ───────────────────────────────

/// Two chunks, each short of the fragment on its first server.
fn short_chunks() -> [ChunkRef; 2] {
    [chunk(0x51, [1, 2, 3]), chunk(0x53, [3, 4, 5])]
}

impl Case {
    /// `chunk`'s fragments but its first.
    fn short_on_disk(self, chunk: &ChunkRef) -> Self {
        positions(chunk).into_iter().skip(1).fold(self, Self::stray)
    }
}

impl Outcome {
    /// The repair queue holds [`short_chunks`] and nothing else.
    #[track_caller]
    fn queued_both(&self) {
        let queue: BTreeSet<_> = self
            .rows
            .keys()
            .filter(|k| k.starts_with("repair:"))
            .collect();
        let owed = short_chunks().map(|chunk| name(&repair_key(chunk.id)));
        assert_eq!(queue, owed.iter().collect());
    }
}

/// Scrub verifies the chunks of the objects on both sides of a damaged root.
async fn scrub_passes_an_object(stands: Stands) {
    let key = inode_key(20);
    let [low, high] = short_chunks();
    let case = Case::damaging(key.clone())
        .rows([
            committed(10, from_ref(&low)),
            committed(30, from_ref(&high)),
        ])
        .short_on_disk(&low)
        .short_on_disk(&high)
        .calling([Call::Scrub]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-chunk-map", "inode", &key);
    outcome.queued_both();
}

/// …and those of the parts on both sides of a damaged one.
async fn scrub_passes_a_part(stands: Stands) {
    let (key, _) = staged_part(2, &[]);
    let [low, high] = short_chunks();
    let case = Case::damaging(key.clone())
        .rows([1, 2, 3].map(|n| session(n, OPEN)))
        .rows([
            staged_part(1, from_ref(&low)),
            staged_part(3, from_ref(&high)),
        ])
        .short_on_disk(&low)
        .short_on_disk(&high)
        .calling([Call::Scrub]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-staged-record", "record", &key);
    outcome.queued_both();
}

/// The parts of an upload are checked under its key, whatever its session record holds.
async fn scrub_passes_a_session(stands: Stands) {
    let key = mpu_key(&upload(2));
    let [low, high] = short_chunks();
    let case = Case::damaging(key.clone())
        .row(session(3, OPEN))
        .rows([
            staged_part(2, from_ref(&low)),
            staged_part(3, from_ref(&high)),
        ])
        .short_on_disk(&low)
        .short_on_disk(&high)
        .calling([Call::Scrub]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Changed);
    outcome.queued_both();
}

/// Backfill fills the placements of the objects on both sides of a damaged one.
async fn backfill_passes_an_object(stands: Stands) {
    let key = inode_key(20);
    let unplaced = |id| ChunkRef {
        placement: Vec::new(),
        ..chunk(id, [1, 2, 3])
    };
    let case = Case::damaging(key.clone())
        .rows([
            committed(10, &[unplaced(0x51)]),
            committed(30, &[unplaced(0x53)]),
        ])
        .calling([Call::Backfill]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answers_ok(0);
    outcome.names_only("unresolvable-chunk-map", "inode", &key);
    for inode in [10, 30] {
        let record = outcome.value(&inode_key(inode)).unwrap();
        assert!(record.contains("[0,1,2]"), "{inode}: {record}");
    }
    outcome.left(&key);
}

/// A drain cannot be certified over a record the query cannot read, whichever class it is of; a
/// server a readable record names is still pending.
async fn drain_status_is_not_certified(stands: Stands) {
    let (part_key, _) = staged_part(2, &[]);
    let (owned_key, _) = owned(2, &chunk(0x72, [2, 3, 4]));
    for (key, blocked) in [
        (inode_key(20), "PendingUnresolvable"),
        (part_key, "PendingUnresolvable"),
        (owned_key, "PendingMalformed"),
    ] {
        let case = Case::damaging(key.clone())
            .rows([draining(1), draining(2), draining(5)])
            .rows([1, 2, 3].map(|n| session(n, OPEN)))
            .object(10, &chunk(0x51, [2, 3, 4]))
            .object(30, &chunk(0x53, [3, 4, 5]))
            .calling([1, 2, 5].map(Call::Status));
        let outcome = case.same_as_undecodable(stands).await;

        assert!(outcome.answers[0].starts_with(blocked), "{outcome:?}");
        assert_eq!(
            outcome.answers[1..],
            ["Pending", "Pending"],
            "{}",
            name(&key)
        );
    }
}

/// A drain record is a request whatever it holds, so its status is answered; the list of drains
/// skips the one that names no lifecycle and keeps the ones on both sides.
async fn drain_records_are_read_past_a_damaged_one(stands: Stands) {
    let case = Case::damaging(desired_dserver_key(3))
        .rows([draining(2), draining(4)])
        .object(10, &chunk(0x51, [1, 2, 3]))
        .calling([Call::Status(3), Call::Draining]);
    let outcome = case.same_as_undecodable(stands).await;

    assert_eq!(outcome.answers[0], "Pending");
    assert_eq!(outcome.answers[1], "{2: Draining, 4: Draining}");
}

on_both_stores![
    scrub_passes_an_object,
    scrub_passes_a_part,
    scrub_passes_a_session,
    backfill_passes_an_object,
    drain_status_is_not_certified,
    drain_records_are_read_past_a_damaged_one,
];

// ─────────────────────────────── the movers ───────────────────────────────

/// A chunk on servers 1, 2 and 3: one a lost or draining server 1 leaves to servers 4 and 5.
fn moving(id: ChunkId) -> ChunkRef {
    chunk(id, [1, 2, 3])
}

/// A repair pass with server 1 gone.
fn without_1() -> Call {
    Call::Repair { down: vec![1] }
}

impl Outcome {
    /// Where the record at `key` places its one chunk's first fragment.
    #[track_caller]
    fn first_server(&self, key: &[u8]) -> DServerId {
        let record = self.value(key).expect("the record is there");
        let (_, placement) = record
            .split_once(r#"\"placement\":["#)
            .expect("a placement");
        placement.split(',').next().unwrap().parse().unwrap()
    }

    /// The chunk of the record at `key` moved off server 1 and is whole where it is placed now.
    #[track_caller]
    fn moved(&self, key: &[u8], chunk: &ChunkRef) {
        let to = self.first_server(key);
        assert!([4, 5].contains(&to), "{}: on server {to}", name(key));
        assert!(self.holds((to, frag(chunk.id, 0))), "{}", name(key));
        let repair = self.value(&repair_key(chunk.id));
        assert_eq!(repair, None, "{} is repaired", name(key));
    }

    /// The chunk of the record at `key` is still placed on server 1.
    #[track_caller]
    fn stayed(&self, key: &[u8]) {
        assert_eq!(self.first_server(key), 1, "{}", name(key));
    }
}

/// Two movers of a committed object's chunk, as the row asking for the move and the call making it.
fn movers(chunk: &ChunkRef) -> [(Row, Call); 2] {
    [
        (queued(chunk.id), without_1()),
        (draining(1), Call::Rebalance),
    ]
}

/// Both movers repair, or evacuate, the objects on both sides of a damaged root.
async fn movers_pass_an_object(stands: Stands) {
    let key = inode_key(20);
    let [low, high] = [moving(0x51), moving(0x53)];
    for ((row, call), other) in movers(&low).into_iter().zip([queued(high.id), draining(1)]) {
        let case = Case::damaging(key.clone())
            .object(10, &low)
            .object(30, &high)
            .row(row)
            .row(other)
            .calling([call]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        outcome.names_only("unresolvable-chunk-map", "inode", &key);
        outcome.moved(&inode_key(10), &low);
        outcome.moved(&inode_key(30), &high);
        outcome.left(&key);
    }
}

/// A drain record that names no lifecycle is not carried out; the drains on both sides are.
async fn rebalance_passes_a_drain_record(stands: Stands) {
    let key = desired_dserver_key(2);
    let object = chunk(0x51, [1, 2, 4]);
    let case = Case::damaging(key.clone())
        .rows([draining(1), draining(4)])
        .object(10, &object)
        .calling([Call::Rebalance, Call::Rebalance]);
    let outcome = case.same_as_undecodable(stands).await;

    let record = outcome.value(&inode_key(10)).unwrap();
    assert!(
        record.contains("[3,2,5]") || record.contains("[5,2,3]"),
        "{record}"
    );
}

/// A position a committed move vacates may hold a mark no writer can read: the move goes on, the
/// mark is left byte for byte, and one the store refused is named. Either way the move leaves one
/// more row beside the mark: the settlement record, which carries the mark it owes the position.
async fn a_committed_move_leaves_a_vacated_mark(stands: Stands) {
    let object = moving(0x51);
    let vacated = orphan_key(1, frag(object.id, 0));
    for (row, call) in movers(&object) {
        let case = Case::damaging(vacated.clone())
            .object(10, &object)
            .row(row)
            .calling([call]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Changed);
        outcome.moved(&inode_key(10), &object);
        outcome.left(&vacated);
        assert_eq!(outcome.vacated_marks_left, stands.refusals().await);
        let owed = encode_orphan_mark(&OrphanMark::legacy(T0));
        let record = outcome.value(&vacated_key(1, frag(object.id, 0)));
        assert_eq!(record, Some(without_draws(&owed).as_str()));
    }
}

/// What [`a_vacated_mark_changes_under_a_move`] moves off server 1, the record that places it, and
/// the key of the damaged mark there.
fn vacating() -> (ChunkRef, Vec<u8>, Vec<u8>) {
    let object = moving(0x51);
    let vacated = orphan_key(1, frag(object.id, 0));
    (object, inode_key(10), vacated)
}

/// The vacated mark was damaged when the move read it, and another writer replaces it with one whose
/// grace ran out long ago, or clears it, just before the move's commit. Whatever becomes of that
/// commit, the fragment left on server 1 keeps its whole grace from when the position stopped being
/// named, and is then reclaimed. A mark that was read is the commit's own precondition, so the move
/// loses and the next pass makes it; one that was refused is marked afresh once the move has landed.
/// That fresh mark is a legacy one, so the pass that reclaims the fragment leaves its own observed
/// mark at the key (#1100), and the first pass a late-write deadline later sweeps it.
async fn a_vacated_mark_changes_under_a_move(stands: Stands) {
    let (object, root, vacated) = vacating();
    let stale = WriteBatch::new().put(vacated.clone(), marked((1, frag(object.id, 0))).1);
    let cleared = WriteBatch::new().delete(vacated.clone());
    let refused = stands.refusals().await > 0;
    let fresh = encode_orphan_mark(&OrphanMark::legacy(T0));
    for change in [stale, cleared] {
        for (row, call) in movers(&object) {
            let case = Case::damaging(vacated.clone())
                .object(10, &object)
                .row(row)
                .overtaken_at(&root, change.clone())
                .calling([call.clone(), call, Call::Gc]);
            let within = case.clone().calling([Call::Wait(GRACE - 1), Call::Gc]);
            let within = within.run(stands).await;

            let lost = Reconciled::Blocked;
            within.answered(0, if refused { Reconciled::Changed } else { lost });
            within.moved(&root, &object);
            let mark = within.value(&vacated);
            assert_eq!(mark, Some(without_draws(&fresh).as_str()));
            assert!(within.holds((1, frag(object.id, 0))), "inside its grace");
            assert_eq!(within.vacated_marks_left, 0, "it was marked");
            assert_eq!(within.vacated_marks_unsettled, 0, "it was marked");

            let after = case.calling([Call::Wait(GRACE + 1), Call::Gc, Call::Gc]);
            let swept = after.clone().calling([Call::Wait(LATE_WRITE), Call::Gc]);
            let after = after.run(stands).await;
            assert!(!after.holds((1, frag(object.id, 0))), "past its grace");
            let left = without_draws(&observed(T0 + GRACE + 1));
            assert_eq!(after.value(&vacated), Some(left.as_str()));

            let swept = swept.run(stands).await;
            swept.answered(swept.answers.len() - 1, Reconciled::Changed);
            assert_eq!(swept.value(&vacated), None, "a late-write deadline on");
        }
    }
}

/// A mark no other writer replaces with another it may write over is left byte for byte: GC's own
/// decision to reclaim the position, or a value that still does not decode.
async fn a_vacated_mark_changes_to_one_the_move_leaves(stands: Stands) {
    let (object, root, vacated) = vacating();
    let reclaiming = OrphanMark::legacy(1_000).into_reclaiming();
    for left in [encode_orphan_mark(&reclaiming), Bytes::from("no mark")] {
        let change = WriteBatch::new().put(vacated.clone(), left.clone());
        for (row, call) in movers(&object) {
            let case = Case::damaging(vacated.clone())
                .object(10, &object)
                .row(row)
                .overtaken_at(&root, change.clone())
                .calling([call.clone(), call]);
            let outcome = case.run(stands).await;

            outcome.moved(&root, &object);
            let mark = outcome.value(&vacated);
            assert_eq!(mark, Some(without_draws(&left).as_str()));
            assert_eq!(outcome.vacated_marks_left, 0, "its bytes were read");
            assert_eq!(outcome.vacated_marks_unsettled, 0, "nothing is owed");
        }
    }
}

/// A refused mark that changed under a move is marked afresh in a commit of its own, and another
/// writer lands just before that one too. The vacated position still gets its mark, unless a record
/// names it again: then a mark there would let GC take a live fragment once the object is replaced.
#[tokio::test]
async fn a_vacated_marks_second_write_is_raced() {
    let (object, root, vacated) = vacating();
    let clear = || WriteBatch::new().delete(vacated.clone());
    let stale = || WriteBatch::new().put(vacated.clone(), marked((1, frag(object.id, 0))).1);
    // The object's record is rewritten, and whatever mark stood there is gone.
    let rewritten = |record: Bytes| clear().put(root.clone(), record);
    let placing = |chunk: &ChunkRef| rewritten(committed(10, from_ref(chunk)).1);
    let fresh = encode_orphan_mark(&OrphanMark::legacy(T0));
    let fresh = Some(without_draws(&fresh));
    for (change, then, mark, unsettled) in [
        (clear(), stale(), fresh.clone(), 0),
        (stale(), clear(), fresh.clone(), 0),
        // The fragment is back on server 1.
        (clear(), placing(&object), None, 0),
        (stale(), placing(&object), None, 0),
        // The fragment is elsewhere, or no record places the chunk any more.
        (
            clear(),
            placing(&chunk(object.id, [4, 2, 3])),
            fresh.clone(),
            0,
        ),
        (clear(), placing(&chunk(0x52, [1, 2, 3])), fresh.clone(), 0),
        (clear(), clear().delete(root.clone()), fresh, 0),
        // A record the move cannot read may name the position again, so nothing is written there.
        (clear(), rewritten(Bytes::from("no root")), None, 1),
        (clear(), rewritten(Stands::Refused.value()), None, 1),
    ] {
        for (row, call) in movers(&object) {
            let case = Case::damaging(vacated.clone())
                .object(10, &object)
                .row(row)
                .overtaken_at(&root, change.clone())
                .overtaken_at(&vacated, then.clone())
                .calling([call]);
            let outcome = case.run(Stands::Refused).await;

            outcome.answered(0, Reconciled::Changed);
            let found = outcome.value(&vacated).map(str::to_owned);
            assert_eq!(found, mark, "{then:?}");
            assert_eq!(outcome.vacated_marks_unsettled, unsettled, "{then:?}");
            assert_eq!(outcome.vacated_marks_left, 0, "{then:?}");
        }
    }
}

/// The record that places the chunk is rewritten just before that second write, and by then its
/// placement names fewer servers than the chunk has fragments. No reader can tell from it which
/// server holds the fragment that moved: read by position, it would seem to be on the server of its
/// own index. So nothing is written, and the mark is named, as over a record that does not decode —
/// in a flat root and in a segment alike.
#[tokio::test]
async fn a_vacated_marks_second_write_never_trusts_a_malformed_placement() {
    let group = segment_group(1, 1);
    // Fragment 2 leaves server 1, and by its index would seem to be on server 2; and fragment 1
    // leaves it, and by its index would seem to be back.
    for (index, placed, cut) in [(2, [2, 3, 1], vec![2, 3]), (1, [2, 1, 3], vec![2])] {
        let object = chunk(0x51, placed);
        let vacated = orphan_key(1, frag(object.id, index));
        let malformed = ChunkRef {
            placement: cut,
            ..object.clone()
        };
        let flat = vec![committed(10, from_ref(&object))];
        let segmented_rows = segmented(10, &group, &object).to_vec();
        for (rows, (record, rewritten)) in [
            (flat, committed(10, from_ref(&malformed))),
            (segmented_rows, segment(&group, 0, &malformed)),
        ] {
            let stale = marked((1, frag(object.id, index))).1;
            for (change, mark) in [
                (WriteBatch::new().delete(vacated.clone()), None),
                (
                    WriteBatch::new().put(vacated.clone(), stale.clone()),
                    Some(without_draws(&stale)),
                ),
            ] {
                for (row, call) in movers(&object) {
                    let rewrite = WriteBatch::new().put(record.clone(), rewritten.clone());
                    let case = Case::damaging(vacated.clone())
                        .rows(rows.clone())
                        .on_disk(&object)
                        .row(row)
                        .overtaken_at(&record, change.clone())
                        .overtaken_at(&vacated, rewrite)
                        .calling([call.clone()]);
                    let outcome = case.run(Stands::Refused).await;

                    let at = format!("{call:?} {placed:?} in {}", name(&record));
                    outcome.answered(0, Reconciled::Changed);
                    let found = outcome.value(&vacated).map(str::to_owned);
                    assert_eq!(found, mark, "{at}");
                    assert_eq!(outcome.vacated_marks_unsettled, 1, "{at}");
                    assert_eq!(outcome.vacated_marks_left, 0, "{at}");
                    let left = outcome.value(&record).map(str::to_owned);
                    assert_eq!(left, Some(without_draws(&rewritten)), "{at}");
                }
            }
        }
    }
}

/// Once the move has landed, a second mover may be taking the fragment back to the vacated position,
/// under a pre-mark of its own there: its placement lands only while that pre-mark stands byte for
/// byte. So a mark at least as young as the move is left as it is, whether the move first reads it or
/// loses to it, and however late it reads it — it gives the fragment the grace the move owes it, and
/// GC reclaims the fragment after. An older mark does not, and is replaced.
#[tokio::test]
async fn a_vacated_mark_as_young_as_the_move_is_left_to_its_writer() {
    /// How much later than the other mark's landing the move reads it.
    const LATER: u64 = 5;
    let (object, root, vacated) = vacating();
    let at = (1, frag(object.id, 0));
    let premark = |millis| {
        let mark = OrphanMark::structured(millis, "repoint:the-other-move").unwrap();
        encode_orphan_mark(&mark)
    };
    let plain = |millis| encode_orphan_mark(&OrphanMark::legacy(millis));
    for (other, kept) in [
        (premark(T0), true),
        (premark(T0 + 1), true),
        (plain(T0), true),
        (premark(T0 - 1), false),
        (plain(T0 - 1), false),
    ] {
        let put = || WriteBatch::new().put(vacated.clone(), other.clone());
        for (row, call) in movers(&object) {
            let moving = Case::damaging(vacated.clone())
                .object(10, &object)
                .row(row)
                .overtaken_at(&root, WriteBatch::new().delete(vacated.clone()));
            for case in [
                moving.clone().overtaken_at_a_read(&vacated, put(), LATER),
                moving.overtaken_at(&vacated, put()),
            ] {
                let read_late = case.overtaken.iter().any(|raced| raced.under_a_read);
                let within = case.clone().calling([call.clone()]);
                let within = within.run(Stands::Refused).await;

                let of = format!("{call:?}, {other:?}, read late {read_late}");
                within.answered(0, Reconciled::Changed);
                within.moved(&root, &object);
                let fresh = plain(if read_late { T0 + LATER } else { T0 });
                let expected = without_draws(if kept { &other } else { &fresh });
                assert_eq!(within.value(&vacated), Some(expected.as_str()), "{of}");
                assert_eq!(within.vacated_marks_left, 0, "{of}");
                assert_eq!(within.vacated_marks_unsettled, 0, "{of}");

                for (wait, held) in [(GRACE - LATER - 1, true), (GRACE + LATER, false)] {
                    let case = case.clone().calling([call.clone(), Call::Gc]);
                    let case = case.calling([Call::Wait(wait), Call::Gc, Call::Gc]);
                    let outcome = case.run(Stands::Refused).await;
                    assert_eq!(outcome.holds(at), held, "{of}, {wait} later");
                }
            }
        }
    }
}

/// That second write is tried a fixed number of times, and names the mark once it gives up. A store
/// that fails it ends the pass, and the mark is named then too.
#[tokio::test]
async fn a_vacated_mark_left_unsettled_is_named() {
    const TRIES: u64 = 8;
    let (object, root, vacated) = vacating();
    for (row, call) in movers(&object) {
        let moving = Case::damaging(vacated.clone())
            .object(10, &object)
            .row(row)
            .overtaken_at(&root, WriteBatch::new().delete(vacated.clone()))
            .calling([call]);
        let stale = |at| {
            let mark = encode_orphan_mark(&OrphanMark::legacy(at));
            WriteBatch::new().put(vacated.clone(), mark)
        };
        for (writers, settled) in [(TRIES - 1, true), (TRIES, false)] {
            let raced = |case: Case, at| case.overtaken_at(&vacated, stale(at));
            let outcome = (1..=writers).fold(moving.clone(), raced);
            let outcome = outcome.run(Stands::Refused).await;

            outcome.answered(0, Reconciled::Changed);
            let left = without_draws(&encode_orphan_mark(&OrphanMark::legacy(writers)));
            assert_eq!(outcome.value(&vacated) != Some(left.as_str()), settled);
            assert_eq!(outcome.vacated_marks_unsettled, usize::from(!settled));
        }

        let mut failing = moving.overtaken_at(&vacated, stale(1));
        failing.unknown = true;
        let outcome = failing.run(Stands::Refused).await;
        assert_eq!(outcome.answers, ["failed"]);
        assert_eq!(outcome.vacated_marks_unsettled, 1);
    }
}

/// A free position whose mark no writer can read is passed over for the other one, and named.
async fn a_committed_move_passes_over_a_destination(stands: Stands) {
    let object = moving(0x51);
    for to in [4, 5] {
        let destination = orphan_key(to, frag(object.id, 0));
        for (row, call) in movers(&object) {
            let case = Case::damaging(destination.clone())
                .object(10, &object)
                .row(row)
                .calling([call]);
            let outcome = case.same_as_undecodable(stands).await;

            outcome.moved(&inode_key(10), &object);
            assert_eq!(outcome.first_server(&inode_key(10)), 9 - to);
            outcome.left(&destination);
        }
    }
}

/// A root damaged under a move is one that changed: the move loses, and nothing is written there.
/// Nor is an object whose version cannot advance named for it, once its record is another.
async fn a_committed_move_loses_to_a_damaged_root(stands: Stands) {
    let object = moving(0x51);
    let (key, record) = committed(10, from_ref(&object));
    let mut last: InodeRecord = md::decode(&record).unwrap();
    last.version = u64::MAX;
    for record in [record, md::encode(&last)] {
        for (row, call) in movers(&object) {
            let case = Case::damaging(key.clone())
                .row((key.clone(), record.clone()))
                .on_disk(&object)
                .row(row)
                .landing_under_a_pass()
                .calling([call]);
            let outcome = case.same_as_undecodable(stands).await;

            outcome.answers_ok(0);
            assert_eq!(outcome.events_of("conflict").len(), 1);
            outcome.left(&key);
        }
    }
}

/// Three open uploads, each with a committed part whose chunk lost its fragment on server 1.
fn three_staged_repairs(key: Vec<u8>) -> (Case, [ChunkRef; 3]) {
    let chunks = [0x51, 0x52, 0x53].map(moving);
    let mut case = Case::damaging(key).calling([without_1()]);
    for (n, chunk) in (1..).zip(&chunks) {
        case = case
            .row(session(n, OPEN))
            .row(staged_part(n, from_ref(chunk)))
            .row(queued(chunk.id))
            .on_disk(chunk);
    }
    (case, chunks)
}

/// The part records of [`three_staged_repairs`].
fn staged_parts() -> [Vec<u8>; 3] {
    [1, 2, 3].map(|n| staged_part(n, &[]).0)
}

/// An upload's part is repaired only under a session record and a vacated mark that can be read:
/// a damaged one withholds that repair before anything is written, and names itself. The uploads
/// on both sides are repaired.
async fn a_staged_repair_is_withheld(stands: Stands) {
    let vacated = orphan_key(1, frag(0x52, 0));
    for key in [mpu_key(&upload(2)), vacated] {
        let (case, chunks) = three_staged_repairs(key.clone());
        let outcome = case.same_as_undecodable(stands).await;
        let parts = staged_parts();

        outcome.answered(0, Reconciled::Blocked);
        outcome.names_only("withheld-staged-repair", "record", &key);
        outcome.moved(&parts[0], &chunks[0]);
        outcome.stayed(&parts[1]);
        assert!(outcome.value(&repair_key(0x52)).is_some(), "still owed");
        outcome.moved(&parts[2], &chunks[2]);
        outcome.left(&key);
    }
}

/// A part record that cannot be read is named, and the parts on both sides are repaired.
async fn a_staged_repair_passes_a_part(stands: Stands) {
    let parts = staged_parts();
    let (case, chunks) = three_staged_repairs(parts[1].clone());
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("unresolvable-staged-record", "record", &parts[1]);
    outcome.moved(&parts[0], &chunks[0]);
    outcome.moved(&parts[2], &chunks[2]);
    outcome.left(&parts[1]);
}

/// A staged repair places nothing on a server with any drain record, nor on a position whose mark
/// it cannot read.
async fn a_staged_repair_passes_over_a_destination(stands: Stands) {
    let part = staged_part(2, &[]).0;
    for to in [4, 5] {
        for key in [desired_dserver_key(to), orphan_key(to, frag(0x52, 0))] {
            let (case, chunks) = three_staged_repairs(key.clone());
            let outcome = case.same_as_undecodable(stands).await;

            outcome.answers_ok(0);
            outcome.moved(&part, &chunks[1]);
            assert_eq!(outcome.first_server(&part), 9 - to, "{}", name(&key));
            outcome.left(&key);
        }
    }
}

/// A segment damaged after the pass listed the object is met by the move's own read of it: that
/// object is contained and named, nothing is written for it, and the one beside it is moved.
async fn a_committed_move_passes_a_segment_damaged_under_it(stands: Stands) {
    let group = segment_group(1, 1);
    let [low, high] = [moving(0x51), moving(0x53)];
    let key = seg_key(&group, 0).unwrap();
    for ((row, call), other) in movers(&low).into_iter().zip([queued(high.id), draining(1)]) {
        let case = Case::damaging(key.clone())
            .rows(segmented(10, &group, &low))
            .on_disk(&low)
            .object(30, &high)
            .row(row)
            .row(other)
            .landing_under_a_pass()
            .calling([call]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        outcome.names_only("unresolvable-chunk-map", "inode", &inode_key(10));
        outcome.moved(&inode_key(30), &high);
        outcome.left(&key);
    }
}

on_both_stores![
    a_committed_move_passes_a_segment_damaged_under_it,
    movers_pass_an_object,
    rebalance_passes_a_drain_record,
    a_committed_move_leaves_a_vacated_mark,
    a_vacated_mark_changes_under_a_move,
    a_vacated_mark_changes_to_one_the_move_leaves,
    a_committed_move_passes_over_a_destination,
    a_committed_move_loses_to_a_damaged_root,
    a_staged_repair_is_withheld,
    a_staged_repair_passes_a_part,
    a_staged_repair_passes_over_a_destination,
];

// ─────────────────────────────── the pass after a restore ───────────────────────────────

/// A damaged `key` on a restored store: a live object, one whose bytes were reclaimed after the
/// restore point and one short of a fragment, on both sides of `inode:20`; three uploads; and a
/// fragment nothing references on each end of the fleet.
fn restored(key: Vec<u8>) -> Case {
    let short = chunk(0x5e, [1, 2, 3]);
    let case = Case::damaging(key)
        .object(10, &live())
        .row(committed(12, &[chunk(0x5d, [1, 2, 3])]))
        .row(committed(30, from_ref(&short)))
        .short_on_disk(&short)
        .calling([Call::Restore]);
    GARBAGE.into_iter().fold(case, Case::stray)
}

impl Outcome {
    /// The restore pass reported `field`.
    #[track_caller]
    fn reports(&self, field: &str) {
        let report = &self.answers[0];
        assert!(report.contains(field), "{field} in {report}");
    }

    /// [`GARBAGE`] was marked for GC, or was not; and the committed objects were judged past
    /// whatever the pass could not read.
    #[track_caller]
    fn restored(&self, marked: bool) {
        for (dserver, frag) in GARBAGE {
            let mark = self.value(&orphan_key(dserver, frag));
            assert_eq!(mark.is_some(), marked, "{dserver} {frag:?}");
        }
        self.reports("dangling: [93]");
        self.reports("under_replicated: [94]");
    }

    /// Upload `n` holds its admission slot no longer than a teardown takes.
    #[track_caller]
    fn fenced(&self, n: u64, fenced: bool) {
        let session = self.value(&mpu_key(&upload(n)));
        let open = session.is_some_and(|record| !record.contains("Aborting"));
        assert_eq!(open, !fenced, "upload {n}: {session:?}");
    }
}

/// While the pass cannot read a record that may reference anything, it marks nothing, and still
/// judges every object it can read.
async fn restore_marks_nothing_over_an_unread_record(stands: Stands) {
    let (part, _) = staged_part(2, &[]);
    for key in [inode_key(20), part] {
        let case = restored(key.clone())
            .rows([1, 2, 3].map(|n| session(n, OPEN)))
            .rows([1, 3].map(|n| staged_part(n, &[chunk(0x70, [1, 2, 3])])));
        let outcome = case.same_as_undecodable(stands).await;

        outcome.reports(&format!("unresolvable: [{:?}]", name(&key)));
        outcome.restored(false);
        outcome.left(&key);
    }
}

/// An unreadable lease holds its own chunk, as the ones it can read on both sides hold theirs.
async fn restore_holds_a_leased_chunk(stands: Stands) {
    let key = pending_key(0x60);
    let chunks = [0x59, 0x60, 0x61].map(|id| chunk(id, [1, 2, 3]));
    let case = restored(key.clone()).rows([expired_lease(0x59), expired_lease(0x61)]);
    let case = chunks.iter().fold(case, Case::on_disk);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.reports(&format!("pending_unreadable: [{:?}]", name(&key)));
    outcome.reports("pending_skipped: 9,");
    outcome.restored(true);
    outcome.left(&key);
}

/// An unreadable owned entry holds its chunk whole; the ones on both sides hold the positions they
/// name.
async fn restore_holds_an_owned_chunk_whole(stands: Stands) {
    let chunks = [0x71, 0x72, 0x73].map(|id| chunk(id, [1, 2, 3]));
    let (key, _) = owned(2, &chunks[1]);
    let mut case = restored(key.clone())
        .rows([1, 2, 3].map(|n| session(n, OPEN)))
        .rows([owned(1, &chunks[0]), owned(3, &chunks[2])]);
    for chunk in &chunks {
        case = case.on_disk(chunk).stray((4, frag(chunk.id, 0)));
    }
    let outcome = case.same_as_undecodable(stands).await;

    outcome.reports(&format!("staged_untrusted: [{:?}]", name(&key)));
    outcome.restored(true);
    for (chunk, whole) in chunks.iter().zip([false, true, false]) {
        let off_placement = outcome.value(&orphan_key(4, frag(chunk.id, 0)));
        assert_eq!(off_placement.is_none(), whole, "{:#x}", chunk.id);
        for (dserver, frag) in positions(chunk) {
            assert_eq!(outcome.value(&orphan_key(dserver, frag)), None);
        }
    }
    outcome.left(&key);
}

/// An unreferenced fragment whose mark cannot be read is marked already, and never overwritten.
async fn restore_leaves_a_mark(stands: Stands) {
    let at = (3, frag(0x40, 0));
    let key = orphan_key(at.0, at.1);
    let outcome = restored(key.clone()).stray(at);
    let outcome = outcome.same_as_undecodable(stands).await;

    outcome.reports("already_marked: 1,");
    outcome.restored(true);
    outcome.left(&key);
}

/// A session the fence cannot read, before its commit or under it, or whose obligation key is
/// taken by a row it cannot read, is named and left; the ones on both sides are fenced.
async fn restore_passes_a_session(stands: Stands) {
    let session_key = mpu_key(&upload(2));
    let obligation = retire_key(RetireMode::Bytes, &owed_by(2, 1));
    let unread = restored(session_key.clone());
    let under_its_commit = restored(session_key).landing_under_a_pass();
    for (case, cause) in [
        (unread, "ValueUndecodable"),
        (under_its_commit, "ChangedUnderPass"),
        (restored(obligation), "ObligationKeyTaken"),
    ] {
        let key = case.key.clone();
        let case = case.rows([1, 2, 3].map(|n| session(n, OPEN)));
        let outcome = case.same_as_undecodable(stands).await;

        outcome.reports("sessions_fenced: 2,");
        let named = format!(
            "sessions_unsettled: [UnsettledSession {{ session: {:?}, cause: {cause}",
            name(&mpu_key(&upload(2)))
        );
        outcome.reports(&named);
        outcome.reports("complete: false");
        outcome.restored(true);
        outcome.fenced(1, true);
        outcome.fenced(3, true);
        outcome.left(&key);
    }
}

/// A fenced attempt whose segments, their deleter or the parts holding their chunks cannot be read
/// needs a human, and is named by the first record at fault.
async fn restore_names_an_attempt(stands: Stands) {
    let chunks = [0x71, 0x72, 0x73].map(|id| chunk(id, [1, 2, 3]));
    let parts = staged_part(2, &chunks);
    let completing = session(2, UPLOAD_2_COMPLETING);
    let aborting = session(2, ABORTING);
    let deleter = retire_key(RetireMode::Records, &owed_by(2, 0));
    let group = |epoch| segment_group(2, epoch);
    let segment_key = |epoch, index| seg_key(&group(epoch), index).unwrap();
    // More segments than one page of the range holds.
    let segments = 600;
    for (key, upload, epoch, record, fault) in [
        (
            segment_key(1, 1),
            &completing,
            1,
            segment_key(1, 1),
            "Undecodable",
        ),
        (
            segment_key(1, segments - 1),
            &completing,
            1,
            segment_key(1, segments - 1),
            "Undecodable",
        ),
        (
            segment_key(0, 0),
            &aborting,
            0,
            segment_key(0, 0),
            "NoDeleter",
        ),
        (
            parts.0.clone(),
            &completing,
            1,
            segment_key(1, 0),
            "ChunkInNoPart",
        ),
        (deleter.clone(), &aborting, 0, deleter, "Undecodable"),
    ] {
        let segments = (0..segments)
            .zip(chunks.iter().cycle())
            .map(|(i, c)| segment(&group(epoch), i, c));
        let case = restored(key.clone())
            .row(upload.clone())
            .row(parts.clone())
            .rows(segments);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.reports(&format!("record: {:?}, fault: {fault}", name(&record)));
        outcome.left(&key);
    }
}

/// The restore-fence record is the one the pass stops at: with no generation to follow it opens
/// none, and writes nothing at all.
async fn restore_stops_at_its_fence(stands: Stands) {
    let key = MPUFENCE_KEY.to_vec();
    let case = restored(key.clone()).rows([1, 2, 3].map(|n| session(n, OPEN)));
    let outcome = case.same_as_undecodable(stands).await;

    assert_eq!(outcome.answers, ["failed"]);
    assert_eq!(outcome.events_of("fence-generation-fault").len(), 1);
    assert_eq!(outcome.rows.len(), case.rows.len() + 1, "nothing written");
    outcome.fenced(1, false);
    outcome.left(&key);
}

on_both_stores![
    restore_marks_nothing_over_an_unread_record,
    restore_holds_a_leased_chunk,
    restore_holds_an_owned_chunk_whole,
    restore_leaves_a_mark,
    restore_passes_a_session,
    restore_names_an_attempt,
    restore_stops_at_its_fence,
];

// ─────────────────────────────── the reaper ───────────────────────────────

/// Three uploads abandoned long ago, each with a slot, a part summary and an owned entry, and the
/// ledger that admitted them.
fn abandoned(key: Vec<u8>) -> Case {
    let mut case = Case::damaging(key).row(ledger(3)).calling([Call::Reap]);
    for n in [1, 2, 3] {
        case = case
            .row(session_created(n, OPEN, IDLE))
            .rows([0, 1, 2].map(|index| slot(n, index)))
            .rows([1, 2, 3].map(|number| summary(n, number)));
    }
    case
}

/// An upload whose session record, or any record it is judged by, cannot be read is held and
/// named; the abandoned ones on both sides, in the same page, are fenced.
async fn the_reaper_holds_an_upload(stands: Stands) {
    let (owned_key, _) = owned(2, &chunk(0x72, [1, 2, 3]));
    for key in [
        mpu_key(&upload(2)),
        slot(2, 1).0,
        summary(2, 2).0,
        owned_key,
    ] {
        let outcome = abandoned(key.clone()).same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        let session = mpu_key(&upload(2));
        outcome.names_only("reaper-session-held", "key", &session);
        for (n, fenced) in [(1, true), (2, false), (3, true)] {
            outcome.fenced(n, fenced);
        }
        outcome.left(&key);
    }
}

/// A session record damaged between the reaper's read of it and its fence is one that moved: the
/// fence is lost, not held, the uploads on both sides are fenced, and the pass that reads the record
/// next judges what it holds.
async fn the_reaper_loses_an_upload_damaged_under_its_fence(stands: Stands) {
    let key = mpu_key(&upload(2));
    let case = abandoned(key.clone()).landing_under_a_pass();
    let outcome = case.same_as_undecodable(stands).await;

    assert_eq!(outcome.counter("reaper_fences_lost"), 1);
    assert_eq!(outcome.counter("reaper_sessions_held"), 0);
    assert_eq!(outcome.events_of("reaper-session-held").len(), 0);
    for (n, fenced) in [(1, true), (2, false), (3, true)] {
        outcome.fenced(n, fenced);
    }
    outcome.left(&key);

    let again = case.calling([Call::Reap]).same_as_undecodable(stands).await;
    again.names_only("reaper-session-held", "key", &key);
}

/// Under a ledger it cannot read the reaper judges no upload, and says why.
async fn the_reaper_refuses_a_ledger(stands: Stands) {
    let key = MPUCTL_KEY.to_vec();
    let outcome = abandoned(key.clone()).same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    assert_eq!(outcome.events_of("reaper-profile-mismatch").len(), 1);
    for n in [1, 2, 3] {
        outcome.fenced(n, false);
    }
    outcome.left(&key);
}

/// What the reaper only looks for is there, whatever it holds: a session beside no ledger refuses
/// the pass, and one past what a pass judges leaves the lap unfinished.
async fn the_reaper_finds_an_upload(stands: Stands) {
    let unadmitted = Case::damaging(mpu_key(&upload(1))).calling([Call::Reap]);
    let outcome = unadmitted.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    assert_eq!(outcome.events_of("reaper-profile-mismatch").len(), 1);

    let judged = SESSIONS_PER_PASS as u64;
    let key = mpu_key(&upload(judged + 1));
    let full = Case::damaging(key.clone())
        .row(ledger(judged + 1))
        .rows((1..=judged).map(|n| session(n, OPEN)))
        .calling([Call::Reap]);
    let outcome = full.same_as_undecodable(stands).await;
    assert_eq!(outcome.events_of("reaper-session-held").len(), 0);
    let place = outcome.value(REAPER_CURSOR_KEY).expect("a place to resume");
    assert!(place.contains(upload(judged).as_str()), "{place}");
}

/// The reaper's place in the listing: one it cannot use restarts the walk from the head, holds
/// nothing, and is replaced.
async fn the_reaper_replaces_its_cursor(stands: Stands) {
    let key = REAPER_CURSOR_KEY.to_vec();
    let case = abandoned(key.clone()).calling([Call::Reap]);
    let outcome = case.same_as_undecodable(stands).await;

    for n in [1, 2, 3] {
        outcome.fenced(n, true);
    }
    assert_eq!(outcome.events_of("unusable-reaper-cursor").len(), 1, "once");
    assert_eq!(outcome.events_of("reaper-session-held").len(), 0);
    assert_eq!(outcome.value(&key), Some(""), "back at the head");
}

on_both_stores![
    the_reaper_holds_an_upload,
    the_reaper_loses_an_upload_damaged_under_its_fence,
    the_reaper_refuses_a_ledger,
    the_reaper_finds_an_upload,
    the_reaper_replaces_its_cursor,
];

// ─────────────────────────────── the retirement ledger ───────────────────────────────

/// The published parts of uploads 1, 2 and 3, each owed the delete of its records.
fn published(key: Vec<u8>) -> Case {
    let mut case = Case::damaging(key);
    for n in [1, 2, 3] {
        case = case
            .row(staged_part(n, &[chunk(0x70 + ChunkId::from(n), [1, 2, 3])]))
            .row(summary(n, 1))
            .row(published_records(n));
    }
    case
}

fn published_records(n: u64) -> Row {
    obligation(RetireMode::Records, &owed_by(n, 1), r#"{"parts":[[1,1]]}"#)
}

impl Outcome {
    /// The records obligation of each of [`published`]'s uploads `drained` is gone, and what it
    /// owed with it.
    #[track_caller]
    fn published_drained(&self, drained: [bool; 3]) {
        for (n, drained) in (1..).zip(drained) {
            for (key, _) in [staged_part(n, &[]), summary(n, 1), published_records(n)] {
                let kept = self.value(&key).is_some();
                assert_eq!(kept, !drained, "upload {n}: {}", name(&key));
            }
        }
    }

    /// Exactly one obligation was held: the one at `key`, over `subject` in `field`.
    #[track_caller]
    fn held_over(&self, key: &[u8], field: &str, subject: &[u8]) {
        self.names_only("retire-obligation-held", "key", key);
        self.names_only("retire-obligation-held", field, subject);
    }
}

/// An obligation that cannot be read is held; the ones on both sides are drained, by the walk and
/// by the gateway's drain of its own publication.
async fn the_drain_holds_an_obligation(stands: Stands) {
    let (key, _) = published_records(2);
    let outcome = published(key.clone()).calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("retire-obligation-held", "key", &key);
    outcome.published_drained([true, false, true]);
    outcome.left(&key);

    let chunks = [chunk(0x72, [1, 2, 3])];
    let owed = obligation(RetireMode::Bytes, &owed_by(2, 2), r#"{"session":true}"#);
    let case = published(key.clone())
        .row(owed.clone())
        .rows(positions(&chunks[0]).into_iter().map(marked))
        .calling([Call::DrainPublication(2, None)]);
    let outcome = case.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("retire-obligation-held", "key", &key);
    assert_eq!(outcome.value(&owed.0), None, "the upload's other one");
    outcome.left(&key);

    // One damaged under its own drain, and one a superseded version owes, read by its key.
    let under_its_drain = published(key.clone()).landing_under_a_pass();
    let version = retire_key(RetireMode::Bytes, &generation(9));
    let of_a_version = Case::damaging(version);
    for (case, call) in [
        (under_its_drain, REPAIR),
        (of_a_version, Call::DrainPublication(2, Some((9, 1)))),
    ] {
        let key = case.key.clone();
        let outcome = case.calling([call]).same_as_undecodable(stands).await;
        outcome.answered(0, Reconciled::Blocked);
        outcome.names_only("retire-obligation-held", "key", &key);
        outcome.left(&key);
    }
}

/// Either walk's place in the ledger: one it cannot use restarts it from the head and is replaced.
async fn the_drain_replaces_its_cursor(stands: Stands) {
    let whole = published(LEDGER_CURSOR_KEY.to_vec()).calling([REPAIR, REPAIR]);
    // No ledger beside an upload: the reaper refuses, and the records drain alone.
    let alone = published(RECORDS_CURSOR_KEY.to_vec())
        .row(session(9, OPEN))
        .calling([Call::Reap, Call::Reap]);
    for case in [whole, alone] {
        let outcome = case.same_as_undecodable(stands).await;

        outcome.published_drained([true; 3]);
        assert_eq!(outcome.value(&case.key), Some(""), "back at the head");
        assert_eq!(outcome.events_of("unusable-retire-cursor").len(), 1, "once");
    }
}

/// A segment is deleted by its key, whatever it holds, in the middle of a page or alone after a
/// short one: the group goes whole, and its obligation with it. One left below the obligation's
/// cursor is found there.
async fn the_drain_deletes_a_segment(stands: Stands) {
    let group = segment_group(2, 1);
    let segments = [0, 1, 2].map(|i| segment(&group, i, &chunk(0x70, [1, 2, 3])));
    let owing = |at: &str| {
        let payload = format!("{{\"seg\":{}{at}}}", group_json(&group));
        obligation(RetireMode::Records, &owed_by(2, 1), &payload)
    };
    let owed = owing("");
    for (damaged, page) in [(1, usize::MAX), (2, 2)] {
        let case = Case {
            page,
            ..Case::damaging(segments[damaged].0.clone())
        };
        let case = case
            .rows(segments.clone())
            .row(owed.clone())
            .calling([REPAIR, REPAIR]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Changed);
        for (key, _) in segments.iter().chain([&owed]) {
            assert_eq!(outcome.value(key), None, "{}", name(key));
        }
    }

    let key = segments[0].0.clone();
    let past = owing(r#","cursor":{"component":"seg","entry":1}"#);
    let case = Case::damaging(key.clone())
        .row(past.clone())
        .calling([REPAIR]);
    let outcome = case.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("retire-obligation-held", "key", &past.0);
    outcome.left(&key);
}

/// A mark that cannot be read holds its own fragment and no obligation: the one owing its position
/// is drained with the obligations on both sides, every other position it owes is marked, and it
/// leaves the grace that fragment is owed on record beside the mark.
async fn the_drain_goes_on_past_a_mark(stands: Stands) {
    let chunks = [0x71, 0x72, 0x73].map(|id| chunk(id, [1, 2, 3]));
    let damaged = (2, frag(0x72, 1));
    let key = orphan_key(damaged.0, damaged.1);
    let inodes: [InodeId; 3] = [8, 9, 95];
    let case = Case::damaging(key.clone())
        .rows(
            (0..)
                .zip(inodes)
                .map(|(i, inode): (usize, _)| superseded(inode, &chunks[i..=i])),
        )
        .calling([REPAIR, REPAIR]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Changed);
    outcome.answered(1, Reconciled::Satisfied);
    assert!(outcome.events_of("retire-obligation-held").is_empty());
    for owed in inodes.map(|inode| retire_key(RetireMode::Bytes, &generation(inode))) {
        assert_eq!(outcome.value(&owed), None, "{}", name(&owed));
    }
    let marked = |(dserver, frag)| outcome.value(&orphan_key(dserver, frag));
    let other = marked((1, frag(0x72, 0))).expect("the drain's own mark");
    for at in chunks
        .iter()
        .flat_map(positions)
        .filter(|&at| at != damaged)
    {
        assert!(marked(at).is_some(), "{at:?}");
    }
    assert_eq!(
        outcome.value(&vacated_key(damaged.0, damaged.1)),
        Some(other)
    );
    outcome.left(&key);
}

/// A record that lists what an obligation has to mark, and cannot be read, holds the obligation
/// there: what precedes it is marked and gone, what follows it stays.
async fn the_drain_holds_at_a_record(stands: Stands) {
    let chunks = [0x71, 0x72, 0x73].map(|id| chunk(id, [1, 2, 3]));
    let one = |i: usize| from_ref(&chunks[i]);
    let parts = [0, 1, 2].map(|i| numbered_part(2, i as u32 + 1, one(i)));
    let group = segment_group(2, 1);
    let segments = [0, 1, 2].map(|i| segment(&group, i as u32, &chunks[i]));
    let segmented = format!(
        "{{\"generation\":{{\"inode\":9,\"version\":1,\"segments\":{}}}}}",
        group_json(&group)
    );
    let bytes = RetireMode::Bytes;
    for (records, owed) in [
        (
            &parts,
            obligation(bytes, &owed_by(2, 1), r#"{"session":true,"parts":"all"}"#),
        ),
        (
            &parts,
            obligation(bytes, &owed_by(2, 1), r#"{"parts":[[1,3]]}"#),
        ),
        (&segments, obligation(bytes, &generation(9), &segmented)),
    ] {
        let key = records[1].0.clone();
        let case = Case::damaging(key.clone())
            .rows(records.clone())
            .row(owed.clone())
            .calling([REPAIR, REPAIR, REPAIR]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(2, Reconciled::Blocked);
        outcome.held_over(&owed.0, "record", &key);
        assert_eq!(outcome.value(&records[0].0), None, "{}", name(&key));
        outcome.left(&key);
        assert!(outcome.value(&records[2].0).is_some(), "{}", name(&key));
        assert!(outcome.value(&owed.0).is_some(), "{}", name(&key));
    }
}

/// While the obligation that deletes an attempt's segments cannot be read, it may owe them: the
/// parts are marked and stay.
async fn the_drain_keeps_parts_before_unread_segments(stands: Stands) {
    let key = retire_key(RetireMode::Records, &owed_by(2, 1));
    let object = chunk(0x72, [1, 2, 3]);
    let part = staged_part(2, from_ref(&object));
    let case = Case::damaging(key.clone())
        .row(part.clone())
        .row(obligation(
            RetireMode::Bytes,
            &owed_by(2, 1),
            r#"{"session":true,"parts":"all"}"#,
        ))
        .calling([REPAIR, REPAIR, REPAIR]);
    let outcome = case.same_as_undecodable(stands).await;

    assert!(outcome.value(&part.0).is_some(), "the part stays");
    for (dserver, frag) in positions(&object) {
        assert!(outcome.value(&orphan_key(dserver, frag)).is_some());
    }
    outcome.names_only("retire-obligation-held", "key", &key);
}

/// An upload whose session record cannot be read has no walk to empty its owned range, and is not
/// known to be aborting: its obligation is held while an owned entry is left, whatever that holds,
/// and its part of an untrusted placement is not retired by chunk id.
async fn the_drain_holds_what_an_unread_upload_owes(stands: Stands) {
    let entry = owned(2, &chunk(0x72, [1, 2, 3]));
    let session_key = mpu_key(&upload(2));
    let owed = obligation(RetireMode::Bytes, &owed_by(2, 1), r#"{"session":true}"#);
    for (key, state) in [(&session_key, OPEN), (&entry.0, OPEN)] {
        let case = Case::damaging(key.clone())
            .row(session(2, state))
            .row(entry.clone())
            .row(owed.clone())
            .calling([REPAIR]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        outcome.held_over(&owed.0, "record", &entry.0);
        assert!(outcome.value(&owed.0).is_some());
        outcome.left(key);
    }

    let mut short = chunk(0x73, [1, 2, 3]);
    short.placement.pop();
    let part = staged_part(2, &[short]);
    let owed = obligation(RetireMode::Bytes, &owed_by(2, 1), r#"{"parts":[[1,1]]}"#);
    let case = Case::damaging(session_key.clone())
        .row(session(2, ABORTING))
        .row(part.clone())
        .row(owed.clone())
        .stray((1, frag(0x73, 0)))
        .calling([REPAIR]);
    let outcome = case.same_as_undecodable(stands).await;
    outcome.held_over(&owed.0, "record", &part.0);
    assert_eq!(outcome.value(&orphan_key(1, frag(0x73, 0))), None);
}

on_both_stores![
    the_drain_holds_an_obligation,
    the_drain_replaces_its_cursor,
    the_drain_deletes_a_segment,
    the_drain_goes_on_past_a_mark,
    the_drain_holds_at_a_record,
    the_drain_keeps_parts_before_unread_segments,
    the_drain_holds_what_an_unread_upload_owes,
];

// ─────────────────────────────── ended uploads ───────────────────────────────

/// Uploads 1, 2 and 3, each in `state` with a staged entry of its own, a slot, and the ledger that
/// admitted them.
fn ended(key: Vec<u8>, state: &str) -> Case {
    let mut case = Case::damaging(key).row(ledger(3));
    for n in [1, 2, 3] {
        let chunk = staged_chunk(n);
        case = case
            .row(session(n, state))
            .row(owned(n, &chunk))
            .on_disk(&chunk)
            .rows([0, 1, 2].map(|index| slot(n, index)));
    }
    case
}

fn staged_chunk(n: u64) -> ChunkRef {
    chunk(0x70 + ChunkId::from(n), [1, 2, 3])
}

impl Outcome {
    /// Upload `n` of [`ended`] is gone, its staged bytes marked for GC, or its record is there.
    #[track_caller]
    fn upload_gone(&self, n: u64, gone: bool) {
        let id = upload(n);
        let left: Vec<_> = self
            .rows
            .keys()
            .filter(|key| key.contains(id.as_str()))
            .collect();
        if !gone {
            assert!(self.value(&mpu_key(&id)).is_some(), "upload {n}: {left:?}");
            return;
        }
        assert!(left.is_empty(), "upload {n} left {left:?}");
        for (dserver, frag) in positions(&staged_chunk(n)) {
            let mark = self.value(&orphan_key(dserver, frag));
            assert!(mark.is_some(), "upload {n}: {dserver} {frag:?}");
        }
    }
}

/// An upload whose session record cannot be read is held; the aborted ones on both sides end.
async fn the_session_leg_holds_an_upload(stands: Stands) {
    let key = mpu_key(&upload(2));
    let case = ended(key.clone(), ABORTING).calling([REPAIR]);
    let outcome = case.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("retire-session-held", "key", &key);
    for (n, gone) in [(1, true), (2, false), (3, true)] {
        outcome.upload_gone(n, gone);
    }
    outcome.left(&key);
}

/// Where an aborted upload's owned walk keeps its place, and its bookmark: one it cannot use
/// restarts it from the head and goes, and the upload ends.
async fn the_owned_walk_replaces_its_place(stands: Stands) {
    for (kind, reason) in [
        ("owned-scan", "unusable-owned-walk-position"),
        ("owned-walk", "unusable-owned-walk-bookmark"),
    ] {
        let key = format!("custodian:{kind}:{}", upload(2)).into_bytes();
        let outcome = ended(key, ABORTING).calling([REPAIR]);
        let outcome = outcome.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Changed);
        assert_eq!(outcome.events_of(reason).len(), 1, "once");
        for n in [1, 2, 3] {
            outcome.upload_gone(n, true);
        }
    }
}

/// Owned entries the walk can only hold are passed, so that those after them are reached, and one
/// more it cannot read is an entry like any other wherever the walk meets it: following a full page
/// of them, or back at the head when nothing is left after the walk's place.
async fn the_owned_walk_passes_what_it_holds(stands: Stands) {
    let entry = |number| sidx_key(&upload(2), part(number), 0x72);
    let place = format!("custodian:owned-scan:{}", upload(2)).into_bytes();
    let page = 16;
    let held = |numbers: std::ops::RangeInclusive<u32>| {
        numbers.map(move |number| (entry(number), Bytes::from_static(b"no entry")))
    };
    // On a fleet missing a server, an entry that places nothing is held for the rest of it.
    let visit = Call::Repair { down: vec![5] };
    let following = Case::damaging(entry(page + 1)).rows(held(1..=page));
    let wrapping = Case::damaging(entry(1))
        .rows(held(2..=page))
        .row((place.clone(), Bytes::from(entry(page))));
    for (case, passed) in [(following, page), (wrapping, page)] {
        let key = case.key.clone();
        let case = case.row(session(2, ABORTING)).calling([visit.clone()]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        let held = outcome.events_of("retire-session-held").len();
        assert_eq!(held, passed as usize, "{}", name(&key));
        outcome.left(&key);
    }
}

/// An aborted upload's owned entry that cannot be read is retired by the chunk its key names: on a
/// pass that sees the whole fleet every fragment of it listed is marked, off its placement too,
/// and the upload ends. On a short fleet, and for a published upload, it is held.
async fn the_owned_walk_retires_an_entry_by_its_chunk(stands: Stands) {
    let damaged = staged_chunk(2);
    let (key, _) = owned(2, &damaged);
    let off_placement = (4, frag(damaged.id, 0));
    let aborted = ended(key.clone(), ABORTING).stray(off_placement);

    let outcome = aborted.clone().calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Changed);
    for n in [1, 2, 3] {
        outcome.upload_gone(n, true);
    }
    let mark = outcome.value(&orphan_key(off_placement.0, off_placement.1));
    assert!(mark.is_some(), "the fragment off its placement");

    let completed = format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\
         \"etag\":\"{}-1\",\"completed_at_millis\":950,\"complete_fingerprint\":\"{}\"}}}}",
        "ab".repeat(32),
        "cd".repeat(32)
    );
    let published = ended(key.clone(), &completed).stray(off_placement);
    let short_fleet = Call::Repair { down: vec![5] };
    for case in [aborted.calling([short_fleet]), published.calling([REPAIR])] {
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        outcome.names_only("retire-session-held", "record", &key);
        outcome.upload_gone(2, false);
        outcome.left(&key);
        for (dserver, frag) in positions(&damaged).into_iter().chain([off_placement]) {
            assert_eq!(outcome.value(&orphan_key(dserver, frag)), None);
        }
        for (dserver, frag) in positions(&staged_chunk(1)) {
            assert!(outcome.value(&orphan_key(dserver, frag)).is_some());
        }
    }
}

/// A refused owned entry is deleted under the session record the step read, for want of its own
/// bytes: only while the upload is still past `Open` is the entry there the one the step read. So a
/// session record that is `Open` again by the time of the delete keeps it. An entry whose bytes were
/// read is held to those instead, so this is the refusing store's alone.
#[tokio::test]
async fn an_unread_owned_entry_outlives_a_session_that_changed() {
    let (key, _) = owned(2, &staged_chunk(2));
    let (session, open) = session(2, OPEN);
    let reopened = WriteBatch::new().put(session.clone(), open.clone());
    let case = ended(key.clone(), ABORTING)
        .overtaken_at(&key, reopened)
        .calling([REPAIR]);
    let outcome = case.run(Stands::Refused).await;

    outcome.answers_ok(0);
    outcome.left(&key);
    assert_eq!(outcome.value(&session), Some(without_draws(&open).as_str()));
    outcome.upload_gone(1, true);
}

/// A slot is deleted by its key, whatever it holds: the upload ends.
async fn the_session_leg_deletes_a_slot(stands: Stands) {
    let outcome = ended(slot(2, 1).0, ABORTING).calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Changed);
    for n in [1, 2, 3] {
        outcome.upload_gone(n, true);
    }
}

/// With no ledger to release its admission from, no upload ends.
async fn the_session_leg_holds_over_a_ledger(stands: Stands) {
    let key = MPUCTL_KEY.to_vec();
    let outcome = ended(key.clone(), ABORTING).calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Blocked);
    assert_eq!(outcome.events_of("retire-session-held").len(), 3);
    for n in [1, 2, 3] {
        outcome.upload_gone(n, false);
    }
    outcome.left(&key);
}

/// An aborted upload ends after what it owes has gone, whatever the obligation holds; a segment
/// left under its nonce, whatever it holds, keeps the marker that reserves the nonce.
async fn the_session_leg_ends_an_upload_after_its_records(stands: Stands) {
    let owed = retire_key(RetireMode::Bytes, &owed_by(2, 1));
    let outcome = ended(owed.clone(), ABORTING).calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    outcome.names_only("retire-obligation-held", "key", &owed);
    for (n, gone) in [(1, true), (2, false), (3, true)] {
        outcome.upload_gone(n, gone);
    }
    outcome.left(&owed);

    let nonces = [1, 2, 3].map(|n| segment_group(n, 1));
    let reserved = nonces.each_ref().map(|group| seggrp_key(group.nonce()));
    let segment = seg_key(&nonces[1], 0).unwrap();
    let outcome = ended(segment.clone(), ABORTING)
        .rows(
            reserved
                .iter()
                .map(|key| (key.clone(), Bytes::from_static(b"1"))),
        )
        .calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Changed);
    for n in [1, 2, 3] {
        outcome.upload_gone(n, true);
    }
    let kept = reserved.map(|key| outcome.value(&key).is_some());
    assert_eq!(kept, [false, true, false]);
    outcome.left(&segment);
}

/// A session record damaged under the writes that end its upload is judged again as it stands, and
/// held: under the delete of the record, after a batch of slots that went before it, and beside a
/// ledger that is not there.
async fn the_session_leg_judges_a_damaged_upload_again(stands: Stands) {
    let key = mpu_key(&upload(2));
    let under = |case: Case| case.landing_under_a_pass().calling([REPAIR]);
    let ending = ended(key.clone(), ABORTING);
    let slots = ending.clone().rows((3..20).map(|index| slot(2, index)));
    let mut unadmitted = ending.clone();
    unadmitted.rows.retain(|(key, _)| key != MPUCTL_KEY);
    for (case, beside) in [(ending, true), (slots, true), (unadmitted, false)] {
        let outcome = under(case).same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        let undecodable = |event: &&&Event| {
            event.get("hold").map(String::as_str) == Some("undecodable")
                && event.get("key") == Some(&name(&key))
        };
        let held = outcome.events_of("retire-session-held");
        assert_eq!(held.iter().filter(undecodable).count(), 1, "{held:?}");
        outcome.upload_gone(1, beside);
        outcome.upload_gone(3, beside);
        outcome.left(&key);
    }
}

on_both_stores![
    the_session_leg_holds_an_upload,
    the_session_leg_ends_an_upload_after_its_records,
    the_session_leg_judges_a_damaged_upload_again,
    the_owned_walk_passes_what_it_holds,
    the_owned_walk_replaces_its_place,
    the_owned_walk_retires_an_entry_by_its_chunk,
    the_session_leg_deletes_a_slot,
    the_session_leg_holds_over_a_ledger,
];

// ─────────────────────────────── the orphan-identity lap ───────────────────────────────

/// A store no lap has certified: garbage under marks, and two live objects under stale ones, below
/// and above every damaged key.
fn uncertified(key: Vec<u8>) -> Case {
    let live = [live(), chunk(0x5a, [1, 2, 3])];
    beside_garbage(key)
        .uncertified()
        .object(30, &live[1])
        .rows(live.iter().flat_map(positions).map(marked))
}

impl Outcome {
    /// The lap certified, having dropped every stale mark of [`uncertified`]; or it dropped none
    /// and certified nothing. No lap record is left either way: a lap of one window ends with its
    /// pass.
    #[track_caller]
    fn certified(&self, certified: bool) {
        let marker = format!("fence=none certified_at={T0}");
        let stored = self.value(MARKER_KEY);
        assert_eq!(stored == Some(marker.as_str()), certified, "{stored:?}");
        for (dserver, frag) in [live(), chunk(0x5a, [1, 2, 3])].iter().flat_map(positions) {
            let mark = self.value(&orphan_key(dserver, frag));
            assert_eq!(mark.is_none(), certified, "{dserver} {frag:?}");
        }
        assert_eq!(self.value(LAP_KEY), None);
    }
}

/// A lap record or a marker the lap cannot read, or both, are replaced by a lap from the head: it
/// certifies, and GC's gate opens a grace later.
async fn a_lap_replaces_its_own_records(stands: Stands) {
    let both = Case {
        also: Some(LAP_KEY.to_vec()),
        ..uncertified(MARKER_KEY.to_vec())
    };
    for (case, restarted) in [
        (uncertified(LAP_KEY.to_vec()), 1),
        (uncertified(MARKER_KEY.to_vec()), 0),
        (both, 1),
    ] {
        let case = case.calling([REPAIR, Call::Wait(GRACE), Call::Gc]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Changed);
        outcome.certified(true);
        assert_eq!(outcome.events_of("lap-restarted").len(), restarted);
        outcome.garbage_reclaimed(true);
    }
}

/// A mark the lap cannot read is left, and is no reason not to certify the rest. So is one on a
/// live position that is damaged under the drop of it.
async fn a_lap_leaves_a_mark(stands: Stands) {
    let key = orphan_key(3, frag(0x40, 0));
    let outcome = uncertified(key.clone()).calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;

    outcome.answered(0, Reconciled::Changed);
    outcome.certified(true);
    outcome.left(&key);

    let live = positions(&live());
    let raced = orphan_key(live[0].0, live[0].1);
    let case = uncertified(raced.clone()).landing_under_a_pass();
    let outcome = case.calling([REPAIR]).same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Changed);
    assert!(outcome.value(MARKER_KEY).is_some(), "certified");
    for &(dserver, frag) in &live[1..] {
        assert_eq!(outcome.value(&orphan_key(dserver, frag)), None);
    }
    outcome.left(&raced);
}

/// An upload's session record names no fragment: whatever it holds, a lap reads the records staged
/// under its key, leaving the marks on them, and certifies when there are none.
async fn a_lap_passes_a_session(stands: Stands) {
    let key = mpu_key(&upload(2));
    let staged = chunk(0x5b, [1, 2, 3]);
    let (part, value) = staged_part(2, from_ref(&staged));
    let marks = positions(&staged).into_iter().map(marked);
    let case = uncertified(key.clone())
        .rows([1, 3].map(|n| session(n, OPEN)))
        .row((part.clone(), value))
        .calling([REPAIR]);

    let outcome = case.clone().rows(marks.clone());
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.names_only("staged-named", "record", &part);
    assert_eq!(outcome.value(MARKER_KEY), None);
    for (mark, _) in marks {
        assert!(outcome.value(&mark).is_some(), "{}", name(&mark));
    }
    outcome.left(&key);

    let outcome = case.same_as_undecodable(stands).await;
    outcome.certified(true);
    outcome.left(&key);
}

/// A record of any class that may name a mark's fragment, and cannot be read, is named and keeps
/// the lap from dropping a mark or certifying: the restore fence, a committed root, a staged part,
/// an owned entry of a marked chunk, an obligation, and a segment one owes.
async fn a_lap_is_not_clean_over_an_unread_record(stands: Stands) {
    let group = segment_group(2, 1);
    let segments = [0, 1, 2].map(|i| segment(&group, i, &chunk(0x70, [1, 2, 3])));
    let segmented = format!(
        "{{\"generation\":{{\"inode\":9,\"version\":1,\"segments\":{}}}}}",
        group_json(&group)
    );
    for key in [
        MPUFENCE_KEY.to_vec(),
        inode_key(20),
        staged_part(2, &[]).0,
        [
            b"sidx:".as_slice(),
            upload(2).as_str().as_bytes(),
            b":000002:junk",
        ]
        .concat(),
        retire_key(RetireMode::Bytes, &generation(8)),
        segments[1].0.clone(),
    ] {
        let case = uncertified(key.clone())
            .rows([1, 2, 3].map(|n| session(n, OPEN)))
            .rows(segments.clone())
            .row(obligation(RetireMode::Bytes, &generation(9), &segmented))
            .calling([REPAIR]);
        let outcome = case.same_as_undecodable(stands).await;

        outcome.answered(0, Reconciled::Blocked);
        outcome.certified(false);
        let named = |event: &&Event| {
            event["target"] == "wyrd.custodian.orphan_identity.audit"
                && event.get("record") == Some(&name(&key))
        };
        assert_eq!(
            outcome.events.iter().filter(named).count(),
            1,
            "{}",
            name(&key)
        );
        outcome.left(&key);
    }

    let marked_chunk = live();
    let (key, _) = owned(2, &marked_chunk);
    let outcome = uncertified(key.clone())
        .row(session(2, OPEN))
        .calling([REPAIR]);
    let outcome = outcome.same_as_undecodable(stands).await;
    outcome.answered(0, Reconciled::Blocked);
    assert_eq!(outcome.value(MARKER_KEY), None);
    for (dserver, frag) in positions(&marked_chunk) {
        assert!(outcome.value(&orphan_key(dserver, frag)).is_some());
    }
}

on_both_stores![
    a_lap_replaces_its_own_records,
    a_lap_leaves_a_mark,
    a_lap_passes_a_session,
    a_lap_is_not_clean_over_an_unread_record,
];
