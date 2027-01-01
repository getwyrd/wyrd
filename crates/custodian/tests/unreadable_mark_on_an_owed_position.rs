//! A mark nobody can read holds back its own fragment and nothing else, when a removed object's
//! retirement comes to the position under it (#1181).
//!
//! An object of 504 or 600 fragments is written, published and removed by the production writers,
//! with the orphan-identity marker certified by the production cleanup, so the removal is routed: it
//! leaves a `retire:bytes:` obligation, and `reconcile_step` drains that. One position the
//! obligation names already carries a mark that does not decode, or one over the 100,000 bytes a
//! store returns, which it refuses ([`Damage`]).
//!
//! * **(a)** After a delete, an overwrite and a Complete that replaces the object, flat and
//!   segmented, the drain finishes within [`PASSES`] passes and holds nothing. Every other fragment
//!   is kept to the last millisecond of its grace, counted from the drain, and is gone after it.
//! * **(b)** Under `ExpiredPendingPolicy::Reclaim`, the garbage of an unrelated expired lease waits
//!   while the obligation is present, and is reclaimed once that is gone.
//! * **(c)** The damaged mark stays byte for byte and its fragment is kept, here for twenty graces,
//!   and every GC pass names the mark.
//! * **(d)** Once an operator clears the mark, or puts an old one in its place ([`Repair`]), in the
//!   middle of the grace or long after it, the fragment is kept for what is left of a whole grace
//!   counted from the drain, and is then reclaimed. The store ends with exactly the rows the same
//!   removal leaves where no mark was ever damaged.
//!
//! **Races** (`r_*`, over a delete). The drain answers for the position in two commits: the first
//! claims it, and states no grace; the second records the grace. The operator's repair lands before
//! or after either ([`Point`]), and then no GC pass runs, or a whole one, or one that is stopped
//! where it is about to delete the fragment and goes on only after the drain's next passes; and the
//! drain's own pass goes on, or dies there and leaves the rest to a later one. Under all of that no
//! fragment is ever deleted while a mark or a record at its position says its grace is running,
//! which [`Server::delete_fragment`] checks at every delete here. The fragment gets the whole grace,
//! but where the repair let GC decide its reclaim before the drain had put any grace on record:
//! [`Race::taken`] lists those cases. The flat object's races also run beside a settlement record
//! nobody can read, which the operator clears with the repair, so that only what the drain left under
//! the second key stands between GC and the fragment.
//!
//! **Damaged settlement records** (`s_*`, over a delete). The record beside the mark is one nobody
//! can read either: from the start, for either shape, or, for a segmented object, because the
//! drain's own is damaged between two steps, at a position the next step reads again. Every repair of
//! the mark runs against both, at once, so that the drain meets it, or twenty graces later; and the
//! damaged record is cleared as soon as the drain is done, or last of all. The drain finishes, the
//! fragment is kept until the last of the two is gone and for no less than the whole grace, and the
//! damaged record is never rewritten and GC names it. When neither of the two records a
//! position has can be read, the obligation is held, and named, until an operator repairs one of the
//! three.
//!
//! **Beyond one mark** (`t_*`): another obligation that is held for good keeps no repaired position's
//! fragment, and an object with every one of its marks damaged is drained too.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, Once};
use std::task::Poll;

use async_trait::async_trait;
use bytes::Bytes;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self as md, decode_orphan_mark, encode_orphan_mark, orphan_key, ChunkRef, EcScheme, InodeId,
    InodeRecord, OrphanMark, PendingEntry, SegmentNonce,
};
use wyrd_core::multipart::complete::{
    complete_upload, CompleteRequest, NamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::{
    part_key, psum_key, retire_key, Budget, CompleteOutcome, CreateOutcome, Digest, PartNumber,
    PartSummary, RetireMode, RetireToken, UploadId, WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_core::write::{commit_create, commit_overwrite, intent, plan_write, release, WritePlan};
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::orphan_identity::MARKER_KEY;
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReaperContext,
    ReaperPolicy, ReconstructionContext,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    OversizedValue, Result as StoreResult, ScanPage, ValueCeilingExceeded, WriteBatch,
};

/// The value ceiling, spelled out so that a change to the shipped constant fails here.
const CEILING: usize = 100_000;
const _: () = assert!(CEILING == wyrd_traits::MAX_VALUE_BYTES);
/// The most operations, and the most bytes, one batch may carry, spelled out.
const BATCH: (usize, usize) = (500, 5_000_000);

/// When the object is written and removed.
const T0: u64 = 10_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// When the drain begins: the removal's own instant is more than a grace ago.
const DRAIN: u64 = T0 + 2 * GRACE;
/// Long after the drain.
const LATE: u64 = DRAIN + 20 * GRACE;
/// When a case's store is compared with one where no mark was damaged.
const END: u64 = LATE + 5 * GRACE;
/// The passes a drain gets to finish an obligation: an undamaged one of this size takes four.
const PASSES: usize = 6;

const BUCKET: &str = "photos";
const OBJECT: &str = "photos/object";
const INODE: InodeId = 11;
/// The chunk of an unrelated write whose lease ran out.
const GARBAGE: ChunkId = 90_000;

type Row = (Vec<u8>, Bytes);
type Position = (DServerId, FragmentId);
/// A store's rows, as text.
type Rows = BTreeMap<String, String>;

// ─────────────────────────────── a pass, stopped where a case acts ───────────────────────────────

/// Where a pass is stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stops {
    Never,
    /// Before each commit, and after it.
    AtCommits,
    /// Before each delete of a fragment.
    AtDeletes,
}

/// Where it has stopped.
enum Stop {
    Committing(WriteBatch),
    Committed(WriteBatch),
    Deleting(Position),
}

/// What one pass's store and D servers share.
struct Seam {
    stops: Stops,
    stopped: Mutex<Option<Stop>>,
}

impl Seam {
    async fn reached(&self, stop: Stop) {
        let at = match stop {
            Stop::Committing(_) | Stop::Committed(_) => Stops::AtCommits,
            Stop::Deleting(_) => Stops::AtDeletes,
        };
        if self.stops != at {
            return;
        }
        let mut stop = Some(stop);
        poll_fn(|_| match stop.take() {
            None => Poll::Ready(()),
            stop => {
                *self.stopped.lock().unwrap() = stop;
                Poll::Pending
            }
        })
        .await;
    }
}

/// A pass under way. Dropped, it is a custodian that died there.
struct Pass {
    seam: Arc<Seam>,
    running: Pin<Box<dyn Future<Output = ()>>>,
    over: bool,
}

impl Pass {
    /// Run on to the next stop, or to the end.
    async fn step(&mut self) -> Option<Stop> {
        if self.over {
            return None;
        }
        let stop = poll_fn(|cx| match self.running.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => match self.seam.stopped.lock().unwrap().take() {
                Some(stop) => Poll::Ready(Some(stop)),
                None => Poll::Pending,
            },
        })
        .await;
        self.over = stop.is_none();
        stop
    }

    /// Run on to such a stop; whether there is one before the end.
    async fn run_to(&mut self, such: impl Fn(&Stop) -> bool) -> bool {
        while let Some(stop) = self.step().await {
            if such(&stop) {
                return true;
            }
        }
        false
    }

    async fn finish(mut self) {
        while self.step().await.is_some() {}
    }
}

// ─────────────────────────────── the store and the fleet ───────────────────────────────

/// One pass's connection to the store: redb, but that a read which meets a value past the ceiling
/// is refused with the typed error, carrying the read's other rows, whatever redb itself does.
struct Store {
    redb: Arc<RedbMetadataStore>,
    seam: Arc<Seam>,
}

fn refuse_oversized(rows: Vec<Row>, next: Option<Vec<u8>>) -> StoreResult<ScanPage> {
    let (oversized, admissible): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|(_, value)| value.len() > CEILING);
    if oversized.is_empty() {
        return Ok((admissible, next));
    }
    let sized = |(key, value): Row| OversizedValue {
        key,
        bytes: value.len(),
    };
    Err(Box::new(ValueCeilingExceeded {
        ceiling: CEILING,
        oversized: oversized.into_iter().map(sized).collect(),
        admissible,
        next,
    }))
}

/// A step of the drain of a `retire:bytes:` obligation is within both budgets.
fn assert_within_budget(batch: &WriteBatch) {
    let of_a_drain = |key: &[u8]| key.starts_with(b"retire:bytes:");
    let guards = &batch.preconditions;
    if !guards
        .iter()
        .any(|guard| of_a_drain(&guard.key) && guard.expected.is_some())
    {
        return;
    }
    let ops = guards.len() + batch.puts.len() + batch.deletes.len();
    let guarded = guards
        .iter()
        .map(|guard| guard.key.len() + guard.expected.as_ref().map_or(0, Bytes::len));
    let put = batch
        .puts
        .iter()
        .map(|(key, value)| key.len() + value.len());
    let deleted = batch.deletes.iter().map(Vec::len);
    let bytes: usize = guarded.chain(put).chain(deleted).sum();
    assert!(
        ops <= BATCH.0 && bytes <= BATCH.1,
        "{ops} operations, {bytes} bytes"
    );
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        let found = self.redb.get(key).await?;
        let rows = found.map(|value| (key.to_vec(), value));
        let (rows, _) = refuse_oversized(rows.into_iter().collect(), None)?;
        Ok(rows.into_iter().next().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<Row>> {
        let rows = self.redb.scan(prefix).await?;
        refuse_oversized(rows, None).map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        let (rows, next) = self.redb.scan_page(prefix, after, limit).await?;
        refuse_oversized(rows, next)
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        assert_within_budget(&batch);
        self.seam.reached(Stop::Committing(batch.clone())).await;
        let answer = self.redb.commit(batch.clone()).await?;
        if answer == CommitOutcome::Committed {
            self.seam.reached(Stop::Committed(batch)).await;
        }
        Ok(answer)
    }
}

/// Every fragment on the fleet, by the server that holds it.
type Disks = Arc<Mutex<BTreeSet<Position>>>;

/// One D server, in process.
struct Server {
    id: DServerId,
    disks: Disks,
    redb: Arc<RedbMetadataStore>,
    clock: ManualClock,
    seam: Arc<Seam>,
}

#[async_trait]
impl ChunkStore for Server {
    async fn put_fragment(&self, id: FragmentId, _: Bytes, _: Option<u64>) -> StoreResult<()> {
        self.disks.lock().unwrap().insert((self.id, id));
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        let held = self.disks.lock().unwrap().contains(&(self.id, id));
        Ok(held.then(|| Bytes::from_static(b"a fragment")))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let disks = self.disks.lock().unwrap();
        let held = disks.iter().filter(|(dserver, _)| *dserver == self.id);
        Ok(held.map(|&(_, frag)| frag).collect())
    }

    /// Never of a fragment whose grace is running, by any mark or record at its position at this
    /// instant.
    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        let position = (self.id, id);
        self.seam.reached(Stop::Deleting(position)).await;
        let now = self.clock.now_millis();
        for key in [mark(position), record(position), spare(position)] {
            let Ok(Some(value)) = self.redb.get(&key).await else {
                continue;
            };
            if let Some(from) = grace_from(&value) {
                assert!(
                    now >= from + GRACE,
                    "{position:?} deleted {} of {GRACE} ms into the grace `{}` states",
                    now - from,
                    text(&key),
                );
            }
        }
        self.disks.lock().unwrap().remove(&position);
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── one position's rows ───────────────────────────────

fn mark((dserver, frag): Position) -> Vec<u8> {
    orphan_key(dserver, frag)
}

/// The key of the position's settlement record, spelled out: a persisted format.
fn record((dserver, frag): Position) -> Vec<u8> {
    format!("vacated:{dserver}:{}:{}", frag.chunk, frag.index).into_bytes()
}

/// The key of the one the drain writes while the first cannot be read, spelled out too.
fn spare((dserver, frag): Position) -> Vec<u8> {
    format!("vacated-spare:{dserver}:{}:{}", frag.chunk, frag.index).into_bytes()
}

/// The instant the grace `value` states runs from. A `reclaiming` mark states none, nor does the
/// drain's claim.
fn grace_from(value: &[u8]) -> Option<u64> {
    let mark = decode_orphan_mark(value).ok()?;
    (!mark.is_reclaiming()).then(|| mark.orphaned_at_millis())
}

fn text(key: &[u8]) -> String {
    key.escape_ascii().to_string()
}

/// Every fragment position `chunks` names, in the order a drain counts them.
fn positions(chunks: &[ChunkRef]) -> Vec<Position> {
    let of = |chunk: &ChunkRef| {
        let id = chunk.id;
        let at = move |(index, dserver)| (dserver, FragmentId { chunk: id, index });
        chunk.fragments().map(at).collect::<Vec<_>>()
    };
    chunks.iter().flat_map(of).collect()
}

/// Why nobody can read a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Damage {
    /// It does not decode.
    Undecodable,
    /// The store refuses to return it, so no commit can require its bytes.
    Refused,
}

const DAMAGES: [Damage; 2] = [Damage::Undecodable, Damage::Refused];

impl Damage {
    fn value(self) -> Bytes {
        match self {
            Self::Undecodable => Bytes::from_static(b"not a mark"),
            Self::Refused => Bytes::from(vec![b'x'; CEILING + 1]),
        }
    }
}

/// What an operator does about a damaged mark. Every mark put in its place is stamped long before
/// the object was removed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Repair {
    Clears,
    PutsLegacy,
    PutsStructured,
    /// The mark GC leaves over a reclaim it has decided on.
    PutsReclaiming,
}

const REPAIRS: [Repair; 4] = [
    Repair::Clears,
    Repair::PutsLegacy,
    Repair::PutsStructured,
    Repair::PutsReclaiming,
];

impl Repair {
    fn of(self, position: Position) -> WriteBatch {
        let (batch, key) = (WriteBatch::new(), mark(position));
        let old = match self {
            Self::Clears => return batch.delete(key),
            Self::PutsLegacy => OrphanMark::legacy(1_000),
            Self::PutsStructured => OrphanMark::structured(1_000, "g:80:4").unwrap(),
            Self::PutsReclaiming => OrphanMark::legacy(1_000).into_reclaiming(),
        };
        batch.put(key, encode_orphan_mark(&old))
    }
}

// ─────────────────────────────── a removed object ───────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Removal {
    Delete,
    Overwrite,
    /// A multipart Complete that replaces the object.
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Shape {
    /// 56 RS(6,3) chunks in the object's own record: 504 positions.
    Flat,
    /// 200 RS(2,1) chunks in two segments, of 158 and 42: 600 positions.
    Segmented,
}

const SHAPES: [Shape; 2] = [Shape::Flat, Shape::Segmented];

impl Shape {
    /// The position whose mark is damaged, by the drain's count. A step marks 233, so the one that
    /// reaches it is neither the first nor the last. The segmented object's is in the second segment.
    const fn damaged(self) -> usize {
        match self {
            Self::Flat => 300,
            Self::Segmented => 500,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    removal: Removal,
    shape: Shape,
    expired: ExpiredPendingPolicy,
}

impl Case {
    /// The one the races and the damaged records run over.
    const fn delete(shape: Shape) -> Self {
        Self {
            removal: Removal::Delete,
            shape,
            expired: ExpiredPendingPolicy::Reclaim,
        }
    }
}

#[derive(Clone, Copy)]
enum Call {
    /// The reconstruction step the retirement drain runs in, with the reaper's.
    Drain,
    Gc,
}

/// One store, one fleet and one clock, over the object once it has been removed.
struct World {
    redb: Arc<RedbMetadataStore>,
    disks: Disks,
    clock: ManualClock,
    expired: ExpiredPendingPolicy,
    warnings: Warnings,
    /// The key of the obligation the removal left.
    obligation: Vec<u8>,
    /// Every position the removed object had.
    owed: Vec<Position>,
    /// Every one its replacement has.
    replacement: Vec<Position>,
    /// The one whose mark is damaged, unless a case damages more.
    at: Position,
}

/// Create's runtime: one fixed identity, no jitter, no wait.
struct Fixed(Option<(UploadId, SegmentNonce)>);

impl CreateRuntime for Fixed {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        self.0.take().expect("one identity per create")
    }

    fn jitter(&mut self) -> u64 {
        0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// The profile Create installs, and the reaper is sized for.
fn profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    md::decode(json.as_bytes()).expect("a legal profile")
}

/// `count` RS(2,1) chunks from id `first`, on servers 0 to 2.
fn chunks(first: ChunkId, count: u64) -> Vec<ChunkRef> {
    let chunk = |i| ChunkRef {
        id: first + ChunkId::from(i),
        scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
        len: 64,
        placement: vec![0, 1, 2],
    };
    (0..count).map(chunk).collect()
}

impl World {
    /// The object of `case`, removed, `damaged` standing as the mark at the position of its shape
    /// since before the cleanup certified the orphan ledger; the clock at [`DRAIN`].
    async fn removed(case: Case, damaged: Option<Damage>) -> Self {
        let mut world = Self {
            redb: Arc::new(RedbMetadataStore::in_memory().unwrap()),
            disks: Disks::default(),
            clock: ManualClock::new(T0),
            expired: case.expired,
            warnings: Warnings::default(),
            obligation: Vec::new(),
            owed: Vec::new(),
            replacement: Vec::new(),
            at: (0, FragmentId { chunk: 0, index: 0 }),
        };
        let bucket = Bytes::from_static(br#"{"name":"photos","created_at_millis":1}"#);
        let bucket = WriteBatch::new().put(md::bucket_key(BUCKET), bucket);
        world.land(bucket).await;

        world.owed = match case.shape {
            Shape::Flat => {
                let plan = world.staged(10_000, 56, EcScheme::ReedSolomon { k: 6, m: 3 });
                let plan = plan.await;
                let landed = commit_create(&*world.redb, None, 0, OBJECT, INODE, &plan, T0).await;
                assert_eq!(landed.unwrap(), CommitOutcome::Committed);
                release(&*world.redb, &plan).await.unwrap();
                positions(&plan.chunk_refs())
            }
            Shape::Segmented => {
                let parts = [chunks(20_000, 100), chunks(30_000, 100)];
                world.published(1, &parts).await
            }
        };
        world.at = world.owed[case.shape.damaged()];
        if let Some(damage) = damaged {
            let damaged = WriteBatch::new().put(mark(world.at), damage.value());
            world.land(damaged).await;
        }
        // The unrelated garbage, and a lease of the damaged position's own chunk, both run out by
        // the time of the drain: with no mark there, a lease is all GC would go by.
        for chunk in [GARBAGE, world.at.1.chunk] {
            let entry = PendingEntry {
                lease_expiry_millis: T0 + GRACE,
                owner: None,
                staged: None,
            };
            let landed = md::put_pending(&*world.redb, chunk, &entry).await.unwrap();
            assert_eq!(landed, CommitOutcome::Committed);
        }
        world.store(&positions(&chunks(GARBAGE, 1)));
        for _ in 0..4 {
            world.run(Call::Drain).await;
        }
        assert!(world.value(MARKER_KEY).await.is_some(), "certified");

        let prior = world.value(&md::inode_key(INODE)).await.expect("the root");
        let prior: InodeRecord = md::decode(&prior).unwrap();
        let (inode, version) = (INODE, prior.version);
        let token = RetireToken::Generation { inode, version };
        world.obligation = retire_key(RetireMode::Bytes, &token);
        match case.removal {
            Removal::Delete => {
                let unlinked = md::unlink(&*world.redb, None, 0, OBJECT, T0).await;
                let unlinked = unlinked.unwrap().expect("the object");
                assert_eq!(unlinked.outcome, CommitOutcome::Committed);
            }
            Removal::Overwrite => {
                let plan = world.staged(40_000, 1, EcScheme::ReedSolomon { k: 2, m: 1 });
                let plan = plan.await;
                let landed = commit_overwrite(&*world.redb, None, INODE, &prior, &plan, T0).await;
                assert_eq!(landed.unwrap(), CommitOutcome::Committed);
                release(&*world.redb, &plan).await.unwrap();
                world.replacement = positions(&plan.chunk_refs());
            }
            Removal::Complete => {
                world.replacement = world.published(2, &[chunks(40_000, 1)]).await;
            }
        }
        assert!(world.is_owed().await, "the removal is routed");
        world.clock.set(DRAIN);
        world
    }

    /// A write of `count` chunks of `scheme` from id `first`, up to its commit.
    async fn staged(&self, first: ChunkId, count: usize, scheme: EcScheme) -> WritePlan {
        let mut ids = first..;
        let data = vec![7; count * 12];
        let mut plan = plan_write(&data, 12, scheme, || ids.next().unwrap()).unwrap();
        plan.object_meta.modified = Some(T0);
        intent(&*self.redb, &plan, T0 + GRACE).await.unwrap();
        self.store(&positions(&plan.chunk_refs()));
        plan
    }

    /// Upload `n` of the object, one part for each of `parts`, completed. The parts are planted as
    /// a part's commit leaves them; the Complete is production's. Every position they name.
    async fn published(&self, n: u8, parts: &[Vec<ChunkRef>]) -> Vec<Position> {
        let identity = |salt: u8| format!("{:032x}", u16::from_be_bytes([salt, n]));
        let mut runtime = Fixed(Some((
            UploadId::new(identity(1)).unwrap(),
            SegmentNonce::new(identity(2)).unwrap(),
        )));
        let request = CreateRequest {
            bucket: BUCKET,
            parent: 0,
            object: OBJECT,
            content_type: None,
            created_at_millis: T0,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let created = create_session(&*self.redb, &profile(), &request, &mut runtime).await;
        let CreateOutcome::Created { upload_id: id } = created.unwrap() else {
            panic!("the upload is created");
        };
        let mut named = Vec::new();
        for (number, chunks) in (1..).zip(parts) {
            let part = PartNumber::new(number).unwrap();
            let digest = Digest::from_bytes([number as u8; 32]);
            let len = chunks.iter().map(|chunk| chunk.len).sum();
            let listed = String::from_utf8(md::encode(chunks).to_vec()).unwrap();
            let staged = format!(
                r#"{{"chunks":{listed},"len":{len},"digest":"{digest}","committed_at_millis":{T0},"session_epoch":0}}"#
            );
            let summary = PartSummary {
                chunks: chunks.len() as u32,
                len,
                digest,
                committed_at_millis: T0,
            };
            let planted = WriteBatch::new()
                .put(part_key(&id, part), staged)
                .put(psum_key(&id, part), md::encode(&summary));
            self.land(planted).await;
            named.push((part, digest));
        }
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: 0,
            object: OBJECT,
            parts: &NamedParts::new(named).unwrap(),
            fenced_at_millis: T0,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let publish = PublishRequest { fresh_inode: INODE };
        let done = complete_upload(&*self.redb, &id, &request, &publish, || T0).await;
        assert!(
            matches!(done, Ok(CompleteOutcome::Published(_))),
            "{done:?}"
        );
        let all = positions(&parts.concat());
        self.store(&all);
        all
    }

    fn store(&self, positions: &[Position]) {
        self.disks.lock().unwrap().extend(positions);
    }

    /// What an operator, a fixture or a fault writes.
    async fn land(&self, batch: WriteBatch) {
        let landed = self.redb.commit(batch).await.unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
    }

    /// The value at `key`. redb returns none past the ceiling, but it compares them: a commit that
    /// requires the one [`Damage::Refused`] plants, and writes nothing, lands only over exactly
    /// those bytes.
    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        let fault = match self.redb.get(key).await {
            Ok(found) => return found,
            Err(fault) => fault,
        };
        assert!(fault.is::<ValueCeilingExceeded>(), "{fault}");
        let planted = Damage::Refused.value();
        self.land(WriteBatch::new().require(key.to_vec(), planted.clone()))
            .await;
        Some(planted)
    }

    async fn is_owed(&self) -> bool {
        self.value(&self.obligation).await.is_some()
    }

    fn holds(&self, position: Position) -> bool {
        self.disks.lock().unwrap().contains(&position)
    }

    /// Whether the unrelated garbage is there.
    fn garbage(&self) -> bool {
        positions(&chunks(GARBAGE, 1))
            .into_iter()
            .all(|position| self.holds(position))
    }

    /// `call`, not yet begun.
    fn begin(&self, call: Call, stops: Stops) -> Pass {
        let seam = Arc::new(Seam {
            stops,
            stopped: Mutex::default(),
        });
        let store = Store {
            redb: self.redb.clone(),
            seam: seam.clone(),
        };
        let server = |id| Server {
            id,
            disks: self.disks.clone(),
            redb: self.redb.clone(),
            clock: self.clock.clone(),
            seam: seam.clone(),
        };
        let servers: Vec<Server> = (0..9).map(server).collect();
        let (clock, expired_pending) = (self.clock.clone(), self.expired);
        let pass = async move {
            let coord = MemCoordination::new();
            let custodian = Custodian::elect(&coord, "zone-unreadable-marks")
                .await
                .unwrap();
            let mut zone = FencedZone::new();
            zone.install(custodian.leadership());
            let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
                .iter()
                .map(|server| (server.id, server as &dyn ChunkStore))
                .collect();
            let now = clock.now_millis();
            let topology = Topology::default();
            let mut policy = ReaperPolicy::default();
            policy.profile = profile();
            let answer = match call {
                Call::Drain => {
                    let drain = ReconstructionContext {
                        meta: &store,
                        fleet: &fleet,
                        topology: &topology,
                        unreachable: &[],
                        clock: &clock,
                        staged_write_window_millis: W_WRITE_MILLIS,
                        operator_fleet_size: fleet.len(),
                        tombstone: policy.tombstone(),
                    };
                    let reaper = ReaperContext {
                        meta: &store,
                        clock: &clock,
                        clock_source: WALL_CLOCK_SOURCE,
                        policy: &policy,
                    };
                    let (drain, reaper) = (Some(&drain), Some(&reaper));
                    reconcile_step(&zone, &custodian, None, None, drain, None, reaper, now).await
                }
                Call::Gc => {
                    let gc = GcContext {
                        meta: &store,
                        fleet: &fleet,
                        grace_window_millis: GRACE,
                        expired_pending,
                        observation_clock: None,
                        profile: profile(),
                    };
                    reconcile_step(&zone, &custodian, Some(&gc), None, None, None, None, now).await
                }
            };
            answer.expect("no pass fails");
        };
        // An enabled default for the whole process, so no callsite is first met with none and
        // disabled for every later test.
        static ENABLED: Once = Once::new();
        ENABLED.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        let seen = tracing_subscriber::registry().with(self.warnings.clone());
        Pass {
            seam,
            running: Box::pin(pass.with_subscriber(seen)),
            over: false,
        }
    }

    async fn run(&self, call: Call) {
        self.begin(call, Stops::Never).finish().await;
    }

    /// Drain passes, a GC pass after each, until the obligation is gone. Nothing it owes is held,
    /// and while it is there the unrelated garbage waits.
    async fn drain(&self, passes: usize) {
        self.warnings.take();
        for _ in 0..passes {
            self.run(Call::Drain).await;
            if !self.is_owed().await {
                let held = self.warnings.named("retire-obligation-held", "key");
                assert!(held.is_empty(), "{held:?}");
                return;
            }
            self.run(Call::Gc).await;
            assert!(self.garbage(), "it waits for the obligation");
        }
        let held = self.warnings.named("retire-obligation-held", "hold");
        panic!("the obligation is there after {passes} passes, held as {held:?}");
    }

    /// Two GC passes at `now`: one to settle what is owed at a position, and one to reclaim there.
    async fn collect(&self, now: u64) {
        self.clock.set(now);
        for _ in 0..2 {
            self.run(Call::Gc).await;
        }
    }

    /// Every position the obligation named but the damaged one.
    fn others(&self) -> Vec<Position> {
        let others = self.owed.iter().filter(|&&position| position != self.at);
        others.copied().collect()
    }

    /// Each of `positions` keeps its fragment to the last millisecond of the drain's grace, and has
    /// lost it one after.
    async fn keep_their_grace(&self, positions: &[Position]) {
        self.collect(DRAIN + GRACE - 1).await;
        let lost = positions.iter().find(|&&position| !self.holds(position));
        assert_eq!(lost, None, "reclaimed inside its grace");
        self.collect(DRAIN + GRACE).await;
        let kept = positions.iter().find(|&&position| self.holds(position));
        assert_eq!(kept, None, "never reclaimed");
    }

    /// GC passes at `now` keep the fragment at the damaged position, leave `damaged` as it is there,
    /// and name each one of it: a key, what is wrong with it, and how a pass names such a one.
    async fn is_kept_and_named(&self, now: u64, damaged: &[(Vec<u8>, Damage, Named)]) {
        self.clock.set(now);
        for _ in 0..2 {
            self.warnings.take();
            self.run(Call::Gc).await;
            assert!(self.holds(self.at), "{damaged:?}");
            for (key, damage, (action, field)) in damaged {
                assert_eq!(self.value(key).await, Some(damage.value()));
                let named = self.warnings.named(action, field);
                assert!(named.contains(&text(key)), "{action}: {named:?}");
            }
        }
    }

    /// The rows `case` leaves where no mark is damaged.
    async fn undamaged(case: Case) -> Rows {
        let world = Self::removed(case, None).await;
        world.drain(PASSES).await;
        world.keep_their_grace(&world.owed).await;
        world.left().await
    }

    /// The rows left at the end: none of the obligation, of a mark or of a settlement record, and no
    /// fragment that was owed, though the replacement is whole.
    async fn left(&self) -> Rows {
        self.collect(END).await;
        self.run(Call::Drain).await;
        assert!(self.owed.iter().all(|&position| !self.holds(position)));
        assert!(self.replacement.iter().all(|&at| self.holds(at)));
        let rows = self.rows().await;
        for gone in ["retire:", "orphan:", "vacated"] {
            assert!(!rows.keys().any(|key| key.starts_with(gone)), "{gone}");
        }
        rows
    }

    /// Every row the store holds.
    async fn rows(&self) -> Rows {
        let (rows, more) = self.redb.scan_page(b"", None, 1_000).await.unwrap();
        assert!(more.is_none(), "what is left fits one page");
        rows.iter().map(|(k, v)| (text(k), text(v))).collect()
    }
}

// ─────────────────────────────── what the passes tell an operator ───────────────────────────────

/// How a pass names something to an operator: the event's `action`, and the field with the key.
type Named = (&'static str, &'static str);

/// A settlement record nobody can read.
const RECORD: Named = ("unreadable-vacated-record", "record");
/// A mark nobody can read, where one is owed beside it.
const OWED_MARK: Named = ("unreadable-vacated-mark", "mark");
/// Any mark nobody can read.
const MARK: Named = ("unreadable-orphan-mark", "mark");

/// Every warning the passes of one world emit.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
}

impl Warnings {
    fn take(&self) -> Vec<BTreeMap<String, String>> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    /// What the `field` of each warning under `action` holds.
    fn named(&self, action: &str, field: &str) -> Vec<String> {
        let warnings = self.0.lock().unwrap();
        let of = |event: &&BTreeMap<_, _>| event.get("action").is_some_and(|name| name == action);
        let named = warnings.iter().filter(of).map(|event| event[field].clone());
        named.collect()
    }
}

// ─────────────────────────────── (a) to (d) ───────────────────────────────

/// (a) to (d) after `removal`, for either shape, damage and expired-lease policy, every repair, in
/// the middle of the grace and long after it.
async fn holds_its_own_fragment_and_nothing_else(removal: Removal) {
    use ExpiredPendingPolicy::{Defer, Reclaim};
    for shape in SHAPES {
        for (damage, expired) in DAMAGES.into_iter().flat_map(|d| [(d, Reclaim), (d, Defer)]) {
            let case = Case {
                removal,
                shape,
                expired,
            };
            let undamaged = World::undamaged(case).await;
            for (repair, late) in REPAIRS.into_iter().flat_map(|r| [(r, false), (r, true)]) {
                eprintln!("{case:?} {damage:?} {repair:?} late: {late}");
                let world = World::removed(case, Some(damage)).await;
                let at = [
                    (mark(world.at), damage, OWED_MARK),
                    (mark(world.at), damage, MARK),
                ];
                for _ in 0..2 {
                    world.run(Call::Gc).await;
                    assert!(world.garbage(), "it waits for the obligation");
                }
                assert!(world.owed.iter().all(|&position| world.holds(position)));

                world.drain(PASSES).await;
                world.is_kept_and_named(DRAIN, &at).await;
                assert_eq!(world.garbage(), expired == Defer, "it waits no longer");
                if late {
                    world.keep_their_grace(&world.others()).await;
                    world.is_kept_and_named(LATE, &at).await;
                    world.land(repair.of(world.at)).await;
                    world.collect(LATE).await;
                } else {
                    world.is_kept_and_named(DRAIN + GRACE / 2, &at).await;
                    world.land(repair.of(world.at)).await;
                    world.keep_their_grace(&world.owed).await;
                }
                assert!(!world.holds(world.at), "nothing holds it any more");
                assert_eq!(world.left().await, undamaged);
            }
        }
    }
}

#[tokio::test]
async fn a_to_d_after_a_delete() {
    holds_its_own_fragment_and_nothing_else(Removal::Delete).await;
}

#[tokio::test]
async fn a_to_d_after_an_overwrite() {
    holds_its_own_fragment_and_nothing_else(Removal::Overwrite).await;
}

#[tokio::test]
async fn a_to_d_after_a_complete() {
    holds_its_own_fragment_and_nothing_else(Removal::Complete).await;
}

// ─────────────────────────────── the races ───────────────────────────────

/// Where the drain is when the operator repairs the mark it has found damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    BeforeTheClaim,
    /// It has not read the mark again.
    AfterTheClaim,
    BeforeTheGrace,
    AfterTheGrace,
}

const POINTS: [Point; 4] = [
    Point::BeforeTheClaim,
    Point::AfterTheClaim,
    Point::BeforeTheGrace,
    Point::AfterTheGrace,
];

impl Point {
    fn is(self, stop: &Stop, at: Position) -> bool {
        let (batch, landed) = match stop {
            Stop::Committing(batch) => (batch, false),
            Stop::Committed(batch) => (batch, true),
            Stop::Deleting(_) => return false,
        };
        let beside = [record(at), spare(at)];
        let written = batch.puts.iter().find(|(key, _)| beside.contains(key));
        let states_grace = written.map(|(_, value)| grace_from(value).is_some());
        let expected = match self {
            Self::BeforeTheClaim => (false, false),
            Self::AfterTheClaim => (false, true),
            Self::BeforeTheGrace => (true, false),
            Self::AfterTheGrace => (true, true),
        };
        states_grace.map(|states_grace| (states_grace, landed)) == Some(expected)
    }
}

/// What GC does between the repair and the drain's next move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gc {
    Idle,
    AWholePass,
    /// A pass that has decided to reclaim the fragment, and is stopped before the delete until the
    /// drain has been back twice.
    AboutToDelete,
}

#[derive(Clone, Copy, Debug)]
struct Race {
    point: Point,
    repair: Repair,
    gc: Gc,
    /// The drain's pass ends at `point`, and a later one goes on from what it left.
    dies: bool,
}

impl Race {
    /// GC may decide to reclaim the fragment at `point`: the repaired mark evidences that its grace
    /// ran out long ago, and nothing of the drain stands there.
    fn licenses(self) -> bool {
        self.point == Point::BeforeTheClaim && self.repair != Repair::Clears
    }

    /// The fragment goes at once: GC ran while it could decide so; or the operator put GC's own
    /// decision there, and the drain, which had put no grace on record, finds it and leaves it to GC.
    fn taken(self) -> bool {
        let unrecorded = match self.point {
            Point::BeforeTheClaim | Point::AfterTheClaim => true,
            // The grace lands all the same, unless the drain dies on the way to it.
            Point::BeforeTheGrace => self.dies,
            Point::AfterTheGrace => false,
        };
        (self.licenses() && self.gc != Gc::Idle)
            || (unrecorded && self.repair == Repair::PutsReclaiming)
    }
}

/// Every race over a delete, `damage` the mark's; and `beside` the settlement record's that stands
/// there from the start, so that the drain writes under the other key, until the operator clears it
/// with the repair.
async fn races(shape: Shape, damage: Damage, beside: Option<Damage>) {
    let case = Case::delete(shape);
    let undamaged = World::undamaged(case).await;
    for (point, repair) in POINTS.into_iter().flat_map(|p| REPAIRS.map(|r| (p, r))) {
        for (gc, dies) in [Gc::Idle, Gc::AWholePass, Gc::AboutToDelete]
            .into_iter()
            .flat_map(|gc| [(gc, false), (gc, true)])
        {
            let race = Race {
                point,
                repair,
                gc,
                dies,
            };
            eprintln!("{shape:?} {damage:?} {beside:?} {race:?}");
            let world = World::removed(case, Some(damage)).await;
            let mut repaired = repair.of(world.at);
            if let Some(beside) = beside {
                let damaged = WriteBatch::new().put(record(world.at), beside.value());
                world.land(damaged).await;
                repaired = repaired.delete(record(world.at));
            }
            let mut drain = world.drain_up_to(point).await;
            world.land(repaired).await;
            let mut deleting = None;
            match gc {
                Gc::Idle => {}
                Gc::AWholePass => world.run(Call::Gc).await,
                Gc::AboutToDelete => {
                    let mut pass = world.begin(Call::Gc, Stops::AtDeletes);
                    let at = world.at;
                    let license = pass
                        .run_to(|stop| matches!(stop, Stop::Deleting(position) if *position == at))
                        .await;
                    assert_eq!(license, race.licenses(), "GC's decision");
                    deleting = Some(pass);
                }
            }
            if dies {
                drop(drain);
            } else {
                while drain.step().await.is_some() {}
            }
            if let Some(pass) = deleting {
                for _ in 0..2 {
                    world.run(Call::Drain).await;
                }
                pass.finish().await;
            }
            world.drain(PASSES).await;
            world.collect(DRAIN).await;
            assert_eq!(world.holds(world.at), !race.taken());
            let owed = match race.taken() {
                true => world.others(),
                false => world.owed.clone(),
            };
            world.keep_their_grace(&owed).await;
            assert_eq!(world.left().await, undamaged);
        }
    }
}

impl World {
    /// Drain passes up to the one that comes to `point` at the damaged position, stopped there.
    async fn drain_up_to(&self, point: Point) -> Pass {
        for _ in 0..PASSES {
            let mut pass = self.begin(Call::Drain, Stops::AtCommits);
            if pass.run_to(|stop| point.is(stop, self.at)).await {
                return pass;
            }
        }
        panic!("the drain never comes to {point:?}");
    }
}

#[tokio::test]
async fn r_a_flat_object_with_an_undecodable_mark() {
    races(Shape::Flat, Damage::Undecodable, None).await;
}

#[tokio::test]
async fn r_a_flat_object_with_a_refused_mark() {
    races(Shape::Flat, Damage::Refused, None).await;
}

#[tokio::test]
async fn r_a_segmented_object_with_an_undecodable_mark() {
    races(Shape::Segmented, Damage::Undecodable, None).await;
}

#[tokio::test]
async fn r_a_segmented_object_with_a_refused_mark() {
    races(Shape::Segmented, Damage::Refused, None).await;
}

#[tokio::test]
async fn r_a_flat_object_beside_an_undecodable_record() {
    races(Shape::Flat, Damage::Undecodable, Some(Damage::Undecodable)).await;
}

#[tokio::test]
async fn r_a_flat_object_beside_a_refused_record() {
    races(Shape::Flat, Damage::Refused, Some(Damage::Refused)).await;
}

/// The drain dies between its two commits, and the mark stays as it was: the claim keeps the fragment
/// meanwhile, and a later pass puts the grace on record.
#[tokio::test]
async fn r_a_later_pass_finishes_what_a_dead_one_claimed() {
    for (shape, damage) in SHAPES.into_iter().flat_map(|s| DAMAGES.map(|d| (s, d))) {
        let case = Case::delete(shape);
        let undamaged = World::undamaged(case).await;
        for point in [Point::AfterTheClaim, Point::BeforeTheGrace] {
            let world = World::removed(case, Some(damage)).await;
            drop(world.drain_up_to(point).await);
            let at = [(mark(world.at), damage, MARK)];
            world.is_kept_and_named(DRAIN, &at).await;
            world.drain(PASSES).await;
            world.land(Repair::PutsLegacy.of(world.at)).await;
            world.keep_their_grace(&world.owed).await;
            assert_eq!(world.left().await, undamaged);
        }
    }
}

// ─────────────────────────────── damaged settlement records ───────────────────────────────

/// Which settlement record nobody can read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beside {
    /// One that stood there before the drain came.
    FromTheStart(Shape),
    /// The drain's own, from between two of its steps, where the next step reads the position again.
    /// Only the drain of a segmented object does, past a segment the step has not finished: here
    /// because the step that records the grace also answers for [`EARLIER`].
    BetweenSteps,
}

/// A position at the end of the first segment, by the drain's count.
const EARLIER: usize = 470;

/// The damaged mark beside a damaged record: `damage` is the mark's and then the record's. Every
/// repair of the mark, at once or long after; the record cleared once the drain is done, or last.
async fn a_damaged_record(beside: Beside, damage: (Damage, Damage)) {
    let (shape, drained) = match beside {
        Beside::FromTheStart(shape) => (shape, false),
        Beside::BetweenSteps => (Shape::Segmented, true),
    };
    let case = Case::delete(shape);
    let undamaged = World::undamaged(case).await;
    for (repair, late) in REPAIRS.into_iter().flat_map(|r| [(r, false), (r, true)]) {
        for last in [false, true] {
            eprintln!("{beside:?} {damage:?} {repair:?} late: {late}, record last: {last}");
            let world = World::removed(case, Some(damage.0)).await;
            let of_mark = (mark(world.at), damage.0, MARK);
            let of_record = (record(world.at), damage.1, RECORD);
            let cleared = WriteBatch::new().delete(record(world.at));
            if drained {
                let earlier = world.owed[EARLIER];
                let damaged = WriteBatch::new().put(mark(earlier), damage.0.value());
                world.land(damaged).await;
                world.drain_up_to(Point::AfterTheGrace).await.finish().await;
                assert!(world.is_owed().await, "a step is left");
                world.land(Repair::Clears.of(earlier)).await;
            }
            let damaged = WriteBatch::new().put(record(world.at), damage.1.value());
            world.land(damaged).await;
            if !late {
                world.land(repair.of(world.at)).await;
            }
            world.drain(PASSES).await;

            let stands = match late {
                true => vec![of_mark, of_record.clone()],
                false => vec![of_record.clone()],
            };
            world.is_kept_and_named(DRAIN, &stands).await;
            if !last {
                world.land(cleared.clone()).await;
            }
            if late || last {
                world.keep_their_grace(&world.others()).await;
                let stands = &stands[..stands.len() - usize::from(!last)];
                world.is_kept_and_named(LATE, stands).await;
                if late {
                    world.land(repair.of(world.at)).await;
                }
                if last {
                    world.is_kept_and_named(LATE, &[of_record]).await;
                    world.land(cleared).await;
                }
                world.collect(LATE).await;
                assert!(!world.holds(world.at), "nothing holds it any more");
            } else {
                world.keep_their_grace(&world.owed).await;
            }
            assert_eq!(world.left().await, undamaged);
        }
    }
}

/// `beside`, over every pair of damages.
async fn damaged_records(beside: Beside) {
    for damage in DAMAGES.into_iter().flat_map(|m| DAMAGES.map(|r| (m, r))) {
        a_damaged_record(beside, damage).await;
    }
}

#[tokio::test]
async fn s_from_the_start_under_a_flat_object() {
    damaged_records(Beside::FromTheStart(Shape::Flat)).await;
}

#[tokio::test]
async fn s_from_the_start_under_a_segmented_object() {
    damaged_records(Beside::FromTheStart(Shape::Segmented)).await;
}

#[tokio::test]
async fn s_between_two_steps_of_the_drain() {
    damaged_records(Beside::BetweenSteps).await;
}

/// Neither record can be read, nor the mark: there is no key left to put a grace on record under, so
/// the obligation is held, named by the position, with everything as it is. An operator's `reclaiming`
/// mark changes nothing, since GC finishes none beside such a record. Repairing any one of the three
/// lets the drain finish, and the fragment is kept for as long as one of the others stands.
#[tokio::test]
async fn s_neither_record_can_be_read() {
    let case = Case::delete(Shape::Segmented);
    let undamaged = World::undamaged(case).await;
    for damage in DAMAGES {
        for first in ["the mark", "the record", "the spare one"] {
            eprintln!("{damage:?}, {first} repaired first");
            let world = World::removed(case, Some(damage)).await;
            let mut stands = [mark(world.at), record(world.at), spare(world.at)].to_vec();
            let damaged = stands[1..].iter().fold(WriteBatch::new(), |batch, key| {
                batch.put(key.clone(), damage.value())
            });
            world.land(damaged).await;
            if first != "the mark" {
                let decided = Repair::PutsReclaiming.of(world.at);
                world.land(decided).await;
            }
            let before = world.value(&stands[0]).await;
            // Up to the position it marks, as over any other.
            for _ in 0..PASSES {
                world.run(Call::Drain).await;
            }
            for _ in 0..2 {
                world.warnings.take();
                world.run(Call::Drain).await;
                let held = |field| world.warnings.named("retire-obligation-held", field);
                assert_eq!(held("hold"), ["unreadable-settlement-records"]);
                assert_eq!(held("position"), [text(&stands[0])]);
                world.run(Call::Gc).await;
                assert!(world.is_owed().await && world.garbage());
                assert!(world.owed.iter().all(|&position| world.holds(position)));
                assert_eq!(world.value(&stands[0]).await, before);
                for key in &stands[1..] {
                    assert_eq!(world.value(key).await, Some(damage.value()));
                }
            }

            let repaired = match first {
                "the mark" => stands.remove(0),
                "the record" => stands.remove(1),
                _ => stands.remove(2),
            };
            world.land(WriteBatch::new().delete(repaired)).await;
            world.drain(PASSES).await;
            world.keep_their_grace(&world.others()).await;
            for key in stands {
                world.collect(LATE).await;
                assert!(world.holds(world.at), "{} stands", text(&key));
                world.land(WriteBatch::new().delete(key)).await;
            }
            world.collect(LATE).await;
            assert_eq!(world.left().await, undamaged);
        }
    }
}

/// A record that can be read is another writer's from long ago, which only a custodian older than the
/// record leaves at a position an obligation names. The drain's takes its place, and the fragment has
/// its whole grace all the same.
#[tokio::test]
async fn s_an_old_record_ends_no_grace() {
    for (shape, damage) in SHAPES.into_iter().flat_map(|s| DAMAGES.map(|d| (s, d))) {
        let case = Case::delete(shape);
        let undamaged = World::undamaged(case).await;
        let world = World::removed(case, Some(damage)).await;
        let old = encode_orphan_mark(&OrphanMark::legacy(1_000));
        let old = WriteBatch::new().put(record(world.at), old);
        world.land(old).await;
        world.drain(PASSES).await;
        world.land(Repair::Clears.of(world.at)).await;
        world.keep_their_grace(&world.owed).await;
        assert_eq!(world.left().await, undamaged);
    }
}

// ─────────────────────────────── beyond one mark ───────────────────────────────

/// Another obligation, which nobody can read, is held for good. It keeps the unrelated garbage, as it
/// did, and not the fragment of a position an operator has repaired.
#[tokio::test]
async fn t_another_obligation_held_for_good_keeps_no_repaired_position() {
    for (damage, repair) in DAMAGES.into_iter().flat_map(|d| REPAIRS.map(|r| (d, r))) {
        let world = World::removed(Case::delete(Shape::Flat), Some(damage)).await;
        let (inode, version) = (INODE + 1, 1);
        let token = RetireToken::Generation { inode, version };
        let stuck = retire_key(RetireMode::Bytes, &token);
        let planted = WriteBatch::new().put(stuck.clone(), Damage::Undecodable.value());
        world.land(planted).await;
        for _ in 0..PASSES {
            world.run(Call::Drain).await;
        }
        assert!(!world.is_owed().await, "the healthy obligation is drained");
        world.land(repair.of(world.at)).await;
        world.keep_their_grace(&world.owed).await;
        assert!(world.garbage() && world.value(&stuck).await.is_some());
        let rows = world.rows().await;
        assert!(!rows.keys().any(|key| key.starts_with("vacated")));
    }
}

/// Every mark of the object is damaged: a step answers for 58 positions, so the drain takes longer
/// by a bounded number of passes, and each fragment has its own whole grace once an operator has
/// cleared the marks.
#[tokio::test]
async fn t_every_mark_of_the_object_is_damaged() {
    for shape in SHAPES {
        let case = Case::delete(shape);
        let undamaged = World::undamaged(case).await;
        let world = World::removed(case, None).await;
        for (position, damage) in world.owed.iter().zip(DAMAGES.into_iter().cycle()) {
            let damaged = WriteBatch::new().put(mark(*position), damage.value());
            world.land(damaged).await;
        }
        world.drain(2 + world.owed.len().div_ceil(58)).await;
        for &position in &world.owed {
            world.land(Repair::Clears.of(position)).await;
        }
        world.keep_their_grace(&world.owed).await;
        assert_eq!(world.left().await, undamaged);
    }
}
