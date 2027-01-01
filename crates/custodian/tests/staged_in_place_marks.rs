//! Issue #1175 (proposal 0016 X47, `0016:2587`; the pre-mark rule, `0016:1285-1358`; the
//! movers' rule, `crates/custodian/src/premark.rs`) — **a staged re-place that rebuilds a
//! fragment in place leaves no mark on the position its part record names.**
//!
//! Before it, the staged re-place (`crates/custodian/src/reconstruction/staged.rs`) pre-marked
//! every destination, a fragment rebuilt on the server its part record already names included,
//! and only the adoption deleted that pre-mark. A move that ended without adopting — a Complete
//! or an Abort fencing it between the write and the adoption, a store fault on the adoption
//! commit, a custodian stopped there — left the pre-mark standing on a position the part record
//! still named, and nothing removed it after a publication: the next pass found the chunk whole
//! and drained the obligation. Once the part was published and a later Complete superseded the
//! object (writing no mark of its own), GC judged the fragment by that old stamp and reclaimed it
//! before the retirement drain marked it — inside the superseded generation's reader grace (C-1,
//! `docs/principles.md` §5).
//!
//! Every step goes through the production fenced control point, `reconcile_step`. A
//! reconstruction step carries the reconstruction context and no reaper, as the deployed loop
//! builds it (`crates/server/src/custodian.rs`), so its retirement leg runs after reconstruction
//! in the same step; a GC-only step carries the GC context alone, so no drain runs. The metadata
//! store is `RedbMetadataStore::in_memory()` behind a wrapper that can hold a commit, fail one
//! with a store fault, or let another writer land first; the D servers are a placement-aware
//! double that enforces a write's deadline on the test's clock and runs a hook once a watched
//! write's bytes are stored, before it answers. Sessions, uploads, publications, supersedes and
//! aborts go through the production functions (`create_session`, `upload_part` — which stages
//! and commits through `stage_part`/`commit_part` — `complete_upload`, `abort_session`). One
//! `ManualClock` backs every context's clock, every pass's `now_millis` and staging.
//!
//! **Topology.** Five D servers, 0–4, each its own failure domain. Every upload stages one RS(2,1)
//! chunk on servers 0, 1 and 2 — S3's an RS(2,2) chunk on servers 0–3. A reconstruction step over
//! servers 0–2 has exactly one free domain for a fragment lost from a server still up — that
//! server's own — so the fragment is rebuilt in place. Server 4 is a new destination only where a
//! leg says so.
//!
//! * **(S1)** No mark outlives an interrupted in-place rebuild: the move is stopped after the
//!   write lands and before the adoption commits, by (a) a production Complete, (b) a production
//!   Abort, (c) a store fault on the adoption commit, (d) the step dropped while held at the
//!   adoption, (e) (c) over a stale mark planted at the position first — a legacy one, and
//!   another move's structured one. In every case, read inside the write's hook before any drain
//!   runs, the position holds no `orphan:` key; the rebuilt fragment is on its server; no
//!   position of the placement holds the move's pre-mark or the planted mark (in (b), only the
//!   marks Abort's teardown drain writes); a lost adoption never reports `Changed`; and within
//!   the next steps the obligation drains with no further mark.
//! * **(S2)** The live gap, end to end, after S1(a), after S1(c) and a Complete, and after two
//!   in-place rebuilds of one chunk whose adoptions were lost one after the other: once the
//!   records drain has retired the part's records and the clock is past twice the grace, a
//!   production Complete supersedes the object; GC-only steps inside the supersede's grace
//!   reclaim no fragment of the superseded generation; reconstruction steps then mark it, and GC
//!   reclaims each fragment only once its drain mark is past grace.
//! * **(S3)** A mixed move — one fragment rebuilt in place, one moved to a new server — whose
//!   adoption is lost: the new position holds the move's pre-mark, and GC reclaims what landed
//!   there after grace; the in-place position holds no mark. And two fragments lost from servers
//!   still up that the selector swaps — each sent to the server the placement names for the
//!   other — are on new positions, not in place: each is pre-marked before its write lands.
//! * **(S4)** What must not change: (a) a move to a new position still pre-marks it before the
//!   write, and its adoption consumes the mark; (b) a Complete landing before the batch of an
//!   all-in-place move makes that batch lose, and nothing is written; (c) a mark at the in-place
//!   position that changes after the move read it makes the batch lose, and nothing is written;
//!   (d) an in-place write carries the deadline `stamp + W_write`, fixed at the batch's own stamp
//!   and not at the pass's start.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream;
use tokio::sync::Notify;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self as md, decode_orphan_mark, encode_orphan_mark, orphan_key, ChunkRef, EcScheme, InodeId,
    OrphanMark, SegmentNonce,
};
use wyrd_core::multipart::abort::abort_session;
use wyrd_core::multipart::commit::upload_part;
use wyrd_core::multipart::complete::{
    complete_upload, CompleteRequest, NamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{StageClock, StageRequest, StageRuntime};
use wyrd_core::multipart::{
    self as mp, decode_part_record, decode_retire_obligation, mpu_key, part_key, AbortOutcome,
    AttemptId, Budget, CompleteOutcome, CreateOutcome, PartNumber, UploadId, UploadPartOutcome,
    MAX_INFLIGHT_PARTS, MAX_PART_CHUNKS,
};
use wyrd_core::placement::Topology;
use wyrd_core::repair;
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReconcileError,
    Reconciled, ReconstructionContext, Tombstone,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    PlacementChunkStore, Result as StoreResult, WriteBatch, WriteDeadlineExpired,
};

// ─────────────────────────────── fixtures ───────────────────────────────

/// Where the clock starts.
const T0: u64 = 10_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
// A clock moved past the grace is past the write window too.
const _: () = assert!(GRACE > W_WRITE_MILLIS);
const BUCKET: &str = "photos";
const OBJECT: &str = "photos/in-place";
const ROOT: InodeId = 0;
const MARKER: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;
/// The inode the first Complete publishes, and the one the superseding Complete publishes.
const INODE: InodeId = 40;
const SUPERSEDING: InodeId = 41;
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
/// S3's chunk: it can lose two fragments and still be rebuilt.
const RS22: EcScheme = EcScheme::ReedSolomon { k: 2, m: 2 };
/// The servers an RS(2,1) upload stages on, and every in-place step's fleet and topology.
const STAGED: [DServerId; 3] = [0, 1, 2];
/// The servers S3's RS(2,2) upload stages on.
const WIDE: [DServerId; 4] = [0, 1, 2, 3];
/// A server no upload stages on: a new destination.
const NEW: DServerId = 4;
/// Every server, for GC.
const ALL: [DServerId; 5] = [0, 1, 2, 3, 4];

fn upload_id(n: u64) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

fn attempt(n: u64) -> AttemptId {
    AttemptId::new(format!("{:032x}", 0xa77e_0000_u64 + n)).unwrap()
}

fn part_no(n: u32) -> PartNumber {
    PartNumber::new(n).unwrap()
}

/// A part body: one chunk, its bytes distinct per `n`.
fn body(n: u8) -> Bytes {
    (0..150_u8)
        .map(|b| b.wrapping_mul(7).wrapping_add(n))
        .collect::<Vec<u8>>()
        .into()
}

fn frag(chunk: &ChunkRef, index: u16) -> FragmentId {
    FragmentId {
        chunk: chunk.id,
        index,
    }
}

/// Every position `chunk`'s placement names.
fn positions(chunk: &ChunkRef) -> Vec<(DServerId, FragmentId)> {
    chunk
        .fragments()
        .map(|(index, dserver)| (dserver, frag(chunk, index)))
        .collect()
}

fn legacy(at: u64) -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(at))
}

/// A structured mark another move of `chunk` left: its own event, its own stamp.
fn other_moves_mark(chunk: ChunkId, at: u64) -> Bytes {
    let event = format!("replace:{}:{at}", wyrd_traits::chunk_hex(chunk));
    encode_orphan_mark(&OrphanMark::structured(at, event).unwrap())
}

/// Whether `bytes` are a staged re-place's own pre-mark of `chunk`, stamped at `at`.
fn is_premark(bytes: &[u8], chunk: ChunkId, at: u64) -> bool {
    let prefix = format!("replace:{}:", wyrd_traits::chunk_hex(chunk));
    matches!(
        decode_orphan_mark(bytes),
        Ok(mark) if !mark.is_reclaiming()
            && mark.orphaned_at_millis() == at
            && mark.event().is_some_and(|event| event.starts_with(&prefix))
    )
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

/// A profile admitting sixteen sessions; Complete reads no other cap of it.
fn profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    md::decode(json.as_bytes()).expect("a legal profile")
}

/// The clock staging runs on — the rig's one clock — and a timer that never fires.
struct Runtime {
    clock: ManualClock,
    next_chunk: Arc<AtomicU64>,
}

impl StageClock for Runtime {
    fn now_millis(&self) -> u64 {
        self.clock.now_millis()
    }
}

impl StageRuntime for Runtime {
    fn next_chunk_id(&mut self) -> ChunkId {
        ChunkId::from(self.next_chunk.fetch_add(1, Ordering::SeqCst) + 1)
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// A production Complete of part 1 of `id`, publishing under `inode` when the name is free and
/// superseding the object when it is not. It must publish.
async fn complete(store: &RedbMetadataStore, id: &UploadId, inode: InodeId) {
    let stored = store
        .get(&part_key(id, part_no(1)))
        .await
        .unwrap()
        .expect("part 1 is committed");
    let digest = *decode_part_record(&stored).unwrap().digest();
    let list = NamedParts::new(vec![(part_no(1), digest)]).unwrap();
    let request = CompleteRequest {
        bucket: BUCKET,
        parent: ROOT,
        object: OBJECT,
        parts: &list,
        fenced_at_millis: 2_000,
        clock_source: "wall",
    };
    let publish = PublishRequest { fresh_inode: inode };
    let outcome = complete_upload(store, id, &request, &publish, || 3_000).await;
    assert!(
        matches!(outcome, Ok(CompleteOutcome::Published(_))),
        "the Complete must publish: {outcome:?}"
    );
}

/// The events of every `retire:bytes:` obligation now in the ledger.
async fn retirement_events(store: &RedbMetadataStore) -> Vec<String> {
    let ledger = store.scan(mp::RETIRE_BYTES_PREFIX).await.unwrap();
    ledger
        .iter()
        .map(|(key, value)| {
            let (_, token, _) = decode_retire_obligation(key, value).unwrap();
            token.to_string()
        })
        .collect()
}

// ─────────────────────────── holds and hooks ───────────────────────────

/// A point a step is stopped at until the test releases it (or drops the step).
#[derive(Clone, Default)]
struct Hold {
    reached: Arc<Notify>,
    release: Arc<Notify>,
}

impl Hold {
    async fn wait(&self) {
        self.reached.notify_one();
        self.release.notified().await;
    }
}

/// Another writer's work, run where a hook puts it.
type Task = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// What the metadata wrapper does with the first commit a hook matches.
enum Act {
    /// Hold the commit before it is applied.
    Before(Hold),
    /// Fail it with a store fault, applying nothing.
    Fault,
    /// Run another writer's work first, then apply the commit.
    First(Task),
}

type Matches = Box<dyn Fn(&WriteBatch) -> bool + Send>;

/// Something done once, right after a watched read completes.
type AfterRead = Box<dyn FnOnce() + Send>;

/// `RedbMetadataStore` behind a wrapper that acts once on the first commit each armed hook
/// matches, and once on the first read of a watched key.
struct Store {
    inner: RedbMetadataStore,
    hooks: Mutex<Vec<(Matches, Act)>>,
    on_get: Mutex<Vec<(Vec<u8>, AfterRead)>>,
}

impl Store {
    fn new() -> Self {
        Self {
            inner: RedbMetadataStore::in_memory().unwrap(),
            hooks: Mutex::new(Vec::new()),
            on_get: Mutex::new(Vec::new()),
        }
    }

    fn arm(&self, when: impl Fn(&WriteBatch) -> bool + Send + 'static, act: Act) {
        self.hooks.lock().unwrap().push((Box::new(when), act));
    }

    /// Run `then` once, right after the first read of `key` completes.
    fn after_reading(&self, key: Vec<u8>, then: impl FnOnce() + Send + 'static) {
        self.on_get.lock().unwrap().push((key, Box::new(then)));
    }

    /// Fixture writes, straight to the inner store.
    async fn plant(&self, puts: Vec<(Vec<u8>, Bytes)>) {
        let mut batch = WriteBatch::new();
        batch.puts.extend(puts);
        assert_eq!(
            self.inner.commit(batch).await.unwrap(),
            CommitOutcome::Committed
        );
    }

    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.unwrap()
    }
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        let read = self.inner.get(key).await;
        let due = {
            let mut hooks = self.on_get.lock().unwrap();
            let at = hooks.iter().position(|(watched, _)| watched == key);
            at.map(|at| hooks.remove(at).1)
        };
        if let Some(then) = due {
            then();
        }
        read
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        let act = {
            let mut hooks = self.hooks.lock().unwrap();
            let at = hooks.iter().position(|(when, _)| when(&batch));
            at.map(|at| hooks.remove(at).1)
        };
        match act {
            None => self.inner.commit(batch).await,
            Some(Act::Before(hold)) => {
                hold.wait().await;
                self.inner.commit(batch).await
            }
            Some(Act::Fault) => Err("injected store fault on the adoption commit".into()),
            Some(Act::First(task)) => {
                task().await;
                self.inner.commit(batch).await
            }
        }
    }
}

/// Whether `batch` holds a precondition on `key`.
fn pins(batch: &WriteBatch, key: &[u8]) -> bool {
    batch.preconditions.iter().any(|pin| pin.key == key)
}

/// Whether `batch` writes `key`.
fn puts(batch: &WriteBatch, key: &[u8]) -> bool {
    batch.puts.iter().any(|(k, _)| k == key)
}

/// The staged re-place's adoption of a chunk of `id`'s part 1: the one batch that writes the part
/// record (in place, the very bytes it pins).
fn adoption(id: &UploadId) -> impl Fn(&WriteBatch) -> bool + Send + 'static {
    let part = part_key(id, part_no(1));
    move |batch| puts(batch, &part) && pins(batch, &part)
}

/// The staged re-place's pre-mark batch over `position`: pinned to the session, holding a
/// precondition on the position's mark, and not writing the part record.
fn premark_batch(
    id: &UploadId,
    position: (DServerId, FragmentId),
) -> impl Fn(&WriteBatch) -> bool + Send + 'static {
    let (session, part, mark) = (
        mpu_key(id),
        part_key(id, part_no(1)),
        orphan_key(position.0, position.1),
    );
    move |batch| pins(batch, &session) && pins(batch, &mark) && !puts(batch, &part)
}

// ─────────────────────────────── the D servers ───────────────────────────────

#[derive(Default)]
struct FleetState {
    held: BTreeMap<DServerId, HashMap<FragmentId, Bytes>>,
    /// Every write a D server was sent through its own seam (a pass's fleet), and its deadline.
    arrivals: Vec<(DServerId, FragmentId, Option<u64>)>,
    /// Run once a watched write's bytes are stored, before the D server answers.
    on_stored: Vec<((DServerId, FragmentId), Task)>,
}

/// In-process D servers addressed by id: staging writes each fragment at the server its
/// placement names ([`PlacementChunkStore`]); a pass's fleet reaches each through its own
/// [`Server`], which judges a write's deadline on the test's clock as a D server does — before it
/// stores the bytes (`WriteDeadlineExpired::if_elapsed`), and once more after
/// (`WriteDeadlineExpired::if_publication_unverified`).
#[derive(Clone)]
struct Fleet {
    state: Arc<Mutex<FleetState>>,
    clock: ManualClock,
}

impl Fleet {
    fn new(clock: ManualClock) -> Self {
        let mut state = FleetState::default();
        for id in ALL {
            state.held.insert(id, HashMap::new());
        }
        Self {
            state: Arc::new(Mutex::new(state)),
            clock,
        }
    }

    fn put(&self, dserver: DServerId, frag: FragmentId, bytes: Bytes) {
        let mut state = self.state.lock().unwrap();
        state.held.entry(dserver).or_default().insert(frag, bytes);
    }

    fn take(&self, dserver: DServerId, frag: FragmentId) -> Option<Bytes> {
        let mut state = self.state.lock().unwrap();
        state.held.get_mut(&dserver)?.remove(&frag)
    }

    fn holds(&self, dserver: DServerId, frag: FragmentId) -> Option<Bytes> {
        let state = self.state.lock().unwrap();
        state.held.get(&dserver)?.get(&frag).cloned()
    }

    fn listed(&self, dserver: DServerId) -> Vec<FragmentId> {
        let state = self.state.lock().unwrap();
        let held = state.held.get(&dserver);
        held.map(|held| held.keys().copied().collect())
            .unwrap_or_default()
    }

    fn arrivals(&self) -> Vec<(DServerId, FragmentId, Option<u64>)> {
        self.state.lock().unwrap().arrivals.clone()
    }

    /// Run `task` once the next write of `frag` to `dserver` is stored, before it is answered.
    fn when_a_write_is_stored(&self, dserver: DServerId, frag: FragmentId, task: Task) {
        self.state
            .lock()
            .unwrap()
            .on_stored
            .push(((dserver, frag), task));
    }
}

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> StoreResult<()> {
        Err("Fleet: a write must address a D server".into())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        let state = self.state.lock().unwrap();
        Ok(state.held.values().find_map(|held| held.get(&id).cloned()))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let state = self.state.lock().unwrap();
        Ok(state
            .held
            .values()
            .flat_map(|held| held.keys().copied())
            .collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        for held in self.state.lock().unwrap().held.values_mut() {
            held.remove(&id);
        }
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

#[async_trait]
impl PlacementChunkStore for Fleet {
    async fn get_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
    ) -> StoreResult<Option<Bytes>> {
        Ok(self.holds(dserver, id))
    }

    async fn put_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
        fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> StoreResult<()> {
        self.put(dserver, id, fragment);
        Ok(())
    }
}

/// One D server of a [`Fleet`], as a pass's fleet lists it.
struct Server {
    id: DServerId,
    fleet: Fleet,
}

#[async_trait]
impl ChunkStore for Server {
    async fn put_fragment(
        &self,
        id: FragmentId,
        bytes: Bytes,
        deadline_millis: Option<u64>,
    ) -> StoreResult<()> {
        self.fleet
            .state
            .lock()
            .unwrap()
            .arrivals
            .push((self.id, id, deadline_millis));
        if let Some(deadline) = deadline_millis {
            let now = self.fleet.clock.now_millis();
            if let Some(refusal) = WriteDeadlineExpired::if_elapsed(id, deadline, now) {
                return Err(Box::new(refusal));
            }
        }
        self.fleet.put(self.id, id, bytes);
        let stored = {
            let mut state = self.fleet.state.lock().unwrap();
            let at = state
                .on_stored
                .iter()
                .position(|(at, _)| *at == (self.id, id));
            at.map(|at| state.on_stored.remove(at).1)
        };
        if let Some(task) = stored {
            task().await;
        }
        if let Some(deadline) = deadline_millis {
            let now = self.fleet.clock.now_millis();
            if let Some(unverified) =
                WriteDeadlineExpired::if_publication_unverified(id, deadline, now)
            {
                return Err(Box::new(unverified));
            }
        }
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        Ok(self.fleet.holds(self.id, id))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        Ok(self.fleet.listed(self.id))
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        self.fleet.take(self.id, id);
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the rig ───────────────────────────────

/// A position's mark as read when a write there was stored: `None` until the write lands.
type Seen = Arc<Mutex<Option<Option<Bytes>>>>;

/// One store, one fleet, one clock — every pass's one time source.
struct Rig {
    store: Arc<Store>,
    fleet: Fleet,
    clock: ManualClock,
    next_chunk: Arc<AtomicU64>,
}

async fn elect() -> (FencedZone, Custodian) {
    let coord = MemCoordination::new();
    let custodian = Custodian::elect(&coord, "zone-staged-in-place-marks")
        .await
        .expect("leader election over the in-memory coordination seam");
    let mut zone = FencedZone::new();
    zone.install(custodian.leadership());
    (zone, custodian)
}

/// Each server of `view` in a failure domain of its own, named after it.
fn topology(view: &[DServerId]) -> Topology {
    let mut topology = Topology::default();
    for &id in view {
        topology.register(id, format!("d{id}"));
    }
    topology
}

impl Rig {
    async fn new() -> Self {
        let clock = ManualClock::new(T0);
        let rig = Self {
            store: Arc::new(Store::new()),
            fleet: Fleet::new(clock.clone()),
            clock,
            next_chunk: Arc::new(AtomicU64::new(0xC0_0000)),
        };
        rig.store
            .plant(vec![(md::bucket_key(BUCKET), Bytes::from_static(MARKER))])
            .await;
        rig
    }

    /// A session made by Create, numbered `n`, targeting the object.
    async fn session(&self, n: u64) -> UploadId {
        let request = CreateRequest {
            bucket: BUCKET,
            parent: ROOT,
            object: OBJECT,
            content_type: None,
            created_at_millis: 1_000,
            clock_source: "wall",
        };
        let nonce = SegmentNonce::new(format!("{:032x}", 0x5e60_0000 + n)).unwrap();
        let created = create_session(
            &self.store.inner,
            &profile(),
            &request,
            &mut Fixed(Some((upload_id(n), nonce))),
        )
        .await
        .unwrap();
        let CreateOutcome::Created { upload_id } = created else {
            panic!("expected Created, got {created:?}");
        };
        upload_id
    }

    /// `UploadPart` of `body` as part 1 of `id`, attempt `a`, through the production verb
    /// (reserve, stage, commit), RS(2,1) over [`STAGED`]: the one chunk its part record names.
    async fn upload(&self, id: &UploadId, a: u64, body: Bytes) -> ChunkRef {
        self.upload_over(id, a, body, RS21, &STAGED).await
    }

    /// [`Self::upload`] of a `scheme` chunk over `servers`, one fragment on each.
    async fn upload_over(
        &self,
        id: &UploadId,
        a: u64,
        body: Bytes,
        scheme: EcScheme,
        servers: &[DServerId],
    ) -> ChunkRef {
        let topology = topology(servers);
        let attempt_id = attempt(a);
        let request = StageRequest {
            upload_id: id,
            part_number: part_no(1),
            attempt_id: &attempt_id,
            max_inflight_parts: MAX_INFLIGHT_PARTS,
            lease_ttl_millis: 10_000,
            chunk_size: 256,
            scheme,
            topology: &topology,
            write_window_millis: 3_000,
            max_part_chunks: MAX_PART_CHUNKS,
            body_idle_millis: 1_000_000,
        };
        let mut runtime = Runtime {
            clock: self.clock.clone(),
            next_chunk: Arc::clone(&self.next_chunk),
        };
        let piece: StoreResult<Bytes> = Ok(body);
        let outcome = upload_part(
            &self.store.inner,
            &self.fleet,
            &mut runtime,
            &request,
            stream::iter(vec![piece]),
        )
        .await;
        assert!(
            matches!(outcome, Ok(UploadPartOutcome::Committed { .. })),
            "{outcome:?}"
        );
        let stored = self.store.value(&part_key(id, part_no(1))).await.unwrap();
        let chunks = decode_part_record(&stored).unwrap().chunks().to_vec();
        assert_eq!(chunks.len(), 1, "one chunk a part");
        let mut placed = chunks[0].placement.clone();
        placed.sort_unstable();
        assert_eq!(placed, servers.to_vec(), "one fragment on each server");
        chunks.into_iter().next().unwrap()
    }

    fn servers(&self, view: &[DServerId]) -> Vec<Server> {
        view.iter()
            .map(|&id| Server {
                id,
                fleet: self.fleet.clone(),
            })
            .collect()
    }

    /// One fenced reconstruction step over the D servers of `view` — its retirement leg after
    /// reconstruction, as the deployed loop runs it with no reaper — its context's clock and its
    /// `now_millis` one source.
    async fn repair(&self, view: &[DServerId]) -> Result<Reconciled, ReconcileError> {
        self.repair_over(view, &topology(view)).await
    }

    /// [`Self::repair`] over the D servers of `view`, placed by `topology`.
    async fn repair_over(
        &self,
        view: &[DServerId],
        topology: &Topology,
    ) -> Result<Reconciled, ReconcileError> {
        let (zone, custodian) = elect().await;
        let servers = self.servers(view);
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let ctx = ReconstructionContext {
            meta: &*self.store,
            fleet: &fleet,
            topology,
            unreachable: &[],
            clock: &self.clock,
            staged_write_window_millis: W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: Tombstone::Retain,
        };
        let now = self.clock.now_millis();
        reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, now).await
    }

    /// One fenced GC-only step over every D server at the clock's reading: no drain runs.
    async fn gc(&self) -> Reconciled {
        let (zone, custodian) = elect().await;
        let servers = self.servers(&ALL);
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta: &*self.store,
            fleet: &fleet,
            grace_window_millis: GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: profile(),
        };
        let now = self.clock.now_millis();
        reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
            .await
            .expect("the GC step never fails")
    }

    /// GC-only steps until one changes nothing.
    async fn gc_until_quiet(&self) {
        for _ in 0..6 {
            if self.gc().await != Reconciled::Changed {
                return;
            }
        }
        panic!("GC never settled");
    }

    /// `dserver` loses `frag`, and the repair is owed.
    async fn lose(&self, dserver: DServerId, frag: FragmentId) {
        assert!(
            self.fleet.take(dserver, frag).is_some(),
            "{frag:?} was there"
        );
        repair::enqueue_repair(&*self.store, frag.chunk, "scrub")
            .await
            .unwrap();
    }

    async fn owed(&self, chunk: ChunkId) -> bool {
        repair::queued_repairs(&*self.store)
            .await
            .unwrap()
            .contains(&chunk)
    }

    /// Read `position`'s mark once the next write there is stored, before it is answered; the
    /// returned cell holds `Some(mark)` once the write landed.
    fn mark_when_written(&self, position: (DServerId, FragmentId)) -> Seen {
        let seen: Seen = Arc::default();
        let (store, cell) = (Arc::clone(&self.store), Arc::clone(&seen));
        let key = orphan_key(position.0, position.1);
        self.fleet.when_a_write_is_stored(
            position.0,
            position.1,
            Box::new(move || {
                Box::pin(async move {
                    *cell.lock().unwrap() = Some(store.inner.get(&key).await.unwrap());
                })
            }),
        );
        seen
    }

    async fn mark(&self, (dserver, frag): (DServerId, FragmentId)) -> Option<Bytes> {
        self.store.value(&orphan_key(dserver, frag)).await
    }

    async fn plant_mark(&self, (dserver, frag): (DServerId, FragmentId), value: Bytes) {
        self.store
            .plant(vec![(orphan_key(dserver, frag), value)])
            .await;
    }

    /// Whether `dserver` holds `frag` intact, with its identity and `chunk`'s scheme.
    fn holds_intact(&self, chunk: &ChunkRef, (dserver, frag): (DServerId, FragmentId)) -> bool {
        self.fleet
            .holds(dserver, frag)
            .is_some_and(|bytes| repair::fragment_intact(&bytes, frag, chunk.scheme))
    }

    /// No position of `chunk`'s placement holds any mark, but one naming one of `allowed` (a
    /// retirement's own event).
    async fn assert_unmarked_but(&self, chunk: &ChunkRef, allowed: &[String], what: &str) {
        for position in positions(chunk) {
            let Some(stored) = self.mark(position).await else {
                continue;
            };
            let mark = decode_orphan_mark(&stored).expect("a mark of one of the three shapes");
            assert!(
                mark.event()
                    .is_some_and(|event| allowed.iter().any(|a| a == event)),
                "{what}: {position:?}, a position the placement names, is marked {mark:?}"
            );
        }
    }

    /// Reconstruction steps over [`STAGED`] until `chunk`'s obligation is gone, at most six.
    async fn drain_obligation(&self, chunk: ChunkId) {
        for _ in 0..6 {
            if !self.owed(chunk).await {
                return;
            }
            self.repair(&STAGED).await.expect("the step runs");
        }
        assert!(!self.owed(chunk).await, "the obligation never drained");
    }

    /// Reconstruction steps until every `part:` and `psum:` record of `id` is retired.
    async fn retire_records(&self, id: &UploadId) {
        for _ in 0..8 {
            let parts = self.store.inner.scan(&mp::part_range(id)).await.unwrap();
            let sums = self.store.inner.scan(&mp::psum_range(id)).await.unwrap();
            if parts.is_empty() && sums.is_empty() {
                return;
            }
            self.repair(&STAGED).await.expect("the step runs");
        }
        panic!("the part's records were never retired");
    }
}

// ─────────────────────────────── (S1) ───────────────────────────────

/// How an S1 move is stopped after its write lands and before its adoption commits.
#[derive(Clone, Copy, Debug)]
enum Interrupt {
    /// A production Complete publishing the part lands, in the write's hook.
    Complete,
    /// A production Abort lands, in the write's hook.
    Abort,
    /// The adoption commit fails with a store fault.
    Fault,
    /// The step is dropped while held at its adoption.
    Crash,
}

/// What one interrupted in-place rebuild left: the mark the in-place position held when its
/// write was stored, and the events of the retirement obligations an Abort installed.
struct Interrupted {
    at_write: Option<Bytes>,
    teardown: Vec<String>,
}

/// Rebuild fragment `index` of `chunk` (part 1 of `id`) in place — its server is up, and over
/// [`STAGED`] its own domain is the only free one — and stop the move by `interrupt`. The
/// position's mark is read inside the write's hook, after the move's batch committed and the
/// write landed, before the hook's own Complete or Abort and before any drain runs.
async fn interrupt_in_place(
    rig: &Rig,
    id: &UploadId,
    chunk: &ChunkRef,
    index: u16,
    interrupt: Interrupt,
) -> Interrupted {
    let position = (chunk.placement[usize::from(index)], frag(chunk, index));
    let seen: Seen = Arc::default();
    let teardown: Arc<Mutex<Vec<String>>> = Arc::default();
    {
        let (store, seen, teardown, id) = (
            Arc::clone(&rig.store),
            Arc::clone(&seen),
            Arc::clone(&teardown),
            id.clone(),
        );
        let key = orphan_key(position.0, position.1);
        let task: Task = Box::new(move || {
            Box::pin(async move {
                let at_write = store.inner.get(&key).await.unwrap();
                *seen.lock().unwrap() = Some(at_write);
                match interrupt {
                    Interrupt::Complete => complete(&store.inner, &id, INODE).await,
                    Interrupt::Abort => {
                        let aborted = abort_session(&store.inner, &id).await;
                        assert!(matches!(aborted, Ok(AbortOutcome::Fenced)), "{aborted:?}");
                        let events = retirement_events(&store.inner).await;
                        assert!(!events.is_empty(), "the Abort's teardown obligation");
                        teardown.lock().unwrap().extend(events);
                    }
                    Interrupt::Fault | Interrupt::Crash => {}
                }
            })
        });
        rig.fleet
            .when_a_write_is_stored(position.0, position.1, task);
    }
    let outcome = match interrupt {
        Interrupt::Complete | Interrupt::Abort => Some(rig.repair(&STAGED).await),
        Interrupt::Fault => {
            rig.store.arm(adoption(id), Act::Fault);
            Some(rig.repair(&STAGED).await)
        }
        Interrupt::Crash => {
            let hold = Hold::default();
            rig.store.arm(adoption(id), Act::Before(hold.clone()));
            let step = rig.repair(&STAGED);
            tokio::pin!(step);
            tokio::select! {
                _ = &mut step => panic!("the move never reached its adoption"),
                () = hold.reached.notified() => {}
            }
            None
        }
    };
    let at_write = seen
        .lock()
        .unwrap()
        .take()
        .expect("the in-place write was never stored, so the move was not stopped after it");
    match (interrupt, outcome) {
        (Interrupt::Fault, Some(outcome)) => assert!(
            outcome.is_err(),
            "a store fault on the adoption must fail the step: {outcome:?}"
        ),
        (_, Some(outcome)) => assert_ne!(
            outcome.expect("the step runs"),
            Reconciled::Changed,
            "{interrupt:?}: a step whose adoption lost reported Changed"
        ),
        (_, None) => {}
    }
    let teardown = teardown.lock().unwrap().clone();
    Interrupted { at_write, teardown }
}

/// A stale mark planted on the in-place position before the move.
#[derive(Clone, Copy, Debug)]
enum Stale {
    Legacy,
    AnotherMove,
}

/// **(S1)** An `Open` upload's committed part loses fragment 2 from a server still up; the
/// re-place rebuilds it in place and is stopped by `interrupt` after the write lands. Read in the
/// write's hook, before any drain, the position holds no `orphan:` key — a planted stale mark
/// already gone. Then: the rebuilt fragment is on its server; no position of the placement holds
/// the move's pre-mark or the planted mark (after an Abort, only the marks its teardown drain
/// wrote); and within the next steps the obligation drains with no other mark.
async fn s1(interrupt: Interrupt, stale: Option<Stale>) {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let index = 2;
    let position = (chunk.placement[usize::from(index)], frag(&chunk, index));
    rig.lose(position.0, position.1).await;
    let planted = stale.map(|stale| match stale {
        Stale::Legacy => legacy(1_000),
        Stale::AnotherMove => other_moves_mark(chunk.id, T0 - 5_000),
    });
    if let Some(planted) = &planted {
        rig.plant_mark(position, planted.clone()).await;
    }
    let what = format!("{interrupt:?}, stale {stale:?}");

    let Interrupted { at_write, teardown } =
        interrupt_in_place(&rig, &id, &chunk, index, interrupt).await;

    assert_eq!(
        at_write, None,
        "{what}: the in-place position was marked when its write landed, before any drain ran"
    );
    assert!(
        rig.holds_intact(&chunk, position),
        "{what}: the rebuilt fragment is not on its server"
    );
    for position in positions(&chunk) {
        if let Some(stored) = rig.mark(position).await {
            assert!(
                !is_premark(&stored, chunk.id, T0),
                "{what}: the move's pre-mark outlived it on {position:?}"
            );
            assert_ne!(
                Some(&stored),
                planted.as_ref(),
                "{what}: the planted stale mark outlived the move on {position:?}"
            );
        }
    }
    rig.assert_unmarked_but(&chunk, &teardown, &what).await;

    rig.clock.advance(1_000);
    rig.drain_obligation(chunk.id).await;
    rig.assert_unmarked_but(&chunk, &teardown, &what).await;
}

#[tokio::test]
async fn s1_a_a_complete_between_the_write_and_the_adoption_leaves_no_mark() {
    s1(Interrupt::Complete, None).await;
}

#[tokio::test]
async fn s1_b_an_abort_between_the_write_and_the_adoption_leaves_only_its_teardown_marks() {
    s1(Interrupt::Abort, None).await;
}

#[tokio::test]
async fn s1_c_a_store_fault_on_the_adoption_leaves_no_mark() {
    s1(Interrupt::Fault, None).await;
}

#[tokio::test]
async fn s1_d_a_step_dropped_at_its_adoption_leaves_no_mark() {
    s1(Interrupt::Crash, None).await;
}

#[tokio::test]
async fn s1_e_a_stale_legacy_mark_is_cleared_before_the_write() {
    s1(Interrupt::Fault, Some(Stale::Legacy)).await;
}

#[tokio::test]
async fn s1_e_another_moves_mark_is_cleared_before_the_write() {
    s1(Interrupt::Fault, Some(Stale::AnotherMove)).await;
}

// ─────────────────────────────── (S2) ───────────────────────────────

/// How an S2 leg's part comes to be published over an interrupted in-place rebuild.
#[derive(Clone, Copy, Debug)]
enum Start {
    /// S1(a): the Complete itself lands between the write and the adoption.
    Fenced,
    /// S1(c), then a production Complete.
    Faulted,
    /// Two in-place rebuilds of the chunk, fragments 1 then 2, each losing its adoption to a
    /// store fault, then a production Complete (#1083's iteration-9 probe).
    Twice,
}

/// **(S2)** From `start`: reconstruction steps until the records drain has retired the part's
/// `part:`/`psum:` records; the clock past twice the grace; a production Complete supersedes the
/// object. GC-only steps inside the supersede's grace reclaim no fragment of the superseded
/// generation. Reconstruction steps then drain its obligation, marking every one of its
/// positions, and GC reclaims each fragment only once its drain mark is past grace.
async fn s2(start: Start) {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let rebuilt_at = rig.clock.now_millis();
    let rebuilds: &[u16] = match start {
        Start::Fenced | Start::Faulted => &[2],
        Start::Twice => &[1, 2],
    };
    for &index in rebuilds {
        let position = (chunk.placement[usize::from(index)], frag(&chunk, index));
        rig.lose(position.0, position.1).await;
        let interrupt = match start {
            Start::Fenced => Interrupt::Complete,
            Start::Faulted | Start::Twice => Interrupt::Fault,
        };
        interrupt_in_place(&rig, &id, &chunk, index, interrupt).await;
        assert!(rig.holds_intact(&chunk, position), "{start:?}: rebuilt");
        rig.clock.advance(1_000);
    }
    if !matches!(start, Start::Fenced) {
        complete(&rig.store.inner, &id, INODE).await;
    }

    rig.retire_records(&id).await;
    let past = rebuilt_at + 2 * GRACE + 1;
    if rig.clock.now_millis() < past {
        rig.clock.set(past);
    }

    let replacement = rig.session(2).await;
    rig.upload(&replacement, 2, body(2)).await;
    complete(&rig.store.inner, &replacement, SUPERSEDING).await;
    let generations = rig.store.inner.scan(b"retire:bytes:g:").await.unwrap();
    assert_eq!(
        generations.len(),
        1,
        "the superseded generation's obligation"
    );
    let (obligation, value) = generations.into_iter().next().unwrap();
    let (_, token, _) = decode_retire_obligation(&obligation, &value).unwrap();
    let event = token.to_string();

    for _ in 0..2 {
        rig.gc().await;
    }
    for (dserver, frag) in positions(&chunk) {
        assert!(
            rig.fleet.holds(dserver, frag).is_some(),
            "{start:?}: GC reclaimed {frag:?} on {dserver} inside the supersede's grace, before \
             the drain marked it"
        );
    }

    for _ in 0..8 {
        if rig.store.value(&obligation).await.is_none() {
            break;
        }
        rig.repair(&STAGED).await.expect("the step runs");
    }
    assert!(
        rig.store.value(&obligation).await.is_none(),
        "{start:?}: the superseded generation's obligation drained"
    );
    let mut stamps = Vec::new();
    for position in positions(&chunk) {
        let stored = rig.mark(position).await;
        let stored = stored.unwrap_or_else(|| panic!("{position:?} is unmarked after the drain"));
        let mark = decode_orphan_mark(&stored).unwrap();
        assert_eq!(mark.event(), Some(event.as_str()), "{position:?}");
        stamps.push(mark.orphaned_at_millis());
    }
    let earliest = *stamps.iter().min().unwrap();

    rig.clock.set(earliest + GRACE - 1);
    for _ in 0..2 {
        rig.gc().await;
    }
    for (dserver, frag) in positions(&chunk) {
        assert!(
            rig.fleet.holds(dserver, frag).is_some(),
            "{start:?}: GC reclaimed {frag:?} on {dserver} inside its drain mark's grace"
        );
    }

    rig.clock.set(*stamps.iter().max().unwrap() + GRACE + 1);
    rig.gc_until_quiet().await;
    for (dserver, frag) in positions(&chunk) {
        assert!(
            rig.fleet.holds(dserver, frag).is_none(),
            "{start:?}: {frag:?} on {dserver} survived its drain mark's grace"
        );
    }
}

#[tokio::test]
async fn s2_a_superseded_part_published_by_the_fencing_complete_is_reclaimed_only_after_its_drain()
{
    s2(Start::Fenced).await;
}

#[tokio::test]
async fn s2_a_superseded_part_whose_adoption_faulted_is_reclaimed_only_after_its_drain() {
    s2(Start::Faulted).await;
}

#[tokio::test]
async fn s2_two_lost_in_place_adoptions_leave_every_fragment_to_the_drain() {
    s2(Start::Twice).await;
}

// ─────────────────────────────── (S3) ───────────────────────────────

/// **(S3)** An RS(2,2) chunk on servers 0–3 loses fragment 0 from its server, still up, and
/// fragment 1 with its server, which leaves the fleet; server 4 joins. The move rebuilds fragment
/// 0 in place (its server's domain sorts before server 4's, and the selector gives the lower
/// fragment the first free domain) and fragment 1 on server 4, and its adoption is lost to a
/// store fault. Server 4's position holds the move's pre-mark; the in-place position holds no
/// mark; and past the grace GC reclaims what landed on server 4, while the in-place fragment stays
/// named.
#[tokio::test]
async fn s3_a_mixed_move_marks_only_its_new_position() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload_over(&id, 1, body(1), RS22, &WIDE).await;
    let in_place = (chunk.placement[0], frag(&chunk, 0));
    let gone = (chunk.placement[1], frag(&chunk, 1));
    let moved = (NEW, frag(&chunk, 1));
    rig.lose(in_place.0, in_place.1).await;
    rig.lose(gone.0, gone.1).await;
    rig.store.arm(adoption(&id), Act::Fault);

    let outcome = rig
        .repair(&[in_place.0, chunk.placement[2], chunk.placement[3], NEW])
        .await;

    assert!(
        outcome.is_err(),
        "a store fault fails the step: {outcome:?}"
    );
    assert!(rig.holds_intact(&chunk, in_place), "rebuilt in place");
    assert!(rig.holds_intact(&chunk, moved), "rebuilt on the new server");
    let premark = rig.mark(moved).await;
    assert!(
        premark
            .as_deref()
            .is_some_and(|b| is_premark(b, chunk.id, T0)),
        "the new position must hold the move's pre-mark: {premark:?}"
    );
    assert_eq!(
        rig.mark(in_place).await,
        None,
        "the in-place position must hold no mark"
    );

    rig.clock.advance(GRACE + 1);
    rig.gc_until_quiet().await;
    assert!(
        rig.fleet.holds(moved.0, moved.1).is_none(),
        "GC must reclaim what landed on the new position after its pre-mark's grace"
    );
    assert!(
        rig.holds_intact(&chunk, in_place),
        "the in-place fragment is named, and stays"
    );
}

/// **(S3, swapped)** An RS(2,2) chunk on servers 0–3 loses fragments 0 and 1 from their servers,
/// both still up, and server 0 is busier than server 1, so the selector hands fragment 0 the
/// domain of the server the part record names for fragment 1, and fragment 1 the other: each
/// fragment moves to a server the placement names, but for another fragment. Neither position is
/// in place — the part record names neither — so each is pre-marked before its write lands; the
/// adoption is lost to a store fault, and both pre-marks stand over what landed, the positions
/// the part record names stay unmarked, and past the grace GC reclaims both written fragments.
#[tokio::test]
async fn s3_fragments_swapping_servers_the_placement_names_are_both_pre_marked() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload_over(&id, 1, body(1), RS22, &WIDE).await;
    let (p0, p1) = (chunk.placement[0], chunk.placement[1]);
    let named = [(p0, frag(&chunk, 0)), (p1, frag(&chunk, 1))];
    let swapped = [(p1, frag(&chunk, 0)), (p0, frag(&chunk, 1))];
    for (dserver, frag) in named {
        rig.lose(dserver, frag).await;
    }
    let seen = swapped.map(|position| rig.mark_when_written(position));
    rig.store.arm(adoption(&id), Act::Fault);
    let mut busy = topology(&WIDE);
    busy.set_utilization(p0, 10);

    let outcome = rig.repair_over(&WIDE, &busy).await;

    assert!(
        outcome.is_err(),
        "a store fault fails the step: {outcome:?}"
    );
    for (position, seen) in swapped.iter().zip(&seen) {
        let at_write = seen.lock().unwrap().take();
        let at_write = at_write.unwrap_or_else(|| panic!("no write landed on {position:?}"));
        assert!(
            at_write
                .as_deref()
                .is_some_and(|b| is_premark(b, chunk.id, T0)),
            "{position:?}, a position the part record does not name, must be pre-marked when \
             its write lands: {at_write:?}"
        );
        assert!(rig.holds_intact(&chunk, *position), "{position:?} written");
        let after = rig.mark(*position).await;
        assert!(
            after
                .as_deref()
                .is_some_and(|b| is_premark(b, chunk.id, T0)),
            "{position:?}: the lost adoption leaves its pre-mark over what landed: {after:?}"
        );
    }
    for position in named {
        assert_eq!(
            rig.mark(position).await,
            None,
            "{position:?}, a position the part record names, must hold no mark"
        );
    }

    rig.clock.advance(GRACE + 1);
    rig.gc_until_quiet().await;
    for (dserver, frag) in swapped {
        assert!(
            rig.fleet.holds(dserver, frag).is_none(),
            "GC must reclaim {frag:?} on {dserver}, which no record names, after its pre-mark's \
             grace"
        );
    }
}

// ─────────────────────────────── (S4) ───────────────────────────────

/// **(S4a)** The chunk loses fragment 1 with its server; server 4 joins. Its pre-mark stands at
/// server 4's position when the write lands there, and the adoption consumes it, repoints the
/// part record and marks the vacated position.
#[tokio::test]
async fn s4_a_a_new_position_is_pre_marked_and_its_adoption_consumes_the_mark() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let gone = (chunk.placement[1], frag(&chunk, 1));
    let moved = (NEW, frag(&chunk, 1));
    rig.lose(gone.0, gone.1).await;
    let seen = rig.mark_when_written(moved);

    let outcome = rig
        .repair(&[chunk.placement[0], chunk.placement[2], NEW])
        .await;

    let at_write = seen.lock().unwrap().take().expect("the write landed");
    assert!(
        at_write
            .as_deref()
            .is_some_and(|b| is_premark(b, chunk.id, T0)),
        "the new position must be pre-marked when its write lands: {at_write:?}"
    );
    assert_eq!(outcome.expect("the step runs"), Reconciled::Changed);
    let stored = rig.store.value(&part_key(&id, part_no(1))).await.unwrap();
    let placement = decode_part_record(&stored).unwrap().chunks()[0]
        .placement
        .clone();
    assert_eq!(placement[1], NEW, "the part record names the new server");
    assert_eq!(
        rig.mark(moved).await,
        None,
        "the adoption consumed the pre-mark"
    );
    assert!(
        rig.mark(gone).await.is_some(),
        "the vacated position is marked"
    );
    assert!(!rig.owed(chunk.id).await, "the obligation drained");
}

/// **(S4b)** A production Complete lands just before the batch of a move whose only destination
/// is in place: the batch — committed even though it marks nothing — loses on the session pin,
/// no write is sent, and the obligation stays queued. (The step itself may report `Changed`: its
/// retirement leg retires the published part's records.)
#[tokio::test]
async fn s4_b_a_complete_before_an_all_in_place_batch_makes_it_lose() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let position = (chunk.placement[2], frag(&chunk, 2));
    rig.lose(position.0, position.1).await;
    let completed = Arc::new(AtomicBool::new(false));
    {
        let when = premark_batch(&id, position);
        let (store, completed, id) = (Arc::clone(&rig.store), Arc::clone(&completed), id.clone());
        rig.store.arm(
            when,
            Act::First(Box::new(move || {
                Box::pin(async move {
                    complete(&store.inner, &id, INODE).await;
                    completed.store(true, Ordering::SeqCst);
                })
            })),
        );
    }

    let outcome = rig.repair(&STAGED).await;

    assert!(
        completed.load(Ordering::SeqCst),
        "the move committed no batch before its write, so the Complete never raced it"
    );
    outcome.expect("the step runs");
    assert_eq!(rig.fleet.arrivals(), vec![], "no write may be sent");
    assert!(rig.fleet.holds(position.0, position.1).is_none());
    assert!(
        rig.owed(chunk.id).await,
        "the lost batch keeps the obligation"
    );
    assert_eq!(rig.mark(position).await, None);
}

/// **(S4c)** The in-place position carries a stale mark, which another writer replaces after the
/// move read it and before its batch commits: the batch, conditional on the bytes it read, loses,
/// no write is sent, and the other writer's mark stands byte-identical.
#[tokio::test]
async fn s4_c_a_mark_changed_after_the_move_read_it_makes_the_batch_lose() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let position = (chunk.placement[2], frag(&chunk, 2));
    rig.lose(position.0, position.1).await;
    rig.plant_mark(position, legacy(1_000)).await;
    {
        let store = Arc::clone(&rig.store);
        let key = orphan_key(position.0, position.1);
        rig.store.arm(
            premark_batch(&id, position),
            Act::First(Box::new(move || {
                Box::pin(async move { store.plant(vec![(key, legacy(2_000))]).await })
            })),
        );
    }

    let outcome = rig.repair(&STAGED).await;

    assert_ne!(outcome.expect("the step runs"), Reconciled::Changed);
    assert_eq!(rig.fleet.arrivals(), vec![], "no write may be sent");
    assert_eq!(
        rig.mark(position).await,
        Some(legacy(2_000)),
        "the other writer's mark must stand byte-identical"
    );
}

/// **(S4d)** The clock moves on while the pass assesses the chunk, after the pass started and
/// before the move's batch: the in-place write carries the deadline fixed at the batch's own
/// stamp, `stamp + W_write`, never the pass's start.
#[tokio::test]
async fn s4_d_an_in_place_write_carries_the_batch_stamps_deadline() {
    let rig = Rig::new().await;
    let id = rig.session(1).await;
    let chunk = rig.upload(&id, 1, body(1)).await;
    let position = (chunk.placement[2], frag(&chunk, 2));
    rig.lose(position.0, position.1).await;
    let pass_start = rig.clock.now_millis();
    {
        let clock = rig.clock.clone();
        rig.store
            .after_reading(orphan_key(position.0, position.1), move || {
                clock.advance(500)
            });
    }

    let outcome = rig.repair(&STAGED).await;

    assert_eq!(outcome.expect("the step runs"), Reconciled::Changed);
    assert_eq!(
        rig.fleet.arrivals(),
        vec![(
            position.0,
            position.1,
            Some(pass_start + 500 + W_WRITE_MILLIS)
        )],
        "one in-place write, with the deadline its batch's stamp fixes"
    );
    assert!(rig.holds_intact(&chunk, position));
    assert_eq!(rig.mark(position).await, None);
    assert!(!rig.owed(chunk.id).await);
}
