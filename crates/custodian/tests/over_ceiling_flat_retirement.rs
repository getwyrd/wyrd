//! Issue #1180 — a sound flat object is always removable: one whose `retire:bytes:g:` obligation
//! would be past the 99,931 bytes an obligation is installed within, while its own record is one
//! the store holds (at most 100,000 bytes), can be deleted, overwritten and replaced by a multipart
//! Complete, and its fragments are then reclaimed.
//!
//! Driven through the production writers (`write::write_new_object`, `metadata::unlink`,
//! `metadata::commit_chunk_map_superseding`, `write::commit_overwrite`, multipart Complete) and
//! only through `reconcile_step` with the contexts the deployed loop passes, over the in-memory
//! redb store behind a wrapper that records every batch sent. The orphan-identity marker is made
//! valid by running the production cleanup, never planted.
//!
//! * **(a)** A flat RS(6,3) object whose record fits 100,000 bytes and whose obligation would be
//!   99,967: the unlink, the unleased and the leased overwrite each commit, in one batch within 500
//!   operations and 5,000,000 bytes. One millisecond before the grace ends every old fragment is
//!   still there; past it every one is gone and no `retire:`, `orphan:` or `seg:` record is left.
//! * **(b)** A Complete over such an object publishes and the old fragments go the same way. No
//!   pass ever holds an obligation: at 99,967 bytes the drain's first position alone takes the
//!   whole obligation past 100,000, so one installed that long is held for good.
//! * **(c)** A record of exactly 100,000 bytes behaves as in (a) and (b). One whose obligation is
//!   exactly 99,931 bytes is retired by that obligation alone, which names its chunks itself.
//! * **(d)** Damaged objects are refused still: a wrong-length placement or a scheme the coder does
//!   not support in an object of that size, and a segmented object missing a segment. The unlink and
//!   the overwrites write nothing; a Complete publishes nothing, adds no obligation, and releases its
//!   fence (epoch plus two).
//! * **(e)** Every other publication past the operation budget is refused `BatchOverOps`, and every
//!   one past the byte budget `BatchOverBytes`, over a prior of that size too.
//! * **(f)** The same holds, within the same budgets, for the objects that would cost the most to
//!   retire any other way: chunks of 500 fragments, each as many marks as a batch has operations; a
//!   chunk the map names twice; and, for the unlink alone, a record written before placement was
//!   recorded, whose chunk list is a quarter longer encoded again than stored. The one long list
//!   that is refused is damage: a run of chunks of no bytes, which no writer makes.
//! * **(g)** An inode id handed out again gives two such objects one obligation key. A drain of the
//!   first still in flight when the second is deleted never takes the second's obligation for its
//!   own, and both objects' fragments are reclaimed.
//!
//! Every bound is a literal here, and nothing names a symbol the change adds.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::future::Future;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::inode_alloc::{allocate, AllocRuntime, NEXT_INODE_KEY};
use wyrd_core::metadata::{
    self as md, orphan_key, ChunkMap, ChunkRef, DirentRecord, EcScheme, InodeId, InodeRecord,
    ObjectMeta, SegmentGroup, SegmentNonce, SegmentRecord,
};
use wyrd_core::multipart::complete::{
    complete_upload, CompleteError, CompleteRequest, FenceState, NamedParts, PublishRequest, Stop,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::{
    self as mp, decode_retire_obligation, mpu_key, part_key, psum_key, retire_key, Budget,
    CompleteOutcome, CreateOutcome, Digest, PartNumber, PartSummary, RecordError, RetireMode,
    RetireToken, RetiredMap, SessionState, UploadId, WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_core::staged_publication::{publish, Phase, Publication, PublicationError, RootTarget};
use wyrd_core::write::{
    commit_overwrite, intent, plan_write, release, write_new_object, WritePlan,
};
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::orphan_identity::MARKER_KEY;
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReaperContext,
    ReaperPolicy, Reconciled, ReconstructionContext,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    PlacementChunkStore, Result as StoreResult, WriteBatch,
};

// ─────────────────────────────── the bounds, as literals ───────────────────────────────

/// The longest value the store holds.
const VALUE_CEILING: usize = 100_000;
/// The longest value an obligation is installed at: the ceiling less the drain's widest position.
const OBLIGATION_CEILING: usize = 99_931;
/// The shortest position the drain can write into a `{generation}` obligation.
const SHORTEST_POSITION: usize = 46;
/// The obligation of the issue's reproduction: past the ceiling, and past it by enough that the
/// drain's first step cannot write its position back.
const STUCK_OBLIGATION: usize = 99_967;
const MAX_OPS: usize = 500;
const MAX_BYTES: usize = 5_000_000;

const T0: u64 = 10_000_000;
const GRACE: u64 = 60_000;
const LEASE: u64 = 30_000;
const BUCKET: &str = "photos";
const ROOT: InodeId = 0;
const BUCKET_MARKER: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
const RS63: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };
/// Five hundred fragments a chunk: one chunk's marks are as many as one batch has operations.
const WIDE: EcScheme = EcScheme::ReedSolomon { k: 250, m: 250 };
/// The inode every object under test has, and the chunk ids the test writes over it.
const INODE: InodeId = 7;
const NEXT: ChunkId = 1;

type Position = (DServerId, FragmentId);
type Rows = BTreeMap<Vec<u8>, Bytes>;

fn object(name: &str) -> String {
    format!("{BUCKET}/{name}")
}

fn name(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}

fn fragments_of(scheme: EcScheme) -> u64 {
    match scheme {
        EcScheme::None => 1,
        EcScheme::ReedSolomon { k, m } => u64::from(k) + u64::from(m),
    }
}

/// Bytes per chunk the write path cuts an object of `scheme` into: one a data fragment.
fn chunk_bytes(scheme: EcScheme) -> usize {
    match scheme {
        EcScheme::None => 1,
        EcScheme::ReedSolomon { k, .. } => usize::from(k),
    }
}

/// Every fragment position `chunks` names.
fn positions(chunks: &[ChunkRef]) -> Vec<Position> {
    let of = |c: &ChunkRef| {
        c.fragments()
            .map(|(index, dserver)| (dserver, FragmentId { chunk: c.id, index }))
            .collect::<Vec<_>>()
    };
    chunks.iter().flat_map(of).collect()
}

fn generation_key(inode: InodeId, version: u64) -> Vec<u8> {
    retire_key(
        RetireMode::Bytes,
        &RetireToken::Generation { inode, version },
    )
}

/// The length of the obligation that names all of `chunks` for [`INODE`] at version 1, spelled out
/// and read back through the record's own decoder.
fn obligation_len(chunks: &[ChunkRef]) -> usize {
    let list = String::from_utf8(md::encode(&chunks).to_vec()).unwrap();
    let value = format!("{{\"generation\":{{\"inode\":{INODE},\"version\":1,\"chunks\":{list}}}}}");
    decode_retire_obligation(&generation_key(INODE, 1), value.as_bytes())
        .expect("the spelling the decoder accepts");
    value.len()
}

/// The length of the record the production writer commits for `chunks` as a new object.
fn record_len(chunks: &[ChunkRef]) -> usize {
    let record = InodeRecord {
        size: chunks.iter().map(|c| c.len).sum(),
        chunk_map: chunks.to_vec().into(),
        state: md::InodeState::Committed,
        version: 1,
        ..InodeRecord::default()
    };
    md::encode(&record).len()
}

/// How long the object under test is: which of its two records has which length.
#[derive(Clone, Copy, Debug)]
enum Sized {
    Record(usize),
    Obligation(usize),
}

impl Sized {
    fn of(self, chunks: &[ChunkRef]) -> usize {
        match self {
            Self::Record(_) => record_len(chunks),
            Self::Obligation(_) => obligation_len(chunks),
        }
    }

    /// Distinct chunk ids for an object of `scheme` that has exactly this length: as few chunks as
    /// reach it, their ids widened a digit at a time.
    fn ids(self, scheme: EcScheme) -> Vec<ChunkId> {
        let (Self::Record(want) | Self::Obligation(want)) = self;
        // `count` ids sharing `digits` digits, the wider ones first; equal widths differ by index.
        let ids = |count: usize, digits: usize| -> Vec<ChunkId> {
            (0..count)
                .map(|i| {
                    let width = digits / count + usize::from(i < digits % count);
                    10_u128.pow(width as u32 - 1) + i as u128
                })
                .collect()
        };
        let len = |ids: &[ChunkId]| {
            let placement: Vec<DServerId> = (0..fragments_of(scheme)).collect();
            let chunks: Vec<ChunkRef> = ids
                .iter()
                .map(|&id| ChunkRef {
                    id,
                    scheme,
                    len: chunk_bytes(scheme) as u64,
                    placement: placement.clone(),
                })
                .collect();
            self.of(&chunks)
        };
        // Every chunk after the first adds the same length at one id width: 38 digits here, so the
        // fewest chunks that reach it.
        let (one, two) = (len(&ids(1, 38)), len(&ids(2, 2 * 38)));
        let count = 1 + (want - one).div_ceil(two - one);
        let narrow = len(&ids(count, 4 * count));
        let ids = ids(count, 4 * count + want - narrow);
        assert_eq!(len(&ids), want);
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), count);
        ids
    }
}

// ─────────────────────────── batches, as the budget counts them ───────────────────────────

fn ops(batch: &WriteBatch) -> usize {
    batch.preconditions.len() + batch.puts.len() + batch.deletes.len()
}

fn bytes(batch: &WriteBatch) -> usize {
    let preconditions = batch
        .preconditions
        .iter()
        .map(|p| p.key.len() + p.expected.as_ref().map_or(0, Bytes::len));
    let puts = batch.puts.iter().map(|(k, v)| k.len() + v.len());
    let deletes = batch.deletes.iter().map(Vec::len);
    preconditions.chain(puts).chain(deletes).sum()
}

/// The keys under `prefix` that `batch` puts.
fn put_under(batch: &WriteBatch, prefix: &[u8]) -> BTreeSet<Vec<u8>> {
    let keys = batch.puts.iter().map(|(key, _)| key);
    keys.filter(|key| key.starts_with(prefix))
        .cloned()
        .collect()
}

fn mark_keys(positions: &[Position]) -> BTreeSet<Vec<u8>> {
    let keys = positions.iter().map(|&(d, frag)| orphan_key(d, frag));
    keys.collect()
}

// ─────────────────────────────── the recording store ───────────────────────────────

/// `RedbMetadataStore` behind a wrapper that records every batch sent, in order, and can hold one
/// call up ([`Store::hold_up`]).
struct Store {
    inner: RedbMetadataStore,
    sent: Mutex<Vec<WriteBatch>>,
    held_up: Mutex<Option<HeldUp>>,
}

/// A call the store can hold up on its way to the backend.
#[derive(PartialEq, Eq)]
enum Call {
    /// The read of a page under this prefix.
    Scan(Vec<u8>),
    /// The commit of a batch that deletes this key.
    Delete(Vec<u8>),
}

/// The next `call` made waits for `go`, having said it was `reached`.
struct HeldUp {
    call: Call,
    reached: oneshot::Sender<()>,
    go: oneshot::Receiver<()>,
}

impl Store {
    /// Hold up the next `call`: answers what says it was reached, and what lets it go on. The
    /// first fails if [`Store::held_up`] is cleared before the call was made.
    fn hold_up(&self, call: Call) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let ((reached, is_reached), (lets_go, go)) = (oneshot::channel(), oneshot::channel());
        *self.held_up.lock().unwrap() = Some(HeldUp { call, reached, go });
        (is_reached, lets_go)
    }

    async fn pass(&self, is: impl Fn(&Call) -> bool) {
        let held = {
            let mut held = self.held_up.lock().unwrap();
            held.take_if(|held| is(&held.call))
        };
        if let Some(held) = held {
            held.reached.send(()).unwrap();
            held.go.await.unwrap();
        }
    }

    fn take_sent(&self) -> Vec<WriteBatch> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }

    /// A fixture write or delete, straight to the inner store.
    async fn plant(&self, batch: WriteBatch) {
        let landed = self.inner.commit(batch).await.unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
    }

    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.unwrap()
    }

    async fn under(&self, prefix: &[u8]) -> Rows {
        let mut rows = Rows::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = self.inner.scan_page(prefix, after.as_deref(), 10_000);
            let (page, next) = page.await.unwrap();
            rows.extend(page);
            match next {
                None => return rows,
                Some(next) => after = Some(next),
            }
        }
    }
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.inner.get(key).await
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
        self.pass(|call| matches!(call, Call::Scan(of) if of == prefix))
            .await;
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        self.pass(|call| matches!(call, Call::Delete(key) if batch.deletes.contains(key)))
            .await;
        self.sent.lock().unwrap().push(batch.clone());
        self.inner.commit(batch).await
    }
}

// ─────────────────────────────── the D servers ───────────────────────────────

/// In-process D servers addressed by id: the write path puts each fragment at the server its
/// placement names, and a pass lists and deletes through each server's own view ([`Server`]).
#[derive(Clone)]
struct Fleet(Arc<Mutex<BTreeMap<DServerId, HashMap<FragmentId, Bytes>>>>);

impl Fleet {
    fn put(&self, dserver: DServerId, frag: FragmentId, bytes: Bytes) {
        let mut servers = self.0.lock().unwrap();
        let held = servers.get_mut(&dserver).expect("a server");
        held.insert(frag, bytes);
    }

    /// How many of `positions` still hold their fragment.
    fn held(&self, positions: &[Position]) -> usize {
        let servers = self.0.lock().unwrap();
        let holds = |&&(d, frag): &&Position| servers[&d].contains_key(&frag);
        positions.iter().filter(holds).count()
    }
}

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> StoreResult<()> {
        Err("Fleet: a write must address a D server".into())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        let servers = self.0.lock().unwrap();
        Ok(servers.values().find_map(|held| held.get(&id).cloned()))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        Err("Fleet: a pass lists one D server".into())
    }

    async fn delete_fragment(&self, _: FragmentId) -> StoreResult<()> {
        Err("Fleet: a pass deletes from one D server".into())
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
        let servers = self.0.lock().unwrap();
        Ok(servers
            .get(&dserver)
            .and_then(|held| held.get(&id).cloned()))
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
    async fn put_fragment(&self, id: FragmentId, bytes: Bytes, _: Option<u64>) -> StoreResult<()> {
        self.fleet.put(self.id, id, bytes);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        self.fleet.get_fragment_at(self.id, id).await
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let servers = self.fleet.0.lock().unwrap();
        Ok(servers[&self.id].keys().copied().collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        let mut servers = self.fleet.0.lock().unwrap();
        servers.get_mut(&self.id).expect("a server").remove(&id);
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the audit seam ───────────────────────────────

/// Every obligation the retirement leg held, as its audit event names it: the reason and detail.
#[derive(Clone, Default)]
struct Holds(Arc<Mutex<Vec<String>>>);

#[derive(Default)]
struct Fields(HashMap<&'static str, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Holds {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() != "wyrd.custodian.retirement.audit" {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let (Some(hold), Some(detail)) = (fields.0.get("hold"), fields.0.get("detail")) {
            self.0.lock().unwrap().push(format!("{hold}: {detail}"));
        }
    }
}

// ─────────────────────────────── the rig ───────────────────────────────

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

impl AllocRuntime for Fixed {
    fn now_millis(&mut self) -> u64 {
        0
    }

    async fn wait(&mut self, _millis: u64) {}
}

/// The budget profile every Create installs and the reaper is sized for.
fn profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    md::decode(json.as_bytes()).expect("a legal profile")
}

/// Which removal a leg runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Removal {
    Unlink,
    Unleased,
    Leased,
    Complete,
}

const REMOVALS: [Removal; 4] = [
    Removal::Unlink,
    Removal::Unleased,
    Removal::Leased,
    Removal::Complete,
];

/// What a removal publishes in the old object's place, prepared before the marker is certified.
struct Next {
    /// The upload whose one part a Complete publishes.
    upload: UploadId,
    /// The plan an overwrite publishes, its leases live from when it was made.
    plan: WritePlan,
}

/// One store, one fleet, one clock: the deployed loop's one time source.
struct Rig {
    store: Store,
    fleet: Fleet,
    clock: ManualClock,
    holds: Holds,
}

impl Rig {
    async fn new(servers: u64) -> Self {
        let servers = (0..servers).map(|id| (id, HashMap::new())).collect();
        let rig = Self {
            store: Store {
                inner: RedbMetadataStore::in_memory().unwrap(),
                sent: Mutex::default(),
                held_up: Mutex::default(),
            },
            fleet: Fleet(Arc::new(Mutex::new(servers))),
            clock: ManualClock::new(T0),
            holds: Holds::default(),
        };
        let bucket = Bytes::from_static(BUCKET_MARKER);
        rig.store
            .plant(WriteBatch::new().put(md::bucket_key(BUCKET), bucket))
            .await;
        rig
    }

    fn now(&self) -> u64 {
        self.clock.now_millis()
    }

    /// One fenced pass as the deployed loop runs it, every clock the one clock: GC over the whole
    /// fleet when `gc`, else reconstruction with the reaper, which carries the retirement drain.
    async fn step(&self, gc: bool) -> Reconciled {
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-over-ceiling").await.unwrap();
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        let ids: Vec<DServerId> = self.fleet.0.lock().unwrap().keys().copied().collect();
        let servers: Vec<Server> = ids
            .into_iter()
            .map(|id| Server {
                id,
                fleet: self.fleet.clone(),
            })
            .collect();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let topology = Topology::default();
        let mut policy = ReaperPolicy::default();
        policy.profile = profile();
        let collect = GcContext {
            meta: &self.store,
            fleet: &fleet,
            grace_window_millis: GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: profile(),
        };
        let drain = ReconstructionContext {
            meta: &self.store,
            fleet: &fleet,
            topology: &topology,
            unreachable: &[],
            clock: &self.clock,
            staged_write_window_millis: W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: policy.tombstone(),
        };
        let reaper = ReaperContext {
            meta: &self.store,
            clock: &self.clock,
            clock_source: WALL_CLOCK_SOURCE,
            policy: &policy,
        };
        reconcile_step(
            &zone,
            &custodian,
            gc.then_some(&collect),
            None,
            (!gc).then_some(&drain),
            None,
            (!gc).then_some(&reaper),
            self.now(),
        )
        .with_subscriber(Dispatch::new(
            tracing_subscriber::registry().with(self.holds.clone()),
        ))
        .await
        .expect("the pass never fails")
    }

    /// Passes until the production orphan-identity cleanup has written its marker, and then past
    /// the one grace window GC waits after that before it judges a mark by its event.
    async fn certify(&self) {
        for _ in 0..4 {
            self.step(false).await;
            if self.store.value(MARKER_KEY).await.is_some() {
                self.clock.advance(GRACE + 1);
                return;
            }
        }
        panic!("the cleanup certifies within four passes");
    }

    /// A plan of `chunks` RS(2,1) chunks from id `first`, a live lease on each and its fragments
    /// stored, as the write path's intent and data phases leave them.
    async fn plan(&self, first: ChunkId, chunks: usize) -> WritePlan {
        let mut next = first..;
        let data = vec![0x17; 2 * chunks];
        let mut plan = plan_write(&data, 2, RS21, || next.next().unwrap()).unwrap();
        plan.object_meta.modified = Some(self.now());
        intent(&self.store.inner, &plan, self.now() + LEASE)
            .await
            .unwrap();
        wyrd_core::write::write_fragments(&self.fleet, &plan)
            .await
            .unwrap();
        plan
    }

    /// The object under test, written by the production writer under [`INODE`]: a flat map of
    /// `scheme` chunks, exactly as long as `sized` says.
    async fn write(&self, name: &str, sized: Sized, scheme: EcScheme) -> Vec<ChunkRef> {
        self.write_ids(name, sized, scheme, sized.ids(scheme)).await
    }

    /// [`Self::write`] of chunks `ids`, which are as long.
    async fn write_ids(
        &self,
        name: &str,
        sized: Sized,
        scheme: EcScheme,
        ids: Vec<ChunkId>,
    ) -> Vec<ChunkRef> {
        let size = chunk_bytes(scheme);
        let data = vec![0x5a; ids.len() * size];
        let mut next = ids.into_iter();
        let landed = write_new_object(
            &self.store.inner,
            &self.fleet,
            ROOT,
            name,
            INODE,
            &data,
            size,
            scheme,
            || self.now(),
            LEASE,
            || next.next().unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(landed, CommitOutcome::Committed, "the store takes it");
        let stored = self.store.value(&md::inode_key(INODE)).await.unwrap();
        assert!(stored.len() <= VALUE_CEILING, "{} bytes", stored.len());
        let chunks = flat(&self.inode(INODE).await);
        assert_eq!(stored.len(), record_len(&chunks));
        let (Sized::Record(want) | Sized::Obligation(want)) = sized;
        assert_eq!(sized.of(&chunks), want);
        assert_eq!(
            self.fleet.held(&positions(&chunks)),
            positions(&chunks).len()
        );
        chunks
    }

    /// The object under test as no writer here makes it: `record` planted as its stored bytes under
    /// [`INODE`], bound to `name`, and every fragment its chunks place. Answers those chunks.
    async fn plant_object(&self, name: &str, record: Bytes) -> Vec<ChunkRef> {
        assert!(record.len() <= VALUE_CEILING, "{} bytes", record.len());
        let chunks = flat(&md::decode(&record).expect("a record every reader takes"));
        let dirent = md::encode(&DirentRecord { inode: INODE });
        let batch = WriteBatch::new()
            .put(md::dirent_key(ROOT, name), dirent)
            .put(md::inode_key(INODE), record);
        self.store.plant(batch).await;
        for (dserver, frag) in positions(&chunks) {
            self.fleet
                .put(dserver, frag, Bytes::from_static(b"planted"));
        }
        chunks
    }

    async fn inode(&self, id: InodeId) -> InodeRecord {
        let stored = self
            .store
            .value(&md::inode_key(id))
            .await
            .expect("an inode");
        md::decode(&stored).unwrap()
    }

    /// A session made by Create, numbered `n`, targeting `name`, with `parts` planted: their
    /// `part:` records and `psum:` summaries, and every fragment.
    async fn session(&self, n: u128, name: &str, parts: &[Vec<ChunkRef>]) -> UploadId {
        let id = UploadId::new(format!("{n:032x}")).unwrap();
        let request = CreateRequest {
            bucket: BUCKET,
            parent: ROOT,
            object: name,
            content_type: None,
            created_at_millis: self.now(),
            clock_source: WALL_CLOCK_SOURCE,
        };
        let nonce = SegmentNonce::new(format!("{:032x}", 0x5e60_0000 + n)).unwrap();
        let mut runtime = Fixed(Some((id.clone(), nonce)));
        let created = create_session(&self.store.inner, &profile(), &request, &mut runtime).await;
        assert!(matches!(created, Ok(CreateOutcome::Created { .. })));
        for (i, chunks) in parts.iter().enumerate() {
            let (n, digest) = (part(i), digest(i));
            let len: u64 = chunks.iter().map(|c| c.len).sum();
            let list = String::from_utf8(md::encode(chunks).to_vec()).unwrap();
            let record = format!(
                "{{\"chunks\":{list},\"len\":{len},\"digest\":\"{digest}\",\
                 \"committed_at_millis\":{T0},\"session_epoch\":0}}"
            );
            let summary = PartSummary {
                chunks: chunks.len() as u32,
                len,
                digest,
                committed_at_millis: T0,
            };
            let batch = WriteBatch::new()
                .put(part_key(&id, n), Bytes::from(record))
                .put(psum_key(&id, n), md::encode(&summary));
            self.store.plant(batch).await;
            for (dserver, frag) in positions(chunks) {
                self.fleet.put(dserver, frag, Bytes::from_static(b"part"));
            }
        }
        id
    }

    /// A production Complete of `id` onto `name` naming its first `parts` parts, every stamp the
    /// rig's clock.
    async fn complete(
        &self,
        id: &UploadId,
        name: &str,
        parts: usize,
    ) -> Result<CompleteOutcome, CompleteError> {
        let named = NamedParts::new((0..parts).map(|i| (part(i), digest(i))).collect());
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: ROOT,
            object: name,
            parts: &named.unwrap(),
            fenced_at_millis: self.now(),
            clock_source: WALL_CLOCK_SOURCE,
        };
        let publish = PublishRequest { fresh_inode: 900 };
        complete_upload(&self.store, id, &request, &publish, || self.now()).await
    }

    /// Everything a removal of `name` may publish, made before the marker is certified.
    async fn next(&self, name: &str) -> Next {
        Next {
            upload: self.session(1, name, &[rs21(NEXT + 100, 1)]).await,
            plan: self.plan(NEXT, 1).await,
        }
    }

    /// Run `removal` of `name` ([`INODE`] at version 1). `Err` is its refusal.
    async fn remove(&self, removal: Removal, name: &str, next: &Next) -> Result<(), BoxError> {
        let prior = self.inode(INODE).await;
        let now = self.now();
        let refs = next.plan.chunk_refs();
        let outcome = match removal {
            Removal::Unlink => {
                let unlinked = md::unlink(&self.store, None, ROOT, name, now).await?;
                unlinked.expect("bound").outcome
            }
            Removal::Unleased => {
                let meta = ObjectMeta {
                    modified: Some(now),
                    ..ObjectMeta::default()
                };
                let size = refs.iter().map(|c| c.len).sum();
                md::commit_chunk_map_superseding(&self.store, INODE, &prior, refs, size, now, &meta)
                    .await?
            }
            Removal::Leased => {
                // The certified marker's wait outran the plan's leases: renewed, as a write does.
                intent(&self.store.inner, &next.plan, now + LEASE).await?;
                commit_overwrite(&self.store, None, INODE, &prior, &next.plan, now).await?
            }
            Removal::Complete => {
                let outcome = self.complete(&next.upload, name, 1).await?;
                assert!(matches!(outcome, CompleteOutcome::Published(_)));
                CommitOutcome::Committed
            }
        };
        assert_eq!(outcome, CommitOutcome::Committed, "{removal:?}");
        Ok(())
    }

    /// What `removal` published in the old object's place.
    async fn kept(&self, removal: Removal) -> Vec<Position> {
        if removal == Removal::Unlink {
            assert!(self.store.value(&md::inode_key(INODE)).await.is_none());
            return Vec::new();
        }
        let root = self.inode(INODE).await;
        assert_eq!(root.version, 2, "{removal:?}");
        positions(&flat(&root))
    }

    /// The drain and GC after a removal of `old` at the clock's reading: the drain finishes and no
    /// pass holds anything; every old fragment is there one millisecond before the grace ends and
    /// gone past it; `kept` stays; no `retire:`, `orphan:` or `seg:` record is left.
    async fn reclaimed(&self, context: &str, old: &[Position], kept: &[Position]) {
        for pass in 1.. {
            let answer = self.step(false).await;
            let held = self.holds.0.lock().unwrap().clone();
            assert!(held.is_empty(), "{context}: pass {pass} held {held:?}");
            assert_ne!(answer, Reconciled::Blocked, "{context}: pass {pass}");
            if self.store.under(b"retire:").await.is_empty() {
                break;
            }
            // One step an obligation a pass. A step reads 233 marks, and one that ends inside a
            // segment record leaves marks past it for the next to read again: twice at most.
            let steps = 2 * (old.len() / 233 + 2);
            assert!(pass <= steps, "{context}: the drain finishes");
        }
        self.clock.advance(GRACE - 1);
        for _ in 0..2 {
            self.step(true).await;
        }
        assert_eq!(self.fleet.held(old), old.len(), "{context}: inside grace");
        self.clock.advance(2);
        for _ in 0..4 {
            self.step(true).await;
            if self.store.under(b"orphan:").await.is_empty() {
                break;
            }
        }
        assert_eq!(self.fleet.held(old), 0, "{context}: past grace");
        assert_eq!(self.fleet.held(kept), kept.len(), "{context}: published");
        for ledger in [&b"retire:"[..], b"orphan:", b"seg:"] {
            let left: Vec<String> = self
                .store
                .under(ledger)
                .await
                .keys()
                .map(|k| name(k))
                .collect();
            assert!(left.is_empty(), "{context}: {left:?}");
        }
    }
}

fn part(index: usize) -> PartNumber {
    PartNumber::new(index as u32 + 1).unwrap()
}

fn digest(index: usize) -> Digest {
    Digest::from_bytes([index as u8 + 1; 32])
}

/// `count` RS(2,1) chunks from id `first`, on servers 0–2.
fn rs21(first: ChunkId, count: u128) -> Vec<ChunkRef> {
    let chunk = |id| ChunkRef {
        id,
        scheme: RS21,
        len: 2,
        placement: vec![0, 1, 2],
    };
    (first..first + count).map(chunk).collect()
}

fn flat(record: &InodeRecord) -> Vec<ChunkRef> {
    let ChunkMap::Flat(chunks) = &record.chunk_map else {
        panic!("a flat map");
    };
    chunks.clone()
}

/// The batch of `sent` that removed the old root: the one that mutates [`INODE`]'s record.
fn removing(sent: &[WriteBatch]) -> &WriteBatch {
    let root = md::inode_key(INODE);
    let removes = |batch: &&WriteBatch| {
        batch.puts.iter().any(|(key, _)| *key == root) || batch.deletes.contains(&root)
    };
    let mut found = sent.iter().filter(removes);
    let batch = found.next().expect("a batch that removes the old root");
    assert!(found.next().is_none(), "one batch removes the old root");
    batch
}

/// What retires [`INODE`] at version 1 in `batch`: its one obligation's length, whether that
/// obligation names its chunks itself, and every chunk it names, there or in the `seg:` records of
/// the group it names, which the same batch must create.
struct Owed {
    len: usize,
    itself: bool,
    chunks: Vec<ChunkRef>,
}

fn owed(batch: &WriteBatch) -> Owed {
    let key = generation_key(INODE, 1);
    let installed = put_under(batch, b"retire:bytes:g:");
    assert_eq!(installed, BTreeSet::from([key.clone()]), "one obligation");
    let created = |key: &Vec<u8>| {
        let mut pins = batch.preconditions.iter().filter(|p| p.key == *key);
        let pin = pins.next().expect("a pin on what the batch creates");
        assert!(pin.expected.is_none() && pins.next().is_none());
    };
    created(&key);
    let (_, value) = batch.puts.iter().find(|(k, _)| *k == key).unwrap();
    let (_, _, payload) = decode_retire_obligation(&key, value).expect("a readable obligation");
    let len = value.len();
    let written = put_under(batch, b"seg:");
    match payload.generation().expect("a generation").map() {
        RetiredMap::Flat(chunks) => {
            assert!(written.is_empty(), "a segment record nothing names");
            Owed {
                len,
                itself: true,
                chunks: chunks.clone(),
            }
        }
        RetiredMap::Segmented(group) => {
            let mut chunks = Vec::new();
            for index in 0..written.len() as u32 {
                let row = md::seg_key(group, index).unwrap();
                assert!(written.contains(&row), "{} is not written", name(&row));
                created(&row);
                let (_, value) = batch.puts.iter().find(|(k, _)| *k == row).unwrap();
                assert!(value.len() <= VALUE_CEILING);
                let segment: SegmentRecord = md::decode(value).unwrap();
                chunks.extend(segment.into_chunks());
            }
            Owed {
                len,
                itself: false,
                chunks,
            }
        }
    }
}

/// Which object a leg removes.
#[derive(Clone, Copy, Debug)]
enum Object {
    /// Written by the production writer, of this scheme and length.
    Written(Sized, EcScheme),
    /// [`Sized::Obligation`] of [`STUCK_OBLIGATION`], RS(6,3), its first chunk named twice.
    Repeated,
    /// RS(6,3), as long as the store holds, as written before placement was recorded.
    Legacy,
}

impl Object {
    fn servers(self) -> u64 {
        match self {
            Self::Written(_, scheme) => fragments_of(scheme),
            Self::Repeated | Self::Legacy => 9,
        }
    }

    async fn make(self, rig: &Rig, name: &str) -> Vec<ChunkRef> {
        let chunk = |id, placement| ChunkRef {
            id,
            scheme: RS63,
            len: 6,
            placement,
        };
        let record = |chunks: Vec<ChunkRef>| InodeRecord {
            size: chunks.iter().map(|c| c.len).sum(),
            chunk_map: chunks.into(),
            state: md::InodeState::Committed,
            version: 1,
            ..InodeRecord::default()
        };
        match self {
            Self::Written(sized, scheme) => rig.write(name, sized, scheme).await,
            Self::Repeated => {
                let sized = Sized::Obligation(STUCK_OBLIGATION);
                let mut ids = sized.ids(RS63);
                // The two are as wide, so the list is as long as before.
                assert_eq!(ids[0].ilog10(), ids[1].ilog10());
                ids[1] = ids[0];
                let chunks: Vec<_> = ids.iter().map(|&id| chunk(id, (0..9).collect())).collect();
                assert_eq!(obligation_len(&chunks), STUCK_OBLIGATION);
                rig.plant_object(name, md::encode(&record(chunks))).await
            }
            Self::Legacy => {
                let stored = |count: u128| {
                    let chunks = (0..count).map(|i| chunk(10_000_000 + i, Vec::new()));
                    let text = md::encode(&record(chunks.collect())).to_vec();
                    let text = String::from_utf8(text).unwrap();
                    text.replace(",\"placement\":[]", "")
                };
                // The size has two digits for two chunks and for three, and at most five for all.
                let (two, each) = (stored(2).len(), stored(3).len() - stored(2).len());
                let count = 2 + (VALUE_CEILING - two - 3) / each;
                let record = stored(count as u128);
                assert!(
                    record.len() + each + 3 > VALUE_CEILING,
                    "as long as one can be"
                );
                let chunks = rig.plant_object(name, record.into()).await;
                assert!(chunks.iter().all(|c| c.placement.is_empty()));
                // Encoded again it is past what the store holds, by far.
                assert!(record_len(&chunks) > VALUE_CEILING * 6 / 5);
                chunks
            }
        }
    }
}

/// One sound `object` removed by `removal` under a valid marker: the removal commits, in one batch
/// within 500 operations and 5,000,000 bytes that writes no mark; that batch's one obligation,
/// within the ceiling, names every chunk the object had, once for each time the object did; and the
/// old fragments are reclaimed ([`Rig::reclaimed`]).
async fn removed(removal: Removal, object: Object) -> Owed {
    let context = format!("{removal:?} of {object:?}");
    let rig = Rig::new(object.servers()).await;
    let name = self::object("sound");
    let chunks = object.make(&rig, &name).await;
    let old = positions(&chunks);
    let next = rig.next(&name).await;
    rig.certify().await;
    assert_eq!(rig.fleet.held(&old), old.len(), "{context}: whole");
    rig.store.take_sent();

    if let Err(refused) = rig.remove(removal, &name, &next).await {
        panic!("{context} is refused: {refused}");
    }
    let sent = rig.store.take_sent();
    let batch = removing(&sent);
    let kept = rig.kept(removal).await;
    // The write's own last phase, which would otherwise wait for its leases to lapse.
    release(&rig.store.inner, &next.plan).await.unwrap();
    rig.reclaimed(&context, &old, &kept).await;

    assert!(ops(batch) <= MAX_OPS, "{context}: {} ops", ops(batch));
    assert!(bytes(batch) <= MAX_BYTES, "{context}: {}", bytes(batch));
    assert!(put_under(batch, b"orphan:").is_empty(), "{context}");
    let owed = owed(batch);
    assert!(owed.len <= OBLIGATION_CEILING, "{context}: {}", owed.len);
    assert_eq!(owed.chunks, chunks, "{context}: all of it is owed");
    owed
}

// ─────────────────────────────── (a) and (b) ───────────────────────────────

/// (a), (b) and (c)'s longest record, for one removal. No obligation could name such a list itself.
async fn over_the_ceiling(removal: Removal) {
    for sized in [
        Sized::Obligation(STUCK_OBLIGATION),
        Sized::Record(VALUE_CEILING),
    ] {
        let owed = removed(removal, Object::Written(sized, RS63)).await;
        assert!(!owed.itself, "{removal:?} of {sized:?}");
    }
}

#[test]
fn the_objects_here_are_past_the_ceiling_and_would_be_stuck() {
    const { assert!(STUCK_OBLIGATION + SHORTEST_POSITION > VALUE_CEILING) };
    // The longest record the store holds of such an object has an obligation as stuck.
    let ids = Sized::Record(VALUE_CEILING).ids(RS63);
    let chunks: Vec<ChunkRef> = ids
        .into_iter()
        .map(|id| ChunkRef {
            id,
            scheme: RS63,
            len: 6,
            placement: (0..9).collect(),
        })
        .collect();
    assert!(obligation_len(&chunks) + SHORTEST_POSITION > VALUE_CEILING);
}

#[tokio::test]
async fn a_an_unlink_of_an_object_past_the_ceiling_commits_and_reclaims() {
    over_the_ceiling(Removal::Unlink).await;
}

#[tokio::test]
async fn a_an_unleased_overwrite_of_an_object_past_the_ceiling_commits_and_reclaims() {
    over_the_ceiling(Removal::Unleased).await;
}

#[tokio::test]
async fn a_a_leased_overwrite_of_an_object_past_the_ceiling_commits_and_reclaims() {
    over_the_ceiling(Removal::Leased).await;
}

#[tokio::test]
async fn b_a_complete_over_an_object_past_the_ceiling_publishes_and_is_never_held() {
    over_the_ceiling(Removal::Complete).await;
}

// ─────────────────────────────── (c) ───────────────────────────────

/// An obligation of exactly the ceiling names the whole object itself.
#[tokio::test]
async fn c_an_obligation_exactly_at_the_ceiling_names_the_chunks_itself() {
    for removal in REMOVALS {
        let at = Sized::Obligation(OBLIGATION_CEILING);
        let owed = removed(removal, Object::Written(at, RS63)).await;
        assert!(owed.itself, "{removal:?}");
        assert_eq!(owed.len, OBLIGATION_CEILING, "{removal:?}");
    }
}

// ─────────────────────────────── (d) ───────────────────────────────

/// Every removal of the damaged object `name` is refused, `says` in its text. The unlink and the
/// overwrites send nothing and leave the store byte-identical. The Complete leaves the prior's
/// inode, dirent and segments and the `retire:` ledger byte-identical, publishes nothing, and
/// releases its fence: the session is `Open`, its epoch two higher. Answers what stopped it.
async fn assert_refused(rig: &Rig, name: &str, next: &Next, says: &str) -> Stop {
    let mut cause = None;
    for removal in REMOVALS {
        if removal == Removal::Leased {
            // Its fixture leases, so the check below sees only what the overwrite does.
            intent(&rig.store.inner, &next.plan, rig.now() + LEASE)
                .await
                .unwrap();
        }
        let before = rig.store.under(b"").await;
        rig.store.take_sent();
        let refused = rig.remove(removal, name, next).await;
        let refused = refused.expect_err("a damaged object is refused");
        assert!(refused.to_string().contains(says), "{removal:?}: {refused}");
        let mut after = rig.store.under(b"").await;
        if removal != Removal::Complete {
            assert!(rig.store.take_sent().is_empty(), "{removal:?} sent a batch");
            assert_eq!(after, before, "{removal:?} wrote something");
            continue;
        }
        let refused = refused.downcast::<CompleteError>().expect("typed");
        let CompleteError::Stopped(stopped) = *refused else {
            panic!("nothing is in doubt: {refused}");
        };
        assert!(matches!(stopped.fence, FenceState::Released { .. }));
        let key = mpu_key(&next.upload);
        let session = |rows: &Rows| mp::decode_session_record(&rows[&key]).unwrap();
        let (was, is) = (session(&before), session(&after));
        assert!(matches!(is.state(), SessionState::Open { .. }));
        assert_eq!(is.epoch(), was.epoch() + 2);
        // The session is the one record a refused Complete moves.
        after.insert(key.clone(), before[&key].clone());
        assert_eq!(after, before, "the Complete changed more than its session");
        cause = Some(stopped.cause);
    }
    cause.expect("a Complete is among the removals")
}

/// An object past the ceiling whose stored chunk list `damage` changed behind every writer's back,
/// once the marker was certified; and what a removal may publish in its place.
async fn damaged(name: &str, damage: impl FnOnce(&mut Vec<ChunkRef>)) -> (Rig, Next) {
    let rig = Rig::new(9).await;
    let mut chunks = rig
        .write(name, Sized::Obligation(STUCK_OBLIGATION), RS63)
        .await;
    let next = rig.next(name).await;
    rig.certify().await;
    damage(&mut chunks);
    let mut record = rig.inode(INODE).await;
    record.size = chunks.iter().map(|c| c.len).sum();
    record.chunk_map = chunks.into();
    rig.store
        .plant(WriteBatch::new().put(md::inode_key(INODE), md::encode(&record)))
        .await;
    (rig, next)
}

/// An object past the ceiling, one chunk's placement an entry short of its scheme.
#[tokio::test]
async fn d_a_wrong_length_placement_in_an_object_past_the_ceiling_is_refused() {
    let name = object("placement");
    let (rig, next) = damaged(&name, |chunks| {
        chunks[400].placement.pop();
        assert!(obligation_len(chunks) > OBLIGATION_CEILING);
    })
    .await;
    let says = "placement of 8 entries where its scheme has 9 fragments";
    let cause = assert_refused(&rig, &name, &next, says).await;
    assert!(matches!(cause, Stop::Unretirable(_)), "{cause}");
}

/// An object past the ceiling, one chunk of a scheme the coder does not support, its placement as
/// long as that scheme asks. A Complete names the record at fault, as it did before.
#[tokio::test]
async fn d_a_scheme_the_coder_does_not_support_in_an_object_past_the_ceiling_is_refused() {
    let name = object("scheme");
    let (rig, next) = damaged(&name, |chunks| {
        chunks[400].scheme = EcScheme::ReedSolomon { k: 0, m: 9 };
        assert_eq!(chunks[400].placement.len(), 9);
    })
    .await;
    let chunk = flat(&rig.inode(INODE).await)[400].id;
    let fault = RecordError::ChunkSchemeUnsupported {
        chunk_id: chunk,
        k: 0,
        m: 9,
    };
    let cause = assert_refused(&rig, &name, &next, &fault.to_string()).await;
    assert!(
        matches!(&cause, Stop::Record(found) if *found == fault),
        "{cause}"
    );
}

/// A segmented object a production Complete published, one of its `seg:` records gone.
#[tokio::test]
async fn d_a_segmented_object_missing_a_segment_is_refused() {
    let rig = Rig::new(9).await;
    let name = object("segment");
    let parts: Vec<Vec<ChunkRef>> = (1..=4).map(|p| rs21(p * 1_000, 100)).collect();
    let id = rig.session(2, &name, &parts).await;
    // Bound to the inode every leg removes: a zero-byte object the Complete supersedes.
    let empty = InodeRecord {
        state: md::InodeState::Committed,
        ..InodeRecord::default()
    };
    let dirent = md::encode(&DirentRecord { inode: INODE });
    let batch = WriteBatch::new()
        .put(md::dirent_key(ROOT, &name), dirent)
        .put(md::inode_key(INODE), md::encode(&empty));
    rig.store.plant(batch).await;
    let outcome = rig.complete(&id, &name, parts.len()).await.unwrap();
    assert!(matches!(outcome, CompleteOutcome::Published(_)));
    let next = rig.next(&name).await;
    rig.certify().await;
    let ChunkMap::Segmented(map) = rig.inode(INODE).await.chunk_map else {
        panic!("a segmented root");
    };
    let row = md::seg_key(map.group(), 1).unwrap();
    assert!(rig.store.value(&row).await.is_some());
    rig.store.plant(WriteBatch::new().delete(row)).await;
    let cause = assert_refused(&rig, &name, &next, "its segments do not resolve").await;
    assert!(matches!(cause, Stop::Unretirable(_)), "{cause}");
}

// ─────────────────────────────── (e) ───────────────────────────────

const FENCE: &[u8] = b"fence";

/// A flat publication over `prior`, its flip carrying `extra` beside its fence move: what the
/// committer answers. The object is `name`, bound to [`INODE`].
async fn flipped(
    rig: &Rig,
    name: &str,
    prior: &InodeRecord,
    extra: WriteBatch,
) -> Result<CommitOutcome, PublicationError> {
    let mut contribution = extra
        .require(FENCE.to_vec(), Bytes::from_static(b"held"))
        .put(FENCE.to_vec(), Bytes::from_static(b"moved"));
    contribution.puts.rotate_right(1);
    let nonce = SegmentNonce::new("0123456789abcdef0123456789abcdef").unwrap();
    let publication = Publication {
        parent: ROOT,
        name,
        root: RootTarget::Supersede { id: INODE, prior },
        group: SegmentGroup::new(nonce.as_str(), 1).unwrap(),
        chunks: &rs21(NEXT, 1),
        meta: &ObjectMeta::default(),
        fence_key: FENCE,
        segment_contribution: &|_| WriteBatch::new(),
        resume_from: 0,
        byte_budget: None,
        ops_budget: None,
        flip_contribution: contribution,
    };
    let answer = publish(&rig.store, &publication).await;
    answer.map_err(|refused| *refused.downcast::<PublicationError>().expect("typed"))
}

/// The operations of a flip with no extra entry: three of the committer's, two on the fence.
const FLIP_OPS: usize = 5;

/// A flip past either budget is refused, whatever it supersedes: over an object whose obligation
/// would be past the ceiling too, and when what takes it past is `orphan:` marks — of a prior whose
/// obligation fits, of a chunk the prior does not name, or of a whole prior past the ceiling.
#[tokio::test]
async fn e_every_other_flip_past_a_budget_is_refused() {
    let absent = |count: usize| {
        (0..count).fold(WriteBatch::new(), |batch, i| {
            batch.require_absent(format!("absent:{i}").into_bytes())
        })
    };
    let marks = |chunks: &[ChunkRef]| {
        mark_keys(&positions(chunks))
            .into_iter()
            .fold(WriteBatch::new(), |batch, key| {
                batch.put(key, Bytes::from_static(b"1"))
            })
    };
    // Values of the ceiling at most, `total` bytes with their keys.
    let filler = |total: usize| {
        let (each, mut left) = (90_000, total);
        let mut batch = WriteBatch::new();
        for i in 0.. {
            let key = format!("filler:{i:04}").into_bytes();
            let value = left.min(each) - key.len();
            left -= value + key.len();
            batch = batch.put(key, Bytes::from(vec![0; value]));
            if left == 0 {
                break;
            }
        }
        batch
    };
    for sized in [
        Sized::Obligation(STUCK_OBLIGATION),
        Sized::Obligation(20_000),
    ] {
        let rig = Rig::new(9).await;
        let name = object("flip");
        let chunks = rig.write(&name, sized, RS63).await;
        let prior = rig.inode(INODE).await;
        rig.store
            .plant(WriteBatch::new().put(FENCE.to_vec(), Bytes::from_static(b"held")))
            .await;
        let before = rig.store.under(b"").await;
        let refused_ops = |extra: &WriteBatch| {
            Err(PublicationError::BatchOverOps {
                phase: Phase::Flip,
                ops: (FLIP_OPS + ops(extra)) as u64,
                budget: MAX_OPS as u64,
            })
        };
        // One operation past the budget, the marks of one of the prior's own chunks beside it.
        let mut beside = absent(MAX_OPS - FLIP_OPS + 1);
        beside.puts = marks(&chunks[..1]).puts;
        for extra in [
            absent(MAX_OPS - FLIP_OPS + 1),
            beside,
            marks(&rs21(NEXT + 500, 170)),
            marks(&chunks),
        ] {
            let answer = flipped(&rig, &name, &prior, extra.clone()).await;
            assert_eq!(answer, refused_ops(&extra), "{sized:?}");
        }

        let empty = {
            // What the flip carries besides its filler, measured on the one that lands below.
            let measured = Rig::new(9).await;
            let chunks = measured.write(&name, sized, RS63).await;
            assert_eq!(chunks.len(), flat(&prior).len());
            measured
                .store
                .plant(WriteBatch::new().put(FENCE.to_vec(), Bytes::from_static(b"held")))
                .await;
            let answer = flipped(&measured, &name, &prior, absent(MAX_OPS - FLIP_OPS)).await;
            assert_eq!(
                answer,
                Ok(CommitOutcome::Committed),
                "exactly at the budget"
            );
            let sent = measured.store.take_sent();
            assert_eq!(ops(&sent[0]), MAX_OPS);
            bytes(&sent[0]) - bytes(&absent(MAX_OPS - FLIP_OPS))
        };
        let answer = flipped(&rig, &name, &prior, filler(MAX_BYTES - empty + 1)).await;
        assert_eq!(
            answer,
            Err(PublicationError::BatchOverBytes {
                phase: Phase::Flip,
                bytes: MAX_BYTES as u64 + 1,
                budget: MAX_BYTES as u64,
            }),
            "{sized:?}"
        );
        assert!(rig.store.take_sent().is_empty(), "a refusal sends nothing");
        assert_eq!(rig.store.under(b"").await, before);
        let answer = flipped(&rig, &name, &prior, filler(MAX_BYTES - empty)).await;
        assert_eq!(answer, Ok(CommitOutcome::Committed), "exactly at the bytes");
    }
}

// ─────────────────────────────── (f) ───────────────────────────────

/// Chunks of 500 fragments: the marks of any one of them would be a whole batch.
#[tokio::test]
async fn f_an_object_of_chunks_wider_than_a_batch_is_removed_within_the_budget() {
    let wide = Object::Written(Sized::Obligation(STUCK_OBLIGATION), WIDE);
    for removal in REMOVALS {
        assert!(!removed(removal, wide).await.itself, "{removal:?}");
    }
}

/// A map may name one chunk twice. Every removal takes it, and the drain marks the chunk once.
#[tokio::test]
async fn f_an_object_that_names_a_chunk_twice_is_removed() {
    for removal in REMOVALS {
        assert!(
            !removed(removal, Object::Repeated).await.itself,
            "{removal:?}"
        );
    }
}

/// A record written before placement was recorded, as long as the store holds. Its obligation would
/// be longer than the store's own ceiling, not only past the room for a position. Deleted only: the
/// other three require the prior as this build encodes it, which is not how such a record is stored,
/// so at any length they answer a conflict.
#[tokio::test]
async fn f_a_record_without_placements_as_long_as_the_store_holds_is_deleted_within_the_budget() {
    assert!(!removed(Removal::Unlink, Object::Legacy).await.itself);
}

/// A run of chunks of no bytes longer than a segment record, in an object past the ceiling: damage,
/// since no writer makes a chunk of no bytes, and every removal says so rather than lose a chunk. A
/// Complete is stopped by it like the others, its fence released.
#[tokio::test]
async fn f_a_long_run_of_chunks_of_no_bytes_past_the_ceiling_is_refused_as_damage() {
    let name = object("nothing");
    let (rig, next) = damaged(&name, |chunks| {
        for chunk in &mut chunks[100..700] {
            chunk.len = 0;
        }
        assert_eq!(obligation_len(chunks), STUCK_OBLIGATION);
    })
    .await;
    let says = "its chunk list is too long for one retirement obligation and cannot be written out";
    let cause = assert_refused(&rig, &name, &next, says).await;
    assert!(matches!(cause, Stop::Unretirable(_)), "{cause}");
}

// ─────────────────────────────── (g) ───────────────────────────────

/// Two objects past the ceiling, one after the other under one inode id, both deleted at version 1.
/// A drain reads the first's obligation and finds its records gone, another drain having finished
/// them meanwhile, so it sends the batch that deletes the obligation. Before that lands, the id is
/// handed out again, its counter set back, and the second object is written and deleted. The late
/// batch must change nothing: the second's obligation stays, and its fragments are reclaimed.
#[tokio::test]
async fn g_a_late_drain_of_one_object_leaves_the_obligation_of_the_next_under_its_inode() {
    fn key() -> Vec<u8> {
        generation_key(INODE, 1)
    }
    let rig = Rig::new(9).await;
    let sized = Sized::Obligation(STUCK_OBLIGATION);
    let (one, two) = (object("one"), object("two"));
    let first = rig.write(&one, sized, RS63).await;
    rig.certify().await;
    let unlink = async |name: &str| {
        let unlinked = md::unlink(&rig.store, None, ROOT, name, rig.now()).await;
        let unlinked = unlinked.expect("a sound object").expect("bound");
        assert_eq!(unlinked.outcome, CommitOutcome::Committed);
        rig.store.value(&key()).await.expect("an obligation")
    };
    let read = unlink(&one).await;
    let (_, _, payload) = decode_retire_obligation(&key(), &read).unwrap();
    let RetiredMap::Segmented(group) = payload.generation().unwrap().map().clone() else {
        panic!("an obligation that names a group");
    };
    let (at_records, read_them) = rig.store.hold_up(Call::Scan(md::seg_range_prefix(&group)));

    let late = async {
        rig.step(false).await;
        // Were a call never made, the other side would wait for it for good: end that wait.
        rig.store.held_up.lock().unwrap().take();
    };
    let meanwhile = async {
        at_records.await.expect("the late drain reads the records");
        for pass in 1.. {
            rig.step(false).await;
            if rig.store.value(&key()).await.is_none() {
                break;
            }
            assert!(pass < 100, "the other drain finishes");
        }
        let (at_commit, send_it) = rig.store.hold_up(Call::Delete(key()));
        read_them.send(()).unwrap();
        at_commit
            .await
            .expect("the late drain deletes the obligation");

        let counter = Bytes::from(INODE.to_string());
        rig.store
            .plant(WriteBatch::new().put(NEXT_INODE_KEY.to_vec(), counter))
            .await;
        let id = allocate(&rig.store.inner, &mut Fixed(None)).await.unwrap();
        assert_eq!(id, INODE, "the id is handed out again");
        // Chunk ids are minted once: as wide as the first object's, none the same.
        let ids: Vec<ChunkId> = first
            .iter()
            .map(|chunk| chunk.id + 10_u128.pow(chunk.id.ilog10()))
            .collect();
        assert!(first.iter().all(|chunk| !ids.contains(&chunk.id)));
        let second = rig.write_ids(&two, sized, RS63, ids).await;
        let installed = unlink(&two).await;
        assert_eq!(installed.len(), read.len(), "nothing but its content tells");
        rig.store.take_sent();
        send_it.send(()).unwrap();
        second
    };
    let ((), second) = tokio::join!(late, meanwhile);

    let sent = rig.store.take_sent();
    let late = sent.first().expect("the late drain's batch");
    assert_eq!(late.deletes, [key()]);
    assert_eq!(late.preconditions[0].expected.as_ref(), Some(&read));
    assert!(
        rig.store.value(&key()).await.is_some(),
        "the late drain deleted the second object's obligation"
    );
    rig.reclaimed("the second object", &positions(&second), &[])
        .await;
    assert_eq!(rig.fleet.held(&positions(&first)), 0, "the first object");
}
