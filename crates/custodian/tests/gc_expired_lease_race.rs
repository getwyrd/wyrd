//! Issue #557: GC's expired-lease reclaim (`ExpiredPendingPolicy::Reclaim`) against a batch that
//! pins the same lease.
//!
//! A write publishes its object, and extends its leases, only in a batch that requires each
//! `pending:` entry to hold the exact bytes the writer read (`metadata::create_leased`, the two
//! leased overwrites, `metadata::renew_pending`). Here the writer's clock reads less than its
//! lease's expiry while the pass runs at it, so the writer sees a live lease and the pass an expired
//! one. Every leg drives the production [`reconcile_step`] over in-memory stores that let that
//! writer act at one chosen point inside the pass. The rule:
//!
//! **If the writer's batch answered `Committed`, every fragment of the chunk is still on disk after
//! the pass; if the bytes are gone, the writer was answered `Conflict`.**
//!
//! Each race runs four times. The writer reads its leases as it acts, or sends a batch built from
//! what it read before the pass began, which reaches the store only now. And its clock reads one
//! millisecond before the expiry, or zero, as the CLI's always does (`crates/server/src/cli.rs:109`):
//! to that one a lease is live for as long as its entry holds any expiry but zero.
//!
//! * **(a)**, **(b)** a create lands right after the pass's `inode:` scan, or its `pending:` scan;
//! * **(c)** a create is tried once the pass has deleted the chunk's first fragment;
//! * **(d)**, **(e)** a renewal at the last two of those points;
//! * the two leased overwrites, at all three points;
//! * a create after a pass that died between two of the chunk's deletes;
//! * a pass whose write to the lease has an unknown result deletes nothing;
//! * a pass that lost its only expired lease to a renewal does not answer `Satisfied`;
//! * an entry under a key no writer spells is no evidence against the lease the writer holds.
//!
//! Four guard what holds without the change too: **(f)** a store fault between two deletes leaves
//! the rest of the chunk named by the ledger and reclaimable, and the pass that finishes the chunk
//! writes its entry only to delete it; **(g)** one writer that wins costs no other chunk of the pass
//! its reclaim, and the ledger is written in bounded commits; **(h)** under `Defer` a pass writes no
//! `pending:` entry.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState, NamePin, ObjectMeta, PendingEntry,
};
use wyrd_core::multipart::MAX_BATCH_OPS;
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReconcileError,
    Reconciled,
};
use wyrd_traits::{
    chunk_hex, BoxError, ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, DServerId,
    FragmentId, Health, MetadataStore, Result, ScanPage, WriteBatch,
};

/// When the lease of every chunk here expires, and the instant every pass runs at.
const EXPIRY: u64 = 100;
const PASS_NOW: u64 = EXPIRY;
/// What a writer's clock reads meanwhile: just short of the expiry, or fixed at zero, as the CLI's
/// is. Either way the lease is live to the writer and expired to the pass.
const JUST_BEHIND: u64 = EXPIRY - 1;
const FIXED_AT_ZERO: u64 = 0;
/// What a renewal extends the lease to.
const RENEWED: u64 = 10 * EXPIRY;

const ROOT: InodeId = 0;
const INODE: InodeId = 1;
const OBJECT: &str = "raced";
/// The chunk the writer and the pass race over, and a crashed write's chunk nobody claims, which
/// every racing pass must reclaim: a pass that deleted nothing proves nothing.
const RACED: ChunkId = 1_300;
const GARBAGE: ChunkId = 2_000;
/// The chunk an overwrite replaces.
const PRIOR: ChunkId = 3_000;
/// Each chunk is RS(2,1), fragment `i` on D server `i`.
const FRAGMENTS: u16 = 3;
/// The most deletes one blind cleanup commit of a pass carries (`gc::CLEANUP_BATCH`).
const CLEANUP_BATCH: usize = 1_000;

const INODES: &str = "inode:";
const LEASES: &str = "pending:";

// ---- the stores ----

/// The metadata both sides share.
#[derive(Default)]
struct Mem(Mutex<BTreeMap<Vec<u8>, Bytes>>);

impl Mem {
    fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.0.lock().unwrap().get(key).cloned()
    }

    fn under(&self, prefix: impl AsRef<[u8]>) -> BTreeMap<Vec<u8>, Bytes> {
        let prefix = prefix.as_ref();
        let kv = self.0.lock().unwrap();
        kv.iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

#[async_trait]
impl MetadataStore for Mem {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.value(key))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        Ok(self.under(prefix).into_iter().collect())
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut kv = self.0.lock().unwrap();
        for pre in &batch.preconditions {
            if kv.get(&pre.key).cloned() != pre.expected {
                return Ok(CommitOutcome::Conflict);
            }
        }
        for key in batch.deletes {
            kv.remove(&key);
        }
        kv.extend(batch.puts);
        Ok(CommitOutcome::Committed)
    }
}

/// The store as a writer whose batch is already in flight sees it: its reads were taken from
/// `read`, before the pass began, and its commit reaches the store now.
struct InFlight {
    read: Mem,
    live: Arc<Mem>,
}

#[async_trait]
impl MetadataStore for InFlight {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.read.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.read.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.read.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.live.commit(batch).await
    }
}

/// A point inside a pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    /// The pass's first read of this prefix has returned.
    Scanned(&'static str),
    /// The pass has deleted a fragment of [`RACED`].
    Deleted,
}

/// A batch that pins the lease of [`RACED`].
#[derive(Clone, Copy, Debug)]
enum Act {
    Create,
    Overwrite,
    NamedOverwrite,
    Renew,
}

/// When the writer read the leases it pins.
#[derive(Clone, Copy, Debug)]
enum Reads {
    AsItActs,
    BeforeThePass,
}

/// Every way a writer meets a pass: when it read its leases, and what its clock reads.
const WRITERS: [(Reads, u64); 4] = [
    (Reads::AsItActs, JUST_BEHIND),
    (Reads::BeforeThePass, JUST_BEHIND),
    (Reads::AsItActs, FIXED_AT_ZERO),
    (Reads::BeforeThePass, FIXED_AT_ZERO),
];

/// The writer: one [`Act`] by a clock that reads `now`, made once, at the first [`Point`] it waits
/// for.
struct Writer {
    act: Act,
    at: Point,
    now: u64,
    in_flight: Option<InFlight>,
    live: Arc<Mem>,
    answer: Mutex<Option<CommitOutcome>>,
}

impl Writer {
    fn new(rig: &Rig, act: Act, at: Point, (reads, now): (Reads, u64)) -> Arc<Self> {
        let in_flight = matches!(reads, Reads::BeforeThePass).then(|| InFlight {
            read: Mem(Mutex::new(rig.meta.under(""))),
            live: Arc::clone(&rig.meta),
        });
        Arc::new(Self {
            act,
            at,
            now,
            in_flight,
            live: Arc::clone(&rig.meta),
            answer: Mutex::default(),
        })
    }

    /// The pass is at `point`: act, if that is the point waited for and nothing was done yet.
    async fn reached(&self, point: Point) {
        if point == self.at && self.answer().is_none() {
            let answer = match &self.in_flight {
                Some(store) => act(self.act, store, self.now).await,
                None => act(self.act, &*self.live, self.now).await,
            };
            *self.answer.lock().unwrap() = Some(answer);
        }
    }

    fn answer(&self) -> Option<CommitOutcome> {
        *self.answer.lock().unwrap()
    }
}

/// Make `act`'s batch through the production function that builds it, by a clock that reads `now`.
async fn act(act: Act, store: &impl MetadataStore, now: u64) -> CommitOutcome {
    let object = ObjectMeta::default();
    let map = vec![chunk_ref(RACED)];
    match act {
        Act::Create => {
            let record = committed(RACED);
            metadata::create_leased(store, None, ROOT, OBJECT, INODE, &record, &[RACED], now).await
        }
        Act::Overwrite => {
            let prior = committed(PRIOR);
            metadata::commit_chunk_map_superseding_leased(
                store,
                None,
                INODE,
                &prior,
                map,
                10,
                now,
                &[RACED],
                now,
                &object,
            )
            .await
        }
        Act::NamedOverwrite => {
            let prior = committed(PRIOR);
            let name = NamePin::read(store, ROOT, OBJECT)
                .await
                .unwrap()
                .expect("the overwritten object's name is bound");
            metadata::commit_named_chunk_map_superseding_leased(
                store,
                None,
                &name,
                &prior,
                map,
                10,
                now,
                &[RACED],
                now,
                &object,
            )
            .await
        }
        Act::Renew => metadata::renew_pending(store, &[RACED], now, &lease_until(RENEWED)).await,
    }
    .expect("the writer's store does not fault")
}

/// What the store does to the pass's first commit that writes a `pending:` key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unknown {
    /// The commit did not land, and the store answers that it cannot tell.
    NotLanded,
    /// The commit landed, and the store answers that it cannot tell.
    Landed,
}

/// The pass's handle on the metadata: every call forwarded to the shared store, the writer let in
/// after each scan, and the pass's commits recorded.
struct PassMeta {
    live: Arc<Mem>,
    writer: Option<Arc<Writer>>,
    unknown: Mutex<Option<Unknown>>,
    commits: Mutex<Vec<WriteBatch>>,
}

impl PassMeta {
    async fn scanned(&self, prefix: &[u8]) {
        if let Some(writer) = &self.writer {
            for watched in [INODES, LEASES] {
                if prefix == watched.as_bytes() {
                    writer.reached(Point::Scanned(watched)).await;
                }
            }
        }
    }

    /// The commits of the pass that wrote or deleted a `pending:` key.
    fn lease_commits(&self) -> Vec<WriteBatch> {
        let commits = self.commits.lock().unwrap();
        commits
            .iter()
            .filter(|b| writes_lease(b))
            .cloned()
            .collect()
    }
}

fn writes_lease(batch: &WriteBatch) -> bool {
    let puts = batch.puts.iter().map(|(key, _)| key);
    puts.chain(&batch.deletes)
        .any(|key| key.starts_with(LEASES.as_bytes()))
}

#[async_trait]
impl MetadataStore for PassMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.live.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let read = self.live.scan(prefix).await;
        self.scanned(prefix).await;
        read
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let read = self.live.scan_page(prefix, after, limit).await;
        self.scanned(prefix).await;
        read
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.commits.lock().unwrap().push(batch.clone());
        let unknown = if writes_lease(&batch) {
            self.unknown.lock().unwrap().take()
        } else {
            None
        };
        match unknown {
            None => return self.live.commit(batch).await,
            Some(Unknown::NotLanded) => {}
            Some(Unknown::Landed) => {
                self.live.commit(batch).await?;
            }
        }
        Err(BoxError::from(CommitUnknownResult {
            backend: "test",
            code: None,
            detail: "simulated: the commit's result is unknown".to_owned(),
            may_still_commit: false,
        }))
    }
}

/// Which delete of a pass faults, counted over the whole fleet from 1.
#[derive(Default)]
struct DeleteFault {
    deletes: usize,
    fail_on: Option<usize>,
}

/// One D server's fragments, the writer let in once a fragment of [`RACED`] is gone.
#[derive(Default)]
struct Disk {
    frags: Mutex<BTreeMap<(ChunkId, u16), Bytes>>,
    writer: Mutex<Option<Arc<Writer>>>,
    fault: Arc<Mutex<DeleteFault>>,
}

#[async_trait]
impl ChunkStore for Disk {
    async fn put_fragment(&self, id: FragmentId, bytes: Bytes, _: Option<u64>) -> Result<()> {
        let mut frags = self.frags.lock().unwrap();
        frags.insert((id.chunk, id.index), bytes);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        let frags = self.frags.lock().unwrap();
        Ok(frags.get(&(id.chunk, id.index)).cloned())
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        let frags = self.frags.lock().unwrap();
        Ok(frags.keys().map(|&(c, i)| frag(c, i)).collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        {
            let mut fault = self.fault.lock().unwrap();
            fault.deletes += 1;
            if fault.fail_on == Some(fault.deletes) {
                return Err(BoxError::from("simulated D-server fault on a delete"));
            }
        }
        self.frags.lock().unwrap().remove(&(id.chunk, id.index));
        let writer = self.writer.lock().unwrap().clone();
        if let Some(writer) = writer.filter(|_| id.chunk == RACED) {
            writer.reached(Point::Deleted).await;
        }
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// Collects what a `tracing` subscriber writes, so a leg reads back the audit lines a pass
/// actually emitted (`crates/custodian/tests/gc.rs:991-1014`).
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'w> tracing_subscriber::fmt::MakeWriter<'w> for Capture {
    type Writer = Self;
    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

// ---- the rig ----

fn frag(chunk: ChunkId, index: u16) -> FragmentId {
    FragmentId { chunk, index }
}

fn chunk_ref(chunk: ChunkId) -> ChunkRef {
    ChunkRef {
        id: chunk,
        scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
        len: 10,
        placement: (0..DServerId::from(FRAGMENTS)).collect(),
    }
}

fn committed(chunk: ChunkId) -> InodeRecord {
    InodeRecord {
        size: 10,
        chunk_map: vec![chunk_ref(chunk)].into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    }
}

fn lease_until(lease_expiry_millis: u64) -> PendingEntry {
    PendingEntry {
        lease_expiry_millis,
        owner: None,
        staged: None,
    }
}

/// A store holding a fleet and its metadata, and the elected custodian whose passes run over them.
struct Rig {
    meta: Arc<Mem>,
    disks: Vec<Disk>,
    fault: Arc<Mutex<DeleteFault>>,
    zone: FencedZone,
    custodian: Custodian,
    _coord: MemCoordination,
}

impl Rig {
    /// Each of `chunks` written whole under a lease that expires at [`EXPIRY`], and no object
    /// naming any of them.
    async fn leased(chunks: impl IntoIterator<Item = ChunkId>) -> Self {
        // A permissive global default before any test of this process runs a pass, so no audit
        // callsite latches `Interest::never` and leaves a capture empty (#214).
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-gc").await.unwrap();
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        let fault = Arc::<Mutex<DeleteFault>>::default();
        let disks = (0..FRAGMENTS)
            .map(|_| Disk {
                fault: Arc::clone(&fault),
                ..Disk::default()
            })
            .collect();
        let rig = Self {
            meta: Arc::default(),
            disks,
            fault,
            zone,
            custodian,
            _coord: coord,
        };
        for chunk in chunks {
            rig.write(chunk).await;
            metadata::put_pending(&*rig.meta, chunk, &lease_until(EXPIRY))
                .await
                .unwrap();
        }
        rig
    }

    async fn write(&self, chunk: ChunkId) {
        for (disk, index) in self.disks.iter().zip(0..) {
            let bytes = Bytes::from_static(b"bytes");
            disk.put_fragment(frag(chunk, index), bytes, None)
                .await
                .unwrap();
        }
    }

    /// The object an overwrite replaces, already published.
    async fn publish_prior(&self) {
        self.write(PRIOR).await;
        let created = metadata::create(&*self.meta, ROOT, OBJECT, INODE, &committed(PRIOR)).await;
        assert_eq!(created.unwrap(), CommitOutcome::Committed);
    }

    /// How many fragments of `chunk` are on disk.
    fn on_disk(&self, chunk: ChunkId) -> usize {
        let holds = |disk: &&Disk| {
            let frags = disk.frags.lock().unwrap();
            frags.keys().any(|&(held, _)| held == chunk)
        };
        self.disks.iter().filter(holds).count()
    }

    fn whole(&self, chunk: ChunkId) -> bool {
        self.on_disk(chunk) == usize::from(FRAGMENTS)
    }

    fn lease(&self, chunk: ChunkId) -> Option<Bytes> {
        self.meta.value(&metadata::pending_key(chunk))
    }

    fn pass_meta(&self, writer: Option<Arc<Writer>>) -> PassMeta {
        PassMeta {
            live: Arc::clone(&self.meta),
            writer,
            unknown: Mutex::default(),
            commits: Mutex::default(),
        }
    }

    /// One GC pass at [`PASS_NOW`] over `meta`.
    async fn run(
        &self,
        meta: &PassMeta,
        expired_pending: ExpiredPendingPolicy,
    ) -> std::result::Result<Reconciled, ReconcileError> {
        for disk in &self.disks {
            *disk.writer.lock().unwrap() = meta.writer.clone();
        }
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = (0..)
            .zip(&self.disks)
            .map(|(id, disk)| (id, disk as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta,
            fleet: &fleet,
            grace_window_millis: 50,
            expired_pending,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let (zone, custodian) = (&self.zone, &self.custodian);
        reconcile_step(
            zone,
            custodian,
            Some(&ctx),
            None,
            None,
            None,
            None,
            PASS_NOW,
        )
        .await
    }

    /// One reclaiming pass over `meta`, and the lines it wrote on the GC audit seam.
    async fn audited(
        &self,
        meta: &PassMeta,
    ) -> (std::result::Result<Reconciled, ReconcileError>, Vec<String>) {
        let audit = Capture::default();
        let to_audit = tracing_subscriber::fmt::layer()
            .json()
            .with_writer(audit.clone());
        let outcome = self
            .run(meta, ExpiredPendingPolicy::Reclaim)
            .with_subscriber(tracing_subscriber::registry().with(to_audit))
            .await;
        let written = String::from_utf8(audit.0.lock().unwrap().clone()).unwrap();
        let seam = r#""target":"wyrd.custodian.gc.audit""#;
        let lines = written.lines().filter(|line| line.contains(seam));
        (outcome, lines.map(str::to_owned).collect())
    }

    /// One reclaiming pass that meets neither a writer nor a fault.
    async fn quiet_pass(&self) -> Reconciled {
        let meta = self.pass_meta(None);
        let outcome = self.run(&meta, ExpiredPendingPolicy::Reclaim).await;
        outcome.expect("nothing faults this pass")
    }
}

/// Race `act` at `at` against one reclaiming pass, by each of [`WRITERS`], and assert the rule —
/// and again after a pass with no writer, over what the race left.
async fn race(act: Act, at: Point) {
    for by in WRITERS {
        let leg = format!("{act:?} at {at:?}, leases read and clock {by:?}");
        let rig = Rig::leased([RACED, GARBAGE]).await;
        if matches!(act, Act::Overwrite | Act::NamedOverwrite) {
            rig.publish_prior().await;
        }
        let object = rig.meta.under(INODES);
        let writer = Writer::new(&rig, act, at, by);
        let meta = rig.pass_meta(Some(Arc::clone(&writer)));
        let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
        outcome.unwrap_or_else(|err| panic!("{leg}: the pass failed: {err}"));

        // A writer waiting for a delete that never comes has nothing to race.
        let answer = writer.answer();
        assert!(
            answer.is_some() || at == Point::Deleted && rig.whole(RACED),
            "{leg}: the pass never reached the writer's point"
        );
        for pass in ["the raced pass", "the pass after it"] {
            let left = rig.on_disk(RACED);
            if answer == Some(CommitOutcome::Committed) {
                assert!(
                    rig.whole(RACED),
                    "{leg}: the writer was answered `Committed`, and {pass} left {left} of the \
                     chunk's {FRAGMENTS} fragments"
                );
            } else {
                assert_eq!(
                    rig.meta.under(INODES),
                    object,
                    "{leg}: a refused writer published an object"
                );
            }
            assert_eq!(
                rig.on_disk(GARBAGE),
                0,
                "{leg}: {pass} left garbage nobody claims"
            );
            rig.quiet_pass().await;
        }
    }
}

// ---- (a)–(e): the rule ----

#[tokio::test]
async fn a_a_create_right_after_the_inode_scan() {
    race(Act::Create, Point::Scanned(INODES)).await;
}

#[tokio::test]
async fn b_a_create_right_after_the_pending_scan() {
    race(Act::Create, Point::Scanned(LEASES)).await;
}

#[tokio::test]
async fn c_a_create_once_the_first_fragment_is_deleted() {
    race(Act::Create, Point::Deleted).await;
}

#[tokio::test]
async fn d_a_renewal_right_after_the_pending_scan() {
    race(Act::Renew, Point::Scanned(LEASES)).await;
}

#[tokio::test]
async fn e_a_renewal_once_the_first_fragment_is_deleted() {
    race(Act::Renew, Point::Deleted).await;
}

/// A pass whose only expired lease was renewed under it has not read what the entry now holds: it
/// does not answer that the store converged, and the audit seam says why each fragment was kept.
/// The next pass has read it.
#[tokio::test]
async fn a_pass_that_lost_its_only_lease_certifies_nothing() {
    let rig = Rig::leased([RACED]).await;
    let by = (Reads::AsItActs, JUST_BEHIND);
    let writer = Writer::new(&rig, Act::Renew, Point::Scanned(LEASES), by);
    let meta = rig.pass_meta(Some(Arc::clone(&writer)));
    let (outcome, audit) = rig.audited(&meta).await;
    assert_eq!(writer.answer(), Some(CommitOutcome::Committed));
    assert_eq!(outcome.unwrap(), Reconciled::Partial);
    let chunk = format!(r#""chunk":"{}""#, chunk_hex(RACED));
    let kept = audit.iter().filter(|line| {
        line.contains(r#""action":"skip""#)
            && line.contains(r#""reason":"lease-changed""#)
            && line.contains(&chunk)
    });
    assert_eq!(kept.count(), usize::from(FRAGMENTS), "got: {audit:#?}");
    assert_eq!(rig.quiet_pass().await, Reconciled::Satisfied);
    assert!(rig.whole(RACED));
}

/// Both leased overwrites pin their leases as a create does.
#[tokio::test]
async fn both_leased_overwrites_at_every_point() {
    for act in [Act::Overwrite, Act::NamedOverwrite] {
        for at in [
            Point::Scanned(INODES),
            Point::Scanned(LEASES),
            Point::Deleted,
        ] {
            race(act, at).await;
        }
    }
}

// ---- a pass that stops part-way ----

/// A pass that died between two of the chunk's deletes has left the object unpublishable, not only
/// for as long as it ran.
#[tokio::test]
async fn a_create_after_a_pass_that_died_between_two_deletes_is_refused() {
    for by in WRITERS {
        let rig = Rig::leased([RACED]).await;
        // It acts by hand, below: no pass is given this writer.
        let writer = Writer::new(&rig, Act::Create, Point::Deleted, by);
        rig.fault.lock().unwrap().fail_on = Some(2);
        let meta = rig.pass_meta(None);
        let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
        assert!(outcome.is_err(), "the fault ends the pass");
        assert!(!rig.whole(RACED), "fixture: the pass deleted a fragment");

        writer.reached(Point::Deleted).await;
        assert_eq!(
            writer.answer(),
            Some(CommitOutcome::Conflict),
            "leases read and clock {by:?}: an object was published over a fragment that is gone"
        );
    }
}

/// **(f)** Several fragments of one chunk, and a store fault on the second delete.
#[tokio::test]
async fn f_a_fault_between_two_deletes_leaves_the_rest_named_and_reclaimable() {
    let rig = Rig::leased([RACED]).await;
    rig.fault.lock().unwrap().fail_on = Some(2);
    let meta = rig.pass_meta(None);
    let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
    assert!(outcome.is_err(), "the fault ends the pass");
    assert_eq!(
        rig.on_disk(RACED),
        usize::from(FRAGMENTS) - 1,
        "fixture: the pass deleted one fragment and faulted on the next"
    );
    for (disk, (dserver, index)) in rig.disks.iter().zip((0..).zip(0..)) {
        let left = frag(RACED, index);
        if disk.get_fragment(left).await.unwrap().is_some() {
            let mark = metadata::orphan_key(dserver, left);
            assert!(
                rig.lease(RACED).is_some() || rig.meta.value(&mark).is_some(),
                "{left:?} is on disk and no ledger entry names it"
            );
        }
    }

    assert_eq!(rig.quiet_pass().await, Reconciled::Changed);
    assert_eq!(rig.on_disk(RACED), 0, "a later pass reclaims the rest");
    assert_eq!(
        rig.lease(RACED),
        None,
        "with no fragment left, nothing is left for the entry to name"
    );
}

/// The pass that finishes a chunk an earlier one left part-way does not write its entry a second
/// time: no writer can pin what the first pass left there, so there is nothing to record again. A
/// chunk whose fragments take many passes would otherwise cost a write in each.
#[tokio::test]
async fn a_pass_that_finishes_a_chunk_only_deletes_its_entry() {
    let rig = Rig::leased([RACED]).await;
    rig.fault.lock().unwrap().fail_on = Some(2);
    let meta = rig.pass_meta(None);
    let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
    assert!(outcome.is_err(), "the fault ends the pass");
    assert!(
        rig.on_disk(RACED) > 0 && rig.lease(RACED).is_some(),
        "fixture: the pass left the chunk part-way, its entry in place"
    );

    let meta = rig.pass_meta(None);
    let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
    assert_eq!(outcome.unwrap(), Reconciled::Changed);
    assert_eq!(rig.on_disk(RACED), 0, "the chunk was not finished");
    let commits = meta.lease_commits();
    let deleted = [metadata::pending_key(RACED)];
    assert!(
        matches!(&commits[..], [only] if only.puts.is_empty() && only.deletes == deleted),
        "the finishing pass wrote the entry again: {commits:?}"
    );
}

/// A pass that cannot tell whether its write to the lease landed deletes nothing, and the next pass
/// finishes the reclaim whichever way it went.
#[tokio::test]
async fn an_unknown_commit_result_licenses_no_delete() {
    for unknown in [Unknown::NotLanded, Unknown::Landed] {
        let rig = Rig::leased([RACED]).await;
        let meta = rig.pass_meta(None);
        *meta.unknown.lock().unwrap() = Some(unknown);
        let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
        assert!(outcome.is_err(), "{unknown:?}: the fault ends the pass");
        assert!(
            rig.whole(RACED),
            "{unknown:?}: the pass deleted a fragment on a commit it could not confirm"
        );

        assert_eq!(rig.quiet_pass().await, Reconciled::Changed);
        assert_eq!(rig.on_disk(RACED), 0, "{unknown:?}: the next pass reclaims");
        assert_eq!(rig.lease(RACED), None, "{unknown:?}: and drops the entry");
    }
}

// ---- what a pass may not cost ----

/// **(g)** More expired leases than one conditional commit may carry, and a renewal that wins one
/// of them from the middle.
#[tokio::test]
async fn g_one_writer_that_wins_costs_only_its_own_chunk() {
    let chunks = 1_000..1_600;
    assert!(chunks.contains(&RACED) && chunks.end - chunks.start > u128::from(MAX_BATCH_OPS));
    let rig = Rig::leased(chunks.clone()).await;
    let by = (Reads::AsItActs, JUST_BEHIND);
    let writer = Writer::new(&rig, Act::Renew, Point::Scanned(LEASES), by);
    let meta = rig.pass_meta(Some(Arc::clone(&writer)));
    let outcome = rig.run(&meta, ExpiredPendingPolicy::Reclaim).await;
    assert_eq!(outcome.unwrap(), Reconciled::Changed);
    assert_eq!(writer.answer(), Some(CommitOutcome::Committed));

    for chunk in chunks.filter(|&chunk| chunk != RACED) {
        assert_eq!(rig.on_disk(chunk), 0, "chunk {chunk} was not reclaimed");
        assert_eq!(rig.lease(chunk), None, "chunk {chunk}'s entry was left");
    }
    for batch in meta.lease_commits() {
        let (pins, puts, deletes) = (
            batch.preconditions.len(),
            batch.puts.len(),
            batch.deletes.len(),
        );
        assert!(deletes <= CLEANUP_BATCH, "{deletes} deletes in one commit");
        assert!(
            pins == 0 || pins + puts + deletes <= MAX_BATCH_OPS as usize,
            "a conditional commit of {} operations",
            pins + puts + deletes
        );
    }
}

/// **(h)** Under `Defer`, the deployed default, a pass over an expired lease leaves its entry and
/// its fragments alone, and commits nothing that names an entry.
#[tokio::test]
async fn h_defer_writes_no_pending_entry() {
    let rig = Rig::leased([RACED, GARBAGE]).await;
    let before = rig.meta.under(LEASES);
    let meta = rig.pass_meta(None);
    rig.run(&meta, ExpiredPendingPolicy::Defer).await.unwrap();
    assert!(meta.lease_commits().is_empty(), "a deferring pass wrote");
    assert_eq!(rig.meta.under(LEASES), before);
    assert!(rig.whole(RACED) && rig.whole(GARBAGE));
}

/// A key that parses to the chunk's id but is not the key any writer pins: its expiry says nothing
/// of the writer's lease, which is live here, and acting on the one does not end the other. The
/// audit seam names the entry, which no pass will ever act on.
#[tokio::test]
async fn an_entry_under_a_key_no_writer_spells_is_no_evidence() {
    for alias in [format!("pending:0{RACED}"), format!("pending:+{RACED}")] {
        let rig = Rig::leased([RACED, GARBAGE]).await;
        metadata::put_pending(&*rig.meta, RACED, &lease_until(RENEWED))
            .await
            .unwrap();
        let expired = metadata::encode(&lease_until(EXPIRY));
        let batch = WriteBatch::new().put(alias.clone().into_bytes(), expired);
        rig.meta.commit(batch).await.unwrap();

        let (outcome, audit) = rig.audited(&rig.pass_meta(None)).await;
        assert_eq!(outcome.unwrap(), Reconciled::Changed, "{alias}");
        let named = format!(r#""entry":"{alias}""#);
        assert!(
            audit.iter().any(|line| {
                line.contains(r#""action":"unreadable-pending-entry""#) && line.contains(&named)
            }),
            "{alias}: not named to an operator. got: {audit:#?}"
        );
        assert_eq!(rig.on_disk(GARBAGE), 0, "{alias}: garbage was left");
        assert!(
            rig.whole(RACED),
            "{alias}: a chunk under a live lease was reclaimed on another key's expiry"
        );
        assert!(
            rig.lease(RACED).is_some(),
            "{alias}: a live lease was deleted on another key's expiry"
        );
    }
}
