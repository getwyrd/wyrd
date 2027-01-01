//! A fragment a committed move left behind keeps its whole reader grace when a `reclaiming` mark is
//! put at its position while what the move owes there is still recorded (#1326).
//!
//! A committed repair or evacuation that vacates a position whose `orphan:` mark does not decode
//! leaves that mark, and records beside it the mark it would have written (#1311). GC finishes a
//! `reclaiming` mark with no look at its age, and never writes one while the record stands. So one
//! found there came from another writer, an operator restoring an old value over the damaged one,
//! say, and it does not show that the grace of what the move left is over. The legs, each over both
//! movers and both expired-lease policies:
//!
//! * **(a)** the mark is put there after the move's pass, inside the grace;
//! * **(b)** it is put there during the pass, between the move's commit and the next call the pass
//!   makes;
//! * **(c)** it is cleared again inside the grace, once a GC pass has met it;
//! * **(d)** it is put there when the grace is over: nothing holds the fragment then.
//!
//! Both marks these legs reclaim under are stamped by their writer: the legacy one the move owes, and
//! a `reclaiming` mark made of a legacy one. GC reclaims the fragment on that stamp but does not
//! delete the key on it (#1100): the pass leaves its own observed mark there, and a later pass sweeps
//! that once the late-write deadline ([`LATE_WRITE`]) has passed since and the position is still
//! empty.
//!
//! The case only a store that refuses values can show, a mark that changes just before the move lands,
//! is in `vacated_mark_settlement.rs`. Every pass is a real [`reconcile_step`] over in-memory redb.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::erasure;
use wyrd_core::metadata::{
    self as md, desired_dserver_key, encode_orphan_mark, inode_key, orphan_key, pending_key,
    ChunkMap, ChunkRef, EcScheme, InodeRecord, InodeState, OrphanMark,
};
use wyrd_core::placement::Topology;
use wyrd_core::repair::repair_key;
use wyrd_core::write::encode_ec_fragment;
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::orphan_identity::{Marker, MARKER_KEY};
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, RebalanceContext,
    Reconciled, ReconstructionContext, Tombstone,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore, Result as StoreResult,
    ScanPage, WriteBatch,
};

/// When every case starts, and the move lands.
const T0: u64 = 10_000_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// The late-write deadline (`gc::LATE_WRITE_DEADLINE_MILLIS`), stated here: how long GC keeps its
/// own observed mark at an empty position before it sweeps it (#1100).
const LATE_WRITE: u64 = 41_000;
/// One chunk of three fragments and four servers, each its own failure domain: the one free server
/// is where the move goes.
const SERVERS: [DServerId; 4] = [1, 2, 3, 4];
const HOME: [DServerId; 3] = [1, 2, 3];
const MOVED: [DServerId; 3] = [4, 2, 3];
/// The fragment that moves, off server 1.
const FRAG: FragmentId = FragmentId {
    chunk: 0x51,
    index: 0,
};

/// The key of the mark at the position the move vacates.
fn vacated() -> Vec<u8> {
    orphan_key(1, FRAG)
}

/// The key of what the move records as owed there, spelled out: a persisted format.
fn recorded() -> Vec<u8> {
    format!("vacated:1:{}:{}", FRAG.chunk, FRAG.index).into_bytes()
}

/// The mark the move owes the position, and records: stamped at the move.
fn owed() -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(T0))
}

/// The mark another writer puts there: GC's own decision, stamped long before the move.
fn restored() -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(1_000).into_reclaiming())
}

/// The mark a GC pass at `millis` leaves where it reclaimed the fragment under either of those
/// (#1100), spelled out: a persisted format.
fn observed(millis: u64) -> Bytes {
    Bytes::from(format!(
        r#"{{"orphaned_at_millis":{millis},"event":"gc-observed"}}"#
    ))
}

// ─────────────────────────────── the store and the fleet ───────────────────────────────

/// In-memory redb, but that another writer may put [`restored`] at the vacated position in the
/// instant the move lands, before the store answers the move.
struct Store {
    redb: RedbMetadataStore,
    restores: bool,
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.redb.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        self.redb.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        self.redb.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        let moves = batch.puts.iter().any(|(key, _)| *key == inode_key(10));
        let answer = self.redb.commit(batch).await?;
        if self.restores && moves && answer == CommitOutcome::Committed {
            let restore = WriteBatch::new().put(vacated(), restored());
            assert_eq!(self.redb.commit(restore).await?, CommitOutcome::Committed);
        }
        Ok(answer)
    }
}

type Disks = Arc<Mutex<BTreeMap<DServerId, HashMap<FragmentId, Bytes>>>>;

/// One D server, in process.
struct Server {
    id: DServerId,
    disks: Disks,
}

impl Server {
    fn held<T>(&self, read: impl FnOnce(&mut HashMap<FragmentId, Bytes>) -> T) -> T {
        read(self.disks.lock().unwrap().entry(self.id).or_default())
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

// ─────────────────────────────── the cases ───────────────────────────────

/// Which committed move takes the fragment off server 1.
#[derive(Clone, Copy, Debug)]
enum Mover {
    /// A repair of the chunk, the server being down.
    Repair,
    /// A drain of the server.
    Rebalance,
}

/// Each mover under each expired-lease policy: the deployed one, and the one that reclaims, over a
/// chunk that still holds an expired lease.
fn cases() -> impl Iterator<Item = (Mover, ExpiredPendingPolicy)> {
    let policies = [ExpiredPendingPolicy::Defer, ExpiredPendingPolicy::Reclaim];
    [Mover::Repair, Mover::Rebalance]
        .into_iter()
        .flat_map(move |mover| policies.map(|policy| (mover, policy)))
}

/// One store, one fleet and one clock, which every pass of a case shares.
struct World {
    store: Store,
    disks: Disks,
    clock: ManualClock,
    policy: ExpiredPendingPolicy,
}

impl World {
    /// The committed chunk moved off server 1 at [`T0`], over a mark there that does not decode;
    /// where it `restores`, that mark is replaced during the move's pass. The orphan-identity gate
    /// is open.
    async fn moved(mover: Mover, policy: ExpiredPendingPolicy, restores: bool) -> Self {
        let chunk = ChunkRef {
            id: FRAG.chunk,
            scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
            len: 64,
            placement: HOME.to_vec(),
        };
        let data: Vec<u8> = (0..64).collect();
        let shards = erasure::encode(2, 1, &data).unwrap();
        let mut disks: BTreeMap<_, HashMap<_, _>> = SERVERS.map(|id| (id, HashMap::new())).into();
        for (index, dserver) in chunk.fragments() {
            let frag = FragmentId { index, ..FRAG };
            let shard = &shards[usize::from(index)];
            let bytes = encode_ec_fragment(frag.chunk, index, 2, 1, shard);
            disks.get_mut(&dserver).unwrap().insert(frag, bytes);
        }
        let record = InodeRecord {
            size: chunk.len,
            chunk_map: ChunkMap::Flat(vec![chunk]),
            state: InodeState::Committed,
            version: 1,
            modified: None,
            etag: None,
            content_type: None,
        };
        let marker = Marker::new(None, 0).expect("generation none is a marker's");
        let rows = WriteBatch::new()
            .put(inode_key(10), md::encode(&record))
            .put(MARKER_KEY.to_vec(), Bytes::from(marker.encode()))
            .put(vacated(), Bytes::from("no mark"));
        let rows = match mover {
            Mover::Repair => rows.put(repair_key(FRAG.chunk), Bytes::from_static(b"1")),
            Mover::Rebalance => rows.put(desired_dserver_key(1), Bytes::from_static(b"draining")),
        };
        let rows = match policy {
            ExpiredPendingPolicy::Defer => rows,
            ExpiredPendingPolicy::Reclaim => {
                let entry = md::PendingEntry {
                    lease_expiry_millis: 1_000,
                    owner: None,
                    staged: None,
                };
                rows.put(pending_key(FRAG.chunk), md::encode(&entry))
            }
        };
        let redb = RedbMetadataStore::in_memory().unwrap();
        assert_eq!(redb.commit(rows).await.unwrap(), CommitOutcome::Committed);
        let world = Self {
            store: Store { redb, restores },
            disks: Arc::new(Mutex::new(disks)),
            clock: ManualClock::new(T0),
            policy,
        };

        let answer = world.step(Some(mover)).await;
        assert_eq!(answer, Reconciled::Changed, "{mover:?}: the move is made");
        let record = world.value(&inode_key(10)).await.expect("the object");
        let record: InodeRecord = md::decode(&record).unwrap();
        let placed = &record.chunk_map.as_flat().unwrap()[0].placement;
        assert_eq!(*placed, MOVED, "{mover:?}: off server 1");
        assert!(world.left_behind(), "{mover:?}: a move deletes nothing");
        world
    }

    /// One pass at the clock's time, of the `mover` or, with none, of GC.
    async fn step(&self, mover: Option<Mover>) -> Reconciled {
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-restored-mark")
            .await
            .unwrap();
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());

        let down = matches!(mover, Some(Mover::Repair)).then_some(1);
        let servers: Vec<Server> = SERVERS
            .into_iter()
            .filter(|&id| Some(id) != down)
            .map(|id| Server {
                id,
                disks: self.disks.clone(),
            })
            .collect();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|server| (server.id, server as &dyn ChunkStore))
            .collect();
        let mut topology = Topology::default();
        for server in &servers {
            topology.register(server.id, format!("domain-{}", server.id));
        }
        let now = self.clock.now_millis();
        let answer = match mover {
            Some(Mover::Repair) => {
                let ctx = ReconstructionContext {
                    meta: &self.store,
                    fleet: &fleet,
                    topology: &topology,
                    unreachable: &[],
                    clock: &self.clock,
                    staged_write_window_millis: W_WRITE_MILLIS,
                    operator_fleet_size: SERVERS.len(),
                    tombstone: Tombstone::Retain,
                };
                reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, now).await
            }
            Some(Mover::Rebalance) => {
                let ctx = RebalanceContext {
                    meta: &self.store,
                    fleet: &fleet,
                    topology: &topology,
                    clock: &self.clock,
                    write_window_millis: W_WRITE_MILLIS,
                };
                reconcile_step(&zone, &custodian, None, None, None, Some(&ctx), None, now).await
            }
            None => {
                let ctx = GcContext {
                    meta: &self.store,
                    fleet: &fleet,
                    grace_window_millis: GRACE,
                    expired_pending: self.policy,
                    observation_clock: None,
                    profile: wyrd_core::multipart::Budget::shipped(),
                };
                reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now).await
            }
        };
        answer.expect("a pass over a healthy store answers")
    }

    /// Another writer's `batch`.
    async fn land(&self, batch: WriteBatch) {
        let landed = self.store.commit(batch).await.unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
    }

    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.store.get(key).await.unwrap()
    }

    /// The fragment the move left behind is there, or is not.
    fn left_behind(&self) -> bool {
        self.disks.lock().unwrap()[&1].contains_key(&FRAG)
    }

    /// Two GC passes `millis` after the move, and what they answered.
    async fn collect_at(&self, millis: u64) -> [Reconciled; 2] {
        self.clock.advance(T0 + millis - self.clock.now_millis());
        [self.step(None).await, self.step(None).await]
    }

    /// GC passes `millis` after the move, inside its grace, leave the fragment, the restored mark,
    /// byte for byte, and what the move recorded. None of them says that the store has converged.
    async fn holds_at(&self, millis: u64, at: &str) {
        let answers = self.collect_at(millis).await;
        assert!(self.left_behind(), "{at}: reclaimed {millis} ms in");
        let mark = self.value(&vacated()).await;
        assert_eq!(mark, Some(restored()), "{at}: the mark, {millis} ms in");
        let record = self.value(&recorded()).await;
        assert_eq!(record, Some(owed()), "{at}: the record, {millis} ms in");
        let certified = answers.contains(&Reconciled::Satisfied);
        assert!(!certified, "{at}: {answers:?}, {millis} ms in");
    }

    /// GC passes `millis` after the move, past its grace, leave neither the fragment nor what the
    /// move recorded. The mark the fragment went under was stamped by its writer, so the key holds
    /// the observed mark of the pass that reclaimed it (#1100), through the last millisecond of the
    /// late-write deadline; the first pass after that sweeps it, and says that it changed the store.
    async fn reclaims_at(&self, millis: u64, at: &str) {
        self.collect_at(millis).await;
        assert!(!self.left_behind(), "{at}: never reclaimed");
        let left = Some(observed(T0 + millis));
        assert_eq!(self.value(&vacated()).await, left, "{at}: its mark");
        assert_eq!(
            self.value(&recorded()).await,
            None,
            "{at}: its record stays"
        );
        self.collect_at(millis + LATE_WRITE - 1).await;
        assert_eq!(self.value(&vacated()).await, left, "{at}: swept early");
        let [swept, after] = self.collect_at(millis + LATE_WRITE).await;
        assert_eq!(swept, Reconciled::Changed, "{at}: the sweep");
        assert_eq!(after, Reconciled::Satisfied, "{at}: and nothing is left");
        assert_eq!(self.value(&vacated()).await, None, "{at}: its mark stays");
    }
}

/// Instants inside the grace at which the mark is put there: with the move, just after it, and
/// halfway through.
const INSIDE: [u64; 3] = [0, 1, GRACE / 2];

/// (a): the damaged mark is replaced after the move's pass, GC passes having met it damaged or not.
#[tokio::test]
async fn a_the_mark_is_restored_after_the_moves_pass() {
    for (mover, policy) in cases() {
        for millis in INSIDE {
            for collected in [false, true] {
                let at = format!("{mover:?} {policy:?} restored at {millis}, {collected}");
                let world = World::moved(mover, policy, false).await;
                if collected {
                    world.collect_at(millis).await;
                } else {
                    world.clock.advance(millis);
                }
                world
                    .land(WriteBatch::new().put(vacated(), restored()))
                    .await;
                world.holds_at(millis, &at).await;
                world.holds_at(GRACE - 1, &at).await;
                world.reclaims_at(GRACE + 1, &at).await;
            }
        }
    }
}

/// (b): it is replaced as the move lands, so the move's own pass meets the restored mark when it
/// comes to settle what it recorded.
#[tokio::test]
async fn b_the_mark_is_restored_during_the_moves_pass() {
    for (mover, policy) in cases() {
        let at = format!("{mover:?} {policy:?}");
        let world = World::moved(mover, policy, true).await;
        assert_eq!(world.value(&vacated()).await, Some(restored()), "{at}");
        let record = world.value(&recorded()).await;
        assert_eq!(record, Some(owed()), "{at}: the move settled over it");
        world.holds_at(0, &at).await;
        world.holds_at(GRACE - 1, &at).await;
        world.reclaims_at(GRACE + 1, &at).await;
    }
}

/// (c): the restored mark is cleared inside the grace, GC having met it. A pass that finds no mark
/// writes the one owed, stamped at the move, and the fragment keeps the rest of its grace under it.
#[tokio::test]
async fn c_the_restored_mark_is_cleared_again() {
    for (mover, policy) in cases() {
        for millis in INSIDE {
            let at = format!("{mover:?} {policy:?} restored at {millis}");
            let world = World::moved(mover, policy, false).await;
            world.clock.advance(millis);
            world
                .land(WriteBatch::new().put(vacated(), restored()))
                .await;
            world.collect_at(millis).await;
            world.land(WriteBatch::new().delete(vacated())).await;
            world.collect_at(millis + 1).await;
            assert!(world.left_behind(), "{at}: reclaimed once it was cleared");
            assert_eq!(world.value(&vacated()).await, Some(owed()), "{at}");
            assert_eq!(world.value(&recorded()).await, None, "{at}: settled");
            world.collect_at(GRACE - 1).await;
            assert!(world.left_behind(), "{at}: reclaimed inside its grace");
            world.reclaims_at(GRACE + 1, &at).await;
        }
    }
}

/// (d): the mark is put there once the grace is over, from its first instant on. GC finishes what the
/// mark says was decided, and the record holds nothing for ever. The restored mark names no event, so
/// the key is not deleted with the fragment: it holds GC's observed mark for a late-write deadline.
#[tokio::test]
async fn d_the_mark_is_restored_after_the_grace() {
    for (mover, policy) in cases() {
        for millis in [GRACE, GRACE + 1, 10 * GRACE] {
            let at = format!("{mover:?} {policy:?} restored at {millis}");
            let world = World::moved(mover, policy, false).await;
            world.collect_at(millis).await;
            assert!(world.left_behind(), "{at}: kept under its damaged mark");
            world
                .land(WriteBatch::new().put(vacated(), restored()))
                .await;
            world.reclaims_at(millis, &at).await;
        }
    }
}
