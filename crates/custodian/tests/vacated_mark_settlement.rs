//! The fragment a committed move leaves behind keeps its whole reader grace, and is reclaimed after
//! it, however the pass that moved it ends (#1311).
//!
//! The mark a move leaves at the position it vacates is a legacy one, stamped when the move read its
//! clock, and so is the one an operator puts there in these legs. GC reclaims the fragment on that
//! stamp, but it does not delete the key on it (#1100): it leaves its own observed mark there, stamped
//! by the pass that reclaimed, and a later pass sweeps that once the late-write deadline
//! ([`LATE_WRITE`]) has passed since and the position is still empty. So "reclaimed" reads here: the
//! fragment is gone, the key holds the observed mark of that pass, and one pass a deadline later
//! leaves nothing. A mark with an event of its own, a mover's on a destination or a drain's, still
//! goes with its fragment.
//!
//! A committed repair or evacuation vacates a position whose `orphan:` mark nobody can read: the
//! store refuses to return it ([`ValueCeilingExceeded`]), or it does not decode ([`Damage`]). No
//! writer replaces such a mark, so the move leaves it, and an operator may put any other in its
//! place, or clear it, at any time after; one that is refused may even change just before the move
//! lands, since the move has no bytes to require. The move's own pass may stop in between. The legs,
//! each over both movers:
//!
//! * **(a)** the pass stops between the move's commit and the one that marks the position;
//! * **(b)** the mark is still unreadable when the pass ends, and is cleared or replaced later;
//! * **(c)** the mark stays unreadable: the move lands, and the mark and the fragment stay;
//! * **(d)** a second move takes the fragment back before anything has settled its mark;
//! * **(e)** at the end of (a), (b) and (d) the store holds exactly the rows the same calls leave
//!   over a mark that could be read;
//! * **(f)** a GC pass that reclaims what expired leases left overlaps the move's second commit;
//! * **(g)** a GC pass that settles such a position, or leaves one to the next pass, or keeps a
//!   fragment for one, does not answer that the store has converged;
//! * **(h)** what an earlier move recorded as owed there is itself damaged: one that does not decode
//!   is left, and one the store refuses to return holds the move;
//! * **(i)** the position is named again, by a record an older custodian, a removal or an upload
//!   left, and not by the placement;
//! * **(j)** a `reclaiming` mark takes the damaged one's place, just before the move lands among
//!   other times: a move cannot require what the store refuses to return
//!   (`restored_reclaiming_mark.rs` has the rest of #1326).
//!
//! No custodian older than that record may run on a store that may hold one. The legs that find what
//! one left there all the same pin extra care, not support for mixed versions.
//!
//! The store is in-memory redb behind a wrapper that refuses a value past the ceiling, whatever redb
//! itself answers. Every pass is a real [`reconcile_step`], polled by hand: its store pauses it just
//! before a commit, or before every call, so a leg places one pass's commits at every point of
//! another pass, with no timing in it.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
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
use wyrd_core::erasure;
use wyrd_core::metadata::{
    self as md, desired_dserver_key, encode_orphan_mark, inode_key, orphan_key, pending_key,
    ChunkMap, ChunkRef, EcScheme, InodeRecord, InodeState, OrphanMark,
};
use wyrd_core::multipart::{
    decode_part_record, decode_retire_obligation, mpu_key, part_key, PartNumber, UploadId,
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
    ChunkStore, CommitOutcome, CommitUnknownResult, DServerId, FragmentId, Health, MetadataStore,
    OversizedValue, Result as StoreResult, ScanPage, ValueCeilingExceeded, WriteBatch,
};

/// The value ceiling, spelled out so that a change to the shipped constant fails here.
const CEILING: usize = 100_000;
const _: () = assert!(CEILING == wyrd_traits::MAX_VALUE_BYTES);

/// When every case starts, and the first move lands.
const T0: u64 = 10_000_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// The late-write deadline (`gc::LATE_WRITE_DEADLINE_MILLIS`), stated here: how long GC keeps its
/// own observed mark at an empty position before it sweeps it (#1100).
const LATE_WRITE: u64 = 41_000;
/// One chunk of three fragments and four servers, each its own failure domain: the one free server
/// is where a move goes.
const SERVERS: [DServerId; 4] = [1, 2, 3, 4];
const HOME: [DServerId; 3] = [1, 2, 3];
const MOVED: [DServerId; 3] = [4, 2, 3];
/// The fragment that moves, off server 1.
const FRAG: FragmentId = FragmentId {
    chunk: 0x51,
    index: 0,
};

type Row = (Vec<u8>, Bytes);

// ─────────────────────────────── the store ───────────────────────────────

/// Where a pass's store pauses it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pauses {
    Never,
    BeforeCommits,
    BeforeCalls,
}

/// What becomes of a mover's pass once the commit that moves the fragment has landed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum After {
    /// It goes on.
    Healthy,
    /// Every store call it makes from then on fails.
    Stops,
    /// That commit answers that its outcome is unknown.
    CannotTell,
}

/// One pass's connection to the store every pass here shares: redb, but that a read which meets a
/// value past the ceiling is refused with the typed error, carrying the read's other rows.
struct Store {
    redb: Arc<RedbMetadataStore>,
    pauses: Pauses,
    after: After,
    /// The pass is a custodian's that does not know the settlement record: no commit of it deletes
    /// one.
    older: bool,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// Set at each pause, and taken by whoever steps the pass.
    paused: bool,
    /// The commit the pass is paused before.
    next: Option<WriteBatch>,
    /// Whether the move has landed, and the store no longer answers this pass.
    down: bool,
}

/// `rows` and their cursor, or the refusal of the read that met them.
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

impl Store {
    /// Pause here if this store pauses before such a call, and then fail it if it is down.
    async fn reached(&self, commit: Option<&WriteBatch>) -> StoreResult<()> {
        let pauses = match self.pauses {
            Pauses::Never => false,
            Pauses::BeforeCommits => commit.is_some(),
            Pauses::BeforeCalls => true,
        };
        if pauses {
            let mut again = false;
            poll_fn(|_| {
                if std::mem::replace(&mut again, true) {
                    return Poll::Ready(());
                }
                let mut seen = self.seen.lock().unwrap();
                seen.paused = true;
                seen.next = commit.cloned();
                Poll::Pending
            })
            .await;
        }
        if self.seen.lock().unwrap().down {
            return Err("the store is down".into());
        }
        Ok(())
    }
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.reached(None).await?;
        let found = self.redb.get(key).await?;
        let rows = found.map(|value| (key.to_vec(), value));
        let (rows, _) = refuse_oversized(rows.into_iter().collect(), None)?;
        Ok(rows.into_iter().next().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<Row>> {
        self.reached(None).await?;
        let rows = self.redb.scan(prefix).await?;
        refuse_oversized(rows, None).map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        self.reached(None).await?;
        let (rows, next) = self.redb.scan_page(prefix, after, limit).await?;
        refuse_oversized(rows, next)
    }

    async fn commit(&self, mut batch: WriteBatch) -> StoreResult<CommitOutcome> {
        self.reached(Some(&batch)).await?;
        if self.older {
            batch.deletes.retain(|key| *key != recorded());
        }
        let moves = puts(&batch, &inode_key(10));
        let answer = self.redb.commit(batch).await?;
        if moves && answer == CommitOutcome::Committed {
            match self.after {
                After::Healthy => {}
                After::Stops => self.seen.lock().unwrap().down = true,
                After::CannotTell => {
                    return Err(Box::new(CommitUnknownResult {
                        backend: "test",
                        code: None,
                        detail: "the commit landed and its answer was lost".to_owned(),
                        may_still_commit: false,
                    }))
                }
            }
        }
        Ok(answer)
    }
}

/// Whether `batch` writes a value at `key`.
fn puts(batch: &WriteBatch, key: &[u8]) -> bool {
    batch.puts.iter().any(|(put, _)| put == key)
}

/// Whether `batch` ends what the first move recorded as owed at the position it vacates.
fn settles(batch: &WriteBatch) -> bool {
    batch.deletes.contains(&recorded())
}

// ─────────────────────────────── the fleet ───────────────────────────────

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

// ─────────────────────────────── the passes ───────────────────────────────

/// Which committed move takes the fragment off a server.
#[derive(Clone, Copy, Debug)]
enum Mover {
    /// A repair of the chunk, the server being down.
    Repair,
    /// A drain of the server.
    Rebalance,
}

const MOVERS: [Mover; 2] = [Mover::Repair, Mover::Rebalance];

#[derive(Clone, Copy, Debug)]
enum Call {
    /// A mover's step, off a server.
    Move(Mover, DServerId),
    Gc(ExpiredPendingPolicy),
}

/// What a pass answered; an error is only that it was one.
type Answer = Option<Reconciled>;

/// A pass under way, polled one stretch at a time.
struct Pass {
    store: Arc<Store>,
    running: Pin<Box<dyn Future<Output = Answer>>>,
    answered: Option<Answer>,
}

impl Pass {
    /// Run on to the next pause, or to the end; whether the pass is still under way.
    async fn step(&mut self) -> bool {
        if self.answered.is_none() {
            self.answered = poll_fn(|cx| match self.running.as_mut().poll(cx) {
                Poll::Ready(answer) => Poll::Ready(Some(answer)),
                Poll::Pending => {
                    let paused = std::mem::take(&mut self.store.seen.lock().unwrap().paused);
                    if paused {
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                }
            })
            .await;
        }
        self.answered.is_none()
    }

    /// Run on until the pass is paused before a commit that writes a value at `key`; whether there
    /// is one before it ends.
    async fn up_to(&mut self, key: &[u8]) -> bool {
        while self.step().await {
            if self.commits(|next| puts(next, key)) {
                return true;
            }
        }
        false
    }

    /// Whether the pass is paused before such a commit.
    fn commits(&self, such: impl FnOnce(&WriteBatch) -> bool) -> bool {
        self.store
            .seen
            .lock()
            .unwrap()
            .next
            .as_ref()
            .is_some_and(such)
    }

    async fn finish(&mut self) -> Answer {
        while self.step().await {}
        self.answered.expect("it ended")
    }
}

/// One store, one fleet and one clock, which every pass of a case shares.
struct World {
    redb: Arc<RedbMetadataStore>,
    disks: Disks,
    clock: ManualClock,
}

fn legacy(millis: u64) -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(millis))
}

/// GC's own decision to reclaim, taken long ago: finished with no look at its age.
fn reclaiming() -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(1_000).into_reclaiming())
}

/// The mark a GC pass at `millis` leaves where it reclaimed a fragment under a legacy mark, or under
/// the `reclaiming` mark made of one (#1100), spelled out: a persisted format.
fn observed(millis: u64) -> Bytes {
    Bytes::from(format!(
        r#"{{"orphaned_at_millis":{millis},"event":"gc-observed"}}"#
    ))
}

/// The key of the mark at the position the first move vacates.
fn vacated() -> Vec<u8> {
    orphan_key(1, FRAG)
}

/// Why nobody can read the mark at the position the first move vacates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Damage {
    /// The store refuses to return it, so the move cannot require its bytes.
    Refused,
    /// It is none of the shapes a mark has. The move requires its bytes.
    Undecodable,
}

const DAMAGES: [Damage; 2] = [Damage::Refused, Damage::Undecodable];

impl Damage {
    fn mark(self) -> Bytes {
        match self {
            // One byte past the ceiling, and no mark either.
            Self::Refused => Bytes::from(vec![b'x'; CEILING + 1]),
            Self::Undecodable => Bytes::from("no mark"),
        }
    }
}

/// When another writer changes the damaged mark: just before the move's commit, or just after it,
/// before the move's pass makes another call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Changes {
    Before,
    After,
}

/// Every way a damaged mark changes under a move that lands: a move loses to a change of the bytes
/// it requires.
const CHANGED: [(Damage, Changes); 3] = [
    (Damage::Refused, Changes::Before),
    (Damage::Refused, Changes::After),
    (Damage::Undecodable, Changes::After),
];

/// The key of what the first move records as owed at the position it vacates, spelled out: a
/// persisted format.
fn recorded() -> Vec<u8> {
    format!("vacated:1:{}:{}", FRAG.chunk, FRAG.index).into_bytes()
}

/// What another writer does to the damaged mark: put one there whose grace ran out long ago, or
/// clear it.
fn changes() -> [(&'static str, WriteBatch); 2] {
    [
        ("replaced", WriteBatch::new().put(vacated(), legacy(1_000))),
        ("cleared", WriteBatch::new().delete(vacated())),
    ]
}

/// The expired-lease policies a case runs under: the deployed one, and the one that reclaims, over
/// a chunk that still holds an expired lease.
const POLICIES: [ExpiredPendingPolicy; 2] =
    [ExpiredPendingPolicy::Defer, ExpiredPendingPolicy::Reclaim];

impl World {
    /// The committed chunk at [`HOME`], `mark` at the position a move will vacate, and under
    /// [`ExpiredPendingPolicy::Reclaim`] an expired lease on the chunk. The orphan-identity gate is
    /// open.
    async fn over(mark: Bytes, policy: ExpiredPendingPolicy) -> Self {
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
        let mut rows = WriteBatch::new()
            .put(inode_key(10), md::encode(&record))
            .put(MARKER_KEY.to_vec(), Bytes::from(marker.encode()))
            .put(vacated(), mark);
        if policy == ExpiredPendingPolicy::Reclaim {
            let entry = md::PendingEntry {
                lease_expiry_millis: 1_000,
                owner: None,
                staged: None,
            };
            rows = rows.put(pending_key(FRAG.chunk), md::encode(&entry));
        }
        let world = Self {
            redb: Arc::new(RedbMetadataStore::in_memory().unwrap()),
            disks: Arc::new(Mutex::new(disks)),
            clock: ManualClock::new(T0),
        };
        world.land(rows).await;
        world
    }

    /// Another writer's `batch`, or a case's own.
    async fn land(&self, batch: WriteBatch) {
        let landed = self.redb.commit(batch).await.unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
    }

    /// Ask for the move `mover` makes off server `off`: a queued repair, or a drain, which takes
    /// the place of any other.
    async fn ask(&self, mover: Mover, off: DServerId) {
        let batch = match mover {
            Mover::Repair => {
                WriteBatch::new().put(repair_key(FRAG.chunk), Bytes::from_static(b"1"))
            }
            Mover::Rebalance => {
                WriteBatch::new().put(desired_dserver_key(off), Bytes::from_static(b"draining"))
            }
        };
        let others = SERVERS.into_iter().filter(|&id| id != off);
        let batch = others.fold(batch, |batch, id| batch.delete(desired_dserver_key(id)));
        self.land(batch).await;
    }

    /// `call`, not yet begun.
    fn pass(&self, call: Call, pauses: Pauses, after: After) -> Pass {
        self.pass_of(call, pauses, after, false)
    }

    /// `call`, not yet begun, by a custodian that is `older` than the settlement record or is not.
    fn pass_of(&self, call: Call, pauses: Pauses, after: After, older: bool) -> Pass {
        let store = Arc::new(Store {
            redb: self.redb.clone(),
            pauses,
            after,
            older,
            seen: Mutex::default(),
        });
        let (meta, disks, clock) = (store.clone(), self.disks.clone(), self.clock.clone());
        let running = Box::pin(async move {
            let coord = MemCoordination::new();
            let custodian = Custodian::elect(&coord, "zone-vacated-marks")
                .await
                .unwrap();
            let mut zone = FencedZone::new();
            zone.install(custodian.leadership());

            let down = match call {
                Call::Move(Mover::Repair, off) => Some(off),
                _ => None,
            };
            let servers: Vec<Server> = SERVERS
                .into_iter()
                .filter(|&id| Some(id) != down)
                .map(|id| Server {
                    id,
                    disks: disks.clone(),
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
            let now = clock.now_millis();
            let answer = match call {
                Call::Move(Mover::Repair, _) => {
                    let ctx = ReconstructionContext {
                        meta: &*meta,
                        fleet: &fleet,
                        topology: &topology,
                        unreachable: &[],
                        clock: &clock,
                        staged_write_window_millis: W_WRITE_MILLIS,
                        operator_fleet_size: SERVERS.len(),
                        tombstone: Tombstone::Retain,
                    };
                    reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, now).await
                }
                Call::Move(Mover::Rebalance, _) => {
                    let ctx = RebalanceContext {
                        meta: &*meta,
                        fleet: &fleet,
                        topology: &topology,
                        clock: &clock,
                        write_window_millis: W_WRITE_MILLIS,
                    };
                    reconcile_step(&zone, &custodian, None, None, None, Some(&ctx), None, now).await
                }
                Call::Gc(expired_pending) => {
                    let ctx = GcContext {
                        meta: &*meta,
                        fleet: &fleet,
                        grace_window_millis: GRACE,
                        expired_pending,
                        observation_clock: None,
                        profile: wyrd_core::multipart::Budget::shipped(),
                    };
                    reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now).await
                }
            };
            answer.ok()
        });
        Pass {
            store,
            running,
            answered: None,
        }
    }

    /// `call`, over a healthy store and alone.
    async fn run(&self, call: Call) -> Answer {
        self.pass(call, Pauses::Never, After::Healthy)
            .finish()
            .await
    }

    /// The first move, off server 1, with `change` landing where `changes` says, and then what
    /// `after` says; the pass, paused before its next commit if it goes on to one.
    async fn first_move(
        &self,
        mover: Mover,
        (changes, change): (Changes, WriteBatch),
        after: After,
    ) -> Pass {
        self.ask(mover, 1).await;
        let mut pass = self.pass(Call::Move(mover, 1), Pauses::BeforeCalls, after);
        assert!(pass.up_to(&inode_key(10)).await, "the move is made");
        if changes == Changes::Before {
            self.land(change.clone()).await;
        }
        let mut under_way = pass.step().await;
        assert_eq!(self.placement().await, MOVED, "the move has landed");
        if changes == Changes::After {
            self.land(change).await;
        }
        while under_way && !pass.commits(|_| true) {
            under_way = pass.step().await;
        }
        pass
    }

    /// Two GC passes at `millis` after the first move.
    async fn collect_at(&self, millis: u64, policy: ExpiredPendingPolicy) {
        let now = self.clock.now_millis();
        self.clock.advance(T0 + millis - now);
        for _ in 0..2 {
            let answer = self.run(Call::Gc(policy)).await;
            assert!(answer.is_some(), "a GC pass over a healthy store answers");
        }
    }

    /// The fragment the first move left behind is there, or is not.
    fn left_behind(&self) -> bool {
        self.disks.lock().unwrap()[&1].contains_key(&FRAG)
    }

    /// The value at `key` as redb holds it. It returns none past the ceiling, but it compares them:
    /// a commit that requires the one [`Damage::Refused`] plants, and writes nothing, lands only
    /// over exactly those bytes.
    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        let fault = match self.redb.get(key).await {
            Ok(found) => return found,
            Err(fault) => fault,
        };
        assert!(fault.is::<ValueCeilingExceeded>(), "{fault}");
        let planted = Damage::Refused.mark();
        let required = WriteBatch::new().require(key.to_vec(), planted.clone());
        let compared = self.redb.commit(required).await.unwrap();
        assert_eq!(compared, CommitOutcome::Committed, "other bytes: {fault}");
        Some(planted)
    }

    /// Where the object's one chunk is placed.
    async fn placement(&self) -> Vec<DServerId> {
        let record = self.value(&inode_key(10)).await.expect("the object");
        let record: InodeRecord = md::decode(&record).unwrap();
        record.chunk_map.as_flat().unwrap()[0].placement.clone()
    }

    /// Every row the store holds.
    async fn rows(&self) -> BTreeMap<String, String> {
        let (rows, more) = self.redb.scan_page(b"", None, 1_000).await.unwrap();
        assert!(more.is_none(), "a case's rows fit one page");
        let text = |bytes: &[u8]| bytes.escape_ascii().to_string();
        rows.iter().map(|(k, v)| (text(k), text(v))).collect()
    }

    /// The fragment keeps its grace from the first move to the last millisecond, and is gone after.
    /// Its mark was a legacy one, so the pass that reclaimed it leaves its observed mark there, and
    /// that goes a late-write deadline later (#1100). What is left is every row the same move leaves,
    /// and no other.
    async fn keeps_its_grace(&self, mover: Mover, policy: ExpiredPendingPolicy, at: &str) {
        self.collect_at(GRACE - 1, policy).await;
        assert!(self.left_behind(), "{at}: reclaimed inside its grace");
        self.collect_at(GRACE + 1, policy).await;
        assert!(!self.left_behind(), "{at}: never reclaimed");
        let mark = self.value(&vacated()).await;
        assert_eq!(mark, Some(observed(T0 + GRACE + 1)), "{at}: its mark");
        self.is_as_over_a_readable_mark(&[(mover, 1)], policy, at)
            .await;
        assert_eq!(self.value(&vacated()).await, None, "{at}: its mark stays");
    }

    /// The store holds the rows `moves` and a collection leave over a mark that could be read, once
    /// each has been collected again a late-write deadline later. Only then, because a pass stamps
    /// the observed mark it leaves where it reclaimed under a legacy one (#1100), and the two stores
    /// were not collected at the same times before this: by then every such mark has been swept, in
    /// both. The clock is left that deadline on.
    async fn is_as_over_a_readable_mark(
        &self,
        moves: &[(Mover, DServerId)],
        policy: ExpiredPendingPolicy,
        at: &str,
    ) {
        let readable = Self::over(legacy(1_000), policy).await;
        for &(mover, off) in moves {
            readable.ask(mover, off).await;
            let answer = readable.run(Call::Move(mover, off)).await;
            assert_eq!(answer, Some(Reconciled::Changed), "the move is made");
        }
        let now = self.clock.now_millis();
        readable.collect_at(now - T0, policy).await;
        readable.collect_at(now - T0 + LATE_WRITE, policy).await;
        self.collect_at(now - T0 + LATE_WRITE, policy).await;
        assert_eq!(self.placement().await, readable.placement().await, "{at}");
        assert_eq!(self.rows().await, readable.rows().await, "{at}: the rows");
    }
}

// ─────────────────────────────── (a) and (b) ───────────────────────────────

/// The cases of a leg: each mover, over each damaged mark, under each policy.
fn cases() -> impl Iterator<Item = (Mover, Damage, ExpiredPendingPolicy)> {
    let marks = MOVERS.into_iter().flat_map(|a| DAMAGES.map(|b| (a, b)));
    marks.flat_map(|(mover, damage)| POLICIES.map(|policy| (mover, damage, policy)))
}

/// (a), (e): the damaged mark is replaced or cleared as the move lands, and the pass then stops, or
/// cannot tell that the move landed. Whatever pass comes next, the fragment left behind keeps its
/// whole grace and is reclaimed after it.
#[tokio::test]
async fn a_pass_stops_between_the_move_and_its_mark() {
    for (mover, damage, policy) in cases() {
        let changed = CHANGED.into_iter().filter(|(of, _)| *of == damage);
        for ((_, when), (how, change)) in changed.flat_map(|a| changes().map(|b| (a, b))) {
            for after in [After::Stops, After::CannotTell] {
                for again in [false, true] {
                    let at =
                        format!("{mover:?} {damage:?} {policy:?} {after:?} {when:?} {how} {again}");
                    let world = World::over(damage.mark(), policy).await;
                    let change = (when, change.clone());
                    let mut pass = world.first_move(mover, change, after).await;
                    pass.finish().await;
                    if again {
                        world.run(Call::Move(mover, 1)).await;
                    }
                    world.collect_at(0, policy).await;
                    world.keeps_its_grace(mover, policy, &at).await;
                }
            }
        }
    }
}

/// (b), (e): the mark is still unreadable when the pass ends, and GC passes run over it so. Cleared
/// or replaced inside the grace, it changes nothing: the fragment keeps the rest of it. After the
/// grace, the fragment is there until the mark changes, and then goes; the pass that takes it leaves
/// its observed mark, which goes a late-write deadline later (#1100).
#[tokio::test]
async fn b_the_mark_changes_after_the_pass() {
    for (mover, damage, policy) in cases() {
        for (how, change) in changes() {
            for changed_at in [0, 1, GRACE / 2, 10 * GRACE] {
                let at = format!("{mover:?} {damage:?} {policy:?} {how} at {changed_at}");
                let world = World::over(damage.mark(), policy).await;
                world.ask(mover, 1).await;
                let moved = world.run(Call::Move(mover, 1)).await;
                assert_eq!(moved, Some(Reconciled::Changed), "{at}: the move is made");
                assert_eq!(world.placement().await, MOVED, "{at}");

                world.collect_at(changed_at, policy).await;
                assert!(world.left_behind(), "{at}: kept under its damaged mark");
                world.land(change.clone()).await;
                if changed_at < GRACE {
                    world.collect_at(changed_at, policy).await;
                    world.keeps_its_grace(mover, policy, &at).await;
                    continue;
                }
                world.collect_at(changed_at + 1, policy).await;
                assert!(!world.left_behind(), "{at}: never reclaimed");
                let mark = world.value(&vacated()).await;
                assert_eq!(mark, Some(observed(T0 + changed_at + 1)), "{at}");
                world
                    .is_as_over_a_readable_mark(&[(mover, 1)], policy, &at)
                    .await;
                assert_eq!(world.value(&vacated()).await, None, "{at}");
            }
        }
    }
}

// ─────────────────────────────── (c) ───────────────────────────────

/// Every event a pass emitted, its fields by name.
#[derive(Clone, Default)]
struct Audit(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Audit {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

impl World {
    /// `call`, over a healthy store and alone, and every event it emitted.
    async fn audited(&self, call: Call) -> (Answer, Vec<BTreeMap<String, String>>) {
        // An enabled default for the whole process, so no callsite is first met with none and
        // disabled for every later test.
        static ENABLED: Once = Once::new();
        ENABLED.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        let audit = Audit::default();
        let seam = tracing_subscriber::registry().with(audit.clone());
        let answer = self.run(call).with_subscriber(seam).await;
        let events = std::mem::take(&mut *audit.0.lock().unwrap());
        (answer, events)
    }
}

/// The key in the `field` of each event under `action`.
fn named(events: &[BTreeMap<String, String>], action: &str, field: &str) -> Vec<String> {
    let of = |event: &&BTreeMap<_, _>| event.get("action").is_some_and(|name| name == action);
    let keys = events.iter().filter(of).map(|event| event[field].clone());
    keys.collect()
}

/// `key` as an event names it.
fn text(key: Vec<u8>) -> String {
    String::from_utf8(key).unwrap()
}

/// (c): the mark stays unreadable. The move still lands; the mark is left byte for byte, and the
/// fragment is kept, however long that lasts. The move names a mark the store refused, and every GC
/// pass names either as it reads the ledger. GC certifies the store as it would over any mark nobody
/// can read.
#[tokio::test]
async fn c_the_mark_stays_unreadable() {
    let mark = || text(vacated());
    for (mover, damage, policy) in cases() {
        let at = format!("{mover:?} {damage:?} {policy:?}");
        let world = World::over(damage.mark(), policy).await;
        world.ask(mover, 1).await;
        let (moved, events) = world.audited(Call::Move(mover, 1)).await;

        assert_eq!(moved, Some(Reconciled::Changed), "{at}");
        assert_eq!(world.placement().await, MOVED, "{at}");
        let names = named(&events, "unreadable-vacated-mark", "mark");
        let refused = usize::from(damage == Damage::Refused);
        assert_eq!(names, vec![mark(); refused], "{at}");

        for millis in [0, GRACE - 1, GRACE + 1, 100 * GRACE] {
            world.clock.advance(T0 + millis - world.clock.now_millis());
            for _ in 0..2 {
                let (answer, events) = world.audited(Call::Gc(policy)).await;
                assert_eq!(answer, Some(Reconciled::Satisfied), "{at} {millis}");
                let names = named(&events, "unreadable-orphan-mark", "mark");
                assert_eq!(names, [mark()], "{at} {millis}");
            }
            assert!(world.left_behind(), "{at} {millis}");
            let left = world.value(&vacated()).await;
            assert_eq!(left, Some(damage.mark()), "{at} {millis}");
        }
    }
}

// ─────────────────────────────── (d) ───────────────────────────────

impl World {
    /// The first move stopped before it marked the position, the mark cleared: what the second move
    /// takes the fragment back over. The store is the same whatever the damage had been.
    async fn stopped(first: Mover, policy: ExpiredPendingPolicy) -> Self {
        let world = Self::over(Damage::Refused.mark(), policy).await;
        let clear = (Changes::Before, WriteBatch::new().delete(vacated()));
        let mut pass = world.first_move(first, clear, After::Stops).await;
        pass.finish().await;
        world
    }

    /// The fragment is back on server 1, and stays there under no mark, past the grace and well
    /// past it. The copy the second move left on server 4 is reclaimed meanwhile, and the observed
    /// mark that leaves (#1100) is swept before the rows are compared.
    async fn stays_back(
        &self,
        moves: [(Mover, DServerId); 2],
        policy: ExpiredPendingPolicy,
        at: &str,
    ) {
        for millis in [0, GRACE - 1, GRACE + 1, 10 * GRACE] {
            self.collect_at(millis, policy).await;
            assert_eq!(self.placement().await, HOME, "{at}");
            assert!(self.left_behind(), "{at}: a named fragment was deleted");
            let mark = self.value(&vacated()).await;
            assert_eq!(mark, None, "{at}: a named position is marked");
        }
        self.is_as_over_a_readable_mark(&moves, policy, at).await;
    }
}

/// (d), (e): the second move and a GC pass, in every order of the pass's store calls and the move's
/// commits. The move plans either as the pass begins or once its first commit is due; if the pass
/// settles the position in between, the move loses its first commit and is made by its next pass.
#[tokio::test]
async fn d_a_second_move_overlaps_a_gc_pass() {
    let policy = ExpiredPendingPolicy::Defer;
    for (first, second) in MOVERS.into_iter().flat_map(|a| MOVERS.map(|b| (a, b))) {
        for planned_early in [true, false] {
            let (mut premarked, mut lost) = (0, 0);
            // The move's first commit lands before the pass's `n`th call, and its second before the
            // `m`th: past the last call, after the pass.
            'n: for n in 0.. {
                for m in n.. {
                    let at = format!("{first:?} {second:?} {planned_early} {n} {m}");
                    let world = World::stopped(first, policy).await;
                    world.ask(second, 4).await;
                    let call = Call::Move(second, 4);
                    let mut moving = world.pass(call, Pauses::BeforeCommits, After::Healthy);
                    let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                    if planned_early {
                        assert!(moving.up_to(&vacated()).await, "{at}: it marks its way");
                    }
                    let mut under_way = true;
                    for _ in 0..n {
                        under_way = gc.step().await;
                    }
                    if !planned_early {
                        assert!(moving.up_to(&vacated()).await, "{at}: it marks its way");
                    }
                    let before = under_way;
                    if moving.up_to(&inode_key(10)).await {
                        premarked += 1;
                    } else {
                        lost += 1;
                    }
                    for _ in n..m {
                        under_way = gc.step().await;
                    }
                    moving.finish().await;
                    gc.finish().await;
                    if world.placement().await != HOME {
                        world.run(call).await;
                    }
                    world
                        .stays_back([(first, 1), (second, 4)], policy, &at)
                        .await;
                    match (before, under_way) {
                        (false, _) => break 'n,
                        (true, false) => break,
                        (true, true) => {}
                    }
                }
            }
            assert!(premarked > 0, "{first:?} {second:?}: the move goes on");
            // Only a store that settles the position in the pass can make a move planned before it
            // lose; nothing can make one planned after it lose.
            assert!(planned_early || lost == 0, "{first:?} {second:?}: {lost}");
        }
    }
}

/// (d), once the first move's grace is over: the second move's two commits land before every pair of
/// a GC pass's store calls, by this custodian and by one older than the settlement record, which
/// leaves the record standing. What the pass knows of the placement is older than that move, and the
/// mark it writes from the record is past its grace as it writes it, so it reclaims nothing under a
/// mark of its own: the fragment is named again, and no pass deletes it. (The older mover can leave
/// that mark on the named position, which is one reason no such custodian may run beside this one.)
///
/// Under [`ExpiredPendingPolicy::Reclaim`] the same overlap can meet #1314, whoever makes the move.
#[tokio::test]
async fn d_a_move_back_past_the_grace_overlaps_a_gc_pass() {
    let policy = ExpiredPendingPolicy::Defer;
    let moves = MOVERS.into_iter().flat_map(|a| MOVERS.map(|b| (a, b)));
    for ((first, second), older) in moves.flat_map(|both| [false, true].map(|old| (both, old))) {
        let (mut calls, mut landed) = (0, 0);
        'n: for n in 0.. {
            for m in n.. {
                let at = format!("{first:?} {second:?}, older {older}, before calls {n} and {m}");
                let world = World::stopped(first, policy).await;
                world.clock.advance(GRACE + 1);
                world.ask(second, 4).await;
                let call = Call::Move(second, 4);
                let mut moving = world.pass_of(call, Pauses::BeforeCommits, After::Healthy, older);
                let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                let mut under_way = true;
                for _ in 0..n {
                    under_way = gc.step().await;
                }
                let before = under_way;
                moving.up_to(&inode_key(10)).await;
                for _ in n..m {
                    under_way = gc.step().await;
                }
                moving.finish().await;
                gc.finish().await;

                // Where the move has not landed, the grace of what the first one left is over.
                let named = world.placement().await == HOME;
                landed += usize::from(named);
                assert!(
                    !named || world.left_behind(),
                    "{at}: a named fragment is gone"
                );
                world.collect_at(10 * GRACE, policy).await;
                assert!(!named || world.left_behind(), "{at}: gone in a later pass");
                match (before, under_way) {
                    (false, _) => break 'n,
                    (true, false) => break,
                    (true, true) => {}
                }
            }
            calls += 1;
        }
        assert!(calls > 5, "a GC pass makes more store calls than {calls}");
        assert!(
            landed > 0,
            "{first:?} {second:?}, older {older}: it moves back"
        );
    }
}

/// (d), (e): the second move and whole GC passes one after the other, under both policies.
#[tokio::test]
async fn d_a_second_move_and_a_gc_pass_in_turn() {
    for (first, second) in MOVERS.into_iter().flat_map(|a| MOVERS.map(|b| (a, b))) {
        for policy in POLICIES {
            for collected in [false, true] {
                let at = format!("{first:?} {second:?} {policy:?} {collected}");
                let world = World::stopped(first, policy).await;
                if collected {
                    world.collect_at(0, policy).await;
                }
                world.ask(second, 4).await;
                let moved = world.run(Call::Move(second, 4)).await;
                assert_eq!(moved, Some(Reconciled::Changed), "{at}: the move is made");
                world
                    .stays_back([(first, 1), (second, 4)], policy, &at)
                    .await;
            }
        }
    }
}

/// The second move stops after it has marked the position and before it lands. The fragment is under
/// that mark now, no younger than the first move: it keeps its grace, and is reclaimed after it.
#[tokio::test]
async fn d_a_second_move_stops_before_it_lands() {
    const LATER: u64 = 10;
    for (first, second) in MOVERS.into_iter().flat_map(|a| MOVERS.map(|b| (a, b))) {
        for policy in POLICIES {
            let at = format!("{first:?} {second:?} {policy:?}");
            let world = World::stopped(first, policy).await;
            world.clock.advance(LATER);
            world.ask(second, 4).await;
            let call = Call::Move(second, 4);
            let mut moving = world.pass(call, Pauses::BeforeCommits, After::Healthy);
            assert!(moving.up_to(&inode_key(10)).await, "{at}: it marks its way");
            drop(moving);

            world.collect_at(GRACE + LATER - 1, policy).await;
            assert!(world.left_behind(), "{at}: reclaimed inside its grace");
            world.collect_at(GRACE + LATER, policy).await;
            assert!(!world.left_behind(), "{at}: never reclaimed");
            assert_eq!(world.value(&vacated()).await, None, "{at}: its mark stays");
        }
    }
}

// ─────────────────────────────── (f) ───────────────────────────────

/// (f): the chunk still holds an expired lease, and GC reclaims what one left. The mark is cleared
/// or replaced as the move lands, a GC pass then starts, and the move's second commit, the one that
/// marks the position, lands just before each of the pass's store calls in turn, and after the last.
#[tokio::test]
async fn f_a_gc_pass_overlaps_the_moves_second_commit() {
    let moves = MOVERS.into_iter().flat_map(|a| CHANGED.map(|b| (a, b)));
    let moves = moves.flat_map(|(mover, how)| POLICIES.map(|policy| (mover, how, policy)));
    for (mover, (damage, when), policy) in moves {
        for (how, change) in changes() {
            let mut calls = 0;
            loop {
                let at =
                    format!("{policy:?} {mover:?} {damage:?} {how} {when:?} before call {calls}");
                let world = World::over(damage.mark(), policy).await;
                let change = (when, change.clone());
                let mut moving = world.first_move(mover, change, After::Healthy).await;
                assert!(
                    moving.commits(|next| puts(next, &vacated())),
                    "{at}: the move marks the position in a second commit"
                );

                let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                let mut under_way = true;
                for _ in 0..=calls {
                    under_way = gc.step().await;
                }
                moving.finish().await;
                gc.finish().await;

                assert!(world.left_behind(), "{at}: reclaimed by that very pass");
                world.collect_at(0, policy).await;
                world.keeps_its_grace(mover, policy, &at).await;
                if !under_way {
                    break;
                }
                calls += 1;
            }
            assert!(calls > 5, "a GC pass makes more store calls than {calls}");
        }
    }
}

/// (f), again with the other writer at work during the pass: the mark it finds when the pass begins,
/// damaged or already changed once, changes just before the pass's `n`th store call, and the move's
/// second commit, where it still has one to make, comes just before the `m`th. So the pass may meet
/// one mark in its reading of the ledger, another where it settles the position, and a third where
/// it would delete.
#[tokio::test]
async fn f_the_mark_changes_during_a_gc_pass() {
    let [(_, replace), (_, clear)] = changes();
    let reclaim = WriteBatch::new().put(vacated(), reclaiming());
    let nothing = WriteBatch::new();
    let mut cases = Vec::new();
    // Each writer changes the mark it saw, and no other.
    for damage in DAMAGES {
        for (how, change) in changes()
            .into_iter()
            .chain([("reclaiming", reclaim.clone())])
        {
            let then = change.require(vacated(), damage.mark());
            cases.push((damage, format!("then {how}"), nothing.clone(), then));
        }
    }
    let replaced_then = clear.clone().require(vacated(), legacy(1_000));
    let cleared_then = replace.clone().require_absent(vacated());
    let replaced_reclaimed = reclaim.clone().require(vacated(), legacy(1_000));
    let cleared_reclaimed = reclaim.require_absent(vacated());
    for (how, first, then) in [
        ("replaced, then cleared", replace.clone(), replaced_then),
        ("cleared, then replaced", clear.clone(), cleared_then),
        ("replaced, then reclaiming", replace, replaced_reclaimed),
        ("cleared, then reclaiming", clear, cleared_reclaimed),
    ] {
        cases.push((Damage::Refused, how.to_owned(), first, then));
    }
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        for (damage, how, first, then) in &cases {
            'n: for n in 1.. {
                for m in n.. {
                    let at = format!("{policy:?} {mover:?} {damage:?}, {how} before {n} and {m}");
                    let world = World::over(damage.mark(), policy).await;
                    let change = (Changes::Before, first.clone());
                    let mut moving = world.first_move(mover, change, After::Healthy).await;
                    let ended = moving.answered.is_some();
                    let changed = !(first.puts.is_empty() && first.deletes.is_empty());
                    assert_eq!(ended, !changed, "{at}: the move marks what it can read");

                    let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                    let mut under_way = true;
                    for _ in 0..n {
                        under_way = gc.step().await;
                    }
                    let before = under_way;
                    world.redb.commit(then.clone()).await.unwrap();
                    for _ in n..m {
                        under_way = gc.step().await;
                    }
                    moving.finish().await;
                    gc.finish().await;

                    assert!(world.left_behind(), "{at}: reclaimed by that very pass");
                    world.collect_at(0, policy).await;
                    world.keeps_its_grace(mover, policy, &at).await;
                    match (before, under_way && !ended) {
                        (false, _) => break 'n,
                        (true, false) => break,
                        (true, true) => {}
                    }
                }
            }
        }
    }
}

/// (f): the mark there needs no replacing, being as young as the move, or younger, or `reclaiming`;
/// and another writer clears it before the position is settled: just before the move's own second
/// commit, or before each store call of a GC pass for as long as what is owed still stands. That does
/// not go with the mark: the fragment still gets one, keeps its grace and is reclaimed, though the
/// pass had read the mark it could finish a reclaim by. Beside a `reclaiming` mark what is owed stands
/// to the end of the move's pass and of GC's, which have no such commit inside the grace.
#[tokio::test]
async fn f_a_mark_is_cleared_as_the_position_is_settled() {
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        for left in [legacy(T0), legacy(T0 + 1), reclaiming()] {
            let held = left == reclaiming();
            let mut calls = 0;
            // The move's own commit first, and then a GC pass where the move's pass has stopped.
            for before in std::iter::once(None).chain((0..).map(Some)) {
                let at = format!("{mover:?} {policy:?} {left:?} before GC's call {before:?}");
                let world = World::over(Damage::Refused.mark(), policy).await;
                let put = (
                    Changes::Before,
                    WriteBatch::new().put(vacated(), left.clone()),
                );
                let after = before.map_or(After::Healthy, |_| After::Stops);
                let mut pass = world.first_move(mover, put, after).await;
                if let Some(call) = before {
                    pass.finish().await;
                    pass = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                    for _ in 0..=call {
                        pass.step().await;
                    }
                    let stands = world.value(&recorded()).await.is_some();
                    assert!(stands || !held, "{at}: settled inside the grace");
                    if !stands || pass.answered.is_some() {
                        break;
                    }
                    calls += 1;
                } else if held {
                    let stands = world.value(&recorded()).await.is_some();
                    assert!(stands && pass.answered.is_some(), "{at}: left to GC");
                } else {
                    assert!(pass.commits(settles), "{at}: it settles the position");
                }
                let clear = WriteBatch::new().delete(vacated());
                world.land(clear.require(vacated(), left.clone())).await;
                pass.finish().await;

                assert!(world.left_behind(), "{at}: reclaimed by that very pass");
                world.collect_at(0, policy).await;
                world.keeps_its_grace(mover, policy, &at).await;
            }
            assert!(calls > 5, "a GC pass settles before its call {calls}");
        }
    }
}

/// (f), once the grace is over: a GC pass settles the position beside a `reclaiming` mark, and
/// another writer clears that mark just before each of the pass's store calls, for as long as what is
/// owed still stands. The commit that ends it requires the mark, so it never leaves the fragment with
/// neither, which nothing would ever reclaim: a later pass finds what is owed, and the fragment goes.
/// The mark it goes under is the legacy one that pass writes from the record, so the key then holds
/// the pass's observed mark, and is empty a late-write deadline later (#1100).
#[tokio::test]
async fn f_a_reclaiming_mark_is_cleared_as_gc_settles_past_the_grace() {
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        let mut settling = false;
        for call in 0.. {
            let at = format!("{mover:?} {policy:?} before GC's call {call}");
            let world = World::over(Damage::Refused.mark(), policy).await;
            let put = WriteBatch::new().put(vacated(), reclaiming());
            let put = (Changes::Before, put);
            let mut pass = world.first_move(mover, put, After::Healthy).await;
            pass.finish().await;
            world.clock.advance(GRACE);
            pass = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
            for _ in 0..=call {
                pass.step().await;
            }
            if world.value(&recorded()).await.is_none() {
                break;
            }
            assert!(pass.answered.is_none(), "{at}: it settles the position");
            settling |= pass.commits(settles);
            let clear = WriteBatch::new().delete(vacated());
            world.land(clear.require(vacated(), reclaiming())).await;
            pass.finish().await;

            world.collect_at(GRACE, policy).await;
            assert!(!world.left_behind(), "{at}: never reclaimed");
            let mark = world.value(&vacated()).await;
            assert_eq!(mark, Some(observed(T0 + GRACE)), "{at}: its mark");
            assert_eq!(world.value(&recorded()).await, None, "{at}: the record");
            world
                .is_as_over_a_readable_mark(&[(mover, 1)], policy, &at)
                .await;
            assert_eq!(world.value(&vacated()).await, None, "{at}: its mark stays");
        }
        assert!(settling, "{mover:?} {policy:?}: just before that commit");
    }
}

/// (f): what is owed still stands where a GC pass would delete by what it read in the ledger: no mark
/// there, over an expired lease, or a `reclaiming` one. Over no mark that is because the pass cannot
/// settle the position, for another writer changes the mark there just before the commit that would,
/// and puts it back just after; beside a `reclaiming` one the pass does not try inside the grace. The
/// move's own second commit, which ends the record and leaves a fresh mark, lands just before each of
/// the pass's later calls in turn, the `reclaiming` mark having been cleared for it. Whichever of the
/// pass's reads fall before it, one of them finds what keeps the fragment.
#[tokio::test]
async fn f_the_move_settles_the_position_as_a_gc_pass_would_delete() {
    let to = |mark: &Option<Bytes>| match mark {
        Some(mark) => WriteBatch::new().put(vacated(), mark.clone()),
        None => WriteBatch::new().delete(vacated()),
    };
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        for read in [None, Some(reclaiming())] {
            let mut calls = 0;
            loop {
                let at = format!("{mover:?} {policy:?} {read:?} before later call {calls}");
                let world = World::over(Damage::Refused.mark(), policy).await;
                let first = (Changes::Before, to(&None));
                let mut moving = world.first_move(mover, first, After::Healthy).await;
                assert!(moving.commits(settles), "{at}: it has yet to settle");

                let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                if read.is_none() {
                    while gc.step().await && !gc.commits(settles) {}
                    assert!(gc.commits(settles), "{at}: the pass would settle it");
                    world.land(to(&Some(legacy(1_000)))).await;
                    gc.step().await;
                }
                world.land(to(&read)).await;
                let mut under_way = gc.answered.is_none();
                for _ in 0..calls {
                    under_way = gc.step().await;
                    assert!(!gc.commits(settles), "{at}: it leaves the position");
                }
                assert!(world.value(&recorded()).await.is_some(), "{at}: it lost");
                world.land(to(&None)).await;
                moving.finish().await;
                let settled = world.value(&vacated()).await;
                assert_eq!(settled, Some(legacy(T0)), "{at}: the move settles it");
                gc.finish().await;

                assert!(world.left_behind(), "{at}: reclaimed by that very pass");
                world.collect_at(0, policy).await;
                world.keeps_its_grace(mover, policy, &at).await;
                if !under_way {
                    break;
                }
                calls += 1;
            }
            // Where nothing licenses a delete the pass has no reason to look again.
            let looks = read.is_some() || policy == ExpiredPendingPolicy::Reclaim;
            assert!(calls > 0 || !looks, "{mover:?} {policy:?} {read:?}");
        }
    }
}

// ─────────────────────────────── (g) ───────────────────────────────

/// (g): what a GC pass answers when one vacated position is all it has to speak of. `Satisfied` says
/// that the store has converged, and it has not while the position is still owed its mark.
#[tokio::test]
async fn g_what_a_gc_pass_answers_over_a_vacated_position() {
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        let at = format!("{mover:?} {policy:?}");
        // It settles the position. The next pass has nothing to do until the grace ends.
        let world = World::stopped(mover, policy).await;
        let settled = world.run(Call::Gc(policy)).await;
        assert_eq!(settled, Some(Reconciled::Changed), "{at}: it settled one");
        assert!(world.left_behind(), "{at}");
        let after = world.run(Call::Gc(policy)).await;
        assert_eq!(
            after,
            Some(Reconciled::Satisfied),
            "{at}: and it is settled"
        );

        // It cannot read the mark there, so it waits for no later pass but for an operator, whom it
        // tells which mark is owed a repair. The answer is that of any other mark nobody can read.
        for damage in DAMAGES {
            let world = World::over(damage.mark(), policy).await;
            world.ask(mover, 1).await;
            world.run(Call::Move(mover, 1)).await;
            let (waits, events) = world.audited(Call::Gc(policy)).await;
            assert_eq!(waits, Some(Reconciled::Satisfied), "{at}: {damage:?}");
            let names = named(&events, "unreadable-vacated-mark", "mark");
            assert_eq!(names, [text(vacated())], "{at}: {damage:?}");
        }

        // It leaves the position to the next pass, for a placement names it: an older custodian
        // moved the fragment back, and did not end what was owed.
        let world = World::over(legacy(T0), policy).await;
        let stray = WriteBatch::new().put(recorded(), legacy(T0));
        world.land(stray.delete(vacated())).await;
        for _ in 0..2 {
            let waits = world.run(Call::Gc(policy)).await;
            assert_eq!(waits, Some(Reconciled::Partial), "{at}: one waits");
            assert_eq!(world.value(&recorded()).await, Some(legacy(T0)), "{at}");
            assert_eq!(
                world.value(&vacated()).await,
                None,
                "{at}: a named position"
            );
        }

        // It keeps a fragment the expired lease would have cost, and can settle nothing: what the
        // move recorded cannot be read.
        if policy == ExpiredPendingPolicy::Reclaim {
            let world = World::stopped(mover, policy).await;
            let damaged = Bytes::from("no record");
            let damage = WriteBatch::new().put(recorded(), damaged.clone());
            world.land(damage).await;
            for _ in 0..2 {
                let holds = world.run(Call::Gc(policy)).await;
                assert_eq!(holds, Some(Reconciled::Partial), "{at}: one is held");
                assert!(world.left_behind(), "{at}: kept");
                let record = world.value(&recorded()).await;
                assert_eq!(record.as_ref(), Some(&damaged), "{at}: left as it is");
            }
        }
    }
}

// ─────────────────────────────── (h) ───────────────────────────────

/// The settlement records `events` name as ones nobody can read.
fn unreadable_records(events: &[BTreeMap<String, String>]) -> Vec<String> {
    named(events, "unreadable-vacated-record", "record")
}

/// (h): the vacated position still has what an earlier move recorded as owed there, which an older
/// custodian did not end, and it does not decode. The move lands, leaves it byte for byte, and names
/// it, and does not say that a GC pass will settle the position: none can. So the fragment is kept
/// even once its mark is repaired, until the record goes too.
#[tokio::test]
async fn h_a_damaged_record_is_left_and_named() {
    let damaged = Bytes::from("no record");
    for (mover, damage, policy) in cases() {
        let at = format!("{mover:?} {damage:?} {policy:?}");
        let world = World::over(damage.mark(), policy).await;
        let record = WriteBatch::new().put(recorded(), damaged.clone());
        world.land(record).await;
        world.ask(mover, 1).await;
        let (moved, events) = world.audited(Call::Move(mover, 1)).await;

        assert_eq!(moved, Some(Reconciled::Changed), "{at}");
        assert_eq!(world.placement().await, MOVED, "{at}");
        assert_eq!(unreadable_records(&events), [text(recorded())], "{at}");
        let promised = named(&events, "unsettled-vacated-mark", "mark");
        assert!(promised.is_empty(), "{at}: no GC pass settles it");

        let [(_, replace), _] = changes();
        world.land(replace).await;
        for millis in [0, GRACE - 1, GRACE + 1, 100 * GRACE] {
            world.clock.advance(T0 + millis - world.clock.now_millis());
            let (_, events) = world.audited(Call::Gc(policy)).await;
            let names = unreadable_records(&events);
            assert_eq!(names, [text(recorded())], "{at} {millis}");
            assert!(world.left_behind(), "{at} {millis}");
            let record = world.value(&recorded()).await;
            assert_eq!(record.as_ref(), Some(&damaged), "{at} {millis}");
        }
        world.land(WriteBatch::new().delete(recorded())).await;
        world.collect_at(100 * GRACE, policy).await;
        assert!(!world.left_behind(), "{at}: never reclaimed");
    }
}

/// (h): the store refuses to return that record too, so the move has nothing to leave its evidence
/// under. It is not made, and writes nothing: the placement, the mark and the record stay, the
/// record is named, and the pass does not certify. Once an operator has cleared the record, whatever
/// becomes of the mark, the next pass makes the move and the fragment keeps its grace.
#[tokio::test]
async fn h_a_refused_record_holds_the_move() {
    let refused = Damage::Refused.mark();
    for (mover, damage, policy) in cases() {
        for (how, change) in changes() {
            let at = format!("{mover:?} {damage:?} {policy:?} {how}");
            let world = World::over(damage.mark(), policy).await;
            let record = WriteBatch::new().put(recorded(), refused.clone());
            world.land(record).await;
            world.ask(mover, 1).await;
            for _ in 0..2 {
                let (held, events) = world.audited(Call::Move(mover, 1)).await;
                assert_eq!(held, Some(Reconciled::Blocked), "{at}");
                assert_eq!(unreadable_records(&events), [text(recorded())], "{at}");
                assert_eq!(world.placement().await, HOME, "{at}: it is held");
                assert_eq!(world.value(&vacated()).await, Some(damage.mark()), "{at}");
                assert_eq!(world.value(&recorded()).await, Some(refused.clone()));
                let marked = world.value(&orphan_key(4, FRAG)).await;
                assert_eq!(marked, None, "{at}: no destination is marked");
                let copied = world.disks.lock().unwrap()[&4].contains_key(&FRAG);
                assert!(!copied, "{at}: nothing is written");
                world.collect_at(0, policy).await;
            }

            world.land(WriteBatch::new().delete(recorded())).await;
            let moved = world.run(Call::Move(mover, 1)).await;
            assert_eq!(moved, Some(Reconciled::Changed), "{at}: the move is made");
            world.land(change).await;
            world.collect_at(0, policy).await;
            world.keeps_its_grace(mover, policy, &at).await;
        }
    }
}

/// (h): that refused record stands beside a mark that can be read. The move is not held: it marks the
/// position as ever. The record keeps the fragment until an operator clears it, and GC names it.
#[tokio::test]
async fn h_a_refused_record_holds_no_move_over_a_readable_mark() {
    let refused = Damage::Refused.mark();
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        let at = format!("{mover:?} {policy:?}");
        let world = World::over(legacy(1_000), policy).await;
        let record = WriteBatch::new().put(recorded(), refused.clone());
        world.land(record).await;
        world.ask(mover, 1).await;
        let moved = world.run(Call::Move(mover, 1)).await;
        assert_eq!(moved, Some(Reconciled::Changed), "{at}: the move is made");
        assert_eq!(world.placement().await, MOVED, "{at}");
        assert_eq!(world.value(&vacated()).await, Some(legacy(T0)), "{at}");
        assert_eq!(world.value(&recorded()).await, Some(refused.clone()));

        world.clock.advance(GRACE + 1);
        let (held, events) = world.audited(Call::Gc(policy)).await;
        assert_eq!(held, Some(Reconciled::Partial), "{at}: one is held");
        assert_eq!(unreadable_records(&events), [text(recorded())], "{at}");
        assert!(world.left_behind(), "{at}: kept");
        world.land(WriteBatch::new().delete(recorded())).await;
        world.collect_at(GRACE + 1, policy).await;
        assert!(!world.left_behind(), "{at}: never reclaimed");
    }
}

/// (h): the refused record appears just before the pass's `n`th store call, from its first on, and
/// just before the `m`th an operator clears it and replaces or clears the mark. While the record is
/// there the move never lands, and leaves it byte for byte, though it appears between the move's
/// last read and its commit. Whether the move then lands, loses, or is held after it has written the
/// fragment's copy, and is made by the next pass, the fragment keeps its grace.
#[tokio::test]
async fn h_a_refused_record_changes_under_a_move() {
    let refused = || WriteBatch::new().put(recorded(), Damage::Refused.mark());
    for (mover, damage, policy) in cases() {
        for (how, change) in changes() {
            let repaired = change.delete(recorded());
            let (mut landed, mut held_late) = (0, 0);
            'n: for n in 0.. {
                for m in n.. {
                    let at = format!("{mover:?} {damage:?} {policy:?} {how} before {n} and {m}");
                    let world = World::over(damage.mark(), policy).await;
                    world.ask(mover, 1).await;
                    let call = Call::Move(mover, 1);
                    let mut pass = world.pass(call, Pauses::BeforeCalls, After::Healthy);
                    let mut under_way = pass.step().await;
                    for _ in 0..n {
                        under_way = pass.step().await;
                    }
                    if world.placement().await == MOVED {
                        break 'n;
                    }
                    world.land(refused()).await;
                    for _ in n..m {
                        under_way = pass.step().await;
                    }
                    let over_it = world.placement().await == MOVED;
                    assert!(!over_it, "{at}: it landed over the refused record");
                    let record = world.value(&recorded()).await;
                    assert_eq!(record, Some(Damage::Refused.mark()), "{at}");
                    let copied = world.value(&orphan_key(4, FRAG)).await.is_some();
                    held_late += usize::from(copied && !under_way);
                    world.land(repaired.clone()).await;
                    pass.finish().await;
                    if world.placement().await == MOVED {
                        landed += 1;
                    } else {
                        let moved = world.run(call).await;
                        assert_eq!(moved, Some(Reconciled::Changed), "{at}: the next lands");
                    }
                    world.collect_at(0, policy).await;
                    world.keeps_its_grace(mover, policy, &at).await;
                    if !under_way {
                        break;
                    }
                }
            }
            assert!(landed > 0, "{mover:?} {damage:?}: a move goes on");
            assert!(held_late > 0, "{mover:?} {damage:?}: one is held late");
        }
    }
}

// ─────────────────────────────── (i) ───────────────────────────────

impl World {
    /// The fragment on server 1, where the placement names it under no mark, and beside it, if
    /// `stray`, the record of a move long past, which an older custodian left when it took the
    /// fragment back.
    async fn taken_back(stray: bool, policy: ExpiredPendingPolicy) -> Self {
        let world = Self::over(legacy(T0), policy).await;
        let back = WriteBatch::new().delete(vacated());
        let record = back.clone().put(recorded(), legacy(T0));
        world.land(if stray { record } else { back }).await;
        world
    }

    /// Remove the object as a removal too large to mark its fragments does: its root goes, and an
    /// obligation is left to the drain that marks them. The obligation's key; key and value are
    /// spelled out.
    async fn remove(&self) -> Vec<u8> {
        let root = self.value(&inode_key(10)).await.expect("the object");
        let record: InodeRecord = md::decode(&root).unwrap();
        let version = record.version;
        let chunk = md::encode(&record.chunk_map.as_flat().unwrap()[0]);
        let chunk = String::from_utf8(chunk.to_vec()).unwrap();
        let owed =
            format!(r#"{{"generation":{{"inode":10,"version":{version},"chunks":[{chunk}]}}}}"#);
        let key = format!("retire:bytes:g:10:{version}").into_bytes();
        decode_retire_obligation(&key, owed.as_bytes()).expect("one that a removal installs");
        let removal = WriteBatch::new()
            .require(inode_key(10), root)
            .delete(inode_key(10));
        self.land(removal.put(key.clone(), owed)).await;
        key
    }

    /// Run the retirement leg, which a repair pass runs whatever it has to repair, until the
    /// obligation has drained.
    async fn drain(&self, obligation: &[u8]) {
        for _ in 0..4 {
            self.run(Call::Move(Mover::Repair, 4)).await;
        }
        assert_eq!(self.value(obligation).await, None, "it drains");
    }
}

/// (i): an older custodian took the fragment back and left the record of the first move, long past.
/// The object is then removed, and its fragments' marks are left to the drain. While that is owed
/// nothing marks the position on the record's old stamp: GC leaves the record to a later pass and
/// says so. The drain's own mark then gives the fragment its grace, the record goes, and what is left
/// is what the same removal leaves with no such record.
#[tokio::test]
async fn i_a_removal_meets_an_older_custodians_record() {
    const REMOVED: u64 = 10 * GRACE;
    const DRAINED: u64 = 20 * GRACE;
    for policy in POLICIES {
        let mut left = Vec::new();
        for stray in [false, true] {
            let at = format!("{policy:?} {stray}");
            let world = World::taken_back(stray, policy).await;
            world.clock.advance(REMOVED);
            let obligation = world.remove().await;
            for millis in [REMOVED, REMOVED + GRACE + 1, DRAINED] {
                world.clock.advance(T0 + millis - world.clock.now_millis());
                for _ in 0..2 {
                    let (answer, events) = world.audited(Call::Gc(policy)).await;
                    assert!(world.left_behind(), "{at} {millis}: the drain is owed");
                    assert_eq!(world.value(&vacated()).await, None, "{at} {millis}");
                    let waits = named(&events, "skip-vacated-mark", "reason");
                    if stray {
                        assert_eq!(answer, Some(Reconciled::Partial), "{at} {millis}");
                        assert_eq!(waits, ["retirement-owed"], "{at} {millis}");
                        let record = world.value(&recorded()).await;
                        assert_eq!(record, Some(legacy(T0)), "{at} {millis}");
                    } else {
                        assert!(waits.is_empty(), "{at} {millis}");
                    }
                }
            }

            world.drain(&obligation).await;
            world.collect_at(DRAINED + GRACE - 1, policy).await;
            assert!(world.left_behind(), "{at}: reclaimed inside its grace");
            assert_eq!(world.value(&recorded()).await, None, "{at}: it is settled");
            world.collect_at(DRAINED + GRACE, policy).await;
            assert!(!world.left_behind(), "{at}: never reclaimed");
            left.push(world.rows().await);
        }
        assert_eq!(left[0], left[1], "{policy:?}: the rows");
    }
}

/// (i): the fragment beside the record of that older move is lost, and a repair rebuilds it where it
/// was, the one free server being down. The record ends with the write that would have marked a new
/// position, as it does at any other a mover writes to: no later pass holds the fragment for it, or
/// marks the position it is named at.
#[tokio::test]
async fn i_a_fragment_rebuilt_in_place_ends_what_was_owed_there() {
    for policy in POLICIES {
        for marked in [false, true] {
            let at = format!("{policy:?} {marked}");
            let world = World::taken_back(true, policy).await;
            if marked {
                world
                    .land(WriteBatch::new().put(vacated(), legacy(1_000)))
                    .await;
            }
            world.disks.lock().unwrap().get_mut(&1).unwrap().clear();
            world.ask(Mover::Repair, 4).await;
            let repaired = world.run(Call::Move(Mover::Repair, 4)).await;

            assert_eq!(repaired, Some(Reconciled::Changed), "{at}: it is rebuilt");
            assert_eq!(world.placement().await, HOME, "{at}: in place");
            assert!(world.left_behind(), "{at}: in place");
            assert_eq!(world.value(&recorded()).await, None, "{at}: the record");
            assert_eq!(world.value(&vacated()).await, None, "{at}: the mark");
        }
    }
}

/// (i), again with the removal, or its whole drain, landing just before each of a GC pass's store
/// calls in turn, and after the last. The pass finds the position named by the placement, by the
/// obligation, or marked by the drain, and never takes the old record for the removal's grace.
#[tokio::test]
async fn i_a_removal_or_its_drain_overlaps_a_gc_pass() {
    const REMOVED: u64 = 10 * GRACE;
    for policy in POLICIES {
        for removed_before in [false, true] {
            let mut calls = 0;
            loop {
                let at = format!("{policy:?} {removed_before} before call {calls}");
                let world = World::taken_back(true, policy).await;
                world.clock.advance(REMOVED);
                let mut obligation = None;
                if removed_before {
                    obligation = Some(world.remove().await);
                }
                let mut gc = world.pass(Call::Gc(policy), Pauses::BeforeCalls, After::Healthy);
                let mut under_way = true;
                for _ in 0..=calls {
                    under_way = gc.step().await;
                }
                match &obligation {
                    Some(obligation) => world.drain(obligation).await,
                    None => obligation = Some(world.remove().await),
                }
                gc.finish().await;

                assert!(world.left_behind(), "{at}: reclaimed by that very pass");
                // Nor by the next one, under a mark that one wrote, before anything drains.
                world.collect_at(REMOVED, policy).await;
                assert!(world.left_behind(), "{at}: reclaimed by the next pass");
                world.drain(&obligation.unwrap()).await;
                world.collect_at(REMOVED + GRACE - 1, policy).await;
                assert!(world.left_behind(), "{at}: reclaimed inside its grace");
                world.collect_at(REMOVED + GRACE, policy).await;
                assert!(!world.left_behind(), "{at}: never reclaimed");
                assert_eq!(world.value(&recorded()).await, None, "{at}: it is settled");
                assert_eq!(world.value(&vacated()).await, None, "{at}: its mark stays");
                if !under_way {
                    break;
                }
                calls += 1;
            }
            assert!(calls > 5, "a GC pass makes more store calls than {calls}");
        }
    }
}

/// (i): the upload that wrote the object still has its `part:` record, which names the chunk where
/// it was first placed. The move's mark is cleared, and the record of what it owes stands. No mark is
/// written at a position that record names, whichever class names it, and GC does not say that the
/// store has converged. Once the record has gone the fragment keeps the rest of its grace.
#[tokio::test]
async fn i_a_staged_part_still_names_the_vacated_position() {
    let upload = UploadId::new("a1".repeat(16)).unwrap();
    let part = part_key(&upload, PartNumber::new(1).unwrap());
    for (mover, policy) in MOVERS.into_iter().flat_map(|a| POLICIES.map(|b| (a, b))) {
        let at = format!("{mover:?} {policy:?}");
        let world = World::over(Damage::Refused.mark(), policy).await;
        let root = world.value(&inode_key(10)).await.expect("the object");
        let root: InodeRecord = md::decode(&root).unwrap();
        let chunk = &root.chunk_map.as_flat().unwrap()[0];
        let staged = format!(
            r#"{{"chunks":[{}],"len":{},"digest":"{}","committed_at_millis":900,"session_epoch":1}}"#,
            String::from_utf8(md::encode(chunk).to_vec()).unwrap(),
            chunk.len,
            "ef".repeat(32),
        );
        decode_part_record(staged.as_bytes()).expect("a part a gateway commits");

        let clear = (Changes::Before, WriteBatch::new().delete(vacated()));
        let mut pass = world.first_move(mover, clear, After::Stops).await;
        pass.finish().await;
        // GC lists the session by its key, and does not read its value.
        let session = WriteBatch::new().put(mpu_key(&upload), Bytes::from("a session"));
        world.land(session.put(part.clone(), staged)).await;
        let owed = world.value(&recorded()).await;
        for _ in 0..2 {
            let waits = world.run(Call::Gc(policy)).await;
            assert_eq!(waits, Some(Reconciled::Partial), "{at}: one waits");
            let marked = world.value(&vacated()).await;
            assert_eq!(marked, None, "{at}: a named position is marked");
            assert_eq!(world.value(&recorded()).await, owed, "{at}");
        }

        let gone = WriteBatch::new().delete(mpu_key(&upload));
        world.land(gone.delete(part.clone())).await;
        world.collect_at(0, policy).await;
        world.keeps_its_grace(mover, policy, &at).await;
    }
}

// ─────────────────────────────── (j) ───────────────────────────────

/// (j): another writer puts a `reclaiming` mark in the damaged one's place, just before the move lands
/// over a mark the store refused, or just after. However the move's pass ends, what it recorded and
/// that mark stand, byte for byte, until the grace is over; every GC pass says why it leaves them, and
/// that the store has not converged. After the grace the fragment goes, and a late-write deadline
/// after that nothing is left.
#[tokio::test]
async fn j_a_reclaiming_mark_ends_no_grace() {
    for (mover, damage, policy) in cases() {
        for (_, when) in CHANGED.into_iter().filter(|(of, _)| *of == damage) {
            for after in [After::Healthy, After::Stops, After::CannotTell] {
                let at = format!("{mover:?} {damage:?} {policy:?} {when:?} {after:?}");
                let world = World::over(damage.mark(), policy).await;
                let put = WriteBatch::new().put(vacated(), reclaiming());
                let mut pass = world.first_move(mover, (when, put), after).await;
                pass.finish().await;
                for millis in [0, GRACE / 2, GRACE - 1] {
                    world.clock.advance(T0 + millis - world.clock.now_millis());
                    for _ in 0..2 {
                        let (answer, events) = world.audited(Call::Gc(policy)).await;
                        assert_eq!(answer, Some(Reconciled::Partial), "{at} {millis}");
                        let waits = named(&events, "skip-vacated-mark", "reason");
                        assert_eq!(waits, ["within-grace"], "{at} {millis}");
                    }
                    assert!(world.left_behind(), "{at} {millis}: reclaimed");
                    let mark = world.value(&vacated()).await;
                    assert_eq!(mark, Some(reclaiming()), "{at} {millis}");
                    let record = world.value(&recorded()).await;
                    assert_eq!(record, Some(legacy(T0)), "{at} {millis}");
                }
                world.keeps_its_grace(mover, policy, &at).await;
            }
        }
    }
}
