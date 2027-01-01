//! Issue #1298: core's expiry sweep (`write::sweep_expired_leases`) against GC's revoked leases.
//!
//! GC revokes an expired lease before it deletes any of the chunk's bytes, and keeps the revoked
//! entry until the chunk's last fragment is gone: until then the entry may be the only record that
//! names what is left. So the sweep deletes a `pending:` entry only while it still holds the exact
//! expired, unrevoked value the sweep read. Every leg drives the production [`reconcile_step`] and
//! the production sweep over one in-memory metadata store and a fragment fleet:
//!
//! * **(a)** a sweep after a pass that revoked a lease and reclaimed nothing leaves the entry as
//!   GC wrote it, at the pass's instant and long after;
//! * **(b)** the next pass that may reclaim then deletes every fragment and, after them, the entry;
//! * **(c)** ordinary leases in the same store are swept as before, whatever bytes spell them;
//! * **(d)** an entry that GC revokes, or its writer renews, between the sweep's read and its
//!   commit is left as it now is, and costs no other lease its sweep;
//! * **(e)** a sweep of more leases than one commit may carry deletes and reports every one, in
//!   bounded commits — and every other one, when a few changed after it read them;
//! * a store fault ends the sweep, whichever of its calls meets it, and what its earlier commits
//!   deleted stays deleted;
//! * an entry under a key no writer spells is reported and kept, live, expired or revoked.
//!
//! A pass is made to revoke without reclaiming by one row under `retire:bytes:`: while any is
//! present GC reclaims nothing on an expired lease (`crates/custodian/src/gc.rs`,
//! `retirement_owed`). Deleting the row ends the hold.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, PendingEntry};
use wyrd_core::multipart::MAX_BATCH_OPS;
use wyrd_core::write::{self, WriteError};
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, Reconciled,
};
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    Result, ScanPage, WriteBatch,
};

/// The instant a pass or a sweep runs at, and an expiry it reads as lapsed.
const NOW: u64 = 100;
/// An instant long after every lease here but a renewed one has lapsed.
const MUCH_LATER: u64 = 1_000 * NOW;
/// What a renewal extends a lease to.
const RENEWED: u64 = 10 * MUCH_LATER;
/// The chunk whose lease GC revokes.
const REVOKED: ChunkId = 1_298;
/// Every chunk with fragments has one on each D server.
const DSERVERS: u16 = 3;
/// The row that holds GC's reclaim of expired-lease garbage.
const HOLD: &[u8] = b"retire:bytes:held";
const LEASES: &[u8] = b"pending:";
/// What a [`Tap`] answers for the call it fails.
const FAULT: &str = "simulated store fault";

// ---- the stores ----

/// The metadata GC, the sweep and the writers share.
#[derive(Default)]
struct Mem(Mutex<BTreeMap<Vec<u8>, Bytes>>);

#[async_trait]
impl MetadataStore for Mem {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let kv = self.0.lock().unwrap();
        let under = kv.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(under.map(|(k, v)| (k.clone(), v.clone())).collect())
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

/// What others do once, in the gap between the read of `pending:` and the first commit after it.
type Gap<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// A commit as the store received it, and the chunks that had a fragment on disk at that instant.
struct Sent {
    batch: WriteBatch,
    on_disk: BTreeSet<ChunkId>,
}

/// One caller's handle on the shared store: every call forwarded, every commit recorded, others
/// let in once straight after the read of `pending:` returned, and one call failed if asked.
struct Tap<'a> {
    rig: &'a Rig,
    gap: Mutex<Option<Gap<'a>>>,
    /// Which call fails: 0 is the read of `pending:`, `n` the `n`th commit, which then never
    /// reaches the store.
    fault_on: Option<usize>,
    sent: Mutex<Vec<Sent>>,
}

impl<'a> Tap<'a> {
    fn new(rig: &'a Rig) -> Self {
        Self {
            rig,
            gap: Mutex::default(),
            fault_on: None,
            sent: Mutex::default(),
        }
    }

    fn with_gap(rig: &'a Rig, gap: impl Future<Output = ()> + Send + 'a) -> Self {
        Self {
            gap: Mutex::new(Some(Box::pin(gap))),
            ..Self::new(rig)
        }
    }

    /// What follows a read of `prefix`: the gap, and the fault if this read is the call to fail.
    async fn after_read(&self, prefix: &[u8]) -> Result<()> {
        if prefix != LEASES {
            return Ok(());
        }
        let gap = self.gap.lock().unwrap().take();
        if let Some(gap) = gap {
            gap.await;
        }
        self.fault_at(0)
    }

    fn fault_at(&self, call: usize) -> Result<()> {
        if self.fault_on == Some(call) {
            return Err(BoxError::from(FAULT));
        }
        Ok(())
    }

    /// Sweep at `now` through this handle. No commit of any sweep may carry more than
    /// `MAX_BATCH_OPS` operations.
    async fn sweep(&self, now: u64) -> Result<BTreeSet<ChunkId>> {
        let swept = write::sweep_expired_leases(self, now).await;
        assert!(
            self.gap.lock().unwrap().is_none(),
            "nobody was let in between the sweep's read and its commit"
        );
        for Sent { batch, .. } in self.sent.lock().unwrap().iter() {
            let ops = batch.preconditions.len() + batch.puts.len() + batch.deletes.len();
            assert!(
                ops <= MAX_BATCH_OPS as usize,
                "a commit of the sweep carries {ops} operations, over {MAX_BATCH_OPS}"
            );
        }
        swept.map(distinct)
    }
}

/// The chunks a sweep reported, none of them twice.
fn distinct(reported: Vec<ChunkId>) -> BTreeSet<ChunkId> {
    let count = reported.len();
    let chunks: BTreeSet<_> = reported.into_iter().collect();
    assert_eq!(chunks.len(), count, "the sweep reported a chunk twice");
    chunks
}

#[async_trait]
impl MetadataStore for Tap<'_> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.rig.meta.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let read = self.rig.meta.scan(prefix).await;
        self.after_read(prefix).await?;
        read
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let read = self.rig.meta.scan_page(prefix, after, limit).await;
        self.after_read(prefix).await?;
        read
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let nth = {
            let mut sent = self.sent.lock().unwrap();
            sent.push(Sent {
                batch: batch.clone(),
                on_disk: self.rig.on_disk(),
            });
            sent.len()
        };
        self.fault_at(nth)?;
        self.rig.meta.commit(batch).await
    }
}

/// One D server's fragments.
#[derive(Default)]
struct Disk(Mutex<BTreeSet<(ChunkId, u16)>>);

#[async_trait]
impl ChunkStore for Disk {
    async fn put_fragment(&self, id: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
        self.0.lock().unwrap().insert((id.chunk, id.index));
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        let held = self.0.lock().unwrap().contains(&(id.chunk, id.index));
        Ok(held.then(|| Bytes::from_static(b"bytes")))
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        let held = self.0.lock().unwrap();
        let ids = held
            .iter()
            .map(|&(chunk, index)| FragmentId { chunk, index });
        Ok(ids.collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.0.lock().unwrap().remove(&(id.chunk, id.index));
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

// ---- the rig ----

fn lease_until(lease_expiry_millis: u64) -> PendingEntry {
    PendingEntry {
        lease_expiry_millis,
        owner: None,
        staged: None,
    }
}

/// A lease as a build that adds a field to the entry writes it: this build reads it as an ordinary
/// lease, and would write it back as other bytes.
fn foreign_lease_until(expiry: u64) -> Bytes {
    let spelled = format!(r#"{{"lease_expiry_millis":{expiry},"written_by":"a later build"}}"#);
    let read = metadata::decode_pending_entry(spelled.as_bytes()).expect("an ordinary lease");
    assert_eq!(read, lease_until(expiry));
    assert_ne!(metadata::encode(&read), spelled.as_bytes());
    Bytes::from(spelled)
}

/// The shared metadata, the fleet, and the elected custodian whose passes run over them.
struct Rig {
    meta: Mem,
    disks: Vec<Disk>,
    zone: FencedZone,
    custodian: Custodian,
    _coord: MemCoordination,
}

impl Rig {
    async fn new() -> Self {
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-gc").await.unwrap();
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        Self {
            meta: Mem::default(),
            disks: (0..DSERVERS).map(|_| Disk::default()).collect(),
            zone,
            custodian,
            _coord: coord,
        }
    }

    /// Write `chunk`'s fragments, one to each D server.
    async fn write(&self, chunk: ChunkId) {
        for (index, disk) in (0..).zip(&self.disks) {
            let id = FragmentId { chunk, index };
            disk.put_fragment(id, Bytes::new(), None).await.unwrap();
        }
    }

    async fn lease(&self, chunk: ChunkId, expiry: u64) {
        let put = metadata::put_pending(&self.meta, chunk, &lease_until(expiry)).await;
        assert_eq!(put.unwrap(), CommitOutcome::Committed);
    }

    /// The row under `key`, as the store holds it.
    fn row(&self, key: &[u8]) -> Option<Bytes> {
        self.meta.0.lock().unwrap().get(key).cloned()
    }

    fn set_row(&self, key: &[u8], value: Bytes) {
        self.meta.0.lock().unwrap().insert(key.to_vec(), value);
    }

    fn entry(&self, chunk: ChunkId) -> Option<Bytes> {
        self.row(&metadata::pending_key(chunk))
    }

    /// The keys left under `pending:`.
    fn ledger(&self) -> BTreeSet<Vec<u8>> {
        let kv = self.meta.0.lock().unwrap();
        let keys = kv.keys().filter(|key| key.starts_with(LEASES));
        keys.cloned().collect()
    }

    fn fragments(&self, chunk: ChunkId) -> usize {
        let holding = |disk: &Disk| {
            let held = disk.0.lock().unwrap();
            held.iter().filter(|&&(of, _)| of == chunk).count()
        };
        self.disks.iter().map(holding).sum()
    }

    /// The chunks with a fragment on disk.
    fn on_disk(&self) -> BTreeSet<ChunkId> {
        let mut chunks = BTreeSet::new();
        for disk in &self.disks {
            chunks.extend(disk.0.lock().unwrap().iter().map(|&(chunk, _)| chunk));
        }
        chunks
    }

    fn hold(&self) {
        self.set_row(HOLD, Bytes::from_static(b"owed"));
    }

    fn end_hold(&self) {
        let row = self.meta.0.lock().unwrap().remove(HOLD);
        assert!(row.is_some(), "the hold was in place");
    }

    /// One GC pass at `now` under `Reclaim`, over `meta`.
    async fn gc(&self, meta: &dyn MetadataStore, now: u64) -> Reconciled {
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = (0..)
            .zip(&self.disks)
            .map(|(id, disk)| (id, disk as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta,
            fleet: &fleet,
            grace_window_millis: 50,
            expired_pending: ExpiredPendingPolicy::Reclaim,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let (zone, custodian) = (&self.zone, &self.custodian);
        reconcile_step(zone, custodian, Some(&ctx), None, None, None, None, now)
            .await
            .expect("nothing faults this pass")
    }

    /// A held pass at `now`: it revokes `chunk`'s lease and leaves the chunk's fragments. Returns
    /// the entry GC wrote.
    async fn revoke(&self, chunk: ChunkId, now: u64) -> Bytes {
        let leased = self.entry(chunk).expect("the chunk is leased");
        self.gc(&self.meta, now).await;
        let revoked = self.entry(chunk).expect("GC keeps the entry it revokes");
        assert_ne!(revoked, leased, "the pass did not revoke the lease");
        assert_eq!(
            self.fragments(chunk),
            usize::from(DSERVERS),
            "the held pass reclaimed a fragment"
        );
        revoked
    }

    /// End the hold and run one pass at `now`: it must delete every fragment of `chunk`, and its
    /// entry only after the last of them.
    async fn assert_next_pass_reclaims(&self, chunk: ChunkId, now: u64) {
        self.end_hold();
        let tap = Tap::new(self);
        self.gc(&tap, now).await;
        assert_eq!(
            self.fragments(chunk),
            0,
            "GC kept fragments of a revoked chunk: no record names them"
        );
        assert_eq!(self.entry(chunk), None, "the entry outlived the fragments");
        let key = metadata::pending_key(chunk);
        let sent = tap.sent.lock().unwrap();
        let retiring: Vec<_> = sent
            .iter()
            .filter(|sent| sent.batch.deletes.contains(&key))
            .collect();
        assert_eq!(
            retiring.len(),
            1,
            "one commit of the pass deletes the entry"
        );
        assert!(
            !retiring[0].on_disk.contains(&chunk),
            "the entry went before the chunk's last fragment"
        );
    }
}

// ---- (a), (b), (c) ----

#[tokio::test]
async fn abc_a_sweep_leaves_a_revoked_entry_to_gc_and_takes_the_ordinary_ones() {
    let rig = Rig::new().await;
    rig.write(REVOKED).await;
    rig.lease(REVOKED, NOW).await;
    rig.hold();
    let revoked = rig.revoke(REVOKED, NOW).await;

    // (a) The revoked entry is the only one, at the pass's own instant.
    let swept = Tap::new(&rig).sweep(NOW).await.unwrap();
    assert_eq!(swept, BTreeSet::new(), "the sweep reported a revoked chunk");
    assert_eq!(rig.entry(REVOKED), Some(revoked.clone()));

    // (c) Ordinary leases beside it: expired at `NOW` exactly, long ago, and long ago in a
    // spelling this build would not write; and one still live.
    let (at_now, long_ago, foreign, live) = (2_001, 2_002, 2_003, 2_004);
    rig.lease(at_now, NOW).await;
    rig.lease(long_ago, 1).await;
    let foreign_key = metadata::pending_key(foreign);
    rig.set_row(&foreign_key, foreign_lease_until(NOW));
    rig.lease(live, NOW + 1).await;
    let still_live = rig.entry(live);
    let swept = Tap::new(&rig).sweep(NOW).await.unwrap();
    assert_eq!(swept, BTreeSet::from([at_now, long_ago, foreign]));
    for chunk in [at_now, long_ago, foreign] {
        assert_eq!(rig.entry(chunk), None, "chunk {chunk} was reported swept");
    }
    assert_eq!(rig.entry(live), still_live);
    assert_eq!(rig.entry(REVOKED), Some(revoked.clone()));

    // (a) again, long after: only the lease that was live has expired since.
    let swept = Tap::new(&rig).sweep(MUCH_LATER).await.unwrap();
    assert_eq!(swept, BTreeSet::from([live]));
    assert_eq!(rig.entry(REVOKED), Some(revoked));
    assert_eq!(rig.fragments(REVOKED), usize::from(DSERVERS));

    // (b)
    rig.assert_next_pass_reclaims(REVOKED, MUCH_LATER).await;
}

// ---- (d) ----

#[tokio::test]
async fn d_an_entry_that_changes_after_the_sweep_read_it_is_left_as_it_now_is() {
    let (x, y, z) = (REVOKED, 1_299, 1_300);
    let rig = Rig::new().await;
    for chunk in [x, y] {
        rig.write(chunk).await;
    }
    rig.lease(x, NOW).await;
    rig.lease(y, NOW + 1).await;
    rig.lease(z, NOW + 1).await;
    rig.hold();

    // The sweep's clock reads 101, so it reads all three as expired. GC's and the writer's still
    // read 100: X has expired, Y has not.
    let changed = Mutex::new(None);
    let swept = Tap::with_gap(&rig, async {
        let revoked = rig.revoke(x, NOW).await;
        let renewal = metadata::renew_pending(&rig.meta, &[y], NOW, &lease_until(RENEWED)).await;
        assert_eq!(renewal.unwrap(), CommitOutcome::Committed);
        let renewed = rig.entry(y).expect("the writer renewed it");
        assert_eq!(renewed, metadata::encode(&lease_until(RENEWED)));
        *changed.lock().unwrap() = Some((revoked, renewed));
    })
    .sweep(NOW + 1)
    .await
    .expect("an entry that changed is no fault");

    let (revoked, renewed) = changed.into_inner().unwrap().unwrap();
    assert_eq!(swept, BTreeSet::from([z]));
    assert_eq!(rig.entry(z), None);
    assert_eq!(rig.entry(x), Some(revoked), "not as GC wrote it");
    assert_eq!(
        rig.entry(y),
        Some(renewed.clone()),
        "not as its writer wrote it"
    );

    rig.assert_next_pass_reclaims(x, NOW + 1).await;
    assert_eq!(rig.entry(y), Some(renewed));
    assert_eq!(rig.fragments(y), usize::from(DSERVERS), "Y is leased");
}

// ---- (e) ----

/// More leases than one commit may carry operations, every one expired at [`NOW`].
async fn many_expired(rig: &Rig) -> Vec<ChunkId> {
    let chunks: Vec<_> = (10_000..).take(MAX_BATCH_OPS as usize + 1).collect();
    for &chunk in &chunks {
        rig.lease(chunk, NOW).await;
    }
    chunks
}

#[tokio::test]
async fn e_a_large_sweep_deletes_and_reports_every_lease_in_bounded_commits() {
    let rig = Rig::new().await;
    let chunks = many_expired(&rig).await;
    let swept = Tap::new(&rig).sweep(NOW).await.unwrap();
    assert_eq!(swept, chunks.into_iter().collect());
    assert_eq!(rig.ledger(), BTreeSet::new());
}

/// (d) and (e) together: entries that change under the first commit of a sweep that needs several
/// cost only themselves, beside them in that commit and in every later one.
#[tokio::test]
async fn e_a_changed_entry_costs_a_large_sweep_only_itself() {
    // Without and with a row the sweep cannot read, since either answer names what it deleted.
    for unreadable in [None, Some(metadata::pending_key(9_999))] {
        let rig = Rig::new().await;
        let chunks = many_expired(&rig).await;
        // The store scans in key order, so these three are in the first commit.
        let [renewed, released, foreign] = [chunks[0], chunks[1], chunks[2]];
        let foreign_key = metadata::pending_key(foreign);
        rig.set_row(&foreign_key, foreign_lease_until(NOW));
        if let Some(key) = &unreadable {
            rig.set_row(key, Bytes::from_static(b"not a pending entry"));
        }

        // By a clock a tick behind the sweep's, one writer renews its lease and one, its object
        // published, releases its own.
        let tap = Tap::with_gap(&rig, async {
            let until = lease_until(RENEWED);
            let renewal = metadata::renew_pending(&rig.meta, &[renewed], NOW - 1, &until).await;
            assert_eq!(renewal.unwrap(), CommitOutcome::Committed);
            let release = metadata::sweep_pending(&rig.meta, &[released]).await;
            assert_eq!(release.unwrap(), CommitOutcome::Committed);
        });
        let answer = tap.sweep(NOW).await;
        let commits = tap.sent.lock().unwrap().len();
        assert!(commits > 1, "one commit carried the whole sweep");

        let swept = match (&unreadable, answer) {
            (None, answer) => answer.expect("an entry that changed is no fault"),
            (Some(key), answer) => {
                let (reclaimed, skipped) = skips(answer);
                assert_eq!(skipped, BTreeSet::from([key.clone()]));
                reclaimed
            }
        };
        let changed = [renewed, released];
        let others = chunks.into_iter().filter(|chunk| !changed.contains(chunk));
        assert_eq!(swept, others.collect());
        let kept = [metadata::pending_key(renewed)];
        assert_eq!(rig.ledger(), kept.into_iter().chain(unreadable).collect());
        assert_eq!(
            rig.entry(renewed),
            Some(metadata::encode(&lease_until(RENEWED)))
        );
    }
}

/// The ids a sweep that skipped rows deleted, and the keys it skipped, out of its error.
fn skips(answer: Result<BTreeSet<ChunkId>>) -> (BTreeSet<ChunkId>, BTreeSet<Vec<u8>>) {
    let fault = answer.expect_err("a sweep that skipped rows must not report success");
    match fault.downcast_ref::<WriteError>() {
        Some(WriteError::UnreadablePendingEntries { reclaimed, skipped }) => (
            distinct(reclaimed.clone()),
            skipped.iter().map(|(key, _)| key.clone()).collect(),
        ),
        _ => panic!("expected UnreadablePendingEntries, got {fault}"),
    }
}

// ---- faults ----

#[tokio::test]
async fn a_store_fault_ends_the_sweep_and_keeps_what_it_already_deleted() {
    let rig = Rig::new().await;
    let chunks = many_expired(&rig).await;
    let tap = Tap {
        fault_on: Some(2),
        ..Tap::new(&rig)
    };
    let fault = tap.sweep(NOW).await.expect_err("the second commit failed");
    assert_eq!(fault.to_string(), FAULT);

    let sent = tap.sent.lock().unwrap();
    assert_eq!(sent.len(), 2, "the sweep went on after the fault");
    let deleted: BTreeSet<_> = sent[0].batch.deletes.iter().cloned().collect();
    assert!(!deleted.is_empty());
    let all: BTreeSet<_> = chunks.into_iter().map(metadata::pending_key).collect();
    assert_eq!(rig.ledger(), &all - &deleted);
}

/// Every call of a sweep that loses its commit to a changed entry and sends the leases again one at
/// a time, failed in turn. A fault on a lone commit is no lost lease: nothing says that entry
/// changed. So the sweep answers the fault, though it has a skipped row to report too.
#[tokio::test]
async fn a_store_fault_on_any_call_of_a_sweep_that_lost_a_commit_ends_it() {
    // The store scans in key order, so the lone commits go in this order too.
    let (first, released, last) = (1, 2, 3);
    let unreadable = metadata::pending_key(4);
    // Each call to fail, and the leases left: the read, the commit of all three, each lone commit.
    let calls: [(usize, &[ChunkId]); 5] = [
        (0, &[first, last]),
        (1, &[first, last]),
        (2, &[first, last]),
        (3, &[last]),
        (4, &[last]),
    ];
    for (call, left) in calls {
        let rig = Rig::new().await;
        for chunk in [first, released, last] {
            rig.lease(chunk, NOW).await;
        }
        rig.set_row(&unreadable, Bytes::from_static(b"not a pending entry"));
        let tap = Tap {
            fault_on: Some(call),
            ..Tap::with_gap(&rig, async {
                let release = metadata::sweep_pending(&rig.meta, &[released]).await;
                assert_eq!(release.unwrap(), CommitOutcome::Committed);
            })
        };
        let fault = tap.sweep(NOW).await.expect_err("a call failed");
        assert_eq!(fault.to_string(), FAULT, "call {call} failed");
        let commits = tap.sent.lock().unwrap().len();
        assert_eq!(commits, call, "the sweep went on after call {call} failed");
        let left = left.iter().copied().map(metadata::pending_key);
        let kept = left.chain([unreadable.clone()]).collect();
        assert_eq!(rig.ledger(), kept, "call {call} failed");
    }
}

/// An entry under a key no writer spells is not the lease of the chunk that key parses to, and may
/// name no chunk at all. It is reported and kept, whatever lease it holds, alone in the store or
/// beside a lease the sweep deletes. A revoked entry beside it is neither reported nor touched.
#[tokio::test]
async fn an_entry_under_a_key_no_writer_spells_is_reported_and_kept() {
    let swept = 3_000;
    for expiry in [1, NOW, NOW + 1, 0] {
        for beside in [None, Some(swept)] {
            let rig = Rig::new().await;
            rig.write(REVOKED).await;
            rig.lease(REVOKED, NOW).await;
            rig.hold();
            let revoked = rig.revoke(REVOKED, NOW).await;
            let misspelled = ["pending:07", "pending:+8", "pending:", "pending:x"];
            let value = metadata::encode(&lease_until(expiry));
            for key in misspelled {
                rig.set_row(key.as_bytes(), value.clone());
            }
            if let Some(chunk) = beside {
                rig.lease(chunk, NOW).await;
            }

            let (reclaimed, skipped) = skips(Tap::new(&rig).sweep(NOW).await);
            assert_eq!(reclaimed, beside.into_iter().collect(), "expiry {expiry}");
            let keys: BTreeSet<_> = misspelled.map(|key| key.as_bytes().to_vec()).into();
            assert_eq!(skipped, keys, "expiry {expiry}");
            for key in misspelled {
                assert_eq!(rig.row(key.as_bytes()), Some(value.clone()), "{key}");
            }
            assert_eq!(rig.entry(REVOKED), Some(revoked));
            assert_eq!(rig.entry(swept), None);
        }
    }
}
