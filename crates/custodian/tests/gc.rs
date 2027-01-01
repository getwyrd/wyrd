//! M3.4 (issue #142, proposal 0005 slice 4, `0005:524-527`): the **GC custodian
//! loop**, driven through the real [`reconcile_step`] fenced control point.
//!
//! The BINDING legs of the success criterion, proven in-process over the trait
//! stores (Option A — no deployed custodian process exists yet, `0005:524-527`):
//!
//! 1. **Two-input reclaim** (`0005:288-291`): through `reconcile_step`, GC reclaims
//!    (a) the byte behind an **expired pending lease** and (b) an **orphaned**
//!    fragment (present in `list_fragments`, referenced by no committed chunk map),
//!    both via `ChunkStore::delete_fragment`.
//! 2. **Never reclaim a referenced fragment** (`0005:294-295`, Q3 `0005:394-397`):
//!    a fragment a committed chunk map references is never deleted — the
//!    silent-corruption invariant. Flippable: negate the reference check in
//!    `gc::reconcile` and this assertion fires.
//! 3. **Grace window honoured** (`0005:291-294`, Q3 `0005:397`): an orphan within
//!    its reader-safe window is not reclaimed and a reader holding the prior version
//!    still resolves it; it is reclaimed once the window elapses. Flippable: negate
//!    the window gate and the within-grace orphan is reclaimed early.
//! 4. **Durability-plane emission** (`0005:336-340`, ADR-0011/0012): GC actions are
//!    emitted on the `DurabilityTelemetry` seam as metric + audit events and read
//!    back in-process via `gather_prometheus`. This leg lives in its own test binary
//!    (`gc_telemetry.rs`) — it must not share this process's `tracing` callsite cache
//!    with the criteria above (issue #214). The #772 leg at the end of this file reads
//!    back its audit lines here all the same: it is the only test in this binary that
//!    fires that callsite (`emit_unreadable_pending`), so no sibling can latch it, and
//!    it installs the #214 global-default guard before its first pass runs.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState, PendingEntry,
};
use wyrd_core::multipart::{
    mpu_key, part_key, psum_key, sidx_key, slot_key, AdmissionRecord, Budget, OwnedEntry,
    PartNumber, PartRecord, PartSummary, SessionRecord, SlotIndex, SlotRecord, StagedPlacement,
    UploadId, MPUCTL_KEY, WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::orphan_identity::{Marker, MARKER_KEY};
use wyrd_custodian::{
    mark_orphaned, reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext,
    ReaperContext, ReaperPolicy, ReconcileError, Reconciled, ReconstructionContext,
};
use wyrd_testkit::{ManualClock, Sim};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore, Result,
    WriteBatch,
};

// ---- in-memory trait stores (backend-agnostic; the loop is proven over the seams) ----

/// A trivial in-memory metadata store.
struct MemMeta {
    kv: Mutex<HashMap<Vec<u8>, Bytes>>,
}

impl Default for MemMeta {
    fn default() -> Self {
        Self {
            kv: Mutex::new(HashMap::from([certified()])),
        }
    }
}

/// The orphan-identity cleanup's completion marker (#1083), certified at instant 0 under no restore
/// fence — what every store here is born holding. Each leg predates that gate and judges marks by
/// their own event, as a store whose cleanup lap has certified, and whose clock has run one grace
/// window since, does: a stamped mark is due only at `stamp + grace >= grace`, and by then this
/// marker's gate is open.
fn certified() -> (Vec<u8>, Bytes) {
    let marker = Marker::new(None, 0).expect("generation none is a marker's");
    (MARKER_KEY.to_vec(), Bytes::from(marker.encode()))
}

#[async_trait]
impl MetadataStore for MemMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.kv.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        Ok(self
            .kv
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut kv = self.kv.lock().unwrap();
        for pre in &batch.preconditions {
            if kv.get(&pre.key).cloned() != pre.expected {
                return Ok(CommitOutcome::Conflict);
            }
        }
        for (k, v) in batch.puts {
            kv.insert(k, v);
        }
        for k in batch.deletes {
            kv.remove(&k);
        }
        Ok(CommitOutcome::Committed)
    }
}

/// One D server's fragment bytes — a deliberately dumb `ChunkStore`.
#[derive(Default)]
struct MemDServer {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
}

impl MemDServer {
    async fn put(&self, frag: FragmentId) {
        self.frags
            .lock()
            .unwrap()
            .insert(frag, Bytes::from_static(b"bytes"));
    }
}

#[async_trait]
impl ChunkStore for MemDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.frags.lock().unwrap().insert(id, fragment);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        Ok(self.frags.lock().unwrap().get(&id).cloned())
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        Ok(self.frags.lock().unwrap().keys().copied().collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.frags.lock().unwrap().remove(&id);
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

// ---- helpers ----

const ROOT: InodeId = 0;

fn frag(chunk: ChunkId, index: u16) -> FragmentId {
    FragmentId { chunk, index }
}

/// Commit an inode whose single chunk's fragment at index 0 is placed on `dserver` —
/// a committed reference GC must never reclaim.
async fn commit_reference(
    meta: &MemMeta,
    inode: InodeId,
    name: &str,
    chunk: ChunkId,
    dserver: DServerId,
) {
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::None,
            len: 5,
            placement: vec![dserver],
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    let outcome = metadata::create(meta, ROOT, name, inode, &record)
        .await
        .unwrap();
    assert_eq!(outcome, CommitOutcome::Committed);
}

async fn elect(coord: &MemCoordination) -> (FencedZone, Custodian) {
    let leader = Custodian::elect(coord, "zone-gc").await.unwrap();
    let mut zone = FencedZone::new();
    zone.install(leader.leadership());
    (zone, leader)
}

// ---- criterion 1: two-input reclaim through the real control point ----

#[tokio::test]
async fn reclaims_expired_lease_byte_and_orphan_through_reconcile_step() {
    let meta = MemMeta::default();
    let d0 = MemDServer::default();
    let d1 = MemDServer::default();

    // Input (a): an expired pending lease. Its fan-out byte landed on d0; the lease
    // expires at 100. Uncommitted, so referenced by no chunk map.
    let pending_chunk: ChunkId = 0xA1;
    d0.put(frag(pending_chunk, 0)).await;
    metadata::put_pending(
        &meta,
        pending_chunk,
        &PendingEntry {
            lease_expiry_millis: 100,
            owner: None,
            staged: None,
        },
    )
    .await
    .unwrap();

    // Input (b): an orphaned fragment on d1, stranded at t=0, referenced by nothing.
    let orphan_chunk: ChunkId = 0xB2;
    d1.put(frag(orphan_chunk, 0)).await;
    mark_orphaned(&meta, 1, frag(orphan_chunk, 0), 0)
        .await
        .unwrap();

    // A committed reference on d0 that GC must leave alone.
    let live_chunk: ChunkId = 0xC3;
    d0.put(frag(live_chunk, 0)).await;
    commit_reference(&meta, 1, "live", live_chunk, 0).await;

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 2] = [(0, &d0), (1, &d1)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // now = 200: past the lease (100) and past the orphan window (0 + 50).
    let outcome = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, 200)
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Changed, "GC reclaimed fragment bytes");

    // (a) the expired-lease byte is gone; (b) the orphan byte is gone.
    assert!(
        d0.get_fragment(frag(pending_chunk, 0))
            .await
            .unwrap()
            .is_none(),
        "the byte behind the expired pending lease is reclaimed"
    );
    assert!(
        d1.get_fragment(frag(orphan_chunk, 0))
            .await
            .unwrap()
            .is_none(),
        "the orphaned fragment is reclaimed"
    );
    // The committed reference is untouched.
    assert!(
        d0.get_fragment(frag(live_chunk, 0))
            .await
            .unwrap()
            .is_some(),
        "a referenced fragment is never reclaimed"
    );
    // The pending-ledger entry was retired alongside its bytes.
    assert!(
        meta.get(&metadata::pending_key(pending_chunk))
            .await
            .unwrap()
            .is_none(),
        "the swept pending-ledger entry is removed"
    );
}

// ---- criterion 2: never reclaim a referenced fragment (the flippable invariant) ----

#[tokio::test]
async fn never_reclaims_a_referenced_fragment() {
    let meta = MemMeta::default();
    let d0 = MemDServer::default();

    // A committed chunk map references fragment (chunk, 0) on d0.
    let chunk: ChunkId = 0xD4;
    d0.put(frag(chunk, 0)).await;
    commit_reference(&meta, 1, "obj", chunk, 0).await;

    // A STALE orphan grace record points at the very same fragment, long expired —
    // so the ONLY thing protecting the bytes is the reference check. Negating that
    // check in `gc::reconcile` deletes a referenced fragment and flips this red.
    mark_orphaned(&meta, 0, frag(chunk, 0), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(outcome, Reconciled::Satisfied, "nothing was reclaimable");
    assert!(
        d0.get_fragment(frag(chunk, 0)).await.unwrap().is_some(),
        "a fragment a committed chunk map references is NEVER passed to delete_fragment"
    );
}

// ---- criterion 4: identity-fallback placement protects committed fragments (issue #287) ----
//
// Three sub-cases:
//   4a: EcScheme::None  + placement: vec![]      — empty placement, index 0 falls back
//   4b: EcScheme::RS    + placement: vec![]      — empty placement, orphan at index > 0
//   4c: EcScheme::RS    + placement: vec![5]     — short vector, orphan at fallback index
//
// All three prove that GC's reference set equals the read path's resolved placement
// closure (`read.rs:fragment_dserver`, `read.rs:99-105`; `ChunkRef::placed_dserver`,
// `metadata.rs`), even for chunks whose `placement` vector is shorter than `n`.

/// **Regression for issue #287 — sub-case 4a: `EcScheme::None` + empty placement.**
///
/// A committed inode whose `ChunkRef` carries `placement: vec![]` (pre-M3 / mixed-era,
/// decoded with `#[serde(default)]`, `metadata.rs:93`) must have its identity-fallback
/// fragment (index 0 → D-server 0) included in GC's reference set.
///
/// Pre-fix: `referenced_fragments` iterated `placement.iter()` (empty) → reference
/// set was empty → stale orphan triggered `delete_fragment` → silent data loss.
/// Post-fix: `ChunkRef::placed_dserver` expands to `(0, FragmentId{index:0})` → GC
/// skips the fragment as referenced.
///
/// Flippable: revert `gc.rs:referenced_fragments` back to
/// `chunk.placement.iter().enumerate()` and this goes red.
#[tokio::test]
async fn identity_fallback_none_empty_placement_protects_index0() {
    let meta = MemMeta::default();
    let d0 = MemDServer::default();

    // A committed inode: EcScheme::None, placement: vec![] (pre-M3 / mixed-era).
    // The read path resolves fragment 0 → D-server 0 via identity fallback
    // (`ChunkRef::placed_dserver`: `placement.get(0)` = None → `unwrap_or(0)`).
    let chunk: ChunkId = 0xF6_00;
    d0.put(frag(chunk, 0)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::None,
            len: 5,
            placement: vec![], // pre-M3: empty placement, identity fallback applies
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "fallback-none-obj", 10, &record)
        .await
        .unwrap();

    // A stale orphan for the same fragment (D-server 0, index 0), grace expired.
    // Without the fix, the reference set is empty → orphan wins → delete_fragment.
    mark_orphaned(&meta, 0, frag(chunk, 0), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // now = 1_000_000: far past the orphan grace. Only protection is the identity-
    // fallback reference implied by the committed chunk map.
    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "4a: EcScheme::None + empty placement — committed fragment must not be reclaimed"
    );
    assert!(
        d0.get_fragment(frag(chunk, 0)).await.unwrap().is_some(),
        "4a: identity-fallback fragment of committed EcScheme::None chunk is NEVER deleted (issue #287)"
    );
}

/// **Regression for issue #287 — sub-case 4b: `EcScheme::ReedSolomon` + empty placement,
/// orphan at index > 0.**
///
/// An RS{k:2, m:1} chunk with `placement: vec![]` has 3 fragments (indices 0–2), all
/// resolved by identity fallback: index `i` → D-server `i`. GC must protect the
/// fragment at index 1 (D-server 1) even when a stale orphan record points at it.
///
/// This sub-case proves the scheme-aware fragment-count expansion (`fragment_count()`
/// returning `k + m = 3`) AND the fallback at an index beyond 0.
///
/// Flippable: revert `gc.rs:referenced_fragments` to `placement.iter().enumerate()`;
/// with `placement: vec![]` the loop yields nothing → (1, frag(chunk,1)) is not in the
/// reference set → the orphan triggers `delete_fragment` → this goes red.
#[tokio::test]
async fn identity_fallback_rs_empty_placement_protects_index_above_zero() {
    let meta = MemMeta::default();
    let d1 = MemDServer::default();

    // Committed inode: RS{k:2, m:1}, placement: vec![] (pre-M3).
    // Fragment 1 → D-server 1 via identity fallback.
    let chunk: ChunkId = 0xF6_01;
    d1.put(frag(chunk, 1)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
            len: 5,
            placement: vec![], // pre-M3: empty, identity fallback for all 3 indices
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "fallback-rs-obj", 20, &record)
        .await
        .unwrap();

    // Stale orphan at (D-server 1, index 1), grace expired.
    mark_orphaned(&meta, 1, frag(chunk, 1), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    // Fleet only contains D-server 1 — the one with the orphaned fragment.
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(1, &d1)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "4b: RS + empty placement — committed fragment at index > 0 must not be reclaimed"
    );
    assert!(
        d1.get_fragment(frag(chunk, 1)).await.unwrap().is_some(),
        "4b: identity-fallback RS fragment at index 1 is NEVER deleted (issue #287)"
    );
}

/// **Regression for issue #287 — sub-case 4c: `EcScheme::ReedSolomon` + short placement
/// vector, orphan at a fallback index.**
///
/// An RS{k:2, m:1} chunk with `placement: vec![5]` has index 0 explicit (D-server 5)
/// and indices 1–2 resolved by identity fallback (index 1 → D-server 1, index 2 →
/// D-server 2). GC must protect the fragment at index 2 (D-server 2) even when a stale
/// orphan record points at it and `placement[2]` does not exist.
///
/// This proves the mixed-explicit/fallback case: `.get(i).unwrap_or(i)` where some
/// indices are present and others are not.
///
/// Flippable: revert `gc.rs:referenced_fragments` to `placement.iter().enumerate()`;
/// with `placement: vec![5]` the loop yields only `(0, dserver=5)` → (2, frag(chunk,2))
/// is absent → the orphan triggers `delete_fragment` → this goes red.
#[tokio::test]
async fn short_placement_vector_fallback_protects_fallback_index() {
    let meta = MemMeta::default();
    let d2 = MemDServer::default();

    // Committed inode: RS{k:2, m:1}, placement: vec![5] (short — only index 0 explicit).
    // Index 2 → D-server 2 via identity fallback.
    let chunk: ChunkId = 0xF6_02;
    d2.put(frag(chunk, 2)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
            len: 5,
            // Short vector: index 0 → D-server 5 (explicit), indices 1 and 2 fall back.
            placement: vec![5],
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "short-placement-obj", 30, &record)
        .await
        .unwrap();

    // Stale orphan at (D-server 2, index 2), grace expired.
    mark_orphaned(&meta, 2, frag(chunk, 2), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    // Fleet only contains D-server 2 — the one with the orphaned fragment.
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(2, &d2)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "4c: RS + short placement — committed fragment at fallback index 2 must not be reclaimed"
    );
    assert!(
        d2.get_fragment(frag(chunk, 2)).await.unwrap().is_some(),
        "4c: short-placement RS fragment at index 2 is NEVER deleted (issue #287)"
    );
}

// ---- issue #349 (mixed-era placement matrix): the brief's required RS{6,3} cells,
//      alongside the RS{2,1} 4a/4b/4c sub-cases above — closing the scheme-size gap
//      the #292 audit found (GC's empty/short matrix existed only at RS{2,1}).

/// RS{6,3} sibling of 4b: `placement: vec![]` (empty) — all 9 fragments resolve via
/// identity fallback. GC must protect a fragment at an index well above zero (7 of 9).
///
/// Flippable: revert `gc.rs:referenced_fragments` to `placement.iter().enumerate()`;
/// with `placement: vec![]` the loop yields nothing -> (7, frag(chunk,7)) is absent
/// from the reference set -> the orphan triggers `delete_fragment` -> this goes red.
#[tokio::test]
async fn identity_fallback_rs_6_3_empty_placement_protects_an_inner_index() {
    let meta = MemMeta::default();
    let d7 = MemDServer::default();

    // Committed inode: RS{k:6, m:3} (n=9), placement: vec![] (pre-M3).
    // Fragment 7 -> D-server 7 via identity fallback.
    let chunk: ChunkId = 0xF6_10;
    d7.put(frag(chunk, 7)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::ReedSolomon { k: 6, m: 3 },
            len: 5,
            placement: Vec::new(), // pre-M3: empty, identity fallback for all 9 indices
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "fallback-rs-6-3-obj", 40, &record)
        .await
        .unwrap();

    // Stale orphan at (D-server 7, index 7), grace expired.
    mark_orphaned(&meta, 7, frag(chunk, 7), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(7, &d7)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "rs(6,3) + empty placement — committed fragment at index 7 must not be reclaimed"
    );
    assert!(
        d7.get_fragment(frag(chunk, 7)).await.unwrap().is_some(),
        "identity-fallback rs(6,3) fragment at index 7 is NEVER deleted"
    );
}

/// RS{6,3} sibling of 4c: a SHORT placement vector — the first 3 indices explicit (on
/// D-servers 50,51,52, deliberately off their identity D server), the remaining 6
/// resolved by identity fallback. GC must protect a fallback-resolved fragment (index
/// 8) even when a stale orphan record points at it.
///
/// Flippable: revert `gc.rs:referenced_fragments` to `placement.iter().enumerate()`;
/// with `placement: vec![50, 51, 52]` the loop yields only indices 0..3 -> (8,
/// frag(chunk,8)) is absent -> the orphan triggers `delete_fragment` -> this goes red.
#[tokio::test]
async fn short_placement_vector_rs_6_3_fallback_protects_fallback_index() {
    let meta = MemMeta::default();
    let d8 = MemDServer::default();

    let chunk: ChunkId = 0xF6_11;
    d8.put(frag(chunk, 8)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::ReedSolomon { k: 6, m: 3 },
            len: 5,
            // Short vector: indices 0,1,2 explicit (off-identity), 3..9 fall back.
            placement: vec![50, 51, 52],
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "short-rs-6-3-obj", 41, &record)
        .await
        .unwrap();

    // Stale orphan at (D-server 8, index 8), grace expired.
    mark_orphaned(&meta, 8, frag(chunk, 8), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(8, &d8)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "rs(6,3) + short placement — committed fragment at fallback index 8 must not be \
         reclaimed"
    );
    assert!(
        d8.get_fragment(frag(chunk, 8)).await.unwrap().is_some(),
        "short-placement rs(6,3) fragment at fallback index 8 is NEVER deleted"
    );
}

// ---- criterion 5: malformed committed placement — GC fails safe (issue #348) ----
//
// ADR-0040 decisions 3–4 ("liberal read, strict maintenance"): a committed `placement`
// that is non-empty but of the WRONG length (`len != fragment_count()`) can only be
// truncation / corruption — no writer emits one. The maintenance loops MUST classify the
// committed placement BEFORE expanding it and MUST NEVER fabricate an identity entry for a
// malformed vector. GC fails safe: the chunk is treated as FULLY REFERENCED, so none of
// its fragments is ever reclaimed, and a malformed-placement signal is emitted.

/// **Issue #348 — GC fail-safe on a malformed committed placement.**
///
/// A committed `ReedSolomon { k: 4, m: 2 }` chunk has `fragment_count() == 6` but a
/// length-2 `placement` vector — malformed. The liberal `fragments()` expansion would
/// identity-fill the missing tail (index 5 → D-server 5), so GC's reference set would
/// protect `(D-server 5, index 5)` but NOT the chunk's real fragment sitting elsewhere —
/// a stale orphan for that real fragment would then be reclaimed: silent loss of a
/// fragment belonging to an already-corrupt chunk.
///
/// Pre-fix: `referenced_fragments` expands via `fragments()`, fabricating identity for the
/// tail; the physical fragment `(D-server 0, index 5)` is absent from the reference set →
/// the stale orphan wins → `delete_fragment` → the outcome is `Changed` and the byte is
/// gone.
/// Post-fix: `checked_fragments()` classifies the vector as malformed; the chunk is
/// recorded as fully referenced, so `(D-server 0, index 5)` is protected → the outcome is
/// `Satisfied` and the byte survives.
///
/// Flippable: revert `gc.rs:referenced_fragments` to expand via `chunk.fragments()` (the
/// liberal helper) and this goes red.
#[tokio::test]
async fn malformed_placement_gc_treats_chunk_as_fully_referenced() {
    let meta = MemMeta::default();
    let d0 = MemDServer::default();

    // A committed chunk: RS{4,2} (fragment_count == 6) with a length-2 placement — a
    // malformed (truncated/corrupt) committed record.
    let chunk: ChunkId = 0xF6_20;
    d0.put(frag(chunk, 5)).await;
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::ReedSolomon { k: 4, m: 2 },
            len: 5,
            // Non-empty, len 2 != fragment_count() 6 → malformed.
            placement: vec![0, 1],
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    metadata::create(&meta, ROOT, "malformed-rs-4-2-obj", 20, &record)
        .await
        .unwrap();

    // A stale orphan for the chunk's real fragment on d0 at index 5, grace expired. The
    // liberal expansion fabricates index 5 → D-server 5, so `(0, index 5)` is NOT in the
    // fabricated reference set; only the strict fail-safe (fully referenced) protects it.
    mark_orphaned(&meta, 0, frag(chunk, 5), 0).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // now = 1_000_000: far past the orphan grace.
    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Reconciled::Satisfied,
        "malformed placement: GC must reclaim nothing — the chunk is fully referenced"
    );
    assert!(
        d0.get_fragment(frag(chunk, 5)).await.unwrap().is_some(),
        "a fragment of a malformed-placement chunk is NEVER reclaimed (fail safe, #348)"
    );
}

// ---- criterion 3: grace window honoured (the flippable timing invariant) ----

#[tokio::test]
async fn honours_the_reader_safe_grace_window() {
    let meta = MemMeta::default();
    let d0 = MemDServer::default();

    // An orphan stranded at t=100, with a reader-safe window of 50 → reclaimable at
    // t >= 150.
    let chunk: ChunkId = 0xE5;
    d0.put(frag(chunk, 0)).await;
    mark_orphaned(&meta, 0, frag(chunk, 0), 100).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // WITHIN the window (now = 120 < 150): not reclaimed, and a reader holding the
    // prior version still resolves the fragment.
    let early = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, 120)
        .await
        .unwrap();
    assert_eq!(
        early,
        Reconciled::Satisfied,
        "nothing reclaimed within grace"
    );
    assert!(
        d0.get_fragment(frag(chunk, 0)).await.unwrap().is_some(),
        "an in-flight reader still resolves the fragment within the grace window"
    );

    // AFTER the window (now = 160 >= 150): reclaimed.
    let late = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, 160)
        .await
        .unwrap();
    assert_eq!(
        late,
        Reconciled::Changed,
        "reclaimed once the window elapsed"
    );
    assert!(
        d0.get_fragment(frag(chunk, 0)).await.unwrap().is_none(),
        "the orphan is reclaimed only after the reader-safe grace window"
    );
}

// ---- issue #650 (criterion 2 over an unreadable map): a committed chunk map GC cannot
// read blocks certification and exposes no fragment to reclamation ----

/// A **segmented** committed root names its chunks in `seg:` records under its own group;
/// here those records were never written at all, so the resolver (#649) reads the group's
/// bounded range, finds it empty, confirms against the live root that this is no benign
/// supersede/delete race, and reports [`wyrd_core::metadata::ChunkMapError::SegmentAbsent`].
/// GC cannot compute which fragments the object owns. Reading that root as "owns no chunks"
/// would leave every one of them unreferenced — and any that carries a lapsed orphan grace
/// record (a crashed earlier delete, a superseded generation) would go straight to
/// `delete_fragment`: a **live** object's bytes destroyed by a maintenance pass, silently
/// and permanently.
///
/// So the object is recorded as a blocker (`gc::ReferenceSet::unresolvable`), the set is
/// **incomplete**, and while it is, `gc::ReferenceSet::protects` withholds every fragment
/// in the fleet — including the unrelated, plainly collectable orphan below, which is what
/// proves the containment is fleet-wide rather than scoped to this object's own fragment.
/// The pass itself still **completes**: `Ok(Reconciled::Blocked)`, never an `Err` that would
/// end the step for every healthy object and stop the loops that follow it
/// ([`reconcile_step`]).
///
/// Flippable: read the shape as an empty chunk list instead of resolving it, and the pass
/// certifies `Satisfied` while deleting both fragments; every assertion below goes red.
#[tokio::test]
async fn a_segmented_root_gc_cannot_resolve_blocks_certification_and_reclaims_nothing() {
    // A committed root in the segmented shape, as its raw stored bytes: nothing publishes
    // one yet (`metadata::create` refuses to, until #653's staged-publication committer),
    // so the honest fixture is the value a later writer — or a rolled-back binary — will
    // leave in this store. Two segments tiling `size` under one segment group, and neither
    // `seg:` record was ever written — the real gap this rule exists for.
    const SEGMENTED_ROOT: &[u8] = br#"{"size":12,"chunk_map":{"group":{"nonce":"0123456789abcdef0123456789abcdef","epoch":1},"segment_count":2,"segments":[{"index":0,"byte_offset":0,"byte_len":5},{"index":1,"byte_offset":5,"byte_len":7}]},"state":"Committed","version":1}"#;

    let meta = MemMeta::default();
    let d0 = MemDServer::default();
    meta.commit(WriteBatch::new().put(metadata::inode_key(2), SEGMENTED_ROOT))
        .await
        .unwrap();

    // The fault the fixture carries: a fragment on d0 that this object owns, under a
    // long-lapsed orphan grace record. GC cannot tell that it does — the chunk ids live in
    // the unreadable `seg:` records, which is the whole hazard — so the reference set is
    // the only thing that could protect it, and it cannot be computed for this root.
    let seg_chunk: ChunkId = 0xF6;
    d0.put(frag(seg_chunk, 0)).await;
    mark_orphaned(&meta, 0, frag(seg_chunk, 0), 0)
        .await
        .unwrap();
    // A second orphan belonging to no committed map at all: collectable on any pass that
    // actually runs, so its survival distinguishes "contained" from "found nothing to do".
    let unrelated_chunk: ChunkId = 0xF7;
    d0.put(frag(unrelated_chunk, 0)).await;
    mark_orphaned(&meta, 0, frag(unrelated_chunk, 0), 0)
        .await
        .unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 0,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // now = 1_000_000: every grace window above is long elapsed.
    let outcome = reconcile_step(
        &zone,
        &custodian,
        Some(&ctx),
        None,
        None,
        None,
        None,
        1_000_000,
    )
    .await
    .expect("one unreadable object is contained, not an error that ends the step");
    // The POSITIVE match on the outcome this slice adds. (The bundle's added discriminator
    // file cannot name `Blocked` — it must compile against the pre-fix tree — so this is
    // where the exact contract is bound; `cargo xtask ci` runs it.)
    assert_eq!(
        outcome,
        Reconciled::Blocked,
        "an incomplete reference set must refuse to certify convergence"
    );
    assert!(
        d0.get_fragment(frag(seg_chunk, 0)).await.unwrap().is_some(),
        "a fragment of an object whose chunk map GC cannot read is NEVER reclaimed"
    );
    assert!(
        d0.get_fragment(frag(unrelated_chunk, 0))
            .await
            .unwrap()
            .is_some(),
        "the containment is fleet-wide while the set is incomplete: nothing at all is \
         reclaimed, not even an orphan of no committed map"
    );
}

// ---- #772 S5: a `pending:` value GC cannot read as an ordinary lease is skipped, not reclaimed ----

/// Collects what a `tracing` subscriber writes, so the leg below reads back the audit lines the
/// pass actually emitted rather than assuming them — the in-tree pattern of
/// `segmented_map_consumers.rs`'s `Capture`.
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

/// [`MemMeta`], answering `scan` in the order the test names; every other call goes straight
/// through. `MetadataStore::scan` leaves order unspecified, so a sweep over it must be right under
/// **every** order — and a `HashMap`'s order is one no test can name: over it, a sweep that
/// stopped at its first unreadable entry passed a fixed fixture whenever that entry came last.
struct ScanInOrder {
    meta: MemMeta,
    /// The keys `scan` yields first, in this order; a key not listed follows, in key order.
    order: Vec<Vec<u8>>,
}

#[async_trait]
impl MetadataStore for ScanInOrder {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.meta.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let rank = |key: &Vec<u8>| self.order.iter().position(|k| k == key);
        let mut hits = self.meta.scan(prefix).await?;
        hits.sort_by(|(a, _), (b, _)| {
            let (ra, rb) = (rank(a).unwrap_or(usize::MAX), rank(b).unwrap_or(usize::MAX));
            ra.cmp(&rb).then_with(|| a.cmp(b))
        });
        Ok(hits)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.meta.commit(batch).await
    }
}

/// What one seeded `pending:` entry is, and so what GC must do with it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Drawn {
    /// An ordinary lease at or before `now`: its byte is reclaimed and its entry retired.
    Expired,
    /// An ordinary lease still live: kept.
    Live,
    /// An owned multipart staging entry filed under `pending:`, minted through `wyrd-core`'s
    /// public checked path from this crate, its lease expired: skipped.
    Misfiled,
    /// A torn value — an `owner` without `staged`, the literal an outside crate can assemble —
    /// its lease expired: skipped.
    Torn,
    /// Bytes that are not a pending entry at all: skipped.
    Garbage,
}

/// Draw a population from `sim` as `(chunk, kind, stored value)` under distinct chunk ids: one
/// expired ordinary lease and one unreadable value, so every seed has a reclaim for a stalled scan
/// to miss, then up to six more entries of any kind. Every unreadable value carries a lease GC
/// would act on if it misread it as an ordinary one.
fn draw(sim: &mut Sim, now: u64) -> Vec<(ChunkId, Drawn, Bytes)> {
    const KINDS: [Drawn; 5] = [
        Drawn::Expired,
        Drawn::Live,
        Drawn::Misfiled,
        Drawn::Torn,
        Drawn::Garbage,
    ];
    let mut kinds = vec![Drawn::Expired, KINDS[2 + (sim.gen::<u32>() % 3) as usize]];
    for _ in 0..sim.gen::<u32>() % 7 {
        kinds.push(KINDS[(sim.gen::<u32>() % 5) as usize]);
    }
    let owner = || UploadId::new("a1".repeat(16)).unwrap();
    let ordinary = |lease_expiry_millis| PendingEntry {
        lease_expiry_millis,
        owner: None,
        staged: None,
    };
    let mut chunks = std::collections::BTreeSet::new();
    let mut population = Vec::new();
    for kind in kinds {
        let chunk = loop {
            let chunk = ChunkId::from(1 + sim.gen::<u32>() % 10_000);
            if chunks.insert(chunk) {
                break chunk;
            }
        };
        // At or before `now`, so `now` itself — the boundary — is drawn too.
        let expired = now - sim.gen::<u64>() % 500;
        let value = match kind {
            Drawn::Expired => metadata::encode(&ordinary(expired)),
            Drawn::Live => metadata::encode(&ordinary(now + 1 + sim.gen::<u64>() % 500)),
            Drawn::Misfiled => {
                let staged = StagedPlacement::new(EcScheme::None, vec![0]).unwrap();
                metadata::encode(&OwnedEntry::new(owner(), expired, staged).to_pending())
            }
            Drawn::Torn => metadata::encode(&PendingEntry {
                lease_expiry_millis: expired,
                owner: Some(owner()),
                staged: None,
            }),
            Drawn::Garbage => Bytes::from_static(b"not a pending entry"),
        };
        population.push((chunk, kind, value));
    }
    population
}

/// One GC pass over `population`, its `pending:` keys scanned in `order`; asserts what the pass
/// did with every entry and what it named on the audit seam.
async fn gc_pass_over(
    seed: u64,
    now: u64,
    population: &[(ChunkId, Drawn, Bytes)],
    order: Vec<Vec<u8>>,
) {
    let meta = ScanInOrder {
        meta: MemMeta::default(),
        order,
    };
    let d0 = MemDServer::default();
    for (chunk, _, value) in population {
        d0.put(frag(*chunk, 0)).await;
        let put = WriteBatch::new().put(metadata::pending_key(*chunk), value.clone());
        assert_eq!(meta.commit(put).await.unwrap(), CommitOutcome::Committed);
    }
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, &d0)];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let audit = Capture::default();
    let outcome = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
        .with_subscriber(tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(audit.clone()),
            ),
        ))
        .await
        .unwrap_or_else(|err| {
            panic!("seed {seed}: one unreadable pending entry must not fail the pass: {err}")
        });
    assert_eq!(outcome, Reconciled::Changed, "seed {seed}");

    for (chunk, kind, value) in population {
        let byte = d0.get_fragment(frag(*chunk, 0)).await.unwrap();
        let entry = meta.get(&metadata::pending_key(*chunk)).await.unwrap();
        if *kind == Drawn::Expired {
            assert!(
                byte.is_none() && entry.is_none(),
                "seed {seed}: the expired lease on chunk {chunk} was left in place — the pass \
                 stopped short of it"
            );
        } else {
            assert!(
                byte.is_some(),
                "seed {seed}: GC reclaimed chunk {chunk}'s byte on a {kind:?} value"
            );
            assert_eq!(
                entry.as_ref(),
                Some(value),
                "seed {seed}: the {kind:?} entry on chunk {chunk} must be left exactly as it was"
            );
        }
    }

    // Named for an operator: one audit line per skipped entry, on the GC audit seam, carrying the
    // key to repair — and one tick of the counter each.
    let logged = String::from_utf8(audit.0.lock().unwrap().clone()).unwrap();
    let named: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains(r#""action":"unreadable-pending-entry""#))
        .collect();
    let skipped: Vec<ChunkId> = population
        .iter()
        .filter(|(_, kind, _)| matches!(kind, Drawn::Misfiled | Drawn::Torn | Drawn::Garbage))
        .map(|(chunk, ..)| *chunk)
        .collect();
    assert_eq!(
        named.len(),
        skipped.len(),
        "seed {seed}: one audit line per skipped entry. got: {logged}"
    );
    for chunk in &skipped {
        let entry = format!(r#""entry":"pending:{chunk}""#);
        assert!(
            named.iter().any(|line| line.contains(&entry)
                && line.contains(r#""target":"wyrd.custodian.gc.audit""#)),
            "seed {seed}: the audit seam must name pending:{chunk}. got: {logged}"
        );
    }
    assert_eq!(
        logged.matches("gc_unreadable_pending_entries").count(),
        skipped.len(),
        "seed {seed}. got: {logged}"
    );
}

/// GC's expired-lease input classifies and skips a `pending:` value it cannot read as an ordinary
/// lease — an owned staging entry filed under the wrong key, a torn value, garbage — and goes on
/// with the rest (ADR-0045 decision 3, fail safe): the skipped value's byte is kept and its entry
/// left in place, while every expired ordinary lease beside it is still reclaimed. A `?`-abort on
/// the unreadable value would fail the whole step and strand that garbage; a scan that stopped at
/// it would strand whatever came after it. And the skip is not silent: each one is named on the
/// GC audit seam.
///
/// Seeded Tier 0 (ADR-0009): `wyrd_testkit::Sim` draws each seed's population and scan order, and
/// a failure names the seed that reproduces it. A pass reads the ledger in one sequential scan, so
/// what a seed varies is what that scan meets and in which order. Every seed is swept twice, in
/// its drawn order and in the reverse. With at least one expired ordinary lease and one unreadable
/// value in each, a pass that stopped at its first unreadable entry must miss an expired lease in
/// one of the two: to be reached in both orders, every expired lease would have to sit before the
/// first unreadable entry and also after the last. So what this proves does not depend on the
/// order a store happens to scan in.
#[tokio::test]
async fn expired_lease_input_skips_what_it_cannot_read_under_every_scan_order() {
    // A permissive global default, installed before any callsite a pass fires is first hit, so
    // none can latch `Interest::never` under the parallel harness and leave a capture empty
    // (#214; the guard `segmented_map_consumers.rs` documents).
    let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
    for seed in 0..32 {
        let mut sim = Sim::new(seed);
        let now = 1_000 + sim.gen::<u64>() % 1_000;
        let population = draw(&mut sim, now);
        let mut order: Vec<Vec<u8>> = population
            .iter()
            .map(|(chunk, ..)| metadata::pending_key(*chunk))
            .collect();
        // Fisher–Yates over the seeded RNG, as `erasure.rs`'s seeded property draws its subsets.
        for i in (1..order.len()).rev() {
            order.swap(i, (sim.gen::<u32>() as usize) % (i + 1));
        }
        let reversed = order.iter().rev().cloned().collect();
        gc_pass_over(seed, now, &population, order).await;
        gc_pass_over(seed, now, &population, reversed).await;
    }
}

// ---- #625: the reaper's marks are ones GC really reclaims, on the grace window ----

/// Decode `json` as the record type and re-encode it: the canonical bytes the store's decoders
/// require.
macro_rules! canonical {
    ($record:ty, $json:expr) => {{
        let value: $record = metadata::decode($json.as_bytes()).expect("a legal record");
        metadata::encode(&value)
    }};
}

/// Every fragment position of `chunk`: fragment `i` on `placement[i]`.
fn positions(chunk: &ChunkRef) -> Vec<(DServerId, FragmentId)> {
    chunk
        .placement
        .iter()
        .enumerate()
        .map(|(i, &dserver)| (dserver, frag(chunk.id, i as u16)))
        .collect()
}

const T0: u64 = 100 * 24 * 60 * 60 * 1_000;
const DAY: u64 = 24 * 60 * 60 * 1_000;
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };

/// The fixture of the reaper's leg A against the manual clock at [`T0`], as one batch: `mpuctl`
/// counting one session under `profile`, and an `Open` session only the idle arm can reap —
/// created 14 days before `T0`, its newest progress 10 days before, every lease lapsed 9 days
/// before — holding one committed part over `committed` and a crashed in-flight part's residue
/// (a slot and an owned entry, no part record) over `in_flight`.
fn idle_session(
    id: &UploadId,
    committed: &ChunkRef,
    in_flight: &ChunkRef,
    profile: &Budget,
) -> WriteBatch {
    let stored = String::from_utf8(metadata::encode(profile).to_vec()).unwrap();
    let ledger = format!(
        "{{\"count\":1,\"max_sessions\":{},\"profile\":{stored}}}",
        profile.max_sessions()
    );
    let session = format!(
        "{{\"parent\":42,\"object\":\"bucket/object\",\"created_at_millis\":{},\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{id}\",\"epoch\":0,\"attempts\":0,\
         \"state\":{{\"kind\":\"Open\"}}}}",
        T0 - 14 * DAY
    );
    let progress = T0 - 10 * DAY;
    let lapsed = T0 - 9 * DAY;
    let chunks = String::from_utf8(metadata::encode(&vec![committed.clone()]).to_vec()).unwrap();
    let digest = "11".repeat(32);
    let part = format!(
        "{{\"chunks\":{chunks},\"len\":4096,\"digest\":\"{digest}\",\
         \"committed_at_millis\":{progress},\"session_epoch\":0}}"
    );
    let summary = format!(
        "{{\"chunks\":1,\"len\":4096,\"digest\":\"{digest}\",\"committed_at_millis\":{progress}}}"
    );
    let slot = format!(
        "{{\"part_number\":2,\"attempt_id\":\"{}\",\"reserved_at_millis\":{progress},\
         \"lease_expiry_millis\":{lapsed}}}",
        "ab".repeat(16)
    );
    let staged = StagedPlacement::new(RS21, in_flight.placement.clone()).unwrap();
    let owned = OwnedEntry::new(id.clone(), lapsed, staged).to_pending();
    let one = PartNumber::new(1).unwrap();
    let two = PartNumber::new(2).unwrap();
    WriteBatch::new()
        .put(MPUCTL_KEY.to_vec(), canonical!(AdmissionRecord, ledger))
        .put(mpu_key(id), canonical!(SessionRecord, session))
        .put(part_key(id, one), canonical!(PartRecord, part))
        .put(psum_key(id, one), canonical!(PartSummary, summary))
        .put(
            slot_key(id, SlotIndex::new(0).unwrap()),
            canonical!(SlotRecord, slot),
        )
        .put(sidx_key(id, two, in_flight.id), metadata::encode(&owned))
}

/// One RS(2,1) chunk on `placement`.
fn rs21(id: ChunkId, placement: [DServerId; 3]) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: 4_096,
        placement: placement.to_vec(),
    }
}

/// **The reaper's acceptance, physically** (#625; the multipart reaper's leg A,
/// `crates/server/tests/multipart_reaper.rs`, over in-memory stores). An `Open` session only the
/// idle arm can reap ([`idle_session`]) holds one committed part and a crashed in-flight part's
/// residue. Fenced and drained to convergence by the reaper's pass (`reconcile_step` with the
/// reaper and no fleet: the operator one-shot's shape), it leaves an `orphan:` mark on every
/// fragment position of both byte sets, stamped `T0` by the one clock. The fragments are then on
/// the fleet, and GC reclaims **none** of them in its one pass a millisecond before the grace
/// window closes and **every one** in its one pass at it.
///
/// Its red is not this test's to show: it calls `reconcile_step` with the reaper input, which a
/// tree without the reaper does not compile. The same-file red→green is the subprocess test's.
#[tokio::test]
async fn reaper_marks_are_reclaimed_by_gc_at_the_grace_window() {
    const GRACE: u64 = 50_000;
    let meta = MemMeta::default();
    let id = UploadId::new("a1".repeat(16)).unwrap();
    let committed = rs21(0xA1_0001, [1, 2, 3]);
    let in_flight = rs21(0xA1_0002, [4, 5, 6]);
    let seeded = idle_session(&id, &committed, &in_flight, &Budget::shipped());
    assert_eq!(meta.commit(seeded).await.unwrap(), CommitOutcome::Committed);

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let clock = ManualClock::new(T0);
    let policy = ReaperPolicy::default();
    let reaper = ReaperContext {
        meta: &meta,
        clock: &clock,
        clock_source: WALL_CLOCK_SOURCE,
        policy: &policy,
    };
    // Converge: at most four passes, none held.
    for pass in 0.. {
        if meta.get(&mpu_key(&id)).await.unwrap().is_none() {
            break;
        }
        assert!(pass < 4, "the session is torn down within four passes");
        let outcome = reconcile_step(&zone, &custodian, None, None, None, None, Some(&reaper), T0)
            .await
            .unwrap();
        assert_ne!(outcome, Reconciled::Blocked, "pass {pass}");
    }
    for prefix in [
        b"part:".as_slice(),
        b"psum:",
        b"sidx:",
        b"slot:",
        b"retire:",
    ] {
        assert!(meta.scan(prefix).await.unwrap().is_empty(), "{prefix:?}");
    }

    // Both byte sets on the fleet: one D server per position.
    let servers: Vec<MemDServer> = (0..=6).map(|_| MemDServer::default()).collect();
    let marked: Vec<(DServerId, FragmentId)> = positions(&committed)
        .into_iter()
        .chain(positions(&in_flight))
        .collect();
    for &(dserver, at) in &marked {
        servers[dserver as usize].put(at).await;
        let mark = meta
            .get(&metadata::orphan_key(dserver, at))
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("a mark on {dserver}/{at:?}"));
        let mark = metadata::decode_orphan_mark(&mark).unwrap();
        assert_eq!(mark.orphaned_at_millis(), T0, "stamped by the one clock");
    }
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .enumerate()
        .map(|(i, s)| (i as DServerId, s as &dyn ChunkStore))
        .collect();
    let gc = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: GRACE,
        expired_pending: ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    let present = || async {
        let mut present = 0;
        for &(dserver, at) in &marked {
            if servers[dserver as usize]
                .get_fragment(at)
                .await
                .unwrap()
                .is_some()
            {
                present += 1;
            }
        }
        present
    };
    // ONE GC pass a millisecond inside the grace window: nothing is deleted.
    reconcile_step(
        &zone,
        &custodian,
        Some(&gc),
        None,
        None,
        None,
        None,
        T0 + GRACE - 1,
    )
    .await
    .unwrap();
    assert_eq!(
        present().await,
        marked.len(),
        "nothing is reclaimed inside the grace window"
    );
    for &(dserver, at) in &marked {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_some(),
            "the mark on {dserver}/{at:?} stands inside the grace window"
        );
    }
    // ONE GC pass at the grace window: every fragment of both byte sets is deleted, by that pass.
    let reclaimed = reconcile_step(
        &zone,
        &custodian,
        Some(&gc),
        None,
        None,
        None,
        None,
        T0 + GRACE,
    )
    .await
    .unwrap();
    assert_eq!(reclaimed, Reconciled::Changed);
    assert_eq!(
        present().await,
        0,
        "every fragment is reclaimed by the one pass at the grace window"
    );
    for &(dserver, at) in &marked {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_none(),
            "the mark on {dserver}/{at:?} is gone with its fragment"
        );
    }
}

/// One step of the deployed loop's reconstruction pass over `meta` (`run_reconstruction_until`'s
/// shape): the reconstruction input over `fleet` and the reaper input, one clock behind both.
async fn deployed_step(
    meta: &MemMeta,
    fleet: &[(DServerId, &dyn ChunkStore)],
    clock: &ManualClock,
) -> Reconciled {
    deployed_step_on(meta, fleet, clock).await.unwrap()
}

/// [`deployed_step`] over any store, answering what the step answered.
async fn deployed_step_on(
    meta: &dyn MetadataStore,
    fleet: &[(DServerId, &dyn ChunkStore)],
    clock: &ManualClock,
) -> std::result::Result<Reconciled, ReconcileError> {
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let policy = ReaperPolicy::default();
    let topology = Topology::default();
    let ctx = ReconstructionContext {
        meta,
        fleet,
        topology: &topology,
        unreachable: &[],
        clock,
        staged_write_window_millis: W_WRITE_MILLIS,
        operator_fleet_size: fleet.len(),
        tombstone: policy.tombstone(),
    };
    let reaper = ReaperContext {
        meta,
        clock,
        clock_source: WALL_CLOCK_SOURCE,
        policy: &policy,
    };
    let now = wyrd_testkit::Clock::now_millis(clock);
    reconcile_step(
        &zone,
        &custodian,
        None,
        None,
        Some(&ctx),
        None,
        Some(&reaper),
        now,
    )
    .await
}

/// Every key and value `meta` holds.
fn snapshot(meta: &MemMeta) -> std::collections::BTreeMap<Vec<u8>, Bytes> {
    meta.kv
        .lock()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// **The deployed loop's step, with reconstruction and the reaper both passed** (#625). Under a
/// ledger whose budget profile is not the custodian's, the step is `Blocked` and changes nothing:
/// leg A's idle session is not fenced, and an upload already `Aborting` — its `retire:bytes:`
/// obligation, its part and its owned residue, all work the retirement leg would do in this step
/// — is byte for byte as it was. Under the custodian's own profile, ONE step fences the idle
/// session and the retirement leg after the reaper walks and drains it: every fragment position
/// of both its byte sets carries the walk's mark in that step, and later steps delete it.
#[tokio::test]
async fn deployed_step_with_reconstruction_and_reaper_refuses_or_drains_in_one_step() {
    let servers: Vec<MemDServer> = (0..=6).map(|_| MemDServer::default()).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .enumerate()
        .map(|(i, s)| (i as DServerId, s as &dyn ChunkStore))
        .collect();
    let clock = ManualClock::new(T0);
    let id = UploadId::new("d1".repeat(16)).unwrap();
    let committed = rs21(0xD1_0001, [1, 2, 3]);
    let in_flight = rs21(0xD1_0002, [4, 5, 6]);

    // Mismatched: the ledger stores twice the shipped `W_ref`.
    let other: Budget = metadata::decode(
        String::from_utf8(metadata::encode(&Budget::shipped()).to_vec())
            .unwrap()
            .replace(
                &format!("\"w_ref\":{}", Budget::shipped().w_ref()),
                &format!("\"w_ref\":{}", 2 * Budget::shipped().w_ref()),
            )
            .as_bytes(),
    )
    .expect("a legal profile");
    assert_ne!(other, Budget::shipped());
    let meta = MemMeta::default();
    let seeded = idle_session(&id, &committed, &in_flight, &other);
    assert_eq!(meta.commit(seeded).await.unwrap(), CommitOutcome::Committed);
    // The upload already `Aborting`: fenced by the one teardown every writer of the edge shares.
    let ended = UploadId::new("d2".repeat(16)).unwrap();
    let ended_open = format!(
        "{{\"parent\":42,\"object\":\"bucket/ended\",\"created_at_millis\":{},\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{ended}\",\"epoch\":0,\"attempts\":0,\
         \"state\":{{\"kind\":\"Open\"}}}}",
        T0 - 14 * DAY
    );
    let ended_open: SessionRecord = metadata::decode(ended_open.as_bytes()).unwrap();
    let teardown = ended_open.open_teardown(&ended).unwrap();
    let residue = rs21(0xD2_0002, [4, 5, 6]);
    let staged = StagedPlacement::new(RS21, residue.placement.clone()).unwrap();
    let owned = OwnedEntry::new(ended.clone(), T0 - 9 * DAY, staged).to_pending();
    let aborting = WriteBatch::new()
        .put(mpu_key(&ended), metadata::encode(teardown.session()))
        .put(
            teardown.obligation().key(),
            metadata::encode(teardown.obligation().payload()),
        )
        .put(
            sidx_key(&ended, PartNumber::new(2).unwrap(), residue.id),
            metadata::encode(&owned),
        );
    assert_eq!(
        meta.commit(aborting).await.unwrap(),
        CommitOutcome::Committed
    );
    let before = snapshot(&meta);
    assert!(before.contains_key(&teardown.obligation().key()));

    let outcome = deployed_step(&meta, &fleet, &clock).await;

    assert_eq!(outcome, Reconciled::Blocked, "the profile check refuses");
    assert_eq!(snapshot(&meta), before, "the store is untouched");

    // Matching: the same session under the custodian's own profile.
    let meta = MemMeta::default();
    let seeded = idle_session(&id, &committed, &in_flight, &Budget::shipped());
    assert_eq!(meta.commit(seeded).await.unwrap(), CommitOutcome::Committed);

    let outcome = deployed_step(&meta, &fleet, &clock).await;

    assert_eq!(outcome, Reconciled::Changed);
    let record = meta
        .get(&mpu_key(&id))
        .await
        .unwrap()
        .expect("not deleted yet");
    let record = wyrd_core::multipart::decode_session_record(&record).unwrap();
    assert_eq!(
        record.state(),
        &wyrd_core::multipart::SessionState::Aborting {},
        "fenced in this step"
    );
    for (dserver, at) in positions(&committed)
        .into_iter()
        .chain(positions(&in_flight))
    {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_some(),
            "drained in the same step: {dserver}/{at:?} is marked"
        );
    }
    for _ in 0..4 {
        if meta.get(&mpu_key(&id)).await.unwrap().is_none() {
            break;
        }
        deployed_step(&meta, &fleet, &clock).await;
    }
    assert!(
        meta.get(&mpu_key(&id)).await.unwrap().is_none(),
        "deleted within four more steps"
    );
}

/// A [`MemMeta`] whose repair-queue read fails every time — the read reconstruction's pass makes
/// first (`wyrd_core::repair::queued_repairs`), and one neither the reaper nor the retirement leg
/// makes.
struct RepairQueueUnreadable(MemMeta);

#[async_trait]
impl MetadataStore for RepairQueueUnreadable {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.0.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        if prefix.starts_with(wyrd_core::repair::REPAIR_PREFIX) {
            return Err("an injected repair-queue read fault".into());
        }
        self.0.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        if prefix.starts_with(wyrd_core::repair::REPAIR_PREFIX) {
            return Err("an injected repair-queue read fault".into());
        }
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.commit(batch).await
    }
}

/// **A reconstruction fault does not starve the reaper or the drain** (#625). The deployed loop's
/// step carries both the reconstruction and the reaper inputs, over a store whose repair-queue
/// read fails every interval. Each step still returns reconstruction's error — it is not
/// swallowed — but only after the reaper and the retirement leg ran: the first step fences leg
/// A's idle session and marks every fragment position of both its byte sets, and within four more
/// steps the session is deleted and its admission slot released, every one of them answering the
/// same error.
#[tokio::test]
async fn a_reconstruction_fault_does_not_starve_the_reaper_or_the_drain() {
    let servers: Vec<MemDServer> = (0..=6).map(|_| MemDServer::default()).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .enumerate()
        .map(|(i, s)| (i as DServerId, s as &dyn ChunkStore))
        .collect();
    let clock = ManualClock::new(T0);
    let id = UploadId::new("e1".repeat(16)).unwrap();
    let committed = rs21(0xE1_0001, [1, 2, 3]);
    let in_flight = rs21(0xE1_0002, [4, 5, 6]);
    let meta = RepairQueueUnreadable(MemMeta::default());
    let seeded = idle_session(&id, &committed, &in_flight, &Budget::shipped());
    assert_eq!(meta.commit(seeded).await.unwrap(), CommitOutcome::Committed);

    let first = deployed_step_on(&meta, &fleet, &clock).await;

    let fault = first.expect_err("the reconstruction error is returned, not swallowed");
    assert!(fault.to_string().contains("repair-queue"), "{fault}");
    let record = meta
        .get(&mpu_key(&id))
        .await
        .unwrap()
        .expect("not deleted yet");
    let record = wyrd_core::multipart::decode_session_record(&record).unwrap();
    assert_eq!(
        record.state(),
        &wyrd_core::multipart::SessionState::Aborting {},
        "the reaper fenced it in the failing step"
    );
    for (dserver, at) in positions(&committed)
        .into_iter()
        .chain(positions(&in_flight))
    {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_some(),
            "the drain ran in the failing step: {dserver}/{at:?} is marked"
        );
    }
    for _ in 0..4 {
        if meta.get(&mpu_key(&id)).await.unwrap().is_none() {
            break;
        }
        assert!(deployed_step_on(&meta, &fleet, &clock).await.is_err());
    }
    assert!(
        meta.get(&mpu_key(&id)).await.unwrap().is_none(),
        "deleted within four more failing steps"
    );
    let ledger = meta.get(MPUCTL_KEY).await.unwrap().expect("the ledger");
    assert_eq!(
        wyrd_core::multipart::decode_admission_record(&ledger)
            .unwrap()
            .count(),
        0,
        "the admission slot is released"
    );
}

// ---- `G_orphan` (#1098): the grace the deployed pass reads, pinned at its boundary tick ----

/// An over-age `Completing@3` upload against the manual clock at `now`, as one batch: `mpuctl`
/// counting it under the shipped profile, the session — created 40 days before `now`, fenced an
/// hour before — one committed part over `committed`, and the `seg:` record its attempt wrote over
/// it.
fn over_age_completing(id: &UploadId, committed: &ChunkRef, now: u64) -> WriteBatch {
    let profile = Budget::shipped();
    let stored = String::from_utf8(metadata::encode(&profile).to_vec()).unwrap();
    let ledger = format!(
        "{{\"count\":1,\"max_sessions\":{},\"profile\":{stored}}}",
        profile.max_sessions()
    );
    let session = format!(
        "{{\"parent\":42,\"object\":\"bucket/object\",\"created_at_millis\":{},\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{id}\",\"epoch\":3,\"attempts\":2,\
         \"state\":{{\"kind\":\"Completing\",\"fenced_at_millis\":{},\"segments_written\":1,\
         \"publish_target\":{{\"parent\":42,\"name\":\"bucket/object\",\"epoch\":3}}}}}}",
        now - 40 * DAY,
        now - 60 * 60 * 1_000
    );
    let chunks = String::from_utf8(metadata::encode(&vec![committed.clone()]).to_vec()).unwrap();
    let digest = "22".repeat(32);
    let at = now - 3 * DAY;
    let part = format!(
        "{{\"chunks\":{chunks},\"len\":4096,\"digest\":\"{digest}\",\
         \"committed_at_millis\":{at},\"session_epoch\":2}}"
    );
    let summary = format!(
        "{{\"chunks\":1,\"len\":4096,\"digest\":\"{digest}\",\"committed_at_millis\":{at}}}"
    );
    let group = metadata::SegmentGroup::new(id.as_str(), 3).unwrap();
    let segment = metadata::SegmentRecord::new(vec![committed.clone()], 0).unwrap();
    let one = PartNumber::new(1).unwrap();
    WriteBatch::new()
        .put(MPUCTL_KEY.to_vec(), canonical!(AdmissionRecord, ledger))
        .put(mpu_key(id), canonical!(SessionRecord, session))
        .put(part_key(id, one), canonical!(PartRecord, part))
        .put(psum_key(id, one), canonical!(PartSummary, summary))
        .put(
            metadata::seg_key(&group, 0).unwrap(),
            metadata::encode(&segment),
        )
}

/// **`G_orphan`'s boundary tick, on the value the deployed pass reads** (#1098; `0016:1478-1480`,
/// the clock-lifecycle row `0016:2518`). `G_orphan` is [`G_ORPHAN_MILLIS`]; this leg pins its
/// value, 60 s, and the tick it sets. That the deployed GC pass hands GC this constant as its
/// grace holds by construction, not by a test: `crates/server/src/custodian.rs` defines
/// `GC_GRACE_WINDOW_MILLIS` as `G_ORPHAN_MILLIS`. The server's boundary legs
/// (`crates/server/tests/custodian_gc.rs`, `within_grace` and `at_boundary`) pin only that the
/// deployed loop's grace has this value; while the CLI's `LEASE_TTL_MILLIS` is also 60 s, no test
/// can tell which of the two the loop reads. This leg also holds **both** strict bounds over the
/// late-write deadlines: `G_orphan > W_write + δ_clock` and `G_orphan > W_repoint + W_write +
/// δ_clock`.
///
/// GC's orphan-identity gate is closed until a valid marker has certified and one grace window has
/// passed since (#1176), so the store starts with none: full passes — a deployed step, then a GC
/// pass — until the cleanup writes the marker, then the clock moves one `G_orphan` on, and the
/// gate is open from there. Then an over-age `Completing` upload is fenced by the reaper and its
/// teardown drained, its committed part's fragments on the fleet: every position of the part
/// carries a mark the drain stamped `orphaned_at` = the clock's reading. GC holds every fragment in
/// its one pass a millisecond before `orphaned_at + G_orphan` — on the mark's own grace, the gate
/// already open — and reclaims every one in its one pass at exactly that tick: GC's inclusive
/// check, `now >= orphaned_at + grace`.
#[tokio::test]
async fn a_fence_drains_marks_reclaimable_at_exactly_g_orphan_once_the_gate_is_open() {
    use wyrd_custodian::gc::{
        DELTA_CLOCK_MILLIS, G_ORPHAN_MILLIS, LATE_WRITE_DEADLINE_MILLIS, W_REPOINT_MILLIS,
    };
    assert_eq!(
        G_ORPHAN_MILLIS, 60_000,
        "the deployed grace: 60 s, unchanged"
    );
    // Both strict bounds, at build time as `wyrd-custodian` holds them.
    const {
        assert!(G_ORPHAN_MILLIS > W_WRITE_MILLIS + DELTA_CLOCK_MILLIS);
        assert!(G_ORPHAN_MILLIS > W_REPOINT_MILLIS + W_WRITE_MILLIS + DELTA_CLOCK_MILLIS);
    };
    assert_eq!(
        LATE_WRITE_DEADLINE_MILLIS,
        W_REPOINT_MILLIS + W_WRITE_MILLIS + DELTA_CLOCK_MILLIS
    );

    // No marker: the gate is shut until the cleanup certifies.
    let meta = MemMeta {
        kv: Mutex::new(HashMap::new()),
    };
    let servers: Vec<MemDServer> = (0..=3).map(|_| MemDServer::default()).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .enumerate()
        .map(|(i, s)| (i as DServerId, s as &dyn ChunkStore))
        .collect();
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let gc = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: G_ORPHAN_MILLIS,
        expired_pending: ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    let gc_pass = |now: u64| {
        let (zone, custodian, gc) = (&zone, &custodian, &gc);
        async move {
            reconcile_step(zone, custodian, Some(gc), None, None, None, None, now)
                .await
                .unwrap()
        }
    };
    let clock = ManualClock::new(T0);

    // 1. Full passes until the marker is written; then one grace window.
    let mut certified = None;
    for _ in 0..4 {
        deployed_step(&meta, &fleet, &clock).await;
        gc_pass(wyrd_testkit::Clock::now_millis(&clock)).await;
        if let Some(marker) = meta.get(MARKER_KEY).await.unwrap() {
            certified = Some(Marker::decode(&marker).expect("a marker the gate reads"));
            break;
        }
    }
    let certified = certified.expect("the cleanup certifies an empty ledger within four passes");
    clock.advance(G_ORPHAN_MILLIS);
    let fenced_at = wyrd_testkit::Clock::now_millis(&clock);
    assert!(
        fenced_at >= certified.certified_at_millis() + G_ORPHAN_MILLIS,
        "the gate is open from here on"
    );

    // 2. An over-age `Completing` upload, its part's fragments on the fleet; the reaper fences it
    //    and its teardown drains, the clock still.
    let id = UploadId::new("b2".repeat(16)).unwrap();
    let committed = rs21(0xB2_0001, [1, 2, 3]);
    let seeded = over_age_completing(&id, &committed, fenced_at);
    assert_eq!(meta.commit(seeded).await.unwrap(), CommitOutcome::Committed);
    let marked = positions(&committed);
    for &(dserver, at) in &marked {
        servers[dserver as usize].put(at).await;
    }
    for step in 0.. {
        if meta.get(&mpu_key(&id)).await.unwrap().is_none() {
            break;
        }
        assert!(step < 4, "the upload is torn down within four steps");
        deployed_step(&meta, &fleet, &clock).await;
    }
    assert!(
        meta.scan(b"retire:").await.unwrap().is_empty(),
        "nothing is owed"
    );
    for &(dserver, at) in &marked {
        let mark = meta
            .get(&metadata::orphan_key(dserver, at))
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("a mark on {dserver}/{at:?}"));
        let mark = metadata::decode_orphan_mark(&mark).unwrap();
        assert_eq!(
            mark.orphaned_at_millis(),
            fenced_at,
            "stamped by the one clock"
        );
        assert!(!mark.is_reclaiming());
    }
    let present = || async {
        let mut present = 0;
        for &(dserver, at) in &marked {
            if servers[dserver as usize]
                .get_fragment(at)
                .await
                .unwrap()
                .is_some()
            {
                present += 1;
            }
        }
        present
    };

    // 3. One tick before `orphaned_at + G_orphan`: held on the mark's own grace.
    gc_pass(fenced_at + G_ORPHAN_MILLIS - 1).await;
    assert_eq!(
        present().await,
        marked.len(),
        "nothing reclaimed a tick early"
    );
    for &(dserver, at) in &marked {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_some(),
            "the mark on {dserver}/{at:?} stands"
        );
    }

    // 4. At exactly `orphaned_at + G_orphan`: every fragment reclaimed, by that one pass.
    let reclaimed = gc_pass(fenced_at + G_ORPHAN_MILLIS).await;
    assert_eq!(reclaimed, Reconciled::Changed);
    assert_eq!(
        present().await,
        0,
        "every fragment reclaimed at the boundary tick"
    );
    for &(dserver, at) in &marked {
        assert!(
            meta.get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_none(),
            "the mark on {dserver}/{at:?} is gone with its fragment"
        );
    }
}
