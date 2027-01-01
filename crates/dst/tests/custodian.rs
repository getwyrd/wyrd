//! Tier-0 **custodian property campaign** — the consolidated M3 verification gate
//! (proposal 0005 §"DST and tests (the heart of M3)", `0005:369-411`; the graduation
//! criteria `0005:500-502`; PR-sequence slice 8 `0005:541-545`; ADR-0009). M3's four
//! custodian loops (GC #142, scrub #143, reconstruction #144, rebalance #145) shipped
//! with *per-slice* tests; this suite is the **campaign** that sweeps seeds over the
//! eight §13/§10 properties continuously inside the deterministic simulator (`0005:371`).
//!
//! Every property runs through the **real** [`reconcile_step`] fenced control point over
//! the `MetadataStore` / `ChunkStore` trait seams (Option A — no deployed custodian
//! process exists yet, `0005:524-527`). The faults are drawn from the run **seed** via
//! the testkit storage-fault seam ([`SeededStorageFaults`] — the bit-rot / fragment-loss
//! and D-server-kill seam this slice adds, `0005:434-435`), so the whole campaign is a pure
//! function of its seed: a bug-finding seed replays the *same* killed/rotted servers and
//! is committed as a permanent regression ([`REGRESSION_SEEDS`], ADR-0009).
//!
//! The eight Tier-0 properties (the six of `0005:378-403`, plus the two crash-window
//! edges #199 adds — property 2 covers the commit-boundary crash, properties 7 and 8 the
//! near edge of the write step and the reader's atomic flip across the repoint):
//!   1. **Reconstruct-to-full-redundancy (Q1)** — kill a D server; reconstruction
//!      rebuilds onto a healthy server in a **distinct failure domain**, and reads
//!      **never error during repair** (`0005:381-384`).
//!   2. **Commit-point-atomic repair under crash** — a crash before the
//!      version-conditional commit leaves the chunk **fully old, never a hybrid**, and
//!      the placed-but-uncommitted fragment is **collectable garbage, not corruption**
//!      (`0005:385-389`).
//!   3. **Scrub detects bit-rot then reconstructs (Q2)** — scrub excludes a
//!      checksum-failing shard, flags corruption, and reconstruction restores
//!      redundancy; a failing shard is **never decoded** (`0005:390-393`).
//!   4. **GC reclaims only true orphans (Q3)** — interrupted-write garbage is reclaimed
//!      after the grace window; a **referenced** fragment is **never** deleted, and an
//!      in-flight reader within the grace window is **never torn** (`0005:394-397`).
//!   5. **Fenced stale leader** — a deposed custodian lands **no** location update
//!      (fencing token + version CAS), even racing the new leader (`0005:398-399`).
//!   6. **Durability-plane emission** — under-replicated count **rises then returns to
//!      zero** as repair completes; queue depth + time-to-repair are emitted and correct
//!      (`0005:400-403`).
//!   7. **Crash mid-write commits nothing** (#199) — a crash *inside* the fragment-write
//!      step (before the write is durable) places **nothing** and never reaches the commit:
//!      the chunk map is fully old, the obligation stays queued, and the restart repairs.
//!      The near edge of the window property 2 covers from the commit boundary.
//!   8. **Reader flips atomically across the repoint** (#199) — a reader racing the single
//!      version-conditional commit observes the placement **fully old XOR fully new, never a
//!      mix**; both an old-placement and a new-placement reader read the correct object.
//!
//! Tier-1 (dm-flakey/dm-error + Jepsen) and Tier-2 (single-node kill-and-reconstruct)
//! are the **deferred-posture** deliverables (`0005:405-411`): they need the block layer
//! / a real node and are observed off-Check, not in this worktree.
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`, which sweeps 50 seeds); a normal
//! `cargo test` neither builds nor runs this file.

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;
use wyrd_chunk_format::CORE_HEADER_LEN;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState, PendingEntry,
};
use wyrd_core::multipart::{
    decode_part_record, decode_retire_obligation, decode_session_record, mpu_key, part_key,
    part_range, sidx_key, sidx_range, OwnedEntry, PartNumber, PartScope, RetireMode, RetireToken,
    StagedPlacement, UploadId, MPU_PREFIX,
};
use wyrd_core::placement::Topology;
use wyrd_core::read::{read_object, read_object_from};
use wyrd_core::repair;
use wyrd_core::write;
use wyrd_core::write::write_new_object_placed;
use wyrd_custodian::orphan_identity::{Marker, MARKER_KEY};
use wyrd_custodian::{
    mark_orphaned, reconcile_after_restore, reconcile_step, Custodian, DurabilityTelemetry,
    ExpiredPendingPolicy, ExporterConfig, FencedZone, GcContext, Reconciled, ReconstructionContext,
    ScrubContext,
};
// The DST determinism barrier preamble (ADR-0035): declaring every campaign property
// through this macro installs the permissive global `tracing` default unbypassably.
use wyrd_dst::{dst_campaign_test, dst_replay_test};
use wyrd_testkit::{SeededStorageFaults, StorageFault};
use wyrd_traits::{
    chunk_hex, BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health,
    MetadataStore, PlacementChunkStore, Result, WriteBatch,
};

// The DST tier's **second** `MetadataStore` implementation — the deterministic
// simulated-TiKV model whose every read and commit spans real madsim await boundaries
// (`network_hop`). Property 11 below needs those boundaries: they are what lets a genuinely
// concurrent writer land *between* the post-restore pass's two readings of the committed
// namespace, which an in-memory store that never yields cannot produce.
#[path = "support/mod.rs"]
mod support;
use support::{sim_commit_unknown_result, SimTikvMetadataStore, SIM_COMMIT_UNKNOWN_RESULT};

// ---- in-memory trait stores (backend-agnostic; the loops are proven over the seams) ----

/// A trivial in-memory metadata store (the same shape the per-slice custodian tests use).
#[derive(Default)]
struct MemMeta {
    kv: Mutex<HashMap<Vec<u8>, Bytes>>,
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

/// Open the orphan-identity gate (#1083) on `meta` as a cleanup that certified at instant 0, before
/// any restore, leaves it: GC judges a mark by its own event from one grace window on, which no
/// mark stamped at or after instant 0 reaches earlier anyway. The properties that call this are
/// about GC's judgement once the gate is open; the gate itself, and the cleanup that opens it, are
/// proven in `crates/custodian/tests/orphan_identity_cleanup.rs`.
async fn open_the_gate(meta: &dyn MetadataStore) {
    let marker = Marker::new(None, 0).expect("no restore generation");
    let mut batch = WriteBatch::new();
    batch
        .puts
        .push((MARKER_KEY.to_vec(), Bytes::from(marker.encode())));
    assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
}

/// A **crash-injecting** metadata store wrapping a [`MemMeta`]: while *armed*, it drops
/// the reconstruction loop's **version-conditional repoint commit** — the single batch
/// carrying a positive precondition (`require`, `0005:351-354`) — without applying it,
/// modelling the custodian **dying just before its commit lands** (`0005:385-386`). The
/// rebuilt fragments are already written (repair writes them *before* the commit,
/// `0005:325`), so what survives a crash is exactly a placed-but-uncommitted fragment;
/// the committed chunk map is untouched. At the store boundary a crash-before-commit and
/// a lost CAS are indistinguishable — both leave the inode at its prior value — so this
/// is a faithful Tier-0 crash model. Disarm to let the restarted custodian complete.
struct CrashMeta {
    inner: MemMeta,
    armed: AtomicBool,
}

impl CrashMeta {
    fn new() -> Self {
        Self {
            inner: MemMeta::default(),
            armed: AtomicBool::new(false),
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Relaxed);
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Relaxed);
    }
}

#[async_trait]
impl MetadataStore for CrashMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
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
        // The version-conditional repoint is the *only* commit that rewrites the placement
        // record; crash on it (apply nothing) when armed. The destination pre-mark before it
        // (`wyrd_custodian`'s committed-move rule, #1084) and the intent / enqueue / drain
        // commits write no placement record and are left to apply.
        if self.armed.load(Ordering::Relaxed) && rewrites_placement(&batch) {
            return Ok(CommitOutcome::Conflict);
        }
        self.inner.commit(batch).await
    }
}

/// Whether `batch` rewrites a placement record — a flat object's `inode:` record or one `seg:`
/// record: the repoint a reconstruction or rebalance move commits last, after the destination
/// pre-mark and the fragment write. Neither of those earlier commits, nor any intent, enqueue or
/// drain commit, writes such a key.
fn rewrites_placement(batch: &WriteBatch) -> bool {
    batch.puts.iter().any(|(key, _)| holds_placement(key))
}

/// Whether `key` is a placement record's: a flat object's `inode:` record or one `seg:` record.
fn holds_placement(key: &[u8]) -> bool {
    key.starts_with(b"inode:") || key.starts_with(b"seg:")
}

/// A **crash-injecting** D server wrapping a [`MemDServer`]: while *armed*, every
/// `put_fragment` **fails without storing**, modelling the custodian **dying mid-write** —
/// the rebuilt fragment never reaching durable storage. This crashes the repair *strictly
/// earlier* than [`CrashMeta`] (which drops the commit *after* the fragment is written):
/// the two bracket the whole "fragment writes → commit" window of the heart-of-M3 loop
/// (`reconstruction.rs:389-414` then `416-445`). The repair writes the fragment **before**
/// the commit (`0005:325`), so a `put` that never completes leaves NOTHING placed — not
/// even collectable garbage — and the version-conditional commit is never reached, so the
/// chunk map is untouched (`0005:277`). The error propagates out of `repair_chunk`'s
/// `put_fragment(..).await?` (`reconstruction.rs:407`) as a `ReconcileError::Store`, the
/// trait-boundary shape of a custodian that died with the write in flight. Disarm to let
/// the restarted custodian finish.
struct CrashStore<'a> {
    inner: &'a MemDServer,
    armed: &'a AtomicBool,
}

#[async_trait]
impl ChunkStore for CrashStore<'_> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        if self.armed.load(Ordering::Relaxed) {
            // The write dies in flight: nothing is stored, and the fault surfaces to the
            // reconciler exactly as a real backend's interrupted write would.
            return Err(Box::new(std::io::Error::other(
                "simulated mid-write crash: the rebuilt fragment write never completed",
            )));
        }
        self.inner.put_fragment(id, fragment, deadline_millis).await
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.inner.health().await
    }
}

/// One D server's fragment bytes — a deliberately dumb `ChunkStore` holding the **real**
/// stored fragment bytes (so checksums verify and a rebuilt shard round-trips).
///
/// A write that carries a deadline is judged as every D server judges one — refused at or past it
/// before anything is stored (`WriteDeadlineExpired::if_elapsed`), and refused certification if
/// the clock reads at or past it once the bytes are stored
/// (`WriteDeadlineExpired::if_publication_unverified`) — on the clock the pass that sent it reads
/// ([`servers_on`]), so a move's deadline is exactly the one a conforming D server enforces. A
/// server built with no clock ([`servers`], for a property whose passes send no such write)
/// refuses to judge one at all: a property cannot run a mover against it unnoticed.
#[derive(Default)]
struct MemDServer {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
    clock: Option<wyrd_testkit::ManualClock>,
}

impl MemDServer {
    /// The clock a deadline-bearing write is judged on.
    fn judge(&self) -> &wyrd_testkit::ManualClock {
        self.clock.as_ref().expect(
            "a deadline-bearing write reached a D server with no clock: build the fleet with \
             `servers_on` and the clock the pass reads",
        )
    }
}

#[async_trait]
impl ChunkStore for MemDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        if let Some(deadline) = deadline_millis {
            let now = wyrd_testkit::Clock::now_millis(self.judge());
            if let Some(refusal) = wyrd_traits::WriteDeadlineExpired::if_elapsed(id, deadline, now)
            {
                return Err(Box::new(refusal));
            }
        }
        self.frags.lock().unwrap().insert(id, fragment);
        if let Some(deadline) = deadline_millis {
            let now = wyrd_testkit::Clock::now_millis(self.judge());
            if let Some(unverified) =
                wyrd_traits::WriteDeadlineExpired::if_publication_unverified(id, deadline, now)
            {
                return Err(Box::new(unverified));
            }
        }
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

/// A **placement-aware** fleet over several [`MemDServer`]s: it routes `_at` calls to the
/// D server the placement record names, so the read path (and the write fan-out) resolve
/// each fragment from its recorded location — the seam a custodian re-placement flips.
struct Fleet<'a> {
    servers: Vec<(DServerId, &'a MemDServer)>,
}

impl<'a> Fleet<'a> {
    fn store(&self, dserver: DServerId) -> Option<&'a MemDServer> {
        self.servers
            .iter()
            .find(|(id, _)| *id == dserver)
            .map(|(_, s)| *s)
    }
}

#[async_trait]
impl ChunkStore for Fleet<'_> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        if let Some(store) = self.store(DServerId::from(id.index)) {
            store.put_fragment(id, fragment, deadline_millis).await?;
        }
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        for (_, store) in &self.servers {
            if let Some(bytes) = store.get_fragment(id).await? {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        let mut all = Vec::new();
        for (_, store) in &self.servers {
            all.extend(store.list_fragments().await?);
        }
        Ok(all)
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        for (_, store) in &self.servers {
            store.delete_fragment(id).await?;
        }
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

#[async_trait]
impl PlacementChunkStore for Fleet<'_> {
    async fn get_fragment_at(&self, dserver: DServerId, id: FragmentId) -> Result<Option<Bytes>> {
        match self.store(dserver) {
            Some(store) => store.get_fragment(id).await,
            None => Ok(None),
        }
    }

    async fn put_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        if let Some(store) = self.store(dserver) {
            store.put_fragment(id, fragment, deadline_millis).await?;
        }
        Ok(())
    }
}

// ---- a lightweight `tracing` metric capture (import-light; deterministic under madsim) ----

/// A minimal [`tracing_subscriber::Layer`] that records the **numeric values** a metric
/// event carries, so the durability-plane emission (property 6) can be asserted by exact
/// emitted value — the ILLUSTRATIVE in-process assertion mechanism the telemetry seam
/// permits (`crates/custodian/src/telemetry.rs`). It pulls in no OpenTelemetry runtime,
/// so it is fully deterministic under the simulator (the dual-export surface itself is
/// BINDING and proven under the per-slice tests, ADR-0012).
#[derive(Clone, Default)]
struct MetricCapture {
    events: Arc<Mutex<Vec<(String, u64)>>>,
}

impl MetricCapture {
    /// Every value emitted for the metric field `name`, in emission order.
    fn values(&self, name: &str) -> Vec<u64> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| *v)
            .collect()
    }
}

struct CaptureVisitor<'a>(&'a mut Vec<(String, u64)>);

impl tracing::field::Visit for CaptureVisitor<'_> {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.push((field.name().to_string(), value));
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        if value >= 0 {
            self.0.push((field.name().to_string(), value as u64));
        }
    }

    fn record_debug(&mut self, _field: &tracing::field::Field, _value: &dyn std::fmt::Debug) {}
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for MetricCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut guard = self.events.lock().unwrap();
        let mut visitor = CaptureVisitor(&mut guard);
        event.record(&mut visitor);
    }
}

// The `tracing` interest-cache determinism barrier this campaign depends on is no longer a
// per-test convention here: it is a substrate property installed unconditionally by the
// `dst_campaign_test!` preamble (`crates/dst/src/lib.rs`, ADR-0035). Every property below is
// declared through that macro, so the permissive global default is installed (fail-loud,
// once) before any callsite is hit — a property cannot be written without it. The superseded
// per-test `install_metric_dispatch()` is gone (#242, #243).

// ---- helpers ----

const ROOT: InodeId = 0;
const INODE: InodeId = 1;
const CHUNK: ChunkId = 0xC0FFEE;
/// RS(2,1): `k = 2` data + `m = 1` parity = `n = 3` fragments, placed on servers 0,1,2
/// across domains A,B,C (server 3 = domain D is the spare a rebuild can flip onto). The
/// smallest scheme that is genuinely erasure-coded and survives one loss — so a read is
/// always satisfiable from `k` survivors throughout a single-server kill.
const K: usize = 2;
const M: usize = 1;
const N: usize = K + M;

fn frag(index: u16) -> FragmentId {
    FragmentId {
        chunk: CHUNK,
        index,
    }
}

/// Domain label for a server id: 0→A, 1→B, 2→C, 3→D (the four-domain topology).
fn domain_letter(id: DServerId) -> &'static str {
    ["A", "B", "C", "D"][id as usize]
}

/// A four-domain topology A..D (servers 0..3).
fn four_domains() -> Topology {
    let mut t = Topology::default();
    t.register(0, "A")
        .register(1, "B")
        .register(2, "C")
        .register(3, "D");
    t
}

/// The **healthy** view reconstruction sees after server `victim` is killed: every server
/// except the victim, each registered under its domain. The victim's domain leaves the
/// topology, so the one free domain a rebuilt fragment lands on is D (server 3) — distinct
/// from both survivors (`0005:382-383`).
fn healthy_view(victim: u16, d: &[MemDServer; 4]) -> (Topology, Vec<(DServerId, &dyn ChunkStore)>) {
    let mut topo = Topology::default();
    let mut fleet: Vec<(DServerId, &dyn ChunkStore)> = Vec::new();
    for id in 0u64..4 {
        if id as u16 == victim {
            continue;
        }
        topo.register(id, domain_letter(id));
        fleet.push((id, &d[id as usize]));
    }
    (topo, fleet)
}

async fn elect(coord: &MemCoordination, zone_key: &str) -> (FencedZone, Custodian) {
    let leader = Custodian::elect(coord, zone_key).await.unwrap();
    let mut zone = FencedZone::new();
    zone.install(leader.leadership());
    (zone, leader)
}

async fn read_inode(meta: &dyn MetadataStore) -> InodeRecord {
    let bytes = meta
        .get(&metadata::inode_key(INODE))
        .await
        .unwrap()
        .expect("inode present");
    metadata::decode(&bytes).unwrap()
}

/// Write one RS(2,1) chunk via the real write path, placed across distinct domains
/// (servers 0,1,2). Returns the original object bytes. Generic over the metadata store so
/// both [`MemMeta`] and [`CrashMeta`] drive it.
async fn write_rs_2_1(meta: &impl MetadataStore, fleet: &Fleet<'_>) -> Vec<u8> {
    let data = b"reconstruct this erasure-coded chunk, every byte of it".to_vec();
    let topo = four_domains();
    let outcome = write_new_object_placed(
        meta,
        fleet,
        ROOT,
        "obj",
        INODE,
        &data,
        data.len(),
        EcScheme::ReedSolomon {
            k: K as u8,
            m: M as u8,
        },
        &topo,
        || 0,
        1_000,
        || CHUNK,
    )
    .await
    .unwrap();
    assert_eq!(outcome, CommitOutcome::Committed);
    assert_eq!(
        read_inode(meta).await.chunk_map.as_flat().unwrap()[0].placement,
        vec![0, 1, 2],
        "RS(2,1) placed across distinct domains A,B,C (servers 0,1,2)"
    );
    data
}

/// Apply a storage-fault plan to the stored fragment bytes: `Lost` drops the byte (a
/// killed D server / disk loss), `BitRot` flips a payload byte so the shard fails its
/// self-describing checksum. Fragment index `i` lives on server `i` (placement [0,1,2]).
async fn apply_storage_faults(d: &[MemDServer; 4], plan: &SeededStorageFaults) {
    for (&i, &fault) in plan.faults() {
        let f = frag(i as u16);
        match fault {
            StorageFault::Lost => {
                d[i].delete_fragment(f).await.unwrap();
            }
            StorageFault::BitRot => {
                let mut bytes = d[i].get_fragment(f).await.unwrap().unwrap().to_vec();
                // Flip the first payload byte (past the self-describing header) so the
                // crc32c no longer matches — bit rot the checksum must catch.
                bytes[CORE_HEADER_LEN as usize] ^= 0xff;
                d[i].put_fragment(f, Bytes::from(bytes), None)
                    .await
                    .unwrap();
            }
        }
    }
}

/// Assert the chunk is back at **full redundancy**: every placed fragment is present and
/// verifies its checksum, and the `n` fragments occupy `n` distinct failure domains.
async fn assert_full_redundancy(record: &InodeRecord, d: &[MemDServer; 4]) {
    let placement = &record.chunk_map.as_flat().unwrap()[0].placement;
    assert_eq!(placement.len(), N, "n fragments placed");
    let mut domains = HashSet::new();
    for (index, &server) in placement.iter().enumerate() {
        let bytes = d[server as usize]
            .get_fragment(frag(index as u16))
            .await
            .unwrap()
            .expect("fragment present after repair");
        assert!(
            repair::fragment_intact(
                &bytes,
                frag(index as u16),
                EcScheme::ReedSolomon {
                    k: K as u8,
                    m: M as u8
                }
            ),
            "fragment {index} verifies its checksum and belongs to the chunk"
        );
        domains.insert(domain_letter(server));
    }
    assert_eq!(
        domains.len(),
        N,
        "n fragments on n distinct failure domains"
    );
}

/// Four D servers that judge no deadline: for a property whose passes send no deadline-bearing
/// write ([`MemDServer`]).
fn servers() -> [MemDServer; 4] {
    Default::default()
}

/// Four D servers that judge every write's deadline on `clock` — the clock the pass that writes
/// to them reads (ADR-0009: one clock for the move's lifecycle).
fn servers_on(clock: &wyrd_testkit::ManualClock) -> [MemDServer; 4] {
    std::array::from_fn(|_| MemDServer {
        frags: Mutex::default(),
        clock: Some(clock.clone()),
    })
}

fn fleet_of(d: &[MemDServer; 4]) -> Fleet<'_> {
    Fleet {
        servers: vec![(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])],
    }
}

// ---- property 1 (Q1): reconstruct-to-full-redundancy; reads never error during repair --

async fn prop_reconstruct_to_full_redundancy(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let data = write_rs_2_1(&meta, &fleet).await;

    // KILL a seed-chosen D server holding a fragment (0..N): its fragment is lost, so the
    // chunk is under-replicated. A health report enqueues it on the shared repair queue.
    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    // Reads succeed THROUGHOUT — degraded, read around the loss via the k survivors.
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data.clone()),
        "object reads correctly while under-replicated (seed killed D server {victim})"
    );

    // Reconstruction sees only the healthy fleet/topology (the victim is gone).
    let (topo, healthy) = healthy_view(victim, &d);
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-reconstruction").await;
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500)
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Changed, "the chunk was reconstructed");

    // Obligation drained; exactly ONE version-conditional commit; full redundancy.
    assert!(
        repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the repair obligation is drained by the reconstruction commit"
    );
    let record = read_inode(&meta).await;
    assert_eq!(record.version, 2, "exactly one version-conditional commit");
    assert!(
        !record.chunk_map.as_flat().unwrap()[0]
            .placement
            .contains(&victim.into()),
        "the killed server no longer holds a referenced fragment"
    );
    assert_full_redundancy(&record, &d).await;

    // Reads still succeed and return the same bytes — full redundancy, atomic flip.
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data),
        "object reads correctly after repair (full redundancy, atomic flip)"
    );
}

// ---- property 2: commit-point-atomic repair under crash (never a hybrid) ----

async fn prop_commit_point_atomic_under_crash(rng: &mut ChaCha8Rng) {
    let meta = CrashMeta::new();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let data = write_rs_2_1(&meta, &fleet).await;

    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    let (topo, healthy) = healthy_view(victim, &d);
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-crash").await;

    // CRASH the custodian just before its version-conditional commit lands. The store answers
    // the dropped commit as a lost CAS with the object's root unmoved, so the pass, where it
    // lives to answer at all, does not certify: the repair is still owed (#1084).
    meta.arm();
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Reconciled::Blocked,
        "a repair whose commit never landed, its object unmoved, was certified"
    );

    // FULLY OLD, NEVER A HYBRID: the inode is untouched — version and placement unchanged.
    let crashed = read_inode(&meta).await;
    assert_eq!(crashed.version, 1, "no version-conditional commit landed");
    assert_eq!(
        crashed.chunk_map.as_flat().unwrap()[0].placement,
        vec![0, 1, 2],
        "the committed placement is fully old — never a torn/hybrid chunk"
    );
    assert!(
        !repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the obligation stays queued for the restarted custodian"
    );

    // The placed-but-uncommitted rebuilt fragment is on server 3 (the free domain) but is
    // referenced by NO committed chunk map — collectable garbage, not corruption.
    assert!(
        d[3].get_fragment(frag(victim)).await.unwrap().is_some(),
        "the rebuilt fragment was placed before the (crashed) commit"
    );
    assert!(
        !crashed.chunk_map.as_flat().unwrap()[0]
            .placement
            .contains(&3),
        "the placed-but-uncommitted fragment is unreferenced garbage, not part of the chunk"
    );

    // Reads STILL succeed (degraded, read around the loss) — no corruption from the crash.
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data.clone()),
        "the object reads correctly after the crash (no hybrid, no corruption)"
    );

    // RESTART: the custodian comes back and completes to full redundancy — fully new.
    meta.disarm();
    pass_clock.set(600);
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 600)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Reconciled::Changed,
        "the restarted custodian repairs"
    );
    let record = read_inode(&meta).await;
    assert_eq!(
        record.version, 2,
        "exactly one commit on the successful pass"
    );
    assert!(
        repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the obligation is drained once repair commits"
    );
    assert_full_redundancy(&record, &d).await;
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data),
        "fully new after restart: the chunk reads correctly at full redundancy"
    );
}

// ---- property 3 (Q2): scrub detects bit-rot then reconstructs ----

async fn prop_scrub_detects_bit_rot_then_reconstructs(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(200);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let data = write_rs_2_1(&meta, &fleet).await;

    // BIT-ROT a seed-chosen referenced fragment (0..N) in place — a present-but-corrupt
    // shard scrub must catch, exclude, and enqueue (never silently absorb).
    let rot = SeededStorageFaults::pick(rng, N, 1, StorageFault::BitRot);
    let victim = *rot.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &rot).await;

    // SCRUB through the real control point: walk referenced fragments, verify checksums.
    let full: Vec<(DServerId, &dyn ChunkStore)> =
        vec![(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let scrub_ctx = ScrubContext {
        meta: &meta,
        fleet: &full,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-scrub").await;
    let scrubbed = reconcile_step(
        &zone,
        &custodian,
        None,
        Some(&scrub_ctx),
        None,
        None,
        None,
        100,
    )
    .await
    .unwrap();
    assert_eq!(
        scrubbed,
        Reconciled::Changed,
        "scrub detected the bit-flip on server {victim} and enqueued it"
    );
    assert_eq!(
        repair::queued_repairs(&meta).await.unwrap(),
        vec![CHUNK],
        "scrub enqueued the corrupt chunk on the shared repair queue"
    );

    // RECONSTRUCT: the checksum-failing shard is excluded (never decoded) and rebuilt in
    // place from the survivors; the free domain among {victim's, D} is the victim's own.
    let topo = four_domains();
    let recon_ctx = ReconstructionContext {
        meta: &meta,
        fleet: &full,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: full.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let repaired = reconcile_step(
        &zone,
        &custodian,
        None,
        None,
        Some(&recon_ctx),
        None,
        None,
        200,
    )
    .await
    .unwrap();
    assert_eq!(repaired, Reconciled::Changed);
    assert!(
        repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the corruption obligation is drained once the shard is rebuilt"
    );
    let rebuilt = d[victim as usize]
        .get_fragment(frag(victim))
        .await
        .unwrap()
        .unwrap();
    assert!(
        repair::fragment_intact(
            &rebuilt,
            frag(victim),
            EcScheme::ReedSolomon {
                k: K as u8,
                m: M as u8
            }
        ),
        "the rebuilt fragment verifies its checksum (the corrupt shard was never decoded)"
    );
    let record = read_inode(&meta).await;
    assert_full_redundancy(&record, &d).await;
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data),
        "the object reads correctly after the corrupt shard is reconstructed around"
    );
}

// ---- property 4 (Q3): GC reclaims only true orphans ----

const LIVE: ChunkId = 0x11;
const LEASED: ChunkId = 0x22;
const ORPH_OLD: ChunkId = 0x33;
const ORPH_NEW: ChunkId = 0x44;

/// Commit an inode whose single (un-erasure-coded) chunk's fragment 0 is placed on
/// `dserver` — a committed reference GC must never reclaim.
async fn commit_reference(meta: &MemMeta, dserver: DServerId) {
    let record = InodeRecord {
        size: 5,
        chunk_map: vec![ChunkRef {
            id: LIVE,
            scheme: EcScheme::None,
            len: 5,
            placement: vec![dserver],
        }]
        .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    let outcome = metadata::create(meta, ROOT, "live", INODE, &record)
        .await
        .unwrap();
    assert_eq!(outcome, CommitOutcome::Committed);
}

async fn prop_gc_reclaims_only_true_orphans(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    open_the_gate(&meta).await;
    let d = servers();

    // Seed-vary the clock so the timing invariants are exercised across the sweep while
    // the grace inequalities hold by construction.
    let grace = 50u64;
    let now = 1_000 + (rng.next_u32() as u64 % 1_000); // 1000..2000
    let reclaimable_at = now - grace - 1; // strictly past the grace window
    let within_at = now; // now < within_at + grace → still within grace
    let lease_expiry = now - 1; // an expired pending lease

    // A committed reference GC must leave alone — with a STALE, long-expired orphan
    // record pointing at the very same fragment, so the **reference check** is the only
    // thing protecting the bytes (negating it reclaims a referenced fragment — the
    // silent-corruption flip).
    let live = FragmentId {
        chunk: LIVE,
        index: 0,
    };
    d[0].put_fragment(live, Bytes::from_static(b"live"), None)
        .await
        .unwrap();
    commit_reference(&meta, 0).await;
    mark_orphaned(&meta, 0, live, reclaimable_at).await.unwrap();

    // (a) leased garbage behind an expired pending lease (interrupted write, `0005:289`).
    d[1].put_fragment(
        FragmentId {
            chunk: LEASED,
            index: 0,
        },
        Bytes::from_static(b"leak"),
        None,
    )
    .await
    .unwrap();
    metadata::put_pending(
        &meta,
        LEASED,
        &PendingEntry {
            lease_expiry_millis: lease_expiry,
            owner: None,
            staged: None,
        },
    )
    .await
    .unwrap();

    // (b) an orphan past its grace window (reclaimable) and (c) one within it (reader-safe).
    let old = FragmentId {
        chunk: ORPH_OLD,
        index: 0,
    };
    let new = FragmentId {
        chunk: ORPH_NEW,
        index: 0,
    };
    d[2].put_fragment(old, Bytes::from_static(b"old"), None)
        .await
        .unwrap();
    d[3].put_fragment(new, Bytes::from_static(b"new"), None)
        .await
        .unwrap();
    mark_orphaned(&meta, 2, old, reclaimable_at).await.unwrap();
    mark_orphaned(&meta, 3, new, within_at).await.unwrap();

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc").await;
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: grace,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Reconciled::Changed,
        "GC reclaimed collectable bytes"
    );

    // NEVER reclaim a referenced fragment; reclaim the expired-lease byte and the
    // past-grace orphan; NEVER tear the within-grace orphan an in-flight reader holds.
    assert!(
        d[0].get_fragment(FragmentId {
            chunk: LIVE,
            index: 0
        })
        .await
        .unwrap()
        .is_some(),
        "a fragment a committed chunk map references is NEVER reclaimed"
    );
    assert!(
        d[1].get_fragment(FragmentId {
            chunk: LEASED,
            index: 0
        })
        .await
        .unwrap()
        .is_none(),
        "the byte behind the expired pending lease is reclaimed"
    );
    assert!(
        d[2].get_fragment(old).await.unwrap().is_none(),
        "an orphan past its reader-safe grace window is reclaimed"
    );
    assert!(
        d[3].get_fragment(new).await.unwrap().is_some(),
        "an orphan within its grace window is never reclaimed (the in-flight reader is safe)"
    );
}

// ---- property 5: a fenced stale leader lands no location update ----

async fn prop_fenced_stale_leader_lands_nothing(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    write_rs_2_1(&meta, &fleet).await;

    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    let (topo, healthy) = healthy_view(victim, &d);
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };

    // Two leadership terms: the first leader is deposed, the second is current. `zone`
    // installs both, so its fence rises to the usurper's term.
    let coord = MemCoordination::new();
    let deposed = Custodian::elect(&coord, "zone-fence").await.unwrap();
    let usurper = Custodian::elect(&coord, "zone-fence").await.unwrap();
    assert!(
        usurper.term() > deposed.term(),
        "a later leadership term carries a strictly greater fencing token"
    );
    let mut zone = FencedZone::new();
    zone.install(deposed.leadership());
    zone.install(usurper.leadership());

    // The DEPOSED leader is fenced out — its reconciliation is rejected and NOTHING lands.
    let rejected = reconcile_step(&zone, &deposed, None, None, Some(&ctx), None, None, 500).await;
    assert!(
        rejected.is_err(),
        "a deposed leader's reconciliation is rejected by its stale fencing token"
    );
    let after_deposed = read_inode(&meta).await;
    assert_eq!(
        after_deposed.version, 1,
        "the fenced leader landed no location update"
    );
    assert!(
        !repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the obligation is untouched by the fenced leader"
    );

    // The CURRENT leader acts and repairs.
    let outcome = reconcile_step(&zone, &usurper, None, None, Some(&ctx), None, None, 500)
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Changed);
    let after_current = read_inode(&meta).await;
    assert_eq!(
        after_current.version, 2,
        "the current leader's repair commits exactly once"
    );

    // Even RACING after the new leader, the deposed leader still lands nothing.
    pass_clock.set(600);
    let raced = reconcile_step(&zone, &deposed, None, None, Some(&ctx), None, None, 600).await;
    assert!(raced.is_err(), "the deposed leader stays fenced");
    assert_eq!(
        read_inode(&meta).await.version,
        2,
        "no further update lands — the deposed leader changed nothing, even racing"
    );
}

// ---- property 6: durability-plane emission rises then returns to zero ----

async fn prop_durability_emission_rises_then_returns_to_zero(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    write_rs_2_1(&meta, &fleet).await;

    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    let (topo, healthy) = healthy_view(victim, &d);
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-telemetry").await;

    // PASS 1 — under-replicated: the count RISES, queue depth and time-to-repair emit.
    let rise = MetricCapture::default();
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500)
        .with_subscriber(tracing_subscriber::registry().with(rise.clone()))
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Changed);
    assert_eq!(
        rise.values("gauge.reconstruction_under_replicated"),
        vec![1],
        "the under-replicated count rises to 1 after the injected loss"
    );
    assert_eq!(
        rise.values("histogram.reconstruction_queue_depth"),
        vec![1],
        "the repair-queue depth is emitted and correct (one obligation observed)"
    );
    assert_eq!(
        rise.values("histogram.reconstruction_time_to_repair_millis"),
        vec![500],
        "a time-to-repair sample is emitted at the repair instant"
    );

    // PASS 2 — repaired: the count RETURNS TO ZERO and the queue is drained.
    let settle = MetricCapture::default();
    pass_clock.set(600);
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 600)
        .with_subscriber(tracing_subscriber::registry().with(settle.clone()))
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Satisfied);
    assert_eq!(
        settle.values("gauge.reconstruction_under_replicated"),
        vec![0],
        "the under-replicated count returns to zero once repair completes"
    );
    assert_eq!(
        settle.values("histogram.reconstruction_queue_depth"),
        vec![0],
        "the repair-queue depth is back to zero (drained)"
    );
    assert!(
        settle
            .values("histogram.reconstruction_time_to_repair_millis")
            .is_empty(),
        "no repair is dispatched once the chunk is at full redundancy"
    );
}

// ---- property 6b: the telemetry seam's own provider is released by its last owner (#1264) ----
//
// Property 6, like every property here, reads metrics through `MetricCapture`, which builds no
// OpenTelemetry provider. This one builds the real provider, through the `wyrd-telemetry` seam a
// custodian role owns (`DurabilityTelemetry`), and pins who releases it.
//
// Only `DurabilityTelemetry` handles own the provider. The `metrics_layer()` bridge, and every
// `tracing` dispatch built over it, hold a weak reference. That is the #1264 fix: `tracing-core`
// 0.1.36 drops dispatch handles while it holds its dispatcher-registry lock, and a release logs
// through `tracing`, so a release run by a dispatch's drop could wait on that lock forever. The
// forced race is `crates/telemetry/tests/meter_drop_under_dispatch_rebuild.rs`. Here, per seed,
// simulated writers record through both dispatch shapes the roles use, `metrics_dispatch()` and
// a subscriber composed from `metrics_layer()`. Then every handle goes, the two dispatches and a
// seed-drawn number of `DurabilityTelemetry` clones, each in its own task after a seed-drawn
// delay, so some seeds drop a dispatch last and some a handle. The property:
//
// 1. every count recorded reached the provider, read back from its Prometheus surface;
// 2. the release ran exactly once, in the drop of the last `DurabilityTelemetry`, whichever
//    handle went last. A dispatch's drop never runs it. Before #1264, a dispatch that went last
//    did;
// 3. the release ran inside the simulator, without a panic, and completely: the SDK's
//    `MeterProvider.Drop` through `MeterProvider.Drop.ShutdownCompleted`. madsim refuses OS
//    threads (std panics on its failed `pthread_attr_init`), so a release moved onto a thread of
//    its own fails here.
//
// Prometheus only: the OTLP reader runs a thread of its own, so a simulation cannot build one.

/// The window, in simulated milliseconds, that property 6b's seed-drawn delays fall in.
const RELEASE_SPAN: u32 = 50;

/// The SDK's first and last line when it releases a provider (`opentelemetry_sdk` 0.33.1,
/// `SdkMeterProviderInner::drop`).
const PROVIDER_DROP_STARTED: &str = "MeterProvider.Drop";
const PROVIDER_DROP_COMPLETED: &str = "MeterProvider.Drop.ShutdownCompleted";

/// One handle on the provider that property 6b drops.
enum TelemetryHandle {
    Owner(DurabilityTelemetry),
    Dispatch(tracing::Dispatch),
}

/// What one of property 6b's drops ran.
struct HandleDrop {
    /// The handle was a `DurabilityTelemetry` clone, not a dispatch.
    owner: bool,
    /// It was the last `DurabilityTelemetry` clone alive.
    last_owner: bool,
    /// The OpenTelemetry log events the drop emitted.
    events: Vec<&'static str>,
}

/// Passes on the names of the OpenTelemetry SDK's own log events.
struct SdkEvents(mpsc::Sender<&'static str>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SdkEvents {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target().starts_with("opentelemetry") {
            let _ = self.0.send(event.metadata().name());
        }
    }
}

/// The OpenTelemetry log events `run` emitted, through a dispatch scoped around it. A Prometheus
/// provider's release logs all of its lines on the thread, here the task, that drops its last
/// owner.
fn sdk_events_during(run: impl FnOnce()) -> Vec<&'static str> {
    let (tx, rx) = mpsc::channel();
    let recorder = tracing::Dispatch::new(tracing_subscriber::registry().with(SdkEvents(tx)));
    tracing::dispatcher::with_default(&recorder, run);
    rx.try_iter().collect()
}

/// The probe counter's total on the provider's Prometheus surface.
fn release_probe_total(telemetry: &DurabilityTelemetry) -> u64 {
    let exposition = telemetry.gather_prometheus().expect("a Prometheus surface");
    exposition
        .lines()
        .filter(|line| line.starts_with("dst_release_probe_total"))
        .filter_map(|line| line.rsplit_once(char::is_whitespace))
        .filter_map(|(_, value)| value.trim().parse::<f64>().ok())
        .map(|value| value as u64)
        .sum()
}

async fn prop_telemetry_provider_released_by_its_last_owner(rng: &mut ChaCha8Rng) {
    let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus)
        .expect("a Prometheus provider builds inside the simulator");
    let dispatches = [
        telemetry.metrics_dispatch(),
        tracing::Dispatch::new(tracing_subscriber::registry().with(telemetry.metrics_layer())),
    ];

    // 1. Simulated writers, each through one of the two dispatch shapes.
    let mut expected = 0_u64;
    let mut writers = Vec::new();
    for _ in 0..2 + rng.next_u32() % 5 {
        let dispatch = dispatches[rng.next_u32() as usize % dispatches.len()].clone();
        let amount = 1 + u64::from(rng.next_u32() % 9);
        let delays: Vec<u64> = (0..1 + rng.next_u32() % 4)
            .map(|_| u64::from(rng.next_u32() % RELEASE_SPAN))
            .collect();
        expected += amount * delays.len() as u64;
        writers.push(madsim::task::spawn(async move {
            for delay in delays {
                madsim::time::sleep(Duration::from_millis(delay)).await;
                tracing::dispatcher::with_default(&dispatch, || {
                    tracing::info!(monotonic_counter.dst_release_probe = amount);
                });
            }
        }));
    }
    for writer in writers {
        writer.await.unwrap();
    }
    assert_eq!(
        release_probe_total(&telemetry),
        expected,
        "the counts recorded through the dispatches did not all reach the provider"
    );

    // 2. Every handle goes, each in its own task after a seed-drawn delay. The handles are in a
    //    seed-drawn order too (Fisher-Yates), so equal delays break differently per seed.
    let spares = (rng.next_u32() % 4) as usize;
    let mut handles: Vec<TelemetryHandle> = dispatches
        .into_iter()
        .map(TelemetryHandle::Dispatch)
        .collect();
    handles.extend((0..spares).map(|_| TelemetryHandle::Owner(telemetry.clone())));
    handles.push(TelemetryHandle::Owner(telemetry));
    for i in (1..handles.len()).rev() {
        handles.swap(i, rng.next_u32() as usize % (i + 1));
    }
    let owners = Arc::new(AtomicUsize::new(spares + 1));
    let drops = Arc::new(Mutex::new(Vec::new()));
    let mut droppers = Vec::new();
    for handle in handles {
        let delay = u64::from(rng.next_u32() % RELEASE_SPAN);
        let owners = Arc::clone(&owners);
        let drops = Arc::clone(&drops);
        droppers.push(madsim::task::spawn(async move {
            madsim::time::sleep(Duration::from_millis(delay)).await;
            // No await from the count to the drop, and the simulator runs one task at a time,
            // so `last_owner` is exact.
            let (owner, last_owner) = match &handle {
                TelemetryHandle::Owner(_) => (true, owners.fetch_sub(1, Ordering::SeqCst) == 1),
                TelemetryHandle::Dispatch(_) => (false, false),
            };
            let events = sdk_events_during(|| match handle {
                TelemetryHandle::Owner(telemetry) => drop(telemetry),
                TelemetryHandle::Dispatch(dispatch) => drop(dispatch),
            });
            drops.lock().unwrap().push(HandleDrop {
                owner,
                last_owner,
                events,
            });
        }));
    }
    for dropper in droppers {
        dropper.await.unwrap();
    }

    // 3. Between them the drops ran the release exactly once, in the last owner's drop, and
    //    completely.
    let drops = drops.lock().unwrap();
    let releases: Vec<&HandleDrop> = drops.iter().filter(|d| !d.events.is_empty()).collect();
    assert_eq!(
        releases.len(),
        1,
        "the provider's release ran in {} drops, not exactly one",
        releases.len()
    );
    let release = releases[0];
    assert!(
        release.owner && release.last_owner,
        "the provider was released by the drop of {}, not of its last DurabilityTelemetry: a \
         `tracing` dispatch still owned it, so `tracing-core` could release it under its \
         registry lock (#1264); SDK events: {:?}",
        if release.owner {
            "a DurabilityTelemetry that was not the last"
        } else {
            "a `tracing` dispatch"
        },
        release.events
    );
    for line in [PROVIDER_DROP_STARTED, PROVIDER_DROP_COMPLETED] {
        assert_eq!(
            release.events.iter().filter(|name| **name == line).count(),
            1,
            "the last owner's release did not log `{line}` exactly once: {:?}",
            release.events
        );
    }
}

// ---- property 7: a crash DURING the fragment write commits nothing (the window's near edge) --

/// **Crash mid-write — strictly earlier than [`prop_commit_point_atomic_under_crash`].**
/// That property crashes at the commit boundary (the fragment already written, surviving as
/// collectable garbage); this one crashes *inside* the fragment-write step, before the write
/// is durable, so the two **bracket the whole "fragment writes → commit" window** the heart
/// of M3 is structurally safe across (`reconstruction.rs:389-414` then `416-445`;
/// `0005:277`, `0005:385-389`). RS(2,1) rebuilds exactly one fragment, so the finest crash
/// point before the commit is the rebuilt write itself failing in flight ([`CrashStore`]).
///
/// The invariant: a write that never completes leaves the committed chunk map **fully old**
/// (no version-conditional commit ran), places **nothing** — not even garbage — and the
/// obligation **stays queued**, so the restarted custodian repairs cleanly. A crash here is
/// never a torn/hybrid chunk and never silent data loss.
async fn prop_crash_mid_write_commits_nothing(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let data = write_rs_2_1(&meta, &fleet).await;

    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    // The rebuilt fragment always lands on the one free domain (D = server 3) for any victim
    // in 0..N, so a crash store at server 3 intercepts the rebuild write whichever server the
    // seed killed. The survivors (the non-victim servers in 0,1,2) stay plain D servers.
    let armed = AtomicBool::new(false);
    let crash3 = CrashStore {
        inner: &d[3],
        armed: &armed,
    };
    let mut topo = Topology::default();
    let mut healthy: Vec<(DServerId, &dyn ChunkStore)> = Vec::new();
    for id in 0u64..4 {
        if id as u16 == victim {
            continue;
        }
        topo.register(id, domain_letter(id));
        if id == 3 {
            healthy.push((3, &crash3 as &dyn ChunkStore));
        } else {
            healthy.push((id, &d[id as usize] as &dyn ChunkStore));
        }
    }
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-midwrite").await;

    // CRASH the custodian inside the fragment-write step — the put never completes.
    armed.store(true, Ordering::Relaxed);
    let crashed = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500).await;
    assert!(
        crashed.is_err(),
        "a write that dies in flight surfaces as a store error — the custodian died mid-repair"
    );

    // FULLY OLD: no version-conditional commit ran, so the inode is byte-for-byte its prior.
    let after = read_inode(&meta).await;
    assert_eq!(after.version, 1, "no commit landed");
    assert_eq!(
        after.chunk_map.as_flat().unwrap()[0].placement,
        vec![0, 1, 2],
        "the committed placement is fully old — never a torn/hybrid chunk"
    );
    // NOTHING PLACED — not even collectable garbage: the interrupted write stored no bytes
    // (the stricter sibling of the commit-boundary crash, where the fragment IS written).
    assert!(
        d[3].get_fragment(frag(victim)).await.unwrap().is_none(),
        "the in-flight write left no rebuilt fragment on the target server"
    );
    assert!(
        !repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the obligation stays queued for the restarted custodian"
    );
    // Reads STILL succeed — degraded, read around the loss; the crash caused no corruption.
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data.clone()),
        "the object reads correctly after the mid-write crash (no hybrid, no corruption)"
    );

    // RESTART: the custodian comes back, the write completes, and the repair commits once.
    armed.store(false, Ordering::Relaxed);
    pass_clock.set(600);
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 600)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Reconciled::Changed,
        "the restarted custodian repairs"
    );
    let record = read_inode(&meta).await;
    assert_eq!(
        record.version, 2,
        "exactly one commit on the successful pass"
    );
    assert!(
        repair::queued_repairs(&meta).await.unwrap().is_empty(),
        "the obligation is drained once repair commits"
    );
    assert_full_redundancy(&record, &d).await;
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data),
        "fully repaired after restart: the chunk reads correctly at full redundancy"
    );
}

// ---- property 8: a reader racing the commit window flips atomically (old XOR new, never a mix) --

/// **The reader's view flips atomically across the repoint.** The location update is ONE
/// version-conditional commit (`reconstruction.rs:416-445`, `0005:277`), and a reader
/// resolves placement from the single inode record it carries — so the *only* states a
/// reader racing the commit can observe are the **fully-old** inode (v1) and the
/// **fully-new** inode (v2); there is no third, hybrid inode, so {old, new} is the
/// **exhaustive** race surface, not a sample of it. (The in-memory trait ops never yield
/// mid-commit, so this boundary check is complete — a spawned reader could observe nothing
/// the two snapshots here do not.)
///
/// The property models both racers against the **live** fleet *after* the flip has landed:
/// - a reader that resolved the **old** placement before the commit ([`read_object_from`]
///   with the v1 inode) still reads the correct, complete object — degraded, reconstructing
///   around the killed fragment from its `k` survivors (which the repair never touched); and
/// - a reader that resolves the **new** placement after the commit ([`read_object`]) reads
///   the correct, complete object at full redundancy.
///
/// Both return byte-identical original data, and the placement repoints as a **whole vector**
/// (the new differs from the old at exactly the rebuilt index) — never a per-index mix.
async fn prop_reader_flips_atomically_across_commit(rng: &mut ChaCha8Rng) {
    let meta = MemMeta::default();
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let data = write_rs_2_1(&meta, &fleet).await;

    let kill = SeededStorageFaults::kill(rng, N);
    let victim = *kill.faults().keys().next().unwrap() as u16;
    apply_storage_faults(&d, &kill).await;
    repair::enqueue_repair(&meta, CHUNK, "health")
        .await
        .unwrap();

    // A reader that ENTERS the commit window resolves the OLD inode (v1, placement [0,1,2]).
    let old = read_inode(&meta).await;
    assert_eq!(old.version, 1);
    assert_eq!(old.chunk_map.as_flat().unwrap()[0].placement, vec![0, 1, 2]);

    // The repoint lands as a single atomic commit.
    let (topo, healthy) = healthy_view(victim, &d);
    let ctx = ReconstructionContext {
        meta: &meta,
        fleet: &healthy,
        topology: &topo,
        unreachable: &[],
        clock: &pass_clock,
        staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
        operator_fleet_size: healthy.len(),
        tombstone: wyrd_custodian::Tombstone::Retain,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-reader-race").await;
    let outcome = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500)
        .await
        .unwrap();
    assert_eq!(outcome, Reconciled::Changed, "the chunk was reconstructed");

    // A reader on the far side of the window resolves the NEW inode (v2).
    let new = read_inode(&meta).await;

    // ATOMIC, WHOLE-VECTOR FLIP: exactly one version transition (no hybrid inode between),
    // and the placement changed only at the rebuilt index — never a per-index mix.
    assert_eq!(new.version, 2, "exactly one atomic transition (v1 → v2)");
    let differing: Vec<usize> = (0..N)
        .filter(|&i| {
            new.chunk_map.as_flat().unwrap()[0].placement[i]
                != old.chunk_map.as_flat().unwrap()[0].placement[i]
        })
        .collect();
    assert_eq!(
        differing,
        vec![victim as usize],
        "the repoint flips the whole placement vector, changing only the rebuilt index"
    );
    assert_eq!(
        new.chunk_map.as_flat().unwrap()[0].placement[victim as usize],
        3,
        "the rebuilt fragment moved to the free failure domain (D = server 3)"
    );

    // OLD reader, finishing AFTER the flip: still fully consistent — reads around the killed
    // fragment from the `k` survivors the repair never disturbed. Never a torn/mixed read.
    assert_eq!(
        read_object_from(&fleet, &old).await.unwrap(),
        data,
        "a reader holding the old placement still reads the correct, complete object"
    );
    // NEW reader: fully consistent at full redundancy.
    assert_eq!(
        read_object(&meta, &fleet, INODE).await.unwrap(),
        Some(data),
        "a reader resolving the new placement reads the correct, complete object"
    );
}

// ---- property 9: the chunk-map RESOLVER never tears (issue #649, proposal 0016
//      decision 7(h)) ----
//
// Shipped in THIS slice and exercised by the gating `cargo xtask ci` / `dst` tier over
// the whole madsim seed sweep — deliberately NOT by the per-fix `C4-verify` check, which
// would have to build the `--cfg madsim` tree and sweep 50 seeds to see it. Built and run
// this cycle; not deferred work.

/// A segment-group nonce for this property's fixtures: 32 lowercase hex characters.
const RESOLVE_TEAR_NONCE: &str = "0123456789abcdef0123456789abcdef";

/// A store that, the FIRST time it is asked to page a `seg:` range, applies a pending
/// mutation — the exact race the resolve-retry rule exists for (`0016:2452-2462`: the root
/// always moves first): a reader that read the OLD root and is now paging its `seg:` range
/// meets a root that has already moved on.
struct RetireMidResolve {
    inner: MemMeta,
    pending: Mutex<Option<WriteBatch>>,
}

#[async_trait]
impl MetadataStore for RetireMidResolve {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        if prefix.starts_with(b"seg:") {
            let pending = self.pending.lock().unwrap().take();
            if let Some(batch) = pending {
                assert_eq!(
                    self.inner.commit(batch).await.unwrap(),
                    CommitOutcome::Committed
                );
            }
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

fn seg_row(group: &metadata::SegmentGroup, index: u32) -> Vec<u8> {
    metadata::seg_key(group, index).expect("addressable index")
}

/// Every `(dserver, fragment)` a committed chunk list places — the same expansion the
/// reference build performs, so an expectation built from it is in the units GC reasons in.
fn fragments_of(chunks: &[metadata::ChunkRef]) -> Vec<(DServerId, FragmentId)> {
    chunks
        .iter()
        .flat_map(|chunk| {
            chunk.fragments().map(move |(index, dserver)| {
                (
                    dserver,
                    FragmentId {
                        chunk: chunk.id,
                        index,
                    },
                )
            })
        })
        .collect()
}

/// The fragments of whichever generation the store holds **now**, as the production resolver
/// itself reports it (`None` when its map cannot be read) — the store's own answer, never a
/// restatement of the fixture.
async fn live_fragments(meta: &MemMeta, root_key: &[u8]) -> Option<Vec<(DServerId, FragmentId)>> {
    match metadata::resolve_current_chunk_map(meta, root_key).await {
        Ok(Some(resolved)) => Some(fragments_of(&resolved.chunks)),
        Ok(None) => panic!("the object is live here"),
        Err(_) => None,
    }
}

/// Seed a genuine flat object at `INODE` (real fragments over `fleet`, `EcScheme::None` so
/// a single fragment resolves through the identity placement onto server 0), then re-spell
/// it as a **segmented** generation directly — raw `seg:` records plus a segmented root,
/// written by hand, never via a committer (this slice ships no producer). Hands back the
/// group its segments are keyed by, so the campaign can retire one of its records the way
/// a drain would.
async fn seed_segmented(meta: &MemMeta, fleet: &Fleet<'_>, data: &[u8]) -> metadata::SegmentGroup {
    let mut next = 0u128;
    let plan = write::plan_write(data, 4, EcScheme::None, || {
        next += 1;
        next
    })
    .unwrap();
    write::intent(meta, &plan, 1_000).await.unwrap();
    write::write_fragments(fleet, &plan).await.unwrap();
    assert_eq!(
        write::commit_create(meta, None, ROOT, "obj", INODE, &plan, 0)
            .await
            .unwrap(),
        CommitOutcome::Committed
    );
    write::release(meta, &plan).await.unwrap();

    let chunks = plan.chunk_refs();
    let half = chunks.len() / 2;
    let group = metadata::SegmentGroup::new(RESOLVE_TEAR_NONCE, 1).unwrap();
    let first = metadata::SegmentRecord::new(chunks[..half].to_vec(), 0).unwrap();
    let second = metadata::SegmentRecord::new(chunks[half..].to_vec(), first.byte_len()).unwrap();
    let seg_ref = |index: u32, byte_offset: u64, byte_len: u64| metadata::SegmentRef {
        index,
        byte_offset,
        byte_len,
    };
    let table = metadata::SegmentedMap::new(
        group.clone(),
        vec![
            seg_ref(0, 0, first.byte_len()),
            seg_ref(1, first.byte_len(), second.byte_len()),
        ],
    )
    .unwrap();
    let root = InodeRecord {
        size: table.span(),
        chunk_map: metadata::ChunkMap::Segmented(table),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };
    let batch = WriteBatch::new()
        .put(seg_row(&group, 0), metadata::encode(&first))
        .put(seg_row(&group, 1), metadata::encode(&second))
        .put(metadata::inode_key(INODE), metadata::encode(&root));
    assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
    group
}

/// **The resolver never tears.** A segmented object's root is retired — superseded by a
/// fresh flat generation — in the exact window between a reader's root read and its `seg:`
/// range read, and on half the seeds the drain has *already reclaimed* one of the retired
/// generation's segment records by the time that range read lands (`0016:2452-2462`: the
/// root moves first, its records are deleted after). The resolution the reader began is
/// retired either way, so the only whole answer left is the live generation: never a byte
/// mix of the two, never a short read, and never `NoSuchKey` (an overwrite is not a
/// deletion).
///
/// The reclaiming arm is what makes this bind the *restart*: with the old generation's map
/// genuinely incompletable, a reader that did not re-read the root and start again could
/// only fail or answer short — it has no old-generation answer left to succeed with by
/// accident.
async fn prop_segmented_resolve_never_tears(rng: &mut ChaCha8Rng) {
    let d = servers();
    let fleet = fleet_of(&d);
    let meta = MemMeta::default();
    let old_data: Vec<u8> = (0..32u16).map(|i| i as u8).collect();
    let group = seed_segmented(&meta, &fleet, &old_data).await;

    // The generation that replaces it while the reader's `seg:` range read is in flight —
    // seed-chosen content and length, so the campaign is a pure function of the run seed.
    let new_len = 16 + (rng.next_u32() as usize % 32);
    let new_data: Vec<u8> = (0..new_len).map(|_| rng.next_u32() as u8).collect();
    let mut next = 0x1000u128;
    let new_plan = write::plan_write(&new_data, 4, EcScheme::None, || {
        next += 1;
        next
    })
    .unwrap();
    write::write_fragments(&fleet, &new_plan).await.unwrap();
    let new_root = InodeRecord {
        size: new_plan.size,
        chunk_map: new_plan.chunk_refs().into(),
        state: InodeState::Committed,
        version: 2,
        ..Default::default()
    };
    let mut flip = WriteBatch::new().put(metadata::inode_key(INODE), metadata::encode(&new_root));
    // The nemesis: on half the seeds the drain has already taken segment 1 of the retired
    // generation, so its map can no longer be completed at all.
    let reclaimed = rng.next_u32().is_multiple_of(2);
    if reclaimed {
        flip = flip.delete(seg_row(&group, 1));
    }

    let store = RetireMidResolve {
        inner: meta,
        pending: Mutex::new(Some(flip)),
    };
    match read_object(&store, &fleet, INODE).await.unwrap() {
        Some(bytes) => assert_eq!(
            bytes,
            new_data,
            "a resolve retired mid-read must answer the WHOLE live generation (old \
             generation's segment reclaimed: {reclaimed}); the old bytes were {} long",
            old_data.len()
        ),
        None => panic!(
            "an overwrite is not a deletion: NoSuchKey is the wrong answer to a root \
             retired mid-resolve"
        ),
    }
}

// ---- property 10: GC's reference build over a SEGMENTED map — never reclaims a live
//      segmented object's bytes, and never certifies a store it could only partly read
//      (issue #650, proposal 0016 decision 7(e)) ----
//
// The deletion-capable pass is the one that cannot be wrong here: it holds
// `delete_fragment`. Seeded, because the two ways a resolve can go sideways are both RACES
// — a generation retired under the build (property 9's nemesis, here met by the pass that
// deletes rather than the one that reads) and a generation left incomplete — and the arm is
// drawn from the run seed, so the campaign stays a pure function of it.

/// A genuinely collectable orphan, on a server the segmented object does not use, past its
/// grace window: reclaiming it is the POSITIVE observable that the pass ran at all, so
/// "nothing of the segmented object was deleted" cannot pass by the pass having done
/// nothing.
const SEG_ORPHAN: ChunkId = 0x650;

async fn prop_gc_over_a_segmented_map_never_reclaims_it_and_never_over_certifies(
    rng: &mut ChaCha8Rng,
) {
    let d = servers();
    let fleet = fleet_of(&d);
    let meta = MemMeta::default();
    open_the_gate(&meta).await;
    let data: Vec<u8> = (0..32u16).map(|i| i as u8).collect();
    let group = seed_segmented(&meta, &fleet, &data).await;

    let grace = 50u64;
    let now = 1_000 + (rng.next_u32() as u64 % 1_000);
    let orphan = FragmentId {
        chunk: SEG_ORPHAN,
        index: 0,
    };
    d[3].put_fragment(orphan, Bytes::from_static(b"garbage"), None)
        .await
        .unwrap();
    mark_orphaned(&meta, 3, orphan, now - grace - 1)
        .await
        .unwrap();

    // The segmented generation's own fragments, as the RESOLVER reports them, read while
    // everything is still readable — every arm starts from this generation.
    let root_key = metadata::inode_key(INODE);
    let seeded = live_fragments(&meta, &root_key)
        .await
        .expect("the seeded segmented generation resolves before any arm disturbs it");

    // The seed picks which race (if any) the reference build meets.
    let arm = rng.next_u32() % 3;
    // Arm 2 leaves the LIVE generation incomplete: one of its segment records is gone while
    // the root still names the group, so the map cannot be read at all and the build must
    // fail closed rather than conclude the object owns no chunks.
    if arm == 2 {
        assert_eq!(
            meta.commit(WriteBatch::new().delete(seg_row(&group, 1)))
                .await
                .unwrap(),
            CommitOutcome::Committed
        );
    }

    // Arm 1 retires the generation under the build — the root moves first, and on this arm
    // the drain has already taken one of the retired generation's records, so the resolution
    // in flight cannot be completed and only a restart onto the live root can answer.
    let mut new_plan = None;
    let mut flip = WriteBatch::new();
    if arm == 1 {
        let mut next = 0x1000u128;
        let plan = write::plan_write(&data, 4, EcScheme::None, || {
            next += 1;
            next
        })
        .unwrap();
        write::write_fragments(&fleet, &plan).await.unwrap();
        let new_root = InodeRecord {
            size: plan.size,
            chunk_map: plan.chunk_refs().into(),
            state: InodeState::Committed,
            version: 2,
            ..Default::default()
        };
        flip = flip
            .put(metadata::inode_key(INODE), metadata::encode(&new_root))
            .delete(seg_row(&group, 1));
        new_plan = Some(plan);
    }

    // The fragments that belong to the generation which is LIVE **while the pass runs** —
    // the successor on the retirement arm, since its root flip lands inside the pass, and the
    // seeded generation otherwise. Getting this wrong is how the arm stops binding: expecting
    // the RETIRED generation's fragments would pass on a build that never restarted onto the
    // live root at all.
    let live: Vec<(DServerId, FragmentId)> = match &new_plan {
        Some(plan) => fragments_of(&plan.chunk_refs()),
        None => seeded.clone(),
    };

    // DELETION EVIDENCE on every one of them: a grace record that lapsed before this pass's
    // clock, so each live fragment is one unreferenced verdict away from `delete_fragment`.
    // Without it the survival assertions below are vacuous — GC deletes only what it has a
    // deadline for, so a build that never resolved the object (or never restarted onto the
    // live generation) would leave them alone anyway and the arm would pass on a defect.
    for &(dserver, frag) in &live {
        mark_orphaned(&meta, dserver, frag, now - grace - 1)
            .await
            .unwrap();
    }

    let store = RetireMidResolve {
        inner: meta,
        pending: Mutex::new(Some(flip)),
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-segmented").await;
    let dyn_fleet: [(DServerId, &dyn ChunkStore); 4] =
        [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let ctx = GcContext {
        meta: &store,
        fleet: &dyn_fleet,
        grace_window_millis: grace,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    let outcome = reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
        .await
        .expect("a segmented map is resolved, or contained — never an error that ends the pass");

    if arm == 2 {
        // Incomplete: the pass may not certify, and may not reclaim a byte — not even the
        // orphan, which no fragment can be shown not to be one of the unreadable object's.
        assert_eq!(
            outcome,
            Reconciled::Blocked,
            "a reference set the build could not finish must not report convergence"
        );
        assert!(
            d[3].get_fragment(orphan).await.unwrap().is_some(),
            "an incomplete reference set authorizes NO reclamation, fleet-wide"
        );
        // ...and the damaged object's OWN bytes are still there, each carrying a lapsed grace
        // record: on this arm nothing at all names them, and the only thing between them and
        // `delete_fragment` is the refusal to reclaim on a set that could not be finished.
        for &(dserver, frag) in &live {
            assert!(
                d[dserver as usize]
                    .get_fragment(frag)
                    .await
                    .unwrap()
                    .is_some(),
                "a live object's fragment is never reclaimed on the strength of a reference \
                 set the build could not finish (server {dserver})"
            );
        }
        return;
    }

    assert_eq!(
        outcome,
        Reconciled::Changed,
        "with the map readable the pass reclaims the genuine orphan and says so"
    );
    assert!(
        d[3].get_fragment(orphan).await.unwrap().is_none(),
        "the genuine, past-grace orphan IS reclaimed — the pass really ran (arm {arm})"
    );
    for (dserver, frag) in live {
        assert!(
            d[dserver as usize]
                .get_fragment(frag)
                .await
                .unwrap()
                .is_some(),
            "a fragment the live generation's chunk map references is NEVER reclaimed, even \
             carrying a lapsed grace record (arm {arm}, server {dserver})"
        );
    }
    if let Some(plan) = new_plan {
        // The retired generation's root is gone, so the restart resolved the NEW map: the
        // fragments asserted above are the live ones, not the retired object's.
        assert_eq!(
            read_inode(&store).await.chunk_map.as_flat().unwrap(),
            plan.chunk_refs().as_slice(),
            "the build resolved the live generation after the retirement, not the retired one"
        );
    }
}

// ---- property 11: the post-restore pass's TWO readings of the committed namespace never
//      license a mark between them (issue #651) ----
//
// `reconcile_after_restore` is deletion-capable at one remove: an `orphan:` record is the
// evidence GC requires before it reclaims bytes, so a mark this pass writes IS the front half
// of a deletion. The pass reads the committed namespace **twice** — once for the reference set
// its mark gate consults, once for the per-reference verdicts it reports — and a writer can
// land between the two: an object that COMMITS (its fragments referenced by the later reading
// and not the earlier) or a record that stops DECODING (a hole one reading met and the other
// never did).
//
// The per-slice tests in `crates/custodian/tests` drive that through Tokio doubles that publish
// at a hard-coded seam (the instant the first scan is answered): they pin the decision, but they
// choose the schedule. Here the readings are separated by REAL await boundaries — the simulated
// TiKV model's network hops, the DST tier's second `MetadataStore` implementation — and the
// writer is a genuinely concurrent task whose landing point comes from the run seed, so the
// simulator chooses the schedule and sweeps it.
//
// The property is the one the pass's own docs state: a conclusion and the reading it rests on
// are ONE. No fragment is marked while any reading in the pass found a record it could not read,
// and a fragment EITHER reading protects is never marked. It is written implementation-neutrally
// — every assertion is conditioned on what the pass's own readings returned — so a pass that
// read the namespace once would satisfy it too.

/// The chunk of the object that is committed and readable for the whole run: one fragment on
/// server 0, referenced by a record that exists before the pass starts.
const RESTORE_HELD: ChunkId = 0x6511;
/// The chunk of the object whose RECORD commits while the pass runs. Its fragment is on server 1
/// from the start, so the pass's two readings can disagree about whether anything references it.
const RESTORE_LATE: ChunkId = 0x6512;
/// A genuine stray: bytes on server 2 that no record ever references and no ledger accounts for.
/// A reading that FINISHED must mark it — the positive observable that stops every "nothing was
/// marked" assertion below from passing on a pass that did nothing at all.
const RESTORE_STRAY: ChunkId = 0x6513;
/// The inode the late-committing object is published under ([`INODE`] is the readable one).
const LATE_INODE: InodeId = 2;
/// How far past the pass's start the concurrent writer's landing point is drawn from, in
/// simulated milliseconds. One `network_hop` is 1 ms and the pass's two `inode:` readings are
/// two hops apart, with the `pending:` scan between them (the `orphan:` ledger is read after both,
/// and only for the fragments the pass may mark — #661); the pass's first read of all, the
/// `mpuctl` budget-profile preflight (#806), is one more hop ahead of them, and after it has
/// listed the fleet the pass reads the `pending:` ledger, the staged class and the `inode:`
/// namespace once more (#805). So this span spans "before the second reading", the tie with it,
/// the reading after the listing, and "after the whole pass" — and the coverage property below
/// **proves** the middle one is reached rather than assuming it. A writer drawn to
/// land at 0 ms starts at once rather than sleeping: the simulator's `sleep` never finishes inside
/// the tick it was called in, so a zero sleep would start the writer a hop late — onto the tie
/// with the second reading, never ahead of it.
const RESTORE_NEMESIS_SPAN: u32 = 11;

/// A recording tap over the DST tier's simulated-TiKV store: every trait call is forwarded
/// unchanged — including the network hops that make a concurrent task's landing point matter —
/// and each `inode:` scan's ANSWER is kept.
///
/// What it records is what the PRODUCTION pass's own readings returned, so the assertions below
/// are conditioned on what the pass actually saw rather than on the fixture's intended timing:
/// under a scheduler that resolves ties from the seed, "when did the writer land" is not a fact
/// the test may assume. Instance state only (never a `static`), so it lives inside the simulated
/// world and cannot leak across seeds or threads (ADR-0035).
struct RecordingMeta {
    inner: SimTikvMetadataStore,
    inode_readings: Mutex<Vec<NamespaceReading>>,
}

/// One reading of the committed namespace: the key/value pairs a single `inode:` scan answered
/// the pass with.
type NamespaceReading = Vec<(Vec<u8>, Bytes)>;

impl RecordingMeta {
    fn new() -> Self {
        Self {
            inner: SimTikvMetadataStore::new(),
            inode_readings: Mutex::new(Vec::new()),
        }
    }

    /// How many readings of the committed namespace the pass made. A pass that reads it once has
    /// no divergence to reconcile, which the coverage property is careful not to punish.
    fn readings(&self) -> usize {
        self.inode_readings.lock().unwrap().len()
    }

    /// The indices of the `inode:` readings that returned `key` holding exactly `value` — "which
    /// of the pass's readings saw this record", asked of the answers the store actually gave.
    fn readings_that_saw(&self, key: &[u8], value: &[u8]) -> Vec<usize> {
        self.inode_readings
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .filter(|(_, reading)| reading.iter().any(|(k, v)| k == key && v == value))
            .map(|(index, _)| index)
            .collect()
    }
}

#[async_trait]
impl MetadataStore for RecordingMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let answer = self.inner.scan(prefix).await?;
        if prefix == b"inode:" {
            self.inode_readings.lock().unwrap().push(answer.clone());
        }
        Ok(answer)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// What the concurrent writer does while the pass runs — the two ways this pass's own two
/// readings of the committed namespace can disagree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Nemesis {
    /// A second object COMMITS mid-pass. Its fragment is already on disk, so a reading that
    /// missed the record sees bytes nothing references while the other sees them referenced —
    /// and marking on the older reading hands GC a live object's only copy.
    LateCommit,
    /// A committed record STOPS DECODING mid-pass. One reading then has a hole in it the other
    /// never met, and concluding over the whole pass marks fragments while reporting a record
    /// the run could not read.
    Damage,
}

/// What the pass's readings saw of the writer's landing — the interleaving that actually
/// happened, as observed at the store seam rather than assumed from the fixture.
struct Interleaving {
    /// How many times the pass read the committed namespace.
    readings: usize,
    /// Which of those readings returned the writer's record.
    saw: Vec<usize>,
}

/// A committed record whose single un-erasure-coded chunk places fragment 0 on `dserver` — the
/// smallest committed reference the mark gate must honour.
fn flat_committed(chunk: ChunkId, dserver: DServerId) -> InodeRecord {
    InodeRecord {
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
    }
}

fn frag_of(chunk: ChunkId) -> FragmentId {
    FragmentId { chunk, index: 0 }
}

/// Whether `frag` on `dserver` carries an `orphan:` record — the mark itself, and the only
/// durable trace this pass leaves. "Still on disk" proves nothing here (the pass deletes
/// nothing); the record is the pass saying *these bytes may be reclaimed*.
async fn is_marked(meta: &dyn MetadataStore, dserver: DServerId, frag: FragmentId) -> bool {
    meta.get(&metadata::orphan_key(dserver, frag))
        .await
        .unwrap()
        .is_some()
}

/// One run of the post-restore pass against a writer landing `delay_millis` into it, with the
/// full invariant set asserted over what the pass's readings actually saw. Returns the
/// interleaving that occurred, so the coverage property can prove the divergence window is
/// genuinely reached instead of assuming it.
async fn restore_under_a_concurrent_writer(nemesis: Nemesis, delay_millis: u64) -> Interleaving {
    let d = servers();
    let meta = Arc::new(RecordingMeta::new());
    let now = 10_000;

    // Three fragments on disk before the pass starts: one referenced throughout, one whose
    // record is still to come, and one nothing will ever reference.
    let held = frag_of(RESTORE_HELD);
    let late = frag_of(RESTORE_LATE);
    let stray = frag_of(RESTORE_STRAY);
    d[0].put_fragment(held, Bytes::from_static(b"held"), None)
        .await
        .unwrap();
    d[1].put_fragment(late, Bytes::from_static(b"late"), None)
        .await
        .unwrap();
    d[2].put_fragment(stray, Bytes::from_static(b"stray"), None)
        .await
        .unwrap();

    let held_record = flat_committed(RESTORE_HELD, 0);
    let held_key = metadata::inode_key(INODE);
    let held_bytes = metadata::encode(&held_record);
    assert_eq!(
        metadata::create(&*meta, ROOT, "held", INODE, &held_record)
            .await
            .unwrap(),
        CommitOutcome::Committed
    );

    let late_record = flat_committed(RESTORE_LATE, 1);
    let damaged = Bytes::from_static(b"these bytes are not an inode record");
    // The key/value each reading is asked about afterwards: exactly what the writer lands.
    let (watch_key, watch_value) = match nemesis {
        Nemesis::LateCommit => (
            metadata::inode_key(LATE_INODE),
            metadata::encode(&late_record),
        ),
        Nemesis::Damage => (held_key.clone(), damaged.clone()),
    };

    // The genuinely concurrent writer. madsim schedules it against the pass at the await
    // boundaries the store's network hops open, and `delay_millis` is where the campaign's seed
    // (or the coverage walk) puts its landing point — never a seam the double hard-codes.
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let held_key = held_key.clone();
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            let outcome = match nemesis {
                Nemesis::LateCommit => {
                    metadata::create(&*meta, ROOT, "late", LATE_INODE, &late_record).await
                }
                Nemesis::Damage => meta.commit(WriteBatch::new().put(held_key, damaged)).await,
            };
            assert_eq!(
                outcome.unwrap(),
                CommitOutcome::Committed,
                "the concurrent writer's own commit must land, or this run tests nothing"
            );
        }
    });

    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let ctx = GcContext {
        meta: &*meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    // (1) CONTAINED. A record the pass cannot read may not turn the whole answer into an `Err`:
    //     one damaged object would otherwise blank the post-restore picture for every object the
    //     pass COULD read, at the moment an operator needs it most.
    let report = reconcile_after_restore(&ctx, now).await.expect(
        "a record this pass cannot read is contained, never an error that blanks the report",
    );
    writer
        .await
        .expect("the concurrent writer ran to completion");

    let interleaving = Interleaving {
        readings: meta.readings(),
        saw: meta.readings_that_saw(&watch_key, &watch_value),
    };
    let saw = &interleaving.saw;

    // (2) THE MARKS AND THE REPORT REST ON ONE READING. Two readings that disagree are two
    //     conclusions, and the operator is shown one of them: a pass may not both authorize a
    //     deletion and report a record it could not read.
    assert!(
        report.stranded_marked == 0 || report.unresolvable.is_empty(),
        "the pass marked {} fragment(s) AND reported a record it could not read ({:?}) — the \
         mark half acted as though the reading were complete while the report half says it was \
         not (nemesis {nemesis:?}, landing at {delay_millis} ms, readings that saw it: {saw:?})",
        report.stranded_marked,
        report.unresolvable,
    );

    // (3) A FRAGMENT EITHER READING PROTECTS IS NEVER MARKED. The object committed in the
    //     instant between the two readings is absent from the older one and present in the
    //     newer; marking on the older hands GC its only copy after the grace window.
    if nemesis == Nemesis::LateCommit && !saw.is_empty() {
        assert!(
            !is_marked(&*meta, 1, late).await,
            "reading(s) {saw:?} of THIS pass returned the record that places {late:?}, and the \
             pass marked that fragment collectable anyway — GC deletes a live object's only copy \
             once the grace window elapses (landing at {delay_millis} ms)"
        );
    }

    // (4) EITHER READING'S HOLE WITHHOLDS EVERY MARK, AND THE RECORD IS NAMED. An unreadable map
    //     hides WHICH chunks its object owns, so no fragment in the fleet can be shown not to be
    //     one of them — and an operator who cannot learn which record blocked the pass cannot
    //     repair it.
    if nemesis == Nemesis::Damage && !saw.is_empty() {
        assert_eq!(
            report.stranded_marked, 0,
            "reading(s) {saw:?} met a record this pass could not read, and it marked {} \
             fragment(s) anyway (landing at {delay_millis} ms): {report:?}",
            report.stranded_marked
        );
        // `inode:1` is printable ASCII, so the escaped name the report carries is the key itself.
        assert!(
            report
                .unresolvable
                .iter()
                .any(|name| name.as_bytes() == held_key.as_slice()),
            "the blocking record is not NAMED in the report — a stall an operator cannot exit \
             (landing at {delay_millis} ms): {:?}",
            report.unresolvable
        );
        assert!(
            !is_marked(&*meta, 2, stray).await,
            "not even a genuine stray may be marked under a reading with a hole in it: no \
             fragment can be shown not to belong to the object the pass could not read"
        );
    }

    // (5) The readable object's own fragment is never marked, on any schedule: referenced while
    //     both readings could see it, and withheld with everything else once one could not.
    assert!(
        !is_marked(&*meta, 0, held).await,
        "the fragment of the object this pass could read is marked collectable (nemesis \
         {nemesis:?}, landing at {delay_millis} ms, readings that saw the writer: {saw:?})"
    );

    if report.unresolvable.is_empty() {
        // (6) POSITIVE OBSERVABLE — a reading that FINISHED marks the genuine stray. Without it
        //     every "nothing was marked" assertion above would also pass on a pass that did
        //     nothing at all.
        assert!(
            report.stranded_marked >= 1 && is_marked(&*meta, 2, stray).await,
            "the pass read the whole committed namespace and left a fragment nothing references \
             unmarked — the leak this pass exists to close: {report:?}"
        );
    } else {
        // ...and where it did NOT finish, the withholding is a WITHHOLDING rather than a pass
        // that died: repair the record the run named, re-run over the same store and the same
        // fleet, and what was held back is marked at once.
        assert_eq!(
            meta.commit(WriteBatch::new().put(held_key.clone(), held_bytes))
                .await
                .unwrap(),
            CommitOutcome::Committed
        );
        let repaired = reconcile_after_restore(&ctx, now)
            .await
            .expect("the repaired store reads whole");
        assert!(
            repaired.unresolvable.is_empty()
                && repaired.stranded_marked >= 1
                && is_marked(&*meta, 2, stray).await,
            "after the named record is repaired the pass must mark what it withheld — otherwise \
             the containment above is indistinguishable from a pass that never ran: {repaired:?}"
        );
        assert!(
            !is_marked(&*meta, 0, held).await,
            "the repaired object's fragment is referenced again, and is never marked"
        );
    }

    interleaving
}

/// The campaign leg: the seed picks which disagreement the writer causes and where it lands,
/// so 50 seeds sweep the schedule space around the pass's two readings.
async fn prop_restore_two_readings_never_license_a_mark(rng: &mut ChaCha8Rng) {
    let nemesis = if rng.next_u32().is_multiple_of(2) {
        Nemesis::LateCommit
    } else {
        Nemesis::Damage
    };
    let delay = u64::from(rng.next_u32() % (RESTORE_NEMESIS_SPAN + 1));
    restore_under_a_concurrent_writer(nemesis, delay).await;
}

/// **The window this property exists for is genuinely REACHED.** A concurrency test that never
/// reaches the interleaving it is written about is a green light with nothing behind it, so this
/// leg walks the writer's whole landing span in one run — asserting the full invariant set at
/// every point — and then asserts the two schedules the campaign depends on actually occurred:
/// one where only the LATER reading saw the writer's record (the divergence the mark gate has to
/// reconcile) and one where NEITHER did (the writer landing past the pass, the runbook's
/// writers-stopped case).
///
/// The divergence clause is conditioned on the pass having made more than one reading: a pass
/// that reads the committed namespace ONCE has no divergence to cover, and this leg then reduces
/// to the invariant walk rather than punishing the better implementation.
async fn prop_restore_two_readings_cover_the_divergence_window() {
    let mut readings = 0;
    let mut divergent: Vec<(Nemesis, u64)> = Vec::new();
    let mut past_the_pass: Vec<(Nemesis, u64)> = Vec::new();
    for nemesis in [Nemesis::LateCommit, Nemesis::Damage] {
        for delay in 0..=u64::from(RESTORE_NEMESIS_SPAN) {
            let seen = restore_under_a_concurrent_writer(nemesis, delay).await;
            assert!(
                !seen.saw.contains(&0) || seen.saw.len() == seen.readings,
                "a record is committed (or damaged) once and stays that way, so a reading before \
                 the writer landed cannot have seen what a later one missed: {:?}",
                seen.saw
            );
            readings = readings.max(seen.readings);
            match seen.saw.len() {
                0 => past_the_pass.push((nemesis, delay)),
                n if n < seen.readings => divergent.push((nemesis, delay)),
                _ => {}
            }
        }
    }
    assert!(
        !past_the_pass.is_empty(),
        "no landing point in 0..={RESTORE_NEMESIS_SPAN} ms left the pass's readings untouched — \
         the span no longer covers the whole pass, so the sweep is stuck in one regime"
    );
    if readings > 1 {
        assert!(
            !divergent.is_empty(),
            "no landing point in 0..={RESTORE_NEMESIS_SPAN} ms fell BETWEEN the pass's {readings} \
             readings, so the divergence this property exists for was never exercised: the \
             invariants above passed without the schedule that can break them"
        );
    }
}

// ---- property 12: GC's paged walk of the `orphan:` ledger under a concurrent unlink (#661) ----
//
// GC reads the orphan ledger in cursor-keyed `scan_page` pages, never with one `scan` (proposal
// 0016, `0016:1392-1408`), so a pass's view of the ledger is assembled over several reads with
// real await boundaries between them — and a writer can land in between. The per-pass legs in
// `crates/custodian/tests/gc_ledger_walk.rs` pin the walk's decisions over doubles that never
// yield; here the ledger is paged over the simulated-TiKV model with a page cap the seed picks,
// and a genuinely concurrent task unlinks an object at an instant the seed picks, writing fresh
// marks (inside grace) behind the walk's current page and ahead of it.
//
// The ledger stays below the production window (`gc::ORPHAN_WINDOW`): that is a constant, and a
// test could lower it only through a context field or a global, both ruled out. So every pass
// reads the whole ledger in several pages, and what the simulator sweeps is where between those
// pages the writer lands — the no-skip clause (`scan_page` clause 4) doing its work under a real
// interleaving rather than a scripted one.
//
// The property is the retention rule itself: no fragment that is referenced, or whose own mark is
// inside its grace window, is ever deleted — and every fragment actionable when the run starts is
// reclaimed by its end. The unlinked object's chunks also carry a stale, EXPIRED `pending:` lease
// (a writer that died between its commit and its release), so a walk that let the lease outrank a
// mark it had not read would delete those fragments inside their grace window.

/// The object referenced for the whole run: chunk 7, one fragment on server 1. Its fragment also
/// carries a stale mark long past grace, so the reference is the only thing keeping it.
const WALK_LIVE: ChunkId = 7;
/// The unlinked object's two chunks: chunk 1 on server 0 and chunk 9 on server 3. Their marks —
/// written by the unlink — are the first (`orphan:0:1:0`) and last (`orphan:3:9:0`) keys of the
/// ledger, so wherever the walk is mid-way when they land, one is behind it and one ahead.
const WALK_VICTIM: [(ChunkId, DServerId); 2] = [(1, 0), (9, 3)];
/// Where the actionable ledger's chunk ids start: `5000..`, four digits each, so they sort after
/// `orphan:0:1:0` and `orphan:2:4…:0` and before `orphan:1:7:0` and `orphan:3:9:0`.
const WALK_ACTIONABLE_BASE: ChunkId = 5000;
/// Two unreferenced fragments on server 2 whose marks are inside grace for the whole run.
const WALK_WITHIN_GRACE: [ChunkId; 2] = [4000, 4001];
const WALK_VICTIM_INODE: InodeId = 3;
const WALK_LIVE_INODE: InodeId = 4;
const WALK_GRACE: u64 = 1_000;
/// Every pass runs at this instant; the unlink stamps it too, so its marks are inside grace for
/// the whole run while everything stamped at zero is long past it.
const WALK_NOW: u64 = 10_000;
/// Passes per run: the first reclaims the actionable ledger, the rest walk what the unlink wrote.
const WALK_PASSES: usize = 3;
/// How far past the run's start the unlink's landing point is drawn from, in simulated
/// milliseconds. One `network_hop` is 1 ms; a pass is its two scans, the cursor read, one hop per
/// page and a cleanup commit, and the unlink itself spans four hops (two reads and a commit) — so
/// this spans "before the first page", every gap between pages of the first walk, the gaps between
/// passes, and "after the whole run". The coverage property below proves the mid-walk landing is
/// reached rather than assuming it.
const WALK_NEMESIS_SPAN: u32 = 32;

/// One observation at the store seam, in the order the simulation produced them. Keys are kept as
/// text: every key in this run is ASCII, so text order is the store's byte order, and a failure
/// message stays readable.
#[derive(Clone, Debug)]
enum WalkEvent {
    /// The run began a GC pass.
    Pass,
    /// A `scan_page` of the `orphan:` ledger answered, ending on `last`; `more` is whether it
    /// handed back a cursor (the walk was not done).
    Page { last: Option<String>, more: bool },
    /// A commit wrote these `orphan:` marks: the unlink's, or GC's own on the positions it
    /// reclaims — the `reclaiming` swap, then the observed mark it leaves in a legacy mark's key
    /// (#1100) — which a pass writes only after its walk is done.
    Marked(Vec<String>),
}

/// A recording tap over the simulated-TiKV store: every call is forwarded unchanged, network hops
/// included, and the orphan-ledger pages and mark-writing commits are logged in the order they
/// complete. Instance state only (ADR-0035).
struct WalkMeta {
    inner: SimTikvMetadataStore,
    events: Mutex<Vec<WalkEvent>>,
}

impl WalkMeta {
    fn log(&self, event: WalkEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[async_trait]
impl MetadataStore for WalkMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let (items, next) = self.inner.scan_page(prefix, after, limit).await?;
        if prefix == metadata::ORPHAN_PREFIX {
            self.log(WalkEvent::Page {
                last: items
                    .last()
                    .map(|(key, _)| String::from_utf8_lossy(key).into_owned()),
                more: next.is_some(),
            });
        }
        Ok((items, next))
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let marks: Vec<String> = batch
            .puts
            .iter()
            .filter(|(key, _)| key.starts_with(metadata::ORPHAN_PREFIX))
            .map(|(key, _)| String::from_utf8_lossy(key).into_owned())
            .collect();
        let outcome = self.inner.commit(batch).await?;
        if outcome == CommitOutcome::Committed && !marks.is_empty() {
            self.log(WalkEvent::Marked(marks));
        }
        Ok(outcome)
    }
}

/// Where the unlink's marks landed relative to the walk — observed at the store seam.
struct WalkLanding {
    /// Between two pages of one pass's walk: after a page that handed back a cursor, before the
    /// next page of the same pass.
    mid_walk: bool,
    /// Mid-walk, with marks both behind the walk's cursor and ahead of it.
    behind_and_ahead: bool,
}

fn walk_landing(events: &[WalkEvent]) -> WalkLanding {
    let mut cursor: Option<&String> = None;
    for event in events {
        match event {
            WalkEvent::Pass => cursor = None,
            WalkEvent::Page { last, more } => cursor = last.as_ref().filter(|_| *more),
            WalkEvent::Marked(keys) => {
                let Some(at) = cursor else {
                    return WalkLanding {
                        mid_walk: false,
                        behind_and_ahead: false,
                    };
                };
                return WalkLanding {
                    mid_walk: true,
                    behind_and_ahead: keys.iter().any(|key| key < at)
                        && keys.iter().any(|key| key > at),
                };
            }
        }
    }
    WalkLanding {
        mid_walk: false,
        behind_and_ahead: false,
    }
}

/// A committed flat record placing each `(chunk, dserver)` as an un-erasure-coded chunk.
fn flat_committed_on(chunks: &[(ChunkId, DServerId)]) -> InodeRecord {
    InodeRecord {
        size: 5 * chunks.len() as u64,
        chunk_map: chunks
            .iter()
            .map(|&(id, dserver)| ChunkRef {
                id,
                scheme: EcScheme::None,
                len: 5,
                placement: vec![dserver],
            })
            .collect::<Vec<_>>()
            .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    }
}

/// One run: `WALK_PASSES` GC passes, each with a fresh `GcContext`, over a ledger of `actionable`
/// reclaimable marks (plus the live object's stale mark and two within-grace ones) paged `page_cap`
/// at a time, while the unlink lands `delay_millis` into the run. Asserts the retention property
/// and returns where the unlink landed.
async fn gc_walk_under_a_concurrent_unlink(
    page_cap: usize,
    actionable: usize,
    delay_millis: u64,
) -> WalkLanding {
    let d = servers();
    let meta = Arc::new(WalkMeta {
        inner: SimTikvMetadataStore::new().with_scan_cap(page_cap),
        events: Mutex::new(Vec::new()),
    });
    open_the_gate(&meta.inner).await;

    // The live object, referenced for the whole run — and a stale mark on its fragment, long past
    // grace, so only the reference keeps it.
    let live = frag_of(WALK_LIVE);
    d[1].put_fragment(live, Bytes::from_static(b"live"), None)
        .await
        .unwrap();
    let live_record = flat_committed_on(&[(WALK_LIVE, 1)]);
    let created = metadata::create(&*meta, ROOT, "walk-live", WALK_LIVE_INODE, &live_record);
    assert_eq!(created.await.unwrap(), CommitOutcome::Committed);
    mark_orphaned(&*meta, 1, live, 0).await.unwrap();

    // The object the concurrent task unlinks: referenced until it lands. Its chunks keep a stale,
    // expired lease, so after the unlink a mark is all that stands between them and a reclaim.
    for &(chunk, dserver) in &WALK_VICTIM {
        d[dserver as usize]
            .put_fragment(frag_of(chunk), Bytes::from_static(b"victim"), None)
            .await
            .unwrap();
        let lease = PendingEntry {
            lease_expiry_millis: 1,
            owner: None,
            staged: None,
        };
        metadata::put_pending(&*meta, chunk, &lease).await.unwrap();
    }
    let victim_record = flat_committed_on(&WALK_VICTIM);
    let created = metadata::create(
        &*meta,
        ROOT,
        "walk-victim",
        WALK_VICTIM_INODE,
        &victim_record,
    );
    assert_eq!(created.await.unwrap(), CommitOutcome::Committed);

    // Unreferenced fragments whose marks are inside grace for the whole run.
    for &chunk in &WALK_WITHIN_GRACE {
        d[2].put_fragment(frag_of(chunk), Bytes::from_static(b"held"), None)
            .await
            .unwrap();
        mark_orphaned(&*meta, 2, frag_of(chunk), WALK_NOW)
            .await
            .unwrap();
    }

    // The actionable ledger: unreferenced fragments whose marks are long past grace.
    let reclaimable: Vec<(DServerId, FragmentId)> = (0..actionable)
        .map(|i| {
            let chunk = WALK_ACTIONABLE_BASE + i as ChunkId;
            ((i % 4) as DServerId, frag_of(chunk))
        })
        .collect();
    for &(dserver, frag) in &reclaimable {
        d[dserver as usize]
            .put_fragment(frag, Bytes::from_static(b"garbage"), None)
            .await
            .unwrap();
        mark_orphaned(&*meta, dserver, frag, 0).await.unwrap();
    }

    // The run starts here: what the fixture wrote above is not the concurrent writer.
    meta.events.lock().unwrap().clear();

    // The genuinely concurrent unlink, landing where the seed (or the coverage walk) puts it.
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        async move {
            // Zero means now: the simulator's `sleep` never finishes inside the tick it was called
            // in (see `RESTORE_NEMESIS_SPAN`).
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            let unlinked = metadata::unlink(&*meta, None, ROOT, "walk-victim", WALK_NOW)
                .await
                .unwrap()
                .expect("the victim's name is bound until this unlink");
            assert_eq!(
                unlinked.outcome,
                CommitOutcome::Committed,
                "the concurrent unlink must land, or this run tests nothing"
            );
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-walk").await;
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    for pass in 1..=WALK_PASSES {
        meta.log(WalkEvent::Pass);
        // A FRESH context every pass, as the deployed loop builds one
        // (`crates/server/src/custodian.rs:600-608`).
        let ctx = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: WALK_GRACE,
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
            WALK_NOW,
        )
        .await;
        assert!(
            outcome.is_ok(),
            "GC pass {pass} failed (page cap {page_cap}, unlink at {delay_millis} ms): {:?}",
            outcome.err()
        );
    }
    writer
        .await
        .expect("the concurrent unlink ran to completion");
    let events = meta.events.lock().unwrap().clone();

    // (1) NEVER DELETE A REFERENCED FRAGMENT, OR ONE WHOSE OWN MARK IS INSIDE GRACE.
    assert!(
        d[1].get_fragment(live).await.unwrap().is_some(),
        "the referenced object's fragment was deleted (page cap {page_cap}, unlink at \
         {delay_millis} ms): {events:?}"
    );
    for &(chunk, dserver) in &WALK_VICTIM {
        assert!(
            d[dserver as usize]
                .get_fragment(frag_of(chunk))
                .await
                .unwrap()
                .is_some(),
            "chunk {chunk} on server {dserver} was deleted — referenced until the unlink, and \
             marked inside grace after it (page cap {page_cap}, unlink at {delay_millis} ms): \
             {events:?}"
        );
        assert_eq!(
            meta.get(&metadata::orphan_key(dserver, frag_of(chunk)))
                .await
                .unwrap(),
            Some(Bytes::from(WALK_NOW.to_string())),
            "the unlink's mark for chunk {chunk} was consumed inside its grace window"
        );
    }
    for &chunk in &WALK_WITHIN_GRACE {
        assert!(
            d[2].get_fragment(frag_of(chunk)).await.unwrap().is_some(),
            "a fragment whose mark is inside grace was deleted (page cap {page_cap}, unlink at \
             {delay_millis} ms)"
        );
    }

    // (2) EVERY FRAGMENT ACTIONABLE AT THE START IS RECLAIMED BY THE END, its legacy mark
    // consumed: the pass that deleted the bytes left GC's observed mark in the key, stamped with
    // its own reading (#1100), for the fragment-less sweep to retire a late-write deadline later.
    let observed = metadata::encode_orphan_mark(&metadata::OrphanMark::observed(WALK_NOW));
    for &(dserver, frag) in &reclaimable {
        assert!(
            d[dserver as usize]
                .get_fragment(frag)
                .await
                .unwrap()
                .is_none(),
            "{frag:?} on server {dserver} was actionable from the start and survived the run \
             (page cap {page_cap}, unlink at {delay_millis} ms): {events:?}"
        );
        assert_eq!(
            meta.get(&metadata::orphan_key(dserver, frag))
                .await
                .unwrap()
                .map(|value| value.to_vec()),
            Some(observed.to_vec()),
            "{frag:?} on server {dserver} was reclaimed under a legacy mark, so its key must hold \
             the observed mark of the pass that reclaimed it (page cap {page_cap}, unlink at \
             {delay_millis} ms): {events:?}"
        );
    }

    walk_landing(&events)
}

/// The campaign leg: the seed picks the page cap, how long the ledger is, and where the unlink
/// lands, so 50 seeds sweep the schedule space around the walk's pages.
async fn prop_gc_orphan_walk_under_a_concurrent_unlink(rng: &mut ChaCha8Rng) {
    let page_cap = 3 + (rng.next_u32() % 4) as usize;
    let actionable =
        page_cap * (3 + (rng.next_u32() % 3) as usize) + (rng.next_u32() as usize % page_cap);
    let delay = u64::from(rng.next_u32() % (WALK_NEMESIS_SPAN + 1));
    gc_walk_under_a_concurrent_unlink(page_cap, actionable, delay).await;
}

/// **The mid-walk landing is genuinely REACHED.** Walks the unlink's landing point across the
/// whole span in one run, asserting the full property at every point, then asserts that at least
/// one landing fell between two pages of a pass's walk with marks both behind the walk's cursor and
/// ahead of it — the interleaving this property is about. Without it, a span that drifted past the
/// walk would leave the campaign green with nothing behind it.
async fn prop_gc_orphan_walk_reaches_the_mid_walk_landing() {
    let mut mid_walk = Vec::new();
    for delay in 0..=u64::from(WALK_NEMESIS_SPAN) {
        let landing = gc_walk_under_a_concurrent_unlink(3, 12, delay).await;
        if landing.mid_walk && landing.behind_and_ahead {
            mid_walk.push(delay);
        }
    }
    assert!(
        !mid_walk.is_empty(),
        "no landing point in 0..={WALK_NEMESIS_SPAN} ms fell between two pages of a walk with \
         marks both behind and ahead of it — the interleaving this property exists for was never \
         exercised"
    );
}

// ---- property 13: the staged reads of GC **and reconstruction** across a part commit, a
//      publication flip and its retirement drain (issues #803, #813) ----
//
// GC protects a multipart upload's staged bytes as a class of their own, read through each
// session's bounded ranges in a fixed order — its owned staging entries (`sidx:`), then its
// committed parts (`part:`), then the `inode:` scan — because three moves hand one chunk's
// protection from one of those classes to the next, each in a single batch: a part commit
// (`sidx:` → `part:`), the publication's root flip (`part:` → a committed inode, the part record
// kept), and the retirement drain that later deletes the part record (`0016:782-800`, X67
// `0016:2596`). A reading that took a destination before its source could see the chunk in
// neither class.
//
// **Reconstruction reads the same two classes in the same order, and stakes the same thing on
// it** (#813): an obligation is discarded — deleted with nothing resolved — only when NO record,
// committed or staged, names or holds its chunk (a committed chunk's obligation is discharged
// against its committed map, as before), so a pass that saw the chunk in neither class deletes
// the one durable record saying it is short a fragment — and can then answer `Satisfied` over a
// loss nothing repaired. So this property runs over BOTH loops ([`Driver`]), the same three
// moves at the same seed-picked instants, each asserting what its own loop stands to lose.
//
// The per-pass legs in `crates/custodian/tests/staged_protection.rs` pin that order with a double
// that lands each move at a scripted instant. Here a genuinely concurrent task makes all three
// moves over the simulated-TiKV model, each at an instant the seed picks, while passes run back
// to back. Under GC the chunk's fragment carries an `orphan:` mark past grace for the whole run,
// so its protection is all that keeps it on disk; under reconstruction the fragment is LOST and
// its repair obligation queued, so its protection is all that keeps the obligation. The coverage
// leg proves the sweep reaches, for each move and each loop, a landing between the two reads it
// hands protection across and a landing outside them.

/// Which custodian loop a handoff run drives across the three moves — the two that read the
/// staged classes and the committed namespace in one pass and decide something irreversible off
/// the pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Driver {
    /// GC's reclaim. The moving chunk's fragment is on disk under an `orphan:` mark past grace,
    /// so a pass that finds it in neither class deletes the bytes.
    Gc,
    /// Reconstruction's drain (#813). The moving chunk's fragment is gone and its obligation is
    /// queued, so a pass that finds it in neither class deletes the obligation — the only record
    /// of the loss.
    Reconstruction,
}

/// The upload whose part the concurrent task commits and publishes: 32 lowercase-hex characters.
const HANDOFF_UPLOAD: &str = "80380380380380380380380380380380";
/// The chunk that moves: one un-erasure-coded fragment on server 1 — marked past grace all run
/// under [`Driver::Gc`], absent with its repair obligation queued under
/// [`Driver::Reconstruction`].
const HANDOFF_CHUNK: ChunkId = 0x8030;
/// The control no class ever names: an unprotected fragment on server 2 marked past grace, which
/// the first GC pass reclaims, and — under [`Driver::Reconstruction`] — a queued obligation for
/// that same id, which the pass drains. Either way the positive observable that the loop under
/// test is deleting at all in this run, so keeping the moving chunk proves something.
const HANDOFF_STRAY: ChunkId = 0x8031;
/// The inode the publication flip writes.
const HANDOFF_INODE: InodeId = 6;
const HANDOFF_OBJECT: &str = "handoff";
const HANDOFF_GRACE: u64 = 50;
const HANDOFF_NOW: u64 = 10_000;
/// How long the tap takes to carry a read's answer back, in simulated milliseconds, after the
/// model's own 1 ms request hop. Three, so that the gap between two consecutive reads' answers
/// (4 ms) holds two commits landing 2 ms apart strictly inside it — a flip and the drain right
/// behind it, the one schedule a reading that took committed inodes before part records sees in
/// neither class — rather than only on ties the scheduler breaks.
const HANDOFF_REPLY_MILLIS: u64 = 3;
/// How far apart the concurrent task's moves are drawn, in simulated milliseconds: the part commit
/// lands up to this far into the run, the flip up to this far after the fence, and the drain up to
/// this far after the flip. A read here takes 4 ms and a GC pass is six reads (plus a cleanup
/// commit when it reclaims), so this spans about one pass per gap — the coverage leg below proves
/// the landings between the reads are reached rather than assuming it.
const HANDOFF_SPAN: u32 = 24;
/// The most passes one run makes before it gives up on the concurrent task finishing.
const HANDOFF_MAX_PASSES: usize = 64;

/// The three moves, each one batch handing a chunk's protection from one class to the next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Handoff {
    /// Deletes the owned staging entry and writes the part record naming the chunk.
    PartCommit,
    /// Writes the committed inode naming the chunk and moves the session to `Completed`, keeping
    /// the part record.
    Flip,
    /// Deletes the part record (the retirement drain; its `retire:records:` key is left out — no
    /// pass in this slice reads `retire:`).
    Drain,
}

impl Handoff {
    const ALL: [Handoff; 3] = [Handoff::PartCommit, Handoff::Flip, Handoff::Drain];

    /// This move's position in [`Handoff::ALL`].
    fn index(self) -> usize {
        match self {
            Handoff::PartCommit => 0,
            Handoff::Flip => 1,
            Handoff::Drain => 2,
        }
    }

    /// The two reads this move hands protection across: its source, then its destination.
    fn reads(self, upload: &UploadId) -> (Vec<u8>, Vec<u8>) {
        match self {
            Handoff::PartCommit => (sidx_range(upload), part_range(upload)),
            Handoff::Flip | Handoff::Drain => (part_range(upload), b"inode:".to_vec()),
        }
    }
}

/// One observation at the store seam, in the order the simulation produced them. Keys are kept as
/// text — every key in this run is ASCII — so a failure message stays readable.
#[derive(Clone, Debug)]
enum HandoffEvent {
    /// A GC pass began.
    Pass,
    /// A read's answer was taken, of this key or prefix.
    Read(String),
    /// A move's batch applied.
    Landed(Handoff),
}

/// A recording tap over the simulated-TiKV store. Every call is forwarded, network hops included,
/// and each read's answer is logged the instant it is taken — then carried back over a reply hop of
/// its own ([`HANDOFF_REPLY_MILLIS`]), so two consecutive reads are separated by instants a
/// concurrent commit can land on strictly between them, rather than only by a tie the scheduler
/// breaks. Instance state only (ADR-0035).
struct HandoffMeta {
    inner: SimTikvMetadataStore,
    events: Mutex<Vec<HandoffEvent>>,
}

impl HandoffMeta {
    fn log(&self, event: HandoffEvent) {
        self.events.lock().unwrap().push(event);
    }

    /// Log that a read of `subject` was answered, then carry the answer back.
    async fn answered(&self, subject: &[u8]) {
        self.log(HandoffEvent::Read(
            String::from_utf8_lossy(subject).into_owned(),
        ));
        madsim::time::sleep(Duration::from_millis(HANDOFF_REPLY_MILLIS)).await;
    }
}

#[async_trait]
impl MetadataStore for HandoffMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        self.answered(key).await;
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let answer = self.inner.scan(prefix).await?;
        self.answered(prefix).await;
        Ok(answer)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await?;
        self.answered(prefix).await;
        Ok(page)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// A session record targeting [`HANDOFF_OBJECT`] in `state` (its JSON), as the base decoder spells
/// it and checked against it.
fn handoff_session(state: &str) -> Bytes {
    let bytes = format!(
        "{{\"parent\":{ROOT},\"object\":\"{HANDOFF_OBJECT}\",\"created_at_millis\":100,\
         \"clock_source\":\"wall\",\"segment_nonce\":\"0123456789abcdef0123456789abcdef\",\
         \"epoch\":1,\"attempts\":1,\"state\":{state}}}"
    )
    .into_bytes();
    decode_session_record(&bytes).expect("the seeded session record decodes");
    Bytes::from(bytes)
}

fn handoff_chunk_ref() -> ChunkRef {
    ChunkRef {
        id: HANDOFF_CHUNK,
        scheme: EcScheme::None,
        len: 5,
        placement: vec![1],
    }
}

/// Where each move landed relative to the two reads it hands protection across — observed at the
/// store seam.
struct HandoffLandings {
    /// Whether each move landed at all.
    landed: [bool; 3],
    /// For each move, the GC pass it landed inside of — after that pass's source read and before
    /// its destination read — by the log position of the pass's start; `None` when it landed in no
    /// such window.
    between: [Option<usize>; 3],
}

impl HandoffLandings {
    fn between(&self, handoff: Handoff) -> bool {
        self.between[handoff.index()].is_some()
    }

    fn outside(&self, handoff: Handoff) -> bool {
        self.landed[handoff.index()] && self.between[handoff.index()].is_none()
    }

    /// Whether the flip AND the drain both landed between the SAME pass's part read and its
    /// `inode:` scan — the schedule in which a reading that took committed inodes first sees the
    /// chunk in neither class.
    fn published_within_one_window(&self) -> bool {
        let flip = self.between[Handoff::Flip.index()];
        flip.is_some() && flip == self.between[Handoff::Drain.index()]
    }
}

fn handoff_landings(events: &[HandoffEvent], upload: &UploadId) -> HandoffLandings {
    let mut landings = HandoffLandings {
        landed: [false; 3],
        between: [None; 3],
    };
    for handoff in Handoff::ALL {
        let Some(at) = events
            .iter()
            .position(|event| matches!(event, HandoffEvent::Landed(h) if *h == handoff))
        else {
            continue;
        };
        landings.landed[handoff.index()] = true;
        let (source, destination) = handoff.reads(upload);
        let Some(start) = events[..at]
            .iter()
            .rposition(|event| matches!(event, HandoffEvent::Pass))
        else {
            continue;
        };
        let end = events[at..]
            .iter()
            .position(|event| matches!(event, HandoffEvent::Pass))
            .map_or(events.len(), |offset| at + offset);
        let read_in = |subject: &[u8], window: &[HandoffEvent]| {
            window
                .iter()
                .any(|event| matches!(event, HandoffEvent::Read(s) if s.as_bytes() == subject))
        };
        if read_in(&source, &events[start..at]) && read_in(&destination, &events[at..end]) {
            landings.between[handoff.index()] = Some(start);
        }
    }
    landings
}

/// One run: `driver`'s passes back to back while the concurrent task commits the part `gaps[0]` ms
/// into the run, fences the session to `Completing` and flips `gaps[1]` ms after the commit, and
/// drains `gaps[2]` ms after the flip, as a batch of its own. Asserts after every pass that the
/// moving chunk still holds what its class protects — its fragment on disk under
/// [`Driver::Gc`], its repair obligation under [`Driver::Reconstruction`] — and returns where each
/// move landed.
async fn staged_handoffs_under(driver: Driver, gaps: [u64; 3]) -> HandoffLandings {
    let pass_clock = wyrd_testkit::ManualClock::new(HANDOFF_NOW);
    let d = servers_on(&pass_clock);
    let meta = Arc::new(HandoffMeta {
        inner: SimTikvMetadataStore::new(),
        events: Mutex::new(Vec::new()),
    });
    open_the_gate(&meta.inner).await;
    let upload = UploadId::new(HANDOFF_UPLOAD).expect("32 lowercase-hex characters");
    let part = PartNumber::new(1).expect("a part number in range");
    let fragment = frag_of(HANDOFF_CHUNK);
    let stray = frag_of(HANDOFF_STRAY);

    // An `Open` session with one owned staging entry planning the chunk on server 1.
    let open = handoff_session("{\"kind\":\"Open\"}");
    let owned_key = sidx_key(&upload, part, HANDOFF_CHUNK);
    let staged = StagedPlacement::new(EcScheme::None, vec![1]).expect("a supported scheme");
    let owned = OwnedEntry::new(upload.clone(), HANDOFF_NOW * 1_000, staged);
    let seeded = meta
        .commit(
            WriteBatch::new()
                .put(mpu_key(&upload), open.clone())
                .put(owned_key.clone(), metadata::encode(&owned.to_pending())),
        )
        .await
        .unwrap();
    assert_eq!(seeded, CommitOutcome::Committed);
    match driver {
        // GC: the bytes are there, both positions marked past grace, so only the staged/committed
        // protection keeps the moving chunk's fragment and nothing keeps the stray's.
        Driver::Gc => {
            d[1].put_fragment(fragment, Bytes::from_static(b"staged"), None)
                .await
                .unwrap();
            d[2].put_fragment(stray, Bytes::from_static(b"stray"), None)
                .await
                .unwrap();
            mark_orphaned(&*meta, 1, fragment, 0).await.unwrap();
            mark_orphaned(&*meta, 2, stray, 0).await.unwrap();
        }
        // Reconstruction: the moving chunk's fragment is GONE — the loss an obligation exists to
        // record — and the stray's obligation names a chunk no class ever names, so the pass
        // drains it and proves it is draining at all. The fragment is left off disk rather than
        // placed intact so this leg survives #814, which will rebuild an intact staged chunk and
        // may drain its obligation as a duplicate finding.
        Driver::Reconstruction => {
            repair::enqueue_repair(&*meta, HANDOFF_CHUNK, "scrub")
                .await
                .unwrap();
            repair::enqueue_repair(&*meta, HANDOFF_STRAY, "scrub")
                .await
                .unwrap();
        }
    }

    // The part record the commit writes, and the records the publication writes.
    let chunk = String::from_utf8(metadata::encode(&handoff_chunk_ref()).to_vec()).unwrap();
    let part_record = Bytes::from(
        format!(
            "{{\"chunks\":[{chunk}],\"len\":5,\"digest\":\"{}\",\"committed_at_millis\":1,\
             \"session_epoch\":1}}",
            "ef".repeat(32)
        )
        .into_bytes(),
    );
    decode_part_record(&part_record).expect("the part record decodes");
    let completing = handoff_session(&format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":1,\"segments_written\":0,\
         \"publish_target\":{{\"parent\":{ROOT},\"name\":\"{HANDOFF_OBJECT}\",\"epoch\":1}}}}"
    ));
    let completed = handoff_session(&format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":{HANDOFF_INODE},\"version\":1,\
         \"etag\":\"{}-1\",\"completed_at_millis\":2,\"complete_fingerprint\":\"{}\"}}}}",
        "ab".repeat(32),
        "cd".repeat(32)
    ));
    let published = InodeRecord {
        size: 5,
        chunk_map: vec![handoff_chunk_ref()].into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    };

    // The run starts here: what the fixture wrote above is not the concurrent task.
    meta.events.lock().unwrap().clear();

    let done = Arc::new(AtomicBool::new(false));
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let done = Arc::clone(&done);
        let upload = upload.clone();
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            let pause = |millis: u64| async move {
                if millis > 0 {
                    madsim::time::sleep(Duration::from_millis(millis)).await;
                }
            };
            let land = |batch: WriteBatch, handoff: Handoff| {
                let meta = Arc::clone(&meta);
                async move {
                    let outcome = meta.commit(batch).await.unwrap();
                    assert_eq!(
                        outcome,
                        CommitOutcome::Committed,
                        "the {handoff:?} must land, or this run tests nothing"
                    );
                    meta.log(HandoffEvent::Landed(handoff));
                }
            };

            pause(gaps[0]).await;
            let commit = WriteBatch::new()
                .require(mpu_key(&upload), open.clone())
                .delete(owned_key)
                .put(part_key(&upload, part), part_record);
            land(commit, Handoff::PartCommit).await;

            // The Complete fence: the session goes to `Completing` before the flip.
            let fence = WriteBatch::new()
                .require(mpu_key(&upload), open)
                .put(mpu_key(&upload), completing.clone());
            assert_eq!(meta.commit(fence).await.unwrap(), CommitOutcome::Committed);

            pause(gaps[1]).await;
            let flip = WriteBatch::new()
                .require(mpu_key(&upload), completing)
                .require_absent(metadata::inode_key(HANDOFF_INODE))
                .require_absent(metadata::dirent_key(ROOT, HANDOFF_OBJECT))
                .put(
                    metadata::inode_key(HANDOFF_INODE),
                    metadata::encode(&published),
                )
                .put(
                    metadata::dirent_key(ROOT, HANDOFF_OBJECT),
                    metadata::encode(&metadata::DirentRecord {
                        inode: HANDOFF_INODE,
                    }),
                )
                .put(mpu_key(&upload), completed);
            land(flip, Handoff::Flip).await;

            pause(gaps[2]).await;
            land(
                WriteBatch::new().delete(part_key(&upload, part)),
                Handoff::Drain,
            )
            .await;
            done.store(true, Ordering::Relaxed);
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-staged-handoffs").await;
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let topo = four_domains();
    let mut passes = 0;
    loop {
        // One more pass once every move has landed, so a pass reads the store the moves left.
        let finished = done.load(Ordering::Relaxed);
        meta.log(HandoffEvent::Pass);
        let gc = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: HANDOFF_GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let recon = ReconstructionContext {
            meta: &*meta,
            fleet: &fleet,
            topology: &topo,
            unreachable: &[],
            clock: &pass_clock,
            staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: wyrd_custodian::Tombstone::Retain,
        };
        let outcome = match driver {
            Driver::Gc => {
                reconcile_step(
                    &zone,
                    &custodian,
                    Some(&gc),
                    None,
                    None,
                    None,
                    None,
                    HANDOFF_NOW,
                )
                .await
            }
            Driver::Reconstruction => {
                reconcile_step(
                    &zone,
                    &custodian,
                    None,
                    None,
                    Some(&recon),
                    None,
                    None,
                    HANDOFF_NOW,
                )
                .await
            }
        };
        passes += 1;
        assert!(
            outcome.is_ok(),
            "{driver:?} pass {passes} failed (gaps {gaps:?}): {:?}",
            outcome.err()
        );
        match driver {
            Driver::Gc => assert!(
                d[1].get_fragment(fragment).await.unwrap().is_some(),
                "GC pass {passes} reclaimed the moving chunk's fragment, which an owned staging \
                 entry, a part record or a committed inode named at every instant of the run — the \
                 pass's readings saw it in no class (gaps {gaps:?}): {:?}",
                meta.events.lock().unwrap()
            ),
            Driver::Reconstruction => assert!(
                queued(&*meta, HANDOFF_CHUNK).await,
                "reconstruction pass {passes} drained the moving chunk's obligation, which an owned \
                 staging entry, a part record or a committed inode named at every instant of the \
                 run — the pass's readings saw it in no class, so it discarded the only record that \
                 the chunk is short a fragment (gaps {gaps:?}): {:?}",
                meta.events.lock().unwrap()
            ),
        }
        if finished {
            break;
        }
        assert!(
            passes < HANDOFF_MAX_PASSES,
            "the concurrent task never finished its moves (gaps {gaps:?})"
        );
    }
    writer.await.expect("the concurrent task ran to completion");
    // The run's observations end here: the reads below are the property's, not a pass's.
    let events = meta.events.lock().unwrap().clone();

    // Every move landed, the chunk ends where the publication put it, and what its class protects
    // survived every pass — while the control beside it, which no class ever named, did not.
    match driver {
        Driver::Gc => {
            assert!(
                is_marked(&*meta, 1, fragment).await,
                "the moving chunk's mark was consumed without a reclaim (gaps {gaps:?})"
            );
            assert!(
                d[2].get_fragment(stray).await.unwrap().is_none(),
                "the unprotected stray survived every pass: GC reclaimed nothing in this run, so \
                 keeping the chunk proves nothing (gaps {gaps:?})"
            );
        }
        Driver::Reconstruction => {
            assert!(
                queued(&*meta, HANDOFF_CHUNK).await,
                "the moving chunk's obligation is gone by the end of the run (gaps {gaps:?})"
            );
            assert!(
                !queued(&*meta, HANDOFF_STRAY).await,
                "the control obligation — for a chunk no committed map and no staged record ever \
                 named — survived every pass: reconstruction drained nothing in this run, so \
                 keeping the moving chunk's obligation proves nothing (gaps {gaps:?})"
            );
        }
    }
    assert!(
        meta.get(&metadata::inode_key(HANDOFF_INODE))
            .await
            .unwrap()
            .is_some()
            && meta.get(&part_key(&upload, part)).await.unwrap().is_none(),
        "the publication did not leave the chunk named by the committed inode alone (gaps {gaps:?})"
    );

    handoff_landings(&events, &upload)
}

/// Whether `chunk` still has a queued repair obligation, read through the production queue
/// ([`repair::queued_repairs`]) rather than a key the test spells itself.
async fn queued(meta: &dyn MetadataStore, chunk: ChunkId) -> bool {
    repair::queued_repairs(meta).await.unwrap().contains(&chunk)
}

/// The campaign leg: the seed picks when each of the three moves lands, so 50 seeds sweep the
/// schedule space around GC's staged and committed reads.
async fn prop_gc_staged_handoffs_never_reclaim_the_chunk(rng: &mut ChaCha8Rng) {
    let gaps = [(); 3].map(|()| u64::from(rng.next_u32() % (HANDOFF_SPAN + 1)));
    staged_handoffs_under(Driver::Gc, gaps).await;
}

/// The same campaign leg over **reconstruction**'s reading of the same two classes (#813): the
/// obligation for the moving chunk survives every schedule, and the obligation for a chunk no
/// class names is drained.
async fn prop_reconstruction_staged_handoffs_never_drain_the_obligation(rng: &mut ChaCha8Rng) {
    let gaps = [(); 3].map(|()| u64::from(rng.next_u32() % (HANDOFF_SPAN + 1)));
    staged_handoffs_under(Driver::Reconstruction, gaps).await;
}

/// **The windows this property exists for are genuinely REACHED**, for `driver`'s own reads. Walks
/// one spacing across the whole span — for all three moves, and again with the drain right behind
/// the flip — asserting the property at every point. Then it asserts that each move landed between
/// the two reads it hands protection across in at least one run and outside them in at least one
/// other, and that in at least one run the flip and the drain both landed between the same pass's
/// two reads: the schedule a reading that took committed inodes before part records sees the chunk
/// in neither class. Without it, a span that drifted away from a loop's reads would leave the
/// campaign green with nothing behind it.
async fn staged_handoffs_reach_between_and_outside_the_reads(driver: Driver) {
    let mut between = [false; 3];
    let mut outside = [false; 3];
    let mut published_within_one_window = false;
    for spacing in 0..=u64::from(HANDOFF_SPAN) {
        for drain_gap in [spacing, 0] {
            let landed = staged_handoffs_under(driver, [spacing, spacing, drain_gap]).await;
            for handoff in Handoff::ALL {
                between[handoff.index()] |= landed.between(handoff);
                outside[handoff.index()] |= landed.outside(handoff);
            }
            published_within_one_window |= landed.published_within_one_window();
        }
    }
    for handoff in Handoff::ALL {
        assert!(
            between[handoff.index()],
            "no spacing in 0..={HANDOFF_SPAN} ms landed the {handoff:?} between the two reads \
             {driver:?} hands protection across — the schedule this property exists for was never \
             exercised"
        );
        assert!(
            outside[handoff.index()],
            "no spacing in 0..={HANDOFF_SPAN} ms landed the {handoff:?} outside the two reads \
             {driver:?} hands protection across — the sweep is stuck in one regime"
        );
    }
    assert!(
        published_within_one_window,
        "no spacing in 0..={HANDOFF_SPAN} ms landed the flip AND the drain between one {driver:?} \
         pass's part read and its inode scan — the one publication schedule a destination-first \
         reading loses the chunk on was never exercised"
    );
}

async fn prop_gc_staged_handoffs_reach_between_and_outside_the_reads() {
    staged_handoffs_reach_between_and_outside_the_reads(Driver::Gc).await;
}

async fn prop_reconstruction_staged_handoffs_reach_between_and_outside_the_reads() {
    staged_handoffs_reach_between_and_outside_the_reads(Driver::Reconstruction).await;
}

// ---- property 14: a mover's adoption races GC's reclaim of the position it pre-marked (#804) ----
//
// A repoint pre-marks its destination position, writes the fragment there, and later adopts it in
// one CAS preconditioned on the pre-mark's exact bytes (`0016:1285-1292`). A pre-mark is a
// grace-limited promise, so a mover paused past the grace window meets GC reclaiming the position.
// GC records that reclamation — the mark swapped to `reclaiming` — BEFORE it deletes the fragment
// (`0016:1312-1320`), so the adoption either lands first (GC's intent loses, and the placement names
// bytes that are still there) or loses (GC deleted the bytes, and nothing is published). What it
// must never do is commit after the delete: a ledger still holding the pre-mark's bytes over a
// deleted fragment is the window a delete-first GC leaves open, and a placement over deleted bytes
// is 0016's outcome (c).
//
// The per-pass leg in `crates/custodian/tests/gc_reclaim_intent.rs` (B(iii)) lands the adoption
// inside GC's delete at a scripted instant. Here the mover is a genuinely concurrent task over the
// simulated-TiKV model, landing where the seed puts it, and every D-server call a pass makes — each
// listing and each delete — spans a simulated hop, so the adoption can land before GC reads the
// mark, between that read and GC's intent, inside the delete, and after the whole pass. The
// coverage leg proves both outcomes, the lost intent and the landing inside the delete are reached.

/// The object's chunk: its source fragment on server 0, referenced for the whole run, and the
/// mover's copy of it on server 1 — the pre-marked destination.
const ADOPT_CHUNK: ChunkId = 0x8040;
/// An unreferenced fragment on server 2, marked long past grace: GC reclaims it in every run — the
/// positive observable that GC is reclaiming at all.
const ADOPT_STRAY: ChunkId = 0x8041;
const ADOPT_INODE: InodeId = 8;
const ADOPT_OBJECT: &str = "adopt";
const ADOPT_GRACE: u64 = 50;
const ADOPT_NOW: u64 = 10_000;
/// How far into the run the adoption is drawn, in simulated milliseconds. A pass here takes about
/// 14: four reads before the fleet walk (session listing, inodes, cursor, ledger), four listings of
/// a hop each, the intent commit (two hops), two deletes of a hop each and the cleanup commit (two
/// hops). The adoption itself is a two-hop commit. So this spans "before the pass reads the mark"
/// through "after the whole pass", and the coverage leg proves the landings between are reached.
const ADOPT_SPAN: u32 = 20;
/// The most GC passes one run makes before it gives up on the mover finishing.
const ADOPT_MAX_PASSES: usize = 16;

/// The pre-mark's value: the legacy decimal, or 0016's structured shape naming the move's nonce.
#[derive(Clone, Copy, Debug)]
enum PreMark {
    Legacy,
    Structured,
}

impl PreMark {
    fn bytes(self) -> Bytes {
        match self {
            PreMark::Legacy => Bytes::from_static(b"0"),
            PreMark::Structured => {
                Bytes::from_static(br#"{"orphaned_at_millis":0,"event":"move-8040"}"#)
            }
        }
    }
}

/// One observation at the store seams, in the order the simulation produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AdoptEvent {
    /// A GC pass began.
    Pass,
    /// A ledger page handed the pre-mark to the pass.
    PreMarkRead,
    /// A D server began deleting a fragment; the delete spans a hop.
    DeleteBegan(DServerId, FragmentId),
    /// ...and the bytes are gone.
    Deleted(DServerId, FragmentId),
    /// A commit other than the adoption deleted the pre-mark's key: GC consumed it.
    PreMarkConsumed,
    /// The adoption was answered.
    Adoption(CommitOutcome),
}

type AdoptLog = Arc<Mutex<Vec<AdoptEvent>>>;

fn adopt_premark_key() -> Vec<u8> {
    metadata::orphan_key(1, frag_of(ADOPT_CHUNK))
}

/// A recording tap over the simulated-TiKV store: every call is forwarded, network hops included.
/// Instance state only (ADR-0035).
struct AdoptMeta {
    inner: SimTikvMetadataStore,
    log: AdoptLog,
}

#[async_trait]
impl MetadataStore for AdoptMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let (items, next) = self.inner.scan_page(prefix, after, limit).await?;
        if prefix == metadata::ORPHAN_PREFIX && items.iter().any(|(k, _)| *k == adopt_premark_key())
        {
            self.log.lock().unwrap().push(AdoptEvent::PreMarkRead);
        }
        Ok((items, next))
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let consumes = batch.deletes.contains(&adopt_premark_key())
            && !batch.puts.iter().any(|(key, _)| key.starts_with(b"inode:"));
        let outcome = self.inner.commit(batch).await?;
        if consumes && outcome == CommitOutcome::Committed {
            self.log.lock().unwrap().push(AdoptEvent::PreMarkConsumed);
        }
        Ok(outcome)
    }
}

/// A D server whose listing and delete each span a simulated hop, logging when a delete begins and
/// when its bytes are gone.
struct HopDServer<'a> {
    id: DServerId,
    inner: &'a MemDServer,
    log: AdoptLog,
}

#[async_trait]
impl ChunkStore for HopDServer<'_> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.inner.put_fragment(id, fragment, deadline_millis).await
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        madsim::time::sleep(Duration::from_millis(1)).await;
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.log
            .lock()
            .unwrap()
            .push(AdoptEvent::DeleteBegan(self.id, id));
        madsim::time::sleep(Duration::from_millis(1)).await;
        self.inner.delete_fragment(id).await?;
        self.log
            .lock()
            .unwrap()
            .push(AdoptEvent::Deleted(self.id, id));
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// What one run's adoption met, observed at the store seams.
struct AdoptRun {
    /// The adoption committed: the mover won.
    adopted: bool,
    /// GC deleted the pre-marked destination's bytes.
    reclaimed: bool,
    /// The adoption committed after a pass had read the pre-mark and before that pass ended: GC's
    /// intent on the bytes it read lost to it.
    lost_to_the_adoption: bool,
    /// The adoption was answered after GC began deleting the destination's bytes and before GC
    /// consumed the mark — where a delete-first GC leaves the pre-mark's bytes standing over a
    /// deleted fragment.
    inside_the_delete: bool,
}

fn adopt_run(events: &[AdoptEvent]) -> AdoptRun {
    let position = |wanted: &AdoptEvent| events.iter().position(|event| event == wanted);
    let destination = frag_of(ADOPT_CHUNK);
    let answered = events
        .iter()
        .position(|event| matches!(event, AdoptEvent::Adoption(_)));
    let adopted = events.contains(&AdoptEvent::Adoption(CommitOutcome::Committed));
    let lost_to_the_adoption = adopted
        && answered.is_some_and(|at| {
            events[..at]
                .iter()
                .rev()
                .take_while(|event| **event != AdoptEvent::Pass)
                .any(|event| *event == AdoptEvent::PreMarkRead)
        });
    let inside_the_delete = match (
        position(&AdoptEvent::DeleteBegan(1, destination)),
        answered,
        position(&AdoptEvent::PreMarkConsumed),
    ) {
        (Some(began), Some(at), Some(consumed)) => began < at && at < consumed,
        _ => false,
    };
    AdoptRun {
        adopted,
        reclaimed: events.contains(&AdoptEvent::Deleted(1, destination)),
        lost_to_the_adoption,
        inside_the_delete,
    }
}

/// One run: GC passes back to back while the mover's adoption lands `delay_millis` into the run.
/// Asserts that no committed placement ever names a deleted fragment, and returns what the
/// adoption met.
async fn adoption_races_gc(premark: PreMark, delay_millis: u64) -> AdoptRun {
    let d = servers();
    let log: AdoptLog = Arc::new(Mutex::new(Vec::new()));
    let meta = Arc::new(AdoptMeta {
        inner: SimTikvMetadataStore::new(),
        log: Arc::clone(&log),
    });
    open_the_gate(&meta.inner).await;
    let chunk = frag_of(ADOPT_CHUNK);
    let stray = frag_of(ADOPT_STRAY);

    // The object, its source fragment on server 0.
    d[0].put_fragment(chunk, Bytes::from_static(b"source"), None)
        .await
        .unwrap();
    let prior = flat_committed_on(&[(ADOPT_CHUNK, 0)]);
    let created = metadata::create(&*meta, ROOT, ADOPT_OBJECT, ADOPT_INODE, &prior);
    assert_eq!(created.await.unwrap(), CommitOutcome::Committed);
    // The mover's destination: pre-marked, then written — and then the mover paused past the
    // grace window, so the pre-mark is stale when GC meets it.
    let premark_key = adopt_premark_key();
    let premarked = meta
        .commit(WriteBatch::new().put(premark_key.clone(), premark.bytes()))
        .await
        .unwrap();
    assert_eq!(premarked, CommitOutcome::Committed);
    d[1].put_fragment(chunk, Bytes::from_static(b"destination"), None)
        .await
        .unwrap();
    // The positive observable.
    d[2].put_fragment(stray, Bytes::from_static(b"stray"), None)
        .await
        .unwrap();
    mark_orphaned(&*meta, 2, stray, 0).await.unwrap();

    // The run starts here: what the fixture wrote above is not the mover.
    log.lock().unwrap().clear();

    // The adoption: the placement moves to server 1 only if the pre-mark still holds exactly the
    // bytes the mover wrote, and the source position is orphaned in the same commit.
    let next = InodeRecord {
        version: 2,
        ..flat_committed_on(&[(ADOPT_CHUNK, 1)])
    };
    let inode_key = metadata::inode_key(ADOPT_INODE);
    let adoption = WriteBatch::new()
        .require(inode_key.clone(), metadata::encode(&prior))
        .put(inode_key.clone(), metadata::encode(&next))
        .require(premark_key.clone(), premark.bytes())
        .delete(premark_key)
        .put(
            metadata::orphan_key(0, chunk),
            Bytes::from(ADOPT_NOW.to_string()),
        );
    let done = Arc::new(AtomicBool::new(false));
    let mover = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let log = Arc::clone(&log);
        let done = Arc::clone(&done);
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            let outcome = meta.commit(adoption).await.unwrap();
            log.lock().unwrap().push(AdoptEvent::Adoption(outcome));
            done.store(true, Ordering::Relaxed);
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-reclaim-intent").await;
    let hops: Vec<HopDServer<'_>> = d
        .iter()
        .enumerate()
        .map(|(id, inner)| HopDServer {
            id: id as DServerId,
            inner,
            log: Arc::clone(&log),
        })
        .collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = hops
        .iter()
        .map(|hop| (hop.id, hop as &dyn ChunkStore))
        .collect();
    let mut passes = 0;
    loop {
        // One more pass once the adoption has been answered, so a pass reads what it left.
        let finished = done.load(Ordering::Relaxed);
        log.lock().unwrap().push(AdoptEvent::Pass);
        let ctx = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: ADOPT_GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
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
            ADOPT_NOW,
        )
        .await;
        passes += 1;
        assert!(
            outcome.is_ok(),
            "GC pass {passes} failed ({premark:?} pre-mark, adoption at {delay_millis} ms): {:?}",
            outcome.err()
        );
        if finished {
            break;
        }
        assert!(
            passes < ADOPT_MAX_PASSES,
            "the adoption was never answered ({premark:?} pre-mark, at {delay_millis} ms)"
        );
    }
    mover.await.expect("the mover ran to completion");
    let events = log.lock().unwrap().clone();
    let run = adopt_run(&events);

    // NEVER A PLACEMENT OVER DELETED BYTES (outcome (c)): wherever the committed record places the
    // chunk, that D server still holds it.
    let record: InodeRecord =
        metadata::decode(&meta.get(&inode_key).await.unwrap().unwrap()).unwrap();
    let placed = record.chunk_map.as_flat().unwrap()[0].placement[0];
    assert!(
        d[placed as usize]
            .get_fragment(chunk)
            .await
            .unwrap()
            .is_some(),
        "the committed placement names server {placed}, whose copy of the chunk was deleted — the \
         adoption landed over bytes GC had already destroyed ({premark:?} pre-mark, adoption at \
         {delay_millis} ms): {events:?}"
    );
    // The adoption is the only writer of the placement, so the record says who won.
    assert_eq!(
        run.adopted,
        placed == 1,
        "the adoption's answer and the committed placement disagree: {events:?}"
    );
    assert!(
        !(run.adopted && run.reclaimed),
        "the adoption committed AND GC deleted its destination ({premark:?} pre-mark, adoption at \
         {delay_millis} ms): {events:?}"
    );
    // The source copy is referenced until the adoption, and marked inside grace by it: never lost.
    assert!(
        d[0].get_fragment(chunk).await.unwrap().is_some(),
        "the chunk's source copy was deleted: {events:?}"
    );
    assert!(
        d[2].get_fragment(stray).await.unwrap().is_none(),
        "the unprotected stray survived every pass: GC reclaimed nothing in this run, so the \
         property proves nothing ({premark:?} pre-mark, adoption at {delay_millis} ms)"
    );
    run
}

/// The campaign leg: the seed picks the pre-mark's shape and where the adoption lands, so 50 seeds
/// sweep the schedule space around GC's read, its intent and its delete.
async fn prop_gc_reclaim_intent_never_publishes_over_deleted_bytes(rng: &mut ChaCha8Rng) {
    let premark = if rng.next_u32().is_multiple_of(2) {
        PreMark::Legacy
    } else {
        PreMark::Structured
    };
    let delay = u64::from(rng.next_u32() % (ADOPT_SPAN + 1));
    adoption_races_gc(premark, delay).await;
}

/// **Both outcomes, and the windows between them, are genuinely REACHED.** Walks the adoption's
/// landing across the whole span for both pre-mark shapes, asserting the property at every point,
/// then asserts that the mover won in some run and GC in another; that in some run the adoption
/// won after a pass had read the pre-mark (GC's intent lost to it); and that in some run the
/// adoption was answered inside GC's delete — the one landing a delete-first GC turns into a
/// placement over deleted bytes. Without it, a span that drifted away from the pass would leave
/// the campaign green with nothing behind it.
async fn prop_gc_reclaim_intent_reaches_both_outcomes() {
    let (mut adopted, mut reclaimed, mut lost, mut inside) = (false, false, false, false);
    for premark in [PreMark::Legacy, PreMark::Structured] {
        for delay in 0..=u64::from(ADOPT_SPAN) {
            let run = adoption_races_gc(premark, delay).await;
            adopted |= run.adopted;
            reclaimed |= run.reclaimed;
            lost |= run.lost_to_the_adoption;
            inside |= run.inside_the_delete;
        }
    }
    assert!(
        adopted,
        "no landing in 0..={ADOPT_SPAN} ms let the mover's adoption win"
    );
    assert!(
        reclaimed,
        "no landing in 0..={ADOPT_SPAN} ms let GC reclaim the pre-marked destination"
    );
    assert!(
        lost,
        "no landing in 0..={ADOPT_SPAN} ms committed the adoption after a pass read the pre-mark — \
         GC's intent never met a mark that changed under it"
    );
    assert!(
        inside,
        "no landing in 0..={ADOPT_SPAN} ms answered the adoption inside GC's delete — the \
         interleaving this property exists for was never exercised"
    );
}

// ---- property 15: GC's sweep of fragment-less marks under a concurrent re-stamp (#800) ----
//
// A mark whose position holds no fragment is deleted by GC's sweep once the pass's own listing
// shows the position empty past the mark's late-write deadline (proposal 0016, `0016:1359-1408`).
// The delete is a compare-and-swap from the bytes the pass read, because a writer may re-stamp the
// mark between that read and the delete — a fresh pre-mark over the same position — and a blind
// delete would take the refreshed mark with it, leaving whatever it was written to evidence with
// no evidence at all (#661 round 1's finding). The per-pass legs in
// `crates/custodian/tests/gc_mark_sweep.rs` land that writer at scripted instants (D(i), D(iii));
// here the ledger is paged over the simulated-TiKV model with a page cap the seed picks, and a
// genuinely concurrent task re-stamps one sweep target at an instant the seed picks — before the
// pass reads it, between that read and the delete, inside the delete's own commit, or after it.
//
// The sweep deletes on a stamp GC wrote, never on a writer's (#1100): the targets here are GC's
// own observed marks, a late-write deadline old, and a legacy mark the sweep reads is not deleted
// but replaced, under its exact bytes, by an observed mark stamped with the pass's reading.
//
// The property: the refreshed mark is never deleted. A structured re-stamp holds exactly the
// refreshed value to the end of the run; a legacy one holds it until a pass reads it, and from
// then on the key holds that pass's observed mark, stamped inside its late-write deadline for the
// whole run. Every other sweep target is gone by the end of the run (the sweep is running). The
// coverage leg proves that some landing point falls between a pass's read of the target and its
// delete of it, and that some does not.

/// Where the sweep targets' chunk ids start: target `i` is chunk `SWEEP_BASE + i`, fragment 0, on
/// D server `i % 4` — a fragment-less observed mark stamped at zero ([`observed_mark_at`]), so
/// every pass here is past its late-write deadline.
const SWEEP_BASE: ChunkId = 0x8050;
/// The grace every pass runs with: the deployed 60 s, which the late-write deadline (41 s) sits
/// strictly inside.
const SWEEP_GRACE: u64 = 60_000;
/// Every pass runs at this instant: past the late-write deadline of every mark stamped at zero, and
/// inside that of the re-stamp, which is stamped here — so the refreshed mark is never old enough
/// to sweep in this run, and neither is the observed mark a pass makes of a legacy re-stamp, which
/// is stamped here too; a delete of either can only be the pass mistaking it for the mark it read.
const SWEEP_NOW: u64 = 100_000;
/// Passes per run: the first sweeps the ledger, the rest walk what the re-stamp left.
const SWEEP_PASSES: usize = 3;
/// How far into the run the re-stamp is drawn, in simulated milliseconds. A pass here is its
/// staged listing, its `inode:` scan and cursor read (a hop each), one hop per ledger page, and the
/// sweep's commit (two hops; a lost one adds a retry and a read), so three passes take about 30 ms
/// at the smallest page cap; the re-stamp itself is a two-hop commit. This spans "before the first
/// pass reads the target" through "after the last pass", and the coverage leg proves the landings
/// between are reached.
const SWEEP_SPAN: u32 = 36;

/// The re-stamp's value: a fresh legacy decimal, or 0016's structured shape naming a new move.
#[derive(Clone, Copy, Debug)]
enum Restamp {
    Legacy,
    Structured,
}

impl Restamp {
    fn bytes(self) -> Bytes {
        match self {
            Restamp::Legacy => Bytes::from(SWEEP_NOW.to_string()),
            Restamp::Structured => Bytes::from(format!(
                r#"{{"orphaned_at_millis":{SWEEP_NOW},"event":"move-8050"}}"#
            )),
        }
    }
}

/// GC's observed mark as it is stored (`wyrd_core::metadata::OBSERVED_EVENT`, #1100), stamped
/// `at`: the one mark whose key the fragment-less sweep deletes on the stamp alone, a late-write
/// deadline after it.
fn observed_mark_at(at: u64) -> Bytes {
    Bytes::from(format!(
        r#"{{"orphaned_at_millis":{at},"event":"gc-observed"}}"#
    ))
}

/// One observation at the store seam, in the order the simulation produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SweepEvent {
    /// A GC pass began.
    Pass,
    /// A ledger page handed the target's mark to the pass.
    TargetRead,
    /// A commit deleting the target's key under a precondition on it — the sweep's delete — was
    /// answered.
    DeleteTried(CommitOutcome),
    /// The concurrent writer's re-stamp committed.
    Restamped,
    /// A commit replacing the target's mark under a precondition on it — a pass recording that it
    /// read a legacy mark there (#1100) — was answered.
    ObserveTried(CommitOutcome),
}

/// A recording tap over the simulated-TiKV store: every call is forwarded unchanged, network hops
/// included, and the target's reads, deletes and re-stamp are logged in the order they complete.
/// Instance state only (ADR-0035).
struct SweepMeta {
    inner: SimTikvMetadataStore,
    target: Vec<u8>,
    events: Mutex<Vec<SweepEvent>>,
}

impl SweepMeta {
    fn log(&self, event: SweepEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[async_trait]
impl MetadataStore for SweepMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let (items, next) = self.inner.scan_page(prefix, after, limit).await?;
        if prefix == metadata::ORPHAN_PREFIX && items.iter().any(|(key, _)| *key == self.target) {
            self.log(SweepEvent::TargetRead);
        }
        Ok((items, next))
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let deletes_target = batch.deletes.contains(&self.target)
            && batch.preconditions.iter().any(|pre| pre.key == self.target);
        let puts_target = batch.puts.iter().any(|(key, _)| *key == self.target);
        // The writer's re-stamp is blind; GC's replacement of a legacy mark is conditioned on the
        // bytes it read.
        let conditioned = batch.preconditions.iter().any(|pre| pre.key == self.target);
        let outcome = self.inner.commit(batch).await?;
        if deletes_target {
            self.log(SweepEvent::DeleteTried(outcome));
        }
        if puts_target && conditioned {
            self.log(SweepEvent::ObserveTried(outcome));
        }
        if puts_target && !conditioned && outcome == CommitOutcome::Committed {
            self.log(SweepEvent::Restamped);
        }
        Ok(outcome)
    }
}

/// Whether the re-stamp landed between a pass's read of the target and that same pass's delete of
/// it: a read after the pass began and before the re-stamp, and a delete tried after the re-stamp
/// and before the next pass began.
fn restamp_between_read_and_delete(events: &[SweepEvent]) -> bool {
    let Some(landed) = events.iter().position(|e| *e == SweepEvent::Restamped) else {
        return false;
    };
    let began = events[..landed]
        .iter()
        .rposition(|e| *e == SweepEvent::Pass)
        .map_or(0, |at| at + 1);
    let ends = events[landed..]
        .iter()
        .position(|e| *e == SweepEvent::Pass)
        .map_or(events.len(), |at| landed + at);
    events[began..landed].contains(&SweepEvent::TargetRead)
        && events[landed..ends]
            .iter()
            .any(|e| matches!(e, SweepEvent::DeleteTried(_)))
}

/// One run: `SWEEP_PASSES` GC passes, each with a fresh `GcContext`, over `targets` fragment-less
/// marks paged `page_cap` at a time, while a concurrent writer re-stamps target `restamped`
/// `delay_millis` into the run. Asserts the property and returns whether the re-stamp landed
/// between a pass's read of the target and its delete.
async fn sweep_under_a_concurrent_restamp(
    page_cap: usize,
    targets: usize,
    restamped: usize,
    restamp: Restamp,
    delay_millis: u64,
) -> bool {
    let d = servers();
    let marks: Vec<(DServerId, FragmentId)> = (0..targets)
        .map(|i| ((i % 4) as DServerId, frag_of(SWEEP_BASE + i as ChunkId)))
        .collect();
    let (target_server, target) = marks[restamped];
    let target_key = metadata::orphan_key(target_server, target);
    let meta = Arc::new(SweepMeta {
        inner: SimTikvMetadataStore::new().with_scan_cap(page_cap),
        target: target_key.clone(),
        events: Mutex::new(Vec::new()),
    });
    for &(dserver, frag) in &marks {
        let seeded =
            WriteBatch::new().put(metadata::orphan_key(dserver, frag), observed_mark_at(0));
        assert_eq!(
            meta.inner.commit(seeded).await.unwrap(),
            CommitOutcome::Committed
        );
    }
    // The run starts here: the fixture's own writes are not the concurrent writer.
    meta.events.lock().unwrap().clear();

    let refreshed = restamp.bytes();
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let key = target_key.clone();
        let value = refreshed.clone();
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            // A blind put, retried: one that meets a pass's in-flight commit on the key loses the
            // lock race as `Err` — never `Conflict`, which a blind batch cannot have — and a real
            // writer tries again.
            loop {
                match meta
                    .commit(WriteBatch::new().put(key.clone(), value.clone()))
                    .await
                {
                    Ok(outcome) => {
                        assert_eq!(
                            outcome,
                            CommitOutcome::Committed,
                            "a blind batch is never Conflict"
                        );
                        break;
                    }
                    Err(_) => madsim::time::sleep(Duration::from_millis(1)).await,
                }
            }
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-mark-sweep").await;
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    for pass in 1..=SWEEP_PASSES {
        meta.log(SweepEvent::Pass);
        // A FRESH context every pass, as the deployed loop builds one
        // (`crates/server/src/custodian.rs:600-608`).
        let ctx = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: SWEEP_GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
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
            SWEEP_NOW,
        )
        .await;
        assert!(
            outcome.is_ok(),
            "GC pass {pass} failed (page cap {page_cap}, {targets} targets, re-stamp of \
             #{restamped} at {delay_millis} ms): {:?}",
            outcome.err()
        );
    }
    writer
        .await
        .expect("the concurrent re-stamp ran to completion");
    let events = meta.events.lock().unwrap().clone();

    // (1) THE REFRESHED MARK IS NEVER DELETED. A structured one holds exactly what its writer
    // wrote. So does a legacy one no pass read; one a pass did read was replaced by that pass's
    // observed mark, stamped at the pass's instant and so inside its late-write deadline for the
    // rest of the run (#1100).
    let landed = events
        .iter()
        .position(|e| *e == SweepEvent::Restamped)
        .expect("the re-stamp committed");
    let read_since = events[landed..].contains(&SweepEvent::TargetRead);
    let expected = match restamp {
        Restamp::Legacy if read_since => observed_mark_at(SWEEP_NOW),
        Restamp::Legacy | Restamp::Structured => refreshed,
    };
    assert_eq!(
        meta.get(&target_key).await.unwrap(),
        Some(expected),
        "the re-stamped mark was deleted, or holds neither its writer's value nor the observed \
         mark of a pass that read it ({restamp:?} re-stamp of #{restamped} at {delay_millis} ms, \
         page cap {page_cap}, {targets} targets, read since: {read_since}): {events:?}"
    );
    // (2) EVERY OTHER TARGET IS SWEPT: the sweep ran, so the property above was earned.
    for (i, &(dserver, frag)) in marks.iter().enumerate() {
        if i != restamped {
            assert!(
                !is_marked(&*meta, dserver, frag).await,
                "target #{i} ({frag:?} on server {dserver}) is fragment-less and past its \
                 late-write deadline, and survived the run (page cap {page_cap}, re-stamp at \
                 {delay_millis} ms): {events:?}"
            );
        }
    }
    restamp_between_read_and_delete(&events)
}

/// The campaign leg: the seed picks the page cap, how many targets the ledger holds, which of them
/// the writer re-stamps, the re-stamp's shape and where it lands, so 50 seeds sweep the schedule
/// space around the pass's pages and its delete.
async fn prop_gc_fragment_less_sweep_never_deletes_a_restamped_mark(rng: &mut ChaCha8Rng) {
    let page_cap = 2 + (rng.next_u32() % 4) as usize;
    let targets =
        page_cap * (2 + (rng.next_u32() % 2) as usize) + (rng.next_u32() as usize % page_cap);
    let restamped = rng.next_u32() as usize % targets;
    let restamp = if rng.next_u32().is_multiple_of(2) {
        Restamp::Legacy
    } else {
        Restamp::Structured
    };
    let delay = u64::from(rng.next_u32() % (SWEEP_SPAN + 1));
    sweep_under_a_concurrent_restamp(page_cap, targets, restamped, restamp, delay).await;
}

/// **The window between the read and the delete is genuinely REACHED, and so is the outside of
/// it.** Walks the re-stamp's landing point across the whole span for both shapes, asserting the
/// full property at every point, then asserts that some landing fell between a pass's read of the
/// target and its delete of it — the interleaving a blind delete loses the refreshed mark to — and
/// some did not. Without it, a span that drifted away from the pass would leave the campaign green
/// with nothing behind it.
async fn prop_gc_fragment_less_sweep_reaches_between_the_read_and_the_delete() {
    let (mut between, mut outside) = (Vec::new(), Vec::new());
    for restamp in [Restamp::Legacy, Restamp::Structured] {
        for delay in 0..=u64::from(SWEEP_SPAN) {
            if sweep_under_a_concurrent_restamp(2, 8, 1, restamp, delay).await {
                between.push((restamp, delay));
            } else {
                outside.push((restamp, delay));
            }
        }
    }
    assert!(
        !between.is_empty(),
        "no landing point in 0..={SWEEP_SPAN} ms fell between a pass's read of the target and its \
         delete of it — the interleaving this property exists for was never exercised"
    );
    assert!(
        !outside.is_empty(),
        "every landing point in 0..={SWEEP_SPAN} ms fell between a pass's read and its delete — \
         the span no longer covers the landings before the read and after the delete"
    );
}

// ---- property 16: the sweep's judgement of an ambiguous commit, under a concurrent writer ----
// ---- (#800, PR #823 review) ----
//
// A sweep commit the store answers with an out-of-flight `CommitUnknownResult` landed whole or not
// at all, and the pass judges it from a fresh read of every key in it — sequential reads, each a
// network round-trip, between any two of which another writer (a second custodian across a
// leadership handoff) may delete or re-create a mark of that batch. The judgement must rest on the
// commit's atomicity and never on one read alone: a mark still holding what the pass read proves
// the batch landed nowhere, so a sibling found gone was the other writer's delete and is claimed
// by nobody (`mark-gone`); with no such survivor a gone key is recorded as gone and attributed to
// nobody (`sweep-unattributed`); and in no case is a `sweep-mark` claimed from an ambiguous commit.
// The per-pass legs D(iv) and D(vi) in `crates/custodian/tests/gc_mark_sweep.rs` land the other
// writer at a scripted instant; here the ledger is paged over the simulated-TiKV model, the
// ambiguity strikes the sweep's commit through a tap that applies the batch whole or not at all,
// and a genuinely concurrent task lands its delete or re-stamp at an instant the seed picks —
// before the pass's first read-back, between two of them, or after the last.
//
// The targets are marks the sweep deletes on their own stamp: GC's observed marks, a late-write
// deadline old (#1100). The other writer's re-stamp is a legacy mark, which no pass deletes: the
// first pass whose window reads it replaces it with its own observed mark.
//
// The property: the struck pass claims no sweep and answers `Partial`; every key it read back is
// judged by the batch, not alone; and the sweep still converges — by the end of the run every
// target is gone except a re-stamped one, which holds exactly its re-stamp, or, once a pass has
// read it, that pass's observed mark. The coverage leg proves
// that under each fate the other writer's landing is reached both before the pass's first
// read-back of the raced key and after its last read-back.

/// Where this property's targets' chunk ids start: target `i` is chunk `AMBIG_BASE + i`, fragment
/// 0, on D server `i % 4` — a fragment-less observed mark stamped at zero ([`observed_mark_at`]),
/// past its late-write deadline at [`SWEEP_NOW`].
const AMBIG_BASE: ChunkId = 0x8090;
/// How far after the ambiguous answer the other writer's landing is drawn, in simulated
/// milliseconds. The read-backs follow the answer at one hop each, one per target, so this spans
/// "before the first read-back" through "after the last" for the target counts drawn below.
const AMBIG_SPAN: u32 = 24;

/// What became of the struck commit: applied whole, or not at all. The store cannot say which;
/// the tap knows, so the leg can check the judgement against the truth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Landed,
    NotLanded,
}

/// What the other writer does to its target once the ambiguous answer is out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OtherWriter {
    /// A blind delete: the mark is gone by another hand.
    Delete,
    /// A blind re-stamp at [`SWEEP_NOW`]: a fresh legacy mark, which no pass deletes. The first
    /// pass to read it replaces it with an observed mark stamped at the same instant (#1100).
    Restamp,
}

/// How long the other writer waits for the ambiguous answer, in simulated milliseconds, before it
/// gives the run up: far longer than the passes of a run take together, so a sweep that never
/// commits a delete fails the run instead of leaving the writer waiting for ever.
const AMBIG_ANSWER_WAIT: u64 = 1_000;

/// One observation at the store seam, in the order the simulation produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AmbigEvent {
    /// A GC pass began.
    Pass,
    /// The sweep's delete of the targets was answered with an out-of-flight unknown result.
    Ambiguous,
    /// The pass read target `i` back after the ambiguous answer, and found this.
    ReadBack(usize, Option<Bytes>),
    /// The other writer's commit on its target landed.
    OtherLanded,
    /// A ledger page handed the other writer's key to a pass.
    RacedRead,
}

/// A tap over the simulated-TiKV store: every call is forwarded, network hops included, except the
/// one conditional delete of the targets, which is answered ambiguously — applied whole or not at
/// all, as the `MetadataStore` contract has it, then `CommitUnknownResult` out of flight. Target
/// read-backs after that answer and the other writer's landing are logged in completion order.
/// Instance state only (ADR-0035).
struct AmbiguousSweepMeta {
    inner: SimTikvMetadataStore,
    /// The targets' keys, by target index.
    targets: Vec<Vec<u8>>,
    /// The other writer's key.
    other: Vec<u8>,
    fate: Fate,
    /// The nemesis fires once: set when the sweep's delete is taken.
    struck: AtomicBool,
    /// Set once the ambiguous answer is out — what the other writer waits for.
    answered: AtomicBool,
    events: Mutex<Vec<AmbigEvent>>,
}

impl AmbiguousSweepMeta {
    fn log(&self, event: AmbigEvent) {
        self.events.lock().unwrap().push(event);
    }

    fn answered(&self) -> bool {
        self.answered.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetadataStore for AmbiguousSweepMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        if self.answered() {
            if let Some(i) = self.targets.iter().position(|t| t == key) {
                self.log(AmbigEvent::ReadBack(i, value.clone()));
            }
        }
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let (items, next) = self.inner.scan_page(prefix, after, limit).await?;
        if prefix == metadata::ORPHAN_PREFIX && items.iter().any(|(key, _)| *key == self.other) {
            self.log(AmbigEvent::RacedRead);
        }
        Ok((items, next))
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let sweeps_a_target = self.targets.iter().any(|t| {
            batch.deletes.contains(t) && batch.preconditions.iter().any(|pre| pre.key == *t)
        });
        if sweeps_a_target && !self.struck.swap(true, Ordering::SeqCst) {
            // The resolver accepts the batch — nothing has moved a target yet, the other writer
            // waits for this very answer — and the reply is lost. Landed: applied whole, by the
            // store itself. Not landed: nothing is applied, and the two round-trips still pass.
            match self.fate {
                Fate::Landed => {
                    let outcome = self.inner.commit(batch).await?;
                    assert_eq!(
                        outcome,
                        CommitOutcome::Committed,
                        "fixture: the struck sweep commit's preconditions hold"
                    );
                }
                Fate::NotLanded => madsim::time::sleep(Duration::from_millis(2)).await,
            }
            self.log(AmbigEvent::Ambiguous);
            self.answered.store(true, Ordering::SeqCst);
            return Err(BoxError::from(sim_commit_unknown_result(
                SIM_COMMIT_UNKNOWN_RESULT,
            )));
        }
        let other = batch.preconditions.is_empty()
            && (batch.deletes.contains(&self.other)
                || batch.puts.iter().any(|(key, _)| *key == self.other));
        let outcome = self.inner.commit(batch).await?;
        if other && outcome == CommitOutcome::Committed {
            self.log(AmbigEvent::OtherLanded);
        }
        Ok(outcome)
    }
}

/// A `tracing` layer that keeps every field of every event as text, so a leg reads back the audit
/// lines a pass emitted — action, reason, counter and the mark they name — with no formatter in
/// between. Instance state only (ADR-0035).
#[derive(Clone, Default)]
struct AuditCapture {
    lines: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
}

struct TextVisitor<'a>(&'a mut BTreeMap<String, String>);

impl tracing::field::Visit for TextVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AuditCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut line = BTreeMap::new();
        event.record(&mut TextVisitor(&mut line));
        self.lines.lock().unwrap().push(line);
    }
}

impl AuditCapture {
    /// Every audit line of `action` naming `frag` on `dserver`.
    fn of(
        &self,
        action: &str,
        dserver: DServerId,
        frag: FragmentId,
    ) -> Vec<BTreeMap<String, String>> {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| {
                line.get("action").map(String::as_str) == Some(action)
                    && line.get("dserver") == Some(&dserver.to_string())
                    && line.get("index") == Some(&frag.index.to_string())
                    && line.get("chunk") == Some(&chunk_hex(frag.chunk))
            })
            .cloned()
            .collect()
    }

    /// The reasons of every `skip-mark` line naming `frag` on `dserver`.
    fn skips(&self, dserver: DServerId, frag: FragmentId) -> Vec<String> {
        self.of("skip-mark", dserver, frag)
            .iter()
            .filter_map(|line| line.get("reason").cloned())
            .collect()
    }

    /// How many lines carried the field `name` — for a counter, how often it ticked.
    fn ticks(&self, name: &str) -> usize {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains_key(name))
            .count()
    }
}

/// Where the other writer's landing fell relative to the struck pass's read-backs.
struct AmbigRun {
    /// It landed before the pass read its target back — the read saw the other writer's work.
    before_first_read_back: bool,
    /// It landed after the pass's last read-back — the judgement saw the batch as it was.
    after_last_read_back: bool,
}

/// One run: `SWEEP_PASSES` GC passes over `targets` fragment-less marks paged `page_cap` at a
/// time, the first pass's sweep commit answered ambiguously with `fate`, while a concurrent writer
/// does `other` to target `raced` `delay_millis` after that answer. Asserts the property and
/// returns where the landing fell.
async fn sweep_judged_after_an_ambiguous_commit(
    page_cap: usize,
    targets: usize,
    raced: usize,
    other: OtherWriter,
    fate: Fate,
    delay_millis: u64,
) -> AmbigRun {
    assert!(
        targets >= 2,
        "a sibling is what the judgement reads the batch by"
    );
    let d = servers();
    let marks: Vec<(DServerId, FragmentId)> = (0..targets)
        .map(|i| ((i % 4) as DServerId, frag_of(AMBIG_BASE + i as ChunkId)))
        .collect();
    let keys: Vec<Vec<u8>> = marks
        .iter()
        .map(|&(dserver, frag)| metadata::orphan_key(dserver, frag))
        .collect();
    let meta = Arc::new(AmbiguousSweepMeta {
        inner: SimTikvMetadataStore::new().with_scan_cap(page_cap),
        targets: keys.clone(),
        other: keys[raced].clone(),
        fate,
        struck: AtomicBool::new(false),
        answered: AtomicBool::new(false),
        events: Mutex::new(Vec::new()),
    });
    for key in &keys {
        let seeded = WriteBatch::new().put(key.clone(), observed_mark_at(0));
        assert_eq!(
            meta.inner.commit(seeded).await.unwrap(),
            CommitOutcome::Committed
        );
    }
    let original = meta
        .get(&keys[0])
        .await
        .unwrap()
        .expect("fixture: the marks are written");
    // The run starts here: the fixture's own writes are not the other writer.
    meta.events.lock().unwrap().clear();

    let restamp = Bytes::from(SWEEP_NOW.to_string());
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let key = keys[raced].clone();
        let restamp = restamp.clone();
        async move {
            let mut waited = 0;
            while !meta.answered() {
                assert!(
                    waited < AMBIG_ANSWER_WAIT,
                    "no sweep commit was struck within {AMBIG_ANSWER_WAIT} ms — the passes \
                     deleted no target"
                );
                madsim::time::sleep(Duration::from_millis(1)).await;
                waited += 1;
            }
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            // Blind, retried: one that meets a pass's in-flight commit on the key loses the lock
            // race as `Err` — never `Conflict`, which a blind batch cannot have — and tries again.
            loop {
                let batch = match other {
                    OtherWriter::Delete => WriteBatch::new().delete(key.clone()),
                    OtherWriter::Restamp => WriteBatch::new().put(key.clone(), restamp.clone()),
                };
                match meta.commit(batch).await {
                    Ok(outcome) => {
                        assert_eq!(
                            outcome,
                            CommitOutcome::Committed,
                            "a blind batch is never Conflict"
                        );
                        break;
                    }
                    Err(_) => madsim::time::sleep(Duration::from_millis(1)).await,
                }
            }
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-ambiguous-sweep").await;
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let mut passes: Vec<(Reconciled, AuditCapture)> = Vec::with_capacity(SWEEP_PASSES);
    for pass in 1..=SWEEP_PASSES {
        meta.log(AmbigEvent::Pass);
        let capture = AuditCapture::default();
        // A FRESH context every pass, as the deployed loop builds one.
        let ctx = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: SWEEP_GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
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
            SWEEP_NOW,
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
        let answer = outcome.unwrap_or_else(|err| {
            panic!(
                "GC pass {pass} failed ({fate:?}, {other:?} of #{raced} at {delay_millis} ms, \
                 page cap {page_cap}, {targets} targets): {err}"
            )
        });
        passes.push((answer, capture));
    }
    writer.await.expect("the other writer ran to completion");
    let events = meta.events.lock().unwrap().clone();
    let context = format!(
        "{fate:?}, {other:?} of #{raced} at {delay_millis} ms, page cap {page_cap}, {targets} \
         targets: {events:?}"
    );

    // The ambiguity was exercised, once, and the pass it struck read every key of the batch back.
    let struck = events
        .iter()
        .position(|e| *e == AmbigEvent::Ambiguous)
        .unwrap_or_else(|| panic!("the sweep's commit was never struck — {context}"));
    assert_eq!(
        events
            .iter()
            .filter(|e| **e == AmbigEvent::Ambiguous)
            .count(),
        1,
        "struck once — {context}"
    );
    let struck_end = events[struck..]
        .iter()
        .position(|e| *e == AmbigEvent::Pass)
        .map_or(events.len(), |at| struck + at);
    let read_backs: Vec<(usize, Option<Bytes>)> = events[struck..struck_end]
        .iter()
        .filter_map(|e| match e {
            AmbigEvent::ReadBack(i, value) => Some((*i, value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        read_backs.len(),
        targets,
        "the struck pass reads every key of the ambiguous batch back, once — {context}"
    );

    // (1) NOTHING IS CLAIMED FROM AN AMBIGUOUS COMMIT: no sweep audited, none counted, and the
    // pass is no certification.
    let (answer, audit) = &passes[0];
    assert_eq!(
        *answer,
        Reconciled::Partial,
        "the struck pass answers Partial — {context}"
    );
    for &(dserver, frag) in &marks {
        assert!(
            audit.of("sweep-mark", dserver, frag).is_empty(),
            "the struck pass claimed a sweep it cannot know it made — {context}"
        );
    }
    assert_eq!(
        audit.ticks("monotonic_counter.gc_orphan_marks_swept"),
        0,
        "the struck pass counted a sweep it cannot know it made — {context}"
    );

    // (2) EACH KEY IS JUDGED BY THE BATCH, NOT ALONE. A survivor holding what the pass read is
    // exactly the not-landed fate: the tap knows, the pass infers.
    let survivor = read_backs
        .iter()
        .any(|(_, value)| value.as_ref() == Some(&original));
    assert_eq!(
        survivor,
        fate == Fate::NotLanded,
        "fixture: a sibling holding the read bytes is the not-landed fate and nothing else — \
         {context}"
    );
    for (i, value) in &read_backs {
        let (dserver, frag) = marks[*i];
        let skips = audit.skips(dserver, frag);
        let unattributed = audit.of("sweep-unattributed", dserver, frag).len();
        match value {
            Some(now) if *now == original => {
                assert_eq!(skips, ["mark-unchanged"], "target #{i} — {context}");
                assert_eq!(unattributed, 0, "target #{i} — {context}");
            }
            Some(_) => {
                assert_eq!(skips, ["mark-changed"], "target #{i} — {context}");
                assert_eq!(unattributed, 0, "target #{i} — {context}");
            }
            None if survivor => {
                assert_eq!(
                    skips,
                    ["mark-gone"],
                    "target #{i}: a sibling holding what the pass read proves the batch did not \
                     land, so this key was the other writer's delete — {context}"
                );
                assert_eq!(unattributed, 0, "target #{i} — {context}");
            }
            None => {
                assert!(skips.is_empty(), "target #{i} — {context}");
                assert_eq!(
                    unattributed, 1,
                    "target #{i}: gone with nothing to say by whose hand is recorded once as \
                     unattributed — {context}"
                );
            }
        }
    }

    // (3) THE SWEEP STILL CONVERGES, and no mark is ever claimed twice. The re-stamp is a legacy
    // mark and is never deleted: it holds what its writer wrote until a pass's window reads it,
    // and that pass's observed mark from then on — stamped at the pass's instant, so inside its
    // late-write deadline for the rest of the run (#1100).
    let read_since_the_restamp = events
        .iter()
        .position(|e| *e == AmbigEvent::OtherLanded)
        .is_some_and(|landed| events[landed..].contains(&AmbigEvent::RacedRead));
    for (i, &(dserver, frag)) in marks.iter().enumerate() {
        if i == raced && other == OtherWriter::Restamp {
            let expected = if read_since_the_restamp {
                observed_mark_at(SWEEP_NOW)
            } else {
                restamp.clone()
            };
            assert_eq!(
                meta.get(&keys[i]).await.unwrap(),
                Some(expected),
                "the re-stamped mark was deleted, or holds neither its writer's value nor the \
                 observed mark of a pass that read it — {context}"
            );
        } else {
            assert!(
                !is_marked(&*meta, dserver, frag).await,
                "target #{i} is fragment-less and past its late-write deadline, and survived the \
                 run — {context}"
            );
        }
        let claims: usize = passes
            .iter()
            .map(|(_, audit)| audit.of("sweep-mark", dserver, frag).len())
            .sum();
        assert!(
            claims <= 1,
            "target #{i} claimed swept {claims} times — {context}"
        );
    }

    let landed = events.iter().position(|e| *e == AmbigEvent::OtherLanded);
    let first_read_back = events[struck..struck_end]
        .iter()
        .position(|e| matches!(e, AmbigEvent::ReadBack(i, _) if *i == raced))
        .map(|at| struck + at);
    let last_read_back = events[struck..struck_end]
        .iter()
        .rposition(|e| matches!(e, AmbigEvent::ReadBack(..)))
        .map(|at| struck + at);
    AmbigRun {
        before_first_read_back: matches!((landed, first_read_back), (Some(l), Some(r)) if l < r),
        after_last_read_back: matches!((landed, last_read_back), (Some(l), Some(r)) if l > r),
    }
}

/// The campaign leg: the seed picks the page cap, how many targets the ledger holds, which of them
/// the other writer touches and how, the struck commit's fate and where the landing falls, so 50
/// seeds sweep the schedule space around the pass's read-backs.
async fn prop_gc_sweep_judges_an_ambiguous_commit_as_one_batch(rng: &mut ChaCha8Rng) {
    let page_cap = 2 + (rng.next_u32() % 4) as usize;
    let targets =
        page_cap * (2 + (rng.next_u32() % 2) as usize) + (rng.next_u32() as usize % page_cap);
    let raced = rng.next_u32() as usize % targets;
    let other = if rng.next_u32().is_multiple_of(2) {
        OtherWriter::Delete
    } else {
        OtherWriter::Restamp
    };
    let fate = if rng.next_u32().is_multiple_of(2) {
        Fate::Landed
    } else {
        Fate::NotLanded
    };
    let delay = u64::from(rng.next_u32() % (AMBIG_SPAN + 1));
    sweep_judged_after_an_ambiguous_commit(page_cap, targets, raced, other, fate, delay).await;
}

/// **The landing before the read-back is genuinely REACHED, and so is the one after it, under
/// each fate.** Walks the other writer's landing across the span for both of its shapes and both
/// fates, asserting the full property at every point, then asserts that some landing fell before
/// the pass read the raced key back — the interleaving a per-key judgement misattributes — and
/// some after its last read-back. Without it, a span that drifted away from the read-backs would
/// leave the campaign green with nothing behind it.
async fn prop_gc_sweep_ambiguity_reaches_before_and_after_the_read_back() {
    for fate in [Fate::Landed, Fate::NotLanded] {
        let (mut before, mut after) = (Vec::new(), Vec::new());
        for other in [OtherWriter::Delete, OtherWriter::Restamp] {
            for delay in 0..=u64::from(AMBIG_SPAN) {
                let run = sweep_judged_after_an_ambiguous_commit(2, 8, 6, other, fate, delay).await;
                if run.before_first_read_back {
                    before.push((other, delay));
                }
                if run.after_last_read_back {
                    after.push((other, delay));
                }
            }
        }
        assert!(
            !before.is_empty(),
            "{fate:?}: no landing in 0..={AMBIG_SPAN} ms fell before the struck pass read the \
             raced key back — the interleaving this property exists for was never exercised"
        );
        assert!(
            !after.is_empty(),
            "{fate:?}: every landing in 0..={AMBIG_SPAN} ms fell before the struck pass's last \
             read-back — the span no longer covers the landings after the judgement"
        );
    }
}

// ---- property 17: a staged re-place races the session fence (X29, #814) ----
//
// Reconstruction rebuilds a multipart upload's committed-part chunk while the upload is `Open`
// (proposal 0016, `0016:825`): it pre-marks the destination position, writes the rebuilt fragment
// there under a deadline, and adopts it into the `part:` record in one commit pinned to the
// session's exact bytes. A Complete, an Abort or a reaper fences the session — a compare-and-swap
// on its `mpu:` record that moves it out of `Open@E` — and the fence may land at any point of the
// re-place: before the pre-mark, between the pre-mark and the write, between the write and the
// adoption, or after the adoption. X29 (`0016:888`): in every interleaving no fragment ends
// unreferenced and unevidenced, and the session never ends `Aborting` with a `part:` record naming
// a fragment the re-place did not write.
//
// The per-point legs in `crates/custodian/tests/staged_repair.rs` land the fence at a scripted
// instant. Here a genuinely concurrent task fences the session over the simulated-TiKV model at an
// instant the seed picks, while reconstruction passes run back to back and every D-server call
// spans a simulated hop. The D servers enforce the deadline each write carries (#638) on the
// simulated wall clock the reconstruction context reads — one clock. The coverage leg proves every
// one of the four landings is reached.

/// The upload whose committed part the re-place repoints: 32 lowercase-hex characters.
const REPLACE_UPLOAD: &str = "81481481481481481481481481481481";
/// The part's one RS(2,1) chunk: fragments 0 and 1 on servers 0 and 1, fragment 2 lost from
/// server 3. The free domain C (server 2) is where the re-place puts it.
const REPLACE_CHUNK: ChunkId = 0x8140;
const REPLACE_DATA: &[u8] = b"a staged chunk, re-placed while its upload is still Open";
const REPLACE_OBJECT: &str = "replace";
/// The session's epoch while `Open`; the fence moves it to `REPLACE_EPOCH + 1`.
const REPLACE_EPOCH: u64 = 1;
/// The part record's placement before any re-place.
const REPLACE_PLACEMENT: [DServerId; 3] = [0, 1, 3];
/// How far into the run the fence is drawn, in whole simulated milliseconds, each landing offset
/// by half a millisecond so it never ties with a pass's step. A first pass here takes about 18
/// ms: five reads (queue, session listing, owned range, part range, `inode:`), three fragment
/// reads, the vacated position's mark, the destination's drain key and its mark, the pre-mark
/// (two hops), the fragment write (three) and the adoption (two). So the span reaches from before
/// the pass reads the session to after the adoption, and the coverage leg proves the four
/// landings between.
const REPLACE_SPAN: u32 = 24;
/// The most passes one run makes before it gives up on the fence landing.
const REPLACE_MAX_PASSES: usize = 64;
/// A fragment write's round trip, in simulated milliseconds — longer than a metadata hop, so the
/// fence has room to land while the write is in flight.
const REPLACE_WRITE_MILLIS: u64 = 3;

/// One observation at the store seams, in the order the simulation produced them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplaceEvent {
    /// A reconstruction pass began.
    Pass,
    /// The re-place's pre-mark was answered.
    PreMark(CommitOutcome),
    /// The rebuilt fragment's write reached its D server...
    Arrived,
    /// ...and its bytes were published there.
    Stored,
    /// The re-place's adoption was answered.
    Adopt(CommitOutcome),
    /// The fence landed.
    Fenced,
}

type ReplaceLog = Arc<Mutex<Vec<ReplaceEvent>>>;

fn replace_fragment(index: u16) -> FragmentId {
    FragmentId {
        chunk: REPLACE_CHUNK,
        index,
    }
}

/// The destination's pre-mark key: fragment 2 on server 2.
fn replace_premark_key() -> Vec<u8> {
    metadata::orphan_key(2, replace_fragment(2))
}

/// The simulated wall clock — madsim virtualises it, so it stays seed-deterministic — read through
/// the production `Clock` seam's wall-clock arm, as the deployed loop reads it.
fn sim_now_millis() -> u64 {
    wyrd_testkit::Clock::now_millis(&wyrd_testkit::SystemClock)
}

/// A session record for [`REPLACE_OBJECT`] in `state` (its JSON) at `epoch`, as the base decoder
/// spells it and checked against it.
fn replace_session(state: &str, epoch: u64) -> Bytes {
    let bytes = format!(
        "{{\"parent\":{ROOT},\"object\":\"{REPLACE_OBJECT}\",\"created_at_millis\":100,\
         \"clock_source\":\"wall\",\"segment_nonce\":\"0123456789abcdef0123456789abcdef\",\
         \"epoch\":{epoch},\"attempts\":1,\"state\":{state}}}"
    )
    .into_bytes();
    decode_session_record(&bytes).expect("the seeded session record decodes");
    Bytes::from(bytes)
}

/// A recording tap over the simulated-TiKV store: every call is forwarded, network hops included,
/// and the re-place's two commits are logged as they are answered. Instance state only
/// (ADR-0035).
struct ReplaceMeta {
    inner: SimTikvMetadataStore,
    log: ReplaceLog,
    part_key: Vec<u8>,
}

#[async_trait]
impl MetadataStore for ReplaceMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let puts = |key: &[u8]| batch.puts.iter().any(|(k, _)| k.as_slice() == key);
        let adoption = puts(&self.part_key);
        let premark = puts(&replace_premark_key()) && !adoption;
        let outcome = self.inner.commit(batch).await?;
        if premark {
            self.log
                .lock()
                .unwrap()
                .push(ReplaceEvent::PreMark(outcome));
        }
        if adoption {
            self.log.lock().unwrap().push(ReplaceEvent::Adopt(outcome));
        }
        Ok(outcome)
    }
}

/// A D server that **enforces** the deadline a write carries, as the real one does since #638: it
/// judges the deadline on the simulated wall clock before it publishes
/// (`WriteDeadlineExpired::if_elapsed`, nothing stored), publishes, then reads the clock again and
/// refuses to acknowledge a publication it cannot certify landed in time
/// (`WriteDeadlineExpired::if_publication_unverified`). Every read spans a hop and every write
/// [`REPLACE_WRITE_MILLIS`], so a concurrent commit can land while one is in flight.
struct DeadlineDServer<'a> {
    inner: &'a MemDServer,
    log: ReplaceLog,
}

#[async_trait]
impl ChunkStore for DeadlineDServer<'_> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        let tracked = id.chunk == REPLACE_CHUNK;
        if tracked {
            self.log.lock().unwrap().push(ReplaceEvent::Arrived);
        }
        madsim::time::sleep(Duration::from_millis(REPLACE_WRITE_MILLIS)).await;
        if let Some(deadline) = deadline_millis {
            if let Some(refusal) =
                wyrd_traits::WriteDeadlineExpired::if_elapsed(id, deadline, sim_now_millis())
            {
                return Err(Box::new(refusal));
            }
        }
        self.inner.put_fragment(id, fragment, None).await?;
        if tracked {
            self.log.lock().unwrap().push(ReplaceEvent::Stored);
        }
        if let Some(deadline) = deadline_millis {
            if let Some(unverified) = wyrd_traits::WriteDeadlineExpired::if_publication_unverified(
                id,
                deadline,
                sim_now_millis(),
            ) {
                return Err(Box::new(unverified));
            }
        }
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        madsim::time::sleep(Duration::from_millis(1)).await;
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// Where one run's fence landed relative to the re-place, observed at the store seams.
struct ReplaceRun {
    /// The adoption committed.
    adopted: bool,
    /// The fence landed before the pre-mark, which lost to it.
    before_the_premark: bool,
    /// The fence landed after the pre-mark committed and before the write's bytes were published.
    between_premark_and_write: bool,
    /// The fence landed after the write's bytes were published and before the adoption, which
    /// lost to it.
    between_write_and_adoption: bool,
    /// The fence landed after the adoption committed.
    after_the_adoption: bool,
}

fn replace_run(events: &[ReplaceEvent]) -> ReplaceRun {
    let at = |wanted: ReplaceEvent| events.iter().position(|event| *event == wanted);
    let fenced = at(ReplaceEvent::Fenced);
    let premarked = at(ReplaceEvent::PreMark(CommitOutcome::Committed));
    let premark_lost = at(ReplaceEvent::PreMark(CommitOutcome::Conflict));
    let stored = at(ReplaceEvent::Stored);
    let adopted = at(ReplaceEvent::Adopt(CommitOutcome::Committed));
    let adoption_lost = at(ReplaceEvent::Adopt(CommitOutcome::Conflict));
    let ordered =
        |a: Option<usize>, b: Option<usize>| matches!((a, b), (Some(a), Some(b)) if a < b);
    ReplaceRun {
        adopted: adopted.is_some(),
        before_the_premark: ordered(fenced, premark_lost),
        between_premark_and_write: ordered(premarked, fenced) && ordered(fenced, stored),
        between_write_and_adoption: ordered(stored, fenced) && ordered(fenced, adoption_lost),
        after_the_adoption: ordered(adopted, fenced),
    }
}

/// X29's property over the store as it stands: every fragment of the chunk on every D server is
/// named by the part record or covered by an `orphan:` mark at its position, and every position
/// the part record names that the re-place moved holds the fragment the re-place wrote there.
async fn assert_replace_strands_nothing(
    meta: &ReplaceMeta,
    d: &[MemDServer; 4],
    when: &str,
    events: &ReplaceLog,
) {
    let part = meta
        .get(&meta.part_key)
        .await
        .unwrap()
        .expect("the part record is never deleted in this run");
    let record = decode_part_record(&part).expect("the part record decodes");
    let placement = record.chunks()[0].placement.clone();
    for (id, server) in d.iter().enumerate() {
        let id = id as DServerId;
        for fragment in server.list_fragments().await.unwrap() {
            let named = placement.get(usize::from(fragment.index)) == Some(&id);
            let marked = meta
                .get(&metadata::orphan_key(id, fragment))
                .await
                .unwrap()
                .is_some();
            assert!(
                named || marked,
                "{when}: fragment {} of the chunk on server {id} is named by no record and covered \
                 by no mark — stranded: {:?}",
                fragment.index,
                events.lock().unwrap()
            );
        }
    }
    for (index, (&now, &was)) in placement.iter().zip(&REPLACE_PLACEMENT).enumerate() {
        if now == was {
            continue;
        }
        let fragment = replace_fragment(index as u16);
        let bytes = d[now as usize].get_fragment(fragment).await.unwrap();
        assert!(
            bytes.is_some_and(|bytes| repair::fragment_intact(
                &bytes,
                fragment,
                EcScheme::ReedSolomon {
                    k: K as u8,
                    m: M as u8
                }
            )),
            "{when}: the part record names server {now} for fragment {index}, which the re-place \
             never wrote there: {:?}",
            events.lock().unwrap()
        );
    }
}

/// One run: reconstruction passes back to back while the fencer moves the session `Open@E` →
/// `Aborting@E+1` at `delay_micros` into the run. Asserts X29 after every pass and at the end,
/// and returns where the fence landed.
async fn replace_races_the_fence(delay_micros: u64) -> ReplaceRun {
    let d = servers();
    let log: ReplaceLog = Arc::new(Mutex::new(Vec::new()));
    let upload = UploadId::new(REPLACE_UPLOAD).expect("32 lowercase-hex characters");
    let part_key = part_key(&upload, PartNumber::new(1).expect("a part number in range"));
    let meta = Arc::new(ReplaceMeta {
        inner: SimTikvMetadataStore::new(),
        log: Arc::clone(&log),
        part_key: part_key.clone(),
    });

    // The chunk's surviving fragments on servers 0 and 1; fragment 2 is gone from server 3.
    let shards = wyrd_core::erasure::encode(K, M, REPLACE_DATA).expect("RS(2,1) encodes");
    for index in [0_u16, 1] {
        let bytes = write::encode_ec_fragment(
            REPLACE_CHUNK,
            index,
            K as u8,
            M as u8,
            &shards[usize::from(index)],
        );
        d[usize::from(index)]
            .put_fragment(replace_fragment(index), bytes, None)
            .await
            .unwrap();
    }
    let open = replace_session("{\"kind\":\"Open\"}", REPLACE_EPOCH);
    let aborting = replace_session("{\"kind\":\"Aborting\"}", REPLACE_EPOCH + 1);
    let chunk_ref = ChunkRef {
        id: REPLACE_CHUNK,
        scheme: EcScheme::ReedSolomon {
            k: K as u8,
            m: M as u8,
        },
        len: REPLACE_DATA.len() as u64,
        placement: REPLACE_PLACEMENT.to_vec(),
    };
    let chunk = String::from_utf8(metadata::encode(&chunk_ref).to_vec()).unwrap();
    let part = Bytes::from(
        format!(
            "{{\"chunks\":[{chunk}],\"len\":{},\"digest\":\"{}\",\"committed_at_millis\":1,\
             \"session_epoch\":{REPLACE_EPOCH}}}",
            REPLACE_DATA.len(),
            "ef".repeat(32)
        )
        .into_bytes(),
    );
    decode_part_record(&part).expect("the part record decodes");
    let seeded = meta
        .commit(
            WriteBatch::new()
                .put(mpu_key(&upload), open.clone())
                .put(part_key.clone(), part.clone()),
        )
        .await
        .unwrap();
    assert_eq!(seeded, CommitOutcome::Committed);
    repair::enqueue_repair(&*meta, REPLACE_CHUNK, "scrub")
        .await
        .unwrap();

    // The run starts here: what the fixture wrote above is not the race.
    log.lock().unwrap().clear();

    let done = Arc::new(AtomicBool::new(false));
    let fencer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let log = Arc::clone(&log);
        let done = Arc::clone(&done);
        let session_key = mpu_key(&upload);
        let aborting = aborting.clone();
        async move {
            madsim::time::sleep(Duration::from_micros(delay_micros)).await;
            // The only writer of the session is this task, so a lost commit lost a lock race to an
            // in-flight re-place commit that pins the same key: retry after a hop, as a fencer that
            // re-reads would. Bounded, so a fence that could never land fails the run.
            for _ in 0..REPLACE_MAX_PASSES {
                let fence = WriteBatch::new()
                    .require(session_key.clone(), open.clone())
                    .put(session_key.clone(), aborting.clone());
                if meta.commit(fence).await.unwrap() == CommitOutcome::Committed {
                    log.lock().unwrap().push(ReplaceEvent::Fenced);
                    done.store(true, Ordering::Relaxed);
                    return;
                }
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("the fence never landed ({delay_micros} µs)");
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-staged-replace").await;
    let hops: Vec<DeadlineDServer<'_>> = d
        .iter()
        .map(|inner| DeadlineDServer {
            inner,
            log: Arc::clone(&log),
        })
        .collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = hops
        .iter()
        .enumerate()
        .map(|(id, hop)| (id as DServerId, hop as &dyn ChunkStore))
        .collect();
    let topo = four_domains();
    let mut passes = 0;
    loop {
        // One more pass once the fence has landed, so a pass reads the store it left.
        let finished = done.load(Ordering::Relaxed);
        log.lock().unwrap().push(ReplaceEvent::Pass);
        let ctx = ReconstructionContext {
            meta: &*meta,
            fleet: &fleet,
            topology: &topo,
            unreachable: &[],
            clock: &wyrd_testkit::SystemClock,
            staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: wyrd_custodian::Tombstone::Retain,
        };
        let outcome = reconcile_step(
            &zone,
            &custodian,
            None,
            None,
            Some(&ctx),
            None,
            None,
            sim_now_millis(),
        )
        .await;
        passes += 1;
        assert!(
            outcome.is_ok(),
            "reconstruction pass {passes} failed (fence at {delay_micros} µs): {:?}",
            outcome.err()
        );
        let when = format!("pass {passes}, fence at {delay_micros} µs");
        assert_replace_strands_nothing(&meta, &d, &when, &log).await;
        if finished {
            break;
        }
        assert!(
            passes < REPLACE_MAX_PASSES,
            "the fence never landed ({delay_micros} µs)"
        );
    }
    fencer.await.expect("the fencer ran to completion");
    let events = log.lock().unwrap().clone();
    let run = replace_run(&events);

    // The session ends fenced, and the part record either still names what it named or names the
    // fragment the re-place wrote — never anything in between.
    assert_eq!(
        meta.get(&mpu_key(&upload)).await.unwrap(),
        Some(aborting),
        "the fence must have landed: {events:?}"
    );
    let now = meta.get(&part_key).await.unwrap().expect("the part record");
    let placement = decode_part_record(&now).unwrap().chunks()[0]
        .placement
        .clone();
    let queued = repair::queued_repairs(&*meta)
        .await
        .unwrap()
        .contains(&REPLACE_CHUNK);
    let premark = meta.get(&replace_premark_key()).await.unwrap();
    if run.adopted {
        assert_eq!(placement, vec![0, 1, 2], "{events:?}");
        assert!(
            !queued,
            "the adoption drains the obligation in its own commit: {events:?}"
        );
        assert!(
            premark.is_none(),
            "the adoption consumes its pre-mark: {events:?}"
        );
        assert!(
            meta.get(&metadata::orphan_key(3, replace_fragment(2)))
                .await
                .unwrap()
                .is_some(),
            "the adoption marks the position it vacates: {events:?}"
        );
    } else {
        assert_eq!(
            now, part,
            "an adoption that did not commit leaves the part record byte-identical: {events:?}"
        );
        assert!(
            queued,
            "an obligation is removed only by the commit that makes the repair durable: \
             {events:?}"
        );
        if events.contains(&ReplaceEvent::PreMark(CommitOutcome::Committed)) {
            assert!(
                premark.is_some(),
                "a lost re-place leaves its pre-mark standing: {events:?}"
            );
        }
    }
    run
}

/// The campaign leg: the seed picks where the fence lands, so 50 seeds sweep the schedule space
/// around the re-place.
async fn prop_staged_replace_under_the_fence_strands_nothing(rng: &mut ChaCha8Rng) {
    let delay = u64::from(rng.next_u32() % (REPLACE_SPAN + 1));
    replace_races_the_fence(delay * 1_000 + 500).await;
}

/// **Every landing is genuinely REACHED.** Walks the fence across the whole span, asserting X29 at
/// every point, then asserts that the fence landed before the pre-mark in some run, between the
/// pre-mark and the write in another, between the write and the adoption in another, and after
/// the adoption in another — and that some run adopted and some did not. Without it, a span that
/// drifted away from the re-place (or a pass that never re-placed at all) would leave the campaign
/// green with nothing behind it.
async fn prop_staged_replace_reaches_every_point_of_the_fence() {
    let (mut before, mut premark_to_write, mut write_to_adoption, mut after) =
        (false, false, false, false);
    let (mut adopted, mut not_adopted) = (false, false);
    for delay in 0..=u64::from(REPLACE_SPAN) {
        let run = replace_races_the_fence(delay * 1_000 + 500).await;
        before |= run.before_the_premark;
        premark_to_write |= run.between_premark_and_write;
        write_to_adoption |= run.between_write_and_adoption;
        after |= run.after_the_adoption;
        adopted |= run.adopted;
        not_adopted |= !run.adopted;
    }
    assert!(
        before,
        "no landing in the span fenced the session before the re-place's pre-mark"
    );
    assert!(
        premark_to_write,
        "no landing in the span fenced the session between the pre-mark and the write"
    );
    assert!(
        write_to_adoption,
        "no landing in the span fenced the session between the write and the adoption — the X29 \
         interleaving this property exists for was never exercised"
    );
    assert!(
        after,
        "no landing in the span fenced the session after the adoption"
    );
    assert!(adopted && not_adopted, "the sweep is stuck in one outcome");
}

// ---- property 17b: an in-place staged re-place leaves no mark on a named position (#1175) ----
//
// Property 17 re-places fragment 2 on a server the part record does not name. When the server the
// part record names for a lost fragment is still up and still the selector's pick, the staged
// re-place rebuilds it IN PLACE, and the movers' rule applies (`crates/custodian/src/premark.rs`,
// the staged re-place's module doc): a position the part record already names is never marked.
// The move's batch deletes whatever mark the position held — under its exact bytes and the
// batch's pins — writes none, and is committed before any write all the same. A pre-mark there
// would outlive a move that ends without adopting, and once the part is published and a later
// Complete supersedes the object (writing no mark of its own), GC would judge the fragment by
// that old stamp and reclaim it inside the superseded generation's reader grace (C-1,
// `docs/principles.md` §5).
//
// The per-case legs in `crates/custodian/tests/staged_in_place_marks.rs` stop the move at
// scripted instants. Here the part's chunk loses fragment 2 from server 2, which stays up, so
// every re-place of it is in place; the seed picks a stale mark planted on that position first
// (none, a legacy one, another move's structured one) and how the move ends — a production
// Complete, run by a genuinely concurrent task, publishing the part at an instant the seed picks
// while reconstruction passes run back to back over the simulated-TiKV model, or a store fault
// on the adoption commit followed by a production Complete. After every pass, and at the instant
// each in-place write is stored, no position the placement names holds any mark — but the
// planted one, while no in-place batch has cleared it. Then the run goes on to the end of the
// gap: the records drain retires the part's records, the clock moves past twice the grace, a
// second production Complete supersedes the object, GC inside the supersede's grace reclaims no
// fragment of the superseded generation, and once reconstruction's drain has marked it, GC
// reclaims each fragment only past its drain mark's grace. The coverage leg proves the fence
// lands before the batch, between the batch and the write, between the write and the adoption,
// and after the adoption, over every kind of stale mark.
mod in_place_rows {
    use super::reaper_rows::{OneIdentity, BUCKET, COMPLETE_PARENT, MARKER};
    use super::*;
    use wyrd_core::metadata::{
        decode_orphan_mark, encode_orphan_mark, orphan_key, OrphanMark, SegmentNonce,
    };
    use wyrd_core::multipart::complete::{
        complete_upload, CompleteRequest, NamedParts, PublishRequest,
    };
    use wyrd_core::multipart::create::{create_session, CreateRequest};
    use wyrd_core::multipart::{
        psum_key, psum_range, Budget, CompleteOutcome, CreateOutcome, Digest, PartRecord,
        PartSummary, WALL_CLOCK_SOURCE,
    };

    /// Decode `json` as the record type and re-encode it: the canonical bytes the decoders need.
    macro_rules! canonical {
        ($record:ty, $json:expr) => {{
            let value: $record = metadata::decode($json.as_bytes()).expect("a legal record");
            metadata::encode(&value)
        }};
    }

    /// The upload whose committed part is rebuilt in place, and the one that supersedes it.
    const UPLOAD: &str = "11751175117511751175117511751175";
    const SUPERSEDER: &str = "11752175117521751175217511752175";
    /// The object both uploads publish: the second Complete supersedes the first.
    const OBJECT: &str = "bucket/in-place";
    /// The part's one RS(2,1) chunk, on servers 0, 1 and 2 (domains A, B and C). Fragment 2 is
    /// lost from server 2, which stays up: of the free domains C and D, C sorts first, so the
    /// fragment is rebuilt on the server the part record already names for it.
    const PLACEMENT: [DServerId; 3] = [0, 1, 2];
    /// The fragment rebuilt in place.
    const IN_PLACE: u16 = 2;
    /// The superseding upload's chunk. No fragment of it is ever written: the run only needs its
    /// Complete to supersede the object.
    const SUPERSEDING_CHUNK: ChunkId = 0x8142;
    /// The inodes the two Completes publish.
    const PUBLISHED: InodeId = 0x0011_7501;
    const SUPERSEDING: InodeId = 0x0011_7502;
    /// The orphan grace every GC step here honours: wider than the write window, so a clock moved
    /// past it is past every write's deadline too.
    const GRACE: u64 = 60_000;
    const _: () = assert!(GRACE > wyrd_custodian::gc::W_WRITE_MILLIS);
    /// How far into the run the Complete is drawn, in whole simulated milliseconds, each landing
    /// offset by half a millisecond so it never ties with a pass's step. The Complete reads the
    /// session and its parts before its fence commit, and an in-place pass reads the vacated
    /// position's mark, the destination's drain key and its mark, batches, writes and adopts, so
    /// the span reaches from a fence before the pass's batch to one after its adoption; the
    /// coverage leg proves the four landings between.
    const SPAN: u32 = 32;
    /// The most passes one phase of a run makes before it gives up.
    const MAX_PASSES: usize = 64;

    /// A mark left on the in-place position before the run.
    #[derive(Clone, Copy, Debug)]
    pub(super) enum Stale {
        /// No mark.
        Clean,
        /// The legacy shape: a bare stamp.
        Legacy,
        /// Another move's structured pre-mark of the chunk, under its own event.
        AnotherMove,
    }

    /// How the in-place move ends.
    #[derive(Clone, Copy, Debug)]
    pub(super) enum End {
        /// A production Complete publishing the part lands this far into the run, racing the
        /// passes.
        Complete { delay_micros: u64 },
        /// The first adoption commit fails with a store fault, applying nothing; a production
        /// Complete then publishes the part.
        Fault,
    }

    fn upload(id: &str) -> UploadId {
        UploadId::new(id).expect("32 lowercase-hex characters")
    }

    fn part_one() -> PartNumber {
        PartNumber::new(1).expect("a part number in range")
    }

    /// Every position the chunk's placement names.
    fn named() -> impl Iterator<Item = (DServerId, FragmentId)> {
        PLACEMENT
            .iter()
            .enumerate()
            .map(|(index, &dserver)| (dserver, replace_fragment(index as u16)))
    }

    fn in_place_key() -> Vec<u8> {
        orphan_key(PLACEMENT[usize::from(IN_PLACE)], replace_fragment(IN_PLACE))
    }

    /// The stale mark `stale` plants, if any, stamped well before the run.
    fn planted(stale: Stale, now: u64) -> Option<Bytes> {
        match stale {
            Stale::Clean => None,
            Stale::Legacy => Some(encode_orphan_mark(&OrphanMark::legacy(1_000))),
            Stale::AnotherMove => {
                let at = now.saturating_sub(5_000);
                let event = format!("replace:{}:{at}", chunk_hex(REPLACE_CHUNK));
                Some(encode_orphan_mark(
                    &OrphanMark::structured(at, event).expect("a legal event"),
                ))
            }
        }
    }

    /// The digest both part records carry, as the Complete names it.
    fn digest() -> Digest {
        let mut digest = [0u8; 32];
        digest[31] = 1;
        Digest::from_bytes(digest)
    }

    /// A recording tap over the simulated-TiKV store, as property 17's: every call is forwarded,
    /// network hops included, and the staged re-place's two batches and the Complete's fence are
    /// logged as they are answered. The re-place's batches are told apart by their shape — both
    /// pin the session and the part record and write neither the session nor (but the adoption)
    /// the part record — since an in-place batch writes no pre-mark to be recognised by. Instance
    /// state only (ADR-0035).
    struct Tap {
        inner: SimTikvMetadataStore,
        log: ReplaceLog,
        session_key: Vec<u8>,
        part_key: Vec<u8>,
        /// Answer the first adoption with a store fault, applying nothing.
        fault_adoption: AtomicBool,
    }

    #[async_trait]
    impl MetadataStore for Tap {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let pins = |key: &[u8]| batch.preconditions.iter().any(|pin| pin.key == key);
            let puts = |key: &[u8]| batch.puts.iter().any(|(k, _)| k.as_slice() == key);
            let fence = puts(&self.session_key);
            let staged = pins(&self.session_key) && pins(&self.part_key) && !fence;
            let adoption = staged && puts(&self.part_key);
            let premark = staged && !adoption && pins(&in_place_key());
            if adoption && self.fault_adoption.swap(false, Ordering::Relaxed) {
                return Err("injected store fault on the in-place adoption's commit".into());
            }
            let outcome = self.inner.commit(batch).await?;
            let mut log = self.log.lock().unwrap();
            if premark {
                log.push(ReplaceEvent::PreMark(outcome));
            }
            if adoption {
                log.push(ReplaceEvent::Adopt(outcome));
            }
            if fence && outcome == CommitOutcome::Committed {
                log.push(ReplaceEvent::Fenced);
            }
            Ok(outcome)
        }
    }

    /// One D server as a pass's fleet reaches it: property 17's deadline-enforcing hop, which
    /// also reads the in-place position's mark once a write of the in-place fragment is stored
    /// on the server the placement names for it, before the write is answered — so before the
    /// move's adoption, and before any drain of the pass runs.
    struct Observed<'a> {
        id: DServerId,
        hop: DeadlineDServer<'a>,
        meta: &'a Tap,
        at_write: &'a Mutex<Vec<Option<Bytes>>>,
    }

    #[async_trait]
    impl ChunkStore for Observed<'_> {
        async fn put_fragment(
            &self,
            id: FragmentId,
            fragment: Bytes,
            deadline_millis: Option<u64>,
        ) -> Result<()> {
            let answered = self.hop.put_fragment(id, fragment, deadline_millis).await;
            let in_place = id == replace_fragment(IN_PLACE)
                && self.id == PLACEMENT[usize::from(IN_PLACE)]
                && self.hop.inner.get_fragment(id).await?.is_some();
            if in_place {
                let mark = self.meta.inner.get(&in_place_key()).await?;
                self.at_write.lock().unwrap().push(mark);
            }
            answered
        }

        async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
            self.hop.get_fragment(id).await
        }

        async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
            self.hop.list_fragments().await
        }

        async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
            self.hop.delete_fragment(id).await
        }

        async fn health(&self) -> Result<Health> {
            Ok(Health::Healthy)
        }
    }

    /// A session of [`OBJECT`] made by the production Create.
    async fn create(meta: &Tap, id: &UploadId, nonce: &str) {
        let request = CreateRequest {
            bucket: BUCKET,
            parent: COMPLETE_PARENT,
            object: OBJECT,
            content_type: None,
            created_at_millis: sim_now_millis(),
            clock_source: WALL_CLOCK_SOURCE,
        };
        let nonce = SegmentNonce::new(nonce).expect("32 lowercase-hex characters");
        let outcome = create_session(
            meta,
            &Budget::shipped(),
            &request,
            &mut OneIdentity(Some((id.clone(), nonce))),
        )
        .await
        .unwrap();
        assert!(
            matches!(outcome, CreateOutcome::Created { .. }),
            "{outcome:?}"
        );
    }

    /// Part 1 of `id`, committed over `chunk`: its `part:` and `psum:` records, planted as the
    /// part commit writes them.
    async fn commit_part(meta: &Tap, id: &UploadId, chunk: &ChunkRef) {
        let chunks = String::from_utf8(metadata::encode(&vec![chunk.clone()]).to_vec()).unwrap();
        let (len, at, digest) = (chunk.len, sim_now_millis(), "0".repeat(63) + "1");
        let part = format!(
            "{{\"chunks\":{chunks},\"len\":{len},\"digest\":\"{digest}\",\
             \"committed_at_millis\":{at},\"session_epoch\":0}}"
        );
        let summary = format!(
            "{{\"chunks\":1,\"len\":{len},\"digest\":\"{digest}\",\"committed_at_millis\":{at}}}"
        );
        let planted = WriteBatch::new()
            .put(part_key(id, part_one()), canonical!(PartRecord, part))
            .put(psum_key(id, part_one()), canonical!(PartSummary, summary));
        assert_eq!(
            meta.inner.commit(planted).await.unwrap(),
            CommitOutcome::Committed
        );
    }

    /// The production `CompleteMultipartUpload` of `id`'s part 1, publishing [`OBJECT`] under
    /// `inode`, on the simulated wall clock. A lost lock race against an in-flight re-place batch
    /// pinning the session is retried after a hop, as a client would; bounded, so a Complete
    /// that could never publish fails the run.
    async fn complete(meta: &Tap, id: &UploadId, inode: InodeId) {
        let parts = NamedParts::new(vec![(part_one(), digest())]).unwrap();
        let mut last = None;
        for _ in 0..MAX_PASSES {
            let request = CompleteRequest {
                bucket: BUCKET,
                parent: COMPLETE_PARENT,
                object: OBJECT,
                parts: &parts,
                fenced_at_millis: sim_now_millis(),
                clock_source: WALL_CLOCK_SOURCE,
            };
            let publish = PublishRequest { fresh_inode: inode };
            let outcome = complete_upload(meta, id, &request, &publish, sim_now_millis).await;
            if matches!(outcome, Ok(CompleteOutcome::Published(_))) {
                return;
            }
            last = Some(format!("{outcome:?}"));
            madsim::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("the Complete never published: {last:?}");
    }

    /// The servers and the fenced zone every step of a run goes through.
    struct Steps<'a> {
        meta: &'a Tap,
        /// The fleet a reconstruction pass reaches, through [`Observed`].
        fleet: &'a [(DServerId, &'a dyn ChunkStore)],
        /// The same D servers as GC reaches them.
        gc_fleet: &'a [(DServerId, &'a dyn ChunkStore)],
        topology: &'a Topology,
        zone: &'a FencedZone,
        custodian: &'a Custodian,
    }

    impl Steps<'_> {
        /// One fenced reconstruction step — its retirement leg after reconstruction, as the
        /// deployed loop runs it with no reaper — on the simulated wall clock, the one source its
        /// context's clock and its `now_millis` share (ADR-0009).
        async fn repair(&self) -> std::result::Result<Reconciled, wyrd_custodian::ReconcileError> {
            self.meta.log.lock().unwrap().push(ReplaceEvent::Pass);
            let ctx = ReconstructionContext {
                meta: self.meta,
                fleet: self.fleet,
                topology: self.topology,
                unreachable: &[],
                clock: &wyrd_testkit::SystemClock,
                staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
                operator_fleet_size: self.fleet.len(),
                tombstone: wyrd_custodian::Tombstone::Retain,
            };
            reconcile_step(
                self.zone,
                self.custodian,
                None,
                None,
                Some(&ctx),
                None,
                None,
                sim_now_millis(),
            )
            .await
        }

        /// One fenced GC-only step, as the deployed loop builds it: no drain runs.
        async fn gc(&self) -> Reconciled {
            let ctx = GcContext {
                meta: self.meta,
                fleet: self.gc_fleet,
                grace_window_millis: GRACE,
                expired_pending: ExpiredPendingPolicy::Defer,
                observation_clock: None,
                profile: wyrd_core::multipart::Budget::shipped(),
            };
            reconcile_step(
                self.zone,
                self.custodian,
                Some(&ctx),
                None,
                None,
                None,
                None,
                sim_now_millis(),
            )
            .await
            .expect("a GC step never fails")
        }
    }

    /// Sleep until the simulated wall clock reads `at`, if it does not yet.
    async fn sleep_until(at: u64) {
        let now = sim_now_millis();
        if now < at {
            madsim::time::sleep(Duration::from_millis(at - now)).await;
        }
    }

    /// Whether the D server the placement names for `fragment` still holds it.
    async fn held(d: &[MemDServer; 4], (dserver, fragment): (DServerId, FragmentId)) -> bool {
        d[dserver as usize]
            .get_fragment(fragment)
            .await
            .unwrap()
            .is_some()
    }

    /// Where one run's fence landed, and what the in-place writes saw.
    pub(super) struct InPlaceRun {
        race: ReplaceRun,
        /// The in-place position's mark at each in-place write, read once its bytes were stored.
        at_write: Vec<Option<Bytes>>,
    }

    /// The movers' rule over the store as it stands: no position the placement names holds a
    /// mark, but the `planted` one on the in-place position while no in-place batch has cleared
    /// it — and every fragment of the chunk on a D server sits where the placement names it, so
    /// the run's re-places were all in place.
    async fn assert_named_positions_unmarked(
        meta: &Tap,
        d: &[MemDServer; 4],
        planted: Option<&Bytes>,
        at_write: &Mutex<Vec<Option<Bytes>>>,
        when: &str,
    ) {
        let events = meta.log.lock().unwrap().clone();
        let cleared = events.contains(&ReplaceEvent::PreMark(CommitOutcome::Committed));
        for (dserver, fragment) in named() {
            let Some(mark) = meta
                .inner
                .get(&orphan_key(dserver, fragment))
                .await
                .unwrap()
            else {
                continue;
            };
            let stale = fragment.index == IN_PLACE && !cleared && Some(&mark) == planted;
            assert!(
                stale,
                "{when}: fragment {} on server {dserver}, a position the placement names, is \
                 marked {:?}: {events:?}",
                fragment.index,
                decode_orphan_mark(&mark)
            );
        }
        let seen = at_write.lock().unwrap().clone();
        assert!(
            seen.iter().all(Option::is_none),
            "{when}: an in-place write landed under a mark on its own position {seen:?}: \
             {events:?}"
        );
        for (id, server) in d.iter().enumerate() {
            for fragment in server.list_fragments().await.unwrap() {
                if fragment.chunk != REPLACE_CHUNK {
                    continue;
                }
                assert_eq!(
                    PLACEMENT.get(usize::from(fragment.index)),
                    Some(&(id as DServerId)),
                    "{when}: fragment {} was written to server {id}, not in place: {events:?}",
                    fragment.index
                );
            }
        }
    }

    /// One run: the part's chunk on [`PLACEMENT`] loses its in-place fragment, `stale` planted on
    /// that position, and reconstruction passes run back to back until the move ends as `end`
    /// says and the store has settled; then the superseded-generation gap, end to end. Asserts
    /// the movers' rule after every pass and at every in-place write, and that no fragment of the
    /// superseded generation goes inside a reader's grace.
    pub(super) async fn in_place_replace(stale: Stale, end: End) -> InPlaceRun {
        let d = servers();
        let log: ReplaceLog = Arc::new(Mutex::new(Vec::new()));
        let id = upload(UPLOAD);
        let meta = Arc::new(Tap {
            inner: SimTikvMetadataStore::new(),
            log: Arc::clone(&log),
            session_key: mpu_key(&id),
            part_key: part_key(&id, part_one()),
            fault_adoption: AtomicBool::new(matches!(end, End::Fault)),
        });
        let bucket = WriteBatch::new().put(metadata::bucket_key(BUCKET), MARKER);
        assert_eq!(
            meta.inner.commit(bucket).await.unwrap(),
            CommitOutcome::Committed
        );
        create(&meta, &id, "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a").await;
        let scheme = EcScheme::ReedSolomon {
            k: K as u8,
            m: M as u8,
        };
        let chunk = ChunkRef {
            id: REPLACE_CHUNK,
            scheme,
            len: REPLACE_DATA.len() as u64,
            placement: PLACEMENT.to_vec(),
        };
        commit_part(&meta, &id, &chunk).await;
        // Fragments 0 and 1 on their servers; fragment 2 is gone from server 2, which stays up.
        let shards = wyrd_core::erasure::encode(K, M, REPLACE_DATA).expect("RS(2,1) encodes");
        for index in [0_u16, 1] {
            let bytes = write::encode_ec_fragment(
                REPLACE_CHUNK,
                index,
                K as u8,
                M as u8,
                &shards[usize::from(index)],
            );
            d[PLACEMENT[usize::from(index)] as usize]
                .put_fragment(replace_fragment(index), bytes, None)
                .await
                .unwrap();
        }
        let started = sim_now_millis();
        let planted = planted(stale, started);
        if let Some(planted) = &planted {
            let plant = WriteBatch::new().put(in_place_key(), planted.clone());
            assert_eq!(
                meta.inner.commit(plant).await.unwrap(),
                CommitOutcome::Committed
            );
        }
        repair::enqueue_repair(&*meta, REPLACE_CHUNK, "scrub")
            .await
            .unwrap();

        // The run starts here: what the fixture wrote above is not the race.
        log.lock().unwrap().clear();

        let done = Arc::new(AtomicBool::new(false));
        let completer = match end {
            End::Complete { delay_micros } => Some(madsim::task::spawn({
                let (meta, done, id) = (Arc::clone(&meta), Arc::clone(&done), id.clone());
                async move {
                    madsim::time::sleep(Duration::from_micros(delay_micros)).await;
                    complete(&meta, &id, PUBLISHED).await;
                    done.store(true, Ordering::Relaxed);
                }
            })),
            End::Fault => None,
        };

        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-staged-in-place").await;
        let at_write: Mutex<Vec<Option<Bytes>>> = Mutex::default();
        let observed: Vec<Observed<'_>> = d
            .iter()
            .enumerate()
            .map(|(id, inner)| Observed {
                id: id as DServerId,
                hop: DeadlineDServer {
                    inner,
                    log: Arc::clone(&log),
                },
                meta: &meta,
                at_write: &at_write,
            })
            .collect();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = observed
            .iter()
            .map(|server| (server.id, server as &dyn ChunkStore))
            .collect();
        let gc_fleet: Vec<(DServerId, &dyn ChunkStore)> = d
            .iter()
            .enumerate()
            .map(|(id, server)| (id as DServerId, server as &dyn ChunkStore))
            .collect();
        let topology = four_domains();
        let steps = Steps {
            meta: &meta,
            fleet: &fleet,
            gc_fleet: &gc_fleet,
            topology: &topology,
            zone: &zone,
            custodian: &custodian,
        };
        let what = format!("{stale:?}, {end:?}");

        // THE RACE: passes back to back until the part is published, and one more after it, so a
        // pass reads the store the move and the Complete left.
        let mut passes = 0;
        loop {
            let finished = done.load(Ordering::Relaxed);
            let outcome = steps.repair().await;
            passes += 1;
            let faulted = matches!(end, End::Fault)
                && !meta.fault_adoption.load(Ordering::Relaxed)
                && !finished;
            if faulted {
                assert!(
                    outcome.is_err(),
                    "{what}: a store fault on the adoption must fail the pass: {outcome:?}"
                );
                complete(&meta, &id, PUBLISHED).await;
                done.store(true, Ordering::Relaxed);
            } else {
                assert!(
                    outcome.is_ok(),
                    "{what}: reconstruction pass {passes} failed: {:?}",
                    outcome.err()
                );
            }
            let when = format!("{what}, pass {passes}");
            assert_named_positions_unmarked(&meta, &d, planted.as_ref(), &at_write, &when).await;
            if finished {
                break;
            }
            assert!(passes < MAX_PASSES, "{what}: the move never ended");
        }
        if let Some(completer) = completer {
            completer.await.expect("the Complete ran to completion");
        }
        let race = replace_run(&log.lock().unwrap());

        // SETTLE: passes until the published chunk is whole, its obligation drained, and the
        // records drain has retired the part's `part:`/`psum:` records.
        let owed = || async {
            repair::queued_repairs(&*meta)
                .await
                .unwrap()
                .contains(&REPLACE_CHUNK)
        };
        let retired = || async {
            meta.inner.scan(&part_range(&id)).await.unwrap().is_empty()
                && meta.inner.scan(&psum_range(&id)).await.unwrap().is_empty()
        };
        for _ in 0..MAX_PASSES {
            if !owed().await && retired().await {
                break;
            }
            let outcome = steps.repair().await;
            passes += 1;
            assert!(outcome.is_ok(), "{what}: settling pass failed: {outcome:?}");
            let when = format!("{what}, settling pass {passes}");
            assert_named_positions_unmarked(&meta, &d, planted.as_ref(), &at_write, &when).await;
        }
        assert!(!owed().await, "{what}: the obligation never drained");
        assert!(
            retired().await,
            "{what}: the part's records were never retired"
        );
        for (dserver, fragment) in named() {
            let bytes = d[dserver as usize].get_fragment(fragment).await.unwrap();
            assert!(
                bytes.is_some_and(|bytes| repair::fragment_intact(&bytes, fragment, scheme)),
                "{what}: the published chunk is not whole on server {dserver}"
            );
            assert_eq!(
                meta.inner
                    .get(&orphan_key(dserver, fragment))
                    .await
                    .unwrap(),
                None,
                "{what}: fragment {} on server {dserver}, which the published object names, is \
                 marked",
                fragment.index
            );
        }

        // SUPERSEDE, past twice the grace: a production Complete of a second upload republishes
        // the object, writing no mark and installing the superseded generation's obligation.
        sleep_until(started + 2 * GRACE + 1).await;
        let superseder = upload(SUPERSEDER);
        create(&meta, &superseder, "5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b").await;
        let next = ChunkRef {
            id: SUPERSEDING_CHUNK,
            ..chunk.clone()
        };
        commit_part(&meta, &superseder, &next).await;
        complete(&meta, &superseder, SUPERSEDING).await;
        let generations = meta.inner.scan(b"retire:bytes:g:").await.unwrap();
        assert_eq!(
            generations.len(),
            1,
            "{what}: the superseded generation's obligation"
        );
        let (obligation, value) = generations.into_iter().next().unwrap();
        let (_, token, _) = decode_retire_obligation(&obligation, &value).unwrap();
        let event = token.to_string();

        // GC inside the supersede's grace, before any drain has marked the superseded
        // generation, reclaims none of it.
        for _ in 0..2 {
            steps.gc().await;
        }
        for position in named() {
            assert!(
                held(&d, position).await,
                "{what}: GC reclaimed {position:?} inside the supersede's grace, before the drain \
                 marked it"
            );
        }

        // The drain marks the superseded generation; GC reclaims each fragment only past its
        // drain mark's grace.
        for _ in 0..MAX_PASSES {
            if meta.inner.get(&obligation).await.unwrap().is_none() {
                break;
            }
            let outcome = steps.repair().await;
            assert!(outcome.is_ok(), "{what}: draining pass failed: {outcome:?}");
        }
        assert_eq!(
            meta.inner.get(&obligation).await.unwrap(),
            None,
            "{what}: the superseded generation's obligation never drained"
        );
        let mut stamps = Vec::new();
        for (dserver, fragment) in named() {
            let stored = meta
                .inner
                .get(&orphan_key(dserver, fragment))
                .await
                .unwrap();
            let stored = stored.unwrap_or_else(|| {
                panic!("{what}: server {dserver}'s position is unmarked after the drain")
            });
            let mark = decode_orphan_mark(&stored).unwrap();
            assert_eq!(mark.event(), Some(event.as_str()), "{what}: {dserver}");
            stamps.push(mark.orphaned_at_millis());
        }
        let earliest = *stamps.iter().min().unwrap();
        let latest = *stamps.iter().max().unwrap();
        // Well inside the earliest drain mark's grace: GC's own steps take simulated time too.
        sleep_until(earliest + GRACE - 1_000).await;
        for _ in 0..2 {
            steps.gc().await;
        }
        for position in named() {
            assert!(
                held(&d, position).await,
                "{what}: GC reclaimed {position:?} inside its drain mark's grace"
            );
        }
        sleep_until(latest + GRACE + 1).await;
        for _ in 0..6 {
            if steps.gc().await != Reconciled::Changed {
                break;
            }
        }
        for position in named() {
            assert!(
                !held(&d, position).await,
                "{what}: {position:?} survived its drain mark's grace"
            );
        }

        let at_write = at_write.into_inner().unwrap();
        InPlaceRun { race, at_write }
    }

    /// The campaign leg: the seed picks the stale mark, how the move ends and, for a racing
    /// Complete, where it lands — so 50 seeds sweep the schedule space around the in-place move.
    pub(super) async fn prop_in_place_replace_leaves_no_mark(rng: &mut ChaCha8Rng) {
        let stale = [Stale::Clean, Stale::Legacy, Stale::AnotherMove][rng.next_u32() as usize % 3];
        let end = match rng.next_u32() % 4 {
            0 => End::Fault,
            _ => End::Complete {
                delay_micros: u64::from(rng.next_u32() % (SPAN + 1)) * 1_000 + 500,
            },
        };
        in_place_replace(stale, end).await;
    }

    /// **Every landing is genuinely REACHED, over every stale mark.** Walks the Complete across
    /// the whole span for each kind of stale mark, and runs the store fault for each, asserting
    /// the movers' rule and the reader grace in every run; then asserts that the fence landed
    /// before the in-place batch in some run, between the batch and the write in another, between
    /// the write and the adoption in another and after the adoption in another, for each kind —
    /// that some run adopted and some did not, and that the in-place write was observed in runs
    /// whose adoption was lost. Without it, a span that drifted away from the move (or a fixture
    /// that stopped re-placing in place) would leave the campaign green with nothing behind it.
    pub(super) async fn prop_in_place_replace_reaches_every_point() {
        for stale in [Stale::Clean, Stale::Legacy, Stale::AnotherMove] {
            let (mut before, mut batch_to_write, mut write_to_adoption, mut after) =
                (false, false, false, false);
            let (mut adopted, mut not_adopted) = (false, false);
            for delay in 0..=u64::from(SPAN) {
                let delay_micros = delay * 1_000 + 500;
                let run = in_place_replace(stale, End::Complete { delay_micros }).await;
                before |= run.race.before_the_premark;
                batch_to_write |= run.race.between_premark_and_write;
                write_to_adoption |=
                    run.race.between_write_and_adoption && !run.at_write.is_empty();
                after |= run.race.after_the_adoption;
                adopted |= run.race.adopted;
                not_adopted |= !run.race.adopted;
            }
            assert!(
                before,
                "{stale:?}: no landing fenced the session before the in-place batch"
            );
            assert!(
                batch_to_write,
                "{stale:?}: no landing fenced the session between the in-place batch and the write"
            );
            assert!(
                write_to_adoption,
                "{stale:?}: no landing fenced the session between the in-place write and the \
                 adoption — the interleaving that left the pre-mark behind was never exercised"
            );
            assert!(
                after,
                "{stale:?}: no landing fenced the session after the adoption"
            );
            assert!(
                adopted && not_adopted,
                "{stale:?}: the sweep is stuck in one outcome"
            );
            let faulted = in_place_replace(stale, End::Fault).await;
            assert!(
                !faulted.race.adopted && !faulted.at_write.is_empty(),
                "{stale:?}: the store fault did not stop an in-place move after its write"
            );
        }
    }
}

// ---- property 18: the post-restore session fence races a concurrent session writer (#843) ----
//
// `reconcile_after_restore` ends by fencing every `Open` or `Completing` upload session the
// restored image holds (0016 D-B, `0016:717-728`): ONE commit moves `@E` to `Aborting@E+1` and
// installs the `retire:` obligations owing the session's records, preconditioned on the exact
// bytes the pass read. A gateway that never learnt of the restore may be moving the same session
// out of `@E` at the same instant — the Complete fence `Open@E → Completing@E+1` (`0016:704-708`)
// or the root flip `Completing@E → Completed@E+1` (`0016:662`) — and every transition out of an
// epoch lands at `E+1` (`0016:538-552`). Both are compare-and-swaps on one record, so exactly one
// may win, and the loser's commit must leave nothing of itself: the fence's obligations lead to
// deletes, so half a fence is a delete aimed at an upload that is publishing, or has published.
//
// The per-pass legs in `crates/custodian/tests/restore_open_fence.rs` and
// `restore_completing_fence.rs` land the writer at scripted seams. Here the session is seeded into
// the simulated-TiKV model (no client can create one before #508), the PRODUCTION pass runs over a
// recording tap, and a genuinely concurrent task makes the writer's transition at an instant the
// seed picks. Every verdict is conditioned on what the pass's own read of the session returned, as
// the tap recorded it. A second property answers the fence's commit with an unknown outcome and
// requires the re-run to settle it; the coverage leg proves, per arm, a landing between the pass's
// read and its commit — the stale-preimage conflict — and the other two regimes.

/// The upload whose session the pass fences: 32 lowercase-hex characters.
const FENCE_UPLOAD: &str = "84384384384384384384384384384384";
/// The session's segment-group nonce — on the record in every state, and left as it is by every
/// transition this property makes.
const FENCE_NONCE: &str = "84308430843084308430843084308430";
/// The contested preimage epoch `E`. The restored image holds the session `@E`; every transition out
/// of it lands at `E+1`.
const FENCE_EPOCH: u64 = 3;
const FENCE_OBJECT: &str = "fenced";
/// The chunk the session's one committed part holds — one un-erasure-coded fragment on server 1,
/// on disk all run — and, in the Completing arm, the chunk of the attempt's one segment record.
const FENCE_PART_CHUNK: ChunkId = 0x8431;
/// A committed chunk whose only fragment is gone: the pass reports it dangling on every run, before
/// it fences anything.
const FENCE_DANGLING: ChunkId = 0x8432;
const FENCE_DANGLING_INODE: InodeId = 9;
/// The inode the root flip publishes.
const FENCE_INODE: InodeId = 8;
const FENCE_NOW: u64 = 10_000;
/// How far into the pass the writer's landing is drawn, in whole simulated milliseconds, each
/// landing offset by half a millisecond so it never ties with a step of the pass (as
/// [`REPLACE_SPAN`]'s are). One pass over this store is about a dozen hops: the staged reads
/// (session listing, owned range, part range), the two `inode:` readings with the `pending:` scan
/// between them, the same classes read once more after the fleet is listed (#805), the fence's
/// own listing, its commit (two hops), and, after a
/// `Completing` fence, the attempt's `seg:` and `part:` ranges. The writer's commit takes two hops
/// of its own, so the span reaches from landings that apply well before the fence's listing to
/// landings whose commit starts after the whole pass, with a few milliseconds' margin for a pass
/// that grows a read; the coverage leg proves the window between the fence's read and its commit
/// is still inside it.
const RESTORE_FENCE_SPAN: u32 = 20;
/// How many landings the campaign leg draws per arm per seed. The landing this property exists for
/// — the writer's commit applying between the fence's read and its commit — is one of the span's
/// fifteen, so one draw per seed would leave a 50-seed campaign without it about one run in thirty;
/// four leave it out about one run in a million (`(14/15)^200`).
const RESTORE_FENCE_DRAWS: usize = 4;

/// Which session the restored image holds, and so which writer races the fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FenceArm {
    /// `Open@E`, raced by the Complete fence `Open@E → Completing@E+1`, which installs no
    /// obligation.
    Open,
    /// `Completing@E` with its attempt's `seg:` record, raced by the root flip
    /// `Completing@E → Completed@E+1`, which installs its own `retire:records:` obligation.
    Completing,
}

/// How a commit that writes the session was answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FenceAnswer {
    Committed,
    Conflict,
    /// Out of flight with an unknown outcome; the tap applied it whole or not at all.
    Unknown(Fate),
}

/// One observation at the store seam, in the order the simulation produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum FenceEvent {
    /// A post-restore pass began.
    Pass,
    /// A page of the pass's `mpu:` listing was answered, holding this value of the session —
    /// logged the instant the store answered.
    SessionRead(Option<Bytes>),
    /// A point read of the session was answered with this value — the pass's re-read of a session
    /// whose fence commit lost, which decides the cause it names — logged the instant the store
    /// answered.
    SessionGot(Option<Bytes>),
    /// The pass's commit writing the session was answered.
    FenceAnswered(FenceAnswer),
    /// The concurrent writer's transition was answered.
    WriterAnswered(CommitOutcome),
}

/// A recording tap over the simulated-TiKV store. Every trait call is forwarded unchanged, network
/// hops included; each `mpu:` listing's value of the session, each point read of it, and each
/// answer to a commit writing the session are logged the instant the store gives them. The
/// concurrent writer commits through
/// [`FenceMeta::writer_commit`], so its answer is logged as the writer's. With `strike` set, the
/// pass's first commit writing the session is answered `CommitUnknownResult` out of flight, applied
/// whole or not at all by that fate, as [`AmbiguousSweepMeta`] answers the sweep's. Instance state
/// only (ADR-0035).
struct FenceMeta {
    inner: SimTikvMetadataStore,
    /// The session's `mpu:` key.
    session: Vec<u8>,
    strike: Option<Fate>,
    /// The nemesis fires once.
    struck: AtomicBool,
    events: Mutex<Vec<FenceEvent>>,
}

impl FenceMeta {
    fn new(strike: Option<Fate>) -> Self {
        Self {
            inner: SimTikvMetadataStore::new(),
            session: mpu_key(&fence_upload()),
            strike,
            struck: AtomicBool::new(false),
            events: Mutex::new(Vec::new()),
        }
    }

    fn log(&self, event: FenceEvent) {
        self.events.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<FenceEvent> {
        self.events.lock().unwrap().clone()
    }

    /// The concurrent writer's commit, forwarded unchanged; its answer is logged the instant the
    /// store gives it. A conditional batch is answered `Committed` or `Conflict`, never `Err`.
    async fn writer_commit(&self, batch: WriteBatch) -> CommitOutcome {
        let outcome = self
            .inner
            .commit(batch)
            .await
            .expect("the writer's conditional batch is answered, never Err");
        self.log(FenceEvent::WriterAnswered(outcome));
        outcome
    }
}

#[async_trait]
impl MetadataStore for FenceMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        if key == self.session.as_slice() {
            self.log(FenceEvent::SessionGot(value.clone()));
        }
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await?;
        if prefix == MPU_PREFIX {
            let value = page
                .0
                .iter()
                .find(|(key, _)| *key == self.session)
                .map(|(_, value)| value.clone());
            self.log(FenceEvent::SessionRead(value));
        }
        Ok(page)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        if !batch.puts.iter().any(|(key, _)| *key == self.session) {
            return self.inner.commit(batch).await;
        }
        if let Some(fate) = self.strike {
            if !self.struck.swap(true, Ordering::SeqCst) {
                // The resolver accepts the batch and the reply is lost. Landed: applied whole, by the
                // store itself. Not landed: nothing is applied, and the two round-trips still pass.
                match fate {
                    Fate::Landed => {
                        let outcome = self.inner.commit(batch).await?;
                        assert_eq!(
                            outcome,
                            CommitOutcome::Committed,
                            "fixture: the struck fence commit's preconditions hold"
                        );
                    }
                    Fate::NotLanded => madsim::time::sleep(Duration::from_millis(2)).await,
                }
                self.log(FenceEvent::FenceAnswered(FenceAnswer::Unknown(fate)));
                return Err(BoxError::from(sim_commit_unknown_result(
                    SIM_COMMIT_UNKNOWN_RESULT,
                )));
            }
        }
        let outcome = self.inner.commit(batch).await?;
        self.log(FenceEvent::FenceAnswered(match outcome {
            CommitOutcome::Committed => FenceAnswer::Committed,
            CommitOutcome::Conflict => FenceAnswer::Conflict,
        }));
        Ok(outcome)
    }
}

fn fence_upload() -> UploadId {
    UploadId::new(FENCE_UPLOAD).expect("32 lowercase-hex characters")
}

/// The session at `epoch` with `attempts` in `state` (its JSON), as the base decoder spells it and
/// checked against it. Every field but those three is the same in every state this property writes,
/// the nonce included.
fn fence_session(epoch: u64, attempts: u32, state: &str) -> Bytes {
    let bytes = format!(
        "{{\"parent\":{ROOT},\"object\":\"{FENCE_OBJECT}\",\"created_at_millis\":100,\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{FENCE_NONCE}\",\"epoch\":{epoch},\
         \"attempts\":{attempts},\"state\":{state}}}"
    )
    .into_bytes();
    decode_session_record(&bytes).expect("the seeded session record decodes");
    Bytes::from(bytes)
}

/// A `Completing` state publishing under `epoch`, its Complete fence stamped at 1 ms.
fn fence_completing(epoch: u64, segments_written: u32) -> String {
    format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":1,\"segments_written\":{segments_written},\
         \"publish_target\":{{\"parent\":{ROOT},\"name\":\"{FENCE_OBJECT}\",\"epoch\":{epoch}}}}}"
    )
}

const FENCE_OPEN: &str = "{\"kind\":\"Open\"}";
const FENCE_ABORTING: &str = "{\"kind\":\"Aborting\"}";

fn fence_chunk_ref() -> ChunkRef {
    ChunkRef {
        id: FENCE_PART_CHUNK,
        scheme: EcScheme::None,
        len: 5,
        placement: vec![1],
    }
}

/// `retire:<mode>:s:<upload>:<epoch>`, spelled out rather than minted by the production key writer.
fn fence_retire_key(mode: &str, epoch: u64) -> Vec<u8> {
    format!("retire:{mode}:s:{FENCE_UPLOAD}:{epoch}").into_bytes()
}

/// The root flip's own records: its `retire:records:` obligation, and the inode and dirent it
/// publishes.
struct FlipRecords {
    records_key: Vec<u8>,
    records: Bytes,
    inode: Bytes,
    dirent: Bytes,
}

/// One arm's restored image and the writer's transition out of `@E`.
struct FenceFixture {
    /// The session as the restored image holds it: `Open@E` or `Completing@E`.
    preimage: Bytes,
    /// The writer's one batch.
    transition: WriteBatch,
    /// The session as the writer's transition leaves it.
    moved: Bytes,
    /// The root flip's own records (the Completing arm).
    flip: Option<FlipRecords>,
}

/// Seed the restored image straight into the model (never through the tap, so nothing the fixture
/// writes is logged or struck): the arm's session, its one committed part, the attempt's segment
/// record in the Completing arm, and a committed object whose only fragment is gone.
async fn seed_restored_session(
    meta: &FenceMeta,
    d: &[MemDServer; 4],
    arm: FenceArm,
) -> FenceFixture {
    let upload = fence_upload();
    let part = PartNumber::new(1).expect("a part number in range");
    let group = metadata::SegmentGroup::new(FENCE_NONCE, FENCE_EPOCH).expect("a valid nonce");
    d[1].put_fragment(frag_of(FENCE_PART_CHUNK), Bytes::from_static(b"part"), None)
        .await
        .unwrap();

    let chunk = String::from_utf8(metadata::encode(&fence_chunk_ref()).to_vec()).unwrap();
    let part_record = Bytes::from(
        format!(
            "{{\"chunks\":[{chunk}],\"len\":5,\"digest\":\"{}\",\"committed_at_millis\":1,\
             \"session_epoch\":1}}",
            "ef".repeat(32)
        )
        .into_bytes(),
    );
    decode_part_record(&part_record).expect("the part record decodes");

    let (preimage, transition, moved, flip) = match arm {
        // The Complete fence: one commit pinned to the session's exact `Open@E` bytes, stamping the
        // fence time, the segment cursor and the publish target and bumping `attempts`, with no
        // obligation (0016's Complete-fence row, `0016:660`). The nonce stays as it is.
        FenceArm::Open => {
            let preimage = fence_session(FENCE_EPOCH, 1, FENCE_OPEN);
            let moved = fence_session(FENCE_EPOCH + 1, 2, &fence_completing(FENCE_EPOCH + 1, 0));
            let transition = WriteBatch::new()
                .require(mpu_key(&upload), preimage.clone())
                .put(mpu_key(&upload), moved.clone());
            (preimage, transition, moved, None)
        }
        // The root flip, as 0016's row (`0016:662`): one commit pinned to the session's exact
        // `Completing@E` bytes writing the session, the published inode and its dirent, and the
        // flip's own `retire:records:s:<id>:<E>` owing the published part set. The fixture names
        // every part, so there is no `retire:bytes:{parts}` for unnamed ones.
        FenceArm::Completing => {
            let preimage = fence_session(FENCE_EPOCH, 2, &fence_completing(FENCE_EPOCH, 1));
            let segment = metadata::SegmentRecord::new(vec![fence_chunk_ref()], 0)
                .expect("a non-empty segment");
            assert_eq!(
                meta.inner
                    .commit(WriteBatch::new().put(
                        metadata::seg_key(&group, 0).expect("an addressable index"),
                        metadata::encode(&segment),
                    ))
                    .await
                    .unwrap(),
                CommitOutcome::Committed
            );
            let moved = fence_session(
                FENCE_EPOCH + 1,
                2,
                &format!(
                    "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":{FENCE_INODE},\
                     \"version\":1,\"etag\":\"{}-1\",\"completed_at_millis\":2,\
                     \"complete_fingerprint\":\"{}\"}}}}",
                    "ab".repeat(32),
                    "cd".repeat(32)
                ),
            );
            let published = InodeRecord {
                size: 5,
                chunk_map: metadata::ChunkMap::Segmented(
                    metadata::SegmentedMap::new(
                        group.clone(),
                        vec![metadata::SegmentRef {
                            index: 0,
                            byte_offset: 0,
                            byte_len: 5,
                        }],
                    )
                    .expect("one segment tiling the object"),
                ),
                state: InodeState::Committed,
                version: 1,
                ..Default::default()
            };
            let records_key = fence_retire_key("records", FENCE_EPOCH);
            let records = Bytes::from_static(b"{\"parts\":[[1,1]]}");
            let (mode, _, payload) = decode_retire_obligation(&records_key, &records)
                .expect("the flip's obligation decodes under its own key");
            assert!(
                mode == RetireMode::Records && matches!(payload.parts(), Some(PartScope::Set(_))),
                "fixture: the flip owes its published parts' records"
            );
            let flip = FlipRecords {
                records_key: records_key.clone(),
                records: records.clone(),
                inode: metadata::encode(&published),
                dirent: metadata::encode(&metadata::DirentRecord { inode: FENCE_INODE }),
            };
            let transition = WriteBatch::new()
                .require(mpu_key(&upload), preimage.clone())
                .require_absent(metadata::inode_key(FENCE_INODE))
                .require_absent(metadata::dirent_key(ROOT, FENCE_OBJECT))
                .require_absent(records_key.clone())
                .put(metadata::inode_key(FENCE_INODE), flip.inode.clone())
                .put(
                    metadata::dirent_key(ROOT, FENCE_OBJECT),
                    flip.dirent.clone(),
                )
                .put(records_key, records)
                .put(mpu_key(&upload), moved.clone());
            (preimage, transition, moved, Some(flip))
        }
    };

    assert_eq!(
        meta.inner
            .commit(
                WriteBatch::new()
                    .put(mpu_key(&upload), preimage.clone())
                    .put(part_key(&upload, part), part_record)
            )
            .await
            .unwrap(),
        CommitOutcome::Committed
    );
    assert_eq!(
        metadata::create(
            &meta.inner,
            ROOT,
            "fence-dangling",
            FENCE_DANGLING_INODE,
            &flat_committed(FENCE_DANGLING, 2),
        )
        .await
        .unwrap(),
        CommitOutcome::Committed
    );
    FenceFixture {
        preimage,
        transition,
        moved,
        flip,
    }
}

/// What one `retire:` record must owe — judged by its payload through the production decoder
/// ([`decode_retire_obligation`]), never by its key alone.
#[derive(Clone, Debug)]
enum Owed {
    /// The fence's teardown, `retire:bytes:` owing `{session, all}`.
    Teardown,
    /// The fence's deleter of a `Completing` attempt's segment records, `retire:records:` owing
    /// `{seg: (nonce, epoch)}` at the epoch its token names.
    AttemptSegments,
    /// The root flip's own `retire:records:` owing its published parts, byte for byte.
    Published(Bytes),
}

/// The fence's obligations for a session fenced out of `epoch`: the teardown, and for a
/// `Completing` one the deleter of its attempt's segments.
fn fence_obligations(epoch: u64, completing: bool) -> Vec<(Vec<u8>, Owed)> {
    let mut owed = vec![(fence_retire_key("bytes", epoch), Owed::Teardown)];
    if completing {
        owed.push((fence_retire_key("records", epoch), Owed::AttemptSegments));
    }
    owed
}

/// The whole `retire:` namespace holds exactly `expected`, and each record owes what it says.
async fn assert_owed(meta: &FenceMeta, expected: &[(Vec<u8>, Owed)], context: &str) {
    let found: BTreeMap<Vec<u8>, Bytes> = meta
        .inner
        .scan(b"retire:")
        .await
        .unwrap()
        .into_iter()
        .collect();
    let names = |keys: Vec<&Vec<u8>>| -> Vec<String> {
        keys.into_iter()
            .map(|key| String::from_utf8_lossy(key).into_owned())
            .collect()
    };
    let mut want: Vec<&Vec<u8>> = expected.iter().map(|(key, _)| key).collect();
    want.sort();
    assert_eq!(
        names(found.keys().collect()),
        names(want),
        "the `retire:` namespace holds an obligation without its transition, or misses one — \
         {context}"
    );
    for (key, owed) in expected {
        let value = &found[key];
        let name = String::from_utf8_lossy(key);
        let (mode, token, payload) = decode_retire_obligation(key, value)
            .unwrap_or_else(|fault| panic!("{name} does not decode ({fault}) — {context}"));
        let RetireToken::Session {
            epoch, part: None, ..
        } = token
        else {
            panic!("{name} names no session-wide token — {context}");
        };
        let owes = match owed {
            Owed::Teardown => {
                mode == RetireMode::Bytes
                    && payload.session()
                    && payload.parts() == Some(&PartScope::All)
                    && payload.segments().is_none()
            }
            Owed::AttemptSegments => {
                let group = metadata::SegmentGroup::new(FENCE_NONCE, epoch).unwrap();
                mode == RetireMode::Records
                    && !payload.session()
                    && payload.parts().is_none()
                    && payload.segments() == Some(&group)
            }
            // Never a fence payload under the key the writer's transition owns.
            Owed::Published(bytes) => {
                value == bytes
                    && mode == RetireMode::Records
                    && !payload.session()
                    && matches!(payload.parts(), Some(PartScope::Set(_)))
                    && payload.segments().is_none()
            }
        };
        assert!(
            owes && payload.chunks().is_empty() && payload.generation().is_none(),
            "{name} owes {payload:?}, not {owed:?} — {context}"
        );
    }
}

/// Where the writer's landing fell, judged from what the pass's own read of the session returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FenceRegime {
    /// The writer's transition landed before the pass's fence read the session.
    WriterFirst,
    /// The pass read `@E` and its fence won; the writer's commit was refused.
    FenceWon,
    /// The pass read `@E` and the writer won; the fence's commit was refused. `stale` when the
    /// recorded order shows the writer's commit APPLIED between that read and the fence's refused
    /// commit — a stale-preimage conflict, not a lock the writer still held.
    WriterWon { stale: bool },
}

/// One run of the post-restore pass against the arm's writer landing `delay_micros` into it.
/// Asserts the invariant over what the pass's own read of the session returned, and returns where
/// the landing fell.
async fn restore_fence_under_a_concurrent_writer(arm: FenceArm, delay_micros: u64) -> FenceRegime {
    let d = servers();
    let meta = Arc::new(FenceMeta::new(None));
    let fixture = seed_restored_session(&meta, &d, arm).await;
    let session = meta.session.clone();

    meta.log(FenceEvent::Pass);
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let transition = fixture.transition.clone();
        async move {
            madsim::time::sleep(Duration::from_micros(delay_micros)).await;
            meta.writer_commit(transition).await
        }
    });
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let ctx = GcContext {
        meta: &*meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    let report = reconcile_after_restore(&ctx, FENCE_NOW)
        .await
        .unwrap_or_else(|err| {
            panic!("the pass failed ({arm:?} arm, writer at {delay_micros} µs): {err}")
        });
    let written = writer
        .await
        .expect("the concurrent writer ran to completion");
    let events = meta.events();
    let context = format!("{arm:?} arm, writer at {delay_micros} µs: {events:?}");

    // What the pass's own read of the session returned: its LAST `mpu:` listing, the fence's.
    let (read_at, read) = events
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, event)| match event {
            FenceEvent::SessionRead(value) => Some((at, value.clone())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the pass never listed the session — {context}"));
    let read = read.unwrap_or_else(|| panic!("the fence's listing missed the session — {context}"));
    let fenced: Vec<(usize, FenceAnswer)> = events
        .iter()
        .enumerate()
        .filter_map(|(at, event)| match event {
            FenceEvent::FenceAnswered(answer) => Some((at, *answer)),
            _ => None,
        })
        .collect();
    assert!(
        fenced.len() <= 1 && fenced.iter().all(|&(at, _)| at > read_at),
        "the pass commits the session at most once, after its fence read it — {context}"
    );
    let fence = fenced.first().copied();
    let writer_at = events
        .iter()
        .position(|event| matches!(event, FenceEvent::WriterAnswered(_)))
        .unwrap_or_else(|| panic!("the writer's answer was never logged — {context}"));

    // EXACTLY ONE TRANSITION OUT OF `@E`: the writer's, whenever it committed, or the fence's from
    // a read of `@E` — never both, never neither.
    let fence_won_e =
        read == fixture.preimage && fence.map(|(_, answer)| answer) == Some(FenceAnswer::Committed);
    let writer_won = written == CommitOutcome::Committed;
    assert_eq!(
        usize::from(fence_won_e) + usize::from(writer_won),
        1,
        "the fence (read {}, answered {fence:?}) and the writer ({written:?}) — exactly one \
         transition out of @{FENCE_EPOCH} may land — {context}",
        String::from_utf8_lossy(&read)
    );

    let regime = if read == fixture.preimage {
        match (fence, written) {
            (Some((_, FenceAnswer::Committed)), CommitOutcome::Conflict) => FenceRegime::FenceWon,
            (Some((fence_at, FenceAnswer::Conflict)), CommitOutcome::Committed) => {
                FenceRegime::WriterWon {
                    stale: read_at < writer_at && writer_at < fence_at,
                }
            }
            other => panic!("the pass read @{FENCE_EPOCH}, then {other:?} — {context}"),
        }
    } else if read == fixture.moved {
        assert!(
            writer_won && writer_at < read_at,
            "the pass read the writer's state, so the writer landed before that read — {context}"
        );
        FenceRegime::WriterFirst
    } else {
        panic!(
            "the fence read {} — neither the restored session nor the writer's — {context}",
            String::from_utf8_lossy(&read)
        );
    };

    let state = meta.inner.get(&session).await.unwrap();
    let inode = meta
        .inner
        .get(&metadata::inode_key(FENCE_INODE))
        .await
        .unwrap();
    let dirent = meta
        .inner
        .get(&metadata::dirent_key(ROOT, FENCE_OBJECT))
        .await
        .unwrap();
    let named: Vec<&wyrd_custodian::restore::UnsettledSession> = report
        .sessions_unsettled
        .iter()
        .filter(|unsettled| unsettled.session.as_bytes() == session.as_slice())
        .collect();
    let flip_owned = |flip: &FlipRecords| {
        vec![(
            flip.records_key.clone(),
            Owed::Published(flip.records.clone()),
        )]
    };
    let completing = arm == FenceArm::Completing;

    match regime {
        // THE FENCE WON: `Aborting@E+1`, every obligation under token `E` with the fence's payload,
        // and nothing published.
        FenceRegime::FenceWon => {
            let attempts = if completing { 2 } else { 1 };
            assert_eq!(
                state,
                Some(fence_session(FENCE_EPOCH + 1, attempts, FENCE_ABORTING)),
                "the fence won, so the session is Aborting@{} — {context}",
                FENCE_EPOCH + 1
            );
            assert_owed(&meta, &fence_obligations(FENCE_EPOCH, completing), &context).await;
            assert!(
                report.sessions_fenced == 1 && named.is_empty(),
                "the fence won and is counted, unnamed: {report:?} — {context}"
            );
        }
        // THE WRITER WON AFTER THE PASS READ `@E`: its state stands, every `retire:` record under
        // token `E` is its own, and the pass named the session it could not fence — for the true
        // cause. A lost fence commit is diagnosed by re-reading the session afresh, and that re-read
        // returns the writer's state, so the only true cause is `ChangedUnderPass`. Never
        // `ObligationKeyTaken`: in the Completing arm the taken `retire:records:` key is the root
        // flip's own obligation, owed by an upload that simply published. Never `LostConflict`.
        FenceRegime::WriterWon { .. } => {
            assert_eq!(
                state.as_ref(),
                Some(&fixture.moved),
                "the writer won, so its state stands — {context}"
            );
            let owned = fixture.flip.as_ref().map(flip_owned).unwrap_or_default();
            assert_owed(&meta, &owned, &context).await;
            assert!(
                report.sessions_fenced == 0
                    && named.len() == 1
                    && named[0].cause
                        == wyrd_custodian::restore::SessionUnsettled::ChangedUnderPass,
                "the fence's commit lost to the writer, so the pass names the session it could \
                 not fence, as changed under it: {report:?} — {context}"
            );
            let lost_at = fence.map_or(events.len(), |(at, _)| at);
            let reread = events[lost_at..].iter().find_map(|event| match event {
                FenceEvent::SessionGot(value) => Some(value.as_ref()),
                _ => None,
            });
            assert_eq!(
                reread,
                Some(Some(&fixture.moved)),
                "after its fence commit lost, the pass re-read the session and found the writer's \
                 state — {context}"
            );
        }
        // THE WRITER WON BEFORE THE PASS READ THE SESSION: the pass treats its state as it treats
        // any session's — fences `Completing@E+1` to `Aborting@E+2` with obligations under token
        // `E+1`, and leaves `Completed@E+1` untouched and unnamed.
        FenceRegime::WriterFirst => {
            if completing {
                assert_eq!(state.as_ref(), Some(&fixture.moved), "{context}");
                let owned = fixture.flip.as_ref().map(flip_owned).unwrap_or_default();
                assert_owed(&meta, &owned, &context).await;
                assert!(
                    report.sessions_fenced == 0 && named.is_empty(),
                    "a Completed session is settled — neither fenced nor named: {report:?} — \
                     {context}"
                );
            } else {
                assert_eq!(
                    state,
                    Some(fence_session(FENCE_EPOCH + 2, 2, FENCE_ABORTING)),
                    "the pass read Completing@{}, so it fences it to Aborting@{} — {context}",
                    FENCE_EPOCH + 1,
                    FENCE_EPOCH + 2
                );
                assert_owed(&meta, &fence_obligations(FENCE_EPOCH + 1, true), &context).await;
                assert!(
                    report.sessions_fenced == 1 && named.is_empty(),
                    "{report:?} — {context}"
                );
            }
        }
    }
    if let Some(flip) = fixture.flip.as_ref().filter(|_| writer_won) {
        assert!(
            inode.as_ref() == Some(&flip.inode) && dirent.as_ref() == Some(&flip.dirent),
            "the flip won, so its object is published — {context}"
        );
    } else {
        assert!(
            inode.is_none() && dirent.is_none(),
            "no flip landed, yet the object is published — {context}"
        );
    }

    // On every schedule: the verdict half ran (the dangling chunk is reported), no attempt needed a
    // human, and the session's staged fragment was never marked.
    assert_eq!(report.dangling, vec![FENCE_DANGLING], "{context}");
    assert!(
        report.segments_unaccounted.is_empty(),
        "{report:?} — {context}"
    );
    assert!(
        !is_marked(&meta.inner, 1, frag_of(FENCE_PART_CHUNK)).await,
        "the session's part fragment is marked collectable — {context}"
    );
    regime
}

/// The campaign leg: the seed picks where each arm's writer lands, [`RESTORE_FENCE_DRAWS`] times
/// per arm, so 50 seeds sweep the schedule space around the fence's read and its commit.
async fn prop_restore_fence_never_shares_the_epoch(rng: &mut ChaCha8Rng) {
    for _ in 0..RESTORE_FENCE_DRAWS {
        for arm in [FenceArm::Open, FenceArm::Completing] {
            let delay = u64::from(rng.next_u32() % (RESTORE_FENCE_SPAN + 1));
            restore_fence_under_a_concurrent_writer(arm, delay * 1_000 + 500).await;
        }
    }
}

/// One run whose fence commit is answered `CommitUnknownResult`, applied whole or not at all by
/// `fate`, then a re-run over the same store. The struck pass returns `Err` after naming the
/// dangling chunk; the re-run leaves the session fenced with exactly one set of obligations.
async fn restore_fence_after_an_ambiguous_commit(arm: FenceArm, fate: Fate) {
    let d = servers();
    let meta = FenceMeta::new(Some(fate));
    let fixture = seed_restored_session(&meta, &d, arm).await;
    let completing = arm == FenceArm::Completing;
    let attempts = if completing { 2 } else { 1 };
    let fenced = fence_session(FENCE_EPOCH + 1, attempts, FENCE_ABORTING);
    let obligations = fence_obligations(FENCE_EPOCH, completing);
    let fleet: [(DServerId, &dyn ChunkStore); 4] = [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
    let ctx = GcContext {
        meta: &meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };

    meta.log(FenceEvent::Pass);
    let capture = AuditCapture::default();
    let struck = reconcile_after_restore(&ctx, FENCE_NOW)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    let context = format!("{arm:?} arm, {fate:?}: {:?}", meta.events());
    let err =
        struck.expect_err("a fence commit answered with an unknown outcome ends the pass in Err");
    let first: &(dyn std::error::Error + 'static) = &*err;
    assert!(
        std::iter::successors(Some(first), |at| at.source())
            .any(|at| at.is::<wyrd_traits::CommitUnknownResult>()),
        "the pass's Err is the unknown outcome itself ({err}) — {context}"
    );
    assert_eq!(
        meta.events()
            .iter()
            .filter(|event| matches!(event, FenceEvent::FenceAnswered(_)))
            .count(),
        1,
        "the struck commit is the pass's only commit of the session — {context}"
    );
    // The verdict half's operator signal is out BEFORE the fence's failure ends the pass.
    let lines = capture.lines.lock().unwrap().clone();
    let action_at = |action: &str, chunk: Option<ChunkId>| {
        lines.iter().position(|line| {
            line.get("action").map(String::as_str) == Some(action)
                && chunk.is_none_or(|chunk| line.get("chunk") == Some(&chunk_hex(chunk)))
        })
    };
    let dangling = action_at("dangling", Some(FENCE_DANGLING))
        .unwrap_or_else(|| panic!("no DANGLING line for the dangling chunk — {context}"));
    let failed = action_at("session-fence-failed", None)
        .unwrap_or_else(|| panic!("the fence's failure is not on the audit seam — {context}"));
    assert!(
        dangling < failed,
        "the DANGLING line came after the fence failed — {context}"
    );
    // Whole or not at all: never a transition without its obligations, nor the reverse.
    let state = meta.inner.get(&meta.session).await.unwrap();
    match fate {
        Fate::Landed => {
            assert_eq!(state.as_ref(), Some(&fenced), "{context}");
            assert_owed(&meta, &obligations, &context).await;
        }
        Fate::NotLanded => {
            assert_eq!(state.as_ref(), Some(&fixture.preimage), "{context}");
            assert_owed(&meta, &[], &context).await;
        }
    }

    // THE NEXT PASS SETTLES IT, whichever fate the store took.
    meta.log(FenceEvent::Pass);
    let report = reconcile_after_restore(&ctx, FENCE_NOW)
        .await
        .unwrap_or_else(|err| panic!("the re-run failed ({err}) — {context}"));
    let context = format!("{arm:?} arm, {fate:?}, re-run: {:?}", meta.events());
    assert_eq!(
        meta.inner.get(&meta.session).await.unwrap().as_ref(),
        Some(&fenced),
        "the re-run leaves the session fenced — {context}"
    );
    assert_owed(&meta, &obligations, &context).await;
    assert!(
        meta.inner
            .get(&metadata::inode_key(FENCE_INODE))
            .await
            .unwrap()
            .is_none(),
        "nothing is published — {context}"
    );
    assert!(
        report.sessions_fenced == usize::from(fate == Fate::NotLanded)
            && report.sessions_unsettled.is_empty()
            && report.segments_unaccounted.is_empty(),
        "the re-run fences the session once in all, and needs no human: {report:?} — {context}"
    );
    assert_eq!(report.dangling, vec![FENCE_DANGLING], "{context}");
}

/// The campaign leg: the seed picks each arm's fate.
async fn prop_restore_fence_settles_an_ambiguous_commit(rng: &mut ChaCha8Rng) {
    for arm in [FenceArm::Open, FenceArm::Completing] {
        let fate = if rng.next_u32().is_multiple_of(2) {
            Fate::Landed
        } else {
            Fate::NotLanded
        };
        restore_fence_after_an_ambiguous_commit(arm, fate).await;
    }
}

/// **The contested window is REACHED, and shown to be reached.** Walks each arm's writer across the
/// whole span, asserting the invariant at every point, then asserts on the RECORDED order: a landing
/// where the pass's read returned `@E` and its fence commit was then refused because the writer's
/// commit had applied in between (a stale-preimage conflict), one where the fence won, and one where
/// the writer landed before the pass read the session. The first is the one this property exists
/// for: a fence won and a writer won are both produced by serial runs too. Only the Open arm's
/// stale-preimage conflict is decided by the fence's precondition on the session bytes alone: the
/// root flip also writes the `retire:records:` key the fence requires absent, so the Completing
/// arm's fence would lose on that key even without the session precondition.
async fn prop_restore_fence_reaches_the_contested_window() {
    for arm in [FenceArm::Open, FenceArm::Completing] {
        let mut seen: Vec<(u64, FenceRegime)> = Vec::new();
        for delay in 0..=u64::from(RESTORE_FENCE_SPAN) {
            let regime = restore_fence_under_a_concurrent_writer(arm, delay * 1_000 + 500).await;
            seen.push((delay, regime));
        }
        let reached = |regime: FenceRegime| seen.iter().any(|&(_, at)| at == regime);
        assert!(
            reached(FenceRegime::WriterWon { stale: true }),
            "{arm:?}: no landing in 0..={RESTORE_FENCE_SPAN} ms applied the writer's transition \
             between the fence's read and its commit — the stale-preimage conflict this property \
             exists for was never exercised: {seen:?}"
        );
        assert!(
            reached(FenceRegime::FenceWon),
            "{arm:?}: no landing let the fence win — the span no longer reaches past the fence's \
             commit: {seen:?}"
        );
        assert!(
            reached(FenceRegime::WriterFirst),
            "{arm:?}: no landing preceded the pass's read of the session: {seen:?}"
        );
    }
}

// ---- property 19: a drain's placement move inside a `seg:` record versus a writer that
//      changes what it pinned — every attempt is all-or-nothing (#722, 0016 decision 7(f)) ----
//
// The rebalance pass moves a fragment off a draining server by repointing the `seg:` record
// that holds its chunk, conditioned on two records: the ROOT generation it resolved (a
// supersede always moves the root first, `0016:2452-2462`) and the `seg:` record as the move
// itself re-reads it. A racing writer can change either before the move's commit. The seed
// picks which record it changes and which write the store applies first, and each
// interleaving has its own declared outcome:
//
// * the racing write lands FIRST — the move's precondition fails, so it writes NOTHING: no
//   placement and no orphan mark, and the object still names its pre-move fragment;
// * the move lands FIRST — it commits in full, placement AND orphan mark together, and the
//   racer then loses its own CAS (same `seg:` key) or lands on a different key (the root).
//
// Across both: all-or-nothing per attempt, and the live generation never names a fragment
// that does not exist.
//
// **What this proves, and what it does not.** It proves the move's two CAS preconditions —
// delete either `require` from `metadata::repoint_chunk` and it goes red within the
// `MADSIM_TEST_NUM` sweep. It does NOT reach the read→prepare window: the racing batch is
// applied inside the move's own `commit()`, strictly after the move's read of the `seg:`
// record, so it never exercises what the drain does with an answer the move gives BEFORE it
// prepares a batch. Property 20 sweeps the one such answer the drain escalates to an
// operator, the ceiling refusal. The rest are scripted, not swept: the shared primitive's own
// re-read by the deterministic legs of `crates/custodian/tests/segmented_map_repoint.rs`
// (which drive the reconstruction caller), and the drain's handling of each prepare-time
// answer — a chunk edited under the move, a ceiling refusal on a superseded root, a torn
// `seg:` record, a store fault — by legs 5–9 and 13 of
// `crates/custodian/tests/segmented_map_evacuate.rs`.

/// The segment-group nonce this property's fixture is keyed by (32 lowercase hex characters).
const DRAIN_RACE_NONCE: &str = "abcdef0123456789abcdef0123456789";

/// Which pinned record the racing writer changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DrainRacer {
    /// The **root**: a fresh flat generation supersedes the segmented one, its own fragments
    /// already on the fleet. The move never rewrites the root, so this write and a landed move
    /// touch different keys — both may commit, in either order.
    Supersede,
    /// The **`seg:` record**: a competing mover moves the same fragment to the same destination
    /// itself, by the destination-pre-mark rule every committed move keeps (#1084, [`RivalMove`]).
    /// It pins the same `seg:` record, so whichever adopts second loses and publishes nothing.
    Rewrite,
}

/// The racing write [`RaceAtDrainMove`] applies inside the move's adoption.
enum Racer<'a> {
    /// One batch, applied as it stands: a supersede of the root.
    Batch(WriteBatch),
    /// A competing mover of the same fragment ([`RivalMove`]).
    Mover(RivalMove<'a>),
}

/// A competing mover keeping the destination-pre-mark rule: it pre-marks the destination —
/// replacing whatever mark it reads there, pinned to what `metadata::repoint_chunk` pins, the
/// root generation and the `seg:` record it planned from — writes the fragment beneath its
/// pre-mark under the deadline the D server enforces, and adopts in one batch under the same pins
/// that repoints the record, consumes its pre-mark and marks the position it vacates, under a
/// precondition on the mark it read there. Its outcome is the adoption's — or the pre-mark's,
/// when that already lost.
struct RivalMove<'a> {
    /// The root it planned from: its key and bytes.
    root: (Vec<u8>, Bytes),
    seg_key: Vec<u8>,
    seeded: Bytes,
    repointed: Bytes,
    /// The destination server, and its store.
    to: (DServerId, &'a MemDServer),
    vacated: DServerId,
    fragment: FragmentId,
    bytes: Bytes,
}

/// The rival mover's stamp: the instant the pass reads.
const RIVAL_NOW: u64 = 500;

/// A store that applies `pending` inside the move's own commit — the one batch a rebalance
/// pass sends that rewrites the placement record, as [`CrashMeta`] identifies it
/// ([`rewrites_placement`]). `move_first` picks the order the two are applied in.
struct RaceAtDrainMove<'a> {
    inner: MemMeta,
    pending: Mutex<Option<Racer<'a>>>,
    move_first: bool,
    /// What the racing write did once applied — `None` until it has run.
    racer_outcome: Mutex<Option<CommitOutcome>>,
}

impl RaceAtDrainMove<'_> {
    async fn race(&self, racer: Racer<'_>) -> Result<CommitOutcome> {
        match racer {
            Racer::Batch(batch) => self.inner.commit(batch).await,
            Racer::Mover(rival) => self.rival(rival).await,
        }
    }

    async fn rival(&self, rival: RivalMove<'_>) -> Result<CommitOutcome> {
        let RivalMove {
            root: (root_key, root),
            seg_key,
            seeded,
            repointed,
            to: (dserver, store),
            vacated,
            fragment,
            bytes,
        } = rival;
        let key = metadata::orphan_key(dserver, fragment);
        let event = format!("repoint:{}:rival", chunk_hex(fragment.chunk));
        let premark =
            metadata::encode_orphan_mark(&metadata::OrphanMark::structured(RIVAL_NOW, event)?);
        let pins = WriteBatch::new()
            .require(root_key.clone(), root.clone())
            .require(seg_key.clone(), seeded.clone());
        let pin = match self.inner.get(&key).await? {
            None => pins.require_absent(key.clone()),
            Some(current) => pins.require(key.clone(), current),
        };
        if self
            .inner
            .commit(pin.put(key.clone(), premark.clone()))
            .await?
            == CommitOutcome::Conflict
        {
            return Ok(CommitOutcome::Conflict);
        }
        let deadline = RIVAL_NOW + wyrd_custodian::gc::W_WRITE_MILLIS;
        store.put_fragment(fragment, bytes, Some(deadline)).await?;
        let vacated_mark = metadata::encode_orphan_mark(&metadata::OrphanMark::legacy(RIVAL_NOW));
        let adopt = WriteBatch::new()
            .require(root_key, root)
            .require(seg_key.clone(), seeded)
            .require(key.clone(), premark)
            .delete(key)
            .put(seg_key, repointed);
        // The vacated position's mark, read just before the adoption and pinned by it, as the
        // production adoption writes it: absent, under `require_absent`; a mark of another event,
        // re-stamped under its exact bytes; `reclaiming` or unreadable, pinned and left as it is.
        let vacated_key = metadata::orphan_key(vacated, fragment);
        let adopt = match self.inner.get(&vacated_key).await? {
            None => adopt
                .require_absent(vacated_key.clone())
                .put(vacated_key, vacated_mark),
            Some(current) => {
                let restamp =
                    metadata::decode_orphan_mark(&current).is_ok_and(|mark| !mark.is_reclaiming());
                let adopt = adopt.require(vacated_key.clone(), current);
                if restamp {
                    adopt.put(vacated_key, vacated_mark)
                } else {
                    adopt
                }
            }
        };
        self.inner.commit(adopt).await
    }
}

#[async_trait]
impl MetadataStore for RaceAtDrainMove<'_> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let racer = if rewrites_placement(&batch) {
            self.pending.lock().unwrap().take()
        } else {
            None
        };
        let Some(racer) = racer else {
            return self.inner.commit(batch).await;
        };
        if self.move_first {
            let landed = self.inner.commit(batch).await?;
            *self.racer_outcome.lock().unwrap() = Some(self.race(racer).await?);
            Ok(landed)
        } else {
            *self.racer_outcome.lock().unwrap() = Some(self.race(racer).await?);
            self.inner.commit(batch).await
        }
    }
}

/// Re-spell the committed RS(2,1) object at [`INODE`] as a **segmented** generation: one `seg:`
/// record holding its chunk, plus a segmented root naming that group. Raw records written by
/// hand, never a committer (this build ships no producer of segmented maps).
async fn respell_as_one_segment(meta: &MemMeta, chunk: ChunkRef) -> Vec<u8> {
    respell_as_segment(meta, metadata::SegmentRecord::new(vec![chunk], 0).unwrap()).await
}

/// [`respell_as_one_segment`] with the one `seg:` record supplied whole.
async fn respell_as_segment(meta: &MemMeta, record: metadata::SegmentRecord) -> Vec<u8> {
    let group = metadata::SegmentGroup::new(DRAIN_RACE_NONCE, 1).unwrap();
    let table = vec![metadata::SegmentRef {
        index: 0,
        byte_offset: 0,
        byte_len: record.byte_len(),
    }];
    let root = InodeRecord {
        size: record.byte_len(),
        chunk_map: metadata::ChunkMap::Segmented(
            metadata::SegmentedMap::new(group.clone(), table).unwrap(),
        ),
        state: InodeState::Committed,
        version: 2,
        ..Default::default()
    };
    let key = seg_row(&group, 0);
    let batch = WriteBatch::new()
        .put(key.clone(), metadata::encode(&record))
        .put(metadata::inode_key(INODE), metadata::encode(&root));
    assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
    key
}

async fn prop_drain_repoint_versus_supersede_is_all_or_nothing(rng: &mut ChaCha8Rng) {
    let pass_clock = wyrd_testkit::ManualClock::new(RIVAL_NOW);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let meta = MemMeta::default();
    write_rs_2_1(&meta, &fleet).await;
    let chunk = read_inode(&meta).await.chunk_map.as_flat().unwrap()[0].clone();
    let seg_key = respell_as_one_segment(&meta, chunk.clone()).await;
    let seeded = meta.get(&seg_key).await.unwrap().unwrap();
    let root_key = metadata::inode_key(INODE);
    let root_before = meta.get(&root_key).await.unwrap().unwrap();

    // The seed picks the draining server (fragment `i` lives on server `i`), which pinned
    // record the racer changes, and which of the two writes the store applies first.
    let drained = (rng.next_u32() as usize % N) as u16;
    wyrd_custodian::desired_state::set_lifecycle(
        &meta,
        u64::from(drained),
        wyrd_custodian::desired_state::DServerLifecycle::Draining,
    )
    .await
    .unwrap();
    let racer = if rng.next_u32().is_multiple_of(2) {
        DrainRacer::Supersede
    } else {
        DrainRacer::Rewrite
    };
    let move_first = rng.next_u32().is_multiple_of(2);

    // With the drained server's domain out of the pool, the only domain distinct from both
    // survivors is D (server 3), so the move's answer is known up front.
    let mut moved = chunk.clone();
    moved.placement[drained as usize] = 3;
    let repointed = metadata::encode(&metadata::SegmentRecord::new(vec![moved], 0).unwrap());
    let (pending, after_racer) = match racer {
        DrainRacer::Supersede => {
            // A fresh generation, its fragments really on the fleet, CAS'd on the root the
            // move pinned, as a real publish is.
            let mut next = 0x2000u128;
            let plan = write::plan_write(b"the superseding generation", 8, EcScheme::None, || {
                next += 1;
                next
            })
            .unwrap();
            write::write_fragments(&fleet, &plan).await.unwrap();
            let new_root = InodeRecord {
                size: plan.size,
                chunk_map: plan.chunk_refs().into(),
                state: InodeState::Committed,
                version: 3,
                ..Default::default()
            };
            let batch = WriteBatch::new()
                .require(root_key.clone(), root_before.clone())
                .put(root_key.clone(), metadata::encode(&new_root));
            (Racer::Batch(batch), seeded.clone())
        }
        DrainRacer::Rewrite => {
            // A competing mover of this very fragment onto server 3, keeping the rule: its
            // pre-mark, then the bytes, then the adoption, so whichever move wins names bytes that
            // exist and leaves no mark on a position it names.
            let bytes = d[drained as usize]
                .get_fragment(frag(drained))
                .await
                .unwrap();
            let racer = Racer::Mover(RivalMove {
                root: (root_key.clone(), root_before.clone()),
                seg_key: seg_key.clone(),
                seeded: seeded.clone(),
                repointed: repointed.clone(),
                to: (3, &d[3]),
                vacated: u64::from(drained),
                fragment: frag(drained),
                bytes: bytes.expect("the fixture placed every fragment"),
            });
            (racer, repointed.clone())
        }
    };

    let store = RaceAtDrainMove {
        inner: meta,
        pending: Mutex::new(Some(pending)),
        move_first,
        racer_outcome: Mutex::new(None),
    };
    let topo = four_domains();
    let all: Vec<(DServerId, &dyn ChunkStore)> = (0u64..4)
        .map(|id| (id, &d[id as usize] as &dyn ChunkStore))
        .collect();
    let ctx = wyrd_custodian::RebalanceContext {
        meta: &store,
        fleet: &all,
        topology: &topo,
        clock: &pass_clock,
        write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-drain-race").await;
    let answer = reconcile_step(
        &zone,
        &custodian,
        None,
        None,
        None,
        Some(&ctx),
        None,
        RIVAL_NOW,
    )
    .await
    .expect("a raced move is a lost CAS, never an error that ends the pass");

    let arm = format!("drained {drained}, racer {racer:?}, move first: {move_first}");
    assert!(
        store.racer_outcome.lock().unwrap().is_some(),
        "the racer never fired — the move never reached its commit ({arm})"
    );
    let stored = store.get(&seg_key).await.unwrap().expect("the seg: record");
    let marks = store.scan(b"orphan:").await.unwrap();
    let orphans: Vec<Vec<u8>> = marks.iter().map(|(key, _)| key.clone()).collect();
    let vacated = metadata::orphan_key(u64::from(drained), frag(drained));
    let destination = metadata::orphan_key(3, frag(drained));
    if move_first {
        // The move landed WHOLE: placement, the adoption of its destination pre-mark and the
        // orphan mark are one commit.
        assert_eq!(
            stored, repointed,
            "the move went first and its placement is missing ({arm})"
        );
        assert_eq!(
            orphans,
            vec![vacated],
            "exactly the vacated position is marked ({arm})"
        );
        assert_eq!(
            answer,
            Reconciled::Changed,
            "a landed move converges ({arm})"
        );
        // A writer that pinned the same record loses — a rival mover already at its pre-mark,
        // which pins the record it planned from; one that pinned only the root does not, because
        // a move never rewrites the root.
        let expected = match racer {
            DrainRacer::Supersede => CommitOutcome::Committed,
            DrainRacer::Rewrite => CommitOutcome::Conflict,
        };
        let outcome = *store.racer_outcome.lock().unwrap();
        assert_eq!(
            outcome,
            Some(expected),
            "the racing write's outcome ({arm})"
        );
    } else {
        // The move lost, so it wrote neither the placement nor the vacated position's mark.
        assert_eq!(
            stored, after_racer,
            "a lost move still rewrote the record ({arm})"
        );
        match racer {
            // The copy it made stands under its own destination pre-mark — the one mark in the
            // store, at exactly the destination — so GC reclaims it after grace rather than keep
            // it for ever (#1084).
            DrainRacer::Supersede => {
                assert_eq!(
                    orphans,
                    vec![destination.clone()],
                    "the lost move's copy is not under its pre-mark alone ({arm})"
                );
                let premark =
                    metadata::decode_orphan_mark(&marks[0].1).expect("one of the three shapes");
                // The move's own identity: `repoint:<chunk>:` and a nonce of its own, never the
                // rival's (#1084, the per-move nonce).
                let prefix = format!("repoint:{}:", chunk_hex(CHUNK));
                let rival = format!("repoint:{}:rival", chunk_hex(CHUNK));
                assert!(
                    premark
                        .event()
                        .is_some_and(|event| event.starts_with(&prefix) && event != rival)
                        && premark.orphaned_at_millis() == RIVAL_NOW
                        && !premark.is_reclaiming(),
                    "the copy is not under the move's own pre-mark ({arm}): {premark:?}"
                );
            }
            // The rival replaced the move's pre-mark with its own and consumed it as it adopted
            // the copy, so the one mark left is the rival's on the position it vacated.
            DrainRacer::Rewrite => assert_eq!(
                orphans,
                vec![vacated.clone()],
                "the rival's adoption left more than its vacated mark ({arm})"
            ),
        }
        assert_eq!(
            answer,
            Reconciled::Blocked,
            "a lost move never certifies ({arm})"
        );
        let outcome = *store.racer_outcome.lock().unwrap();
        assert_eq!(
            outcome,
            Some(CommitOutcome::Committed),
            "the racer went first ({arm})"
        );
    }

    // However the race resolved, the LIVE generation names only fragments that exist, and no
    // position it names carries a mark (C-1, #1084).
    let live = metadata::resolve_current_chunk_map(&store, &root_key)
        .await
        .expect("the live generation resolves")
        .expect("the object is live here");
    for (dserver, fragment) in fragments_of(&live.chunks) {
        let held = d[dserver as usize].get_fragment(fragment).await.unwrap();
        assert!(
            held.is_some(),
            "the live generation names {fragment:?} on server {dserver}, which holds no such \
             bytes ({arm})"
        );
        let mark = store
            .get(&metadata::orphan_key(dserver, fragment))
            .await
            .unwrap();
        assert!(
            mark.is_none(),
            "the live generation names {fragment:?} on server {dserver}, which is marked \
             {mark:?} ({arm})"
        );
    }
}

// ---- property 20: a drain's ceiling refusal on a `seg:` record versus a writer that changes
//      what the refusal was weighed on — escalated only while it still stands (#722 review) ----
//
// A placement move that would push its `seg:` record past the value ceiling is refused before
// anything is written, and the drain escalates that as the object's own defect
// (`refused-ceiling`, NEEDS-HUMAN). The refusal carries no batch, so nothing pinned what it was
// weighed on: the root generation, and — for a segmented object — the `seg:` record the move
// read. Placement maintenance rewrites a `seg:` record WITHOUT moving the root, so a sibling
// edit that shrinks the record after the move's read is invisible to a root check. The seed
// picks the draining server and what lands right after the move's read, inside that window:
//
// * nothing — the refusal stands: escalated once, never a conflict;
// * a sibling edit that shrinks the `seg:` record (root untouched) — a stale refusal: a
//   conflict, never `refused-ceiling`;
// * a supersede of the root — a stale refusal: a conflict, never `refused-ceiling`.
//
// In every arm the move writes nothing and copies nothing, and the pass does not certify.
// Remove the drain's re-read of the `seg:` record (`rebalance::confirm_refusal`) and the
// shrink arm goes red within the `MADSIM_TEST_NUM` sweep.

/// What lands right after the move's read of the `seg:` record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefusalRacer {
    /// Nothing: the refusal stands.
    Quiet,
    /// A sibling edit rewrites the `seg:` record smaller, its bounds unchanged; the root is
    /// byte-identical.
    Shrink,
    /// A fresh generation replaces the root.
    Supersede,
}

/// A store that commits `pending` once, right after the first `seg:` `get` has read its answer
/// — the move's own read (the resolve reads `seg:` records by `scan_page`, never `get`), so the
/// move holds the bytes it is weighing and has not yet answered.
struct RaceAfterMoveRead {
    inner: MemMeta,
    pending: Mutex<Option<WriteBatch>>,
    /// What the racing write did once applied — `None` until it has run.
    racer_outcome: Mutex<Option<CommitOutcome>>,
}

#[async_trait]
impl MetadataStore for RaceAfterMoveRead {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let read = self.inner.get(key).await?;
        if key.starts_with(b"seg:") {
            let racer = self.pending.lock().unwrap().take();
            if let Some(racer) = racer {
                *self.racer_outcome.lock().unwrap() = Some(self.inner.commit(racer).await?);
            }
        }
        Ok(read)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// One `seg:` record holding `head` and then one-byte single-fragment fillers on server 3 (never
/// drained here), encoded to EXACTLY [`metadata::MAX_VALUE_BYTES`] — admissible, with no room
/// to grow.
fn seg_record_at_the_ceiling(head: ChunkRef) -> metadata::SegmentRecord {
    let target = metadata::MAX_VALUE_BYTES;
    let filler = |id: ChunkId| ChunkRef {
        id,
        scheme: EcScheme::None,
        len: 1,
        placement: vec![3],
    };
    let build = |ids: &[ChunkId]| {
        let mut chunks = vec![head.clone()];
        chunks.extend(ids.iter().copied().map(filler));
        metadata::SegmentRecord::new(chunks, 0).unwrap()
    };
    let len = |ids: &[ChunkId]| metadata::encode(&build(ids)).len();
    let mut ids: Vec<ChunkId> = vec![1; 4];
    while len(&[ids.as_slice(), &[1]].concat()) <= target {
        ids.push(1);
    }
    // Each widened digit adds one byte; four ids give up to 152, more than one filler adds.
    for slot in 0..4 {
        while len(&ids) < target && ids[slot] < 10u128.pow(38) {
            ids[slot] *= 10;
        }
    }
    let record = build(&ids);
    assert_eq!(
        metadata::encode(&record).len(),
        target,
        "fixture: exact record length"
    );
    record
}

async fn prop_drain_ceiling_refusal_is_confirmed_on_the_segment(rng: &mut ChaCha8Rng) {
    let pass_clock = wyrd_testkit::ManualClock::new(500);
    let d = servers_on(&pass_clock);
    let fleet = fleet_of(&d);
    let meta = MemMeta::default();
    write_rs_2_1(&meta, &fleet).await;
    let mut chunk = read_inode(&meta).await.chunk_map.as_flat().unwrap()[0].clone();
    // The identity (mixed-era) spelling of the same placement — fragment `i` on server `i`. A
    // move writes the placement out in full, so the record GROWS, and at the ceiling that is
    // a refusal. (Servers are single digits here, so re-pointing a written-out entry would not
    // change the record's length.)
    chunk.placement = vec![];
    let record = seg_record_at_the_ceiling(chunk);
    let seg_key = respell_as_segment(&meta, record.clone()).await;
    let seeded = meta.get(&seg_key).await.unwrap().unwrap();
    let root_key = metadata::inode_key(INODE);
    let root_before = meta.get(&root_key).await.unwrap().unwrap();

    let drained = (rng.next_u32() as usize % N) as u16;
    wyrd_custodian::desired_state::set_lifecycle(
        &meta,
        u64::from(drained),
        wyrd_custodian::desired_state::DServerLifecycle::Draining,
    )
    .await
    .unwrap();
    let racer = match rng.next_u32() % 3 {
        0 => RefusalRacer::Quiet,
        1 => RefusalRacer::Shrink,
        _ => RefusalRacer::Supersede,
    };
    let (pending, seg_after) = match racer {
        RefusalRacer::Quiet => (None, seeded.clone()),
        RefusalRacer::Shrink => {
            // Two one-byte fillers merged into one two-byte chunk: the segment covers the same
            // bytes, so the root's table still agrees with it — and it is a filler shorter.
            let mut chunks = record.chunks().to_vec();
            chunks.remove(2);
            chunks[1].len = 2;
            let shrunk = metadata::encode(&metadata::SegmentRecord::new(chunks, 0).unwrap());
            let batch = WriteBatch::new()
                .require(seg_key.clone(), seeded.clone())
                .put(seg_key.clone(), shrunk.clone());
            (Some(batch), shrunk)
        }
        RefusalRacer::Supersede => {
            let next = InodeRecord {
                state: InodeState::Committed,
                version: 3,
                ..Default::default()
            };
            let batch = WriteBatch::new()
                .require(root_key.clone(), root_before.clone())
                .put(root_key.clone(), metadata::encode(&next));
            (Some(batch), seeded.clone())
        }
    };
    let raced = pending.is_some();

    let store = RaceAfterMoveRead {
        inner: meta,
        pending: Mutex::new(pending),
        racer_outcome: Mutex::new(None),
    };
    let topo = four_domains();
    let all: Vec<(DServerId, &dyn ChunkStore)> = (0u64..4)
        .map(|id| (id, &d[id as usize] as &dyn ChunkStore))
        .collect();
    let ctx = wyrd_custodian::RebalanceContext {
        meta: &store,
        fleet: &all,
        topology: &topo,
        clock: &pass_clock,
        write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
    };
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-drain-refusal").await;
    let capture = AuditCapture::default();
    let answer = reconcile_step(&zone, &custodian, None, None, None, Some(&ctx), None, 500)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await
        .expect("a refusal, stale or not, is never an error that ends the pass");

    let arm = format!("drained {drained}, racer {racer:?}");
    if raced {
        assert_eq!(
            *store.racer_outcome.lock().unwrap(),
            Some(CommitOutcome::Committed),
            "the racer never landed after the move's read ({arm})"
        );
    }
    let count = |action: &str| {
        let lines = capture.lines.lock().unwrap();
        let named = |line: &&BTreeMap<String, String>| {
            line.get("action").map(String::as_str) == Some(action)
        };
        lines.iter().filter(named).count()
    };
    let (refused, conflict) = (count("refused-ceiling"), count("conflict"));
    match racer {
        RefusalRacer::Quiet => assert_eq!(
            (refused, conflict),
            (1, 0),
            "a refusal that stands is escalated once ({arm})"
        ),
        RefusalRacer::Shrink | RefusalRacer::Supersede => assert_eq!(
            (refused, conflict),
            (0, 1),
            "a refusal weighed on bytes that are gone is a retry, not an operator signal ({arm})"
        ),
    }
    assert_eq!(
        answer,
        Reconciled::Blocked,
        "an unmoved fragment never certifies ({arm})"
    );
    let stored = store.get(&seg_key).await.unwrap().expect("the seg: record");
    assert_eq!(stored, seg_after, "the move wrote the seg: record ({arm})");
    let orphans = store.scan(b"orphan:").await.unwrap();
    assert!(orphans.is_empty(), "a refused move marked ({arm})");
    let copied = d[3].get_fragment(frag(drained)).await.unwrap();
    assert!(copied.is_none(), "a refused move copied a fragment ({arm})");
}

// ---- property 27: a repair or a drain whose resolve restarted onto a newer version (#699) ----
//
// A maintenance pass resolves a segmented object's chunk map from the root its scan read. When a
// writer replaces the object under that resolve, the resolve restarts onto the live root and
// answers from the NEWER version (`0016:2452-2471`). A pass that writes then conditions the write
// on the version the resolve ANSWERED from, so a move's chunks and its commit's precondition always
// come from the same version. Property 9 restarts a reader, which writes nothing, and property 19
// races only the move's commit. Here a production repair or drain runs over the simulated-TiKV
// model, whose every call spans a madsim hop, while a genuinely concurrent task replaces the
// object with a version that names the same chunk on the same servers, so there is a move to make
// on either one. The chunk starts at a different offset in each version, and a move finds its chunk
// by offset, so chunks planned from one version cannot be moved on the other. The seed picks the
// pass, the new version's shape, which `seg:` record of the old version the writer deletes with it,
// if any, and when it lands.
//
// What must hold is judged from what the store answered the pass, never from the intended timing:
//
// * the resolve answered from the new version — the move lands on it, in this pass;
// * it answered from the old one and the writer landed before the move's commit — the move loses:
//   no placement changes, the pass does not certify, and one more pass makes the move on the new
//   version;
// * the move's commit landed first — it stands on the old version, and the writer still lands,
//   because a move inside a `seg:` record never changes the root the writer's commit requires.
//
// The first arm goes red whichever half of a plan comes from the wrong version. Take either pass's
// snapshot of the object (`Object::prior` in `crates/custodian/src/reconstruction.rs`,
// `EvacObject::prior` in `crates/custodian/src/rebalance.rs`) from the scanned record rather than
// the resolved one, and the move looks for the chunk in the old version at its offset in the new
// one. Have the resolver (`resolve_chunk_map`, `crates/core/src/metadata/resolve.rs`) answer the old
// version's chunks beside the new root, and it looks in the new version at the chunk's old offset.
// Either way `metadata::repoint_chunk` finds no such chunk there and prepares no commit, so the
// pass loses a race it should win.

/// The segment groups of the old version and of a segmented new one (32 lowercase hex characters).
const RESTART_OLD_NONCE: &str = "69900000000000000000000000000001";
const RESTART_NEW_NONCE: &str = "69900000000000000000000000000002";
/// The chunk ahead of [`CHUNK`] in the old version and in the new one: its id and its bytes, held as
/// one fragment on server 3. It gives a segmented version a second `seg:` record, so the writer can
/// delete the one that does not hold the moved chunk. The two differ in **length**, which is where
/// [`CHUNK`] starts, so a chunk list planned from one version does not fit the other.
const RESTART_OLD_SIBLING: (ChunkId, &[u8]) = (0x6990, b"s");
const RESTART_NEW_SIBLING: (ChunkId, &[u8]) = (0x6991, b"ss");
/// Which of a segmented version's two `seg:` records holds [`CHUNK`].
const RESTART_CHUNK_SEGMENT: usize = 1;
/// The instant the pass reads, and the D servers judge its writes' deadlines on.
const RESTART_NOW: u64 = 500;
/// How long after the writer's task the pass starts, in simulated milliseconds: a writer drawn to
/// send its commit at once is then done before the pass's scan.
const RESTART_LEAD_MILLIS: u64 = 1;
/// How far into the run the writer sends its commit, in half milliseconds. A `network_hop` is 1 ms
/// and the pass's hops fall on whole ones, so an even step ties with one and an odd step lands
/// between two of them (all but the first: the simulator sleeps for 1 ms at least).
/// [`prop_a_move_over_a_restarted_resolve_reaches_every_landing`] proves the span covers the whole
/// pass.
const RESTART_SPAN: u32 = 30;
/// How many times the writer sends its commit before the run fails: a move holds the root's lock
/// for two commits at most.
const RESTART_WRITER_TRIES: usize = 8;

/// The maintenance passes that write after resolving a segmented object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestartPass {
    Repair,
    Drain,
}

/// Where a version keeps its chunk list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestartShape {
    Flat,
    Segmented,
}

/// One run's draw.
#[derive(Clone, Copy, Debug)]
struct RestartArm {
    pass: RestartPass,
    /// The new version's shape. The old one is always segmented: only that shape's resolve can
    /// restart.
    successor: RestartShape,
    /// Which of the old version's `seg:` records the writer deletes as it replaces the root.
    reclaimed: Option<usize>,
    /// The server the move takes [`CHUNK`]'s fragment off: it lost the fragment, or is draining.
    leaving: u16,
    /// When the writer sends its commit, in [`RESTART_SPAN`]'s half milliseconds.
    step: u32,
}

/// Which side of the writer's landing the pass fell on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestartOutcome {
    /// The resolve answered from the new version, and the move landed on it. `restarted`: the pass
    /// scanned the old root, read a page of the old `seg:` records and then met the new root,
    /// rather than scanning the new root to begin with.
    MovedNew { restarted: bool },
    /// The resolve answered from the old version, and the writer landed before the move could.
    Lost,
    /// The move landed on the old version before the writer replaced it.
    MovedOld,
}

/// One version of the object: the records it is stored as.
struct RestartVersion {
    root: Bytes,
    /// Its `seg:` records, in index order: none for a flat version.
    segments: Vec<(Vec<u8>, Bytes)>,
    /// The one record a move of [`CHUNK`]'s fragment to server 3 rewrites, as the move leaves it.
    moved: (Vec<u8>, Bytes),
}

impl RestartVersion {
    /// The version whose chunks are `sibling` and then `chunk`, and what it becomes once `chunk` is
    /// `moved`.
    fn new(
        shape: RestartShape,
        nonce: &str,
        version: u64,
        (sibling, bytes): (ChunkId, &[u8]),
        chunk: &ChunkRef,
        moved: &ChunkRef,
    ) -> Self {
        let sibling = ChunkRef {
            id: sibling,
            scheme: EcScheme::None,
            len: bytes.len() as u64,
            placement: vec![3],
        };
        let size = sibling.len + chunk.len;
        let root = |chunk_map: metadata::ChunkMap, version: u64| {
            metadata::encode(&InodeRecord {
                size,
                chunk_map,
                state: InodeState::Committed,
                version,
                ..Default::default()
            })
        };
        match shape {
            RestartShape::Flat => Self {
                root: root(vec![sibling.clone(), chunk.clone()].into(), version),
                segments: Vec::new(),
                moved: (
                    metadata::inode_key(INODE),
                    root(vec![sibling, moved.clone()].into(), version + 1),
                ),
            },
            RestartShape::Segmented => {
                let group = metadata::SegmentGroup::new(nonce, 1).unwrap();
                let offset = sibling.len;
                let holding = |chunk: &ChunkRef| {
                    metadata::SegmentRecord::new(vec![chunk.clone()], offset).unwrap()
                };
                let records = [
                    metadata::SegmentRecord::new(vec![sibling], 0).unwrap(),
                    holding(chunk),
                ];
                let table = (0u32..)
                    .zip(&records)
                    .map(|(index, record)| metadata::SegmentRef {
                        index,
                        byte_offset: record.byte_offset(),
                        byte_len: record.byte_len(),
                    })
                    .collect();
                let segments: Vec<(Vec<u8>, Bytes)> = (0u32..)
                    .zip(&records)
                    .map(|(index, record)| (seg_row(&group, index), metadata::encode(record)))
                    .collect();
                let moved = (
                    segments[RESTART_CHUNK_SEGMENT].0.clone(),
                    metadata::encode(&holding(moved)),
                );
                let map = metadata::SegmentedMap::new(group, table).unwrap();
                Self {
                    root: root(metadata::ChunkMap::Segmented(map), version),
                    segments,
                    moved,
                }
            }
        }
    }

    /// `batch` with this version's records put by it.
    fn publish(&self, batch: WriteBatch) -> WriteBatch {
        self.segments.iter().fold(
            batch.put(metadata::inode_key(INODE), self.root.clone()),
            |batch, (key, value)| batch.put(key.clone(), value.clone()),
        )
    }
}

/// One answer the store gave, in the order it gave them. A read is answered at the instant it is
/// taken and a commit that lands at the instant it is applied, so the order is the store's own.
#[derive(Clone, Debug)]
enum RestartEvent {
    /// The pass read the object's root, by its scan or by key, and was answered this.
    Root(Option<Bytes>),
    /// The pass read a page under this `seg:` prefix.
    SegmentPage(Vec<u8>),
    /// The pass read something else.
    Other,
    /// The pass's commit was answered.
    Commit(WriteBatch, CommitOutcome),
    /// The writer sent its commit.
    WriterSent,
    /// The writer's commit was answered.
    WriterAnswered(CommitOutcome),
}

impl RestartEvent {
    /// Whether this is something the pass did, rather than the writer.
    fn is_the_pass(&self) -> bool {
        !matches!(self, Self::WriterSent | Self::WriterAnswered(_))
    }

    /// Whether a commit of the pass was answered `outcome` and required the root to be `root`.
    fn pins(&self, root: &Bytes, outcome: CommitOutcome) -> bool {
        matches!(self, Self::Commit(batch, answer)
            if *answer == outcome && root_pins(batch) == [Some(root.clone())])
    }
}

/// Everything `batch` requires of the object's root.
fn root_pins(batch: &WriteBatch) -> Vec<Option<Bytes>> {
    let root_key = metadata::inode_key(INODE);
    batch
        .preconditions
        .iter()
        .filter(|pin| pin.key == root_key)
        .map(|pin| pin.expected.clone())
        .collect()
}

/// The simulated-TiKV model with every answer it gives the pass and the writer logged. Each call is
/// forwarded unchanged, network hops included. Instance state only (never a `static`), so it lives
/// inside the simulated world (ADR-0035), as [`RecordingMeta`] does.
#[derive(Default)]
struct RestartMeta {
    inner: SimTikvMetadataStore,
    log: Mutex<Vec<RestartEvent>>,
}

impl RestartMeta {
    fn log(&self, event: RestartEvent) {
        self.log.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<RestartEvent> {
        self.log.lock().unwrap().clone()
    }

    fn log_key(&self, key: &[u8], value: &Option<Bytes>) {
        self.log(if key == metadata::inode_key(INODE) {
            RestartEvent::Root(value.clone())
        } else {
            RestartEvent::Other
        });
    }

    fn log_rows(&self, prefix: &[u8], rows: &[(Vec<u8>, Bytes)]) {
        let root_key = metadata::inode_key(INODE);
        self.log(if root_key.starts_with(prefix) {
            let root = rows.iter().find(|(key, _)| *key == root_key);
            RestartEvent::Root(root.map(|(_, value)| value.clone()))
        } else if prefix.starts_with(b"seg:") {
            RestartEvent::SegmentPage(prefix.to_vec())
        } else {
            RestartEvent::Other
        });
    }

    /// The writer's own commit.
    async fn supersede(&self, batch: WriteBatch) -> CommitOutcome {
        self.log(RestartEvent::WriterSent);
        let outcome = self.inner.commit(batch).await.unwrap();
        self.log(RestartEvent::WriterAnswered(outcome));
        outcome
    }

    /// Every record that holds a placement, as the store has them now.
    async fn placements(&self) -> BTreeMap<Vec<u8>, Bytes> {
        let mut rows = self.inner.scan(b"inode:").await.unwrap();
        rows.extend(self.inner.scan(b"seg:").await.unwrap());
        rows.into_iter().collect()
    }
}

#[async_trait]
impl MetadataStore for RestartMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        self.log_key(key, &value);
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let values = self.inner.get_many(keys).await?;
        for (key, value) in keys.iter().zip(&values) {
            self.log_key(key, value);
        }
        Ok(values)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let rows = self.inner.scan(prefix).await?;
        self.log_rows(prefix, &rows);
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await?;
        self.log_rows(prefix, &page.0);
        Ok(page)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let outcome = self.inner.commit(batch.clone()).await?;
        self.log(RestartEvent::Commit(batch, outcome));
        Ok(outcome)
    }
}

/// One production pass over the object, through the real fenced control point.
async fn restart_pass(
    meta: &RestartMeta,
    d: &[MemDServer; 4],
    clock: &wyrd_testkit::ManualClock,
    arm: RestartArm,
) -> Reconciled {
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-restarted-resolve").await;
    let answer = match arm.pass {
        RestartPass::Repair => {
            let (topo, healthy) = healthy_view(arm.leaving, d);
            let ctx = ReconstructionContext {
                meta,
                fleet: &healthy,
                topology: &topo,
                unreachable: &[],
                clock,
                staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
                operator_fleet_size: healthy.len(),
                tombstone: wyrd_custodian::Tombstone::Retain,
            };
            let (now, repair) = (RESTART_NOW, Some(&ctx));
            reconcile_step(&zone, &custodian, None, None, repair, None, None, now).await
        }
        RestartPass::Drain => {
            let topo = four_domains();
            let fleet: Vec<(DServerId, &dyn ChunkStore)> = (0u64..4)
                .map(|id| (id, &d[id as usize] as &dyn ChunkStore))
                .collect();
            let ctx = wyrd_custodian::RebalanceContext {
                meta,
                fleet: &fleet,
                topology: &topo,
                clock,
                write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
            };
            let (now, drain) = (RESTART_NOW, Some(&ctx));
            reconcile_step(&zone, &custodian, None, None, None, drain, None, now).await
        }
    };
    answer.expect("an object replaced under the pass is never an error that ends it")
}

/// The root one pass's resolve answered from, and whether it got there by restarting: read off the
/// pass's own `events`. The resolve is the run of root and `seg:` page reads that begins with the
/// pass's scan of the objects. It answers from the last root it read, since a segmented version is
/// answered only once a re-read finds the root unchanged, and a flat one is its root.
fn restart_resolve(events: &[RestartEvent], old: &RestartVersion) -> (Bytes, bool) {
    let resolve: Vec<&RestartEvent> = events
        .iter()
        .filter(|event| event.is_the_pass())
        .skip_while(|event| !matches!(event, RestartEvent::Root(_)))
        .take_while(|event| matches!(event, RestartEvent::Root(_) | RestartEvent::SegmentPage(_)))
        .collect();
    let Some(RestartEvent::Root(Some(answered))) = resolve.last() else {
        panic!("a resolve ends on the live root it answers from: {resolve:?}");
    };
    let scanned_old = matches!(resolve[0], RestartEvent::Root(Some(root)) if *root == old.root);
    let read_an_old_page = resolve.iter().any(|event| {
        matches!(event, RestartEvent::SegmentPage(prefix)
            if old.segments[0].0.starts_with(prefix))
    });
    let restarted = scanned_old && read_an_old_page && *answered != old.root;
    (answered.clone(), restarted)
}

/// Where in `events` the move of a pass whose resolve answered from `from` landed, if it did.
/// Every commit of the pass that rewrites a placement, landed or lost, must require exactly the
/// root of `from` and rewrite exactly the one record of `from` that holds the chunk. So a pass that
/// answered from the new version writes neither the old root nor an old `seg:` record.
fn restart_move(events: &[RestartEvent], from: &RestartVersion, context: &str) -> Option<usize> {
    let mut landed = None;
    for (at, event) in events.iter().enumerate() {
        let RestartEvent::Commit(batch, outcome) = event else {
            continue;
        };
        if !rewrites_placement(batch) {
            continue;
        }
        assert_eq!(
            root_pins(batch),
            [Some(from.root.clone())],
            "a move requires exactly the root its resolve answered from ({context})"
        );
        assert_eq!(
            batch
                .puts
                .iter()
                .filter(|(key, _)| holds_placement(key))
                .collect::<Vec<_>>(),
            [&from.moved],
            "a move rewrites the chunk's record in the version its resolve answered from, and no \
             other ({context})"
        );
        if *outcome == CommitOutcome::Committed {
            assert_eq!(
                landed, None,
                "one pass moved the fragment twice ({context})"
            );
            landed = Some(at);
        }
    }
    landed
}

/// One run: a production pass over the object while the writer replaces it, and a second pass if
/// the first one's move lost. Asserts the whole property and returns which side of the writer's
/// landing the first pass fell on.
async fn a_move_races_a_replacement(arm: RestartArm) -> RestartOutcome {
    let clock = wyrd_testkit::ManualClock::new(RESTART_NOW);
    let d = servers_on(&clock);
    let meta = Arc::new(RestartMeta::default());
    let root_key = metadata::inode_key(INODE);

    // The chunk itself, by the real write path, and then the old version by hand (this build ships
    // no producer of segmented maps). Server 3's domain is the only one free for the fragment, so
    // the move's answer is known up front.
    write_rs_2_1(&*meta, &fleet_of(&d)).await;
    for (sibling, bytes) in [RESTART_OLD_SIBLING, RESTART_NEW_SIBLING] {
        d[3].put_fragment(frag_of(sibling), Bytes::from_static(bytes), None)
            .await
            .unwrap();
    }
    let chunk = read_inode(&*meta).await.chunk_map.as_flat().unwrap()[0].clone();
    let mut moved = chunk.clone();
    moved.placement[usize::from(arm.leaving)] = 3;
    let version = |shape, nonce, version, sibling| {
        RestartVersion::new(shape, nonce, version, sibling, &chunk, &moved)
    };
    let old = version(
        RestartShape::Segmented,
        RESTART_OLD_NONCE,
        2,
        RESTART_OLD_SIBLING,
    );
    let new = version(arm.successor, RESTART_NEW_NONCE, 3, RESTART_NEW_SIBLING);
    let seeded = meta.commit(old.publish(WriteBatch::new())).await.unwrap();
    assert_eq!(seeded, CommitOutcome::Committed);
    let leaving = frag(arm.leaving);
    match arm.pass {
        RestartPass::Repair => {
            let lost = &d[usize::from(arm.leaving)];
            lost.delete_fragment(leaving).await.unwrap();
            repair::enqueue_repair(&*meta, CHUNK, "health")
                .await
                .unwrap();
        }
        RestartPass::Drain => wyrd_custodian::desired_state::set_lifecycle(
            &*meta,
            u64::from(arm.leaving),
            wyrd_custodian::desired_state::DServerLifecycle::Draining,
        )
        .await
        .unwrap(),
    }
    // The run starts here: what the fixture wrote above is not the race.
    meta.log.lock().unwrap().clear();

    // The writer: the new version, on condition that the root is still the old one. Nobody else
    // changes the root before it does, so a commit it loses lost to a lock, which the run checks
    // below, and it sends the same one again.
    let mut replace = new.publish(WriteBatch::new().require(root_key.clone(), old.root.clone()));
    if let Some(index) = arm.reclaimed {
        replace = replace.delete(old.segments[index].0.clone());
    }
    let writer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if arm.step > 0 {
                madsim::time::sleep(Duration::from_micros(u64::from(arm.step) * 500)).await;
            }
            for _ in 0..RESTART_WRITER_TRIES {
                if meta.supersede(replace.clone()).await == CommitOutcome::Committed {
                    return;
                }
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("the writer never landed ({arm:?})");
        }
    });

    madsim::time::sleep(Duration::from_millis(RESTART_LEAD_MILLIS)).await;
    let answer = restart_pass(&meta, &d, &clock, arm).await;
    let ended = meta.events().len();
    writer.await.expect("the writer ran to completion");
    let events = meta.events();
    let pass = &events[..ended];

    let context = format!("{arm:?}");
    let replaced = events
        .iter()
        .position(|event| {
            matches!(
                event,
                RestartEvent::WriterAnswered(CommitOutcome::Committed)
            )
        })
        .expect("the writer ran until it landed");
    let sent = events[..replaced]
        .iter()
        .rposition(|event| matches!(event, RestartEvent::WriterSent))
        .expect("a commit is sent before it lands");
    // The writer's precondition is the root alone, and no move changes a segmented version's root.
    // So it lands, and loses only while a commit of the pass that requires that root holds its lock.
    for (at, event) in events.iter().enumerate() {
        if matches!(event, RestartEvent::WriterAnswered(CommitOutcome::Conflict)) {
            let holder = events[at..].iter().find(|event| event.is_the_pass());
            assert!(
                holder.is_some_and(|held| held.pins(&old.root, CommitOutcome::Committed)),
                "the writer lost with the root it requires still in place and unlocked ({context})"
            );
        }
    }

    let (answered, restarted) = restart_resolve(pass, &old);
    let from_new = answered == new.root;
    assert!(
        from_new || answered == old.root,
        "the resolve answered from neither version ({context})"
    );
    let from = if from_new { &new } else { &old };
    let landed = restart_move(pass, from, &context);
    let outcome = if from_new {
        assert!(
            landed.is_some(),
            "the resolve answered from the new version, so the move lands on it in this pass; the \
             pass answered {answer:?} (restarted: {restarted}, {context})"
        );
        RestartOutcome::MovedNew { restarted }
    } else if let Some(landed) = landed {
        assert!(
            landed < replaced,
            "a move planned on the old version landed after it was replaced ({context})"
        );
        RestartOutcome::MovedOld
    } else {
        // The writer is what the move lost to: it was already in flight when the pass met the first
        // sign of it, a commit refused or the new root.
        let lost = pass
            .iter()
            .position(|event| match event {
                RestartEvent::Commit(_, outcome) => *outcome == CommitOutcome::Conflict,
                RestartEvent::Root(root) => root.as_ref() == Some(&new.root),
                _ => false,
            })
            .unwrap_or_else(|| panic!("the move neither landed nor lost ({context})"));
        assert!(
            sent < lost,
            "the move lost before the writer had sent anything ({context})"
        );
        RestartOutcome::Lost
    };

    // Every record that holds a placement, once `moved` is the version the fragment was moved on:
    // the new version's root and `seg:` records and whichever of the old version's `seg:` records
    // the writer left, each as it was published but for the one the move rewrote.
    let expected = |moved: Option<&RestartVersion>| {
        let mut records: BTreeMap<Vec<u8>, Bytes> =
            old.segments.iter().chain(&new.segments).cloned().collect();
        records.insert(root_key.clone(), new.root.clone());
        records.extend(moved.map(|version| version.moved.clone()));
        if let Some(index) = arm.reclaimed {
            records.remove(&old.segments[index].0);
        }
        records
    };
    let moved_on = match outcome {
        RestartOutcome::MovedNew { .. } => Some(&new),
        RestartOutcome::MovedOld => Some(&old),
        RestartOutcome::Lost => None,
    };
    assert_eq!(
        meta.placements().await,
        expected(moved_on),
        "{outcome:?}: the placements are not the ones that move leaves ({context})"
    );
    let certified = match outcome {
        RestartOutcome::Lost => Reconciled::Blocked,
        _ => Reconciled::Changed,
    };
    assert_eq!(
        answer, certified,
        "{outcome:?}: the pass's answer ({context})"
    );
    let owed = arm.pass == RestartPass::Repair && outcome == RestartOutcome::Lost;
    assert_eq!(
        queued(&meta.inner, CHUNK).await,
        owed,
        "{outcome:?}: a repair is owed until it lands, and no longer ({context})"
    );

    if outcome == RestartOutcome::Lost {
        let start = meta.events().len();
        let answer = restart_pass(&meta, &d, &clock, arm).await;
        let events = meta.events();
        let pass = &events[start..];
        assert_eq!(
            restart_resolve(pass, &old),
            (new.root.clone(), false),
            "the next pass reads the new version ({context})"
        );
        let landed = restart_move(pass, &new, &context);
        assert!(
            landed.is_some() && answer == Reconciled::Changed,
            "one more pass makes the move that lost; it answered {answer:?} ({context})"
        );
        assert_eq!(
            meta.placements().await,
            expected(Some(&new)),
            "the next pass moves the fragment on the new version and changes nothing else \
             ({context})"
        );
        assert!(
            !queued(&meta.inner, CHUNK).await,
            "the repair that landed is still owed ({context})"
        );
    }

    // However the race went, the fragment was moved by now: a placement on server 3 landed, and
    // still stands unless the writer deleted the old version's record that held it.
    let there = d[3].get_fragment(leaving).await.unwrap();
    let scheme = EcScheme::ReedSolomon {
        k: K as u8,
        m: M as u8,
    };
    assert!(
        there.is_some_and(|bytes| repair::fragment_intact(&bytes, leaving, scheme)),
        "{outcome:?}: the move landed on server 3, which does not hold the fragment intact \
         ({context})"
    );
    outcome
}

/// The campaign leg: the seed picks the pass, the new version's shape, what the writer deletes, the
/// server the fragment leaves and when the writer lands, so the sweep covers the schedule space
/// around the whole pass.
async fn prop_a_move_lands_on_the_version_its_resolve_answered_from(rng: &mut ChaCha8Rng) {
    let pass = if rng.next_u32().is_multiple_of(2) {
        RestartPass::Repair
    } else {
        RestartPass::Drain
    };
    let successor = if rng.next_u32().is_multiple_of(2) {
        RestartShape::Flat
    } else {
        RestartShape::Segmented
    };
    let reclaimed = match rng.next_u32() % 4 {
        0 => Some(0),
        1 => Some(RESTART_CHUNK_SEGMENT),
        _ => None,
    };
    a_move_races_a_replacement(RestartArm {
        pass,
        successor,
        reclaimed,
        leaving: (rng.next_u32() as usize % N) as u16,
        step: rng.next_u32() % (RESTART_SPAN + 1),
    })
    .await;
}

/// **The restart is genuinely REACHED.** Walks the writer's landing across the whole span for each
/// pass and each shape of the new version, with the old version's `seg:` records left and with the
/// moved chunk's deleted, asserting the full property at every point. Each walk must then have had a
/// run whose resolve restarted and whose move landed, one whose move lost, and one on either side of
/// them: the writer done before the pass's scan, and the move done before the writer. Without it, a
/// span that drifted off the resolve would leave the property green with its one new schedule never
/// run.
async fn prop_a_move_over_a_restarted_resolve_reaches_every_landing() {
    for pass in [RestartPass::Repair, RestartPass::Drain] {
        for successor in [RestartShape::Flat, RestartShape::Segmented] {
            for reclaimed in [None, Some(RESTART_CHUNK_SEGMENT)] {
                let mut seen: Vec<(u32, RestartOutcome)> = Vec::new();
                for step in 0..=RESTART_SPAN {
                    let outcome = a_move_races_a_replacement(RestartArm {
                        pass,
                        successor,
                        reclaimed,
                        leaving: 1,
                        step,
                    })
                    .await;
                    seen.push((step, outcome));
                }
                for wanted in [
                    RestartOutcome::MovedNew { restarted: false },
                    RestartOutcome::MovedNew { restarted: true },
                    RestartOutcome::Lost,
                    RestartOutcome::MovedOld,
                ] {
                    assert!(
                        seen.iter().any(|&(_, outcome)| outcome == wanted),
                        "{pass:?} onto a {successor:?} version, `seg:` record deleted \
                         {reclaimed:?}: no landing in the span ended {wanted:?}: {seen:?}"
                    );
                }
            }
        }
    }
}

// ---- property 21: a committed move's per-move nonce replays under its seed (#1084) ----
//
// Every committed move's destination pre-mark carries a fresh per-move nonce (proposal 0016,
// `0016:1179-1189`; `wyrd_custodian::premark`): unique across moves, so no move's pre-mark can
// satisfy another's adoption once GC has deleted a key, yet drawn from a source the simulator
// seeds, so a madsim seed still replays to the same run (ADR-0009). `cargo xtask dst` sets
// `MADSIM_TEST_NUM` only, never `MADSIM_TEST_CHECK_DETERMINISM`, and no other property compares
// two runs of one seed, so nothing else would notice a nonce that does not replay. This one runs
// a fixed seed twice, each on a fresh thread with its own runtime — as madsim's own runner gives
// each seed a fresh thread, std's hash keys being per thread (the same shape as
// `run_pinned_race`, `tests/concurrency.rs`) — drives two committed repairs, each onto a fresh
// destination, through the real `reconcile_step` in the same simulated instant, and compares what
// each run committed. A nonce drawn from a process-global counter differs between the two runs;
// one drawn from the wall clock — which the simulator virtualises, so it replays — repeats
// between the two moves of one run.

/// The seed the nonce's replay test runs twice.
const PREMARK_REPLAY_SEED: u64 = 0x1084;

/// A store that records the `orphan:` puts of every batch that rewrites no placement record — a
/// move's destination pre-mark, which the adoption then deletes — in commit order. Instance state
/// only (never a `static`), so it lives inside the simulated world (ADR-0035), as
/// [`RecordingMeta`] does.
#[derive(Default)]
struct PremarkTap {
    inner: MemMeta,
    premarks: Mutex<Vec<(Vec<u8>, Bytes)>>,
}

#[async_trait]
impl MetadataStore for PremarkTap {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let premarks: Vec<(Vec<u8>, Bytes)> = if rewrites_placement(&batch) {
            Vec::new()
        } else {
            batch
                .puts
                .iter()
                .filter(|(key, _)| key.starts_with(b"orphan:"))
                .cloned()
                .collect()
        };
        let outcome = self.inner.commit(batch).await?;
        if outcome == CommitOutcome::Committed {
            self.premarks.lock().unwrap().extend(premarks);
        }
        Ok(outcome)
    }
}

/// What one run of the replay committed: the pre-marks, each pass's verdict, and the chunk's
/// placement after them.
type ReplayRun = (Vec<(Vec<u8>, Bytes)>, Vec<Reconciled>, Vec<DServerId>);

/// One run at `seed`, on a fresh thread with its own runtime, its clock never moved: server 1
/// loses its fragment of the RS(2,1) chunk and a reconstruction pass rebuilds it onto server 3;
/// then server 2 loses its fragment and a second pass rebuilds it onto server 1 — each a fresh
/// destination, each move through the real fenced control point.
fn premark_replay_run(seed: u64) -> ReplayRun {
    std::thread::spawn(move || {
        let runtime =
            madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.block_on(async {
            let meta = PremarkTap::default();
            let pass_clock = wyrd_testkit::ManualClock::new(500);
            let d = servers_on(&pass_clock);
            let fleet = fleet_of(&d);
            write_rs_2_1(&meta, &fleet).await;
            let coord = MemCoordination::new();
            let (zone, custodian) = elect(&coord, "zone-premark-replay").await;
            let mut verdicts = Vec::new();
            // Fragment `i` lives on server `i`; each pass sees the fleet without the server that
            // lost its fragment, so the one free domain is a server holding none of the chunk.
            for lost in [1_u16, 2] {
                d[usize::from(lost)]
                    .delete_fragment(frag(lost))
                    .await
                    .unwrap();
                repair::enqueue_repair(&meta, CHUNK, "health")
                    .await
                    .unwrap();
                let (topo, healthy) = healthy_view(lost, &d);
                let ctx = ReconstructionContext {
                    meta: &meta,
                    fleet: &healthy,
                    topology: &topo,
                    unreachable: &[],
                    clock: &pass_clock,
                    staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
                    operator_fleet_size: healthy.len(),
                    tombstone: wyrd_custodian::Tombstone::Retain,
                };
                let verdict =
                    reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, 500)
                        .await
                        .unwrap();
                verdicts.push(verdict);
            }
            let placement = read_inode(&meta).await.chunk_map.as_flat().unwrap()[0]
                .placement
                .clone();
            let premarks = meta.premarks.lock().unwrap().clone();
            (premarks, verdicts, placement)
        })
    })
    .join()
    .expect("the replay run panicked")
}

/// **Property 21 (#1084).** One seed, run twice, commits the same pre-marks — their nonces
/// included — reaches the same verdicts and leaves the same placement; and within one run, two
/// moves of the chunk pre-marked in the same instant carry different identities.
#[test]
fn a_committed_moves_pre_mark_nonce_replays_under_its_seed() {
    wyrd_dst::install_dst_barrier();
    let first = premark_replay_run(PREMARK_REPLAY_SEED);
    let (premarks, verdicts, placement) = &first;
    assert_eq!(
        verdicts,
        &vec![Reconciled::Changed, Reconciled::Changed],
        "both repairs landed"
    );
    assert_eq!(
        placement,
        &vec![0, 3, 1],
        "each fragment rebuilt onto a fresh destination"
    );
    let [(first_key, first_value), (second_key, second_value)] = premarks.as_slice() else {
        panic!("one pre-mark per move, on its one destination: {premarks:?}");
    };
    assert_eq!(
        first_key,
        &metadata::orphan_key(3, frag(1)),
        "the first move's"
    );
    assert_eq!(
        second_key,
        &metadata::orphan_key(1, frag(2)),
        "the second move's"
    );
    let prefix = format!("repoint:{}:", chunk_hex(CHUNK));
    let mut events = Vec::new();
    for value in [first_value, second_value] {
        let mark = metadata::decode_orphan_mark(value).expect("one of the three shapes");
        assert!(
            mark.event().is_some_and(|event| event.starts_with(&prefix))
                && mark.orphaned_at_millis() == 500
                && !mark.is_reclaiming(),
            "a move's own pre-mark, stamped at the one instant: {mark:?}"
        );
        events.push(mark.event().map(str::to_owned));
    }
    assert_ne!(
        events[0], events[1],
        "two moves pre-marked in one instant carry the same identity"
    );

    let second = premark_replay_run(PREMARK_REPLAY_SEED);
    assert_eq!(
        first, second,
        "a madsim seed no longer replays: the committed move's pre-mark nonce is drawn from a \
         source the simulator does not seed"
    );
}

// ---- property: the retirement drain's re-stamp racing GC's swap to `reclaiming` (#1062) ----
//
// The `retire:bytes:` drain replaces a mark of another event under an exact-value precondition
// (arm b, `0016:1220-1226`); GC moves a mark past its grace to `reclaiming` under the same kind of
// precondition, from the same stamped bytes (`0016:1312-1320`). At a position no record the drain
// keeps names — a `{chunks}` obligation's, whose installing batch removed the naming record — both
// can act on one stale mark. Exactly one commit wins. When GC's wins, the drain's re-read finds
// `reclaiming` and leaves it byte-identical (arm 0) instead of re-stamping it, and GC destroys the
// fragment and ends the `reclaiming` mark itself. How it ends it depends on whose stamp the stale
// mark carried (#1100), so every run is made over both shapes ([`RaceStale`]):
//
// - a mark with an event — here GC's own observed mark, a stamp a pass read — has its key deleted
//   blind, so a value the drain wrote over `reclaiming` would vanish with it; the drain then marks
//   the position afresh (arm c) and empties the obligation;
// - a legacy mark, whose stamp its writer read before its commit applied, has its key kept: GC
//   replaces the `reclaiming` mark, under its exact bytes, with an observed mark stamped with the
//   pass's reading. A value the drain wrote over `reclaiming` would make that replacement lose.
//   The drain then finds an ordinary mark of another event and re-stamps it under its exact bytes
//   (arm b), and empties the obligation.
//
// The race is made real, not hoped for: each writer's first commit built from the stale mark waits
// at a rendezvous until the other's has arrived, so both are in flight against the same stale
// bytes, and the seed's lag says which starts first — or neither, the scheduler breaking the tie —
// over the simulated-TiKV model, whose every call spans a madsim hop. When GC's swap wins, the
// commit that ends its `reclaiming` mark — the blind key delete, or the replacement by an observed
// mark — waits (bounded) for the drain's re-read, so the window between the swap and that commit
// — the one arm (0) exists for — is the one every GC-wins run exercises.

const RACE_UPLOAD: &str = "10621062106210621062106210621062";
const RACE_ATTEMPT: &str = "a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7";
const RACE_CHUNK: ChunkId = 0x1062;
/// Whose stamp the stale mark both writers act on carries. Stamped at 0 either way, its grace long
/// elapsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RaceStale {
    /// A legacy mark: its writer's stamp. GC ends the `reclaiming` mark it makes of it by
    /// replacing it with an observed mark (#1100).
    Legacy,
    /// GC's observed mark: a pass's own reading. GC ends the `reclaiming` mark it makes of it by
    /// deleting the key blind.
    Observed,
}

impl RaceStale {
    /// The stale mark as stored.
    fn bytes(self) -> Bytes {
        match self {
            RaceStale::Legacy => Bytes::from_static(b"0"),
            RaceStale::Observed => observed_mark_at(0),
        }
    }

    /// The stale mark in GC's terminal shape: what its winning swap puts.
    fn reclaiming(self) -> Bytes {
        let mark = metadata::decode_orphan_mark(&self.bytes()).expect("a readable mark");
        metadata::encode_orphan_mark(&mark.into_reclaiming())
    }
}
const RACE_GRACE: u64 = 50;
const RACE_NOW: u64 = 10_000;
/// How far apart, in simulated milliseconds, the two stale-value commits may start: the seed draws
/// the drain's start relative to GC's from `-RACE_LAG_SPAN..=RACE_LAG_SPAN`. One begin hop is 1 ms,
/// so a lag of 1 or more lets the earlier commit decide before the later one checks its
/// precondition; 0 starts both in one tick.
const RACE_LAG_SPAN: i64 = 2;
/// How long a stale-value commit waits at the rendezvous for the other writer's, and the commit
/// that ends GC's `reclaiming` mark for the drain's re-read, before going on alone — a bound, so a run whose race never forms
/// fails its assertions instead of hanging.
const RACE_WAIT_MILLIS: u64 = 200;
const RACE_MAX_PASSES: usize = 32;

fn race_key() -> Vec<u8> {
    let token = RetireToken::Session {
        upload_id: UploadId::new(RACE_UPLOAD).unwrap(),
        epoch: 0,
        part: Some((
            PartNumber::new(1).unwrap(),
            wyrd_core::multipart::AttemptId::new(RACE_ATTEMPT).unwrap(),
        )),
    };
    wyrd_core::multipart::retire_key(RetireMode::Bytes, &token)
}

fn race_position() -> Vec<u8> {
    metadata::orphan_key(1, frag_of(RACE_CHUNK))
}

/// One observation at the store seam, in the order the simulation produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum RaceEvent {
    /// A batch preconditioned on the raced position was answered: whether it is the drain's (it
    /// is preconditioned on the obligation too), what it required the position to hold, what it
    /// put there, and the outcome.
    Commit {
        drain: bool,
        expected: Option<Bytes>,
        put: Option<Bytes>,
        outcome: CommitOutcome,
    },
    /// A keyed read of the position returned the `reclaiming` mark. Only the drain reads a mark
    /// by its key here; GC reads the ledger in pages.
    ReadReclaiming,
    /// A batch with no precondition on the position deleted its key, and committed: GC's blind key
    /// delete after it destroyed a fragment whose mark carried an event.
    KeyDeleted,
}

type RaceLog = Arc<Mutex<Vec<RaceEvent>>>;

/// Who has reached the rendezvous, and when the commits waiting there go.
#[derive(Default)]
struct Rendezvous {
    drain: bool,
    gc: bool,
    release: Option<madsim::time::Instant>,
}

/// A recording tap over the simulated-TiKV store, with the rendezvous and the wait of the commit
/// that ends GC's `reclaiming` mark above. Instance state only (ADR-0035).
struct RaceMeta {
    inner: SimTikvMetadataStore,
    log: RaceLog,
    /// The shape of the stale mark this run races over.
    stale: RaceStale,
    /// How many milliseconds after GC's stale-value commit the drain's starts (negative: before).
    lag: i64,
    rendezvous: Mutex<Rendezvous>,
}

impl RaceMeta {
    /// Hold a writer's first commit built from the stale mark until the other writer's has arrived
    /// too, then start it at the shared release instant, offset by the lag for the later of the
    /// two. A writer's later stale-value commits (GC's retry of a lost swap alone) go straight
    /// through.
    async fn meet(&self, drain: bool) {
        {
            let mut met = self.rendezvous.lock().unwrap();
            let seat = if drain { &mut met.drain } else { &mut met.gc };
            if std::mem::replace(seat, true) {
                return;
            }
            if met.drain && met.gc {
                // The simulation's clock (madsim virtualises `Instant`), the one every hop and
                // sleep of this run reads; far enough ahead that the writer polling for it sees it
                // before it passes.
                met.release = Some(madsim::time::Instant::now() + Duration::from_millis(2));
            }
        }
        let late = u64::try_from(if drain { self.lag } else { -self.lag }).unwrap_or(0);
        for _ in 0..RACE_WAIT_MILLIS {
            let release = self.rendezvous.lock().unwrap().release;
            if let Some(release) = release {
                madsim::time::sleep_until(release + Duration::from_millis(late)).await;
                return;
            }
            madsim::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Hold the commit that ends GC's `reclaiming` mark — its blind delete of the position's key,
    /// or its replacement of the mark by an observed one — until the drain has read the
    /// `reclaiming` mark there, within the bound.
    async fn await_drain_read(&self) {
        for _ in 0..RACE_WAIT_MILLIS {
            if self
                .log
                .lock()
                .unwrap()
                .contains(&RaceEvent::ReadReclaiming)
            {
                return;
            }
            madsim::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

#[async_trait]
impl MetadataStore for RaceMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        if key == race_position() && value == Some(self.stale.reclaiming()) {
            self.log.lock().unwrap().push(RaceEvent::ReadReclaiming);
        }
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let position = race_position();
        let expected = batch
            .preconditions
            .iter()
            .find(|p| p.key == position)
            .map(|p| p.expected.clone());
        let put = batch
            .puts
            .iter()
            .find(|(key, _)| *key == position)
            .map(|(_, value)| value.clone());
        let drain = batch.preconditions.iter().any(|p| p.key == race_key());
        let blind_delete = expected.is_none() && batch.deletes.contains(&position);
        if expected == Some(Some(self.stale.bytes())) {
            self.meet(drain).await;
        }
        let ends_reclaiming = !drain && expected == Some(Some(self.stale.reclaiming()));
        if blind_delete || ends_reclaiming {
            self.await_drain_read().await;
        }
        let outcome = self.inner.commit(batch).await?;
        let mut log = self.log.lock().unwrap();
        if let Some(expected) = expected {
            log.push(RaceEvent::Commit {
                drain,
                expected,
                put,
                outcome,
            });
        } else if blind_delete && outcome == CommitOutcome::Committed {
            log.push(RaceEvent::KeyDeleted);
        }
        Ok(outcome)
    }
}

/// A D server whose listing and delete each span a simulated hop, so GC's swap, its fragment
/// delete and its key delete are three distinct instants a concurrent drain can land between.
struct SlowDServer<'a>(&'a MemDServer);

#[async_trait]
impl ChunkStore for SlowDServer<'_> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.0.put_fragment(id, fragment, deadline_millis).await
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.0.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        madsim::time::sleep(Duration::from_millis(1)).await;
        self.0.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        madsim::time::sleep(Duration::from_millis(2)).await;
        self.0.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// One run over a stale mark of shape `shape`: GC passes back to back while drain passes run from
/// the start until the obligation is gone, the drain's stale-value commit starting `lag`
/// milliseconds after GC's. Asserts the property and returns whether the drain's re-stamp won.
async fn drain_races_gc(shape: RaceStale, lag: i64) -> bool {
    let d = servers();
    let log: RaceLog = Arc::new(Mutex::new(Vec::new()));
    let meta = Arc::new(RaceMeta {
        inner: SimTikvMetadataStore::new(),
        log: Arc::clone(&log),
        stale: shape,
        lag,
        rendezvous: Mutex::new(Rendezvous::default()),
    });
    open_the_gate(&meta.inner).await;
    let frag = frag_of(RACE_CHUNK);
    d[1].put_fragment(frag, Bytes::from_static(b"retired"), None)
        .await
        .unwrap();
    let chunk = ChunkRef {
        id: RACE_CHUNK,
        scheme: EcScheme::None,
        len: 7,
        placement: vec![1],
    };
    let chunks = String::from_utf8(metadata::encode(&[chunk]).to_vec()).unwrap();
    let obligation = format!("{{\"chunks\":{chunks}}}");
    decode_retire_obligation(&race_key(), obligation.as_bytes()).expect("a valid obligation");
    let fixture = WriteBatch::new()
        .put(race_key(), Bytes::from(obligation))
        .put(race_position(), shape.bytes());
    assert_eq!(
        meta.inner.commit(fixture).await.unwrap(),
        CommitOutcome::Committed
    );

    let done = Arc::new(AtomicBool::new(false));
    let drainer = madsim::task::spawn({
        let meta = Arc::clone(&meta);
        let done = Arc::clone(&done);
        async move {
            let coord = MemCoordination::new();
            let (zone, custodian) = elect(&coord, "zone-retirement-race-drain").await;
            let clock = wyrd_testkit::ManualClock::new(RACE_NOW);
            let topo = Topology::default();
            for _ in 0..RACE_MAX_PASSES {
                if meta.inner.get(&race_key()).await.unwrap().is_none() {
                    break;
                }
                let ctx = ReconstructionContext {
                    meta: &*meta,
                    fleet: &[],
                    topology: &topo,
                    unreachable: &[],
                    clock: &clock,
                    staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
                    operator_fleet_size: 0,
                    tombstone: wyrd_custodian::Tombstone::Retain,
                };
                let pass = reconcile_step(
                    &zone,
                    &custodian,
                    None,
                    None,
                    Some(&ctx),
                    None,
                    None,
                    RACE_NOW,
                );
                assert!(pass.await.is_ok(), "a drain pass failed (lag {lag} ms)");
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            done.store(true, Ordering::Relaxed);
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-retirement-race-gc").await;
    let slow: Vec<SlowDServer<'_>> = d.iter().map(SlowDServer).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = slow
        .iter()
        .enumerate()
        .map(|(id, server)| (id as DServerId, server as &dyn ChunkStore))
        .collect();
    let mut passes = 0;
    // A failed GC pass is asserted after the race's own properties, which name the cause when a
    // write over `reclaiming` made it fail (the model refuses a blind delete that loses a lock).
    let mut failed = Vec::new();
    loop {
        // One more pass once the drain has finished, so a pass reads what it left.
        let finished = done.load(Ordering::Relaxed);
        let ctx = GcContext {
            meta: &*meta,
            fleet: &fleet,
            grace_window_millis: RACE_GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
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
            RACE_NOW,
        );
        passes += 1;
        if let Err(fault) = outcome.await {
            failed.push(format!("GC pass {passes}: {fault}"));
        }
        if finished {
            break;
        }
        assert!(
            passes < 4 * RACE_MAX_PASSES,
            "the drain never finished (lag {lag} ms)"
        );
    }
    drainer.await.expect("the drain ran to completion");
    let events = log.lock().unwrap().clone();
    let stale = shape.bytes();
    let reclaiming = shape.reclaiming();
    // What GC leaves in a legacy mark's key once the fragment is gone: its observed mark, stamped
    // with the reclaiming pass's reading (#1100).
    let observed = observed_mark_at(RACE_NOW);
    let attempt = |drain: bool| {
        events.iter().position(|event| match event {
            RaceEvent::Commit {
                drain: by,
                expected: Some(expected),
                ..
            } => *by == drain && *expected == stale,
            _ => false,
        })
    };
    let outcome_at = |at: usize| match &events[at] {
        RaceEvent::Commit { outcome, .. } => *outcome,
        other => unreachable!("{other:?}"),
    };

    // A WITNESSED RACE: both writers committed a batch built from the stale mark, exactly one of
    // the two committed, and the other lost its precondition.
    let (Some(restamp), Some(swap)) = (attempt(true), attempt(false)) else {
        panic!("both writers must commit from the stale mark (lag {lag} ms): {events:?}");
    };
    let restamp_won = outcome_at(restamp) == CommitOutcome::Committed;
    let swap_won = outcome_at(swap) == CommitOutcome::Committed;
    assert!(
        restamp_won != swap_won,
        "exactly one of the re-stamp and the swap commits over the stale mark (lag {lag} ms): \
         {events:?}"
    );
    let loser = if restamp_won { swap } else { restamp };
    assert_eq!(outcome_at(loser), CommitOutcome::Conflict, "{events:?}");
    let stale_landed = events
        .iter()
        .filter(|event| {
            matches!(event, RaceEvent::Commit {
                expected: Some(e),
                outcome: CommitOutcome::Committed,
                ..
            } if *e == stale)
        })
        .count();
    assert_eq!(
        stale_landed, 1,
        "one commit over the stale bytes, ever: {events:?}"
    );
    if lag != 0 {
        // A lag of a begin hop or more decides the order: the earlier commit wins.
        assert_eq!(
            restamp_won,
            lag < 0,
            "the earlier commit wins (lag {lag} ms): {events:?}"
        );
    }
    // NO WRITE OVER `reclaiming` BUT GC'S OWN: the drain's re-read leaves GC's terminal value
    // byte-identical, never re-stamps it as arm (b). The one batch ever built from it is the one
    // GC ends a legacy mark's reclaim with — the observed mark, once, committed — and under a
    // mark that carries an event there is none at all: that key is deleted blind.
    let over_reclaiming: Vec<&RaceEvent> = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                RaceEvent::Commit { expected: Some(expected), .. } if *expected == reclaiming
            )
        })
        .collect();
    let gc_observes = RaceEvent::Commit {
        drain: false,
        expected: Some(reclaiming.clone()),
        put: Some(observed.clone()),
        outcome: CommitOutcome::Committed,
    };
    let owed: &[&RaceEvent] = if swap_won && shape == RaceStale::Legacy {
        &[&gc_observes]
    } else {
        &[]
    };
    assert_eq!(
        over_reclaiming, owed,
        "a batch other than GC's own replacement re-stamped GC's `reclaiming` mark ({shape:?}, \
         lag {lag} ms): {events:?}"
    );
    assert!(
        failed.is_empty(),
        "a GC pass failed (lag {lag} ms): {failed:?}"
    );
    if swap_won {
        // GC won: the drain's conflict-triggered re-read met `reclaiming` after the swap and
        // before GC ended that mark, and every drain write to the position after that is built
        // from what GC left there — nothing under a mark with an event (arm c), the observed mark
        // under a legacy one (arm b, on an ordinary mark of another event).
        let read = events
            .iter()
            .position(|event| *event == RaceEvent::ReadReclaiming)
            .unwrap_or_else(|| {
                panic!("the drain never re-read `reclaiming` (lag {lag}): {events:?}")
            });
        let (ended, left) = match shape {
            RaceStale::Observed => (RaceEvent::KeyDeleted, None),
            RaceStale::Legacy => (gc_observes.clone(), Some(observed.clone())),
        };
        let ended = events
            .iter()
            .position(|event| *event == ended)
            .unwrap_or_else(|| {
                panic!("GC never ended its `reclaiming` mark ({shape:?}, lag {lag}): {events:?}")
            });
        assert!(
            swap < read && restamp < read && read < ended,
            "the drain's re-read met `reclaiming` between the swap and the commit that ended it \
             ({shape:?}, lag {lag}): {events:?}"
        );
        assert_eq!(
            events.contains(&RaceEvent::KeyDeleted),
            shape == RaceStale::Observed,
            "the key is deleted under a mark with an event and kept under a legacy one \
             ({shape:?}, lag {lag}): {events:?}"
        );
        for event in &events[restamp + 1..] {
            if let RaceEvent::Commit {
                drain: true,
                expected,
                ..
            } = event
            {
                assert_eq!(
                    *expected, left,
                    "after GC's swap the drain wrote over something other than what GC left \
                     ({shape:?}, lag {lag} ms): {events:?}"
                );
            }
        }
        assert!(
            d[1].get_fragment(frag).await.unwrap().is_none(),
            "GC won and did not reclaim"
        );
    } else {
        assert!(
            !events.contains(&RaceEvent::KeyDeleted),
            "the drain won and GC deleted its key: {events:?}"
        );
        assert!(
            d[1].get_fragment(frag).await.unwrap().is_some(),
            "the drain won, its fresh mark inside grace, and the fragment was reclaimed: \
             {events:?}"
        );
    }
    // THE OBLIGATION DRAINS TO EMPTY, and the position carries its event's fresh mark.
    assert!(
        meta.inner.get(&race_key()).await.unwrap().is_none(),
        "the obligation did not drain (lag {lag} ms): {events:?}"
    );
    let mark = meta.inner.get(&race_position()).await.unwrap();
    let mark = metadata::decode_orphan_mark(&mark.expect("the position is marked")).unwrap();
    let event = race_key()[b"retire:bytes:".len()..].to_vec();
    assert_eq!(mark.event().map(str::as_bytes), Some(event.as_slice()));
    assert!(!mark.is_reclaiming());
    restamp_won
}

/// The campaign leg: the seed draws the lag between the two stale-value commits, so the seeds
/// sweep which one starts first and the tie the scheduler breaks. Each lag is run over both shapes
/// of stale mark.
async fn prop_retirement_restamp_races_gc_swap(rng: &mut ChaCha8Rng) {
    let span = 2 * RACE_LAG_SPAN + 1;
    let lag = i64::from(rng.next_u32()) % span - RACE_LAG_SPAN;
    for shape in [RaceStale::Legacy, RaceStale::Observed] {
        drain_races_gc(shape, lag).await;
    }
}

/// **Both winners are genuinely REACHED, over each shape of stale mark.** Walks the lag across the
/// whole span, asserting the property — a witnessed race, one winner, no write over `reclaiming`
/// but GC's own, the obligation drained — at every point, then asserts that the drain's re-stamp
/// won in some run and GC's swap in another.
async fn prop_retirement_restamp_reaches_both_winners() {
    for shape in [RaceStale::Legacy, RaceStale::Observed] {
        let (mut restamp, mut swap) = (false, false);
        for lag in -RACE_LAG_SPAN..=RACE_LAG_SPAN {
            let won = drain_races_gc(shape, lag).await;
            restamp |= won;
            swap |= !won;
        }
        assert!(
            restamp,
            "{shape:?}: no lag in ±{RACE_LAG_SPAN} ms let the drain's re-stamp win"
        );
        assert!(
            swap,
            "{shape:?}: no lag in ±{RACE_LAG_SPAN} ms let GC's swap win"
        );
    }
}

// ---- property 22: GC's reclaim on an expired lease races a batch that pins the lease (#557) ----
//
// A write publishes its object, and extends its leases, only in a batch that requires each
// `pending:` entry to hold the bytes it read. GC reclaims a chunk on the same entry's expiry, by
// its own clock. At the expiry boundary the two clocks can disagree — here the pass's reads the
// expiry itself, and the writer's less (`LEASE_WRITER_CLOCKS`) — so both sides act on one lease, and
// at most one may have its way: GC revokes the entry before it reads what it judges the chunk by and
// before it deletes a byte, so a batch that lands first keeps its bytes and one that comes later is
// refused.
//
// The per-pass legs in `crates/custodian/tests/gc_expired_lease_race.rs` land the writer at
// scripted points. Here it is a concurrent task over the simulated-TiKV model — a read and a
// two-hop commit, whose locks GC's own commit can meet — against passes whose every store and
// D-server call spans a hop, landing where the seed puts it.

/// The contested chunk: RS(2,1), fragment `i` on server `i`.
const LEASE_CHUNK: ChunkId = 0x5570;
/// A crashed write's fragment on server 3, its lease expired too: every run reclaims it, so no run
/// passes on a GC that reclaims nothing.
const LEASE_STRAY: ChunkId = 0x5571;
const LEASE_INODE: InodeId = 9;
const LEASE_OBJECT: &str = "leased";
/// Both leases' expiry, and the instant every pass runs at.
const LEASE_EXPIRY: u64 = 1_000;
/// What the writer's clock reads: one millisecond less, or zero, where the CLI's is fixed
/// (`crates/server/src/cli.rs:109`) and to which an entry holding any expiry but zero is live.
const LEASE_WRITER_CLOCKS: [u64; 2] = [LEASE_EXPIRY - 1, 0];
/// How far into the run the writer is drawn, in simulated milliseconds. A pass here takes about 24:
/// a hop for each of its reads (the orphan-identity marker, the leases, the sessions, the inodes,
/// the obligations, the cursor, the ledger), two for each of its two commits, a hop for each of
/// four listings and two for each of four deletes. The writer itself takes three. So this spans
/// "before the pass reads the lease" through "after the whole pass", and the coverage leg proves
/// the landings between are reached.
const LEASE_SPAN: u32 = 30;
/// The most GC passes one run makes before it gives up on the writer finishing.
const LEASE_MAX_PASSES: usize = 16;

/// The batch that pins the contested lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeasePin {
    /// The lease-conditional commit that publishes the chunk (`metadata::create_leased`).
    Commit,
    /// The renewal that extends the lease (`metadata::renew_pending`).
    Renewal,
}

/// The passes' handle on the store: every call forwarded, noting when a read of the leases was
/// answered. Instance state only (ADR-0035).
struct LeaseTap {
    inner: Arc<SimTikvMetadataStore>,
    leases_read: Arc<AtomicBool>,
}

#[async_trait]
impl MetadataStore for LeaseTap {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let items = self.inner.scan(prefix).await?;
        if prefix == b"pending:" {
            self.leases_read.store(true, Ordering::Relaxed);
        }
        Ok(items)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// How one run's race went, as the writer met it the instant it was answered.
#[derive(Clone, Copy, Debug)]
struct LeaseRace {
    outcome: CommitOutcome,
    /// A pass had already read the lease as expired.
    lease_read: bool,
    /// How many of the contested chunk's fragments were on disk.
    on_disk: usize,
}

fn leased_fragments_on_disk(d: &[MemDServer; 4]) -> usize {
    let holds = |server: &&MemDServer| {
        let frags = server.frags.lock().unwrap();
        frags.keys().any(|frag| frag.chunk == LEASE_CHUNK)
    };
    d.iter().filter(holds).count()
}

/// One run: GC passes back to back at the expiry while the writer, whose clock reads `now`, acts
/// `delay_millis` into it. Asserts that the writer is answered `Committed` only over a whole chunk,
/// and `Conflict` only over one GC goes on to reclaim, and returns how the race went.
async fn lease_reclaim_races_a_writer(pin: LeasePin, now: u64, delay_millis: u64) -> LeaseRace {
    let run = format!("{pin:?} by a clock at {now}, {delay_millis} ms in");
    let d = Arc::new(servers());
    let store = Arc::new(SimTikvMetadataStore::new());
    let expired = PendingEntry {
        lease_expiry_millis: LEASE_EXPIRY,
        owner: None,
        staged: None,
    };
    let written = (0..N as u16).map(|index| (LEASE_CHUNK, index, usize::from(index)));
    for (chunk, index, dserver) in written.chain([(LEASE_STRAY, 0, 3)]) {
        let frag = FragmentId { chunk, index };
        d[dserver]
            .put_fragment(frag, Bytes::from_static(b"leased"), None)
            .await
            .unwrap();
        metadata::put_pending(&*store, chunk, &expired)
            .await
            .unwrap();
    }

    let leases_read = Arc::new(AtomicBool::new(false));
    let answer: Arc<Mutex<Option<LeaseRace>>> = Arc::default();
    let writer = madsim::task::spawn({
        let (store, d) = (Arc::clone(&store), Arc::clone(&d));
        let (leases_read, answer) = (Arc::clone(&leases_read), Arc::clone(&answer));
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            let leased = [LEASE_CHUNK];
            let outcome = match pin {
                LeasePin::Commit => {
                    let record = InodeRecord {
                        size: 10,
                        chunk_map: vec![ChunkRef {
                            id: LEASE_CHUNK,
                            scheme: EcScheme::ReedSolomon {
                                k: K as u8,
                                m: M as u8,
                            },
                            len: 10,
                            placement: vec![0, 1, 2],
                        }]
                        .into(),
                        state: InodeState::Committed,
                        version: 1,
                        ..Default::default()
                    };
                    metadata::create_leased(
                        &*store,
                        None,
                        ROOT,
                        LEASE_OBJECT,
                        LEASE_INODE,
                        &record,
                        &leased,
                        now,
                    )
                    .await
                }
                LeasePin::Renewal => {
                    let renewed = PendingEntry {
                        lease_expiry_millis: 2 * LEASE_EXPIRY,
                        owner: None,
                        staged: None,
                    };
                    metadata::renew_pending(&*store, &leased, now, &renewed).await
                }
            }
            .unwrap();
            *answer.lock().unwrap() = Some(LeaseRace {
                outcome,
                lease_read: leases_read.load(Ordering::Relaxed),
                on_disk: leased_fragments_on_disk(&d),
            });
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-expired-lease").await;
    let slow: Vec<SlowDServer<'_>> = d.iter().map(SlowDServer).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = (0..)
        .zip(&slow)
        .map(|(id, server)| (id, server as &dyn ChunkStore))
        .collect();
    let tap = LeaseTap {
        inner: Arc::clone(&store),
        leases_read,
    };
    let mut passes = 0;
    loop {
        // One more pass once the writer has been answered, so a pass reads what it left.
        let answered = answer.lock().unwrap().is_some();
        let ctx = GcContext {
            meta: &tap,
            fleet: &fleet,
            grace_window_millis: 50,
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
            LEASE_EXPIRY,
        )
        .await;
        passes += 1;
        assert!(
            outcome.is_ok(),
            "GC pass {passes} failed ({run}): {:?}",
            outcome.err()
        );
        if answered {
            break;
        }
        assert!(
            passes < LEASE_MAX_PASSES,
            "the writer was never answered ({run})"
        );
    }
    writer.await.expect("the writer ran to completion");
    let race = answer.lock().unwrap().expect("the writer was answered");

    let left = leased_fragments_on_disk(&d);
    let entry = metadata::pending_key(LEASE_CHUNK);
    let entry = store.get(&entry).await.unwrap();
    let object = store.get(&metadata::inode_key(LEASE_INODE)).await.unwrap();
    match race.outcome {
        CommitOutcome::Committed => assert_eq!(
            left, N,
            "the {run}, was answered `Committed`, and GC deleted bytes of its chunk: {race:?}"
        ),
        CommitOutcome::Conflict => {
            assert_eq!(object, None, "a refused writer published an object");
            assert_eq!(
                (left, entry),
                (0, None),
                "nobody holds the chunk after the refused {run}, and GC left some of it: {race:?}"
            );
        }
    }
    let stray = FragmentId {
        chunk: LEASE_STRAY,
        index: 0,
    };
    assert_eq!(
        d[3].get_fragment(stray).await.unwrap(),
        None,
        "GC reclaimed nothing on an expired lease in this run, so it proves nothing"
    );
    race
}

/// The campaign leg: the seed picks which batch pins the lease, what the writer's clock reads and
/// where the batch lands, so 50 seeds sweep the schedule space around the pass's reads, its
/// revocation and its deletes.
async fn prop_gc_expired_lease_reclaim_never_outruns_a_pinned_batch(rng: &mut ChaCha8Rng) {
    let pin = if rng.next_u32().is_multiple_of(2) {
        LeasePin::Commit
    } else {
        LeasePin::Renewal
    };
    let now = LEASE_WRITER_CLOCKS[(rng.next_u32() % 2) as usize];
    let delay = u64::from(rng.next_u32() % (LEASE_SPAN + 1));
    lease_reclaim_races_a_writer(pin, now, delay).await;
}

/// **Both outcomes, and the windows between them, are genuinely REACHED**, for the commit and for
/// the renewal, by each writer's clock. Walks the writer's landing across the whole span, asserting
/// the property at every point, then asserts that the writer won in some run and GC in another; that
/// in some run the writer won after a pass had read its lease as expired; and that in some run it was
/// answered with part of the chunk already deleted.
async fn prop_gc_expired_lease_reclaim_reaches_both_outcomes() {
    for pin in [LeasePin::Commit, LeasePin::Renewal] {
        for now in LEASE_WRITER_CLOCKS {
            let mut races = Vec::new();
            for delay in 0..=u64::from(LEASE_SPAN) {
                races.push(lease_reclaim_races_a_writer(pin, now, delay).await);
            }
            let by = format!("{pin:?} by a clock at {now}");
            let won = |race: &LeaseRace| race.outcome == CommitOutcome::Committed;
            assert!(races.iter().any(won), "{by}: the writer never won");
            assert!(!races.iter().all(won), "{by}: GC never won");
            assert!(
                races.iter().any(|race| won(race) && race.lease_read),
                "{by}: the writer never won over a pass that had read its lease as expired"
            );
            assert!(
                races.iter().any(|race| (1..N).contains(&race.on_disk)),
                "{by}: the writer was never answered between two deletes of its chunk"
            );
        }
    }
}

// ---- property 23: core's expiry sweep races a GC pass that revokes the same leases (#1298) ----
//
// GC revokes an expired lease before it deletes any of the chunk's bytes, and keeps the revoked
// entry until the last of them is gone: until then the entry may be the only record naming what is
// left. `write::sweep_expired_leases` deletes expired entries too, so the two race for one entry,
// each from the bytes it read. Whichever commits first has it: a lease the sweep deleted is one GC
// loses, and a lease GC revoked keeps its entry, whether the sweep read it before or after.
//
// The per-pass legs in `crates/custodian/tests/gc_revoked_lease_sweep.rs` land the revocation at a
// scripted point. Here the sweep is a concurrent task over the simulated-TiKV model, whose locks
// GC's commit can meet too. A planted `retire:bytes:` row holds the pass, so it revokes and
// reclaims nothing; once the hold is gone, the next pass must still find what it revoked.

/// Three crashed writes, one fragment each, chunk `i` on server `i`.
const SWEPT_CHUNKS: [ChunkId; 3] = [0x12980, 0x12981, 0x12982];
/// Every lease's expiry, and the instant the sweep and every pass run at.
const SWEPT_EXPIRY: u64 = 1_000;
const SWEPT_HOLD: &[u8] = b"retire:bytes:held";
/// How far into the run the sweep starts, and how long its read takes to be carried back to it, in
/// simulated milliseconds. A pass revokes about 4 in: a hop for its first read, one for the
/// leases, two for its commit. So these span a sweep that has the leases before the pass, one that
/// reads them before the revocation and commits after it, and one that reads them revoked; the
/// coverage leg proves all three are reached.
const SWEPT_DELAY_SPAN: u32 = 6;
const SWEPT_REPLY_SPAN: u32 = 6;

/// One observation at the store seam, in the order the simulation produced them. Keys are kept as
/// text: every key in this run is ASCII, and a failure message stays readable.
#[derive(Clone, Debug)]
enum SweptEvent {
    /// The pass's read of the leases was answered.
    PassRead,
    /// The sweep's read of the leases was answered.
    SweepRead,
    /// A commit of the pass landed, writing these `pending:` entries: their revocation.
    Revoked(Vec<(String, Bytes)>),
    /// A commit of the sweep was answered.
    SweepCommit(CommitOutcome),
}

/// One side's handle on the store: every call forwarded, what it did to the leases logged.
/// Instance state only (ADR-0035).
struct SweptTap {
    inner: Arc<SimTikvMetadataStore>,
    log: Arc<Mutex<Vec<SweptEvent>>>,
    /// How long the sweep's read takes to be carried back; `None` on the pass's handle.
    sweep_reply: Option<u64>,
}

#[async_trait]
impl MetadataStore for SweptTap {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let items = self.inner.scan(prefix).await?;
        if prefix == b"pending:" {
            self.log.lock().unwrap().push(match self.sweep_reply {
                Some(_) => SweptEvent::SweepRead,
                None => SweptEvent::PassRead,
            });
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if let Some(reply) = self.sweep_reply.filter(|&reply| reply > 0) {
                madsim::time::sleep(Duration::from_millis(reply)).await;
            }
        }
        Ok(items)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let leases = batch
            .puts
            .iter()
            .filter(|(key, _)| key.starts_with(b"pending:"));
        let revoked: Vec<_> = leases
            .map(|(key, value)| (String::from_utf8_lossy(key).into_owned(), value.clone()))
            .collect();
        let outcome = self.inner.commit(batch).await?;
        let mut log = self.log.lock().unwrap();
        if self.sweep_reply.is_some() {
            log.push(SweptEvent::SweepCommit(outcome));
        } else if outcome == CommitOutcome::Committed && !revoked.is_empty() {
            log.push(SweptEvent::Revoked(revoked));
        }
        Ok(outcome)
    }
}

/// One run: a held GC pass at the leases' expiry while the sweep starts `delay_millis` in, its read
/// carried back over `reply_millis`. Asserts that every lease went to exactly one side, that each
/// one the pass revoked keeps its entry as GC wrote it, and that the next pass, no longer held,
/// deletes its fragment and then the entry. Returns what each side did.
async fn sweep_races_a_revocation(delay_millis: u64, reply_millis: u64) -> Vec<SweptEvent> {
    let d = servers();
    let store = Arc::new(SimTikvMetadataStore::new());
    let expired = PendingEntry {
        lease_expiry_millis: SWEPT_EXPIRY,
        owner: None,
        staged: None,
    };
    for (server, chunk) in d.iter().zip(SWEPT_CHUNKS) {
        let bytes = Bytes::from_static(b"leased");
        server
            .put_fragment(frag_of(chunk), bytes, None)
            .await
            .unwrap();
        metadata::put_pending(&*store, chunk, &expired)
            .await
            .unwrap();
    }
    let hold = WriteBatch::new().put(SWEPT_HOLD, Bytes::from_static(b"owed"));
    assert_eq!(store.commit(hold).await.unwrap(), CommitOutcome::Committed);

    let log: Arc<Mutex<Vec<SweptEvent>>> = Arc::default();
    let sweep = madsim::task::spawn({
        let tap = SweptTap {
            inner: Arc::clone(&store),
            log: Arc::clone(&log),
            sweep_reply: Some(reply_millis),
        };
        async move {
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            write::sweep_expired_leases(&tap, SWEPT_EXPIRY).await
        }
    });

    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord, "zone-gc-swept-lease").await;
    let slow: Vec<SlowDServer<'_>> = d.iter().map(SlowDServer).collect();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = (0..)
        .zip(&slow)
        .map(|(id, server)| (id, server as &dyn ChunkStore))
        .collect();
    let tap = SweptTap {
        inner: Arc::clone(&store),
        log: Arc::clone(&log),
        sweep_reply: None,
    };
    let ctx = GcContext {
        meta: &tap,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    let pass = || {
        reconcile_step(
            &zone,
            &custodian,
            Some(&ctx),
            None,
            None,
            None,
            None,
            SWEPT_EXPIRY,
        )
    };
    pass().await.expect("nothing faults the held pass");
    let swept = sweep
        .await
        .expect("the sweep ran to completion")
        .expect("a lease the sweep lost to GC is no fault");
    let events = log.lock().unwrap().clone();
    let run = format!("sweep {delay_millis} ms in, its read {reply_millis} ms back: {events:?}");

    let mut revoked = BTreeMap::new();
    for event in &events {
        if let SweptEvent::Revoked(entries) = event {
            revoked.extend(entries.iter().cloned());
        }
    }
    for (server, chunk) in d.iter().zip(SWEPT_CHUNKS) {
        let entry = format!("pending:{chunk}");
        assert!(
            server.get_fragment(frag_of(chunk)).await.unwrap().is_some(),
            "the held pass reclaimed a fragment of chunk {chunk} ({run})"
        );
        assert_eq!(
            store.get(entry.as_bytes()).await.unwrap().as_ref(),
            revoked.get(&entry),
            "the entry of chunk {chunk} is not as GC left it: a revoked one stays exactly as \
             written, and one GC never revoked is the sweep's ({run})"
        );
        assert_eq!(
            swept.contains(&chunk),
            !revoked.contains_key(&entry),
            "the sweep reports the leases it deleted, and no revoked one: {swept:?} ({run})"
        );
    }

    // The hold is gone: the next pass finds every chunk GC revoked, by its entry alone.
    let end_hold = WriteBatch::new().delete(SWEPT_HOLD);
    let ended = store.commit(end_hold).await.unwrap();
    assert_eq!(ended, CommitOutcome::Committed);
    pass().await.expect("nothing faults the next pass");
    for (server, chunk) in d.iter().zip(SWEPT_CHUNKS) {
        let entry = format!("pending:{chunk}");
        if revoked.contains_key(&entry) {
            let left = server.get_fragment(frag_of(chunk)).await.unwrap();
            let named = store.get(entry.as_bytes()).await.unwrap();
            assert_eq!(
                (left, named),
                (None, None),
                "GC did not finish the revoked chunk {chunk} ({run})"
            );
        }
    }
    events
}

/// The campaign leg: the seed picks when the sweep starts and how long its read is in flight, so 50
/// seeds sweep the schedule space around the pass's read of the leases and its revocation.
async fn prop_expiry_sweep_never_deletes_a_revoked_lease(rng: &mut ChaCha8Rng) {
    let delay = u64::from(rng.next_u32() % (SWEPT_DELAY_SPAN + 1));
    let reply = u64::from(rng.next_u32() % (SWEPT_REPLY_SPAN + 1));
    sweep_races_a_revocation(delay, reply).await;
}

/// **Each order of the two commits is genuinely REACHED.** Walks both spans whole, asserting the
/// property at every point, then asserts that in some run the revocation landed between the sweep's
/// read and its commit, in some run before that read, and in some run the sweep's commit won over a
/// pass that had read the leases as expired.
async fn prop_expiry_sweep_reaches_every_order_with_a_revocation() {
    let (mut between, mut before_the_read, mut sweep_first) = (0, 0, 0);
    for delay in 0..=u64::from(SWEPT_DELAY_SPAN) {
        for reply in 0..=u64::from(SWEPT_REPLY_SPAN) {
            let events = sweep_races_a_revocation(delay, reply).await;
            let at = |wanted: fn(&SweptEvent) -> bool| events.iter().position(wanted);
            let read = at(|event| matches!(event, SweptEvent::SweepRead));
            let pass_read = at(|event| matches!(event, SweptEvent::PassRead));
            let revoked = at(|event| matches!(event, SweptEvent::Revoked(_)));
            let answered = at(|event| matches!(event, SweptEvent::SweepCommit(_)));
            let won =
                at(|event| matches!(event, SweptEvent::SweepCommit(CommitOutcome::Committed)));
            let in_order = |a: Option<usize>, b: Option<usize>| a.is_some() && b.is_some() && a < b;
            between += usize::from(in_order(read, revoked) && in_order(revoked, answered));
            before_the_read += usize::from(in_order(revoked, read));
            sweep_first += usize::from(revoked.is_none() && in_order(pass_read, won));
        }
    }
    assert!(
        between > 0,
        "no revocation landed between the sweep's read and its commit"
    );
    assert!(before_the_read > 0, "no sweep read a revoked lease");
    assert!(
        sweep_first > 0,
        "the sweep never won over a pass that had read the leases"
    );
}

// ---- property 26: a batch that pins several leases races core's expiry sweep (#1345) ----
//
// A leased commit and a renewal read every chunk's `pending:` entry, then commit a batch that
// requires each entry at the bytes read. Since #1345 the entries are read with one `get_many`
// (ADR-0051), which is a read and not a guard: the sweep can delete a lease after the read was
// taken. The preconditions are what must refuse the batch then, and for several leases they must
// refuse it whole: a renewal that extended three leases and lost the fourth would have revived
// nothing the sweep took, and still left a write that believes all four are held.
//
// Properties 22 and 23 race one lease against GC. Here the writer pins four, over the
// simulated-TiKV model, and its read is slow to come back (`PINNED_REPLY_SPAN`), so the sweep can
// run before the read, inside the window between the read and the commit, or after the commit.
// Only one of the four has expired by the sweep's clock, and the seed picks which: a batch that
// left that one lease out of its preconditions would land over it, whichever position it is in.

/// The four chunks one write leased.
const PINNED_CHUNKS: [ChunkId; 4] = [0x13450, 0x13451, 0x13452, 0x13453];
const PINNED_INODE: InodeId = 13;
const PINNED_OBJECT: &str = "pinned";
/// The lapsing lease's expiry and the sweep's clock, to which that one lease is expired.
const PINNED_EXPIRY: u64 = 1_000;
/// The writer's clock, to which it is live: the two disagree at the boundary, as in property 22.
const PINNED_WRITER_NOW: u64 = PINNED_EXPIRY - 1;
/// The other three leases' expiry, live by both clocks.
const PINNED_HELD: u64 = 5_000;
/// The expiry a renewal moves the leases to.
const PINNED_RENEWED: u64 = 9_000;
/// When the writer starts, in simulated milliseconds: late enough that a sweep started at zero is
/// done before the writer reads.
const PINNED_WRITER_START: u64 = 6;
/// How far into the run the sweep starts, and how long the writer's read of its leases takes to be
/// carried back to it, in simulated milliseconds. The writer's read is taken a hop after it
/// starts. A sweep takes about 4: a hop for its page of leases, two for its commit, and as many
/// again when that commit is refused and it deletes one lease at a time. So these span a sweep
/// that is done before the writer reads, one that lands whole inside the writer's window, and one
/// that only reads after the writer committed; the coverage leg proves all three are reached.
const PINNED_DELAY_SPAN: u32 = 12;
const PINNED_REPLY_SPAN: u32 = 8;

/// One observation of a run, in the order the simulation produced them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PinnedEvent {
    /// The store answered the writer's read of its leases (the answer is still on its way back).
    ReadTaken,
    /// The writer sent its batch.
    CommitSent,
    /// The sweep returned, having deleted this many of the writer's leases (one at most: one lapses).
    SweepDone(usize),
}

/// The writer's handle on the store: every call forwarded, the read of the leases held back for
/// `reply_millis` after the store answered it. Instance state only (ADR-0035).
struct PinnedTap {
    inner: Arc<SimTikvMetadataStore>,
    reply_millis: u64,
    log: Arc<Mutex<Vec<PinnedEvent>>>,
}

impl PinnedTap {
    async fn carried_back<T>(&self, answer: T) -> T {
        self.log.lock().unwrap().push(PinnedEvent::ReadTaken);
        if self.reply_millis > 0 {
            madsim::time::sleep(Duration::from_millis(self.reply_millis)).await;
        }
        answer
    }
}

#[async_trait]
impl MetadataStore for PinnedTap {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let answer = self.inner.get(key).await?;
        Ok(self.carried_back(answer).await)
    }

    /// The model's own `get_many`, one cut, and never the testkit's loop over `get`: the read under
    /// test is the one the production stores make.
    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let answer = self.inner.get_many(keys).await?;
        Ok(self.carried_back(answer).await)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.log.lock().unwrap().push(PinnedEvent::CommitSent);
        self.inner.commit(batch).await
    }
}

/// How one run went.
#[derive(Clone, Debug)]
struct PinnedRace {
    outcome: CommitOutcome,
    events: Vec<PinnedEvent>,
}

impl PinnedRace {
    fn at(&self, wanted: fn(&PinnedEvent) -> bool) -> Option<usize> {
        self.events.iter().position(wanted)
    }

    /// The sweep returned, having taken at least one lease, before the writer sent its batch.
    fn swept_before_the_commit(&self) -> bool {
        let swept = self.at(|event| matches!(event, PinnedEvent::SweepDone(1..)));
        let sent = self.at(|event| *event == PinnedEvent::CommitSent);
        swept.is_some() && (sent.is_none() || swept < sent)
    }

    /// The sweep took a lease between the writer's read being answered and its batch being sent:
    /// the window only the preconditions close.
    fn swept_inside_the_window(&self) -> bool {
        let read = self.at(|event| *event == PinnedEvent::ReadTaken);
        let swept = self.at(|event| matches!(event, PinnedEvent::SweepDone(1..)));
        let sent = self.at(|event| *event == PinnedEvent::CommitSent);
        read.is_some() && read < swept && sent.is_some() && swept < sent
    }
}

/// One run: the writer pins its four leases with `pin` while the sweep, `delay_millis` in, deletes
/// the one its clock reads as expired, the lease at position `lapsing`. Asserts that the batch is
/// all or nothing, that it is refused whenever the sweep had taken the lease before it was sent,
/// and that the sweep reports exactly the leases it deleted; returns how the race went.
async fn pinned_leases_race_the_sweep(
    pin: LeasePin,
    lapsing: usize,
    delay_millis: u64,
    reply_millis: u64,
) -> PinnedRace {
    let run = format!(
        "{pin:?}, lease {lapsing} lapsing, the sweep {delay_millis} ms in, the read \
         {reply_millis} ms back"
    );
    let store = Arc::new(SimTikvMetadataStore::new());
    let lease = |expiry| PendingEntry {
        lease_expiry_millis: expiry,
        owner: None,
        staged: None,
    };
    let renewed = lease(PINNED_RENEWED);
    for (position, chunk) in PINNED_CHUNKS.into_iter().enumerate() {
        let expiry = if position == lapsing {
            PINNED_EXPIRY
        } else {
            PINNED_HELD
        };
        metadata::put_pending(&*store, chunk, &lease(expiry))
            .await
            .unwrap();
    }

    let log: Arc<Mutex<Vec<PinnedEvent>>> = Arc::default();
    let sweep = madsim::task::spawn({
        let (store, log) = (Arc::clone(&store), Arc::clone(&log));
        async move {
            // Zero means now: see `RESTORE_NEMESIS_SPAN`.
            if delay_millis > 0 {
                madsim::time::sleep(Duration::from_millis(delay_millis)).await;
            }
            let reclaimed = write::sweep_expired_leases(&*store, PINNED_EXPIRY)
                .await
                .expect("the sweep reads every entry here as an ordinary lease");
            let taken = reclaimed
                .iter()
                .filter(|chunk| PINNED_CHUNKS.contains(chunk))
                .count();
            log.lock().unwrap().push(PinnedEvent::SweepDone(taken));
            reclaimed
        }
    });

    let tap = PinnedTap {
        inner: Arc::clone(&store),
        reply_millis,
        log: Arc::clone(&log),
    };
    madsim::time::sleep(Duration::from_millis(PINNED_WRITER_START)).await;
    let outcome = match pin {
        LeasePin::Commit => {
            let record = InodeRecord {
                size: 2 * PINNED_CHUNKS.len() as u64,
                chunk_map: PINNED_CHUNKS
                    .iter()
                    .map(|&id| ChunkRef {
                        id,
                        scheme: EcScheme::ReedSolomon {
                            k: K as u8,
                            m: M as u8,
                        },
                        len: 2,
                        placement: vec![0, 1, 2],
                    })
                    .collect::<Vec<_>>()
                    .into(),
                state: InodeState::Committed,
                version: 1,
                ..Default::default()
            };
            metadata::create_leased(
                &tap,
                None,
                ROOT,
                PINNED_OBJECT,
                PINNED_INODE,
                &record,
                &PINNED_CHUNKS,
                PINNED_WRITER_NOW,
            )
            .await
        }
        LeasePin::Renewal => {
            metadata::renew_pending(&tap, &PINNED_CHUNKS, PINNED_WRITER_NOW, &renewed).await
        }
    }
    .unwrap();
    let reclaimed = sweep.await.expect("the sweep ran to completion");
    let race = PinnedRace {
        outcome,
        events: log.lock().unwrap().clone(),
    };

    // Only the lapsing lease is ever the sweep's to take, and the sweep reports exactly the leases
    // it deleted: an entry is gone if and only if it is named.
    assert!(
        reclaimed
            .iter()
            .all(|&chunk| chunk == PINNED_CHUNKS[lapsing]),
        "the sweep took a lease that had not expired ({run}): {reclaimed:?}"
    );
    let mut entries = Vec::new();
    for chunk in PINNED_CHUNKS {
        let entry = store.get(&metadata::pending_key(chunk)).await.unwrap();
        assert_eq!(
            entry.is_none(),
            reclaimed.contains(&chunk),
            "lease {chunk:#x} and the sweep's report disagree ({run}): {race:?}"
        );
        entries.push(
            entry.map(|bytes| metadata::decode_pending_entry(&bytes).expect("an ordinary lease")),
        );
    }
    let extended = entries
        .iter()
        .filter(|entry| entry.as_ref() == Some(&renewed))
        .count();
    let object = store.get(&metadata::inode_key(PINNED_INODE)).await.unwrap();

    // Refused whenever the sweep had taken a lease before the batch was sent, however the read
    // that preceded it fell: the preconditions, not the read, are the guard.
    if race.swept_before_the_commit() {
        assert_eq!(
            race.outcome,
            CommitOutcome::Conflict,
            "the batch landed over a lease the sweep had already taken ({run}): {race:?}"
        );
    }
    match (pin, race.outcome) {
        (LeasePin::Commit, CommitOutcome::Committed) => {
            assert!(
                object.is_some(),
                "a committed create published nothing ({run})"
            );
        }
        (LeasePin::Renewal, CommitOutcome::Committed) => {
            assert_eq!(
                (extended, reclaimed.len()),
                (PINNED_CHUNKS.len(), 0),
                "a committed renewal extends every lease, and the sweep takes none of them \
                 ({run}): {race:?}"
            );
        }
        (_, CommitOutcome::Conflict) => {
            assert_eq!(object, None, "a refused create published an object ({run})");
            assert_eq!(
                extended, 0,
                "a refused renewal extended {extended} of its leases ({run}): {race:?}"
            );
            assert!(
                !reclaimed.is_empty(),
                "the batch was refused with every lease still in place ({run}): {race:?}"
            );
        }
    }
    race
}

/// The campaign leg: the seed picks which batch pins the leases, which lease lapses, when the sweep
/// starts and how long the writer's read is in flight.
async fn prop_a_batch_pinning_several_leases_is_all_or_nothing_under_the_sweep(
    rng: &mut ChaCha8Rng,
) {
    let pin = if rng.next_u32().is_multiple_of(2) {
        LeasePin::Commit
    } else {
        LeasePin::Renewal
    };
    let lapsing = rng.next_u32() as usize % PINNED_CHUNKS.len();
    let delay = u64::from(rng.next_u32() % (PINNED_DELAY_SPAN + 1));
    let reply = u64::from(rng.next_u32() % (PINNED_REPLY_SPAN + 1));
    pinned_leases_race_the_sweep(pin, lapsing, delay, reply).await;
}

/// **Every order is genuinely REACHED**, for the commit and for the renewal, with the lapsing lease
/// at each of the four positions. Walks both spans
/// whole, asserting the property at every point, then asserts that in some run the writer won
/// with the sweep still to return, in some run it was refused by the read alone (it never sent a
/// batch), and in some run the sweep took a lease inside the window between the read and the
/// batch, which only the preconditions can refuse.
async fn prop_a_batch_pinning_several_leases_reaches_every_order_with_the_sweep() {
    let legs = [LeasePin::Commit, LeasePin::Renewal]
        .into_iter()
        .flat_map(|pin| (0..PINNED_CHUNKS.len()).map(move |lapsing| (pin, lapsing)));
    for (pin, lapsing) in legs {
        let (mut won, mut refused_by_the_read, mut refused_by_the_guards) = (0, 0, 0);
        for delay in 0..=u64::from(PINNED_DELAY_SPAN) {
            for reply in 0..=u64::from(PINNED_REPLY_SPAN) {
                let race = pinned_leases_race_the_sweep(pin, lapsing, delay, reply).await;
                let sent = race.events.contains(&PinnedEvent::CommitSent);
                let sent_at = race.at(|event| *event == PinnedEvent::CommitSent);
                let swept_at = race.at(|event| matches!(event, PinnedEvent::SweepDone(_)));
                won += usize::from(race.outcome == CommitOutcome::Committed && sent_at < swept_at);
                refused_by_the_read += usize::from(!sent);
                refused_by_the_guards += usize::from(
                    race.swept_inside_the_window() && race.outcome == CommitOutcome::Conflict,
                );
            }
        }
        assert!(
            won > 0,
            "{pin:?}, lease {lapsing}: the writer never won ahead of the sweep"
        );
        assert!(
            refused_by_the_read > 0,
            "{pin:?}, lease {lapsing}: no writer read a lease the sweep had taken"
        );
        assert!(
            refused_by_the_guards > 0,
            "{pin:?}, lease {lapsing}: the sweep never landed between the writer's read and its batch"
        );
    }
}

// ---- property 24: two orphan-identity laps race over a lap record the store refuses to return,
//      with a restore landing among them (#1281) ----
//
// A cleanup pass begins a lap by replacing the lap record it read, under a precondition on those
// bytes. A record the store refuses to return gives no bytes, so its replacement carries none: two
// passes that both met it both begin, and a restore of a backup holding the same record can land
// between a pass's reads and its begin. What the begin gives up must cost nothing it judges by: each
// later write still requires the lap's own bytes, which only the last begin on that store left
// there, and everything a lap judges is read after its begin.
//
// The restored image carries what a stale judgement would hurt: a mark past grace on the live
// object's fragment, which the store did not hold before. A lap that read the old store and
// certified over the new one would open GC's gate on that mark. Neither store holds a fence record,
// so nothing but the lap's own bytes tells them apart.
mod lap_rows {
    use super::*;
    use wyrd_core::metadata::{encode_orphan_mark, orphan_key, OrphanMark};
    use wyrd_custodian::orphan_identity::LAP_KEY;
    use wyrd_testkit::ManualClock;
    use wyrd_traits::{ScanPage, MAX_VALUE_BYTES};

    const LIVE: ChunkId = 0x1281;
    const LIVE_INODE: InodeId = 11;
    /// A fragment nothing references, its mark past grace: GC reclaims it once a lap certifies.
    const STRAY: ChunkId = 0x1282;
    /// The clock every pass reads, and the grace GC honours.
    const NOW: u64 = 1_000_000;
    const GRACE: u64 = 60_000;
    /// What the second pass's start and the restore are drawn in: half a hop of the simulated store.
    /// A pass that reads the lap record of one already begun continues it, so only one that reads
    /// while the first's begin is in flight, and begins once it has landed, begins over it. That is
    /// one hop wide, and steps of a whole hop would meet it only where two timers tie.
    const HALF_HOP: Duration = Duration::from_micros(500);
    /// How far into the run they are drawn, in half hops: through a whole step, a hop for each read
    /// and two for each commit. The coverage leg proves that the landings between are reached.
    const SPAN: u32 = 32;

    /// What a cleanup pass did to its own records, in the order the store answered.
    #[derive(Clone, Debug)]
    enum Did {
        /// Read the lap record.
        ReadLap,
        /// Put a lap record in place of the one there.
        Began { lap: Bytes, landed: bool },
        /// Any later write: what it required the lap record to hold.
        Wrote { under: Option<Bytes>, landed: bool },
    }

    /// One event: the pass, which store it was on (0 before the restore, 1 after), and what it did.
    type Event = (usize, usize, Did);

    /// The metadata service: the store it serves now, and how many restores replaced it. A restore
    /// swaps the whole store, so a commit still in flight lands on the one that is gone. Instance
    /// state only (ADR-0035).
    struct Service {
        serving: Mutex<(Arc<SimTikvMetadataStore>, usize)>,
        log: Mutex<Vec<Event>>,
    }

    impl Service {
        fn now(&self) -> (Arc<SimTikvMetadataStore>, usize) {
            let serving = self.serving.lock().unwrap();
            (Arc::clone(&serving.0), serving.1)
        }
    }

    /// Pass `pass`'s handle on the service: it logs what the pass does to the cleanup's records,
    /// a read of the lap record that the store refused included.
    struct Handle {
        service: Arc<Service>,
        pass: usize,
    }

    #[async_trait]
    impl MetadataStore for Handle {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            let (store, epoch) = self.service.now();
            let found = store.get(key).await;
            if key == LAP_KEY {
                let event = (self.pass, epoch, Did::ReadLap);
                self.service.log.lock().unwrap().push(event);
            }
            found
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            let (store, _) = self.service.now();
            store.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<ScanPage> {
            let (store, _) = self.service.now();
            store.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let under = batch.preconditions.iter().find(|pre| pre.key == LAP_KEY);
            let under = under.and_then(|pre| pre.expected.clone());
            // One window holds this ledger whole, so the only lap record a pass puts is a begun one.
            let lap = batch.puts.iter().find(|(key, _)| key == LAP_KEY);
            let lap = lap.map(|(_, lap)| lap.clone());
            let (store, epoch) = self.service.now();
            let outcome = store.commit(batch).await?;
            let landed = outcome == CommitOutcome::Committed;
            let did = match lap {
                Some(lap) => Did::Began { lap, landed },
                None => Did::Wrote { under, landed },
            };
            let event = (self.pass, epoch, did);
            self.service.log.lock().unwrap().push(event);
            Ok(outcome)
        }
    }

    /// A store holding the live object, the stray, and a lap record past the ceiling — with the
    /// marker past it too when `marker_refused`, and none otherwise. Only the `restored` image has a
    /// mark on the live object's fragment.
    async fn store(marker_refused: bool, restored: bool) -> Arc<SimTikvMetadataStore> {
        let store = SimTikvMetadataStore::new();
        let live = flat_committed_on(&[(LIVE, 1)]);
        let created = metadata::create(&store, ROOT, "lap-live", LIVE_INODE, &live);
        assert_eq!(created.await.unwrap(), CommitOutcome::Committed);
        let refused = Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]);
        let mark = encode_orphan_mark(&OrphanMark::legacy(1));
        let mut batch = WriteBatch::new()
            .put(LAP_KEY.to_vec(), refused.clone())
            .put(orphan_key(2, frag_of(STRAY)), mark.clone());
        if marker_refused {
            batch = batch.put(MARKER_KEY.to_vec(), refused);
        }
        if restored {
            batch = batch.put(orphan_key(1, frag_of(LIVE)), mark);
        }
        assert_eq!(store.commit(batch).await.unwrap(), CommitOutcome::Committed);
        Arc::new(store)
    }

    /// One reconstruction step, whose last leg is the cleanup, over `meta`.
    async fn step(meta: &Handle, d: &[MemDServer; 4]) -> Reconciled {
        let clock = ManualClock::new(NOW);
        let topology = four_domains();
        let fleet: [(DServerId, &dyn ChunkStore); 4] =
            [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
        let ctx = ReconstructionContext {
            meta,
            fleet: &fleet,
            topology: &topology,
            unreachable: &[],
            clock: &clock,
            staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: wyrd_custodian::Tombstone::Retain,
        };
        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-lap-race").await;
        reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, NOW)
            .await
            .expect("a refused lap record or marker never fails a step")
    }

    /// Where a run's schedule fell, as the log shows it.
    #[derive(Clone, Copy, Debug, Default)]
    struct Reached {
        /// Both passes begun on one store, and the first lap's next write was refused.
        overtaken: bool,
        /// A pass read the lap record on the old store and began over the restored one.
        begun_over_restore: bool,
        /// The restore landed under a lap already begun, whose next write was refused.
        restored_under_a_lap: bool,
    }

    /// Two passes, the second `lag` half hops in, with a restore `restore_at` in, if any. Asserts the
    /// property and says what the schedule reached.
    async fn race(marker_refused: bool, lag: u32, restore_at: Option<u32>) -> Reached {
        let at = format!("marker {marker_refused}, lag {lag}, restore {restore_at:?}");
        let d = Arc::new(servers());
        for (server, chunk) in [(1, LIVE), (2, STRAY)] {
            d[server]
                .put_fragment(frag_of(chunk), Bytes::from_static(b"bytes"), None)
                .await
                .unwrap();
        }
        let restored = store(marker_refused, true).await;
        let service = Arc::new(Service {
            serving: Mutex::new((store(marker_refused, false).await, 0)),
            log: Mutex::new(Vec::new()),
        });
        let handle = |pass| Handle {
            service: Arc::clone(&service),
            pass,
        };

        let passes = [(0, 0), (1, lag)].map(|(pass, wait)| {
            let (meta, d) = (handle(pass), Arc::clone(&d));
            madsim::task::spawn(async move {
                // Zero means now (see `RESTORE_NEMESIS_SPAN`).
                if wait > 0 {
                    madsim::time::sleep(HALF_HOP * wait).await;
                }
                step(&meta, &d).await;
            })
        });
        if let Some(restore_at) = restore_at {
            if restore_at > 0 {
                madsim::time::sleep(HALF_HOP * restore_at).await;
            }
            *service.serving.lock().unwrap() = (restored, 1);
        }
        for pass in passes {
            pass.await.expect("a step ends");
        }
        let raced = service.log.lock().unwrap().clone();
        let reached = check(&raced, &at);

        // The race may leave no marker (each lap lost to the other's begin, or to the restore), and
        // then an uncontended pass certifies: a refused record is replaced once, never waited on.
        let calm = handle(2);
        for _ in 0..2 {
            step(&calm, &d).await;
        }
        check(&service.log.lock().unwrap(), &at);
        let marker = calm.get(MARKER_KEY).await.unwrap();
        let marker = marker.as_deref().and_then(Marker::decode);
        assert_eq!(marker, Marker::new(None, NOW), "{at}: {raced:?}");
        assert!(
            !is_marked(&calm, 1, frag_of(LIVE)).await,
            "a lap certified over a mark on a live fragment ({at}): {raced:?}"
        );

        // The gate that marker opens a grace later costs the live object nothing.
        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-lap-gc").await;
        let fleet: [(DServerId, &dyn ChunkStore); 4] =
            [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
        let gc = GcContext {
            meta: &calm,
            fleet: &fleet,
            grace_window_millis: GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let later = NOW + GRACE;
        let swept = reconcile_step(&zone, &custodian, Some(&gc), None, None, None, None, later);
        assert_eq!(swept.await.unwrap(), Reconciled::Changed, "{at}");
        let on_disk = |server: usize, chunk| {
            let frags = d[server].frags.lock().unwrap();
            frags.contains_key(&frag_of(chunk))
        };
        assert!(on_disk(1, LIVE), "GC reclaimed a live fragment ({at})");
        assert!(!on_disk(2, STRAY), "the gate opened ({at})");
        reached
    }

    /// Every write of a lap that landed required that lap's own bytes, on the store they were begun
    /// on, as the last lap begun there; and what the schedule reached.
    fn check(log: &[Event], at: &str) -> Reached {
        let mut reached = Reached::default();
        // The last begin to land on each store, and each pass's own lap and store.
        let mut standing: [Option<Bytes>; 2] = [None, None];
        let mut read_on = [None; 3];
        let mut begun: [Option<(usize, Bytes)>; 3] = [None, None, None];
        for (pass, epoch, did) in log {
            match did {
                Did::ReadLap => read_on[*pass] = Some(*epoch),
                Did::Began { lap, landed: true } => {
                    reached.begun_over_restore |= read_on[*pass] < Some(*epoch);
                    standing[*epoch] = Some(lap.clone());
                    begun[*pass] = Some((*epoch, lap.clone()));
                }
                Did::Began { landed: false, .. } => {}
                Did::Wrote { under, landed } => {
                    let own = begun[*pass].as_ref().map(|(_, lap)| lap);
                    let last = standing[*epoch].as_ref();
                    assert!(under.is_some(), "a write under no lap ({at}): {log:?}");
                    if *landed {
                        assert_eq!(under.as_ref(), last, "over another lap ({at}): {log:?}");
                        continue;
                    }
                    if own != under.as_ref() {
                        continue;
                    }
                    let begun_on = begun[*pass].as_ref().map(|(epoch, _)| *epoch);
                    reached.overtaken |= begun_on == Some(*epoch) && own != last;
                    reached.restored_under_a_lap |= begun_on < Some(*epoch);
                }
            }
        }
        reached
    }

    /// The campaign leg: the seed draws whether the marker is refused too, when the second pass
    /// starts, and whether and when a restore lands.
    pub(super) async fn prop_two_laps_race_over_a_refused_record(rng: &mut ChaCha8Rng) {
        let marker_refused = rng.next_u32().is_multiple_of(2);
        let lag = rng.next_u32() % SPAN;
        let restore_at = rng.next_u32() % (2 * SPAN);
        race(
            marker_refused,
            lag,
            (restore_at < SPAN).then_some(restore_at),
        )
        .await;
    }

    /// **Every schedule the property is about is genuinely REACHED**: one lap begun over the other,
    /// a begin over the restored store by a pass that read the old one, and a restore under a lap
    /// already begun. Walks the second pass's start with no restore, then the restore's landing with
    /// both passes at once and apart, asserting the property at every point.
    pub(super) async fn prop_two_laps_race_reaches_every_schedule() {
        let mut runs = Vec::new();
        for at in 0..SPAN {
            runs.push((at, None));
            runs.push((0, Some(at)));
            runs.push((SPAN / 4, Some(at)));
        }
        let mut reached = Vec::new();
        for marker_refused in [false, true] {
            for &(lag, restore_at) in &runs {
                reached.push(race(marker_refused, lag, restore_at).await);
            }
        }
        assert!(reached.iter().any(|run| run.overtaken), "{reached:?}");
        assert!(
            reached.iter().any(|run| run.begun_over_restore),
            "{reached:?}"
        );
        assert!(
            reached.iter().any(|run| run.restored_under_a_lap),
            "{reached:?}"
        );
    }
}

// ---- property 25: a committed move races the writer that replaces or clears the mark it vacates,
//      which nobody could read when the move did (#1281, #1311, #1326) ----
//
// A move marks the position it vacates under a precondition on the mark it read there. No writer
// replaces a mark nobody can read, so over one that the store refuses to return, or that does not
// decode, the move records in the commit that lands it that the mark is owed, and then reads the mark
// again and writes the position's own in a commit after. A refused one gives no bytes for the
// precondition either, so the move lands though it changes; over the other the move loses if it
// does. Whenever another writer replaces or clears the mark, GC must keep the vacated fragment for
// its whole grace, counted from the move, and then reclaim it, and nothing the move recorded may be
// left. That holds however the move's pass ends:
//
// - it goes on to its second commit, or finds the mark still unreadable;
// - it STOPS anywhere, between the two commits among them: a commit already sent still lands;
// - and while a GC pass overlaps it, from before the move lands to after the mark is settled. The
//   two commits are a read apart, too close for a pass to judge the position in between, so the
//   store's answer that the move landed may come LATE, as a slow network's does.
//
// The writer may also put a `reclaiming` mark there, GC's own decision, which GC finishes with no
// look at its age. Then neither the move nor GC settles the position inside the grace: that mark,
// what the move recorded and the fragment all stand until it is over. Only a move that already met
// that mark as it landed recorded nothing, and GC finishes the reclaim at once.
//
// What the move records is the evidence only if it can pin the record already there. A custodian
// older than the record may have left one at the position, though none may run on such a store, and
// the store may refuse to return that too: the move then has nothing to require, and must not be made
// while it is there.
//
// A second mover may take the fragment back to the position between the two commits: no mark may then
// stand there, since the placement names it, and GC never deletes it. Until that mover lands its own
// pre-mark stands there, and lands it only as written, so the first move must leave it byte for
// byte.
//
// Every GC pass here runs under the deployed `ExpiredPendingPolicy::Defer`.
mod vacated_rows {
    use super::*;
    use tracing::Dispatch;
    use wyrd_core::metadata::{
        decode_orphan_mark, encode_orphan_mark, inode_key, orphan_key, OrphanMark,
    };
    use wyrd_custodian::gc::LATE_WRITE_DEADLINE_MILLIS;
    use wyrd_testkit::ManualClock;
    use wyrd_traits::{ScanPage, ValueCeilingExceeded, MAX_VALUE_BYTES};

    /// The clock every pass and every server reads, and the grace GC honours.
    const NOW: u64 = 1_000_000;
    const GRACE: u64 = 60_000;
    /// What the writers' starts are drawn in: half a hop of the simulated store.
    const HALF_HOP: Duration = Duration::from_micros(500);
    /// How far into the move's pass the unreadable mark changes, in half hops: past the pass's end.
    /// The coverage leg proves that every landing between is reached.
    const SPAN: u32 = 48;
    /// How long the store's answer that the move landed may take to reach it, in half hops: past a
    /// second mover's whole move, and past a GC pass from its reading of the placements to its swap.
    /// The coverage leg proves both.
    const ANSWER: u32 = 32;
    /// How long a commit already sent may take to land once its pass has stopped, in half hops.
    const LANDS: u32 = 8;
    /// The server the move vacates, gone from its view, and the fragment left there.
    const VACATED: u16 = 1;

    fn position() -> Vec<u8> {
        orphan_key(DServerId::from(VACATED), frag(VACATED))
    }

    /// The key of the position's settlement record, spelled out: a persisted format.
    fn record() -> Vec<u8> {
        let frag = frag(VACATED);
        format!("vacated:{VACATED}:{}:{}", frag.chunk, frag.index).into_bytes()
    }

    /// Why nobody can read the mark at the position the move vacates.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Damage {
        /// The store refuses to return it: the move lands whatever becomes of it.
        Refused,
        /// It is none of the three shapes: the move requires its exact bytes.
        Undecodable,
    }

    impl Damage {
        fn mark(self) -> Bytes {
            match self {
                Self::Refused => Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]),
                Self::Undecodable => Bytes::from("no mark"),
            }
        }
    }

    /// What another writer makes of the unreadable mark.
    #[derive(Clone, Copy, Debug)]
    enum Change {
        /// A mark whose grace ran out long ago stands in its place.
        Replaced,
        Cleared,
        /// A `reclaiming` mark does, stamped long ago too: an old value put back.
        Restored,
    }

    /// The mark of [`Change::Restored`].
    fn restored_mark() -> Bytes {
        encode_orphan_mark(&OrphanMark::legacy(1).into_reclaiming())
    }

    /// What a run did to the vacated position, in the order the store answered.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Did {
        /// The move read its mark.
        ReadMark,
        /// …and that mark was the second mover's pre-mark.
        MetPremark,
        /// …or the restored one.
        MetRestored,
        /// The move landed.
        Adopted,
        /// The other writer's change of the mark landed.
        Changed,
        /// The move's own mark, in a commit after it landed.
        Marked {
            landed: bool,
        },
        /// The second mover landed: the placement names the position again.
        NamedAgain,
        /// The move's pass stopped before its end.
        Stopped,
        /// The overlapping GC pass began, read the restored mark at the position, settled the position
        /// under a mark of its own, sent its swap of the mark there to `reclaiming`, and ended.
        GcBegan,
        GcMetRestored,
        GcMarked,
        GcSwapped {
            landed: bool,
        },
        GcEnded,
    }

    type Log = Arc<Mutex<Vec<Did>>>;

    /// Whose pass a [`Handle`] serves.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum By {
        Move,
        Gc,
    }

    /// A pass's handle on the store: it logs what the pass does to the vacated position, a read of
    /// the mark that the store refused included. A commit is a task of its own, so one already sent
    /// lands though its pass has stopped. Instance state only (ADR-0035).
    struct Handle {
        store: Arc<SimTikvMetadataStore>,
        log: Log,
        by: By,
        /// How long the answer that the move landed takes, in half hops.
        answer: u32,
        /// The subscriber around the whole run, which holds the spans the simulator parents a new
        /// task to; the one that captures a pass's audit does not.
        outside: Dispatch,
    }

    #[async_trait]
    impl MetadataStore for Handle {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            let answer = self.store.get(key).await;
            let found = answer.as_ref().ok().and_then(Option::as_ref);
            if key == position() && self.by == By::Move {
                let mut log = self.log.lock().unwrap();
                log.push(Did::ReadMark);
                if found == Some(&rival_premark()) {
                    log.push(Did::MetPremark);
                }
                if found == Some(&restored_mark()) {
                    log.push(Did::MetRestored);
                }
            }
            if key == position() && self.by == By::Gc && found == Some(&restored_mark()) {
                self.log.lock().unwrap().push(Did::GcMetRestored);
            }
            answer
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.store.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<ScanPage> {
            self.store.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let adopts = rewrites_placement(&batch);
            let mark = batch.puts.iter().find(|(key, _)| *key == position());
            let marks = mark.is_some();
            let swaps = mark.is_some_and(|(_, mark)| {
                decode_orphan_mark(mark).is_ok_and(|mark| mark.is_reclaiming())
            });
            // The observed mark GC leaves where it reclaimed under a legacy one (#1100) settles
            // nothing a move owes the position.
            let marks = marks
                && !(self.by == By::Gc
                    && mark.is_some_and(|(_, mark)| {
                        decode_orphan_mark(mark).is_ok_and(|mark| mark.is_observed())
                    }));
            let (store, log, by) = (Arc::clone(&self.store), Arc::clone(&self.log), self.by);
            let commit = async move {
                let outcome = store.commit(batch).await?;
                let landed = outcome == CommitOutcome::Committed;
                let did = match by {
                    By::Move if adopts => landed.then_some(Did::Adopted),
                    By::Move => marks.then_some(Did::Marked { landed }),
                    By::Gc if swaps => Some(Did::GcSwapped { landed }),
                    By::Gc => (marks && landed).then_some(Did::GcMarked),
                };
                log.lock().unwrap().extend(did);
                Ok(outcome)
            };
            let sent =
                tracing::dispatcher::with_default(&self.outside, || madsim::task::spawn(commit));
            let outcome = sent.await.expect("the commit's task ends");
            if adopts && self.answer > 0 && matches!(outcome, Ok(CommitOutcome::Committed)) {
                madsim::time::sleep(HALF_HOP * self.answer).await;
            }
            outcome
        }
    }

    /// The second mover's pre-mark, stamped by the clock the first move reads.
    fn rival_premark() -> Bytes {
        let mark = OrphanMark::structured(NOW, "repoint:the-second-mover").unwrap();
        encode_orphan_mark(&mark)
    }

    fn fresh_mark() -> Bytes {
        encode_orphan_mark(&OrphanMark::legacy(NOW))
    }

    /// The other writer: `change` the unreadable `mark`, and clear any record beside it, `at` half
    /// hops from now.
    async fn change_mark(
        store: Arc<SimTikvMetadataStore>,
        log: Log,
        mark: Bytes,
        change: Change,
        at: u32,
        stray: bool,
    ) {
        // Zero means now (see `RESTORE_NEMESIS_SPAN`).
        if at > 0 {
            madsim::time::sleep(HALF_HOP * at).await;
        }
        let batch = WriteBatch::new().require(position(), mark);
        let batch = match change {
            Change::Replaced => batch.put(position(), encode_orphan_mark(&OrphanMark::legacy(1))),
            Change::Cleared => batch.delete(position()),
            Change::Restored => batch.put(position(), restored_mark()),
        };
        let batch = if stray { batch.delete(record()) } else { batch };
        // No writer replaces the mark, but the move's commit may hold its key while it lands.
        while store.commit(batch.clone()).await.unwrap() == CommitOutcome::Conflict {
            madsim::time::sleep(HALF_HOP).await;
        }
        log.lock().unwrap().push(Did::Changed);
    }

    /// The second mover: as soon as it sees the first one's placement, take the fragment back to the
    /// vacated position by the pre-mark rule — pre-mark it, deleting what the first one recorded as
    /// owed there, then place it there and delete the pre-mark in one commit — and give up if the
    /// first never lands, the pre-mark loses, or the position's mark is one no mover replaces. Once
    /// the pre-mark stands the placement lands: the first mover and GC, the only other writers here
    /// by then, leave it byte for byte.
    async fn move_back(store: Arc<SimTikvMetadataStore>, log: Log, before: Bytes) {
        let root = inode_key(INODE);
        let mut moved = before.clone();
        for _ in 0..4 * SPAN {
            if moved != before {
                break;
            }
            moved = store.get(&root).await.unwrap().expect("the root");
        }
        if moved == before {
            return;
        }
        let pins = WriteBatch::new().require(root.clone(), moved.clone());
        let mark = match store.get(&position()).await {
            Ok(mark) => mark,
            // One the store refuses to return is no more a mover's to replace.
            Err(fault) if fault.is::<ValueCeilingExceeded>() => return,
            Err(fault) => panic!("the simulated store never fails: {fault}"),
        };
        let pins = match mark {
            None => pins.require_absent(position()),
            Some(mark) if decode_orphan_mark(&mark).is_ok_and(|mark| !mark.is_reclaiming()) => {
                pins.require(position(), mark)
            }
            Some(_) => return,
        };
        let premark = rival_premark();
        let premarked = pins.put(position(), premark.clone()).delete(record());
        if store.commit(premarked).await.unwrap() == CommitOutcome::Conflict {
            return;
        }
        // As long as its write of the fragment would take.
        madsim::time::sleep(HALF_HOP * 2).await;
        let stands = store.get(&position()).await.unwrap();
        assert_eq!(
            stands,
            Some(premark.clone()),
            "another writer overwrote the second mover's pre-mark"
        );
        let was: InodeRecord = metadata::decode(&moved).unwrap();
        let back = InodeRecord {
            version: was.version + 1,
            ..metadata::decode(&before).unwrap()
        };
        let left = was.chunk_map.as_flat().unwrap()[0].placement[usize::from(VACATED)];
        let adopt = WriteBatch::new()
            .require(root.clone(), moved)
            .require(position(), premark)
            .put(root, metadata::encode(&back))
            .delete(position())
            .put(orphan_key(left, frag(VACATED)), fresh_mark());
        let landed = store.commit(adopt).await.unwrap();
        assert_eq!(
            landed,
            CommitOutcome::Committed,
            "the second mover's pre-mark did not survive to its placement"
        );
        log.lock().unwrap().push(Did::NamedAgain);
    }

    /// What else is at work, or goes wrong, around the move and the change of the mark: each instant
    /// in half hops from the run's start.
    #[derive(Clone, Copy, Debug, Default)]
    struct Around {
        /// How long the move waits to hear that it landed: what the others may fall in, between its
        /// two commits.
        answer: u32,
        /// A second mover is at work.
        rival: bool,
        /// The move's pass stops then, if it has not ended.
        stops: Option<u32>,
        /// A GC pass over the whole fleet begins then.
        gc: Option<u32>,
        /// An older custodian's settlement record stands at the position, and the store refuses to
        /// return it. The writer that changes the mark clears it.
        stray: bool,
    }

    /// Where a run's schedule fell, as the log shows it.
    #[derive(Clone, Copy, Debug, Default)]
    struct Reached {
        /// The mark changed after the move read it and before the move landed.
        under_the_move: bool,
        /// …after the move landed and before it read the mark again.
        after_the_move: bool,
        /// …after the move's last read of it, which named it.
        left: bool,
        /// The move's own mark lost to the second mover.
        beaten: bool,
        /// The move read the second mover's pre-mark, still standing.
        met_premark: bool,
        /// The second mover landed after the mark had changed.
        named_again: bool,
        /// The pass stopped after the move landed, with the mark changed and not settled.
        stopped_between: bool,
        /// The move lost to the change of a mark it could require.
        lost: bool,
        /// The move was held, for a record that nobody could read stood beside such a mark.
        held: bool,
        /// A GC pass began before the move landed.
        gc_early: bool,
        /// Between the move's two commits, a GC pass settled the position itself.
        gc_settled: bool,
        /// …and, having read the ledger once the mark was old and past its grace, went on to send its
        /// swap of that old mark, which lost.
        gc_swapped: bool,
        /// A GC pass that came to settle what the move recorded found the restored mark there.
        gc_met_restored: bool,
    }

    /// One move off server 1, whose mark is damaged, against `change` landing about `changed_at` half
    /// hops in, with whatever is `around` them. Asserts the property and says what the schedule
    /// reached.
    async fn race(damage: Damage, change: Change, changed_at: u32, around: Around) -> Reached {
        let at = format!("{damage:?}, {change:?} at {changed_at}, {around:?}");
        let clock = ManualClock::new(NOW);
        let d = servers_on(&clock);
        let store = Arc::new(SimTikvMetadataStore::new());
        write_rs_2_1(&*store, &fleet_of(&d)).await;
        let before = store.get(&inode_key(INODE)).await.unwrap().unwrap();
        // Certified long ago, so GC's gate is open and the pass's cleanup leg walks nothing.
        let marker = Marker::new(None, 0).expect("generation none is a marker's");
        let seeded = WriteBatch::new()
            .put(position(), damage.mark())
            .put(MARKER_KEY.to_vec(), marker.encode());
        let seeded = if around.stray {
            seeded.put(record(), Damage::Refused.mark())
        } else {
            seeded
        };
        assert_eq!(
            store.commit(seeded).await.unwrap(),
            CommitOutcome::Committed
        );
        repair::enqueue_repair(&*store, CHUNK, "health")
            .await
            .unwrap();

        let log = Log::default();
        let (writes, logs) = (Arc::clone(&store), Arc::clone(&log));
        let stray = around.stray;
        let changed = change_mark(writes, logs, damage.mark(), change, changed_at, stray);
        let mut writers = vec![madsim::task::spawn(changed)];
        if around.rival {
            let back = move_back(Arc::clone(&store), Arc::clone(&log), before);
            writers.push(madsim::task::spawn(back));
        }
        let handle = |by| Handle {
            store: Arc::clone(&store),
            log: Arc::clone(&log),
            by,
            answer: around.answer,
            outside: tracing::dispatcher::get_default(Dispatch::clone),
        };
        let (meta, gc_meta) = (handle(By::Move), handle(By::Gc));
        let audit = AuditCapture::default();
        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-vacated-mark").await;
        let (topology, fleet) = healthy_view(VACATED, &d);
        let ctx = ReconstructionContext {
            meta: &meta,
            fleet: &fleet,
            topology: &topology,
            unreachable: &[],
            clock: &clock,
            staged_write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: wyrd_custodian::Tombstone::Retain,
        };
        let whole: [(DServerId, &dyn ChunkStore); 4] =
            [(0, &d[0]), (1, &d[1]), (2, &d[2]), (3, &d[3])];
        let gc = GcContext {
            meta: &gc_meta,
            fleet: &whole,
            grace_window_millis: GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let did = |did| log.lock().unwrap().push(did);
        let moving = async {
            let pass = reconcile_step(&zone, &custodian, None, None, Some(&ctx), None, None, NOW)
                .with_subscriber(Dispatch::new(
                    tracing_subscriber::registry().with(audit.clone()),
                ));
            // Past the end of any pass, unless it is to stop.
            let stops = around.stops.unwrap_or(100 * SPAN);
            let ended = madsim::time::timeout(HALF_HOP * stops, pass).await.ok();
            if ended.is_none() {
                did(Did::Stopped);
                madsim::time::sleep(HALF_HOP * LANDS).await;
            }
            ended
        };
        let collecting = async {
            let Some(begins) = around.gc else { return };
            madsim::time::sleep(HALF_HOP * begins).await;
            did(Did::GcBegan);
            reconcile_step(&zone, &custodian, Some(&gc), None, None, None, None, NOW)
                .await
                .expect("the GC pass never fails");
            did(Did::GcEnded);
        };
        let (ended, ()) = futures_util::future::join(moving, collecting).await;
        for writer in writers {
            writer.await.expect("a writer ends");
        }

        let log = log.lock().unwrap().clone();
        let at = format!("{at}: {log:?}");
        let last = |did: Did| log.iter().rposition(|event| *event == did);
        let adopted = last(Did::Adopted);
        let changed = last(Did::Changed).expect("the mark changed");
        let first_read = log.iter().position(|did| *did == Did::ReadMark);
        let read = last(Did::ReadMark);
        // Only a change that came after the move, and after its last read, may be left as it is.
        let left = Some(changed) > read && Some(changed) > adopted;
        let placement = read_inode(&*store).await.chunk_map.as_flat().unwrap()[0]
            .placement
            .clone();
        let named = placement[usize::from(VACATED)] == DServerId::from(VACATED);
        // Under a restored mark what the move recorded says that a grace is owed. A move that met that
        // mark already as it landed recorded nothing: the reclaim was decided, and GC finishes it.
        let restored = matches!(change, Change::Restored) && adopted.is_some();
        let decided = log.iter().position(|did| *did == Did::MetRestored);
        let decided = decided.is_some() && decided < adopted;
        let as_young = |mark: Option<Bytes>| {
            if restored {
                assert_eq!(mark, Some(restored_mark()), "it was replaced ({at})");
                return;
            }
            let mark = mark.unwrap_or_else(|| panic!("a vacated position has no mark ({at})"));
            let mark = decode_orphan_mark(&mark).expect("one of the three shapes");
            assert_eq!(mark.orphaned_at_millis(), NOW, "an older mark ({at})");
        };
        let ended = ended.map(|answer| answer.expect("the move's pass never fails"));
        let held = {
            let lines = audit.lines.lock().unwrap();
            let action = |line: &BTreeMap<String, String>| line.get("action").cloned();
            lines
                .iter()
                .any(|line| action(line).as_deref() == Some("unreadable-vacated-record"))
        };
        assert!(!held || around.stray && adopted.is_none(), "{at}");
        if let Some(answer) = ended {
            // The move lands, unless it was held or the mark it requires changed under it.
            let lands = !held
                && match damage {
                    Damage::Refused => true,
                    Damage::Undecodable => adopted.is_some(),
                };
            let expected = if lands {
                Reconciled::Changed
            } else {
                Reconciled::Blocked
            };
            assert_eq!(answer, expected, "{at}");
            let action = |action: &str| {
                let lines = audit.lines.lock().unwrap();
                let named = lines.iter().filter(|line| {
                    line.get("action").map(String::as_str) == Some(action)
                        && line.get("mark").map(String::as_bytes) == Some(&position()[..])
                });
                named.count()
            };
            // One that does not decode is GC's to name, as at any other position.
            let named_left = action("unreadable-vacated-mark");
            let names = left && damage == Damage::Refused && !held;
            assert_eq!(named_left, usize::from(names), "named if left ({at})");
            assert_eq!(action("unsettled-vacated-mark"), 0, "settled ({at})");
            // By the move itself, whatever pass comes next.
            if !left && !named && !decided {
                as_young(store.get(&position()).await.unwrap());
            }
        }

        // Whoever settles it, the position ends under a mark as young as the move, which costs the
        // fragment nothing inside its grace, and nothing keeps the fragment after; or under none,
        // where a placement names it, and the fragment stays. Beside a restored mark nobody settles it
        // inside the grace: that mark and what the move recorded stand, and no pass certifies. The
        // first pass comes at once.
        for (now, held) in [
            (NOW, !decided),
            (NOW + GRACE - 1, !decided),
            (NOW + GRACE + 1, named),
        ] {
            let kept = d[usize::from(VACATED)].get_fragment(frag(VACATED)).await;
            let kept = kept.unwrap().is_some();
            assert!(kept || decided, "gone before GC at {now} ({at})");
            let swept = reconcile_step(&zone, &custodian, Some(&gc), None, None, None, None, now);
            let answer = swept.await.expect("the GC pass never fails");
            let waits = restored && held;
            let certified = answer == Reconciled::Satisfied;
            assert!(!waits || !certified, "certified at {now} ({at})");
            let kept = d[usize::from(VACATED)].get_fragment(frag(VACATED)).await;
            assert_eq!(kept.unwrap().is_some(), held, "GC at {now} ({at})");
            let mark = store.get(&position()).await.unwrap();
            if !named && held {
                as_young(mark);
            } else if adopted.is_some() && named {
                assert_eq!(mark, None, "a named position is marked ({at})");
            } else if adopted.is_some() {
                // Reclaimed, and under a mark with no event every time: the move's own, the old
                // one put in its place, or the `reclaiming` mark made of either. So the key is not
                // deleted with the fragment: it holds the observed mark of the pass that
                // reclaimed, which the first pass a late-write deadline after it sweeps (#1100).
                // A reclaim already decided is carried out at `NOW`, by the overlapping pass or
                // the first one here, and the second pass here comes after that deadline.
                let reclaimed_at = if decided { NOW } else { now };
                let observed = (now < reclaimed_at + LATE_WRITE_DEADLINE_MILLIS)
                    .then(|| encode_orphan_mark(&OrphanMark::observed(reclaimed_at)));
                assert_eq!(mark, observed, "a reclaimed position's mark ({at})");
            }
            let recorded = store.get(&record()).await.unwrap();
            let stands = waits.then(fresh_mark);
            assert_eq!(recorded, stands, "what the move recorded, at {now} ({at})");
        }
        // And nothing keeps the ledger's entry after the fragment: one pass a late-write deadline
        // after the last one here sweeps the observed mark that pass left, where it reclaimed.
        if adopted.is_some() && !named {
            let now = NOW + GRACE + 1 + LATE_WRITE_DEADLINE_MILLIS;
            let swept = reconcile_step(&zone, &custodian, Some(&gc), None, None, None, None, now);
            let answer = swept.await.expect("the GC pass never fails");
            let owed = if decided {
                Reconciled::Satisfied
            } else {
                Reconciled::Changed
            };
            assert_eq!(
                answer, owed,
                "the pass that sweeps the observed mark ({at})"
            );
            let mark = store.get(&position()).await.unwrap();
            assert_eq!(mark, None, "a reclaimed position stays marked ({at})");
        }

        let landed = last(Did::Marked { landed: true });
        let (stopped, gc) = (last(Did::Stopped), last(Did::GcBegan));
        let (settled, swap) = (last(Did::GcMarked), last(Did::GcSwapped { landed: false }));
        Reached {
            under_the_move: first_read < Some(changed) && Some(changed) < adopted,
            after_the_move: adopted < Some(changed) && Some(changed) < read,
            left,
            beaten: log.contains(&Did::Marked { landed: false }),
            met_premark: log.contains(&Did::MetPremark),
            named_again: last(Did::NamedAgain) > Some(changed),
            stopped_between: adopted.is_some()
                && stopped > adopted
                && stopped > Some(changed)
                && landed.is_none(),
            lost: ended.is_some() && adopted.is_none() && !held,
            held,
            gc_early: gc.is_some() && gc < adopted,
            gc_settled: adopted.is_some() && settled > adopted && settled < read,
            gc_swapped: adopted.is_some() && swap > adopted && swap < read,
            gc_met_restored: !decided && adopted.is_some() && last(Did::GcMetRestored) > adopted,
        }
    }

    /// The campaign leg: the seed draws why the mark cannot be read, what becomes of it, when, and
    /// what is around the move, each drawn on its own: how long the move waits to hear it landed; a
    /// second mover that takes the fragment back; an instant the move's pass stops; one a GC pass
    /// begins; and a record nobody can read, from an older custodian, at the position.
    pub(super) async fn prop_an_unreadable_vacated_mark_never_costs_the_grace(
        rng: &mut ChaCha8Rng,
    ) {
        let mut either = || rng.next_u32().is_multiple_of(2);
        let damage = if either() {
            Damage::Refused
        } else {
            Damage::Undecodable
        };
        let rival = either();
        let change = match rng.next_u32() % 3 {
            0 => Change::Replaced,
            1 => Change::Cleared,
            _ => Change::Restored,
        };
        let changed_at = rng.next_u32() % SPAN;
        // Half of the time, an instant within `span`.
        let mut within = |span: u32| {
            let drawn = rng.next_u32() % (2 * span);
            (drawn < span).then_some(drawn)
        };
        let around = Around {
            answer: within(ANSWER).unwrap_or_default(),
            rival,
            stops: within(SPAN),
            gc: within(SPAN),
            stray: rng.next_u32().is_multiple_of(4),
        };
        race(damage, change, changed_at, around).await;
    }

    /// **Every schedule the property is about is genuinely REACHED**: the mark changes under the
    /// move, between the move and its second read, and after that read; the second mover lands, beats
    /// the move's own mark, and has its pre-mark read by the move; the pass stops between the move's
    /// two commits; the move loses to the change of a mark it could require; the move is held over a
    /// record nobody can read, whose clearing lets it go on in another run; and between the two
    /// commits a GC pass settles the position itself, and one sends its swap of an old mark there as
    /// well, whether that pass began before the move landed or after; and a GC pass that reads what the
    /// move recorded finds the restored mark still there. Asserts the property at every point it walks:
    ///
    /// - the change, over the whole pass; and wherever it fell under the move, a second mover and the
    ///   first one's wait beside it;
    /// - for the first change under the move, one of a mark that does not decode, and the instant the
    ///   pass stops;
    /// - the instant a GC pass begins, while the move waits to hear that it landed. For the first
    ///   change under the move, the pass finds the changed mark wherever it begins; for one early or
    ///   late in that wait, the pass can find the mark unreadable where it reads the ledger and
    ///   changed where it settles the position.
    pub(super) async fn prop_an_unreadable_vacated_mark_race_reaches_every_schedule() {
        /// The step of the walks over a stop and over a GC pass: finer than any stretch they are to
        /// land in. The campaign leg draws every instant.
        const EVERY: usize = 3;
        /// The longest a second mover's whole move makes the first one wait.
        const RIVAL: u32 = 16;
        let mut reached = Vec::new();
        for change in [Change::Replaced, Change::Cleared, Change::Restored] {
            // No mover takes a position back over a restored mark, however long the first one waits.
            let rival_waits = match change {
                Change::Replaced | Change::Cleared => RIVAL,
                Change::Restored => 1,
            };
            let (mut under_the_move, mut after_the_move) = (None, None);
            for changed_at in 0..SPAN {
                let alone = race(Damage::Refused, change, changed_at, Around::default()).await;
                reached.push(alone);
                if alone.after_the_move {
                    after_the_move.get_or_insert(changed_at);
                }
                if alone.under_the_move {
                    under_the_move.get_or_insert(changed_at);
                    for answer in 0..rival_waits {
                        let rival = Around {
                            answer,
                            rival: true,
                            ..Around::default()
                        };
                        reached.push(race(Damage::Refused, change, changed_at, rival).await);
                    }
                }
            }
            let under_the_move = under_the_move.expect("the mark changed under the move");
            let after_the_move = after_the_move.expect("the mark changed after the move");
            let alone = Around::default();
            reached.push(race(Damage::Undecodable, change, under_the_move, alone).await);
            for changed_at in [0, under_the_move, after_the_move] {
                let stray = Around {
                    stray: true,
                    ..Around::default()
                };
                reached.push(race(Damage::Refused, change, changed_at, stray).await);
            }
            for instant in (0..SPAN).step_by(EVERY) {
                let stops = Around {
                    stops: Some(instant),
                    ..Around::default()
                };
                let gc = Around {
                    answer: ANSWER,
                    gc: Some(instant),
                    ..Around::default()
                };
                let (early, late) = (ANSWER / 3, 2 * ANSWER / 3);
                for (damage, changed_at, around) in [
                    (Damage::Refused, under_the_move, stops),
                    (Damage::Refused, under_the_move, gc),
                    (Damage::Refused, after_the_move + early, gc),
                    (Damage::Undecodable, after_the_move + late, gc),
                ] {
                    reached.push(race(damage, change, changed_at, around).await);
                }
            }
        }
        let any = |of: fn(&Reached) -> bool| reached.iter().any(of);
        assert!(any(|run| run.under_the_move), "{reached:?}");
        assert!(any(|run| run.after_the_move), "{reached:?}");
        assert!(any(|run| run.left), "{reached:?}");
        assert!(any(|run| run.beaten), "{reached:?}");
        assert!(any(|run| run.met_premark), "{reached:?}");
        assert!(any(|run| run.named_again), "{reached:?}");
        assert!(any(|run| run.stopped_between), "{reached:?}");
        assert!(any(|run| run.lost), "{reached:?}");
        assert!(any(|run| run.held), "{reached:?}");
        assert!(any(|run| run.gc_met_restored), "{reached:?}");
        for began_before in [true, false] {
            let gc = |of: fn(&Reached) -> bool| {
                let mut began = reached.iter().filter(|run| run.gc_early == began_before);
                began.any(of)
            };
            assert!(gc(|run| run.gc_settled), "{began_before}: {reached:?}");
            assert!(gc(|run| run.gc_swapped), "{began_before}: {reached:?}");
        }
    }
}

// ---- property 28: D servers that were down when the role started return one by one (#562) ----

/// The deployed role's own loop (`CustodianService::run_reconstruction_until`) over a fleet its
/// startup dials (`connect_fleet`) found short. Every pass dials the missing servers again, all at
/// once, and one that connects changes the fleet that decides whether GC may run. So these rows
/// hold what GC must not lose while that fleet changes under it:
///
/// * the servers return one by one, at instants the seed draws, so that in some passes one dial
///   connects while another is refused or runs out its timeout. Until the last is back, GC touches
///   nothing, and every pass counts exactly the servers that are down as unreachable;
/// * the lookup of a server's name can outlast any number of passes. It is one dial all the while,
///   and connects once the lookup is over;
/// * one of them then drops again, anywhere in a pass, and returns: GC pauses and resumes;
/// * throughout, a referenced fragment and one inside its grace window are kept, and no chunk is
///   reported lost;
/// * a role whose term is over collects nothing, though its own dials make the fleet whole.
///
/// The gRPC client and the binary are driven over real sockets in
/// `crates/server/tests/custodian_reconnects_a_peer.rs`; here [`Peer`] answers in their place, and
/// the seed decides who is reachable when. One clock, the simulated wall clock
/// ([`sim_now_millis`]), stamps and judges every lease and mark, as the deployed role's does.
mod late_server_rows {
    use super::*;
    use wyrd_custodian::gc::G_ORPHAN_MILLIS;
    use wyrd_custodian::ReconcileError;
    use wyrd_server::custodian::{
        connect_fleet, AbsentDServer, ConfiguredDServer, CustodianService, DServerConnector,
    };
    use wyrd_server::logging::LogConfig;
    use wyrd_traits::TransientFault;

    const FLEET: usize = 4;
    const INTERVAL: Duration = Duration::from_millis(100);
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
    /// The longest from one pass's dials to the next one's, in milliseconds: the interval, one
    /// connect timeout for every dial or for the one connected server that is down, and well over
    /// what the pass's own calls take, a few milliseconds each. Two timeouts do not fit.
    const PASS: u64 = 100 + 2_000 + 500;
    /// How long a pass can last in which a connected server goes silent after its probe: the reads
    /// scrub, repair and GC each make of it run out a timeout.
    const PASS_OVER_A_DROP: u64 = PASS + 3 * 2_000;
    /// The longest a role may run before its leg fails, in simulated time.
    const ROLE_BOUND: Duration = Duration::from_secs(600);

    /// `LIVE + i` is the one chunk of an object with both its fragments on server `i`, so it is out
    /// of reach exactly while that server is.
    const LIVE: ChunkId = 0x5620_0000;
    /// Two crashed writes, each with a fragment on every server. The lease of the second runs out
    /// during the second outage.
    const LEAKED: ChunkId = 0x5621_0000;
    const LEAKED_LATER: ChunkId = 0x5621_0001;
    /// A fragment unreferenced so lately that its grace window outlasts the second outage.
    const YOUNG: ChunkId = 0x5622_0000;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Link {
        Up,
        /// Nothing listens there: a call fails at once.
        Refused,
        /// Nothing answers there: a call runs out its whole timeout.
        Silent,
        /// The server's name is being looked up, for as long as this lasts. Only a dial needs the
        /// lookup, so only a server no dial has reached yet can be down in this way.
        Unresolved,
    }

    /// One D server behind a link that can be down. A call over it is answered as the gRPC client
    /// answers one: served after a hop, or the transient fault of a server out of reach. A store
    /// handed out while the link was up works again once it is back, as a gRPC channel does.
    struct Peer {
        disk: MemDServer,
        hop: Duration,
        link: Mutex<Link>,
        /// Every dial, the startup one included: when it began, and whether it connected.
        dials: Mutex<Vec<(u64, bool)>>,
    }

    impl Peer {
        async fn call(&self) -> Result<()> {
            madsim::time::sleep(self.hop).await;
            let link = *self.link.lock().unwrap();
            if link == Link::Silent {
                madsim::time::sleep(CONNECT_TIMEOUT).await;
            }
            match link {
                Link::Up => Ok(()),
                Link::Refused | Link::Silent | Link::Unresolved => Err(Box::new(
                    TransientFault::new("the D server is out of reach"),
                )),
            }
        }

        fn holds(&self, chunk: ChunkId, index: u16) -> bool {
            let frags = self.disk.frags.lock().unwrap();
            frags.contains_key(&FragmentId { chunk, index })
        }
    }

    #[async_trait]
    impl ChunkStore for Peer {
        async fn put_fragment(
            &self,
            id: FragmentId,
            fragment: Bytes,
            deadline_millis: Option<u64>,
        ) -> Result<()> {
            self.call().await?;
            self.disk.put_fragment(id, fragment, deadline_millis).await
        }

        async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
            self.call().await?;
            self.disk.get_fragment(id).await
        }

        async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
            self.call().await?;
            self.disk.list_fragments().await
        }

        async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
            self.call().await?;
            self.disk.delete_fragment(id).await
        }

        async fn health(&self) -> Result<Health> {
            self.call().await?;
            self.disk.health().await
        }
    }

    /// What the seed decides.
    #[derive(Debug)]
    struct Plan {
        /// The servers that are down when the role starts and how, in the order they return.
        late: Vec<(usize, Link)>,
        /// How long after the role's loop starts, or after the one before it, each returns.
        gaps: Vec<u64>,
        /// Which of them drops again, how, how long after its leases and marks are laid out for
        /// it, and for how long.
        drops: (usize, Link),
        drop_after: u64,
        outage: u64,
        hops: [Duration; FLEET],
    }

    impl Plan {
        fn draw(rng: &mut ChaCha8Rng) -> Self {
            let mut below = |n: u64| u64::from(rng.next_u32()) % n;
            let down = [Link::Refused, Link::Silent, Link::Unresolved];
            // One server stays up, or the role would not start.
            let mut servers: Vec<usize> = (0..FLEET).collect();
            servers.remove(below(FLEET as u64) as usize);
            let count = 2 + below(2) as usize;
            let late: Vec<(usize, Link)> = (0..count)
                .map(|_| {
                    let server = servers.remove(below(servers.len() as u64) as usize);
                    (server, down[below(3) as usize])
                })
                .collect();
            // Whole passes fit before the first return, and between it and the second: in those
            // one late server is in use while another is still absent. The third may return at any
            // time after the second, in the same pass even.
            let mut gaps = vec![PASS + below(PASS), 2 * PASS + below(PASS)];
            gaps.resize_with(count, || below(2 * PASS));
            Self {
                drops: (
                    late[below(count as u64) as usize].0,
                    down[below(2) as usize],
                ),
                late,
                gaps,
                // Longer than laying them out takes, then anywhere in more than one round of the
                // loop.
                drop_after: 50 + below(300),
                outage: PASS_OVER_A_DROP + 2 * PASS + below(PASS),
                hops: std::array::from_fn(|_| Duration::from_millis(1 + below(5))),
            }
        }
    }

    struct Cluster {
        store: SimTikvMetadataStore,
        peers: [Arc<Peer>; FLEET],
        /// How many servers are down, from each instant that changed on.
        down: Mutex<Vec<(u64, usize)>>,
    }

    /// The transport: an endpoint is the server's index.
    #[async_trait]
    impl DServerConnector for Cluster {
        async fn connect(&self, endpoint: &str, timeout: Duration) -> Result<Arc<dyn ChunkStore>> {
            assert_eq!(timeout, CONNECT_TIMEOUT, "the operator's connect timeout");
            let peer = &self.peers[endpoint.parse::<usize>()?];
            // Noted as it begins: the role gives a silent dial up before it answers.
            let dial = {
                let mut dials = peer.dials.lock().unwrap();
                dials.push((sim_now_millis(), false));
                dials.len() - 1
            };
            while *peer.link.lock().unwrap() == Link::Unresolved {
                sleep_millis(10).await;
            }
            peer.call().await?;
            peer.dials.lock().unwrap()[dial].1 = true;
            Ok(Arc::clone(peer) as Arc<dyn ChunkStore>)
        }
    }

    impl Cluster {
        /// The fleet with everything the rows look at on it, all servers up, and the marks and
        /// leases that go with it.
        async fn new(plan: &Plan) -> Self {
            let cluster = Self {
                store: SimTikvMetadataStore::new(),
                peers: plan.hops.map(|hop| {
                    Arc::new(Peer {
                        disk: MemDServer::default(),
                        hop,
                        link: Mutex::new(Link::Up),
                        dials: Mutex::default(),
                    })
                }),
                down: Mutex::default(),
            };
            open_the_gate(&cluster.store).await;
            for (id, peer) in (0..).zip(&cluster.peers) {
                for index in 0..2 {
                    let bytes = write::encode_ec_fragment(live(id).chunk, index, 1, 1, b"live");
                    let frag = FragmentId { index, ..live(id) };
                    peer.disk.put_fragment(frag, bytes, None).await.unwrap();
                }
                let record = InodeRecord {
                    size: 4,
                    chunk_map: vec![ChunkRef {
                        id: live(id).chunk,
                        scheme: EcScheme::ReedSolomon { k: 1, m: 1 },
                        len: 4,
                        placement: vec![id, id],
                    }]
                    .into(),
                    state: InodeState::Committed,
                    version: 1,
                    ..Default::default()
                };
                let name = format!("live-{id}");
                let outcome =
                    metadata::create(&cluster.store, ROOT, &name, INODE + id, &record).await;
                assert_eq!(outcome.unwrap(), CommitOutcome::Committed);
                // A stale mark on a fragment, long past its grace: only the reference protects it.
                let stale = sim_now_millis() - 2 * G_ORPHAN_MILLIS;
                mark_orphaned(&cluster.store, id, live(id), stale)
                    .await
                    .unwrap();
            }
            cluster
        }

        /// A crashed write: a fragment on every server, and the one lease that accounts for all.
        async fn leak(&self, chunk: ChunkId, lease_expiry_millis: u64) {
            for (index, peer) in (0..).zip(&self.peers) {
                let id = FragmentId { chunk, index };
                let bytes = Bytes::from_static(b"never committed");
                peer.disk.put_fragment(id, bytes, None).await.unwrap();
            }
            let lease = lease_until(lease_expiry_millis);
            metadata::put_pending(&self.store, chunk, &lease)
                .await
                .unwrap();
        }

        /// How many of the crashed write's fragments are left, and its lease entry.
        async fn leaked(&self, chunk: ChunkId) -> (usize, Option<Bytes>) {
            let entry = self.store.get(&metadata::pending_key(chunk)).await.unwrap();
            let held = (0..).zip(&self.peers).filter(|(i, p)| p.holds(chunk, *i));
            (held.count(), entry)
        }

        /// Nothing of the crashed write is reclaimed, and its lease entry is as it was written.
        async fn assert_untouched(&self, chunk: ChunkId, lease_expiry_millis: u64, when: &str) {
            let entry = metadata::encode(&lease_until(lease_expiry_millis));
            assert_eq!(
                self.leaked(chunk).await,
                (FLEET, Some(entry)),
                "{when}: GC ran over part of the fleet"
            );
        }

        async fn assert_reclaimed(&self, chunk: ChunkId, when: &str) {
            assert_eq!(
                self.leaked(chunk).await,
                (0, None),
                "{when}: every server answers again, and GC has not resumed"
            );
        }

        fn set(&self, server: usize, link: Link) {
            *self.peers[server].link.lock().unwrap() = link;
            let up = |peer: &&Arc<Peer>| *peer.link.lock().unwrap() == Link::Up;
            let down = FLEET - self.peers.iter().filter(up).count();
            self.down.lock().unwrap().push((sim_now_millis(), down));
        }

        /// The server goes down, and a health report queues the chunk that is only there.
        async fn lose(&self, (server, link): (usize, Link)) {
            self.set(server, link);
            repair::enqueue_repair(&self.store, LIVE + server as ChunkId, "health")
                .await
                .unwrap();
        }

        /// The role's startup dials.
        async fn connect(&self) -> (Vec<ConfiguredDServer>, Vec<AbsentDServer<'_>>) {
            let each = |item: fn(usize) -> String| (0..FLEET).map(item).collect::<Vec<_>>();
            let (endpoints, domains) = (each(|i| i.to_string()), each(|i| format!("domain-{i}")));
            let ids: Vec<u64> = (0..FLEET as u64).collect();
            let require = |_: usize, _: &[u64], _: &[String]| Ok(());
            let dials = connect_fleet(self, &endpoints, &ids, &domains, CONNECT_TIMEOUT, require);
            madsim::time::timeout(ROLE_BOUND, dials)
                .await
                .expect("the startup dials are given up in time")
                .unwrap()
        }

        /// The least and the most servers that were down at any one time from `from` to `to`.
        fn down_between(&self, from: u64, to: u64) -> (usize, usize) {
            let down = self.down.lock().unwrap();
            let before = down.iter().rposition(|(at, _)| *at <= from).unwrap_or(0);
            let within = down[before..].iter().take_while(|(at, _)| *at <= to);
            let counts: Vec<usize> = within.map(|(_, count)| *count).collect();
            (*counts.iter().min().unwrap(), *counts.iter().max().unwrap())
        }
    }

    fn live(server: DServerId) -> FragmentId {
        FragmentId {
            chunk: LIVE + ChunkId::from(server),
            index: 0,
        }
    }

    fn lease_until(lease_expiry_millis: u64) -> PendingEntry {
        PendingEntry {
            lease_expiry_millis,
            owner: None,
            staged: None,
        }
    }

    /// The role's log, line by line, each with the instant it was written.
    #[derive(Clone, Default)]
    struct RoleLog(Arc<Mutex<Vec<(u64, String)>>>);

    impl std::io::Write for RoleLog {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            let text = String::from_utf8_lossy(line).into_owned();
            self.0.lock().unwrap().push((sim_now_millis(), text));
            Ok(line.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl RoleLog {
        /// How many chunks each repair pass counted as short only because of unreachable servers.
        fn unreachable(&self) -> Vec<(u64, usize)> {
            let count = |line: &str| {
                let (_, rest) = line.split_once("gauge.reconstruction_unreachable=")?;
                rest.trim().parse().ok()
            };
            let lines = self.0.lock().unwrap();
            lines
                .iter()
                .filter_map(|(at, line)| Some((*at, count(line)?)))
                .collect()
        }
    }

    /// The role as `wyrd custodian` builds it, its log going to `log`.
    fn role(log: &RoleLog) -> CustodianService {
        let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).unwrap();
        let config = LogConfig::new(Some("warn"), Some("text")).unwrap();
        let log = log.clone();
        CustodianService::with_logging_to(telemetry, &config, move || log.clone())
    }

    async fn sleep_millis(millis: u64) {
        madsim::time::sleep(Duration::from_millis(millis)).await;
    }

    async fn sleep_until(at: u64) {
        let left = at.checked_sub(sim_now_millis());
        sleep_millis(left.expect("an instant still ahead")).await;
    }

    /// The outages, and what each must have cost by its end. Runs beside the role's loop.
    async fn outages(cluster: Arc<Cluster>, plan: Plan, leaked_expiry: u64) {
        // The late servers return. The one that is last is still down when this looks, so no pass
        // can have seen the whole fleet yet.
        for (&(server, _), &gap) in plan.late.iter().zip(&plan.gaps) {
            sleep_millis(gap).await;
            cluster
                .assert_untouched(LEAKED, leaked_expiry, "a server is still down")
                .await;
            cluster.set(server, Link::Up);
        }
        sleep_millis(2 * PASS).await;
        cluster
            .assert_reclaimed(LEAKED, "after the first outage")
            .await;

        // One of them drops again. The second lease runs out once a pass that had already probed
        // the server is over, so every pass that could act on it sees the server is down.
        let dropped = plan.drops.0;
        let drops_at = sim_now_millis() + plan.drop_after;
        let returns_at = drops_at + plan.outage;
        let expiry = drops_at + PASS_OVER_A_DROP;
        cluster.leak(LEAKED_LATER, expiry).await;
        // Unreferenced at a time that keeps it for a while after the server is back.
        let young = FragmentId {
            chunk: YOUNG,
            index: 0,
        };
        let kept_until = returns_at + 4 * PASS;
        let bytes = Bytes::from_static(b"a reader may still hold this");
        let disk = &cluster.peers[dropped].disk;
        disk.put_fragment(young, bytes, None).await.unwrap();
        let unreferenced = kept_until - G_ORPHAN_MILLIS;
        mark_orphaned(&cluster.store, dropped as u64, young, unreferenced)
            .await
            .unwrap();
        sleep_until(drops_at).await;
        cluster.lose(plan.drops).await;
        sleep_until(returns_at).await;
        assert!(sim_now_millis() > expiry, "the second lease has run out");
        cluster
            .assert_untouched(LEAKED_LATER, expiry, "a server dropped again")
            .await;
        cluster.set(dropped, Link::Up);
        sleep_millis(2 * PASS).await;
        cluster
            .assert_reclaimed(LEAKED_LATER, "after the second outage")
            .await;

        // GC runs again, and keeps the young fragment for exactly its grace.
        sleep_until(kept_until - 1).await;
        assert!(
            cluster.peers[dropped].holds(YOUNG, 0),
            "a fragment inside its grace window was reclaimed"
        );
        sleep_millis(PASS).await;
        assert!(
            !cluster.peers[dropped].holds(YOUNG, 0),
            "the fragment is past its grace window, and GC has not reclaimed it"
        );
    }

    /// The campaign leg: the seed picks which servers are down and how, when each returns, and
    /// where in the loop one of them drops again.
    pub(super) async fn prop_late_servers_return_one_by_one(rng: &mut ChaCha8Rng) {
        let plan = Plan::draw(rng);
        let run = format!("{plan:?}");
        let late = plan.late.clone();
        let cluster = Arc::new(Cluster::new(&plan).await);
        let leaked_expiry = sim_now_millis() - 1;
        cluster.leak(LEAKED, leaked_expiry).await;
        for &down in &plan.late {
            cluster.lose(down).await;
        }

        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-late-servers").await;
        let (configured, absent) = cluster.connect().await;
        assert_eq!(configured.len(), FLEET - late.len(), "{run}");
        assert_eq!(absent.len(), late.len(), "{run}");
        let started = sim_now_millis();
        let operator = madsim::task::spawn(outages(Arc::clone(&cluster), plan, leaked_expiry));
        let log = RoleLog::default();
        let service = role(&log);
        let role = service.run_reconstruction_until(
            &zone,
            &custodian,
            &cluster.store,
            &configured,
            absent,
            FLEET,
            ExpiredPendingPolicy::Reclaim,
            INTERVAL,
            sim_now_millis,
            async { operator.await.expect("the outages ran to their end") },
        );
        madsim::time::timeout(ROLE_BOUND, role)
            .await
            .expect("the role stops once the outages are over")
            .expect("no outage stops the role");

        // Every configured server is in use or counted as unreachable, in every pass: each holds
        // the whole of one queued chunk, so a pass counts as many of those as servers were down.
        let passes = log.unreachable();
        for &(at, counted) in &passes {
            let (least, most) = cluster.down_between(at - PASS, at);
            assert!(
                (least..=most).contains(&counted),
                "a pass counted {counted} unreachable where {least} to {most} were down: {run}"
            );
        }
        for reached in [late.len(), late.len() - 1, 0] {
            assert!(
                passes.iter().any(|&(_, counted)| counted == reached),
                "no pass ran with {reached} servers down: {run}"
            );
        }
        for (at, line) in log.0.lock().unwrap().iter() {
            assert!(!line.contains("DATA IS LOST"), "at {at}: {line}: {run}");
        }

        for (id, peer) in (0..).zip(&cluster.peers) {
            assert!(
                peer.holds(live(id).chunk, 0) && peer.holds(live(id).chunk, 1),
                "GC reclaimed a referenced fragment on server {id}: {run}"
            );
            // Every pass dials every absent server until it connects, and none after that. While a
            // name is looked up, the one dial that waits for it is all of them.
            let dials = peer.dials.lock().unwrap();
            let connected: Vec<bool> = dials.iter().map(|(_, connected)| *connected).collect();
            let (last, failed) = connected.split_last().expect("dialed at startup");
            assert!(
                *last && !failed.contains(&true),
                "server {id} connects once, on its last dial: {dials:?}: {run}"
            );
            if late.contains(&(id as usize, Link::Unresolved)) {
                assert_eq!(dials.len(), 1, "server {id}: a second lookup began: {run}");
                continue;
            }
            let retries = dials.iter().map(|(at, _)| *at).filter(|at| *at >= started);
            let mut last = started;
            for at in retries {
                assert!(
                    at - last <= PASS,
                    "server {id} was not dialed for {} ms: {run}",
                    at - last
                );
                last = at;
            }
        }
        assert_eq!(
            repair::queued_repairs(&cluster.store).await.unwrap(),
            [],
            "every chunk is whole again: {run}"
        );
    }

    /// The fence leg. Servers are down when a role starts and back before its first pass, whose own
    /// dials then make the fleet whole. If its term is over it is stopped there and nothing is
    /// collected; the role that holds the term, over the same fleet, collects the same garbage.
    pub(super) async fn prop_a_deposed_role_collects_nothing(rng: &mut ChaCha8Rng) {
        let plan = Plan::draw(rng);
        let cluster = Cluster::new(&plan).await;
        let expiry = sim_now_millis() - 1;
        cluster.leak(LEAKED, expiry).await;
        let coord = MemCoordination::new();
        let (mut zone, deposed) = elect(&coord, "zone-late-servers").await;
        let current = Custodian::elect(&coord, "zone-late-servers").await.unwrap();
        zone.install(current.leadership());

        for (custodian, is_current) in [(&deposed, false), (&current, true)] {
            for &(server, link) in &plan.late {
                cluster.set(server, link);
            }
            let (configured, absent) = cluster.connect().await;
            assert_eq!(absent.len(), plan.late.len(), "{plan:?}");
            for &(server, _) in &plan.late {
                cluster.set(server, Link::Up);
            }
            let service = role(&RoleLog::default());
            let role = service.run_reconstruction_until(
                &zone,
                custodian,
                &cluster.store,
                &configured,
                absent,
                FLEET,
                ExpiredPendingPolicy::Reclaim,
                INTERVAL,
                sim_now_millis,
                sleep_millis(2 * PASS),
            );
            let answer = madsim::time::timeout(ROLE_BOUND, role)
                .await
                .expect("the role stops when it is told to, or fenced");
            for &(server, _) in &plan.late {
                let dials = cluster.peers[server].dials.lock().unwrap();
                let connected = dials.last().is_some_and(|(_, connected)| *connected);
                assert!(connected, "the role took server {server} in: {plan:?}");
            }
            if is_current {
                answer.expect("the role that holds the term runs on");
                cluster.assert_reclaimed(LEAKED, "under the term").await;
            } else {
                assert!(
                    matches!(answer, Err(ReconcileError::Fenced(_))),
                    "a role whose term is over is stopped: {answer:?}"
                );
                let when = "under a term that is over";
                cluster.assert_untouched(LEAKED, expiry, when).await;
            }
        }
    }
}

// ---- #625: the multipart reaper's seeded Tier-0 rows (proposal 0016 decision 6) ----

/// The reaper's interleavings (`0016:2254-2278`), each forced at the exact reaper step it names
/// by a store that commits one batch of its own there, over the real [`reconcile_step`] with the
/// reaper input and no fleet (the operator one-shot's shape, which runs the reaper and then the
/// retirement leg record-only). Every age is drawn from the run seed.
///
/// * **X60** — a part commit lands between the reaper's two progress reads: read source first
///   (`slot:` then `psum:`), the commit is seen and the session kept.
/// * **X62** — a renewal lands between the reaper's lapsed read and its idle fence: the fence's
///   slot pins turn it into a `Conflict`; the residency ceiling still fences a renewing session.
/// * **X19** — a session is created mid-pass with a live in-flight part: never fenced, its owned
///   entries never walked, none of its positions marked.
/// * **The pre-first-chunk window, both halves** — a production `UploadPart` that reserved its
///   slot and keeps renewing it, its body not yet sending, survives past `W_open` and then
///   commits its part; a request that reserved and crashed becomes reapable once its lease has
///   lapsed and its reservation is older than `W_open`.
/// * **A read fault** in one session's ranges holds that session and never ends the step: the
///   retirement leg still drains an `Aborting` upload in the same pass.
/// * **The Complete race**, both interleavings, over the production Create and Complete: a
///   reaper that fences first leaves the Complete nothing to publish; a Complete that fences
///   first makes the reaper's fence lose, and its published part is never marked.
/// * **A completed slot cycle** between the reads and the idle fence — the known gap the reaper's
///   module doc states; registered `#[ignore]`d until a protocol change closes it.
mod reaper_rows {
    use super::support::SIM_TRANSACTION_TIMED_OUT;
    use super::*;
    use wyrd_core::metadata::{InodeId, SegmentNonce};
    use wyrd_core::multipart::commit::upload_part;
    use wyrd_core::multipart::complete::{
        complete_upload, CompleteError, CompleteRequest, NamedParts, PublishRequest,
    };
    use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
    use wyrd_core::multipart::stage::{reserve_slot, StageClock, StageRequest, StageRuntime};
    use wyrd_core::multipart::WALL_CLOCK_SOURCE;
    use wyrd_core::multipart::{
        decode_admission_record, decode_owned_entry, decode_slot_record, psum_key, psum_range,
        retire_session_range, slot_key, slot_range, AdmissionRecord, AttemptId, Budget,
        CompleteOutcome, CreateOutcome, Digest, PartRecord, PartSummary, Refusal, ReserveOutcome,
        SessionRecord, SessionState, SlotIndex, SlotRecord, UploadPartOutcome, MAX_INFLIGHT_PARTS,
        MPUCTL_KEY,
    };
    use wyrd_custodian::gc::W_WRITE_MILLIS;
    use wyrd_custodian::{ReaperContext, ReaperPolicy};
    use wyrd_testkit::ManualClock;

    const DAY: u64 = 24 * 60 * 60 * 1_000;
    const HOUR: u64 = 60 * 60 * 1_000;
    /// A staging lease's span: what a renewal moves an expiry out to.
    const LEASE: u64 = 60_000;
    const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };

    /// Decode `json` as the record type and re-encode it: the canonical bytes the decoders need.
    macro_rules! canonical {
        ($record:ty, $json:expr) => {{
            let value: $record = metadata::decode($json.as_bytes()).expect("a legal record");
            metadata::encode(&value)
        }};
    }

    fn upload(n: u8) -> UploadId {
        UploadId::new(format!("{n:02x}").repeat(16)).unwrap()
    }

    fn part(n: u32) -> PartNumber {
        PartNumber::new(n).unwrap()
    }

    pub(super) fn ledger(count: u64) -> (Vec<u8>, Bytes) {
        let profile = String::from_utf8(metadata::encode(&Budget::shipped()).to_vec()).unwrap();
        let json = format!(
            "{{\"count\":{count},\"max_sessions\":{},\"profile\":{profile}}}",
            Budget::shipped().max_sessions()
        );
        (MPUCTL_KEY.to_vec(), canonical!(AdmissionRecord, json))
    }

    fn open_session(id: &UploadId, created: u64) -> (Vec<u8>, Bytes) {
        let json = format!(
            "{{\"parent\":42,\"object\":\"bucket/{id}\",\"created_at_millis\":{created},\
             \"clock_source\":\"wall\",\"segment_nonce\":\"{id}\",\"epoch\":0,\"attempts\":0,\
             \"state\":{{\"kind\":\"Open\"}}}}"
        );
        (mpu_key(id), canonical!(SessionRecord, json))
    }

    fn slot(id: &UploadId, n: u32, reserved: u64, lease: u64) -> (Vec<u8>, Bytes) {
        let json = format!(
            "{{\"part_number\":{n},\"attempt_id\":\"{}\",\"reserved_at_millis\":{reserved},\
             \"lease_expiry_millis\":{lease}}}",
            "ab".repeat(16)
        );
        (
            slot_key(id, SlotIndex::new(0).unwrap()),
            canonical!(SlotRecord, json),
        )
    }

    fn chunk(id: ChunkId, placement: [DServerId; 3]) -> ChunkRef {
        ChunkRef {
            id,
            scheme: RS21,
            len: 4_096,
            placement: placement.to_vec(),
        }
    }

    /// Part `n` of `id` over one chunk, committed at `at`: its `part:` and `psum:` records.
    fn committed(id: &UploadId, n: u32, chunk: &ChunkRef, at: u64) -> [(Vec<u8>, Bytes); 2] {
        let chunks = String::from_utf8(metadata::encode(&vec![chunk.clone()]).to_vec()).unwrap();
        let digest = format!("{n:064x}");
        let part_json = format!(
            "{{\"chunks\":{chunks},\"len\":4096,\"digest\":\"{digest}\",\
             \"committed_at_millis\":{at},\"session_epoch\":0}}"
        );
        let summary = format!(
            "{{\"chunks\":1,\"len\":4096,\"digest\":\"{digest}\",\"committed_at_millis\":{at}}}"
        );
        [
            (part_key(id, part(n)), canonical!(PartRecord, part_json)),
            (psum_key(id, part(n)), canonical!(PartSummary, summary)),
        ]
    }

    fn owned(id: &UploadId, n: u32, chunk: &ChunkRef, lease: u64) -> (Vec<u8>, Bytes) {
        let staged = StagedPlacement::new(chunk.scheme, chunk.placement.clone()).unwrap();
        let entry = OwnedEntry::new(id.clone(), lease, staged).to_pending();
        (sidx_key(id, part(n), chunk.id), metadata::encode(&entry))
    }

    fn batch_of(records: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> WriteBatch {
        records
            .into_iter()
            .fold(WriteBatch::new(), |batch, (key, value)| {
                batch.put(key, value)
            })
    }

    /// Where the hooked store commits its batches, or which reads it fails.
    enum Trigger {
        /// Before the second read of either progress range of the session (`slot:` / `psum:`),
        /// counted from the last [`Hooked::count_progress_reads`].
        BetweenProgressReads(UploadId),
        /// Before the first commit that puts this session record — the fence.
        BeforeFenceOf(UploadId),
        /// Before the first read of this session's `slot:` range.
        AtFirstSlotRead(UploadId),
        /// Every paged read under this exact prefix fails, pass after pass.
        FailingReads(Vec<u8>),
        /// The first commit that puts this session record — the fence — is answered with an
        /// outcome the store does not report: the simulated FoundationDB `code` (1021, out of
        /// flight; 1031, possibly still in flight). The batch has landed whole by then
        /// (`lands`), or it has not and is kept for the row to land late
        /// ([`Hooked::land_late`]).
        UnknownFenceOf {
            id: UploadId,
            lands: bool,
            code: i32,
        },
        /// Never: the store is a plain one.
        Never,
    }

    /// Which **production** commit the hooked store holds at its gate, the first time one is
    /// handed to it, until the row's trigger releases it ([`Hooked::fire`]).
    enum Hold {
        /// None.
        Nothing,
        /// The part commit of part `n` of the session: the batch that puts its summary.
        PartCommit(UploadId, PartNumber),
        /// A staging renewal of the session: a batch that puts one of its slots back over bytes
        /// it requires, requires every key it names at bytes (an intent or a reserve requires
        /// one absent), and puts no session record.
        Renewal(UploadId),
    }

    impl Hold {
        fn takes(&self, batch: &WriteBatch) -> bool {
            match self {
                Hold::Nothing => false,
                Hold::PartCommit(id, n) => {
                    let summary = psum_key(id, *n);
                    batch.puts.iter().any(|(key, _)| *key == summary)
                }
                Hold::Renewal(id) => {
                    let slots = slot_range(id);
                    batch.deletes.is_empty()
                        && batch.puts.iter().any(|(key, _)| key.starts_with(&slots))
                        && !batch.puts.iter().any(|(key, _)| key.starts_with(b"mpu:"))
                        && batch.preconditions.iter().all(|pre| pre.expected.is_some())
                }
            }
        }
    }

    /// A [`MemMeta`] that commits `batches` once, in order, at `trigger` — and, when told to
    /// [`Hooked::hold`] a production commit, holds the first one that arrives until `trigger`
    /// releases it, and lets it land before the trigger's own read or commit goes on.
    struct Hooked {
        inner: MemMeta,
        trigger: Trigger,
        batches: Mutex<Vec<WriteBatch>>,
        progress_reads: Mutex<u32>,
        /// At most this many entries a page of the `mpu:` listing, whatever was asked.
        listing_page: usize,
        /// Every paged read from the head of a range, by prefix, in order.
        reads: Mutex<Vec<Vec<u8>>>,
        hold: Mutex<Hold>,
        gate: tokio::sync::Semaphore,
        holding: AtomicBool,
        landed: Mutex<Option<CommitOutcome>>,
        /// Whether [`Trigger::UnknownFenceOf`] has answered its one commit.
        struck: AtomicBool,
        /// The struck fence, when it did not land before the store answered.
        late: Mutex<Option<WriteBatch>>,
    }

    impl Hooked {
        fn new(
            records: Vec<(Vec<u8>, Bytes)>,
            trigger: Trigger,
            batches: impl IntoIterator<Item = WriteBatch>,
        ) -> Self {
            let inner = MemMeta::default();
            inner.kv.lock().unwrap().extend(records);
            Self {
                inner,
                trigger,
                batches: Mutex::new(batches.into_iter().collect()),
                progress_reads: Mutex::new(0),
                listing_page: usize::MAX,
                reads: Mutex::new(Vec::new()),
                hold: Mutex::new(Hold::Nothing),
                gate: tokio::sync::Semaphore::new(0),
                holding: AtomicBool::new(false),
                landed: Mutex::new(None),
                struck: AtomicBool::new(false),
                late: Mutex::new(None),
            }
        }

        /// Offer the struck fence to the store now — a commit still in flight when the store
        /// answered, landing late — and answer what the store makes of it.
        async fn land_late(&self) -> CommitOutcome {
            let batch = self
                .late
                .lock()
                .unwrap()
                .take()
                .expect("a struck fence that had not landed");
            self.inner.commit(batch).await.unwrap()
        }

        /// Hold the first production commit `hold` takes from here on.
        fn hold(&self, hold: Hold) {
            *self.hold.lock().unwrap() = hold;
        }

        /// Count [`Trigger::BetweenProgressReads`]' reads from here: the reaper's, not staging's.
        fn count_progress_reads(&self) {
            *self.progress_reads.lock().unwrap() = 0;
        }

        /// Let the row's other branch run until the held commit is at the gate.
        async fn until_held(&self) {
            for _ in 0..256 {
                if self.holding.load(Ordering::SeqCst) {
                    return;
                }
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("the production commit never reached the gate");
        }

        /// What the held commit answered once released, `None` while it has not landed.
        fn released(&self) -> Option<CommitOutcome> {
            *self.landed.lock().unwrap()
        }

        async fn fire(&self) {
            let hooked = std::mem::take(&mut *self.batches.lock().unwrap());
            for batch in hooked {
                let landed = self.inner.commit(batch).await.unwrap();
                assert_eq!(
                    landed,
                    CommitOutcome::Committed,
                    "the interleaved batch lands"
                );
            }
            if self.holding.load(Ordering::SeqCst) && self.released().is_none() {
                // Release the held production commit and let it land before going on.
                self.gate.add_permits(1);
                for _ in 0..256 {
                    if self.released().is_some() {
                        return;
                    }
                    madsim::time::sleep(Duration::from_millis(1)).await;
                }
                panic!("the released production commit never landed");
            }
        }

        fn fired(&self) -> bool {
            self.batches.lock().unwrap().is_empty()
        }

        fn value(&self, key: &[u8]) -> Option<Bytes> {
            self.inner.kv.lock().unwrap().get(key).cloned()
        }

        fn state(&self, id: &UploadId) -> Option<SessionState> {
            self.value(&mpu_key(id))
                .map(|value| decode_session_record(&value).unwrap().state().clone())
        }
    }

    #[async_trait]
    impl MetadataStore for Hooked {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            if let Trigger::FailingReads(failing) = &self.trigger {
                if prefix == failing.as_slice() {
                    return Err(BoxError::from("an injected read fault"));
                }
            }
            if after.is_none() {
                self.reads.lock().unwrap().push(prefix.to_vec());
            }
            let fire = match &self.trigger {
                Trigger::BetweenProgressReads(id)
                    if after.is_none()
                        && (prefix == slot_range(id).as_slice()
                            || prefix == psum_range(id).as_slice()) =>
                {
                    let mut reads = self.progress_reads.lock().unwrap();
                    *reads += 1;
                    *reads == 2
                }
                Trigger::AtFirstSlotRead(id) => prefix == slot_range(id).as_slice(),
                _ => false,
            };
            if fire {
                self.fire().await;
            }
            let limit = if prefix == b"mpu:" {
                limit.min(self.listing_page)
            } else {
                limit
            };
            wyrd_testkit::test_double_scan_page(&self.inner, prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            if let Trigger::BeforeFenceOf(id) = &self.trigger {
                let key = mpu_key(id);
                if batch.puts.iter().any(|(put, _)| *put == key) {
                    self.fire().await;
                }
            }
            if let Trigger::UnknownFenceOf { id, lands, code } = &self.trigger {
                let key = mpu_key(id);
                if batch.puts.iter().any(|(put, _)| *put == key)
                    && !self.struck.swap(true, Ordering::SeqCst)
                {
                    if *lands {
                        let landed = self.inner.commit(batch).await?;
                        assert_eq!(landed, CommitOutcome::Committed, "the fence lands whole");
                    } else {
                        *self.late.lock().unwrap() = Some(batch);
                    }
                    return Err(BoxError::from(sim_commit_unknown_result(*code)));
                }
            }
            let takes =
                !self.holding.load(Ordering::SeqCst) && self.hold.lock().unwrap().takes(&batch);
            if takes {
                self.holding.store(true, Ordering::SeqCst);
                self.gate
                    .acquire()
                    .await
                    .expect("the gate stays open")
                    .forget();
                let landed = self.inner.commit(batch).await?;
                *self.landed.lock().unwrap() = Some(landed);
                return Ok(landed);
            }
            self.inner.commit(batch).await
        }
    }

    /// One fenced pass: the reaper, then the retirement leg record-only, at the clock's instant.
    pub(super) async fn reap(meta: &dyn MetadataStore, clock: &ManualClock) -> Reconciled {
        let coord = MemCoordination::new();
        let (zone, custodian) = elect(&coord, "zone-reaper").await;
        let policy = ReaperPolicy::default();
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
            None,
            None,
            Some(&reaper),
            now,
        )
        .await
        .unwrap()
    }

    /// A draw from `[lo, hi)`, off the run seed.
    fn draw(rng: &mut ChaCha8Rng, lo: u64, hi: u64) -> u64 {
        lo + rng.next_u64() % (hi - lo)
    }

    /// A start instant far from zero, and how far past `W_open` the session's progress is.
    fn ages(rng: &mut ChaCha8Rng) -> (u64, u64) {
        let t0 = 1_000 * DAY + draw(rng, 0, DAY);
        (t0, draw(rng, HOUR, 3 * DAY))
    }

    /// A staging lease span the rows' production requests take, renewed every half of it.
    const STAGE_LEASE: u64 = 6 * HOUR;

    /// The production `UploadPart` request of part `n` of `upload_id` over the four-domain
    /// topology: one-chunk parts of RS(2,1), leases of [`STAGE_LEASE`], and a body allowed to go
    /// quiet for `body_idle_millis`.
    fn stage_request<'a>(
        upload_id: &'a UploadId,
        n: u32,
        attempt_id: &'a AttemptId,
        topology: &'a Topology,
        body_idle_millis: u64,
    ) -> StageRequest<'a> {
        StageRequest {
            upload_id,
            part_number: part(n),
            attempt_id,
            max_inflight_parts: MAX_INFLIGHT_PARTS,
            lease_ttl_millis: STAGE_LEASE,
            chunk_size: 4_096,
            scheme: RS21,
            topology,
            write_window_millis: W_WRITE_MILLIS,
            max_part_chunks: 4,
            body_idle_millis,
        }
    }

    /// A body the row sends by hand, piece by piece, then ends by dropping the sender.
    fn hand_body() -> (
        tokio::sync::mpsc::UnboundedSender<Result<Bytes>>,
        impl futures_util::Stream<Item = Result<Bytes>> + Unpin,
    ) {
        let (send, recv) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes>>();
        let body = Box::pin(futures_util::stream::unfold(recv, |mut recv| async move {
            recv.recv().await.map(|piece| (piece, recv))
        }));
        (send, body)
    }

    /// **X60** (`0016:1810-1823`, `:2260`), over the production `UploadPart`. An `Open` session
    /// past `W_open` by its creation and its one committed part, whose client uploads part 2 now:
    /// the production request reserves its slot (stamped now, its lease live), stages one chunk
    /// and sends its part commit — which deletes the slot and its owned entry and writes the part
    /// and its summary, in one batch. The store holds that commit until the reaper is between its
    /// two progress reads, then lets it land. Read source first, the reaper saw the live slot
    /// before the commit deleted it, and the session is kept; the part is committed. A reader of
    /// `psum:` first would find, after the commit, the new part in neither range, no slot and no
    /// owned lease — and fence an upload that has just committed a part.
    pub(super) async fn prop_x60_progress_reads_source_first(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let old = t0 - ReaperPolicy::default().w_open_millis - past;
        let id = upload(0x60);
        let mut records = vec![ledger(1), open_session(&id, old - HOUR)];
        records.extend(committed(&id, 1, &chunk(0x60_0001, [1, 2, 3]), old));
        let meta = Hooked::new(records, Trigger::BetweenProgressReads(id.clone()), []);
        meta.hold(Hold::PartCommit(id.clone(), part(2)));
        let clock = ManualClock::new(t0);
        let (d, topology) = (servers_on(&clock), four_domains());
        let fleet = fleet_of(&d);
        let attempt = AttemptId::new("ab".repeat(16)).unwrap();
        let request = stage_request(&id, 2, &attempt, &topology, HOUR);
        let mut runtime = HandTimer::new(&clock);
        let body = futures_util::stream::iter([Ok(Bytes::from(vec![6u8; 4_096]))]);
        let uploading = upload_part(&meta, &fleet, &mut runtime, &request, body);
        let reaping = async {
            meta.until_held().await;
            meta.count_progress_reads();
            reap(&meta, &clock).await
        };

        let (uploaded, outcome) = tokio::join!(uploading, reaping);

        assert_eq!(
            meta.released(),
            Some(CommitOutcome::Committed),
            "the part commit landed between the reaper's two progress reads"
        );
        assert!(
            matches!(uploaded, Ok(UploadPartOutcome::Committed { .. })),
            "{uploaded:?}"
        );
        assert_eq!(meta.state(&id), Some(SessionState::Open {}), "{outcome:?}");
        assert!(meta.value(&part_key(&id, part(2))).is_some(), "the part");
        assert!(meta.value(&psum_key(&id, part(2))).is_some());
    }

    /// The lease every one of `id`'s owned `sidx:` entries carries, if it has any (renewed
    /// together, they carry one).
    async fn owned_lease(meta: &Hooked, id: &UploadId) -> Option<u64> {
        let found = meta.inner.scan(&sidx_range(id)).await.unwrap();
        found.first().map(|(key, value)| {
            decode_owned_entry(key, value)
                .unwrap()
                .2
                .lease_expiry_millis()
        })
    }

    /// **X62** (`0016:1843-1886`, `:2275`), over the production `UploadPart` and its own renewal
    /// (`stage.rs`, `renewal_batch`) — the R2 schedule of `multipart_upload_part_stage.rs`, with
    /// the real reaper. A request reserves its slot, stages a first chunk and then waits on a slow
    /// body for longer than `W_open`, its staging renewing the slot and the owned lease every
    /// half-TTL. Then one renewal falls due: it checks every lease live, sends, and the store holds
    /// its commit. The clock crosses the expiry it was renewing. The reaper reads the slot and the
    /// owned lease lapsed, the reservation and the creation past `W_open` — abandoned by every
    /// read — and builds its idle fence; as it commits, the store releases the renewal, which
    /// lands (the store checks bytes, not expiry). The fence pinned the slot bytes it read, so it
    /// conflicts; the session stays `Open`, the next pass keeps it, and once the body's second
    /// chunk arrives the part commits. Against a session past `W_session` (the seed draws which)
    /// the same renewal saves nothing: the ceiling's fence pins no slot, and the upload never
    /// commits.
    pub(super) async fn prop_x62_idle_fence_pins_the_slot_evidence(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let policy = ReaperPolicy::default();
        let ceiling = draw(rng, 0, 2) == 1;
        let created = if ceiling {
            t0 - policy.w_session_millis + HOUR
        } else {
            t0 - HOUR
        };
        let id = upload(0x62);
        let meta = Hooked::new(
            vec![ledger(1), open_session(&id, created)],
            Trigger::BeforeFenceOf(id.clone()),
            [],
        );
        let clock = ManualClock::new(t0);
        let (d, topology) = (servers_on(&clock), four_domains());
        let fleet = fleet_of(&d);
        let attempt = AttemptId::new("ab".repeat(16)).unwrap();
        // The body is slow, not gone: its idle bound is past the whole stall.
        let request = stage_request(&id, 1, &attempt, &topology, policy.w_open_millis + 5 * DAY);
        let mut runtime = HandTimer::new(&clock);
        let permits = Arc::clone(&runtime.permits);
        let (send, body) = hand_body();
        send.send(Ok(Bytes::from(vec![6u8; 4_096]))).unwrap();
        let uploading = upload_part(&meta, &fleet, &mut runtime, &request, body);
        let drive = async {
            let mut lease = lease_moved(&meta, &id, None).await;
            // The first chunk's intent: its owned entry, leased with the slot.
            for _ in 0..64 {
                if owned_lease(&meta, &id).await == Some(lease) {
                    break;
                }
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(owned_lease(&meta, &id).await, Some(lease), "chunk 1 staged");
            // The stall: staging's own renewals, past `W_open` of the reservation.
            while wyrd_testkit::Clock::now_millis(&clock) < t0 + policy.w_open_millis + past {
                clock.advance(STAGE_LEASE / 2 + draw(rng, 1, HOUR));
                permits.add_permits(1);
                lease = lease_moved(&meta, &id, Some(lease)).await;
            }
            // The crossing renewal: due, every lease still live when it checks, held at the gate.
            meta.hold(Hold::Renewal(id.clone()));
            clock.advance(STAGE_LEASE / 2 + 1);
            permits.add_permits(1);
            meta.until_held().await;
            let now = wyrd_testkit::Clock::now_millis(&clock);
            assert!(now < lease, "it checked a live lease");
            // Across the expiry it renews: every lease the reaper reads is lapsed.
            clock.advance(lease - now + draw(rng, 0, STAGE_LEASE / 4));
            assert_eq!(slot_lease(&meta, &id).await, Some(lease));
            assert_eq!(owned_lease(&meta, &id).await, Some(lease));

            let outcome = reap(&meta, &clock).await;

            assert_eq!(
                meta.released(),
                Some(CommitOutcome::Committed),
                "the renewal landed between the reaper's reads and its fence"
            );
            let renewed = slot_lease(&meta, &id).await.expect("the slot");
            assert!(
                renewed > wyrd_testkit::Clock::now_millis(&clock),
                "renewed live"
            );
            if !ceiling {
                assert_eq!(meta.state(&id), Some(SessionState::Open {}), "{outcome:?}");
                assert_eq!(
                    outcome,
                    Reconciled::Partial,
                    "the lost fence is judged again"
                );
                reap(&meta, &clock).await;
                assert_eq!(
                    meta.state(&id),
                    Some(SessionState::Open {}),
                    "the next pass reads the renewed lease live"
                );
            } else {
                assert_ne!(
                    meta.state(&id),
                    Some(SessionState::Open {}),
                    "the residency ceiling fences a renewing session: {outcome:?}"
                );
            }
            // The rest of the body: a second chunk, then its end.
            send.send(Ok(Bytes::from(vec![7u8; 4_096]))).unwrap();
            drop(send);
            // Whatever staging waits on from here is not this row's subject.
            permits.add_permits(1_024);
        };

        let (uploaded, ()) = tokio::join!(uploading, drive);

        if ceiling {
            assert!(
                !matches!(uploaded, Ok(UploadPartOutcome::Committed { .. })),
                "an upload fenced by the ceiling commits nothing: {uploaded:?}"
            );
            assert!(meta.value(&part_key(&id, part(1))).is_none());
        } else {
            assert!(
                matches!(uploaded, Ok(UploadPartOutcome::Committed { .. })),
                "the upload whose renewal beat the fence commits its part: {uploaded:?}"
            );
            assert_eq!(meta.state(&id), Some(SessionState::Open {}));
            assert!(meta.value(&part_key(&id, part(1))).is_some());
            assert!(meta.value(&psum_key(&id, part(1))).is_some());
        }
    }

    /// **X19** (`0016:1940-1950`, `:2262`). While the reaper reads an abandoned session's ranges, a
    /// new session is created with an `UploadPart` already streaming — a reserved slot and an owned
    /// entry, both live. The listing is read one session a page, so the new session — its id drawn
    /// anywhere — lands on a page of the same pass when its id sorts after the abandoned one, and
    /// that pass judges it there; behind the abandoned one, the next pass does. The pass fences and
    /// drains the abandoned one, and never touches the new one: its record stays `Open`, its owned
    /// entry and slot stay, and none of its fragment positions carries an `orphan:` mark.
    pub(super) async fn prop_x19_mid_pass_session_is_never_condemned(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let old = t0 - ReaperPolicy::default().w_open_millis - past;
        // Any id but the abandoned one's, so the new session lands anywhere in the listing.
        let fresh = match draw(rng, 1, 256) as u8 {
            0x19 => 0x1a,
            n => n,
        };
        let later_page = fresh > 0x19;
        let (abandoned, fresh) = (upload(0x19), upload(fresh));
        let mut records = vec![
            ledger(1),
            open_session(&abandoned, old - HOUR),
            slot(&abandoned, 2, old, old + LEASE),
        ];
        records.extend(committed(&abandoned, 1, &chunk(0x19_0001, [1, 2, 3]), old));
        let streaming = chunk(0x19_0002, [4, 5, 6]);
        let created = batch_of([
            ledger(2),
            open_session(&fresh, t0),
            slot(&fresh, 1, t0, t0 + LEASE),
            owned(&fresh, 1, &streaming, t0 + LEASE),
        ]);
        let mut meta = Hooked::new(
            records,
            Trigger::AtFirstSlotRead(abandoned.clone()),
            [created],
        );
        meta.listing_page = 1;
        let clock = ManualClock::new(t0);

        reap(&meta, &clock).await;

        assert!(meta.fired(), "the session was created mid-pass");
        assert_eq!(
            meta.reads.lock().unwrap().contains(&slot_range(&fresh)),
            later_page,
            "a session created on a later page of the listing is judged in the same pass"
        );
        for _ in 0..2 {
            reap(&meta, &clock).await;
        }
        assert!(meta.reads.lock().unwrap().contains(&slot_range(&fresh)));
        assert_ne!(meta.state(&abandoned), Some(SessionState::Open {}));
        assert_eq!(meta.state(&fresh), Some(SessionState::Open {}));
        assert!(meta
            .value(&sidx_key(&fresh, part(1), streaming.id))
            .is_some());
        assert!(meta
            .value(&slot_key(&fresh, SlotIndex::new(0).unwrap()))
            .is_some());
        for (i, &dserver) in streaming.placement.iter().enumerate() {
            let at = FragmentId {
                chunk: streaming.id,
                index: i as u16,
            };
            assert!(
                meta.value(&metadata::orphan_key(dserver, at)).is_none(),
                "no mark on the live part's {dserver}/{at:?}"
            );
        }
    }

    /// The staging runtime of the pre-first-chunk row: the row's manual clock — the one its
    /// reaper reads — chunk ids from 1, and a timer the row fires by hand, one permit a wake.
    struct HandTimer {
        clock: ManualClock,
        next_chunk: ChunkId,
        permits: Arc<tokio::sync::Semaphore>,
    }

    impl HandTimer {
        /// A runtime on `clock` whose timer has no permit yet.
        fn new(clock: &ManualClock) -> Self {
            Self {
                clock: clock.clone(),
                next_chunk: 0,
                permits: Arc::new(tokio::sync::Semaphore::new(0)),
            }
        }
    }

    impl StageClock for HandTimer {
        fn now_millis(&self) -> u64 {
            wyrd_testkit::Clock::now_millis(&self.clock)
        }
    }

    impl StageRuntime for HandTimer {
        fn next_chunk_id(&mut self) -> ChunkId {
            self.next_chunk += 1;
            self.next_chunk
        }

        fn wait(&self, _millis: u64) -> impl std::future::Future<Output = ()> + Send {
            let permits = Arc::clone(&self.permits);
            async move {
                permits
                    .acquire()
                    .await
                    .expect("the timer stays open")
                    .forget();
            }
        }
    }

    /// The lease of `id`'s one slot record, if it holds one.
    async fn slot_lease(meta: &Hooked, id: &UploadId) -> Option<u64> {
        let found = meta.inner.scan(&slot_range(id)).await.unwrap();
        found
            .first()
            .map(|(_, value)| decode_slot_record(value).unwrap().lease_expiry_millis())
    }

    /// Let the request beside the row run until `id`'s slot lease is something other than
    /// `from` — the reserve, or a renewal, landed — and answer it.
    async fn lease_moved(meta: &Hooked, id: &UploadId, from: Option<u64>) -> u64 {
        for _ in 0..64 {
            match slot_lease(meta, id).await {
                Some(lease) if Some(lease) != from => return lease,
                _ => madsim::time::sleep(Duration::from_millis(1)).await,
            }
        }
        panic!("the production staging never moved {id}'s slot lease from {from:?}");
    }

    /// **The pre-first-chunk window, both halves** (`0016:1824-1842`, `:2259`), over the
    /// production `UploadPart` (`wyrd_core::multipart::commit::upload_part`). Two sessions with
    /// no part yet. (a) **Live**: one `UploadPart` reserves its slot, then its body sends nothing
    /// for longer than `W_open`; staging's own renewal (`stage.rs`, `renewal_batch`) rewrites the
    /// slot lease every half-TTL while the read is pending, and a reaper pass runs after every
    /// renewal. The session is never fenced, so once the body arrives the part commits, after
    /// every one of those passes. (b) **Crashed**: a second request reserves its slot through the
    /// production reserve and stops — it renews nothing. Within `W_open` of its reservation the
    /// fixed stamp keeps its session; past it, with the lease long lapsed, the reaper fences it.
    pub(super) async fn prop_pre_first_chunk_window(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let policy = ReaperPolicy::default();
        let (live, crashed) = (upload(0x0c), upload(0x0d));
        let meta = Hooked::new(
            vec![
                ledger(2),
                open_session(&live, t0 - HOUR),
                open_session(&crashed, t0 - HOUR),
            ],
            Trigger::Never,
            [],
        );
        let clock = ManualClock::new(t0);
        let d = servers_on(&clock);
        let fleet = fleet_of(&d);
        let topology = four_domains();
        let (attempt, crashed_attempt) = (
            AttemptId::new("ab".repeat(16)).unwrap(),
            AttemptId::new("cd".repeat(16)).unwrap(),
        );
        // Longer than the stall: the body is slow, not gone.
        let idle = policy.w_open_millis + 4 * DAY;
        let request =
            |upload_id, attempt_id| stage_request(upload_id, 1, attempt_id, &topology, idle);
        // (b) the crashed request: reserved at `t0`, never renewed.
        let reserved = reserve_slot(&meta, &request(&crashed, &crashed_attempt), t0)
            .await
            .unwrap();
        assert!(
            matches!(reserved, ReserveOutcome::Reserved { .. }),
            "{reserved:?}"
        );
        // (a) the live request, its body pending until the row sends it.
        let (send, body) = hand_body();
        let mut runtime = HandTimer::new(&clock);
        let permits = Arc::clone(&runtime.permits);
        let live_request = request(&live, &attempt);
        let uploading = upload_part(&meta, &fleet, &mut runtime, &live_request, body);
        let until = t0 + policy.w_open_millis + past;
        let drive = async {
            let mut lease = lease_moved(&meta, &live, None).await;
            let mut passes = 0u32;
            while wyrd_testkit::Clock::now_millis(&clock) < until {
                // Past the half-TTL the renewal falls due at, and short of the lease.
                clock.advance(STAGE_LEASE / 2 + draw(rng, 1, HOUR));
                permits.add_permits(1);
                lease = lease_moved(&meta, &live, Some(lease)).await;
                let now = wyrd_testkit::Clock::now_millis(&clock);
                reap(&meta, &clock).await;
                passes += 1;
                assert_eq!(
                    meta.state(&live),
                    Some(SessionState::Open {}),
                    "live at {now}"
                );
                if now - t0 <= policy.w_open_millis {
                    assert_eq!(
                        meta.state(&crashed),
                        Some(SessionState::Open {}),
                        "within W_open of its reservation at {now}"
                    );
                }
            }
            assert_ne!(
                meta.state(&crashed),
                Some(SessionState::Open {}),
                "a lapsed slot confers no liveness once its stamp is past W_open"
            );
            assert!(
                meta.value(&psum_key(&live, part(1))).is_none(),
                "nothing committed yet"
            );
            // The body arrives: one chunk, then its end.
            send.send(Ok(Bytes::from(vec![7u8; 4_096]))).unwrap();
            drop(send);
            passes
        };

        let (uploaded, passes) = tokio::join!(uploading, drive);

        assert!(passes > 0);
        assert!(
            matches!(uploaded, Ok(UploadPartOutcome::Committed { .. })),
            "the part commits after {passes} reaper passes: {uploaded:?}"
        );
        assert_eq!(meta.state(&live), Some(SessionState::Open {}));
        assert!(meta.value(&part_key(&live, part(1))).is_some());
        assert!(meta.value(&psum_key(&live, part(1))).is_some());
        assert_eq!(
            slot_lease(&meta, &live).await,
            None,
            "the commit released the slot"
        );
    }

    /// The records of an upload already `Aborting`: fenced from `Open@0` by the one teardown the
    /// client Abort and the reaper share, its obligation installed, a part committed and the
    /// residue of a crashed in-flight part still owned.
    fn aborting(
        id: &UploadId,
        at: u64,
        part: &ChunkRef,
        residue: &ChunkRef,
    ) -> Vec<(Vec<u8>, Bytes)> {
        let open = decode_session_record(&open_session(id, at).1).unwrap();
        let teardown = open.open_teardown(id).unwrap();
        let obligation = teardown.obligation();
        let mut records = vec![
            (mpu_key(id), metadata::encode(teardown.session())),
            (obligation.key(), metadata::encode(obligation.payload())),
            owned(id, 2, residue, at + LEASE),
        ];
        records.extend(committed(id, 1, part, at));
        records
    }

    /// **A read fault in the reaper never costs the drain its turn.** An abandoned `Open` session
    /// whose `slot:`, `psum:` or owned `sidx:` range — the seed draws which — the store refuses to
    /// read, pass after pass, beside an upload already `Aborting`. Every pass holds the unreadable
    /// session and answers `Blocked`, never an error that would end the step; the unreadable
    /// session's records stay as they were; and the retirement leg after the reaper walks, drains
    /// and deletes the `Aborting` upload all the same.
    pub(super) async fn prop_read_fault_holds_the_session_and_the_drain_runs(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let old = t0 - ReaperPolicy::default().w_open_millis - past;
        let (faulted, ended) = (upload(0x3a), upload(0x3b));
        let failing = match draw(rng, 0, 3) {
            0 => slot_range(&faulted),
            1 => psum_range(&faulted),
            _ => sidx_range(&faulted),
        };
        let mut records = vec![
            ledger(2),
            open_session(&faulted, old - HOUR),
            slot(&faulted, 2, old, old + LEASE),
            owned(&faulted, 2, &chunk(0x3a_0002, [4, 5, 6]), old + LEASE),
        ];
        records.extend(committed(&faulted, 1, &chunk(0x3a_0001, [1, 2, 3]), old));
        let untouched: Vec<(Vec<u8>, Bytes)> = records[1..].to_vec();
        records.extend(aborting(
            &ended,
            old,
            &chunk(0x3b_0001, [1, 2, 3]),
            &chunk(0x3b_0002, [4, 5, 6]),
        ));
        let meta = Hooked::new(records, Trigger::FailingReads(failing), []);
        let clock = ManualClock::new(t0);

        for _ in 0..6 {
            if meta.state(&ended).is_none() {
                break;
            }
            assert_eq!(reap(&meta, &clock).await, Reconciled::Blocked);
        }

        assert_eq!(meta.state(&ended), None, "the Aborting upload is deleted");
        for prefix in [part_range(&ended), sidx_range(&ended)] {
            assert!(meta.inner.scan(&prefix).await.unwrap().is_empty());
        }
        for (key, value) in untouched {
            assert_eq!(
                meta.value(&key),
                Some(value),
                "the held session is left as read"
            );
        }
    }

    /// **A fence whose outcome the store could not report lands at most once, and the upload is
    /// torn down once.** An abandoned `Open` session — idle, or past the ceiling; the seed draws
    /// which — whose fence commit the store answers with an unknown outcome, in each of the four
    /// ways that can go:
    ///
    /// 0. it **landed** before the store answered;
    /// 1. it **never lands**;
    /// 2. it was still in flight, and **lands late**, before the next pass;
    /// 3. it was still in flight, and is offered to the store only **after the next pass** has
    ///    judged the session again and fenced it.
    ///
    /// The struck pass is `Blocked`, names the outcome as unknown exactly once, and never names
    /// the session as left in place — in way 0 the retirement leg of that same step is already
    /// tearing it down. It sends the fence once: in ways 1 to 3 the session is exactly the bytes
    /// it read. A batch that lands late lands whole (way 2); one that arrives after another fence
    /// moved the session finds neither the bytes it requires nor a free obligation key, and is
    /// refused (way 3). Whichever it was, the passes after it tear the upload down, with every
    /// position of both of its chunks marked and its admission slot released exactly once.
    pub(super) async fn prop_unknown_fence_outcome_lands_at_most_once(rng: &mut ChaCha8Rng) {
        for way in 0..4_u8 {
            let (t0, past) = ages(rng);
            let policy = ReaperPolicy::default();
            let old = t0 - policy.w_open_millis - past;
            let created = if draw(rng, 0, 2) == 0 {
                old - HOUR
            } else {
                t0 - policy.w_session_millis - past
            };
            // Only a commit that may still be in flight (1031) can land after the answer.
            let code = if way >= 2 || draw(rng, 0, 2) == 0 {
                SIM_TRANSACTION_TIMED_OUT
            } else {
                SIM_COMMIT_UNKNOWN_RESULT
            };
            let context = format!("way {way}, code {code}, created {created}, now {t0}");
            let id = upload(0x3c);
            let (part_chunk, residue) = (chunk(0x3c_0001, [1, 2, 3]), chunk(0x3c_0002, [4, 5, 6]));
            let session = open_session(&id, created);
            let mut records = vec![
                ledger(1),
                session.clone(),
                slot(&id, 2, old, old + LEASE),
                owned(&id, 2, &residue, old + LEASE),
            ];
            records.extend(committed(&id, 1, &part_chunk, old));
            let trigger = Trigger::UnknownFenceOf {
                id: id.clone(),
                lands: way == 0,
                code,
            };
            let meta = Hooked::new(records, trigger, []);
            let clock = ManualClock::new(t0);

            let capture = AuditCapture::default();
            let struck = reap(&meta, &clock)
                .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
                .await;
            assert_eq!(struck, Reconciled::Blocked, "{context}");
            let actions = |action: &str| {
                let lines = capture.lines.lock().unwrap();
                lines
                    .iter()
                    .filter(|line| line.get("action").map(String::as_str) == Some(action))
                    .count()
            };
            assert_eq!(actions("reaper-fence-outcome-unknown"), 1, "{context}");
            assert_eq!(
                actions("reaper-session-held"),
                0,
                "a fence that may have landed is not a session left in place — {context}"
            );
            if way == 0 {
                assert_eq!(
                    meta.state(&id),
                    Some(SessionState::Aborting {}),
                    "{context}"
                );
            } else {
                assert_eq!(
                    meta.value(&session.0),
                    Some(session.1.clone()),
                    "the fence was sent once and did not land — {context}"
                );
            }
            match way {
                2 => assert_eq!(
                    meta.land_late().await,
                    CommitOutcome::Committed,
                    "nothing moved, so the late batch lands whole — {context}"
                ),
                3 => {
                    reap(&meta, &clock).await;
                    assert_ne!(
                        meta.value(&session.0),
                        Some(session.1.clone()),
                        "the next pass judged the session again and fenced it — {context}"
                    );
                    assert_eq!(
                        meta.land_late().await,
                        CommitOutcome::Conflict,
                        "a second fence of one session never lands — {context}"
                    );
                }
                _ => {}
            }

            // From here the store answers every commit, and the upload is torn down, once.
            for _ in 0..6 {
                if meta.state(&id).is_none() {
                    break;
                }
                reap(&meta, &clock).await;
            }
            assert_eq!(meta.state(&id), None, "the upload is deleted — {context}");
            for prefix in [
                part_range(&id),
                psum_range(&id),
                sidx_range(&id),
                slot_range(&id),
                retire_session_range(RetireMode::Bytes, &id),
                retire_session_range(RetireMode::Records, &id),
            ] {
                assert!(
                    meta.inner.scan(&prefix).await.unwrap().is_empty(),
                    "{} is drained — {context}",
                    String::from_utf8_lossy(&prefix)
                );
            }
            for chunk in [&part_chunk, &residue] {
                for (index, &dserver) in chunk.placement.iter().enumerate() {
                    let frag = FragmentId {
                        chunk: chunk.id,
                        index: index as u16,
                    };
                    assert!(
                        meta.value(&metadata::orphan_key(dserver, frag)).is_some(),
                        "a mark on server {dserver}, {frag:?} — {context}"
                    );
                }
            }
            let counted = decode_admission_record(&meta.value(MPUCTL_KEY).unwrap())
                .unwrap()
                .count();
            assert_eq!(
                counted, 0,
                "the admission slot is released once — {context}"
            );
        }
    }

    /// The bucket the Complete race row's session publishes into, and its marker.
    pub(super) const BUCKET: &str = "bucket";
    pub(super) const MARKER: &[u8] = br#"{"name":"bucket","created_at_millis":1}"#;

    /// Create's runtime for one fixed identity: no jitter, no wait.
    pub(super) struct OneIdentity(pub(super) Option<(UploadId, SegmentNonce)>);

    impl CreateRuntime for OneIdentity {
        fn mint(&mut self) -> (UploadId, SegmentNonce) {
            self.0.take().expect("one identity per create")
        }

        fn jitter(&mut self) -> u64 {
            0
        }

        async fn wait(&mut self, _millis: u64) {}
    }

    /// A session made by the production Create on a store holding its bucket, created at
    /// `created`, with part 1 committed over `chunk` at `committed_at`: the store, the session's
    /// id, and the named list a Complete of it sends.
    async fn created_with_one_part(
        id: &UploadId,
        created: u64,
        chunk: &ChunkRef,
        committed_at: u64,
    ) -> (MemMeta, NamedParts) {
        let meta = MemMeta::default();
        let bucket = WriteBatch::new().put(metadata::bucket_key(BUCKET), MARKER);
        assert_eq!(meta.commit(bucket).await.unwrap(), CommitOutcome::Committed);
        let object = format!("{BUCKET}/{id}");
        let request = CreateRequest {
            bucket: BUCKET,
            parent: COMPLETE_PARENT,
            object: &object,
            content_type: None,
            created_at_millis: created,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let nonce = SegmentNonce::new("5a".repeat(16)).unwrap();
        let outcome = create_session(
            &meta,
            &Budget::shipped(),
            &request,
            &mut OneIdentity(Some((id.clone(), nonce))),
        )
        .await
        .unwrap();
        assert!(
            matches!(outcome, CreateOutcome::Created { .. }),
            "{outcome:?}"
        );
        let planted = batch_of(committed(id, 1, chunk, committed_at));
        assert_eq!(
            meta.commit(planted).await.unwrap(),
            CommitOutcome::Committed
        );
        let mut digest = [0u8; 32];
        digest[31] = 1;
        let named = NamedParts::new(vec![(part(1), Digest::from_bytes(digest))]).unwrap();
        (meta, named)
    }

    /// The dirent parent every object of the row is published under.
    pub(super) const COMPLETE_PARENT: InodeId = 0;

    /// The production `CompleteMultipartUpload` of `id`, naming `parts`, on the wall clock at
    /// `at`.
    pub(super) async fn complete(
        meta: &impl MetadataStore,
        id: &UploadId,
        parts: &NamedParts,
        at: u64,
    ) -> std::result::Result<CompleteOutcome, CompleteError> {
        let object = format!("{BUCKET}/{id}");
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: COMPLETE_PARENT,
            object: &object,
            parts,
            fenced_at_millis: at,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let publish = PublishRequest {
            fresh_inode: 0x00c0_ffee,
        };
        complete_upload(meta, id, &request, &publish, || at).await
    }

    /// A [`MemMeta`] that, handed the first commit putting `mpu:<id>` — the reaper's idle fence
    /// — first runs a whole production Complete of the session on the store, so the Complete
    /// fences and publishes after the reaper's reads and before its fence.
    struct CompleteFirst {
        inner: MemMeta,
        id: UploadId,
        parts: NamedParts,
        at: u64,
        completed: Mutex<Option<String>>,
    }

    #[async_trait]
    impl MetadataStore for CompleteFirst {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let key = mpu_key(&self.id);
            let first = self.completed.lock().unwrap().is_none();
            if first && batch.puts.iter().any(|(put, _)| *put == key) {
                let outcome = complete(&self.inner, &self.id, &self.parts, self.at).await;
                *self.completed.lock().unwrap() = Some(format!("{outcome:?}"));
                assert!(
                    matches!(outcome, Ok(CompleteOutcome::Published(_))),
                    "the Complete publishes: {outcome:?}"
                );
            }
            self.inner.commit(batch).await
        }
    }

    /// A [`MemMeta`] that, handed the first commit putting `mpu:<id>` — the production Complete's
    /// fence, built from the `Open` record that Complete read — first runs a whole reaper pass on
    /// the store, so the reaper fences after the Complete's read and before its fence.
    struct ReaperFirst {
        inner: MemMeta,
        id: UploadId,
        clock: ManualClock,
        reaped: Mutex<Option<Reconciled>>,
    }

    #[async_trait]
    impl MetadataStore for ReaperFirst {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let key = mpu_key(&self.id);
            let first = self.reaped.lock().unwrap().is_none();
            if first && batch.puts.iter().any(|(put, _)| *put == key) {
                let outcome = reap(&self.inner, &self.clock).await;
                *self.reaped.lock().unwrap() = Some(outcome);
            }
            self.inner.commit(batch).await
        }
    }

    /// Whether any fragment position of `chunk` carries an `orphan:` mark.
    pub(super) async fn any_marked(meta: &dyn MetadataStore, chunk: &ChunkRef) -> bool {
        for (i, &dserver) in chunk.placement.iter().enumerate() {
            let at = FragmentId {
                chunk: chunk.id,
                index: i as u16,
            };
            if meta
                .get(&metadata::orphan_key(dserver, at))
                .await
                .unwrap()
                .is_some()
            {
                return true;
            }
        }
        false
    }

    /// **The Complete race** (`0016:2267`), both interleavings, over the production Create,
    /// Complete and reaper. A session only the idle arm can reap, one part committed. (i) **The
    /// reaper fences first** — after the Complete has read the session `Open` and validated its
    /// list, and before the Complete's fence lands: that fence required the `Open` bytes it read,
    /// so it loses, and the Complete, reading the session again, answers `NoSuchUpload` and
    /// publishes nothing. (ii) **The Complete fences first** — it fences and publishes after the
    /// reaper's reads and before the reaper's fence: the fence pinned the `Open` bytes it read, so
    /// it loses, the session stays `Completed`, and once the retirement leg has run its passes no
    /// fragment position of the published part carries an `orphan:` mark.
    pub(super) async fn prop_complete_race(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let old = t0 - ReaperPolicy::default().w_open_millis - past;
        let clock = ManualClock::new(t0);
        let published =
            |id: &UploadId| metadata::dirent_key(COMPLETE_PARENT, &format!("{BUCKET}/{id}"));

        // (i) the reaper first, between the Complete's read and its fence.
        let id = upload(0x91);
        let part_chunk = chunk(0x91_0001, [1, 2, 3]);
        let (inner, named) = created_with_one_part(&id, old - HOUR, &part_chunk, old).await;
        let meta = ReaperFirst {
            inner,
            id: id.clone(),
            clock: clock.clone(),
            reaped: Mutex::new(None),
        };
        let answered = complete(&meta, &id, &named, t0).await;
        assert!(
            meta.reaped.lock().unwrap().is_some(),
            "the reaper ran between the Complete's read and its fence"
        );
        assert!(
            matches!(
                answered,
                Ok(CompleteOutcome::Refused(Refusal::NoSuchUpload))
            ),
            "a Complete whose fence lost to the reaper's: {answered:?}"
        );
        let state = meta
            .get(&mpu_key(&id))
            .await
            .unwrap()
            .map(|value| decode_session_record(&value).unwrap().state().clone());
        assert!(
            matches!(state, None | Some(SessionState::Aborting {})),
            "the reaper's fence stands: {state:?}"
        );
        assert!(
            meta.get(&published(&id)).await.unwrap().is_none(),
            "nothing published"
        );

        // (ii) the Complete first, between the reaper's reads and its fence.
        let id = upload(0x92);
        let part_chunk = chunk(0x92_0001, [1, 2, 3]);
        let (inner, named) = created_with_one_part(&id, old - HOUR, &part_chunk, old).await;
        let meta = CompleteFirst {
            inner,
            id: id.clone(),
            parts: named,
            at: t0,
            completed: Mutex::new(None),
        };
        reap(&meta, &clock).await;
        assert!(
            meta.completed.lock().unwrap().is_some(),
            "the Complete ran between the reaper's reads and its fence"
        );
        for _ in 0..3 {
            reap(&meta, &clock).await;
        }
        let state = meta
            .get(&mpu_key(&id))
            .await
            .unwrap()
            .map(|value| decode_session_record(&value).unwrap().state().clone());
        assert!(
            matches!(state, Some(SessionState::Completed { .. })),
            "the reaper never touched the Completed session: {state:?}"
        );
        assert!(
            meta.get(&published(&id)).await.unwrap().is_some(),
            "the object is published"
        );
        assert!(
            !any_marked(&meta, &part_chunk).await,
            "no fragment of the published part is marked"
        );
    }

    /// **A completed slot cycle between the reads and the idle fence — a known gap, not closed
    /// here** (`crates/custodian/src/reaper.rs`, *Known gap*). The idle arm judges a session
    /// abandoned with its one slot index read free. After the reads and before the fence, a request
    /// reserves that index and commits its part, each batch under its own preconditions, and the
    /// commit deletes the slot again. Every precondition of the fence then holds. The row asserts
    /// what 0016 requires (`0016:2258`): the session stays `Open` and the part survives. Today it
    /// fails — the fence lands and aborts the upload — so it is registered `#[ignore]`d, as the
    /// regression for the protocol change that closes it.
    pub(super) async fn prop_slot_cycle_between_the_reads_and_the_fence(rng: &mut ChaCha8Rng) {
        let (t0, past) = ages(rng);
        let old = t0 - ReaperPolicy::default().w_open_millis - past;
        let id = upload(0x63);
        let session = open_session(&id, old - HOUR);
        let mut records = vec![ledger(1), session.clone()];
        records.extend(committed(&id, 1, &chunk(0x63_0001, [1, 2, 3]), old));
        // The reserve of index 0 (`stage::reserve`), then the part commit that releases it
        // (`commit::commit_batch`).
        let reserved = slot(&id, 2, t0, t0 + LEASE);
        let reserve = WriteBatch::new()
            .require(session.0.clone(), session.1.clone())
            .require_absent(reserved.0.clone())
            .put(reserved.0.clone(), reserved.1.clone());
        let [part_record, summary] = committed(&id, 2, &chunk(0x63_0002, [4, 5, 6]), t0);
        let commit = WriteBatch::new()
            .require(session.0.clone(), session.1.clone())
            .require_absent(part_record.0.clone())
            .require(reserved.0.clone(), reserved.1.clone())
            .put(part_record.0.clone(), part_record.1)
            .put(summary.0, summary.1)
            .delete(reserved.0);
        let meta = Hooked::new(
            records,
            Trigger::BeforeFenceOf(id.clone()),
            [reserve, commit],
        );
        let clock = ManualClock::new(t0);

        let outcome = reap(&meta, &clock).await;

        assert!(
            meta.fired(),
            "the cycle landed between the reads and the fence"
        );
        assert_eq!(meta.state(&id), Some(SessionState::Open {}), "{outcome:?}");
        assert!(
            meta.value(&part_record.0).is_some(),
            "the part just committed survives"
        );
    }

    // ---- the tombstone window: a `Completed` session's exit (`0016:2211`, `:2520`) ----

    /// `W_tombstone`, the window the shipped reaper policy judges a tombstone by.
    const W: u64 = wyrd_custodian::reaper::W_TOMBSTONE_MILLIS;

    /// The admission count `meta` holds.
    pub(super) async fn counted(meta: &dyn MetadataStore) -> u64 {
        let ledger = meta.get(MPUCTL_KEY).await.unwrap().expect("the ledger");
        decode_admission_record(&ledger).unwrap().count()
    }

    /// The production `CompleteMultipartUpload` of `id`, naming `parts`, its session clock the
    /// reaper's own `clock`: fenced at its reading as the request starts, and stamped by the
    /// committer at the reading it takes.
    async fn complete_on(
        meta: &impl MetadataStore,
        id: &UploadId,
        parts: &NamedParts,
        clock: &ManualClock,
    ) -> std::result::Result<CompleteOutcome, CompleteError> {
        let object = format!("{BUCKET}/{id}");
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: COMPLETE_PARENT,
            object: &object,
            parts,
            fenced_at_millis: wyrd_testkit::Clock::now_millis(clock),
            clock_source: WALL_CLOCK_SOURCE,
        };
        let publish = PublishRequest {
            fresh_inode: 0x00c0_ffee,
        };
        complete_upload(meta, id, &request, &publish, || {
            wyrd_testkit::Clock::now_millis(clock)
        })
        .await
    }

    /// A [`MemMeta`] whose two commits putting `mpu:<id>` — the production Complete's fence and
    /// its flip — each take a latency the row drew, on the reaper's own clock: the clock's reading
    /// as the commit is sent is recorded, then the clock moves on by the latency before the store
    /// applies it. With the flip sent and not yet applied, a whole reaper pass runs at that
    /// instant: the race between the Complete and the reaper.
    struct InFlight {
        inner: MemMeta,
        id: UploadId,
        clock: ManualClock,
        latencies: Mutex<Vec<u64>>,
        sent_at: Mutex<Vec<u64>>,
        /// The session's state after the pass that ran with the flip in flight.
        reaped_in_flight: Mutex<Option<Option<SessionState>>>,
    }

    #[async_trait]
    impl MetadataStore for InFlight {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let key = mpu_key(&self.id);
            let latency = if batch.puts.iter().any(|(put, _)| *put == key) {
                let mut left = self.latencies.lock().unwrap();
                (!left.is_empty()).then(|| (left.remove(0), left.is_empty()))
            } else {
                None
            };
            if let Some((latency, flip)) = latency {
                let sent = wyrd_testkit::Clock::now_millis(&self.clock);
                self.sent_at.lock().unwrap().push(sent);
                self.clock.advance(latency);
                if flip {
                    reap(&self.inner, &self.clock).await;
                    let state = self
                        .inner
                        .get(&key)
                        .await?
                        .map(|value| decode_session_record(&value).unwrap().state().clone());
                    *self.reaped_in_flight.lock().unwrap() = Some(state);
                }
            }
            self.inner.commit(batch).await
        }
    }

    /// **The Complete/reap race on the reaper's own clock** (`0016:2211`, `:2520`). A session
    /// made by the production Create, one part committed, completed by the production Complete
    /// whose session clock is the reaper's [`ManualClock`]. Its fence and its flip each take a
    /// latency drawn from the seed below `W_tombstone`, and a reaper pass runs while the flip is
    /// in flight, which leaves the session `Completing`. The publication is stamped with the
    /// clock's reading at the flip's send. At instants drawn from the seed up to and including
    /// the window's last tick, every reap leaves the tombstone byte for byte, the identical retry
    /// is answered `AlreadyCompleted` with the recorded publication, and the session is still
    /// counted; the instants are measured from the flip's send, and the recorded stamp is that
    /// send's reading. A tick past the window, with nothing owed, the terminal delete ends it
    /// within four passes: no record, no obligation, the slot released, the object still
    /// published, the retry answered `NoSuchUpload`. A stamp read before the flip's send makes
    /// the reap at the window's last tick end the tombstone early.
    pub(super) async fn prop_tombstone_window_race(rng: &mut ChaCha8Rng) {
        let (t0, _) = ages(rng);
        let clock = ManualClock::new(t0);
        let id = upload(0x9b);
        let part_chunk = chunk(0x9b_0001, [1, 2, 3]);
        let (inner, named) =
            created_with_one_part(&id, t0 - HOUR, &part_chunk, t0 - HOUR / 2).await;
        let (fence_latency, flip_latency) = (draw(rng, 1, W), draw(rng, 1, W));
        let meta = InFlight {
            inner,
            id: id.clone(),
            clock: clock.clone(),
            latencies: Mutex::new(vec![fence_latency, flip_latency]),
            sent_at: Mutex::new(Vec::new()),
            reaped_in_flight: Mutex::new(None),
        };
        let context = format!("from {t0}: fence {fence_latency} ms, flip {flip_latency} ms");

        let answered = complete_on(&meta, &id, &named, &clock).await;

        let Ok(CompleteOutcome::Published(publication)) = answered else {
            panic!("the Complete publishes: {answered:?} — {context}");
        };
        let sent_at = meta.sent_at.lock().unwrap().clone();
        assert_eq!(sent_at.len(), 2, "the fence and the flip — {context}");
        let flip_sent = sent_at[1];
        let in_flight = meta.reaped_in_flight.lock().unwrap().take();
        assert!(
            matches!(in_flight, Some(Some(SessionState::Completing { .. }))),
            "a pass with the flip in flight leaves the session Completing: {in_flight:?} — \
             {context}"
        );
        let tombstone = meta
            .inner
            .get(&mpu_key(&id))
            .await
            .unwrap()
            .expect("the tombstone");
        let object = metadata::dirent_key(COMPLETE_PARENT, &format!("{BUCKET}/{id}"));

        // The window, as the client has it, runs from the flip's send: every reap up to its last
        // tick keeps the tombstone.
        let now = wyrd_testkit::Clock::now_millis(&clock);
        let mut instants: Vec<u64> = (0..4).map(|_| draw(rng, now, flip_sent + W + 1)).collect();
        instants.push(flip_sent + W);
        instants.sort_unstable();
        for at in instants {
            clock.set(at);
            reap(&meta.inner, &clock).await;
            let age = at - flip_sent;
            assert_eq!(
                meta.inner.get(&mpu_key(&id)).await.unwrap(),
                Some(tombstone.clone()),
                "the tombstone survives a reap {age} ms after the flip's send — {context}"
            );
            let retry = complete_on(&meta.inner, &id, &named, &clock).await;
            assert!(
                matches!(&retry, Ok(CompleteOutcome::AlreadyCompleted(recorded)) if *recorded == publication),
                "the identical retry {age} ms after the flip's send is answered from the \
                 tombstone: {retry:?} — {context}"
            );
            assert_eq!(counted(&meta.inner).await, 1, "still counted — {context}");
        }
        let stamp = match decode_session_record(&tombstone).unwrap().state() {
            SessionState::Completed { completion, .. } => completion.completed_at_millis,
            other => panic!("a Completed session, found {other:?} — {context}"),
        };
        assert_eq!(
            stamp, flip_sent,
            "stamped at the flip's send, on the reaper's clock — {context}"
        );
        assert_eq!(publication.completed_at_millis, stamp, "{context}");

        clock.set(stamp + W + 1);
        for _ in 0..4 {
            if meta.inner.get(&mpu_key(&id)).await.unwrap().is_none() {
                break;
            }
            reap(&meta.inner, &clock).await;
        }
        assert_eq!(
            meta.inner.get(&mpu_key(&id)).await.unwrap(),
            None,
            "a tick past the window, owing nothing, the tombstone ends — {context}"
        );
        for mode in RetireMode::ALL {
            assert!(
                meta.inner
                    .scan(&retire_session_range(mode, &id))
                    .await
                    .unwrap()
                    .is_empty(),
                "nothing owed — {context}"
            );
        }
        assert_eq!(
            counted(&meta.inner).await,
            0,
            "the slot released once — {context}"
        );
        assert!(
            meta.inner.get(&object).await.unwrap().is_some(),
            "the object stays published — {context}"
        );
        let retry = complete_on(&meta.inner, &id, &named, &clock).await;
        assert!(
            matches!(retry, Ok(CompleteOutcome::Refused(Refusal::NoSuchUpload))),
            "past the window the retry is refused: {retry:?} — {context}"
        );
    }

    /// The tombstone the terminal-delete rows end, and the peer counted beside it.
    fn terminal_ids() -> (UploadId, UploadId) {
        (upload(0x9c), upload(0x9d))
    }

    /// A wall-clocked `Completed@4` session of `id`, its publication stamped `stamp`, in the
    /// codec's own spelling.
    fn completed_at(id: &UploadId, stamp: u64) -> (Vec<u8>, Bytes) {
        let json = format!(
            "{{\"parent\":42,\"object\":\"bucket/{id}\",\"created_at_millis\":{},\
             \"clock_source\":\"wall\",\"segment_nonce\":\"{id}\",\"epoch\":4,\"attempts\":1,\
             \"state\":{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\
             \"etag\":\"{}-1\",\"completed_at_millis\":{stamp},\"complete_fingerprint\":\"{}\"}}}}}}",
            stamp - HOUR,
            "ab".repeat(32),
            "cd".repeat(32)
        );
        (mpu_key(id), canonical!(SessionRecord, json))
    }

    /// What the terminal-delete rows seed at the reaper's instant `now`: the tombstone a tick past
    /// its window, owing nothing, holding the slot of a part request its Complete overtook; the
    /// peer, inside its window; and `mpuctl` counting both.
    fn terminal_records(now: u64) -> Vec<(Vec<u8>, Bytes)> {
        let (id, peer) = terminal_ids();
        vec![
            ledger(2),
            completed_at(&id, now - W - 1),
            slot(&id, 2, now - DAY, now - DAY + LEASE),
            completed_at(&peer, now),
        ]
    }

    /// A store over `inner` whose `at`-th call is the process's crash: that call never returns
    /// (a commit there reaches the store first when `lands`, and its answer is lost), and the
    /// pass is dropped with it. No call may follow it.
    struct Crash<'a> {
        inner: &'a MemMeta,
        at: usize,
        lands: bool,
        calls: std::sync::atomic::AtomicUsize,
        crashed: AtomicBool,
    }

    impl<'a> Crash<'a> {
        fn new(inner: &'a MemMeta, at: usize, lands: bool) -> Self {
            Self {
                inner,
                at,
                lands,
                calls: std::sync::atomic::AtomicUsize::new(0),
                crashed: AtomicBool::new(false),
            }
        }

        /// Enter one call: whether it is the crash point.
        fn enter(&self) -> bool {
            assert!(
                !self.crashed.load(Ordering::SeqCst),
                "no I/O after the crash point (call {})",
                self.at
            );
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let crash = call == self.at;
            self.crashed.store(crash, Ordering::SeqCst);
            crash
        }
    }

    #[async_trait]
    impl MetadataStore for Crash<'_> {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            if self.enter() {
                return std::future::pending().await;
            }
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            if self.enter() {
                return std::future::pending().await;
            }
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            if self.enter() {
                return std::future::pending().await;
            }
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            if self.enter() {
                if self.lands {
                    self.inner.commit(batch).await?;
                }
                return std::future::pending().await;
            }
            self.inner.commit(batch).await
        }
    }

    /// Where a crashed pass left the tombstone.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Ended {
        /// The tombstone and its slot as seeded, both sessions counted.
        Not,
        /// The tombstone and its slot gone, exactly one slot released.
        Whole,
    }

    /// The calls one uncrashed pass makes over [`terminal_records`].
    async fn terminal_calls(now: u64) -> usize {
        let inner = MemMeta::default();
        inner.kv.lock().unwrap().extend(terminal_records(now));
        let counting = Crash::new(&inner, usize::MAX, false);
        reap(&counting, &ManualClock::new(now)).await;
        counting.calls.load(Ordering::SeqCst)
    }

    /// Seed [`terminal_records`], crash a reaper pass at its `at`-th store call, and judge the
    /// store: the tombstone as seeded or wholly ended, never a third state; the peer always as
    /// seeded. Then drain to convergence: the tombstone gone and the count one lower than seeded,
    /// exactly, and a further pass changes neither.
    pub(super) async fn terminal_crash_at(now: u64, at: usize, lands: bool) -> Ended {
        let (id, peer) = terminal_ids();
        let seeded = terminal_records(now);
        let inner = MemMeta::default();
        inner.kv.lock().unwrap().extend(seeded.clone());
        let clock = ManualClock::new(now);
        let crash = Crash::new(&inner, at, lands);

        let cut = madsim::time::timeout(Duration::from_secs(1), reap(&crash, &clock)).await;

        let context = format!("crashed at call {at} (lands: {lands}): {cut:?}");
        assert_eq!(
            cut.is_err(),
            crash.crashed.load(Ordering::SeqCst),
            "a pass ends only uncrashed — {context}"
        );
        let peer_seeded = seeded[3].clone();
        assert_eq!(
            inner.get(&peer_seeded.0).await.unwrap(),
            Some(peer_seeded.1.clone()),
            "the peer is as seeded — {context}"
        );
        let record = inner.get(&mpu_key(&id)).await.unwrap();
        let slots = inner.scan(&slot_range(&id)).await.unwrap();
        let count = counted(&inner).await;
        let ended = if record.as_ref() == Some(&seeded[1].1) {
            assert_eq!(
                (slots, count),
                (vec![seeded[2].clone()], 2),
                "the tombstone as seeded keeps its slot and its count — {context}"
            );
            Ended::Not
        } else {
            assert_eq!(
                (record, slots, count),
                (None, Vec::new(), 1),
                "the tombstone is as seeded or wholly ended — {context}"
            );
            Ended::Whole
        };

        for _ in 0..4 {
            reap(&inner, &clock).await;
        }
        for pass in ["converged", "converged, one pass on"] {
            assert_eq!(
                (
                    inner.get(&mpu_key(&id)).await.unwrap(),
                    inner.scan(&slot_range(&id)).await.unwrap(),
                    counted(&inner).await
                ),
                (None, Vec::new(), 1),
                "{pass}: the tombstone ended, the true count — {context}"
            );
            assert_eq!(
                inner.get(&mpu_key(&peer)).await.unwrap(),
                Some(peer_seeded.1.clone()),
                "{pass}: the peer is as seeded — {context}"
            );
            reap(&inner, &clock).await;
        }
        ended
    }

    /// **The campaign row:** a reaper pass over a tombstone past its window crashed at a store
    /// call drawn from the seed, its commit landing or not.
    pub(super) async fn prop_tombstone_terminal_crash_never_strands(rng: &mut ChaCha8Rng) {
        let (now, _) = ages(rng);
        let calls = terminal_calls(now).await;
        let at = draw(rng, 1, calls as u64 + 1) as usize;
        terminal_crash_at(now, at, rng.next_u32() % 2 == 1).await;
    }

    /// **Every step of the terminal delete is crashed.** A crash at each store call of the pass,
    /// its commit lost and landed, is judged and converged. The sweep must see the tombstone left
    /// as seeded and wholly ended, flip between the two exactly once for each commit fate, and
    /// find the terminal delete's own commit: a call where the lost commit leaves the tombstone
    /// and the landed one ends it.
    pub(super) async fn prop_tombstone_terminal_crash_reaches_both_sides() {
        let now = 40 * DAY;
        let calls = terminal_calls(now).await;
        assert!(calls >= 2, "a pass reads before it deletes: {calls} calls");
        let mut seen = Vec::new();
        for lands in [false, true] {
            let ended: Vec<Ended> = {
                let mut ended = Vec::new();
                for at in 1..=calls {
                    ended.push(terminal_crash_at(now, at, lands).await);
                }
                ended
            };
            let flips = ended.windows(2).filter(|w| w[0] != w[1]).count();
            assert_eq!(flips, 1, "lands: {lands}: {ended:?}");
            assert_eq!(
                ended.first(),
                Some(&Ended::Not),
                "lands: {lands}: {ended:?}"
            );
            assert_eq!(
                ended.last(),
                Some(&Ended::Whole),
                "lands: {lands}: {ended:?}"
            );
            seen.push(ended);
        }
        assert!(
            (0..calls).any(|at| seen[0][at] == Ended::Not && seen[1][at] == Ended::Whole),
            "no crash fell at the terminal delete's own commit: {seen:?}"
        );
    }
}

// ---- FU-6: the operator abort's fence is one batch, cut at every point (proposal 0016 `:664-665`) ----

/// The operator abort (`wyrd_core::multipart::abort::operator_abort`, FU-6) moves a session to
/// `Aborting` and installs the obligations that reclaim it **in one batch** (`0016:664-665`). An
/// end-state scan cannot tell one batch from two, so these rows cut the abort — the operator's
/// process dying — at every instant of its run over the simulated-TiKV model, whose every read and
/// commit is a real madsim await, and read what the store then holds. A commit the abort has sent
/// runs on to land after the cut, as a commit request a real store has received outlives the
/// client that sent it ([`Sent`]). Each door has exactly two reachable states: the session as
/// seeded with no obligation, or the session at `Aborting@E+1` with **every** obligation of its
/// door. A fence split over two commits leaves a third — fenced, with an obligation missing — at a
/// cut between them: for the `Completing` door, a session whose segments no record names for
/// deletion (X57). A fence that lands after the operator gave up is then torn down by the drain.
///
/// Three rows make the commit's outcome unknown instead ([`Unknown`]): every fence left in flight
/// until the abort has spent its rounds and returned in doubt, and landing after; a fence that
/// landed, which the abort may not claim as its own; and one that landed and was torn down before
/// the abort read again, which it may not call nothing written.
mod operator_abort_rows {
    use std::sync::atomic::AtomicU32;

    use super::reaper_rows::{
        complete, ledger, reap, OneIdentity, BUCKET, COMPLETE_PARENT, MARKER,
    };
    use super::support::SIM_TRANSACTION_TIMED_OUT;
    use super::*;
    use wyrd_core::metadata::{SegmentGroup, SegmentNonce};
    use wyrd_core::multipart::abort::{
        operator_abort, AbortError, OperatorAbortOutcome, Stop, ABORT_ROUNDS,
    };
    use wyrd_core::multipart::complete::{CompleteError, NamedParts};
    use wyrd_core::multipart::create::{create_session, CreateRequest};
    use wyrd_core::multipart::expire::{
        operator_expire, ExpireError, ExpireStop, OperatorExpireOutcome, EXPIRE_ROUNDS,
    };
    use wyrd_core::multipart::{
        decode_admission_record, psum_key, retire_key, retire_session_range, Budget,
        CompleteOutcome, CreateOutcome, Digest, PartSummary, Refusal, SessionRecord, SessionState,
        MAX_MAP_CHUNKS, MPUCTL_KEY, WALL_CLOCK_SOURCE,
    };
    use wyrd_testkit::ManualClock;

    /// The two doors of the operator abort.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Door {
        /// `Open@2 → Aborting@3`, with `retire:bytes:s:<id>:2`.
        Open,
        /// `Completing@3 → Aborting@4`, with `retire:bytes:s:<id>:3` and
        /// `retire:records:s:<id>:3` `{seg: <g, 3>}`.
        Completing,
    }

    impl Door {
        const ALL: [Self; 2] = [Self::Open, Self::Completing];

        /// The epoch the door's session is seeded at.
        const fn epoch(self) -> u64 {
            match self {
                Self::Open => 2,
                Self::Completing => 3,
            }
        }
    }

    /// Every cut is at a half-millisecond, so none ties with a model hop, which sleeps whole
    /// milliseconds — but madsim sleeps at least 1 ms, so a cut under that falls at 1 ms, after
    /// the abort's first read, which the cut polls first. The span covers the abort's read, its
    /// fence request's transit and its commit twice over; a cut past the abort's end lets it
    /// finish.
    const CUT_SPAN_MICROS: u64 = 8_000;
    pub(super) const CUT_STEP_MICROS: u64 = 250;

    /// How long after a cut the row waits before it reads: past the two hops a sent commit has
    /// left, so whatever the abort sent has landed.
    pub(super) const LAND_MILLIS: u64 = 10;

    fn upload() -> UploadId {
        UploadId::new("0f".repeat(16)).expect("32 lowercase-hex characters")
    }

    fn nonce() -> String {
        "f0".repeat(16)
    }

    /// The `Completing` attempt's segment group: the range its records obligation names.
    fn attempt() -> SegmentGroup {
        SegmentGroup::new(nonce(), 3).expect("the attempt's group")
    }

    /// The session at `epoch` in `state` (its JSON), stamped under a clock no reaper owns: the
    /// session only an operator can move. Checked against the codec's own spelling.
    fn session(epoch: u64, attempts: u32, state: &str) -> Bytes {
        let json = format!(
            "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\
             \"clock_source\":\"logical\",\"segment_nonce\":\"{}\",\"epoch\":{epoch},\
             \"attempts\":{attempts},\"state\":{state}}}",
            nonce()
        );
        let record = decode_session_record(json.as_bytes()).expect("a legal session");
        let bytes = metadata::encode(&record);
        assert_eq!(bytes, json.as_bytes(), "fixture: the codec's own spelling");
        bytes
    }

    /// The door's session as seeded.
    fn seeded(door: Door) -> Bytes {
        match door {
            Door::Open => session(2, 0, "{\"kind\":\"Open\"}"),
            Door::Completing => session(
                3,
                1,
                "{\"kind\":\"Completing\",\"fenced_at_millis\":100,\"segments_written\":1,\
                 \"publish_target\":{\"parent\":42,\"name\":\"o\",\"epoch\":3}}",
            ),
        }
    }

    /// The door's session as its fence leaves it.
    fn fenced(door: Door) -> Bytes {
        let attempts = u32::from(door == Door::Completing);
        session(door.epoch() + 1, attempts, "{\"kind\":\"Aborting\"}")
    }

    fn token(epoch: u64) -> RetireToken {
        RetireToken::Session {
            upload_id: upload(),
            epoch,
            part: None,
        }
    }

    /// What one obligation must owe: the staged residue and every part, or the fence epoch's
    /// segments.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Owes {
        SessionAll,
        AttemptSegments,
    }

    /// Every obligation the door's fence installs, by key.
    fn obligations(door: Door) -> Vec<(Vec<u8>, Owes)> {
        let epoch = door.epoch();
        let mut owed = vec![(
            retire_key(RetireMode::Bytes, &token(epoch)),
            Owes::SessionAll,
        )];
        if door == Door::Completing {
            owed.push((
                retire_key(RetireMode::Records, &token(epoch)),
                Owes::AttemptSegments,
            ));
        }
        owed
    }

    /// Which of its two states a door's store is in.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Landing {
        /// The session as seeded, no obligation.
        Before,
        /// `Aborting@E+1` with every obligation of the door.
        After,
    }

    /// A store holding the door's session (and, for `Completing`, the segment its attempt wrote)
    /// and the admission record that counts it.
    async fn seeded_store(door: Door) -> Arc<SimTikvMetadataStore> {
        let meta = Arc::new(SimTikvMetadataStore::new());
        let (ledger_key, ledger_value) = ledger(1);
        let mut seed = WriteBatch::new()
            .put(ledger_key, ledger_value)
            .put(mpu_key(&upload()), seeded(door));
        if door == Door::Completing {
            let record = metadata::SegmentRecord::new(
                vec![ChunkRef {
                    id: 0x0f_0001,
                    scheme: EcScheme::None,
                    len: 5,
                    placement: vec![1],
                }],
                0,
            )
            .expect("a segment");
            seed = seed.put(
                metadata::seg_key(&attempt(), 0).expect("a segment key"),
                metadata::encode(&record),
            );
        }
        assert_eq!(
            meta.commit(seed).await.expect("seeded"),
            CommitOutcome::Committed
        );
        meta
    }

    /// Which of the door's two states the store is in. Panics on any other: the session neither
    /// as seeded with no obligation, nor fenced with every obligation of its door and no other.
    async fn judge(meta: &dyn MetadataStore, door: Door, context: &str) -> Landing {
        let state = meta
            .get(&mpu_key(&upload()))
            .await
            .expect("read the session");
        let owed = meta.scan(b"retire:").await.expect("scan the obligations");
        if state.as_ref() == Some(&seeded(door)) {
            assert!(
                owed.is_empty(),
                "an unfenced session carries no obligation — {context}: {owed:?}"
            );
            return Landing::Before;
        }
        assert_eq!(
            state.as_ref(),
            Some(&fenced(door)),
            "the session is either as seeded or fenced — {context}"
        );
        let expected = obligations(door);
        let found: Vec<&Vec<u8>> = owed.iter().map(|(key, _)| key).collect();
        let wanted: Vec<&Vec<u8>> = expected.iter().map(|(key, _)| key).collect();
        assert_eq!(
            found, wanted,
            "a fenced session carries every obligation of its door, and no other — {context}"
        );
        for ((key, value), (_, owes)) in owed.iter().zip(&expected) {
            let (_, _, payload) = decode_retire_obligation(key, value)
                .unwrap_or_else(|fault| panic!("the obligation decodes ({fault}) — {context}"));
            match owes {
                Owes::SessionAll => assert!(
                    payload.session() && payload.parts() == Some(&PartScope::All),
                    "{payload:?} — {context}"
                ),
                Owes::AttemptSegments => assert_eq!(
                    payload.segments(),
                    Some(&attempt()),
                    "the records obligation names the fence epoch's range — {context}"
                ),
            }
        }
        Landing::After
    }

    /// Tear a fenced session down as the operator does after an abort — passes of the reaper and
    /// its record-only drain, which reads no clock for an `Aborting` session — and assert it is
    /// reclaimed: its record gone, both of its `retire:` ranges and its attempt's segments
    /// drained, the admission count back to zero.
    async fn assert_reclaimed(meta: &dyn MetadataStore, context: &str) {
        assert_reclaimed_of(meta, &upload(), &attempt(), context).await;
    }

    /// [`assert_reclaimed`] for upload `id`, whose fenced attempt wrote under `group`.
    async fn assert_reclaimed_of(
        meta: &dyn MetadataStore,
        id: &UploadId,
        group: &SegmentGroup,
        context: &str,
    ) {
        let key = mpu_key(id);
        let clock = ManualClock::new(1_000_000);
        for _ in 0..6 {
            if meta.get(&key).await.unwrap().is_none() {
                break;
            }
            reap(meta, &clock).await;
        }
        assert_eq!(meta.get(&key).await.unwrap(), None, "deleted — {context}");
        for prefix in [
            retire_session_range(RetireMode::Bytes, id),
            retire_session_range(RetireMode::Records, id),
            metadata::seg_range_prefix(group),
        ] {
            assert!(
                meta.scan(&prefix).await.unwrap().is_empty(),
                "{} is drained — {context}",
                String::from_utf8_lossy(&prefix)
            );
        }
        let ledger = meta.get(MPUCTL_KEY).await.unwrap().expect("the ledger");
        assert_eq!(
            decode_admission_record(&ledger).unwrap().count(),
            0,
            "the admission slot is released — {context}"
        );
    }

    /// The simulated-TiKV store with each commit request in transit for one hop and then run on a
    /// task of its own: a cut during the transit drops the request, which never reached the store;
    /// once there, it goes on to land though the abort is cut before it is answered. That task is
    /// the store's side of the commit, so it is deliberately left running when the caller drops
    /// its handle — the fault these rows inject. Counts the commits that reached the store and
    /// those answered.
    pub(super) struct Sent {
        pub(super) inner: Arc<SimTikvMetadataStore>,
        pub(super) sent: AtomicU32,
        pub(super) answered: AtomicU32,
    }

    #[async_trait]
    impl MetadataStore for Sent {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            madsim::time::sleep(Duration::from_millis(1)).await;
            let inner = Arc::clone(&self.inner);
            self.sent.fetch_add(1, Ordering::SeqCst);
            let outcome = madsim::task::spawn(async move { inner.commit(batch).await })
                .await
                .expect("the commit task");
            self.answered.fetch_add(1, Ordering::SeqCst);
            outcome
        }
    }

    /// Seed the door's session, cut an operator abort at `cut_micros`, let what it sent land, and
    /// judge the store: its state, and whether a fence the abort sent was never answered and
    /// landed after the cut — the operator gave up, and its fence went on — in which case the
    /// drain must reclaim the session.
    pub(super) async fn abort_cut_at(door: Door, cut_micros: u64) -> (Landing, bool) {
        let meta = seeded_store(door).await;
        let sent = Sent {
            inner: Arc::clone(&meta),
            sent: AtomicU32::new(0),
            answered: AtomicU32::new(0),
        };
        let id = upload();
        let cut = madsim::time::timeout(
            Duration::from_micros(cut_micros),
            operator_abort(&sent, &id),
        )
        .await;
        madsim::time::sleep(Duration::from_millis(LAND_MILLIS)).await;
        let context = format!("{door:?} door, cut at {cut_micros}us: {cut:?}");
        if let Ok(finished) = &cut {
            assert!(
                matches!(finished, Ok(OperatorAbortOutcome::Fenced { .. })),
                "an abort that ran to its end fenced — {context}"
            );
        }
        let landing = judge(&*meta, door, &context).await;
        if landing == Landing::Before {
            assert!(
                cut.is_err(),
                "a finished abort left the session unfenced — {context}"
            );
        }
        let late = landing == Landing::After
            && sent.sent.load(Ordering::SeqCst) > sent.answered.load(Ordering::SeqCst);
        if late {
            assert_reclaimed(&*meta, &context).await;
        }
        (landing, late)
    }

    /// **The campaign row, one per door:** a cut drawn from the seed, anywhere in the span.
    pub(super) async fn prop_operator_abort_cut_never_strands(door: Door, rng: &mut ChaCha8Rng) {
        let steps = CUT_SPAN_MICROS / CUT_STEP_MICROS;
        let cut = u64::from(rng.next_u32()) % (steps + 1) * CUT_STEP_MICROS + CUT_STEP_MICROS / 2;
        abort_cut_at(door, cut).await;
    }

    /// **Both sides of the commit are reached, per door:** every cut across the span is judged,
    /// and the sweep must see the session left unfenced by an early cut and fenced by a late one,
    /// so the commit point lies inside it and every instant around it was tried — and at least
    /// one cut must fall after the fence was sent and before it was answered, so a fence landing
    /// after the operator gave up, and its reclamation, are tried too.
    pub(super) async fn prop_operator_abort_cut_reaches_both_sides(door: Door) {
        let mut seen = Vec::new();
        let mut late = 0;
        let mut cut = CUT_STEP_MICROS / 2;
        while cut <= CUT_SPAN_MICROS {
            let (landing, landed_late) = abort_cut_at(door, cut).await;
            seen.push((cut, landing));
            late += usize::from(landed_late);
            cut += CUT_STEP_MICROS;
        }
        for landing in [Landing::Before, Landing::After] {
            assert!(
                seen.iter().any(|(_, at)| *at == landing),
                "{door:?} door: no cut left the store {landing:?}: {seen:?}"
            );
        }
        // One flip, never back: a later cut never finds less done than an earlier one.
        let flips = seen.windows(2).filter(|w| w[0].1 != w[1].1).count();
        assert_eq!(flips, 1, "{door:?} door: {seen:?}");
        assert!(
            late >= 1,
            "{door:?} door: no cut fell between the fence's send and its answer: {seen:?}"
        );
    }

    /// Every door, for the regression replay.
    pub(super) async fn prop_operator_abort_every_door(rng: &mut ChaCha8Rng) {
        for door in Door::ALL {
            prop_operator_abort_cut_never_strands(door, rng).await;
        }
    }

    /// What [`Unknown`] does with a fence commit before it answers it with an outcome it does not
    /// report.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Fate {
        /// Keeps it in flight, unapplied, and answers 1031 (it may still land); the row lands it
        /// later ([`Unknown::land_late`]).
        InFlight,
        /// Applies it, then answers 1021 (out of flight).
        Landed,
        /// Applies it and tears the session down — the drain's passes running between the
        /// commit and the abort's next read — then answers 1021.
        LandedAndTornDown,
    }

    /// The simulated-TiKV store, answering every fence commit (one that puts the session record)
    /// with an outcome it does not report, after doing with it what [`Fate`] says.
    struct Unknown {
        inner: Arc<SimTikvMetadataStore>,
        fate: Fate,
        in_flight: Mutex<Vec<WriteBatch>>,
    }

    impl Unknown {
        /// Offer every fence still in flight to the store, in the order the abort sent them, and
        /// what it answers each.
        async fn land_late(&self) -> Vec<CommitOutcome> {
            let batches = std::mem::take(&mut *self.in_flight.lock().unwrap());
            let mut landed = Vec::new();
            for batch in batches {
                landed.push(self.inner.commit(batch).await.unwrap());
            }
            landed
        }
    }

    #[async_trait]
    impl MetadataStore for Unknown {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let session = mpu_key(&upload());
            if !batch.puts.iter().any(|(key, _)| *key == session) {
                return self.inner.commit(batch).await;
            }
            let code = if self.fate == Fate::InFlight {
                self.in_flight.lock().unwrap().push(batch);
                SIM_TRANSACTION_TIMED_OUT
            } else {
                let landed = self.inner.commit(batch).await?;
                assert_eq!(landed, CommitOutcome::Committed, "the fence lands whole");
                if self.fate == Fate::LandedAndTornDown {
                    assert_reclaimed(&*self.inner, "torn down before the abort reads").await;
                }
                SIM_COMMIT_UNKNOWN_RESULT
            };
            Err(BoxError::from(sim_commit_unknown_result(code)))
        }
    }

    /// **An abort whose fence outcomes the store could not report claims no more than it saw.**
    /// Per door, the session as seeded and every fence commit answered with an unknown outcome
    /// after `fate`:
    ///
    /// * `InFlight` — every fence stays in flight: the abort spends all [`ABORT_ROUNDS`] and
    ///   returns in doubt, saying a fence may still land, the store as seeded. The operator gives
    ///   up there. The fences then land late, in order: the first lands whole, every later one is
    ///   refused, and the drain reclaims the session.
    /// * `Landed` — the fence landed: the abort finds the session fenced, but may not claim the
    ///   fence as its own, since a rival fence of the same bytes leaves the same record, so it
    ///   answers `FencedUnattributed`, never `Fenced`.
    /// * `LandedAndTornDown` — the fence landed and the drain tore the session down before the
    ///   abort read again: the abort finds no record, and answers `AbsentAfterDoubt`, never the
    ///   `NoSuchUpload` that says nothing was written.
    pub(super) async fn prop_operator_abort_outcome_unknown(door: Door, fate: Fate) {
        let meta = seeded_store(door).await;
        let unknown = Unknown {
            inner: Arc::clone(&meta),
            fate,
            in_flight: Mutex::new(Vec::new()),
        };
        let outcome = operator_abort(&unknown, &upload()).await;
        let context = format!("{door:?} door, {fate:?}: {outcome:?}");
        match fate {
            Fate::InFlight => {
                assert!(
                    matches!(
                        &outcome,
                        Err(AbortError::InDoubt(doubt)) if doubt.may_still_commit
                            && matches!(doubt.cause, Stop::RoundsSpent { rounds } if rounds == ABORT_ROUNDS)
                    ),
                    "the abort spends its rounds and says a fence may still land — {context}"
                );
                assert_eq!(judge(&*meta, door, &context).await, Landing::Before);
                let mut landed = vec![CommitOutcome::Conflict; ABORT_ROUNDS as usize];
                landed[0] = CommitOutcome::Committed;
                assert_eq!(
                    unknown.land_late().await,
                    landed,
                    "the first fence lands late, whole, and no later one lands — {context}"
                );
                assert_eq!(judge(&*meta, door, &context).await, Landing::After);
                assert_reclaimed(&*meta, &context).await;
            }
            Fate::Landed => {
                assert_eq!(
                    outcome.as_ref().ok(),
                    Some(&OperatorAbortOutcome::FencedUnattributed {
                        epoch: door.epoch() + 1
                    }),
                    "{context}"
                );
                assert_eq!(judge(&*meta, door, &context).await, Landing::After);
            }
            Fate::LandedAndTornDown => {
                assert_eq!(
                    outcome.as_ref().ok(),
                    Some(&OperatorAbortOutcome::AbsentAfterDoubt),
                    "{context}"
                );
            }
        }
    }

    // ---- the operator abort against a live Complete ----

    /// The upload the race rows create and complete.
    pub(super) fn racer() -> UploadId {
        UploadId::new("0e".repeat(16)).expect("32 lowercase-hex characters")
    }

    /// The segment nonce Create mints for it.
    pub(super) fn racer_nonce() -> SegmentNonce {
        SegmentNonce::new("e0".repeat(16)).expect("32 lowercase-hex characters")
    }

    /// The group the Complete writes its segments under. The session is created at `Open@0`, so
    /// the Complete's fence puts it at `Completing@1`, and an operator abort that wins fences that
    /// to `Aborting@2`, naming `seg:<g>:1:`.
    pub(super) fn race_group() -> SegmentGroup {
        SegmentGroup::from_nonce(racer_nonce(), 1)
    }

    /// The race session's parts, and the chunks of each: together one more than a flat map
    /// holds, so the Complete writes the attempt's `seg:` records in a segment batch before its
    /// flip. One segment batch: a second would need about 250 segments to pass the operation
    /// envelope (`MAX_BATCH_OPS`), some 39,000 planted chunks a run, and adds no new transition —
    /// every segment batch moves the cursor the abort's fence requires, as this one does.
    const RACE_PARTS: u32 = 2;
    const RACE_PART_CHUNKS: u32 = MAX_MAP_CHUNKS / 2 + 1;

    /// The stamps the race's Create and Complete carry, on the wall clock both name.
    const RACE_CREATED_AT: u64 = 1_000;
    pub(super) const RACE_COMPLETED_AT: u64 = 2_000;

    /// The earliest an abort starts after the Complete's fence landed. Half a millisecond off the
    /// model's grid, so no hop of the abort ties with one of the Complete; and past 1 ms, the
    /// least madsim sleeps.
    const RACE_FIRST_START_MICROS: u64 = 1_500;

    /// The latest an abort starts, in whole milliseconds after [`RACE_FIRST_START_MICROS`]. The
    /// Complete's flip lands about 9 ms after its fence, so the span's last starts find the upload
    /// `Completed`.
    const RACE_SPAN_MILLIS: u64 = 12;

    /// A session made by the production Create on the simulated-TiKV model, in a bucket, with
    /// [`RACE_PARTS`] parts of [`RACE_PART_CHUNKS`] one-fragment chunks planted as the part commit
    /// writes them (`part:` and `psum:` in one batch, `0016:660`), each in the codec's own
    /// spelling: the store, and the list a Complete of every part names.
    pub(super) async fn race_store() -> (Arc<SimTikvMetadataStore>, NamedParts) {
        let meta = Arc::new(SimTikvMetadataStore::new());
        let bucket = WriteBatch::new().put(metadata::bucket_key(BUCKET), MARKER);
        assert_eq!(meta.commit(bucket).await.unwrap(), CommitOutcome::Committed);
        let id = racer();
        let object = format!("{BUCKET}/{id}");
        let request = CreateRequest {
            bucket: BUCKET,
            parent: COMPLETE_PARENT,
            object: &object,
            content_type: None,
            created_at_millis: RACE_CREATED_AT,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let created = create_session(
            &*meta,
            &Budget::shipped(),
            &request,
            &mut OneIdentity(Some((id.clone(), racer_nonce()))),
        )
        .await
        .unwrap();
        assert!(
            matches!(created, CreateOutcome::Created { .. }),
            "{created:?}"
        );
        let mut named = Vec::new();
        for n in 1..=RACE_PARTS {
            let number = PartNumber::new(n).unwrap();
            let chunks: Vec<ChunkRef> = (0..RACE_PART_CHUNKS)
                .map(|i| ChunkRef {
                    id: 0x0e_0000 + ChunkId::from(n) * 0x1000 + ChunkId::from(i),
                    scheme: EcScheme::None,
                    len: 4_096,
                    placement: vec![1],
                })
                .collect();
            let len = u64::from(RACE_PART_CHUNKS) * 4_096;
            let digest = format!("{n:064x}");
            let json = format!(
                "{{\"chunks\":{},\"len\":{len},\"digest\":\"{digest}\",\
                 \"committed_at_millis\":{RACE_CREATED_AT},\"session_epoch\":0}}",
                String::from_utf8(metadata::encode(&chunks).to_vec()).unwrap()
            );
            let record = metadata::encode(&decode_part_record(json.as_bytes()).expect("a part"));
            assert_eq!(record, json.as_bytes(), "fixture: the codec's own spelling");
            let digest = Digest::from_hex(&digest).unwrap();
            let summary = PartSummary {
                chunks: RACE_PART_CHUNKS,
                len,
                digest,
                committed_at_millis: RACE_CREATED_AT,
            };
            let planted = WriteBatch::new()
                .put(part_key(&id, number), record)
                .put(psum_key(&id, number), metadata::encode(&summary));
            assert_eq!(
                meta.commit(planted).await.unwrap(),
                CommitOutcome::Committed
            );
            named.push((number, digest));
        }
        (meta, NamedParts::new(named).unwrap())
    }

    /// One writer's handle on the shared race store: every call goes through to it, and each
    /// commit of the writer is logged with what the store answered. The writer's first commit to
    /// land — for the Complete, its fence — adds a permit to [`Self::landed`].
    struct Writer {
        inner: Arc<SimTikvMetadataStore>,
        commits: Mutex<Vec<CommitOutcome>>,
        landed: tokio::sync::Semaphore,
    }

    impl Writer {
        fn new(inner: &Arc<SimTikvMetadataStore>) -> Self {
            Self {
                inner: Arc::clone(inner),
                commits: Mutex::new(Vec::new()),
                landed: tokio::sync::Semaphore::new(0),
            }
        }

        /// The writer's commits that answered `Conflict`: rounds it lost to the other writer.
        fn lost(&self) -> usize {
            self.commits
                .lock()
                .unwrap()
                .iter()
                .filter(|outcome| **outcome == CommitOutcome::Conflict)
                .count()
        }
    }

    #[async_trait]
    impl MetadataStore for Writer {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let outcome = self.inner.commit(batch).await;
            if let Ok(answered) = &outcome {
                let mut commits = self.commits.lock().unwrap();
                if *answered == CommitOutcome::Committed
                    && !commits.contains(&CommitOutcome::Committed)
                {
                    self.landed.add_permits(1);
                }
                commits.push(*answered);
            }
            outcome
        }
    }

    /// How a race of the operator abort against a live Complete ended.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum RaceEnd {
        /// The Complete published, and no fence of the abort landed.
        Completed,
        /// The abort fenced the Complete's `Completing@1` to `Aborting@2`; `segments` is whether
        /// the Complete's segment batch had landed by then.
        Aborted { segments: bool },
    }

    /// One race: where the abort started, how it ended, what the abort answered (`None` for an
    /// error), and how many of the abort's fence commits lost to the Complete.
    #[derive(Debug, Clone)]
    pub(super) struct Race {
        start_micros: u64,
        end: RaceEnd,
        answered: Option<OperatorAbortOutcome>,
        lost: usize,
    }

    /// **Race an operator abort against a live Complete.** The production Complete of the race
    /// session runs from the start, and the production operator abort starts `start_micros` after
    /// the Complete's fence landed, so it reads the session at `Completing@1` or later. The model
    /// spends a hop on every read and two on every commit, and an abort started off the
    /// millisecond grid never ties with the Complete: from there the Complete's reads, its segment
    /// batch and its flip interleave with the abort's reads and fences, each fence requiring the
    /// exact session bytes its writer last read. [`judge_race`] then judges the end state and runs
    /// the drain's passes after it.
    pub(super) async fn race_at(start_micros: u64) -> Race {
        let (meta, named) = race_store().await;
        let id = racer();
        let completer = Writer::new(&meta);
        let operator = Writer::new(&meta);
        let complete = complete(&completer, &id, &named, RACE_COMPLETED_AT);
        let abort = async {
            let fenced =
                madsim::time::timeout(Duration::from_secs(10), completer.landed.acquire()).await;
            assert!(
                matches!(fenced, Ok(Ok(_))),
                "the Complete's fence landed first"
            );
            madsim::time::sleep(Duration::from_micros(start_micros)).await;
            operator_abort(&operator, &id).await
        };
        let (completed, aborted) = futures_util::future::join(complete, abort).await;
        let context = format!(
            "abort started {start_micros}us after the Complete's fence; the Complete answered \
             {completed:?} over commits {:?}; the abort answered {aborted:?} over commits {:?}",
            completer.commits.lock().unwrap(),
            operator.commits.lock().unwrap()
        );
        let end = judge_race(&*meta, &completed, &aborted, &context).await;
        Race {
            start_micros,
            end,
            answered: aborted.ok(),
            lost: operator.lost(),
        }
    }

    /// The two end states a race may leave, and nothing else:
    ///
    /// * **`Completed`** — the Complete published, the abort answered the `Completed` upload (or
    ///   spent its rounds against the live Complete, with none of its fences landed), and **no**
    ///   obligation names the attempt's `seg:<g>:1:` range, which the published root names. The
    ///   drain's passes then leave those segments and the object where they are.
    /// * **`Aborting@2`** — the abort's fence landed and the Complete answered `NoSuchUpload`
    ///   with nothing published; the store holds exactly the door's two obligations, the records
    ///   one naming `seg:<g>:1:`; and the drain's passes reclaim the session, the attempt's
    ///   segments included (X57).
    async fn judge_race(
        meta: &dyn MetadataStore,
        completed: &std::result::Result<CompleteOutcome, CompleteError>,
        aborted: &std::result::Result<OperatorAbortOutcome, AbortError>,
        context: &str,
    ) -> RaceEnd {
        let id = racer();
        let group = race_group();
        let segments_prefix = metadata::seg_range_prefix(&group);
        let published_at = metadata::dirent_key(COMPLETE_PARENT, &format!("{BUCKET}/{id}"));
        let session = meta
            .get(&mpu_key(&id))
            .await
            .unwrap()
            .map(|value| decode_session_record(&value).expect("a valid session"));
        let owed = meta.scan(b"retire:").await.unwrap();
        let segments = meta.scan(&segments_prefix).await.unwrap();
        let published = meta.get(&published_at).await.unwrap();
        let naming_the_attempt: Vec<&Vec<u8>> = owed
            .iter()
            .filter(|(key, value)| {
                let (_, _, payload) = decode_retire_obligation(key, value)
                    .unwrap_or_else(|fault| panic!("an obligation decodes ({fault}) — {context}"));
                payload.segments() == Some(&group)
            })
            .map(|(key, _)| key)
            .collect();
        match session.as_ref().map(|record| record.state()) {
            Some(SessionState::Completed { .. }) => {
                assert!(
                    matches!(completed, Ok(CompleteOutcome::Published(_))),
                    "the Complete published — {context}"
                );
                assert!(
                    matches!(
                        aborted,
                        Ok(OperatorAbortOutcome::Completed { epoch: 2 })
                            | Err(AbortError::Stopped {
                                cause: Stop::RoundsSpent { .. },
                                ..
                            })
                    ),
                    "the abort refused the Completed upload, or spent its rounds with none of its \
                     fences landed — {context}"
                );
                assert!(
                    naming_the_attempt.is_empty(),
                    "no obligation names the published attempt's segments — {context}"
                );
                assert!(
                    !segments.is_empty() && published.is_some(),
                    "the object is published over the attempt's segments — {context}"
                );
                let clock = ManualClock::new(1_000_000);
                for _ in 0..3 {
                    reap(meta, &clock).await;
                }
                assert_eq!(
                    meta.scan(&segments_prefix).await.unwrap(),
                    segments,
                    "the drain leaves the published segments — {context}"
                );
                assert!(
                    meta.get(&published_at).await.unwrap().is_some(),
                    "the object stays published — {context}"
                );
                RaceEnd::Completed
            }
            Some(SessionState::Aborting {}) => {
                assert_eq!(
                    session.as_ref().map(SessionRecord::epoch),
                    Some(2),
                    "Completing@1 fenced to Aborting@2 — {context}"
                );
                assert_eq!(
                    aborted.as_ref().ok(),
                    Some(&OperatorAbortOutcome::Fenced { epoch: 2 }),
                    "{context}"
                );
                assert!(
                    matches!(
                        completed,
                        Ok(CompleteOutcome::Refused(Refusal::NoSuchUpload))
                    ),
                    "the Complete answers the aborted upload absent — {context}"
                );
                assert!(published.is_none(), "nothing published — {context}");
                let token = RetireToken::Session {
                    upload_id: id.clone(),
                    epoch: 1,
                    part: None,
                };
                let records = retire_key(RetireMode::Records, &token);
                let keys: Vec<&Vec<u8>> = owed.iter().map(|(key, _)| key).collect();
                assert_eq!(
                    keys,
                    vec![&retire_key(RetireMode::Bytes, &token), &records],
                    "exactly the Completing door's two obligations — {context}"
                );
                assert_eq!(
                    naming_the_attempt,
                    vec![&records],
                    "the records obligation names seg:<g>:1: — {context}"
                );
                let (_, _, bytes) = decode_retire_obligation(&owed[0].0, &owed[0].1).unwrap();
                assert!(
                    bytes.session() && bytes.parts() == Some(&PartScope::All),
                    "{bytes:?} — {context}"
                );
                assert_reclaimed_of(meta, &id, &group, context).await;
                RaceEnd::Aborted {
                    segments: !segments.is_empty(),
                }
            }
            other => panic!("a race ends Completed or Aborting, never {other:?} — {context}"),
        }
    }

    /// **The race campaign row:** an abort started at a point drawn from the seed, anywhere from
    /// the Complete's fence to past its flip.
    pub(super) async fn prop_operator_abort_races_a_live_complete(rng: &mut ChaCha8Rng) {
        let millis = u64::from(rng.next_u32()) % (RACE_SPAN_MILLIS + 1);
        race_at(RACE_FIRST_START_MICROS + millis * 1_000).await;
    }

    /// **Every end of the race is reached:** an abort started at every millisecond from the
    /// Complete's fence to past its flip. The sweep must see the abort fence the session before
    /// the segment batch and after it (the flip then loses); the abort lose a round to a commit
    /// of the Complete and still fence, the session re-read at the cursor that commit moved; the
    /// flip win over an abort that had read the session `Completing`, whose next round then
    /// refuses the `Completed` upload; and the Complete finish before the abort reads at all.
    pub(super) async fn prop_operator_abort_race_reaches_every_end() {
        let mut seen = Vec::new();
        for millis in 0..=RACE_SPAN_MILLIS {
            seen.push(race_at(RACE_FIRST_START_MICROS + millis * 1_000).await);
        }
        let runs: Vec<(u64, RaceEnd, &Option<OperatorAbortOutcome>, usize)> = seen
            .iter()
            .map(|race| (race.start_micros, race.end, &race.answered, race.lost))
            .collect();
        let reached = |what: &str, holds: &dyn Fn(&Race) -> bool| {
            assert!(
                seen.iter().any(holds),
                "no race {what}: (start, end, abort answered, rounds lost) {runs:?}"
            );
        };
        reached("fenced before the segment batch", &|race| {
            race.end == RaceEnd::Aborted { segments: false }
        });
        reached("fenced after the segment batch, before the flip", &|race| {
            race.end == RaceEnd::Aborted { segments: true }
        });
        reached("fenced after losing a round to the Complete", &|race| {
            matches!(race.end, RaceEnd::Aborted { .. }) && race.lost > 0
        });
        reached(
            "lost to the flip, then refused the Completed upload",
            &|race| {
                race.end == RaceEnd::Completed
                    && race.lost > 0
                    && race.answered == Some(OperatorAbortOutcome::Completed { epoch: 2 })
            },
        );
        reached("started after the flip", &|race| {
            race.end == RaceEnd::Completed && race.lost == 0
        });
    }

    // ---- the operator expiry of a foreign-clocked Completed session ----

    /// A `Completed@4` state, `extra` spelled after its `completion`.
    fn completed_state(extra: &str) -> String {
        format!(
            "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
             \"{}-1\",\"completed_at_millis\":100,\"complete_fingerprint\":\"{}\"}}{extra}}}",
            "ab".repeat(32),
            "cd".repeat(32)
        )
    }

    /// The session the operator expiry exists for: published, `Completed@4`, under a clock the
    /// deployed reaper ([`reap`], `wall`) does not own, so no tombstone window will ever end it.
    fn foreign_completed() -> Bytes {
        session(4, 1, &completed_state(""))
    }

    /// [`foreign_completed`] as an expiry leaves it: the authorization in its one spelling, every
    /// other byte as it was — checked against both the codec's spelling and the record's own
    /// transition.
    fn expiry_authorized() -> Bytes {
        let spelled = session(
            4,
            1,
            &completed_state(",\"operator_expiry_authorized\":true"),
        );
        let record = decode_session_record(&foreign_completed()).expect("a legal session");
        let transitioned = record.expiry_authorized().expect("a Completed session");
        assert_eq!(metadata::encode(&transitioned), spelled);
        spelled
    }

    /// A second upload, published under the same foreign clock and never authorized: the counted
    /// peer the expiry rows seed beside theirs, which nothing may end.
    fn peer() -> UploadId {
        UploadId::new("0d".repeat(16)).expect("32 lowercase-hex characters")
    }

    fn peer_session() -> Bytes {
        let json = format!(
            "{{\"parent\":42,\"object\":\"p\",\"created_at_millis\":100,\
             \"clock_source\":\"logical\",\"segment_nonce\":\"{}\",\"epoch\":4,\
             \"attempts\":1,\"state\":{}}}",
            "d0".repeat(16),
            completed_state("")
        );
        let record = decode_session_record(json.as_bytes()).expect("a legal session");
        let bytes = metadata::encode(&record);
        assert_eq!(bytes, json.as_bytes(), "fixture: the codec's own spelling");
        bytes
    }

    /// A store holding [`foreign_completed`] and the admission record counting it — and, with
    /// `peer`, [`peer_session`] counted beside it, so a second release of the expiry's slot shows
    /// as a count one lower than it should be, where a ledger at one would refuse it unseen.
    async fn expiry_store(peer: bool) -> Arc<SimTikvMetadataStore> {
        let meta = Arc::new(SimTikvMetadataStore::new());
        let (ledger_key, ledger_value) = ledger(1 + u64::from(peer));
        let mut seed = WriteBatch::new()
            .put(ledger_key, ledger_value)
            .put(mpu_key(&upload()), foreign_completed());
        if peer {
            seed = seed.put(mpu_key(&self::peer()), peer_session());
        }
        assert_eq!(
            meta.commit(seed).await.expect("seeded"),
            CommitOutcome::Committed
        );
        meta
    }

    /// The admission count.
    async fn admitted(meta: &dyn MetadataStore) -> u64 {
        let ledger = meta.get(MPUCTL_KEY).await.unwrap().expect("the ledger");
        decode_admission_record(&ledger).unwrap().count()
    }

    /// Which of its two states an expiry's store is in: the session as seeded, unauthorized, or
    /// authorized with every other byte unchanged. Panics on any other — and on any `retire:`
    /// key, since the expiry installs no obligation.
    async fn judge_expiry(meta: &dyn MetadataStore, context: &str) -> Landing {
        let state = meta
            .get(&mpu_key(&upload()))
            .await
            .expect("read the session");
        assert!(
            meta.scan(b"retire:").await.unwrap().is_empty(),
            "the expiry installs no obligation — {context}"
        );
        if state.as_ref() == Some(&foreign_completed()) {
            return Landing::Before;
        }
        assert_eq!(
            state.as_ref(),
            Some(&expiry_authorized()),
            "the session is either as seeded or authorized — {context}"
        );
        Landing::After
    }

    /// The record-only drain's passes over an expiry's store — the operator one-shot's
    /// `--reap-abandoned-uploads`, under the `wall` clock the session is foreign to — and its
    /// judgment: an authorized session is deleted with exactly one slot released; an unauthorized
    /// one, and the peer, are kept byte for byte. A further pass changes nothing: no record comes
    /// back, and no slot is released twice.
    async fn assert_drained(
        meta: &dyn MetadataStore,
        landing: Landing,
        counted: u64,
        context: &str,
    ) {
        let clock = ManualClock::new(1_000_000);
        for _ in 0..4 {
            reap(meta, &clock).await;
        }
        let expected = match landing {
            Landing::Before => (Some(foreign_completed()), counted),
            Landing::After => (None, counted - 1),
        };
        for pass in ["drained", "drained again"] {
            assert_eq!(
                (
                    meta.get(&mpu_key(&upload())).await.unwrap(),
                    admitted(meta).await
                ),
                expected,
                "{landing:?}, {pass}: an unauthorized session is kept and counted, an authorized \
                 one deleted with one slot released — {context}"
            );
            if counted > 1 {
                assert_eq!(
                    meta.get(&mpu_key(&peer())).await.unwrap(),
                    Some(peer_session()),
                    "the peer is never ended — {context}"
                );
            }
            reap(meta, &clock).await;
        }
    }

    /// Seed [`foreign_completed`] beside its peer, cut an operator expiry at `cut_micros`, let
    /// what it sent land, judge the store, then drain it and judge the end state. Returns the
    /// landing, and whether an authorization the expiry sent was never answered and landed after
    /// the cut — the operator gave up, and its authorization went on, so the drain ended the
    /// session though no answer ever said it was authorized.
    pub(super) async fn expire_cut_at(cut_micros: u64) -> (Landing, bool) {
        let meta = expiry_store(true).await;
        let sent = Sent {
            inner: Arc::clone(&meta),
            sent: AtomicU32::new(0),
            answered: AtomicU32::new(0),
        };
        let id = upload();
        let cut = madsim::time::timeout(
            Duration::from_micros(cut_micros),
            operator_expire(&sent, &id),
        )
        .await;
        madsim::time::sleep(Duration::from_millis(LAND_MILLIS)).await;
        let context = format!("expiry cut at {cut_micros}us: {cut:?}");
        if let Ok(finished) = &cut {
            assert_eq!(
                finished.as_ref().ok(),
                Some(&OperatorExpireOutcome::Authorized { epoch: 4 }),
                "an expiry that ran to its end authorized — {context}"
            );
        }
        let landing = judge_expiry(&*meta, &context).await;
        if landing == Landing::Before {
            assert!(
                cut.is_err(),
                "a finished expiry left the session unauthorized — {context}"
            );
        }
        assert_eq!(
            admitted(&*meta).await,
            2,
            "the expiry moves no count — {context}"
        );
        let late = landing == Landing::After
            && sent.sent.load(Ordering::SeqCst) > sent.answered.load(Ordering::SeqCst);
        assert_drained(&*meta, landing, 2, &context).await;
        (landing, late)
    }

    /// **The campaign row:** an expiry cut at an instant drawn from the seed, anywhere in the span.
    pub(super) async fn prop_operator_expire_cut_never_strands(rng: &mut ChaCha8Rng) {
        let steps = CUT_SPAN_MICROS / CUT_STEP_MICROS;
        let cut = u64::from(rng.next_u32()) % (steps + 1) * CUT_STEP_MICROS + CUT_STEP_MICROS / 2;
        expire_cut_at(cut).await;
    }

    /// **Both sides of the expiry's commit are reached:** every cut across the span is judged, and
    /// the sweep must see the session left unauthorized by an early cut and authorized — then
    /// ended by the drain — by a late one, with one flip and never back; and at least one cut must
    /// fall after the authorization was sent and before it was answered, so an authorization that
    /// lands after the operator gave up, and the delete it licenses, are tried too.
    pub(super) async fn prop_operator_expire_cut_reaches_both_sides() {
        let mut seen = Vec::new();
        let mut late = 0;
        let mut cut = CUT_STEP_MICROS / 2;
        while cut <= CUT_SPAN_MICROS {
            let (landing, landed_late) = expire_cut_at(cut).await;
            seen.push((cut, landing));
            late += usize::from(landed_late);
            cut += CUT_STEP_MICROS;
        }
        for landing in [Landing::Before, Landing::After] {
            assert!(
                seen.iter().any(|(_, at)| *at == landing),
                "no expiry cut left the store {landing:?}: {seen:?}"
            );
        }
        let flips = seen.windows(2).filter(|w| w[0].1 != w[1].1).count();
        assert_eq!(flips, 1, "{seen:?}");
        assert!(
            late >= 1,
            "no expiry cut fell between the authorization's send and its answer: {seen:?}"
        );
    }

    /// **An expiry whose commit outcomes the store could not report claims no more than it saw,
    /// and a late landing never resurrects the session.** [`foreign_completed`] as seeded, and
    /// every authorization commit answered with an unknown outcome after `fate`:
    ///
    /// * `InFlight` — every authorization stays in flight: the expiry spends all
    ///   [`EXPIRE_ROUNDS`] and returns in doubt, saying one may still land, the store as seeded.
    ///   The operator gives up there. The first then lands late and whole, and the drain ends the
    ///   session; every later one, landing after that delete, is refused — each required the
    ///   seeded bytes — so no `mpu:` record comes back and no slot is released again.
    /// * `Landed` — the authorization landed: the expiry finds the session authorized, but may not
    ///   claim it, since a rival expiry of the same bytes leaves the same record, so it answers
    ///   `AuthorizedUnattributed`, never `Authorized`; the drain then ends the session.
    /// * `LandedAndTornDown` — the authorization landed and the drain ended the session before the
    ///   expiry read again: the expiry finds no record, and answers `AbsentAfterDoubt`, never the
    ///   `NoSuchUpload` that says nothing was written.
    pub(super) async fn prop_operator_expire_outcome_unknown(fate: Fate) {
        let meta = expiry_store(false).await;
        let unknown = Unknown {
            inner: Arc::clone(&meta),
            fate,
            in_flight: Mutex::new(Vec::new()),
        };
        let outcome = operator_expire(&unknown, &upload()).await;
        let context = format!("expiry, {fate:?}: {outcome:?}");
        match fate {
            Fate::InFlight => {
                assert!(
                    matches!(
                        &outcome,
                        Err(ExpireError::InDoubt(doubt)) if doubt.may_still_commit
                            && matches!(doubt.cause, ExpireStop::RoundsSpent { rounds } if rounds == EXPIRE_ROUNDS)
                    ),
                    "the expiry spends its rounds and says an authorization may still land — \
                     {context}"
                );
                assert_eq!(judge_expiry(&*meta, &context).await, Landing::Before);
                let mut batches = std::mem::take(&mut *unknown.in_flight.lock().unwrap());
                assert_eq!(batches.len(), EXPIRE_ROUNDS as usize, "{context}");
                let first = batches.remove(0);
                assert_eq!(
                    meta.commit(first).await.unwrap(),
                    CommitOutcome::Committed,
                    "the first authorization lands late, whole — {context}"
                );
                assert_eq!(judge_expiry(&*meta, &context).await, Landing::After);
                assert_drained(&*meta, Landing::After, 1, &context).await;
                for batch in batches {
                    assert_eq!(
                        meta.commit(batch).await.unwrap(),
                        CommitOutcome::Conflict,
                        "a later authorization, landing after the delete, is refused — {context}"
                    );
                }
                assert_drained(&*meta, Landing::After, 1, &context).await;
            }
            Fate::Landed => {
                assert_eq!(
                    outcome.as_ref().ok(),
                    Some(&OperatorExpireOutcome::AuthorizedUnattributed { epoch: 4 }),
                    "{context}"
                );
                assert_eq!(judge_expiry(&*meta, &context).await, Landing::After);
                assert_drained(&*meta, Landing::After, 1, &context).await;
            }
            Fate::LandedAndTornDown => {
                assert_eq!(
                    outcome.as_ref().ok(),
                    Some(&OperatorExpireOutcome::AbsentAfterDoubt),
                    "{context}"
                );
                assert_drained(&*meta, Landing::After, 1, &context).await;
            }
        }
    }
}

// ---- the reaper's exits from `Completing` (#1098) ----

/// The reaper's two exits from a `Completing` session (`0016:2188-2199`): a crash at every step of
/// each, from its fence to its last drain, and the rollback's race with a live Complete's flip.
mod completing_reaper_rows {
    use std::sync::atomic::AtomicU32;

    use super::operator_abort_rows::{
        race_group, race_store, racer, racer_nonce, Sent, CUT_STEP_MICROS, LAND_MILLIS,
        RACE_COMPLETED_AT,
    };
    use super::reaper_rows::{
        any_marked, complete, counted, ledger, reap, BUCKET, COMPLETE_PARENT,
    };
    use super::*;
    use wyrd_core::metadata::SegmentGroup;
    use wyrd_core::multipart::{
        psum_key, psum_range, retire_key, retire_session_range, CompleteOutcome, Digest,
        PartSummary, Refusal, SessionState, WALL_CLOCK_SOURCE,
    };
    use wyrd_custodian::reaper::{W_COMPLETING_MILLIS, W_SESSION_MILLIS};
    use wyrd_testkit::ManualClock;

    const DAY: u64 = 24 * 60 * 60 * 1_000;
    const MINUTE: u64 = 60 * 1_000;

    /// The reaper's instant in the crash rows: far enough from zero that every stamp below it is
    /// legal.
    const NOW: u64 = 1_000 * DAY;

    /// The epoch the `Completing` session is seeded at — `Open@2` fenced by a Complete. Either
    /// exit lands at `E + 1`.
    const E: u64 = 3;

    /// The most passes the rows run to settle an exit: the rollback takes one, the ceiling's
    /// teardown two (its terminal delete waits for the pass after its last drain).
    const PASSES: usize = 6;

    /// The reaper's two exits from `Completing`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Exit {
        /// Created inside `W_session`, fenced more than `W_completing` ago: `Completing@3 →
        /// Open@4` with `retire:records:s:<id>:3` `{seg: <g, 3>}`, the parts kept.
        Rollback,
        /// Created more than `W_session` ago, fenced a minute ago: `Completing@3 → Aborting@4`
        /// with `retire:bytes:s:<id>:3` `{session, all}` and `retire:records:s:<id>:3`
        /// `{seg: <g, 3>}`, then the teardown and the terminal delete.
        Ceiling,
    }

    impl Exit {
        const ALL: [Self; 2] = [Self::Rollback, Self::Ceiling];

        /// The session's `created_at_millis` and `fenced_at_millis`: only the exit's own window
        /// has run out at [`NOW`].
        const fn stamps(self) -> (u64, u64) {
            match self {
                Self::Rollback => (NOW - DAY, NOW - W_COMPLETING_MILLIS - MINUTE),
                Self::Ceiling => (NOW - W_SESSION_MILLIS - DAY, NOW - MINUTE),
            }
        }
    }

    fn upload() -> UploadId {
        UploadId::new("1c".repeat(16)).expect("32 lowercase-hex characters")
    }

    fn nonce() -> String {
        "c1".repeat(16)
    }

    /// The fenced attempt's segment group: the range the records obligation of either exit names.
    fn attempt() -> SegmentGroup {
        SegmentGroup::new(nonce(), E).expect("the attempt's group")
    }

    /// The one chunk of part 1, which the attempt's one segment names too.
    fn part_chunk() -> ChunkRef {
        ChunkRef {
            id: 0x1c_0001,
            scheme: EcScheme::None,
            len: 4_096,
            placement: vec![1],
        }
    }

    /// The exit's session at `epoch` in `state`, its attempt charged, on the wall clock the
    /// reaper reads. Checked against the codec's own spelling.
    fn session(exit: Exit, epoch: u64, state: &str) -> Bytes {
        let (created, _) = exit.stamps();
        let json = format!(
            "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":{created},\
             \"clock_source\":\"{WALL_CLOCK_SOURCE}\",\"segment_nonce\":\"{}\",\
             \"epoch\":{epoch},\"attempts\":1,\"state\":{state}}}",
            nonce()
        );
        let record = decode_session_record(json.as_bytes()).expect("a legal session");
        let bytes = metadata::encode(&record);
        assert_eq!(bytes, json.as_bytes(), "fixture: the codec's own spelling");
        bytes
    }

    /// The session as seeded: `Completing@3`, its one segment written.
    fn seeded(exit: Exit) -> Bytes {
        let (_, fenced) = exit.stamps();
        let state = format!(
            "{{\"kind\":\"Completing\",\"fenced_at_millis\":{fenced},\"segments_written\":1,\
             \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":{E}}}}}"
        );
        session(exit, E, &state)
    }

    /// The session as the exit's fence leaves it, the attempt still charged.
    fn fenced(exit: Exit) -> Bytes {
        let state = match exit {
            Exit::Rollback => "{\"kind\":\"Open\"}",
            Exit::Ceiling => "{\"kind\":\"Aborting\"}",
        };
        session(exit, E + 1, state)
    }

    fn token() -> RetireToken {
        RetireToken::Session {
            upload_id: upload(),
            epoch: E,
            part: None,
        }
    }

    /// The ceiling's `{session, all}` obligation.
    fn bytes_owed() -> Vec<u8> {
        retire_key(RetireMode::Bytes, &token())
    }

    /// Either exit's `{seg: <g, 3>}` obligation.
    fn records_owed() -> Vec<u8> {
        retire_key(RetireMode::Records, &token())
    }

    /// A store holding the exit's session, its part (`part:` and `psum:`), the one segment its
    /// attempt wrote, and the admission record that counts it.
    async fn seeded_store(exit: Exit) -> Arc<SimTikvMetadataStore> {
        let id = upload();
        let chunk = part_chunk();
        let (created, _) = exit.stamps();
        let digest = format!("{:064x}", 1);
        let chunks = String::from_utf8(metadata::encode(&vec![chunk.clone()]).to_vec()).unwrap();
        let json = format!(
            "{{\"chunks\":{chunks},\"len\":4096,\"digest\":\"{digest}\",\
             \"committed_at_millis\":{created},\"session_epoch\":2}}"
        );
        let part_record = metadata::encode(&decode_part_record(json.as_bytes()).expect("a part"));
        assert_eq!(
            part_record,
            json.as_bytes(),
            "fixture: the codec's own spelling"
        );
        let summary = PartSummary {
            chunks: 1,
            len: 4_096,
            digest: Digest::from_hex(&digest).unwrap(),
            committed_at_millis: created,
        };
        let segment = metadata::SegmentRecord::new(vec![chunk], 0).expect("a segment");
        let (ledger_key, ledger_value) = ledger(1);
        let number = PartNumber::new(1).unwrap();
        let seed = WriteBatch::new()
            .put(ledger_key, ledger_value)
            .put(mpu_key(&id), seeded(exit))
            .put(part_key(&id, number), part_record)
            .put(psum_key(&id, number), metadata::encode(&summary))
            .put(
                metadata::seg_key(&attempt(), 0).expect("a segment key"),
                metadata::encode(&segment),
            );
        let meta = Arc::new(SimTikvMetadataStore::new());
        assert_eq!(
            meta.commit(seed).await.expect("seeded"),
            CommitOutcome::Committed
        );
        meta
    }

    /// How far an exit has got, read off the store. Each field only ever turns `true`.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(super) struct Progress {
        /// The session is off its seeded bytes: the exit's fence landed.
        fenced: bool,
        /// The attempt's segment and the records obligation naming it are gone.
        segments_drained: bool,
        /// The part's records and the bytes obligation are gone (the ceiling only).
        parts_drained: bool,
        /// The exit is over: `Open@4` owing nothing, or the session deleted with its slot.
        settled: bool,
    }

    impl Progress {
        /// Whether `self` has done everything `earlier` had.
        fn never_behind(self, earlier: Self) -> bool {
            [
                (self.fenced, earlier.fenced),
                (self.segments_drained, earlier.segments_drained),
                (self.parts_drained, earlier.parts_drained),
                (self.settled, earlier.settled),
            ]
            .iter()
            .all(|&(now, then)| now || !then)
        }
    }

    /// Read how far `exit` has got. Panics on any state no step of the exit leaves: an obligation
    /// it does not install, a session at bytes neither seeded nor its fence's, a segment or a part
    /// left behind a fence with nothing owing it, a rolled-back part's chunk marked, a dropped
    /// part's chunk not marked, an admission count other than the sessions the store holds.
    async fn judge(meta: &dyn MetadataStore, exit: Exit, context: &str) -> Progress {
        let id = upload();
        let session = meta.get(&mpu_key(&id)).await.unwrap();
        let owed = meta.scan(b"retire:").await.unwrap();
        let segments = !meta
            .scan(&metadata::seg_range_prefix(&attempt()))
            .await
            .unwrap()
            .is_empty();
        let parts = !meta.scan(&part_range(&id)).await.unwrap().is_empty()
            || !meta.scan(&psum_range(&id)).await.unwrap().is_empty();
        let marked = any_marked(meta, &part_chunk()).await;
        assert_eq!(
            counted(meta).await,
            u64::from(session.is_some()),
            "the admission count is the sessions the store holds — {context}"
        );
        for (key, value) in &owed {
            let (_, _, payload) = decode_retire_obligation(key, value)
                .unwrap_or_else(|fault| panic!("an obligation decodes ({fault}) — {context}"));
            if *key == records_owed() {
                assert_eq!(
                    payload.segments(),
                    Some(&attempt()),
                    "the records obligation names the fenced attempt's range — {context}"
                );
            } else {
                assert!(
                    exit == Exit::Ceiling && *key == bytes_owed(),
                    "an obligation the exit does not install: {} — {context}",
                    String::from_utf8_lossy(key)
                );
                assert!(
                    payload.session() && payload.parts() == Some(&PartScope::All),
                    "{payload:?} — {context}"
                );
            }
        }
        let owes = |wanted: Vec<u8>| owed.iter().any(|(key, _)| *key == wanted);
        if session.as_ref() == Some(&seeded(exit)) {
            assert!(
                owed.is_empty() && segments && parts && !marked,
                "an unfenced session owes nothing and keeps everything — {context}: {owed:?}"
            );
            return Progress::default();
        }
        assert!(
            !segments || owes(records_owed()),
            "the attempt's segment is never left with no obligation naming it — {context}"
        );
        match exit {
            Exit::Rollback => {
                assert_eq!(
                    session.as_ref(),
                    Some(&fenced(exit)),
                    "the session is as seeded or rolled back to Open@4 — {context}"
                );
                assert!(
                    parts && !marked,
                    "a rollback keeps the parts, their chunks unmarked — {context}"
                );
                let segments_drained = !segments && !owes(records_owed());
                Progress {
                    fenced: true,
                    segments_drained,
                    parts_drained: false,
                    settled: segments_drained,
                }
            }
            Exit::Ceiling => {
                assert!(
                    parts || marked,
                    "a dropped part leaves its chunk marked — {context}"
                );
                let Some(session) = session else {
                    assert!(
                        owed.is_empty() && !segments && !parts,
                        "a deleted session leaves nothing of its own — {context}: {owed:?}"
                    );
                    return Progress {
                        fenced: true,
                        segments_drained: true,
                        parts_drained: true,
                        settled: true,
                    };
                };
                assert_eq!(
                    session,
                    fenced(exit),
                    "the session is as seeded or fenced to Aborting@4 — {context}"
                );
                assert!(
                    !parts || owes(bytes_owed()),
                    "a part is never left behind the fence with no obligation naming it — \
                     {context}"
                );
                Progress {
                    fenced: true,
                    segments_drained: !segments && !owes(records_owed()),
                    parts_drained: !parts && !owes(bytes_owed()),
                    settled: false,
                }
            }
        }
    }

    /// How many passes the exit takes to settle from its seeded store, uncut, and how long those
    /// passes take on the model's clock (microseconds), through the store a cut run uses: what a
    /// cut is drawn across.
    async fn uncut(exit: Exit) -> (usize, u64) {
        let meta = seeded_store(exit).await;
        let sent = Sent {
            inner: Arc::clone(&meta),
            sent: AtomicU32::new(0),
            answered: AtomicU32::new(0),
        };
        let clock = ManualClock::new(NOW);
        let mut span = Duration::ZERO;
        for pass in 1..=PASSES {
            let started = madsim::time::Instant::now();
            reap(&sent, &clock).await;
            span += started.elapsed();
            if judge(&*meta, exit, "uncut").await.settled {
                return (pass, u64::try_from(span.as_micros()).unwrap());
            }
        }
        panic!("{exit:?}: not settled after {PASSES} uncut passes");
    }

    /// **A crash at `cut_micros`.** Seed the exit's store and run the `passes` it takes to settle,
    /// cut at `cut_micros`: every read and commit of the reaper and its drain stops there, and
    /// only a commit already sent goes on to land. Let it land, judge the store, then restart —
    /// passes uncut until the exit settles — and judge where it ends: `Open@4` owing nothing with
    /// its part and the count at 1, or the session deleted, its part's chunk marked and the count
    /// at 0. Answers how far the cut run got, and whether a commit was sent and never answered.
    pub(super) async fn exit_cut_at(
        exit: Exit,
        passes: usize,
        cut_micros: u64,
    ) -> (Progress, bool) {
        let meta = seeded_store(exit).await;
        let sent = Sent {
            inner: Arc::clone(&meta),
            sent: AtomicU32::new(0),
            answered: AtomicU32::new(0),
        };
        let clock = ManualClock::new(NOW);
        let run = async {
            for _ in 0..passes {
                reap(&sent, &clock).await;
            }
        };
        let cut = madsim::time::timeout(Duration::from_micros(cut_micros), run).await;
        madsim::time::sleep(Duration::from_millis(LAND_MILLIS)).await;
        let late = sent.sent.load(Ordering::SeqCst) > sent.answered.load(Ordering::SeqCst);
        let context =
            format!(
            "{exit:?} exit, {passes} passes cut at {cut_micros}us ({}), a commit sent and never \
             answered: {late}",
            if cut.is_ok() { "ran to their end" } else { "cut" }
        );
        let at_cut = judge(&*meta, exit, &context).await;
        if cut.is_ok() {
            assert!(at_cut.settled, "passes run to their end settle — {context}");
        }
        for _ in 0..PASSES {
            if judge(&*meta, exit, &context).await.settled {
                break;
            }
            reap(&*meta, &clock).await;
        }
        let end = judge(&*meta, exit, &context).await;
        assert!(
            end.settled && end.never_behind(at_cut),
            "the restart settles the exit — {context}: {end:?}"
        );
        let id = upload();
        match exit {
            Exit::Rollback => {
                assert_eq!(
                    meta.get(&mpu_key(&id)).await.unwrap(),
                    Some(fenced(exit)),
                    "{context}"
                );
                assert_eq!(counted(&*meta).await, 1, "{context}");
            }
            Exit::Ceiling => {
                assert_eq!(meta.get(&mpu_key(&id)).await.unwrap(), None, "{context}");
                assert_eq!(counted(&*meta).await, 0, "{context}");
            }
        }
        for prefix in [
            retire_session_range(RetireMode::Bytes, &id),
            retire_session_range(RetireMode::Records, &id),
        ] {
            assert!(
                meta.scan(&prefix).await.unwrap().is_empty(),
                "{} is drained — {context}",
                String::from_utf8_lossy(&prefix)
            );
        }
        (at_cut, late)
    }

    /// **The campaign row, one per exit:** a cut drawn from the seed, anywhere across the passes.
    pub(super) async fn prop_completing_exit_cut_never_strands(exit: Exit, rng: &mut ChaCha8Rng) {
        let (passes, span) = uncut(exit).await;
        let steps = span / CUT_STEP_MICROS + 1;
        let cut = u64::from(rng.next_u32()) % (steps + 1) * CUT_STEP_MICROS + CUT_STEP_MICROS / 2;
        exit_cut_at(exit, passes, cut).await;
    }

    /// Every exit, for the regression replay.
    pub(super) async fn prop_every_completing_exit_cut_never_strands(rng: &mut ChaCha8Rng) {
        for exit in Exit::ALL {
            prop_completing_exit_cut_never_strands(exit, rng).await;
        }
    }

    /// **Every step of the exit is reached, per exit:** a cut at every step across the passes,
    /// each judged and restarted. A later cut never finds less done than an earlier one, and the
    /// sweep must find the session as seeded, fenced with its segment still owed, settled — and,
    /// for the ceiling, fenced with its part still owed, and drained but not yet deleted — and at
    /// least one cut between a commit's send and its answer, so a commit landing after the crash
    /// is tried too.
    pub(super) async fn prop_completing_exit_cut_reaches_every_step(exit: Exit) {
        let (passes, span) = uncut(exit).await;
        let mut seen = Vec::new();
        let mut late = 0;
        let mut cut = CUT_STEP_MICROS / 2;
        while cut <= span + CUT_STEP_MICROS {
            let (progress, landed_late) = exit_cut_at(exit, passes, cut).await;
            seen.push((cut, progress));
            late += usize::from(landed_late);
            cut += CUT_STEP_MICROS;
        }
        // Where each run of cuts finding the same progress starts.
        let mut steps: Vec<(u64, Progress)> = Vec::new();
        for &(cut, progress) in &seen {
            if steps.last().map(|&(_, last)| last) != Some(progress) {
                steps.push((cut, progress));
            }
        }
        for pair in steps.windows(2) {
            assert!(
                pair[1].1.never_behind(pair[0].1),
                "{exit:?}: a later cut found less done: {steps:?}"
            );
        }
        let reached = |what: &str, holds: &dyn Fn(&Progress) -> bool| {
            assert!(
                steps.iter().any(|(_, progress)| holds(progress)),
                "{exit:?}: no cut {what}, over a span of {span}us: {steps:?}"
            );
        };
        reached("left the session as seeded", &|p| !p.fenced);
        reached("fell between the fence and the segment's drain", &|p| {
            p.fenced && !p.segments_drained
        });
        if exit == Exit::Ceiling {
            reached("fell between the fence and the part's drain", &|p| {
                p.fenced && !p.parts_drained
            });
            reached("fell between the last drain and the delete", &|p| {
                p.segments_drained && p.parts_drained && !p.settled
            });
        }
        reached("found the exit settled", &|p| p.settled);
        assert!(
            late >= 1,
            "{exit:?}: no cut fell between a commit's send and its answer: {steps:?}"
        );
    }

    // ---- the rollback's race with a live Complete's flip ----

    /// The reaper's instant in the race: past the race Complete's fence by more than
    /// `W_completing`, and well inside `W_open` of the session's last progress, so the session
    /// the rollback leaves `Open` is not idle.
    const RACE_REAPER_AT: u64 = RACE_COMPLETED_AT + W_COMPLETING_MILLIS + 1;

    /// Which writer of the race lands first.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum First {
        /// The reaper reads the session and its rollback lands; the flip is offered after it.
        Rollback,
        /// The reaper reads the session; the flip lands; then the reaper's fence is offered.
        Flip,
    }

    /// Records as a scan answers them: each key with its value.
    type Records = Vec<(Vec<u8>, Bytes)>;

    /// The race store the production Complete runs on. Handed the Complete's flip — the commit
    /// that puts the target's dirent — it first runs one whole reaper pass, through
    /// [`ReaperSide`], on a clock that finds the fence past `W_completing`: the reaper reads the
    /// session at the cursor the Complete's segment batch moved it to, and fences from there.
    /// Under [`First::Flip`] the flip is held, and lands as the reaper's fence commit is sent,
    /// before it; under [`First::Rollback`] the reaper's whole pass runs and the flip is offered
    /// after it.
    struct Racing {
        inner: Arc<SimTikvMetadataStore>,
        id: UploadId,
        first: First,
        /// The flip, held under [`First::Flip`] until the reaper's fence is sent.
        held: Mutex<Option<WriteBatch>>,
        /// The session and the attempt's segments the instant the reaper's pass started.
        read: Mutex<Option<(Bytes, Records)>>,
        /// What the flip answered.
        flip: Mutex<Option<CommitOutcome>>,
        /// What the reaper's fence answered.
        fence: Mutex<Option<CommitOutcome>>,
    }

    #[async_trait]
    impl MetadataStore for Racing {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let target = metadata::dirent_key(COMPLETE_PARENT, &format!("{BUCKET}/{}", self.id));
            let flip = batch.puts.iter().any(|(key, _)| *key == target);
            if !flip || self.read.lock().unwrap().is_some() {
                return self.inner.commit(batch).await;
            }
            let session = self.inner.get(&mpu_key(&self.id)).await?;
            let segments = self
                .inner
                .scan(&metadata::seg_range_prefix(&race_group()))
                .await?;
            *self.read.lock().unwrap() = Some((session.expect("the fenced session"), segments));
            if self.first == First::Flip {
                *self.held.lock().unwrap() = Some(batch.clone());
            }
            reap(&ReaperSide(self), &ManualClock::new(RACE_REAPER_AT)).await;
            match self.first {
                First::Flip => Ok(self
                    .flip
                    .lock()
                    .unwrap()
                    .expect("the reaper's fence was sent, and the held flip landed before it")),
                First::Rollback => {
                    let outcome = self.inner.commit(batch).await?;
                    *self.flip.lock().unwrap() = Some(outcome);
                    Ok(outcome)
                }
            }
        }
    }

    /// The reaper's handle on the race store. Its first commit putting `mpu:<id>` is its fence:
    /// under [`First::Flip`] the held flip lands first.
    struct ReaperSide<'a>(&'a Racing);

    #[async_trait]
    impl MetadataStore for ReaperSide<'_> {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.0.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.0.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.0.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let racing = self.0;
            let key = mpu_key(&racing.id);
            let fence = racing.fence.lock().unwrap().is_none()
                && batch.puts.iter().any(|(put, _)| *put == key);
            if !fence {
                return racing.inner.commit(batch).await;
            }
            let held = racing.held.lock().unwrap().take();
            if let Some(flip) = held {
                let landed = racing.inner.commit(flip).await?;
                *racing.flip.lock().unwrap() = Some(landed);
            }
            let outcome = racing.inner.commit(batch).await?;
            *racing.fence.lock().unwrap() = Some(outcome);
            Ok(outcome)
        }
    }

    /// Every obligation under `id`'s session ranges.
    async fn owed_by(meta: &dyn MetadataStore, id: &UploadId) -> Records {
        let mut owed = meta
            .scan(&retire_session_range(RetireMode::Bytes, id))
            .await
            .unwrap();
        owed.extend(
            meta.scan(&retire_session_range(RetireMode::Records, id))
                .await
                .unwrap(),
        );
        owed
    }

    /// How many sessions the store holds.
    async fn sessions(meta: &dyn MetadataStore) -> u64 {
        u64::try_from(meta.scan(MPU_PREFIX).await.unwrap().len()).unwrap()
    }

    /// **The Complete/rollback race, both interleavings**, over the production Create, Complete
    /// and reaper on a multi-segment upload: the Complete fences `Open@0 → Completing@1`, lands
    /// its segment batch under `seg:<g>:1:`, and offers its flip; a reaper whose clock finds that
    /// fence past `W_completing` has read the session at the batch's cursor.
    ///
    /// * **The rollback wins:** its fence lands `Open@2`, the attempt still charged, with the
    ///   records obligation naming `seg:<g>:1:`. The flip required `Completing@1` and loses; the
    ///   Complete answers `OperationAborted` and publishes nothing — no other round, no fallback
    ///   publish. The drain empties `seg:<g>:1:` and the parts stay, the count at 1. A Complete
    ///   retried then publishes at `Completing@3`, and the passes after it leave its segments.
    /// * **The flip wins**, landing between the reaper's read and its fence: the fence required
    ///   the bytes the reaper read and loses. The object is published, no obligation names
    ///   `seg:<g>:1:`, and the passes after it leave those segments with the published root.
    pub(super) async fn completing_race(first: First) {
        let (meta, named) = race_store().await;
        let id = racer();
        let group = race_group();
        let racing = Racing {
            inner: Arc::clone(&meta),
            id: id.clone(),
            first,
            held: Mutex::new(None),
            read: Mutex::new(None),
            flip: Mutex::new(None),
            fence: Mutex::new(None),
        };
        let answered = complete(&racing, &id, &named, RACE_COMPLETED_AT).await;
        let (read, segments) = racing
            .read
            .lock()
            .unwrap()
            .clone()
            .expect("the reaper ran at the Complete's flip");
        let read = decode_session_record(&read).expect("a valid session");
        let flip = *racing.flip.lock().unwrap();
        let fence = *racing.fence.lock().unwrap();
        let context = format!(
            "{first:?} first: the reaper read {read:?}; the Complete answered {answered:?}; the \
             flip answered {flip:?} and the reaper's fence {fence:?}"
        );
        assert!(
            matches!(
                read.state(),
                SessionState::Completing { fenced_at_millis: RACE_COMPLETED_AT, segments_written, .. }
                    if *segments_written >= 1
            ) && !segments.is_empty(),
            "the reaper read the Complete's fence past its segment batch — {context}"
        );
        let published_at = metadata::dirent_key(COMPLETE_PARENT, &format!("{BUCKET}/{id}"));
        let clock = ManualClock::new(RACE_REAPER_AT);
        let segments_of =
            |epoch| metadata::seg_range_prefix(&SegmentGroup::from_nonce(racer_nonce(), epoch));
        match first {
            First::Rollback => {
                assert_eq!(fence, Some(CommitOutcome::Committed), "{context}");
                assert_eq!(
                    flip,
                    Some(CommitOutcome::Conflict),
                    "the flip required the fence the rollback moved, and loses — {context}"
                );
                assert!(
                    matches!(
                        answered,
                        Ok(CompleteOutcome::Refused(Refusal::OperationAborted))
                    ),
                    "the Complete answers its rolled-back attempt and publishes nothing — \
                     {context}"
                );
                assert!(
                    meta.get(&published_at).await.unwrap().is_none()
                        && meta
                            .get(&metadata::inode_key(0x00c0_ffee))
                            .await
                            .unwrap()
                            .is_none(),
                    "nothing published — {context}"
                );
                let rolled = meta.get(&mpu_key(&id)).await.unwrap().expect("the session");
                let rolled = decode_session_record(&rolled).expect("a valid session");
                assert_eq!(rolled.state(), &SessionState::Open {}, "{context}");
                assert_eq!(rolled.epoch(), read.epoch() + 1, "{context}");
                assert_eq!(rolled.attempts(), read.attempts(), "{context}");
                assert_eq!(rolled.created_at_millis(), read.created_at_millis());
                assert_eq!(rolled.segment_nonce(), read.segment_nonce());
                for _ in 0..PASSES {
                    if owed_by(&*meta, &id).await.is_empty() {
                        break;
                    }
                    reap(&*meta, &clock).await;
                }
                assert!(
                    owed_by(&*meta, &id).await.is_empty()
                        && meta.scan(&segments_of(1)).await.unwrap().is_empty(),
                    "the rolled-back attempt's segments drain — {context}"
                );
                assert_eq!(
                    meta.scan(&part_range(&id)).await.unwrap().len(),
                    named.as_slice().len(),
                    "the parts stay — {context}"
                );
                assert_eq!(counted(&*meta).await, 1, "{context}");
                let retried = complete(&*meta, &id, &named, RACE_REAPER_AT).await;
                assert!(
                    matches!(retried, Ok(CompleteOutcome::Published(_))),
                    "a retried Complete publishes the rolled-back session: {retried:?} — \
                     {context}"
                );
                let republished = meta.scan(&segments_of(3)).await.unwrap();
                assert!(!republished.is_empty(), "{context}");
                for _ in 0..3 {
                    reap(&*meta, &clock).await;
                }
                assert_eq!(
                    meta.scan(&segments_of(3)).await.unwrap(),
                    republished,
                    "the passes leave the retried attempt's published segments — {context}"
                );
                assert!(
                    meta.get(&published_at).await.unwrap().is_some(),
                    "{context}"
                );
            }
            First::Flip => {
                assert_eq!(flip, Some(CommitOutcome::Committed), "{context}");
                assert_eq!(
                    fence,
                    Some(CommitOutcome::Conflict),
                    "the reaper's fence required the bytes it read, and loses — {context}"
                );
                assert!(
                    matches!(answered, Ok(CompleteOutcome::Published(_))),
                    "the Complete publishes — {context}"
                );
                let state = meta
                    .get(&mpu_key(&id))
                    .await
                    .unwrap()
                    .map(|value| decode_session_record(&value).unwrap().state().clone());
                assert!(
                    matches!(state, None | Some(SessionState::Completed { .. })),
                    "the session is Completed, or its tombstone already ended: {state:?} — \
                     {context}"
                );
                for pass in 0..=3 {
                    if pass > 0 {
                        reap(&*meta, &clock).await;
                    }
                    let owed = meta.scan(b"retire:").await.unwrap();
                    assert!(
                        owed.iter().all(|(key, value)| {
                            decode_retire_obligation(key, value).unwrap().2.segments()
                                != Some(&group)
                        }),
                        "no obligation names the published attempt's segments — {context}"
                    );
                    assert_eq!(
                        meta.scan(&segments_of(1)).await.unwrap(),
                        segments,
                        "the segments stay with the published root — {context}"
                    );
                    assert!(
                        meta.get(&published_at).await.unwrap().is_some(),
                        "{context}"
                    );
                    assert_eq!(counted(&*meta).await, sessions(&*meta).await, "{context}");
                }
            }
        }
    }
}

// ---- the seed sweep: each property over the run seed (madsim sweeps MADSIM_TEST_NUM) ----

/// A fresh ChaCha RNG seeded from the madsim run seed, so the whole campaign — *which*
/// server is killed/rotted included — reproduces from the run seed (ADR-0009), exactly
/// as the network DST campaign does (`tests/network.rs`).
fn rand_seed() -> ChaCha8Rng {
    ChaCha8Rng::seed_from_u64(madsim::runtime::Handle::current().seed())
}

dst_campaign_test! {
    async fn reconstruct_to_full_redundancy_q1() {
        prop_reconstruct_to_full_redundancy(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn commit_point_atomic_repair_under_crash() {
        prop_commit_point_atomic_under_crash(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn scrub_detects_bit_rot_then_reconstructs_q2() {
        prop_scrub_detects_bit_rot_then_reconstructs(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_reclaims_only_true_orphans_q3() {
        prop_gc_reclaims_only_true_orphans(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn fenced_stale_leader_lands_nothing() {
        prop_fenced_stale_leader_lands_nothing(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn crash_mid_fragment_write_commits_nothing() {
        prop_crash_mid_write_commits_nothing(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reader_flips_atomically_across_commit() {
        prop_reader_flips_atomically_across_commit(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn segmented_resolve_never_tears() {
        prop_segmented_resolve_never_tears(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_over_a_segmented_map_never_reclaims_it_and_never_over_certifies() {
        prop_gc_over_a_segmented_map_never_reclaims_it_and_never_over_certifies(&mut rand_seed())
            .await;
    }
}

dst_campaign_test! {
    async fn durability_emission_rises_then_returns_to_zero() {
        prop_durability_emission_rises_then_returns_to_zero(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn telemetry_provider_released_by_its_last_owner() {
        prop_telemetry_provider_released_by_its_last_owner(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn restore_two_readings_never_license_a_mark() {
        prop_restore_two_readings_never_license_a_mark(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn restore_two_readings_cover_the_divergence_window() {
        prop_restore_two_readings_cover_the_divergence_window().await;
    }
}

dst_campaign_test! {
    async fn gc_orphan_walk_under_a_concurrent_unlink() {
        prop_gc_orphan_walk_under_a_concurrent_unlink(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_orphan_walk_reaches_the_mid_walk_landing() {
        prop_gc_orphan_walk_reaches_the_mid_walk_landing().await;
    }
}

dst_campaign_test! {
    async fn gc_staged_handoffs_never_reclaim_the_chunk() {
        prop_gc_staged_handoffs_never_reclaim_the_chunk(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_staged_handoffs_reach_between_and_outside_the_reads() {
        prop_gc_staged_handoffs_reach_between_and_outside_the_reads().await;
    }
}

dst_campaign_test! {
    async fn reconstruction_staged_handoffs_never_drain_the_obligation() {
        prop_reconstruction_staged_handoffs_never_drain_the_obligation(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reconstruction_staged_handoffs_reach_between_and_outside_the_reads() {
        prop_reconstruction_staged_handoffs_reach_between_and_outside_the_reads().await;
    }
}

dst_campaign_test! {
    async fn gc_reclaim_intent_never_publishes_over_deleted_bytes() {
        prop_gc_reclaim_intent_never_publishes_over_deleted_bytes(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_reclaim_intent_reaches_both_outcomes() {
        prop_gc_reclaim_intent_reaches_both_outcomes().await;
    }
}

dst_campaign_test! {
    async fn gc_fragment_less_sweep_never_deletes_a_restamped_mark() {
        prop_gc_fragment_less_sweep_never_deletes_a_restamped_mark(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_fragment_less_sweep_reaches_between_the_read_and_the_delete() {
        prop_gc_fragment_less_sweep_reaches_between_the_read_and_the_delete().await;
    }
}

dst_campaign_test! {
    async fn gc_sweep_judges_an_ambiguous_commit_as_one_batch() {
        prop_gc_sweep_judges_an_ambiguous_commit_as_one_batch(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn gc_sweep_ambiguity_reaches_before_and_after_the_read_back() {
        prop_gc_sweep_ambiguity_reaches_before_and_after_the_read_back().await;
    }
}

dst_campaign_test! {
    async fn staged_replace_under_the_fence_strands_nothing() {
        prop_staged_replace_under_the_fence_strands_nothing(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn staged_replace_reaches_every_point_of_the_fence() {
        prop_staged_replace_reaches_every_point_of_the_fence().await;
    }
}

dst_campaign_test! {
    async fn staged_in_place_replace_leaves_no_mark_on_a_named_position() {
        in_place_rows::prop_in_place_replace_leaves_no_mark(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn staged_in_place_replace_reaches_every_point_of_the_fence() {
        in_place_rows::prop_in_place_replace_reaches_every_point().await;
    }
}

dst_campaign_test! {
    async fn restore_fence_never_shares_the_epoch_with_a_session_writer() {
        prop_restore_fence_never_shares_the_epoch(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn restore_fence_settles_an_ambiguous_commit_on_the_next_pass() {
        prop_restore_fence_settles_an_ambiguous_commit(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn restore_fence_reaches_the_contested_window() {
        prop_restore_fence_reaches_the_contested_window().await;
    }
}

dst_campaign_test! {
    async fn drain_repoint_versus_supersede_is_all_or_nothing() {
        prop_drain_repoint_versus_supersede_is_all_or_nothing(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn drain_ceiling_refusal_is_confirmed_on_the_segment() {
        prop_drain_ceiling_refusal_is_confirmed_on_the_segment(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn a_move_lands_on_the_version_its_resolve_answered_from() {
        prop_a_move_lands_on_the_version_its_resolve_answered_from(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn a_move_over_a_restarted_resolve_reaches_every_landing() {
        prop_a_move_over_a_restarted_resolve_reaches_every_landing().await;
    }
}

dst_campaign_test! {
    async fn retirement_restamp_races_gc_swap() {
        prop_retirement_restamp_races_gc_swap(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn retirement_restamp_reaches_both_winners() {
        prop_retirement_restamp_reaches_both_winners().await;
    }
}

dst_campaign_test! {
    async fn gc_expired_lease_reclaim_never_outruns_a_pinned_batch() {
        prop_gc_expired_lease_reclaim_never_outruns_a_pinned_batch(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn two_laps_race_over_a_refused_lap_record() {
        lap_rows::prop_two_laps_race_over_a_refused_record(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn two_laps_race_reaches_every_schedule() {
        lap_rows::prop_two_laps_race_reaches_every_schedule().await;
    }
}

dst_campaign_test! {
    async fn an_unreadable_vacated_mark_never_costs_the_grace() {
        vacated_rows::prop_an_unreadable_vacated_mark_never_costs_the_grace(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn an_unreadable_vacated_mark_race_reaches_every_schedule() {
        vacated_rows::prop_an_unreadable_vacated_mark_race_reaches_every_schedule().await;
    }
}

dst_campaign_test! {
    async fn gc_expired_lease_reclaim_reaches_both_outcomes() {
        prop_gc_expired_lease_reclaim_reaches_both_outcomes().await;
    }
}

dst_campaign_test! {
    async fn expiry_sweep_never_deletes_a_revoked_lease() {
        prop_expiry_sweep_never_deletes_a_revoked_lease(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn expiry_sweep_reaches_every_order_with_a_revocation() {
        prop_expiry_sweep_reaches_every_order_with_a_revocation().await;
    }
}

dst_campaign_test! {
    async fn a_batch_pinning_several_leases_is_all_or_nothing_under_the_sweep() {
        prop_a_batch_pinning_several_leases_is_all_or_nothing_under_the_sweep(&mut rand_seed())
            .await;
    }
}

dst_campaign_test! {
    async fn a_batch_pinning_several_leases_reaches_every_order_with_the_sweep() {
        prop_a_batch_pinning_several_leases_reaches_every_order_with_the_sweep().await;
    }
}

dst_campaign_test! {
    async fn reaper_x60_progress_reads_source_first() {
        reaper_rows::prop_x60_progress_reads_source_first(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_x62_idle_fence_pins_the_slot_evidence() {
        reaper_rows::prop_x62_idle_fence_pins_the_slot_evidence(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_x19_mid_pass_session_is_never_condemned() {
        reaper_rows::prop_x19_mid_pass_session_is_never_condemned(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_pre_first_chunk_window() {
        reaper_rows::prop_pre_first_chunk_window(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_read_fault_holds_the_session_and_the_drain_runs() {
        reaper_rows::prop_read_fault_holds_the_session_and_the_drain_runs(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_unknown_fence_outcome_lands_at_most_once() {
        reaper_rows::prop_unknown_fence_outcome_lands_at_most_once(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_complete_race_both_interleavings() {
        reaper_rows::prop_complete_race(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_tombstone_window_race_on_the_reapers_clock() {
        reaper_rows::prop_tombstone_window_race(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_tombstone_terminal_crash_never_strands() {
        reaper_rows::prop_tombstone_terminal_crash_never_strands(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn reaper_tombstone_terminal_crash_reaches_both_sides() {
        reaper_rows::prop_tombstone_terminal_crash_reaches_both_sides().await;
    }
}

dst_campaign_test! {
    async fn operator_abort_open_door_cut_never_strands() {
        operator_abort_rows::prop_operator_abort_cut_never_strands(
            operator_abort_rows::Door::Open,
            &mut rand_seed(),
        )
        .await;
    }
}

dst_campaign_test! {
    async fn operator_abort_completing_door_cut_never_strands() {
        operator_abort_rows::prop_operator_abort_cut_never_strands(
            operator_abort_rows::Door::Completing,
            &mut rand_seed(),
        )
        .await;
    }
}

dst_campaign_test! {
    async fn operator_abort_open_door_cut_reaches_both_sides() {
        operator_abort_rows::prop_operator_abort_cut_reaches_both_sides(
            operator_abort_rows::Door::Open,
        )
        .await;
    }
}

dst_campaign_test! {
    async fn operator_abort_completing_door_cut_reaches_both_sides() {
        operator_abort_rows::prop_operator_abort_cut_reaches_both_sides(
            operator_abort_rows::Door::Completing,
        )
        .await;
    }
}

dst_campaign_test! {
    async fn operator_abort_races_a_live_complete_and_strands_nothing() {
        operator_abort_rows::prop_operator_abort_races_a_live_complete(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn operator_abort_race_with_a_live_complete_reaches_every_end() {
        operator_abort_rows::prop_operator_abort_race_reaches_every_end().await;
    }
}

dst_campaign_test! {
    async fn operator_abort_outcome_unknown_claims_no_more_than_it_saw() {
        use operator_abort_rows::{Door, Fate};
        for door in [Door::Open, Door::Completing] {
            for fate in [Fate::InFlight, Fate::Landed, Fate::LandedAndTornDown] {
                operator_abort_rows::prop_operator_abort_outcome_unknown(door, fate).await;
            }
        }
    }
}

dst_campaign_test! {
    async fn operator_expire_cut_never_strands() {
        operator_abort_rows::prop_operator_expire_cut_never_strands(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn operator_expire_cut_reaches_both_sides() {
        operator_abort_rows::prop_operator_expire_cut_reaches_both_sides().await;
    }
}

dst_campaign_test! {
    async fn operator_expire_outcome_unknown_claims_no_more_than_it_saw() {
        use operator_abort_rows::Fate;
        for fate in [Fate::InFlight, Fate::Landed, Fate::LandedAndTornDown] {
            operator_abort_rows::prop_operator_expire_outcome_unknown(fate).await;
        }
    }
}

dst_campaign_test! {
    async fn reaper_completing_rollback_cut_never_strands() {
        completing_reaper_rows::prop_completing_exit_cut_never_strands(
            completing_reaper_rows::Exit::Rollback,
            &mut rand_seed(),
        )
        .await;
    }
}

dst_campaign_test! {
    async fn reaper_completing_ceiling_cut_never_strands() {
        completing_reaper_rows::prop_completing_exit_cut_never_strands(
            completing_reaper_rows::Exit::Ceiling,
            &mut rand_seed(),
        )
        .await;
    }
}

dst_campaign_test! {
    async fn reaper_completing_rollback_cut_reaches_every_step() {
        completing_reaper_rows::prop_completing_exit_cut_reaches_every_step(
            completing_reaper_rows::Exit::Rollback,
        )
        .await;
    }
}

dst_campaign_test! {
    async fn reaper_completing_ceiling_cut_reaches_every_step() {
        completing_reaper_rows::prop_completing_exit_cut_reaches_every_step(
            completing_reaper_rows::Exit::Ceiling,
        )
        .await;
    }
}

dst_campaign_test! {
    async fn reaper_completing_rollback_races_the_flip_both_interleavings() {
        use completing_reaper_rows::First;
        for first in [First::Rollback, First::Flip] {
            completing_reaper_rows::completing_race(first).await;
        }
    }
}

dst_campaign_test! {
    #[ignore = "known gap, accepted at #1015's sign-off: a slot reserved and released between \
                the reaper's reads and its idle fence is not seen (crates/custodian/src/reaper.rs, \
                Known gap). Follow-up: the reaper's slot reserve->commit->release race, which \
                needs durable progress evidence (a proposal 0016 change) and must land before \
                #668/#508 create sessions in production; tracker issue to be filed"]
    async fn reaper_slot_cycle_between_the_reads_and_the_fence() {
        reaper_rows::prop_slot_cycle_between_the_reads_and_the_fence(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn late_servers_return_one_by_one_and_gc_waits_for_the_last() {
        late_server_rows::prop_late_servers_return_one_by_one(&mut rand_seed()).await;
    }
}

dst_campaign_test! {
    async fn a_deposed_role_collects_nothing_from_a_fleet_its_dials_made_whole() {
        late_server_rows::prop_a_deposed_role_collects_nothing(&mut rand_seed()).await;
    }
}

// ---- committed regression seeds (ADR-0009: a bug-finding seed is a permanent test) ----

/// Seeds committed as **permanent regressions** (ADR-0009, `0005:374`): the campaign
/// replays this fixed set on every run, independent of the madsim sweep, so a seed that
/// ever surfaces a custodian bug stays green forever after the fix. Seeded directly
/// (not via the madsim scheduler), so each is a deterministic, reproducible run of all
/// six properties. New bug-finding seeds are appended here. The list is replayed once
/// per run (`dst_replay_test!`, #905), not once per `MADSIM_TEST_NUM` seed.
const REGRESSION_SEEDS: &[u64] = &[
    0x5EED_0000_0000_0001,
    0x5EED_0000_0000_0002,
    0x5EED_0000_0000_0003,
    0x5EED_0000_0000_0005,
    0x5EED_0000_0000_0008,
    0x5EED_0000_0000_000D,
    0x5EED_0000_0000_0015,
    0x5EED_0000_0000_0022,
];

dst_replay_test! {
    async fn committed_regression_seeds_stay_green() {
        for &seed in REGRESSION_SEEDS {
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            prop_reconstruct_to_full_redundancy(&mut rng).await;
            prop_commit_point_atomic_under_crash(&mut rng).await;
            prop_scrub_detects_bit_rot_then_reconstructs(&mut rng).await;
            prop_gc_reclaims_only_true_orphans(&mut rng).await;
            prop_fenced_stale_leader_lands_nothing(&mut rng).await;
            prop_durability_emission_rises_then_returns_to_zero(&mut rng).await;
            prop_crash_mid_write_commits_nothing(&mut rng).await;
            prop_reader_flips_atomically_across_commit(&mut rng).await;
            prop_gc_over_a_segmented_map_never_reclaims_it_and_never_over_certifies(&mut rng).await;
            prop_restore_two_readings_never_license_a_mark(&mut rng).await;
            prop_gc_orphan_walk_under_a_concurrent_unlink(&mut rng).await;
            prop_gc_staged_handoffs_never_reclaim_the_chunk(&mut rng).await;
            prop_reconstruction_staged_handoffs_never_drain_the_obligation(&mut rng).await;
            prop_gc_reclaim_intent_never_publishes_over_deleted_bytes(&mut rng).await;
            prop_gc_fragment_less_sweep_never_deletes_a_restamped_mark(&mut rng).await;
            prop_gc_sweep_judges_an_ambiguous_commit_as_one_batch(&mut rng).await;
            prop_staged_replace_under_the_fence_strands_nothing(&mut rng).await;
            in_place_rows::prop_in_place_replace_leaves_no_mark(&mut rng).await;
            prop_restore_fence_never_shares_the_epoch(&mut rng).await;
            prop_restore_fence_settles_an_ambiguous_commit(&mut rng).await;
            prop_drain_repoint_versus_supersede_is_all_or_nothing(&mut rng).await;
            prop_drain_ceiling_refusal_is_confirmed_on_the_segment(&mut rng).await;
            prop_retirement_restamp_races_gc_swap(&mut rng).await;
            operator_abort_rows::prop_operator_abort_every_door(&mut rng).await;
            operator_abort_rows::prop_operator_expire_cut_never_strands(&mut rng).await;
            completing_reaper_rows::prop_every_completing_exit_cut_never_strands(&mut rng).await;
            prop_telemetry_provider_released_by_its_last_owner(&mut rng).await;
            prop_gc_expired_lease_reclaim_never_outruns_a_pinned_batch(&mut rng).await;
            prop_expiry_sweep_never_deletes_a_revoked_lease(&mut rng).await;
            lap_rows::prop_two_laps_race_over_a_refused_record(&mut rng).await;
            vacated_rows::prop_an_unreadable_vacated_mark_never_costs_the_grace(&mut rng).await;
            prop_a_batch_pinning_several_leases_is_all_or_nothing_under_the_sweep(&mut rng).await;
            prop_a_move_lands_on_the_version_its_resolve_answered_from(&mut rng).await;
            late_server_rows::prop_late_servers_return_one_by_one(&mut rng).await;
            late_server_rows::prop_a_deposed_role_collects_nothing(&mut rng).await;
        }
    }
}

// ---- the barrier's own regression test (ADR-0035 §5) ----

/// A metric callsite **only this test** touches. The production callsites
/// (`reconstruction_under_replicated`, …) are process-global and a sibling property may
/// have cached their interest already, so they cannot test *first* touch deterministically;
/// a private probe lets this test own the first touch and assert the barrier's effect on it.
fn emit_poison_probe() {
    tracing::info!(monotonic_counter.__dst_barrier_poison_probe = 1_u64);
}

dst_campaign_test! {
    /// Pin the two things the barrier's containment rests on (ADR-0035 §5), each with teeth:
    ///
    /// 1. **The barrier was actually installed.** The `dst_campaign_test!` preamble must have
    ///    set a global `tracing` default; a no-op or forgotten barrier leaves `NoSubscriber`
    ///    and reds this assertion. (This is the half a removed barrier breaks.)
    /// 2. **`registry()` keeps callsite interest non-`never`.** A scoped capture over a bare
    ///    `tracing_subscriber::registry()` must observe an info metric callsite. The barrier
    ///    relies on `registry()` reporting interest (so a callsite never latches `never`);
    ///    nothing else pins that `tracing-subscriber` behaviour, so a dependency upgrade that
    ///    changed `Registry`'s callsite interest would empty the capture and red this instead
    ///    of silently re-breaking seed-determinism. The non-capturing first touch mirrors the
    ///    poison race #242 describes.
    ///
    /// What this CANNOT do: deterministically reproduce the *cross-thread* poison itself.
    /// `Dispatch::new` rebuilds the interest cache (`tracing-core` `dispatcher.rs`), so any
    /// in-thread scoped capture re-evaluates the callsite; the genuine flake is a timing race
    /// between parallel `cargo test` threads over the process-global cache, which is exactly
    /// what the barrier (assertion 1) removes — it is not reproducible in one deterministic
    /// test. Pinning the two invariants above is the achievable, teeth-bearing guard.
    async fn barrier_installed_and_registry_keeps_callsites_capturable() {
        // (1) The barrier installed a global default — teeth against a forgotten/no-op barrier.
        assert!(
            tracing::dispatcher::has_been_set(),
            "the dst_campaign_test! barrier must have installed a global tracing default (ADR-0035 §2)"
        );

        // (2) A non-capturing first touch, then a scoped capture that must still observe it.
        emit_poison_probe();
        let cap = MetricCapture::default();
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(cap.clone()),
            emit_poison_probe,
        );
        assert_eq!(
            cap.values("monotonic_counter.__dst_barrier_poison_probe"),
            vec![1],
            "a scoped capture over registry() must observe the metric — registry() interest must stay non-`never`"
        );
    }
}
