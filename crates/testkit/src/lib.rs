//! Deterministic-simulation testing (DST) seams and harness skeleton.
//!
//! DST is the spine of the project's correctness story from Milestone 0
//! (ADR-0009): production logic is written against the abstract time and disk
//! seams in this crate, then driven by a single-threaded, seed-reproducible
//! simulator in which every bug reproduces from its seed. **madsim** is the
//! intended production runtime (it simulates time, scheduling, network, and
//! randomness); these seams are shaped to be driven by it, and a madsim-backed
//! [`Sim`] runner is wired in as the first async protocol code lands.
//!
//! This crate is a real dependency, not a helper, so the determinism story
//! cannot rot as the system grows. At M0 it provides the trait seams, a
//! seed-derived deterministic RNG, fault-injection hook points, and a runner
//! skeleton.

#![forbid(unsafe_code)]

use rand::{Rng, RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// Abstract logical time. Production code reads time through this seam instead
/// of the wall clock, so the simulator controls time and a run is reproducible.
pub trait Clock {
    /// The current logical time, in milliseconds since the simulation epoch.
    fn now_millis(&self) -> u64;
}

/// The production [`Clock`]: real wall-clock time, in milliseconds since the Unix
/// epoch. Used by single-process backends outside a simulation.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_millis(&self) -> u64 {
        // wall-clock exempt: this IS the Clock seam's wall-clock arm — the one
        // place a bare read is the point (#619).
        #[allow(clippy::disallowed_methods)]
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// A manually-advanced [`Clock`] for deterministic tests: cheap to clone and
/// share (the handle and the code under test see the same time), and advanced
/// explicitly so expiry and timeout logic is exercised without real waiting.
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    millis: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl ManualClock {
    /// A clock started at `start_millis`.
    pub fn new(start_millis: u64) -> Self {
        Self {
            millis: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(start_millis)),
        }
    }

    /// Advance the clock by `millis`.
    pub fn advance(&self, millis: u64) {
        self.millis
            .fetch_add(millis, std::sync::atomic::Ordering::Relaxed);
    }

    /// Set the clock to an absolute `millis`.
    pub fn set(&self, millis: u64) {
        self.millis
            .store(millis, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn now_millis(&self) -> u64 {
        self.millis.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A [`Clock`] that hands out a **scripted sequence** of readings — one per read, then
/// repeating the last — so a test can make time pass *between* two clock reads inside the
/// code under test, with no real waiting and no race.
///
/// [`ManualClock`] cannot express that: advancing it requires a moment when the test holds
/// control, and the interesting window (between a store admitting a write and the instant it
/// reaches its publication point, issue #638) is precisely a window in which it does not.
/// Scripting the readings puts the *elapsing* inside the production call: reading 1 says the
/// write is live, reading 2 says its deadline has passed. A guard that exists only on entry
/// therefore lets the write land and the test goes red, which is the property being pinned.
///
/// It scripts *readings*, so it pins **how many** clock reads the code takes and what each
/// one says — not **where** they happen. A test that must show a read falls on a particular
/// side of a specific syscall needs a clock anchored to an observable effect of that syscall
/// instead (`chunkstore-fs/tests/conformance.rs` builds one over the store's own directory).
#[derive(Debug, Clone)]
pub struct SteppedClock {
    readings: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<u64>>>,
    last: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl SteppedClock {
    /// A clock that returns `readings` in order, one per [`Clock::now_millis`] call, and
    /// keeps returning the final one afterwards.
    ///
    /// # Panics
    /// Panics on an empty script — a clock that cannot answer its first read is a test bug.
    pub fn new(readings: impl IntoIterator<Item = u64>) -> Self {
        let readings: std::collections::VecDeque<u64> = readings.into_iter().collect();
        let first = *readings.front().expect("a SteppedClock needs a reading");
        Self {
            readings: std::sync::Arc::new(std::sync::Mutex::new(readings)),
            last: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(first)),
        }
    }

    /// How many readings are still unconsumed — lets a test assert the code under test
    /// really took the reads its script assumed (an unconsumed tail means it did not).
    pub fn remaining(&self) -> usize {
        self.readings.lock().expect("stepped clock").len()
    }
}

impl Clock for SteppedClock {
    fn now_millis(&self) -> u64 {
        let mut readings = self.readings.lock().expect("stepped clock");
        match readings.pop_front() {
            Some(reading) => {
                self.last
                    .store(reading, std::sync::atomic::Ordering::Relaxed);
                reading
            }
            // The script is exhausted: time stops rather than wrapping or panicking, so a
            // later read (a retry, another call) sees the last scripted instant.
            None => self.last.load(std::sync::atomic::Ordering::Relaxed),
        }
    }
}

/// Abstract durable storage. Production code performs disk I/O through this seam
/// so the simulator can model latency, reordering, and faults deterministically.
pub trait Disk {
    /// Read the bytes previously written under `key`, if any.
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, DiskError>;

    /// Write `bytes` under `key`. Not durable until [`Disk::sync`] succeeds.
    fn write(&mut self, key: &str, bytes: &[u8]) -> Result<(), DiskError>;

    /// Flush previously written bytes to durable storage.
    fn sync(&mut self) -> Result<(), DiskError>;
}

/// A disk fault surfaced by the simulator (or, later, a real backend).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskError {
    /// The operation failed due to an injected or real I/O fault.
    Io(String),
}

impl std::fmt::Display for DiskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DiskError::Io(msg) => write!(f, "disk i/o fault: {msg}"),
        }
    }
}

impl std::error::Error for DiskError {}

/// The operations at which a fault may be injected. Extended as more seams gain
/// fault coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    /// A disk read.
    DiskRead,
    /// A disk write.
    DiskWrite,
    /// A durability sync.
    DiskSync,
    /// A fragment `put` travelling to a D server (the write fan-out).
    FragmentPut,
    /// A fragment `get` travelling from a D server (the any-`k` read).
    FragmentFetch,
}

/// Decides whether to inject a fault at a given point. The default
/// implementation injects nothing; a campaign supplies one that fails
/// operations according to the seed.
pub trait FaultInjector {
    /// Return `true` to inject a fault at `point`.
    fn should_fail(&mut self, point: FaultPoint) -> bool;
}

/// A fault injector that never injects a fault — the baseline for a run that
/// exercises only the happy path.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoFaults;

impl FaultInjector for NoFaults {
    fn should_fail(&mut self, _point: FaultPoint) -> bool {
        false
    }
}

/// The **network seam** (proposal 0004, "DST and integration tests": a network
/// abstraction alongside the [`Clock`]/[`Disk`] seams). A `NetFault` is a fault
/// the simulator injects on the link between the client and one D server, so the
/// *real* gRPC `ChunkStore` wire code can be exercised under seed-reproducible
/// drops, delays, partitions, and corruption (ADR-0009, Tier-1 properties 2–4).
///
/// The fault *model* lives here, free of any transport dependency, so it is
/// import-light; a campaign maps each variant onto madsim's network controls
/// (clog the link for `Drop`/`Partition`/`Delay`) or a corrupting store wrapper
/// (`Corrupt`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetFault {
    /// Outbound traffic to the D server is dropped — the fragment put or fetch
    /// never arrives. Modelled by clogging the client→server link.
    Drop,
    /// Traffic to the D server is delayed by this many milliseconds before
    /// delivery — a slow fragment the any-`k` read should not wait on.
    Delay(u64),
    /// The link is cut in both directions — the D server is partitioned away for
    /// the duration of the operation.
    Partition,
    /// The bytes the D server returns are corrupted, so the fragment fails its
    /// client-side checksum and is treated as **absent** (re-read elsewhere).
    Corrupt,
}

/// Decides whether — and how — to fault the network for the D server at a given
/// index. Mirrors [`FaultInjector`] for the network seam; the default injects
/// nothing.
pub trait NetFaultInjector {
    /// The fault to inject for the D server at `store_index` on `point`, or
    /// `None` to let the operation through untouched.
    fn fault_for(&mut self, store_index: usize, point: FaultPoint) -> Option<NetFault>;
}

/// A network-fault plan fixed once from the run seed: a chosen set of D-server
/// links, each with the fault to apply. Drawing the selection from the
/// simulation RNG is what makes the whole campaign reproduce from its seed
/// (ADR-0009) — a bug-finding seed replays the *same* faulted links.
#[derive(Debug, Clone, Default)]
pub struct SeededNetFaults {
    faults: std::collections::BTreeMap<usize, NetFault>,
}

impl SeededNetFaults {
    /// A plan from an explicit map of `store_index → fault` — e.g. corrupt the
    /// fragment on D server 2.
    pub fn new(faults: std::collections::BTreeMap<usize, NetFault>) -> Self {
        Self { faults }
    }

    /// Pick up to `max` **distinct** D-server indices in `0..n`, each to be hit
    /// with `fault`, drawing the choice from `rng`. Picking fewer than or equal
    /// to `max` (never more) keeps a `k`-of-`n` read above its `k` survivors.
    pub fn pick<R: Rng>(rng: &mut R, n: usize, max: usize, fault: NetFault) -> Self {
        let mut indices: Vec<usize> = (0..n).collect();
        // Fisher–Yates prefix shuffle: draw `max` distinct indices deterministically.
        let take = max.min(n);
        for i in 0..take {
            let j = i + (rng.next_u32() as usize) % (n - i);
            indices.swap(i, j);
        }
        let faults = indices
            .into_iter()
            .take(take)
            .map(|index| (index, fault))
            .collect();
        Self { faults }
    }

    /// The chosen faults, by D-server index.
    pub fn faults(&self) -> &std::collections::BTreeMap<usize, NetFault> {
        &self.faults
    }

    /// Whether the D server at `index` carries a fault in this plan.
    pub fn is_faulted(&self, index: usize) -> bool {
        self.faults.contains_key(&index)
    }
}

impl NetFaultInjector for SeededNetFaults {
    fn fault_for(&mut self, store_index: usize, _point: FaultPoint) -> Option<NetFault> {
        self.faults.get(&store_index).copied()
    }
}

/// The **storage seam** fault model (proposal 0005 §"DST and tests": "a **bit-rot /
/// fragment-loss fault seam** and a **D-server-kill seam** alongside the existing
/// `Clock`/`Disk`/`Network` seams", `0005:434-435`). A `StorageFault` is a fault the
/// custodian campaign injects on a D server's **stored fragment bytes**, so the four
/// custodian loops (scrub, reconstruction, GC) can be driven against seed-reproducible
/// bit rot and fragment loss — the storage-plane sibling of [`NetFault`] (which faults
/// the *link*, not the stored byte).
///
/// The fault *model* lives here, free of any chunk-store or chunk-format dependency, so
/// it stays import-light; a campaign maps each variant onto a concrete `ChunkStore`
/// operation (drop the stored bytes for `Lost`; flip a payload byte for `BitRot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFault {
    /// The fragment's bytes are **gone** — the D server no longer holds them: a disk
    /// failure, a deleted shard, or (the **D-server-kill** seam) every fragment a
    /// killed D server held. A loss the custodian reads around and reconstructs
    /// (Q1, `0005:381-384`).
    Lost,
    /// The fragment's bytes are **silently corrupted in place** (bit rot): still
    /// present, but they fail their self-describing checksum, so scrub must exclude
    /// the shard (never decode it) and enqueue the chunk for repair (Q2,
    /// `0005:390-393`).
    BitRot,
}

/// Decides whether — and how — to fault the **stored bytes** of the D server at a given
/// index. Mirrors [`NetFaultInjector`] for the storage seam; the default injects
/// nothing.
pub trait StorageFaultInjector {
    /// The fault to inject for the D server at `store_index`, or `None` to leave its
    /// stored bytes untouched.
    fn storage_fault_for(&mut self, store_index: usize) -> Option<StorageFault>;
}

/// A storage-fault plan fixed once from the run seed: a chosen set of D servers, each
/// with the fault to apply to its stored fragment bytes. The storage-seam sibling of
/// [`SeededNetFaults`]; drawing the selection from the simulation RNG is what makes the
/// custodian campaign reproduce from its seed (ADR-0009) — a bug-finding seed replays
/// the *same* killed / rotted servers as a permanent regression.
#[derive(Debug, Clone, Default)]
pub struct SeededStorageFaults {
    faults: std::collections::BTreeMap<usize, StorageFault>,
}

impl SeededStorageFaults {
    /// A plan from an explicit map of `store_index → fault` — e.g. rot the fragment on
    /// D server 2.
    pub fn new(faults: std::collections::BTreeMap<usize, StorageFault>) -> Self {
        Self { faults }
    }

    /// Pick up to `max` **distinct** D-server indices in `0..n`, each to be hit with
    /// `fault`, drawing the choice from `rng`. Picking no more than `max` keeps an
    /// erasure-coded chunk above its `k` survivors so the loop can still reconstruct
    /// (the same bound [`SeededNetFaults::pick`] keeps for the link seam).
    pub fn pick<R: Rng>(rng: &mut R, n: usize, max: usize, fault: StorageFault) -> Self {
        let mut indices: Vec<usize> = (0..n).collect();
        // Fisher–Yates prefix shuffle: draw `max` distinct indices deterministically.
        let take = max.min(n);
        for i in 0..take {
            let j = i + (rng.next_u32() as usize) % (n - i);
            indices.swap(i, j);
        }
        let faults = indices
            .into_iter()
            .take(take)
            .map(|index| (index, fault))
            .collect();
        Self { faults }
    }

    /// The **D-server-kill seam**: pick exactly **one** D server in `0..n` to kill,
    /// drawing the victim from `rng`. A killed server's fragment is [`StorageFault::Lost`]
    /// — the Q1 "kill a D server" injection (`0005:381-384`), reproduced from the seed.
    pub fn kill<R: Rng>(rng: &mut R, n: usize) -> Self {
        Self::pick(rng, n, 1, StorageFault::Lost)
    }

    /// The chosen faults, by D-server index.
    pub fn faults(&self) -> &std::collections::BTreeMap<usize, StorageFault> {
        &self.faults
    }

    /// Whether the D server at `index` carries a fault in this plan.
    pub fn is_faulted(&self, index: usize) -> bool {
        self.faults.contains_key(&index)
    }
}

impl StorageFaultInjector for SeededStorageFaults {
    fn storage_fault_for(&mut self, store_index: usize) -> Option<StorageFault> {
        self.faults.get(&store_index).copied()
    }
}

/// The **metadata-backend fault seam** (M4.6, #257; proposal 0015 §"DST and tests",
/// PR-sequence item 6; ADR-0015 single-zone consistency contract). Where [`NetFault`]
/// faults a client→D-server *link* and [`StorageFault`] faults a *stored fragment byte*,
/// the metadata swap (redb → a real ≥3-replica TiKV Raft group behind the unchanged
/// [`wyrd_traits::MetadataStore`] trait) is faulted by **partitioning voters of the Raft
/// group**. TiKV/PD run their own Raft consensus, so the load-bearing question the Tier-1
/// consistency leg rests on is *quorum*: which side of a **symmetric** partition retains a
/// strict majority and therefore stays writable.
///
/// This is **pure arithmetic** (no cluster, no container, no transport dependency), so the
/// ≥3-replica reachability reasoning is unit-testable inside the unprivileged `cargo xtask
/// ci` gate — the same "born-at-tier flippable coverage" bar the sibling seams meet. It
/// makes concrete the invariant that a *minority* partition against a linearizable Raft
/// store **cannot** cause split-brain or a lost update (proposal 0015; ADR-0015): the
/// majority side keeps quorum, the isolated minority goes read-only, and there is no second
/// writer to diverge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionOutcome {
    /// The unisolated (majority) side keeps a strict quorum and stays writable; the
    /// isolated minority is read-only until the heal.
    MajorityWritable,
    /// The **isolated** side holds a strict majority (more than half were isolated), so it
    /// is the writable side instead — the mirror image of [`Self::MajorityWritable`].
    IsolatedWritable,
    /// An **even split**: neither side holds a strict majority, so no side can commit
    /// (Raft stalls rather than diverge). Only reachable for an even `total`.
    NoQuorum,
    /// The "partition" isolates **nobody or everybody** — a no-op that never materialized
    /// (the Invariant-B fault-effect precondition: a partition is evidence only if it
    /// actually splits the group).
    NotMaterialized,
}

/// The strict-majority (quorum) size for a Raft group of `total` voters: `⌊total/2⌋ + 1`.
/// A side can commit only if it holds at least this many voters.
#[must_use]
pub fn quorum(total: usize) -> usize {
    total / 2 + 1
}

/// Decide the [`PartitionOutcome`] for a **symmetric** partition of a `total`-voter Raft
/// group that isolates `isolated` voters. Pure — the whole point is that the ≥3-replica
/// quorum reasoning is checkable without standing up a cluster.
///
/// A partition that isolates nobody (`isolated == 0`) or everybody (`isolated == total`)
/// is [`PartitionOutcome::NotMaterialized`]. Otherwise exactly one of three things holds:
/// the majority side is writable, the isolated side is writable (if it holds the majority),
/// or neither is (an even split).
#[must_use]
pub fn partition_outcome(total: usize, isolated: usize) -> PartitionOutcome {
    if total == 0 || isolated == 0 || isolated >= total {
        return PartitionOutcome::NotMaterialized;
    }
    let remaining = total - isolated;
    let q = quorum(total);
    if remaining >= q {
        PartitionOutcome::MajorityWritable
    } else if isolated >= q {
        PartitionOutcome::IsolatedWritable
    } else {
        PartitionOutcome::NoQuorum
    }
}

/// Whether a symmetric partition of `isolated`/`total` voters **materialized** — i.e. it
/// actually split the group (isolated at least one voter but not all). The Invariant-B
/// precondition for treating a partition leg as evidence: a partition that isolates nobody
/// or everybody is a no-op and proves nothing (the v6 asymmetric inbound-only-DROP defect,
/// which left the target reachable, is exactly a non-materialized partition).
#[must_use]
pub fn partition_materialized(total: usize, isolated: usize) -> bool {
    total > 0 && isolated > 0 && isolated < total
}

/// **Exactly-once convergence** (ADR-0015 commit-point atomicity): the metadata inode's
/// version advanced by **exactly one** across a commit-and-heal — not zero (no commit
/// slipped through) and not two-or-more (a double-commit). An independent arithmetic
/// oracle over the observed before/after versions, kept SEPARATE from the read-after-commit
/// signal so a diagnostic shows precisely which ADR-0015 clause failed (the v6 defect
/// collapsed both into one `scenario.is_ok()` bit).
#[must_use]
pub fn converged_exactly_once(version_before: u64, version_after: u64) -> bool {
    version_after == version_before.wrapping_add(1)
}

/// The **two INDEPENDENT ADR-0015 single-zone signals** the Tier-1 metadata
/// consistency-over-the-swap leg carries, plus the Invariant-B fault-effect gate. Kept as
/// separate fields (not one collapsed boolean — the v6 defect) so the verdict names the
/// exact clause that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsistencySignals {
    /// **Read-after-commit** (ADR-0015): the value committed before the fault is still
    /// readable — byte-for-byte — after the partition heals. A committed value that
    /// becomes unreadable is a violation, not a valid state.
    pub read_after_commit: bool,
    /// **Exactly-once convergence** (ADR-0015 commit-point atomicity): the inode version
    /// advanced by exactly one across the heal (see [`converged_exactly_once`]).
    pub converged_once: bool,
    /// **Fault materialized** (Invariant B): the injected partition provably took effect —
    /// observed from the PEER/PD side as a **lost heartbeat** (not by probing the dropped port,
    /// and not via PD's slow-to-flip administrative `state_name`), AND healed completely (see
    /// [`partition_materialized`], [`partition_took_effect`], [`heartbeat_is_fresh`], and
    /// [`heal_is_complete`]). A leg whose fault was a no-op is NOT evidence.
    pub fault_materialized: bool,
    /// **No lost update under write-write contention** (ADR-0015 commit-point re-check; the
    /// iteration-12 teeth). The `get_for_update` commit-point re-check only produces a
    /// `Conflict` under CONCURRENT contention on the same key, so a strictly sequential
    /// single-writer leg can never observe its regression (the iteration-12 adversary
    /// refutation: deleting the re-check left every assertion green). This signal is computed
    /// by [`no_lost_update`] over the contended-CAS outcome and the stale-CAS probe.
    pub no_lost_update: bool,
}

/// The Tier-1 consistency leg passes only when **all four** signals hold: read-after-commit
/// AND exactly-once convergence AND the fault materialized AND no lost update under
/// contention. Each is an independent input, so a regression flips exactly the failing clause.
#[must_use]
pub fn consistency_passes(s: &ConsistencySignals) -> bool {
    s.read_after_commit && s.converged_once && s.fault_materialized && s.no_lost_update
}

/// **No-lost-update verdict for the contended commit point** (ADR-0015; M4.6 #257, the
/// iteration-12 teeth). With ≥2 concurrent writers racing the SAME compare-and-swap on the
/// version key across the fault window, exactly **one** may report `Committed`
/// (`committed_contenders == 1`: zero means a commit was lost outright, two-or-more means a
/// stale precondition was admitted — a lost update), and a deliberately **stale** CAS probe
/// (`require` on a version the cell has already left) must be **rejected**
/// (`stale_probe_committed == false`). A missing/mis-ordered `get_for_update` commit-point
/// re-check (`crates/metadata-tikv/src/lib.rs:555-573`) flips one or both inputs, so this
/// oracle — pure arithmetic, unit-checked at Check, consumed by the live leg — is the signal a
/// real commit-point regression turns red.
#[must_use]
pub fn no_lost_update(committed_contenders: usize, stale_probe_committed: bool) -> bool {
    committed_contenders == 1 && !stale_probe_committed
}

/// Did the injected **symmetric** partition actually isolate the target metadata node,
/// **observed from the peer/PD side**? (M4.6, #257; Invariant B.)
///
/// `connected_before` / `connected_during` are what **PD** (the Raft peers' coordinator)
/// reports about the target store — `true` when PD still counts the store's **heartbeat
/// fresh** (see [`heartbeat_is_fresh`]), `false` once PD has stopped receiving heartbeats from
/// it. This is deliberately **not** a probe of the dropped port from the test host (the v6/v7
/// defect: that only proves the rule blocks *the probe*, not that the node is isolated from its
/// peers), and deliberately **not** PD's administrative `state_name` (the iter-11 defect:
/// `state_name` stays `"Up"` through a short partition and only flips after
/// `max-store-down-time`, ~30min, so a seconds-long scenario window can never observe it
/// change). A partition is evidence only if the peer's own transient-liveness view flipped:
/// heartbeat fresh before, stale during. A one-way or probe-only cut leaves the heartbeat fresh
/// (`connected_during == true`) and fails this oracle — exactly the no-op shape Invariant B
/// forbids.
#[must_use]
pub fn partition_took_effect(connected_before: bool, connected_during: bool) -> bool {
    connected_before && !connected_during
}

/// Parse the target store's `last_heartbeat_ts` (PD's RFC3339 timestamp of its last heartbeat)
/// from the raw `/pd/api/v1/stores` JSON body, as **nanoseconds since the Unix epoch**, for the
/// store whose `address` contains `target_ip`. `None` when that store or the field is absent or
/// unparsable. (M4.6, #257; the iter-11 fault-effect fix.)
///
/// This is the **transient-liveness** field the metadata partition oracle keys off — **not**
/// PD's `state_name`, which is the ADMINISTRATIVE state and stays `"Up"` through a short
/// partition (it only flips to `Down` after `max-store-down-time`, default ~30min), so a
/// seconds-long scenario window could never observe it change (the iter-11 defect that made the
/// live leg unpassable). A partitioned voter stops heartbeating PD, so `last_heartbeat_ts` stops
/// advancing and its age grows past a few store-heartbeat intervals (default 10s) within the
/// window. The **field selection** is unit-checkable inside the unprivileged `cargo xtask ci`
/// gate (the live scenario calls this very function, so a regression here flips both the unit
/// test and the live leg).
///
/// PD emits the heartbeat as `"last_heartbeat_ts":"<rfc3339>"` — an RFC3339 timestamp **string**
/// in the `status` object (e.g. `"2019-03-21T14:14:22.961171958+08:00"`), **not** a bare
/// `last_heartbeat` integer (the field that shape assumed does not exist in a real PD response;
/// Codex #453). Within a store entry `"address":"<ip>:<port>"` (in the `store` object) precedes
/// it, so the first `last_heartbeat_ts` after the target's address is that store's own. It is
/// converted to epoch nanoseconds via `time` so the downstream age threshold
/// ([`heartbeat_is_fresh`]) is unchanged.
#[must_use]
pub fn parse_store_last_heartbeat(stores_json: &str, target_ip: &str) -> Option<i128> {
    let compact: String = stores_json.chars().filter(|c| !c.is_whitespace()).collect();
    let needle = format!("\"address\":\"{target_ip}:");
    let at = compact.find(&needle)?;
    let rest = &compact[at..];
    let key = "\"last_heartbeat_ts\":\"";
    let ks = rest.find(key)? + key.len();
    let after = &rest[ks..];
    // `last_heartbeat_ts` is a quoted RFC3339 string; take up to the closing quote and
    // convert to nanoseconds since the Unix epoch (parse-only — no clock read).
    let end = after.find('"')?;
    time::OffsetDateTime::parse(
        &after[..end],
        &time::format_description::well_known::Rfc3339,
    )
    .ok()
    .map(time::OffsetDateTime::unix_timestamp_nanos)
}

/// Parse the **leader's `store_id`** for the first region in a raw PD `/pd/api/v1/regions`
/// JSON body, or `None` when no leader is recorded. (M4.6, #257; the iteration-12
/// leader-isolation fix.)
///
/// Why the LEADER: the iteration-12 adversary showed that symmetrically cutting a **minority
/// follower** of a linearizable Raft group can never change a commit outcome — the majority
/// side keeps quorum and the leader keeps serving — so that cut is exactly the "hollow flip"
/// the brief forbids. Isolating the **region leader** forces a leader election and perturbs
/// the in-flight commit path for real. Scope note: a fresh ≥3-replica test cluster
/// (`deploy/tikv-multi-replica`) starts with a handful of system regions whose leaders all
/// sit on ONE store (PD's balancer hasn't spread them within the scenario window — verified
/// empirically on pd v8.5.1: five regions, one leader store), so "first region's leader" IS
/// the leader of the region under test; a long-lived multi-region cluster would need
/// region-by-key resolution (documented limitation, not this leg's shape).
///
/// Pure string parse — no HTTP, no dependency — so the live leg's leader **selection** is
/// unit-checkable inside the unprivileged gate; the live scenario calls this very function.
#[must_use]
pub fn parse_first_region_leader_store_id(regions_json: &str) -> Option<u64> {
    let compact: String = regions_json
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    let at = compact.find("\"leader\":")?;
    let rest = &compact[at..];
    let key = "\"store_id\":";
    let ks = rest.find(key)? + key.len();
    let after = &rest[ks..];
    let end = after
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(after.len());
    after[..end].parse::<u64>().ok()
}

/// Parse the **IP** (address minus the `:port`) of the store with id `store_id` from a raw PD
/// `/pd/api/v1/stores` JSON body, or `None` when that store is absent. (M4.6, #257; the
/// iteration-12 leader-isolation fix — maps [`parse_first_region_leader_store_id`]'s answer to
/// the loopback IP the symmetric partition drops.) Pure string parse, unit-checked at Check,
/// consumed by the live leg.
#[must_use]
pub fn parse_store_ip(stores_json: &str, store_id: u64) -> Option<String> {
    let compact: String = stores_json.chars().filter(|c| !c.is_whitespace()).collect();
    let needle = format!("\"id\":{store_id},");
    let at = compact.find(&needle)?;
    let rest = &compact[at..];
    let key = "\"address\":\"";
    let ks = rest.find(key)? + key.len();
    let after = &rest[ks..];
    let end = after.find('"')?;
    after[..end].rsplit_once(':').map(|(ip, _)| ip.to_string())
}

/// Whether a **surviving** FoundationDB process still reaches the coordinator at
/// `target_addr` (`<ip>:<port>`), read off `fdbcli --exec "status json"`. `None` when that
/// coordinator is absent from the report. (#442 — the FDB fault-effect oracle.)
///
/// This is the FDB counterpart of [`parse_store_last_heartbeat`] + [`heartbeat_is_fresh`],
/// and it exists because the TiKV oracle has **no FDB analogue**: there is no PD, no store
/// heartbeat, no `state_name`. What FDB does publish is a peer's own reachability view —
/// `client.coordinators.coordinators[] = { address, protocol, reachable }` — so the oracle
/// asks a node on the *majority* side whether it can still reach the node we cut. That keeps
/// the Invariant-B discipline the TiKV leg established: the fault is confirmed from the
/// PEERS' side, never by probing the dropped port ourselves (which would only prove our own
/// packets are dropped, not that the cluster noticed).
///
/// Pure string parse, no `serde` — the same shape as the PD parsers above, so it is
/// unit-checkable inside the unprivileged gate while the live leg calls this very function.
/// Within a coordinator entry FDB emits `"address"` before `"reachable"`, so the first
/// `reachable` after the target's address is that coordinator's own.
#[must_use]
pub fn parse_fdb_coordinator_reachable(status_json: &str, target_addr: &str) -> Option<bool> {
    let compact: String = status_json.chars().filter(|c| !c.is_whitespace()).collect();
    let needle = format!("\"address\":\"{target_addr}\"");
    let at = compact.find(&needle)?;
    let rest = &compact[at..];
    let key = "\"reachable\":";
    let ks = rest.find(key)? + key.len();
    let after = &rest[ks..];
    if after.starts_with("true") {
        Some(true)
    } else if after.starts_with("false") {
        Some(false)
    } else {
        None
    }
}

/// Whether a **surviving** FoundationDB node still sees the cut node as live — the boolean
/// fed to [`partition_took_effect`] (fresh/reachable before the cut, unreachable during it).
/// (#442.)
///
/// An absent coordinator (`None` from [`parse_fdb_coordinator_reachable`]) counts as **not
/// live**: a process the surviving side can no longer describe is, from the peers' view,
/// gone. Erring that way is safe here because the *before* sample must come back `true` for
/// [`partition_took_effect`] to pass at all — so a parser that always returned "not live"
/// would fail the pre-fault sample and could not manufacture a false pass.
#[must_use]
pub fn fdb_peer_sees_target_live(status_json: &str, target_addr: &str) -> bool {
    parse_fdb_coordinator_reachable(status_json, target_addr).unwrap_or(false)
}

/// The **address of the FoundationDB process holding `role`** (e.g. `"master"`), read off
/// `fdbcli --exec "status json"`, or `None` when no process reports it. (#442.)
///
/// The FDB counterpart of [`parse_first_region_leader_store_id`], and it exists for the same
/// reason #257's iteration-12 fix did: cutting an arbitrary node is **outcome-neutral**. FDB
/// keeps quorum on the majority side, so isolating a bystander proves nothing about the commit
/// path. Isolating the process that holds the cluster's `master` role forces a recovery while
/// the contenders' commits are in flight — the cut that can actually perturb a commit outcome.
///
/// Parsing note: within a process object FDB emits `"address"` **before** `"roles"`, so the
/// address of the role-holder is the *nearest preceding* `"address"` — searched backwards from
/// the role, not forwards (a forward search would return the NEXT process's address, silently
/// cutting the wrong node).
#[must_use]
pub fn parse_fdb_process_with_role(status_json: &str, role: &str) -> Option<String> {
    let compact: String = status_json.chars().filter(|c| !c.is_whitespace()).collect();
    let role_needle = format!("\"role\":\"{role}\"");
    let at = compact.find(&role_needle)?;
    let before = &compact[..at];
    let key = "\"address\":\"";
    let ks = before.rfind(key)? + key.len();
    let after = &compact[ks..];
    let end = after.find('"')?;
    Some(after[..end].to_string())
}

/// Resolve which container owns `target_ip` from a `ip=container,ip=container` map (the
/// runner-exported `WYRD_TIER1_NETNS_MAP`), or `None` when the IP is unmapped. (M4.6, #257;
/// the iteration-13 netns-cut fix.)
///
/// Why a netns map: the symmetric partition is applied **inside the target node's own
/// network namespace** (`docker run --network container:<name> … iptables …`) — under the
/// old host-networking topology every node's outbound traffic was sourced from
/// `127.0.0.1`, so a host-side per-IP cut was a provable no-op (the fault-effect oracle
/// caught it live). The scenario resolves the leader's IP first, then this map names the
/// netns to cut. Pure string parse, unit-checked at Check, consumed by the live leg — a
/// mapping regression flips both.
#[must_use]
pub fn parse_netns_map(map: &str, target_ip: &str) -> Option<String> {
    map.split(',').find_map(|pair| {
        let (ip, container) = pair.trim().split_once('=')?;
        (ip.trim() == target_ip && !container.trim().is_empty())
            .then(|| container.trim().to_string())
    })
}

/// Whether PD still counts the target store **live** — its last heartbeat is fresher than
/// `max_staleness`. `age = now_nanos - last_heartbeat_nanos` (clamped at zero for clock skew),
/// both nanoseconds since the Unix epoch. This is the boolean fed to [`partition_took_effect`]:
/// fresh before the cut, **stale** during it. (M4.6, #257; the iter-11 fault-effect fix.)
///
/// A store that never heartbeated (`last_heartbeat <= 0`) or one long-silent is stale → not
/// live. Deciding liveness on **heartbeat age** rather than PD's `state_name` is what lets the
/// fault-effect oracle observe a real partition within a seconds-long window. Pure arithmetic,
/// so it is unit-checkable at Check; the live scenario calls it, so a threshold regression
/// flips both.
#[must_use]
pub fn heartbeat_is_fresh(
    last_heartbeat_nanos: i128,
    now_nanos: i128,
    max_staleness: std::time::Duration,
) -> bool {
    if last_heartbeat_nanos <= 0 {
        return false;
    }
    let age_nanos = (now_nanos - last_heartbeat_nanos).max(0);
    (age_nanos as u128) < max_staleness.as_nanos()
}

/// Did the partition also **heal** completely? (M4.6, #257; Invariant B / the v6 review.)
///
/// The live partition must heal **every** isolation rule it applied (the v6 leg dropped two
/// ports but healed only one), and PD must report the target store `Up` again
/// (`connected_after_heal`) or host firewall state leaked. `applied` and `healed` are the
/// isolation-rule identifiers the runner recorded; the heal is complete only when every
/// applied rule was removed AND the peer view recovered.
#[must_use]
pub fn heal_is_complete(applied: &[String], healed: &[String], connected_after_heal: bool) -> bool {
    connected_after_heal && applied.iter().all(|r| healed.contains(r))
}

/// A seed-reproducible simulation context.
///
/// Everything non-deterministic a component needs — randomness, time, fault
/// decisions — is drawn from here, so a whole run is a pure function of its
/// seed. The runner is single-threaded by construction.
pub struct Sim {
    seed: u64,
    rng: ChaCha8Rng,
    clock_millis: u64,
}

impl Sim {
    /// Create a simulation from a seed. The same seed always produces the same
    /// run.
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            rng: ChaCha8Rng::seed_from_u64(seed),
            clock_millis: 0,
        }
    }

    /// The seed this simulation was created from — record it to reproduce a run.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The deterministic RNG. All randomness in a run must be drawn from here.
    pub fn rng(&mut self) -> &mut impl Rng {
        &mut self.rng
    }

    /// Draw a uniformly random value of type `T` from the deterministic RNG.
    pub fn gen<T>(&mut self) -> T
    where
        rand::distr::StandardUniform: rand::distr::Distribution<T>,
    {
        self.rng.random()
    }

    /// Advance logical time by `millis`.
    pub fn advance(&mut self, millis: u64) {
        self.clock_millis += millis;
    }
}

impl Clock for Sim {
    fn now_millis(&self) -> u64 {
        self.clock_millis
    }
}

// ---- Metadata test-double seams (#634) --------------------------------------

/// A [`MetadataStore::scan_page`](wyrd_traits::MetadataStore::scan_page) body **for
/// test doubles only** — it is *not* a backend implementation, and it must never
/// become one.
///
/// `scan_page` is a **required** trait method precisely so that no production
/// backend can silently inherit a `scan()`-based body (it would inherit
/// [`SCAN_CAP`](wyrd_traits::SCAN_CAP), the very bound the method exists to
/// escape). The ~36 in-workspace test doubles still need *a* body, and hand-rolling
/// 36 of them would be 36 chances to get the contract wrong, so they delegate to
/// this one — which pages over the store's own `scan` and therefore **does**
/// inherit the cap: past it the underlying `scan` fails loud and this returns that
/// error.
///
/// It lives **here**, in the DST seam crate, rather than in `wyrd-traits`, and the
/// backstop that buys is worth stating exactly rather than generously — a future
/// backend author will rely on whatever this says:
///
/// * **Where it is a build error.** Each of the three production metadata backends
///   takes `wyrd-testkit` as a *dev-dependency* only
///   (`crates/metadata-redb/Cargo.toml:24`, `crates/metadata-fdb/Cargo.toml:51`,
///   `crates/metadata-tikv/Cargo.toml:46`, each under that file's
///   `[dev-dependencies]`), so a `MetadataStore` body in any of them naming this
///   function does not compile. That covers every crate a *real* `scan_page` will
///   ever be written in, which is the population the required-method rule is about.
/// * **Where it is only a convention.** `wyrd-testkit` is a regular dependency of
///   `wyrd-coordination-mem` (`crates/coordination-mem/Cargo.toml:16`) and of
///   `wyrd-metadata-fault-conformance`
///   (`crates/metadata-fault-conformance/Cargo.toml:20`), and the former is a
///   regular dependency of `wyrd-server` (`crates/server/Cargo.toml:58`) — so this
///   function *is* linked into the shipped `wyrd` binary and is nameable from a
///   non-dev position in those crates. Neither holds a `MetadataStore` impl today;
///   if one ever does, review is what keeps this body out of it.
///
/// The same caveat the required-method decision itself carries (#634): the rule
/// stops *silent inheritance*, it does not by itself stop a deliberate
/// `scan()`-then-slice body.
///
/// It is nonetheless contract-correct for the small populations a double holds —
/// raw byte-lexicographic order, exclusive cursor (floored at the prefix, terminal
/// past it), `next` = the last key returned on a full page and `None` on a short
/// one, and a page cut at the seam's byte budget — because it resolves all three
/// page-bound decisions through the seam's own shared helpers
/// ([`page_limit`](wyrd_traits::page_limit), [`page_start`](wyrd_traits::page_start),
/// [`page_of`](wyrd_traits::page_of)), which rest on the rules the real backends use.
/// A double delegating here can therefore be driven by any consumer that walks
/// pages.
///
/// # Errors
///
/// [`ZeroPageLimit`](wyrd_traits::ZeroPageLimit) when the page bound resolves to
/// zero, and whatever the double's own `scan` raises, unchanged. So a
/// [`ValueCeilingExceeded`](wyrd_traits::ValueCeilingExceeded) from a `scan` that
/// refuses an oversized value carries the whole scan's rows, not one page's: a double
/// whose pages have to walk past such a value needs a `scan_page` of its own.
pub async fn test_double_scan_page<S>(
    store: &S,
    prefix: &[u8],
    after: Option<&[u8]>,
    limit: usize,
) -> wyrd_traits::Result<wyrd_traits::ScanPage>
where
    S: wyrd_traits::MetadataStore + ?Sized,
{
    let limit = wyrd_traits::page_limit(limit, wyrd_traits::SCAN_CAP, prefix)?;
    let cursor = match wyrd_traits::page_start(prefix, after) {
        wyrd_traits::PageStart::After(cursor) => Some(cursor),
        wyrd_traits::PageStart::Prefix => None,
        // Nothing under the prefix can follow a cursor at or past the prefix's
        // exclusive end — terminal, and without reading the store at all.
        wyrd_traits::PageStart::PastPrefix => return Ok((Vec::new(), None)),
    };
    let mut hits = store.scan(prefix).await?;
    // A double's `scan` is typically `HashMap`-backed and returns an arbitrary
    // order; the contract's first clause is raw byte-lexicographic order.
    hits.sort_by(|(a, _), (b, _)| a.cmp(b));
    // Both page bounds and the cursor are the seam's: `limit` rows, the byte budget
    // (contract clause 7), and `next` from why the page ended.
    Ok(wyrd_traits::page_of(
        hits.into_iter()
            .filter(|(key, _)| cursor.is_none_or(|after| key.as_slice() > after)),
        limit,
    ))
}

/// A [`MetadataStore::get_many`](wyrd_traits::MetadataStore::get_many) body **for test
/// doubles only**. It is not a backend implementation and must never become one.
///
/// `get_many` is a required trait method so that no production backend inherits a body
/// that loops over `get`: such a body reads each key at its own instant, which breaks the
/// method's one-cut clause (ADR-0051). The test doubles in the workspace still need *a*
/// body, so they delegate here.
///
/// It **is** that loop, on purpose. It calls the double's own
/// [`get`](wyrd_traits::MetadataStore::get) once per key, in the order asked, so a double
/// that counts reads, fails one, or runs a race at `get` keeps doing so when the code under
/// test moves from `get` to `get_many`. What it keeps of the contract is the positional
/// answer and the cap ([`get_many_admits`](wyrd_traits::get_many_admits), the check the
/// real backends make). What it does not keep is the cut: a double whose `get` awaits can
/// be interleaved between two keys. A test that needs one cut from a double writes that
/// body itself.
///
/// It lives here for the reason [`test_double_scan_page`] does, with the same reach: the
/// three production metadata backends take this crate as a dev-dependency only, so a
/// `MetadataStore` body there cannot name it.
///
/// # Errors
///
/// [`GetManyCapExceeded`](wyrd_traits::GetManyCapExceeded) for a request over the cap, read
/// before any key is, and the first error the double's own `get` raises.
pub async fn test_double_get_many<S>(
    store: &S,
    keys: &[&[u8]],
) -> wyrd_traits::Result<wyrd_traits::ManyValues>
where
    S: wyrd_traits::MetadataStore + ?Sized,
{
    wyrd_traits::get_many_admits(keys.len())?;
    let mut values = Vec::with_capacity(keys.len());
    for key in keys {
        values.push(store.get(key).await?);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_reproduces_the_same_run() {
        // The core DST promise: a run is a pure function of its seed.
        let mut a = Sim::new(42);
        let mut b = Sim::new(42);
        let xs: Vec<u64> = (0..16).map(|_| a.gen()).collect();
        let ys: Vec<u64> = (0..16).map(|_| b.gen()).collect();
        assert_eq!(xs, ys);
    }

    #[test]
    fn different_seeds_diverge() {
        let mut a = Sim::new(1);
        let mut b = Sim::new(2);
        let xs: Vec<u64> = (0..16).map(|_| a.gen()).collect();
        let ys: Vec<u64> = (0..16).map(|_| b.gen()).collect();
        assert_ne!(xs, ys);
    }

    #[test]
    fn clock_advances_monotonically() {
        let mut sim = Sim::new(0);
        assert_eq!(sim.now_millis(), 0);
        sim.advance(10);
        sim.advance(5);
        assert_eq!(sim.now_millis(), 15);
    }

    #[test]
    fn no_faults_injects_nothing() {
        let mut faults = NoFaults;
        assert!(!faults.should_fail(FaultPoint::DiskWrite));
    }

    /// [`SteppedClock`] hands out its script in order, then holds the last reading —
    /// and `remaining()` reports the *unconsumed tail*, which is how a test pins that
    /// the code under test really took the reads its script assumed (issue #638). A
    /// `remaining()` that answered a constant would silently make those assertions
    /// vacuous, so the count is pinned at every step, not just at zero.
    #[test]
    fn a_stepped_clock_reports_each_reading_once_and_counts_what_is_left() {
        let clock = SteppedClock::new([9_500, 10_500]);
        assert_eq!(clock.remaining(), 2, "nothing consumed yet");
        assert_eq!(clock.now_millis(), 9_500);
        assert_eq!(clock.remaining(), 1, "one reading consumed");
        assert_eq!(clock.now_millis(), 10_500);
        assert_eq!(clock.remaining(), 0, "the script is exhausted");
        assert_eq!(
            clock.now_millis(),
            10_500,
            "past the end, time stops at the last reading rather than wrapping"
        );
        assert_eq!(clock.remaining(), 0);
        // A clone shares the script, so the handle a test keeps sees what the code
        // under test consumed.
        let handle = clock.clone();
        assert_eq!(handle.remaining(), 0);
    }

    #[test]
    fn seeded_net_faults_pick_is_reproducible_and_bounded() {
        // The network-seam promise: the faulted-link selection is a pure
        // function of the seed, and never exceeds `max` (so a k-of-n read keeps
        // its k survivors).
        let mut a = ChaCha8Rng::seed_from_u64(7);
        let mut b = ChaCha8Rng::seed_from_u64(7);
        let pa = SeededNetFaults::pick(&mut a, 9, 3, NetFault::Drop);
        let pb = SeededNetFaults::pick(&mut b, 9, 3, NetFault::Drop);
        assert_eq!(pa.faults(), pb.faults(), "same seed → same faulted links");
        assert!(pa.faults().len() <= 3, "never more than `max` faults");
        assert!(
            pa.faults().keys().all(|&i| i < 9),
            "faulted indices are valid D servers"
        );
    }

    #[test]
    fn seeded_net_faults_reports_per_store() {
        let mut faults = SeededNetFaults::new([(2, NetFault::Corrupt)].into_iter().collect());
        assert!(faults.is_faulted(2));
        assert!(!faults.is_faulted(0));
        assert_eq!(
            faults.fault_for(2, FaultPoint::FragmentFetch),
            Some(NetFault::Corrupt)
        );
        assert_eq!(faults.fault_for(0, FaultPoint::FragmentFetch), None);
    }

    #[test]
    fn seeded_storage_faults_pick_is_reproducible_and_bounded() {
        // The storage-seam promise: the rotted/lost-server selection is a pure function
        // of the seed, and never exceeds `max` (so an erasure-coded chunk keeps its `k`
        // survivors for the loop to reconstruct from).
        let mut a = ChaCha8Rng::seed_from_u64(11);
        let mut b = ChaCha8Rng::seed_from_u64(11);
        let pa = SeededStorageFaults::pick(&mut a, 9, 3, StorageFault::BitRot);
        let pb = SeededStorageFaults::pick(&mut b, 9, 3, StorageFault::BitRot);
        assert_eq!(pa.faults(), pb.faults(), "same seed → same rotted shards");
        assert!(pa.faults().len() <= 3, "never more than `max` faults");
        assert!(
            pa.faults().keys().all(|&i| i < 9),
            "faulted indices are valid D servers"
        );
    }

    #[test]
    fn seeded_storage_faults_kill_picks_exactly_one_lost_server() {
        // The D-server-kill seam: exactly one server is killed, and its fragment is Lost
        // — reproducible from the seed.
        let mut a = ChaCha8Rng::seed_from_u64(99);
        let mut b = ChaCha8Rng::seed_from_u64(99);
        let ka = SeededStorageFaults::kill(&mut a, 9);
        let kb = SeededStorageFaults::kill(&mut b, 9);
        assert_eq!(ka.faults(), kb.faults(), "same seed → same killed server");
        assert_eq!(ka.faults().len(), 1, "kill drops exactly one D server");
        let (&victim, &fault) = ka.faults().iter().next().unwrap();
        assert!(victim < 9, "the killed server is a valid D server");
        assert_eq!(
            fault,
            StorageFault::Lost,
            "a killed server's fragment is lost"
        );
    }

    #[test]
    fn seeded_storage_faults_reports_per_store() {
        let mut faults =
            SeededStorageFaults::new([(2, StorageFault::BitRot)].into_iter().collect());
        assert!(faults.is_faulted(2));
        assert!(!faults.is_faulted(0));
        assert_eq!(faults.storage_fault_for(2), Some(StorageFault::BitRot));
        assert_eq!(faults.storage_fault_for(0), None);
    }

    // ── Metadata-backend fault seam (M4.6, #257) ──────────────────────────────────
    //
    // Independent oracles: each assertion uses a HAND-COMPUTED expectation (a quorum
    // table), NOT the literal the function returns, so a mutation of the arithmetic
    // (e.g. an off-by-one `total/2` instead of `total/2 + 1`) flips these RED — the
    // non-tautological bar (the iter-1 defect the Success criterion forbids).

    #[test]
    fn quorum_is_strict_majority() {
        // ⌊total/2⌋ + 1, computed independently of the function under test.
        assert_eq!(quorum(1), 1);
        assert_eq!(quorum(3), 2);
        assert_eq!(quorum(4), 3);
        assert_eq!(quorum(5), 3);
        assert_eq!(quorum(9), 5);
    }

    #[test]
    fn minority_partition_leaves_the_majority_writable() {
        // The load-bearing ≥3-replica case (ADR-0015 single-zone): isolate ONE voter of
        // three — the majority side (2) keeps quorum and stays writable; the isolated
        // minority (1 < 2) goes read-only. There is no second writer, so no divergence:
        // this is exactly why "exactly-one-winner goes red" can NEVER be the binding flip
        // against a linearizable store (the Invariant the Success criterion pins).
        assert_eq!(partition_outcome(3, 1), PartitionOutcome::MajorityWritable);
        assert_eq!(partition_outcome(5, 2), PartitionOutcome::MajorityWritable);
    }

    #[test]
    fn majority_partition_makes_the_isolated_side_writable() {
        // The mirror image: isolate MORE than half. The isolated side holds the quorum,
        // so it is the writable side (the unisolated remnant goes read-only).
        assert_eq!(partition_outcome(3, 2), PartitionOutcome::IsolatedWritable);
        assert_eq!(partition_outcome(5, 3), PartitionOutcome::IsolatedWritable);
    }

    #[test]
    fn even_split_stalls_rather_than_diverges() {
        // An even split hands neither side a strict majority — Raft stalls, it never lets
        // two sides both commit (the property that makes split-brain unreachable).
        assert_eq!(partition_outcome(4, 2), PartitionOutcome::NoQuorum);
        assert_eq!(partition_outcome(6, 3), PartitionOutcome::NoQuorum);
    }

    #[test]
    fn a_no_op_partition_is_not_materialized() {
        // Isolating nobody or everybody is a no-op: the Invariant-B fault-effect
        // precondition is FALSE, so such a leg is not evidence (the v6 asymmetric
        // inbound-only DROP left the target reachable — a non-materialized partition).
        assert_eq!(partition_outcome(3, 0), PartitionOutcome::NotMaterialized);
        assert_eq!(partition_outcome(3, 3), PartitionOutcome::NotMaterialized);
        assert!(!partition_materialized(3, 0));
        assert!(!partition_materialized(3, 3));
        assert!(!partition_materialized(0, 0));
        // A real split of at least one voter (but not all) DID materialize.
        assert!(partition_materialized(3, 1));
        assert!(partition_materialized(3, 2));
    }

    #[test]
    fn convergence_is_exactly_one_version_step() {
        // Independent oracle: version must advance by EXACTLY one across the heal.
        assert!(converged_exactly_once(7, 8), "advanced by one → converged");
        assert!(!converged_exactly_once(7, 7), "no commit → NOT converged");
        assert!(
            !converged_exactly_once(7, 9),
            "double-commit → NOT converged"
        );
        assert!(
            !converged_exactly_once(7, 6),
            "went backwards → NOT converged"
        );
    }

    #[test]
    fn consistency_needs_all_four_independent_signals() {
        let ok = ConsistencySignals {
            read_after_commit: true,
            converged_once: true,
            fault_materialized: true,
            no_lost_update: true,
        };
        assert!(consistency_passes(&ok), "all four signals hold → PASS");
        // Each clause is INDEPENDENTLY load-bearing: negating any one fails the verdict,
        // proving the four are not collapsed into one bit (the v6 defect).
        assert!(!consistency_passes(&ConsistencySignals {
            read_after_commit: false,
            ..ok
        }));
        assert!(!consistency_passes(&ConsistencySignals {
            converged_once: false,
            ..ok
        }));
        assert!(
            !consistency_passes(&ConsistencySignals {
                fault_materialized: false,
                ..ok
            }),
            "a leg whose fault did NOT materialize is not evidence, even if the data \
             assertions passed (Invariant B)"
        );
        assert!(
            !consistency_passes(&ConsistencySignals {
                no_lost_update: false,
                ..ok
            }),
            "a leg that admitted a lost update under contention fails, even if the \
             single-writer data assertions passed (the iteration-12 teeth)"
        );
    }

    #[test]
    fn lost_updates_are_caught_by_the_contention_arithmetic() {
        // Exactly one CAS winner and a rejected stale probe — the only healthy outcome.
        assert!(no_lost_update(1, false));
        // Two contenders both reported Committed on the SAME compare-and-swap: a stale
        // precondition was admitted — the lost update the get_for_update re-check exists to
        // prevent. This is the input a deleted re-check produces (iteration-12 adversary).
        assert!(!no_lost_update(2, false), "double-commit = lost update");
        // Nobody committed: the update was lost outright (or the leg never contended).
        assert!(!no_lost_update(0, false), "zero winners = lost commit");
        // The stale probe (require on a version the cell already left) was admitted: a
        // blind write slipped the commit point, independent of the contender count.
        assert!(!no_lost_update(1, true), "admitted stale CAS = lost update");
    }

    #[test]
    fn region_leader_and_store_ip_resolve_from_pd_bodies() {
        // Hand-computed expectations over canned PD payload shapes (not the literal a
        // function returns). The leader lives in the region's `leader` object; peers also
        // carry store_ids the parse must NOT confuse with the leader's.
        let regions = r#"{"count":1,"regions":[
            {"id":4,"start_key":"","end_key":"",
             "peers":[{"id":5,"store_id":1},{"id":6,"store_id":2},{"id":7,"store_id":3}],
             "leader":{"id":6,"store_id":2},
             "written_bytes":0}
        ]}"#;
        assert_eq!(parse_first_region_leader_store_id(regions), Some(2));
        // No leader recorded (election in flight) → honest None, not a spurious store.
        let leaderless = r#"{"count":1,"regions":[{"id":4,"peers":[{"id":5,"store_id":1}]}]}"#;
        assert_eq!(parse_first_region_leader_store_id(leaderless), None);

        // Store-id → IP over the same /stores shape the heartbeat oracle parses.
        let stores = r#"{"count":2,"stores":[
            {"store":{"id":1,"address":"127.0.0.1:20160","state_name":"Up"},
             "status":{"last_heartbeat_ts":"1970-01-01T00:00:00.000000111Z"}},
            {"store":{"id":2,"address":"127.0.0.2:20161","state_name":"Up"},
             "status":{"last_heartbeat_ts":"1970-01-01T00:00:00.000000222Z"}}
        ]}"#;
        assert_eq!(parse_store_ip(stores, 2).as_deref(), Some("127.0.0.2"));
        assert_eq!(parse_store_ip(stores, 1).as_deref(), Some("127.0.0.1"));
        // A store PD never listed → None (the leg must then refuse to cut anything).
        assert_eq!(parse_store_ip(stores, 9), None);
    }

    #[test]
    fn netns_map_resolves_the_target_container_only() {
        let map = "172.30.57.11=wyrd-tier1-metadata-tikv-0-1, \
                   172.30.57.12=wyrd-tier1-metadata-tikv-1-1,\
                   172.30.57.13=wyrd-tier1-metadata-tikv-2-1";
        assert_eq!(
            parse_netns_map(map, "172.30.57.12").as_deref(),
            Some("wyrd-tier1-metadata-tikv-1-1")
        );
        assert_eq!(
            parse_netns_map(map, "172.30.57.11").as_deref(),
            Some("wyrd-tier1-metadata-tikv-0-1")
        );
        // An unmapped IP (e.g. PD's own) must resolve to nothing — the leg then refuses to
        // cut anything rather than cutting a guess.
        assert_eq!(parse_netns_map(map, "172.30.57.10"), None);
        // Malformed entries are skipped, not misread.
        assert_eq!(parse_netns_map("no-equals-here,=x,a=", "a"), None);
    }

    #[test]
    fn partition_is_evidence_only_when_peers_lose_the_target() {
        // The ONLY combination that materialized, observed from PD's side: the peers saw
        // the store Up before, and lost it (Disconnected) during. This is a peer-side view,
        // not a probe of the dropped port from the test host.
        assert!(
            partition_took_effect(true, false),
            "PD saw the store before, lost it during → the partition materialized"
        );
        // The v6/v7 one-way / probe-only shape: PD still sees the store connected during the
        // "partition" → it was a no-op, NOT evidence (red when the fault is a no-op).
        assert!(
            !partition_took_effect(true, true),
            "PD still sees the store during → the partition was a no-op (Invariant B)"
        );
        // A store PD never saw up before proves nothing either.
        assert!(!partition_took_effect(false, false));
        assert!(!partition_took_effect(false, true));
    }

    #[test]
    fn last_heartbeat_is_parsed_for_the_addressed_store() {
        // Two stores; the oracle must pick the TARGET's own `last_heartbeat_ts` (the RFC3339
        // heartbeat string in its `status` object), not a neighbour's — independent
        // hand-computed expectation (the timestamps below are 111 / 222 ns past the epoch), not
        // the literal the function returns. A regression that read `state_name` (the iter-11
        // defect), the wrong store's field, or the non-existent bare `last_heartbeat` integer
        // (Codex #453) flips this red.
        let body = r#"{"count":2,"stores":[
            {"store":{"id":1,"address":"127.0.0.1:20160","state_name":"Up"},
             "status":{"capacity":"1GiB","last_heartbeat_ts":"1970-01-01T00:00:00.000000111Z"}},
            {"store":{"id":2,"address":"127.0.0.2:20160","state_name":"Up"},
             "status":{"capacity":"1GiB","last_heartbeat_ts":"1970-01-01T00:00:00.000000222Z"}}
        ]}"#;
        assert_eq!(parse_store_last_heartbeat(body, "127.0.0.2"), Some(222));
        assert_eq!(parse_store_last_heartbeat(body, "127.0.0.1"), Some(111));
        // A store PD never listed → no heartbeat to read (honest None, not a spurious value).
        assert_eq!(parse_store_last_heartbeat(body, "127.0.0.9"), None);

        // A real PD timestamp — non-UTC offset, full-nanosecond precision (the exact shape from
        // the PD API docs). It must parse to a positive epoch-nanos value, not None.
        let real = r#"{"count":1,"stores":[
            {"store":{"id":1,"address":"10.0.0.5:20160","state_name":"Up"},
             "status":{"last_heartbeat_ts":"2019-03-21T14:14:22.961171958+08:00"}}
        ]}"#;
        assert!(matches!(parse_store_last_heartbeat(real, "10.0.0.5"), Some(n) if n > 0));

        // The shape this oracle used to assume — a bare `last_heartbeat` integer — is NOT what
        // PD emits, and must now read as absent rather than silently succeeding (Codex #453).
        let stale_shape = r#"{"count":1,"stores":[
            {"store":{"id":1,"address":"10.0.0.6:20160","state_name":"Up"},
             "status":{"last_heartbeat":123456789}}
        ]}"#;
        assert_eq!(parse_store_last_heartbeat(stale_shape, "10.0.0.6"), None);
    }

    #[test]
    fn heartbeat_freshness_is_an_age_threshold_not_state_name() {
        // Independent oracle: liveness is `now - last_heartbeat < max_staleness`, computed by
        // hand here. This is the transient signal that flips within seconds — the iter-11 fix
        // (state_name would stay "Up" and never flip in-window).
        let sec = 1_000_000_000_i128; // one second in nanoseconds
        let now = 100 * sec;
        let window = std::time::Duration::from_secs(20);
        // Fresh: 5s old, threshold 20s → PD still sees it live.
        assert!(heartbeat_is_fresh(now - 5 * sec, now, window));
        // Stale: 30s old, threshold 20s → PD lost it (a real partition the oracle must catch).
        assert!(!heartbeat_is_fresh(now - 30 * sec, now, window));
        // Exactly at the threshold is NOT fresh (strict `<`).
        assert!(!heartbeat_is_fresh(now - 20 * sec, now, window));
        // Never heartbeated (0) → not live.
        assert!(!heartbeat_is_fresh(0, now, window));
        // Clock skew (heartbeat "in the future") clamps to age 0 → fresh, never spuriously stale.
        assert!(heartbeat_is_fresh(now + 5 * sec, now, window));
    }

    #[test]
    fn heal_must_undo_every_isolation_rule_and_restore_the_peer_view() {
        let both = vec!["in-127.0.0.2".to_string(), "out-127.0.0.2".to_string()];
        // The complete heal: every applied rule removed AND PD sees the store Up again.
        assert!(
            heal_is_complete(&both, &both, true),
            "every applied rule healed + peer view restored → complete heal"
        );
        // The v6 leak: applied two rules but healed only one — leaks host firewall state.
        assert!(
            !heal_is_complete(&both, &both[..1], true),
            "an un-removed isolation rule leaks host state — NOT a complete heal"
        );
        // Every rule removed but PD still doesn't see the store → the heal did not take.
        assert!(
            !heal_is_complete(&both[..1], &both[..1], false),
            "peer still down after heal → the heal did not restore the target"
        );
    }

    /// A trimmed `fdbcli --exec "status json"` body, in FoundationDB's real shape: the
    /// `client.coordinators.coordinators[]` array, one entry per coordinator, each carrying
    /// `address` / `protocol` / `reachable`. (#442.)
    fn fdb_status(cut_reachable: bool) -> String {
        format!(
            r#"{{
              "client": {{
                "coordinators": {{
                  "coordinators": [
                    {{ "address": "172.30.58.11:4500", "protocol": "0fdb00b073000000", "reachable": {cut_reachable} }},
                    {{ "address": "172.30.58.12:4500", "protocol": "0fdb00b073000000", "reachable": true }},
                    {{ "address": "172.30.58.13:4500", "protocol": "0fdb00b073000000", "reachable": true }}
                  ],
                  "quorum_reachable": true
                }}
              }},
              "cluster": {{ "processes": {{}} }}
            }}"#
        )
    }

    #[test]
    fn an_fdb_coordinator_is_read_as_reachable_before_the_cut() {
        let json = fdb_status(true);
        assert_eq!(
            parse_fdb_coordinator_reachable(&json, "172.30.58.11:4500"),
            Some(true)
        );
        assert!(fdb_peer_sees_target_live(&json, "172.30.58.11:4500"));
    }

    #[test]
    fn an_fdb_coordinator_is_read_as_unreachable_during_the_cut() {
        // The Invariant-B signal: a SURVIVOR reports it can no longer reach the cut node.
        let json = fdb_status(false);
        assert_eq!(
            parse_fdb_coordinator_reachable(&json, "172.30.58.11:4500"),
            Some(false)
        );
        assert!(!fdb_peer_sees_target_live(&json, "172.30.58.11:4500"));
        // …while its peers stay reachable — the cut is targeted, not a cluster-wide outage
        // (which would make the fault-effect signal meaningless).
        assert!(fdb_peer_sees_target_live(&json, "172.30.58.12:4500"));
        assert!(fdb_peer_sees_target_live(&json, "172.30.58.13:4500"));
    }

    #[test]
    fn the_fdb_oracle_reads_the_reachable_belonging_to_the_targets_own_address() {
        // The trap this parser must not fall into: `reachable` appears three times, so a
        // parser that grabbed the FIRST one in the document would report the wrong node's
        // view. Cut the LAST coordinator and confirm the earlier `true`s do not mask it.
        let json = r#"{"client":{"coordinators":{"coordinators":[
            {"address":"172.30.58.11:4500","reachable":true},
            {"address":"172.30.58.12:4500","reachable":true},
            {"address":"172.30.58.13:4500","reachable":false}]}}}"#;
        assert_eq!(
            parse_fdb_coordinator_reachable(json, "172.30.58.13:4500"),
            Some(false)
        );
        assert_eq!(
            parse_fdb_coordinator_reachable(json, "172.30.58.11:4500"),
            Some(true)
        );
    }

    #[test]
    fn an_absent_fdb_coordinator_is_not_live_and_cannot_manufacture_a_pass() {
        let json = fdb_status(true);
        assert_eq!(
            parse_fdb_coordinator_reachable(&json, "10.0.0.1:4500"),
            None
        );
        // Absent ⇒ not live. Safe direction: `partition_took_effect` needs the BEFORE sample
        // to be `true`, so a parser that always said "not live" fails the pre-fault sample
        // rather than fabricating a fault that never happened.
        assert!(!fdb_peer_sees_target_live(&json, "10.0.0.1:4500"));
        assert!(!partition_took_effect(
            fdb_peer_sees_target_live(&json, "10.0.0.1:4500"),
            false
        ));
    }

    #[test]
    fn the_fdb_master_process_is_resolved_by_its_role() {
        // Two processes; the SECOND holds `master`. A parser that searched FORWARD from the
        // role for an address would return the next process's (or nothing) and cut the wrong
        // node — the mistake this test exists to catch.
        let json = r#"{"cluster":{"processes":{
            "aaa":{"address":"172.30.58.11:4500","roles":[{"role":"storage"},{"role":"log"}]},
            "bbb":{"address":"172.30.58.12:4500","roles":[{"role":"master"},{"role":"storage"}]},
            "ccc":{"address":"172.30.58.13:4500","roles":[{"role":"storage"}]}}}}"#;
        assert_eq!(
            parse_fdb_process_with_role(json, "master").as_deref(),
            Some("172.30.58.12:4500"),
        );
        assert_eq!(
            parse_fdb_process_with_role(json, "cluster_controller"),
            None,
            "a role no process holds must be None — the leg then refuses to cut a guess",
        );
    }
}

/// Unit coverage for [`test_double_scan_page`] — the one body ~34 in-workspace
/// `MetadataStore` doubles share (#634).
///
/// It lives here, in the crate that owns the helper, rather than only in the shared
/// conformance suite that drives it end-to-end: a slip in this one function would
/// give every double the *same* wrong paging (an inclusive cursor spins a drain loop
/// forever), and a helper with no local test is a helper whose contract is asserted
/// in a doc comment and checked nowhere near it. Load-light on purpose — a
/// `BTreeMap` double and `pollster`, no simulator, no backend.
#[cfg(test)]
mod test_double_scan_page_tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bytes::Bytes;
    use pollster::block_on;
    use wyrd_traits::{
        BoxError, CommitOutcome, MetadataStore, Result, ScanCapExceeded, WriteBatch, ZeroPageLimit,
        SCAN_CAP,
    };

    use super::test_double_scan_page;

    /// A minimal double, shaped like the ones across the workspace: an unordered
    /// `scan` (the trait leaves order unspecified) that fails loud past its cap.
    struct Double {
        kv: Mutex<BTreeMap<Vec<u8>, Bytes>>,
        scan_cap: usize,
    }

    impl Double {
        fn seeded(keys: &[&[u8]], scan_cap: usize) -> Self {
            let kv = keys
                .iter()
                .map(|k| (k.to_vec(), Bytes::from_static(b"v")))
                .collect();
            Self {
                kv: Mutex::new(kv),
                scan_cap,
            }
        }
    }

    #[async_trait]
    impl MetadataStore for Double {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            Ok(self.kv.lock().unwrap().get(key).cloned())
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            crate::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            let kv = self.kv.lock().unwrap();
            // Deliberately handed back in DESCENDING order: `scan`'s order is
            // unspecified, so the paged read must impose byte order itself.
            let hits: Vec<(Vec<u8>, Bytes)> = kv
                .iter()
                .rev()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            if hits.len() > self.scan_cap {
                return Err(BoxError::from(ScanCapExceeded {
                    cap: self.scan_cap,
                    prefix: prefix.to_vec(),
                }));
            }
            Ok(hits)
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            test_double_scan_page(self, prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let mut kv = self.kv.lock().unwrap();
            for (key, value) in &batch.puts {
                kv.insert(key.clone(), value.clone());
            }
            Ok(CommitOutcome::Committed)
        }
    }

    /// The `get_many` helper answers by position from the double's own `get`: an absent key
    /// is `None` in its place and a key asked twice is answered twice. A request over the
    /// seam's cap is refused with the seam's own error, as a backend refuses it.
    #[test]
    fn the_get_many_helper_is_positional_and_keeps_the_cap() {
        let store = Double::seeded(&[b"p:a", b"p:c"], wyrd_traits::SCAN_CAP);
        let present = Some(Bytes::from_static(b"v"));

        let asked: [&[u8]; 4] = [b"p:c", b"p:b", b"p:a", b"p:c"];
        assert_eq!(
            pollster::block_on(crate::test_double_get_many(&store, &asked)).unwrap(),
            vec![present.clone(), None, present.clone(), present]
        );
        assert!(pollster::block_on(crate::test_double_get_many(&store, &[]))
            .unwrap()
            .is_empty());

        let over: Vec<&[u8]> = vec![b"p:a"; wyrd_traits::GET_MANY_CAP + 1];
        let refused = pollster::block_on(crate::test_double_get_many(&store, &over)).unwrap_err();
        assert_eq!(
            refused.downcast_ref::<wyrd_traits::GetManyCapExceeded>(),
            Some(&wyrd_traits::GetManyCapExceeded {
                asked: wyrd_traits::GET_MANY_CAP + 1,
                cap: wyrd_traits::GET_MANY_CAP,
            })
        );
    }

    fn double() -> Double {
        Double::seeded(&[b"p:1", b"p:2", b"p:3", b"p:4", b"q:1", b"o:9"], SCAN_CAP)
    }

    fn keys(page: &[(Vec<u8>, Bytes)]) -> Vec<Vec<u8>> {
        page.iter().map(|(key, _)| key.clone()).collect()
    }

    #[test]
    fn a_page_is_byte_ordered_prefix_scoped_and_bounded() {
        let (page, next) = block_on(test_double_scan_page(&double(), b"p:", None, 3)).unwrap();
        assert_eq!(
            keys(&page),
            vec![b"p:1".to_vec(), b"p:2".to_vec(), b"p:3".to_vec()],
            "byte order out of an unordered `scan`, and nothing from `o:`/`q:`"
        );
        assert_eq!(
            next,
            Some(b"p:3".to_vec()),
            "a full page carries the last key returned"
        );
    }

    #[test]
    fn the_cursor_is_exclusive() {
        let (page, next) =
            block_on(test_double_scan_page(&double(), b"p:", Some(b"p:2"), 8)).unwrap();
        assert_eq!(
            keys(&page),
            vec![b"p:3".to_vec(), b"p:4".to_vec()],
            "the cursor key itself must never come back — an inclusive cursor \
             re-yields the boundary key on every lap and the walk never ends"
        );
        assert_eq!(next, None, "a short page has exhausted the prefix");
        // A cursor that is not a stored key resumes from the next key after it.
        let (page, _) =
            block_on(test_double_scan_page(&double(), b"p:", Some(b"p:25"), 8)).unwrap();
        assert_eq!(keys(&page), vec![b"p:3".to_vec(), b"p:4".to_vec()]);
    }

    #[test]
    fn a_cursor_below_the_prefix_starts_the_page_at_the_prefix() {
        // Not an empty page: that would report a prefix whose every key is still
        // there as exhausted (`wyrd_traits::page_start`).
        for below in [&b"o:"[..], &b"o:9"[..], &b"p"[..], &b""[..]] {
            let (page, _) =
                block_on(test_double_scan_page(&double(), b"p:", Some(below), 8)).unwrap();
            assert_eq!(
                keys(&page),
                vec![
                    b"p:1".to_vec(),
                    b"p:2".to_vec(),
                    b"p:3".to_vec(),
                    b"p:4".to_vec()
                ],
                "cursor {below:?} lies below the prefix, so the page starts at the prefix"
            );
        }
    }

    #[test]
    fn a_cursor_past_the_prefix_is_an_empty_terminal_page() {
        // The other degenerate cursor, and the opposite answer: past the prefix's
        // exclusive end nothing under it can follow, so the page is empty AND
        // terminal — never a cursor that would make the caller lap forever, and
        // never a key from the neighbouring `q:` prefix.
        for past in [&b"p;"[..], &b"q"[..], &b"q:1"[..], &b"\xff"[..]] {
            let (page, next) =
                block_on(test_double_scan_page(&double(), b"p:", Some(past), 8)).unwrap();
            assert!(
                page.is_empty() && next.is_none(),
                "cursor {past:?} lies past the `p:` range, so the page is empty and \
                 terminal; got {:?} / next {next:?}",
                keys(&page)
            );
        }
    }

    #[test]
    fn a_walk_returns_every_key_once_and_terminates() {
        let store = double();
        let mut seen: Vec<Vec<u8>> = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        for _ in 0..8 {
            let (page, next) =
                block_on(test_double_scan_page(&store, b"p:", after.as_deref(), 2)).unwrap();
            assert!(page.len() <= 2);
            seen.extend(keys(&page));
            match next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        assert_eq!(
            seen,
            vec![
                b"p:1".to_vec(),
                b"p:2".to_vec(),
                b"p:3".to_vec(),
                b"p:4".to_vec()
            ],
            "every key exactly once, in byte order, and the walk ended"
        );
    }

    #[test]
    fn an_empty_page_is_terminal_and_a_zero_bound_is_refused() {
        let (page, next) =
            block_on(test_double_scan_page(&double(), b"p:", Some(b"p:99"), 4)).unwrap();
        assert!(
            page.is_empty() && next.is_none(),
            "a cursor past the last key is an exhausted, terminal page — an empty page \
             carrying a cursor is a non-terminal answer with no progress"
        );
        let err = block_on(test_double_scan_page(&double(), b"p:", None, 0))
            .expect_err("a page bound of zero must be refused, not answered");
        assert!(
            err.downcast_ref::<ZeroPageLimit>().is_some(),
            "and refused with the seam's own type; got: {err}"
        );
    }

    #[test]
    fn it_inherits_the_scan_cap_and_says_so() {
        // The property that makes this a TEST-double body and not a backend one: past
        // the store's cap the underlying `scan` fails loud and the page fails with it,
        // which is exactly the failure `MetadataStore::scan_page` exists to escape.
        // A backend answering this way would be a `scan()`-backed shim (#508's
        // rejected 4th attempt).
        let store = Double::seeded(&[b"p:1", b"p:2", b"p:3"], 2);
        let err = block_on(test_double_scan_page(&store, b"p:", None, 1))
            .expect_err("the underlying over-cap `scan` fails loud, and so does this");
        assert_eq!(
            err.downcast_ref::<ScanCapExceeded>().map(|e| e.cap),
            Some(2),
            "the cap breach surfaces as the seam's typed error; got: {err}"
        );
    }
}
