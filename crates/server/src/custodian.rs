//! The **deployable `wyrd custodian` role** — the runnable process that turns the M3
//! library maintenance plane into a running durability signal (observability floor,
//! proposal 0010 §"Scope boundary" item 2; the keystone the day-one signal rides on).
//!
//! M3 shipped the custodian's loops (`wyrd_custodian::reconcile_step`,
//! `reconstruction`, …) and, extracted at M4, the backend-agnostic telemetry seam
//! ([`wyrd_telemetry::DurabilityTelemetry`]) as **libraries**. Nothing bound them into a
//! deployable process: the custodian was a `dst`-only dependency, the server ran no
//! custodian loop (`cli.rs` "The CLI runs no custodian sweep"), and the durability
//! metrics a pass emits reached no export surface unless a caller wired one by hand. That
//! is the sim-only gap 0010 names — the day-one signal ("kill a D server → the
//! under-replicated count rises, then returns to zero") was only ever observed through a
//! bespoke test capture, never the real Prometheus/OTLP surface a deployment scrapes.
//!
//! [`CustodianService`] is the wiring that closes it, in the one crate that may know
//! concretes (ADR-0010): it **owns** the shared telemetry handle (proposal 0010 item 1,
//! installed at role entry) and runs the fenced [`reconcile_step`] control point with
//! that handle's `tracing`→OpenTelemetry metrics bridge installed as the dispatch for the
//! pass (item 2), so every durability-plane metric the loops emit lands in *this role's*
//! provider and is observable through its export surface
//! ([`DurabilityTelemetry::gather_prometheus`] / OTLP). The `wyrd custodian` subcommand
//! (`cli.rs`) constructs one from operator flags, chooses the export backend by
//! [`ExporterConfig`](wyrd_telemetry::ExporterConfig) (no backend hardcoded, ADR-0012),
//! and drives [`Self::run_reconstruction_until`] until Ctrl-C.
//!
//! It installs the bridge **scoped** (per pass, via [`WithSubscriber`]) rather than as a
//! global default, and building the dispatch once at construction and cloning it per pass
//! (`Dispatch` is `Arc`-backed) means every pass records into the same instruments, so one
//! callsite-interest registration covers the role's lifetime. The scoping is what lets the
//! durability tests each own an isolated provider to read back in-process; a single global
//! provider could not.
//!
//! Because a scoped dispatch **replaces** the global default for the future it wraps, the
//! role's dispatch must carry the log layers too — otherwise the loops' non-metric events
//! (the reconstruction audit lines, the malformed-placement NEEDS-HUMAN warning) would
//! still reach no sink even with a global subscriber installed, which is exactly the gap
//! this file used to document. [`CustodianService::with_logging`] therefore composes
//! `EnvFilter` + `fmt` + [`DurabilityTelemetry::metrics_layer`] into one dispatch, and the
//! `wyrd custodian` role uses it (#527). [`CustodianService::new`] stays **metrics-only**:
//! it is the library/test constructor, and a test that reads a metric back has no use for
//! a formatter writing to the harness's stderr.
//!
//! ## Surviving a killed D-server (the day-one fault) — the honest scope
//!
//! The reconstruction plane classifies an *unreachable / timed-out* fetch as **transient**
//! and propagates it (it must not silently convert a reachable-but-flaky fragment into a
//! re-placement, `reconstruction.rs`). Two mechanisms keep the deployable role alive on
//! the day-one kill without depending on that classification changing:
//!
//! 1. the role derives its **live fleet by probing reachability every pass**
//!    ([`live_reconstruction_view`]): a server that fails its health probe is dropped, so
//!    the reconstruction plane reads *around* it (its fragments resolve as missing and are
//!    rebuilt from the ≥ k survivors). A server that was already down when the role started is
//!    treated the same way: it counts as unreachable, and every pass dials it again until it
//!    connects (`redial_absent`), so it takes part again without a restart (#562); and
//! 2. the continuous loop ([`Self::run_reconstruction_until`]) **logs-and-continues** on a
//!    per-pass [`ReconcileError::Store`] fault (a server that dies *after* the probe, a
//!    transient metadata blip), so a mid-pass death degrades the pass, not the process.
//!    Only a [`ReconcileError::Fenced`] (this custodian was superseded) stops the loop.
//!
//! The reachability probe is a **stand-in** for registration/lease-driven fleet membership:
//! the durable answer to "which D-servers are live" is the etcd-backed `Coordination`
//! discovery seam (ADR-0006) — the *other half* of 0015's deployment prerequisite, explicitly
//! out of scope for this slice (brief §"Out of scope"). Whether the probe stand-in is
//! acceptable for the first-deployment gate, or the classification seam should instead treat
//! unreachable-during-reconstruction as missing, is a recorded human/proposal decision
//! carried forward (iteration-3 §C5a) — flagged, not silently resolved here.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::{join_all, BoxFuture};
use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::prelude::*;

use crate::logging::{self, LogConfig};
use tracing_subscriber::Registry;
use wyrd_core::multipart::WALL_CLOCK_SOURCE;
use wyrd_core::placement::Topology;
use wyrd_custodian::{
    reconcile_after_restore, reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone,
    GcContext, ReaperContext, ReaperPolicy, RebalanceContext, ReconcileError, Reconciled,
    ReconstructionContext, RestoreReport, ScrubContext,
};
use wyrd_telemetry::DurabilityTelemetry;
use wyrd_traits::{BoxError, ChunkStore, DServerId, MetadataStore};

/// The reader-safe grace window the **deployed GC pass** honours: how long an orphaned
/// fragment must outlive its recorded `orphaned_at` deadline before the run loop reclaims
/// its bytes.
///
/// **Derived, not invented — a conservative FLOOR, not a proven reader-safety bound.**
/// `GcContext::grace_window_millis` is documented as coming from reader version-hold /
/// lease semantics, never a magic constant (`gc.rs:57-71`; proposal `0005:585-586`). The
/// checkout has no reader version-hold / maximum-read-duration mechanism yet, so no
/// derivation can *prove* a value reader-safe here — building that bound is a separate work
/// item this bundle does not attempt.
///
/// The system trusts TWO pending-lease timescales, not one: the CLI stamps a 60 s lease
/// ([`crate::cli::LEASE_TTL_MILLIS`]) and the production gateway a 30 s lease
/// ([`crate::DEFAULT_LEASE_TTL_MILLIS`]). The grace is never shorter than the LONGER of the
/// two, so the deployed floor is no shorter than the grace the write path already relies on
/// for either producer. Until #1098 the value WAS the longer TTL, so that held by
/// construction; the value is now `G_orphan` (below), so the build holds it instead (the two
/// asserts after this constant). Today all three are 60 s, which is also the value the
/// post-restore pass derives (`RESTORE_GRACE_WINDOW_MILLIS = LEASE_TTL_MILLIS`, `cli.rs`). The
/// exact deployed value is a measurement question for the maintainer (`0005:585-586`) — see
/// the build-notes NEEDS-HUMAN sign-off item.
///
/// NOTE: this window gates the ORPHAN input only (`gc.rs:136`). GC's expired-pending input
/// treats the lease TTL itself as its grace (`gc.rs:142-144`) — a grace that is only real
/// if the lease was stamped from a live clock, which the CLI write path's is not
/// (`cli.rs` `NOW_MILLIS = 0`). The deployed loop therefore runs that input under
/// [`ExpiredPendingPolicy::Defer`] unless the operator passes `--gc-expired-pending`
/// (attesting the backend takes no writes); arming it by default awaits the #490
/// lease-liveness work (#557).
///
/// **Its owner is `wyrd-custodian`** (#1098): this is `G_orphan`,
/// [`wyrd_custodian::gc::G_ORPHAN_MILLIS`], proposal 0016's orphan grace knob (`0016:1478-1480`),
/// read here rather than redefined, so the value the deployed pass honours is the one that
/// crate's compile-time bounds and its boundary test pin. The value is unchanged: 60 s, the
/// [`crate::cli::LEASE_TTL_MILLIS`] it was derived from before #1098.
const GC_GRACE_WINDOW_MILLIS: u64 = wyrd_custodian::gc::G_ORPHAN_MILLIS;

// The lease floor above: neither pending lease may outlive the grace. Raising either TTL past
// `G_orphan` fails the build here, instead of leaving the deployed grace shorter than a lease
// the write path relies on. The post-restore grace is the CLI TTL (`cli.rs`), so the first
// assert also keeps it no longer than this one.
#[cfg(not(madsim))]
const _: () = assert!(crate::cli::LEASE_TTL_MILLIS <= GC_GRACE_WINDOW_MILLIS);
const _: () = assert!(crate::DEFAULT_LEASE_TTL_MILLIS <= GC_GRACE_WINDOW_MILLIS);

// GC's fragment-less sweep deletes a mark once it is older than the late-write deadline `D`
// (`wyrd_custodian::gc::LATE_WRITE_DEADLINE_MILLIS`), and proposal 0016 requires that deadline to
// sit STRICTLY inside the orphan grace, `G_orphan > W_repoint + W_write + δ_clock`
// (`0016:1386-1388`), and a fragment's write deadline too, `G_orphan > W_write + δ_clock`
// (`0016:1478`): a fragment written as late as its writer may write it then lands while its
// mark's grace is still running, so no reclaim removes evidence a late write needs.
// `wyrd-custodian` holds both against `G_orphan`; they are held again here, against the grace this
// deployed pass honours, so a pass that stopped reading `G_orphan` could not retune past either.
const _: () = assert!(wyrd_custodian::gc::LATE_WRITE_DEADLINE_MILLIS < GC_GRACE_WINDOW_MILLIS);
const _: () = assert!(
    wyrd_custodian::gc::W_WRITE_MILLIS + wyrd_custodian::gc::DELTA_CLOCK_MILLIS
        < GC_GRACE_WINDOW_MILLIS
);

/// The staged-write window `ReconstructionContext::staged_write_window_millis` feeds
/// [`wyrd_custodian::reconstruction`]'s staged re-place: each destination write it sends carries
/// the deadline `pre-mark stamp + this window`, which the D server enforces (#814). Reuses GC's
/// own `W_write` ([`wyrd_custodian::gc::W_WRITE_MILLIS`]) rather than a second definition —
/// proposal 0016 requires `G_orphan > W_repoint + W_write + δ_clock` (`0016:1348`), and #800's
/// late-write deadline is already held against [`GC_GRACE_WINDOW_MILLIS`] above; a second
/// `W_write` constant here could drift from the one the sweep actually honours.
const STAGED_WRITE_WINDOW_MILLIS: u64 = wyrd_custodian::gc::W_WRITE_MILLIS;

/// The run loop's **one** time source, in both shapes its readers take: the `now_millis` each
/// pass is handed, and [`ReconstructionContext::clock`] (ADR-0009, ADR-0024 — every clock read
/// that decides one lifecycle's correctness shares a single source). It **owns** the caller's
/// clock closure, so the loop has no other way to read time and the seam cannot drift onto a
/// second source: a caller that drives the loop from a logical clock (the day-one tests' fixed
/// `|| 500`) gets that same logical clock behind the seam, and the deployed role's wall clock
/// (`cli.rs` `wall_clock_millis`) is the wall clock on both.
///
/// Each read calls the closure once, exactly as the bare `clock()` calls it replaces did, so the
/// seam moves between two reads inside one pass the way the closure does. A snapshot taken once
/// per pass would not: the staged re-place stamps its pre-mark and checks its `W_repoint` gate
/// through the seam, and a snapshot would age neither while the pass ran, however long it took.
struct LoopClock<F>(std::sync::Mutex<F>);

impl<F: FnMut() -> u64> LoopClock<F> {
    fn new(clock: F) -> Self {
        Self(std::sync::Mutex::new(clock))
    }

    /// The closure's next reading.
    fn now_millis(&self) -> u64 {
        // A poisoned lock only means an earlier read panicked; the closure holds no invariant
        // a panic could leave half-updated, so keep reading it.
        let mut clock = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (*clock)()
    }
}

impl<F: FnMut() -> u64 + Send> wyrd_testkit::Clock for LoopClock<F> {
    fn now_millis(&self) -> u64 {
        LoopClock::now_millis(self)
    }
}

/// A configured D-server the role was told to maintain over: its stable [`DServerId`],
/// its opaque failure-domain label, and the connected [`ChunkStore`] client. The role
/// probes each one's reachability every pass ([`live_reconstruction_view`]) and hands the
/// reconstruction plane only the live subset.
///
/// The `id` and `failure_domain` are what the reconstruction placement selector keys on.
/// They are the D-server's **own registered identity** — supplied by the operator to match
/// each D-server's `--id` / `--failure-domain` (the day-one runbook pins them), NOT
/// fabricated positionally from the `--endpoints` order. Deriving them automatically from
/// each D-server's registration record awaits the cross-process discovery seam (the
/// out-of-scope etcd `Coordination`); until then the operator supplies the real topology
/// rather than the role inventing one (iteration-3 rejection: "don't invent topology").
///
/// The store is held by **owned** [`Arc`], not a borrow, so the fleet is a self-contained
/// owned value a [`DServerConnector`] can *return* (production wires a real gRPC client; a
/// test injects an in-memory fake) — [`connect_fleet`] assembles it, and it can be moved
/// into and driven by the run loop without the whole assembly having to live inside
/// `cmd_custodian` (iteration-5 BLOCKING #2b: introduce an owned fleet type).
#[derive(Clone)]
pub struct ConfiguredDServer {
    /// The D-server's stable id (the placement vector keys fragments by this).
    pub id: DServerId,
    /// The D-server's failure-domain label (distinct domains keep a chunk survivable).
    pub failure_domain: String,
    /// The connected store client the role reads/re-places fragments through.
    pub store: Arc<dyn ChunkStore>,
}

/// The seam that turns a D-server **endpoint** into a connected [`ChunkStore`] client — the
/// one concrete-transport call `connect_fleet` makes, abstracted behind a trait so the fleet
/// assembly is coverable headlessly (iteration-5 BLOCKING #2a). Production wires a real gRPC
/// dial ([`crate::cli`]'s `GrpcDServerConnector`, `GrpcChunkStore::connect_with_timeout`); a
/// test injects a fake that returns in-memory stores and can return `Err` for one endpoint to
/// exercise the start-degraded path (BLOCKING #3) without a network.
#[async_trait]
pub trait DServerConnector {
    /// Dial `endpoint`, returning the connected store or a transport error. A returned `Err`
    /// is a peer that is down now. [`connect_fleet`] starts around it (it does not abort fleet
    /// assembly), and the run loop dials it again next pass (`redial_absent`).
    async fn connect(
        &self,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<Arc<dyn ChunkStore>, BoxError>;
}

/// A configured D server that no dial has reached since the role started: [`connect_fleet`]
/// could not connect to it, and no pass has yet. It is still part of the fleet the operator
/// configured, so the run loop counts it as unreachable and dials it again every pass until it
/// connects (`redial_absent`). A dial still under way when a pass stops waiting for it is kept for
/// the next one, never doubled.
pub struct AbsentDServer<'a> {
    id: DServerId,
    failure_domain: String,
    endpoint: String,
    connector: &'a (dyn DServerConnector + Sync),
    timeout: Duration,
    /// The dial the last wait left unfinished, if it did ([`Self::dial`]).
    unfinished: Option<BoxFuture<'a, Result<Arc<dyn ChunkStore>, BoxError>>>,
}

impl AbsentDServer<'_> {
    /// Dial the server, and wait for at most the connect timeout. The timeout is held here as well
    /// as handed to the connector, because the gRPC client's own covers the TCP connect only: the
    /// lookup of the server's name can outlast it.
    ///
    /// A dial that is not over by then is **kept**, and the next pass goes on waiting for it instead
    /// of beginning another. That does two things. A server whose name takes longer to look up than
    /// the timeout still connects, some passes later. And no server ever has more than one lookup
    /// running: nothing can cancel one, and each holds a thread of the runtime until it ends, so one
    /// more every pass would in the end leave no thread to look up the name of a server that is up.
    ///
    /// A kept dial that then fails says that the server was down some time ago, not that it is down
    /// now, so the server is dialed afresh in what is left of the same wait.
    async fn dial(&mut self) -> Result<ConfiguredDServer, BoxError> {
        let (connector, timeout) = (self.connector, self.timeout);
        let dial = async {
            loop {
                let kept = self.unfinished.is_some();
                let dial = self.unfinished.get_or_insert_with(|| {
                    let endpoint = self.endpoint.clone();
                    Box::pin(async move { connector.connect(&endpoint, timeout).await })
                });
                let answer = dial.await;
                self.unfinished = None;
                if answer.is_ok() || !kept {
                    return answer;
                }
            }
        };
        let store = tokio::time::timeout(timeout, dial)
            .await
            .map_err(|_| format!("no connection within {timeout:?}"))??;
        Ok(ConfiguredDServer {
            id: self.id,
            failure_domain: self.failure_domain.clone(),
            store,
        })
    }
}

/// Dial every absent D server again, or go on with the dial it still has under way
/// ([`AbsentDServer`]), **all at once**, and move each that connects into `configured`. The dials
/// share one connect timeout, so however many servers are absent, they hold a pass up for about
/// that long at most.
///
/// Dialing is all this does. Whether a server that connected answers is settled by the probe every
/// connected server gets each pass ([`live_reconstruction_view`]).
async fn redial_absent(
    configured: &mut Vec<ConfiguredDServer>,
    absent: &mut Vec<AbsentDServer<'_>>,
) {
    let dials = join_all(absent.iter_mut().map(AbsentDServer::dial)).await;
    for (server, dial) in std::mem::take(absent).into_iter().zip(dials) {
        match dial {
            Ok(connected) => {
                eprintln!(
                    "wyrd custodian: D server `{}` connected after being down at startup",
                    server.endpoint
                );
                configured.push(connected);
            }
            Err(e) => {
                eprintln!(
                    "wyrd custodian: D server `{}` still unreachable ({e}); trying again next \
                     pass",
                    server.endpoint
                );
                absent.push(server);
            }
        }
    }
}

/// Assemble the configured D-server fleet from the operator's `endpoints` / `ids` /
/// `domains`, dialing each through the injected `connector` — the single testable place the
/// custodian's fleet is built (iteration-5 BLOCKING #2c: `require_aligned_topology` + the
/// dial loop + the `id`/`failure_domain` mapping in one function, not inlined in
/// `cmd_custodian`).
///
/// **Topology is never fabricated:** `require` rejects any missing / mismatched `ids` /
/// `domains` (the caller passes [`crate::cli`]'s `require_aligned_topology`), so a rebuilt
/// fragment can never be re-placed onto a survivor's real failure domain (iteration-4
/// rejection).
///
/// **Start-degraded (iteration-5 BLOCKING #3):** a peer that is *unreachable at startup* — a
/// D-server killed before or during the very day-one incident the custodian exists to repair
/// (architecture §7.4 step 4) — must NOT abort the whole role. Its `connect` `Err` is logged
/// and the role starts on the reachable subset and repairs *around* the down peer, exactly as
/// `live_reconstruction_view` reads around a peer that dies mid-run. Returning the reachable
/// subset (rather than propagating the first `Err`) is what makes a custodian *started or
/// restarted during* the incident come up and repair, instead of exiting on the fault it is
/// meant to fix.
///
/// **No configured server is forgotten (#562):** every endpoint comes back in exactly one of the
/// two lists, the servers that connected or the servers that did not. The caller hands both to
/// the run loop ([`CustodianService::run_reconstruction_until`]), which counts the second as
/// unreachable and dials them again every pass, so a server that was down here takes part once it
/// answers, without a restart. A server not reached within `timeout`, the lookup of its name
/// included, counts as down here, and the loop goes on with its dial.
pub async fn connect_fleet<'a, R>(
    connector: &'a (dyn DServerConnector + Sync),
    endpoints: &[String],
    ids: &[u64],
    domains: &[String],
    timeout: Duration,
    require: R,
) -> Result<(Vec<ConfiguredDServer>, Vec<AbsentDServer<'a>>), BoxError>
where
    R: FnOnce(usize, &[u64], &[String]) -> Result<(), BoxError>,
{
    require(endpoints.len(), ids, domains)?;
    let mut configured = Vec::with_capacity(endpoints.len());
    let mut absent = Vec::new();
    for (i, endpoint) in endpoints.iter().enumerate() {
        let mut server = AbsentDServer {
            id: ids[i] as DServerId,
            failure_domain: domains[i].clone(),
            endpoint: endpoint.clone(),
            connector,
            timeout,
            unfinished: None,
        };
        match server.dial().await {
            Ok(connected) => configured.push(connected),
            // Start-degraded: a startup-unreachable peer is read around, not fatal.
            Err(e) => {
                eprintln!(
                    "wyrd custodian: D server `{endpoint}` unreachable at startup ({e}); \
                     starting degraded and repairing around it"
                );
                absent.push(server);
            }
        }
    }
    Ok((configured, absent))
}

/// Probe every configured D-server and return the **reachable** subset as the reconstruction
/// view — the `(fleet, topology, unreachable)` a [`ReconstructionContext`] reads over. The
/// third element is the set of configured servers that FAILED the probe this pass: their
/// placed fragments are *transiently* unavailable, so [`ReconstructionContext::unreachable`]
/// lets `assess` distinguish "unreachable right now" from "fragments confirmed gone" and NOT
/// raise a false data-loss alarm on a below-`k` shortfall a transient outage alone explains
/// (iteration-7 MUST-FIX).
///
/// This is the wiring that makes the deployable role SURVIVE the architecture §7.4 day-one
/// step-4 fault (kill a D-server), driving the *same* production path the binary runs (the
/// fleet is built from every configured endpoint, **including** the one that dies — the
/// kill is handled here, at the role boundary, not by curating it out of the input). A
/// killed / unreachable gRPC D-server answers its health probe with a transport error;
/// were it left in the fleet, the first `get_fragment` the reconstruction assessment issues
/// against it would raise a transient fault that `reconstruction::assess` propagates,
/// unwinding the whole pass. Dropping unreachable servers here lets the reconstruction plane
/// read *around* the loss (the dropped server's fragments resolve as missing and are rebuilt
/// from the ≥ k survivors) so the role keeps running.
///
/// A server that answers its probe at all — `Healthy`, `Degraded`, or even `Unhealthy` —
/// stays in the fleet: it is reachable, so its per-fragment faults are the
/// permanent-vs-transient concern `assess` already handles. Only an *unreachable* server is
/// the fatal case, and only it is dropped. The topology is built from the same live subset,
/// so a rebuilt fragment is never re-placed onto a domain that just went dark. The
/// topology also uses each server's operator-supplied `failure_domain`, so a rebuilt
/// fragment respects the real cross-domain distinctness, not a fabricated one.
pub async fn live_reconstruction_view(
    configured: &[ConfiguredDServer],
) -> (Vec<(DServerId, &dyn ChunkStore)>, Topology, Vec<DServerId>) {
    let mut fleet = Vec::with_capacity(configured.len());
    let mut topology = Topology::default();
    let mut unreachable = Vec::new();
    for d in configured {
        // Reachable at all (any `Ok(Health)`) → keep; unreachable (`Err`) → drop and read
        // around. `health()` is the same readiness signal proposal 0010 item 7's probe
        // reflects, reused here so "is this server serving?" has one answer.
        if d.store.health().await.is_ok() {
            fleet.push((d.id, d.store.as_ref()));
            topology.register(d.id, d.failure_domain.clone());
        } else {
            // Dropped as unreachable THIS pass. Its placed fragments are transiently
            // unavailable — NOT confirmed lost — so the reconstruction plane must not raise
            // the high-severity data-loss alarm on a below-`k` shortfall this server alone
            // explains (iteration-7 MUST-FIX). The set is handed to the pass so `assess` can
            // tell "unreachable right now" apart from "fragments confirmed gone".
            unreachable.push(d.id);
        }
    }
    (fleet, topology, unreachable)
}

/// The fleet a looping custodian role runs over, when it has one (#625): the D servers a dial has
/// reached, those none has reached yet (a pass that connects one moves it to the first list,
/// `redial_absent`), the number the operator wired (GC's whole-fleet gate compares the live fleet
/// with it), and GC's expired-pending policy — the inputs
/// [`CustodianService::run_reconstruction_until`] documents. The role's interval driver takes
/// `None` for a role with no `--endpoints`, and then runs only the multipart reaper's step.
struct FleetPlane<'a> {
    configured: Vec<ConfiguredDServer>,
    absent: Vec<AbsentDServer<'a>>,
    operator_fleet_size: usize,
    expired_pending: ExpiredPendingPolicy,
}

/// A running custodian role: it owns the durability-plane [`DurabilityTelemetry`] handle
/// and drives the fenced reconciliation loop with that handle's metrics bridge installed,
/// so the durability metrics a pass emits are captured by this role's provider and
/// observable through its export surface. This is the wiring proposal 0010 items 1–2
/// deliver — the library maintenance plane made a *runnable process* that installs the
/// telemetry seam at entry and runs the leader-elected loop through it.
pub struct CustodianService {
    telemetry: DurabilityTelemetry,
    /// The role's `tracing` dispatch, built **once** over this role's telemetry provider,
    /// so every pass records into the same instruments (and one callsite-interest
    /// registration covers the whole role's lifetime). Cheap to clone (an `Arc`);
    /// installed scoped per pass, never as a global default.
    dispatch: Dispatch,
}

impl CustodianService {
    /// Wire a role over `telemetry` — the shared telemetry handle installed at role entry
    /// (proposal 0010 item 1). The handle's export surface(s) were chosen by the caller's
    /// [`ExporterConfig`](wyrd_telemetry::ExporterConfig) (no backend hardcoded here,
    /// ADR-0012); this role only routes the loops' emission into it.
    pub fn new(telemetry: DurabilityTelemetry) -> Self {
        let dispatch = Dispatch::new(Registry::default().with(telemetry.metrics_layer()));
        Self {
            telemetry,
            dispatch,
        }
    }

    /// Wire a role over `telemetry` **and** the operational log sink (#527) — the
    /// constructor the deployable `wyrd custodian` binary uses.
    ///
    /// [`Self::new`] gives a metrics-only dispatch, which is right for a test that reads a
    /// metric back but wrong for a running role: a scoped dispatch replaces the global
    /// default for the pass it wraps, so with a metrics-only dispatch the loops' audit
    /// lines — `emit_data_loss`'s *"DATA IS LOST; NEEDS-HUMAN"* among them — would be
    /// swallowed inside every pass even though the process has a global subscriber. This
    /// constructor composes the log layers into the same dispatch, so a pass emits both.
    pub fn with_logging(telemetry: DurabilityTelemetry, log: &LogConfig) -> Self {
        Self::with_logging_to(telemetry, log, std::io::stderr)
    }

    /// [`Self::with_logging`] over an arbitrary writer. The writer is a seam so a test can
    /// assert *what the role actually emits* — the only way to prove the audit lines reach
    /// a sink rather than trusting that they do.
    pub fn with_logging_to<W>(telemetry: DurabilityTelemetry, log: &LogConfig, writer: W) -> Self
    where
        W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + Send + Sync + 'static,
    {
        let dispatch = logging::dispatch(log, writer, telemetry.metrics_layer());
        Self {
            telemetry,
            dispatch,
        }
    }

    /// This role's durability-plane telemetry handle — the read-back / export surface a
    /// scrape endpoint exposes, and the in-process
    /// [`DurabilityTelemetry::gather_prometheus`] the day-one signal is asserted through.
    pub fn telemetry(&self) -> &DurabilityTelemetry {
        &self.telemetry
    }

    /// Run **one** fenced reconciliation pass with this role's telemetry bridge installed
    /// as the `tracing` dispatch for the pass (proposal 0010 item 2). It delegates to the
    /// real [`reconcile_step`] fenced control point — the *same* code path the M3 property
    /// campaign drives, never a parallel entry (the anti-#141 guard) — and adds only the
    /// telemetry wiring, so the durability metrics the loops emit
    /// (`reconstruction_under_replicated`, queue depth, …) are captured by
    /// [`Self::telemetry`] and observable through its export surface.
    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_pass(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        gc: Option<&GcContext<'_>>,
        scrub: Option<&ScrubContext<'_>>,
        reconstruction: Option<&ReconstructionContext<'_>>,
        rebalance: Option<&RebalanceContext<'_>>,
        reaper: Option<&ReaperContext<'_>>,
        now_millis: u64,
    ) -> Result<Reconciled, ReconcileError> {
        reconcile_step(
            zone,
            custodian,
            gc,
            scrub,
            reconstruction,
            rebalance,
            reaper,
            now_millis,
        )
        .with_subscriber(self.dispatch.clone())
        .await
    }

    /// One **post-restore reconciliation** pass over the configured fleet (#551) — the
    /// operator command run after a metadata restore, before any gateway is re-enabled.
    ///
    /// A restore rewinds the metadata while the D servers stay at "now", and `gc` reclaims a
    /// fragment only on EVIDENCE of an elapsed grace deadline — an `orphan:` record or an
    /// expired `pending:` lease — both of which lived in the metadata the restore erased. So
    /// post-restore strays are unreferenced *and* evidence-free, and GC keeps them forever.
    /// This pass supplies the missing evidence, and reports the chunks whose bytes were
    /// already reclaimed before the restore resurrected their maps.
    ///
    /// Runs through the role's dispatch, so its audit lines — the per-fragment marks and the
    /// `DANGLING` operator signal above all — land on the same telemetry surface as the loops.
    ///
    /// **Marks; never deletes.** GC does the reclaiming, on its own grace window, later.
    pub async fn reconcile_after_restore_pass(
        &self,
        meta: &dyn MetadataStore,
        configured: &[ConfiguredDServer],
        grace_window_millis: u64,
        now_millis: u64,
    ) -> Result<RestoreReport, BoxError> {
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = configured
            .iter()
            .map(|d| (d.id, d.store.as_ref()))
            .collect();
        let gc = GcContext {
            meta,
            fleet: &fleet,
            grace_window_millis,
            // Inert here — the restore pass MARKS and never reclaims (it reads only
            // `meta`/`fleet`), so no expired-pending sweep can arm through it. `Defer` is
            // the honest value for an operator-facing entry.
            expired_pending: ExpiredPendingPolicy::Defer,
            // Inert here too: the restore pass writes no observed mark.
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        let report = reconcile_after_restore(&gc, now_millis)
            .with_subscriber(self.dispatch.clone())
            .await?;
        Ok(report)
    }

    /// **One multipart reaper pass** over `meta` — the operator one-shot `wyrd custodian
    /// --reap-abandoned-uploads` (#625), and the one pass the ordinary role runs before it fails
    /// on a fleet none of whose servers was reachable at startup: exactly one fenced
    /// [`Self::reaper_pass`] with no fleet, so [`reconcile_step`] runs the reaper and then the
    /// retirement leg **record-only** — the same pass the deployed loop dispatches, through the
    /// same fenced control point (the anti-#141 rule), minus the loops that need a fleet (scrub,
    /// reconstruction, GC). It needs no `--endpoints`: nothing here lists or touches a D server,
    /// and the drain retires nothing by chunk id without one.
    ///
    /// `clock` is the deployment wall clock the gateway stamps sessions from, read through one
    /// `LoopClock` for both the judgment and the drain's marks (ADR-0009).
    pub async fn reap_abandoned_uploads_once<Clock>(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        meta: &dyn MetadataStore,
        clock: Clock,
    ) -> Result<Reconciled, ReconcileError>
    where
        Clock: FnMut() -> u64 + Send,
    {
        let clock = LoopClock::new(clock);
        let policy = ReaperPolicy::default();
        self.reaper_pass(zone, custodian, meta, &clock, &policy, None)
            .await
    }

    /// **The reaper's interval step** — the one dispatch of the multipart reaper that every shape
    /// of the custodian role runs (#625; 0016 `:234-268`: the actor that drives an abandoned
    /// upload out exists wherever the custodian role runs). One fenced [`Self::reconcile_pass`]
    /// carrying the reaper and, when the caller has a fleet, its `reconstruction` input:
    ///
    /// * the fleet loop ([`Self::run_reconstruction_until`]) hands its reconstruction context, so
    ///   the retirement leg after the reaper sees the live fleet and the operator's fleet size
    ///   (its by-chunk-id retirement keeps its own whole-fleet gate). It runs on whatever part of
    ///   the fleet is reachable, never behind GC's whole-fleet gate;
    /// * a role with no fleet — no `--endpoints` ([`Self::run_reaper_until`]), none reachable at
    ///   startup, or the operator one-shot ([`Self::reap_abandoned_uploads_once`]) — hands `None`,
    ///   so `reconcile_step` runs the retirement leg **record-only**.
    ///
    /// `clock` is the caller's one `LoopClock`: the reaper's judgment, the drain's marks and the
    /// pass's `now_millis` all read it (ADR-0009). It is the deployment wall clock the gateway
    /// stamps sessions from, so the reaper's `clock_source` is `wall`.
    async fn reaper_pass<F>(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        meta: &dyn MetadataStore,
        clock: &LoopClock<F>,
        policy: &ReaperPolicy,
        reconstruction: Option<&ReconstructionContext<'_>>,
    ) -> Result<Reconciled, ReconcileError>
    where
        F: FnMut() -> u64 + Send,
    {
        let reaper = ReaperContext {
            meta,
            clock,
            clock_source: WALL_CLOCK_SOURCE,
            policy,
        };
        self.reconcile_pass(
            zone,
            custodian,
            None,
            None,
            reconstruction,
            None,
            Some(&reaper),
            clock.now_millis(),
        )
        .await
    }

    /// The run loop of the custodian role started with **no `--endpoints`** (#625): the role's one
    /// interval driver ([`Self::run_until`]) with no fleet, so each interval is the multipart
    /// reaper's step alone ([`Self::reaper_pass`]), record-only, until `shutdown`. The reaper
    /// reads and writes metadata alone, so a role with no fleet still has this work; before it
    /// that role exited at once, and an upload whose client walked away kept its records and its
    /// admission slot for good. Nothing here probes, scrubs, reconstructs or collects.
    pub async fn run_reaper_until<Fut, Clock>(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        meta: &dyn MetadataStore,
        interval: Duration,
        clock: Clock,
        shutdown: Fut,
    ) -> Result<(), ReconcileError>
    where
        Fut: Future<Output = ()>,
        Clock: FnMut() -> u64 + Send,
    {
        self.run_until(zone, custodian, meta, None, interval, clock, shutdown)
            .await
    }

    /// The deployable **reconstruction run loop** — the spine the `wyrd custodian` binary
    /// drives over a configured D-server fleet. Each pass:
    ///
    /// 1. dials every `absent` D server again, all at once, and takes in each that connects
    ///    (`redial_absent`), then derives the LIVE reconstruction view
    ///    ([`live_reconstruction_view`]) — dropping any D-server that fails its reachability
    ///    probe, so a killed server is read *around* rather than crashing the pass. A server still
    ///    absent counts as unreachable with those, so every configured server is either in use or
    ///    unreachable in every pass, whatever its state was at startup (#562);
    /// 2. runs up to three fenced [`Self::reconcile_pass`] calls — first a **best-effort
    ///    scrub** of the live fleet to DERIVE this store's repair obligations from the committed
    ///    (gateway-written) placement ([`wyrd_custodian::scrub`] enqueues any referenced
    ///    fragment it finds absent/corrupt), then a **reconstruction** pass that assesses and
    ///    repairs those obligations (the durability metrics land on this role's export
    ///    surface). Scrub's enqueue is persisted to the shared store, so the separate
    ///    reconstruction pass still drains it in the same interval. Deriving the obligations
    ///    here is what closes the write→durability loop: without the scrub half the loop would
    ///    only drain obligations some *other* producer enqueued, so a custodian opened over
    ///    the store a gateway wrote would compute NO repair work from the placement — the
    ///    "empty store sees zero repair" symptom (#455). Finally, when the loop can see the
    ///    **WHOLE operator-configured fleet** this pass — every one of the `operator_fleet_size`
    ///    endpoints the operator wired, connected AND reachable — a **garbage-collection** pass
    ///    ([`wyrd_custodian::gc`]) reclaims the bytes of fragments a delete/overwrite orphaned
    ///    once their recorded reader-safe grace deadline elapsed. GC is the ONLY collector of
    ///    those bytes, so without this pass every delete/overwrite leaks its displaced fragments
    ///    forever (#554). GC is DEFERRED whenever ANY configured server is missing from the live
    ///    view — whether no dial has reached it yet (`connect_fleet` starts DEGRADED around a
    ///    startup-unreachable peer, so `configured` itself can be short of the operator fleet)
    ///    or it dropped its reachability probe this pass: GC's expired-pending input retires
    ///    CHUNK-WIDE evidence, so sweeping a partial fleet could retire the sole record for a
    ///    fragment a missing server still holds and strand it forever once that server returns.
    ///    The gate is therefore `live_fleet.len() == operator_fleet_size` (not merely
    ///    `unreachable.is_empty()`, which only sees servers that dropped AFTER a successful
    ///    connect — the #554-iteration-2 startup-partial hazard). Deferring preserves
    ///    every orphan/pending record for a later whole-fleet pass, so a skipped server's garbage
    ///    is reaped once the fleet is whole and "skipped" is never mistaken for "collected". That
    ///    pass comes without a restart, whether the missing server dropped out mid-run or was down
    ///    when the role started: step 1 takes it back in once it answers.
    ///
    ///    TRADE-OFF (maintainer-visible, #554 §6): this gate is conservative in the pause
    ///    direction — ANY single configured D-server that is unreachable OR decommissioned but
    ///    still listed in `--endpoints` pauses ALL reclamation, fleet-wide, for as long as it is
    ///    absent. That is deliberate: a false "collected" is a permanent, silent byte leak,
    ///    whereas a paused reclaim is recovered in full on the next whole-fleet pass. Relaxing it
    ///    to reclaim orphans over the reachable subset needs GC to preserve pending evidence
    ///    per-server (the routed-back lease-liveness / #490 work), which this bundle does not do;
    /// 3. **survives** a per-pass store fault — a [`ReconcileError::Store`] (a server that
    ///    died *after* the probe, a transient metadata blip) is logged to stderr and the loop
    ///    continues. Crucially, a scrub-pass fault is isolated from reconstruction: it is
    ///    logged and reconstruction still drains the backlog, so one reachable-but-flaky
    ///    node/object cannot stall ALL repair every interval (Codex #461). Only a
    ///    [`ReconcileError::Fenced`] (this custodian was superseded — a newer term holds the
    ///    zone) stops the loop, since continuing would be an unfenced actor.
    ///
    /// This is the production wiring the day-one runbook exercises: kill a D-server, watch
    /// the under-replicated gauge rise then return to zero, through a role that does not
    /// exit on the kill. `now_millis` is advanced by the caller's wall `clock`, which is also
    /// the clock the reconstruction pass's `ReconstructionContext::clock` reads (`LoopClock`).
    ///
    /// `configured` and `absent` are the two lists [`connect_fleet`] returns: the D servers it
    /// reached, and those it did not.
    ///
    /// `operator_fleet_size` is the number of D-server endpoints the OPERATOR wired
    /// (`--endpoints`), which the caller must pass separately from `configured`: `connect_fleet`
    /// starts degraded and may hand this loop a `configured` slice SHORTER than the operator
    /// fleet (a peer down at startup is in `absent`), and only GC needs to know the difference —
    /// it gates on seeing every operator endpoint, exactly as the #551 restore pass refuses a
    /// partial fleet (`cli.rs:961-975`). The reconstruction/scrub passes are unaffected (they
    /// read around any absent peer, by design).
    ///
    /// `expired_pending` is GC's policy for its expired-lease input
    /// ([`ExpiredPendingPolicy`]): the deployed default is `Defer`, because a lease the CLI
    /// stamped from its fixed logical clock reads as expired against this loop's wall clock
    /// while the write is still in flight — reclaiming on it deletes a mid-flight fan-out and
    /// lets the writer commit over missing bytes (#557). `Reclaim` is armed only by the
    /// operator's explicit `--gc-expired-pending` attestation (no writers on this backend)
    /// until the #490 lease-liveness work makes every stamp live. Orphan reclamation — the
    /// #554 headline — is unaffected either way.
    ///
    /// The loop is the role's one interval driver ([`Self::run_until`]), the same one the role
    /// with no `--endpoints` runs ([`Self::run_reaper_until`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn run_reconstruction_until<Fut, Clock>(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        meta: &dyn MetadataStore,
        configured: &[ConfiguredDServer],
        absent: Vec<AbsentDServer<'_>>,
        operator_fleet_size: usize,
        expired_pending: ExpiredPendingPolicy,
        interval: Duration,
        clock: Clock,
        shutdown: Fut,
    ) -> Result<(), ReconcileError>
    where
        Fut: Future<Output = ()>,
        Clock: FnMut() -> u64 + Send,
    {
        let plane = FleetPlane {
            configured: configured.to_vec(),
            absent,
            operator_fleet_size,
            expired_pending,
        };
        self.run_until(
            zone,
            custodian,
            meta,
            Some(plane),
            interval,
            clock,
            shutdown,
        )
        .await
    }

    /// **The custodian role's one interval driver** (#625): every looping shape of `wyrd
    /// custodian` runs it, and the multipart reaper runs in every interval it drives, whatever the
    /// fleet (0016 `:234-268`: the actor that drives an abandoned upload out exists wherever the
    /// custodian role runs).
    ///
    /// * **With a fleet** ([`Self::run_reconstruction_until`]): the passes that doc lists — scrub,
    ///   reconstruction with the reaper's step ([`Self::reaper_pass`]) riding it, then GC behind
    ///   its whole-fleet gate. The reaper runs on whatever part of the fleet is reachable.
    /// * **With none** ([`Self::run_reaper_until`]): the reaper's step alone, record-only.
    ///
    /// The first interval runs at once and each later one `interval` after the one before it
    /// ended. `shutdown` is polled once before the first pass, and then only between two
    /// intervals, never during one: a pass, once started, runs to its end, and a stop requested
    /// while it runs — the first pass included — ends the loop once that pass is done. The poll
    /// before the first pass is what registers a stop that registers itself on its first poll, as
    /// `tokio::signal::ctrl_c()`, the role's stop, does: polled only after the first pass, it
    /// left SIGINT at its default action through that pass, and a Ctrl-C then killed the process
    /// mid-pass. Between two intervals the stop is looked at before the interval's timer, so a
    /// stop that is ready when the timer falls due — raised as the loop's wait ran out, or under
    /// an `interval` of zero — ends the loop there, and no further pass starts. What bounds a
    /// pass is the work it may do — the reaper's and the drain's per-pass budgets — one connect
    /// timeout for the dials of every absent D server together, and, on TiKV and FoundationDB,
    /// each store call's own operation deadline in the adapter; on redb each call is a synchronous
    /// local-disk call. A [`ReconcileError::Store`] degrades one interval
    /// and is logged; a [`ReconcileError::Fenced`] (a newer term holds the zone) stops the loop.
    #[allow(clippy::too_many_arguments)]
    async fn run_until<Fut, Clock>(
        &self,
        zone: &FencedZone,
        custodian: &Custodian,
        meta: &dyn MetadataStore,
        mut plane: Option<FleetPlane<'_>>,
        interval: Duration,
        clock: Clock,
        shutdown: Fut,
    ) -> Result<(), ReconcileError>
    where
        Fut: Future<Output = ()>,
        Clock: FnMut() -> u64 + Send,
    {
        tokio::pin!(shutdown);
        // Armed before the first pass. This poll registers whatever the stop waits on — the
        // role's `ctrl_c()` installs its SIGINT handler here — so a stop raised during the first
        // pass is held until that pass ends, as during any later one, instead of finding SIGINT
        // still at its default action, which kills the process mid-pass. A stop already requested
        // at this poll is honoured after the first pass; a finished future is never polled again.
        let stop_requested = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(shutdown.as_mut().poll(cx).is_ready())
        })
        .await;
        // The caller's clock, moved into the one `LoopClock` every pass reads: each pass's
        // `now_millis` below and `ReconstructionContext::clock` are two views of this one source,
        // never a wall clock beside a logical one. The staged re-place reads the context's field
        // (#814): its pre-mark stamps, its `W_repoint` gate and the mark it leaves on a vacated
        // position.
        let clock = LoopClock::new(clock);
        // The multipart reaper's windows and profile: the defaults, with no CLI flag (#625). Its
        // tombstone input — `W_tombstone`, judged per session on this loop's clock under the
        // reaper's `clock_source` — is the one the retirement leg reads below.
        let policy = ReaperPolicy::default();
        let mut first_interval = true;
        loop {
            // The loop's one wait, for both shapes: between two intervals, never inside one. The
            // runtime's timer only paces the passes; no judgment reads it (ADR-0009).
            if !first_interval {
                if stop_requested {
                    return Ok(());
                }
                // `biased`, the stop first: when the stop and the timer are both ready at one
                // poll — a Ctrl-C that landed as the interval ran out — the stop wins, every
                // time. Unbiased, `select!` picks between two ready branches at random, and
                // would start another pass after a stop it could already see about half the time.
                tokio::select! {
                    biased;
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(interval) => {}
                }
            }
            first_interval = false;
            let Some(&mut FleetPlane {
                ref mut configured,
                ref mut absent,
                operator_fleet_size,
                expired_pending,
            }) = plane.as_mut()
            else {
                // No fleet: the reaper's step alone. `None` for the reconstruction input makes
                // `reconcile_step` run the retirement leg record-only, from the reaper's own
                // store, clock and tombstone input.
                match self
                    .reaper_pass(zone, custodian, meta, &clock, &policy, None)
                    .await
                {
                    // A hold or a refused profile check is named on the audit seam by the pass.
                    Ok(_) => {}
                    Err(e @ ReconcileError::Fenced(_)) => return Err(e),
                    Err(ReconcileError::Store(e)) => {
                        eprintln!(
                            "wyrd custodian: multipart reaper pass failed (retrying next \
                             interval): {e}"
                        );
                    }
                }
                continue;
            };
            redial_absent(configured, absent).await;
            let (fleet, topology, mut unreachable) = live_reconstruction_view(configured).await;
            // A server no dial has reached yet is as unreachable this pass as one that failed its
            // probe. Left out, its fragments would count as confirmed gone, and a chunk short only
            // because of it would be reported as lost data (#562).
            unreachable.extend(absent.iter().map(|server| server.id));
            // DERIVE this pass's repair obligations from the committed (gateway-written)
            // placement rather than only draining ones some other producer already enqueued.
            // The scrub loop walks every referenced fragment on the live fleet and enqueues
            // any it finds absent or corrupt ([`wyrd_custodian::scrub`]), so the SAME pass's
            // reconstruction then assesses and repairs them. This is the write→repair join
            // the deployable role needs: the placement a gateway PUT records over the cluster
            // store is exactly what scrub reads to compute that object's repair obligations —
            // ONE placement contract shared by the write path and the repair scan. Without it
            // the reconstruction plane would run over an EMPTY queue on a store nothing else
            // scrubbed, and a custodian opened over the store a gateway wrote would see zero
            // repair work (the "empty store" symptom, #455). Scrub runs over the LIVE
            // (reachable) fleet — a wholly-unreachable peer is dropped by the reachability
            // probe and read *around* by reconstruction, unchanged — so a transient scrub
            // fault degrades ONLY scrub (logged below), never reconstruction or the process.
            let scrub_ctx = ScrubContext {
                meta,
                fleet: &fleet,
            };
            let ctx = ReconstructionContext {
                meta,
                fleet: &fleet,
                topology: &topology,
                // The servers unreachable this pass: `assess` treats their placed fragments as
                // transiently unavailable, not confirmed lost (no false data-loss).
                unreachable: &unreachable,
                clock: &clock,
                staged_write_window_millis: STAGED_WRITE_WINDOW_MILLIS,
                // The retirement leg retires an untrusted multipart record by chunk id only when
                // `fleet.len()` equals this — the gate GC's pass below holds, for the reason it
                // states: chunk-wide evidence taken from a partial fleet strands what a missing
                // server holds.
                operator_fleet_size,
                // Routed through the reaper's policy, where `W_tombstone` is: a `Completed`
                // multipart session keeps its record and its admission slot until its own stamp is
                // that old on this loop's clock and nothing is owed for it. One stamped under
                // another clock keeps them until an operator expires it.
                tombstone: policy.tombstone(),
            };
            // Scrub and reconstruction run as TWO passes, not one. `reconcile_step` short-
            // circuits on the first loop's error (scrub's `?`), so a combined pass would let a
            // transient scrub fault — a reachable node erroring on a single `get_fragment` —
            // abort before reconstruction runs, stalling the ENTIRE repair backlog every
            // interval until a full scrub succeeds (Codex #461). Scrub enqueues into the shared
            // store, which persists, so a separate reconstruction pass still drains this pass's
            // enqueues (same-interval drain preserved). Scrub therefore runs BEST-EFFORT: its
            // store fault is logged and reconstruction proceeds; a superseded term still stops.
            match self
                .reconcile_pass(
                    zone,
                    custodian,
                    None,
                    Some(&scrub_ctx),
                    None,
                    None,
                    None,
                    clock.now_millis(),
                )
                .await
            {
                Ok(_) => {}
                Err(e @ ReconcileError::Fenced(_)) => return Err(e),
                Err(ReconcileError::Store(e)) => {
                    eprintln!(
                        "wyrd custodian: scrub pass degraded (repair backlog still drained): {e}"
                    );
                }
            }
            // Reconstruction pass — drains the shared repair queue (what scrub just enqueued
            // plus any prior backlog), independent of a scrub blip — then the reaper and the
            // retirement leg: the reaper's interval step ([`Self::reaper_pass`]), the one this
            // loop runs alone with no fleet, here handed this pass's reconstruction context. It
            // fences abandoned and over-age `Open` sessions and the same step's retirement leg
            // drains them, on whatever part of the fleet is reachable — never behind the GC gate
            // below. Its judgment reads the loop's one clock, the source `ctx.clock` and every
            // pass's `now_millis` read (ADR-0009), stamped `wall`.
            match self
                .reaper_pass(zone, custodian, meta, &clock, &policy, Some(&ctx))
                .await
            {
                Ok(_) => {}
                // A superseded term must stop reconciling — it is fenced from committing
                // anyway, but it should not keep burning passes as a zombie.
                Err(e @ ReconcileError::Fenced(_)) => return Err(e),
                // A transient store fault (a server that died after the probe, a metadata
                // blip) degrades the pass, not the process: log and try again next tick.
                Err(ReconcileError::Store(e)) => {
                    eprintln!(
                        "wyrd custodian: reconstruction pass failed (retrying next interval): {e}"
                    );
                }
            }
            // GARBAGE-COLLECTION pass — reclaim the bytes of fragments a delete
            // (`metadata::unlink`) or overwrite left unreferenced, once their recorded
            // reader-safe grace deadline has elapsed. GC is the ONLY collector of those bytes;
            // the write path deliberately marks-not-deletes so a reader inside the grace window
            // is never torn (`metadata.rs:350-368`). Without this pass the deployed role never
            // reclaims anything and every delete/overwrite leaks its displaced bytes forever
            // (#554).
            //
            // FLEET-VIEW SAFETY (#554 iteration-1 C3/C5/T3 + iteration-2 startup-partial
            // correction): GC runs ONLY when the loop can see the WHOLE operator-configured fleet
            // this pass — `fleet.len() == operator_fleet_size`. GC's expired-pending input retires
            // CHUNK-WIDE evidence — it deletes the `pending:` ledger entry for every chunk it
            // swept a copy of (`gc.rs:155-167`) — so sweeping a PARTIAL fleet could retire the
            // sole evidence for a fragment a MISSING server still holds, stranding it forever once
            // that server returns.
            //
            // The gate is `fleet.len() == operator_fleet_size`, NOT the probe's own `unreachable`
            // being empty. The latter (iteration-2's gate) is defeated at STARTUP: `connect_fleet`
            // starts degraded around a peer that is unreachable when the custodian boots, so
            // `configured` can be short of the operator fleet and
            // `live_reconstruction_view(configured)` then returns an empty `unreachable` — a GC
            // pass would retire chunk-wide `pending:` evidence for a fragment the server that never
            // connected still holds, the exact permanent leak the GC deferral exists to prevent
            // (iteration-2 rejection). Gating on the operator fleet size closes BOTH holes at once:
            // a server no dial has reached yet (in `absent`, not in `configured`) and a
            // runtime-unreachable server (dropped this pass) both make `fleet.len()` fall short.
            // Since `fleet ⊆ configured` and `configured.len() ≤ operator_fleet_size`,
            // `fleet.len() == operator_fleet_size` holds IFF every operator endpoint is connected
            // AND reachable this pass. This mirrors the #551 restore pass, which refuses a partial
            // fleet by comparing `configured.len()` against the operator endpoint count
            // (`cli.rs:961-975`).
            //
            // Deferring preserves every orphan/pending record untouched, so a missing server's
            // garbage is reaped on a later whole-fleet pass and "skipped" is never mistaken for
            // "collected". Conservative in the pause direction (see the run-loop doc trade-off):
            // any single absent/decommissioned-but-configured server pauses ALL reclamation until
            // the fleet is whole, but a paused reclaim is fully recovered whereas a false
            // "collected" is a permanent silent leak. The pause ends by itself once the server
            // answers, even one that was down at startup: every pass dials those again.
            //
            // A DISTINCT fenced pass, not folded into scrub/reconstruction: `reconcile_step`
            // runs GC FIRST within a combined pass and short-circuits on the first `?`, so
            // folding GC in would let a GC store fault suppress scrub/reconstruction for the
            // interval and be mislabelled — the fault-isolation rule that split scrub from
            // reconstruction (Codex #461). Isolated here, a GC store fault degrades ONLY GC.
            //
            // Ordered LAST, after reconstruction committed any placement rewrite: the passes run
            // sequentially (no concurrency) and GC gates every reclaim on the freshly-committed
            // reference set (`gc::referenced_fragments` never reclaims a referenced fragment), so
            // it can neither race nor reclaim a fragment reconstruction just re-placed. The grace
            // window is `G_orphan` ([`GC_GRACE_WINDOW_MILLIS`]) — never a magic constant — held
            // at compile time to be no shorter than either pending-lease TTL; the CLI's TTL is
            // also the post-restore pass's grace (`cli.rs`).
            if fleet.len() == operator_fleet_size {
                let gc_ctx = GcContext {
                    meta,
                    fleet: &fleet,
                    grace_window_millis: GC_GRACE_WINDOW_MILLIS,
                    // `Defer` unless the operator armed `--gc-expired-pending`: "expired" is
                    // untrustworthy while any producer stamps logical-clock leases (#557).
                    expired_pending,
                    // The loop's one clock again, read by the pass itself after it has read
                    // its window of the orphan ledger: the stamp of the observed marks it
                    // writes (#1100). The same source as the pass's `now_millis` below, which
                    // ages those marks on a later pass (ADR-0009).
                    observation_clock: Some(&clock),
                    // One profile with the reaper's, so the two checks of `mpuctl` agree.
                    profile: policy.profile,
                };
                match self
                    .reconcile_pass(
                        zone,
                        custodian,
                        Some(&gc_ctx),
                        None,
                        None,
                        None,
                        None,
                        clock.now_millis(),
                    )
                    .await
                {
                    Ok(_) => {}
                    // A superseded term must stop reconciling — continuing would be an
                    // unfenced actor.
                    Err(e @ ReconcileError::Fenced(_)) => return Err(e),
                    // A transient store fault degrades ONLY this GC pass (scrub and
                    // reconstruction already ran): log and retry the reclaim next interval.
                    Err(ReconcileError::Store(e)) => {
                        eprintln!(
                            "wyrd custodian: gc pass degraded (bytes reclaimed next interval): {e}"
                        );
                    }
                }
            } else {
                // Defer GC: the loop cannot see the whole operator fleet this pass (a server is
                // unreachable now, or no dial has reached it yet), so sweeping could retire
                // chunk-wide pending evidence for a fragment a missing server still holds. All
                // evidence is preserved for the next whole-fleet pass.
                eprintln!(
                    "wyrd custodian: gc pass deferred ({} of {} operator-configured d-server(s) \
                     visible; evidence preserved, reclaimed on a later whole-fleet pass)",
                    fleet.len(),
                    operator_fleet_size,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The run loop's two kinds of clock read take turns on ONE sequence: a pass's `now_millis`
    /// and a read through the `wyrd_testkit::Clock` seam `ReconstructionContext::clock` holds
    /// each take the caller closure's next value. A second source behind the seam (a wall clock
    /// beside a logical closure), or a reading cached once per pass, breaks the sequence at the
    /// seam read.
    #[test]
    fn the_pass_clock_and_the_seam_read_one_source() {
        let mut now = 500u64;
        let clock = LoopClock::new(move || {
            now += 1;
            now
        });
        let seam: &(dyn wyrd_testkit::Clock + Sync) = &clock;
        assert_eq!(clock.now_millis(), 501, "a pass's `now_millis`");
        assert_eq!(
            seam.now_millis(),
            502,
            "the seam reads the same closure, next"
        );
        assert_eq!(
            clock.now_millis(),
            503,
            "and the next pass reads on from there"
        );
    }

    /// Answers a dial as its endpoint says. None of them is held to the timeout it is given: a name
    /// lookup is not, since the gRPC client's connect timeout does not cover it.
    struct Scripted {
        store: Arc<dyn ChunkStore>,
        /// The endpoint of every dial begun, in order.
        begun: std::sync::Mutex<Vec<String>>,
    }

    impl Scripted {
        fn begun(&self, endpoint: &str) -> usize {
            let begun = self.begun.lock().unwrap();
            begun.iter().filter(|dialed| *dialed == endpoint).count()
        }
    }

    #[async_trait]
    impl DServerConnector for Scripted {
        async fn connect(
            &self,
            endpoint: &str,
            _timeout: Duration,
        ) -> Result<Arc<dyn ChunkStore>, BoxError> {
            self.begun.lock().unwrap().push(endpoint.to_owned());
            match endpoint {
                "up" => {}
                "never" => std::future::pending().await,
                "slow" => tokio::time::sleep(Duration::from_secs(5)).await,
                // Down when the first dial reaches it, and up by the second.
                "back" if self.begun(endpoint) == 1 => {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    return Err("refused".into());
                }
                "back" => {}
                _ => return Err("refused".into()),
            }
            Ok(Arc::clone(&self.store))
        }
    }

    /// Three passes over five absent servers, with a timeout of two seconds. Each pass waits for all
    /// of them together for that long at most, and each server stays in exactly one list. A dial
    /// that outlasts the wait goes on in the next pass and is the only one its server has, so one
    /// that takes five seconds connects, and one that never ends costs one dial and not one a pass.
    #[tokio::test(start_paused = true)]
    async fn a_dial_outlasting_its_pass_goes_on_in_the_next_and_no_server_is_forgotten() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = wyrd_chunkstore_fs::FsChunkStore::open(dir.path()).expect("open");
        let connector = Scripted {
            store: Arc::new(store),
            begun: Default::default(),
        };
        let timeout = Duration::from_secs(2);
        let mut configured = Vec::new();
        let mut absent: Vec<AbsentDServer<'_>> = (1..)
            .zip(["never", "up", "slow", "back", "down"])
            .map(|(id, endpoint)| AbsentDServer {
                id,
                failure_domain: format!("domain-{id}"),
                endpoint: endpoint.to_owned(),
                connector: &connector,
                timeout,
                unfinished: None,
            })
            .collect();
        for (connected, left) in [
            (vec![2], vec![1, 3, 4, 5]),
            // The first dial of 4 fails a second into this pass, and the next one connects.
            (vec![2, 4], vec![1, 3, 5]),
            (vec![2, 4, 3], vec![1, 5]),
        ] {
            let started = tokio::time::Instant::now();
            // Without a limit here, dials that no longer end would hang the test instead of failing.
            tokio::time::timeout(10 * timeout, redial_absent(&mut configured, &mut absent))
                .await
                .expect("a pass's dials are given up in time");
            assert_eq!(started.elapsed().as_secs(), 2, "one timeout for them all");
            let in_use: Vec<DServerId> = configured.iter().map(|server| server.id).collect();
            let still: Vec<DServerId> = absent.iter().map(|server| server.id).collect();
            assert_eq!((in_use, still), (connected, left));
        }
        assert!(
            configured
                .iter()
                .all(|server| server.failure_domain == format!("domain-{}", server.id)),
            "each in its own failure domain"
        );
        let begun = ["never", "up", "slow", "back", "down"].map(|server| connector.begun(server));
        assert_eq!(begun, [1, 1, 1, 2, 3], "only a dial that ended is followed");
    }
}
