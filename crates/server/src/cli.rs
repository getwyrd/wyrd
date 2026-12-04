//! The `wyrd` command-line frontend over M0's in-process write/read paths —
//! the M0.8 round trip turned into commands a human can run. Dev/test tooling,
//! not a network surface (M0 has none): the backends are driven directly via
//! `pollster::block_on`.
//!
//! Stream discipline: `get` writes the object's raw bytes to **stdout**, so all
//! diagnostics (errors, usage, summaries with no payload) go to **stderr** and a
//! redirect like `wyrd get k > out.bin` is never corrupted. The structured log
//! subscriber ([`crate::logging`], proposal 0010 items 1 + 3) is installed at [`run`]
//! for every role and writes to **stderr**, honouring that same discipline. It lifts the
//! M0 "no logging crate" deferral (ADR-0012): before it, every `tracing` event the
//! workspace emitted — including the custodian's `action = "data-loss"` audit line —
//! reached no sink at all (#527).

use std::collections::HashMap;
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pollster::block_on;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_chunkstore_grpc::{FanoutChunkStore, GrpcChunkStore};
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::EcScheme;
use wyrd_core::multipart::abort::{operator_abort, OperatorAbortOutcome};
use wyrd_core::multipart::expire::{operator_expire, OperatorExpireOutcome};
use wyrd_core::multipart::{FenceGeneration, UploadId};
use wyrd_core::{read, write};
use wyrd_custodian::{Custodian, ExpiredPendingPolicy, FencedZone, Reconciled};
use wyrd_metadata_redb::{NoExistingStore, RedbMetadataStore};
use wyrd_telemetry::{DurabilityTelemetry, ExporterConfig};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, MetadataStore, PlacementChunkStore, WriteBatch,
};

use crate::custodian::{connect_fleet, ConfiguredDServer, CustodianService, DServerConnector};
use crate::dserver::{self, DServer};
use crate::logging::{self, LogConfig};
use crate::{Gateway, DEFAULT_DURABILITY};
use wyrd_custodian::restore::{SessionUnsettled, UnsettledSession};
use wyrd_custodian::RestoreReport;
use wyrd_gateway_s3 as s3;

/// Default endpoint the `d-server` role binds and advertises.
const DEFAULT_DSERVER_BIND: &str = "127.0.0.1:50051";
/// Default listen address for the `s3` gateway role. `0.0.0.0:8080` mirrors the
/// blueprint's `--s3-listen 0.0.0.0:8080` (m4-first-deployment-blueprint:620-623).
const DEFAULT_S3_LISTEN: &str = "0.0.0.0:8080";
/// Default SigV4 region the `s3` role expects in a credential scope.
const DEFAULT_S3_REGION: &str = "us-east-1";
/// Default D-server registration lease lifetime, and how often it is renewed —
/// renew well within the TTL so a missed tick does not drop the registration.
const DEFAULT_DSERVER_LEASE_TTL_SECS: u64 = 30;
const DEFAULT_DSERVER_RENEW_SECS: u64 = 10;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Every object key binds under the root inode (a flat namespace at M0).
const ROOT: u64 = 0;
/// The persisted, monotonic inode-id allocator, so `put` and `get` (separate
/// processes) agree on ids across invocations.
const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";
const DEFAULT_DATA_DIR: &str = "wyrd-data";
const DEFAULT_CHUNK_SIZE: usize = 1 << 20;
// `wyrd put` itself runs no custodian sweep, so its OWN lease expiry is moot once the
// commit releases the pending ledger, and a fixed logical time keeps `put` runs
// reproducible. CAVEAT (#554): this is no longer true once a DEPLOYED custodian shares
// the same metadata backend. Stamped at logical zero, an in-flight `wyrd put`'s pending
// lease (`lease_expiry = NOW_MILLIS + LEASE_TTL_MILLIS = 60_000`) reads as ALREADY
// EXPIRED against the deployed custodian's wall clock, so a wall-clocked GC pass would
// treat the still-in-flight write's fan-out as collectable garbage. That is why the
// deployed GC pass runs its expired-pending input under `ExpiredPendingPolicy::Defer`
// unless the operator arms `--gc-expired-pending` (see [`cmd_custodian`]) — the GATE that
// keeps this stamp from becoming data loss until the lease-liveness gap is CLOSED (a CLI
// wall-clock stamp, gateway lease renewal, or a commit-time lease-liveness check — the
// cross-cutting #490 design space; the default-arming follow-up is #557).
const NOW_MILLIS: u64 = 0;
pub(crate) const LEASE_TTL_MILLIS: u64 = 60_000;

/// The reader-safe grace window the post-restore pass (#551) stamps onto the fragments it
/// marks: how long a marked-collectable fragment must survive before GC may reclaim its bytes.
///
/// **Derived, not invented — a conservative FLOOR, not a proven reader-safety bound.**
/// `GcContext::grace_window_millis` is documented as coming from reader version-hold / lease
/// semantics — never a magic constant. The system trusts TWO pending-lease timescales, not
/// one: the CLI stamps a 60 s lease ([`LEASE_TTL_MILLIS`]) and the production gateway a 30 s
/// lease (`DEFAULT_LEASE_TTL_MILLIS`, `lib.rs:49`). This reuses the LONGER of the two, so the
/// grace is no shorter than the window GC itself already treats as sufficient for either
/// producer's crashed-write garbage. A fragment stranded by a restore is the same kind of
/// garbage on the same kind of deadline.
///
/// The deployed GC pass shares this derivation exactly ([`crate::custodian::GC_GRACE_WINDOW_MILLIS`],
/// wired by #554 — the run loop now actually reclaims). A principled bound derived from a reader
/// version-hold / maximum-read-duration mechanism is a *separate* work item: the checkout has no
/// such mechanism yet, so no value can be *proven* reader-safe here (proposal `0005:585-586` calls
/// the exact value "a measurement question" — the maintainer's call, flagged at sign-off). Until
/// that mechanism exists this is the honest floor: no shorter than the grace the write path
/// already relies on.
const RESTORE_GRACE_WINDOW_MILLIS: u64 = LEASE_TTL_MILLIS;

// Bounded retry-with-backoff for [`alloc_inode`] (proposal 0015 §"Composition,
// not refactor" item 3). Over embedded redb a conflicting commit is a sub-µs
// local retry, so the old unbounded spin was harmless; over distributed TiKV
// every attempt is a network round-trip, so the spin is a latency/load footgun.
// The retries are therefore spaced with capped exponential backoff and bounded by
// a WALL-CLOCK BUDGET rather than a fixed attempt count: the inode counter is a
// single hot key, so a normal burst of N concurrent creates serialises one-per-round
// against it, and a fixed count (say 8) would reject the (count+1)-th writer with a
// spurious "persistent conflict" though the backend is healthy (Codex P2, #427). A
// time budget instead retries a *contended* allocation until it succeeds and reserves
// the error for a backend that genuinely cannot make progress within the budget.
const ALLOC_INODE_BUDGET: Duration = Duration::from_secs(2);
const ALLOC_INODE_BASE_BACKOFF: Duration = Duration::from_millis(2);
const ALLOC_INODE_MAX_BACKOFF: Duration = Duration::from_millis(64);
// Cap the backoff-exponent shift so `1u32 << attempt` can't overflow once the loop is
// bounded by time (base 2ms << 5 == 64ms already saturates ALLOC_INODE_MAX_BACKOFF).
const ALLOC_INODE_MAX_SHIFT: u32 = 5;

/// The metadata backend `server` composes behind the unchanged `MetadataStore`
/// seam, chosen by configuration (proposal 0015 §"Backend selection in `server`",
/// §"Suggested PR sequence" slice 4). This is the composition change M4 exists to
/// demonstrate: selecting a backend is "pass a different concrete", not a refactor
/// of any consumer (ADR-0008/0016).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataBackend {
    /// Embedded redb — the dev / single-binary default, carrying no production
    /// durability promise (ADR-0014). Always available.
    Redb,
    /// Distributed TiKV — the production backend (ADR-0008). Compiled only under
    /// the OFF-by-default `tikv` feature, which forwards to `metadata-tikv`'s own
    /// `tikv` feature, so the default build never pulls the `tikv-client` tree.
    #[cfg(feature = "tikv")]
    Tikv,
    /// Distributed FoundationDB — the production backend (ADR-0042, superseding
    /// ADR-0008). Compiled only under the OFF-by-default `fdb` feature, which
    /// forwards to `metadata-fdb`'s own `fdb` feature, so the default build never
    /// links `libfdb_c`.
    #[cfg(feature = "fdb")]
    Fdb,
}

impl MetadataBackend {
    /// Select the backend from a config value (the `--metadata-backend` flag or the
    /// `WYRD_METADATA_BACKEND` env var). Absent ⇒ the redb dev default (ADR-0014).
    /// `tikv` / `fdb` are only accepted when the binary was built with the matching
    /// `--features`.
    pub fn from_config(value: Option<&str>) -> Result<Self, BoxError> {
        match value {
            None | Some("redb") => Ok(Self::Redb),
            #[cfg(feature = "tikv")]
            Some("tikv") => Ok(Self::Tikv),
            #[cfg(not(feature = "tikv"))]
            Some("tikv") => Err(
                "metadata backend `tikv` requires building `wyrd` with `--features tikv`".into(),
            ),
            #[cfg(feature = "fdb")]
            Some("fdb") => Ok(Self::Fdb),
            #[cfg(not(feature = "fdb"))]
            Some("fdb") => {
                Err("metadata backend `fdb` requires building `wyrd` with `--features fdb`".into())
            }
            Some(other) => Err(format!(
                "unknown metadata backend `{other}` (expected `redb`, `tikv`, or `fdb`)"
            )
            .into()),
        }
    }

    /// The `--metadata-backend` value that selects this backend: [`Self::from_config`]'s inverse.
    fn flag_value(self) -> &'static str {
        match self {
            Self::Redb => "redb",
            #[cfg(feature = "tikv")]
            Self::Tikv => "tikv",
            #[cfg(feature = "fdb")]
            Self::Fdb => "fdb",
        }
    }
}

/// Resolve the metadata backend from config: the `--metadata-backend` flag wins,
/// else the `WYRD_METADATA_BACKEND` env var, else the redb dev default.
/// The health probe's DEFAULT bind when `--health-bind` is not given: `--bind`'s own
/// interface at the stable probe port ([`dserver::DEFAULT_HEALTH_BIND`]'s port). The
/// probe must be reachable from wherever data clients reach the server — a container
/// binding data on `0.0.0.0` with a loopback-only probe reads connection-refused to
/// every Docker port-forward / k8s gRPC probe / external LB (Codex P1 on #587) — while
/// a loopback data bind keeps a loopback probe, so the derivation never exposes an
/// interface the operator did not already choose. Pure; unit-tested below.
fn default_health_bind(data_bind: SocketAddr) -> SocketAddr {
    match data_bind {
        SocketAddr::V4(v4) => {
            SocketAddr::new((*v4.ip()).into(), dserver::DEFAULT_HEALTH_BIND.port())
        }
        // Keep the V6 scope ID: for a link-local `--bind [fe80::1%2]:50051` the scope
        // IS the interface — `SocketAddr::new` from the bare `IpAddr` would derive
        // `[fe80::1]:50052`, which names no NIC and commonly fails to bind at all
        // (Codex P2 on #587).
        SocketAddr::V6(v6) => SocketAddr::V6(std::net::SocketAddrV6::new(
            *v6.ip(),
            dserver::DEFAULT_HEALTH_BIND.port(),
            v6.flowinfo(),
            v6.scope_id(),
        )),
    }
}

/// Whether two listener addresses CERTAINLY cannot coexist on one host: the same port
/// with equal IPs, or the same port where a same-family wildcard covers the other side
/// — a wildcard listener occupies its port on every interface of its family, so
/// `--bind 0.0.0.0:50051` with `--health-bind 127.0.0.1:50051` fails at the second
/// bind despite unequal addresses (Codex P2 on #587). Only mechanical certainties
/// refuse here: cross-family pairs are never a certain collision (an IPv4 wildcard
/// cannot cover an IPv6 listener, and even `[::]` vs IPv4 depends on the socket's
/// `IPV6_V6ONLY` — see [`dual_stack_overlap_risk`]). Pure; unit-tested below.
fn binds_collide(a: SocketAddr, b: SocketAddr) -> bool {
    if a.port() != b.port() {
        return false;
    }
    // Equality must keep IPv6 scope IDs: `[fe80::1%2]` and `[fe80::1%3]` are the same
    // Ipv6Addr on DIFFERENT interfaces and coexist happily — `.ip()` alone would
    // declare a false certain collision (Codex P2 on #587).
    let same_addr = match (a, b) {
        (SocketAddr::V6(x), SocketAddr::V6(y)) => x.ip() == y.ip() && x.scope_id() == y.scope_id(),
        _ => a.ip() == b.ip(),
    };
    if same_addr {
        return true;
    }
    a.is_ipv4() == b.is_ipv4() && (a.ip().is_unspecified() || b.ip().is_unspecified())
}

/// Whether a probe/data pair MAY collide depending on the host's dual-stack posture:
/// the IPv6 wildcard `[::]` against an IPv4 address on the same port. Linux binds
/// `[::]` dual-stack by default (`net.ipv6.bindv6only=0`), grabbing the IPv4 port too
/// — but `bindv6only=1` (and some platforms' defaults) keeps them separate, so this is
/// NOT a parse-time certainty either way (Codex P2 on #587, both directions). The CLI
/// warns and lets the actual bind adjudicate: on a dual-stack host the second bind
/// fails fast with the warning already on screen naming the sysctl. Pure;
/// unit-tested below.
fn dual_stack_overlap_risk(a: SocketAddr, b: SocketAddr) -> bool {
    let v6_wildcard = |addr: SocketAddr| addr.is_ipv6() && addr.ip().is_unspecified();
    a.port() == b.port() && a.is_ipv4() != b.is_ipv4() && (v6_wildcard(a) || v6_wildcard(b))
}

/// Resolve the probe bind from the optional `--health-bind` flag and the data `--bind`,
/// REFUSING what cannot work: a `:0` probe port (an OS-assigned port nothing exposes),
/// and any [`binds_collide`] overlap with the data listener — both would otherwise
/// surface long after parse, as an undiscoverable probe or a bare `EADDRINUSE` from the
/// second bind. The overlap arises legitimately — a data bind on the stable probe port
/// (`--bind 10.0.1.7:50052`, no `--health-bind`) derives the identical address (Codex
/// P2 on #587) — so the refusals name the fix. Pure; unit-tested below.
fn resolve_health_bind(
    explicit: Option<&str>,
    data_bind: SocketAddr,
) -> Result<SocketAddr, String> {
    let health_bind = match explicit {
        Some(s) => s
            .parse()
            .map_err(|e| format!("d-server: invalid --health-bind address: {e}"))?,
        None => default_health_bind(data_bind),
    };
    // Port zero would bind an OS-assigned ephemeral port that nothing exposes — the
    // startup log and `health_bind()` keep reporting `:0` while the real listener sits
    // where no supervisor can discover it. The probe exists to be a KNOWN address.
    if health_bind.port() == 0 {
        return Err(
            "d-server: --health-bind must use a concrete port, not 0: an OS-assigned \
             ephemeral probe port is exposed nowhere, so no supervisor could ever find it"
                .to_string(),
        );
    }
    if binds_collide(health_bind, data_bind) {
        return Err(format!(
            "d-server: the health probe would bind {health_bind}, which collides with --bind \
             {data_bind} (same port; a wildcard listener occupies the port on every \
             interface). The probe surface needs its own socket (it answers outside the \
             data plane's admission layers); pass --health-bind with a different port{}",
            if explicit.is_none() {
                " (the default derives --bind's interface at the stable probe port)"
            } else {
                ""
            }
        ));
    }
    if dual_stack_overlap_risk(health_bind, data_bind) {
        eprintln!(
            "d-server: WARNING: --health-bind {health_bind} and --bind {data_bind} share a \
             port across IP families with an IPv6 wildcard. On a dual-stack host (Linux \
             default, net.ipv6.bindv6only=0) the [::] listener also occupies the IPv4 \
             port, so the second bind will fail; if that happens, give the probe its own \
             port or set an explicit interface."
        );
    }
    Ok(health_bind)
}

fn resolve_backend(parsed: &ParsedArgs) -> Result<MetadataBackend, BoxError> {
    let value = match parsed.flag("metadata-backend") {
        Some(flag) => Some(flag.to_string()),
        None => std::env::var("WYRD_METADATA_BACKEND").ok(),
    };
    MetadataBackend::from_config(value.as_deref())
}

/// Connect the production TiKV metadata store from its PD endpoints
/// (`WYRD_TIKV_PD_ENDPOINTS`, comma-separated). Compiled only under the `tikv`
/// feature — the tikv selection arm is `#[cfg]`-gated out of the default build.
#[cfg(feature = "tikv")]
async fn open_tikv_meta() -> Result<wyrd_metadata_tikv::TikvMetadataStore, BoxError> {
    let raw = std::env::var("WYRD_TIKV_PD_ENDPOINTS").map_err(|_| {
        "tikv backend: set WYRD_TIKV_PD_ENDPOINTS to the PD endpoints (comma-separated)"
    })?;
    let endpoints = parse_endpoints(&raw)?;
    wyrd_metadata_tikv::TikvMetadataStore::connect(endpoints).await
}

/// Connect the production FoundationDB metadata store. Compiled only under the
/// `fdb` feature — the fdb selection arm is `#[cfg]`-gated out of the default
/// build.
///
/// Unlike [`open_tikv_meta`], there is no pre-check env lookup here: the driver's
/// own `connect()` owns cluster-file env resolution (`WYRD_FDB_CLUSTER_FILE`) and
/// deliberately falls back to `/etc/foundationdb/fdb.cluster` when it is unset
/// (`metadata-fdb/src/lib.rs:432-441`, unit-tested at `:494-498`) — a hard
/// pre-check here would contradict that contract and break a stock FDB install
/// that relies on the default cluster file. The hint below is only error *context*
/// on a failed connect, not a precondition.
///
/// `async`, **exactly like [`open_tikv_meta`]**, and for the same reason: `connect()`
/// awaits a bounded `get_client_status()` readiness probe (#441's version-skew guard,
/// `metadata-fdb/src/lib.rs:1250`), and that future needs a running reactor. Every caller
/// of this helper is already inside one — four inside `runtime.block_on(async { … })`,
/// three inside an `async fn` — so driving the probe on a runtime of its own would
/// panic with Tokio's "Cannot start a runtime from within a runtime". Await it on the
/// caller's runtime instead; the seam is the peer's, not a new one.
#[cfg(feature = "fdb")]
async fn open_fdb_meta() -> Result<wyrd_metadata_fdb::FdbMetadataStore, BoxError> {
    wyrd_metadata_fdb::FdbMetadataStore::connect()
        .await
        .map_err(|e| {
            format!("fdb backend: set WYRD_FDB_CLUSTER_FILE to the cluster file path: {e}").into()
        })
}

/// The L5 `Coordination` backend `server` composes behind the unchanged
/// `Coordination` seam, chosen by configuration (ADR-0006, proposal 0015
/// §"Deployment prerequisite", #365). Selecting it is "pass a different concrete",
/// not a refactor of any consumer (ADR-0008/0016) — the mirror of
/// [`MetadataBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinationBackend {
    /// Process-local in-memory coordination — the dev / single-binary default; a
    /// D server in a separate process is not discoverable by a separate gateway.
    Mem,
    /// etcd-backed coordination (ADR-0006): cross-process discovery, single-leader
    /// election, and fencing across machines. Compiled only under the OFF-by-default
    /// `etcd` feature, which forwards to `coordination-etcd`'s own `etcd` feature,
    /// so the default build never pulls the `etcd-client` tree.
    #[cfg(feature = "etcd")]
    Etcd,
}

impl CoordinationBackend {
    /// Select the backend from a config value (the `--coordination-backend` flag or
    /// the `WYRD_COORDINATION_BACKEND` env var). Absent ⇒ the in-memory dev default.
    /// `etcd` is only accepted when the binary was built `--features etcd`.
    pub fn from_config(value: Option<&str>) -> Result<Self, BoxError> {
        match value {
            None | Some("mem") => Ok(Self::Mem),
            #[cfg(feature = "etcd")]
            Some("etcd") => Ok(Self::Etcd),
            #[cfg(not(feature = "etcd"))]
            Some("etcd") => Err(
                "coordination backend `etcd` requires building `wyrd` with `--features etcd`"
                    .into(),
            ),
            Some(other) => Err(format!(
                "unknown coordination backend `{other}` (expected `mem` or `etcd`)"
            )
            .into()),
        }
    }
}

/// Resolve the coordination backend from config: the `--coordination-backend` flag
/// wins, else the `WYRD_COORDINATION_BACKEND` env var, else the in-memory default.
fn resolve_coordination_backend(parsed: &ParsedArgs) -> Result<CoordinationBackend, BoxError> {
    let value = match parsed.flag("coordination-backend") {
        Some(flag) => Some(flag.to_string()),
        None => std::env::var("WYRD_COORDINATION_BACKEND").ok(),
    };
    CoordinationBackend::from_config(value.as_deref())
}

/// Connect the production etcd Coordination from its endpoints
/// (`WYRD_ETCD_ENDPOINTS`, comma-separated). Compiled only under the `etcd`
/// feature — the etcd selection arm is `#[cfg]`-gated out of the default build.
#[cfg(feature = "etcd")]
async fn open_etcd_coordination() -> Result<wyrd_coordination_etcd::EtcdCoordination, BoxError> {
    let raw = std::env::var("WYRD_ETCD_ENDPOINTS").map_err(|_| {
        "etcd backend: set WYRD_ETCD_ENDPOINTS to the etcd endpoints (comma-separated)"
    })?;
    let endpoints = parse_endpoints(&raw)?;
    wyrd_coordination_etcd::EtcdCoordination::connect(&endpoints).await
}

/// Parse `args` (including argv[0]) and run the requested command, returning the
/// process exit code.
pub fn run(args: impl Iterator<Item = String>) -> ExitCode {
    let args: Vec<String> = args.skip(1).collect();
    // Install the log sink FIRST, before any role runs. `tracing` caches each callsite's
    // interest the first time it is hit, so a callsite fired before a subscriber exists can
    // latch disabled for the life of the process — installing here means every role's events
    // register against a real sink. A malformed `--log-level`/`--log-format` fails the process
    // rather than degrading it to silent, which is the whole failure mode #527 closes.
    // Flags are read generically (every subcommand's arg shape is `--flag value`), so a bad
    // subcommand-specific arg is still reported by that subcommand, not swallowed here.
    if let Err(e) = install_logging(&args) {
        eprintln!("wyrd: {e}");
        return ExitCode::from(2);
    }
    let result = match args.first().map(String::as_str) {
        Some("put") => cmd_put(&args[1..]),
        Some("get") => cmd_get(&args[1..]),
        Some("d-server") => cmd_d_server(&args[1..]),
        Some("custodian") => cmd_custodian(&args[1..]),
        Some("s3") => cmd_s3(&args[1..]),
        Some("mpu") => cmd_mpu(&args[1..]),
        Some("demo") => cmd_demo(),
        Some(other) => {
            eprintln!("wyrd: unknown command `{other}`");
            usage();
            return ExitCode::from(2);
        }
        None => {
            usage();
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(code) => code,
        Err(e) => {
            eprintln!("wyrd: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Resolve the log configuration from a subcommand's flags (`--log-level`, `--log-format`).
fn log_config(parsed: &ParsedArgs) -> Result<LogConfig, BoxError> {
    LogConfig::new(parsed.flag("log-level"), parsed.flag("log-format"))
}

/// Install the process-global log subscriber from the raw argv, before dispatch.
///
/// The only thing that can fail here is a **malformed** `--log-level` / `--log-format`, which
/// is a genuine operator error and must stop the process — running mute because of a typo is
/// the failure mode this whole feature exists to end.
///
/// Installing the subscriber itself is *infallible* ([`logging::init_global`]): finding one
/// already installed is ordinary, not a fault (a second in-process [`run`], or an embedder with
/// its own subscriber). Treating it as fatal made `run` exit 2 without dispatching the command
/// at all (#531 review).
fn install_logging(args: &[String]) -> Result<(), BoxError> {
    // The subcommand is `args[0]`; its flags follow.
    //
    // **A parse failure is NOT swallowed** (#531 review). It used to fall back to the defaults,
    // on the reasoning that "the subcommand will report it properly" — true for every role that
    // re-parses its tail, and FALSE for `demo`, which the dispatcher calls as `cmd_demo()` with
    // no args at all. So `wyrd demo --log-level` (value missing) silently installed the default
    // config and exited 0: the typo simply vanished, in the one PR whose whole point is that a
    // malformed log option fails at startup rather than degrading the process.
    //
    // Propagating is safe for every role, not just `demo`: `ParsedArgs::parse` fails on exactly
    // one thing — a `--flag` with no value — and no subcommand has a boolean flag, so that
    // invocation is malformed for all of them. It now fails here, before any role runs, with
    // the same exit code the role would have produced.
    let config = match args.len() {
        // No subcommand: still go through `new`, so a malformed `RUST_LOG` is caught on this
        // path too rather than only when a role happens to pass its flags.
        0 => LogConfig::new(None, None)?,
        _ => log_config(&ParsedArgs::parse(&args[1..])?)?,
    };
    logging::init_global(&config);
    Ok(())
}

fn usage() {
    eprintln!("usage:");
    eprintln!("  wyrd put <file> --key <name> [--data-dir DIR] [--chunk-size N] [--durability rs(k,m)|none] [--endpoints URL,URL,…] [--metadata-backend redb|tikv|fdb]");
    eprintln!("  wyrd get <key> [--out <file>] [--data-dir DIR] [--endpoints URL,URL,…] [--metadata-backend redb|tikv|fdb]");
    eprintln!("  wyrd d-server [--bind ADDR] [--health-bind ADDR] [--advertise-addr ADDR] [--data-dir DIR] [--group NAME] [--lease-ttl-secs N] [--renew-secs N] [--coordination-backend mem|etcd] [--max-concurrent-requests N] [--request-timeout-secs N] [--otlp-endpoint URL]");
    eprintln!("  wyrd custodian [--zone NAME] [--data-dir DIR] [--metadata-backend redb|tikv|fdb] [--otlp-endpoint URL] [--interval-secs N] [--connect-timeout-secs N] [--endpoints URL,URL,… --ids N,N,… --failure-domains D,D,…] [--reconcile-after-restore] [--gc-expired-pending] [--reap-abandoned-uploads]");
    eprintln!("      --reconcile-after-restore runs ONE post-restore reconciliation pass and exits (#551): after");
    eprintln!("      restoring metadata from a backup, with the writers STOPPED. It marks fragments the restore");
    eprintln!("      stranded so GC can reclaim them, and reports chunks whose bytes were already reclaimed before");
    eprintln!("      the restore resurrected their maps. It marks; it never deletes.");
    eprintln!("      --gc-expired-pending additionally lets the GC pass reclaim expired pending-lease garbage");
    eprintln!("      (a crashed write's fan-out). UNSAFE while ANY writer is running against this metadata");
    eprintln!("      backend: the CLI stamps leases from a logical clock, so an in-flight write's lease already");
    eprintln!("      reads as expired and its bytes would be swept mid-write (#557). Pass it only when you can");
    eprintln!("      attest the backend is taking no writes; without it GC still reclaims delete/overwrite orphans.");
    eprintln!("      --reap-abandoned-uploads runs ONE multipart reaper pass and exits (#625): metadata-only, needs no --endpoints; exits non-zero when a session is held, a fence's outcome is unknown or the profile check refuses.");
    eprintln!("      It is refused with --endpoints/--ids/--failure-domains or --gc-expired-pending (it would ignore them),");
    eprintln!("      and on a redb --data-dir that holds no metadata store (it creates none). Its last line names the store it ran on.");
    eprintln!("  wyrd s3 --access-key KEY --secret-key SECRET [--s3-listen ADDR] [--data-dir DIR] [--chunk-size N] [--region NAME] [--endpoints URL,URL,…] [--metadata-backend redb|tikv|fdb] [--coordination-backend mem|etcd] [--otlp-endpoint URL]");
    eprintln!(
        "  wyrd mpu abort --upload-id ID [--data-dir DIR] [--metadata-backend redb|tikv|fdb]"
    );
    eprintln!("      Fences ONE multipart upload session, Open or Completing, to Aborting with its retirement");
    eprintln!("      obligations, in one batch (FU-6): the exit for a session the reaper will not judge, such as");
    eprintln!("      one stamped under a clock it does not own. It deletes nothing: the teardown is the custodian's,");
    eprintln!("      so run the `wyrd custodian --reap-abandoned-uploads` line it prints, spelled for the same store, until");
    eprintln!("      the abort it also prints answers the upload absent; a BLOCKED pass over other uploads is no stall of it,");
    eprintln!("      but one that holds this upload needs the custodian with --endpoints/--ids/--failure-domains (whole fleet).");
    eprintln!("      Each flag at most once and with a value: exactly one --upload-id, no wildcard; --data-dir only on redb.");
    eprintln!("      A Completed (terminal) or absent session is refused, exit 1; an Aborting one is left as it is,");
    eprintln!("      exit 0. Authority is host access to the store; it moves onto the management API when that lands.");
    eprintln!(
        "  wyrd mpu expire --upload-id ID [--data-dir DIR] [--metadata-backend redb|tikv|fdb]"
    );
    eprintln!("      Authorizes the custodian to end ONE Completed multipart upload session stamped under a clock");
    eprintln!("      its reaper does not own, whose tombstone window no clock will judge (FU-6): it records the");
    eprintln!("      authorization on the session record and deletes nothing. The custodian's terminal delete then");
    eprintln!("      ends the session once its retire: obligations and staging residue are gone, so run the one-shot");
    eprintln!("      it prints until the expiry it also prints answers the upload absent. A retried Complete of that");
    eprintln!("      upload then answers NoSuchUpload. Same flags as abort, and no clock-source flag; a session not");
    eprintln!("      Completed, one under the reaper's own clock, or an absent one is refused, exit 1; one already");
    eprintln!("      authorized is left as it is, exit 0.");
    eprintln!("      When a reaper-foreign-clock alarm names a session: `wyrd mpu abort` for Open or Completing,");
    eprintln!("      `wyrd mpu expire` for Completed; an Aborting one needs neither.");
    eprintln!("  wyrd demo");
    eprintln!();
    eprintln!("  every command also accepts:");
    eprintln!("  [--log-level DIRECTIVE] [--log-format json|text]");
    eprintln!("  Structured logs go to stderr (stdout stays the payload stream). The level");
    eprintln!("  defaults to `info`, or $RUST_LOG when set; --log-level overrides both.");
    eprintln!();
    eprintln!("  --endpoints drives a local distributed cluster: fragments fan out over gRPC");
    eprintln!(
        "  to the listed D servers (metadata held locally). See README \"Run a local cluster\"."
    );
    eprintln!();
    eprintln!("  custodian: --endpoints wires the reconstruction plane over the D-server fleet.");
    eprintln!("  When --endpoints is given, --ids and --failure-domains are REQUIRED and must");
    eprintln!("  each list one entry per endpoint (matching each D-server's own --id /");
    eprintln!("  --failure-domain); the role never fabricates identity or topology from endpoint");
    eprintln!(
        "  order. Omit all three to run the leader-elected role with no reconstruction plane:"
    );
    eprintln!("  it then runs the multipart reaper alone, every --interval-secs, until Ctrl-C,");
    eprintln!("  over a metadata store that must already exist (on redb it creates none). On");
    eprintln!("  redb it holds the --data-dir store's exclusive lock for as long as it runs, so");
    eprintln!("  no other wyrd process can open that store until it stops. It is refused with");
    eprintln!(
        "  --ids, --failure-domains or --gc-expired-pending, which only a fleet uses, and with"
    );
    eprintln!("  --interval-secs 0. If none of the --endpoints is reachable at startup, the role");
    eprintln!("  runs one reaper pass (none under --reconcile-after-restore) and then fails,");
    eprintln!("  non-zero, as before.");
    eprintln!();
    eprintln!(
        "  s3: --chunk-size N sets the bytes per chunk (default 1 MiB). Accepted: {} to {}",
        crate::MIN_CHUNK_SIZE,
        crate::MAX_CHUNK_SIZE
    );
    eprintln!(
        "  ({} to {} MiB): the floor keeps a single PUT's flat chunk map inside the metadata",
        crate::MIN_CHUNK_SIZE >> 20,
        crate::MAX_CHUNK_SIZE >> 20
    );
    eprintln!("  value ceiling, the ceiling is set by the D-server gRPC message limit.");
    // The size limits the chunk size implies (#671), from the one core derivation. Multipart
    // still answers 501, so its limits are stated as future ones, not as a remedy.
    eprintln!(
        "  The chunk size c sets the object size limit: one PUT holds at most {} x c bytes",
        wyrd_core::multipart::MAX_MAP_CHUNKS
    );
    eprintln!(
        "  ({} MiB at 1 MiB, about 2.47 GiB at 16 MiB); a larger PUT is refused EntityTooLarge.",
        wyrd_core::multipart::max_single_put_bytes(1 << 20) >> 20
    );
    eprintln!(
        "  Multipart upload is not supported yet. Once it is, a part will hold up to {} x c",
        wyrd_core::multipart::MAX_PART_CHUNKS
    );
    eprintln!(
        "  bytes and an object up to {} x c in at most {} parts (about 79 GiB at 1 MiB,",
        wyrd_core::multipart::MAX_STAGED_CHUNKS,
        wyrd_core::multipart::MAX_PARTS_PER_SESSION
    );
    eprintln!("  1.23 TiB at 16 MiB). Until then, a larger --chunk-size is the way to accept");
    eprintln!("  larger objects.");
}

/// Parse a `--durability` value: `rs(k,m)` (Reed-Solomon) or `none`/`replication(1)`.
fn parse_durability(s: &str) -> Result<EcScheme, BoxError> {
    if s == "none" || s == "replication(1)" {
        return Ok(EcScheme::None);
    }
    if let Some(inner) = s.strip_prefix("rs(").and_then(|r| r.strip_suffix(')')) {
        let (k, m) = inner
            .split_once(',')
            .ok_or_else(|| format!("invalid --durability `{s}` (expected `rs(k,m)`)"))?;
        let k: u8 = k
            .trim()
            .parse()
            .map_err(|_| format!("invalid k in --durability `{s}`"))?;
        let m: u8 = m
            .trim()
            .parse()
            .map_err(|_| format!("invalid m in --durability `{s}`"))?;
        if k == 0 {
            return Err("--durability k must be at least 1".into());
        }
        return Ok(EcScheme::ReedSolomon { k, m });
    }
    Err(format!("invalid --durability `{s}` (expected `rs(k,m)` or `none`)").into())
}

/// A short human label for a scheme, for the `put` summary.
fn durability_label(scheme: EcScheme) -> String {
    match scheme {
        EcScheme::None => "none".to_string(),
        EcScheme::ReedSolomon { k, m } => format!("rs({k},{m})"),
    }
}

/// `wyrd put <file> --key <name>`: read the file and write it under `key`.
fn cmd_put(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse(args)?;
    let file = parsed
        .positional(0)
        .ok_or("put: a <file> argument is required")?;
    let key = parsed.flag("key").ok_or("put: --key <name> is required")?;
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let chunk_size = match parsed.flag("chunk-size") {
        Some(s) => s
            .parse()
            .map_err(|_| format!("put: invalid --chunk-size `{s}`"))?,
        None => DEFAULT_CHUNK_SIZE,
    };
    let durability = match parsed.flag("durability") {
        Some(s) => parse_durability(s)?,
        None => DEFAULT_DURABILITY,
    };

    let data =
        std::fs::read(file).map_err(|e| format!("put: cannot read input file `{file}`: {e}"))?;

    let backend = resolve_backend(&parsed)?;

    // Cluster client mode: fan the object's fragments out over gRPC to the
    // configured D servers, holding metadata locally under `data_dir`.
    if let Some(raw) = parsed.flag("endpoints") {
        let endpoints = parse_endpoints(raw)?;
        return cluster_put(
            backend, data_dir, &endpoints, key, &data, chunk_size, durability,
        );
    }

    // Local-disk path. The metadata backend is selected by config, and the paths
    // run on the tokio runtime the cluster paths already use — a `tokio`-bound
    // TiKV client cannot run under `pollster::block_on` (proposal 0015
    // §"Composition, not refactor" item 2).
    let chunks = open_local_chunks(data_dir)?;
    let runtime = tokio_runtime()?;
    runtime.block_on(async {
        match backend {
            MetadataBackend::Redb => {
                let meta = open_local_meta_redb(data_dir)?;
                local_store_put(&meta, &chunks, key, &data, chunk_size, durability).await
            }
            #[cfg(feature = "tikv")]
            MetadataBackend::Tikv => {
                let meta = open_tikv_meta().await?;
                local_store_put(&meta, &chunks, key, &data, chunk_size, durability).await
            }
            #[cfg(feature = "fdb")]
            MetadataBackend::Fdb => {
                let meta = open_fdb_meta().await?;
                local_store_put(&meta, &chunks, key, &data, chunk_size, durability).await
            }
        }
    })
}

/// Store an object through the local-disk path, allocating the inode from the
/// persisted `meta:next_inode` counter and driving [`write::write_new_object`].
/// Generic over `M: MetadataStore` so the redb (dev) and TiKV (prod) backends run
/// the **identical** composition — the swap is selection, not a refactor.
async fn local_store_put<M: MetadataStore>(
    meta: &M,
    chunks: &FsChunkStore,
    key: &str,
    data: &[u8],
    chunk_size: usize,
    durability: EcScheme,
) -> Result<ExitCode, BoxError> {
    let inode_id = alloc_inode(meta).await?;
    let next_id = chunk_id_minter(inode_id);
    let outcome = write::write_new_object(
        meta,
        chunks,
        ROOT,
        key,
        inode_id,
        data,
        chunk_size,
        durability,
        // Both clock reads return the CLI's fixed logical zero, so the commit-instant
        // lease check is inert ON THIS PATH BY DESIGN: the logical-zero stamp is a
        // recorded, NEEDS-HUMAN-flagged deferral (see NOW_MILLIS above) whose closure
        // (a CLI wall-clock stamp) the maintainer declined on the #554/#559 review;
        // the residual hazard is tracked (#557). The seam itself is fixed: any caller
        // with a real clock gets a real commit-instant check.
        || NOW_MILLIS,
        LEASE_TTL_MILLIS,
        next_id,
    )
    .await?;

    match outcome {
        CommitOutcome::Committed => {
            let chunks = data.len().div_ceil(chunk_size.max(1));
            println!(
                "put ok: key={key} inode={inode_id} chunks={chunks} bytes={} durability={} version=1",
                data.len(),
                durability_label(durability),
            );
            Ok(ExitCode::SUCCESS)
        }
        CommitOutcome::Conflict => {
            eprintln!("wyrd: key `{key}` already exists");
            Ok(ExitCode::FAILURE)
        }
    }
}

/// `wyrd get <key> [--out <file>]`: read the object back, to a file or stdout.
fn cmd_get(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse(args)?;
    let key = parsed
        .positional(0)
        .ok_or("get: a <key> argument is required")?;
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let out = parsed.flag("out");

    let backend = resolve_backend(&parsed)?;

    // Cluster client mode: reconstruct the object from fragments read back over
    // gRPC from the configured D servers (any-k arrive-first).
    if let Some(raw) = parsed.flag("endpoints") {
        let endpoints = parse_endpoints(raw)?;
        return cluster_get(backend, data_dir, &endpoints, key, out);
    }

    let chunks = open_local_chunks(data_dir)?;
    let runtime = tokio_runtime()?;
    runtime.block_on(async {
        match backend {
            MetadataBackend::Redb => {
                let meta = open_local_meta_redb(data_dir)?;
                local_store_get(&meta, &chunks, key, out).await
            }
            #[cfg(feature = "tikv")]
            MetadataBackend::Tikv => {
                let meta = open_tikv_meta().await?;
                local_store_get(&meta, &chunks, key, out).await
            }
            #[cfg(feature = "fdb")]
            MetadataBackend::Fdb => {
                let meta = open_fdb_meta().await?;
                local_store_get(&meta, &chunks, key, out).await
            }
        }
    })
}

/// Read an object back through the local-disk path, reconstructing it from the
/// on-disk chunk store via [`read::read_path`]. Generic over `M: MetadataStore` so
/// the redb (dev) and TiKV (prod) backends run the identical read composition.
async fn local_store_get<M: MetadataStore>(
    meta: &M,
    chunks: &FsChunkStore,
    key: &str,
    out: Option<&str>,
) -> Result<ExitCode, BoxError> {
    match read::read_path(meta, chunks, ROOT, key).await? {
        Some(bytes) => {
            match out {
                Some(path) => std::fs::write(path, &bytes)
                    .map_err(|e| format!("get: cannot write output file `{path}`: {e}"))?,
                None => std::io::stdout().write_all(&bytes)?,
            }
            Ok(ExitCode::SUCCESS)
        }
        None => {
            eprintln!("wyrd: key `{key}` not found");
            Ok(ExitCode::FAILURE)
        }
    }
}

/// `wyrd d-server`: host the local filesystem `ChunkStore` over the gRPC
/// `ChunkStore` service, registering the endpoint for discovery through the
/// `Coordination` seam, until Ctrl-C.
///
/// The coordination backend here is the process-local in-memory concrete, so a
/// D server in a separate process is not yet discoverable by a separate gateway
/// process — that awaits an etcd (or static-endpoint) backing behind the same
/// trait (ADR-0006), a composition swap, not M2.3 work. The cross-process and
/// multi-server discovery semantics are proven in-process by the role's tests.
fn cmd_d_server(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse(args)?;
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let group = parsed.flag("group").unwrap_or(dserver::DSERVER_GROUP);
    let bind: SocketAddr = parsed
        .flag("bind")
        .unwrap_or(DEFAULT_DSERVER_BIND)
        .parse()
        .map_err(|e| format!("d-server: invalid --bind address: {e}"))?;
    // The stable, operator-configurable address the `grpc.health.v1.Health` probe
    // surface binds (proposal 0010 item 7, issue #576) — a SEPARATE socket from `--bind`
    // so the probe answers outside the data-plane admission layers, and a KNOWN address
    // a deployment supervisor (systemd/k8s/LB) can dial rather than an ephemeral one it
    // cannot discover. Unset, the default FOLLOWS `--bind`'s interface (at the stable
    // probe port): a supervisor dials the probe from the SAME network position data
    // clients dial from, so a container/pod that binds data on `0.0.0.0` must not get a
    // probe hidden on container loopback — Docker port-forwards, k8s gRPC probes, and
    // external LBs all connect to the pod IP and would read connection-refused (Codex P1
    // on #587). A loopback data bind keeps a loopback probe: the derivation never
    // exposes an interface the operator did not already choose.
    let health_bind: SocketAddr = resolve_health_bind(parsed.flag("health-bind"), bind)?;
    // The endpoint to REGISTER for discovery, decoupled from `bind` above (#458):
    // a routable DNS service name or NAT-mapped address, not necessarily a
    // `SocketAddr` `bind` could parse (a container's wildcard bind has no such
    // routable numeric form). Unset, `run_d_server` leaves the endpoint at the
    // bound-address value `DServer::bind` derived (today's loopback behaviour).
    let advertise_addr = parsed.flag("advertise-addr").map(str::to_string);
    let lease_ttl = Duration::from_secs(parse_u64_flag(
        &parsed,
        "lease-ttl-secs",
        DEFAULT_DSERVER_LEASE_TTL_SECS,
    )?);
    let renew_interval = Duration::from_secs(parse_u64_flag(
        &parsed,
        "renew-secs",
        DEFAULT_DSERVER_RENEW_SECS,
    )?);
    // The stable D-server id and opaque failure-domain label this server publishes
    // through registration (proposal 0005, "The placement record"). The label is what
    // lets the write selector place a chunk's fragments across distinct domains.
    let dserver_id = parse_u64_flag(&parsed, "id", 0)?;
    let failure_domain = parsed
        .flag("failure-domain")
        .unwrap_or(dserver::DEFAULT_FAILURE_DOMAIN)
        .to_string();

    // Admission control / backpressure (architecture §8.9): operator-tunable so the
    // server-wide limit matches the backing device's useful queue depth (shallow for
    // an HDD spindle, deep for SSD/NVMe) rather than a fixed constant. Unset flags
    // fall back to `AdmissionControl::default()`.
    let admission = dserver::AdmissionControl {
        max_concurrent_requests: parse_u64_flag(
            &parsed,
            "max-concurrent-requests",
            dserver::DEFAULT_MAX_CONCURRENT_REQUESTS as u64,
        )? as usize,
        request_timeout: Duration::from_secs(parse_u64_flag(
            &parsed,
            "request-timeout-secs",
            dserver::DEFAULT_REQUEST_TIMEOUT.as_secs(),
        )?),
        ..dserver::AdmissionControl::default()
    };

    // The export surface, selected exactly as `cmd_custodian` selects its own
    // (`cli.rs:797-802`): Prometheus always, plus OTLP push when `--otlp-endpoint` names a
    // collector. No backend hardcoded (ADR-0012).
    let exporter = match parsed.flag("otlp-endpoint") {
        Some(endpoint) => ExporterConfig::Both {
            otlp_endpoint: endpoint.to_string(),
        },
        None => ExporterConfig::Prometheus,
    };

    let chunk_dir = Path::new(data_dir).join("chunks");
    let store = FsChunkStore::open(&chunk_dir)?;

    // The L5 coordination backend is selected by config, byte-for-byte the same as
    // the metadata backend (ADR-0008/0016): the process-local in-memory concrete by
    // default, the etcd concrete (cross-process discovery) under `--features etcd`.
    let coordination = resolve_coordination_backend(&parsed)?;

    // The d-server role is async (it hosts a tonic server); spin a tokio runtime
    // for it. The CLI's other commands stay sync (pollster) — only this role
    // needs a reactor.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        // **The metrics provider this role was missing** — the item-3 enabler. `init_global`
        // gives every role the LOG layers (#527); until now only `cmd_custodian` built a
        // `DurabilityTelemetry`, so the d-server's admission decisions had nowhere to land
        // even once instrumented. Built inside the runtime (the OTLP exporter's tonic
        // transport is constructed there).
        let telemetry = DurabilityTelemetry::new(exporter)?;
        let params = DServerParams {
            bind,
            health_bind,
            advertise_addr,
            dserver_id,
            failure_domain,
            admission,
            group: group.to_string(),
            lease_ttl,
            renew_interval,
            data_dir: data_dir.to_string(),
            metrics: Some(telemetry.metrics_dispatch()),
        };
        let served = match coordination {
            CoordinationBackend::Mem => {
                run_d_server(Arc::new(MemCoordination::new()), store, params).await
            }
            #[cfg(feature = "etcd")]
            CoordinationBackend::Etcd => {
                run_d_server(Arc::new(open_etcd_coordination().await?), store, params).await
            }
        };
        // Hold the handle for the role's whole life: it owns the export readers the
        // capacity-plane metrics are exported through.
        drop(telemetry);
        served
    })?;
    Ok(ExitCode::SUCCESS)
}

/// Default zone the custodian campaigns for leadership under.
const DEFAULT_CUSTODIAN_ZONE: &str = "zone-0";
/// Default reconciliation interval for the custodian run loop.
const DEFAULT_CUSTODIAN_INTERVAL_SECS: u64 = 30;
/// Default per-request / connect timeout for the custodian's D-server clients — a
/// paused / partitioned peer must fail a fetch (transient `DEADLINE_EXCEEDED`) rather
/// than hang the reconcile loop forever.
const DEFAULT_CUSTODIAN_CONNECT_TIMEOUT_SECS: u64 = 10;

/// `wyrd custodian`: the **deployable custodian role** (observability floor, proposal
/// 0010 §"Scope boundary" item 2; the `wyrd custodian --otlp-endpoint …` bring-up command
/// the M4 day-one blueprint makes true). It installs the shared telemetry handle at role
/// entry (item 1), campaigns for single-active leadership over the zone, and runs the
/// fenced reconstruction loop through that handle — so the durability metrics the loop
/// emits (the under-replicated count that rises on a loss and returns to zero on repair —
/// architecture §7.4 day-one step 4) land on the export surface a deployment scrapes,
/// rather than staying reachable only from a library caller.
///
/// **Routes through the same metadata backend `put`/`get` do** ([`resolve_backend`] +
/// `--metadata-backend`): M4 production runs the TiKV backend (redb is dev/eval only,
/// ADR-0014), so the custodian MUST open the *same* store the cluster wrote to — else it
/// would open an empty local redb, see zero chunks / zero repair obligations, and the
/// day-one under-replicated gauge would never rise on the very deployment (#367) it gates.
/// The `tikv` arm is `#[cfg]`-gated out of the default build, exactly as `cmd_put`/`cmd_get`.
///
/// The export backend is chosen by [`ExporterConfig`] with **no backend hardcoded**
/// (ADR-0012): `--otlp-endpoint` pushes to a collector (the production day-one path); the
/// zero-dependency Prometheus registry is always wired for in-process read-back. The
/// D-server clients dial with a **connect/request timeout** ([`GrpcChunkStore::connect_with_timeout`])
/// so a paused / partitioned peer fails its fetch transiently rather than hanging the loop.
///
/// Each D-server's **stable id and failure-domain label** are operator-supplied (`--ids`,
/// `--failure-domains`, aligned to `--endpoints`) to match each D-server's own registered
/// `--id` / `--failure-domain` — the role does NOT invent topology from the endpoint order
/// (deriving them from the registration record awaits the out-of-scope etcd discovery seam).
///
/// Coordination scope is stated **honestly, per backend** (the process-local
/// [`MemCoordination`] always grants the lone process leadership, so "single-active" is only
/// as real as the *store* makes it):
/// - **redb** — the store's exclusive file lock keeps a second custodian off the same
///   `--data-dir`, so host-local single-active is genuine;
/// - **tikv** — a shared networked store has **no** such lock, so two `wyrd custodian
///   --metadata-backend tikv` on one host BOTH self-grant and reconstruct concurrently. The
///   role logs a WARNING to say so plainly rather than advertise a safety property it does
///   not hold. Real cross-process/cross-host fencing becomes real only when the etcd-backed
///   `Coordination` replaces [`MemCoordination`] behind the same seam (ADR-0006, #365) — the
///   out-of-scope *other half* of 0015's deployment prerequisite.
///
/// Even absent fencing no corruption is possible: the reconstruction repoint is a
/// version-conditional (CAS) commit, so two racing custodians never both win.
///
/// Two **one-shots** run a single pass and exit instead of looping: `--reconcile-after-restore`
/// (#551; it needs the whole fleet) and `--reap-abandoned-uploads` (#625: one multipart reaper
/// pass and the record-only retirement drain, over metadata alone, so it needs no
/// `--endpoints`). Each exits non-zero when its pass needs a human. The reaper one-shot is
/// refused, before it opens anything, with a flag that selects work it does not run
/// ([`REAPER_ONE_SHOT_EXCLUDES`]), and on a redb `--data-dir` that holds no store
/// ([`open_existing_local_meta_redb`]); its outcome line names the store it ran on.
///
/// The multipart reaper runs on **every** startup shape of the ordinary role (#625; 0016
/// `:234-268`): with a fleet it rides each interval's reconstruction pass, on whatever part of
/// the fleet is reachable; with no `--endpoints` the role runs it alone every interval
/// ([`CustodianService::run_reaper_until`], the fleet role's own interval driver) instead of
/// exiting; and when no configured D server is reachable at startup the role runs one reaper
/// pass before it panics as it always has — except under `--reconcile-after-restore`, whose store
/// no pass may touch before the restore pass itself. Both shapes without a fleet open the store
/// with [`open_no_fleet_meta`], which on redb creates none; the role with no `--endpoints` then
/// holds that redb store's exclusive lock for as long as it runs, as the role over a fleet does,
/// so no other `wyrd` process can open the store meanwhile. The role with no `--endpoints` is
/// refused, before it opens anything, with a flag only a fleet uses ([`NO_FLEET_EXCLUDES`]) and
/// with `--interval-secs 0`; with `--endpoints` the role takes 0 as it always has.
///
/// `pub` so the deployable role's own binary entry — arg parse → [`resolve_backend`] →
/// backend open → [`connect_fleet`] (with [`require_aligned_topology`] and the concrete
/// [`GrpcDServerConnector`] dial) → run loop — is driven **end to end** by a test, not only
/// its factored halves (iteration-5/6 T5c: the glue iterations 3/4 were rejected on must be
/// exercised through the real entry point, so a regression there cannot slip past green gates).
pub fn cmd_custodian(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse(args)?;
    // `wyrd custodian` has NO positional grammar — every input is a flag — so a stray
    // positional is always an operator error, and one shape of it is dangerous: rendering a
    // valueless flag WITH a value (`--gc-expired-pending false`) parses as the flag PRESENT
    // plus an ignored positional `false`, silently ARMING the expired-pending sweep the
    // caller was explicitly trying to disable (Codex P2 on #559). Refuse every stray token
    // loudly, before anything else runs, rather than ignore it.
    if let Some(stray) = parsed.positional(0) {
        return Err(format!(
            "wyrd custodian: unexpected positional argument `{stray}`. This command takes \
             flags only — a value after a valueless flag (e.g. `--gc-expired-pending false`) \
             does NOT disable it; it would parse as the flag SET plus a stray token. Omit \
             --gc-expired-pending to leave expired-pending GC off, or pass it alone to arm it."
        )
        .into());
    }
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let zone_name = parsed.flag("zone").unwrap_or(DEFAULT_CUSTODIAN_ZONE);
    let interval = Duration::from_secs(parse_u64_flag(
        &parsed,
        "interval-secs",
        DEFAULT_CUSTODIAN_INTERVAL_SECS,
    )?);
    let connect_timeout = Duration::from_secs(parse_u64_flag(
        &parsed,
        "connect-timeout-secs",
        DEFAULT_CUSTODIAN_CONNECT_TIMEOUT_SECS,
    )?);
    let backend = resolve_backend(&parsed)?;
    let log = log_config(&parsed)?;
    // The export surface: a Prometheus registry is always wired (in-process read-back);
    // `--otlp-endpoint` additionally pushes to a collector (the production path).
    let exporter = match parsed.flag("otlp-endpoint") {
        Some(endpoint) => ExporterConfig::Both {
            otlp_endpoint: endpoint.to_string(),
        },
        None => ExporterConfig::Prometheus,
    };
    let endpoints = match parsed.flag("endpoints") {
        Some(raw) => Some(parse_endpoints(raw)?),
        None => None,
    };
    // Operator-supplied stable identity, aligned to `--endpoints` order — NOT fabricated.
    // Missing / mismatched topology is REJECTED below (no positional fallback), so a
    // rebuilt fragment can never be re-placed onto a survivor's real failure domain.
    let ids = parse_u64_list(parsed.flag("ids"))?;
    let domains = parse_str_list(parsed.flag("failure-domains"));
    // The #551 one-shot: read here, with the other flags, so `parsed` is not borrowed across
    // the `async move` that owns the rest of the role.
    let reconcile_after_restore = parsed.flag("reconcile-after-restore").is_some();
    // The #625 one-shot: one multipart reaper pass, then exit. Read here for the same reason.
    let reap_abandoned_uploads = parsed.flag("reap-abandoned-uploads").is_some();
    if reap_abandoned_uploads && reconcile_after_restore {
        return Err(
            "wyrd custodian: --reap-abandoned-uploads and --reconcile-after-restore are \
                    two different one-shots; run them one at a time"
                .into(),
        );
    }
    // The reaper one-shot runs the reaper and its record-only drain, and nothing else. A flag
    // that selects other work would be read here and then dropped, and the run would exit 0
    // having done less than its command line asked. Refused before anything is opened.
    if reap_abandoned_uploads {
        if let Some(refusal) = reaper_one_shot_conflict(&parsed) {
            return Err(refusal.into());
        }
    }
    // The role with no `--endpoints` runs the multipart reaper alone, every interval, for good
    // (#625). Its two refusals are made here, before anything is opened, as the reaper one-shot's
    // are. Neither one-shot is that role: each runs one pass and never waits, and the restore
    // one-shot has its own refusal without `--endpoints`, below.
    if endpoints.is_none() && !reap_abandoned_uploads && !reconcile_after_restore {
        // A flag only a fleet uses would be read here and dropped while the role ran on, never
        // doing what it asked.
        if let Some(refusal) = no_fleet_conflict(&parsed) {
            return Err(refusal.into());
        }
        // This role's loop is new with the reaper, and at `--interval-secs 0` it would start pass
        // after pass with no pause, reading the metadata store as fast as it answers. Only this
        // shape is refused: with `--endpoints` the role takes 0 as it always has, so its loop
        // over a fleet and its failure on a fleet none of whose servers is reachable are
        // unchanged.
        if interval.is_zero() {
            return Err(
                "wyrd custodian: --interval-secs must be at least 1 with no --endpoints. The role \
                 then runs the multipart reaper alone and waits that long between two passes; at \
                 0 it would run them back to back, reading the metadata store as fast as it \
                 answers."
                    .into(),
            );
        }
    }
    // GC's expired-pending input is OFF unless the operator arms it. The input's grace is
    // the lease TTL itself, and a lease is only trustworthy if it was stamped from a live
    // clock — the CLI write path stamps `pending:` leases from a fixed logical clock
    // ([`NOW_MILLIS`] = 0), so against this role's wall clock an in-flight `wyrd put`'s
    // lease reads as expired the moment it is written. Swept, the write's fan-out is
    // deleted mid-flight and the writer then commits a chunk map over missing bytes —
    // silent data loss on a shared write-taking backend (#557). Passing this flag is the
    // operator's attestation that NO writer is running against this metadata backend
    // (e.g. reaping crashed-write garbage during a maintenance window). Arming it by
    // default awaits the #490 lease-liveness work. Orphan reclamation (deletes /
    // overwrites — the #554 headline) runs either way.
    let expired_pending = if parsed.flag("gc-expired-pending").is_some() {
        ExpiredPendingPolicy::Reclaim
    } else {
        ExpiredPendingPolicy::Defer
    };

    let runtime = tokio_runtime()?;
    runtime.block_on(async move {
        // Item 1: install the shared telemetry handle at role entry (the OTLP exporter is
        // built on this runtime). Item 2: run the leader-elected loop through it.
        let telemetry = DurabilityTelemetry::new(exporter)?;
        // The role's dispatch carries the LOG layers as well as the metrics bridge (#527):
        // a scoped dispatch replaces the global default for the pass it wraps, so a
        // metrics-only one would swallow the loops' audit lines — `emit_data_loss`'s
        // "DATA IS LOST; NEEDS-HUMAN" among them — even with a global subscriber installed.
        let service = CustodianService::with_logging(telemetry, &log);

        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, zone_name).await?;
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        // Be HONEST about the fencing actually in force (iteration-5 REQUIRED #4). The
        // process-local `MemCoordination` always grants leadership to the lone process, so
        // "single-active" is only real to the extent the *store* keeps a second custodian out:
        //  - Redb: the redb file holds an exclusive OS lock, so a second custodian on the same
        //    `--data-dir` cannot even open the store — host-local single-active is genuine.
        //  - TiKV: a shared networked store has NO such lock, so two `wyrd custodian
        //    --metadata-backend tikv` on one host BOTH self-grant and reconstruct concurrently.
        //    Real fencing awaits the etcd `Coordination` backend (#365, the out-of-scope other
        //    half of 0015's prerequisite). Do NOT claim a safety property the tikv arm lacks; no
        //    corruption results regardless (the repoint is a version-conditional CAS commit).
        let fencing = match backend {
            MetadataBackend::Redb => {
                "host-local single-active via the redb store's exclusive file lock; cross-host \
                 fencing pending the etcd Coordination backend (#365)"
            }
            #[cfg(feature = "tikv")]
            MetadataBackend::Tikv => {
                "WARNING: single-active is NOT enforced on the tikv backend (no store lock); do \
                 not run a second custodian against the same tikv store until the etcd \
                 Coordination backend lands (#365) — CAS commits keep it corruption-free meanwhile"
            }
            #[cfg(feature = "fdb")]
            MetadataBackend::Fdb => {
                "WARNING: single-active is NOT enforced on the fdb backend (no store lock); do \
                 not run a second custodian against the same fdb cluster until the etcd \
                 Coordination backend lands (#365) — CAS commits keep it corruption-free meanwhile"
            }
        };
        eprintln!(
            "wyrd custodian: leader for zone `{zone_name}` (term {}); {fencing}; \
             reconciling every {}s; Ctrl-C to stop",
            custodian.term(),
            interval.as_secs(),
        );
        // The structured twin of the banner above. A field post-mortem needs to know when a
        // role (re)started and under which term — the prose line is for the operator at the
        // terminal, this one is for the collector.
        tracing::info!(
            target: "wyrd.role",
            role = "custodian",
            zone = zone_name,
            term = custodian.term(),
            interval_secs = interval.as_secs(),
            "role started",
        );

        let shutdown = async {
            let _ = tokio::signal::ctrl_c().await;
            eprintln!("wyrd custodian: shutting down");
        };
        let clock = wall_clock_millis;

        // THE MULTIPART REAPER ONE-SHOT (#625) — exactly one fenced pass of the reaper and the
        // record-only retirement drain, then exit. It needs no `--endpoints`: it reads and writes
        // metadata only (fencing abandoned `Open` sessions, then the drain's marks and deletes),
        // and retires nothing by chunk id, which is the one thing that would need the fleet. The
        // same pass the deployed loop runs every interval, through the same control point.
        if reap_abandoned_uploads {
            let outcome =
                run_reaper_once_over_backend(backend, data_dir, &service, &zone, &custodian, clock)
                    .await?;
            // The store is named beside the outcome: "nothing to reap" is a statement about one
            // store, and an operator who pointed the one-shot at the wrong one must be able to
            // see that from this line alone.
            eprintln!(
                "wyrd custodian: multipart reaper pass {} [store: {}]",
                match outcome {
                    Reconciled::Satisfied => "satisfied — nothing to reap or drain",
                    Reconciled::Changed => "changed the store — re-run until it reports satisfied",
                    Reconciled::Partial => "partial — re-run until it reports satisfied",
                    Reconciled::Blocked => {
                        "BLOCKED — something it cannot act on was named above \
                         (NEEDS-HUMAN)"
                    }
                },
                reaper_store_name(backend, data_dir),
            );
            // A pass that held something, or could not learn a fence's outcome, exits non-zero:
            // printing NEEDS-HUMAN and exiting 0 is a hollow green for a script.
            return Ok::<ExitCode, BoxError>(if outcome == Reconciled::Blocked {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            });
        }

        let Some(endpoints) = endpoints else {
            if reconcile_after_restore {
                // Exiting 0 here would be the worst outcome: the operator ran the one-shot as
                // the runbook told them to, saw success, and reconciled NOTHING — every
                // fragment the restore stranded stays stranded, silently.
                return Err::<ExitCode, BoxError>(
                    "wyrd custodian --reconcile-after-restore: no --endpoints. The pass sweeps \
                     the D-server fleet, so it cannot run without one — and exiting successfully \
                     while reconciling nothing would leave every post-restore stray stranded. \
                     Pass --endpoints/--ids/--failure-domains for the WHOLE fleet."
                        .into(),
                );
            }
            // No fleet, but not no work: the multipart reaper reads and writes metadata alone, so
            // the role runs it every interval instead of exiting (#625; 0016 `:234-268`, the
            // reaper runs wherever the custodian role runs) — the fleet role's own interval
            // driver with no fleet, record-only, until Ctrl-C. A redb store that is not there
            // is refused rather than created.
            let meta = open_no_fleet_meta(backend, data_dir).await?;
            eprintln!(
                "wyrd custodian: no --endpoints; nothing to reconstruct. Running the multipart \
                 reaper alone every {}s [store: {}]; wire --endpoints to the D-server fleet to \
                 run the reconstruction plane.",
                interval.as_secs(),
                reaper_store_name(backend, data_dir),
            );
            service
                .run_reaper_until(&zone, &custodian, meta.as_ref(), interval, clock, shutdown)
                .await?;
            return Ok::<ExitCode, BoxError>(ExitCode::SUCCESS);
        };

        // FLEET IDENTITY MUST BE UNIQUE — refuse duplicate --endpoints / --ids on EVERY path,
        // not only `--reconcile-after-restore`. Everything downstream keys fragments by
        // `(DServerId, FragmentId)`, and `require_aligned_topology` only validates the LENGTHS of
        // --ids/--failure-domains against --endpoints, never that they differ. Two identities for
        // one physical box (a duplicated endpoint, or two ids pointing at the same server) fuse it
        // into a phantom fleet: box B answers for box A's fragments, a placement can look satisfied
        // by bytes on the wrong machine, and the repair loop can displace a fragment between the two
        // ids naming the same box. This used to be checked ONLY inside the restore one-shot
        // (`if reconcile_after_restore`), but #554 makes the DEPLOYED RUN LOOP delete data too: its
        // GC pass reclaims unreferenced fragments, and the whole-fleet gate counts a duplicate on
        // both sides so it still fires — a LIVE fragment protected as (A, frag) is unreferenced seen
        // as (B, frag), so GC would DELETE IT. Protection is keyed by (DServerId, FragmentId); a box
        // with two identities defeats it. So this refusal is hoisted here to guard both paths.
        let unique_endpoints: std::collections::HashSet<&String> = endpoints.iter().collect();
        if unique_endpoints.len() != endpoints.len() {
            return Err::<ExitCode, BoxError>(
                format!(
                    "wyrd custodian: --endpoints contains duplicates ({} unique of {} given). The \
                     same D server under two identities answers to both, so a LIVE fragment \
                     protected under one is unreferenced under the other — the reconstruction loop \
                     could displace it and the GC pass would DELETE IT. List each D server once.",
                    unique_endpoints.len(),
                    endpoints.len(),
                )
                .into(),
            );
        }
        let unique_ids: std::collections::HashSet<u64> = ids.iter().copied().collect();
        if unique_ids.len() != ids.len() {
            return Err::<ExitCode, BoxError>(
                format!(
                    "wyrd custodian: --ids contains duplicates ({} unique of {} given). Fragments \
                     are keyed by (d-server id, fragment), so a duplicated id fuses two servers into \
                     one — the loop would reconstruct, report, and GC against a fleet that does not \
                     exist. Give each D server its own stable id.",
                    unique_ids.len(),
                    ids.len(),
                )
                .into(),
            );
        }

        // Assemble the fleet through the injectable connector seam ([`connect_fleet`]): it
        // REJECTS missing / mismatched topology (never fabricated), dials each endpoint WITH
        // A TIMEOUT (so a paused / partitioned peer fails transiently instead of hanging the
        // loop), and STARTS DEGRADED around any peer that is unreachable at startup — a
        // D-server killed before/during the day-one incident does not abort the role, it is
        // repaired around (architecture §7.4 day-one step 4). id/failure-domain come from the
        // operator (matching each D-server's registered identity), never a fabricated index.
        let configured = connect_fleet(
            &GrpcDServerConnector,
            &endpoints,
            &ids,
            &domains,
            connect_timeout,
            require_aligned_topology,
        )
        .await?;
        if configured.is_empty() {
            // FAIL LOUD (iteration-7 MUST-FIX §6.5). Per-peer start-degraded (skip ONE down
            // server, repair around it) is handled inside `connect_fleet`; but if EVERY
            // configured D-server is unreachable at startup, a long-running deployable
            // custodian that returned `Ok(())` would exit 0 — the supervisor would not restart
            // it and the operator would see a clean vanish on a total fleet outage / a bad
            // `--endpoints`. Panic instead: a non-zero exit + diagnostic is a loud, restartable
            // failure the supervisor and operator both act on.
            //
            // Before failing, exactly ONE multipart reaper pass, record-only, under the
            // leadership elected above (#625): it needs no fleet, and a deployment whose fleet is
            // down at every restart would otherwise never reap an abandoned upload. The role is
            // not kept up for more: `connect_fleet` never re-dials, so it would sit on an empty
            // fleet and vanish from the supervisor's view. Whatever the pass answers, the role
            // then fails exactly as before; a pass fault (a redb store that is not there among
            // them: none is created) is logged, never returned, so it cannot turn this panic into
            // an ordinary error exit. The pass is the one the reaper one-shot runs, held to the
            // same per-pass budgets, and on TiKV and FoundationDB each store call in it — the
            // open included — to the adapter's own operation deadline. Like the one-shot it waits
            // for no stop: the role fails right after it either way, so a Ctrl-C during it ends
            // the process at once, and what the pass had committed stays for the next start's
            // pass to go on from.
            //
            // None under `--reconcile-after-restore`: that command runs one explicit pass over a
            // just-restored store with the writers stopped, and fences what the restore
            // resurrected under its own restore-fence generation. A reaper pass before it would
            // act on that store first — and here the command fails besides, having changed a
            // store it was run to reconcile. It fails untouched, as it always has.
            if !reconcile_after_restore {
                let pass = async {
                    let meta = open_no_fleet_meta(backend, data_dir).await?;
                    service
                        .reap_abandoned_uploads_once(&zone, &custodian, meta.as_ref(), clock)
                        .await?;
                    Ok::<(), BoxError>(())
                };
                if let Err(e) = pass.await {
                    eprintln!(
                        "wyrd custodian: multipart reaper pass on the empty fleet failed: {e}"
                    );
                }
            }
            panic!(
                "wyrd custodian: NO configured D server was reachable at startup ({} endpoint(s) \
                 all unreachable) — refusing to run a reconstruction plane over an empty fleet. \
                 Check the D-server fleet / --endpoints and restart.",
                endpoints.len()
            );
        }
        eprintln!(
            "wyrd custodian: reconstruction plane over {} reachable D server(s) of {} configured",
            configured.len(),
            endpoints.len()
        );

        // POST-RESTORE RECONCILIATION (#551) — an explicit one-shot, never a loop step.
        //
        // It REQUIRES THE WHOLE FLEET, and this is the difference between it and every other
        // custodian pass. `connect_fleet` deliberately starts DEGRADED — it drops a D server
        // that is unreachable at startup, so the repair loop reads *around* a down box rather
        // than refusing to run. For this pass that behaviour is not merely unhelpful, it is
        // dangerous in both directions: a fragment on an unreachable server is invisible, so
        // its chunk looks short of fragments and could be reported **DANGLING — data lost**
        // when the bytes are sitting safe on a box that was merely rebooting; and the strays
        // on that box are never marked, so the leak this pass exists to close silently
        // persists on exactly the server nobody looked at. A partial view cannot distinguish
        // "the fragment is gone" from "the server is down", and this command's whole job is to
        // make that distinction. So: all or nothing.
        //
        // Marking a fragment collectable is the front half of deleting it, and the rule that
        // would trigger this automatically ("the metadata version went backwards") also fires
        // on a MISCONFIGURED cluster — an empty or wrong metadata store — where it would
        // cheerfully mark every fragment in the fleet. The blast radius of a false positive is
        // the whole cluster, so the trigger is a human who knows a restore happened.
        if reconcile_after_restore {
            // Duplicate --endpoints / --ids are refused earlier on EVERY path (fleet identity
            // must be unique — see the hoisted refusal above `connect_fleet`), so by here the
            // fleet identities are already distinct. The remaining refusal is this pass's own:
            // it also demands the WHOLE fleet be reachable, which the deployed run loop does NOT
            // (the loop reads around a down box; its GC pass gates on `operator_fleet_size`).
            if configured.len() != endpoints.len() {
                return Err::<ExitCode, BoxError>(
                    format!(
                        "wyrd custodian --reconcile-after-restore: only {} of {} configured D \
                         server(s) are reachable. This pass REFUSES to run on a partial fleet: a \
                         fragment on an unreachable server is indistinguishable from a fragment \
                         that is gone, so it would report live chunks as DANGLING (data lost) and \
                         leave that server's stranded fragments unmarked. Bring the whole fleet \
                         up and re-run.",
                        configured.len(),
                        endpoints.len(),
                    )
                    .into(),
                );
            }
            let report = run_restore_reconcile_over_backend(
                backend,
                data_dir,
                &service,
                &configured,
                RESTORE_GRACE_WINDOW_MILLIS,
                wall_clock_millis(),
            )
            .await?;
            let verdict = restore_verdict(&report);
            for line in &verdict.lines {
                eprintln!("{line}");
            }
            if verdict.needs_human {
                return Ok::<ExitCode, BoxError>(ExitCode::FAILURE);
            }
            return Ok::<ExitCode, BoxError>(ExitCode::SUCCESS);
        }

        // Open the SAME metadata store the cluster wrote to (redb dev / TiKV prod) and run
        // the leader-elected reconstruction loop through the telemetry handle.
        run_reconstruction_over_backend(
            backend,
            data_dir,
            &service,
            &zone,
            &custodian,
            &configured,
            // The OPERATOR-configured fleet size (every `--endpoints` peer), NOT `configured.len()`
            // — `connect_fleet` starts degraded and may have dropped a startup-unreachable peer, so
            // `configured` can already be short. The GC pass gates on seeing the whole operator
            // fleet (`run_reconstruction_until`), so it must be told what "whole" is (#554).
            endpoints.len(),
            expired_pending,
            interval,
            clock,
            shutdown,
        )
        .await?;
        Ok::<ExitCode, BoxError>(ExitCode::SUCCESS)
    })
}

/// What the post-restore one-shot tells the operator: every line it prints, and whether the run
/// **needs a human** — which is also the command's exit status.
struct RestoreVerdict {
    /// The lines to print, in order: the summary, the restore-fence generation, then one
    /// NEEDS-HUMAN paragraph per finding, then an informational line that does not set the
    /// status (untrusted staged records).
    lines: Vec<String>,
    /// Exit non-zero. Printing "NEEDS-HUMAN" and exiting 0 is a hollow green.
    needs_human: bool,
}

/// Turn a [`RestoreReport`] into what the operator sees and the status a script reads.
///
/// Split out of [`cmd_custodian`] so the exit status and the text that explains it are decided
/// **together, in one place**, over a report alone — no backend, no fleet, no store — which is
/// what lets a test pin the pair (`restore_needs_human_agrees_with_every_paragraph_it_prints`
/// below).
///
/// The status is [`RestoreReport::needs_human`] — the report's OWN predicate, not a second one
/// re-derived here. That is the point: a finding added to the report reaches the exit code by
/// definition rather than by whoever edits this function remembering to widen an `||` chain, and
/// the test below pins each finding's paragraph to it so the text cannot drift from the status
/// either.
///
/// EXIT NON-ZERO on any of them. A restore script checking the status code would otherwise
/// record a run that lost data — or one whose chunks could not be read — as a healthy one, which
/// is the single worst thing this command could do. The pass itself succeeded; the restore did
/// not.
///
/// An untrusted staged record is named WITHOUT that status, on an informational line: the
/// report's predicate leaves it out on a recorded decision ([`RestoreReport::needs_human`]).
/// So is whether the run completed its restore-fence generation ([`fence_generation_line`]).
fn restore_verdict(report: &RestoreReport) -> RestoreVerdict {
    let mut lines = vec![format!(
        "wyrd custodian: post-restore reconciliation {} — {} stranded fragment(s) marked \
         collectable ({} already marked, {} left to a pending lease, {} kept for multipart \
         uploads' staged records, {} displaced and kept); {} \
         chunk(s) DANGLING (unreadable AND unreconstructible — the restore resurrected maps \
         whose bytes were already reclaimed), {} MISPLACED (bytes present but not where the \
         restored map looks — unreadable until the placement is fixed), {} under-replicated (the \
         repair loop rebuilds these); {} record(s) UNREADABLE (committed objects' chunk maps or \
         staged multipart records the pass could not read — so every count here is drawn over \
         the rest of the store); {} pending-ledger entr(y/ies) UNREADABLE (held unmarked, see \
         below); {} staged multipart record(s) untrusted (their chunks held unmarked, see \
         below); {} upload session(s) fenced (Open or Completing in the restored image, now \
         aborted — none of them can be completed), {} upload session(s) NOT fenced (see below), \
         {} fenced upload session(s) whose segment records need a human (see below).",
        // NOT "complete" over a store the pass could only partly read: "complete" is a claim
        // about a reading that FINISHED, and an operator scanning this line for one word must
        // not find it while a record is still unreadable.
        if report.unresolvable.is_empty() {
            "complete"
        } else {
            "INCOMPLETE"
        },
        report.stranded_marked,
        report.already_marked,
        report.pending_skipped,
        report.staged_skipped,
        report.displaced_kept,
        report.dangling.len(),
        report.misplaced.len(),
        report.under_replicated.len(),
        report.unresolvable.len(),
        report.pending_unreadable.len(),
        report.staged_untrusted.len(),
        report.sessions_fenced,
        report.sessions_unsettled.len(),
        report.segments_unaccounted.len(),
    )];
    // Whether this run's restore-fence generation completed (#810) — information beside the
    // findings, never a status of its own: the pass leaves it not complete only over a session
    // finding, whose NEEDS-HUMAN paragraph below already sets the status
    // (`RestoreReport::sessions_settled`).
    if let Some(generation) = report.fence_generation {
        lines.push(fence_generation_line(generation));
    }
    if !report.pending_unreadable.is_empty() {
        lines.push(format!(
            // Named for the same reason `unresolvable` is named below: the operator's next move
            // is a repair of a specific record, and a count does not say which.
            "wyrd custodian: NEEDS-HUMAN — {} pending-ledger entr(y/ies) could not be READ as an \
             ordinary lease: {}. Each may be a torn or misfiled multipart staging record \
             protecting an in-flight write, so this pass HELD their chunks (counted with the \
             pending leases above) and marked nothing of theirs — and GC's lease path refuses the \
             same values, so nothing will ever clear them on its own. Repair or remove the \
             entr(y/ies) named here and re-run this pass. The audit log carries each one too \
             (`action=unreadable-pending-entry`).",
            report.pending_unreadable.len(),
            named_records(&report.pending_unreadable),
        ));
    }
    if !report.dangling.is_empty() {
        lines.push(format!(
            "wyrd custodian: NEEDS-HUMAN — {} chunk(s) are LOST. Restoring past a delete \
             resurrects the map after GC took the bytes; no reconstruction can rebuild them. See \
             the audit log for each chunk id.",
            report.dangling.len()
        ));
    }
    if !report.misplaced.is_empty() {
        lines.push(format!(
            "wyrd custodian: NEEDS-HUMAN — {} chunk(s) are UNREADABLE but NOT lost. Their \
             fragments are on D servers the restored placement does not name (a repair moved \
             them after the restore point). Reads and the repair loop both fetch by placement, \
             so neither will find them. Restage those fragments onto the placed D servers — or \
             repoint the placement — then re-run this pass. Do NOT go to a backup: the data is \
             here. See the audit log for each chunk id.",
            report.misplaced.len()
        ));
    }
    if !report.unresolvable.is_empty() {
        lines.push(format!(
            // NAMED HERE, not deferred to a log. The operator's next move is repairing these
            // records, and a CLI-only operator — the one running this command off a runbook,
            // mid-restore, on a box whose log collector may not even be up — cannot act on a
            // count. `report.unresolvable` already carries every name (`restore.rs`), so
            // printing them costs nothing but the line width they take.
            //
            // The fleet-wide claim POINTS AT the marked count printed a line up rather than
            // restating it, so the two can never contradict each other. It is 0 by construction
            // — the pass withholds every mark while either read of the committed namespace, or
            // its read of the staged multipart records, found a hole (`restore.rs`'s
            // one-reading rule) — and this is where an operator checks that for themselves
            // rather than taking it on trust.
            //
            // Named as RECORDS, not committed objects: the report carries staged multipart
            // records beside committed objects (`RestoreReport::unresolvable`), and an operator
            // told a `part:` or `sidx:` key is a committed object goes looking for a file that
            // was never published.
            //
            // The staged half says exactly WHICH half of a record the pass judged, per class,
            // because that is what the operator repairs. The staged read never decodes an upload
            // session's or a staging entry's VALUE to build this class (`custodian::gc`'s
            // `staged_fragments` reads a session by key alone, and an undecodable `sidx:` value
            // under a key that still names its chunk HOLDS that chunk rather than landing here) —
            // so promising that a value was checked would send a repair at a record the pass
            // never read (the session fence names an undecodable session below, NOT fenced).
            "wyrd custodian: NEEDS-HUMAN — {} record(s) could not be READ: {}. Each is a \
             committed object whose chunk map is missing segments or will not decode, or a staged \
             multipart record: an upload session (`mpu:`) or an in-flight staging entry (`sidx:`) \
             whose KEY will not parse, or a committed part (`part:`) whose key will not parse or \
             whose value will not decode — so this run says nothing about the chunks they own and \
             marked nothing anywhere in the fleet ({} stranded fragment(s) marked, above): while \
             any such record is unreadable no fragment can be shown to be a stray. Repair or \
             remove the record(s) named here and re-run this pass; until then the counts above \
             cover the REST of the store only and this run is NOT a clean bill. The audit log \
             carries each one too (`action=unresolvable-chunk-map` for a committed object, \
             `action=unresolvable-staged-record` for a staged multipart record).",
            report.unresolvable.len(),
            named_records(&report.unresolvable),
            report.stranded_marked,
        ));
    }
    if !report.sessions_unsettled.is_empty() {
        let sessions: Vec<String> = report
            .sessions_unsettled
            .iter()
            .map(|unsettled| unsettled.session.clone())
            .collect();
        lines.push(format!(
            // Named by key, as the UNREADABLE paragraph names its records, and counted by cause:
            // the cause decides the repair.
            "wyrd custodian: NEEDS-HUMAN — {} upload session(s) the restored image holds could \
             NOT be fenced: {}. Why: {}. This pass left each as it found it, so nothing yet stops \
             one from being completed over bytes the restore may have lost. Keep multipart \
             uploads off this store until each is repaired or torn down, then re-run this pass. \
             The audit log carries each one with its cause (`action=session-unsettled`).",
            report.sessions_unsettled.len(),
            named_records(&sessions),
            unsettled_causes(&report.sessions_unsettled),
        ));
    }
    if !report.segments_unaccounted.is_empty() {
        let sessions: Vec<String> = report
            .segments_unaccounted
            .iter()
            .map(|f| format!("{} (first {}: {})", f.session, f.record, f.fault))
            .collect();
        lines.push(format!(
            "wyrd custodian: NEEDS-HUMAN — {} fenced upload session(s) (none can be completed), \
             each with the first `seg:` or `retire:records:` record at fault, and why: {}. A \
             retire drain deletes segment records without marking any bytes; inspect the named \
             record before one runs, then re-run this pass \
             (`action=session-segments-unaccounted` in the audit log).",
            report.segments_unaccounted.len(),
            named_records(&sessions),
        ));
    }
    if !report.staged_untrusted.is_empty() {
        lines.push(format!(
            // INFORMATION, not NEEDS-HUMAN (`RestoreReport::needs_human` says why), but named.
            // Says what the pass DID — marked none of these chunks' fragments — and no more: not
            // that the staged bytes survived (only committed chunks are judged for missing
            // bytes), and no cleanup promise (whether the retire drain removes one is #659's).
            "wyrd custodian: note — {} staged multipart record(s) could not be TRUSTED about where \
             their chunks' fragments are: {}. This pass held those chunks and marked none of their \
             fragments; it did not check that their staged bytes survived the restore. A damaged \
             staged record points at a bug or at corruption, and while one remains it blocks \
             every drain in the cluster, so this run is not a clean bill. Reported for your \
             information: it does not change the exit status. The audit log carries each one too \
             (`action=untrusted-staged-record`).",
            report.staged_untrusted.len(),
            named_records(&report.staged_untrusted),
        ));
    }
    RestoreVerdict {
        // The report's own predicate, deliberately — including the case this command used to
        // miss: a report the pass could only partly compute, over which the exit code said
        // "healthy".
        needs_human: report.needs_human(),
        lines,
    }
}

/// The line that says whether this run completed its restore-fence generation, and what the
/// operator may do on each answer.
///
/// "COMPLETE" licenses multipart only in the runbook's order: no gateway reads the record yet
/// (#508), and a restore brings back whatever generation record its image held, a `complete`
/// included, so the line says that the guarantee is this run having come before the gateways.
fn fence_generation_line(generation: FenceGeneration) -> String {
    let at = generation.generation();
    if generation.is_complete() {
        format!(
            "wyrd custodian: restore-fence generation {at} COMPLETE — no upload session the \
             restored image holds can be completed any more, and none is left for a human. \
             Multipart uploads may be served once this run is done and the writers are resumed: \
             no gateway checks this record yet, and a record restored with an older image reads \
             complete too, so what keeps multipart off until then is running this pass BEFORE \
             re-enabling any gateway."
        )
    } else {
        format!(
            "wyrd custodian: restore-fence generation {at} NOT complete — an upload session \
             needs a human (named below). Keep multipart uploads off this store: repair what is \
             named, then re-run this pass; the generation completes on the first run that finds \
             no such session."
        )
    }
}

/// How many blocking records [`restore_verdict`] names inline before it counts the rest.
///
/// A bound, not a filter: the paragraph is one stderr line an operator reads mid-restore, and a
/// store whose whole `inode:` namespace is damaged would otherwise print its every key into it.
/// Every name is still carried in full by [`RestoreReport::unresolvable`] and by the audit trail
/// (`action=unresolvable-chunk-map`, and `action=unresolvable-staged-record` for a staged
/// multipart record; `RestoreReport::sessions_unsettled` and `action=session-unsettled` for an
/// unfenced session), and the remainder is stated as a count rather than dropped — so the line is
/// never a silent truncation, and repairing the ones it names and re-running is the operator's
/// loop out of the tail.
const NAMED_UNREADABLE_RECORDS: usize = 20;

/// Name the blocking records for the operator, in the order the pass reported them (the store's
/// own key order), capped at [`NAMED_UNREADABLE_RECORDS`] with the remainder counted.
///
/// The names are record keys as the store spells them — `inode:` keys, and `mpu:` / `part:` /
/// `sidx:` keys for staged multipart records — escaped by the pass itself
/// (`custodian::gc::object_name`) so two damaged records never arrive under one name — a repair
/// guided by an ambiguous name fixes one record and leaves the other blocking the store.
fn named_records(names: &[String]) -> String {
    let shown = names
        .iter()
        .take(NAMED_UNREADABLE_RECORDS)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    match names.len().saturating_sub(NAMED_UNREADABLE_RECORDS) {
        0 => shown,
        rest => format!("{shown}, and {rest} more (the audit log names every one)"),
    }
}

/// The unfenced sessions counted by cause, only the causes that occur. The match is exhaustive,
/// so a cause the pass adds cannot reach an operator uncounted.
fn unsettled_causes(sessions: &[UnsettledSession]) -> String {
    const WHY: [&str; 6] = [
        "whose key names no upload",
        "whose value will not decode",
        "at the last epoch the record can spell",
        "changed while this pass ran",
        "whose retirement key was already taken by another obligation",
        "lost a conflict whose cause a re-read no longer finds",
    ];
    let mut counts = [0_usize; WHY.len()];
    for unsettled in sessions {
        let slot = match unsettled.cause {
            SessionUnsettled::KeyNamesNoUpload => 0,
            SessionUnsettled::ValueUndecodable { .. } => 1,
            SessionUnsettled::EpochExhausted => 2,
            SessionUnsettled::ChangedUnderPass => 3,
            SessionUnsettled::ObligationKeyTaken { .. } => 4,
            SessionUnsettled::LostConflict => 5,
        };
        counts[slot] += 1;
    }
    counts
        .iter()
        .zip(WHY)
        .filter(|(count, _)| **count > 0)
        .map(|(count, why)| format!("{count} {why}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Open the SAME metadata store the cluster wrote to and run ONE post-restore reconciliation
/// pass over it (#551) — the backend dispatch of the `--reconcile-after-restore` one-shot.
///
/// Mirrors [`run_reconstruction_over_backend`]: the backend match is the only thing that
/// differs per store, and the pass itself is backend-agnostic (it works over the
/// `MetadataStore` / `ChunkStore` seams, as every custodian loop does).
pub async fn run_restore_reconcile_over_backend(
    backend: MetadataBackend,
    data_dir: &str,
    service: &CustodianService,
    configured: &[ConfiguredDServer],
    grace_window_millis: u64,
    now_millis: u64,
) -> Result<RestoreReport, BoxError> {
    match backend {
        MetadataBackend::Redb => {
            let meta = open_local_meta_redb(data_dir)?;
            service
                .reconcile_after_restore_pass(&meta, configured, grace_window_millis, now_millis)
                .await
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            service
                .reconcile_after_restore_pass(&meta, configured, grace_window_millis, now_millis)
                .await
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            service
                .reconcile_after_restore_pass(&meta, configured, grace_window_millis, now_millis)
                .await
        }
    }
}

/// The flags `--reap-abandoned-uploads` is refused with, each with the work it selects that the
/// one-shot does not run. The one-shot is one multipart reaper pass and its record-only drain,
/// over metadata: no GC pass, and nothing that dials a D server. Accepting one of these and
/// ignoring it would let the run exit 0 while the sweep the operator armed never ran, or while
/// the fleet they named was never reconstructed, scrubbed or collected.
///
/// The flags that only tune the loop (`--interval-secs`, `--connect-timeout-secs`) are not here:
/// with no loop and no dial there is nothing they ask for that the one-shot leaves undone.
const REAPER_ONE_SHOT_EXCLUDES: [(&str, &str); 4] = [
    (
        "gc-expired-pending",
        "it arms the GC pass's expired-pending sweep, and the one-shot runs no GC pass",
    ),
    (
        "endpoints",
        "it names the D-server fleet to reconstruct, scrub and collect, and the one-shot dials \
         no D server",
    ),
    (
        "ids",
        "it gives the D-server fleet its identities, and the one-shot dials no D server",
    ),
    (
        "failure-domains",
        "it gives the D-server fleet its failure domains, and the one-shot dials no D server",
    ),
];

/// Why `parsed` cannot run as the `--reap-abandoned-uploads` one-shot: the first flag in it the
/// one-shot would have to ignore ([`REAPER_ONE_SHOT_EXCLUDES`]), or `None` when there is none.
fn reaper_one_shot_conflict(parsed: &ParsedArgs) -> Option<String> {
    REAPER_ONE_SHOT_EXCLUDES
        .iter()
        .find(|(flag, _)| parsed.flag(flag).is_some())
        .map(|(flag, why)| {
            format!(
                "wyrd custodian: --reap-abandoned-uploads cannot be combined with --{flag}: \
                 {why}. It runs the multipart reaper once, with its record-only drain, over \
                 metadata and nothing else, so --{flag} would be silently ignored. Drop \
                 --{flag}, or run the custodian without --reap-abandoned-uploads for that work."
            )
        })
}

/// The flags the custodian role started with **no `--endpoints`** is refused with (#625), each
/// with the fleet work it selects. With no fleet the role runs the multipart reaper alone, every
/// interval, for good: accepting one of these would leave the role running with the sweep the
/// operator armed never run, or with a topology given for a fleet that was never named.
///
/// `--interval-secs` and `--connect-timeout-secs` are not here: the one paces the reaper, and the
/// other only tunes a dial that is never made.
const NO_FLEET_EXCLUDES: [(&str, &str); 3] = [
    (
        "gc-expired-pending",
        "it arms the GC pass's expired-pending sweep, and GC runs only over a fleet",
    ),
    (
        "ids",
        "it gives the --endpoints their D-server identities, and none were given",
    ),
    (
        "failure-domains",
        "it gives the --endpoints their failure domains, and none were given",
    ),
];

/// Why `parsed`, which names no `--endpoints`, cannot run as the custodian role with no fleet: the
/// first flag in it that role would have to ignore ([`NO_FLEET_EXCLUDES`]), or `None`.
fn no_fleet_conflict(parsed: &ParsedArgs) -> Option<String> {
    NO_FLEET_EXCLUDES
        .iter()
        .find(|(flag, _)| parsed.flag(flag).is_some())
        .map(|(flag, why)| {
            format!(
                "wyrd custodian: --{flag} needs --endpoints: {why}. With no --endpoints the role \
                 runs the multipart reaper alone, so --{flag} would be silently ignored. Drop \
                 --{flag}, or wire --endpoints/--ids/--failure-domains for the whole fleet."
            )
        })
}

/// The store a `--reap-abandoned-uploads` run acts on, for its outcome line, and the store the
/// role with no `--endpoints` reaps, for its banner (#625): **which** store, not only which kind.
/// The redb file under `data_dir`; the TiKV cluster by its PD endpoints
/// ([`tikv_store_name`]); the FoundationDB cluster by its cluster file ([`fdb_store_name`]).
///
/// A networked backend's address is its own configuration, read from the environment, not a flag
/// of this command — which is why the line must spell it out: "nothing to reap" over `tikv` alone
/// reads the same whichever cluster the variable pointed at. Each arm resolves the address as
/// the open does ([`open_tikv_meta`]'s variable and its parser; the FoundationDB driver's own
/// variable and `config::cluster_file`), from an environment this process never changes, so the
/// store named is the store opened.
fn reaper_store_name(backend: MetadataBackend, data_dir: &str) -> String {
    match backend {
        MetadataBackend::Redb => format!("redb at {}", local_meta_redb_path(data_dir).display()),
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            tikv_store_name(std::env::var(TIKV_PD_ENDPOINTS_ENV).ok().as_deref())
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => fdb_store_name(&wyrd_metadata_fdb::config::cluster_file(
            std::env::var(wyrd_metadata_fdb::config::CLUSTER_FILE_ENV).ok(),
        )),
    }
}

/// The environment variable naming the TiKV cluster's PD endpoints, comma-separated: the one
/// [`open_tikv_meta`] reads, spelled here for the name of the store it connects to.
#[cfg(any(test, feature = "tikv"))]
const TIKV_PD_ENDPOINTS_ENV: &str = "WYRD_TIKV_PD_ENDPOINTS";

/// The TiKV cluster a command acts on, as an outcome line names it: the PD endpoints
/// [`TIKV_PD_ENDPOINTS_ENV`] resolves to, parsed as [`open_tikv_meta`] parses them, so two
/// spellings of one list give one name and two clusters give two.
///
/// A value naming no endpoint is said to, rather than printed as a bare `tikv`: the open refuses
/// it before any pass runs, so that text is for a caller that names a store it has not opened.
#[cfg(any(test, feature = "tikv"))]
fn tikv_store_name(pd_endpoints: Option<&str>) -> String {
    match pd_endpoints.map(parse_endpoints) {
        Some(Ok(endpoints)) => format!("tikv at PD {}", endpoints.join(",")),
        _ => format!("tikv, with {TIKV_PD_ENDPOINTS_ENV} naming no PD endpoint"),
    }
}

/// The FoundationDB cluster a command acts on, as an outcome line names it: the cluster file the
/// driver connects with — `WYRD_FDB_CLUSTER_FILE`, or the package default when that is unset —
/// already resolved by the driver's own rule.
#[cfg(any(test, feature = "fdb"))]
fn fdb_store_name(cluster_file: &str) -> String {
    format!("fdb at cluster file {cluster_file}")
}

/// Open the SAME metadata store the cluster wrote to and run ONE multipart reaper pass over it
/// (#625) — the backend dispatch of the `--reap-abandoned-uploads` one-shot, mirroring
/// [`run_restore_reconcile_over_backend`]: only the backend open differs per store, and the pass
/// ([`CustodianService::reap_abandoned_uploads_once`]) is backend-agnostic.
///
/// The redb store must **already exist** ([`open_existing_local_meta_redb`]): the one-shot reaps
/// a store a cluster wrote, and never creates one to report on.
pub async fn run_reaper_once_over_backend<Clock>(
    backend: MetadataBackend,
    data_dir: &str,
    service: &CustodianService,
    zone: &FencedZone,
    custodian: &Custodian,
    clock: Clock,
) -> Result<Reconciled, BoxError>
where
    Clock: FnMut() -> u64 + Send,
{
    let outcome = match backend {
        MetadataBackend::Redb => {
            let meta = open_existing_local_meta_redb(data_dir)?;
            service
                .reap_abandoned_uploads_once(zone, custodian, &meta, clock)
                .await?
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            service
                .reap_abandoned_uploads_once(zone, custodian, &meta, clock)
                .await?
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            service
                .reap_abandoned_uploads_once(zone, custodian, &meta, clock)
                .await?
        }
    };
    Ok(outcome)
}

/// Open the metadata store a custodian role **with no fleet** reaps (#625): the role started with
/// no `--endpoints`, and the one pass the role runs before it fails on a fleet none of whose
/// servers was reachable at startup. Neither has anything to do but the multipart reaper, so
/// neither creates a store: on redb the store must already be there
/// ([`open_existing_local_meta_redb_for`]). A store made on the spot at a mistyped `--data-dir`
/// would be reaped, empty, for good, while the store the cluster wrote went unreaped.
///
/// The TiKV and FoundationDB opens are the ones every command uses; each is bounded by its
/// adapter's own deadline. One boxed store, so the caller runs one pass or one loop over it
/// whatever the backend.
async fn open_no_fleet_meta(
    backend: MetadataBackend,
    data_dir: &str,
) -> Result<Box<dyn MetadataStore>, BoxError> {
    Ok(match backend {
        MetadataBackend::Redb => Box::new(open_existing_local_meta_redb_for(
            data_dir,
            "wyrd custodian",
            "With no fleet the role only reaps multipart uploads, and it creates no store to \
             reap: one made at a mistyped path would be reaped, empty, while the cluster's store \
             was not.",
        )?),
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => Box::new(open_tikv_meta().await?),
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => Box::new(open_fdb_meta().await?),
    })
}

/// Open the metadata store the cluster wrote to for the configured `backend` and run the
/// custodian's leader-elected reconstruction loop over it — the **exact production
/// backend-open path** `wyrd custodian` drives (redb dev / TiKV prod, ADR-0014), factored
/// out so a backend-driven regression can exercise it: routing the deployable role through
/// the wrong metadata plane (an empty local redb where the cluster ran TiKV) would leave
/// the day-one under-replicated gauge reading a permanent healthy zero (iteration-3
/// rejection). The `tikv` arm is `#[cfg]`-gated out of the default build exactly as
/// `cmd_put` / `cmd_get`.
///
/// `operator_fleet_size` is the operator-configured endpoint count (`--endpoints`), threaded
/// down to the run loop so its GC pass can gate on seeing the WHOLE fleet — `configured` may be
/// shorter after `connect_fleet`'s start-degraded drop, and only GC needs the difference (#554).
/// `expired_pending` is the operator's `--gc-expired-pending` decision, threaded to the same
/// pass (see [`cmd_custodian`]'s flag parse for why it defaults to `Defer`).
#[allow(clippy::too_many_arguments)]
pub async fn run_reconstruction_over_backend<Fut, Clock>(
    backend: MetadataBackend,
    data_dir: &str,
    service: &CustodianService,
    zone: &FencedZone,
    custodian: &Custodian,
    configured: &[ConfiguredDServer],
    operator_fleet_size: usize,
    expired_pending: ExpiredPendingPolicy,
    interval: Duration,
    clock: Clock,
    shutdown: Fut,
) -> Result<(), BoxError>
where
    Fut: Future<Output = ()>,
    Clock: FnMut() -> u64 + Send,
{
    match backend {
        MetadataBackend::Redb => {
            let meta = open_local_meta_redb(data_dir)?;
            service
                .run_reconstruction_until(
                    zone,
                    custodian,
                    &meta,
                    configured,
                    operator_fleet_size,
                    expired_pending,
                    interval,
                    clock,
                    shutdown,
                )
                .await?;
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            service
                .run_reconstruction_until(
                    zone,
                    custodian,
                    &meta,
                    configured,
                    operator_fleet_size,
                    expired_pending,
                    interval,
                    clock,
                    shutdown,
                )
                .await?;
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            service
                .run_reconstruction_until(
                    zone,
                    custodian,
                    &meta,
                    configured,
                    operator_fleet_size,
                    expired_pending,
                    interval,
                    clock,
                    shutdown,
                )
                .await?;
        }
    }
    Ok(())
}

/// Require the operator-supplied topology (`--ids`, `--failure-domains`) to be present and
/// aligned one-per-endpoint, REJECTING any missing / short / mismatched list — the role
/// never fabricates identity or topology from endpoint order.
///
/// The prior positional fallback (`id = endpoint index`, `failure_domain = endpoint URL`)
/// *invents* topology: two D-servers in one physical failure domain reached at different
/// URLs would be handed distinct fabricated domains, so the reconstruction selector could
/// re-place a rebuilt fragment into the same real domain as a survivor — defeating the
/// cross-domain durability invariant the custodian exists to uphold. Each D-server's OWN
/// registered `--id` / `--failure-domain` is supplied instead; deriving it automatically
/// awaits the out-of-scope etcd `Coordination` discovery seam (0015's other prerequisite
/// half). `n_endpoints` is always ≥ 1 here (an empty `--endpoints` short-circuits earlier).
pub fn require_aligned_topology(
    n_endpoints: usize,
    ids: &[u64],
    domains: &[String],
) -> Result<(), BoxError> {
    if ids.len() != n_endpoints {
        return Err(format!(
            "custodian: --ids has {} entr(y|ies) but --endpoints has {n_endpoints}; supply one \
             stable D-server id per endpoint (matching each D-server's own --id) — the role does \
             not fabricate identity from endpoint order",
            ids.len()
        )
        .into());
    }
    if domains.len() != n_endpoints {
        return Err(format!(
            "custodian: --failure-domains has {} entr(y|ies) but --endpoints has {n_endpoints}; \
             supply one failure-domain label per endpoint (matching each D-server's own \
             --failure-domain) — the role does not fabricate topology from endpoint order",
            domains.len()
        )
        .into());
    }
    Ok(())
}

/// The production [`DServerConnector`]: dials each D-server over gRPC with a connect/request
/// timeout ([`GrpcChunkStore::connect_with_timeout`]) so a paused / partitioned peer fails
/// transiently rather than hanging the reconcile loop. This is the one concrete-transport
/// call [`connect_fleet`] makes; a test injects a fake in its place (no network), which is
/// how the fleet-assembly + start-degraded behaviour is covered headlessly.
struct GrpcDServerConnector;

#[async_trait::async_trait]
impl DServerConnector for GrpcDServerConnector {
    async fn connect(
        &self,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<Arc<dyn ChunkStore>, BoxError> {
        let client = GrpcChunkStore::connect_with_timeout(endpoint.to_string(), timeout)
            .await
            .map_err(|e| format!("custodian: cannot connect to D server `{endpoint}`: {e}"))?;
        Ok(Arc::new(client) as Arc<dyn ChunkStore>)
    }
}

/// Wall-clock milliseconds since the Unix epoch — the real instant the custodian's loop
/// stamps its time-to-repair samples with. Monotonic enough for telemetry; a clock skew
/// never corrupts state (the loop is fenced by leadership, not time).
fn wall_clock_millis() -> u64 {
    // wall-clock exempt: telemetry stamps; the loop is fenced by leadership,
    // not time (#619).
    #[allow(clippy::disallowed_methods)]
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Parse an optional comma-separated list of `u64`s (the `--ids` flag), aligned to the
/// `--endpoints` order; absent ⇒ empty. An empty (or short) list is REJECTED by the
/// custodian caller when `--endpoints` is present — the role never fabricates identity.
fn parse_u64_list(raw: Option<&str>) -> Result<Vec<u64>, BoxError> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.parse::<u64>().map_err(|_| {
                format!("custodian: invalid --ids entry `{s}` (expected a whole number)").into()
            })
        })
        .collect()
}

/// Parse an optional comma-separated list of failure-domain labels (`--failure-domains`),
/// aligned to the `--endpoints` order; absent ⇒ empty. An empty (or short) list is REJECTED
/// by the custodian caller when `--endpoints` is present — the role never fabricates topology.
fn parse_str_list(raw: Option<&str>) -> Vec<String> {
    match raw {
        Some(raw) => raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        None => Vec::new(),
    }
}

/// The d-server parameters resolved from config, so [`run_d_server`] stays generic
/// over the coordination concrete without a long argument list.
struct DServerParams {
    bind: SocketAddr,
    /// The stable, operator-configurable address the `grpc.health.v1.Health` probe
    /// surface binds (proposal 0010 item 7) — a separate socket from `bind`, answered
    /// outside the data-plane admission layers.
    health_bind: SocketAddr,
    /// The endpoint to register for discovery, decoupled from `bind` (#458). `None`
    /// leaves the registered endpoint at the bound-address value (today's loopback
    /// behaviour); `Some` overrides it (a routable DNS name / NAT-mapped address).
    advertise_addr: Option<String>,
    dserver_id: u64,
    failure_domain: String,
    admission: dserver::AdmissionControl,
    group: String,
    lease_ttl: Duration,
    renew_interval: Duration,
    data_dir: String,
    /// The role's metrics sink, which the capacity plane emits its admission signals into
    /// (proposal 0010 item 5). `None` ⇒ the ambient subscriber (an in-process caller).
    metrics: Option<tracing::Dispatch>,
}

/// Host the local filesystem `ChunkStore` over gRPC and register through the given
/// `Coordination` concrete, until Ctrl-C. Generic over the coordination backend so
/// selecting in-memory vs etcd is "pass a different concrete", not a code fork —
/// the trait-level composition the ADR-0006 second implementation exists to prove.
async fn run_d_server<Co>(
    coord: Arc<Co>,
    store: FsChunkStore,
    params: DServerParams,
) -> Result<(), BoxError>
where
    Co: wyrd_traits::Coordination + 'static,
{
    let failure_domain = params.failure_domain.clone();
    let mut server = DServer::bind(store, params.bind)
        .await?
        .with_identity(params.dserver_id, params.failure_domain)
        .with_admission_control(params.admission)
        .with_health_bind(params.health_bind);
    if let Some(advertise_addr) = params.advertise_addr {
        server = server.with_advertise_addr(advertise_addr);
    }
    if let Some(metrics) = params.metrics {
        server = server.with_metrics_dispatch(metrics);
    }
    eprintln!(
        "wyrd d-server: serving gRPC ChunkStore on {} (data-dir {}); \
         grpc.health.v1 readiness/liveness probe on http://{}",
        server.endpoint(),
        params.data_dir,
        // The role always configures a health bind (defaulted above), so this is `Some`.
        params.health_bind,
    );
    let lease = server
        .register(&*coord, &params.group, params.lease_ttl)
        .await?;
    eprintln!(
        "wyrd d-server: registered under `{}` (lease {}); Ctrl-C to stop",
        params.group, lease.id
    );
    tracing::info!(
        target: "wyrd.role",
        role = "d-server",
        dserver = params.dserver_id,
        endpoint = %server.endpoint(),
        failure_domain = %failure_domain,
        group = %params.group,
        lease = lease.id,
        "role started",
    );
    server
        .serve(coord, lease, params.renew_interval, async {
            let _ = tokio::signal::ctrl_c().await;
            eprintln!("wyrd d-server: shutting down");
        })
        .await
}

/// Parse an optional `--<name> <u64>` flag, defaulting when absent.
fn parse_u64_flag(parsed: &ParsedArgs, name: &str, default: u64) -> Result<u64, BoxError> {
    match parsed.flag(name) {
        Some(s) => s.parse().map_err(|_| {
            format!("d-server: invalid --{name} `{s}` (expected a whole number)").into()
        }),
        None => Ok(default),
    }
}

/// `wyrd demo`: the M0.8 round trip against in-memory backends — the zero-setup
/// "does the walking skeleton work?" smoke check.
fn cmd_demo() -> Result<ExitCode, BoxError> {
    let chunk_dir = std::env::temp_dir().join(format!("wyrd-demo-{}", std::process::id()));
    let gateway = Gateway::new(
        RedbMetadataStore::in_memory()?,
        FsChunkStore::open(&chunk_dir)?,
        MemCoordination::new(),
    );

    let result = block_on(async {
        gateway.announce("node-1").await?;
        let key = "demo/hello";
        let data = b"hello, wyrd";
        gateway.put_object(key, data).await?;
        let got = gateway.get_object(key).await?;
        if got.as_deref() != Some(&data[..]) {
            return Err::<(), BoxError>("PUT/GET was not byte-identical".into());
        }
        println!(
            "wyrd: S3 PUT/GET round-trip ok ({} bytes, {} node(s))",
            data.len(),
            gateway.nodes().await?.len()
        );
        Ok(())
    });

    let _ = std::fs::remove_dir_all(&chunk_dir);
    result?;
    Ok(ExitCode::SUCCESS)
}

/// Open the on-disk chunk store under `data_dir`, creating the dir if needed. The
/// metadata store is opened separately so the backend can be selected by config.
fn open_local_chunks(data_dir: &str) -> Result<FsChunkStore, BoxError> {
    let dir = Path::new(data_dir);
    std::fs::create_dir_all(dir)?;
    let chunks = FsChunkStore::open(dir.join("chunks"))?;
    Ok(chunks)
}

/// Where the local redb metadata store of `data_dir` lives.
fn local_meta_redb_path(data_dir: &str) -> PathBuf {
    Path::new(data_dir).join("meta.redb")
}

/// Open the local redb metadata store under `data_dir`, creating the dir if
/// needed — the dev-default backend for the local-disk path (ADR-0014).
fn open_local_meta_redb(data_dir: &str) -> Result<RedbMetadataStore, BoxError> {
    let dir = Path::new(data_dir);
    std::fs::create_dir_all(dir)?;
    let meta = RedbMetadataStore::open(local_meta_redb_path(data_dir))?;
    Ok(meta)
}

/// Open the local redb metadata store under `data_dir` **only if it is already there**, for a
/// command whose answer is a statement about an existing store.
///
/// [`open_local_meta_redb`] creates the directory and an empty store when there is none, which is
/// right for a writer and wrong for the reaper one-shot: pointed at a mistyped `--data-dir` it
/// would create a store, find nothing in it, and report that nothing is left to reap — an
/// all-clear about a store that is not the cluster's. So a path that holds no store is refused,
/// whichever way it holds none ([`NoExistingStore`]: no file, an empty file, a database that was
/// never made a store), and nothing is created.
///
/// The open is the store's own non-creating one ([`RedbMetadataStore::open_existing`]). There is
/// no look at the path before it: a check and then a creating open would initialize an empty
/// file the check had passed, and whatever appeared between the two.
fn open_existing_local_meta_redb(data_dir: &str) -> Result<RedbMetadataStore, BoxError> {
    open_existing_local_meta_redb_for(
        data_dir,
        "wyrd custodian --reap-abandoned-uploads",
        "The one-shot reaps the store a cluster already wrote and creates none: reporting that \
         an empty store it had just made holds nothing to reap would be a false all-clear.",
    )
}

/// [`open_existing_local_meta_redb`] for any `command` that must not create the store it acts
/// on: the refusal of a path that holds no store names `command` and says `why` (#625; the
/// custodian with no fleet, [`open_no_fleet_meta`], is the other caller).
fn open_existing_local_meta_redb_for(
    data_dir: &str,
    command: &str,
    why: &str,
) -> Result<RedbMetadataStore, BoxError> {
    let path = local_meta_redb_path(data_dir);
    RedbMetadataStore::open_existing(&path).map_err(|refusal| {
        match refusal.downcast_ref::<NoExistingStore>() {
            Some(absent) => format!(
                "{command}: no metadata store at {}: {absent}. {why} Check --data-dir.",
                path.display()
            )
            .into(),
            // Something is there and could not be opened (a node holding its lock, say): the
            // store's own error, as every other command reports it.
            None => refusal,
        }
    })
}

/// Atomically allocate the next inode id from the persisted `meta:next_inode`
/// counter (default 1). On a lost race the commit returns `Conflict`; this retries
/// with capped exponential backoff, bounded by a **wall-clock budget**
/// ([`ALLOC_INODE_BUDGET`]) rather than a fixed attempt count, and gives up with an
/// `Err` only once that budget is spent — over distributed TiKV every attempt is a
/// network round-trip (proposal 0015 §"Composition, not refactor" item 3). A budget
/// (not a count) means a *contended* allocation on the single hot counter key keeps
/// retrying until it wins, so a normal burst of N concurrent creates is never rejected
/// as a "persistent conflict" just for exceeding some fixed N (Codex P2, #427).
/// Generic over `M: MetadataStore` so the dev (redb) and prod (TiKV) backends share
/// the identical allocator.
///
/// Public so the backend-selection regression can drive this exact production
/// helper generically (the mock `MetadataStore` is only constructible because the
/// helper is parameterized over `M` — the test load-bears the seam).
pub async fn alloc_inode<M: MetadataStore>(meta: &M) -> Result<u64, BoxError> {
    let deadline = tokio::time::Instant::now() + ALLOC_INODE_BUDGET;
    let mut attempt: u32 = 0;
    loop {
        let current = meta.get(NEXT_INODE_KEY).await?;
        let id: u64 = match &current {
            Some(bytes) => std::str::from_utf8(bytes)?.parse()?,
            None => 1,
        };
        let guard = match &current {
            Some(bytes) => WriteBatch::new().require(NEXT_INODE_KEY.to_vec(), bytes.clone()),
            None => WriteBatch::new().require_absent(NEXT_INODE_KEY.to_vec()),
        };
        let batch = guard.put(NEXT_INODE_KEY.to_vec(), (id + 1).to_string().into_bytes());
        if meta.commit(batch).await? == CommitOutcome::Committed {
            return Ok(id);
        }
        // Lost the race — back off (capped), but give up once a backoff would run
        // past the budget: that is a backend that genuinely cannot make progress,
        // not ordinary contention.
        let backoff = ALLOC_INODE_BASE_BACKOFF
            .saturating_mul(1u32 << attempt.min(ALLOC_INODE_MAX_SHIFT))
            .min(ALLOC_INODE_MAX_BACKOFF);
        if tokio::time::Instant::now() + backoff >= deadline {
            break;
        }
        tokio::time::sleep(backoff).await;
        attempt = attempt.saturating_add(1);
    }
    Err(format!(
        "alloc_inode: could not allocate an inode within {ALLOC_INODE_BUDGET:?} of contention (persistent metadata conflict)"
    )
    .into())
}

/// Raise the persisted `meta:next_inode` allocator so the next [`alloc_inode`] returns an id
/// **≥ `floor`**. This is the seed a gateway runs at startup ([`crate::Gateway::recover`]) so a
/// restart over a non-empty store — or an in-place upgrade from a store an older single-process
/// gateway wrote with no counter — resumes allocating strictly above every inode already
/// committed (issue #364 durability finding 1). Idempotent and monotone: it only ever *raises*
/// the counter, and a concurrent allocator already past `floor` leaves it untouched. Generic
/// over `M` so the redb and TiKV backends share it, exactly as [`alloc_inode`] does.
///
/// **Total over the persisted counter's bytes** (issue #652). This runs inside
/// [`crate::Gateway::recover`], before the gateway serves anything, so a counter value it
/// cannot read must not end recovery: that would cost every healthy object its availability
/// over one damaged key, and nothing but manual repair leaves that state
/// (`docs/principles.md` §5 C-1). An unreadable counter states no floor to compare against,
/// so it is attributed on the same audit seam the `inode:` walk uses
/// (`wyrd.metadata.recovery.audit`, `crates/core/src/metadata.rs:2069-2083`) — quoting the
/// bytes it read, bounded and escaped, because a repair that destroys evidence without
/// recording it is not attributable — and **repaired** to `floor` under a compare-and-set on
/// those exact bytes. That guard is what keeps the repair monotone under contention: an
/// allocator that wrote a *readable* counter between this read and this commit wins, and the
/// retry then finds its value at or above the floor and leaves it alone, so the repair can
/// never rewind a live allocator.
///
/// The attribution is emitted **after** that compare-and-set resolves, and reports which way it
/// resolved ([`COUNTER_REPLACED`] / [`COUNTER_SUPERSEDED`]). Emitting it before the commit would
/// make the losing path claim a destructive repair that never happened — an audit record that
/// over-states what the store did is worse than none, because containment here *is* the
/// attribution.
///
/// "Readable" means **exactly** what [`alloc_inode`] means by it — the same
/// `from_utf8(…).parse::<u64>()` (`cli.rs:1655`), deliberately not a stricter or more liberal
/// grammar of its own. The two functions read one key, so a value only one of them accepts
/// would have this one repairing a counter the allocator is about to hand ids out of, or
/// leaving one the allocator will fail on — the split-brain reading of a single number.
///
/// `floor` is the one number in hand that is ≥ every inode id whose record is still on disk
/// (`metadata::high_water_marks`), which is what keeps the repair an over-, never an
/// under-approximation of the *stored* content. What no floor derived from stored records can
/// witness is an id that is **no longer stored**: one whose object was deleted
/// (`metadata::unlink` removes the inode key) or that was handed out and has committed
/// nothing yet. So this is the best answer available over bytes nobody can read, not a
/// reconstruction of the lost counter — and that residual is not new: since #364 finding 1
/// the absent-counter path below has seeded exactly this floor over a store with no counter
/// at all. Two facts bound it. Re-issuing such an id cannot re-mint a *chunk* id on the path
/// that calls this: the gateway's minter is a per-process random epoch and never derives an id
/// from the inode (`crate::Gateway::mint_chunk_id`, `lib.rs:246-258`, ADR-0019), and this
/// function's only production caller is `Gateway::recover` (`lib.rs:141`). The path that
/// *does* derive chunk ids from the inode ([`chunk_id_minter`], below) allocates through
/// [`alloc_inode`], which only ever reads-and-increments a readable counter and never seeds
/// one, so it cannot be rewound by this repair — only by an operator pointing both
/// compositions at one store, which is the pre-existing #364 residual and not this call's to
/// close.
///
/// Closing that residual is **allocator-side** work rather than recovery's, and it is tracked
/// as such. The two answers are a reservation the hand-out path honours, or an allocation that
/// fails closed over an id whose inode key still exists (`require_absent(inode_key(…))`); and
/// if a re-issued id must additionally never re-address a deleted object's still-live orphan
/// fragments, that check belongs to the minter that derives chunk ids from the inode
/// ([`chunk_id_minter`]), which allocates through [`alloc_inode`] and never reads this seed.
/// All of it lives where ids are handed out, not where a floor is recovered —
/// deferred: getwyrd/wyrd#687.
///
/// Leaving the bytes in place instead is the quiet failure and a larger one: [`alloc_inode`]
/// parses this same key (`cli.rs:1653-1657`), so every subsequent new-key PUT would fail on
/// it and the started gateway would be permanently write-dead until a human invents a
/// counter — the number the store's own `inode:` records already prove.
pub async fn seed_next_inode_floor<M: MetadataStore>(meta: &M, floor: u64) -> Result<(), BoxError> {
    // Never persist a counter below `alloc_inode`'s own first id: id 0 is `ROOT`, which no
    // allocation may hand out. `floor` is `max_inode + 1` (>= 1) from every caller in the
    // tree, so this only binds a hypothetical `floor == 0` on the repair path below.
    let repair_to = floor.max(1);
    loop {
        let current = meta.get(NEXT_INODE_KEY).await?;
        // An absent counter means "the next id is 1" — `alloc_inode`'s own default. Bytes
        // that do not parse mean the persisted counter states NOTHING: `None` here, which
        // never satisfies the floor test below, so the compare-and-set always runs and
        // repairs it.
        let mut unreadable: Option<&[u8]> = None;
        let have: Option<u64> = match &current {
            Some(bytes) => match std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()) {
                Some(id) => Some(id),
                None => {
                    unreadable = Some(bytes);
                    None
                }
            },
            None => Some(1),
        };
        if have.is_some_and(|have| have >= floor) {
            return Ok(());
        }
        let guard = match &current {
            Some(bytes) => WriteBatch::new().require(NEXT_INODE_KEY.to_vec(), bytes.clone()),
            None => WriteBatch::new().require_absent(NEXT_INODE_KEY.to_vec()),
        };
        let batch = guard.put(NEXT_INODE_KEY.to_vec(), repair_to.to_string().into_bytes());
        let replaced = meta.commit(batch).await? == CommitOutcome::Committed;
        // Attribute AFTER the compare-and-set, reporting which way it went. Naming the bytes
        // before the commit would have the losing path assert a destructive repair that never
        // happened — the peer's value stands and this recovery changed nothing.
        if let Some(bytes) = unreadable {
            attribute_unreadable_next_inode(
                bytes,
                repair_to,
                if replaced {
                    COUNTER_REPLACED
                } else {
                    COUNTER_SUPERSEDED
                },
            );
        }
        if replaced {
            return Ok(());
        }
        // Lost the race with a concurrent allocator/seed — re-read and re-check the floor.
        // The re-read is what makes progress: whoever won wrote a value, so the next pass
        // either clears the floor test or compare-and-sets against those bytes. Every
        // writer of this key in the tree ([`alloc_inode`] and this function) only ever
        // raises a numeric counter, so the sequence of winning values strictly increases
        // and the loop cannot cycle.
        //
        // What it deliberately does not carry is an attempt budget or a backoff. Each await
        // above is bounded by the `MetadataStore` implementation that owns the network, not
        // by this caller (`crates/traits/src/lib.rs:1000-1012`), and how long *startup*
        // should keep re-trying a contended counter — plus what giving up would mean, since
        // a budgeted give-up must return either `Err` (ending the totality this function
        // restores) or `Ok` below the floor (ending the floor invariant) — is
        // allocator-contention policy rather than recovery totality —
        // deferred: getwyrd/wyrd#687.
    }
}

/// How many bytes of an unreadable `meta:next_inode` value the audit event quotes.
///
/// A destructive repair records what it replaced, but the seam imposes no ceiling on a
/// value's size (`crates/traits/src/lib.rs:995-999` leaves that to the backend), so the
/// quote is bounded: enough to recognise a torn counter, never enough for a damaged value to
/// become a log flood. The full length is reported beside it.
const DAMAGED_COUNTER_QUOTE_BYTES: usize = 64;

/// The `outcome` of an [`attribute_unreadable_next_inode`] event when **this** recovery's
/// compare-and-set replaced the unreadable bytes it names with `repair_to`.
const COUNTER_REPLACED: &str = "replaced-by-this-recovery";
/// The `outcome` when the compare-and-set was **lost**: a concurrent writer replaced those
/// bytes first, so this recovery names what it read and changed nothing. Reported distinctly
/// because an audit record that claims a destructive repair which did not happen is worse than
/// no record at all — it sends an operator looking for a write no one made.
const COUNTER_SUPERSEDED: &str = "superseded-by-a-concurrent-writer";

/// Attribute a `meta:next_inode` value startup recovery could not read, on the durability
/// plane's audit seam — the same seam and shape the `inode:` walk uses for a row it cannot
/// account for (`crates/core/src/metadata.rs:2069-2083`).
///
/// Called **after** the compare-and-set resolves, with `outcome` saying which way it went
/// ([`COUNTER_REPLACED`] / [`COUNTER_SUPERSEDED`]), so the event states what the store actually
/// did rather than what the caller was about to attempt.
///
/// The key and the quoted bytes are rendered with [`slice::escape_ascii`] rather than
/// `String::from_utf8_lossy`: lossy rendering maps every invalid byte onto one replacement
/// character, so two different damaged values print the same and the operator cannot tell
/// which store state the event describes. Escaping is injective.
fn attribute_unreadable_next_inode(value: &[u8], repair_to: u64, outcome: &str) {
    let quote = &value[..value.len().min(DAMAGED_COUNTER_QUOTE_BYTES)];
    tracing::warn!(monotonic_counter.recovery_unreadable_inode_counter = 1_u64);
    tracing::warn!(
        target: "wyrd.metadata.recovery.audit",
        action = "unreadable-next-inode-counter",
        key = %NEXT_INODE_KEY.escape_ascii(),
        unreadable = %quote.escape_ascii(),
        unreadable_len = value.len(),
        repair_to,
        outcome,
        "the persisted inode counter does not parse as a u64: it is attributed here with the \
         bytes it held and the floor recovered from the `inode:` records, and `outcome` says \
         whether this recovery replaced them or a concurrent writer got there first — so one \
         damaged key neither stops the gateway from starting nor leaves it write-dead",
    );
}

/// Mint chunk ids `inode_id << 64 | seq` — unique across objects and stable
/// across processes.
fn chunk_id_minter(inode_id: u64) -> impl FnMut() -> ChunkId {
    let mut seq: u128 = 0;
    move || {
        let id = ((inode_id as u128) << 64) | seq;
        seq += 1;
        id
    }
}

// --- Static-endpoints gateway client mode (M2.8, issue #155, proposal 0004) ---
//
// The user-facing way to drive a local distributed cluster: `wyrd put`/`get
// --endpoints <list>` fans each object's erasure-coded fragments out over gRPC to
// a *configured* list of networked D servers (no discovery backend — etcd /
// dynamic discovery is M3, ADR-0006), holding the metadata and the persisted
// inode allocator locally under `--data-dir`.
//
// It deliberately reuses the SAME id machinery as the local-disk path
// (`alloc_inode` + `chunk_id_minter`, above): the inode comes from the persisted
// `meta:next_inode` counter and the chunk ids are derived from it. That is what
// lets several distinct objects PUT across *separate* invocations over one
// `--data-dir` each get a distinct, persisted inode and non-colliding chunk ids —
// an in-process counter (reset every process) would re-allocate inode 1 on the
// second PUT (a bogus "concurrent writer won" conflict) and reuse chunk id 1,
// clobbering the first object's fragments on the shared chunk store.

/// The chunk plane of the static-endpoints gateway client mode: the M2 fan-out
/// placement store ([`FanoutChunkStore`]) over one gRPC [`GrpcChunkStore`] client
/// per configured D-server endpoint. Fragment index `i` lands on D server `i % n`
/// (`fanout.rs`), so a chunk's fragments prefer distinct, real, networked D
/// servers.
pub type GrpcFanout = FanoutChunkStore<GrpcChunkStore>;

/// Split a comma-separated `--endpoints` value (e.g.
/// `http://127.0.0.1:50051,http://127.0.0.1:50052`) into dialable endpoint
/// strings, rejecting an empty list — a fan-out with no backend can place no
/// fragment.
pub fn parse_endpoints(raw: &str) -> Result<Vec<String>, BoxError> {
    let endpoints: Vec<String> = raw
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if endpoints.is_empty() {
        return Err(
            "--endpoints needs at least one D-server URL (e.g. http://127.0.0.1:50051)".into(),
        );
    }
    Ok(endpoints)
}

/// Dial each endpoint as a gRPC `ChunkStore` client and compose them into the M2
/// fan-out placement store. Connecting up front surfaces an unreachable D server
/// as a clear startup error rather than a mid-write failure.
pub async fn connect_fanout(endpoints: &[String]) -> Result<GrpcFanout, BoxError> {
    if endpoints.is_empty() {
        return Err("connect_fanout: at least one endpoint is required".into());
    }
    let mut clients = Vec::with_capacity(endpoints.len());
    for endpoint in endpoints {
        let client = GrpcChunkStore::connect(endpoint.clone())
            .await
            .map_err(|e| format!("gateway: cannot connect to D server `{endpoint}`: {e}"))?;
        clients.push(client);
    }
    Ok(FanoutChunkStore::new(clients))
}

/// Open the local metadata store (redb) under `data_dir` for the gateway client
/// mode, creating the dir if needed. Unlike [`open_local_meta_redb`], the cluster
/// path holds **no** local chunk store — every fragment crosses the wire to a
/// configured D server — but it keeps the metadata store and its persisted inode
/// allocator (`meta:next_inode`) locally, exactly as the local-disk path does.
pub fn open_cluster_meta(data_dir: &str) -> Result<RedbMetadataStore, BoxError> {
    let dir = Path::new(data_dir);
    std::fs::create_dir_all(dir)?;
    let meta = RedbMetadataStore::open(dir.join("meta.redb"))?;
    Ok(meta)
}

/// Store an object through the gateway client mode over `chunks`, allocating the
/// inode from the persisted `meta:next_inode` counter and deriving chunk ids from
/// it — exactly the local-disk path's [`write::write_new_object`] composition,
/// with the on-disk chunk store swapped for the gRPC fan-out. Persisting the ids
/// is what makes storing several distinct objects across separate invocations
/// (fresh process / new composition over the same `data_dir`) work.
pub async fn cluster_store_put<M: MetadataStore, C: PlacementChunkStore>(
    meta: &M,
    chunks: &C,
    key: &str,
    data: &[u8],
    chunk_size: usize,
    durability: EcScheme,
) -> Result<CommitOutcome, BoxError> {
    let inode_id = alloc_inode(meta).await?;
    let next_id = chunk_id_minter(inode_id);
    let outcome = write::write_new_object(
        meta,
        chunks,
        ROOT,
        key,
        inode_id,
        data,
        chunk_size,
        durability,
        // Both clock reads return the CLI's fixed logical zero, so the commit-instant
        // lease check is inert ON THIS PATH BY DESIGN: the logical-zero stamp is a
        // recorded, NEEDS-HUMAN-flagged deferral (see NOW_MILLIS above) whose closure
        // (a CLI wall-clock stamp) the maintainer declined on the #554/#559 review;
        // the residual hazard is tracked (#557). The seam itself is fixed: any caller
        // with a real clock gets a real commit-instant check.
        || NOW_MILLIS,
        LEASE_TTL_MILLIS,
        next_id,
    )
    .await?;
    Ok(outcome)
}

/// Read an object back through the gateway client mode, reconstructing it from
/// fragments read over `chunks` — the same [`read::read_path`] the local-disk
/// path uses, over the gRPC fan-out.
pub async fn cluster_store_get<M: MetadataStore, C: PlacementChunkStore>(
    meta: &M,
    chunks: &C,
    key: &str,
) -> Result<Option<Vec<u8>>, BoxError> {
    read::read_path(meta, chunks, ROOT, key).await
}

/// Build the multi-threaded tokio runtime the CLI's store paths need: the gRPC
/// clients (tonic) and the production TiKV client are both async and `tokio`-bound
/// — the local-disk redb path shares the same runtime rather than
/// `pollster::block_on` so any backend runs identically (proposal 0015
/// §"Composition, not refactor" item 2).
fn tokio_runtime() -> Result<tokio::runtime::Runtime, BoxError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

/// `wyrd s3`: the **runnable gateway server role** — serve the S3-compatible HTTP wire
/// surface (bucket-scoped object PUT/GET/DELETE with mandatory SigV4, streaming bodies)
/// over the composed redb + filesystem + in-memory-coordination backends (issue #364,
/// m4-first-deployment-blueprint:59). This is the "Stateless S3 front door" the
/// first-deployment gate (#367) runs; the public-TLS terminator and the multi-node,
/// discovery-driven stand-up are gated on the separate coordination prerequisite
/// (proposal 0015 §"Deployment prerequisite", 443-463), so at M4 this binds plaintext
/// loopback/host and an operator fronts it with the public S3 cert.
fn cmd_s3(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse(args)?;
    let listen: SocketAddr = parsed
        .flag("s3-listen")
        .unwrap_or(DEFAULT_S3_LISTEN)
        .parse()
        .map_err(|e| format!("s3: invalid --s3-listen address: {e}"))?;
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let region = parsed
        .flag("region")
        .unwrap_or(DEFAULT_S3_REGION)
        .to_string();
    let access_key = parsed
        .flag("access-key")
        .map(str::to_string)
        .or_else(|| std::env::var("WYRD_S3_ACCESS_KEY").ok())
        .ok_or(
            "s3: --access-key (or WYRD_S3_ACCESS_KEY) is required; there is no anonymous access",
        )?;
    let secret_key = parsed
        .flag("secret-key")
        .map(str::to_string)
        .or_else(|| std::env::var("WYRD_S3_SECRET_KEY").ok())
        .ok_or("s3: --secret-key (or WYRD_S3_SECRET_KEY) is required")?;
    // `--chunk-size` is a deployment property (the erasure-coding unit and the per-object
    // fan-out), so a value the role cannot carry is refused HERE, before the runtime starts
    // or the listener binds, never found later as a failed PUT. Absent, the gateway keeps
    // its own 1 MiB default, composed exactly as before the flag existed.
    let chunk_size = parse_s3_chunk_size(parsed.flag("chunk-size"))?;

    // Select the gateway's backends BY CONFIGURATION, exactly as every other
    // cluster-facing role does — `resolve_backend` for put/get/custodian (#255) and
    // `resolve_coordination_backend` for d-server (#449). The gateway must compose over
    // the SAME resolved backends the rest of the cluster uses so a FLEET of gateways
    // shares one logical store (proposal 0015 §"Composition, not refactor"), not a
    // private redb + local disk per node (the parity/composition invariant #454 restores).
    let backend = resolve_backend(&parsed)?;
    let coordination = resolve_coordination_backend(&parsed)?;
    // `--endpoints` fans each object's fragments out over gRPC to the configured D
    // servers — the same static-endpoints fan-out that backs `cluster_put`/`cluster_get`
    // (`connect_fanout`) — instead of a local `FsChunkStore`. Absent, keep the
    // single-node local-FS front door so the #367 first-deployment loopback path is not
    // broken.
    let endpoints = match parsed.flag("endpoints") {
        Some(raw) => Some(parse_endpoints(raw)?),
        None => None,
    };

    let credentials = vec![s3::sigv4::Credentials {
        access_key_id: access_key,
        secret_access_key: secret_key,
    }];

    // The export surface, selected exactly as `cmd_custodian` selects its own
    // (`cli.rs:797-802`): a Prometheus registry is always wired (in-process read-back);
    // `--otlp-endpoint` additionally pushes to a collector (the production path). No backend
    // is hardcoded (ADR-0012) — the role picks, the emitting crates never name one.
    let exporter = match parsed.flag("otlp-endpoint") {
        Some(endpoint) => ExporterConfig::Both {
            otlp_endpoint: endpoint.to_string(),
        },
        None => ExporterConfig::Prometheus,
    };

    let runtime = tokio_runtime()?;
    runtime.block_on(async move {
        // **The metrics provider this role was missing.** `init_global` (`cli.rs:358`)
        // installs the LOG layers at every role entry (#527), but a metrics provider was
        // wired only in `cmd_custodian` — so the S3 front door's instrumentation, however
        // complete, emitted into a subscriber with no bridge and reported nothing. This is
        // the item-3 enabler items 4-5 need to be observable at all. Built inside the runtime
        // because the OTLP exporter's tonic transport is constructed there.
        let telemetry = DurabilityTelemetry::new(exporter)?;
        let metrics = telemetry.metrics_dispatch();
        let listener = tokio::net::TcpListener::bind(listen).await?;
        eprintln!(
            "wyrd s3: serving S3-compatible HTTP on {} (data-dir {data_dir})",
            listener.local_addr()?
        );
        match endpoints.as_deref() {
            Some(endpoints) => eprintln!(
                "wyrd s3: cluster front door — fanning chunks to {} D server(s) over gRPC",
                endpoints.len()
            ),
            None => eprintln!(
                "wyrd s3: single-node front door — chunks on local disk under {data_dir}/chunks"
            ),
        }
        eprintln!(
            "wyrd s3: SigV4 required (region {region}, service s3); no anonymous access. Ctrl-C to stop"
        );
        tracing::info!(
            target: "wyrd.role",
            role = "s3",
            listen = %listener.local_addr()?,
            region = region,
            dservers = endpoints.as_deref().map_or(0, <[String]>::len),
            // The checkout this binary was built from (#778) — `dist`'s own word for a
            // released binary, the base commit for a hand-built one (`version` module docs).
            version = crate::version::BUILD_IDENTITY,
            "role started",
        );
        let served = serve_s3_role(
            backend,
            coordination,
            data_dir,
            endpoints.as_deref(),
            chunk_size,
            credentials,
            region,
            listener,
            Some(metrics),
        )
        .await;
        // Hold the handle for the role's whole life: it owns the readers (the Prometheus
        // registry and the OTLP `PeriodicReader`) that the emitted metrics are exported
        // through.
        drop(telemetry);
        served
    })?;
    Ok(ExitCode::SUCCESS)
}

/// Compose the `wyrd s3` gateway's backends BY CONFIGURATION and serve the S3 HTTP wire
/// surface over `listener` until it stops. This is `cmd_s3`'s composition core, factored
/// out — exactly as `cluster_put` factors out [`cluster_store_put`] — so the
/// static-endpoints cluster arm is driven by an in-process loopback round-trip test
/// (`tests/s3_gateway_cluster.rs`) against the SAME code the CLI runs, not a stand-in.
///
/// `endpoints`:
///   * `Some(list)` — the CLUSTER front door: fan each object's fragments out over gRPC
///     to the configured D servers ([`connect_fanout`]), holding metadata locally and
///     writing NO local `FsChunkStore` — so a fleet of gateways is one pool over the
///     shared cluster state, the invariant #454 restores.
///   * `None` — the single-node local-FS front door (today's #367 behaviour preserved).
///
/// `chunk_size` is the role's `--chunk-size`: `Some(n)` is applied to the gateway on
/// every composition below, both chunk planes and every metadata × coordination arm;
/// `None` composes the gateway at its own default (1 MiB). A value outside
/// `MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE` is refused here before anything is opened or served,
/// the same check `cmd_s3` runs before it binds, so no caller can start a role whose
/// PUTs would fail on the gRPC transport or at the metadata value ceiling.
///
/// The metadata (`backend`) × coordination (`coordination`) axes each monomorphize a
/// distinct `Gateway<M, C, Co>`; every combination runs the identical [`serve_s3`] path.
#[allow(clippy::too_many_arguments)]
pub async fn serve_s3_role(
    backend: MetadataBackend,
    coordination: CoordinationBackend,
    data_dir: &str,
    endpoints: Option<&[String]>,
    chunk_size: Option<usize>,
    credentials: Vec<s3::sigv4::Credentials>,
    region: String,
    listener: tokio::net::TcpListener,
    metrics: Option<tracing::Dispatch>,
) -> Result<(), BoxError> {
    if let Some(chunk_size) = chunk_size {
        check_s3_chunk_size(chunk_size)?;
    }
    match endpoints {
        // Cluster front door: the chunk plane is the gRPC fan-out over the configured
        // D servers, so a chunk's fragments cross the wire to real D servers rather than
        // a local disk — mirrors `cluster_put`'s `connect_fanout` (`cli.rs:1265`).
        Some(endpoints) => {
            let chunks = connect_fanout(endpoints).await?;
            serve_s3_dispatch(
                backend,
                coordination,
                data_dir,
                chunks,
                chunk_size,
                credentials,
                region,
                listener,
                metrics,
            )
            .await
        }
        // Single-node front door: the chunk plane is the local on-disk store under
        // `data_dir/chunks`, exactly as before this slice (#367 loopback path).
        None => {
            let chunks = open_local_chunks(data_dir)?;
            serve_s3_dispatch(
                backend,
                coordination,
                data_dir,
                chunks,
                chunk_size,
                credentials,
                region,
                listener,
                metrics,
            )
            .await
        }
    }
}

/// The two-axis metadata × coordination dispatch shared by both chunk planes: open the
/// selected metadata store and coordination concrete, compose the gateway over `chunks`,
/// and serve. Each `(metadata, coordination)` arm monomorphizes its own
/// `Gateway<M, C, Co>` — the `tikv` / `etcd` arms are `#[cfg]`-gated exactly as the peer
/// roles' single-axis matches are (`cluster_put` `cli.rs:1266`, `cmd_d_server`
/// `cli.rs:530`), so the default build compiles only the redb + mem arm and the
/// production `tikv` + `etcd` arms build under their respective cargo features.
///
/// Every arm composes its gateway through [`compose_s3_gateway`], so the role's
/// `chunk_size` reaches the gateway on all six arms, including the feature-gated ones the
/// default build does not compile.
#[allow(clippy::too_many_arguments)]
async fn serve_s3_dispatch<C>(
    backend: MetadataBackend,
    coordination: CoordinationBackend,
    data_dir: &str,
    chunks: C,
    chunk_size: Option<usize>,
    credentials: Vec<s3::sigv4::Credentials>,
    region: String,
    listener: tokio::net::TcpListener,
    metrics: Option<tracing::Dispatch>,
) -> Result<(), BoxError>
where
    C: PlacementChunkStore + Send + Sync + 'static,
{
    match (backend, coordination) {
        (MetadataBackend::Redb, CoordinationBackend::Mem) => {
            let meta = open_local_meta_redb(data_dir)?;
            let gateway = compose_s3_gateway(meta, chunks, MemCoordination::new(), chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
        #[cfg(feature = "tikv")]
        (MetadataBackend::Tikv, CoordinationBackend::Mem) => {
            let meta = open_tikv_meta().await?;
            let gateway = compose_s3_gateway(meta, chunks, MemCoordination::new(), chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
        #[cfg(feature = "etcd")]
        (MetadataBackend::Redb, CoordinationBackend::Etcd) => {
            let meta = open_local_meta_redb(data_dir)?;
            let coord = open_etcd_coordination().await?;
            let gateway = compose_s3_gateway(meta, chunks, coord, chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
        #[cfg(all(feature = "tikv", feature = "etcd"))]
        (MetadataBackend::Tikv, CoordinationBackend::Etcd) => {
            let meta = open_tikv_meta().await?;
            let coord = open_etcd_coordination().await?;
            let gateway = compose_s3_gateway(meta, chunks, coord, chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
        #[cfg(feature = "fdb")]
        (MetadataBackend::Fdb, CoordinationBackend::Mem) => {
            let meta = open_fdb_meta().await?;
            let gateway = compose_s3_gateway(meta, chunks, MemCoordination::new(), chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
        #[cfg(all(feature = "fdb", feature = "etcd"))]
        (MetadataBackend::Fdb, CoordinationBackend::Etcd) => {
            let meta = open_fdb_meta().await?;
            let coord = open_etcd_coordination().await?;
            let gateway = compose_s3_gateway(meta, chunks, coord, chunk_size);
            serve_s3(gateway, credentials, region, listener, metrics).await
        }
    }
}

/// Compose one [`serve_s3_dispatch`] arm's gateway. `Some(chunk_size)` (the role's
/// `--chunk-size`, already range-checked by [`serve_s3_role`]) is applied through
/// [`Gateway::with_chunk_size`]; `None` is plain [`Gateway::new`], the composition from
/// before the flag existed.
fn compose_s3_gateway<M, C, Co>(
    meta: M,
    chunks: C,
    coord: Co,
    chunk_size: Option<usize>,
) -> Arc<Gateway<M, C, Co>>
where
    M: MetadataStore,
    C: PlacementChunkStore,
    Co: wyrd_traits::Coordination,
{
    let gateway = Gateway::new(meta, chunks, coord);
    Arc::new(match chunk_size {
        Some(chunk_size) => gateway.with_chunk_size(chunk_size),
        None => gateway,
    })
}

/// Parse `wyrd s3 --chunk-size`. Absent (`None`) keeps the gateway's own default. A value
/// is parsed the way `wyrd put` parses its `--chunk-size` (`str::parse::<usize>`,
/// [`cmd_put`]) and must then pass [`check_s3_chunk_size`].
fn parse_s3_chunk_size(raw: Option<&str>) -> Result<Option<usize>, BoxError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let chunk_size: usize = raw
        .parse()
        .map_err(|_| format!("s3: invalid --chunk-size `{raw}` (expected a byte count)"))?;
    check_s3_chunk_size(chunk_size)?;
    Ok(Some(chunk_size))
}

/// Refuse a chunk size the `s3` role cannot carry: anything below [`crate::MIN_CHUNK_SIZE`]
/// (a single PUT's flat chunk map must keep fitting the metadata value ceiling) or above
/// [`crate::MAX_CHUNK_SIZE`] (set by the D-server gRPC message limit); each reason is on
/// its constant. Refused rather than clamped, so the operator learns at startup.
fn check_s3_chunk_size(chunk_size: usize) -> Result<(), BoxError> {
    if chunk_size < crate::MIN_CHUNK_SIZE {
        return Err(format!(
            "s3: --chunk-size {chunk_size} is too small: it must be at least {} bytes ({} MiB). \
             A single PUT publishes one chunk ref per chunk in one metadata value, which \
             holds at most {} refs, so a smaller chunk would accept objects whose metadata \
             commit then fails after their fragments are written",
            crate::MIN_CHUNK_SIZE,
            crate::MIN_CHUNK_SIZE >> 20,
            wyrd_core::multipart::MAX_MAP_CHUNKS
        )
        .into());
    }
    if chunk_size > crate::MAX_CHUNK_SIZE {
        return Err(format!(
            "s3: --chunk-size {chunk_size} is too large: it must be at most {} bytes ({} MiB, \
             the largest chunk whose fragments fit the D-server gRPC message limit)",
            crate::MAX_CHUNK_SIZE,
            crate::MAX_CHUNK_SIZE >> 20
        )
        .into());
    }
    Ok(())
}

/// Seed the gateway's shared, persisted inode allocator from persisted state (#364 durability
/// finding 1) and serve the S3 HTTP wire surface over `listener` until it stops. Generic over the
/// three backend seams (`M` metadata × `C` chunk plane × `Co` coordination) so every
/// composition `cmd_s3` selects — the redb+mem+FS single-node front door, the
/// redb+mem+gRPC-fanout cluster front door, and the tikv+etcd production composition —
/// runs this identical serve path, differing only in the concrete backends handed in.
pub async fn serve_s3<M, C, Co>(
    gateway: Arc<Gateway<M, C, Co>>,
    credentials: Vec<s3::sigv4::Credentials>,
    region: String,
    listener: tokio::net::TcpListener,
    metrics: Option<tracing::Dispatch>,
) -> Result<(), BoxError>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: wyrd_traits::Coordination + Send + Sync + 'static,
{
    // Seed the shared, persisted `meta:next_inode` allocator above every inode already under
    // the data dir, so a RESTART over an existing store (or an in-place upgrade from a store an
    // older single-process gateway wrote with no counter) never reuses a committed inode id and
    // corrupts an existing object (issue #364 durability finding 1). Chunk ids are
    // coordination-free (a fresh random epoch, ADR-0019) and need no recovery.
    gateway.recover().await?;
    let mut config = s3::S3Config::new(credentials);
    config.region = region;
    // The build identity the front door advertises as `Server: wyrd/<v>` on every response
    // it produces (#779) — the same constant the `role started` event records, so the wire
    // and the log name one build. The composition root knows it; the wire crate does not.
    config.server_version = crate::version::BUILD_IDENTITY.to_string();
    // The request plane's sink (observability floor, item 4 + the item-3 role wiring): the
    // front door emits its RED metrics into the role's telemetry handle. `None` leaves them on
    // the ambient subscriber -- the composition an in-process caller gets.
    let mut server = s3::S3Gateway::new(gateway, config);
    if let Some(metrics) = metrics {
        server = server.with_metrics_dispatch(metrics);
    }
    server.serve(listener).await?;
    Ok(())
}

/// `wyrd put … --endpoints <list>`: store the object through the static-endpoints
/// gateway client mode — fragments fan out over gRPC to the configured D servers,
/// metadata (and the persisted inode allocator) held locally under `data_dir`.
fn cluster_put(
    backend: MetadataBackend,
    data_dir: &str,
    endpoints: &[String],
    key: &str,
    data: &[u8],
    chunk_size: usize,
    durability: EcScheme,
) -> Result<ExitCode, BoxError> {
    let runtime = tokio_runtime()?;
    runtime.block_on(async {
        let fanout = connect_fanout(endpoints).await?;
        let outcome = match backend {
            MetadataBackend::Redb => {
                let meta = open_cluster_meta(data_dir)?;
                cluster_store_put(&meta, &fanout, key, data, chunk_size, durability).await?
            }
            #[cfg(feature = "tikv")]
            MetadataBackend::Tikv => {
                let meta = open_tikv_meta().await?;
                cluster_store_put(&meta, &fanout, key, data, chunk_size, durability).await?
            }
            #[cfg(feature = "fdb")]
            MetadataBackend::Fdb => {
                let meta = open_fdb_meta().await?;
                cluster_store_put(&meta, &fanout, key, data, chunk_size, durability).await?
            }
        };
        match outcome {
            CommitOutcome::Committed => {
                let chunks = data.len().div_ceil(chunk_size.max(1));
                println!(
                    "put ok (cluster): key={key} servers={} chunks={chunks} bytes={} durability={}",
                    endpoints.len(),
                    data.len(),
                    durability_label(durability),
                );
                Ok(ExitCode::SUCCESS)
            }
            CommitOutcome::Conflict => {
                eprintln!("wyrd: key `{key}` already exists");
                Ok(ExitCode::FAILURE)
            }
        }
    })
}

/// `wyrd get … --endpoints <list>`: read the object back through the
/// static-endpoints gateway client mode, reconstructing it from fragments read
/// over gRPC from the configured D servers.
fn cluster_get(
    backend: MetadataBackend,
    data_dir: &str,
    endpoints: &[String],
    key: &str,
    out: Option<&str>,
) -> Result<ExitCode, BoxError> {
    let runtime = tokio_runtime()?;
    runtime.block_on(async {
        let fanout = connect_fanout(endpoints).await?;
        let found = match backend {
            MetadataBackend::Redb => {
                let meta = open_cluster_meta(data_dir)?;
                cluster_store_get(&meta, &fanout, key).await?
            }
            #[cfg(feature = "tikv")]
            MetadataBackend::Tikv => {
                let meta = open_tikv_meta().await?;
                cluster_store_get(&meta, &fanout, key).await?
            }
            #[cfg(feature = "fdb")]
            MetadataBackend::Fdb => {
                let meta = open_fdb_meta().await?;
                cluster_store_get(&meta, &fanout, key).await?
            }
        };
        match found {
            Some(bytes) => {
                match out {
                    Some(path) => std::fs::write(path, &bytes)
                        .map_err(|e| format!("get: cannot write output file `{path}`: {e}"))?,
                    None => std::io::stdout().write_all(&bytes)?,
                }
                Ok(ExitCode::SUCCESS)
            }
            None => {
                eprintln!("wyrd: key `{key}` not found");
                Ok(ExitCode::FAILURE)
            }
        }
    })
}

/// `wyrd mpu`: the operator's multipart session verbs (FU-6, proposal 0016 `:255-262`): `abort`
/// for an `Open` or `Completing` session, `expire` for a `Completed` one (`0016:1905-1908`).
///
/// This is an **interim surface**, under the exception granted on 2026-07-25 because proposal
/// 0008's management plane is not there yet, and it keeps that grant's three terms: its authority
/// is host access to the store (no listener, no network surface, no auth path of its own); each
/// verb takes exactly one `--upload-id` and no bulk or wildcard form; and it moves onto the
/// management API when that lands, its semantics and the records it writes unchanged.
fn cmd_mpu(args: &[String]) -> Result<ExitCode, BoxError> {
    match args.first().map(String::as_str) {
        Some("abort") => cmd_mpu_abort(&args[1..]),
        Some("expire") => cmd_mpu_expire(&args[1..]),
        Some(other) => {
            eprintln!("wyrd: unknown mpu verb `{other}`");
            usage();
            Ok(ExitCode::from(2))
        }
        None => {
            usage();
            Ok(ExitCode::from(2))
        }
    }
}

/// The flags `wyrd mpu abort` takes, each at most once and each with a value
/// ([`ParsedArgs::parse_exact`]): no clock-source flag, since the abort judges no clock, and
/// nothing that names more than one session.
const MPU_ABORT_FLAGS: &[&str] = &[
    "upload-id",
    "data-dir",
    "metadata-backend",
    "log-level",
    "log-format",
];

/// `wyrd mpu abort --upload-id <ID> --data-dir <DIR>`: fence one session to `Aborting`, from
/// `Open` or `Completing`, through [`wyrd_core::multipart::abort::operator_abort`], over the
/// store the cluster wrote ([`resolve_backend`]; a redb store must already exist).
///
/// It exits 0 when the session is `Aborting` once it returns — fenced by this run, found so after
/// a commit of it whose outcome is unknown, or already — and 1, naming what it found, when abort
/// does not apply (`Completed`, or no record) or the abort could not settle. It deletes nothing:
/// the teardown is the retirement drain's, and it prints the one-shot that runs it over the same
/// store and the command that says when this upload's teardown is done ([`StoreSpelling`]).
///
/// It writes to the store, so its command line is read strictly rather than guessed at, and every
/// refusal comes before the store is opened: flags only, each of [`MPU_ABORT_FLAGS`] at most once
/// and with a value ([`ParsedArgs::parse_exact`]), so a second `--upload-id` is refused (the grant
/// admits one session per invocation); a stray positional, as `wyrd custodian` refuses one;
/// `--data-dir` on a networked backend, which would read it and then ignore it; and a path the
/// printed commands would carry that resolves to no UTF-8 spelling ([`store_spelling`]). A valued
/// flag with nothing after it at all is refused before that, by the logging pre-parse every
/// command runs, with the usage exit 2 (#531).
///
/// The redb `--data-dir` is made absolute first ([`absolute_path`]), and that one path is the
/// store opened, the store named and the store the printed commands name.
fn cmd_mpu_abort(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse_exact(args, MPU_ABORT_FLAGS).map_err(|refused| {
        format!(
            "wyrd mpu abort: {refused}. It takes --upload-id, --data-dir, --metadata-backend, \
             --log-level and --log-format, each at most once and with a value, and judges no \
             clock; it aborts exactly one session per invocation."
        )
    })?;
    if let Some(stray) = parsed.positional(0) {
        return Err(format!(
            "wyrd mpu abort: unexpected positional argument `{stray}`. This command takes flags \
             only: name the session with --upload-id."
        )
        .into());
    }
    let raw = parsed
        .flag("upload-id")
        .ok_or("wyrd mpu abort: --upload-id ID is required; it names the one session to abort")?;
    let upload = UploadId::new(raw).map_err(|refused| {
        format!(
            "wyrd mpu abort: `{raw}` is not an upload id ({refused}); it names exactly one \
             session, so no pattern or wildcard is accepted"
        )
    })?;
    let backend = resolve_backend(&parsed)?;
    if backend != MetadataBackend::Redb && parsed.flag("data-dir").is_some() {
        return Err(format!(
            "wyrd mpu abort: --data-dir names a local redb store, but the metadata backend is \
             {}, whose address comes from the environment, so the directory would be ignored. \
             Drop --data-dir, or pass --metadata-backend redb.",
            backend.flag_value()
        )
        .into());
    }
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let data_dir = if backend == MetadataBackend::Redb {
        absolute_path("--data-dir", data_dir)?
    } else {
        data_dir.to_owned()
    };
    let store = reaper_store_name(backend, &data_dir);
    let spelling = store_spelling(backend, &data_dir)?;
    let runtime = tokio_runtime()?;
    let outcome = runtime.block_on(operator_abort_over_backend(backend, &data_dir, &upload))?;
    report_operator_abort(&upload, &store, &spelling, &outcome)
}

/// `path`, given as `what` (a flag or an environment variable), made absolute against this
/// process's working directory, as an open of it would resolve it ([`std::path::absolute`]: no
/// symlink followed, nothing on disk read). A `wyrd mpu` verb opens, names or prints that one
/// path, so the commands it prints act on the store it acted on from whatever directory they are
/// run in; a path that resolves to no UTF-8 spelling is refused, before the store is opened, since
/// those commands could not name it.
fn absolute_path(what: &str, path: &str) -> Result<String, BoxError> {
    let absolute = std::path::absolute(path)
        .map_err(|fault| format!("wyrd mpu: cannot resolve {what} {path}: {fault}"))?;
    absolute.into_os_string().into_string().map_err(|path| {
        format!(
            "wyrd mpu: {what} resolves to {}, which is not UTF-8, so the commands this verb \
             prints could not name it",
            Path::new(&path).display()
        )
        .into()
    })
}

/// Open the store the cluster wrote for `backend` and run [`operator_abort`] once over it, as
/// [`run_reaper_once_over_backend`] opens it. A redb store must already exist: aborting in a store
/// this command had just created would report a session absent from a store that is not the
/// cluster's.
async fn operator_abort_over_backend(
    backend: MetadataBackend,
    data_dir: &str,
    upload: &UploadId,
) -> Result<OperatorAbortOutcome, BoxError> {
    let outcome = match backend {
        MetadataBackend::Redb => {
            let meta = open_existing_local_meta_redb_for(
                data_dir,
                "wyrd mpu abort",
                "The abort acts on the store a cluster already wrote and creates none.",
            )?;
            operator_abort(&meta, upload).await?
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            operator_abort(&meta, upload).await?
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            operator_abort(&meta, upload).await?
        }
    };
    Ok(outcome)
}

/// How a command `wyrd mpu abort` prints names the store the abort acted on, so that it acts on
/// that same store from any shell and any working directory ([`store_spelling`]): the backend by
/// name, whether a flag or the environment chose it; for redb the directory, absolute; for a
/// networked backend the environment variables its open reads how to reach the store from, with
/// the values they resolved to, since the environment the abort ran in may have been scoped to
/// that one command.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoreSpelling {
    /// The `--metadata-backend` value.
    backend: &'static str,
    /// The redb `--data-dir`, absolute; `None` for a networked backend, which takes none.
    data_dir: Option<String>,
    /// Each variable a networked backend's open reads, in order, and the value it resolved to;
    /// empty for redb.
    environment: Vec<(&'static str, String)>,
}

impl StoreSpelling {
    /// `wyrd <words>` over this store, as one POSIX-shell line: the environment as assignments
    /// scoped to the command, before it, and every value quoted ([`shell_quoted`]).
    fn command(&self, words: &str) -> String {
        let mut line = String::new();
        for (variable, value) in &self.environment {
            line.push_str(&format!("{variable}={} ", shell_quoted(value)));
        }
        line.push_str(&format!("wyrd {words} --metadata-backend {}", self.backend));
        if let Some(dir) = &self.data_dir {
            line.push_str(&format!(" --data-dir {}", shell_quoted(dir)));
        }
        line
    }
}

/// The [`StoreSpelling`] of the store an abort over `backend` opens: redb's `data_dir` (already
/// absolute, [`absolute_path`]); TiKV's PD endpoints as [`open_tikv_meta`] parses them; for
/// FoundationDB, the cluster file and the external-client directory ([`path_environment`]).
/// Each is read from an environment this process never changes, as [`reaper_store_name`] reads
/// it, so the store spelled is the store opened. A PD address that does not resolve is spelled as
/// none: the open refuses it before anything is printed. A FoundationDB path that resolves to no
/// UTF-8 spelling is refused here, before the store is opened.
fn store_spelling(backend: MetadataBackend, data_dir: &str) -> Result<StoreSpelling, BoxError> {
    let (data_dir, environment) = match backend {
        MetadataBackend::Redb => (Some(data_dir.to_owned()), Vec::new()),
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => (
            None,
            std::env::var(TIKV_PD_ENDPOINTS_ENV)
                .ok()
                .as_deref()
                .map(parse_endpoints)
                .and_then(Result::ok)
                .map(|endpoints| (TIKV_PD_ENDPOINTS_ENV, endpoints.join(",")))
                .into_iter()
                .collect(),
        ),
        // The two paths `connect()` reads, each as the driver resolves it: the cluster file (its
        // default when the variable is unset or blank), and the multi-version client's
        // external-client directory, when one is in effect.
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            use wyrd_metadata_fdb::config;
            let raw = |variable| std::env::var(variable).ok();
            (
                None,
                path_environment(vec![
                    (
                        config::CLUSTER_FILE_ENV,
                        Some(config::cluster_file(raw(config::CLUSTER_FILE_ENV))),
                    ),
                    (
                        config::EXTERNAL_CLIENT_DIR_ENV,
                        config::external_client_dir(raw(config::EXTERNAL_CLIENT_DIR_ENV)),
                    ),
                ])?,
            )
        }
    };
    Ok(StoreSpelling {
        backend: backend.flag_value(),
        data_dir,
        environment,
    })
}

/// The assignments of a printed command for `paths`: each an environment variable and the path
/// it resolved to, `None` where none is in effect, which is left out. Each path is made absolute
/// as the redb directory is ([`absolute_path`]), since a relative one is read against the working
/// directory and the printed command may be run from another, and one with no UTF-8 spelling is
/// refused. Only the `fdb` arm calls it, but it is compiled, and unit-tested, in every build.
#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
fn path_environment(
    paths: Vec<(&'static str, Option<String>)>,
) -> Result<Vec<(&'static str, String)>, BoxError> {
    paths
        .into_iter()
        .filter_map(|(variable, path)| path.map(|path| (variable, path)))
        .map(|(variable, path)| Ok((variable, absolute_path(variable, &path)?)))
        .collect()
}

/// `word` as one POSIX-shell word: in single quotes, each `'` in it closed, escaped and reopened.
fn shell_quoted(word: &str) -> String {
    format!("'{}'", word.replace('\'', r"'\''"))
}

/// Say what an operator abort did, on stderr and on the audit seam, and the exit it ends with:
/// [`operator_abort_answer`], and the audit line [`operator_abort_audit`] names, if any.
fn report_operator_abort(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorAbortOutcome,
) -> Result<ExitCode, BoxError> {
    if let Some(audit) = operator_abort_audit(outcome) {
        tracing::warn!(
            target: "wyrd.mpu",
            action = audit.action,
            upload = upload.as_str(),
            epoch = audit.epoch,
            "{}",
            audit.message
        );
    }
    let (succeeds, said) = operator_abort_answer(upload, store, spelling, outcome);
    if succeeds {
        eprintln!("wyrd mpu abort: {said}");
        Ok(ExitCode::SUCCESS)
    } else {
        Err(format!("mpu abort: {said}").into())
    }
}

/// The audit line of an operator abort ([`operator_abort_audit`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AbortAudit {
    /// The line's `action` field.
    action: &'static str,
    /// The epoch the session is `Aborting` at.
    epoch: u64,
    /// What the line says.
    message: &'static str,
}

/// The audit line for `outcome`: one wherever a fence of this abort may be what put the session
/// at `Aborting` — `operator-abort-fenced` for a fence the store acknowledged,
/// `operator-abort-fence-unattributed` for one found landed after an unknown outcome, which a
/// rival fence of the same bytes would leave the same — and none where nothing of it landed.
fn operator_abort_audit(outcome: &OperatorAbortOutcome) -> Option<AbortAudit> {
    match *outcome {
        OperatorAbortOutcome::Fenced { epoch } => Some(AbortAudit {
            action: "operator-abort-fenced",
            epoch,
            message: "an operator fenced an upload session to Aborting",
        }),
        OperatorAbortOutcome::FencedUnattributed { epoch } => Some(AbortAudit {
            action: "operator-abort-fence-unattributed",
            epoch,
            message: "an upload session is Aborting after an operator's fence of it whose \
                      outcome was unknown: that fence or a rival one of the same bytes landed",
        }),
        OperatorAbortOutcome::AlreadyAborting { .. }
        | OperatorAbortOutcome::Completed { .. }
        | OperatorAbortOutcome::NoSuchUpload
        | OperatorAbortOutcome::AbsentAfterDoubt => None,
    }
}

/// What `wyrd mpu abort` says for `outcome` over `store`, and whether it exits 0. It does while
/// the session is `Aborting`, and then names what to run next, both spelled for the store
/// ([`StoreSpelling::command`]): the teardown one-shot, and when to stop running it. That is a
/// condition on **this** upload — this same abort, run again, answering it absent — because a
/// one-shot pass reports on the whole store: another held session makes every pass `BLOCKED`
/// (exit 1) while this upload's teardown goes on. A pass that holds **this** upload will hold it
/// again, so that one sends the operator to the custodian over the whole fleet instead. It says
/// the abort fenced only for a commit the store acknowledged, and "nothing written" only where no
/// fence of it can have landed.
fn operator_abort_answer(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorAbortOutcome,
) -> (bool, String) {
    let teardown = spelling.command("custodian --reap-abandoned-uploads");
    let probe = spelling.command(&format!("mpu abort --upload-id {upload}"));
    let then = format!(
        "its teardown is the custodian's: run `{teardown}`, pass after pass, until `{probe}` \
         answers that upload {upload} is absent (its record mpu:{upload} deleted). A pass reports \
         on the whole store: one that is BLOCKED by held lines naming only other uploads has not \
         stalled this one, but one whose held lines name upload {upload} (a partial-fleet hold, \
         say) will not clear by repeating that metadata-only one-shot: stop it, and run the \
         custodian over the same store without --reap-abandoned-uploads, with --endpoints, \
         --ids and --failure-domains for the whole fleet"
    );
    match outcome {
        OperatorAbortOutcome::Fenced { epoch } => (
            true,
            format!(
                "upload {upload} fenced to Aborting@{epoch} with its retirement obligations \
                 [store: {store}]; {then}"
            ),
        ),
        OperatorAbortOutcome::FencedUnattributed { epoch } => (
            true,
            format!(
                "upload {upload} is Aborting@{epoch}, as a fence of this abort leaves it, but \
                 the store could not report that fence's outcome: this abort or a rival fence of \
                 the same bytes put it, with the same obligations [store: {store}]; {then}"
            ),
        ),
        OperatorAbortOutcome::AlreadyAborting { epoch } => (
            true,
            format!(
                "upload {upload} is already Aborting@{epoch}; nothing written [store: {store}]; \
                 {then}"
            ),
        ),
        OperatorAbortOutcome::Completed { epoch } => (
            false,
            format!(
                "upload {upload} is Completed@{epoch}, a terminal session: abort does not apply \
                 to a terminal session; nothing written [store: {store}]. If the custodian's \
                 reaper does not own its clock, so that no window will ever end it, authorize \
                 its expiry instead: `{}`",
                spelling.command(&format!("mpu expire --upload-id {upload}"))
            ),
        ),
        OperatorAbortOutcome::NoSuchUpload => (
            false,
            format!(
                "upload {upload} is absent: no session record mpu:{upload}, so there is nothing \
                 to abort; nothing written [store: {store}]"
            ),
        ),
        OperatorAbortOutcome::AbsentAfterDoubt => (
            false,
            format!(
                "upload {upload} is absent, read after a fence commit of this abort whose outcome \
                 the store could not report: possibly fenced and already torn down, and nothing \
                 is left to abort [store: {store}]"
            ),
        ),
    }
}

/// The flags `wyrd mpu expire` takes: exactly [`MPU_ABORT_FLAGS`], each at most once and with a
/// value ([`ParsedArgs::parse_exact`]). No clock-source flag: the clock the expiry judges
/// against is the one the deployed reaper is built with
/// ([`wyrd_core::multipart::WALL_CLOCK_SOURCE`], read inside [`operator_expire`]), and a flag
/// would be a second source of it.
const MPU_EXPIRE_FLAGS: &[&str] = MPU_ABORT_FLAGS;

/// `wyrd mpu expire --upload-id <ID> --data-dir <DIR>`: authorize the terminal delete of one
/// `Completed` session whose clock the custodian's reaper does not own, through
/// [`wyrd_core::multipart::expire::operator_expire`], over the store the cluster wrote
/// ([`resolve_backend`]; a redb store must already exist). FU-6's second verb (`0016:1905-1908`):
/// such a session's tombstone window is measured on a clock no custodian judges, and abort does
/// not apply to a terminal session.
///
/// It exits 0 when the session carries the authorization once it returns — written by this run,
/// found so after a commit of it whose outcome is unknown, or already — and 1, naming what it
/// found, when expiry does not apply (a session that is not `Completed`, one under the reaper's
/// own clock, or no record) or the expiry could not settle. It deletes nothing: the delete is the
/// retirement drain's, on its own schedule and with all its preconditions, and it prints the
/// one-shot that runs it over the same store and the command that says when this upload is gone
/// ([`StoreSpelling`]).
///
/// Its command line is read as strictly as `wyrd mpu abort`'s ([`cmd_mpu_abort`]), every refusal
/// before the store is opened: flags only, each of [`MPU_EXPIRE_FLAGS`] at most once and with a
/// value, so a second `--upload-id` is refused; a stray positional; `--data-dir` on a networked
/// backend; and a path the printed commands would carry that resolves to no UTF-8 spelling.
fn cmd_mpu_expire(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse_exact(args, MPU_EXPIRE_FLAGS).map_err(|refused| {
        format!(
            "wyrd mpu expire: {refused}. It takes --upload-id, --data-dir, --metadata-backend, \
             --log-level and --log-format, each at most once and with a value, and no clock \
             source (it judges against the clock the custodian's reaper owns); it authorizes \
             exactly one session per invocation."
        )
    })?;
    if let Some(stray) = parsed.positional(0) {
        return Err(format!(
            "wyrd mpu expire: unexpected positional argument `{stray}`. This command takes flags \
             only: name the session with --upload-id."
        )
        .into());
    }
    let raw = parsed.flag("upload-id").ok_or(
        "wyrd mpu expire: --upload-id ID is required; it names the one session to authorize",
    )?;
    let upload = UploadId::new(raw).map_err(|refused| {
        format!(
            "wyrd mpu expire: `{raw}` is not an upload id ({refused}); it names exactly one \
             session, so no pattern or wildcard is accepted"
        )
    })?;
    let backend = resolve_backend(&parsed)?;
    if backend != MetadataBackend::Redb && parsed.flag("data-dir").is_some() {
        return Err(format!(
            "wyrd mpu expire: --data-dir names a local redb store, but the metadata backend is \
             {}, whose address comes from the environment, so the directory would be ignored. \
             Drop --data-dir, or pass --metadata-backend redb.",
            backend.flag_value()
        )
        .into());
    }
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let data_dir = if backend == MetadataBackend::Redb {
        absolute_path("--data-dir", data_dir)?
    } else {
        data_dir.to_owned()
    };
    let store = reaper_store_name(backend, &data_dir);
    let spelling = store_spelling(backend, &data_dir)?;
    let runtime = tokio_runtime()?;
    let outcome = runtime.block_on(operator_expire_over_backend(backend, &data_dir, &upload))?;
    report_operator_expire(&upload, &store, &spelling, &outcome)
}

/// Open the store the cluster wrote for `backend` and run [`operator_expire`] once over it, as
/// [`operator_abort_over_backend`] opens it: a redb store must already exist.
async fn operator_expire_over_backend(
    backend: MetadataBackend,
    data_dir: &str,
    upload: &UploadId,
) -> Result<OperatorExpireOutcome, BoxError> {
    let outcome = match backend {
        MetadataBackend::Redb => {
            let meta = open_existing_local_meta_redb_for(
                data_dir,
                "wyrd mpu expire",
                "The expiry acts on the store a cluster already wrote and creates none.",
            )?;
            operator_expire(&meta, upload).await?
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            operator_expire(&meta, upload).await?
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            operator_expire(&meta, upload).await?
        }
    };
    Ok(outcome)
}

/// Say what an operator expiry did, on stderr and on the audit seam, and the exit it ends with:
/// [`operator_expire_answer`], and the audit line [`operator_expire_audit`] names, if any.
fn report_operator_expire(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorExpireOutcome,
) -> Result<ExitCode, BoxError> {
    if let Some(audit) = operator_expire_audit(outcome) {
        tracing::warn!(
            target: "wyrd.mpu",
            action = audit.action,
            upload = upload.as_str(),
            epoch = audit.epoch,
            "{}",
            audit.message
        );
    }
    let (succeeds, said) = operator_expire_answer(upload, store, spelling, outcome);
    if succeeds {
        eprintln!("wyrd mpu expire: {said}");
        Ok(ExitCode::SUCCESS)
    } else {
        Err(format!("mpu expire: {said}").into())
    }
}

/// The audit line for `outcome`: one wherever a commit of this expiry may be what put the
/// authorization on the session — `operator-expire-authorized` for one the store acknowledged,
/// `operator-expire-authorized-unattributed` for one found landed after an unknown outcome,
/// which a rival expiry of the same bytes would leave the same — and none where nothing of it
/// landed. The line's shape is the abort's ([`AbortAudit`]).
fn operator_expire_audit(outcome: &OperatorExpireOutcome) -> Option<AbortAudit> {
    match *outcome {
        OperatorExpireOutcome::Authorized { epoch } => Some(AbortAudit {
            action: "operator-expire-authorized",
            epoch,
            message: "an operator authorized the expiry of a Completed upload session",
        }),
        OperatorExpireOutcome::AuthorizedUnattributed { epoch } => Some(AbortAudit {
            action: "operator-expire-authorized-unattributed",
            epoch,
            message: "a Completed upload session carries an expiry authorization after an \
                      operator's commit of it whose outcome was unknown: that commit or a rival \
                      one of the same bytes landed",
        }),
        OperatorExpireOutcome::AlreadyAuthorized { .. }
        | OperatorExpireOutcome::NotCompleted { .. }
        | OperatorExpireOutcome::LocalClock { .. }
        | OperatorExpireOutcome::NoSuchUpload
        | OperatorExpireOutcome::AbsentAfterDoubt => None,
    }
}

/// What `wyrd mpu expire` says for `outcome` over `store`, and whether it exits 0. It does while
/// the session carries the authorization, and then names what to run next, both spelled for the
/// store ([`StoreSpelling::command`]): the one-shot whose terminal delete ends the session, and
/// when to stop running it — this same expiry, run again, answering the upload absent. It says
/// the expiry authorized only for a commit the store acknowledged, and "nothing written" only
/// where no commit of it can have landed.
fn operator_expire_answer(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorExpireOutcome,
) -> (bool, String) {
    let delete = spelling.command("custodian --reap-abandoned-uploads");
    let probe = spelling.command(&format!("mpu expire --upload-id {upload}"));
    let then = format!(
        "the custodian ends it: run `{delete}`, pass after pass, until `{probe}` answers that \
         upload {upload} is absent (its record mpu:{upload} deleted and its admission slot \
         released). The delete waits until no retire: obligation names the session and its \
         owned staging entries are gone; once it lands, a retried Complete of this upload \
         answers NoSuchUpload rather than the recorded publication. A pass reports on the whole \
         store: one that is BLOCKED by held lines naming only other uploads has not stalled \
         this one, but held lines naming upload {upload} will not clear by repeating the \
         one-shot, and say what needs repair"
    );
    match outcome {
        OperatorExpireOutcome::Authorized { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch}, and its expiry is authorized \
                 [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::AuthorizedUnattributed { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch} with its expiry authorized, as a commit of \
                 this expiry leaves it, but the store could not report that commit's outcome: \
                 this expiry or a rival one of the same bytes put it [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::AlreadyAuthorized { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch}, and its expiry was already authorized; \
                 nothing written [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::NotCompleted { state, epoch } => {
            let exit = if *state == "Aborting" {
                "an Aborting session's teardown is the custodian's, and reads no clock, so there \
                 is nothing to authorize"
                    .to_owned()
            } else {
                format!(
                    "a session that has not completed is ended by `{}`",
                    spelling.command(&format!("mpu abort --upload-id {upload}"))
                )
            };
            (
                false,
                format!(
                    "upload {upload} is {state}@{epoch}: expire applies only to a Completed \
                     session; nothing written [store: {store}]; {exit}"
                ),
            )
        }
        OperatorExpireOutcome::LocalClock {
            clock_source,
            epoch,
        } => (
            false,
            format!(
                "upload {upload} is Completed@{epoch} under clock_source {clock_source:?}, the \
                 clock the custodian's reaper owns: its tombstone window is the custodian's to \
                 judge, so expire does not apply; nothing written [store: {store}]"
            ),
        ),
        OperatorExpireOutcome::NoSuchUpload => (
            false,
            format!(
                "upload {upload} is absent: no session record mpu:{upload}, so there is nothing \
                 to expire; nothing written [store: {store}]"
            ),
        ),
        OperatorExpireOutcome::AbsentAfterDoubt => (
            false,
            format!(
                "upload {upload} is absent, read after an authorization commit of this expiry \
                 whose outcome the store could not report: possibly authorized and already \
                 ended, and nothing is left to expire [store: {store}]"
            ),
        ),
    }
}

/// The flags that take **no value** — `--flag`, not `--flag value`.
///
/// An allowlist, deliberately, rather than "a flag whose next token starts with `--` is a
/// boolean": that inference would also make a *dangling* value flag (`wyrd demo --log-level`)
/// silently parse as `true` instead of failing, which is precisely the hole the #531 guard
/// test exists to keep shut. A flag is valueless only if it says so here.
const VALUELESS_FLAGS: &[&str] = [
    "reconcile-after-restore",
    "gc-expired-pending",
    "reap-abandoned-uploads",
]
.as_slice();

/// Positional arguments plus `--flag value` pairs (and the valueless flags above).
struct ParsedArgs {
    positionals: Vec<String>,
    flags: HashMap<String, String>,
}

impl ParsedArgs {
    fn parse(args: &[String]) -> Result<Self, BoxError> {
        let mut positionals = Vec::new();
        let mut flags = HashMap::new();
        let mut i = 0;
        while i < args.len() {
            if let Some(name) = args[i].strip_prefix("--") {
                if VALUELESS_FLAGS.contains(&name) {
                    flags.insert(name.to_string(), "true".to_string());
                    i += 1;
                    continue;
                }
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| format!("flag `--{name}` needs a value"))?;
                flags.insert(name.to_string(), value.clone());
                i += 2;
            } else {
                positionals.push(args[i].clone());
                i += 1;
            }
        }
        Ok(Self { positionals, flags })
    }

    /// [`Self::parse`] for a command that writes to the store and so must not guess at its
    /// command line: every flag is one of `known`, every one of which takes a value, and is given
    /// at most once, followed by its value. A value that is missing, empty or itself spelled as a
    /// flag (`--data-dir --bogus`) is refused rather than taken, so an unknown flag cannot hide as
    /// another flag's value. Read token by token, before anything is opened; positionals are left
    /// for the command to refuse.
    fn parse_exact(args: &[String], known: &[&str]) -> Result<Self, BoxError> {
        let mut seen: Vec<&str> = Vec::new();
        let mut tokens = args.iter();
        while let Some(token) = tokens.next() {
            let Some(name) = token.strip_prefix("--") else {
                continue;
            };
            if !known.contains(&name) {
                return Err(format!("unknown flag `--{name}`").into());
            }
            if seen.contains(&name) {
                return Err(format!("`--{name}` is given more than once").into());
            }
            seen.push(name);
            match tokens.next() {
                Some(value) if !value.is_empty() && !value.starts_with("--") => {}
                _ => return Err(format!("flag `--{name}` needs a value").into()),
            }
        }
        Self::parse(args)
    }

    fn positional(&self, index: usize) -> Option<&str> {
        self.positionals.get(index).map(String::as_str)
    }

    fn flag(&self, name: &str) -> Option<&str> {
        self.flags.get(name).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The probe's default bind follows `--bind`'s interface at the stable probe port:
    /// a wildcard data bind must yield a wildcard probe (a container-loopback probe is
    /// unreachable by every supervisor that dials the pod IP — Codex P1 on #587), and a
    /// loopback data bind must keep a loopback probe (the derivation never exposes an
    /// interface the operator did not already choose).
    #[test]
    fn the_default_health_bind_follows_the_data_bind_interface() {
        let wildcard = default_health_bind("0.0.0.0:50051".parse().unwrap());
        assert_eq!(wildcard, "0.0.0.0:50052".parse().unwrap());
        let loopback = default_health_bind("127.0.0.1:50051".parse().unwrap());
        assert_eq!(loopback, "127.0.0.1:50052".parse().unwrap());
        // The interface follows --bind; the PORT is the stable documented probe port —
        // independent of the data port, so a nonstandard data port cannot collide.
        let odd_port = default_health_bind("10.0.1.7:9000".parse().unwrap());
        assert_eq!(odd_port, "10.0.1.7:50052".parse().unwrap());
        // IPv6 data binds derive IPv6 probe binds.
        let v6 = default_health_bind("[::]:50051".parse().unwrap());
        assert_eq!(v6, "[::]:50052".parse().unwrap());
        // A scoped link-local bind KEEPS its scope: the scope names the interface, and
        // a derived `[fe80::1]:50052` without it commonly cannot bind at all.
        let scoped = default_health_bind("[fe80::1%2]:50051".parse().unwrap());
        assert_eq!(scoped, "[fe80::1%2]:50052".parse().unwrap());
        match scoped {
            std::net::SocketAddr::V6(v6) => assert_eq!(v6.scope_id(), 2),
            std::net::SocketAddr::V4(_) => unreachable!("a v6 bind derives a v6 probe"),
        }
    }

    /// The probe may never silently share the data listener's socket: a data bind ON
    /// the stable probe port derives an identical address (Codex P2 on #587), and an
    /// explicit `--health-bind` equal to `--bind` is the same mistake spelled out —
    /// both must refuse at parse with the fix named, not surface later as a bare
    /// `EADDRINUSE` from the second bind.
    #[test]
    fn a_probe_data_address_collision_refuses_at_parse() {
        // Derived collision: data plane parked on the stable probe port.
        let err = resolve_health_bind(None, "10.0.1.7:50052".parse().unwrap())
            .expect_err("a derived collision must refuse");
        assert!(err.contains("--health-bind") && err.contains("collides with --bind"));
        // Explicit collision.
        resolve_health_bind(Some("10.0.1.7:50051"), "10.0.1.7:50051".parse().unwrap())
            .expect_err("an explicit collision must refuse");
        // The healthy paths still resolve: derived...
        assert_eq!(
            resolve_health_bind(None, "0.0.0.0:50051".parse().unwrap()).unwrap(),
            "0.0.0.0:50052".parse().unwrap()
        );
        // ...and explicit.
        assert_eq!(
            resolve_health_bind(Some("10.0.1.7:9000"), "10.0.1.7:50051".parse().unwrap()).unwrap(),
            "10.0.1.7:9000".parse().unwrap()
        );
    }

    /// The collision guard must see through wildcards: a wildcard listener occupies its
    /// port on EVERY interface, so `--bind 0.0.0.0:50051 --health-bind 127.0.0.1:50051`
    /// fails at the second bind despite unequal addresses (Codex P2 on #587) — in either
    /// direction. Distinct concrete IPs on one port coexist and must stay accepted.
    #[test]
    fn wildcard_probe_data_overlaps_refuse_and_distinct_ips_coexist() {
        // Wildcard data listener vs loopback probe, same port: refused.
        resolve_health_bind(Some("127.0.0.1:50051"), "0.0.0.0:50051".parse().unwrap())
            .expect_err("a wildcard data bind occupies the probe's port on every interface");
        // The mirror image: wildcard probe vs concrete data bind, same port.
        resolve_health_bind(Some("0.0.0.0:50051"), "10.0.1.7:50051".parse().unwrap())
            .expect_err("a wildcard probe bind would collide with the data listener");
        // Distinct concrete IPs on one port genuinely coexist: accepted.
        assert_eq!(
            resolve_health_bind(Some("10.0.1.8:50051"), "10.0.1.7:50051".parse().unwrap()).unwrap(),
            "10.0.1.8:50051".parse().unwrap()
        );
        // Families are distinguished: an IPv4 wildcard never covers an IPv6 listener,
        // so 0.0.0.0 + [::1] on one port coexist...
        assert_eq!(
            resolve_health_bind(Some("[::1]:50051"), "0.0.0.0:50051".parse().unwrap()).unwrap(),
            "[::1]:50051".parse().unwrap()
        );
        // ...and the [::]-vs-IPv4 pair is NOT refused at parse — whether it collides
        // depends on the host's IPV6_V6ONLY posture, so the CLI warns and lets the
        // actual bind adjudicate. The risk predicate itself is pinned separately.
        assert!(
            resolve_health_bind(Some("127.0.0.1:50051"), "[::]:50051".parse().unwrap()).is_ok(),
            "a platform-dependent overlap must not hard-refuse at parse"
        );
    }

    /// The dual-stack risk predicate: fires only for an IPv6 wildcard sharing a port
    /// across families (either direction) — the one pair whose collision depends on
    /// the host's `IPV6_V6ONLY` posture and therefore WARNS instead of refusing.
    #[test]
    fn dual_stack_overlap_risk_fires_only_for_the_v6_wildcard_cross_family() {
        let risk =
            |a: &str, b: &str| dual_stack_overlap_risk(a.parse().unwrap(), b.parse().unwrap());
        assert!(risk("[::]:50051", "127.0.0.1:50051"));
        assert!(risk("10.0.1.7:50051", "[::]:50051"));
        // A concrete v6 address, a v4 wildcard, or distinct ports: no dual-stack risk.
        assert!(!risk("[::1]:50051", "0.0.0.0:50051"));
        assert!(!risk("0.0.0.0:50051", "[::1]:50051"));
        assert!(!risk("[::]:50052", "127.0.0.1:50051"));
        // Same-family pairs are binds_collide's business, not this predicate's.
        assert!(!risk("0.0.0.0:50051", "127.0.0.1:50051"));
    }

    /// Scoped link-local IPv6 addresses collide only when the SCOPE matches too:
    /// `[fe80::1%2]` and `[fe80::1%3]` are one `Ipv6Addr` on two different interfaces
    /// and coexist — comparing `.ip()` alone would declare a false certain collision.
    #[test]
    fn scoped_ipv6_binds_collide_only_within_one_scope() {
        let collide = |a: &str, b: &str| binds_collide(a.parse().unwrap(), b.parse().unwrap());
        assert!(!collide("[fe80::1%2]:50051", "[fe80::1%3]:50051"));
        assert!(collide("[fe80::1%2]:50051", "[fe80::1%2]:50051"));
    }

    /// A `:0` probe port binds an OS-assigned ephemeral port that nothing exposes — the
    /// startup log and `health_bind()` keep reporting `:0` while the real listener sits
    /// where no supervisor can discover it (Codex P2 on #587). Refused at parse.
    #[test]
    fn an_ephemeral_probe_port_refuses_at_parse() {
        let err = resolve_health_bind(Some("127.0.0.1:0"), "127.0.0.1:50051".parse().unwrap())
            .expect_err("port 0 must refuse — an undiscoverable probe defeats its purpose");
        assert!(err.contains("concrete port"));
    }

    /// The reaper one-shot (#625) is refused with each flag it would have to ignore, named in
    /// the refusal, and with none of them it is not refused. The flags that only tune the loop
    /// are not among them.
    #[test]
    fn the_reaper_one_shot_refuses_each_flag_it_would_ignore() {
        let parse = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
            ParsedArgs::parse(&args).expect("the arguments parse")
        };
        for (flag, args) in [
            ("--gc-expired-pending", &["--gc-expired-pending"][..]),
            ("--endpoints", &["--endpoints", "http://127.0.0.1:9"]),
            ("--ids", &["--ids", "1"]),
            ("--failure-domains", &["--failure-domains", "rack-a"]),
        ] {
            let refusal = reaper_one_shot_conflict(&parse(args))
                .unwrap_or_else(|| panic!("{flag} is refused"));
            assert!(
                refusal.contains(&format!(
                    "--reap-abandoned-uploads cannot be combined with {flag}:"
                )),
                "{refusal}"
            );
            assert!(
                refusal.contains(&format!("{flag} would be silently ignored")),
                "{refusal}"
            );
        }
        for accepted in [
            &["--reap-abandoned-uploads"][..],
            &["--data-dir", "d", "--zone", "z", "--reap-abandoned-uploads"],
            &["--interval-secs", "5", "--connect-timeout-secs", "5"],
        ] {
            assert_eq!(reaper_one_shot_conflict(&parse(accepted)), None);
        }
    }

    /// The reaper one-shot opens a redb store only where one already is. A data dir with no
    /// `meta.redb`, and one whose `meta.redb` is a zero-length file, are each refused by path with
    /// what was found there, and left as they were; an existing store is opened and named for
    /// the outcome line by that same path.
    #[test]
    fn the_reaper_one_shot_opens_only_a_store_that_exists() {
        let dir = tempfile::tempdir().expect("temp dir");
        let data_dir = dir.path().to_str().expect("a utf-8 temp path");
        let path = dir.path().join("meta.redb");
        let refusal = |found: &str| {
            let refused = open_existing_local_meta_redb(data_dir)
                .err()
                .expect("no store yet")
                .to_string();
            assert!(
                refused.contains(&format!(
                    "no metadata store at {}: {found}.",
                    path.display()
                )),
                "{refused}"
            );
            assert!(refused.contains("creates none"), "{refused}");
            assert!(refused.contains("Check --data-dir"), "{refused}");
        };

        refusal("no file is there");
        assert!(!path.exists(), "the refusal created nothing");

        // The file a creating open would take for a new store: refused the same way, and still
        // empty afterwards — no database was initialized in it.
        std::fs::File::create(&path).expect("a zero-length file");
        refusal("the file is empty");
        assert_eq!(std::fs::metadata(&path).expect("still there").len(), 0);
        std::fs::remove_file(&path).expect("the empty file is removed");

        drop(open_local_meta_redb(data_dir).expect("a writer creates the store"));
        assert!(path.exists());
        let held = open_existing_local_meta_redb(data_dir).expect("the store is there now");
        assert_eq!(
            reaper_store_name(MetadataBackend::Redb, data_dir),
            format!("redb at {}", path.display())
        );

        // A store that is there and cannot be opened is not said to be missing: the store's own
        // error comes back as it is.
        let locked = open_existing_local_meta_redb(data_dir)
            .err()
            .expect("the first handle holds the lock")
            .to_string();
        assert!(!locked.contains("no metadata store at"), "{locked}");
        drop(held);
    }

    /// The outcome line of the reaper one-shot names WHICH networked store it ran on, not only
    /// its backend: two configurations give two names, and two spellings of one give one. The
    /// arms of [`reaper_store_name`] that call these are compiled only with their backends.
    #[test]
    fn the_reaper_one_shot_names_which_networked_store_it_ran_on() {
        let here = tikv_store_name(Some("http://pd-a:2379,http://pd-b:2379"));
        let there = tikv_store_name(Some("http://pd-z:2379"));
        assert_eq!(here, "tikv at PD http://pd-a:2379,http://pd-b:2379");
        assert_eq!(there, "tikv at PD http://pd-z:2379");
        assert_ne!(here, there, "two clusters, two names");
        // The name is the list the open connects with, so spacing does not make a second store.
        assert_eq!(
            tikv_store_name(Some(" http://pd-a:2379 , http://pd-b:2379,")),
            here
        );
        // No endpoint to name is said, never printed as a cluster.
        for nothing in [None, Some(""), Some(" , ")] {
            assert_eq!(
                tikv_store_name(nothing),
                "tikv, with WYRD_TIKV_PD_ENDPOINTS naming no PD endpoint"
            );
        }

        let packaged = fdb_store_name("/etc/foundationdb/fdb.cluster");
        let staging = fdb_store_name("/srv/staging/fdb.cluster");
        assert_eq!(
            packaged,
            "fdb at cluster file /etc/foundationdb/fdb.cluster"
        );
        assert_eq!(staging, "fdb at cluster file /srv/staging/fdb.cluster");
        assert_ne!(packaged, staging, "two cluster files, two names");
    }

    /// The `tikv` arm itself: the name is built from the variable the open reads. Whatever this
    /// process's environment holds, the arm says exactly that — worked out here from the
    /// variable's literal name, not through the constant the arm uses.
    #[cfg(feature = "tikv")]
    #[test]
    fn the_tikv_arm_names_the_pd_endpoints_this_process_would_connect_to() {
        let expected = match std::env::var("WYRD_TIKV_PD_ENDPOINTS") {
            Ok(raw) if raw.split(',').any(|endpoint| !endpoint.trim().is_empty()) => format!(
                "tikv at PD {}",
                raw.split(',')
                    .map(str::trim)
                    .filter(|endpoint| !endpoint.is_empty())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            _ => "tikv, with WYRD_TIKV_PD_ENDPOINTS naming no PD endpoint".to_owned(),
        };
        assert_eq!(reaper_store_name(MetadataBackend::Tikv, "unused"), expected);
    }

    /// The `fdb` arm itself: the cluster file `connect()` would use — the variable's value, or
    /// the package default when it is unset or blank — worked out here from the literal names.
    #[cfg(feature = "fdb")]
    #[test]
    fn the_fdb_arm_names_the_cluster_file_this_process_would_connect_with() {
        let cluster_file = match std::env::var("WYRD_FDB_CLUSTER_FILE") {
            Ok(path) if !path.trim().is_empty() => path.trim().to_owned(),
            _ => "/etc/foundationdb/fdb.cluster".to_owned(),
        };
        assert_eq!(
            reaper_store_name(MetadataBackend::Fdb, "unused"),
            format!("fdb at cluster file {cluster_file}")
        );
    }

    /// The #551 one-shot is a VALUELESS flag — and adding it must not weaken the guard that a
    /// dangling VALUE flag still fails (#531). Both halves, because the tempting shortcut
    /// ("a flag whose next token is missing or starts with `--` is a boolean") would silently
    /// turn `wyrd demo --log-level` into `log-level=true` and reopen exactly that hole.
    #[test]
    fn the_restore_one_shot_is_valueless_but_value_flags_still_demand_a_value() {
        let args: Vec<String> = ["--zone", "z", "--reconcile-after-restore"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let parsed = ParsedArgs::parse(&args).expect("a valueless flag must parse without a value");
        assert!(
            parsed.flag("reconcile-after-restore").is_some(),
            "--reconcile-after-restore must be recognised with no value"
        );
        // The #557 gate's arming flag is valueless too — and absent means absent, which is what
        // `cmd_custodian` maps to `ExpiredPendingPolicy::Defer`.
        assert!(
            parsed.flag("gc-expired-pending").is_none(),
            "--gc-expired-pending must not be conjured from arguments that never passed it"
        );
        let armed: Vec<String> = ["--gc-expired-pending"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let armed = ParsedArgs::parse(&armed).expect("--gc-expired-pending parses without a value");
        assert!(
            armed.flag("gc-expired-pending").is_some(),
            "--gc-expired-pending must be recognised with no value"
        );
        assert_eq!(
            parsed.flag("zone"),
            Some("z"),
            "value flags still take values"
        );

        // ...and the flag ORDER must not matter: valueless flag first, value flag after.
        let args: Vec<String> = ["--reconcile-after-restore", "--zone", "z"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let parsed =
            ParsedArgs::parse(&args).expect("valueless flag must not swallow the next flag");
        assert!(parsed.flag("reconcile-after-restore").is_some());
        assert_eq!(
            parsed.flag("zone"),
            Some("z"),
            "the valueless flag must not consume `--zone` as its value"
        );

        // The #531 guard, unchanged: a VALUE flag with no value is still an error.
        let dangling: Vec<String> = vec!["--log-level".to_string()];
        assert!(
            ParsedArgs::parse(&dangling).is_err(),
            "a dangling value flag must still FAIL — inferring `true` here is the hole #531 closed"
        );
    }

    /// **A dangling log flag fails at startup, on EVERY subcommand — `demo` included**
    /// (#531 review).
    ///
    /// `install_logging` used to swallow a `ParsedArgs` failure and fall back to the defaults,
    /// on the reasoning that "the subcommand will report it properly". True for every role that
    /// re-parses its tail — and FALSE for `demo`, which the dispatcher calls as `cmd_demo()`
    /// with no args at all. So `wyrd demo --log-level` (value missing) installed the default
    /// config and exited 0: the typo vanished, in the very PR whose point is that a malformed
    /// log option stops the process.
    ///
    /// Mutation guard: restore the `Err(_) => LogConfig::default()` arm and the `demo` case
    /// below goes green while the others stay green — which is exactly how the hole survived.
    #[test]
    fn a_flag_without_a_value_fails_logging_setup_on_every_subcommand() {
        let argv = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        // `demo` is the one that mattered: it never re-parses its tail, so nothing downstream
        // would have caught this.
        assert!(
            install_logging(&argv(&["demo", "--log-level"])).is_err(),
            "`wyrd demo --log-level` (no value) must FAIL — `demo` never re-parses its tail, so \
             if logging setup swallows this the typo is silently ignored and the process exits 0",
        );
        // …and the roles that do re-parse still fail here, before any of them runs.
        assert!(install_logging(&argv(&["s3", "--log-format"])).is_err());
        assert!(install_logging(&argv(&["custodian", "--zone"])).is_err());

        // A well-formed invocation is unaffected — the check rejects malformed argv, not flags
        // it does not recognise (a subcommand's own unknown-flag handling is its business).
        assert!(install_logging(&argv(&["demo"])).is_ok());
        assert!(install_logging(&argv(&["s3", "--log-level", "warn"])).is_ok());
        assert!(install_logging(&argv(&[
            "custodian",
            "--zone",
            "z0",
            "--interval-secs",
            "15"
        ]))
        .is_ok(),);
    }

    /// `parse_durability` — `:95` `==`/`||` and `:110` `k == 0`. Pin every form:
    /// the two `none` aliases, a real `rs(k,m)`, the `k == 0` refusal, and a
    /// non-form. `!=`/`&&` on the alias test, or `!=` on the `k == 0` guard, each
    /// flip one of these outcomes.
    #[test]
    fn parse_durability_maps_each_form() {
        assert_eq!(parse_durability("none").unwrap(), EcScheme::None);
        assert_eq!(parse_durability("replication(1)").unwrap(), EcScheme::None);
        assert_eq!(
            parse_durability("rs(2,1)").unwrap(),
            EcScheme::ReedSolomon { k: 2, m: 1 }
        );
        assert!(parse_durability("rs(0,1)").is_err(), "k must be at least 1");
        assert!(parse_durability("nonsense").is_err());
    }

    /// `require_aligned_topology` — the custodian rejects fabricated topology. With
    /// `--endpoints` present, BOTH `--ids` and `--failure-domains` must be supplied
    /// one-per-endpoint; a missing / short / long list is an error (never a positional
    /// `id = index` / `domain = URL` fallback, which could collapse two real failure
    /// domains into one and defeat cross-domain durability). Only exact alignment passes.
    #[test]
    fn require_aligned_topology_rejects_missing_or_mismatched_lists() {
        let d = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        // Exact one-per-endpoint alignment is the ONLY accepted shape.
        assert!(require_aligned_topology(2, &[7, 9], &d(&["rack-a", "rack-b"])).is_ok());

        // Missing --ids entirely (the brief's canonical `wyrd custodian --otlp-endpoint …`
        // command, which omits topology): rejected, not fabricated positionally.
        assert!(require_aligned_topology(2, &[], &d(&["rack-a", "rack-b"])).is_err());
        // Missing --failure-domains entirely: rejected.
        assert!(require_aligned_topology(2, &[7, 9], &d(&[])).is_err());
        // Short / long lists (a typo dropping or adding an entry): rejected.
        assert!(require_aligned_topology(3, &[7, 9], &d(&["a", "b", "c"])).is_err());
        assert!(require_aligned_topology(2, &[7, 9, 11], &d(&["a", "b"])).is_err());
        assert!(require_aligned_topology(2, &[7, 9], &d(&["a", "b", "c"])).is_err());
    }

    /// `parse_endpoints` — `:413` `delete !`. The `!s.is_empty()` filter drops
    /// blank entries and KEEPS the rest; deleting the `!` keeps only the blanks, so
    /// every real endpoint list collapses to empty and errors.
    #[test]
    fn parse_endpoints_splits_trims_and_rejects_empty() {
        assert_eq!(
            parse_endpoints("http://a, http://b").unwrap(),
            vec!["http://a".to_string(), "http://b".to_string()]
        );
        assert_eq!(
            parse_endpoints("http://only").unwrap(),
            vec!["http://only".to_string()]
        );
        assert!(parse_endpoints("").is_err(), "no endpoints is an error");
        assert!(
            parse_endpoints("  ,  ").is_err(),
            "only-blank entries is an error"
        );
    }

    /// `ParsedArgs::parse` — `:585` `+= -> *=` on the flag branch's `i += 2`. A
    /// `--flag value` consumes BOTH tokens; `*=` (or the positional branch's
    /// `i *= 1`) leaves the value behind as a stray positional (or loops). Pin that
    /// a flag's value is not a positional.
    #[test]
    fn parsed_args_consumes_flag_value_pairs() {
        let args: Vec<String> = ["a", "--k", "v", "b"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let parsed = ParsedArgs::parse(&args).unwrap();
        assert_eq!(
            parsed.positionals,
            vec!["a".to_string(), "b".to_string()],
            "a flag consumes its value; the value is not a positional"
        );
        assert_eq!(parsed.flag("k"), Some("v"));
    }

    /// `chunk_id_minter` — `:375` `<<`. The id packs the inode into the high 64
    /// bits with the sequence in the low bits; `>>` drops the inode entirely.
    /// (The sibling `| -> ^` is an equivalent mutant — non-overlapping bit ranges
    /// — handled in the equivalent-mutant declaration.)
    #[test]
    fn chunk_id_minter_packs_inode_in_the_high_bits() {
        let mut mint = chunk_id_minter(5);
        assert_eq!(
            mint(),
            5u128 << 64,
            "first id: inode in the high bits, seq 0"
        );
        assert_eq!(mint(), (5u128 << 64) | 1, "seq increments in the low bits");
    }

    /// `:46` `<<` — the default chunk size is 1 MiB; `>>` collapses it to 0.
    #[test]
    fn default_chunk_size_is_one_mib() {
        assert_eq!(DEFAULT_CHUNK_SIZE, 1 << 20);
    }

    /// `wyrd s3 --chunk-size` (#738): the accept/refuse decision, pinned in-process. The
    /// binding test drives the built binary (`tests/s3_chunk_size_flag.rs`); this one makes
    /// the same decision visible to coverage. Absent keeps the gateway default; the range is
    /// `1 MiB..=16 MiB` inclusive; every refusal names the flag in the role's `s3:` style.
    #[test]
    fn s3_chunk_size_accepts_exactly_one_to_sixteen_mib() {
        assert_eq!(parse_s3_chunk_size(None).unwrap(), None);
        assert_eq!(parse_s3_chunk_size(Some("1048576")).unwrap(), Some(1 << 20));
        assert_eq!(
            parse_s3_chunk_size(Some("16777216")).unwrap(),
            Some(16 << 20)
        );
        for refused in [
            "0",
            "1",
            "524288",
            "1048575",
            "16777217",
            "1MiB",
            "",
            "-1",
            "18446744073709551616",
        ] {
            let err = parse_s3_chunk_size(Some(refused))
                .expect_err(refused)
                .to_string();
            assert!(
                err.starts_with("s3: ") && err.contains("--chunk-size"),
                "`{refused}` must be refused naming the flag, got: {err}"
            );
        }
    }

    /// The `--chunk-size` floor (#738 review): a single PUT publishes ONE flat chunk map
    /// (one `ChunkRef` per chunk, one metadata value), so a chunk below the floor would accept
    /// objects the default gateway stores but this one cannot publish — the metadata commit
    /// failing only after every fragment is written. The floor is derived from the flat-map
    /// capacity, lands on 1 MiB, and the refusal names it and the reason.
    #[test]
    fn s3_chunk_size_floor_keeps_the_default_single_put_envelope_representable() {
        use wyrd_core::multipart::MAX_MAP_CHUNKS;
        let map_chunks = MAX_MAP_CHUNKS as usize;
        let default_envelope = map_chunks * (1 << 20);
        assert_eq!(crate::MIN_CHUNK_SIZE, 1 << 20);
        // The floor holds the default envelope in a flat map; one byte less does not.
        assert!(crate::MIN_CHUNK_SIZE * map_chunks >= default_envelope);
        assert!((crate::MIN_CHUNK_SIZE - 1) * map_chunks < default_envelope);

        assert_eq!(
            parse_s3_chunk_size(Some("1048576")).unwrap(),
            Some(crate::MIN_CHUNK_SIZE)
        );
        for refused in ["1", "1048575"] {
            let err = parse_s3_chunk_size(Some(refused))
                .expect_err(refused)
                .to_string();
            assert!(
                err.starts_with("s3: --chunk-size ")
                    && err.contains("too small")
                    && err.contains("1048576")
                    && err.contains(&format!("{MAX_MAP_CHUNKS} refs")),
                "`{refused}` must be refused naming the floor and why, got: {err}"
            );
        }
    }

    /// Every `serve_s3_dispatch` arm builds its gateway through `compose_s3_gateway`, so this
    /// pins what each arm gets: `Some(n)` reaches the gateway, `None` leaves
    /// `Gateway::new`'s 1 MiB default untouched.
    #[test]
    fn compose_s3_gateway_applies_the_chunk_size_only_when_given() {
        let dir = tempfile::tempdir().expect("temp dir");
        let compose = |chunk_size| {
            compose_s3_gateway(
                RedbMetadataStore::in_memory().expect("redb"),
                FsChunkStore::open(dir.path()).expect("fs store"),
                MemCoordination::new(),
                chunk_size,
            )
        };
        assert_eq!(compose(Some(2 << 20)).chunk_size, 2 << 20);
        assert_eq!(compose(Some(16 << 20)).chunk_size, 16 << 20);
        assert_eq!(compose(None).chunk_size, 1 << 20);
    }

    /// `serve_s3_role` is `pub`, so it re-checks the range itself: a caller that skips
    /// `cmd_s3` still cannot start a role whose first large PUT would fail on the gRPC
    /// transport. The refusal comes before anything is opened, so no local chunk store
    /// appears. Bounded, because a role that wrongly starts serves forever.
    #[tokio::test]
    async fn serve_s3_role_refuses_an_out_of_range_chunk_size_before_opening_anything() {
        let dir = tempfile::tempdir().expect("temp dir");
        let data_dir = dir.path().to_str().expect("utf-8 path");
        for refused in [0, 1, (1 << 20) - 1, (16 << 20) + 1] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let served = tokio::time::timeout(
                Duration::from_secs(10),
                serve_s3_role(
                    MetadataBackend::Redb,
                    CoordinationBackend::Mem,
                    data_dir,
                    None,
                    Some(refused),
                    Vec::new(),
                    "us-east-1".to_string(),
                    listener,
                    None,
                ),
            )
            .await
            .expect("an out-of-range chunk size must be refused, not served");
            let err = served.expect_err("refused").to_string();
            assert!(err.contains("--chunk-size"), "{refused}: {err}");
            assert!(
                !dir.path().join("chunks").exists(),
                "{refused}: the refusal must come before the chunk store is opened"
            );
        }
    }

    /// THE HOLLOW GREEN this command must never print (#651): the exit status and the text are
    /// **one** decision, and each finding ALONE must both print its NEEDS-HUMAN paragraph and
    /// flip the status. One finding at a time, because a chain of `||`s is green for the wrong
    /// reason whenever a sibling finding is also set — and "the exit code ignores this one class"
    /// is exactly what a restore script would file as a healthy run.
    ///
    /// Pinned on the report alone: no backend, no fleet, no store.
    #[test]
    fn restore_needs_human_agrees_with_every_paragraph_it_prints() {
        let dangling = RestoreReport {
            dangling: vec![1],
            ..Default::default()
        };
        let misplaced = RestoreReport {
            misplaced: vec![2],
            ..Default::default()
        };
        // Two blockers, under the names the pass reports them by (`gc::object_name` escapes a
        // non-UTF-8 key rather than replacing its bytes), so "named" below means each of them and
        // not "one of them was mentioned".
        let unreadable = RestoreReport {
            unresolvable: vec!["inode:7".to_owned(), r"inode:\xff".to_owned()],
            ..Default::default()
        };
        // ...and the findings that are NOT a human's: this pass marking strays is it doing its
        // job, under-replication is the reconstruction loop's. Failing a restore script on either
        // would train an operator to ignore the status. It is also what stops the rule above
        // being satisfiable by failing every run.
        // A pending-ledger entry the pass could not read as a lease (PR #793 review): held, not
        // marked, and a human's — GC refuses the same value, so nothing else clears it.
        let pending = RestoreReport {
            pending_unreadable: vec!["pending:11".to_owned()],
            ..Default::default()
        };
        let routine = RestoreReport {
            stranded_marked: 4,
            under_replicated: vec![3],
            staged_skipped: 2,
            ..Default::default()
        };
        // An untrusted staged record (#839): named and not clean, but not a human's.
        let untrusted = RestoreReport {
            staged_untrusted: vec!["part:0123456789abcdef0123456789abcdef:000001".to_owned()],
            staged_skipped: 3,
            ..Default::default()
        };
        // A session the fence could not fence (#841): a human's — the restore has not declared it
        // dead. Sessions it DID fence are this pass doing its job: not a human's, and not clean.
        let unsettled = RestoreReport {
            sessions_unsettled: vec![UnsettledSession {
                session: "mpu:0123456789abcdef0123456789abcdef".to_owned(),
                cause: SessionUnsettled::EpochExhausted,
            }],
            ..Default::default()
        };
        let fenced = RestoreReport {
            sessions_fenced: 2,
            ..Default::default()
        };
        let segments = RestoreReport {
            sessions_fenced: 1,
            segments_unaccounted: vec![wyrd_custodian::restore::UnaccountedSegments {
                session: "mpu:abababababababababababababababab".to_owned(),
                record: "seg:0123456789abcdef0123456789abcdef:3:000001".to_owned(),
                fault: wyrd_custodian::restore::SegmentFault::KeyNotOfGroup,
            }],
            ..Default::default()
        };
        for (report, human) in [
            (&dangling, true),
            (&misplaced, true),
            (&unreadable, true),
            (&pending, true),
            (&unsettled, true),
            (&segments, true),
            (&routine, false),
            (&untrusted, false),
            (&fenced, false),
        ] {
            let verdict = restore_verdict(report);
            let printed = verdict.lines.join("\n");
            // The status is the REPORT's own predicate — a finding added to the report reaches
            // the exit code by definition, not by whoever edits this function remembering to
            // widen an `||` chain.
            assert_eq!(
                (verdict.needs_human, report.needs_human()),
                (human, human),
                "exit status disagrees with the finding: {report:?} / {printed}"
            );
            assert_eq!(
                printed.contains("NEEDS-HUMAN"),
                human,
                "a paragraph without the status behind it, or the reverse: {report:?} / {printed}"
            );
            // `is_clean` is the strict superset: nothing that needs a human is ever clean (nor is
            // a run holding a chunk over an untrusted staged record).
            assert!(!(human && report.is_clean()), "{report:?}");
            assert!(
                report.staged_untrusted.is_empty() || !report.is_clean(),
                "{report:?}"
            );
            // A fence is work this pass did, so a run that fenced a session is never clean.
            assert!(
                report.sessions_fenced == 0 || !report.is_clean(),
                "{report:?}"
            );
            // "complete" is a claim about a reading that FINISHED, and an operator greps this
            // line for exactly that word — so it appears iff nothing was unreadable, and the
            // blocking record is NAMED where they read it rather than left to a log.
            assert_eq!(
                printed.contains("post-restore reconciliation complete"),
                report.unresolvable.is_empty(),
                "{printed}"
            );
            // ...and the UNREADABLE paragraph's fleet-wide claim quotes the marked count
            // printed a line above rather than restating it, so the two can never contradict
            // each other (never assert a fact the report cannot carry).
            assert_eq!(
                printed.contains(&format!(
                    "({} stranded fragment(s) marked, above)",
                    report.stranded_marked
                )),
                !report.unresolvable.is_empty(),
                "{printed}"
            );
            // Every record the pass could not read is NAMED in what the operator is shown, not
            // merely counted. A count tells them a repair is needed and not which record to
            // repair, and the operator this command is written for is mid-restore at a terminal
            // — the log collector is one of the things a restore brings back up.
            for object in report
                .unresolvable
                .iter()
                .chain(&report.pending_unreadable)
                .chain(&report.staged_untrusted)
                .chain(report.sessions_unsettled.iter().map(|s| &s.session))
                .chain(report.segments_unaccounted.iter().map(|s| &s.session))
                .chain(report.segments_unaccounted.iter().map(|s| &s.record))
            {
                assert!(
                    printed.contains(object.as_str()),
                    "the record {object} is not named in what the operator reads: {printed}"
                );
            }
            // ...and the NOT-fenced paragraph appears exactly when a session was left unfenced.
            assert_eq!(
                printed.contains("could NOT be fenced"),
                !report.sessions_unsettled.is_empty(),
                "{printed}"
            );
            // ...and the fenced-but-a-human's paragraph exactly when one was named.
            assert_eq!(
                printed.contains("action=session-segments-unaccounted"),
                !report.segments_unaccounted.is_empty(),
                "{printed}"
            );
        }
    }

    /// Issue #841: the summary counts fenced and unfenced sessions, and a NEEDS-HUMAN paragraph
    /// names each unfenced one by key, counted by cause (fenced alone: the agreement test).
    #[test]
    fn restore_verdict_counts_fenced_sessions_and_names_the_ones_it_could_not_fence() {
        let unsettled = |pair: &str, cause| UnsettledSession {
            session: format!("mpu:{}", pair.repeat(16)),
            cause,
        };
        let fault = "malformed".to_owned();
        let key = "retire:bytes:s:x:3".to_owned();
        let sessions = vec![
            unsettled("a1", SessionUnsettled::ChangedUnderPass),
            unsettled("a2", SessionUnsettled::ValueUndecodable { fault }),
            unsettled("a3", SessionUnsettled::ObligationKeyTaken { key }),
            unsettled("a4", SessionUnsettled::ChangedUnderPass),
        ];
        let report = RestoreReport {
            sessions_fenced: 3,
            sessions_unsettled: sessions.clone(),
            ..Default::default()
        };
        let verdict = restore_verdict(&report);
        let printed = verdict.lines.join("\n");
        assert!(verdict.needs_human, "{printed}");
        for needle in [
            "3 upload session(s) fenced",
            "4 upload session(s) NOT fenced",
        ] {
            assert!(verdict.lines[0].contains(needle), "{needle:?}: {printed}");
        }
        let paragraph = verdict
            .lines
            .iter()
            .find(|l| l.contains("could NOT be fenced"));
        let paragraph = paragraph.unwrap_or_else(|| panic!("no unfenced paragraph: {printed}"));
        for needle in sessions.iter().map(|s| s.session.as_str()).chain([
            "2 changed while this pass ran",
            "1 whose value will not decode",
            "1 whose retirement key was already taken",
            "action=session-unsettled",
        ]) {
            assert!(paragraph.contains(needle), "{needle:?}: {paragraph}");
        }
        assert!(
            !paragraph.contains("last epoch"),
            "only the causes that occur: {paragraph}"
        );
    }

    /// Issue #810: the operator reads whether the run completed its restore-fence generation, by
    /// number — complete beside a finding that is not a session's (a dangling chunk), not
    /// complete beside a session that needs a human — and the line moves no exit status: the
    /// status stays the report's own predicate. A report no pass returned prints no such line.
    #[test]
    fn restore_verdict_says_whether_the_fence_generation_completed() {
        let first = FenceGeneration::next(None).expect("generation 1");
        let second = FenceGeneration::next(Some(&first)).expect("generation 2");
        let complete = RestoreReport {
            dangling: vec![1],
            sessions_fenced: 1,
            fence_generation: Some(second.completed()),
            ..Default::default()
        };
        let open = RestoreReport {
            sessions_unsettled: vec![UnsettledSession {
                session: "mpu:0123456789abcdef0123456789abcdef".to_owned(),
                cause: SessionUnsettled::ChangedUnderPass,
            }],
            fence_generation: Some(second),
            ..Default::default()
        };
        let clean = RestoreReport {
            fence_generation: Some(first.completed()),
            ..Default::default()
        };
        for (report, line, human) in [
            (&complete, "restore-fence generation 2 COMPLETE", true),
            (&open, "restore-fence generation 2 NOT complete", true),
            (&clean, "restore-fence generation 1 COMPLETE", false),
        ] {
            let verdict = restore_verdict(report);
            let printed = verdict.lines.join("\n");
            assert!(printed.contains(line), "{line:?}: {printed}");
            let other = if line.ends_with("COMPLETE") {
                "NOT complete"
            } else {
                "COMPLETE"
            };
            assert!(!printed.contains(other), "{other:?}: {printed}");
            assert_eq!((verdict.needs_human, report.needs_human()), (human, human));
        }
        let complete = restore_verdict(&complete).lines.join("\n");
        assert!(
            complete.contains("BEFORE re-enabling any gateway"),
            "{complete}"
        );
        let none = restore_verdict(&RestoreReport::default()).lines.join("\n");
        assert!(!none.contains("restore-fence generation"), "{none}");
    }

    /// Issue #810: what the operator reads about the restore-fence generation is what the pass
    /// left in the store, not a report built by hand. Two runs of the one-shot's own backend
    /// dispatch ([`run_restore_reconcile_over_backend`]) over one real redb store: the first,
    /// over an `Open` session, leaves generation 1 complete; the second, over an `mpu:` key that
    /// names no upload, leaves generation 2 NOT complete. Each time the report carries the record
    /// the store holds, and the verdict prints that generation and not its opposite.
    #[tokio::test]
    async fn restore_verdict_prints_the_generation_the_pass_left_in_the_store() {
        use wyrd_core::multipart::{decode_fence_generation, decode_session_record, MPUFENCE_KEY};
        let dir = tempfile::tempdir().expect("temp dir");
        let data_dir = dir.path().to_str().expect("utf-8 path");
        let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
        let service = CustodianService::new(telemetry);
        let session = "{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\
                       \"clock_source\":\"wall\",\"segment_nonce\":\
                       \"0123456789abcdef0123456789abcdef\",\"epoch\":3,\"attempts\":1,\
                       \"state\":{\"kind\":\"Open\"}}"
            .as_bytes();
        decode_session_record(session).expect("a session the fence can fence");
        let runs = [
            (format!("mpu:{}", "a1".repeat(16)), (1, true), false),
            ("mpu:not-an-upload".to_owned(), (2, false), true),
        ];
        for (key, (generation, complete), human) in runs {
            let meta = open_local_meta_redb(data_dir).expect("redb");
            let seeded = WriteBatch::new().put(key.into_bytes(), session.to_vec());
            let outcome = meta.commit(seeded).await.expect("seeded");
            assert_eq!(outcome, CommitOutcome::Committed);
            drop(meta);

            let report = run_restore_reconcile_over_backend(
                MetadataBackend::Redb,
                data_dir,
                &service,
                &[],
                RESTORE_GRACE_WINDOW_MILLIS,
                10_000,
            )
            .await
            .expect("the pass runs");

            let meta = open_local_meta_redb(data_dir).expect("redb");
            let stored = meta.get(MPUFENCE_KEY).await.expect("read");
            let stored = decode_fence_generation(&stored.expect("the pass wrote its generation"));
            let stored = stored.expect("the record decodes");
            assert_eq!(
                (stored.generation(), stored.is_complete()),
                (generation, complete)
            );
            assert_eq!(report.fence_generation, Some(stored), "{report:?}");
            let verdict = restore_verdict(&report);
            let printed = verdict.lines.join("\n");
            let says = |complete: bool| {
                let state = if complete { "COMPLETE" } else { "NOT complete" };
                format!("restore-fence generation {generation} {state}")
            };
            assert!(printed.contains(&says(complete)), "{printed}");
            assert!(!printed.contains(&says(!complete)), "{printed}");
            assert_eq!(verdict.needs_human, human, "{printed}");
        }
    }

    /// The bound on naming unfenced sessions is [`named_records`]' own: of 21, the first 20 are
    /// named and the last counted, while the total is the report's.
    #[test]
    fn restore_verdict_names_unfenced_sessions_and_counts_the_ones_it_cannot_fit() {
        let sessions: Vec<UnsettledSession> = (0..=NAMED_UNREADABLE_RECORDS)
            .map(|n| UnsettledSession {
                session: format!("mpu:{n:032x}"),
                cause: SessionUnsettled::ChangedUnderPass,
            })
            .collect();
        let report = RestoreReport {
            sessions_unsettled: sessions.clone(),
            ..Default::default()
        };
        let printed = restore_verdict(&report).lines.join("\n");
        let (named, last) = sessions.split_at(NAMED_UNREADABLE_RECORDS);
        for session in named {
            assert!(
                printed.contains(&session.session),
                "{}: {printed}",
                session.session
            );
        }
        assert!(
            !printed.contains(&last[0].session),
            "the bound must bind: {printed}"
        );
        for needle in [
            "and 1 more (the audit log names every one)",
            "21 upload session(s) the restored image holds could NOT be fenced",
            "21 changed while this pass ran",
        ] {
            assert!(printed.contains(needle), "{needle:?}: {printed}");
        }
    }

    /// Issue #839: the summary counts staged skips, and an untrusted staged record is named on an
    /// INFORMATIONAL line — the status stays `needs_human()`. The line claims only that the pass
    /// marked none of those fragments: not that the staged bytes survived, and no cleanup (#659).
    #[test]
    fn restore_verdict_counts_staged_skips_and_names_untrusted_staged_records_as_information() {
        let upload = "0123456789abcdef0123456789abcdef";
        let records = vec![
            format!("part:{upload}:000001"),
            format!("sidx:{upload}:000002:9"),
        ];
        let report = RestoreReport {
            staged_skipped: 5,
            staged_untrusted: records.clone(),
            ..Default::default()
        };
        let verdict = restore_verdict(&report);
        let printed = verdict.lines.join("\n");

        assert!(!verdict.needs_human, "{printed}");
        assert!(!report.is_clean(), "{report:?}");
        // Counted on the summary line, whose reading still FINISHED ("complete").
        for needle in [
            "post-restore reconciliation complete",
            "5 kept for multipart uploads' staged records",
            "2 staged multipart record(s) untrusted",
        ] {
            assert!(verdict.lines[0].contains(needle), "{needle:?}: {printed}");
        }
        let note = verdict
            .lines
            .iter()
            .find(|line| line.contains("could not be TRUSTED"))
            .unwrap_or_else(|| panic!("no line names the untrusted records: {printed}"));
        for needle in records.iter().map(String::as_str).chain([
            "marked none of their fragments",
            "did not check that their staged bytes survived the restore",
            "not a clean bill",
            "does not change the exit status",
            "action=untrusted-staged-record",
        ]) {
            assert!(note.contains(needle), "{needle:?}: {note}");
        }
        for never in [
            "NEEDS-HUMAN",
            "automatic",
            "clean up",
            "cleanup",
            "will be removed",
        ] {
            assert!(
                !note.to_lowercase().contains(&never.to_lowercase()),
                "{never:?}: {note}"
            );
        }
        // Kept fragments alone are protection, not a finding: no such line, and clean.
        let kept_only = RestoreReport {
            staged_skipped: 5,
            ..Default::default()
        };
        let printed = restore_verdict(&kept_only).lines.join("\n");
        assert!(!printed.contains("could not be TRUSTED"), "{printed}");
        assert!(kept_only.is_clean(), "{kept_only:?}");
    }

    /// The bound on that naming, from both sides: up to [`NAMED_UNREADABLE_RECORDS`] blockers are
    /// named inline, and any beyond it are **counted** rather than dropped — so the line stays one
    /// an operator can read when a whole namespace is damaged, and never claims to have named
    /// records it did not. The audit trail and [`RestoreReport::unresolvable`] carry the full list
    /// either way.
    #[test]
    fn restore_verdict_names_the_blocking_records_and_counts_the_ones_it_cannot_fit() {
        let over = 3;
        let names: Vec<String> = (0..NAMED_UNREADABLE_RECORDS + over)
            .map(|id| format!("inode:{id}"))
            .collect();
        let report = RestoreReport {
            unresolvable: names.clone(),
            ..Default::default()
        };
        let printed = restore_verdict(&report).lines.join("\n");

        for object in names.iter().take(NAMED_UNREADABLE_RECORDS) {
            assert!(
                printed.contains(object.as_str()),
                "{object} is within the bound and must be named: {printed}"
            );
        }
        assert!(
            !printed.contains(names.last().unwrap().as_str()),
            "the bound must actually bind — otherwise a store whose whole namespace is damaged \
             prints every key into one line: {printed}"
        );
        assert!(
            printed.contains(&format!("and {over} more")),
            "records past the bound must be COUNTED, never silently dropped: {printed}"
        );
        assert!(
            printed.contains(&format!("{} record(s) could not be READ", names.len())),
            "...and the total is the report's own, not the number that fitted: {printed}"
        );
    }

    /// Issue #803: the post-restore pass reports a staged multipart record it could not read in
    /// the same field as a committed object (`RestoreReport::unresolvable`, keys as the pass names
    /// them — `custodian::gc::object_name`), so what the operator reads names both kinds as what
    /// they are. Calling a `part:` or `sidx:` key a "committed object" sends a repair after a file
    /// that was never published, and the audit action to look for is the staged one.
    ///
    /// The mixed report and a report holding one staged part record alone each need a human, say
    /// INCOMPLETE, count and name every record as a record, and point at both audit actions —
    /// never at "committed object(s)".
    #[test]
    fn restore_verdict_names_unreadable_staged_records_as_staged() {
        let upload = "0123456789abcdef0123456789abcdef";
        let part = format!("part:{upload}:000001");
        let mixed = RestoreReport {
            unresolvable: vec![
                "inode:7".to_owned(),
                format!("mpu:{upload}"),
                part.clone(),
                format!("sidx:{upload}:000001:9"),
            ],
            ..Default::default()
        };
        let part_only = RestoreReport {
            unresolvable: vec![part],
            ..Default::default()
        };
        for report in [&mixed, &part_only] {
            let verdict = restore_verdict(report);
            let printed = verdict.lines.join("\n");
            let count = report.unresolvable.len();
            assert!(verdict.needs_human, "{printed}");
            for needle in [
                "INCOMPLETE".to_owned(),
                format!("{count} record(s) UNREADABLE"),
                format!("{count} record(s) could not be READ"),
                "staged multipart record".to_owned(),
                "action=unresolvable-chunk-map".to_owned(),
                "action=unresolvable-staged-record".to_owned(),
            ]
            .iter()
            .chain(&report.unresolvable)
            {
                assert!(
                    printed.contains(needle.as_str()),
                    "the verdict does not say {needle:?}: {printed}"
                );
            }
            for stale in [
                "committed object(s) UNREADABLE",
                "committed object(s) could not be READ",
            ] {
                assert!(
                    !printed.contains(stale),
                    "the verdict still calls every unreadable record a committed object \
                     ({stale:?}): {printed}"
                );
            }
        }
    }

    /// The commands `wyrd mpu abort` prints name the store it acted on, so they run over it from
    /// any shell: the backend by name and, for redb, the absolute directory as one shell word,
    /// whatever quotes or spaces it holds; for a networked backend, each variable its open read,
    /// as an assignment scoped to the command. The networked spellings are built here by hand, as
    /// [`store_spelling`]'s `tikv` and `fdb` arms build them; those arms are compiled only with
    /// their backends, and tested there below.
    #[test]
    fn the_printed_commands_name_the_store_the_abort_acted_on() {
        let redb = store_spelling(MetadataBackend::Redb, "/srv/it's a dir").unwrap();
        assert_eq!(
            redb.command("custodian --reap-abandoned-uploads"),
            r"wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/srv/it'\''s a dir'"
        );
        let tikv = StoreSpelling {
            backend: "tikv",
            data_dir: None,
            environment: vec![(
                TIKV_PD_ENDPOINTS_ENV,
                "http://pd-a:2379,http://pd-b:2379".to_owned(),
            )],
        };
        assert_eq!(
            tikv.command("custodian --reap-abandoned-uploads"),
            "WYRD_TIKV_PD_ENDPOINTS='http://pd-a:2379,http://pd-b:2379' wyrd custodian \
             --reap-abandoned-uploads --metadata-backend tikv"
        );
        let fdb = StoreSpelling {
            backend: "fdb",
            data_dir: None,
            environment: vec![
                ("WYRD_FDB_CLUSTER_FILE", "/clusters/a's.cluster".to_owned()),
                (
                    "WYRD_FDB_EXTERNAL_CLIENT_DIR",
                    "/opt/fdb clients".to_owned(),
                ),
            ],
        };
        assert_eq!(
            fdb.command("mpu abort --upload-id X"),
            r"WYRD_FDB_CLUSTER_FILE='/clusters/a'\''s.cluster' WYRD_FDB_EXTERNAL_CLIENT_DIR='/opt/fdb clients' wyrd mpu abort --upload-id X --metadata-backend fdb"
        );
        assert_eq!(shell_quoted("wyrd-data"), "'wyrd-data'");
        assert_eq!(shell_quoted("''"), r"''\'''\'''");
    }

    /// The redb directory is resolved against the working directory the abort ran in, once, so
    /// the store it opens, names and prints is one absolute path; an absolute one is kept.
    #[test]
    fn the_abort_resolves_its_redb_directory_to_an_absolute_path() {
        let here = std::env::current_dir().expect("a working directory");
        let resolved = absolute_path("--data-dir", "it's a store").expect("resolved");
        assert!(Path::new(&resolved).is_absolute(), "{resolved}");
        assert_eq!(Path::new(&resolved), here.join("it's a store"));
        assert_eq!(
            absolute_path("--data-dir", "/srv/wyrd").unwrap(),
            "/srv/wyrd"
        );
    }

    /// The `tikv` arm itself: the address spelled is the PD endpoints this process would connect
    /// to, as the open parses them, worked out here from the variable's literal name. Run with
    /// the variable set for the one command (`WYRD_TIKV_PD_ENDPOINTS=' http://a:1 , http://b:2'
    /// cargo test …`), it is that value that reaches the printed command.
    #[cfg(feature = "tikv")]
    #[test]
    fn the_tikv_spelling_carries_the_pd_endpoints_this_process_connects_to() {
        let address = std::env::var("WYRD_TIKV_PD_ENDPOINTS")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|endpoint| !endpoint.is_empty())
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .filter(|joined| !joined.is_empty())
            .map(|joined| ("WYRD_TIKV_PD_ENDPOINTS", joined));
        assert_eq!(
            store_spelling(MetadataBackend::Tikv, "unused").unwrap(),
            StoreSpelling {
                backend: "tikv",
                data_dir: None,
                environment: address.into_iter().collect(),
            }
        );
    }

    /// The environment a printed command carries for a networked backend's paths: each path in
    /// effect, made absolute against this process's working directory so it names the same path
    /// from any directory, an absolute one kept, and a variable with none in effect left out.
    #[test]
    fn the_printed_environment_carries_each_path_in_effect_absolute() {
        let here = std::env::current_dir().expect("a working directory");
        assert_eq!(
            path_environment(vec![
                ("CLUSTER", Some("clusters/a.cluster".to_owned())),
                ("UNSET", None),
                ("CLIENTS", Some("/opt/fdb clients".to_owned())),
            ])
            .unwrap(),
            vec![
                (
                    "CLUSTER",
                    here.join("clusters/a.cluster")
                        .into_os_string()
                        .into_string()
                        .unwrap()
                ),
                ("CLIENTS", "/opt/fdb clients".to_owned()),
            ]
        );
    }

    /// The `fdb` arm itself: the cluster file `connect()` would use — the variable's value, or
    /// the package default when it is unset or blank — and the external-client directory the
    /// network boots with, only when one is in effect, each made absolute against this process's
    /// working directory, worked out here from the literal names. Run with the variables set for
    /// the one command (`WYRD_FDB_CLUSTER_FILE=a.cluster WYRD_FDB_EXTERNAL_CLIENT_DIR=clients
    /// cargo test …`), it is those values that reach the printed command.
    #[cfg(feature = "fdb")]
    #[test]
    fn the_fdb_spelling_carries_the_cluster_file_and_client_directory_it_connects_with() {
        let absolute = |path: &str| {
            std::env::current_dir()
                .expect("a working directory")
                .join(path)
                .into_os_string()
                .into_string()
                .expect("a UTF-8 path")
        };
        let in_effect = |variable| {
            std::env::var(variable)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let cluster_file = in_effect("WYRD_FDB_CLUSTER_FILE")
            .unwrap_or_else(|| "/etc/foundationdb/fdb.cluster".to_owned());
        let mut environment = vec![("WYRD_FDB_CLUSTER_FILE", absolute(&cluster_file))];
        if let Some(dir) = in_effect("WYRD_FDB_EXTERNAL_CLIENT_DIR") {
            environment.push(("WYRD_FDB_EXTERNAL_CLIENT_DIR", absolute(&dir)));
        }
        assert_eq!(
            store_spelling(MetadataBackend::Fdb, "unused").unwrap(),
            StoreSpelling {
                backend: "fdb",
                data_dir: None,
                environment,
            }
        );
    }

    /// Every answer of the operator abort, and its exit: 0 while the session is `Aborting`, with
    /// the teardown one-shot and this upload's own stop condition named then, both spelled for the
    /// store, and what to do instead when a pass holds this upload itself; a fence claimed only
    /// for an acknowledged commit; "nothing written" never said after a fence commit whose
    /// outcome is unknown.
    #[test]
    fn the_operator_abort_answers_claim_only_what_the_store_showed() {
        let upload = UploadId::new("ab".repeat(16)).unwrap();
        let spelling = store_spelling(MetadataBackend::Redb, "/x").unwrap();
        let answer = |outcome| operator_abort_answer(&upload, "redb at x", &spelling, &outcome);
        let teardown =
            "run `wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/x'`";
        let stop = format!(
            "until `wyrd mpu abort --upload-id {upload} --metadata-backend redb --data-dir '/x'` \
             answers that upload {upload} is absent"
        );
        let held_here = format!(
            "one whose held lines name upload {upload} (a partial-fleet hold, say) will not clear \
             by repeating that metadata-only one-shot: stop it, and run the custodian over the \
             same store without --reap-abandoned-uploads, with --endpoints, --ids and \
             --failure-domains for the whole fleet"
        );
        let next = |said: &str| {
            assert!(said.contains(teardown), "{said}");
            assert!(said.contains(&stop), "{said}");
            assert!(said.contains("BLOCKED"), "{said}");
            assert!(said.contains(&held_here), "{said}");
            assert!(!said.contains("until it reports satisfied"), "{said}");
        };

        let (succeeds, said) = answer(OperatorAbortOutcome::Fenced { epoch: 3 });
        assert!(succeeds && said.contains("fenced to Aborting@3"), "{said}");
        next(&said);

        let (succeeds, said) = answer(OperatorAbortOutcome::FencedUnattributed { epoch: 3 });
        assert!(succeeds && said.contains("is Aborting@3"), "{said}");
        assert!(said.contains("rival fence"), "{said}");
        assert!(
            !said.contains("fenced to"),
            "not claimed as this abort's: {said}"
        );
        next(&said);

        let (succeeds, said) = answer(OperatorAbortOutcome::AlreadyAborting { epoch: 3 });
        assert!(succeeds && said.contains("already Aborting@3"), "{said}");
        next(&said);

        let (succeeds, said) = answer(OperatorAbortOutcome::Completed { epoch: 4 });
        assert!(!succeeds && said.contains("abort does not apply to a terminal session"));
        assert!(
            said.contains(&format!(
                "`wyrd mpu expire --upload-id {upload} --metadata-backend redb --data-dir '/x'`"
            )),
            "a Completed session's exit is named, spelled for the store: {said}"
        );

        let (succeeds, said) = answer(OperatorAbortOutcome::NoSuchUpload);
        assert!(!succeeds && said.contains("nothing written"), "{said}");
        assert!(
            said.contains(&format!("upload {upload} is absent")),
            "the answer the stop condition waits for: {said}"
        );

        let (succeeds, said) = answer(OperatorAbortOutcome::AbsentAfterDoubt);
        assert!(!succeeds, "{said}");
        assert!(
            said.contains("possibly fenced and already torn down"),
            "{said}"
        );
        assert!(!said.contains("nothing written"), "{said}");
    }

    /// The audit line of each answer: `operator-abort-fenced` only for a fence the store
    /// acknowledged, `operator-abort-fence-unattributed` for one found landed after an unknown
    /// outcome, each with the epoch the session is `Aborting` at, and none where nothing of the
    /// abort landed.
    #[test]
    fn the_operator_abort_audits_only_a_fence_of_its_own_that_landed() {
        let fenced = operator_abort_audit(&OperatorAbortOutcome::Fenced { epoch: 3 }).unwrap();
        assert_eq!((fenced.action, fenced.epoch), ("operator-abort-fenced", 3));
        let unattributed =
            operator_abort_audit(&OperatorAbortOutcome::FencedUnattributed { epoch: 4 }).unwrap();
        assert_eq!(
            (unattributed.action, unattributed.epoch),
            ("operator-abort-fence-unattributed", 4)
        );
        assert!(
            unattributed.message.contains("rival"),
            "{}",
            unattributed.message
        );
        for nothing_landed in [
            OperatorAbortOutcome::AlreadyAborting { epoch: 3 },
            OperatorAbortOutcome::Completed { epoch: 4 },
            OperatorAbortOutcome::NoSuchUpload,
            OperatorAbortOutcome::AbsentAfterDoubt,
        ] {
            assert_eq!(
                operator_abort_audit(&nothing_landed),
                None,
                "{nothing_landed:?}"
            );
        }
    }

    /// Every answer of the operator expiry, and its exit: 0 while the session carries the
    /// authorization, with the one-shot and this upload's own stop condition named then, both
    /// spelled for the store; authorization claimed only for an acknowledged commit; "nothing
    /// written" never said after a commit whose outcome is unknown; and each refusal naming the
    /// state or the clock it found.
    #[test]
    fn the_operator_expiry_answers_claim_only_what_the_store_showed() {
        let upload = UploadId::new("ab".repeat(16)).unwrap();
        let spelling = store_spelling(MetadataBackend::Redb, "/x").unwrap();
        let answer = |outcome| operator_expire_answer(&upload, "redb at x", &spelling, &outcome);
        let delete =
            "run `wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/x'`";
        let stop = format!(
            "until `wyrd mpu expire --upload-id {upload} --metadata-backend redb --data-dir '/x'` \
             answers that upload {upload} is absent"
        );
        let next = |said: &str| {
            assert!(said.contains(delete), "{said}");
            assert!(said.contains(&stop), "{said}");
            assert!(said.contains("BLOCKED"), "{said}");
            assert!(said.contains("answers NoSuchUpload"), "{said}");
        };

        let (succeeds, said) = answer(OperatorExpireOutcome::Authorized { epoch: 4 });
        assert!(
            succeeds && said.contains("its expiry is authorized"),
            "{said}"
        );
        next(&said);

        let (succeeds, said) = answer(OperatorExpireOutcome::AuthorizedUnattributed { epoch: 4 });
        assert!(
            succeeds && said.contains("rival one of the same bytes"),
            "{said}"
        );
        assert!(!said.contains("nothing written"), "{said}");
        next(&said);

        let (succeeds, said) = answer(OperatorExpireOutcome::AlreadyAuthorized { epoch: 4 });
        assert!(succeeds && said.contains("already authorized"), "{said}");
        assert!(said.contains("nothing written"), "{said}");
        next(&said);

        for state in ["Open", "Completing", "Aborting"] {
            let (succeeds, said) = answer(OperatorExpireOutcome::NotCompleted { state, epoch: 2 });
            assert!(!succeeds, "{said}");
            assert!(said.contains(&format!("is {state}@2")), "{said}");
            assert!(said.contains("nothing written"), "{said}");
            assert_eq!(
                said.contains("wyrd mpu abort --upload-id"),
                state != "Aborting",
                "an Open or Completing session is sent to abort: {said}"
            );
        }

        let (succeeds, said) = answer(OperatorExpireOutcome::LocalClock {
            clock_source: "wall".to_owned(),
            epoch: 4,
        });
        assert!(!succeeds && said.contains("\"wall\""), "{said}");
        assert!(said.contains("nothing written"), "{said}");

        let (succeeds, said) = answer(OperatorExpireOutcome::NoSuchUpload);
        assert!(!succeeds && said.contains("nothing written"), "{said}");
        assert!(
            said.contains(&format!("upload {upload} is absent")),
            "the answer the stop condition waits for: {said}"
        );

        let (succeeds, said) = answer(OperatorExpireOutcome::AbsentAfterDoubt);
        assert!(!succeeds, "{said}");
        assert!(
            said.contains("possibly authorized and already ended"),
            "{said}"
        );
        assert!(!said.contains("nothing written"), "{said}");
    }

    /// The audit line of each expiry answer: `operator-expire-authorized` only for a commit the
    /// store acknowledged, `operator-expire-authorized-unattributed` for one found landed after
    /// an unknown outcome, and none where nothing of the expiry landed.
    #[test]
    fn the_operator_expiry_audits_only_a_commit_of_its_own_that_landed() {
        let authorized =
            operator_expire_audit(&OperatorExpireOutcome::Authorized { epoch: 4 }).unwrap();
        assert_eq!(
            (authorized.action, authorized.epoch),
            ("operator-expire-authorized", 4)
        );
        let unattributed =
            operator_expire_audit(&OperatorExpireOutcome::AuthorizedUnattributed { epoch: 5 })
                .unwrap();
        assert_eq!(
            (unattributed.action, unattributed.epoch),
            ("operator-expire-authorized-unattributed", 5)
        );
        assert!(unattributed.message.contains("rival"));
        for nothing_landed in [
            OperatorExpireOutcome::AlreadyAuthorized { epoch: 4 },
            OperatorExpireOutcome::NotCompleted {
                state: "Open",
                epoch: 0,
            },
            OperatorExpireOutcome::LocalClock {
                clock_source: "wall".to_owned(),
                epoch: 4,
            },
            OperatorExpireOutcome::NoSuchUpload,
            OperatorExpireOutcome::AbsentAfterDoubt,
        ] {
            assert_eq!(
                operator_expire_audit(&nothing_landed),
                None,
                "{nothing_landed:?}"
            );
        }
    }
}
