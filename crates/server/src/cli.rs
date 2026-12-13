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

mod args;
mod backend;
mod connector;
mod custodian_role;
mod demo;
mod dserver_role;
mod mpu;
mod put_get;
mod s3_role;
mod store;

pub use backend::{CoordinationBackend, MetadataBackend};
pub use custodian_role::{
    cmd_custodian, require_aligned_topology, run_reaper_once_over_backend,
    run_reconstruction_over_backend, run_restore_reconcile_over_backend,
};
pub use s3_role::{serve_s3, serve_s3_role};
pub use store::{
    alloc_inode, cluster_store_get, cluster_store_put, connect_fanout, open_cluster_meta,
    parse_endpoints, seed_next_inode_floor, GrpcFanout,
};

use args::*;
use backend::*;
use connector::*;
use custodian_role::*;
use demo::*;
use dserver_role::*;
use mpu::*;
use put_get::*;
use s3_role::*;
use store::*;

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
/// The deployed GC pass (wired by #554 — the run loop now actually reclaims) shared this
/// derivation until #1098; its grace is now `G_orphan`, which the build holds no shorter than this
/// one (`GC_GRACE_WINDOW_MILLIS`, `custodian.rs`). A principled bound derived from a reader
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

#[cfg(test)]
mod tests;
