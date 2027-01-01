use super::*;

/// Default zone the custodian campaigns for leadership under.
const DEFAULT_CUSTODIAN_ZONE: &str = "zone-0";
/// Default reconciliation interval for the custodian run loop.
const DEFAULT_CUSTODIAN_INTERVAL_SECS: u64 = 30;
/// Default per-request / connect timeout for the custodian's D-server clients — a
/// paused / partitioned peer must fail a fetch (transient `DEADLINE_EXCEEDED`) rather
/// than hang the reconcile loop forever. It bounds the wait for a whole dial too, the lookup of
/// the server's name included.
const DEFAULT_CUSTODIAN_CONNECT_TIMEOUT_SECS: u64 = 10;

/// The runtime the role runs on. However the role ends (a return, an error, the panic over an empty
/// fleet), it ends without waiting for a call still blocked on one of the runtime's threads.
///
/// Dropping a tokio runtime does wait for those. The role leaves one behind for each server that no
/// dial has reached and whose name is still being looked up (#562): a pass waits for that lookup no
/// longer than the connect timeout, but nothing can cancel it. Waiting for it here would hold the
/// exit up for as long as the resolver hangs. Not waiting cuts nothing else short: name lookups are
/// the only blocking calls made on this runtime. The store is closed, and the telemetry's last
/// export sent or given up, as the role's future drops their handles, before this.
struct RoleRuntime(Option<tokio::runtime::Runtime>);

impl RoleRuntime {
    fn block_on<T>(&self, role: impl std::future::Future<Output = T>) -> T {
        let runtime = self.0.as_ref().expect("taken only as this is dropped");
        runtime.block_on(role)
    }
}

impl Drop for RoleRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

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

    let runtime = RoleRuntime(Some(tokio_runtime()?));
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
        // repaired around (architecture §7.4 day-one step 4). Those peers come back in `absent`,
        // and the run loop dials them again every pass (#562). id/failure-domain come from the
        // operator (matching each D-server's registered identity), never a fabricated index.
        let (configured, absent) = connect_fleet(
            &GrpcDServerConnector,
            &endpoints,
            &ids,
            &domains,
            connect_timeout,
            require_aligned_topology,
        )
        .await?;
        if configured.is_empty() {
            // FAIL LOUD (iteration-7 MUST-FIX §6.5). Per-peer start-degraded (start without ONE
            // down server, repair around it) is handled inside `connect_fleet`; but if EVERY
            // configured D-server is unreachable at startup, a long-running deployable
            // custodian that returned `Ok(())` would exit 0 — the supervisor would not restart
            // it and the operator would see a clean vanish on a total fleet outage / a bad
            // `--endpoints`. Panic instead: a non-zero exit + diagnostic is a loud, restartable
            // failure the supervisor and operator both act on.
            //
            // Before failing, exactly ONE multipart reaper pass, record-only, under the
            // leadership elected above (#625): it needs no fleet, and a deployment whose fleet is
            // down at every restart would otherwise never reap an abandoned upload. The role is
            // not kept up for more: its loop would dial the servers again every pass, but a role up
            // over an empty fleet hides the outage, or the bad `--endpoints`, from its supervisor.
            // Whatever the pass answers, the role then fails exactly as before; a pass fault (a
            // redb store that is not there among them: none is created) is logged, never
            // returned, so it cannot turn this panic into an ordinary error exit. The pass is the
            // one the reaper one-shot runs, held to the same per-pass budgets, and on TiKV and
            // FoundationDB each store call in it — the open included — to the adapter's own
            // operation deadline. Like the one-shot it waits for no stop: the role fails right after
            // it either way, so a Ctrl-C during it ends the process at once, and what the pass had
            // committed stays for the next start's pass to go on from.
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
        // custodian pass. `connect_fleet` deliberately starts DEGRADED — it leaves a D server
        // that is unreachable at startup out of `configured`, so the repair loop reads *around* a
        // down box rather than refusing to run. For this pass that is not merely unhelpful, it is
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
            absent,
            // The OPERATOR-configured fleet size (every `--endpoints` peer), NOT `configured.len()`
            // — `connect_fleet` starts degraded around a startup-unreachable peer, so `configured`
            // can already be short. The GC pass gates on seeing the whole operator fleet
            // (`run_reconstruction_until`), so it must be told what "whole" is (#554).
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
pub(super) struct RestoreVerdict {
    /// The lines to print, in order: the summary, the restore-fence generation, then one
    /// NEEDS-HUMAN paragraph per finding, then an informational line that does not set the
    /// status (untrusted staged records).
    pub(super) lines: Vec<String>,
    /// Exit non-zero. Printing "NEEDS-HUMAN" and exiting 0 is a hollow green.
    pub(super) needs_human: bool,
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
pub(super) fn restore_verdict(report: &RestoreReport) -> RestoreVerdict {
    let mut lines = vec![format!(
        "wyrd custodian: post-restore reconciliation {} — {} stranded fragment(s) marked \
         collectable ({} already marked, {} left to a pending lease, {} kept for multipart \
         uploads' staged records, {} displaced and kept); {} \
         chunk(s) DANGLING (unreadable AND unreconstructible — the restore resurrected maps \
         whose bytes were already reclaimed), {} MISPLACED (bytes present but not where the \
         restored map looks — unreadable until the placement is fixed), {} under-replicated (the \
         repair loop rebuilds these); {} record(s) UNREADABLE (committed objects' chunk maps or \
         staged multipart records the pass could not read — so every count here is drawn over \
         the rest of the store); {} committed placement(s) MALFORMED (those references not \
         judged, see below); {} pending-ledger entr(y/ies) UNREADABLE (held unmarked, see \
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
        report.malformed_placements.len(),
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
    if let Some(refusal) = &report.profile_refusal {
        lines.push(format!(
            // Its own paragraph, never the unreadable-record one below: a mismatched `mpuctl` is
            // not damaged, and "repair or remove the record" would lose the admission count and
            // make the next run read the store as fresh.
            "wyrd custodian: NEEDS-HUMAN — the pass REFUSED before it read or wrote anything \
             else: {refusal}. The admission ledger (`mpuctl`) stores the multipart budget profile \
             the store's uploads were admitted under, and this custodian is sized for another, \
             or cannot read it, so it built no staged reference set: NOTHING was marked ({} \
             stranded fragment(s) marked, above), NO upload session was fenced and no restore-fence generation was recorded. Do NOT \
             remove or rewrite `mpuctl`. Run this pass from a custodian configured with the \
             stored profile (or restore the ledger if it will not decode), then re-run it; \
             until then this run is NOT a clean bill. The audit log carries it too \
             (`action=restore-profile-mismatch`).",
            report.stranded_marked,
        ));
    } else if !report.unresolvable.is_empty() {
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
    if !report.malformed_placements.is_empty() {
        let references: Vec<String> = report
            .malformed_placements
            .iter()
            .map(ToString::to_string)
            .collect();
        lines.push(format!(
            // About the REFERENCE, never the chunk as a whole: a valid reference to the same chunk
            // is judged on its own, so this paragraph may stand beside a DANGLING or MISPLACED one
            // for it and must contradict neither. So it neither calls the data lost nor safe.
            "wyrd custodian: NEEDS-HUMAN — {} committed reference(s) have a MALFORMED placement \
             (not one D server per fragment: truncation or corruption): {}. A malformed reference \
             gives no verdict on the chunk's bytes, and this pass marked none of that chunk's \
             fragments; any verdict on the same chunk elsewhere in this output comes from another \
             reference to it, and stands. No loop repairs such a record. Repair the placement of \
             the named chunk in the named object's chunk map, then re-run this pass. An entry \
             that says \"object not established\" was found by only the first of the pass's two \
             reads of the committed objects, so its record changed in between: the re-run names \
             its object if the damage is still there. The audit log carries each one too \
             (`action=malformed-placement`).",
            report.malformed_placements.len(),
            named_records(&references),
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
/// multipart record; `RestoreReport::malformed_placements` and `action=malformed-placement` for a
/// malformed committed placement; `RestoreReport::sessions_unsettled` and `action=session-unsettled` for an
/// unfenced session), and the remainder is stated as a count rather than dropped — so the line is
/// never a silent truncation, and repairing the ones it names and re-running is the operator's
/// loop out of the tail.
pub(super) const NAMED_UNREADABLE_RECORDS: usize = 20;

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
pub(super) fn reaper_one_shot_conflict(parsed: &ParsedArgs) -> Option<String> {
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
pub(super) fn reaper_store_name(backend: MetadataBackend, data_dir: &str) -> String {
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
pub(super) const TIKV_PD_ENDPOINTS_ENV: &str = "WYRD_TIKV_PD_ENDPOINTS";

/// The TiKV cluster a command acts on, as an outcome line names it: the PD endpoints
/// [`TIKV_PD_ENDPOINTS_ENV`] resolves to, parsed as [`open_tikv_meta`] parses them, so two
/// spellings of one list give one name and two clusters give two.
///
/// A value naming no endpoint is said to, rather than printed as a bare `tikv`: the open refuses
/// it before any pass runs, so that text is for a caller that names a store it has not opened.
#[cfg(any(test, feature = "tikv"))]
pub(super) fn tikv_store_name(pd_endpoints: Option<&str>) -> String {
    match pd_endpoints.map(parse_endpoints) {
        Some(Ok(endpoints)) => format!("tikv at PD {}", endpoints.join(",")),
        _ => format!("tikv, with {TIKV_PD_ENDPOINTS_ENV} naming no PD endpoint"),
    }
}

/// The FoundationDB cluster a command acts on, as an outcome line names it: the cluster file the
/// driver connects with — `WYRD_FDB_CLUSTER_FILE`, or the package default when that is unset —
/// already resolved by the driver's own rule.
#[cfg(any(test, feature = "fdb"))]
pub(super) fn fdb_store_name(cluster_file: &str) -> String {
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
pub(super) async fn open_no_fleet_meta(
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
/// down to the run loop so its GC pass can gate on seeing the WHOLE fleet — `configured` is
/// shorter when `connect_fleet` started degraded, and only GC needs the difference (#554).
/// `absent` is what makes up that difference: the D servers the run loop dials again every pass
/// until each connects (#562).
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
    absent: Vec<AbsentDServer<'_>>,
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
                    absent,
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
                    absent,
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
                    absent,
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
