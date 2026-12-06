use super::*;

/// Resolve the metadata backend from config: the `--metadata-backend` flag wins,
/// else the `WYRD_METADATA_BACKEND` env var, else the redb dev default.
/// The health probe's DEFAULT bind when `--health-bind` is not given: `--bind`'s own
/// interface at the stable probe port ([`dserver::DEFAULT_HEALTH_BIND`]'s port). The
/// probe must be reachable from wherever data clients reach the server — a container
/// binding data on `0.0.0.0` with a loopback-only probe reads connection-refused to
/// every Docker port-forward / k8s gRPC probe / external LB (Codex P1 on #587) — while
/// a loopback data bind keeps a loopback probe, so the derivation never exposes an
/// interface the operator did not already choose. Pure; unit-tested below.
pub(super) fn default_health_bind(data_bind: SocketAddr) -> SocketAddr {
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
pub(super) fn binds_collide(a: SocketAddr, b: SocketAddr) -> bool {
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
pub(super) fn dual_stack_overlap_risk(a: SocketAddr, b: SocketAddr) -> bool {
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
pub(super) fn resolve_health_bind(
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

/// `wyrd d-server`: host the local filesystem `ChunkStore` over the gRPC
/// `ChunkStore` service, registering the endpoint for discovery through the
/// `Coordination` seam, until Ctrl-C.
///
/// The coordination backend here is the process-local in-memory concrete, so a
/// D server in a separate process is not yet discoverable by a separate gateway
/// process — that awaits an etcd (or static-endpoint) backing behind the same
/// trait (ADR-0006), a composition swap, not M2.3 work. The cross-process and
/// multi-server discovery semantics are proven in-process by the role's tests.
pub(super) fn cmd_d_server(args: &[String]) -> Result<ExitCode, BoxError> {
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
