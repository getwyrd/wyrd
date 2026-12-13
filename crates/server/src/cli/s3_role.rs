use super::*;

/// `wyrd s3`: the **runnable gateway server role** — serve the S3-compatible HTTP wire
/// surface (bucket-scoped object PUT/GET/DELETE with mandatory SigV4, streaming bodies)
/// over the composed redb + filesystem + in-memory-coordination backends (issue #364,
/// m4-first-deployment-blueprint:59). This is the "Stateless S3 front door" the
/// first-deployment gate (#367) runs; the public-TLS terminator and the multi-node,
/// discovery-driven stand-up are gated on the separate coordination prerequisite
/// (proposal 0015 §"Deployment prerequisite", 443-463), so at M4 this binds plaintext
/// loopback/host and an operator fronts it with the public S3 cert.
pub(super) fn cmd_s3(args: &[String]) -> Result<ExitCode, BoxError> {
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
    // The multipart reaper declaration is a deployment property too, refused here before the
    // listener binds when it is neither `true` nor `false`; `serve_s3` reads it again before it
    // serves, as `serve_s3_role` re-checks the chunk size.
    multipart_reaper_deployed()?;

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
pub(super) fn compose_s3_gateway<M, C, Co>(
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
pub(super) fn parse_s3_chunk_size(raw: Option<&str>) -> Result<Option<usize>, BoxError> {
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

/// Read the multipart reaper declaration, [`s3::MULTIPART_REAPER_ENV`] (#668): `true` once a
/// custodian runs the multipart reaper over the store this role serves, `false` or absent until
/// then. Anything else (`yes`, `1`, an empty value, a value that is not UTF-8) is refused, so a
/// typo never decides whether multipart is served.
///
/// Proposal 0016 makes the reaper the only exit for an abandoned upload, which otherwise holds
/// one of the fleet's few admission slots for good, so a deployment without it is misconfigured
/// (`0016:236-268`). Undeclared, the front door refuses every multipart verb it serves with `503
/// ServiceUnavailable` naming the variable, and [`serve_s3`] raises a repeating alarm.
pub(super) fn multipart_reaper_deployed() -> Result<bool, BoxError> {
    let name = s3::MULTIPART_REAPER_ENV;
    match std::env::var(name) {
        Ok(value) if value == "true" => Ok(true),
        Ok(value) if value == "false" => Ok(false),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(value) => Err(format!(
            "s3: {name}={value:?} is neither `true` nor `false`; set it to `true` only where a \
             custodian runs the multipart reaper over this store"
        )
        .into()),
        Err(std::env::VarError::NotUnicode(value)) => {
            Err(format!("s3: {name}={value:?} is not UTF-8; it must be `true` or `false`").into())
        }
    }
}

/// How often a front door serving with no multipart reaper declared raises its alarm.
const REAPER_ALARM_INTERVAL: Duration = Duration::from_secs(10);

/// The repeating alarm of a front door whose deployment has not declared the multipart reaper
/// (#668): at once, then every [`REAPER_ALARM_INTERVAL`] for as long as it serves. Two signals in
/// the shape of the workspace's other operator signals (`crates/custodian/src/gc.rs`,
/// `emit_malformed`), each to its own destination: a counter into the role's metrics sink, and
/// an audit event on the process's log. An audit event raised inside the metrics-only sink would
/// reach no log at all. The interval is the runtime's own timer: it paces a signal and decides
/// nothing about any record, so it belongs to no correctness lifecycle (ADR-0009).
async fn alarm_reaper_undeclared(metrics: Option<tracing::Dispatch>) {
    let mut every = tokio::time::interval(REAPER_ALARM_INTERVAL);
    loop {
        every.tick().await;
        crate::multipart::emit_metric(metrics.as_ref(), || {
            tracing::warn!(monotonic_counter.s3_multipart_reaper_undeclared = 1_u64);
        });
        tracing::warn!(
            target: "wyrd.gateway.multipart.audit",
            action = "reaper-undeclared",
            variable = s3::MULTIPART_REAPER_ENV,
            interval_secs = REAPER_ALARM_INTERVAL.as_secs(),
            "multipart uploads are refused 503: this deployment has not declared that a \
             custodian runs the multipart reaper, the only exit for an abandoned upload — \
             operator signal",
        );
    }
}

/// The S3 front door's **restore gate** over a gateway's store (#670, `s3::MultipartRestoreGate`):
/// before every multipart verb, one read of the store's restore-fence record and nothing else
/// (`Gateway::unfinished_restore`). The record is the post-restore pass's own
/// (`wyrd custodian --reconcile-after-restore`): it opens a generation, not complete, before its
/// first write, and marks it complete after its last. The gate is defence in depth: the
/// deployment order, that pass before any gateway is re-enabled, is the guarantee
/// (`docs/design/architecture/06-runtime-view.md`).
struct StoreRestoreGate<M, C, Co>(Arc<Gateway<M, C, Co>>);

impl<M, C, Co> s3::MultipartRestoreGate for StoreRestoreGate<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: wyrd_traits::Coordination + Send + Sync + 'static,
{
    fn unfinished_generation(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<Option<u64>, BoxError>> {
        Box::pin(self.0.unfinished_restore())
    }
}

/// Seed the gateway's shared, persisted inode allocator from persisted state (#364 durability
/// finding 1) and serve the S3 HTTP wire surface over `listener` until it stops. Generic over the
/// three backend seams (`M` metadata × `C` chunk plane × `Co` coordination) so every
/// composition `cmd_s3` selects — the redb+mem+FS single-node front door, the
/// redb+mem+gRPC-fanout cluster front door, and the tikv+etcd production composition —
/// runs this identical serve path, differing only in the concrete backends handed in.
///
/// It reads the multipart reaper declaration first ([`multipart_reaper_deployed`]) and returns an
/// error before opening or serving anything when it is neither `true` nor `false`. Undeclared,
/// the front door refuses multipart and the repeating alarm runs until the serve ends
/// ([`alarm_reaper_undeclared`]). Declared or not, it installs the restore gate over the
/// gateway's store (`StoreRestoreGate`, #670), so no multipart verb is served while the store
/// records a post-restore pass that has not completed.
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
    // The multipart reaper declaration, re-read before anything is opened or served (as
    // `serve_s3_role` re-checks the chunk size): a value that is neither `true` nor `false`
    // ends the role here, before a request can be answered under it.
    let reaper_deployed = multipart_reaper_deployed()?;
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
    config.multipart_reaper_deployed = reaper_deployed;
    // The gateway's own counter (a multipart Create refused for a profile skew) reports through
    // the same sink as the front door's.
    if let Some(metrics) = &metrics {
        gateway.attach_metrics_dispatch(metrics.clone());
    }
    // Undeclared, the alarm repeats for exactly as long as this front door serves: the guard
    // aborts it when the serve ends or its future is dropped.
    let _alarm = (!reaper_deployed).then(|| {
        crate::dserver::AbortOnDrop(tokio::spawn(alarm_reaper_undeclared(metrics.clone())))
    });
    // The restore gate (#670), over the same store the gateway serves.
    let restore_gate = Arc::new(StoreRestoreGate(Arc::clone(&gateway)));
    // The request plane's sink (observability floor, item 4 + the item-3 role wiring): the
    // front door emits its RED metrics into the role's telemetry handle. `None` leaves them on
    // the ambient subscriber -- the composition an in-process caller gets.
    let mut server = s3::S3Gateway::new(gateway, config).with_multipart_restore_gate(restore_gate);
    if let Some(metrics) = metrics {
        server = server.with_metrics_dispatch(metrics);
    }
    server.serve(listener).await?;
    Ok(())
}
