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
