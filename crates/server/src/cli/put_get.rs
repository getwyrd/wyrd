use super::*;

/// Parse a `--durability` value: `rs(k,m)` (Reed-Solomon) or `none`/`replication(1)`.
pub(super) fn parse_durability(s: &str) -> Result<EcScheme, BoxError> {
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
pub(super) fn cmd_put(args: &[String]) -> Result<ExitCode, BoxError> {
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
    let next_id = crate::ChunkIds::new().minter();
    let outcome = write::write_new_object(
        meta,
        chunks,
        ROOT,
        key,
        inode_id,
        data,
        chunk_size,
        durability,
        // Every clock read (each chunk's lease, each completed chunk, the commit) returns the
        // CLI's fixed logical zero, so no lease renewal ever comes due (#560) and the
        // commit-instant lease check is inert ON THIS PATH BY DESIGN: the logical-zero stamp is a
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
pub(super) fn cmd_get(args: &[String]) -> Result<ExitCode, BoxError> {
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
