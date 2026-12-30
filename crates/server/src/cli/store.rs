use super::*;

/// Open the on-disk chunk store under `data_dir`, creating the dir if needed. The
/// metadata store is opened separately so the backend can be selected by config.
pub(super) fn open_local_chunks(data_dir: &str) -> Result<FsChunkStore, BoxError> {
    let dir = Path::new(data_dir);
    std::fs::create_dir_all(dir)?;
    let chunks = FsChunkStore::open(dir.join("chunks"))?;
    Ok(chunks)
}

/// Where the local redb metadata store of `data_dir` lives.
pub(super) fn local_meta_redb_path(data_dir: &str) -> PathBuf {
    Path::new(data_dir).join("meta.redb")
}

/// Open the local redb metadata store under `data_dir`, creating the dir if
/// needed — the dev-default backend for the local-disk path (ADR-0014).
pub(super) fn open_local_meta_redb(data_dir: &str) -> Result<RedbMetadataStore, BoxError> {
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
pub(super) fn open_existing_local_meta_redb(data_dir: &str) -> Result<RedbMetadataStore, BoxError> {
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
pub(super) fn open_existing_local_meta_redb_for(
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

/// Allocate an inode id from the persisted `meta:next_inode` counter: core's allocator
/// ([`wyrd_core::inode_alloc::allocate`], #1247) on this role's tokio clock
/// ([`crate::AllocClock`]). It hands out no id an `inode:` record or an outstanding generation
/// obligation is keyed by, never `0`, and never overflows, whatever the counter holds. Its
/// retries are bounded by a 2 s **retry budget** (`ALLOC_BUDGET_MILLIS`): no store call, commit
/// or read, starts once it is spent, and the call in flight runs to the backend's own deadline.
///
/// Public, and generic over `M: MetadataStore`, so tests drive this exact production path over
/// redb and over wrapping stores (`crates/server/tests/backend_selection.rs`).
pub async fn alloc_inode<M: MetadataStore>(meta: &M) -> Result<u64, BoxError> {
    wyrd_core::inode_alloc::allocate(meta, &mut crate::AllocClock::new()).await
}

/// Raise the persisted `meta:next_inode` counter so the next [`alloc_inode`] starts at or
/// above `floor`: the startup seed [`crate::Gateway::recover`] runs, delegated to core
/// ([`wyrd_core::inode_alloc::seed_floor`], #1247). Total over the counter's value (#652): a
/// counter whose bytes are not a number is replaced under a compare-and-set on the exact bytes
/// read and attributed on `wyrd.metadata.recovery.audit` with what happened to it. Bounded: a
/// counter it keeps losing the compare-and-set on is left in place for the allocator, which does
/// not trust it.
///
/// A counter the store refuses to return as too large
/// ([`ValueCeilingExceeded`](wyrd_traits::ValueCeilingExceeded)) is attributed there too and left
/// in place, since there are no bytes to compare. This still answers `Ok(())`, and every
/// [`alloc_inode`] fails with the store's error until an operator repairs the counter (#1280).
pub async fn seed_next_inode_floor<M: MetadataStore>(meta: &M, floor: u64) -> Result<(), BoxError> {
    wyrd_core::inode_alloc::seed_floor(meta, floor).await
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
// (`alloc_inode` + `crate::ChunkIds`): the inode comes from the persisted
// `meta:next_inode` counter, the chunk ids from a random epoch (#1245). That is what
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
/// as a clear startup error rather than a mid-write failure. The clients have no
/// request timeout; `wyrd put --endpoints` dials with one ([`cluster_put_object`]).
pub async fn connect_fanout(endpoints: &[String]) -> Result<GrpcFanout, BoxError> {
    dial_fanout(endpoints, None).await
}

/// How long `wyrd put --endpoints` gives one fragment write, from sending it to the end of the D
/// server's answer, and how long it gives each endpoint to accept the dial ([`cluster_put_object`]).
///
/// Twice [`dserver::DEFAULT_REQUEST_TIMEOUT`], the time a D server gives itself for one request, so
/// that one that is slow but alive normally ends a request before this does, and says how it ended.
/// One started with a longer `--request-timeout-secs` is still given only this long.
pub const PUT_REQUEST_TIMEOUT: Duration = dserver::DEFAULT_REQUEST_TIMEOUT.saturating_mul(2);

/// Dial every endpoint, each client with the request `timeout` if there is one.
async fn dial_fanout(
    endpoints: &[String],
    timeout: Option<Duration>,
) -> Result<GrpcFanout, BoxError> {
    if endpoints.is_empty() {
        return Err("connect_fanout: at least one endpoint is required".into());
    }
    let mut clients = Vec::with_capacity(endpoints.len());
    for endpoint in endpoints {
        let dialed = match timeout {
            Some(timeout) => GrpcChunkStore::connect_with_timeout(endpoint.clone(), timeout).await,
            None => GrpcChunkStore::connect(endpoint.clone()).await,
        };
        let client =
            dialed.map_err(|e| format!("gateway: cannot connect to D server `{endpoint}`: {e}"))?;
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
/// inode from the persisted `meta:next_inode` counter and chunk ids from a random
/// epoch (#1245) — exactly the local-disk path's [`write::write_new_object`] composition,
/// with the on-disk chunk store swapped for the gRPC fan-out. Persisting the inode ids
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
    Ok(outcome)
}

/// All of `wyrd put --endpoints` but its arguments and its output: dial the D servers, open the
/// metadata store, and store the object ([`cluster_store_put`]). A fragment write not fully
/// answered within [`PUT_REQUEST_TIMEOUT`] fails.
///
/// When a metadata call fails or a lease is lost, `write::lease_and_write` waits for the writes it
/// has open before it answers, and sets no limit of its own. Without the limit set here, a D
/// server that stays connected and never finishes an answer would keep the PUT from ever reporting
/// that error (#1274).
///
/// Public so that a test drives the dial the command makes, not one of its own. `open_meta` runs
/// once every D server has accepted the dial.
pub async fn cluster_put_object<M: MetadataStore>(
    endpoints: &[String],
    open_meta: impl Future<Output = Result<M, BoxError>>,
    key: &str,
    data: &[u8],
    chunk_size: usize,
    durability: EcScheme,
) -> Result<CommitOutcome, BoxError> {
    let chunks = dial_fanout(endpoints, Some(PUT_REQUEST_TIMEOUT)).await?;
    let meta = open_meta.await?;
    cluster_store_put(&meta, &chunks, key, data, chunk_size, durability).await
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
pub(super) fn tokio_runtime() -> Result<tokio::runtime::Runtime, BoxError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}
