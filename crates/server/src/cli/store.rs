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
pub(super) fn chunk_id_minter(inode_id: u64) -> impl FnMut() -> ChunkId {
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
pub(super) fn tokio_runtime() -> Result<tokio::runtime::Runtime, BoxError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}
