//! The Wyrd S3 gateway (L1, access layer): composes the concrete backends and
//! maps minimal S3 PUT/GET onto the client write and read paths.
//!
//! This is the one place that knows concretes (ADR-0010) — `server`'s `main` and
//! the tests pick the redb metadata store, the filesystem chunk store, and the
//! in-memory coordination, and a networked profile swaps them here without
//! touching any caller. PUT/GET/DELETE are exposed both as in-process methods and,
//! from the M4 first-deployment gate, over an S3-compatible HTTP wire surface with
//! mandatory SigV4 auth and **streaming** request/response bodies (the [`s3`]
//! module, issue #364, m4-first-deployment-blueprint). Full S3 semantics beyond
//! object PUT/GET/DELETE (multipart / ListObjectsV2 / ACLs beyond signing) remain
//! deferred.

#![forbid(unsafe_code)]
// The simulation build leaves out `cli` and `dserver` (they need real gRPC transport), so the
// items only they call are unused there. The normal build still lints them.
#![cfg_attr(madsim, allow(dead_code))]

#[cfg(not(madsim))]
mod bounded_reads;
pub mod cli;
pub mod consistency_observable;
pub mod consistency_workload;
mod container_delete;
mod container_listing;
pub mod custodian;
#[cfg(not(madsim))]
pub mod dserver;
pub mod logging;
mod multipart;
pub mod version;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bounded_reads::BoundedReads;
use bytes::Bytes;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument;
use wyrd_core::metadata::{self, BucketNow, EcScheme, InodeId};
use wyrd_core::multipart::{
    max_part_bytes, max_single_put_bytes, MAX_MAP_CHUNKS, MAX_STAGED_CHUNKS,
};
use wyrd_core::{read, write};
use wyrd_traits::{
    ChunkId, CommitOutcome, Coordination, MetadataStore, PlacementChunkStore, Result, WriteBatch,
};

// The client-facing gateway seam this crate composes concretes behind (ADR-0010). The S3
// wire surface (`wyrd-gateway-s3`) is generic over `ObjectGateway`; `Gateway` implements it.
pub use wyrd_gateway_core::GatewayError;
use wyrd_gateway_core::{
    resolve_byte_range, ByteRange, ContainerCreateAnswer, ContainerDeleteAnswer, ContainerGateway,
    ContentHash, Generation, ListedContainer, ListingPage, ListingRequest, MultipartAbortAnswer,
    MultipartCompleteAnswer, MultipartCreateAnswer, MultipartGateway, MultipartListPartsAnswer,
    MultipartListUploadsAnswer, MultipartUploadPartAnswer, NamedParts, ObjectGateway, ObjectMeta,
    ObjectRead, PublishedObject, RangeOutcome, RangeRead,
};

/// The root inode every object key is bound under — a flat namespace at M0.
const ROOT: InodeId = 0;
/// Default durability: Reed-Solomon RS(6,3) — k=6 data, m=3 parity (proposal 0003).
pub const DEFAULT_DURABILITY: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };
/// Default chunk size (1 MiB): what [`Gateway::new`] composes, and so what `wyrd s3` runs
/// when it is given no `--chunk-size`.
const DEFAULT_CHUNK_SIZE: usize = 1 << 20;
/// The largest chunk size `wyrd s3 --chunk-size` accepts: 16 MiB, inclusive.
///
/// The ceiling comes from the D-server transport, not from memory. Each chunk is
/// erasure-coded on its own ([`DEFAULT_DURABILITY`], RS(6,3)), so one fragment is about a
/// sixth of the chunk plus its header and checksum, and each fragment crosses the wire whole
/// in ONE unary gRPC message (`PutFragment` / `GetFragment`,
/// `crates/proto/proto/wyrd/v0/chunk.proto`). Every receiver of those messages keeps
/// tonic's default 4 MiB receive limit: the D server for a PUT (`ChunkStoreServer::new` in
/// `dserver.rs`) and the gateway's gRPC client for a GET (`ChunkStoreClient::new` in
/// `crates/chunkstore-grpc/src/client.rs`). A 24 MiB chunk already makes a 4 MiB fragment
/// payload and its PUT fails; 16 MiB keeps each fragment near 2.67 MiB, leaving room for
/// the envelope to grow. Two things move this bound: a default durability with a smaller k
/// (bigger fragments per chunk), and a change to the transport limit. Raising the ceiling
/// means raising the transport limit first.
///
/// One ceiling for both chunk planes: the local-FS plane has no gRPC hop, but a value that
/// works on one node must not start failing when `--endpoints` is added.
pub(crate) const MAX_CHUNK_SIZE: usize = 16 << 20;
/// The single-`PutObject` object size a gateway must be able to publish whatever its
/// `--chunk-size`: what the default gateway publishes, [`MAX_MAP_CHUNKS`] chunks of
/// [`DEFAULT_CHUNK_SIZE`] (158 MiB).
///
/// A single PUT is published as ONE flat chunk map (`write::commit_create`, one `ChunkRef`
/// per chunk); segmented publication has no producer on this path, and a single PUT stays
/// flat by design (proposal 0016, "Map value ceiling"). That map is one metadata value, and
/// [`MAX_MAP_CHUNKS`] is how many chunk refs one value holds (sized at RS(6,3), this
/// crate's [`DEFAULT_DURABILITY`]): `⌊MAX_ROOT_VALUE_BYTES /
/// MAX_CHUNKREF_BYTES⌋ = ⌊50_000 / 315⌋ = 158` (`crates/core/src/multipart.rs`
/// `MAX_CHUNKREF_BYTES`, `VALUE_CHUNK_CAPACITY`, `MAX_MAP_CHUNKS`), where
/// `MAX_ROOT_VALUE_BYTES` is the half of FoundationDB's `MAX_VALUE_BYTES = 100_000` that a
/// chunk table may spend (`crates/core/src/metadata.rs`). So the largest single-PUT object a
/// gateway can publish is `MAX_MAP_CHUNKS × chunk_size`, linear in the chunk size
/// ([`max_single_put_bytes`], the one derivation the PUT refusal reads too, #671).
const SUPPORTED_FLAT_OBJECT_BYTES: usize = max_single_put_bytes(DEFAULT_CHUNK_SIZE as u64) as usize;
/// The smallest chunk size `wyrd s3 --chunk-size` accepts: 1 MiB, inclusive — derived, the
/// smallest chunk whose flat map still holds [`SUPPORTED_FLAT_OBJECT_BYTES`] inside
/// [`MAX_MAP_CHUNKS`] refs.
///
/// Below it the gateway would refuse objects the default gateway stores: at 1 byte a ~1 KiB
/// object already names over a thousand refs, and every PUT past `MAX_MAP_CHUNKS ×
/// chunk_size` is refused `EntityTooLarge` (#671). The flag may move the single-PUT envelope
/// up (with [`MAX_CHUNK_SIZE`]), never below what the default gateway stores. This is also the floor
/// of proposal 0016's `chunk_size` knob range, `[1 MiB, chunk_size_max]`. Lowering it means
/// landing segmented publication for single PUTs first.
pub(crate) const MIN_CHUNK_SIZE: usize =
    SUPPORTED_FLAT_OBJECT_BYTES.div_ceil(MAX_MAP_CHUNKS as usize);
const _: () = assert!(MIN_CHUNK_SIZE <= DEFAULT_CHUNK_SIZE && DEFAULT_CHUNK_SIZE <= MAX_CHUNK_SIZE);
/// S3's own limit on one PUT and on one part: 5 GiB.
const S3_MAX_PUT_BYTES: u64 = 5 << 30;
// S3's 5 GiB limit on a single PUT and on one part cannot be reached while the flat-map and
// part ceilings at the largest chunk stay below it (158 × 16 MiB ≈ 2.47 GiB), so the gateway
// carries no runtime 5 GiB check. Pinned here so raising `MAX_CHUNK_SIZE` past about 33 MiB
// fails the build until that check arrives with it (#671).
const _: () = assert!(max_single_put_bytes(MAX_CHUNK_SIZE as u64) <= S3_MAX_PUT_BYTES);
const _: () = assert!(max_part_bytes(MAX_CHUNK_SIZE as u64) <= S3_MAX_PUT_BYTES);
// Objects above the single-PUT ceiling are multipart's: at the smallest chunk `--chunk-size`
// accepts, a multipart object still holds more than proposal 0016's 10 GiB launch requirement
// (80,896 chunks of 1 MiB, about 79 GiB). Lowering the floor or the staged cap below that
// fails the build (#671).
const _: () = assert!(MAX_STAGED_CHUNKS as u64 * MIN_CHUNK_SIZE as u64 > 10 << 30);
/// Default pending-ledger lease lifetime.
const DEFAULT_LEASE_TTL_MILLIS: u64 = 30_000;
/// Coordination group under which gateway nodes register for discovery.
const NODES_GROUP: &str = "nodes";
/// Lease lifetime for a node registration. Generous because the single-process
/// gateway does not run a renewal loop at M0; a networked node would renew.
const NODE_LEASE_TTL: Duration = Duration::from_secs(3600);

/// An S3 gateway over a metadata store, a chunk store, and a coordination
/// backend. Generic over the three seams so the concretes are chosen by the
/// composing binary (ADR-0010).
pub struct Gateway<M, C, Co> {
    // Shared ownership, wrapped inside `new` (#668, #1194): a multipart verb that commits runs
    // on a task of its own that may outlive the request that started it (`MultipartGateway`
    // below), and a task that outlives `&self` cannot borrow what it writes to. Create and Abort
    // take the metadata store; UploadPart takes the chunk store and the chunk-id minter too.
    // Every other path borrows them as before.
    meta: Arc<M>,
    chunks: Arc<C>,
    coord: Co,
    chunk_size: usize,
    durability: EcScheme,
    lease_ttl_millis: u64,
    // Id allocation is cluster-safe: several gateway processes may run active-active over one
    // shared fleet (M4, "one shared front door, N gateways", #465), so no id may be minted
    // from per-process state that two processes seeded identically. Inodes come from the
    // SHARED store's `meta:next_inode` CAS allocator (`wyrd_core::inode_alloc`, the CLI
    // cluster path's scheme), so two gateways never mint the same inode. Chunk ids are
    // **coordination-free** (ADR-0019): a per-gateway random epoch (the high 64 bits) makes
    // two processes draw disjoint id ranges without any shared counter, and a per-gateway
    // monotonic sequence (the low 64 bits) never repeats within a process — so an
    // overwrite of an existing inode mints a fresh chunk id rather than re-minting (and
    // clobbering) the prior version's. This is restart-safe by construction — a new process
    // resumes inodes from the persisted counter and draws a fresh chunk epoch, never replaying
    // a committed id and corrupting an object (issue #364 finding 1, preserved and generalised).
    // Both halves live in `ChunkIds`, whose clones share the sequence (#1194).
    chunk_ids: ChunkIds,
    // The role's metrics sink, for the one counter this gateway raises itself: a multipart
    // Create refused for a budget-profile skew (`multipart::alarm_profile_skew`). Set once, by
    // `cli::serve_s3` when its role wired a sink; unset, the counter goes to the ambient
    // subscriber, as the S3 front door's request plane does with no sink.
    metrics: OnceLock<tracing::Dispatch>,
}

impl<M, C, Co> Gateway<M, C, Co>
where
    M: MetadataStore,
    // `PlacementChunkStore` (its supertrait is `ChunkStore`) so the read path resolves
    // each fragment from the committed placement record, not `index % n` (0005, M3.1).
    C: PlacementChunkStore,
    Co: Coordination,
{
    /// Compose a gateway over the given backends.
    pub fn new(meta: M, chunks: C, coord: Co) -> Self {
        Self {
            meta: Arc::new(meta),
            chunks: Arc::new(chunks),
            coord,
            chunk_size: DEFAULT_CHUNK_SIZE,
            durability: DEFAULT_DURABILITY,
            lease_ttl_millis: DEFAULT_LEASE_TTL_MILLIS,
            chunk_ids: ChunkIds::new(),
            metrics: OnceLock::new(),
        }
    }

    /// Route the counter this gateway raises itself into `dispatch`, the role's metrics sink
    /// (`wyrd_telemetry::DurabilityTelemetry::metrics_dispatch`). The first sink attached is
    /// kept; `cli::serve_s3` attaches the one it hands the S3 front door, so both report through
    /// one telemetry handle.
    pub(crate) fn attach_metrics_dispatch(&self, dispatch: tracing::Dispatch) {
        let _ = self.metrics.set(dispatch);
    }

    /// Seed the **shared, persisted** inode allocator from persisted state so this gateway
    /// resumes allocating *above* every inode already on disk — a restart over a non-empty
    /// store, or an in-place upgrade from a store an older single-process gateway wrote with
    /// no `meta:next_inode` counter, never re-mints a committed inode id and spuriously
    /// rejects a new-key PUT (issue #364 durability finding 1, preserved).
    ///
    /// Chunk ids need **no** recovery: they are coordination-free (a per-gateway random
    /// epoch, `ChunkIds`, ADR-0019), so a fresh process draws a disjoint id
    /// range and can never replay a committed chunk id. A fresh store leaves the allocator at
    /// its default (next id 1), exactly as [`new`](Gateway::new) leaves it. Since #487 that
    /// has been true of *every* minter in the tree, so [`metadata::high_water_marks`] no
    /// longer computes a chunk-id floor for this call to discard (issue #652).
    ///
    /// The composition root calls this after `new` and before serving
    /// (`server::cli::serve_s3`, `cli.rs:1415`). Idempotent and monotone: it only ever
    /// *raises* the persisted counter, so a concurrent allocation already past the mark is
    /// never rewound.
    ///
    /// **It is total over the store's contents** (issue #652): it runs before this gateway
    /// serves anything, so an `Err` here costs *every healthy object* its availability and
    /// nothing but manual repair leaves that state (`docs/principles.md` §5 C-1). Neither a
    /// record [`metadata::high_water_marks`] cannot read nor a `meta:next_inode` counter
    /// [`seed_floor`](wyrd_core::inode_alloc::seed_floor) cannot read ends it — each is
    /// attributed on the `wyrd.metadata.recovery.audit` seam and recovery continues. Every
    /// `inode:` key on disk still raises the mark, and a counter whose bytes are not a number is
    /// replaced with it. The seed is **bounded** too: a counter it keeps losing the
    /// compare-and-set on is left to the allocator, which does not trust it (#1247).
    ///
    /// One counter is **not** repaired: a value the store refuses to return as too large
    /// ([`ValueCeilingExceeded`](wyrd_traits::ValueCeilingExceeded)) leaves no bytes to require in
    /// a compare-and-set. The seed leaves it in place and this gateway starts: what is stored is
    /// served, and everything that needs a new inode id fails with the store's error until an
    /// operator repairs the counter (#1280).
    pub async fn recover(&self) -> Result<()> {
        let max_inode = metadata::high_water_marks(&*self.meta).await?;
        // A mark of `u64::MAX - 1` (the last id handed out) or `u64::MAX` (a stray record;
        // `saturating_add` binds only there) gives a floor of `u64::MAX`, an id with no
        // successor. The seed reads that floor as naming no id to resume from, and the
        // allocator starts again from 1 rather than overflowing (#1247).
        wyrd_core::inode_alloc::seed_floor(&*self.meta, max_inode.saturating_add(1)).await
    }

    /// The generation of a post-restore pass this gateway's store records as begun and not
    /// completed, if any: the one read the S3 front door's restore gate makes before every
    /// multipart verb (#670; `multipart::unfinished_restore`, installed by
    /// [`serve_s3`](crate::cli::serve_s3)). An `Err` is a record the gate cannot read, which
    /// refuses the verb.
    pub(crate) async fn unfinished_restore(&self) -> Result<Option<u64>> {
        multipart::unfinished_restore(&*self.meta).await
    }

    /// Set the chunk size every object is split into before erasure coding.
    ///
    /// This is the `wyrd s3` role's configuration seam: `--chunk-size N` reaches the
    /// gateway through here on every composition (`cli::serve_s3_role`). The role refuses a
    /// value outside `MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE` (1 MiB to 16 MiB) before it starts;
    /// this builder itself only
    /// floors `0` to `1`, so a library caller cannot divide by zero. Tests also use it to
    /// force multi-chunk objects.
    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size.max(1);
        self
    }

    /// Set the durability scheme objects are stored under.
    pub fn with_durability(mut self, durability: EcScheme) -> Self {
        self.durability = durability;
        self
    }

    /// Register this node in the coordination seam so peers can discover it. At
    /// M0 this mainly proves all three backends are genuinely composed.
    pub async fn announce(&self, node: &str) -> Result<()> {
        self.coord
            .register(
                NODES_GROUP,
                Bytes::copy_from_slice(node.as_bytes()),
                NODE_LEASE_TTL,
            )
            .await?;
        Ok(())
    }

    /// The nodes currently registered with the coordination backend.
    pub async fn nodes(&self) -> Result<Vec<Bytes>> {
        self.coord.discover(NODES_GROUP).await
    }

    /// S3 PUT: store `data` under `key`, creating the object or overwriting an
    /// existing one. Runs the four-phase write protocol; the commit is atomic and
    /// conditional, so a concurrent writer would lose with an error rather than
    /// corrupt the object.
    ///
    /// A buffered PUT is one flat map like any other single PUT, so `data` longer than
    /// [`max_single_put_bytes`] at this gateway's chunk size is refused with
    /// [`GatewayError::EntityTooLarge`] before any chunk is planned or written (#671).
    ///
    /// Its data phase keeps its pending leases live by the rule every PUT path shares
    /// ([`write::lease_and_write`], #560): a PUT whose chunks complete less than half a lease TTL
    /// apart, and whose renewals each land before the earliest lease lapses, keeps every lease
    /// live however long the data phase runs, and its last chunk
    /// completes with more than half a TTL left on every lease, the margin its commit runs in.
    /// One that goes a TTL or more without completing a chunk, or whose renewal lands at or past
    /// the earliest lease's expiry, stops there: it dispatches no further chunk, waits out the
    /// writes already in flight, and loses as its commit would have.
    ///
    /// The buffered PUT serves the CLI demo and in-process callers, not the S3 front door, and
    /// writes its key as it is named whether or not the container the key names has a record. Its
    /// commit is pinned all the same (ADR-0046 §4 and §5, #1224), on the key's container as read
    /// before the data phase ([`name_pin`](Self::name_pin)): it lands only in the creation of the
    /// container it read, never once a delete holds that container, and, when the container had
    /// no record, only while it still has none. A container a delete holds at the read is
    /// [`GatewayError::NoSuchContainer`] with nothing written; one fenced, removed or created
    /// after the read loses the commit, publishing nothing ([`commit_written`](Self::commit_written)).
    pub async fn put_object(&self, key: &str, data: &[u8]) -> Result<()> {
        self.admit_single_put(data.len() as u64)?;
        let bucket = self.name_pin(key).await?;
        let mut plan = write::plan_write(data, self.chunk_size, self.durability, || {
            self.mint_chunk_id()
        })?;
        // Intent + Data through the helper `wyrd put` runs (`write::lease_and_write`), keeping the
        // pending leases live by the rule every PUT path shares, the streaming PUT included
        // (#560), on the gateway's one clock, `now_millis`, which the commit reads too. A renewal
        // that found a lease already lapsed, or landed too late to count, stopped the write, and
        // the PUT must not commit after it: it answers as a lost commit would, leaving its leases
        // for the sweep.
        if write::lease_and_write(
            &*self.meta,
            &*self.chunks,
            &plan,
            now_millis,
            self.lease_ttl_millis,
        )
        .await?
            != CommitOutcome::Committed
        {
            return self.lost_write(bucket.as_ref()).await;
        }
        // A buffered PUT is a content publication like any other (ADR-0047): stamp the
        // digest and the publication instant so the S3 surface serves an ETag and
        // Last-Modified for buffered writes too — and so a buffered OVERWRITE of an
        // object uploaded with metadata re-stamps rather than serving the prior
        // version's digest for the new bytes. Stamped AFTER the data phase, immediately
        // before the commit, so `modified` records when the object became atomically
        // visible — not when a possibly-slow upload began — matching the streaming
        // path's post-stream stamp. No declared content type on this path, so
        // `content_type` stays `None` (GET falls back to the S3 default).
        plan.object_meta = metadata::ObjectMeta {
            etag: Some(hex(&Sha256::digest(data))),
            content_type: None,
            modified: Some(now_millis()),
        };
        self.commit_written(key, &plan, bucket.as_ref(), None)
            .await?;
        Ok(())
    }

    /// The largest object one PUT can publish at this gateway's chunk size: one flat map of
    /// at most `MAX_MAP_CHUNKS` refs ([`max_single_put_bytes`]).
    fn single_put_limit(&self) -> u64 {
        max_single_put_bytes(self.chunk_size as u64)
    }

    /// Admit a single PUT of `declared` bytes, or refuse it with
    /// [`GatewayError::EntityTooLarge`] when its flat map would pass `MAX_MAP_CHUNKS` refs.
    /// Every single-PUT path calls this before it writes anything (#671).
    fn admit_single_put(&self, declared: u64) -> Result<()> {
        let limit = self.single_put_limit();
        if declared > limit {
            return Err(GatewayError::EntityTooLarge { declared, limit }.into());
        }
        Ok(())
    }

    /// Phase 3–4 (commit + release) shared by the buffered and streaming PUT paths:
    /// resolve the key, CAS the new chunk map onto the prior inode (overwrite) or
    /// create it, and release the ledger on a winning commit. Once the commit has answered
    /// [`CommitOutcome::Committed`], this answers success whatever becomes of that release
    /// ([`write::release_published`], #1288). A concurrent writer
    /// loses with [`GatewayError::Conflict`] rather than corrupting the object. An overwrite
    /// also requires the key's dirent as it was read ([`write::commit_named_overwrite`]), so a
    /// key deleted, or its id issued to another object, since the lookup loses with
    /// [`GatewayError::Conflict`] too: it never writes over that other object, and never
    /// answers with an error about it (a refusal to retire it, a record that will not decode, no
    /// record at all) unless one read of the key's entry and the record together shows the key
    /// bound what was found ([`metadata::NamePin::prior`], [`metadata::NamePin::still_binds`]); a
    /// check that fails answers its own error.
    ///
    /// On an **overwrite** the prior object's fragments are superseded; they are orphaned in
    /// the *same atomic commit* that swaps the chunk map ([`write::commit_named_overwrite`] →
    /// [`metadata::commit_named_chunk_map_superseding_leased`]) — a grace record each, or, past
    /// one batch's budget or for a segmented prior, one retirement obligation the custodian
    /// drains into those records — so the custodian GC reclaims them after the reader-safe
    /// grace window — an overwrite neither leaks the old bytes (issue #364) nor tears a
    /// concurrent reader still streaming the prior version. A prior that cannot be retired
    /// whole (a missing segment record, a malformed placement), or whose obligation would not
    /// fit one batch beside the overwrite's own lease guards, is refused with
    /// [`metadata::UnretirableGeneration`] and nothing is written.
    ///
    /// `bucket` is the container the write is made in, as read before its data phase: the create
    /// or the overwrite requires, in its own commit, the container record's exact bytes, its
    /// creation identity, and no deletion fence (ADR-0046 decisions 4 and 5,
    /// [`metadata::require_bucket`]), so a container removed, created again or held by a delete
    /// while the body streamed makes the commit lose and publish nothing. That loss answers
    /// [`GatewayError::NoSuchContainer`] when the container has no record by then or a delete
    /// holds it ([`container_lost`](Self::container_lost)), and [`GatewayError::Conflict`]
    /// otherwise. `None` for a key in no container.
    ///
    /// Answers the `modified` the commit **stored**: the plan's own for a create, and for an
    /// overwrite the plan's ordered after the prior's ([`metadata::ordered_modified`], #768). The
    /// prior is the very record the winning commit required byte for byte, so this is the stored
    /// value and needs no read after the commit, which could find a later writer's object.
    async fn commit_written(
        &self,
        key: &str,
        plan: &write::WritePlan,
        bucket: Option<&metadata::BucketPin>,
        only: Option<&Generation>,
    ) -> Result<Option<u64>> {
        let proposed = plan.object_meta.modified;
        let (outcome, stored) = match metadata::NamePin::read(&*self.meta, ROOT, key).await? {
            // What the id holds is read by id, and the id may have been issued to another
            // object since the key was read (#1246): a record is overwritten only under the
            // key's pin, and no record, or one that will not decode, is the key's fault only
            // if the key bound that very finding (`NamePin::prior`).
            Some(name) => match name.prior(&*self.meta).await? {
                // The write was made from one version of the key and only replaces that one.
                // The commit requires `prior` byte for byte, so this check holds through it.
                metadata::NamedPrior::Record(prior)
                    if only.is_some_and(|read| {
                        read.etag != prior.etag || read.modified != prior.modified
                    }) =>
                {
                    (CommitOutcome::Conflict, None)
                }
                metadata::NamedPrior::Record(prior) => {
                    let outcome = write::commit_named_overwrite(
                        &*self.meta,
                        bucket,
                        &name,
                        &prior,
                        plan,
                        now_millis(),
                    )
                    .await?;
                    (
                        outcome,
                        metadata::ordered_modified(prior.modified, proposed),
                    )
                }
                // The key has moved: the overwrite could only lose its pin, so it answers as
                // the lost commit it would be.
                metadata::NamedPrior::Moved => (CommitOutcome::Conflict, None),
                metadata::NamedPrior::Dangling => return Err(GatewayError::DanglingDirent.into()),
            },
            // The version the write was made from is gone: creating would bring it back.
            None if only.is_some() => (CommitOutcome::Conflict, None),
            None => {
                // Allocate the inode from the SHARED store's `meta:next_inode` CAS allocator,
                // exactly as the CLI cluster path does (`cli::cluster_store_put`) — never a
                // per-process counter, so two active-active gateways mint DISTINCT inodes and
                // the create CAS resolves any dirent race cleanly (issue #477). It hands out
                // no id an `inode:` record or a generation obligation is keyed by (#1247).
                let inode_id =
                    wyrd_core::inode_alloc::allocate(&*self.meta, &mut AllocClock::new()).await?;
                let outcome = write::commit_create(
                    &*self.meta,
                    bucket,
                    ROOT,
                    key,
                    inode_id,
                    plan,
                    now_millis(),
                )
                .await?;
                (outcome, proposed)
            }
        };
        match outcome {
            CommitOutcome::Committed => {
                // The object is published: from here on nothing may answer a failure (#1288).
                write::release_published(&*self.meta, plan, key).await;
                Ok(stored)
            }
            CommitOutcome::Conflict => self.lost_write(bucket).await,
        }
    }

    /// The answer of a PUT that lost its commit, or stopped because it could only lose it:
    /// [`GatewayError::NoSuchContainer`] when `bucket`, the container it was written in, has no
    /// record by now or a delete holds it ([`container_lost`](Self::container_lost)), and
    /// [`GatewayError::Conflict`] otherwise. Always an `Err`, whatever the PUT would have
    /// answered (`T`).
    async fn lost_write<T>(&self, bucket: Option<&metadata::BucketPin>) -> Result<T> {
        match bucket {
            // The commit lost its container precondition if the record is gone or a delete
            // holds it: the container was removed (or is being removed) under the write,
            // which names it missing rather than a racing writer.
            Some(bucket) if self.container_lost(bucket).await? => {
                Err(GatewayError::NoSuchContainer.into())
            }
            _ => Err(GatewayError::Conflict.into()),
        }
    }

    /// The container `key` is stored in, as the pin a write or removal in it commits under
    /// (ADR-0046 decisions 4 and 5), or `None` when that container has no record or a delete
    /// holds it ([`metadata::BucketPin::read`]). The container is the key's segment before its
    /// first `/`: the flat `{container}/{key}` encoding every object is stored under (ADR-0046
    /// decision 3), the encoding [`list_container`](ContainerGateway::list_container) scans by. A
    /// key with no `/` is in no container.
    async fn container(&self, key: &str) -> Result<Option<metadata::BucketPin>> {
        match key.split_once('/') {
            Some((container, _)) => metadata::BucketPin::read(&*self.meta, container).await,
            None => Ok(None),
        }
    }

    /// [`container`](Self::container), refusing a key whose container has no record, or is held
    /// by a delete, with [`GatewayError::NoSuchContainer`]: the read every write or removal on the
    /// seam makes before it writes or removes anything.
    async fn container_pin(&self, key: &str) -> Result<metadata::BucketPin> {
        self.container(key)
            .await?
            .ok_or_else(|| GatewayError::NoSuchContainer.into())
    }

    /// The existence read every object read on the seam (GET, ranged GET, HEAD) makes first
    /// (ADR-0046 decision 4, a plain read of the record): [`GatewayError::NoSuchContainer`] for a
    /// key whose container has no record. A delete's fence does not hide a container from a
    /// reader: the delete may yet find the container not empty and release it.
    async fn container_exists(&self, key: &str) -> Result<()> {
        let Some((container, _)) = key.split_once('/') else {
            return Err(GatewayError::NoSuchContainer.into());
        };
        if row_exists(&*self.meta, &metadata::bucket_key(container)).await? {
            Ok(())
        } else {
            Err(GatewayError::NoSuchContainer.into())
        }
    }

    /// The pin the buffered PUT of `key` commits under: `None` for a key in no container (no
    /// `/`); the container's pin, or the pin of a name with no container record
    /// ([`metadata::BucketPin::read_name`]), otherwise; [`GatewayError::NoSuchContainer`] when a
    /// delete holds the container.
    async fn name_pin(&self, key: &str) -> Result<Option<metadata::BucketPin>> {
        let Some(container) = metadata::bucket_of(ROOT, key) else {
            return Ok(None);
        };
        match metadata::BucketPin::read_name(&*self.meta, container).await? {
            Some(pin) => Ok(Some(pin)),
            None => Err(GatewayError::NoSuchContainer.into()),
        }
    }

    /// Whether a commit made under `pin` that lost names its container missing: a delete holds
    /// the container now, or `pin` held a record and the container has none now. A container that
    /// still has a record (the same creation, one created again, or one that is damaged, which
    /// the store may refuse to return as too large), or that `pin` read with no record and that
    /// has one now, is not lost: the write answers [`GatewayError::Conflict`], and a retry finds
    /// the container as it is.
    async fn container_lost(&self, pin: &metadata::BucketPin) -> Result<bool> {
        Ok(match pin.read_again(&*self.meta).await? {
            BucketNow::Removed | BucketNow::Held => true,
            BucketNow::Unchanged | BucketNow::Changed => false,
        })
    }

    /// S3 GET: read the object stored under `key`, or `None` if there is none.
    /// Fragment checksums are verified on the way out (never returns bad data).
    pub async fn get_object(&self, key: &str) -> Result<Option<Vec<u8>>> {
        read::read_path(&*self.meta, &*self.chunks, ROOT, key).await
    }

    /// Mint a **coordination-free** chunk id (ADR-0019) from this gateway's [`ChunkIds`].
    fn mint_chunk_id(&self) -> ChunkId {
        self.chunk_ids.mint()
    }
}

/// The **coordination-free** chunk-id minter (ADR-0019) — the gateway's, and one per write on
/// both CLI `put` paths, so no chunk id is derived from an inode (#1245). The per-minter random
/// `epoch` ([`random_chunk_epoch`]) forms the high 64 bits, so two concurrently-active gateways
/// over the same fleet draw disjoint id ranges without any shared counter — neither can write a
/// fragment under a chunk id the other has committed or has in flight. The monotonic `next_seq`
/// forms the low 64 bits, so an id never repeats within a minter: an **overwrite** (which
/// reuses the inode but stores a new version's fragments) mints fresh ids rather than
/// re-minting the prior version's. The epoch's top bit is set, so every id is ≥ 2^127 — clear
/// of the `< 2^64` space no minter in this tree allocates from (which is why recovery computes
/// no chunk-id floor at all, issue #652).
///
/// A clone shares the sequence, so a multipart part staged on a task of its own (#1194,
/// `multipart::upload_part`) mints from the same sequence as the PUT paths, and the
/// within-process uniqueness above still holds.
#[derive(Clone)]
struct ChunkIds {
    epoch: u64,
    next_seq: Arc<AtomicU64>,
}

impl ChunkIds {
    /// A fresh minter: a new random epoch, its sequence at 0.
    fn new() -> Self {
        Self {
            epoch: random_chunk_epoch(),
            next_seq: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The next chunk id: the epoch over the next sequence number.
    fn mint(&self) -> ChunkId {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        (u128::from(self.epoch) << 64) | u128::from(seq)
    }

    /// This minter as the `next_id` closure [`write::write_new_object`] takes.
    fn minter(self) -> impl FnMut() -> ChunkId {
        move || self.mint()
    }
}

/// A chunk read of a GET body failed (#464): log it, and name the one failure a client can act
/// on. The reader task is detached, so before this its error reached no log at all, and a
/// response already under way can only be cut short.
///
/// Too few readable fragments to rebuild the chunk becomes
/// [`GatewayError::ObjectUnavailable`]: the wire layer reads the first piece of a body before it
/// sends a status line, and answers that one as a retryable service fault. Every other error is
/// handed on as it is. `piece` counts the chunks this read walks, from 0: the object's chunks for
/// a whole-object GET, the chunks covering the span for a ranged one.
fn unreadable_chunk(key: &str, piece: usize, err: wyrd_traits::BoxError) -> wyrd_traits::BoxError {
    match err.downcast_ref::<read::ReadError>() {
        Some(&read::ReadError::InsufficientFragments {
            chunk_id,
            have,
            need,
        }) => {
            tracing::error!(
                object_key = key,
                piece,
                chunk_id = %format_args!("{chunk_id:032x}"),
                fragments_readable = have,
                fragments_needed = need,
                "GET cannot rebuild a chunk: too few fragments are readable"
            );
            Box::new(GatewayError::ObjectUnavailable {
                chunk_id,
                have,
                need,
            })
        }
        _ => {
            tracing::error!(
                object_key = key,
                piece,
                error = %err,
                "GET could not read a chunk"
            );
            err
        }
    }
}

/// Draw a per-minter random 64-bit chunk-id epoch (top bit set) from OS entropy.
///
/// This is the coordination-free half of the chunk-id scheme (ADR-0019): two gateway
/// **processes** seeded from the same persisted state still draw **independent** epochs, so
/// their chunk-id ranges are disjoint and neither can overwrite a chunk the other committed —
/// the multi-writer invariant (issue #477), without a shared allocator. Setting the top bit
/// keeps every minted id ≥ 2^127, clear of the `< 2^64` space no minter in this tree
/// allocates from (issue #652).
///
/// The entropy is [`random_u64`]'s.
fn random_chunk_epoch() -> u64 {
    random_u64() | (1u64 << 63)
}

/// A fresh 128-bit token as 32 lowercase hex characters: two independent draws of
/// [`random_u64`]. A multipart upload's identity and a part attempt's id are minted from it
/// (`multipart`), and so are a bucket's creation identity ([`metadata::bucket_creation_key`],
/// written by `create_container`) and a bucket delete's fence token (`container_delete`).
fn random_token() -> String {
    format!("{:016x}{:016x}", random_u64(), random_u64())
}

/// A random `u64` from OS entropy: the gateway's one source of randomness, for its chunk-id
/// epoch and for a multipart upload's identity and admission backoff jitter
/// (`multipart::GatewayRuntime`).
///
/// The entropy comes from [`std::collections::hash_map::RandomState`], which the standard
/// library seeds from the OS RNG (the same source that keys `HashMap` against collision
/// attacks) — so no extra crate is pulled into the gateway binary, and each construction draws
/// a fresh key, so two draws in one process differ too.
fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

impl<M, C, Co> Gateway<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: Coordination + Send + Sync + 'static,
{
    /// The streaming PUT behind both publishing verbs of the [`ObjectGateway`] seam. `only` is
    /// the version of `key` the commit may replace, `None` for whatever it holds.
    async fn stream_publish<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        expected: ContentHash,
        content_type: Option<String>,
        only: Option<Generation>,
    ) -> Result<PublishedObject>
    where
        S: futures_util::Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        self.admit_single_put(declared_len)?;
        // ADR-0046 decision 4: the container must exist. Read before the body is polled, so a
        // PUT into an absent container is refused with nothing read and nothing written — no
        // chunk, no write lease; the commit then requires these exact bytes, so a container
        // removed while the body streams publishes nothing either.
        let bucket = self.container_pin(key).await?;
        let mut hashing = HashingSource::new(DeclaredLengthSource::new(source, declared_len));
        let mut plan = write::stream_write_data(
            &*self.meta,
            &*self.chunks,
            &mut hashing,
            self.chunk_size,
            self.durability,
            // A clock closure, not a fixed instant: `stream_write_data` reads it per chunk so
            // each chunk is leased from its own write time and the in-flight leases are renewed
            // as a slow upload progresses (issue #364 finding 2), and again after each renewal
            // lands, which counts only if every lease was still live then (issue #1276).
            now_millis,
            self.lease_ttl_millis,
            || self.mint_chunk_id(),
        )
        .await?;

        // The object's ETag (ADR-0047) is the SHA-256 the write path already streamed through
        // `HashingSource` — no second read of the body. Finalising consumes the hasher, so it
        // is computed once here and used both for the `Expected` integrity check below and as
        // the committed change-token.
        let digest = hex(&hashing.finalize());
        if let ContentHash::Expected(claimed) = expected {
            if !constant_time_eq(claimed.as_bytes(), digest.as_bytes()) {
                // Authenticated, but the delivered bytes are not the expected bytes:
                // abort before the commit — the leased fragments are never published.
                return Err(GatewayError::PayloadMismatch.into());
            }
        }
        // Stamp the object metadata onto the plan so it commits ATOMICALLY with the chunk map
        // (ADR-0047): the digest as the ETag, the client's declared content type verbatim, and
        // the publication instant (the commit call site — madsim virtualises `now_millis`).
        plan.object_meta = metadata::ObjectMeta {
            etag: Some(digest.clone()),
            content_type,
            modified: Some(now_millis()),
        };
        let modified = self
            .commit_written(key, &plan, Some(&bucket), only.as_ref())
            .await?;
        Ok(PublishedObject {
            etag: digest,
            modified,
        })
    }
}

/// `Gateway` **is** an [`ObjectGateway`] — the shared gateway seam (`wyrd-gateway-core`)
/// the S3 wire surface (`wyrd-gateway-s3`) and any future front-door drive objects through
/// (issue #364, T5-a). This impl maps the neutral seam onto the concrete write/read/delete
/// paths; the wire layer never names `M`/`C`/`Co`. The `Send + Sync + 'static` bounds are
/// what a networked front-door needs (it spawns the streaming-GET reader task).
impl<M, C, Co> ObjectGateway for Gateway<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: Coordination + Send + Sync + 'static,
{
    /// PUT, **streaming**: store the object whose bytes arrive over `source` without ever
    /// holding the whole object in memory — the "stream, don't buffer" invariant that closes
    /// the `0015:789` OOM cliff on the wire surface (issue #364). Each `chunk_size` piece is
    /// leased + written as it arrives ([`write::stream_write_data`]); only the
    /// leased-but-uncommitted chunk **map** is retained until the final commit.
    ///
    /// `expected` is the content-integrity check the wire layer already authenticated the
    /// body against (verified *before* this call runs, so a body is only ever read for an
    /// authenticated request). The data phase is leased garbage until the commit, so a body
    /// whose running SHA-256 does not match [`ContentHash::Expected`] is rejected **before**
    /// it is published — the write never commits and the sweep reclaims it.
    ///
    /// `declared_len` is checked against the single-PUT ceiling **before `source` is polled**,
    /// so an oversize PUT is refused from its headers with nothing read or written; the body
    /// is then held to `declared_len` ([`DeclaredLengthSource`]), so no front door can stream
    /// a flat map past `MAX_MAP_CHUNKS` refs by under-declaring (#671).
    ///
    /// This is [`publish_object_streaming`](Self::publish_object_streaming), answering its ETag.
    async fn put_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        expected: ContentHash,
        content_type: Option<String>,
    ) -> Result<String>
    where
        S: futures_util::Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        let published = self
            .publish_object_streaming(key, source, declared_len, expected, content_type)
            .await?;
        Ok(published.etag)
    }

    /// The streaming PUT itself ([`put_object_streaming`](Self::put_object_streaming) states its
    /// contract), answering the time its commit stored beside the ETag
    /// ([`commit_written`](Self::commit_written)).
    async fn publish_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        expected: ContentHash,
        content_type: Option<String>,
    ) -> Result<PublishedObject>
    where
        S: futures_util::Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        self.stream_publish(key, source, declared_len, expected, content_type, None)
            .await
    }

    async fn republish_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        content_type: Option<String>,
        read: Generation,
    ) -> Result<PublishedObject>
    where
        S: futures_util::Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        let expected = ContentHash::Unverified;
        self.stream_publish(
            key,
            source,
            declared_len,
            expected,
            content_type,
            Some(read),
        )
        .await
    }

    /// GET, **streaming**: resolve the object and return a body stream that reads it one
    /// chunk at a time (bounded-channel backpressure), so the whole object is never resident
    /// in the gateway heap (issue #364, `0015:789`). `None` if `key` has no committed object.
    /// Each chunk's fragment checksums are verified on the way out, so a streamed read still
    /// never yields corrupt bytes. The body is boxed to the neutral
    /// [`ObjectRead`](wyrd_gateway_core::ObjectRead) stream so the seam names no runtime
    /// detail, and the committed object size rides alongside it for response framing.
    async fn get_object_streaming(self: Arc<Self>, key: &str) -> Result<Option<ObjectRead>> {
        // ADR-0046 decision 4: a plain read of the container record first, so an absent
        // container answers `NoSuchContainer`, never a missing object.
        self.container_exists(key).await?;
        // Resolve the key to its generation through the ONE name-addressed lookup
        // (`metadata::resolve_named_chunk_map`, #1246): a flat map costs no extra read, a
        // segmented one is read from its bounded `seg:` range (proposal 0016 decision 7(e)).
        // A generation retired mid-resolve restarts from the KEY (decision 7(h)) — an
        // overwrite is not a deletion, so a concurrent one serves the new generation rather
        // than a spurious `NoSuchKey`, and a key deleted with its id issued to another object
        // answers `NoSuchKey` rather than that object. The answer is OWNED because this read
        // hands the list on to its reader task: a flat map's chunk list (and every placement
        // vector in it) is MOVED out of the record instead of deep-copied on the primary read
        // path (#686, restoring the #648 follow-up move of `bbdb7c5`).
        let Some(resolved) = metadata::resolve_named_chunk_map(&*self.meta, ROOT, key).await?
        else {
            return Ok(None);
        };
        // Frame the response from the generation the chunks actually came from: on a
        // restart the snapshot above describes bytes this stream is not about to send. The
        // owned answer carries that generation's framing fields by value, so taking them
        // copies no chunk.
        // Carry the committed object size out with the stream so the wire layer frames the
        // response (`Content-Length`): if a chunk read faults mid-stream (e.g. a fragment
        // reclaimed by a racing DELETE), the body ends early and the client detects the short
        // read as a truncation instead of a complete object (issue #364 carry-forward).
        let size = resolved.size;
        // Carry the committed object metadata (ADR-0047) out with the stream so the wire layer
        // can surface the ETag, the stored content type, and Last-Modified. A record written
        // before this model carries `None`, degrading to the pre-metadata wire behaviour.
        let etag = resolved.etag;
        let content_type = resolved.content_type;
        let modified = resolved.modified;
        let this = Arc::clone(&self);
        // Moved, not copied: the resolver already handed this list over by value.
        let chunk_map = resolved.chunks;
        // The reader task is spawned LAZILY — on the stream's first poll, not here — so a
        // caller that resolves the object and then never reads the body (the wire layer's
        // 304/412 conditional short-circuit drops the stream unread, issue #510 review) costs
        // ZERO chunk reads. An eager spawn races ahead the moment this returns: it fetches a
        // first chunk (and buffers up to the channel bound) before discovering at `tx.send`
        // that the receiver is gone — chunk-store I/O for a body nobody will ever see.
        // `Span::current()` is captured HERE, not at first poll: the S3 request span holding
        // `request_id` (#529) is live now, while the first poll happens wherever the response
        // body is driven — outside the request span. Without it every fault the read path
        // raises would be logged unattributed: the task is *detached*, so its errors already
        // reach no caller (#464 — "the gateway logged nothing for the failed read"), and an
        // unattributed log line could not be joined back to the request that provoked it.
        let span = tracing::Span::current();
        // Owned by the reader task, which names the object in the log line of a failed read.
        let key = key.to_owned();
        let stream = futures_util::stream::once(async move {
            // A small bound (a handful of chunks) so peak resident bytes stay O(chunk_size),
            // not O(object): the reader task blocks on the channel until the socket drains.
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(4);
            tokio::spawn(
                async move {
                    for (index, chunk) in chunk_map.iter().enumerate() {
                        // Read to its end even if the receiver has gone meanwhile: the read
                        // records a repair obligation for a fragment it found corrupt only
                        // once it is over, and a cancelled read would lose that finding. It does
                        // end: each fragment read is bounded ([`BoundedReads`]). The closed
                        // channel is noticed at the send below.
                        let piece = read::read_chunk_verified(
                            &*this.meta,
                            &BoundedReads(&*this.chunks),
                            chunk,
                        )
                        .await
                        .map_err(|err| unreadable_chunk(&key, index, err));
                        let is_err = piece.is_err();
                        if tx.send(piece).await.is_err() || is_err {
                            break;
                        }
                    }
                }
                .instrument(span),
            );
            ReceiverStream::new(rx)
        })
        .flatten();
        Ok(Some(ObjectRead {
            size,
            stream: Box::pin(stream),
            etag,
            content_type,
            modified,
        }))
    }

    /// GET a byte **range** (issue #510): resolve `key`'s committed inode ONCE and answer both
    /// its metadata and — for a satisfiable range — a body stream over ONLY the chunks
    /// overlapping the span, trimming the first and last chunk to it. Metadata and stream come
    /// from the one inode snapshot, so the wire layer frames a coherent `206` (its
    /// `Content-Range`/`ETag`/`Last-Modified` and its bytes are the same version — no
    /// head-then-read TOCTOU). `None` if `key` has no committed object. The range is resolved
    /// against THIS inode's size ([`resolve_byte_range`]); an unsatisfiable one answers
    /// [`RangeOutcome::Unsatisfiable`] (the wire layer's `416`) with no chunk read. A satisfiable
    /// read never fetches the whole object then discards it (issue #510
    /// anti-wire-side-discard oracle); per-chunk fragment checksums are verified on the way out
    /// exactly as [`get_object_streaming`](Self::get_object_streaming) does.
    async fn get_object_range(
        self: Arc<Self>,
        key: &str,
        range: ByteRange,
    ) -> Result<Option<RangeRead>> {
        // ADR-0046 decision 4, as for the whole-object GET: the container record first.
        self.container_exists(key).await?;
        // The ranged walk is its OWN `.chunk_map` consumer, so it resolves the key through the
        // same name-addressed lookup as the streamed GET (#1246): a range spanning a SEGMENT
        // boundary must see the chunks either side of it, which the root's segment table alone
        // cannot give (decision 7(e)). Resolved FIRST, because a generation retired mid-resolve
        // restarts from the key (decision 7(h)) and the framing below — size, ETag, and the
        // 416 boundary — must describe the generation the bytes will actually come from.
        let Some(resolved) = metadata::resolve_named_chunk_map(&*self.meta, ROOT, key).await?
        else {
            return Ok(None);
        };
        // Metadata from the SAME resolve as the stream below (ADR-0047), so the wire layer's
        // 206/416 headers name the version the bytes came from.
        let meta = ObjectMeta {
            size: resolved.size,
            etag: resolved.etag,
            content_type: resolved.content_type,
            modified: resolved.modified,
        };
        // Resolve the range against THAT generation's size. An unsatisfiable range costs no
        // chunk read — the wire layer maps it to a 416 carrying `meta.size`.
        let Some((offset, len)) = resolve_byte_range(range, meta.size) else {
            return Ok(Some(RangeRead {
                meta,
                outcome: RangeOutcome::Unsatisfiable,
            }));
        };
        // Walk the resolved chunk list once, collecting ONLY the chunks that overlap the
        // requested span, each with its intra-chunk trim (`skip` bytes off the front, `take`
        // bytes kept). A chunk entirely before `offset`, or at/after the span end, is skipped
        // — its fragments are never fetched, which is the whole point of a ranged read (issue
        // #510 anti-wire-side-discard oracle: the counting store sees only the covering
        // chunks).
        let end = offset.saturating_add(len); // exclusive
        let mut covering: Vec<(metadata::ChunkRef, usize, usize)> = Vec::new();
        let mut pos: u64 = 0;
        for chunk in resolved.chunks {
            let chunk_start = pos;
            let chunk_end = pos.saturating_add(chunk.len);
            pos = chunk_end;
            if chunk_end <= offset || chunk_start >= end {
                continue;
            }
            let overlap_start = offset.max(chunk_start);
            let overlap_end = end.min(chunk_end);
            let skip = (overlap_start - chunk_start) as usize;
            let take = (overlap_end - overlap_start) as usize;
            covering.push((chunk, skip, take));
        }
        // Same bounded-channel backpressure and LAZY first-poll spawn as
        // `get_object_streaming` (peak resident bytes stay O(chunk_size); a 304/412
        // conditional short-circuit that drops this stream unread costs zero chunk reads),
        // with the caller's span (the S3 request span holding `request_id`) captured now and
        // carried into the spawn so a mid-range read fault is attributed, not logged detached
        // (issue #529 / #464).
        let this = Arc::clone(&self);
        let span = tracing::Span::current();
        // Owned by the reader task, which names the object in the log line of a failed read.
        let key = key.to_owned();
        let stream = futures_util::stream::once(async move {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(4);
            tokio::spawn(
                async move {
                    for (index, (chunk, skip, take)) in covering.iter().enumerate() {
                        // Read to its end, as the whole-object read is.
                        let piece = read::read_chunk_verified(
                            &*this.meta,
                            &BoundedReads(&*this.chunks),
                            chunk,
                        )
                        .await
                        .map_err(|err| unreadable_chunk(&key, index, err))
                        .map(|bytes| {
                            // Trim the covered sub-span out of the chunk. Clamp defensively
                            // so a chunk that read back shorter than its logical length can
                            // never panic the slice — it degrades to a short body the wire
                            // layer's declared span length then flags as a truncation
                            // (issue #364).
                            let hi = skip.saturating_add(*take).min(bytes.len());
                            let lo = (*skip).min(hi);
                            bytes.slice(lo..hi)
                        });
                        let is_err = piece.is_err();
                        if tx.send(piece).await.is_err() || is_err {
                            break;
                        }
                    }
                }
                .instrument(span),
            );
            ReceiverStream::new(rx)
        })
        .flatten();
        Ok(Some(RangeRead {
            meta,
            outcome: RangeOutcome::Satisfiable {
                offset,
                len,
                stream: Box::pin(stream),
            },
        }))
    }

    /// HEAD, **metadata only**: resolve `key`'s committed inode and answer its size, ETag,
    /// content type, and publication time — without walking its `chunk_map` or reading any
    /// fragment (issue #506). This is the metadata-resolution half of
    /// [`get_object_streaming`](Self::get_object_streaming) — the same name-addressed lookup
    /// ([`metadata::resolve_named_record`]), holding the key's binding over the record it
    /// answers from (#1246) — with the chunk-map resolution and the fragment-streaming half
    /// (channel + spawned reader task) omitted, so a HEAD of a large object costs a fixed few
    /// metadata reads, never a chunk read.
    async fn head_object(&self, key: &str) -> Result<Option<ObjectMeta>> {
        // HEAD never resolves the chunk map (a segmented root's own fields answer it), which is
        // what keeps it to metadata reads beside the container record, read first (ADR-0046
        // decision 4).
        self.container_exists(key).await?;
        let Some(inode) = metadata::resolve_named_record(&*self.meta, ROOT, key).await? else {
            return Ok(None);
        };
        Ok(Some(ObjectMeta {
            size: inode.size,
            etag: inode.etag,
            content_type: inode.content_type,
            modified: inode.modified,
        }))
    }

    /// DELETE: remove the object stored under `key`. Returns `true` if an object was removed
    /// and `false` if `key` was already absent — DELETE is **idempotent** (S3's 204), so
    /// deleting a missing key is a success, not an error. A key whose container has no record,
    /// or is held by a delete of the container, is [`GatewayError::NoSuchContainer`] instead
    /// (ADR-0046 decisions 4 and 5).
    ///
    /// The container is read once, by the first attempt, and every attempt's removal requires
    /// that creation of it ([`metadata::require_bucket`]), so a retry never removes from a
    /// container created again under the same name (#1224). An attempt that loses its commit reads
    /// the container again: gone, held by a delete, or another creation of it is
    /// [`GatewayError::NoSuchContainer`] — the container this DELETE was aimed at is no more.
    ///
    /// The dirent and its inode are removed under a compare-and-set on both records
    /// ([`metadata::unlink`]). If a concurrent writer wins that CAS, we re-resolve:
    /// a racing DELETE that already removed the key is success (the *observable*
    /// outcome is idempotent — two concurrent DELETE operations on the same key both succeed),
    /// while a racing overwrite is retried against the new record.
    ///
    /// The removed object's chunk fragments are **not** reclaimed eagerly on the delete
    /// path. Instead [`metadata::unlink`] writes an orphan grace record for each fragment in
    /// the *same atomic batch* that unbinds the object — keyed by the **D server the chunk
    /// map placed it on** — or, when those records would not fit one batch or the object is
    /// segmented, one retirement obligation naming the removed version, which the custodian
    /// drains into those records before anything is reclaimed (proposal 0016 decision 4); and
    /// the custodian GC (`crates/custodian/src/gc.rs`) reclaims the bytes only once the
    /// **reader-safe grace window** has elapsed (proposal 0005, `0005:288-295`), counted from
    /// the grace record. This is deliberate: an eager reclaim would delete fragments out from
    /// under a **concurrent streaming GET** that resolved the chunk map before the DELETE,
    /// truncating its body (issue #364 carry-forward, GET-during-DELETE). Deferring to the
    /// grace window keeps such a reader intact, and — because the grace records or the
    /// obligation are durable the instant the object becomes unreferenced — a crash never
    /// strands the bytes either. An object that cannot be retired whole (a missing segment
    /// record, a malformed placement) is refused with [`metadata::UnretirableGeneration`]:
    /// the delete fails and nothing changes.
    async fn delete_object(&self, key: &str) -> Result<bool> {
        // ADR-0046 decisions 4 and 5: the container as the first attempt reads it, and every
        // attempt's removal requires that creation of it in the same commit, so a DELETE in an
        // absent container answers `NoSuchContainer`, and one whose container is removed, created
        // again or held by a delete before its commit loses, removes nothing, and answers it on
        // the read after that loss.
        let bucket = self.container_pin(key).await?;
        self.delete_pinned(&bucket, key).await
    }

    /// Bulk DELETE (#1224): every container the keys name is read once, before any removal, and
    /// each key is removed by [`delete_pinned`](Gateway::delete_pinned) under its container's pin,
    /// so no key of the request is removed from a creation of its container other than the one
    /// read here, however long the fan-out runs. A container with no record, or held by a delete,
    /// answers [`GatewayError::NoSuchContainer`] for each of its keys; a key in no container
    /// answers it as [`delete_object`](Self::delete_object) does.
    async fn delete_objects(&self, keys: &[String], fanout: usize) -> Result<Vec<Result<bool>>> {
        let mut pins: Vec<(&str, Option<metadata::BucketPin>)> = Vec::new();
        for key in keys {
            if let Some((container, _)) = key.split_once('/') {
                if !pins.iter().any(|(name, _)| *name == container) {
                    let pin = metadata::BucketPin::read(&*self.meta, container).await?;
                    pins.push((container, pin));
                }
            }
        }
        let pin_of = |key: &str| {
            let container = key.split_once('/')?.0;
            pins.iter()
                .find(|(name, _)| *name == container)
                .and_then(|(_, pin)| pin.as_ref())
        };
        // Made up front, as the seam's default makes them: a closure in the stream leaves this
        // future's `Send` resting on a higher-ranked bound the compiler cannot prove.
        let removals: Vec<_> = keys
            .iter()
            .map(|key| {
                let pin = pin_of(key);
                async move {
                    match pin {
                        Some(bucket) => self.delete_pinned(bucket, key).await,
                        None => Err(GatewayError::NoSuchContainer.into()),
                    }
                }
            })
            .collect();
        Ok(futures_util::stream::iter(removals)
            .buffered(fanout.max(1))
            .collect()
            .await)
    }
}

impl<M, C, Co> Gateway<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: Coordination + Send + Sync + 'static,
{
    /// Remove `key` under `bucket`, the pin of its container as the request read it:
    /// [`ObjectGateway::delete_object`]'s attempts, each requiring that creation of the container.
    async fn delete_pinned(&self, bucket: &metadata::BucketPin, key: &str) -> Result<bool> {
        // Bound the retry so a pathological overwrite storm cannot spin forever; a
        // genuine concurrent-delete race resolves on the first re-check.
        const MAX_DELETE_RETRIES: usize = 8;
        for _ in 0..MAX_DELETE_RETRIES {
            match metadata::unlink(&*self.meta, Some(bucket), ROOT, key, now_millis()).await? {
                // An absent key commits nothing, so the pin's precondition never ran: the
                // container is read again, and a creation gone, replaced, damaged or held by a
                // delete since the pin was read is no more — the key was not absent in it, it is
                // out of reach.
                None if bucket.read_again(&*self.meta).await? != BucketNow::Unchanged => {
                    return Err(GatewayError::NoSuchContainer.into());
                }
                None => return Ok(false),
                Some(metadata::Unlinked {
                    outcome: CommitOutcome::Committed,
                    ..
                }) => {
                    // We won the removal. The object's fragments are now orphaned under the
                    // grace records or the obligation `unlink` wrote; GC reclaims them after the
                    // reader-safe window (never eagerly here — a concurrent GET may still be
                    // streaming them). The removal is the observable success.
                    return Ok(true);
                }
                Some(metadata::Unlinked {
                    outcome: CommitOutcome::Conflict,
                    ..
                }) => {
                    // The container first: the creation this DELETE pinned gone, replaced,
                    // damaged or held by a delete is a container that is no more, whatever became
                    // of the key.
                    if bucket.read_again(&*self.meta).await? != BucketNow::Unchanged {
                        return Err(GatewayError::NoSuchContainer.into());
                    }
                    if read::resolve(&*self.meta, ROOT, key).await?.is_none() {
                        // A racing DELETE removed it first: idempotent success.
                        return Ok(false);
                    }
                    // A racing overwrite replaced the inode: retry against the new record.
                }
            }
        }
        // Every attempt lost to a racing overwrite, its container unchanged after each.
        Err(GatewayError::Conflict.into())
    }
}

/// `Gateway` is also the composition root's [`ContainerGateway`] — ADR-0046 decision 6: the
/// container surface crosses the seam as this narrow companion trait so [`ObjectGateway`]
/// stays object-only and bucket-free; the S3 crate alone projects containers as buckets.
impl<M, C, Co> ContainerGateway for Gateway<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: Coordination + Send + Sync + 'static,
{
    /// CREATE a container (#1221, ADR-0046 decisions 1, 2 and 4): read its record, and if it is
    /// absent commit a new one gated on `require_absent` in the same batch — the pattern of
    /// multipart Create's admission (`wyrd_core::multipart`, `admission_batch`). The read alone
    /// decides nothing: two creates can both read the record absent, and only the precondition
    /// makes the store admit one of them, so the other's `Conflict` answers `AlreadyExists` and
    /// the record stays the winner's bytes. The read spares an existing container a commit.
    ///
    /// A commit whose outcome is unknown (`CommitUnknownResult`) propagates as the error it is:
    /// the record may or may not have landed, and answering either `Created` or
    /// `AlreadyExists` would claim what this call does not know.
    ///
    /// The same commit writes the container's creation identity (#1224,
    /// [`metadata::bucket_creation_key`]): a token fresh to this creation, so a write pinned to an
    /// earlier creation of the name never lands in this one, even when the two records' bytes are
    /// the same (two creations in one millisecond, or across a backward step of the wall clock).
    /// The record keeps its shape: name and creation time, nothing else (ADR-0046 decision 2).
    async fn create_container(&self, container: &str) -> Result<ContainerCreateAnswer> {
        let key = metadata::bucket_key(container);
        if row_exists(&*self.meta, &key).await? {
            return Ok(ContainerCreateAnswer::AlreadyExists);
        }
        // The creation time is display data (ListBuckets' `CreationDate`), not a lifecycle
        // stamp: no lease, expiry or GC reads it. It comes from the access layer's one
        // wall-clock source, `now_millis`, the clock ADR-0047 publication times are stamped on.
        let record = metadata::BucketRecord {
            name: container.to_string(),
            created_millis: now_millis(),
        };
        // deferred: #1226 — seeded Tier-0 DST of the bucket create race
        let batch = WriteBatch::new()
            .require_absent(key.clone())
            .put(key, metadata::encode(&record))
            .put(metadata::bucket_creation_key(container), random_token());
        match self.meta.commit(batch).await? {
            CommitOutcome::Committed => Ok(ContainerCreateAnswer::Created),
            // The record appeared between the read and the commit: a concurrent create won.
            CommitOutcome::Conflict => Ok(ContainerCreateAnswer::AlreadyExists),
        }
    }

    /// DELETE a container (#1224, ADR-0046 decisions 4 and 5), behind its deletion fence, on a
    /// task of its own a dropped request never cancels: the protocol, its answers and its
    /// take-over window are `container_delete`'s module doc.
    async fn delete_container(&self, container: &str) -> Result<ContainerDeleteAnswer> {
        // deferred: #1226 — seeded Tier-0 DST of the bucket deletion fence
        container_delete::delete(&self.meta, container).await
    }

    /// HEAD a container (#1221, ADR-0046 decision 4): `true` exactly when its record exists —
    /// the same plain read [`list_container`](Self::list_container) makes first.
    async fn head_container(&self, container: &str) -> Result<bool> {
        row_exists(&*self.meta, &metadata::bucket_key(container)).await
    }

    /// LIST the containers (#1222, ADR-0046 decision 4): one scan of the `bucket:` prefix —
    /// `SCAN_CAP`-bounded and complete, or `Err` — each record decoded, then a sort by name, since
    /// `scan`'s order is unspecified.
    /// The prefix is the record key's own (`bucket_key("")`): no object (a `dirent:`), no
    /// multipart session and no other record shares it, so the answer is exactly the set of
    /// bucket records, each once.
    ///
    /// A record that does not decode, or whose `name` is not the name its key carries, is a
    /// structural fault and fails the listing (ADR-0045): listing it under either name, or
    /// skipping it, would tell the client of a bucket set that is not the store's.
    async fn list_containers(&self) -> Result<Vec<ListedContainer>> {
        let records = self.meta.scan(&metadata::bucket_key("")).await?;
        let mut listed = Vec::with_capacity(records.len());
        for (raw_key, value) in &records {
            let record: metadata::BucketRecord = metadata::decode(value)?;
            if metadata::bucket_key(&record.name) != *raw_key {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "the bucket record under `{}` names the bucket `{}`",
                        String::from_utf8_lossy(raw_key),
                        record.name
                    ),
                )
                .into());
            }
            listed.push(ListedContainer {
                name: record.name,
                created_millis: record.created_millis,
            });
        }
        listed.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(listed)
    }

    /// LIST one page of a container's objects (#507, #1328, ADR-0046): the bucket-existence read,
    /// then a walk of the container's names from the page's resume point to the name that settles
    /// it, a bounded window at a time and all within one time bound (`container_listing`'s module
    /// doc). The seam names no S3 vocabulary (ADR-0010, ADR-0046 decision 6): the wire layer maps
    /// its listing parameters onto the request and renders the page.
    async fn list_container(
        &self,
        container: &str,
        request: ListingRequest<'_>,
    ) -> Result<Option<ListingPage>> {
        container_listing::within_bound(container, async {
            // ADR-0046 decision 4: listing consults the bucket record (a plain read) FIRST, so an
            // absent bucket answers `NoSuchBucket` rather than an empty listing. CreateBucket
            // writes the marker (`create_container`, #1221). A present-but-empty bucket falls
            // through to an empty page (a `200` empty listing, not a `404`).
            if !row_exists(&*self.meta, &metadata::bucket_key(container)).await? {
                return Ok(None);
            }
            container_listing::page(&*self.meta, container, request)
                .await
                .map(Some)
        })
        .await
    }
}

/// `Gateway` is also the composition root's [`MultipartGateway`] — ADR-0046 decision 6, as for
/// [`ContainerGateway`]: multipart crosses the seam as a narrow companion trait so
/// [`ObjectGateway`] stays object-only. Create and Abort run core's session verbs (#668),
/// UploadPart core's composed part upload (#1194), and Complete core's Complete (#670), which
/// then starts the drain of what the publication left owed; each runs on a task of its own that
/// a dropped request never cancels (`multipart`). ListMultipartUploads lists the bucket's
/// sessions that core's table lists (#1193), and ListParts the upload's committed parts (#1194).
/// Each verb is written out, none left to the trait's default.
impl<M, C, Co> MultipartGateway for Gateway<M, C, Co>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    Co: Coordination + Send + Sync + 'static,
{
    async fn create_multipart_upload(
        &self,
        container: &str,
        key: &str,
        content_type: Option<String>,
    ) -> Result<MultipartCreateAnswer> {
        let metrics = self.metrics.get().cloned();
        multipart::create(&self.meta, metrics, container, key, content_type).await
    }

    async fn upload_part<S>(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: S,
        expected: ContentHash,
    ) -> Result<MultipartUploadPartAnswer>
    where
        S: futures_util::Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        let part = multipart::PartWriter {
            meta: Arc::clone(&self.meta),
            chunks: Arc::clone(&self.chunks),
            chunk_ids: self.chunk_ids.clone(),
            chunk_size: self.chunk_size,
            scheme: self.durability,
            lease_ttl_millis: self.lease_ttl_millis,
            metrics: self.metrics.get().cloned(),
        };
        let target = multipart::Target { container, key };
        multipart::upload_part(part, target, upload_id, part_number, body, expected).await
    }

    async fn complete_multipart_upload(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
        named_parts: NamedParts,
    ) -> Result<MultipartCompleteAnswer> {
        let target = multipart::Target { container, key };
        multipart::complete(&self.meta, target, upload_id, named_parts).await
    }

    async fn abort_multipart_upload(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<MultipartAbortAnswer> {
        multipart::abort(&self.meta, container, key, upload_id).await
    }

    async fn list_parts(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<MultipartListPartsAnswer> {
        let target = multipart::Target { container, key };
        multipart::list_parts(&*self.meta, target, upload_id).await
    }

    async fn list_multipart_uploads(&self, container: &str) -> Result<MultipartListUploadsAnswer> {
        multipart::list_uploads(&*self.meta, container).await
    }
}

/// A body stream that computes the running SHA-256 of the bytes flowing through it,
/// so the streamed payload's hash can be checked against the wire layer's authenticated
/// content hash **after** the body has streamed to the store (never buffering it). Wraps
/// an inner byte stream and forwards its items unchanged. `Unpin` because both the inner
/// stream and [`sha2::Sha256`] are `Unpin`, so no `unsafe`/pin-project is needed under the
/// crate's `#![forbid(unsafe_code)]`.
struct HashingSource<S> {
    inner: S,
    hasher: Sha256,
}

impl<S> HashingSource<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
        }
    }

    fn finalize(self) -> [u8; 32] {
        self.hasher.finalize().into()
    }
}

/// A PUT body held to its declared length (#671): forwards the inner stream's bytes
/// unchanged, but answers [`GatewayError::LengthMismatch`] **instead of** the frame that
/// would carry the running total past `declared` (so those bytes never reach the write
/// path), and again if the inner stream ends short of `declared`. After either error, or a
/// clean end, it yields nothing more and never polls the inner stream again. `Unpin` for the
/// same reason [`HashingSource`] is.
struct DeclaredLengthSource<S> {
    inner: S,
    declared: u64,
    seen: u64,
    finished: bool,
}

impl<S> DeclaredLengthSource<S> {
    fn new(inner: S, declared: u64) -> Self {
        Self {
            inner,
            declared,
            seen: 0,
            finished: false,
        }
    }
}

impl<S> futures_util::Stream for DeclaredLengthSource<S>
where
    S: futures_util::Stream<Item = Result<Bytes>> + Unpin,
{
    type Item = Result<Bytes>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        let mismatch = GatewayError::LengthMismatch {
            declared: this.declared,
        };
        match std::pin::Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                let total = this.seen.saturating_add(bytes.len() as u64);
                if total > this.declared {
                    this.finished = true;
                    return Poll::Ready(Some(Err(mismatch.into())));
                }
                this.seen = total;
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finished = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                this.finished = true;
                if this.seen == this.declared {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Err(mismatch.into())))
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Lower-case hex encoding of `bytes` — used to render the streamed body's digest for the
/// constant-time comparison against the wire layer's [`ContentHash::Expected`] claim.
fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from_digit((b >> 4) as u32, 16).unwrap_or('0'));
        s.push(char::from_digit((b & 0x0f) as u32, 16).unwrap_or('0'));
    }
    s
}

/// Length-then-constant-time byte comparison, so the payload-hash check leaks neither a
/// length nor an early-mismatch timing signal.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

impl<S> futures_util::Stream for HashingSource<S>
where
    S: futures_util::Stream<Item = Result<Bytes>> + Unpin,
{
    type Item = Result<Bytes>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match std::pin::Pin::new(&mut this.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => {
                this.hasher.update(bytes.as_ref());
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            other => other,
        }
    }
}

/// What core's inode allocator asks of its caller's runtime (`wyrd_core::inode_alloc`): the
/// clock its retry budget is measured on, and the wait between attempts.
///
/// **One clock per lifecycle** (ADR-0009): the budget of one allocation is read from tokio's
/// monotonic clock and compared against that same clock, never the wall clock. Nothing the
/// allocation stores is stamped with it. madsim virtualises it under DST, and a paused tokio
/// runtime advances it in tests. One per allocation: its origin is the allocation's start.
pub(crate) struct AllocClock {
    origin: tokio::time::Instant,
}

impl AllocClock {
    pub(crate) fn new() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
        }
    }
}

impl wyrd_core::inode_alloc::AllocRuntime for AllocClock {
    fn now_millis(&mut self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn wait(&mut self, millis: u64) -> impl std::future::Future<Output = ()> + Send {
        tokio::time::sleep(Duration::from_millis(millis))
    }
}

/// Whether a row is stored under `key`, whatever its value: the read of a caller that asks only
/// that. A value the store refuses to return as too large
/// ([`ValueCeilingExceeded`](wyrd_traits::ValueCeilingExceeded)) is there, as one that does not
/// decode is.
async fn row_exists(meta: &impl MetadataStore, key: &[u8]) -> Result<bool> {
    match meta.get(key).await {
        Ok(found) => Ok(found.is_some()),
        Err(fault)
            if metadata::refused_rows(&fault)
                .iter()
                .any(|row| row.key == key) =>
        {
            Ok(true)
        }
        Err(fault) => Err(fault),
    }
}

/// Current wall-clock time in milliseconds since the Unix epoch. The access
/// layer may read the real clock; the DST-tested core takes time as a parameter.
fn now_millis() -> u64 {
    // wall-clock exempt: the access layer's single wall-clock source — lease
    // stamps and ADR-0047 publication timestamps all read THIS fn, so one
    // lifecycle never mixes clocks; madsim virtualises the read under DST
    // (#619).
    #[allow(clippy::disallowed_methods)]
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wyrd_gateway_core::ListingEntry;

    /// `:32` `<<` — the gateway's default chunk size is 1 MiB; `>>` collapses it to 0.
    #[test]
    fn default_chunk_size_is_one_mib() {
        assert_eq!(DEFAULT_CHUNK_SIZE, 1 << 20);
    }

    fn frames(sizes: &[usize]) -> impl futures_util::Stream<Item = Result<Bytes>> + Unpin {
        let items: Vec<Result<Bytes>> = sizes
            .iter()
            .map(|&n| Ok(Bytes::from(vec![7u8; n])))
            .collect();
        futures_util::stream::iter(items)
    }

    fn drain(
        mut source: DeclaredLengthSource<impl futures_util::Stream<Item = Result<Bytes>> + Unpin>,
    ) -> (usize, Option<wyrd_traits::BoxError>) {
        pollster::block_on(async {
            let mut passed = 0;
            while let Some(item) = source.next().await {
                match item {
                    Ok(bytes) => passed += bytes.len(),
                    Err(err) => {
                        assert!(source.next().await.is_none(), "nothing after the error");
                        return (passed, Some(err));
                    }
                }
            }
            (passed, None)
        })
    }

    fn is_mismatch(err: &wyrd_traits::BoxError, declared: u64) -> bool {
        err.downcast_ref::<GatewayError>() == Some(&GatewayError::LengthMismatch { declared })
    }

    /// #671: a body of exactly its declared length passes through whole.
    #[test]
    fn a_body_of_its_declared_length_passes_whole() {
        let (passed, err) = drain(DeclaredLengthSource::new(frames(&[4, 4, 2]), 10));
        assert_eq!(passed, 10);
        assert!(err.is_none());
    }

    /// #671: the frame that would carry the total past the declared length is replaced by
    /// `LengthMismatch`, so none of its bytes reach the write path, and the stream ends there.
    #[test]
    fn a_body_past_its_declared_length_is_cut_before_the_crossing_frame() {
        let (passed, err) = drain(DeclaredLengthSource::new(frames(&[4, 4, 4, 4]), 10));
        assert_eq!(passed, 8, "only the frames inside the declared length pass");
        assert!(is_mismatch(&err.expect("refused"), 10));
    }

    /// #671: a body that ends short of its declared length ends in `LengthMismatch`, never a
    /// clean end the write path would commit.
    #[test]
    fn a_body_short_of_its_declared_length_ends_in_an_error() {
        let (passed, err) = drain(DeclaredLengthSource::new(frames(&[4, 4]), 10));
        assert_eq!(passed, 8);
        assert!(is_mismatch(&err.expect("refused"), 10));
    }

    /// An in-memory chunk store whose fragment writes each take real time, the clock the gateway
    /// reads: the first takes `first` and every later one `step`. It counts the writes it is
    /// asked for.
    struct Slow {
        frags: std::sync::Mutex<std::collections::HashMap<wyrd_traits::FragmentId, Bytes>>,
        first: Duration,
        step: Duration,
        puts: AtomicU64,
    }

    #[async_trait::async_trait]
    impl wyrd_traits::ChunkStore for Slow {
        async fn put_fragment(
            &self,
            id: wyrd_traits::FragmentId,
            fragment: Bytes,
            _deadline_millis: Option<u64>,
        ) -> Result<()> {
            let took = if self.puts.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first
            } else {
                self.step
            };
            std::thread::sleep(took);
            self.frags.lock().unwrap().insert(id, fragment);
            Ok(())
        }

        async fn get_fragment(&self, id: wyrd_traits::FragmentId) -> Result<Option<Bytes>> {
            Ok(self.frags.lock().unwrap().get(&id).cloned())
        }

        async fn list_fragments(&self) -> Result<Vec<wyrd_traits::FragmentId>> {
            Ok(self.frags.lock().unwrap().keys().copied().collect())
        }

        async fn delete_fragment(&self, id: wyrd_traits::FragmentId) -> Result<()> {
            self.frags.lock().unwrap().remove(&id);
            Ok(())
        }

        async fn health(&self) -> Result<wyrd_traits::Health> {
            Ok(wyrd_traits::Health::Healthy)
        }
    }

    impl PlacementChunkStore for Slow {}

    /// A gateway over [`Slow`], storing 16-byte one-fragment chunks under a lease of
    /// `lease_ttl_millis` (the gateway's own is 30 s).
    fn slow_gateway(
        first: Duration,
        step: Duration,
        lease_ttl_millis: u64,
    ) -> Gateway<wyrd_metadata_redb::RedbMetadataStore, Slow, wyrd_coordination_mem::MemCoordination>
    {
        slow_gateway_over(
            wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap(),
            first,
            step,
            lease_ttl_millis,
        )
    }

    /// [`slow_gateway`] over the metadata store `meta`.
    fn slow_gateway_over<M: MetadataStore>(
        meta: M,
        first: Duration,
        step: Duration,
        lease_ttl_millis: u64,
    ) -> Gateway<M, Slow, wyrd_coordination_mem::MemCoordination> {
        let chunks = Slow {
            frags: std::sync::Mutex::new(std::collections::HashMap::new()),
            first,
            step,
            puts: AtomicU64::new(0),
        };
        let mut gateway = Gateway::new(meta, chunks, wyrd_coordination_mem::MemCoordination::new())
            .with_chunk_size(16)
            .with_durability(EcScheme::None);
        gateway.lease_ttl_millis = lease_ttl_millis;
        gateway
    }

    /// A redb store under which a rival overtakes each publication the gateway makes: as soon as a
    /// batch that writes an `inode:` record with an ETag commits, that record is stamped `RIVAL`
    /// ms, as a later writer's object would be. Off until `armed`.
    struct Overtaken {
        inner: wyrd_metadata_redb::RedbMetadataStore,
        armed: std::sync::atomic::AtomicBool,
        /// The `modified` of each record the gateway committed, before the rival's.
        committed: std::sync::Mutex<Vec<Option<u64>>>,
    }

    impl Overtaken {
        const RIVAL: u64 = 4_102_444_800_000; // 2100-01-01
    }

    #[async_trait::async_trait]
    impl MetadataStore for Overtaken {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let published = batch
                .puts
                .iter()
                .find(|(key, _)| key.starts_with(b"inode:"))
                .cloned();
            let outcome = self.inner.commit(batch).await?;
            if let Some((key, value)) = published {
                if outcome == CommitOutcome::Committed && self.armed.load(Ordering::SeqCst) {
                    let mut record = metadata::decode::<metadata::InodeRecord>(&value)?;
                    self.committed.lock().unwrap().push(record.modified);
                    record.modified = Some(Self::RIVAL);
                    let rival = WriteBatch::new().put(key, metadata::encode(&record));
                    assert_eq!(self.inner.commit(rival).await?, CommitOutcome::Committed);
                }
            }
            Ok(outcome)
        }
    }

    /// #766 §3: a copy answers the time its own commit **stored**, which the wire cannot show (a
    /// future time is shown as the present, in whole seconds). Over a prior stamped an hour ahead
    /// that is `prior + 1`, not the time the write proposed; for a create it is the write's own
    /// time. And it is never read back: here another writer overtakes each object the moment it
    /// is committed, and its time is not the one answered.
    #[test]
    fn a_published_object_answers_the_time_its_own_commit_stored() {
        pollster::block_on(async {
            let store = Overtaken {
                inner: wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap(),
                armed: false.into(),
                committed: Default::default(),
            };
            let gateway = slow_gateway_over(store, Duration::ZERO, Duration::ZERO, 30_000);
            assert_eq!(
                gateway.create_container("b").await.unwrap(),
                ContainerCreateAnswer::Created
            );
            let publish = |key: &'static str, data: &'static [u8]| {
                gateway.publish_object_streaming(
                    key,
                    futures_util::stream::iter([Ok(Bytes::from_static(data))]),
                    data.len() as u64,
                    ContentHash::Unverified,
                    None,
                )
            };

            // The prior: `b/over` as a gateway whose clock ran an hour ahead left it.
            publish("b/over", b"the prior version").await.unwrap();
            let prior = now_millis() + 60 * 60 * 1_000;
            let name = metadata::NamePin::read(&*gateway.meta, ROOT, "b/over")
                .await
                .unwrap()
                .expect("the prior is bound");
            let metadata::NamedPrior::Record(mut record) =
                name.prior(&*gateway.meta).await.unwrap()
            else {
                panic!("the prior has a record");
            };
            record.modified = Some(prior);
            gateway
                .meta
                .commit(
                    WriteBatch::new()
                        .put(metadata::inode_key(name.inode()), metadata::encode(&record)),
                )
                .await
                .unwrap();

            gateway.meta.armed.store(true, Ordering::SeqCst);
            let over = publish("b/over", b"copied").await.unwrap();
            let before = now_millis();
            let created = publish("b/new", b"copied").await.unwrap();
            let after = now_millis();

            let digest = hex(&Sha256::digest(b"copied"));
            assert_eq!((over.etag, created.etag.clone()), (digest.clone(), digest));
            assert_eq!(over.modified, Some(prior + 1), "ordered after the prior");
            let stamp = created.modified.expect("a create is stamped");
            assert!(
                (before..=after).contains(&stamp),
                "a create answers its own clock: {stamp} in {before}..={after}"
            );
            assert_eq!(
                *gateway.meta.committed.lock().unwrap(),
                [over.modified, created.modified],
                "each answer is the `modified` of the record that write committed"
            );
            assert_eq!(
                gateway
                    .head_object("b/new")
                    .await
                    .unwrap()
                    .unwrap()
                    .modified,
                Some(Overtaken::RIVAL),
                "the rival's object is what a read after the commit would have answered"
            );
        });
    }

    /// #560: the buffered PUT keeps its leases through a data phase longer than two TTLs, on the
    /// gateway's own wall clock, while its chunks keep completing an eighth of a TTL apart: it
    /// commits, reads back byte-identical, and releases its pending entries. A single stamp at the
    /// start lapsed after one TTL and lost the commit. A completion gap would have to reach half a
    /// TTL (500 ms) for the renewal to be at risk, so a loaded runner does not make it flaky.
    #[test]
    fn a_buffered_put_that_keeps_progressing_past_its_lease_commits() {
        pollster::block_on(async {
            const CHUNKS: usize = 17;
            let step = Duration::from_millis(125);
            let gateway = slow_gateway(step, step, 1_000);
            let data: Vec<u8> = (0..16 * CHUNKS).map(|i| i as u8).collect();

            let started = std::time::Instant::now();
            gateway
                .put_object("obj", &data)
                .await
                .expect("a PUT that keeps completing chunks keeps its leases and commits");
            assert!(
                started.elapsed() >= Duration::from_millis(2_000),
                "the data phase ran past two TTLs, which no single stamp covers"
            );
            assert_eq!(
                gateway.chunks.puts.load(Ordering::SeqCst),
                CHUNKS as u64,
                "every chunk was written once"
            );
            assert_eq!(gateway.get_object("obj").await.unwrap(), Some(data));
            assert!(
                gateway.meta.scan(b"pending:").await.unwrap().is_empty(),
                "the winning commit released every pending entry"
            );
        });
    }

    /// #560: the buffered PUT keeps its leases by the rule every PUT path shares
    /// (`write::lease_and_write`), on the gateway's own clock and lease TTL. Its first chunk's
    /// write stalls twice the TTL, so the renewal when that chunk completes finds its lease
    /// lapsed: the PUT stops there, leasing and writing no chunk past its first window and waiting
    /// out the window's writes, answers `Conflict` as its commit would have, publishes nothing, and
    /// leaves its leases for the sweep. The stall is real time, the clock the gateway reads; load
    /// only lengthens it, so the lapse is certain.
    #[test]
    fn a_buffered_put_stalled_past_its_lease_stops_writing_and_loses() {
        pollster::block_on(async {
            const CHUNKS: usize = 3 * write::BUFFERED_WRITE_WINDOW;
            let gateway = slow_gateway(Duration::from_millis(100), Duration::ZERO, 50);

            let err = gateway
                .put_object("obj", &[7u8; 16 * CHUNKS])
                .await
                .expect_err("the stalled PUT lost its lease");
            assert_eq!(
                err.downcast_ref::<GatewayError>(),
                Some(&GatewayError::Conflict)
            );
            assert_eq!(
                gateway.chunks.puts.load(Ordering::SeqCst),
                write::BUFFERED_WRITE_WINDOW as u64,
                "the PUT stops at the lapsed lease: the window in flight is written out, and no \
                 chunk past it"
            );
            assert_eq!(
                gateway.meta.scan(b"pending:").await.unwrap().len(),
                write::BUFFERED_WRITE_WINDOW,
                "only the first window's chunks were leased, and their leases are left for the sweep"
            );
            assert_eq!(
                read::resolve(&*gateway.meta, ROOT, "obj").await.unwrap(),
                None
            );
        });
    }

    /// A redb store whose first lease **renewal** takes `delay` of real time, the clock the
    /// gateway reads, to land, as a slow metadata commit lands after the instant it was issued at.
    /// A renewal is the one batch whose every put rewrites a `pending:` entry it also requires as
    /// read (`metadata::renew_pending`): a lease is a blind put, and the create puts the inode. It
    /// counts the renewals that applied.
    struct LateRenewal {
        inner: wyrd_metadata_redb::RedbMetadataStore,
        delay: Duration,
        renewed: AtomicU64,
    }

    #[async_trait::async_trait]
    impl MetadataStore for LateRenewal {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.inner.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            self.inner.scan(prefix).await
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            self.inner.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let renewal = !batch.puts.is_empty()
                && batch.deletes.is_empty()
                && batch.puts.iter().all(|(key, _)| {
                    key.starts_with(b"pending:")
                        && batch
                            .preconditions
                            .iter()
                            .any(|pre| &pre.key == key && pre.expected.is_some())
                });
            if renewal && self.renewed.load(Ordering::SeqCst) == 0 {
                std::thread::sleep(self.delay);
            }
            let outcome = self.inner.commit(batch).await?;
            if renewal && outcome == CommitOutcome::Committed {
                self.renewed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(outcome)
        }
    }

    /// #560: a renewal that lands at or past the earliest lease's expiry stops the buffered PUT,
    /// and the PUT must not commit after it. The first chunk's write takes 0.6 TTL, so the renewal
    /// comes due when it completes, with every lease live, and its batch takes another 0.6 TTL to
    /// land, past the first lease's expiry: by then the custodian GC may have read that lease as
    /// expired and begun deleting its fragments. The object is one window of chunks, all leased
    /// before the renewal and written by the time the PUT answers, and the late batch left every
    /// lease live: a commit there would pass its lease guard and publish. The PUT answers
    /// `Conflict` instead, publishes nothing, and leaves its leases for the sweep. Each timing
    /// margin is 0.4 TTL (800 ms), and a real-time sleep never ends early, so load does not flip
    /// the outcome.
    #[test]
    fn a_buffered_put_whose_renewal_lands_past_its_deadline_does_not_commit() {
        pollster::block_on(async {
            const TTL: u64 = 2_000;
            const CHUNKS: usize = write::BUFFERED_WRITE_WINDOW;
            let meta = LateRenewal {
                inner: wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap(),
                delay: Duration::from_millis(TTL * 3 / 5),
                renewed: AtomicU64::new(0),
            };
            let gateway = slow_gateway_over(
                meta,
                Duration::from_millis(TTL * 3 / 5),
                Duration::ZERO,
                TTL,
            );

            let err = gateway
                .put_object("obj", &[7u8; 16 * CHUNKS])
                .await
                .expect_err("a renewal that landed past its deadline does not count");
            assert_eq!(
                err.downcast_ref::<GatewayError>(),
                Some(&GatewayError::Conflict)
            );
            assert_eq!(
                gateway.meta.renewed.load(Ordering::SeqCst),
                1,
                "the renewal landed, late, rather than being refused"
            );
            assert_eq!(
                gateway.chunks.puts.load(Ordering::SeqCst),
                CHUNKS as u64,
                "every chunk was leased and written before the PUT answered"
            );
            assert_eq!(
                read::resolve(&*gateway.meta, ROOT, "obj").await.unwrap(),
                None,
                "the PUT publishes nothing"
            );
            assert_eq!(
                gateway.meta.scan(b"pending:").await.unwrap().len(),
                CHUNKS,
                "its leases are left for the sweep"
            );
        });
    }

    /// One byte past the value ceiling, and no record of any namespace.
    pub(crate) fn oversized() -> Bytes {
        Bytes::from(vec![b'x'; wyrd_traits::MAX_VALUE_BYTES + 1])
    }

    /// The refusal of the value under each of `keys`, beside the rows the read would have returned
    /// and its cursor.
    pub(crate) fn refusal(
        keys: impl IntoIterator<Item = Vec<u8>>,
        (admissible, next): wyrd_traits::ScanPage,
    ) -> wyrd_traits::BoxError {
        let oversized = keys.into_iter().map(|key| wyrd_traits::OversizedValue {
            key,
            bytes: wyrd_traits::MAX_VALUE_BYTES + 1,
        });
        Box::new(wyrd_traits::ValueCeilingExceeded {
            ceiling: wyrd_traits::MAX_VALUE_BYTES,
            oversized: oversized.collect(),
            admissible,
            next,
        })
    }

    /// redb, returning no value past the ceiling: a read that meets one is refused, as by a store
    /// that holds the ceiling. A rival's batch, if there is one, lands just before the next commit.
    pub(crate) struct Refusing {
        pub(crate) redb: wyrd_metadata_redb::RedbMetadataStore,
        pub(crate) rival: std::sync::Mutex<Option<WriteBatch>>,
    }

    impl Refusing {
        /// A store holding exactly `rows`.
        pub(crate) fn holding(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> Self {
            let store = Self {
                redb: wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap(),
                rival: Default::default(),
            };
            store.plant(rows);
            store
        }

        pub(crate) fn plant(&self, rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) {
            let batch = rows
                .into_iter()
                .fold(WriteBatch::new(), |batch, (key, value)| {
                    batch.put(key, value)
                });
            let outcome = pollster::block_on(self.redb.commit(batch)).unwrap();
            assert_eq!(outcome, CommitOutcome::Committed);
        }

        fn judge(page: wyrd_traits::ScanPage) -> Result<wyrd_traits::ScanPage> {
            let (rows, next) = page;
            let (large, small): (Vec<_>, Vec<_>) = rows
                .into_iter()
                .partition(|(_, value)| value.len() > wyrd_traits::MAX_VALUE_BYTES);
            if large.is_empty() {
                return Ok((small, next));
            }
            let keys = large.into_iter().map(|(key, _)| key);
            Err(refusal(keys, (small, next)))
        }
    }

    #[async_trait::async_trait]
    impl MetadataStore for Refusing {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            let Some(value) = self.redb.get(key).await? else {
                return Ok(None);
            };
            let (mut row, _) = Self::judge((vec![(key.to_vec(), value)], None))?;
            Ok(row.pop().map(|(_, value)| value))
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            Self::judge((self.redb.scan(prefix).await?, None)).map(|(rows, _)| rows)
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            Self::judge(self.redb.scan_page(prefix, after, limit).await?)
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            let rival = self.rival.lock().unwrap().take();
            if let Some(rival) = rival {
                assert_eq!(self.redb.commit(rival).await?, CommitOutcome::Committed);
            }
            self.redb.commit(batch).await
        }
    }

    /// A store that fails every call: a read with the error it holds, and a commit, which it
    /// counts, with an error of its own.
    pub(crate) struct Failing {
        pub(crate) read: fn() -> wyrd_traits::BoxError,
        pub(crate) commits: AtomicU64,
    }

    impl Failing {
        pub(crate) fn with(read: fn() -> wyrd_traits::BoxError) -> Self {
            Self {
                read,
                commits: AtomicU64::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl MetadataStore for Failing {
        async fn get(&self, _: &[u8]) -> Result<Option<Bytes>> {
            Err((self.read)())
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, _: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            Err((self.read)())
        }

        async fn scan_page(
            &self,
            _: &[u8],
            _: Option<&[u8]>,
            _: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            Err((self.read)())
        }

        async fn commit(&self, _: WriteBatch) -> Result<CommitOutcome> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            Err("the commit failed".into())
        }
    }

    /// #1280: a bucket whose record the store refuses to return is there, as one whose record does
    /// not decode is. Every operation that only asks whether it exists goes on: its objects are
    /// read and listed, its uploads are looked for, and a create finds the name taken and writes
    /// nothing.
    #[test]
    fn a_bucket_whose_record_the_store_refuses_still_exists() {
        // A listing is bounded in time, so it needs a runtime with a timer.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build();
        runtime.unwrap().block_on(async {
            let gateway = slow_gateway_over(
                Refusing::holding([]),
                Duration::ZERO,
                Duration::ZERO,
                30_000,
            );
            gateway.create_container("b").await.unwrap();
            gateway.put_object("b/k", b"stored").await.unwrap();
            let record = metadata::bucket_key("b");
            gateway.meta.plant([(record.clone(), oversized())]);
            let creation = metadata::bucket_creation_key("b");
            let created = gateway.meta.get(&creation).await.unwrap();

            assert!(gateway.head_container("b").await.unwrap());
            let request = ListingRequest {
                limit: 1,
                ..Default::default()
            };
            let listed = gateway.list_container("b", request).await.unwrap();
            let listed = listed.expect("the bucket exists");
            let [ListingEntry::Object(object)] = &listed.entries[..] else {
                panic!("one object is listed: {listed:?}");
            };
            assert_eq!((object.key.as_str(), listed.more), ("k", false));
            let object = gateway.head_object("b/k").await.unwrap();
            assert_eq!(object.expect("the object is served").size, 6);
            assert_eq!(
                gateway.create_container("b").await.unwrap(),
                ContainerCreateAnswer::AlreadyExists
            );
            assert_eq!(gateway.meta.get(&creation).await.unwrap(), created);
            let uploads = gateway.list_multipart_uploads("b").await.unwrap();
            assert!(
                matches!(&uploads, MultipartListUploadsAnswer::Listed(none) if none.is_empty()),
                "{uploads:?}"
            );

            // The record was refused through all of that, and is still there.
            assert!(gateway.meta.get(&record).await.is_err());
            assert!(!gateway.head_container("absent").await.unwrap());
        });
    }

    /// Only the refusal of the row asked for says that it is there. Any other error of the read,
    /// the refusal of another row included, comes back.
    #[test]
    fn a_failed_read_is_a_row_only_when_the_store_refuses_that_row() {
        let exists = |read| pollster::block_on(row_exists(&Failing::with(read), b"bucket:photos"));
        assert!(exists(|| refusal([b"bucket:photos".to_vec()], (Vec::new(), None))).unwrap());
        for read in [
            (|| refusal([b"bucket:photos-archive".to_vec()], (Vec::new(), None)))
                as fn() -> wyrd_traits::BoxError,
            || "the store is down".into(),
        ] {
            let fault = exists(read).expect_err("not that row's refusal");
            assert_eq!(fault.to_string(), read().to_string());
        }
    }

    /// A gateway over `store` holding the container `b` and the object `b/k`.
    async fn holding_an_object<M: MetadataStore + 'static>(
        store: M,
    ) -> Gateway<M, Slow, wyrd_coordination_mem::MemCoordination> {
        let gateway = slow_gateway_over(store, Duration::ZERO, Duration::ZERO, 30_000);
        gateway.create_container("b").await.unwrap();
        gateway.put_object("b/k", b"stored").await.unwrap();
        gateway
    }

    /// `store` with an oversized value under `key`.
    async fn damage(store: &impl MetadataStore, key: Vec<u8>) -> Result<()> {
        let damaged = WriteBatch::new().put(key, oversized());
        assert_eq!(store.commit(damaged).await?, CommitOutcome::Committed);
        Ok(())
    }

    /// The two values of the container `b` that a write or a removal in it pins.
    fn pinned_values() -> [Vec<u8>; 2] {
        [
            metadata::bucket_key("b"),
            metadata::bucket_creation_key("b"),
        ]
    }

    /// How a call that must fail failed, as the gateway answers it.
    fn answered<T: std::fmt::Debug>(outcome: Result<T>) -> GatewayError {
        match outcome.expect_err("the call fails").downcast() {
            Ok(answer) => *answer,
            Err(fault) => panic!("expected an answer of the gateway, got {fault}"),
        }
    }

    /// How a PUT of `key` over `store` ends when the value under `damaged` is damaged while its
    /// body streams.
    async fn put_under_damage(
        store: impl MetadataStore + 'static,
        key: &str,
        damaged: Vec<u8>,
    ) -> GatewayError {
        let gateway = holding_an_object(store).await;
        let meta = Arc::clone(&gateway.meta);
        let body = futures_util::stream::once(Box::pin(async move {
            damage(&*meta, damaged).await?;
            Ok(Bytes::from_static(b"body"))
        }));
        let put = gateway.put_object_streaming(key, body, 4, ContentHash::Unverified, None);
        answered(put.await)
    }

    /// #1312: a PUT whose container is damaged while its body streams loses its commit and answers
    /// `Conflict`, whether the store returns the damaged value or refuses it as too large: a record
    /// is still there, so the container is not missing.
    #[test]
    fn a_put_whose_container_is_damaged_under_it_is_a_conflict() {
        pollster::block_on(async {
            for damaged in pinned_values() {
                for key in ["b/k", "b/new"] {
                    let refusing = Refusing::holding([]);
                    let plain = Refusing::holding([]).redb;
                    for (store, answer) in [
                        (
                            "refusing",
                            put_under_damage(refusing, key, damaged.clone()).await,
                        ),
                        ("plain", put_under_damage(plain, key, damaged.clone()).await),
                    ] {
                        let under = String::from_utf8_lossy(&damaged);
                        assert_eq!(answer, GatewayError::Conflict, "{store}: {key}, {under}");
                    }
                }
            }
        });
    }

    /// How a removal of `key` over `store` ends when the value under `damaged` is damaged once the
    /// container has been read for it.
    async fn delete_under_damage(
        store: impl MetadataStore + 'static,
        key: &str,
        damaged: Vec<u8>,
    ) -> GatewayError {
        let gateway = holding_an_object(store).await;
        let pin = gateway.container_pin(key).await.unwrap();
        damage(&*gateway.meta, damaged).await.unwrap();
        answered(gateway.delete_pinned(&pin, key).await)
    }

    /// #1312: a DELETE whose container is damaged under it is no longer in the container it read,
    /// whether the store returns the damaged value or refuses it: `NoSuchContainer`, for a key it
    /// would have removed and for one that is absent.
    #[test]
    fn a_delete_whose_container_is_damaged_under_it_has_no_container() {
        pollster::block_on(async {
            for damaged in pinned_values() {
                for key in ["b/k", "b/absent"] {
                    let refusing = Refusing::holding([]);
                    let plain = Refusing::holding([]).redb;
                    for (store, answer) in [
                        (
                            "refusing",
                            delete_under_damage(refusing, key, damaged.clone()).await,
                        ),
                        (
                            "plain",
                            delete_under_damage(plain, key, damaged.clone()).await,
                        ),
                    ] {
                        let under = String::from_utf8_lossy(&damaged);
                        let lost = GatewayError::NoSuchContainer;
                        assert_eq!(answer, lost, "{store}: {key}, {under}");
                    }
                }
            }
        });
    }

    /// A write or a removal that has not read its container yet has no bytes of it to require. So
    /// a record or a creation identity the store refuses stops it with the store's error, and the
    /// object stays as it was.
    #[test]
    fn a_first_read_of_a_refused_container_is_the_stores_error() {
        pollster::block_on(async {
            for damaged in pinned_values() {
                let gateway = holding_an_object(Refusing::holding([])).await;
                damage(&*gateway.meta, damaged.clone()).await.unwrap();
                let body = futures_util::stream::iter([Ok(Bytes::from_static(b"body"))]);
                let streamed =
                    gateway.put_object_streaming("b/k", body, 4, ContentHash::Unverified, None);
                let refused = refusal([damaged], (Vec::new(), None)).to_string();
                for ended in [
                    streamed.await.map(drop),
                    gateway.put_object("b/k", b"body").await,
                    gateway.delete_object("b/k").await.map(drop),
                ] {
                    assert_eq!(ended.unwrap_err().to_string(), refused);
                }
                let object = gateway.get_object("b/k").await.unwrap();
                assert_eq!(object.as_deref(), Some(&b"stored"[..]));
            }
        });
    }

    /// A write that lost its commit asks what became of its container. A read of it that fails any
    /// other way does not say, and is the store's own error.
    #[test]
    fn a_lost_put_answers_a_failed_read_of_its_container_with_the_stores_error() {
        pollster::block_on(async {
            let holding = holding_an_object(Refusing::holding([])).await;
            let pin = holding.container_pin("b/k").await.unwrap();
            for read in [
                (|| refusal([metadata::bucket_key("c")], (Vec::new(), None)))
                    as fn() -> wyrd_traits::BoxError,
                || "the store is down".into(),
            ] {
                let failing = Failing::with(read);
                let gateway = slow_gateway_over(failing, Duration::ZERO, Duration::ZERO, 30_000);
                let lost: Result<()> = gateway.lost_write(Some(&pin)).await;
                assert_eq!(lost.unwrap_err().to_string(), read().to_string());
            }
        });
    }
}
