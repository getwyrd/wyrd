//! The client write path: the four-phase commit protocol (architecture §5/§6.1)
//! over the [`MetadataStore`] and [`ChunkStore`] seams.
//!
//! 1. **Intent** — register the chunk ids in the pending ledger with a lease.
//! 2. **Data** — write each fragment to the chunk store (it verifies checksums).
//! 3. **Commit** — one atomic metadata mutation writes the chunk map, sets state
//!    `COMMITTED`, and bumps the version conditional on the prior. *This is the
//!    atomicity*: the file does not exist until it and fully exists after it;
//!    concurrent writers conflict here and exactly one wins.
//! 4. **Release** — delete the ledger entries.
//!
//! The PUT paths run steps 1–2 **chunk by chunk**: each chunk is leased as its fragments are
//! dispatched, and the in-flight leases are renewed as chunks complete, by one rule
//! (`InFlightLeases`) shared by the buffered paths ([`lease_and_write`], at most
//! [`BUFFERED_WRITE_WINDOW`] chunks at once) and the streaming path ([`stream_write_data`], one
//! chunk at a time). A writer whose chunks keep completing less than half a TTL apart, and whose
//! renewals each land before the earliest lease lapses, keeps its leases however long its data
//! phase runs (issue #560); one that goes a TTL or more without completing a chunk loses them and
//! fails closed, as does one whose renewal lands at or past the earliest lease's expiry.
//!
//! A crash before step 3 leaves leased garbage; a crash between 3 and 4 leaves
//! ledger entries, and a step 4 that answers an error may ([`release_published`]).
//! [`sweep_expired_leases`], the test-invoked stand-in for the
//! custodian GC, deletes the ledger entries of all three once their leases expire,
//! except an entry GC has revoked, which it leaves to GC; it deletes no
//! fragment. The steps are exposed individually so a test can stop after any
//! phase to model a crash.
//!
//! Time enters as `now_millis` and chunk ids via a caller-supplied generator, so
//! this module is backend- and runtime-agnostic and a run is reproducible from a
//! seed (ADR-0009).

use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use wyrd_chunk_format::{encode, EcSchemeType, FragmentHeader};
use wyrd_traits::{
    BoxError, ChunkId, CommitOutcome, DServerId, FragmentId, MetadataStore, PlacementChunkStore,
    Result, WriteBatch,
};

use crate::erasure;
use crate::metadata::{
    self, BucketPin, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState, ObjectMeta,
    PendingEntry, StoredValue, REVOKED_EXPIRY_MILLIS,
};
use crate::multipart::{RecordError, MAX_BATCH_OPS};
use crate::placement::{select_distinct_domains, SelectorError, Topology};

/// One planned chunk: its id, durability scheme, logical length, the encoded
/// fragments to store — each `(ec_fragment_index, fragment bytes)` — and the
/// **placement** the fragments land on.
#[derive(Debug, Clone)]
pub struct PlannedChunk {
    /// The chunk id minted for this chunk (shared by all its fragments).
    pub id: ChunkId,
    /// How the chunk is fragmented.
    pub scheme: EcScheme,
    /// The chunk's logical (pre-coding) length.
    pub len: u64,
    /// The fragments to write, by `ec_fragment_index`.
    pub fragments: Vec<(u16, Bytes)>,
    /// The stable D-server id each fragment is placed on, in fragment-index order
    /// (length `n`). Defaults to the **identity** placement (`index` → D-server
    /// `index`) — M0–M2's `index % n` route — and is overwritten by
    /// [`WritePlan::place`] with the failure-domain selector's distinct-domain
    /// choice (Option B, proposal 0005, `0005:510-513`). The write fan-out places
    /// each fragment at `placement[index]` and the commit records this vector.
    pub placement: Vec<DServerId>,
}

/// The pure result of chunking and encoding an object — no store access yet.
#[derive(Debug, Clone, Default)]
pub struct WritePlan {
    /// The chunks in object order.
    pub chunks: Vec<PlannedChunk>,
    /// Total object length in bytes.
    pub size: u64,
    /// The object metadata to commit **atomically with the chunk map** at content
    /// publication (ADR-0047): the content digest / declared content type / publication
    /// time. Chunking cannot know the ETag (the streaming digest is only final once the
    /// body has streamed), so the composition root fills this after the data phase and
    /// before the commit; a plan left with the default (all `None`) commits no metadata,
    /// preserving the pre-metadata wire behaviour for callers that do not set it — except
    /// that an **overwrite** with no `modified` over a version that has one is refused
    /// ([`metadata::UnstampedOverwrite`], nothing written), so the stored order of a file's
    /// times cannot reset (#768).
    pub object_meta: ObjectMeta,
}

impl WritePlan {
    /// The chunk ids in object order — the keys of the pending ledger.
    pub fn chunk_ids(&self) -> Vec<ChunkId> {
        self.chunks.iter().map(|c| c.id).collect()
    }

    /// The chunk map for the inode record — id, scheme, logical length, and the
    /// **placement record** per chunk. Placement is each chunk's `placement` vector:
    /// the identity vector (`index` → D-server `index`) for the M0–M2 `index % n`
    /// route, or — once [`place`](WritePlan::place) has run the failure-domain
    /// selector — the **distinct-domain** choice (Option B, proposal 0005,
    /// `0005:510-513`, `0005:235-245`). The read path resolves each fragment **from
    /// the record** instead of recomputing the route (`0005:489-490`), so a custodian
    /// that later *moves* a fragment rewrites this entry and the read follows it.
    pub fn chunk_refs(&self) -> Vec<ChunkRef> {
        self.chunks
            .iter()
            .map(|c| ChunkRef {
                id: c.id,
                scheme: c.scheme,
                len: c.len,
                placement: c.placement.clone(),
            })
            .collect()
    }

    /// Assign each chunk's placement with the **failure-domain-aware selector** so
    /// the committed record spreads a chunk's `n` fragments across `n` **distinct**
    /// failure domains, **retiring identity `index % n`** as the write's placement
    /// choice (Option B, proposal 0005 §"Failure-domain-aware placement",
    /// `0005:235-245`, `0005:510-513`). Errors with [`SelectorError`] when `topology`
    /// offers fewer than `n` distinct domains — the selector refuses rather than
    /// collide domains (durability is gate-zero, `0005:303`).
    ///
    /// This is the point at which the selector is **shared by the write fan-out**
    /// (`0005:241-242`): the placement it records is the placement
    /// [`write_fragments`] fans the bytes out to.
    pub fn place(&mut self, topology: &Topology) -> std::result::Result<(), SelectorError> {
        for chunk in &mut self.chunks {
            let n = chunk.fragments.len() as u16;
            chunk.placement = select_distinct_domains(topology, n)?;
        }
        Ok(())
    }
}

/// Encode a single **rebuilt** Reed-Solomon shard into a self-describing v1 fragment,
/// stamping the chunk id and EC header fields (`ec_k`/`ec_m`/`ec_fragment_index`)
/// exactly as the write fan-out does ([`encode_chunk`]) so a reader decodes and
/// verifies it identically. This is the re-place step's format primitive, exposed for
/// the **reconstruction** custodian (`0005:276`) — which thus rebuilds a fragment
/// without depending on the on-disk format directly (ADR-0010, `0005:421-422`);
/// `core` owns the format writer.
pub fn encode_ec_fragment(chunk: ChunkId, index: u16, k: u8, m: u8, shard: &[u8]) -> Bytes {
    let mut header = FragmentHeader::new_v1(chunk, shard.len() as u64);
    header.ec_scheme_type = EcSchemeType::ReedSolomon;
    header.ec_k = k;
    header.ec_m = m;
    header.ec_fragment_index = index;
    Bytes::from(encode(&header, shard))
}

/// Encode one chunk's `piece` into its fragments under `scheme`. Crate-visible so multipart
/// staging (`multipart::stage`) encodes a part's chunks exactly as this path encodes an
/// object's.
pub(crate) fn encode_chunk(
    scheme: EcScheme,
    id: ChunkId,
    piece: &[u8],
) -> std::result::Result<Vec<(u16, Bytes)>, erasure::ErasureError> {
    match scheme {
        EcScheme::None => {
            let header = FragmentHeader::new_v1(id, piece.len() as u64);
            Ok(vec![(0, Bytes::from(encode(&header, piece)))])
        }
        EcScheme::ReedSolomon { k, m } => {
            let shards = erasure::encode(k as usize, m as usize, piece)?;
            Ok(shards
                .into_iter()
                .enumerate()
                .map(|(i, shard)| {
                    let mut header = FragmentHeader::new_v1(id, shard.len() as u64);
                    header.ec_scheme_type = EcSchemeType::ReedSolomon;
                    header.ec_k = k;
                    header.ec_m = m;
                    header.ec_fragment_index = i as u16;
                    (i as u16, Bytes::from(encode(&header, &shard)))
                })
                .collect())
        }
    }
}

/// Chunk `data` into `chunk_size`-byte pieces, mint a chunk id per piece via
/// `next_id`, and erasure-code each into its fragments under `scheme`. Pure and
/// deterministic given `next_id`. An empty object yields an empty plan.
pub fn plan_write(
    data: &[u8],
    chunk_size: usize,
    scheme: EcScheme,
    mut next_id: impl FnMut() -> ChunkId,
) -> std::result::Result<WritePlan, erasure::ErasureError> {
    let chunk_size = chunk_size.max(1);
    let mut chunks = Vec::new();
    for piece in data.chunks(chunk_size) {
        let id = next_id();
        let fragments = encode_chunk(scheme, id, piece)?;
        // Default to the identity placement (`index` → D-server `index`), the M0–M2
        // `index % n` route; `WritePlan::place` overwrites it with the selector's
        // distinct-domain choice when a topology is supplied (Option B).
        let placement = (0..fragments.len() as u64).collect();
        chunks.push(PlannedChunk {
            id,
            scheme,
            len: piece.len() as u64,
            fragments,
            placement,
        });
    }
    Ok(WritePlan {
        chunks,
        size: data.len() as u64,
        object_meta: ObjectMeta::default(),
    })
}

/// Phase 1 — Intent: register every chunk id in the pending ledger with a lease
/// expiring at `lease_expiry_millis`.
pub async fn intent(
    meta: &impl MetadataStore,
    plan: &WritePlan,
    lease_expiry_millis: u64,
) -> Result<()> {
    for chunk in &plan.chunks {
        metadata::put_pending(
            meta,
            chunk.id,
            &PendingEntry {
                lease_expiry_millis,
                owner: None,
                staged: None,
            },
        )
        .await?;
    }
    Ok(())
}

/// Phase 2 — Data: write every fragment to the chunk store, which verifies its
/// checksums.
///
/// The puts are fired as a **concurrent fan-out** and joined on every one: with a
/// fan-out store (M2.4) a chunk's `n` fragments stream to distinct D servers in
/// parallel rather than one after another, so the data phase costs one round trip,
/// not `n`. The join is single-task cooperative concurrency (it polls the futures,
/// it does not spawn), so it stays deterministic under simulation (ADR-0009).
///
/// **Fail-closed:** if any put fails or times out the whole phase returns that
/// error, so the four-phase protocol aborts *before* the commit — there is never a
/// half-committed chunk. The fragments that did land are harmless **leased
/// garbage** the pending-ledger sweep reclaims. Degraded-write tolerance
/// (committing with fewer than `n` and letting custodians backfill) is deferred to
/// M3; M2 commits only after **all `n`** ack.
pub async fn write_fragments(chunks: &impl PlacementChunkStore, plan: &WritePlan) -> Result<()> {
    let puts = plan
        .chunks
        .iter()
        .map(|chunk| write_chunk_fragments(chunks, chunk));
    futures_util::future::try_join_all(puts).await?;
    Ok(())
}

/// Phase 2 for **one** chunk: write its fragments as a concurrent fan-out and join on every
/// one, failing on the first put that fails ([`write_fragments`] runs this for every chunk at
/// once; the streaming PUT path runs it chunk by chunk).
async fn write_chunk_fragments(
    chunks: &impl PlacementChunkStore,
    chunk: &PlannedChunk,
) -> Result<()> {
    write_chunk_fragments_unless(chunks, chunk, &AtomicBool::new(false)).await
}

/// [`write_chunk_fragments`] for a write that may have to stop part-way ([`lease_and_write`]):
/// once `stopped` is set, no further put begins, and the ones already made are still joined.
///
/// Each put asks as it begins, not once for the chunk, because a chunk can be partly begun:
/// `try_join_all` over more than 30 futures may yield before it has polled them all.
///
/// A put that is not begun counts as done here, so that it cannot end the join while others are
/// still open. `Ok` from a stopped chunk therefore does **not** say it was written: whoever sets
/// `stopped` must already hold the error the write will answer with.
async fn write_chunk_fragments_unless(
    chunks: &impl PlacementChunkStore,
    chunk: &PlannedChunk,
    stopped: &AtomicBool,
) -> Result<()> {
    let puts = chunk.fragments.iter().map(|(index, fragment)| {
        let id = FragmentId {
            chunk: chunk.id,
            index: *index,
        };
        // Place the fragment at the D server its placement record names — the
        // selector's distinct-domain choice once `place` has run, or the identity
        // route otherwise. The default `put_fragment_at` of a single-authority
        // store delegates to `put_fragment` (index-routed), so M0–M2 behaviour is
        // preserved; a placement-aware fleet honours the chosen id.
        let dserver = chunk
            .placement
            .get(*index as usize)
            .copied()
            .unwrap_or_else(|| DServerId::from(*index));
        async move {
            if stopped.load(Ordering::Relaxed) {
                return Ok(());
            }
            chunks
                .put_fragment_at(dserver, id, fragment.clone(), None)
                .await
        }
    });
    futures_util::future::try_join_all(puts).await?;
    Ok(())
}

/// Phase 3 — Commit (new file): atomically create the inode (state `COMMITTED`,
/// the chunk map, version 1) and its dirent. `Conflict` if the name exists.
///
/// The create is **lease-conditional** (issue #490): it publishes only if every chunk in the
/// plan still holds a live, unexpired `pending:<id>` lease at `now_millis` — enforced in the
/// same atomic batch as the create, so a commit that outran its leases (a stall past the TTL,
/// or a lease a racing sweep reclaimed) fails closed with `Conflict` rather than publishing an
/// object over fragments the custodian GC is free to reclaim. `now_millis` is the commit's own
/// logical instant (the caller's clock at the commit point). See [`metadata::create_leased`].
///
/// `bucket` is the bucket the object is created in, as read: the create carries its existence
/// precondition (ADR-0046 §4), so it lands only while the bucket's record holds those bytes.
/// `None` for a write made in no bucket.
pub async fn commit_create(
    meta: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    parent: InodeId,
    name: &str,
    inode_id: InodeId,
    plan: &WritePlan,
    now_millis: u64,
) -> Result<CommitOutcome> {
    let record = InodeRecord {
        size: plan.size,
        chunk_map: plan.chunk_refs().into(),
        state: InodeState::Committed,
        version: 1,
        // A create is a content publication (ADR-0047): stamp the object metadata the
        // composition root recorded on the plan (empty by default, so callers that do not
        // set it commit no metadata and keep the pre-metadata wire behaviour).
        etag: plan.object_meta.etag.clone(),
        content_type: plan.object_meta.content_type.clone(),
        modified: plan.object_meta.modified,
    };
    metadata::create_leased(
        meta,
        bucket,
        parent,
        name,
        inode_id,
        &record,
        &plan.chunk_ids(),
        now_millis,
    )
    .await
}

/// Phase 3 — Commit (overwrite): CAS the inode's chunk map + size onto `prior`,
/// bumping the version. `Conflict` rejects a stale writer; exactly one wins.
///
/// The prior object's fragments are **superseded** by this overwrite, so they are orphaned
/// in the *same atomic commit* (`orphaned_at` stamps the grace record) — the custodian GC
/// reclaims them after the reader-safe grace window, so an overwrite neither leaks the old
/// bytes (issue #364, PUT-overwrite reclaim) nor tears a concurrent reader of the prior
/// version. See [`metadata::commit_chunk_map_superseding_leased`].
///
/// The overwrite is **lease-conditional** (issue #490): it publishes the new chunk map only if
/// every chunk in the plan still holds a live, unexpired `pending:<id>` lease — enforced in the
/// same atomic batch as the CAS, so a commit that outran its leases (a stall past the TTL, or a
/// lease a racing sweep reclaimed) fails closed with `Conflict` rather than publishing over
/// fragments the custodian GC is free to reclaim. `orphaned_at_millis` **is** the commit's own
/// logical instant, so it doubles as the `now` the lease check is evaluated against (obligation
/// (e), issue #490); the gateway's overwrite ([`commit_named_overwrite`]) passes `now_millis()`.
///
/// This entry addresses the object by **id**. A caller that found the id through a name commits
/// through [`commit_named_overwrite`] instead, or a name deleted and its id issued again between
/// its lookup and this commit would have this write published over another object (#1246).
///
/// The committed `modified` is ordered after the prior's ([`metadata::overwrite_modified`],
/// #768): a plan with no `object_meta.modified` over a prior that has one is refused with
/// [`metadata::UnstampedOverwrite`] and nothing is written.
///
/// `bucket` is the bucket the object is overwritten in, as read: the overwrite carries its
/// existence precondition (ADR-0046 §4), so it lands only while the bucket's record holds those
/// bytes. `None` for a write made in no bucket.
pub async fn commit_overwrite(
    meta: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    inode_id: InodeId,
    prior: &InodeRecord,
    plan: &WritePlan,
    orphaned_at_millis: u64,
) -> Result<CommitOutcome> {
    metadata::commit_chunk_map_superseding_leased(
        meta,
        bucket,
        inode_id,
        prior,
        plan.chunk_refs(),
        plan.size,
        orphaned_at_millis,
        &plan.chunk_ids(),
        orphaned_at_millis,
        // An overwrite is a fresh content publication (ADR-0047): stamp the plan's object
        // metadata onto the new version.
        &plan.object_meta,
    )
    .await
}

/// Phase 3 — Commit (overwrite) of the object `name` binds: [`commit_overwrite`] with the
/// name's dirent required as it was read, in the same batch
/// ([`metadata::commit_named_chunk_map_superseding_leased`]). The overwrite lands only while
/// the name still binds `name.inode()` and that id still holds `prior`; a name deleted, or its
/// id issued to another object, since the lookup answers `Conflict` and writes nothing.
pub async fn commit_named_overwrite(
    meta: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    name: &metadata::NamePin,
    prior: &InodeRecord,
    plan: &WritePlan,
    orphaned_at_millis: u64,
) -> Result<CommitOutcome> {
    metadata::commit_named_chunk_map_superseding_leased(
        meta,
        bucket,
        name,
        prior,
        plan.chunk_refs(),
        plan.size,
        orphaned_at_millis,
        &plan.chunk_ids(),
        orphaned_at_millis,
        // A fresh content publication (ADR-0047), as for `commit_overwrite`.
        &plan.object_meta,
    )
    .await
}

/// Phase 4 — Release: delete the pending-ledger entries for a committed write. It answers the
/// store's error; a write that must answer its client goes through [`release_published`] instead.
pub async fn release(meta: &impl MetadataStore, plan: &WritePlan) -> Result<()> {
    metadata::sweep_pending(meta, &plan.chunk_ids()).await?;
    Ok(())
}

/// Phase 4 — Release, for a write whose publishing commit has answered
/// [`CommitOutcome::Committed`]: [`release`], with an error reported and never answered (#1288).
///
/// The publishing commit is the one step that makes the write exist, so nothing after it may turn
/// the write's answer into a failure: a client told that its write failed may send it again, over
/// a later one. So this answers nothing, and its caller answers success. It does wait for the
/// store to answer, for as long as the store lets a commit take. A publishing commit that answers
/// an error never gets here: that error is the write's answer, also when the store does not know
/// the outcome and the object may exist.
///
/// An error is reported as one warning that names `key`, the name the object was written under,
/// how many entries the commit was to remove, the error, and the causes under it, which are often
/// where a store's transport error says what went wrong. It says that the entries **may** have been
/// left, not that they were: after a [`CommitUnknownResult`](wyrd_traits::CommitUnknownResult)
/// the store may have removed them all the same. The removal is not tried again here.
///
/// # What becomes of an entry left behind
///
/// It is the entry a crash between the two commits leaves. Reads, overwrites and deletes of the
/// object do not look at it, and once an overwrite or a delete drops the chunk, GC reclaims its
/// fragments under their grace records whether or not the entry is there. The entry itself:
///
/// * In a default deployment nothing removes it, not even once the chunk's fragments are gone.
/// * Where the custodian runs with `--gc-expired-pending`, GC revokes it once its lease has
///   expired, and deletes it in the pass that reclaims the last of the chunk's fragments that no
///   object names. The object may be long gone by then, or still there: a repair or an evacuation
///   that moves a fragment of the chunk may leave such a copy at the old position. An entry whose
///   chunk has no such fragment stays.
/// * While it stands, such a GC pass that overlaps a move of one of the chunk's fragments can
///   delete the moved fragment although the object names it (#1314).
/// * A post-restore pass takes it for a write still in flight. It leaves any fragment of the chunk
///   that no object names without a grace record, so by default GC never reclaims that fragment.
pub async fn release_published(meta: &impl MetadataStore, plan: &WritePlan, key: &str) {
    // An empty object leased no chunk: there is nothing to remove, so nothing to report either.
    if plan.chunks.is_empty() {
        return;
    }
    if let Err(error) = release(meta, plan).await {
        let causes: Vec<_> = std::iter::successors(error.source(), |cause| cause.source())
            .map(ToString::to_string)
            .collect();
        // deferred: #1301 — removing the entries this leaves behind.
        tracing::warn!(
            target: "wyrd.write",
            action = "pending-release-unconfirmed",
            key,
            entries_attempted = plan.chunks.len(),
            error = %error,
            cause_chain = causes.join(": "),
            "the object is published and its write answers success, but the commit that removes \
             the write's pending-ledger entries answered an error: they may have been left behind",
        );
    }
}

/// How many chunks a buffered PUT's data phase writes at once ([`lease_and_write`]).
///
/// The bound is what lets a slow write's progress reach the lease rule. A backend that shares
/// its bandwidth between every write in flight finishes them together, so an unbounded fan-out
/// completes its first chunk only when nearly the whole object is written: no renewal can run
/// before then, and an object that takes longer than the TTL loses its leases however steadily
/// its bytes move (issue #560). With eight chunks in flight, a chunk completes at least every
/// time the backend moves eight chunks. At the gateway's 1 MiB chunk, RS(6,3) and 30 s lease,
/// eight chunks are 12 MiB on the wire, so a backend sustaining about 0.8 MiB/s completes them
/// inside the half TTL the rule needs.
///
/// The cost is latency: each chunk's fragments still fan out at once, but the chunks go out in
/// windows, so a latency-bound backend takes about `⌈chunks / 8⌉` round trips instead of one.
/// At the largest single PUT the gateway publishes, 158 chunks (`MAX_MAP_CHUNKS`), that is 20
/// round trips.
pub const BUFFERED_WRITE_WINDOW: usize = 8;

/// Phases 1–2 (Intent + Data) of a buffered `plan`, keeping the write's pending leases live by
/// the rule every PUT path keeps them by (`InFlightLeases`).
///
/// At most [`BUFFERED_WRITE_WINDOW`] chunks are written at once. Each chunk is leased from its
/// own dispatch instant just before its fragments fan out, and the next chunk is dispatched as
/// one completes. A chunk whose fragments are all acknowledged is a **progress point**: there,
/// once half a TTL has passed since the leases were last stamped, every lease the write holds
/// (the chunks written and the chunks still in flight) is renewed a fresh `lease_ttl_millis`
/// ahead.
///
/// So a write whose chunks complete less than half a TTL apart, and whose renewals each land
/// before the earliest lease it holds lapses, keeps every lease live through its data phase,
/// however long that runs, and its last chunk completes with at least half a TTL
/// left on every lease (issue #560). A write that goes a TTL or more without completing a chunk
/// loses its leases: renewal never revives a lapsed or swept lease ([`metadata::renew_pending`],
/// issue #490), and a renewal counts only if `now_fn` still reads short of the earliest lease's
/// expiry once it has landed. A gap between half a TTL and a TTL may lose them.
///
/// `now_fn` is the write's one clock. It is read at each lease, at each completed chunk, and
/// again after each renewal lands, and the caller commits at its next reading. Returns
/// [`CommitOutcome::Committed`] once every chunk is leased and written.
///
/// Whichever way the write stops early, it leases no further chunk, it leaves the leases it took
/// for the sweep, and the caller must not commit. There are three ways:
///
/// * **A lease is lost.** A renewal found a lease already lapsed or swept, or landed at or past
///   the earliest lease's expiry. The write carries the chunks it has already leased through to
///   the end of their fragment writes, beginning those not begun yet, and then returns
///   [`CommitOutcome::Conflict`].
/// * **A metadata call fails**: the lease of a chunk, or a renewal's read or commit. The write
///   begins no further fragment write, not even the rest of a chunk it has partly written. It
///   waits for every chunk it had started, and then returns the metadata error. A fragment write
///   that fails meanwhile neither ends the wait nor replaces that error, so the caller does not
///   learn of it.
/// * **A fragment write fails** and no metadata call has, the wait after a lost lease included.
///   Once its chunk has ended, its error is returned at once, with no wait for any other chunk,
///   and the calls still open for other fragments are dropped.
///
/// A failed fragment write ends its own chunk, and drops the calls still open for the chunk's
/// other fragments. It does so at once in a chunk of up to 30 fragments. `try_join_all` takes the
/// answers of a larger chunk in fragment order, so there the chunk ends only when every fragment
/// numbered below the failed one has answered too.
///
/// So when this returns, each call it made to the chunk store has answered, with two exceptions.
/// One is the third way above. The other is inside a single chunk, after a metadata call failed: a
/// chunk that a failed fragment write ends drops its open calls, while every other chunk is still
/// waited for.
///
/// This is a promise about the calls, not about the D servers. The writes carry no deadline, so
/// one whose call was dropped, or ended in a timeout or a transport error, may still land after
/// this has returned.
///
/// Both waits, after a lost lease and after a failed metadata call, last as long as the chunk
/// store lets a write last. This function sets no limit of its own, so whoever composes it over a
/// network client must give that client a request timeout, as `wyrd put --endpoints` does, and one
/// that runs until a write is fully answered: without it, a D server that stays connected and
/// never finishes an answer keeps this from ever returning.
pub async fn lease_and_write(
    meta: &impl MetadataStore,
    chunks: &impl PlacementChunkStore,
    plan: &WritePlan,
    mut now_fn: impl FnMut() -> u64,
    lease_ttl_millis: u64,
) -> Result<CommitOutcome> {
    use futures_util::stream::{FuturesUnordered, StreamExt};

    let mut leases = InFlightLeases::new(lease_ttl_millis);
    let mut queued = plan.chunks.iter();
    // Set when a metadata call has failed: no fragment write begins from then on.
    let stopped = AtomicBool::new(false);
    // The chunks being written, polled together on this one task (no spawn), so the order they
    // complete in is the backend's, and seed-driven under simulation (ADR-0009).
    let mut writing = FuturesUnordered::new();
    loop {
        // Fill the window: lease each next chunk, then start its fan-out.
        while writing.len() < BUFFERED_WRITE_WINDOW {
            let Some(chunk) = queued.next() else {
                break;
            };
            if let Err(fault) = leases.lease(meta, chunk.id, now_fn()).await {
                return Err(stop_on_fault(fault, &stopped, writing).await);
            }
            writing.push(write_chunk_fragments_unless(chunks, chunk, &stopped));
        }
        let Some(written) = writing.next().await else {
            return Ok(CommitOutcome::Committed);
        };
        written?;
        // A chunk completed: the progress point at which the leases are renewed, if due. A
        // refusal, or a renewal that landed too late to count, stops the write before another
        // chunk is leased. The chunks already leased are written to their end, not dropped,
        // unless one of their writes fails.
        let now = now_fn();
        let renewed = match leases.renew_if_due(meta, now, &mut now_fn).await {
            Ok(outcome) => outcome,
            Err(fault) => return Err(stop_on_fault(fault, &stopped, writing).await),
        };
        if renewed != CommitOutcome::Committed {
            while let Some(written) = writing.next().await {
                written?;
            }
            return Ok(CommitOutcome::Conflict);
        }
    }
}

/// End a buffered data phase whose metadata call failed with `fault` ([`lease_and_write`]): let no
/// further fragment write begin, wait for every chunk in `writing` to end, and hand `fault` back
/// as the write's answer. A chunk that fails meanwhile does not cost the others their wait.
async fn stop_on_fault(
    fault: BoxError,
    stopped: &AtomicBool,
    mut writing: impl futures_util::Stream<Item = Result<()>> + Unpin,
) -> BoxError {
    use futures_util::StreamExt;

    stopped.store(true, Ordering::Relaxed);
    while writing.next().await.is_some() {}
    fault
}

/// Write a brand-new object end to end (the four phases in order). `now_fn` is the
/// caller's clock (a closure, exactly as [`stream_write_data`] takes one): the data
/// phase ([`lease_and_write`]) reads it to lease each chunk (expiring `lease_ttl_millis`
/// later) and to renew the leases as chunks complete, and it is read AGAIN at the
/// commit point, so the lease-conditional create (issue #490) is evaluated against the
/// commit's own instant. A single fixed instant would make the guard a tautology —
/// `lease_expiry = t + ttl` compared against the same `t` can never read as lapsed, no
/// matter how long the data phase or the caller stalled, and the helper would publish
/// over bytes the custodian GC is already free to reclaim. A write that goes a TTL or
/// more without completing a chunk, or whose renewal lands at or past the earliest
/// lease's expiry, stops there and answers [`CommitOutcome::Conflict`] without
/// committing. The ledger is released only on a winning commit; a losing commit leaves
/// leased garbage for the sweep. Once the commit has answered
/// [`CommitOutcome::Committed`], so does this function, whatever becomes of that release
/// ([`release_published`]).
///
/// **The bucket.** A `name` under the bucket root names a bucket by its first segment
/// ([`metadata::bucket_of`]), and the create carries that bucket's precondition in its own
/// commit (ADR-0046 §4 and §5, [`metadata::require_bucket`]), read before the data phase
/// ([`pin_name`]). Both `wyrd put` compositions call this function (`cli/store.rs`
/// `cluster_store_put` with `--endpoints`, `cli/put_get.rs` `local_store_put` without), so the pin
/// holds for both. A name whose bucket has a record lands only in that creation of it, never once
/// a delete holds it; a name whose bucket has no record is written as named, but lands only while
/// that name still has no bucket. A name whose bucket a delete holds at the read is refused with
/// [`metadata::BucketDeleting`] before anything is written; one fenced, removed or created after
/// the read answers `Conflict` and publishes nothing.
#[allow(clippy::too_many_arguments)]
pub async fn write_new_object(
    meta: &impl MetadataStore,
    chunks: &impl PlacementChunkStore,
    parent: InodeId,
    name: &str,
    inode_id: InodeId,
    data: &[u8],
    chunk_size: usize,
    scheme: EcScheme,
    mut now_fn: impl FnMut() -> u64,
    lease_ttl_millis: u64,
    next_id: impl FnMut() -> ChunkId,
) -> Result<CommitOutcome> {
    let bucket = pin_name(meta, parent, name).await?;
    let plan = plan_write(data, chunk_size, scheme, next_id)?;
    if lease_and_write(meta, chunks, &plan, &mut now_fn, lease_ttl_millis).await?
        != CommitOutcome::Committed
    {
        return Ok(CommitOutcome::Conflict);
    }
    let outcome = commit_create(
        meta,
        bucket.as_ref(),
        parent,
        name,
        inode_id,
        &plan,
        now_fn(),
    )
    .await?;
    if outcome == CommitOutcome::Committed {
        // The object is published: from here on nothing may answer a failure (#1288).
        release_published(meta, &plan, name).await;
    }
    Ok(outcome)
}

/// The pin a write of `name` under `parent` commits under (ADR-0046 §4 and §5): `None` for a name
/// in no bucket ([`metadata::bucket_of`]); the bucket's pin, or the pin of a name with no bucket,
/// as [`BucketPin::read_name`] reads them; and [`metadata::BucketDeleting`] when a delete holds
/// the bucket's fence, so the write is refused before anything is written.
async fn pin_name(
    meta: &impl MetadataStore,
    parent: InodeId,
    name: &str,
) -> Result<Option<BucketPin>> {
    let Some(bucket) = metadata::bucket_of(parent, name) else {
        return Ok(None);
    };
    match BucketPin::read_name(meta, bucket).await? {
        Some(pin) => Ok(Some(pin)),
        None => Err(Box::new(metadata::BucketDeleting {
            bucket: bucket.to_owned(),
        })),
    }
}

/// Write a brand-new object **placing its fragments across distinct failure
/// domains** (Option B, proposal 0005 §"Failure-domain-aware placement"). Identical
/// to [`write_new_object`] except the plan is run through the failure-domain
/// selector against `topology` before the data phase, so the committed placement
/// record reflects the **distinct-domain** choice (NOT the identity `index % n`
/// vector) and the fan-out streams each fragment to its selected D server
/// (`0005:510-513`). Errors with the selector's [`SelectorError`] (surfaced through
/// the boxed `Result`) when the topology offers fewer than `n` distinct domains —
/// the write fails closed rather than collide domains.
///
/// `now_fn` is read by the data phase ([`lease_and_write`]) to lease and renew, then again at
/// the commit instant, for the same lease-liveness reason as [`write_new_object`], and the create
/// carries the bucket precondition of `name`'s bucket as [`write_new_object`]'s does.
#[allow(clippy::too_many_arguments)]
pub async fn write_new_object_placed(
    meta: &impl MetadataStore,
    chunks: &impl PlacementChunkStore,
    parent: InodeId,
    name: &str,
    inode_id: InodeId,
    data: &[u8],
    chunk_size: usize,
    scheme: EcScheme,
    topology: &Topology,
    mut now_fn: impl FnMut() -> u64,
    lease_ttl_millis: u64,
    next_id: impl FnMut() -> ChunkId,
) -> Result<CommitOutcome> {
    let bucket = pin_name(meta, parent, name).await?;
    let mut plan = plan_write(data, chunk_size, scheme, next_id)?;
    plan.place(topology)?;
    if lease_and_write(meta, chunks, &plan, &mut now_fn, lease_ttl_millis).await?
        != CommitOutcome::Committed
    {
        return Ok(CommitOutcome::Conflict);
    }
    let outcome = commit_create(
        meta,
        bucket.as_ref(),
        parent,
        name,
        inode_id,
        &plan,
        now_fn(),
    )
    .await?;
    if outcome == CommitOutcome::Committed {
        // The object is published: from here on nothing may answer a failure (#1288).
        release_published(meta, &plan, name).await;
    }
    Ok(outcome)
}

/// The pending leases one PUT's data phase holds, and the **one rule** every PUT path keeps
/// them by: the buffered paths ([`lease_and_write`], behind [`write_new_object`],
/// [`write_new_object_placed`] and the gateway's buffered PUT) and the streaming path
/// ([`stream_write_data`]) alike.
///
/// Because a PUT commits only after its *last* chunk is written, an early chunk's fragments are
/// protected from the custodian **GC** solely by its pending lease — they are in no committed
/// chunk map yet, so GC's committed reference set does not cover them
/// (`custodian::gc::reconcile`). A single start-of-upload deadline stamped on every chunk let a
/// slow upload run past it: the GC would reclaim the early chunks as *expired* garbage before
/// the commit (issue #364 durability finding 2), and the lease-conditional commit (issue #490)
/// refused every such write however steadily it progressed (issue #560). So each chunk is
/// leased from its own write instant ([`lease`](Self::lease)), and at each **progress point**
/// the leases are renewed a fresh TTL ahead once half a TTL has passed since they were last
/// stamped ([`renew_if_due`](Self::renew_if_due)). A progress point is a chunk the write is done
/// with: the buffered paths renew as each chunk's fragments are all acknowledged, the streaming
/// path as each next chunk arrives (its previous chunk written).
///
/// Progress points less than half a TTL apart therefore keep every lease live, provided each
/// renewal lands before the earliest lease lapses (below). A stall of a TTL
/// or more between two of them always lapses the leases — a genuinely dead upload the sweep
/// should reap — and a stall between half a TTL and a TTL may.
///
/// A renewal counts only if it **landed while every lease was still live**. The renewal judges
/// the leases at the progress point's instant, but its reads and its batch take time, and the
/// batch may land after the earliest lease lapsed. A custodian GC that has read that lease as
/// expired revokes it before it deletes any of the chunk's fragments, so the batch is refused
/// from then on (issue #557); but one that lands before GC has looked still extends a lease that
/// was already dead, and a lapsed lease is never revived (issue #490).
/// So once a renewal has applied, the write's clock is read again: a reading still short of the
/// earliest deadline proves every lease was live when the batch landed, and any later reading
/// fails the write closed, exactly as a refused renewal does. The entries the late batch extended
/// are left for the sweep, which reaps them once their new expiry passes. Every PUT path reads
/// its clock again there, the buffered paths since issue #560 and the streaming path since issue
/// #1276.
///
/// It owns no clock: each caller passes instants from, and the reading after a renewal is taken
/// on, the one clock its write stamps, renews and commits on (`now_fn`).
struct InFlightLeases {
    /// The chunk ids leased-but-not-yet-committed by this PUT.
    leased: Vec<ChunkId>,
    /// The instant at or after which the next progress point renews them: half a TTL after they
    /// were last stamped.
    renew_at: u64,
    /// The earliest expiry among the leases this PUT holds: the instant at which the first of
    /// them lapses, and the deadline a renewal must land before.
    lapses_at: u64,
    lease_ttl_millis: u64,
}

impl InFlightLeases {
    fn new(lease_ttl_millis: u64) -> Self {
        Self {
            leased: Vec::new(),
            renew_at: 0,
            lapses_at: u64::MAX,
            lease_ttl_millis,
        }
    }

    /// At a progress point at `now_millis`: once the renewal clock has come due, renew every
    /// lease this PUT holds to expire `lease_ttl_millis` after `now_millis`; before then, do
    /// nothing.
    ///
    /// Renewal is CONDITIONAL: it refuses ([`CommitOutcome::Conflict`], nothing written) if a
    /// lease was swept or has already lapsed. A lapsed lease is dead — resurrecting it would let
    /// this PUT commit an inode over fragments the GC is free to reclaim (issue #490) — so on a
    /// `Conflict` the caller stops BEFORE anything more is written toward the commit.
    ///
    /// `then` reads the same clock as `now_millis` came from, once the renewal has applied. A
    /// reading at or past the earliest lease's expiry also answers `Conflict`: the renewal may
    /// have landed on a lease that had already lapsed (see [`InFlightLeases`]), so the caller
    /// stops just as it does at a refusal.
    async fn renew_if_due(
        &mut self,
        meta: &impl MetadataStore,
        now_millis: u64,
        then: impl FnOnce() -> u64,
    ) -> Result<CommitOutcome> {
        if self.leased.is_empty() || now_millis < self.renew_at {
            return Ok(CommitOutcome::Committed);
        }
        let renewed_to = now_millis + self.lease_ttl_millis;
        let outcome = metadata::renew_pending(
            meta,
            &self.leased,
            now_millis,
            &PendingEntry {
                lease_expiry_millis: renewed_to,
                owner: None,
                staged: None,
            },
        )
        .await?;
        if outcome != CommitOutcome::Committed {
            return Ok(outcome);
        }
        // The batch applied at some instant before this reading. Still short of the earliest
        // deadline, every lease was live when it landed; at or past it (the sweep reaps at
        // `expiry <= now`), the batch may have extended a lease that had lapsed under it.
        if then() >= self.lapses_at {
            return Ok(CommitOutcome::Conflict);
        }
        self.renew_at = now_millis + self.lease_ttl_millis / 2;
        self.lapses_at = renewed_to;
        Ok(CommitOutcome::Committed)
    }

    /// Phase 1 for one chunk: lease `id` from its own write instant `now_millis`, before its
    /// fragments are written. The PUT's first lease arms the renewal clock half a TTL out.
    async fn lease(
        &mut self,
        meta: &impl MetadataStore,
        id: ChunkId,
        now_millis: u64,
    ) -> Result<()> {
        let expiry = now_millis + self.lease_ttl_millis;
        metadata::put_pending(
            meta,
            id,
            &PendingEntry {
                lease_expiry_millis: expiry,
                owner: None,
                staged: None,
            },
        )
        .await?;
        if self.leased.is_empty() {
            self.renew_at = now_millis + self.lease_ttl_millis / 2;
        }
        // The earliest expiry is the first lease's, unless the caller's clock stepped back.
        self.lapses_at = self.lapses_at.min(expiry);
        self.leased.push(id);
        Ok(())
    }
}

/// Lease + write one streaming chunk, the arrival of a chunk being the streaming path's progress
/// point: first **renew the in-flight leases** written so far if they are due
/// ([`InFlightLeases`]), then lease this chunk and fan its fragments out. A refused renewal, or
/// one that landed at or past the earliest lease's expiry, aborts the upload with
/// [`WriteError::LeaseLapsed`] before this chunk is encoded, leased or written.
///
/// `now_fn` is the write's one clock. It is read once as the chunk arrives, the instant the
/// renewal is judged at and the chunk is leased from, and again after a renewal has landed.
///
/// Returns the chunk's metadata with its fragment **bytes dropped** — they are already
/// written, so only the id/scheme/len/placement is retained for the commit, keeping the
/// streaming write's resident footprint at one chunk (issue #364, `0015:789`).
async fn lease_write_chunk(
    meta: &impl MetadataStore,
    chunks: &impl PlacementChunkStore,
    scheme: EcScheme,
    id: ChunkId,
    piece: &[u8],
    mut now_fn: impl FnMut() -> u64,
    leases: &mut InFlightLeases,
) -> Result<PlannedChunk> {
    let now_millis = now_fn();
    if leases.renew_if_due(meta, now_millis, now_fn).await? != CommitOutcome::Committed {
        return Err(WriteError::LeaseLapsed {
            chunks: leases.leased.clone(),
        }
        .into());
    }
    let fragments = encode_chunk(scheme, id, piece)?;
    // Identity placement (`index` → D-server `index`), the M0–M2 `index % n` route —
    // the streaming path does not run the failure-domain selector (a later refinement).
    let placement: Vec<DServerId> = (0..fragments.len() as u64).collect();
    let mut planned = PlannedChunk {
        id,
        scheme,
        len: piece.len() as u64,
        fragments,
        placement,
    };
    leases.lease(meta, id, now_millis).await?;
    write_chunk_fragments(chunks, &planned).await?;
    // Bytes already written and dropped — the commit needs only `chunk_refs()`.
    planned.fragments = Vec::new();
    Ok(planned)
}

/// Phases 1–2 (Intent + Data) driven from a **byte stream** rather than a full
/// `&[u8]`: re-chunk the incoming buffers into `chunk_size` pieces and lease + write
/// each chunk **as it arrives**, so the object is never held whole in memory — the
/// "stream, don't buffer" invariant that closes the `0015:789` OOM cliff for the S3
/// wire surface (issue #364). Peak resident bytes are one `chunk_size` piece plus its
/// fragments, independent of object size.
///
/// The returned [`WritePlan`] carries the committed chunk **map** (no fragment bytes)
/// and total size, so the caller drives phase 3 (commit) with the existing
/// [`commit_create`] / [`commit_overwrite`] and, once that has answered
/// [`CommitOutcome::Committed`], phase 4 with [`release_published`], exactly as the
/// buffered path does — the data written here is **leased garbage** until that commit,
/// so a caller that aborts (e.g. a payload-hash mismatch) never publishes it; the
/// sweep reclaims it. `next_id` mints the chunk ids and `source` yields the body
/// buffers in order (any sizes); an empty stream yields an empty plan.
///
/// `now_fn` is the write's one clock, read as **each chunk** arrives (not once per upload), so
/// each chunk is leased from its own write time and the in-flight leases are **renewed** as the
/// upload progresses ([`lease_write_chunk`]). A slow upload therefore never lets the custodian GC
/// reclaim an already-written chunk before the commit — the durability hole a single
/// start-of-upload deadline left open (issue #364 durability finding 2). It is read **again after
/// each renewal lands**: a renewal counts only if that reading is still short of the earliest
/// lease's expiry. Otherwise it may have extended a lease that had already lapsed, so the upload
/// stops there with [`WriteError::LeaseLapsed`], as it does when a renewal is refused, and writes
/// no further chunk (issue #1276). It takes a clock closure rather than a fixed instant so a DST
/// run still drives a deterministic logical clock (ADR-0009).
#[allow(clippy::too_many_arguments)]
pub async fn stream_write_data<S>(
    meta: &impl MetadataStore,
    chunks: &impl PlacementChunkStore,
    mut source: S,
    chunk_size: usize,
    scheme: EcScheme,
    mut now_fn: impl FnMut() -> u64,
    lease_ttl_millis: u64,
    mut next_id: impl FnMut() -> ChunkId,
) -> Result<WritePlan>
where
    S: futures_util::Stream<Item = Result<Bytes>> + Unpin,
{
    use futures_util::StreamExt;

    let chunk_size = chunk_size.max(1);
    let mut planned: Vec<PlannedChunk> = Vec::new();
    // The chunk ids leased-but-not-yet-committed by this upload, and when to renew them.
    let mut leases = InFlightLeases::new(lease_ttl_millis);
    let mut size: u64 = 0;
    let mut buf: Vec<u8> = Vec::with_capacity(chunk_size);

    while let Some(item) = source.next().await {
        let bytes = item?;
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let take = (chunk_size - buf.len()).min(rest.len());
            buf.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            if buf.len() == chunk_size {
                let id = next_id();
                planned.push(
                    lease_write_chunk(meta, chunks, scheme, id, &buf, &mut now_fn, &mut leases)
                        .await?,
                );
                size += buf.len() as u64;
                buf.clear();
            }
        }
    }
    if !buf.is_empty() {
        let id = next_id();
        planned.push(
            lease_write_chunk(meta, chunks, scheme, id, &buf, &mut now_fn, &mut leases).await?,
        );
        size += buf.len() as u64;
    }

    Ok(WritePlan {
        chunks: planned,
        size,
        object_meta: ObjectMeta::default(),
    })
}

/// The most leases one commit of [`sweep_expired_leases`] deletes: half of [`MAX_BATCH_OPS`], since
/// each lease is a precondition and a delete, two of the operations that bound counts.
const SWEEP_BATCH: usize = (MAX_BATCH_OPS / 2) as usize;
const _: () = assert!(SWEEP_BATCH >= 1);

/// Reclaim expired pending-ledger entries — the custodian sweep stand-in (architecture §6.2).
/// Deletes the `pending:` entries whose leases have expired as of `now_millis`, and returns the
/// chunk ids of those it deleted, in no particular order. It deletes ledger entries only: the
/// fragments of a chunk no object names stay on disk, and with its entry gone no record names them
/// (deferred: #1302).
///
/// **A revoked entry is left to GC.** An entry whose expiry is [`REVOKED_EXPIRY_MILLIS`] is one the
/// custodian GC has revoked, and until the chunk's last fragment is gone it may be the only record
/// naming what is left. This sweep has no chunk store, so it cannot tell whether any fragment
/// remains, and it leaves every revoked entry in place, however old. GC deletes the entry in the
/// pass that reclaims the last of the chunk's fragments; one whose chunk has no fragment GC would
/// reclaim stays, for GC as for this sweep (#1301). Leaving one is not a fault, and the result does
/// not mention it.
///
/// **An entry that changed after the sweep read it is not the sweep's to delete**, whoever changed
/// it: GC revoked it, or its writer renewed or released it. Each delete therefore requires the
/// entry to hold the exact bytes the sweep read, never a re-encoding of them. A changed entry costs
/// only itself: every other expired lease of the call is still deleted and reported. It is not a
/// fault either: it is in neither the returned ids nor
/// [`WriteError::UnreadablePendingEntries`], and a later sweep or GC pass judges it afresh.
///
/// The deletes go in commits of at most [`MAX_BATCH_OPS`] operations, not in one. A commit that
/// answers `Conflict` is sent again one lease at a time, so that only the leases that changed are
/// left out. A store error ends the call and is its answer. What earlier commits deleted stays
/// deleted, although the error names neither those leases nor any row the sweep skipped, and
/// whether the failed commit landed is the error's to say.
///
/// A row it cannot read as an **ordinary** pending lease — an owned multipart staging entry
/// filed under `pending:`, a torn or malformed value, one the store refuses as too large to read,
/// or any value under a key no writer spells (`pending:07`, which parses to the chunk `pending:7`
/// names) — is **skipped**: neither reclaimed nor deleted, while the sweep goes on for every other
/// entry and still commits their reclaim. The skip is then reported, never passed off as success:
/// a call that no store error ended returns [`WriteError::UnreadablePendingEntries`], naming each
/// skipped key and carrying the chunk ids the sweep did reclaim. That is ADR-0045 decision 3 for a
/// maintenance sweep — classify, skip and surface the record, never act on it — through its
/// result alone. This sweep logs nothing, so what reaches a human is whatever the caller does with
/// that error. Aborting on the first such row instead would leave one misfiled record stalling the
/// reclaim of every expired lease beside it, in any scan order.
pub async fn sweep_expired_leases(
    meta: &impl MetadataStore,
    now_millis: u64,
) -> Result<Vec<ChunkId>> {
    let mut expired = Vec::new();
    let mut skipped = Vec::new();
    for (key, value) in metadata::rows_under(meta, b"pending:").await? {
        match ReadLease::of(&key, value) {
            Ok(lease) if lease.is_expired(now_millis) => expired.push(lease),
            Ok(_) => {}
            Err(fault) => skipped.push((key, fault)),
        }
    }
    let mut reclaimed = Vec::with_capacity(expired.len());
    for leases in expired.chunks(SWEEP_BATCH) {
        let whole = leases
            .iter()
            .fold(WriteBatch::new(), |batch, lease| lease.delete(batch));
        if meta.commit(whole).await? == CommitOutcome::Committed {
            reclaimed.extend(leases.iter().map(|lease| lease.chunk));
            continue;
        }
        for lease in leases {
            let alone = lease.delete(WriteBatch::new());
            if meta.commit(alone).await? == CommitOutcome::Committed {
                reclaimed.push(lease.chunk);
            }
        }
    }
    if !skipped.is_empty() {
        return Err(WriteError::UnreadablePendingEntries { reclaimed, skipped }.into());
    }
    Ok(reclaimed)
}

/// An ordinary pending lease as the sweep read it.
struct ReadLease {
    chunk: ChunkId,
    expiry_millis: u64,
    /// The entry's bytes, exactly as the store returned them.
    read: Bytes,
}

impl ReadLease {
    /// The row `key` → `value` as an ordinary lease, or why it is not one: its value does not read
    /// as one, or its key is not the key [`metadata::pending_key`] spells for the chunk it names.
    fn of(key: &[u8], value: StoredValue) -> std::result::Result<Self, RecordError> {
        let read = value.into_bytes("pending:")?;
        let entry = metadata::decode_pending_entry(&read)?;
        let chunk = parse_pending_key(key)
            .filter(|&chunk| metadata::pending_key(chunk) == key)
            .ok_or_else(|| RecordError::MalformedKey {
                namespace: "pending:",
                key: String::from_utf8_lossy(key).into_owned(),
            })?;
        Ok(Self {
            chunk,
            expiry_millis: entry.lease_expiry_millis,
            read,
        })
    }

    /// Whether the sweep may delete this lease: expired as of `now_millis`, and not revoked.
    fn is_expired(&self, now_millis: u64) -> bool {
        self.expiry_millis != REVOKED_EXPIRY_MILLIS && self.expiry_millis <= now_millis
    }

    /// Add this lease's deletion to `batch`, on the condition that its entry still holds the bytes
    /// the sweep read.
    fn delete(&self, batch: WriteBatch) -> WriteBatch {
        let key = metadata::pending_key(self.chunk);
        // deferred: #1302 — if no object names the chunk, this deletes the last record naming its
        // fragments, which stay on disk.
        batch.require(key.clone(), self.read.clone()).delete(key)
    }
}

/// Parse the chunk id out of a `pending:<id>` key.
fn parse_pending_key(key: &[u8]) -> Option<ChunkId> {
    std::str::from_utf8(key)
        .ok()?
        .strip_prefix("pending:")?
        .parse()
        .ok()
}

/// Errors specific to the write path; surfaced through the trait's boxed error.
#[derive(Debug)]
pub enum WriteError {
    /// A streaming upload's in-flight pending lease could not be **renewed** because it had
    /// already lapsed — swept out from under the upload, or expired past its recorded deadline
    /// (issue #490) — or its renewal landed at or past the earliest lease's expiry, so it may
    /// have extended a lease that was already dead (issue #1276). A lapsed lease is dead
    /// authority; renewing it would resurrect protection the custodian sweep already revoked and
    /// let the upload commit an inode over fragments the GC is free to reclaim. The upload is
    /// aborted before its next chunk is written toward commit, so nothing is published.
    LeaseLapsed {
        /// The chunk ids whose leases the renewal covered.
        chunks: Vec<ChunkId>,
    },
    /// The lease sweep ([`sweep_expired_leases`]) met `pending:` entries it could not read as an
    /// ordinary lease, by value or by key, and **skipped** each one: nothing was reclaimed on it
    /// and it was left in place for a human to repair or refile. The rest of the sweep ran as
    /// usual, and `reclaimed` is what it deleted. An entry that GC has revoked, or that changed
    /// after the sweep read it, is left as it now is and is in neither list: that is no fault.
    UnreadablePendingEntries {
        /// The chunk ids whose expired leases the sweep reclaimed and committed.
        reclaimed: Vec<ChunkId>,
        /// Each skipped entry's key, as the store spells it, with the reason the entry was
        /// refused.
        skipped: Vec<(Vec<u8>, RecordError)>,
    },
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriteError::LeaseLapsed { chunks } => {
                write!(
                    f,
                    "streaming upload aborted: an in-flight pending lease lapsed and could not \
                     be renewed ({} in-flight chunk(s)); refusing to resurrect a swept lease and \
                     publish missing fragments",
                    chunks.len()
                )
            }
            WriteError::UnreadablePendingEntries { reclaimed, skipped } => {
                write!(
                    f,
                    "lease sweep skipped {} pending-ledger row(s) it could not read as an \
                     ordinary lease, leaving each in place",
                    skipped.len()
                )?;
                if let Some((key, fault)) = skipped.first() {
                    write!(f, " (first: {}: {fault})", key.escape_ascii())?;
                }
                write!(
                    f,
                    "; {} expired lease(s) beside them were reclaimed",
                    reclaimed.len()
                )
            }
        }
    }
}

impl std::error::Error for WriteError {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use wyrd_traits::{ChunkStore, Health};

    const TTL: u64 = 1_000;

    /// A chunk store whose writes each take logical time on one shared clock: the first takes
    /// `first`, every later one `step`. It counts the writes and keeps no bytes.
    struct Ticking {
        clock: Arc<AtomicU64>,
        first: u64,
        step: u64,
        puts: AtomicUsize,
    }

    #[async_trait]
    impl ChunkStore for Ticking {
        async fn put_fragment(
            &self,
            _id: FragmentId,
            _fragment: Bytes,
            _deadline_millis: Option<u64>,
        ) -> Result<()> {
            let took = if self.puts.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first
            } else {
                self.step
            };
            self.clock.fetch_add(took, Ordering::SeqCst);
            Ok(())
        }

        async fn get_fragment(&self, _id: FragmentId) -> Result<Option<Bytes>> {
            Ok(None)
        }

        async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
            Ok(Vec::new())
        }

        async fn delete_fragment(&self, _id: FragmentId) -> Result<()> {
            Ok(())
        }

        async fn health(&self) -> Result<Health> {
            Ok(Health::Healthy)
        }
    }

    impl PlacementChunkStore for Ticking {}

    /// Lease and write a plan of three windows of one-fragment chunks over [`Ticking`], on its
    /// clock. Returns the answer, the store and the clock's reading when it returned.
    fn lease_and_write_ticking(first: u64, step: u64) -> (CommitOutcome, Ticking, u64) {
        let meta = wyrd_metadata_redb::RedbMetadataStore::in_memory().expect("in-memory redb");
        let clock = Arc::new(AtomicU64::new(0));
        let store = Ticking {
            clock: Arc::clone(&clock),
            first,
            step,
            puts: AtomicUsize::new(0),
        };
        let mut next = 0;
        let plan = plan_write(&[7; 3 * BUFFERED_WRITE_WINDOW], 1, EcScheme::None, || {
            next += 1;
            next
        })
        .expect("plan");
        let outcome = pollster::block_on(async {
            let outcome =
                lease_and_write(&meta, &store, &plan, || clock.load(Ordering::SeqCst), TTL)
                    .await
                    .expect("no store error");
            let now = clock.load(Ordering::SeqCst);
            let leases = meta.scan(b"pending:").await.expect("scan");
            match outcome {
                CommitOutcome::Committed => {
                    assert_eq!(leases.len(), plan.chunks.len(), "every chunk was leased");
                    for (key, value) in &leases {
                        let entry = metadata::decode_pending_entry(value).expect("a lease");
                        assert!(
                            entry.lease_expiry_millis > now + TTL / 2,
                            "{} has {} ms left when the last chunk completed: under half a TTL",
                            key.escape_ascii(),
                            entry.lease_expiry_millis.saturating_sub(now),
                        );
                    }
                }
                CommitOutcome::Conflict => assert_eq!(
                    leases.len(),
                    BUFFERED_WRITE_WINDOW,
                    "only the window in flight when the lease lapsed was leased"
                ),
            }
            outcome
        });
        let now = clock.load(Ordering::SeqCst);
        (outcome, store, now)
    }

    /// Chunks completing a quarter TTL apart, through six TTLs of data phase: `lease_and_write`
    /// answers `Committed` with every chunk leased and written, and the last chunk completes with
    /// more than half a TTL left on every lease, the margin its caller's commit runs in.
    #[test]
    fn a_write_that_keeps_progressing_answers_committed_with_its_leases_live() {
        let (outcome, store, now) = lease_and_write_ticking(TTL / 4, TTL / 4);
        assert_eq!(outcome, CommitOutcome::Committed);
        assert_eq!(store.puts.load(Ordering::SeqCst), 3 * BUFFERED_WRITE_WINDOW);
        assert!(now >= 2 * TTL, "the data phase outran any single stamp");
    }

    /// The first chunk's write takes a full TTL: the renewal when it completes finds its lease
    /// lapsed, and `lease_and_write` itself answers `Conflict` — the answer its callers rely on not
    /// to commit. It dispatched no chunk past the window it had in flight, and it waited that
    /// window's writes out before answering: every chunk it leased was written, none left running.
    #[test]
    fn a_refused_renewal_answers_conflict_and_stops_the_write() {
        let (outcome, store, _) = lease_and_write_ticking(TTL, TTL / 4);
        assert_eq!(outcome, CommitOutcome::Conflict);
        assert_eq!(
            store.puts.load(Ordering::SeqCst),
            BUFFERED_WRITE_WINDOW,
            "the window in flight is written out, and no chunk past it is dispatched"
        );
    }
}
