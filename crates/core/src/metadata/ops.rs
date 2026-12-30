use super::*;

/// Atomically create an inode and the dirent that names it. Fails with
/// [`CommitOutcome::Conflict`] if the name (or the inode id) already exists, so a
/// just-created file is never duplicated or clobbered.
///
/// Errors (before touching the store) on a record this build must not make durable —
/// see [`InodeRecord::checked_for_publication`] and [`InodeRecord::encoded_for_commit`].
pub async fn create(
    store: &impl MetadataStore,
    parent: InodeId,
    name: &str,
    id: InodeId,
    record: &InodeRecord,
) -> Result<CommitOutcome> {
    record.checked_for_publication("create")?;
    let encoded = record.encoded_for_commit(id)?;
    let batch = WriteBatch::new()
        .require_absent(inode_key(id))
        .require_absent(dirent_key(parent, name))
        .put(inode_key(id), encoded)
        .put(
            dirent_key(parent, name),
            encode(&DirentRecord { inode: id }),
        );
    store.commit(batch).await
}

/// Like [`create`], but the inode + dirent are published only if every chunk in
/// `pending_chunks` still holds a **live, unexpired** `pending:<id>` lease at `now_millis`,
/// enforced **atomically** with the create (issue #490). This is phase 3 of a **streaming**
/// write: an early chunk's fragments are protected from the custodian GC only by their pending
/// lease until the commit publishes the inode, so a commit that outran the lease (a stall past
/// the TTL after the last chunk, or between `stream_write_data` returning and the caller
/// driving this commit) must fail closed rather than publish an object over bytes the GC may
/// reclaim.
///
/// The per-chunk `require(pending_key, read-back-value)` preconditions ride in the **same**
/// [`WriteBatch`] as the create ([`live_lease_guards`]), so a sweep that reclaims a lease
/// between the read-back and the commit yields [`CommitOutcome::Conflict`], never a publish;
/// an already-absent or already-lapsed lease refuses up front with the same `Conflict`.
/// [`create`] is this with no leases to guard.
///
/// The record itself is judged before the leases are read, with [`create`]'s typed refusals: no
/// retry fixes one, so it must not be reported as the `Conflict` a lapsed lease answers with.
///
/// `bucket` is the bucket the object is created in, as read (ADR-0046 §4): its exact record
/// bytes are required in the same batch ([`BucketPin::require`]), so a create whose bucket record
/// is gone by the commit answers `Conflict` and writes nothing. `None` for a create made in no
/// bucket (the in-process and CLI writers).
#[allow(clippy::too_many_arguments)]
pub async fn create_leased(
    store: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    parent: InodeId,
    name: &str,
    id: InodeId,
    record: &InodeRecord,
    pending_chunks: &[ChunkId],
    now_millis: u64,
) -> Result<CommitOutcome> {
    record.checked_for_publication("create_leased")?;
    let encoded = record.encoded_for_commit(id)?;
    let Some(guards) = live_lease_guards(store, pending_chunks, now_millis).await? else {
        return Ok(CommitOutcome::Conflict);
    };
    let mut batch = in_bucket(bucket, WriteBatch::new())
        .require_absent(inode_key(id))
        .require_absent(dirent_key(parent, name))
        .put(inode_key(id), encoded)
        .put(
            dirent_key(parent, name),
            encode(&DirentRecord { inode: id }),
        );
    for (key, value) in guards {
        batch = batch.require(key, value);
    }
    store.commit(batch).await
}

/// Rename: move a name binding in a single dirent mutation. The inode is
/// untouched. Fails with [`CommitOutcome::Conflict`] if the source moved
/// concurrently or the target name is taken; returns `Conflict` if the source
/// does not exist.
pub async fn rename(
    store: &impl MetadataStore,
    old_parent: InodeId,
    old_name: &str,
    new_parent: InodeId,
    new_name: &str,
) -> Result<CommitOutcome> {
    let old_key = dirent_key(old_parent, old_name);
    let Some(current) = store.get(&old_key).await? else {
        return Ok(CommitOutcome::Conflict);
    };
    let batch = WriteBatch::new()
        .require(old_key.clone(), current.clone()) // source unchanged since read
        .require_absent(dirent_key(new_parent, new_name)) // target free
        .delete(old_key)
        .put(dirent_key(new_parent, new_name), current);
    store.commit(batch).await
}

/// The result of an [`unlink`] attempt on a bound name: the commit `outcome` and, when
/// the dirent resolved to one, the `inode` record that was removed — so the caller can
/// reclaim exactly that object's chunk fragments on a winning commit (issue #364).
#[derive(Debug, Clone)]
pub struct Unlinked {
    /// Whether the removal committed or lost a compare-and-set to a racing writer.
    pub outcome: CommitOutcome,
    /// The inode the removed dirent pointed at (`None` only for a dangling dirent).
    pub inode: Option<InodeRecord>,
}

/// Atomically remove a name binding and the inode it resolves to — the metadata
/// half of an S3 DELETE (issue #364). Returns `Ok(None)` if the name is already
/// unbound (an idempotent no-op the caller reports as success), else an [`Unlinked`]
/// carrying the commit outcome and the removed inode.
///
/// Compare-and-set on **both** the dirent and the inode so a delete racing an
/// overwrite (which replaces the inode) or a concurrent delete loses with
/// [`CommitOutcome::Conflict`] rather than removing a record a racing writer just
/// changed — the caller retries or treats an already-absent key as success so the
/// *observable* DELETE is idempotent (S3's 204).
///
/// This removes the **metadata** records **and**, in the *same atomic commit*, leaves evidence
/// for every fragment the removed object placed, in one of two shapes (proposal 0016 decision 4
/// rule 1, `0016:1079-1106`; the module `retirement`):
///
/// * **Inline**, while the whole batch fits one batch's budget (`MAX_BATCH_OPS` operations,
///   `MAX_BATCH_BYTES` bytes, its preconditions and deletes counted with its marks): an
///   **orphan grace record** ([`orphan_key`], value `orphaned_at_millis`) per fragment, keyed by
///   the **D-server the chunk map actually placed it on** ([`ChunkRef::fragments`]), the
///   placement-aware address GC reclaims from.
/// * **One retirement obligation**, past that budget and for every segmented map, while the
///   orphan-identity cleanup's [`Marker`] is valid: `retire:bytes:g:<inode>:<version>` naming
///   the removed map, under `require_absent` and pins on the marker and the restore-fence
///   record as read. A flat map whose chunk list is too long for one obligation is written out in
///   the same batch as `seg:` records, which the obligation then names, so no length the store
///   holds keeps a flat map from being removed (#1180). The custodian's drain orphan-marks its
///   fragments in bounded batches, and grace starts at that drain — later than an inline mark,
///   never earlier (`0016:1098-1104`).
///   Before anything is sent the removal proves the obligation names every `seg:` row the
///   root's table expects and only placements the drain accepts, or refuses with
///   [`UnretirableGeneration`] and writes nothing.
///
/// With no valid marker it does what it always did: inline marks for a flat map, however many,
/// and [`ChunkMapError::SegmentedMapUnsupported`] for a segmented one.
///
/// Either way the fragment bytes are **not** reclaimed eagerly on the delete path: they are
/// left for the custodian **GC** (`crates/custodian/src/gc.rs`) to reclaim once the reader-safe
/// grace window elapses (proposal 0005, `0005:288-295`), so a concurrent reader still streaming
/// the prior object from those fragments is never torn mid-read (a GET during a DELETE completes
/// intact). Because the evidence is durable the instant the object becomes unreferenced, a crash
/// never strands the bytes forever either. This is a *real* backstop, not the pending-ledger
/// sweep: the **pending sweep** ([`sweep_pending`] / [`sweep_expired_leases`]) scans `pending:`
/// lease keys only, and a committed object's fragments carry no pending entry, so without the
/// evidence GC would see an unreferenced-but-undeadlined fragment and conservatively keep it
/// forever (`gc.rs:reconcile`) — the crash-leak this record closes (issue #364).
///
/// `orphaned_at_millis` is the caller's logical clock; GC honours the grace window relative
/// to it. On a lost CAS ([`CommitOutcome::Conflict`]) the whole batch rolls back, so no
/// orphan record or obligation is written for a delete that did not remove the object. A
/// segmented generation found retired under the removal's own read answers `Conflict` too.
///
/// `bucket` is the bucket the object is removed from, as read (ADR-0046 §4): its exact record
/// bytes are required in the same batch ([`BucketPin::require`]), counted with the rest of the
/// batch's budget, so a removal whose bucket record is gone by the commit answers `Conflict` and
/// removes nothing. `None` for a removal made in no bucket.
pub async fn unlink(
    store: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    parent: InodeId,
    name: &str,
    orphaned_at_millis: u64,
) -> Result<Option<Unlinked>> {
    let dirent_key = dirent_key(parent, name);
    let Some(dirent_bytes) = store.get(&dirent_key).await? else {
        return Ok(None);
    };
    let dirent: DirentRecord = decode(&dirent_bytes)?;
    let inode_key = inode_key(dirent.inode);
    let inode_bytes = store.get(&inode_key).await?;
    let inode = inode_bytes
        .as_ref()
        .map(|bytes| decode::<InodeRecord>(bytes))
        .transpose()?;

    let mut batch = in_bucket(bucket, WriteBatch::new())
        .require(dirent_key.clone(), dirent_bytes)
        .delete(dirent_key)
        .delete(inode_key.clone());
    batch = match inode_bytes {
        Some(bytes) => batch.require(inode_key, bytes),
        None => batch.require_absent(inode_key),
    };
    // Evidence for every fragment the removed object placed, in the SAME atomic commit that
    // unbinds it: inline marks, or one retirement obligation (above).
    if let Some(record) = &inode {
        const OPERATION: &str = "unlink";
        let id = dirent.inode;
        let retirement = retirement::judge(store, OPERATION, id, record).await?;
        let retired = retirement::retire(
            store,
            OPERATION,
            id,
            record,
            retirement,
            batch,
            orphaned_at_millis,
        )
        .await?;
        let Some(retired) = retired else {
            return Ok(Some(Unlinked {
                outcome: CommitOutcome::Conflict,
                inode,
            }));
        };
        batch = retired;
    }
    let outcome = store.commit(batch).await?;
    Ok(Some(Unlinked { outcome, inode }))
}

/// Commit a chunk map and size onto an inode at the commit point, bumping its
/// version **conditional on the prior record** (full-value compare-and-set). A
/// writer holding a stale `prior` loses with [`CommitOutcome::Conflict`];
/// exactly one concurrent writer wins.
///
/// A **segmented** `prior` is refused rather than replaced: its chunks live in `seg:`
/// records keyed by the prior generation's group, and a repair commit installs no obligation
/// to retire them. Overwriting the root with a flat map would leave those records — and the
/// fragments they name — referenced by nothing, which is the unreferenced-live-bytes failure
/// C-1 forbids. The superseding commits below retire a segmented prior through one obligation
/// while the orphan-identity marker is valid, and refuse it otherwise.
///
/// A record no store could read back is refused with [`InodeOverCeiling`] and nothing is written,
/// here and in every commit below.
pub async fn commit_chunk_map(
    store: &impl MetadataStore,
    id: InodeId,
    prior: &InodeRecord,
    chunk_map: Vec<ChunkRef>,
    size: u64,
) -> Result<CommitOutcome> {
    if prior.chunk_map.is_segmented() {
        return Err(ChunkMapError::SegmentedMapUnsupported {
            operation: "commit_chunk_map",
        }
        .into());
    }
    let next = InodeRecord {
        size,
        chunk_map: chunk_map.into(),
        state: InodeState::Committed,
        version: prior.version + 1,
        // Reconstruction/backfill re-commits the SAME content, so it PRESERVES the
        // publication metadata (ADR-0047): a repair must not move `Last-Modified` or
        // drop the content type. Only the superseding commits below set new metadata.
        ..prior.clone()
    };
    let encoded = next.encoded_for_commit(id)?;
    let key = inode_key(id);
    let batch = WriteBatch::new()
        .require(key.clone(), encode(prior))
        .put(key, encoded);
    store.commit(batch).await
}

/// Commit a new chunk map onto an inode (an object-content **overwrite**), CAS-conditional
/// on `prior`, **and** leave evidence for every fragment the *prior* chunk map placed — in the
/// *same atomic batch*. This is the overwrite counterpart of the evidence [`unlink`] writes for
/// a DELETE (issue #364, PUT-overwrite reclaim), in the same two shapes (see [`unlink`]): inline
/// `orphan:` marks while the whole batch fits one batch's budget, else — and for every
/// segmented prior — one `retire:bytes:g:<id>:<prior version>` obligation while the
/// orphan-identity [`Marker`] is valid, after proving it names every `seg:` row and only
/// placements the drain accepts ([`UnretirableGeneration`] otherwise). With no valid marker a
/// flat prior is marked inline and a segmented one refused
/// ([`ChunkMapError::SegmentedMapUnsupported`]), as before the routing existed. The superseded
/// fragments become unreferenced the instant the new map wins, so a crash *after* the CAS never
/// strands the prior object's bytes — the custodian **GC** (`crates/custodian/src/gc.rs`)
/// reclaims each once the reader-safe grace window elapses (proposal 0005, `0005:288-295`).
///
/// Reclaim is left to GC (not done eagerly) precisely so a concurrent reader still holding the
/// prior chunk map reads its fragments intact within the grace window — the same reader-safe
/// discipline that keeps a GET during a DELETE from being truncated. The prior fragments are
/// orphaned by their **placed** D-server ([`ChunkRef::fragments`]), the address GC reclaims
/// from. [`commit_chunk_map`] (used by reconstruction/backfill, which *keep* the fragments and
/// only re-place them) is deliberately left non-orphaning — only a content overwrite
/// supersedes the bytes.
///
/// A `Conflict` (a stale writer lost the CAS, or the routed batch's marker pins) rolls the
/// whole batch back, so no orphan record or obligation is ever written for an overwrite that
/// did not win.
///
/// The new record's `modified` is ordered after the prior's by [`overwrite_modified`] (#768):
/// `max(meta.modified, prior.modified + 1 ms)`. An overwrite whose `meta.modified` is `None`
/// over a prior that has a time is refused with [`UnstampedOverwrite`] — a typed error, not
/// [`CommitOutcome::Conflict`], since no retry can stamp it — and nothing is written. That
/// refusal is judged after the segmented prior is judged (refused, or proven) and before the
/// batch is built. The new record's length comes next ([`InodeOverCeiling`]).
pub async fn commit_chunk_map_superseding(
    store: &impl MetadataStore,
    id: InodeId,
    prior: &InodeRecord,
    chunk_map: Vec<ChunkRef>,
    size: u64,
    orphaned_at_millis: u64,
    meta: &ObjectMeta,
) -> Result<CommitOutcome> {
    const OPERATION: &str = "commit_chunk_map_superseding";
    let retirement = retirement::judge(store, OPERATION, id, prior).await?;
    let modified = overwrite_modified(id, prior.modified, meta.modified)?;
    let next = InodeRecord {
        size,
        chunk_map: chunk_map.into(),
        state: InodeState::Committed,
        version: prior.version + 1,
        // A content **overwrite** is a fresh publication (ADR-0047), so it stamps the new
        // object metadata (digest / content type / publication time) rather than carrying
        // the prior version's forward — the time ordered after the prior's (#768).
        etag: meta.etag.clone(),
        content_type: meta.content_type.clone(),
        modified,
    };
    let encoded = next.encoded_for_commit(id)?;
    let key = inode_key(id);
    let batch = WriteBatch::new()
        .require(key.clone(), encode(prior))
        .put(key, encoded);
    let retired = retirement::retire(
        store,
        OPERATION,
        id,
        prior,
        retirement,
        batch,
        orphaned_at_millis,
    )
    .await?;
    match retired {
        Some(batch) => store.commit(batch).await,
        None => Ok(CommitOutcome::Conflict),
    }
}

/// How far a superseded generation's `modified` may lead the publishing clock before
/// [`overwrite_modified`] logs a warning: one day. It **only triggers the log** — the
/// committed value is the same either way (no cap, no correction, #768). A lead this large
/// is not skew between synced hosts (#902) but a clock that was badly wrong when it stamped
/// the prior, and the warning names both readings so an operator can find that clock.
const MODIFIED_LEAD_WARN_MILLIS: u64 = 24 * 60 * 60 * 1_000;

/// An **overwrite** that carries no `modified` over a version that has one, refused by
/// [`overwrite_modified`] before anything is written (#768).
///
/// Committing it would leave the file with no stored time, so the next stamped overwrite
/// would have nothing to order against and the stored order would reset. Carrying the
/// prior's time into it, or inventing one, would put a time on content its publisher never
/// stamped, so refusing is the only answer that invents nothing. It is a typed error rather
/// than [`CommitOutcome::Conflict`] because a conflict is the *retry* answer, and no retry
/// stamps a publication: its publisher must. Both gateway PUT paths always stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnstampedOverwrite {
    /// The inode of the file the refused overwrite targeted.
    pub inode: InodeId,
    /// The `modified` (epoch millis) of the version the overwrite would have replaced.
    pub prior_modified: u64,
}

impl fmt::Display for UnstampedOverwrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "refused an overwrite of inode {} that carries no modified time over a version \
             stamped at {} ms: nothing was written; a publication over a stamped version must \
             carry its own time",
            self.inode, self.prior_modified
        )
    }
}

impl std::error::Error for UnstampedOverwrite {}

/// The `modified` an **overwrite** of `inode` commits (#768), from the superseded version's
/// stamp (`prior`) and the publisher's (`published`). Across overwrites that each record a
/// time, a file's stored `modified` **strictly increases**:
///
/// - both set → `max(published, prior + 1 ms)`, however far ahead `prior` is. The `+ 1`
///   saturates, so a prior at or near `u64::MAX` (decodable, ADR-0045) commits `u64::MAX`,
///   never a wrapped value.
/// - `prior` unset (a legacy record, ADR-0047) → `published`, set or not.
/// - `published` unset over a set `prior` → refused with [`UnstampedOverwrite`]; the caller
///   writes nothing. Committing it would leave the next stamped overwrite nothing to order
///   against, and carrying the prior's time into it or inventing one would put a time on
///   content its publisher never stamped (the S3 gateway refuses to invent times for the
///   same reason: sync tools compare `LastModified` to decide whether to transfer).
///
/// **No cap and no automatic correction.** A prior stamped by a badly wrong clock is still
/// ordered after, because no data must be lost inadvertently to time drift: a backwards step
/// can make a mirror that copies only newer files skip the new content. When `prior` leads
/// `published` by more than `MODIFIED_LEAD_WARN_MILLIS` (a day) the overwrite also logs a
/// warning naming both readings and the lead, so an operator can find the clock that was
/// wrong. The committed value is the same; correcting a stored time is an explicit operator
/// action, not this function's.
///
/// **What S3 shows.** The stored time steps in milliseconds, but the S3 surface shows the
/// earlier of it and the serving gateway's clock, in whole seconds (`wyrd-gateway-s3`'s
/// `shown_modified`), for the `Last-Modified` header, a listing's `<LastModified>` and the
/// `If-Modified-Since` / `If-Unmodified-Since` checks, so never later than the response's
/// `Date` (RFC 9110 §8.8.2.1). An overwrite inside the same second as the time it replaced
/// can show the same one, and which gateway answers can move the shown time by the clock
/// skew between gateways, which #902's clock sync keeps at milliseconds; a client that must
/// see every change compares `ETag`, the content-identity token. A stored time in the future
/// (left by a badly wrong clock) is shown as the serving gateway's current time, which moves
/// forward with each request: until real time passes it, mirrors re-copy the file on each
/// pass and `If-Unmodified-Since` with an earlier shown time fails. A mirror that has only
/// been shown such times misses no change. The exception is a mirror that already holds a
/// time later than real time, copied while a gateway showed the future stored time (a
/// gateway without this rule, or one whose own clock was that far ahead): it sees each later
/// overwrite at an earlier time than its copy and, if it copies only newer files, skips them
/// until an overwrite lands after real time has passed the time it holds. No shown time can
/// fix that without being later than `Date`, so such a mirror is re-synced by `ETag` or with
/// a full copy.
///
/// **Clock.** This reads no clock. `published` is the publishing gateway's wall-clock reading
/// (its `now_millis`, the clock that owns the publication-time lifecycle) and `prior` was
/// written by the same kind of clock; this only orders one against the other (ADR-0009).
/// `prior` is the version the commit supersedes: both callers CAS on its exact bytes.
///
/// **Who must call it.** Every path that publishes content over a prior generation: today
/// [`commit_chunk_map_superseding`] and [`commit_chunk_map_superseding_leased`], so both
/// gateway PUT paths. The multipart Complete flip (#658) publishes through its own committer
/// (proposal 0016 rules out reusing the leased one), so it does not inherit this: it must
/// stamp its publication and call this explicitly, or its overwrites of stamped files fail.
/// Repair commits ([`commit_chunk_map`], reconstruction, backfill, rebalance) re-commit the
/// same content and keep preserving `modified` unchanged.
pub fn overwrite_modified(
    inode: InodeId,
    prior: Option<u64>,
    published: Option<u64>,
) -> std::result::Result<Option<u64>, UnstampedOverwrite> {
    let Some(prior) = prior else {
        return Ok(published);
    };
    let Some(published) = published else {
        return Err(UnstampedOverwrite {
            inode,
            prior_modified: prior,
        });
    };
    let lead = prior.saturating_sub(published);
    if lead > MODIFIED_LEAD_WARN_MILLIS {
        tracing::warn!(
            target: "wyrd.metadata.modified",
            inode,
            prior,
            published,
            lead_millis = lead,
            "an overwrite's superseded modified time is more than a day ahead of the \
             publishing clock: the clock that stamped it was badly wrong; the overwrite is \
             still ordered after it (no automatic correction), so the stored time stays ahead \
             until real time passes it or an operator corrects it",
        );
    }
    Ok(ordered_modified(Some(prior), Some(published)))
}

/// The time an overwrite that **committed** over a version stamped `prior` has stored, from its
/// publisher's `published`: the rule of [`overwrite_modified`], which commits by it, without
/// that function's refusal and warning. It is for the caller that must report the stored time of
/// its own commit (an S3 CopyObject answers `LastModified`, #766): given the `prior` the commit
/// required and the time it proposed, this is what the commit stored, with no read after it that
/// could show a later writer's object, and no second warning for a prior far ahead.
///
/// It judges nothing. An unstamped overwrite of a stamped version never commits
/// ([`UnstampedOverwrite`]), so its `None` here is a time no record holds.
pub fn ordered_modified(prior: Option<u64>, published: Option<u64>) -> Option<u64> {
    match (prior, published) {
        (Some(prior), Some(published)) => Some(published.max(prior.saturating_add(1))),
        (_, published) => published,
    }
}

/// Like [`commit_chunk_map_superseding`], but the overwrite CAS lands only if every chunk in
/// `pending_chunks` still holds a **live, unexpired** `pending:<id>` lease at `now_millis`,
/// enforced **atomically** with the inode CAS and the prior fragments' orphaning (issue #490).
/// This is phase 3 of a **streaming overwrite**: the new version's chunks are protected from
/// the custodian GC only by their pending leases until this commit publishes them, so a commit
/// that outran a lease (a stall past the TTL after the last chunk, or between
/// `stream_write_data` returning and the caller driving this commit) must fail closed rather
/// than publish an object over bytes the GC may reclaim.
///
/// The per-chunk `require(pending_key, read-back-value)` preconditions ride in the **same**
/// [`WriteBatch`] as the CAS and the prior's evidence ([`live_lease_guards`]), so a sweep
/// that reclaims a lease between the read-back and the commit yields [`CommitOutcome::Conflict`]
/// — never a publish, and never a stranded orphan record or obligation — and an already-absent
/// or already-lapsed lease refuses up front with the same `Conflict`.
/// [`commit_chunk_map_superseding`] is this with no leases to guard, and its doc states the two
/// shapes the prior's evidence takes. The guards count toward the batch budget that chooses
/// between them: one `require` per new chunk can tip a prior whose marks alone would fit. They
/// count toward the routed batch's budget too: the obligation adds four entries (the marker and
/// fence pins, its `require_absent` and its put), and two for each `seg:` record of a prior's
/// chunk list too long for it. A plan whose guards leave less room than that is refused with
/// [`UnretirableGeneration`] ([`Unretirable::OverBudget`]) and nothing is written — never sent as
/// a batch past `MAX_BATCH_OPS`.
///
/// **Shape first, lease second.** A segmented `prior` is judged *before* the leases are
/// read — refused with [`ChunkMapError::SegmentedMapUnsupported`] when no valid marker is
/// found, or with [`UnretirableGeneration`] when it is damaged — so the caller gets that
/// typed refusal at every lease state. Checking the lease first would report an unresolvable
/// shape as [`CommitOutcome::Conflict`] whenever the lease had also lapsed — and a `Conflict`
/// is the *retry* answer (a racing writer won; re-read and try again), so a caller obeying it
/// would spin against a shape no retry can fix, instead of failing closed for that object. A
/// flat prior's placements are proven only once the batch, guards included, is known to need
/// the obligation, so a lapsed lease over a damaged flat prior answers `Conflict` first, and
/// the typed refusal once its leases are live.
///
/// **The stamp and the length, between the two.** The new record's `modified` is ordered after
/// the prior's by [`overwrite_modified`] (#768): `max(meta.modified, prior.modified + 1 ms)`. An
/// overwrite whose `meta.modified` is `None` over a prior that has a time is refused with
/// [`UnstampedOverwrite`] and nothing is written. So is one whose new record no store could read
/// back, with [`InodeOverCeiling`]. Both are judged after the shape and before the leases, for
/// the same reason as the shape: each is a typed refusal no retry can fix, so it must not be
/// reported as the `Conflict` a lapsed lease answers with.
///
/// **The bucket.** `bucket` is the bucket the object is overwritten in, as read (ADR-0046 §4):
/// its exact record bytes are required in the same batch ([`BucketPin::require`]), counted with
/// the lease guards toward the batch budget, so an overwrite whose bucket record is gone by the
/// commit answers `Conflict` and writes nothing — no new chunk map, no grace record, no
/// obligation. `None` for an overwrite made in no bucket.
#[allow(clippy::too_many_arguments)]
pub async fn commit_chunk_map_superseding_leased(
    store: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    id: InodeId,
    prior: &InodeRecord,
    chunk_map: Vec<ChunkRef>,
    size: u64,
    orphaned_at_millis: u64,
    pending_chunks: &[ChunkId],
    now_millis: u64,
    meta: &ObjectMeta,
) -> Result<CommitOutcome> {
    let prepared = superseding_leased_batch(
        store,
        in_bucket(bucket, WriteBatch::new()),
        id,
        prior,
        chunk_map,
        size,
        orphaned_at_millis,
        pending_chunks,
        now_millis,
        meta,
    )
    .await?;
    match prepared {
        Some(batch) => store.commit(batch).await,
        None => Ok(CommitOutcome::Conflict),
    }
}

/// [`commit_chunk_map_superseding_leased`] for an object found by **name**: the same commit,
/// with `name`'s dirent required as it was read ([`NamePin::require`]) in the same batch, so
/// the overwrite lands only while the name still binds the id it replaces (#1246). The CAS on
/// `prior` alone cannot hold that: a name deleted and its id issued to another object between
/// the lookup and this commit leaves `prior` read from the other object, and the overwrite
/// would publish over it. The pin counts toward the batch budget like the lease guards.
///
/// **A refusal is the name's only while the name binds `prior`.** The typed refusals
/// [`commit_chunk_map_superseding_leased`] documents ([`UnretirableGeneration`],
/// [`ChunkMapError::SegmentedMapUnsupported`], [`UnstampedOverwrite`], [`InodeOverCeiling`]),
/// and any error met while the batch is built, are judged on `prior` before anything is committed, and `prior` was read
/// by id. So such an error is reported only once the name's dirent and `prior` are shown to hold
/// together, at one instant ([`NamePin::still_binds`]). If either has moved, the error was about an object the name
/// no longer binds, and the commit could only have lost its pins: it answers that `Conflict`,
/// with nothing written, and the caller's retry reads the name again. If that check fails, its
/// own error is returned, never the refusal it could not confirm. An error from the commit
/// itself is passed on as it is, since it may be an unknown result, never a `Conflict`.
#[allow(clippy::too_many_arguments)]
pub async fn commit_named_chunk_map_superseding_leased(
    store: &impl MetadataStore,
    bucket: Option<&BucketPin>,
    name: &NamePin,
    prior: &InodeRecord,
    chunk_map: Vec<ChunkRef>,
    size: u64,
    orphaned_at_millis: u64,
    pending_chunks: &[ChunkId],
    now_millis: u64,
    meta: &ObjectMeta,
) -> Result<CommitOutcome> {
    let prepared = superseding_leased_batch(
        store,
        name.require(in_bucket(bucket, WriteBatch::new())),
        name.inode(),
        prior,
        chunk_map,
        size,
        orphaned_at_millis,
        pending_chunks,
        now_millis,
        meta,
    )
    .await;
    match prepared {
        Ok(Some(batch)) => store.commit(batch).await,
        Ok(None) => Ok(CommitOutcome::Conflict),
        // A check that fails reports itself (`?`), never the refusal it could not confirm.
        Err(refusal) => {
            if name.still_binds(store, &encode(prior)).await? {
                Err(refusal)
            } else {
                Ok(CommitOutcome::Conflict)
            }
        }
    }
}

/// Everything a leased overwrite does before its commit, shared by the overwrite by id and by
/// name: judge `prior`, stamp the new record and weigh it, read the lease guards and route
/// `prior`'s evidence, and build the one batch from `pins`, the batch carrying the caller's own
/// preconditions (the bucket's, and the name's for a named overwrite). `None` when the commit
/// is already lost (a lapsed lease, or a prior the retirement found moved), so the caller
/// answers `Conflict`. Nothing here writes.
#[allow(clippy::too_many_arguments)]
async fn superseding_leased_batch(
    store: &impl MetadataStore,
    pins: WriteBatch,
    id: InodeId,
    prior: &InodeRecord,
    chunk_map: Vec<ChunkRef>,
    size: u64,
    orphaned_at_millis: u64,
    pending_chunks: &[ChunkId],
    now_millis: u64,
    meta: &ObjectMeta,
) -> Result<Option<WriteBatch>> {
    const OPERATION: &str = "commit_chunk_map_superseding_leased";
    let retirement = retirement::judge(store, OPERATION, id, prior).await?;
    let modified = overwrite_modified(id, prior.modified, meta.modified)?;
    let next = InodeRecord {
        size,
        chunk_map: chunk_map.into(),
        state: InodeState::Committed,
        version: prior.version + 1,
        // A content **overwrite** is a fresh publication (ADR-0047): stamp the new object
        // metadata rather than carrying the prior version's forward — the time ordered
        // after the prior's (#768).
        etag: meta.etag.clone(),
        content_type: meta.content_type.clone(),
        modified,
    };
    let encoded = next.encoded_for_commit(id)?;
    let Some(guards) = live_lease_guards(store, pending_chunks, now_millis).await? else {
        return Ok(None);
    };
    let key = inode_key(id);
    let mut batch = pins.require(key.clone(), encode(prior)).put(key, encoded);
    for (pk, pv) in guards {
        batch = batch.require(pk, pv);
    }
    retirement::retire(
        store,
        OPERATION,
        id,
        prior,
        retirement,
        batch,
        orphaned_at_millis,
    )
    .await
}

/// `batch` with `bucket`'s existence precondition when the commit is made in a bucket
/// ([`BucketPin::require`]), and as it is when it is not.
fn in_bucket(bucket: Option<&BucketPin>, batch: WriteBatch) -> WriteBatch {
    match bucket {
        Some(bucket) => bucket.require(batch),
        None => batch,
    }
}

/// Parse the inode id out of an `inode:<id>` key (the inverse of [`inode_key`]).
fn parse_inode_key(key: &[u8]) -> Option<InodeId> {
    std::str::from_utf8(key)
        .ok()?
        .strip_prefix("inode:")?
        .parse()
        .ok()
}

/// The `action` of an [`attribute_unaccounted_inode_row`] event for a row whose **value**
/// does not decode into an [`InodeRecord`] at all, or is too large for the store to return.
const UNDECODABLE_INODE_RECORD: &str = "undecodable-inode-record";
/// The `action` for a row whose value decodes into a **segmented** root — a shape this walk
/// has no resolver for, so it can account for the record's id but for nothing inside it
/// (the [`ChunkMapError::SegmentedMapUnsupported`] this walk used to *refuse* over).
///
/// It has none *and needs none*: with the chunk mark gone this walk derives nothing from any
/// record's map, so reaching for [`resolve_chunk_map`] here would spend a store round trip
/// per segmented record at startup to produce a value nobody reads — the exact shape issue
/// #652 removes. The record is named instead, which is what the walk owes it.
const UNRESOLVED_SEGMENTED_ROOT: &str = "unresolved-segmented-inode-root";
/// The `action` for a row under the `inode:` prefix whose **key** is not an `inode:<id>`
/// key, so it names no id [`high_water_marks`] could recover.
const UNPARSABLE_INODE_KEY: &str = "unparsable-inode-key";

/// Attribute a row of the `inode:` namespace that startup recovery could not fully account
/// for, on the durability plane's audit seam (ADR-0011/ADR-0012): a counter the
/// `tracing`→OTel bridge aggregates plus an event naming the offending key. Same split
/// between metric event and audit event as the read path's fault reporter
/// (`crates/core/src/read.rs:212-240`).
///
/// This is the other half of containment. [`high_water_marks`] does not stop on such a row —
/// stopping costs every *healthy* object its availability — but "does not stop" must never
/// mean "silently skipped": the row is named, so an operator holds an explicit repair
/// obligation (`docs/principles.md` §5 C-1; the same shape the custodian's GC walk gives the
/// same namespace through `ReferenceSet::unresolvable`, `crates/custodian/src/gc.rs:378-382`).
///
/// Emitted **at most once per row**, and deliberately: records are repaired one at a time, so
/// a summary count would say a store is damaged without saying which key to look at, while a
/// row named twice would inflate the counter beside it and hand an operator two repair
/// obligations for one stored row. [`high_water_marks`] therefore stops at a row's *first*
/// unaccountable fact — a key that names no id makes its value moot, since nothing in that
/// value could raise the mark. The counter beside the event is the aggregate view, and it
/// counts **rows**.
///
/// The key is rendered with [`slice::escape_ascii`], never `String::from_utf8_lossy`: lossy
/// rendering collapses every invalid byte to one replacement character, so two distinct
/// damaged keys can print identically — and a repair obligation an operator cannot resolve
/// to a single row is not one. Escaping is injective, so the event names exactly one row.
fn attribute_unaccounted_inode_row(action: &str, key: &[u8], detail: impl std::fmt::Display) {
    tracing::warn!(
        monotonic_counter.recovery_unaccounted_inode_row = 1_u64,
        action
    );
    tracing::warn!(
        target: "wyrd.metadata.recovery.audit",
        action,
        key = %key.escape_ascii(),
        detail = %detail,
        "startup recovery could not account for a row of the `inode:` namespace: it is \
         attributed here and the walk continues, so one damaged record does not cost every \
         healthy object its availability",
    );
}

/// The high-water mark of the persisted **inode allocator** over the stored metadata: the
/// largest inode id the `inode:` namespace still names.
///
/// A gateway allocates inode ids from the shared, persisted `meta:next_inode` counter
/// ([`crate::inode_alloc::allocate`]). On a restart over a **non-empty** store — or an in-place
/// upgrade from a store an older single-process gateway wrote with no such counter — the
/// counter should resume *above* everything already on disk. The allocator no longer depends
/// on that for safety: it never hands out an id whose `inode:` record exists, whatever the
/// counter says (#1247). The seed saves it the walk past those ids. This walk supplies the
/// mark so `Gateway::recover` can seed the counter ([`crate::inode_alloc::seed_floor`]). An
/// empty store yields `0` and allocation starts at 1, unchanged.
///
/// **It reads `inode:` in bounded pages** ([`INODE_WALK_PAGE`] rows, each checked by
/// [`paging::checked_page`]), never one `scan`, which past the store's cap answers
/// `ScanCapExceeded` and kept a gateway over a merely large store from starting (#1248). The
/// mark is the largest id named on **any** page, not the last key read: pages arrive in byte
/// order, where `inode:9` sorts after `inode:12`. Paging takes no snapshot (`scan_page` clause
/// 4), so a record another gateway creates behind the cursor can be missed and the mark land
/// below a live id. That is harmless: the mark is a starting point, not a safety property. The
/// allocator skips every id whose `inode:` record exists ([`crate::inode_alloc::allocate`],
/// #1247), and the seed never lowers a readable counter.
///
/// **It is total over the content it walks: no arrangement of stored records makes it
/// refuse** (issue #652). `Gateway::recover` runs it *before the gateway serves anything*,
/// so an `Err` here is not one damaged object's failure — it costs **every healthy object**
/// its availability, and nothing but manual repair leaves that state (`docs/principles.md`
/// §5 C-1). Hence:
///
/// * The mark comes from each row's **key**, read *before* the value beside it is looked at,
///   so a record this walk cannot read **still contributes its own floor**. The two legal
///   answers for an unreadable record are *fail closed for that record* or *contribute its
///   true floor* — never a quiet zero, which is the one answer an allocator would trust and
///   act on.
/// * A value this walk cannot account for is **attributed**
///   ([`attribute_unaccounted_inode_row`], above) and the walk **continues**, instead of
///   `?`-propagating: bytes that do not decode at all, a value the store refuses as too large
///   to read ([`wyrd_traits::ValueCeilingExceeded`]), and a structurally valid **segmented**
///   root, which this walk has no resolver for. #648 enforces the segmented root's structural
///   invariants at decode (ADR-0045), which widens the set of values that can fail the
///   decode, so the hazard is live rather than latent. This is the containment this same
///   `inode:` namespace already gets from the custodian's GC walk
///   (`crates/custodian/src/gc.rs:378-382`), for the reason its module doc gives at
///   `gc.rs:22-31`: "the one object's fault is contained: it is attributed, and the walk —
///   and every other object's protection — continues".
/// * A fault that is **not** a record's own — reading a page failing — still propagates
///   (`?`). A walk that cannot read the metadata store has no mark at all, and containing
///   that as "one record is unreadable" would be the wrong answer for every record in it
///   (the split `gc.rs:355-359` already draws). So does a page that breaks `scan_page`'s
///   contract, before any of its rows is read: the walk only moves forward, a page at a time.
///
/// A store that holds `inode:<u64::MAX>` names an id with **no successor**, so the floor the
/// caller derives (`mark + 1`) saturates at `u64::MAX`. The mark has always come from the key
/// ([`parse_inode_key`]), so a decodable record at that key reaches the same state. That stray
/// record does not close the store for new objects (maintainer decision on #687, 2026-12-17):
/// the seed reads a floor of `u64::MAX` as naming no id to resume from, and the allocator never
/// hands out `u64::MAX`. A counter at `u64::MAX` sends it back to id 1, where it hands out the
/// first free id ([`crate::inode_alloc::NO_SUCCESSOR`]; #1247).
///
/// **There is no chunk-id mark, deliberately — it is not to be restored, re-derived or
/// wired** (issue #652). This function used to return one beside the inode mark, and
/// `Gateway::recover` bound it to a discarded, unused name. Both halves were written by the
/// *same* commit, `fdd34f1` (#487, 2026-07-08): before it, `mint_chunk_id` was a plain
/// counter from 0 and `recover` genuinely consumed the floor; after it, chunk ids are
/// `(epoch << 64) | seq` over a per-gateway random epoch whose top bit is set, so every
/// minted id is ≥ 2^127, two processes draw disjoint ranges with no shared counter, and the
/// sequence is seeded from nothing (`crates/server/src/lib.rs`, `ChunkIds`, ADR-0019).
/// The CLI `put` paths never needed it either: they mint through that same `ChunkIds` (#1245).
/// Nothing in the tree mints into the `< 2^64` space
/// the old mark recovered, so there is no consumer to wire it to — and a number nobody reads
/// is not a safety property. Removing it also removes the two further complete scans
/// (`pending:`, `orphan:`) whose only product was that discarded value, and with them the
/// last reason for this walk to resolve any record's chunk map at all.
pub async fn high_water_marks(store: &impl MetadataStore) -> Result<InodeId> {
    let mut max_inode: InodeId = 0;
    // The rows of the page in hand, and `Some(after)` while there is a page left to ask for.
    let (mut rows, mut cursor) = (Vec::new().into_iter(), Some(None));
    loop {
        let Some((key, value)) = rows.next() else {
            let Some(after) = cursor.take() else {
                break;
            };
            let (page, next) = paging::checked_page(
                store,
                b"inode:",
                "startup recovery's inode walk",
                after.as_deref(),
                INODE_WALK_PAGE,
            )
            .await?;
            // `checked_page` held `next` to `None` or this page's last key, so the walk
            // resumes strictly past every row it was handed, and an empty page ends it.
            (rows, cursor) = (page.into_iter(), next.map(Some));
            continue;
        };
        // The KEY first and unconditionally: the mark must never depend on anything this
        // walk might fail to read out of the value beside it.
        let Some(id) = parse_inode_key(&key) else {
            // A row under this prefix that is not `inode:<id>` names no id the allocator
            // can mint ([`inode_key`] is the sole writer of the prefix and ids are `u64`),
            // so skipping it cannot put the mark below a live id — but it is still a row
            // this walk cannot account for, so it is named rather than dropped in silence.
            //
            // Named ONCE, then the row is done: whatever its value holds, no id inside it
            // could raise the mark, so reading it further could only add a second event and
            // a second counter tick for one stored row — one repair obligation per row.
            attribute_unaccounted_inode_row(
                UNPARSABLE_INODE_KEY,
                &key,
                "not an `inode:<id>` key, so it names no recoverable id",
            );
            continue;
        };
        max_inode = max_inode.max(id);
        // The VALUE is read ONLY to attribute what this walk cannot account for — never to
        // derive the mark. Startup is the one pass that sees every record, so a record no
        // reader can decode, and one whose chunk map this build has no resolver for, are
        // both named here instead of surfacing later as one object's unexplained failure.
        // Failing on either, as this walk used to, is what let one record stop the gateway.
        let value = match value {
            StoredValue::Read(value) => value,
            // Too large for the store to return: no reader can decode it either.
            StoredValue::Refused(refused) => {
                attribute_unaccounted_inode_row(UNDECODABLE_INODE_RECORD, &key, refused);
                continue;
            }
        };
        match decode::<InodeRecord>(&value) {
            Ok(record) if record.chunk_map.as_flat().is_none() => attribute_unaccounted_inode_row(
                UNRESOLVED_SEGMENTED_ROOT,
                &key,
                ChunkMapError::SegmentedMapUnsupported {
                    operation: "high_water_marks",
                },
            ),
            Ok(_) => {}
            Err(fault) => attribute_unaccounted_inode_row(UNDECODABLE_INODE_RECORD, &key, fault),
        }
    }
    Ok(max_inode)
}

/// The most `inode:` rows one page of [`high_water_marks`]' walk asks for: 1,024 round trips
/// at [`SCAN_CAP`](wyrd_traits::SCAN_CAP). A store with a lower cap clamps the page to it.
const INODE_WALK_PAGE: usize = 1024;
