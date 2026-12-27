use super::*;
use wyrd_traits::{BoxError, GET_MANY_CAP};

/// The expiry of a **revoked** lease: the terminal value the custodian GC gives a `pending:` entry
/// before it may delete any of its chunk's bytes (`custodian::gc`, `revoke_expired_leases`). This is
/// the one definition of "revoked", for the GC that writes it and for the sweep that must leave it
/// alone (`write::sweep_expired_leases`).
///
/// Zero, because a lease is live only while its expiry is past the reader's clock
/// ([`renew_pending`] and the leased commits refuse at `expiry <= now`), and no clock reads less
/// than zero — not even the CLI's fixed one, which reads zero. So no writer, however far its clock
/// is behind the GC pass's, reads a revoked entry as a lease it may pin or renew.
///
/// Until the chunk's last fragment is gone, a revoked entry may be the only record naming what is
/// left of it. So nothing that sweeps the `pending:` namespace may take one for an ordinary lease
/// that expired long ago: GC, which can see the fragments, removes it. (A writer's release of its
/// own leases, [`sweep_pending`], is no such sweep: it follows a commit that published the chunk, so
/// the object names the fragments.) The entry keeps an ordinary lease's shape, so a custodian of an
/// earlier build reclaims under it as under any expired one.
pub const REVOKED_EXPIRY_MILLIS: u64 = 0;

/// A pending-chunk ledger entry: a lease on a provisionally-written chunk id.
///
/// The same value shape serves two key spaces (proposal 0016, `:442-457`): an **ordinary**
/// streaming-write lease under `pending:<chunk-id>`, carrying neither ownership field, and an
/// **owned** multipart staging entry under `sidx:<upload-id>:<part-number>:<chunk-id>`, carrying
/// both — the owning upload id and the chunk's planned placement. Both or neither is the only
/// valid shape, refused at decode otherwise ([`crate::multipart::RecordError::TornOwnedEntry`],
/// the cross-field rule [`InodeRecord`]'s wire applies to its own record); **which** of the two a
/// value may be is decided against its key, by one decode entry point per namespace —
/// [`decode_pending_entry`] here, [`crate::multipart::decode_owned_entry`] for `sidx:`. The
/// validated owned view, and the checked way to mint one, is [`crate::multipart::OwnedEntry`].
///
/// The write side mirrors the decode, as [`InodeRecord::checked_for_publication`] does for its
/// record: the fields are public, so a caller *can* hand [`put_pending`] or [`renew_pending`] a
/// torn or owned value, and storing it would leave under `pending:` bytes every reader of that
/// namespace refuses. Both writers therefore apply the same rule as [`decode_pending_entry`]
/// ([`Self::checked_ordinary_lease`]) and refuse such a value before touching the store.
///
/// # Serialization identity, and the CAS shape it protects
///
/// `skip_serializing_if` on both fields is load-bearing, as it is for [`InodeRecord`]'s optional
/// trio — but this record rides the **other** of the two CAS shapes in this module, and 0016's
/// account of it (`0016:475-485`, "compare the *re-encoded* prior entry") does not match the
/// code. [`renew_pending`] preconditions on the **raw bytes it read** and puts the entry **its
/// caller handed it**, freshly encoded (`require(key, current)` + `put(key, encode(entry))`), and
/// the lease guards pin those same raw bytes. So an encoder that spelled an absent field
/// `"owner":null` would not wedge those CASes on a permanent `Conflict`, as it would an `inode:`
/// CAS on `require(key, encode(prior))`: the CAS would *win*, and the renewal would durably rewrite
/// every legacy entry's shape with no error anywhere. Omitting `None` is what keeps a both-absent
/// entry's encoding byte-identical to what every earlier build wrote, so a renewal changes only the
/// lease it came to extend.
///
/// The wire stays **open**, as [`InodeRecordWire`] is and as this record's derive always was: the
/// `pending:` namespace has a stored corpus and live readers across a mixed-version fleet, so
/// making an unknown field fatal here is a format change of its own. The owned shape, which has no
/// corpus yet, is decoded closed by the `sidx:` entry point.
///
/// Not `Copy`: `owner` is a [`crate::multipart::UploadId`], a `String` newtype.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "PendingEntryWire")]
pub struct PendingEntry {
    /// When the lease expires (logical milliseconds): from then on the custodian GC may revoke it
    /// and reclaim the chunk, and an expiry sweep may delete the entry. One value is not an expiry
    /// a sweep may act on: [`REVOKED_EXPIRY_MILLIS`] says GC has revoked the lease, and a sweep
    /// then leaves the entry to GC.
    pub lease_expiry_millis: u64,
    /// The owning upload session — `Some(..)` only on an owned `sidx:` entry (`0016:442-457`).
    /// A validated token, so a malformed owner is a decode error rather than an id no
    /// per-session `sidx:<upload-id>:` range could be derived from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<crate::multipart::UploadId>,
    /// The chunk's planned EC placement, written at intent time so a record-only reaper can
    /// compute its `orphan:<dserver>:<chunk>:<index>` keys (`0016:459-473`) — `Some(..)` only on
    /// an owned `sidx:` entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged: Option<crate::multipart::StagedPlacement>,
}

/// The wire shape of [`PendingEntry`] — identical field-for-field, so every record ever written
/// still decodes (both new fields default to absent); it exists to give the decode a place to
/// refuse a torn value before the value exists, as [`InodeRecordWire`] does for its record.
///
/// Absence is the **only** spelling of an absent ownership field. `Option<T>`'s own
/// `Deserialize` would also read an explicit `"owner":null` / `"staged":null` as `None`, and the
/// encoder (`skip_serializing_if`) can never emit that spelling back — so a lease stored with a
/// `null` would decode, pass every rule, and be rewritten field-for-field by the next
/// [`renew_pending`], which preconditions on the raw bytes it read and puts a fresh encoding:
/// the CAS wins and the stored shape changes with no error anywhere (PR #793 review). Requiring
/// a value when the key is present makes the accepted set exactly the encoder's image, the same
/// closure `de_content_type` gives the session record's one optional field.
#[derive(Deserialize)]
struct PendingEntryWire {
    lease_expiry_millis: u64,
    #[serde(default, deserialize_with = "de_present_ownership")]
    owner: Option<crate::multipart::UploadId>,
    #[serde(default, deserialize_with = "de_present_ownership")]
    staged: Option<crate::multipart::StagedPlacement>,
}

/// Read a **present** ownership field of [`PendingEntryWire`] as a value, never as `null`.
///
/// It never returns `None`: serde calls it only for a key that is present, and absence is the
/// `#[serde(default)]` beside it. The `Option` in the signature is the field's type, not a
/// second absence channel — `de_content_type`'s shape, for the same reason.
fn de_present_ownership<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some).map_err(|err| {
        DeError::custom(format!(
            "{err} (an absent ownership field is spelled by omitting it, never as null)"
        ))
    })
}

impl TryFrom<PendingEntryWire> for PendingEntry {
    type Error = crate::multipart::RecordError;

    fn try_from(wire: PendingEntryWire) -> std::result::Result<Self, Self::Error> {
        crate::multipart::checked_ownership_pairing(wire.owner.is_some(), wire.staged.is_some())?;
        Ok(Self {
            lease_expiry_millis: wire.lease_expiry_millis,
            owner: wire.owner,
            staged: wire.staged,
        })
    }
}

impl PendingEntry {
    /// The `pending:` namespace's shape rule, in one place: an entry under `pending:` is an
    /// **ordinary** lease, carrying neither ownership field. Both directions apply it —
    /// [`decode_pending_entry`] to what it reads, [`put_pending`] and [`renew_pending`] to what
    /// they are asked to store — so no value one side refuses can pass the other.
    ///
    /// The pairing rule runs first, so a torn value is refused as torn
    /// ([`crate::multipart::RecordError::TornOwnedEntry`]) wherever it is met, and only a value
    /// carrying **both** fields reaches the namespace check — which, after the pairing, is the
    /// presence of an `owner`.
    fn checked_ordinary_lease(&self) -> std::result::Result<(), crate::multipart::RecordError> {
        crate::multipart::checked_ownership_pairing(self.owner.is_some(), self.staged.is_some())?;
        if self.owner.is_some() {
            return Err(
                crate::multipart::RecordError::PendingEntryNamespaceMismatch {
                    namespace: "pending:",
                    shape: crate::multipart::OWNED_SHAPE,
                },
            );
        }
        Ok(())
    }
}

/// Decode a `pending:<chunk-id>` value — the `pending:` namespace's **one** decode entry point,
/// through which every reader of that namespace goes ([`renew_pending`], [`live_lease_guards`],
/// `write::sweep_expired_leases`, the custodian GC's expired-lease scan).
///
/// It accepts only an **ordinary** lease. A torn value is refused by the record's own decode, and
/// an owned staging entry — both ownership fields present, a `sidx:` value filed under the wrong
/// key — is refused here, as
/// [`PendingEntryNamespaceMismatch`](crate::multipart::RecordError::PendingEntryNamespaceMismatch):
/// read as an ordinary lease it would be renewed with its ownership erased ([`renew_pending`]
/// puts its caller's entry) or reclaimed by an expiry sweep that believes it holds an abandoned
/// write. The store-wide [`decode`] of a `PendingEntry` still reads either valid shape; it cannot
/// see which namespace a value came from, which is why this entry point exists.
pub fn decode_pending_entry(
    value: &[u8],
) -> std::result::Result<PendingEntry, crate::multipart::RecordError> {
    let wire: PendingEntryWire =
        decode(value).map_err(|err| crate::multipart::RecordError::MalformedRecordValue {
            namespace: "pending:",
            detail: err.to_string(),
        })?;
    let entry = PendingEntry::try_from(wire)?;
    entry.checked_ordinary_lease()?;
    Ok(entry)
}

/// Write a pending-chunk ledger entry (the Intent phase of the write protocol).
///
/// Errors (before touching the store) on an entry that is not an ordinary lease — a torn value
/// or an owned `sidx:` entry — which every `pending:` reader would refuse
/// ([`PendingEntry::checked_ordinary_lease`]).
pub async fn put_pending(
    store: &impl MetadataStore,
    chunk: ChunkId,
    entry: &PendingEntry,
) -> Result<CommitOutcome> {
    entry.checked_ordinary_lease()?;
    store
        .commit(WriteBatch::new().put(pending_key(chunk), encode(entry)))
        .await
}

/// Clear pending-chunk ledger entries (the Release phase / a custodian sweep).
pub async fn sweep_pending(
    store: &impl MetadataStore,
    chunks: &[ChunkId],
) -> Result<CommitOutcome> {
    let mut batch = WriteBatch::new();
    for &chunk in chunks {
        batch = batch.delete(pending_key(chunk));
    }
    store.commit(batch).await
}

/// The `pending:` key of every chunk in `chunks` beside the bytes stored under it (`None` for an
/// absent entry), in the order of `chunks`: the read both lease-conditional paths
/// ([`renew_pending`], [`live_lease_guards`]) build their preconditions from.
///
/// One [`MetadataStore::get_many`] for each [`GET_MANY_CAP`] chunks (ADR-0051, issue #1345), where
/// there was one `get` per chunk. A write of more chunks than the cap reads them in several calls,
/// at several read versions, which costs nothing here: `get_many` is a read and not a guard, and
/// neither caller relies on the leases having been read together. Each pins every entry to the
/// exact bytes returned, in the batch it commits, so an entry that changes after its read is a
/// `Conflict` whichever call read it.
///
/// Every entry is read before the first is judged, so a store error on a later chunk is the
/// answer even when an earlier one is absent or lapsed. The callers still judge the entries in
/// the order of `chunks`.
///
/// # Errors
///
/// The store's own error, unchanged; or an error if the store answers a different number of
/// entries than it was asked for. `get_many` is positional (one entry per key, in the order
/// asked), and an answer of another length cannot be paired with its keys: pairing what did come
/// back would leave some chunk's lease out of the guards without a word, so the read is refused.
async fn read_leases(
    store: &impl MetadataStore,
    chunks: &[ChunkId],
) -> Result<Vec<(Vec<u8>, Option<Bytes>)>> {
    let keys: Vec<Vec<u8>> = chunks.iter().map(|&chunk| pending_key(chunk)).collect();
    let mut entries = Vec::with_capacity(keys.len());
    for window in keys.chunks(GET_MANY_CAP) {
        let asked: Vec<&[u8]> = window.iter().map(Vec::as_slice).collect();
        let answered = store.get_many(&asked).await?;
        if answered.len() != asked.len() {
            return Err(BoxError::from(format!(
                "get_many answered {} entries for {} pending-lease keys — refused rather than \
                 paired with the wrong chunks",
                answered.len(),
                asked.len(),
            )));
        }
        entries.extend(answered);
    }
    Ok(keys.into_iter().zip(entries).collect())
}

/// **Renew** the pending-ledger lease on every chunk in `chunks` to `entry` in one atomic,
/// **conditional** batch. The streaming write path calls this as an upload progresses so an
/// already-written but not-yet-committed chunk's lease never lapses before the final commit:
/// until the commit publishes the inode, an in-flight chunk's fragments are protected from
/// the custodian **GC** only by its unexpired pending lease (they are in no committed chunk
/// map, so GC's reference set does not cover them). A single start-of-upload deadline let a
/// slow upload run past it and the GC would reclaim the early chunks as expired garbage
/// before the commit — publishing an object with missing fragments (issue #364 durability
/// finding 2, `write::stream_write_data`).
///
/// Renewal may only **extend** a lease that still exists and has not lapsed — it must never
/// re-create authority the sweep already revoked (issue #490). A *blind* overwrite of each
/// `pending:<id>` entry resurrected a chunk whose lease had already lapsed and been swept
/// mid-upload, and the upload then committed an inode pointing at bytes the GC was free to
/// reclaim. So each entry is read back and the renewal **refuses** — returning
/// [`CommitOutcome::Conflict`], nothing written — when a chunk's entry is either:
///  * **absent** — a sweep reclaimed it ([`sweep_expired_leases`]), or
///  * present but its recorded `lease_expiry_millis` is **`<= now_millis`** — lapsed but not
///    yet reaped (renewing it would resurrect revoked authority, `write.rs:417-418`). The
///    `<=` boundary is the sweep's own reap condition (`write.rs:572`): both lease consumers
///    agree a lease is dead at `expiry <= now`, so a renewal at exactly the deadline (`now ==
///    expiry`) is renewing a lease the reaper is already entitled to take.
///
/// The check and the write are ONE batch: for every chunk it pairs
/// `require(pending_key, current-value)` with `put(pending_key, entry)`, so a sweep that
/// deletes an entry **between** the read-back and the commit turns the precondition false and
/// the whole batch is `Conflict` — a read-verify-then-blind-put in two commits could not
/// close that interleave. An empty slice is a no-op.
///
/// Both values it handles must be ordinary leases ([`PendingEntry::checked_ordinary_lease`]):
/// an `entry` that is not one is refused before the store is touched, as [`put_pending`]
/// refuses it, and a stored value that is not one — an owned `sidx:` entry misfiled under
/// `pending:`, a torn or malformed value — is an error rather than a lease to renew, since the
/// put would replace it with the caller's entry and erase its ownership fields.
pub async fn renew_pending(
    store: &impl MetadataStore,
    chunks: &[ChunkId],
    now_millis: u64,
    entry: &PendingEntry,
) -> Result<CommitOutcome> {
    if chunks.is_empty() {
        return Ok(CommitOutcome::Committed);
    }
    entry.checked_ordinary_lease()?;
    let mut batch = WriteBatch::new();
    for (key, current) in read_leases(store, chunks).await? {
        let Some(current) = current else {
            // Swept out from under the upload — refuse rather than resurrect.
            return Ok(CommitOutcome::Conflict);
        };
        let existing = decode_pending_entry(&current)?;
        if existing.lease_expiry_millis <= now_millis {
            // Lapsed but not yet reaped — renewing it would revive revoked authority.
            return Ok(CommitOutcome::Conflict);
        }
        batch = batch.require(key.clone(), current).put(key, encode(entry));
    }
    store.commit(batch).await
}

/// Read back the `pending:<id>` ledger entry of every chunk in `chunks` and, when all are
/// still **live**, return the compare-and-set preconditions that pin each key to the exact
/// bytes just read. This is the lease-conditional guard the phase-3 committers thread into the
/// **same** [`WriteBatch`] as the inode create/CAS (issue #490): a racing custodian sweep that
/// deletes an entry **between** this read-back and the commit turns its precondition false, so
/// the whole batch is [`CommitOutcome::Conflict`] — the object is never published over
/// fragments the GC is free to reclaim.
///
/// Returns `Ok(None)` — the commit must **refuse, fail-closed** — as soon as any chunk's entry
/// is either **absent** (already reaped by [`sweep_expired_leases`]) or present but **lapsed**
/// (`lease_expiry_millis <= now_millis`, the sweep's own reap boundary, `write.rs:572`): a
/// lapsed lease is dead authority, which GC may revoke at any instant and then reclaim the bytes
/// of, the revoked entry still present (`custodian::gc`, `revoke_expired_leases`). An empty
/// slice yields `Ok(Some(vec![]))` — no leases to guard, so [`create`] /
/// [`commit_chunk_map_superseding`] (their unconditional counterparts) delegate through here
/// unchanged.
pub(super) async fn live_lease_guards(
    store: &impl MetadataStore,
    chunks: &[ChunkId],
    now_millis: u64,
) -> Result<Option<Vec<(Vec<u8>, Bytes)>>> {
    let mut guards = Vec::with_capacity(chunks.len());
    for (key, current) in read_leases(store, chunks).await? {
        let Some(current) = current else {
            return Ok(None);
        };
        let entry = decode_pending_entry(&current)?;
        if entry.lease_expiry_millis <= now_millis {
            return Ok(None);
        }
        guards.push((key, current));
    }
    Ok(Some(guards))
}
