use super::*;

/// Whether an inode's content is fully committed or still being written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InodeState {
    /// Content not yet committed (chunks may be in the pending ledger).
    Pending,
    /// The chunk map is committed and readable.
    Committed,
}

/// Object metadata surfaced on the wire beyond byte size (ADR-0047): the content
/// `etag`, the client's declared `content_type`, and the content-publication time
/// (`modified`). Set together at **content publication** (create / overwrite) and
/// **preserved** across reconstruction/backfill commits, so a repair never moves
/// `Last-Modified` or drops the content type. Every field is optional so a record
/// written before this model — or by a path that has no value to record — degrades on
/// the wire to the pre-metadata behaviour (no ETag, `application/octet-stream`) rather
/// than to an error. `x-amz-meta-*` user metadata is deliberately not modelled here; the
/// flat shape leaves room to add it later.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectMeta {
    /// The content digest as an opaque change-token: the lowercase-hex SHA-256 of the
    /// object bytes (ADR-0047; **not** MD5). Rendered quoted on the wire as S3's `ETag`.
    pub etag: Option<String>,
    /// The `Content-Type` the writing client declared, round-tripped verbatim.
    pub content_type: Option<String>,
    /// The file's last-modified time (ADR-0047's content-publication time) in epoch
    /// milliseconds; rendered RFC-7231 IMF-fixdate as `Last-Modified` on the wire.
    ///
    /// Across overwrites that each record a time it **strictly increases**: such an
    /// overwrite records `max(publishing clock, prior modified + 1 ms)`
    /// ([`overwrite_modified`], #768). There is no cap and no automatic correction: a prior
    /// stamped by a badly wrong clock is still ordered after, because no data must be lost
    /// to time drift and a backwards step can make a mirror that copies only newer files
    /// skip the new content; a prior more than a day ahead logs a warning. An overwrite
    /// with no time over a version that has one is refused ([`UnstampedOverwrite`], nothing
    /// written); over a version with no time (a legacy record) it records none. Both gateway
    /// PUT paths always stamp, and any new path that publishes over a prior generation (the
    /// multipart Complete flip, #658) must stamp and call the rule. Repairs preserve it
    /// unchanged.
    ///
    /// The S3 surface shows the earlier of this and the serving gateway's clock, in whole
    /// seconds, in the `Last-Modified` header, a listing's `<LastModified>` and the
    /// `If-Modified-Since` / `If-Unmodified-Since` checks, so it is never later than the
    /// response's `Date` (RFC 9110 §8.8.2.1). An overwrite inside the same second as the
    /// time it replaced can show the same one, and which gateway answers can move the shown
    /// time by the clock skew between gateways (kept at milliseconds by #902's clock sync);
    /// a client that must see every change compares `etag`. A stored time in the future is
    /// shown as the serving gateway's current time, so until real time passes it mirrors
    /// re-copy the file on each pass, and a mirror that already holds a time later than real
    /// time skips later overwrites until then (re-sync it by ETag or with a full copy).
    pub modified: Option<u64>,
}

/// An inode: attributes, the ordered chunk map, state, and version.
///
/// Decoding goes through [`InodeRecordWire`] so one **cross-field** structural
/// invariant is enforced at decode rather than admitted as a value (ADR-0045,
/// parse-don't-validate): a **segmented** map's segment table must span exactly
/// `size` bytes. A flat map keeps today's liberal treatment: its chunk list is the
/// bytes, so there is no second statement to disagree with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "InodeRecordWire")]
pub struct InodeRecord {
    /// Logical content length in bytes.
    pub size: u64,
    /// The ordered chunks making up the content — inline (**flat**) or named by a
    /// segment table (**segmented**, proposal 0016 decision 7). Read it through the
    /// resolver — [`resolve_chunk_map`], [`resolve_chunk_map_owned`] for a caller that owns
    /// its snapshot and hands the list on, [`resolve_current_chunk_map`] for a caller
    /// whose own snapshot may already be stale, or [`resolve_named_chunk_map`] for a caller
    /// that came by a name: that is the ONE way a consumer able to
    /// reach the store turns this field into an ordered chunk list (decision 7(e)). A
    /// consumer that cannot — no store in hand — uses [`ChunkMap::as_flat`] and fails
    /// closed on a segmented map; never treat [`ChunkMap::Segmented`] as an empty list.
    pub chunk_map: ChunkMap,
    /// Commit state.
    pub state: InodeState,
    /// Monotonic per-inode version; the commit point bumps it under CAS.
    pub version: u64,
    /// The content digest (opaque change-token), quoted as S3's `ETag` on the wire.
    /// `Option` + `#[serde(default)]` for stored-record compatibility (ADR-0047): a
    /// record written before this field decodes with `None`. Set only at content
    /// publication; preserved across reconstruction/backfill.
    ///
    /// `skip_serializing_if` is **load-bearing**, not cosmetic: every CAS commit in
    /// this module (`require(key, encode(prior))`) compares the RE-ENCODED prior
    /// record byte-for-byte against the bytes still in the store. A legacy record
    /// decodes these fields to `None`; serializing that as `"etag":null` could never
    /// equal the stored legacy JSON, so every overwrite and every
    /// backfill/reconstruction/rebalance of a pre-ADR-0047 object would return
    /// `Conflict` forever. Skipping `None` makes decode→encode the identity on
    /// legacy bytes, so the CAS sees exactly what the store holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// The client's declared `Content-Type`, round-tripped verbatim. `Option` +
    /// `#[serde(default)]` for stored-record compatibility; falls back to
    /// `application/octet-stream` on the wire when absent. `skip_serializing_if`:
    /// see `etag` — required for the CAS round trip on legacy records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// The file's last-modified time (ADR-0047's content-publication time, epoch millis),
    /// rendered `Last-Modified` on the wire. Across overwrites that each record a time it
    /// **strictly increases**: such an overwrite records
    /// `max(publishing clock, prior modified + 1 ms)` ([`overwrite_modified`], #768), with no
    /// cap and no automatic correction, so a stored time is never stepped backwards (no data
    /// lost to time drift) and a prior more than a day ahead logs a warning. An overwrite
    /// with no time over a version that has one is refused ([`UnstampedOverwrite`], nothing
    /// written), so the stored order cannot reset; over a legacy record with no time it
    /// records none. Any new path that publishes over a prior generation (the multipart
    /// Complete flip, #658) must stamp and call the rule. Repairs preserve it unchanged.
    ///
    /// The S3 surface shows `min(this, serving gateway's clock)` in whole seconds, in the
    /// header, the listing and the date preconditions, so never later than the response's
    /// `Date` (RFC 9110 §8.8.2.1); an overwrite in the same second can show the same time,
    /// the answering gateway's clock skew (#902) can move it, and a stored time in the future
    /// shows as the current time, with the mirror consequences [`ObjectMeta::modified`]
    /// spells out. `etag`, not this, is the content-identity token.
    ///
    /// `Option` + `#[serde(default)]` for stored-record compatibility.
    /// `skip_serializing_if`: see `etag` — required for the CAS round trip on legacy
    /// records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<u64>,
}

/// The wire shape of [`InodeRecord`] — identical field-for-field, so decoding is
/// unchanged for every record ever written; it exists only to give the decode a
/// place to enforce the size-vs-segment-table invariant before the value exists.
#[derive(Deserialize)]
pub(super) struct InodeRecordWire {
    size: u64,
    chunk_map: ChunkMap,
    state: InodeState,
    version: u64,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    content_type: Option<String>,
    #[serde(default)]
    modified: Option<u64>,
}

impl TryFrom<InodeRecordWire> for InodeRecord {
    type Error = ChunkMapError;

    fn try_from(wire: InodeRecordWire) -> std::result::Result<Self, ChunkMapError> {
        let record = Self {
            size: wire.size,
            chunk_map: wire.chunk_map,
            state: wire.state,
            version: wire.version,
            etag: wire.etag,
            content_type: wire.content_type,
            modified: wire.modified,
        };
        record.checked_shape()?;
        Ok(record)
    }
}

impl InodeRecord {
    /// The record's **cross-field structural invariant**, in one place: a segmented
    /// map's segment table spans exactly `size`. Both the decode (via
    /// `TryFrom<InodeRecordWire>`) and [`InodeRecord::new_empty`]'s callers go through
    /// the same rule, so a value this module refuses to *read* is one no committer
    /// here can leave unreadable behind it.
    fn checked_shape(&self) -> std::result::Result<(), ChunkMapError> {
        if let ChunkMap::Segmented(map) = &self.chunk_map {
            let span = map.span();
            if span != self.size {
                return Err(ChunkMapError::SizeSpanMismatch {
                    size: self.size,
                    span,
                });
            }
        }
        Ok(())
    }

    /// The gate **every durable inode write in this module passes** before the record
    /// reaches a [`WriteBatch`] — the write-side mirror of the decode.
    ///
    /// `size` and `chunk_map` are independent public fields and `Serialize` is derived
    /// (it must stay derived: the flat encoding is byte-identical to what is already
    /// stored, `:277-286`), so a caller *can* hand [`create`] a record whose segment
    /// table disagrees with `size`. Encoding that record would put bytes in the store
    /// that this very type refuses to decode — a permanently unreadable object, which is
    /// precisely the failure mode C-1 forbids. So the check happens where the record
    /// becomes durable:
    ///
    /// 1. [`Self::checked_shape`] — never persist what cannot be read back; then
    /// 2. the segmented shape has **no producer in this build** (#653 lands the staged
    ///    publication committer that writes the `seg:` records first). A root published
    ///    without them names segments that do not exist, so it is refused here rather
    ///    than written and half-resolved later.
    ///
    /// Both steps report through distinct variants — [`ChunkMapError::SizeSpanMismatch`]
    /// and [`ChunkMapError::SegmentedMapUnsupported`] — so dropping either is visible,
    /// and #653 lifts only step 2.
    ///
    /// [`create`] and [`create_leased`] are the sites that take a **caller-built**
    /// record, so they are the sites that call this. The `commit_chunk_map*` helpers
    /// build their own `next` from a `Vec<ChunkRef>`, which is [`ChunkMap::Flat`] by
    /// construction and has no cross-field invariant to break; what they guard instead
    /// is the **`prior` they supersede**, which may be any stored shape.
    pub(super) fn checked_for_publication(
        &self,
        operation: &'static str,
    ) -> std::result::Result<(), ChunkMapError> {
        self.checked_shape()?;
        if self.chunk_map.is_segmented() {
            return Err(ChunkMapError::SegmentedMapUnsupported { operation });
        }
        Ok(())
    }

    /// This record's stored bytes, for a commit that puts them under `inode:<id>`: refused with
    /// [`InodeOverCeiling`] past [`MAX_VALUE_BYTES`], a value no read returns (clause 6 of the
    /// [`MetadataStore`] contract).
    ///
    /// redb and TiKV take such a value on commit, so without this a publication would answer
    /// `Committed` for an object that no GET, overwrite or DELETE could reach again. Every commit
    /// that puts a whole inode record encodes it here or weighs it by
    /// [`flat_value_ceiling_crossed`] itself ([`repoint_chunk`], `crate::staged_publication`).
    ///
    /// What this admits a later write can remove, a record of exactly the ceiling included. The
    /// retirement obligation naming a flat map is held to a lower ceiling
    /// ([`RETIRE_VALUE_CEILING`](crate::multipart::RETIRE_VALUE_CEILING)), and a chunk list too
    /// long for it is written out as `seg:` records in the batch that removes the map (the module
    /// `retirement`), so nothing has to be refused here for its obligation's length.
    pub fn encoded_for_commit(&self, id: InodeId) -> std::result::Result<Bytes, InodeOverCeiling> {
        let encoded = encode(self);
        match flat_value_ceiling_crossed(&encoded) {
            None => Ok(encoded),
            Some(ceiling) => Err(InodeOverCeiling {
                inode: id,
                bytes: encoded.len(),
                ceiling,
            }),
        }
    }

    /// A freshly-created, empty inode at version 1, awaiting content.
    pub fn new_empty() -> Self {
        Self {
            size: 0,
            chunk_map: ChunkMap::default(),
            state: InodeState::Pending,
            version: 1,
            etag: None,
            content_type: None,
            modified: None,
        }
    }

    /// The object metadata carried on this record (ADR-0047), collected into an
    /// [`ObjectMeta`] for the wire layer.
    pub fn object_meta(&self) -> ObjectMeta {
        ObjectMeta {
            etag: self.etag.clone(),
            content_type: self.content_type.clone(),
            modified: self.modified,
        }
    }
}

impl Default for InodeRecord {
    /// The empty inode ([`InodeRecord::new_empty`]) — so struct-update construction
    /// (`InodeRecord { size, chunk_map, state, version, ..Default::default() }`) fills
    /// the optional metadata fields with `None` at the many call sites that do not set
    /// object metadata.
    fn default() -> Self {
        Self::new_empty()
    }
}

/// An inode record too long for any store to read back, refused by
/// [`InodeRecord::encoded_for_commit`] before anything is committed.
///
/// A typed error rather than [`CommitOutcome::Conflict`], which is the *retry* answer: the same
/// chunk map and object metadata measure the same on every attempt. What makes a record this long is
/// a chunk list of many chunks, or a content type of many bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InodeOverCeiling {
    /// The inode the refused record was for.
    pub inode: InodeId,
    /// The record's length, encoded.
    pub bytes: usize,
    /// The ceiling it crossed ([`MAX_VALUE_BYTES`]).
    pub ceiling: usize,
}

impl fmt::Display for InodeOverCeiling {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "refused to commit the record of inode {}: it encodes to {} bytes, past the \
             {}-byte value ceiling, so no read could return it; nothing was committed",
            self.inode, self.bytes, self.ceiling
        )
    }
}

impl std::error::Error for InodeOverCeiling {}

/// A directory entry: the inode a name binds to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirentRecord {
    /// The inode this name resolves to.
    pub inode: InodeId,
}
