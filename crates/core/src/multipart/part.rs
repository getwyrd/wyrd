use super::*;

// ===========================================================================
// 8. The part record and its summary — `part:`/`psum:<upload-id>:<part-number>`
//    (`0016:351-352`)
// ===========================================================================

/// Refuse a chunk whose stored `EcScheme` is not one [`crate::erasure`] can encode/decode —
/// the nested structural check leg 1i's `PartRecord` half demands (ADR-0045's invariant table:
/// `EcScheme::ReedSolomon` → `erasure::supported(k, m)`), applied to every chunk a
/// `PartRecord` carries so untrusted stored geometry never reaches the read path (the #285
/// class this mirrors at `crate::read::ReadError::InvalidEcScheme`). `EcScheme::None` has no
/// `(k, m)` pair to check and is always valid.
pub(super) fn checked_chunk_scheme(chunk: &ChunkRef) -> Result<(), RecordError> {
    if let EcScheme::ReedSolomon { k, m } = chunk.scheme {
        if !erasure::supported(k as usize, m as usize) {
            return Err(RecordError::ChunkSchemeUnsupported {
                chunk_id: chunk.id,
                k,
                m,
            });
        }
    }
    Ok(())
}

/// The total logical length of `chunks`, **checked**: overflow is an error, never a wrap — the
/// definition this decode check applies (mirrors [`crate::metadata`]'s `checked_chunk_bytes`,
/// `metadata.rs:1208-1218`, the same cross-check for the analogous `SegmentRecord`).
fn checked_chunk_len(chunks: &[ChunkRef]) -> Result<u64, RecordError> {
    chunks
        .iter()
        .try_fold(0u64, |total, chunk| total.checked_add(chunk.len))
        .ok_or(RecordError::PartLengthOverflow {
            chunks: chunks.len(),
        })
}

/// The wire shape of one chunk of a [`PartRecord`] — a **closed** mirror of
/// [`crate::metadata::ChunkRef`], read in its place so the nested value is judged by exactly
/// the rules the record around it is (ADR-0045; the invariant this child restores).
///
/// [`crate::metadata::ChunkRef`]'s own `Deserialize` is deliberately **tolerant** in two ways
/// that are right for the record class it was written for and wrong for this one
/// (`metadata.rs:114-140`):
///
/// * `placement` is `#[serde(default)]` — "additive metadata on a never-yet-deployed schema"
///   (`metadata.rs:120-124`), so an `inode:` written before the field decodes with an empty
///   vector. Nothing skips it on the way out, so a chunk that arrived **without** `placement`
///   re-encodes **with** `"placement":[]`;
/// * the shape is **open** — an unknown field inside a chunk object is silently dropped, and
///   re-encodes gone.
///
/// Both are the same fault this module refuses one level up (leg 1m, and [`SessionRecord`]'s
/// "Serialization identity"): a value accepted on read whose re-encode is not the bytes read.
/// A `part:` record is CAS'd whole exactly as the session is, so under
/// `require(key, encode(prior))` (`metadata.rs:1794`, `:1919`) that chunk wedges every later
/// commit on a permanent `Conflict`, and under `require(key, current)`
/// (`metadata.rs:2012`) the CAS wins and the put silently rewrites the record — dropping a
/// field a later build wrote, or inserting one the stored bytes never had.
///
/// This class has **no** stored corpus to stay compatible with — its first writer is the part
/// commit of #656–#659, and [`crate::metadata::encode`] always emits `placement` for a
/// `ChunkRef` (there is no `skip_serializing_if` on it) — so requiring the field and closing
/// the shape makes the accepted set **exactly** the encoder's own output. It is deliberately
/// not a change to `ChunkRef` itself: `inode:`/`seg:` records have a stored corpus that turns
/// on that tolerance, and this child's scope pins `metadata.rs` untouched.
///
/// **Geometry is judged, length is not.** `placement`'s *length* is still unchecked here — the
/// standing contextual check, liberal on read (ADR-0045, `AGENTS.md:146-149`,
/// `0016:416-429`): a present-but-wrong-length vector decodes, because it re-encodes exactly
/// as it arrived. Absence and presence are different questions from length.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChunkRefWire {
    id: ChunkId,
    scheme: EcSchemeWire,
    len: u64,
    placement: Vec<DServerId>,
}

impl From<ChunkRefWire> for ChunkRef {
    fn from(wire: ChunkRefWire) -> Self {
        Self {
            id: wire.id,
            scheme: wire.scheme.into(),
            len: wire.len,
            placement: wire.placement,
        }
    }
}

/// The wire shape of [`crate::metadata::EcScheme`], closed for the reason [`ChunkRefWire`]
/// is: the variant names and field names are `EcScheme`'s own, so this is the same value
/// space, but an unknown field inside `ReedSolomon` is a decode error here rather than a
/// silently dropped one. Same reasoning one level down; without it the closure above would
/// stop at the chunk object and leave the scheme object open.
///
/// **How this mirror fails if `EcScheme` moves.** A new *field* on [`ChunkRefWire`]'s source
/// type breaks the build at that struct's conversion (a missing field), the way
/// `InodeRecordWire`'s does (`metadata.rs:1439-1455`). A new **variant** here does not: a
/// `part:` value naming it would be an `unknown variant` decode rejection until this mirror
/// learns it. That is loud, typed and attributed — the same failure a versioned format change
/// has (`0016:390-402`) — never a silently dropped or re-spelled scheme, which is the outcome
/// this type exists to prevent.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum EcSchemeWire {
    None,
    ReedSolomon { k: u8, m: u8 },
}

impl From<EcSchemeWire> for EcScheme {
    fn from(wire: EcSchemeWire) -> Self {
        match wire {
            EcSchemeWire::None => Self::None,
            EcSchemeWire::ReedSolomon { k, m } => Self::ReedSolomon { k, m },
        }
    }
}

/// The wire shape of [`PartRecord`]. Its chunks are read through the **closed** [`ChunkRefWire`]
/// rather than [`crate::metadata::ChunkRef`] directly — see that type for why.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PartRecordWire {
    chunks: Vec<ChunkRefWire>,
    len: u64,
    digest: Digest,
    committed_at_millis: u64,
    session_epoch: u64,
}

/// A **committed part**, the `part:<upload-id>:<part-number>` value (`0016:351`): its ordered
/// chunk list, logical length, digest, commit time, and the session epoch the fenced commit
/// wrote it under.
///
/// Every field is required — none optional, defaulted or skipped — and the wire shape is
/// closed, so decode→encode is byte-identical here without the argument [`SessionRecord`]'s
/// "Serialization identity" has to make for its one optional field. **That claim covers the
/// `chunks` list too, and only because it is read through the module's own closed
/// `ChunkRefWire` rather than through [`crate::metadata::ChunkRef`] directly** (see that wire
/// type's doc): `ChunkRef`'s own `Deserialize` defaults an omitted `placement` and ignores an
/// unknown field, both of which re-encode differently from the bytes they were read from — the
/// identity a whole-record CAS turns on, one level in.
///
/// No free constructor, for the reason [`SessionRecord`] has none. The one writer-side route is
/// crate-private, in the shape of `SessionRecord::open`: `PartRecord::commit` mints the value the
/// part commit puts ([`commit`], #1027), applying the rules [`decode_part_record`] applies, and
/// `PartRecord::summary` derives the `psum:` value from it, so the pair the commit writes cannot
/// disagree (`0016:352`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "PartRecordWire")]
pub struct PartRecord {
    chunks: Vec<ChunkRef>,
    len: u64,
    digest: Digest,
    committed_at_millis: u64,
    session_epoch: u64,
}

impl PartRecord {
    /// The part the part commit installs (`0016:351`, `:660`): the attempt's ordered chunk list and
    /// its digest, stamped `committed_at_millis` by the clock that owns the attempt's lease
    /// lifecycle, under the session epoch the commit requires. `len` is derived, never passed, so
    /// it is the checked sum leg 1k requires. Refuses what [`decode_part_record`] refuses (a chunk
    /// whose scheme the coder does not support, a length past `u64`), so the value it returns
    /// encodes to bytes that decode back to it.
    pub(crate) fn commit(
        chunks: Vec<ChunkRef>,
        digest: Digest,
        committed_at_millis: u64,
        session_epoch: u64,
    ) -> Result<Self, RecordError> {
        for chunk in &chunks {
            checked_chunk_scheme(chunk)?;
        }
        let len = checked_chunk_len(&chunks)?;
        Ok(Self {
            chunks,
            len,
            digest,
            committed_at_millis,
            session_epoch,
        })
    }

    /// The `psum:` summary of this part: every field but the chunk list, which it counts
    /// (`0016:352`). Derived here, never assembled beside the record, so the pair the commit
    /// writes in one batch always agrees. The commit refuses a part past
    /// [`MAX_PART_CHUNKS`] before it mints one, so the count fits; a record that somehow did not
    /// would summarize as `u32::MAX`, which can only over-count the cumulative ceiling.
    pub(crate) fn summary(&self) -> PartSummary {
        PartSummary {
            chunks: u32::try_from(self.chunks.len()).unwrap_or(u32::MAX),
            len: self.len,
            digest: self.digest,
            committed_at_millis: self.committed_at_millis,
        }
    }

    /// This part's ordered chunks, each already validated structurally (leg 1i).
    pub fn chunks(&self) -> &[ChunkRef] {
        &self.chunks
    }

    /// The part's logical length in bytes — the checked sum of `chunks`' lengths (leg 1k).
    pub const fn len(&self) -> u64 {
        self.len
    }

    /// Whether the part carries no bytes — read off the `len` leg 1k has already reconciled
    /// with `chunks`. A zero-length part is a **value**, not a decode error: ADR-0045's
    /// `ChunkRef` row asks for a length consistent with the scheme, not a non-zero one, and
    /// the erasure encoder handles a zero-length chunk (`erasure.rs:79-83`, `shard_size`'s
    /// `.max(1)`). Present because [`Self::len`] is (clippy's `len_without_is_empty`).
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The part's content digest.
    pub const fn digest(&self) -> &Digest {
        &self.digest
    }

    /// When the part was committed.
    pub const fn committed_at_millis(&self) -> u64 {
        self.committed_at_millis
    }

    /// The session epoch this commit was fenced under.
    pub const fn session_epoch(&self) -> u64 {
        self.session_epoch
    }
}

/// The part's own rules, applied to chunks whose own [`Deserialize`] has already judged their
/// shape — the one place a [`PartRecord`] can come into existence:
///
/// * **1i (`PartRecord` half)** every chunk's `EcScheme` passes `checked_chunk_scheme` —
///   structural, at decode. A chunk's `placement` length is deliberately **not** checked
///   here: it is the standing *contextual* check, liberal on read (ADR-0045,
///   `AGENTS.md:146-149`, `0016:416-429`), so a `ChunkRef` whose `placement` length does not
///   match its scheme's fragment count still decodes.
/// * **1k** `len` equals the `checked_chunk_len` sum of `chunks`, overflow-checked —
///   mirrors [`crate::metadata::SegmentRecord`]'s own `from_wire` `checked_chunk_bytes`
///   comparison (`metadata.rs:1170-1185`, `:1208-1218`).
impl TryFrom<PartRecordWire> for PartRecord {
    type Error = RecordError;

    fn try_from(wire: PartRecordWire) -> Result<Self, RecordError> {
        let chunks: Vec<ChunkRef> = wire.chunks.into_iter().map(ChunkRef::from).collect();
        for chunk in &chunks {
            checked_chunk_scheme(chunk)?;
        }
        let total = checked_chunk_len(&chunks)?;
        if total != wire.len {
            return Err(RecordError::PartLengthMismatch {
                declared: wire.len,
                chunks: total,
            });
        }
        Ok(Self {
            chunks,
            len: wire.len,
            digest: wire.digest,
            committed_at_millis: wire.committed_at_millis,
            session_epoch: wire.session_epoch,
        })
    }
}

/// Decode the `part:` value ([`part_key`]) with its rejection attributed — the peer of
/// [`decode_admission_record`]/[`decode_session_record`]/[`decode_slot_record`] for this
/// record, and necessary for the same reason.
pub fn decode_part_record(value: &[u8]) -> Result<PartRecord, RecordError> {
    let wire: PartRecordWire =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "part:",
            detail: err.to_string(),
        })?;
    require_canonical(PartRecord::try_from(wire)?, value, "part:")
}

/// A committed part's **summary**, the `psum:<upload-id>:<part-number>` value (`0016:352`):
/// everything about the part except its chunk list, a few tens of bytes, written in the same
/// batch as the `part:` record it summarizes so the pair is always consistent. No invariant of
/// its own — the `chunks`/`len` agreement it restates is [`PartRecord`]'s own commit-time
/// obligation, not a relation this record can check in isolation from the part it pairs with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartSummary {
    /// How many chunks the summarized part holds.
    pub chunks: u32,
    /// The summarized part's logical length.
    pub len: u64,
    /// The summarized part's digest.
    pub digest: Digest,
    /// When the summarized part was committed.
    pub committed_at_millis: u64,
}

/// Decode the `psum:` value ([`psum_key`]) with its rejection attributed, for the same reason
/// the other per-record decoders in this section exist — [`PartSummary`] has no `TryFrom` of
/// its own, but a malformed value should still surface [`RecordError::MalformedRecordValue`]
/// rather than a bare [`crate::metadata::decode`] error escaping untyped.
pub fn decode_part_summary(value: &[u8]) -> Result<PartSummary, RecordError> {
    let summary: PartSummary =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "psum:",
            detail: err.to_string(),
        })?;
    require_canonical(summary, value, "psum:")
}
