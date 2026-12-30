use super::*;

// ---------------------------------------------------------------------------
// Chunk-map segmentation (proposal 0016 decision 7(a), `0016:2314-2331`)
// ---------------------------------------------------------------------------
//
// A published chunk map is ONE metadata value, and a value has a size ceiling — 100 KB
// on FoundationDB, the tightest backend in play (`crates/traits/src/lib.rs:746-752`). A
// bare inline `Vec<ChunkRef>` therefore caps an object's chunk count far below the
// >10 GiB launch requirement. A large map is instead SEGMENTED: the root keeps the
// group identity plus one `SegmentRef` per segment, and segment `i`'s chunks live in
// the record `seg:<nonce>:<epoch>:<index>` (`0016:354`).
//
// The two shapes are discriminated by JSON type — a flat map is a JSON array, exactly
// the pre-existing encoding — so every legacy record decodes and re-encodes
// byte-identically and every `require(key, encode(prior))` CAS in this module keeps
// matching the bytes already in the store (see the `skip_serializing_if` rationale on
// `InodeRecord::etag`, `:277-286`).
//
// This slice lands the shape, its decode-time invariants and its `seg:`/`seggrp:` key
// helpers only — no resolver, no producer (#649 onward). So every pre-existing
// `.chunk_map` site in this module treats `ChunkMap::Segmented` as the typed error
// [`ChunkMapError::SegmentedMapUnsupported`], never as an empty chunk list: a consumer
// that cannot yet resolve a segmented map must fail closed for that object rather than
// answer "this object owns no chunks" (an answer indistinguishable from a genuinely
// empty object, and how a live object's fragments would go unreferenced).

/// The number of decimal digits a `seg:` key's segment index is zero-padded to, so the
/// key's byte-lexicographic order equals index order. [`parse_seg_key`] rejects any
/// other width rather than admitting two spellings of one segment.
pub const SEG_INDEX_WIDTH: usize = 6;

/// The largest segment index the `seg:` key grammar can address — the whole key space
/// [`SEG_INDEX_WIDTH`] opens, `999_999`.
///
/// This is a **format**-level bound, not a capacity policy like [`MAX_ROOT_SEGMENTS`],
/// and that is why it *is* enforced at decode ([`SegmentedMap::new`]) while the capacity
/// ceiling is not: a segment past it has no canonical key at all, so nothing — no
/// resolver, no GC pass, no reconstruction, at any capacity setting — could ever address
/// its record. Admitting such a root as a value would hand every consumer a map it can
/// only half-resolve, which is exactly the "this object owns no chunks" answer this
/// module refuses to give (C-1). Widening the key space is a stored-format change with a
/// migration, never a constant tweak.
pub const MAX_SEGMENT_INDEX: u32 = 10u32.pow(SEG_INDEX_WIDTH as u32) - 1;

/// The length of a segment-group nonce in lowercase-hex characters (128 bits).
pub const SEG_NONCE_HEX_LEN: usize = 32;

/// Key prefix for **segment records** — one segment of a published, segmented chunk map
/// (`0016:354`). Disjoint from every other namespace.
pub const SEG_PREFIX: &[u8] = b"seg:";

/// Key prefix for the **segment-group reservation** marker (`0016:499-527`).
pub const SEGGRP_PREFIX: &[u8] = b"seggrp:";

/// The value of a `seggrp:<nonce>` marker record: its **presence** is the whole
/// meaning, so the value is the empty JSON object.
pub const SEGGRP_MARKER: &[u8] = b"{}";

/// A **validated** segment-group nonce: exactly [`SEG_NONCE_HEX_LEN`] lowercase hex
/// characters, and therefore carrying none of the `:` separators the `seg:` key grammar
/// is built out of.
///
/// It is a type rather than a `&str` because the key helpers below **mint key ranges**
/// from it, and a range is what a cleanup pass deletes. Given a bare string,
/// `seg_group_prefix("<nonce>:<epoch>")` — a spelling nothing would have rejected —
/// renders `seg:<nonce>:<epoch>:`, which is byte-for-byte the *epoch* range
/// [`seg_range_prefix`] mints for that group's live generation. A pass sweeping "every
/// epoch of this group" would then delete a live generation's segment records, orphaning
/// every fragment they name: the permanent, data-losing failure mode C-1 forbids
/// (`docs/principles.md` §5). Parsing the rule into the type (ADR-0045,
/// parse-don't-validate) is what makes an unvalidated prefix unrepresentable rather than
/// merely unlikely — and the fixed width is what makes one group's prefix unable to
/// reach another's keys at all.
///
/// `Serialize` is `transparent`, so the stored form is the plain JSON string it always
/// was — the type is a compile-time rule, not a wire change. There is deliberately no
/// `Deserialize`: each decode path — [`SegmentGroup`]'s, and the session record's
/// `segment_nonce` (`multipart.rs`) — routes through the validating constructor, so no
/// derive can produce one of these unvalidated.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct SegmentNonce(String);

impl SegmentNonce {
    /// The validating constructor — the **only** way to obtain a `SegmentNonce`, and the
    /// single home of the nonce rule (both [`SegmentGroup::new`] and [`parse_seg_key`]
    /// route through it, so a stored key and a stored record can never disagree about
    /// what a nonce is).
    pub fn new(nonce: impl Into<String>) -> std::result::Result<Self, ChunkMapError> {
        let nonce = nonce.into();
        if nonce.len() != SEG_NONCE_HEX_LEN
            || !nonce
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ChunkMapError::NonceNotHex { nonce });
        }
        Ok(Self(nonce))
    }

    /// The nonce as its 32 hex characters.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SegmentNonce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The identity of one **segment group**: an independent 128-bit nonce minted with the
/// publishing session, paired with the `Completing` fence **epoch** of the attempt that
/// wrote the segments (`0016:2352-2380`).
///
/// One group is no session's and is never published: the one a removal writes a flat generation's
/// chunk list under when the list is too long for its retirement obligation. Its nonce is a digest
/// of that generation and its chunk list, at epoch 0, which no session's segments carry (the module
/// `retirement`, `retired_group`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct SegmentGroup {
    nonce: SegmentNonce,
    epoch: u64,
}

impl SegmentGroup {
    /// The validating constructor from a raw string — with [`SegmentGroup::from_nonce`], the
    /// only way to obtain a `SegmentGroup`, so a nonce that could not key a reproducible
    /// `seg:` range is never representable (ADR-0045, parse-don't-validate).
    pub fn new(nonce: impl Into<String>, epoch: u64) -> std::result::Result<Self, ChunkMapError> {
        Ok(Self {
            nonce: SegmentNonce::new(nonce)?,
            epoch,
        })
    }

    /// A group from a nonce that is **already** a [`SegmentNonce`] — infallible, because the
    /// only way to hold one is [`SegmentNonce::new`], so the rule has run exactly once. For a
    /// holder that names a group from a nonce it validated at its own decode (a `Completing`
    /// session's attempt group, `multipart.rs`) and must not re-parse it.
    pub fn from_nonce(nonce: SegmentNonce, epoch: u64) -> Self {
        Self { nonce, epoch }
    }

    /// The group nonce (32 lowercase hex characters), validated — so it can be handed
    /// straight to [`seg_group_prefix`] / [`seggrp_key`].
    pub fn nonce(&self) -> &SegmentNonce {
        &self.nonce
    }

    /// The `Completing` fence epoch that wrote this generation's segments.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
}

impl<'de> Deserialize<'de> for SegmentGroup {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            nonce: String,
            epoch: u64,
        }
        let raw = Raw::deserialize(deserializer)?;
        SegmentGroup::new(raw.nonce, raw.epoch).map_err(DeError::custom)
    }
}

/// One segment of a published map, as the **root** records it: which segment it is and
/// the byte span of the object it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentRef {
    /// The segment's index, which is also the fixed-width tail of its `seg:` key.
    pub index: u32,
    /// The first byte of the object this segment covers.
    pub byte_offset: u64,
    /// How many bytes it covers.
    pub byte_len: u64,
}

/// The **segmented** shape of an [`InodeRecord::chunk_map`]: the group identity plus
/// the ordered segment table (`0016:2314-2330`).
///
/// The **structural** invariants — `segment_count == segments.len()`, indices exactly
/// `0..count` in ascending order and inside the addressable key space
/// ([`MAX_SEGMENT_INDEX`], which is therefore also the format's segment-count maximum),
/// a contiguous byte tiling from 0 — are enforced by [`Self::new`], which the
/// `Deserialize` impl routes through, so a malformed stored record is an **error at
/// decode** and never a value a consumer could half-resolve. The **capacity** bound
/// ([`MAX_ROOT_SEGMENTS`]) deliberately is not one of them (see its doc comment).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentedMap {
    group: SegmentGroup,
    segments: Vec<SegmentRef>,
}

impl SegmentedMap {
    /// The validating constructor. See the type's invariants.
    pub fn new(
        group: SegmentGroup,
        segments: Vec<SegmentRef>,
    ) -> std::result::Result<Self, ChunkMapError> {
        if segments.is_empty() {
            return Err(ChunkMapError::NoSegments);
        }
        let mut next_offset: u64 = 0;
        for (position, segment) in segments.iter().enumerate() {
            // The FORMAT's own maximum, checked FIRST — before the ordering rule, so an
            // unaddressable index is reported as what it is at any position, and so the
            // check is reachable without a million-entry table. A segment past the key
            // space has no canonical `seg:` key, so admitting the root would hand a
            // consumer a table whose tail it could never resolve. This is also the
            // format's maximum segment COUNT: indices are exactly `0..count`, so a root
            // naming more segments than the key space holds cannot get past here.
            // Unlike `MAX_ROOT_SEGMENTS` the bound is not a tunable, so enforcing it at
            // decode cannot strand a durable object.
            checked_segment_index(segment.index)?;
            if segment.index as usize != position {
                return Err(ChunkMapError::SegmentIndexOutOfOrder {
                    position,
                    found: segment.index,
                });
            }
            if segment.byte_offset != next_offset {
                return Err(ChunkMapError::SegmentsNotContiguous {
                    index: segment.index,
                    expected: next_offset,
                    found: segment.byte_offset,
                });
            }
            if segment.byte_len == 0 {
                return Err(ChunkMapError::EmptySegment {
                    index: segment.index,
                });
            }
            next_offset = next_offset.checked_add(segment.byte_len).ok_or(
                ChunkMapError::SegmentSpanOverflow {
                    index: segment.index,
                },
            )?;
        }
        Ok(Self { group, segments })
    }

    /// The bytes this table spans — the end of its last segment, which is also the
    /// object's `size` (checked at decode, [`ChunkMapError::SizeSpanMismatch`]). Never
    /// overflows: [`Self::new`] rejected a tiling that could not be represented.
    pub fn span(&self) -> u64 {
        self.segments
            .last()
            .map_or(0, |last| last.byte_offset.saturating_add(last.byte_len))
    }

    /// The group this map's segments are keyed by.
    pub fn group(&self) -> &SegmentGroup {
        &self.group
    }

    /// The ordered segment table.
    pub fn segments(&self) -> &[SegmentRef] {
        &self.segments
    }

    /// How many segments the map has — always `segments().len()`, which is what the
    /// encoded `segment_count` field carries.
    pub fn segment_count(&self) -> u32 {
        self.segments.len() as u32
    }

    /// Validate a decoded `(group, segment_count, segments)` triple into a map — the
    /// **whole** structural check of the segmented shape, in one place and returning a
    /// typed error. The `Deserialize` impl routes through it (stringifying the error,
    /// as serde's `Error::custom` requires).
    ///
    /// The format's **segment-count maximum** needs no separate test here: it is
    /// [`MAX_SEGMENT_INDEX`] + 1, and [`Self::new`] rejects the first index past that
    /// space — which a root exceeding the count must contain, since the indices are
    /// exactly `0..segment_count`.
    fn from_wire(
        group: SegmentGroup,
        segment_count: u32,
        segments: Vec<SegmentRef>,
    ) -> std::result::Result<Self, ChunkMapError> {
        if segment_count as usize != segments.len() {
            return Err(ChunkMapError::SegmentCountMismatch {
                declared: segment_count,
                actual: segments.len(),
            });
        }
        Self::new(group, segments)
    }
}

/// The wire shape of [`SegmentedMap`] on **encode**, field order included:
/// `{"group":{"nonce":…,"epoch":…},"segment_count":…,"segments":[…]}`.
#[derive(Serialize)]
struct SegmentedMapWireOut<'a> {
    group: &'a SegmentGroup,
    segment_count: u32,
    segments: &'a [SegmentRef],
}

/// The wire shape of [`SegmentedMap`] on **decode** — same fields, owned.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SegmentedMapWireIn {
    group: SegmentGroup,
    segment_count: u32,
    segments: Vec<SegmentRef>,
}

impl Serialize for SegmentedMap {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        SegmentedMapWireOut {
            group: &self.group,
            segment_count: self.segment_count(),
            segments: &self.segments,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SegmentedMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = SegmentedMapWireIn::deserialize(deserializer)?;
        SegmentedMap::from_wire(wire.group, wire.segment_count, wire.segments)
            .map_err(DeError::custom)
    }
}

/// One **segment record** (`seg:<nonce>:<epoch>:<index>`, `0016:354`): that segment's
/// chunks and the byte span of the object they cover.
///
/// The `byte_len == sum(chunk.len)` invariant is enforced at decode, so the root's
/// segment table and the record can never disagree about how much of the object a
/// segment holds. The fields are **private** and there is no field-wise constructor:
/// the invariant holds for every value that exists (ADR-0045 / parse-don't-validate).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRecord {
    chunks: Vec<ChunkRef>,
    byte_offset: u64,
    byte_len: u64,
}

impl SegmentRecord {
    /// Build a segment record over `chunks` starting at `byte_offset`, deriving
    /// `byte_len` from the chunks themselves.
    ///
    /// **Checked**, not summed: a chunk list whose lengths overflow `u64` is rejected
    /// ([`ChunkMapError::SegmentLengthOverflow`]) rather than wrapping in a release
    /// build — a wrapped total is a `byte_len` the decode check would then happily
    /// confirm.
    pub fn new(
        chunks: Vec<ChunkRef>,
        byte_offset: u64,
    ) -> std::result::Result<Self, ChunkMapError> {
        let byte_len = checked_chunk_bytes(&chunks)?;
        Self::checked(chunks, byte_offset, byte_len)
    }

    /// The record's structural invariants, in one place: the chunk lengths total
    /// `byte_len` (the caller has already derived or read it), the segment is **not
    /// empty**, and the span it claims — `byte_offset + byte_len` — is representable.
    fn checked(
        chunks: Vec<ChunkRef>,
        byte_offset: u64,
        byte_len: u64,
    ) -> std::result::Result<Self, ChunkMapError> {
        if chunks.is_empty() || byte_len == 0 {
            return Err(ChunkMapError::EmptySegmentRecord {
                byte_offset,
                chunks: chunks.len(),
            });
        }
        if byte_offset.checked_add(byte_len).is_none() {
            return Err(ChunkMapError::SegmentSpanUnrepresentable {
                byte_offset,
                byte_len,
            });
        }
        Ok(Self {
            chunks,
            byte_offset,
            byte_len,
        })
    }

    /// Validate a decoded `(chunks, byte_offset, byte_len)` triple into a record — the
    /// decode's whole structural check, returning a typed error.
    pub(super) fn from_wire(
        chunks: Vec<ChunkRef>,
        byte_offset: u64,
        byte_len: u64,
    ) -> std::result::Result<Self, ChunkMapError> {
        let total = checked_chunk_bytes(&chunks)?;
        if total != byte_len {
            return Err(ChunkMapError::SegmentLengthMismatch {
                declared: byte_len,
                chunks: total,
            });
        }
        Self::checked(chunks, byte_offset, byte_len)
    }

    /// This segment's ordered chunks.
    pub fn chunks(&self) -> &[ChunkRef] {
        &self.chunks
    }

    /// The chunks, consumed.
    pub fn into_chunks(self) -> Vec<ChunkRef> {
        self.chunks
    }

    /// The first byte of the object this segment covers.
    pub fn byte_offset(&self) -> u64 {
        self.byte_offset
    }

    /// How many bytes it covers — the sum of its chunks' lengths.
    pub fn byte_len(&self) -> u64 {
        self.byte_len
    }
}

/// The total byte length of `chunks`, **checked**: overflow is an error, never a wrap.
/// One definition, used by both the constructor and the decode check, so the two can
/// never disagree about what "the chunks total" means.
pub(super) fn checked_chunk_bytes(chunks: &[ChunkRef]) -> std::result::Result<u64, ChunkMapError> {
    chunks
        .iter()
        .try_fold(0u64, |total, chunk| total.checked_add(chunk.len))
        .ok_or(ChunkMapError::SegmentLengthOverflow {
            chunks: chunks.len(),
        })
}

/// The wire shape of [`SegmentRecord`], field order included.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SegmentRecordWire {
    chunks: Vec<ChunkRef>,
    byte_offset: u64,
    byte_len: u64,
}

impl Serialize for SegmentRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        SegmentRecordWire {
            chunks: self.chunks.clone(),
            byte_offset: self.byte_offset,
            byte_len: self.byte_len,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SegmentRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = SegmentRecordWire::deserialize(deserializer)?;
        SegmentRecord::from_wire(wire.chunks, wire.byte_offset, wire.byte_len)
            .map_err(DeError::custom)
    }
}

/// Key for one segment record: `seg:<nonce>:<epoch>:<index>`, the index zero-padded to
/// [`SEG_INDEX_WIDTH`] digits.
///
/// **Fallible**, because the padding is not a formatting nicety: an index past
/// [`MAX_SEGMENT_INDEX`] would render `SEG_INDEX_WIDTH + 1` digits, which
/// [`parse_seg_key`] then rejects — a key that writes but never reads back. Refusing it
/// here keeps `parse_seg_key(seg_key(g, i)?) == (nonce, epoch, i)` total over every key
/// this module can produce. Decode enforces the same bound
/// ([`ChunkMapError::SegmentIndexUnaddressable`]), so a table that reached a value has
/// no index this can refuse.
pub fn seg_key(group: &SegmentGroup, index: u32) -> std::result::Result<Vec<u8>, ChunkMapError> {
    checked_segment_index(index)?;
    let mut key = seg_range_prefix(group);
    key.extend_from_slice(format!("{index:0width$}", width = SEG_INDEX_WIDTH).as_bytes());
    Ok(key)
}

/// The addressability rule for a segment index, **in one place**: an index the `seg:`
/// key grammar can both render at [`SEG_INDEX_WIDTH`] digits and parse back.
///
/// One definition, used by [`seg_key`] (which must not mint a key that reads back as
/// malformed) and by [`SegmentedMap::new`] (which must not admit a table naming a segment
/// no key can reach), so the two can never disagree about what "addressable" means.
fn checked_segment_index(index: u32) -> std::result::Result<(), ChunkMapError> {
    if index > MAX_SEGMENT_INDEX {
        return Err(ChunkMapError::SegmentIndexUnaddressable {
            index,
            max: MAX_SEGMENT_INDEX,
        });
    }
    Ok(())
}

/// The **bounded per-object range** a segmented map resolves through:
/// `seg:<nonce>:<epoch>:` (`0016:2463-2469`). Never a global `seg:` scan.
pub fn seg_range_prefix(group: &SegmentGroup) -> Vec<u8> {
    format!("seg:{}:{}:", group.nonce(), group.epoch()).into_bytes()
}

/// The prefix naming **every** epoch of one segment group: `seg:<nonce>:`.
///
/// Takes a [`SegmentNonce`], not a string, because this is the range a cleanup pass
/// deletes: a nonce carrying a `:` would render another generation's *epoch* range
/// (`seg:<nonce>:<epoch>:`) and take a live group's segments with it. See
/// [`SegmentNonce`].
pub fn seg_group_prefix(nonce: &SegmentNonce) -> Vec<u8> {
    format!("seg:{nonce}:").into_bytes()
}

/// Key for a segment-group reservation marker: `seggrp:<nonce>`.
pub fn seggrp_key(nonce: &SegmentNonce) -> Vec<u8> {
    format!("seggrp:{nonce}").into_bytes()
}

/// Parse a [`seg_key`] back into `(nonce, epoch, index)`, **strictly**: the index must
/// be exactly [`SEG_INDEX_WIDTH`] ASCII digits, so one segment has exactly one key and
/// a stray record cannot smuggle itself into a resolution under a second spelling.
pub fn parse_seg_key(key: &[u8]) -> std::result::Result<(SegmentNonce, u64, u32), ChunkMapError> {
    let malformed = || ChunkMapError::SegmentKeyMalformed {
        key: String::from_utf8_lossy(key).into_owned(),
    };
    let rest = std::str::from_utf8(key)
        .ok()
        .and_then(|k| k.strip_prefix("seg:"))
        .ok_or_else(malformed)?;
    let mut parts = rest.split(':');
    let nonce = parts.next().ok_or_else(malformed)?;
    let epoch = parts.next().ok_or_else(malformed)?;
    let index = parts.next().ok_or_else(malformed)?;
    if parts.next().is_some() || index.len() != SEG_INDEX_WIDTH {
        return Err(malformed());
    }
    // The parsed nonce comes back VALIDATED, so what a caller derives from a stored key
    // — the group's `seg:` range, its `seggrp:` marker — cannot be minted from a
    // spelling this grammar would have refused.
    let nonce = SegmentNonce::new(nonce).map_err(|_| malformed())?;
    // The epoch is CANONICAL decimal, parsed strictly rather than through `from_str`:
    // `u64::from_str` accepts `+7` and `007`, so a segment could be addressed by keys
    // that differ in bytes but agree in value — two spellings of one segment, which is
    // exactly what the fixed-width index rule exists to forbid.
    let epoch = parse_canonical_u64(epoch).ok_or_else(malformed)?;
    if !index.bytes().all(|b| b.is_ascii_digit()) {
        return Err(malformed());
    }
    let index: u32 = index.parse().map_err(|_| malformed())?;
    Ok((nonce, epoch, index))
}

/// A `u64` in **canonical** decimal: ASCII digits only (no sign), and no leading zero
/// unless the value *is* `0`. `None` for every other spelling.
fn parse_canonical_u64(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if text.len() > 1 && text.starts_with('0') {
        return None;
    }
    text.parse().ok()
}
