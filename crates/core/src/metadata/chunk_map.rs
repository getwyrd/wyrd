use super::*;

/// The durability scheme a chunk is stored under (ADR-0008 mixed-era data: the
/// scheme is recorded per chunk, so chunks written under different schemes read
/// correctly through one path).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EcScheme {
    /// A single fragment per chunk at index 0 (the M0 `replication(1)`/`none`
    /// behaviour).
    None,
    /// Reed-Solomon erasure coding: `k` data + `m` parity fragments per chunk
    /// (`k`/`m` are `u8` to match the v1 header's `ec_k`/`ec_m`).
    ReedSolomon {
        /// Data-fragment count.
        k: u8,
        /// Parity-fragment count.
        m: u8,
    },
}

/// One chunk in an inode's chunk map: its id, durability scheme, **logical length**
/// (the reader truncates to this after reconstruction, stripping shard padding), and
/// the **placement record** — the stable D-server holding each fragment.
///
/// `placement[i]` is the [`DServerId`] of the D server holding the fragment at index
/// `i` (proposal 0005, "The placement record", M3.1): recorded at the write commit
/// point and consumed by the read path **in place of** M2's stateless `index % n`, so
/// a fragment a custodian has *moved* is still resolved. It is **additive** metadata
/// on a never-yet-deployed schema (`#[serde(default)]`), so an inode written before
/// the field decodes with an empty vector and the read falls back to the identity
/// placement (M0–M2 read through the same path).
///
/// (Carrying a `Vec` makes `ChunkRef` no longer `Copy`; the chunk map is cloned
/// where ownership is needed.)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkRef {
    /// The chunk's id (shared by all its fragments).
    pub id: ChunkId,
    /// How the chunk is fragmented.
    pub scheme: EcScheme,
    /// The chunk's logical (pre-coding) length in bytes.
    pub len: u64,
    /// The stable D-server id holding each fragment, by fragment index (length `n`).
    /// Empty on a pre-M3 record; the read path then resolves by fragment index.
    #[serde(default)]
    pub placement: Vec<DServerId>,
}

impl ChunkRef {
    /// The total number of fragments this chunk has, derived from its EC scheme:
    /// `EcScheme::None` → 1; `EcScheme::ReedSolomon { k, m }` → `k + m`. This is
    /// the authoritative fragment count shared by the read path, GC, scrub, and
    /// reconstruction — the single source of truth for "how many fragments does this
    /// chunk have?"
    pub fn fragment_count(&self) -> u16 {
        match self.scheme {
            EcScheme::None => 1,
            EcScheme::ReedSolomon { k, m } => u16::from(k) + u16::from(m),
        }
    }

    /// The D server holding fragment `index` of this chunk, applying the
    /// **identity-placement fallback** for pre-M3 / mixed-era records whose
    /// `placement` vector is empty or shorter than `n` (decoded via
    /// `#[serde(default)]`): if `placement[index]` is absent, the fragment resolves
    /// to D-server `index`. This is the **single authoritative placement-resolution
    /// definition** for the read path (`read.rs:fragment_dserver`), GC
    /// (`gc.rs:referenced_fragments`), scrub, reconstruction
    /// (`reconstruction.rs:assess`), and rebalance (`rebalance.rs:plan_evacuations`),
    /// so placement semantics cannot drift across callers.
    pub fn placed_dserver(&self, index: u16) -> DServerId {
        self.placement
            .get(index as usize)
            .copied()
            .unwrap_or(u64::from(index))
    }

    /// Every fragment of this chunk, resolved to its holding D server: the full
    /// `0..fragment_count()` index space, each index resolved through
    /// [`Self::placed_dserver`] (ADR-0040 decision 1, the normative expansion rule).
    /// This is *the* "walk every fragment to its holding D-server" call (ADR-0040
    /// decision 2) — the single definition every read-expansion consumer draws from
    /// instead of open-coding `(0..fragment_count()).map(|i| placed_dserver(i))`
    /// itself: GC's `referenced_fragments` (`gc.rs`), reconstruction's `assess`
    /// (`reconstruction.rs`), and rebalance's `plan_evacuations` (`rebalance.rs`).
    ///
    /// Deliberately **liberal**, like `placed_dserver`: it applies the identity
    /// fallback unconditionally and does not validate `placement`'s length, so it is
    /// infallible and safe for the read path. A malformed (non-empty, wrong-length)
    /// vector is a maintenance-loop concern (ADR-0040 decisions 3–4) — classifying and
    /// rejecting one *before* expansion is a separate, fallible companion
    /// (`checked_fragments()` / `placement_is_valid()`, #348), not a property of this
    /// helper.
    pub fn fragments(&self) -> impl Iterator<Item = (u16, DServerId)> + '_ {
        (0..self.fragment_count()).map(move |i| (i, self.placed_dserver(i)))
    }

    /// Whether the committed `placement` vector is **well-formed** — the single
    /// classifier the maintenance loops share (ADR-0040 decision 3, the "liberal read,
    /// strict maintenance" boundary). A committed `placement` is valid **iff** it is
    /// **empty** (pre-M3 / mixed-era → identity fallback) **or** its length equals
    /// [`Self::fragment_count`] (an explicit full-length record). Any other non-empty
    /// length is **malformed**: no writer emits it (the write path always commits a
    /// full-length vector; `#[serde(default)]` only ever yields empty), so in practice
    /// it can only mean truncation or corruption.
    ///
    /// This is the strict counterpart to the deliberately liberal [`Self::fragments`]
    /// expansion (#348): the read path stays liberal via `fragments()`, while a
    /// maintenance loop consults this gate (or [`Self::checked_fragments`]) *before*
    /// expanding, so a malformed vector is never silently identity-filled.
    pub fn placement_is_valid(&self) -> bool {
        self.placement.is_empty() || self.placement.len() == self.fragment_count() as usize
    }

    /// The **strict** companion to [`Self::fragments`]: the same full-index-space
    /// expansion, but only **after** classifying the committed `placement` (ADR-0040
    /// decision 4). A valid vector (empty or full-length) expands exactly as
    /// `fragments()` does; a **malformed** one (non-empty, `len != fragment_count()`) is
    /// rejected with [`MalformedPlacement`] *before* any expansion, so no identity entry
    /// is ever fabricated for its missing tail.
    ///
    /// Every maintenance loop resolves committed placement through this gate — GC/scrub
    /// treat a malformed chunk as fully referenced and audit it; reconstruction/rebalance
    /// skip it and flag NEEDS-HUMAN — while the read path keeps using the infallible
    /// `fragments()` (availability first).
    pub fn checked_fragments(
        &self,
    ) -> std::result::Result<impl Iterator<Item = (u16, DServerId)> + '_, MalformedPlacement> {
        if self.placement_is_valid() {
            Ok(self.fragments())
        } else {
            Err(MalformedPlacement {
                expected: self.fragment_count(),
                actual: self.placement.len(),
            })
        }
    }
}

/// A committed `placement` vector classified as **malformed** by
/// [`ChunkRef::checked_fragments`] (ADR-0040 decision 3): non-empty but of a length
/// other than the chunk's [`ChunkRef::fragment_count`]. It carries the mismatch so a
/// maintenance loop can surface it as an operator signal (audit event / NEEDS-HUMAN).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MalformedPlacement {
    /// The fragment count the chunk's [`EcScheme`] requires (`fragment_count()`).
    pub expected: u16,
    /// The actual length of the committed `placement` vector.
    pub actual: usize,
}

/// A structural violation of the segmented chunk-map shape.
///
/// Every variant is raised **at decode** (a stored record is parsed into a value that
/// cannot be malformed — ADR-0045, parse-don't-validate) or by a caller that met
/// [`ChunkMap::Segmented`] at a site this slice has not wired a resolver for yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkMapError {
    /// A segment-group nonce that is not exactly [`SEG_NONCE_HEX_LEN`] lowercase hex
    /// characters — it would key a `seg:` range no writer can reproduce.
    NonceNotHex {
        /// The rejected nonce.
        nonce: String,
    },
    /// A segmented map naming no segments: an empty map is the flat shape, not this
    /// one.
    NoSegments,
    /// `segment_count` disagrees with the number of `segments` present.
    SegmentCountMismatch {
        /// The `segment_count` the record declares.
        declared: u32,
        /// How many `SegmentRef`s it actually carries.
        actual: usize,
    },
    /// The segment indices are not exactly `0..segment_count` in ascending order — a
    /// duplicate, a gap, or an out-of-order entry.
    SegmentIndexOutOfOrder {
        /// The position in the `segments` list.
        position: usize,
        /// The index found there.
        found: u32,
    },
    /// A segment index past [`MAX_SEGMENT_INDEX`] — the `seg:` key grammar cannot
    /// address it, so its record is unreachable for every consumer, forever. Because
    /// indices are exactly `0..segment_count`, this is equally the format's maximum
    /// **segment count**: a root naming more segments than the key space holds is
    /// rejected as a whole rather than decoded into a map only part of which resolves.
    SegmentIndexUnaddressable {
        /// The first index that has no canonical key.
        index: u32,
        /// The largest index the key space can address ([`MAX_SEGMENT_INDEX`]).
        max: u32,
    },
    /// The segments do not tile the object contiguously from byte 0: this one's
    /// `byte_offset` is not the end of its predecessor (a gap, an overlap, or a
    /// non-monotonic offset).
    SegmentsNotContiguous {
        /// The offending segment's index.
        index: u32,
        /// The offset the tiling requires.
        expected: u64,
        /// The offset the record carries.
        found: u64,
    },
    /// A segment covering no bytes — it can hold no chunk, so it can only be
    /// corruption.
    EmptySegment {
        /// The offending segment's index.
        index: u32,
    },
    /// A root segment table whose byte spans **overflow `u64`** when tiled.
    SegmentSpanOverflow {
        /// The segment at which the running offset overflowed.
        index: u32,
    },
    /// A **segment record** carrying no chunks, or no bytes.
    EmptySegmentRecord {
        /// The first byte of the object the empty record claimed to cover.
        byte_offset: u64,
        /// How many chunks it carried (0, or a list whose lengths sum to 0).
        chunks: usize,
    },
    /// A **segment record** whose own extent does not exist: `byte_offset + byte_len`
    /// overflows `u64`, so the record claims a last byte no offset can address.
    SegmentSpanUnrepresentable {
        /// The first byte the record claims.
        byte_offset: u64,
        /// The length it claims from there.
        byte_len: u64,
    },
    /// A segment record whose chunks' lengths do not sum to its declared `byte_len`.
    SegmentLengthMismatch {
        /// The declared byte length.
        declared: u64,
        /// The sum of the record's chunk lengths.
        chunks: u64,
    },
    /// A segment record whose chunk lengths **overflow `u64`** when summed. The sum is
    /// checked rather than wrapped: an unchecked aggregate would wrap in a release
    /// build to a small total that could then *match* a forged `byte_len` — admitting a
    /// structurally impossible record as a value.
    SegmentLengthOverflow {
        /// How many chunks the record carries.
        chunks: usize,
    },
    /// A key under the `seg:` prefix that is not a well-formed segment key (a
    /// wrong-width index, a missing field, a non-canonical epoch).
    SegmentKeyMalformed {
        /// The rejected key, lossily rendered.
        key: String,
    },
    /// A segmented root whose segment table does not span exactly
    /// [`InodeRecord::size`] bytes. The table is the object's byte index, so a
    /// disagreement is structural corruption, not a contextual detail.
    SizeSpanMismatch {
        /// The `size` the root declares.
        size: u64,
        /// The bytes its segment table actually spans.
        span: u64,
    },
    /// A caller met [`ChunkMap::Segmented`] at a `.chunk_map` site this slice has not
    /// wired a resolver for (#649-#651): nothing publishes a segmented map yet, so this
    /// is unreachable in production today, but every read site fails closed here rather
    /// than silently treating the map as empty.
    SegmentedMapUnsupported {
        /// The call site that met it, for diagnostics.
        operation: &'static str,
    },
    /// A root's segment table names more segments than [`MAX_ROOT_SEGMENTS`] allows,
    /// **while the root still names that generation**.
    ///
    /// Refused at **resolve** time (where the table becomes a bounded read,
    /// [`resolve_chunk_map`]), not at decode: the ceiling is a derived capacity constant
    /// this deployment chooses, not a structural invariant of the stored format
    /// (ADR-0045's liberal-on-read boundary — see [`MAX_ROOT_SEGMENTS`]'s own doc). The
    /// table is the root's own claim, so one past the ceiling is refused **before a
    /// single row of its range is read**, never clamped to the ceiling and read partway.
    ///
    /// Like every other resolve anomaly it goes through the resolve-retry arbiter first:
    /// a caller resolving a snapshot the store has since moved off restarts onto the live
    /// root instead, so an over-ceiling *retired* root can never fail the read of an
    /// object whose live generation is fine.
    TooManySegments {
        /// How many segments the table declares.
        segments: usize,
    },
    /// A record under the group's `seg:` range at an index the root's segment table
    /// does not name — an index at or past `segment_count`.
    SegmentUnknown {
        /// The group nonce.
        nonce: String,
        /// The group's fence epoch.
        epoch: u64,
        /// The unnamed index.
        index: u32,
    },
    /// A segment the root's table names is **absent** from its group's `seg:` range
    /// while the root still names that exact generation: a live generation never loses
    /// a segment, so this is an invariant violation and is **fail-closed**
    /// (`0016:2463-2471`) — never a torn or partial read.
    SegmentAbsent {
        /// The group nonce.
        nonce: String,
        /// The group's fence epoch.
        epoch: u64,
        /// The missing segment's index.
        index: u32,
    },
    /// A segment record's own byte extent disagrees with the [`SegmentRef`] the root's
    /// table carries for it, while the root still names that generation.
    SegmentBoundsMismatch {
        /// The segment's index.
        index: u32,
        /// The `(byte_offset, byte_len)` the root's table names.
        root: (u64, u64),
        /// The `(byte_offset, byte_len)` the segment record itself carries.
        segment: (u64, u64),
    },
    /// A record under the group's `seg:` range whose **value** is larger than the value
    /// ceiling every backend inherits ([`MAX_VALUE_BYTES`]), while the root still names
    /// that generation.
    ///
    /// What this refusal *is*: the resolver will neither **decode** such a row nor
    /// **retain** it, so nothing downstream of here is sized by it. What it is **not**:
    /// a claim that no memory was spent on it. Values arrive from the seam already
    /// materialised — [`MetadataStore::scan_page`] hands back `Vec<(Vec<u8>, Bytes)>`
    /// and [`MetadataStore::get`] an `Option<Bytes>` — so the byte a store commits to a
    /// caller's heap is committed before any caller can look at it. Bounding *that* is
    /// the seam's, not this function's (the trait inherits each backend's native value
    /// limit and surfaces it as `Err`, `crates/traits/src/lib.rs:995-999`); it is
    /// tracked as getwyrd/wyrd#674 and is deliberately not chased with a mechanism here.
    /// A store that refuses the value itself ([`wyrd_traits::ValueCeilingExceeded`]) is
    /// answered with this same variant, carrying the length and ceiling the store named.
    ///
    /// The ceiling is the **value** ceiling `V`, twice the `V / 2` a publishable segment
    /// value is bounded by (`0016:1467`, the `MAX_SEG_CHUNKS` row), so no record a
    /// conforming publication could have written is ever refused by it — and like every
    /// other resolve anomaly it goes through the resolve-retry arbiter first, so an
    /// oversized row in a *retired* generation restarts the read instead of failing it.
    SegmentValueOverCeiling {
        /// The segment's index.
        index: u32,
        /// The value's size in bytes.
        bytes: usize,
        /// The ceiling it passed ([`MAX_VALUE_BYTES`]).
        ceiling: usize,
    },
    /// A record under the group's `seg:` range could not be decoded at all, while the
    /// root still names that generation.
    SegmentRecordUndecodable {
        /// The segment's index.
        index: u32,
        /// What the decode could not do with the bytes.
        detail: String,
    },
    /// The **root record itself** could not be decoded, on a read a resolve makes of it for
    /// itself: the settle-read that decides whether an anomaly is a concurrent retirement,
    /// the re-read a restart begins with ([`resolve_current_chunk_map`]), or any read of the
    /// root a lookup by name makes, its first included ([`resolve_named_chunk_map`],
    /// [`resolve_named_record`]: no caller decodes that root before the lookup does).
    ///
    /// The [`Self::SegmentRecordUndecodable`] rule one level up, and it exists for the same
    /// reason: a record whose own bytes will not parse is **this object's** fault and no
    /// store's, so it is described as a chunk-map anomaly rather than escaping as whatever
    /// error the decoder happened to raise. A maintenance pass classifies by that
    /// distinction — an object-local fault contains to the object, a store fault ends the
    /// pass — and an untyped decode error reaching it reads as a fleet-wide store outage,
    /// which stops every *healthy* object's protection over one damaged record
    /// (`crates/custodian/src/gc.rs`'s reference build).
    ///
    /// A root the store itself refuses as past the value ceiling
    /// ([`wyrd_traits::ValueCeilingExceeded`]) is the same fault on the re-reads by **id**. A
    /// lookup by name reports the store's own error for it instead, since its caller acts on
    /// the bytes and none were returned.
    ///
    /// Fail closed, never "this object owns no bytes": a by-id caller's own first decode of a
    /// root is its own to classify, and this covers only the reads the resolver makes for
    /// itself.
    RootRecordUndecodable {
        /// What the decode could not do with the bytes, or how the store refused them.
        detail: String,
    },
    /// A resolve that kept meeting a **superseded** generation: each restart re-read the
    /// root and found the generation it named already replaced again, past
    /// [`MAX_RESOLVE_RESTARTS`] attempts. Fail closed — answering "this object owns no
    /// bytes" after giving up is exactly the data-loss shape decision 7(h) forbids.
    ///
    /// Only a **supersede** spends an attempt. A root the re-read finds **absent** is a
    /// deletion, not churn: nothing later exists to restart onto, so it answers "no such
    /// object" where it is seen and never reaches this variant. Collapsing the two would
    /// report a plain delete as an unsettled map whenever it landed on the last allowed
    /// attempt (`0016:2452-2471`).
    MapResolutionUnstable {
        /// How many restarts were spent.
        attempts: usize,
    },
}

impl fmt::Display for ChunkMapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonceNotHex { nonce } => write!(
                f,
                "segment-group nonce is not {SEG_NONCE_HEX_LEN} lowercase hex characters: {nonce:?}"
            ),
            Self::NoSegments => write!(f, "segmented chunk map names no segments"),
            Self::SegmentCountMismatch { declared, actual } => write!(
                f,
                "segment_count {declared} disagrees with {actual} segments present"
            ),
            Self::SegmentIndexOutOfOrder { position, found } => write!(
                f,
                "segment index {found} at position {position}: indices must be 0..segment_count, ascending, with no gap or duplicate"
            ),
            Self::SegmentIndexUnaddressable { index, max } => write!(
                f,
                "segment index {index} exceeds the {SEG_INDEX_WIDTH}-digit `seg:` key space (max {max}): its record could never be addressed"
            ),
            Self::SegmentsNotContiguous {
                index,
                expected,
                found,
            } => write!(
                f,
                "segment {index} starts at byte {found}, not {expected}: segments must tile the object contiguously"
            ),
            Self::EmptySegment { index } => write!(f, "segment {index} covers no bytes"),
            Self::SegmentSpanOverflow { index } => write!(
                f,
                "segment table overflows u64 at segment {index}: the tiling cannot be represented"
            ),
            Self::EmptySegmentRecord {
                byte_offset,
                chunks,
            } => write!(
                f,
                "segment record at byte {byte_offset} carries {chunks} chunks covering no bytes"
            ),
            Self::SegmentSpanUnrepresentable {
                byte_offset,
                byte_len,
            } => write!(
                f,
                "a segment record at byte {byte_offset} claiming {byte_len} bytes ends past u64: its extent cannot be represented"
            ),
            Self::SegmentLengthMismatch { declared, chunks } => write!(
                f,
                "segment declares byte_len {declared} but its chunks total {chunks} bytes"
            ),
            Self::SegmentLengthOverflow { chunks } => write!(
                f,
                "segment's {chunks} chunk lengths overflow u64 when summed — rejected, never wrapped"
            ),
            Self::SegmentKeyMalformed { key } => write!(f, "malformed segment key: {key:?}"),
            Self::SizeSpanMismatch { size, span } => write!(
                f,
                "inode declares size {size} but its segment table spans {span} bytes"
            ),
            Self::SegmentedMapUnsupported { operation } => write!(
                f,
                "{operation} met a segmented chunk map, which this build cannot yet resolve"
            ),
            Self::TooManySegments { segments } => write!(
                f,
                "segment table names {segments} segments, over the {MAX_ROOT_SEGMENTS}-segment resolve ceiling: refused before its range was read"
            ),
            Self::SegmentUnknown {
                nonce,
                epoch,
                index,
            } => write!(
                f,
                "seg:{nonce}:{epoch}:{index:0width$} exists but the root's table does not name it",
                width = SEG_INDEX_WIDTH
            ),
            Self::SegmentAbsent {
                nonce,
                epoch,
                index,
            } => write!(
                f,
                "seg:{nonce}:{epoch}:{index:0width$} is absent while the root still names this generation",
                width = SEG_INDEX_WIDTH
            ),
            Self::SegmentBoundsMismatch {
                index,
                root,
                segment,
            } => write!(
                f,
                "segment {index}: the root's table names ({}, {}) but the record carries ({}, {})",
                root.0, root.1, segment.0, segment.1
            ),
            Self::SegmentValueOverCeiling {
                index,
                bytes,
                ceiling,
            } => write!(
                f,
                "segment {index}'s record is {bytes} bytes, over the {ceiling}-byte value ceiling: neither decoded nor retained"
            ),
            Self::SegmentRecordUndecodable { index, detail } => {
                write!(f, "segment {index} could not be decoded: {detail}")
            }
            Self::RootRecordUndecodable { detail } => {
                write!(f, "the object's root record could not be decoded: {detail}")
            }
            Self::MapResolutionUnstable { attempts } => write!(
                f,
                "the chunk map kept resolving to a retired generation after {attempts} restarts"
            ),
        }
    }
}

impl std::error::Error for ChunkMapError {}

/// An inode's chunk map: the ordered chunk list itself (**flat**), or the segment table
/// that names it (**segmented**) — proposal 0016 decision 7(a).
///
/// Discriminated by JSON type, so the flat shape is **byte-identical to the pre-0016
/// encoding in both directions** and every `require(key, encode(prior))` CAS in this
/// module keeps matching the bytes already in the store. Making the two shapes one
/// value (rather than a flat list plus an optional sidecar) is what stops a consumer
/// from resolving one shape and silently seeing nothing in the other.
///
/// **A consumer never reads this field directly to get an object's chunks** once a
/// resolver exists (#649); until then, [`Self::as_flat`] is the only sanctioned read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkMap {
    /// The ordered chunk list inline — a JSON array, exactly as every record before
    /// proposal 0016 wrote it.
    Flat(Vec<ChunkRef>),
    /// The chunks live in `seg:<nonce>:<epoch>:<index>` records; the root carries the
    /// group identity and the segment table.
    Segmented(SegmentedMap),
}

impl ChunkMap {
    /// The inline chunk list, or `None` when the map is segmented (whose chunks live in
    /// `seg:` records this slice has no resolver for yet).
    pub fn as_flat(&self) -> Option<&[ChunkRef]> {
        match self {
            Self::Flat(chunks) => Some(chunks),
            Self::Segmented(_) => None,
        }
    }

    /// The segment table, or `None` when the map is flat.
    pub fn segmented(&self) -> Option<&SegmentedMap> {
        match self {
            Self::Flat(_) => None,
            Self::Segmented(map) => Some(map),
        }
    }

    /// Whether the map is segmented.
    pub fn is_segmented(&self) -> bool {
        matches!(self, Self::Segmented(_))
    }
}

impl Default for ChunkMap {
    fn default() -> Self {
        Self::Flat(Vec::new())
    }
}

impl From<Vec<ChunkRef>> for ChunkMap {
    /// The one-line conversion every **flat** construction site goes through, so the
    /// shape change stays mechanical at the call sites.
    fn from(chunks: Vec<ChunkRef>) -> Self {
        Self::Flat(chunks)
    }
}

impl Serialize for ChunkMap {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Flat(chunks) => chunks.serialize(serializer),
            Self::Segmented(map) => map.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ChunkMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ByJsonType;

        impl<'de> Visitor<'de> for ByJsonType {
            type Value = ChunkMap;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a flat chunk array or a segmented chunk-map object")
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                seq: A,
            ) -> std::result::Result<ChunkMap, A::Error> {
                Deserialize::deserialize(serde::de::value::SeqAccessDeserializer::new(seq))
                    .map(ChunkMap::Flat)
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<ChunkMap, A::Error> {
                Deserialize::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(ChunkMap::Segmented)
            }
        }

        deserializer.deserialize_any(ByJsonType)
    }
}
