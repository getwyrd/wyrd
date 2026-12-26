use std::future::Future;

use super::stored_value::{refusal_of, RefusedValue};
use super::*;

// ---------------------------------------------------------------------------
// Chunk-map RESOLUTION (proposal 0016 decision 7(e)/(h), issue #649)
// ---------------------------------------------------------------------------
//
// #648 landed the segmented SHAPE with no reader: every pre-existing `.chunk_map` site
// above treats `ChunkMap::Segmented` as `ChunkMapError::SegmentedMapUnsupported`. This
// section is the ONE way a consumer that can reach the store turns a committed inode
// into its ordered chunk list (decision 7(e)) — `read.rs`'s placement-aware entries and
// the gateway's streaming/ranged reads go through it; the custodian's maintenance passes
// still fail closed until #650/#651 adopt it.
//
// WHAT IS BOUNDED HERE, AND WHAT IS NOT.
//
// * The WORK a record can demand of a reader IS this caller's, and is bounded three
//   ways: a table naming more than `MAX_ROOT_SEGMENTS` segments is refused *before its
//   range is read at all*; the range read is the group's own `seg:<nonce>:<epoch>:`
//   prefix, never a global `seg:` scan (`0016:2393-2400`); and each page asks for
//   `SEGMENT_PAGE_LIMIT` rows — this reader's constant, never the root's claim, so no
//   record sizes a page.
// * The BYTES a read materialises are NOT bounded here, and cannot be: `scan_page`
//   returns `Vec<(Vec<u8>, Bytes)>` and `get` returns `Option<Bytes>`, so a value is
//   already in the caller's heap when it arrives (`crates/traits/src/lib.rs:1105`,
//   `:1017`). The trait assigns that bound to the seam — a backend's native limits are
//   inherited and surface as `Err` (`crates/traits/src/lib.rs:995-999`) — and it is
//   tracked as getwyrd/wyrd#674. `SegmentValueOverCeiling` below is therefore exactly
//   what its doc says: this resolver will not decode or retain an over-ceiling row. It
//   is NOT a claim that no memory was spent on one. A store that refuses such a value
//   itself (`ValueCeilingExceeded`) hands back its key and length instead, and every read
//   here gives that row the answer it gives an over-ceiling or undecodable one.
// * The TIME an await may take is the BACKEND's: "a backend must bound its own waiting
//   rather than block a caller forever on an unreachable cluster"
//   (`crates/traits/src/lib.rs:1000-1012`), which is why each networked driver imposes
//   its own (`crates/metadata-fdb/src/lib.rs:78-89`,
//   `crates/metadata-tikv/src/lib.rs:143-172`) and the embedded one needs none.
//   `wyrd-core` holds no runtime dependency to spend a caller-side deadline from
//   (ADR-0009; `crates/core/Cargo.toml:11-15` keeps core executor-free), and no other
//   metadata call in this module wraps one.

/// The most rows one page of a group's `seg:` range asks for — **this reader's
/// constant**, not the root's claim.
///
/// A root's segment table may not size the page spent on its behalf: passing the
/// claimed segment count would let a record set the transient cost of one round trip,
/// which is the record bounding the reader rather than the other way round. A fixed
/// bound caps that cost at a constant and costs at most
/// `MAX_ROOT_SEGMENTS / SEGMENT_PAGE_LIMIT` extra round trips for the largest table the
/// ceiling admits.
///
/// The walk terminates on the paging contract, not on this number: the cursor is
/// exclusive and strictly advancing (clause 2/3, `crates/traits/src/lib.rs:1105`) and
/// every row this resolver keeps has a distinct parsed index below the root's claim, so
/// a group's range costs at most `claim + 1` rows however they are paged — the first row
/// the table cannot account for ends the walk where it is found. Those clauses are not
/// taken on trust: the shared `wyrd-metadata-conformance` suite asserts each of them on
/// every backend (`crates/traits/src/lib.rs:1105`, `0016:2653-2666`), which is why this
/// resolver needs no page counter of its own on top of them.
pub const SEGMENT_PAGE_LIMIT: usize = 128;

/// How many times [`resolve_current_chunk_map`] re-reads the root before giving up. Each
/// restart means the generation just read was retired *again* under it; past this many
/// the honest answer is a typed error, never "this object owns no bytes" (decision 7(h)).
/// The name-addressed lookups ([`resolve_named_chunk_map`], [`resolve_named_record`]) make a
/// first attempt and this many restarts from the name before [`NameBindingUnstable`].
pub const MAX_RESOLVE_RESTARTS: usize = 3;

/// One resolved chunk map: the **ordered** chunk list, and the root generation it was
/// resolved from (proposal 0016 decision 7(e)).
///
/// The record rides along because it is the only honest source of a read's framing: a
/// resolve that restarted onto the live root ([`resolve_chunk_map`], decision 7(h))
/// answers chunks the caller's own snapshot does not describe, so a caller taking
/// `size`/`etag`/`modified` from its snapshot would frame the new bytes with the retired
/// generation's headers. Both fields are [`Cow`]s so the ordinary case — a flat map on a
/// snapshot that is still live — copies neither.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedChunkMap<'a> {
    /// The generation the chunks came from: the caller's own snapshot, or the live root
    /// a retired resolution restarted onto.
    pub record: Cow<'a, InodeRecord>,
    /// That generation's ordered chunk list.
    pub chunks: Cow<'a, [ChunkRef]>,
}

/// What resolving one generation produced: its answer, or the reason the resolution was
/// dropped without one (decision 7(h), `0016:2452-2471`).
///
/// The two dropped arms are **not** the same answer, and collapsing them is a data-shape
/// bug rather than a nicety: a superseded generation has a live successor to restart onto,
/// a deleted one has none. Only the first is churn worth spending a restart on; the second
/// is already the final answer every consumer reads as "no such object". Told apart here,
/// once, so no caller has to re-derive it from a bare `None`.
enum Resolution<T> {
    /// The generation resolved.
    Answer(T),
    /// The root has moved on to a **different** generation: the read restarts onto it. An
    /// overwrite is not a deletion, so answering "no such object" here would 404 an object
    /// that never stopped existing.
    Superseded,
    /// The root is **absent**: the object has no live committed generation, and there is
    /// no later one to restart onto. Terminal — it never spends a restart, so a delete
    /// racing the last allowed attempt still answers "no such object" instead of
    /// [`ChunkMapError::MapResolutionUnstable`].
    Gone,
}

impl<T> Resolution<T> {
    /// Carry a dropped arm across a change of answer type, mapping the answer with `f` —
    /// so a stage that reshapes what was resolved cannot accidentally reshape *why* a
    /// resolution was dropped.
    fn map<U>(self, f: impl FnOnce(T) -> U) -> Resolution<U> {
        match self {
            Self::Answer(answer) => Resolution::Answer(f(answer)),
            Self::Superseded => Resolution::Superseded,
            Self::Gone => Resolution::Gone,
        }
    }
}

/// What the **current** root says about `group` — the re-read the resolve-retry rule turns
/// on (`0016:2463-2471`). `Ok(None)` means the root still names this exact generation, so
/// an anomaly under it is that generation's own fault; otherwise the generation has been
/// dropped and the arm says **how**, because the two answers differ: overwritten
/// ([`Resolution::Superseded`], restart) or deleted ([`Resolution::Gone`], terminal).
///
/// A root whose own bytes will not **decode** is neither answer: nothing can be said about
/// which generation it names. That is the object's own fault and no store's, so it fails
/// closed as [`ChunkMapError::RootRecordUndecodable`] ([`read_root_record`]) — typed, so
/// a maintenance pass contains it to this object instead of reading it as a store outage.
/// One the store refuses as too large to read is the same.
///
/// Generic in the answer type it never produces: with no `T` in scope this cannot build a
/// [`Resolution::Answer`], so "the root re-read decided the map" is unrepresentable, and
/// the arm composes straight into whichever stage asked.
async fn root_dropped<T>(
    store: &dyn MetadataStore,
    root_key: &[u8],
    group: &SegmentGroup,
) -> Result<Option<Resolution<T>>> {
    let Some(current) = read_root_record(store, root_key).await? else {
        // Deleted, not overwritten. A restart would re-read the same absent root, so
        // spending one buys nothing — and on the last allowed attempt it would report an
        // ordinary delete as a map that will not settle.
        return Ok(Some(Resolution::Gone));
    };
    if current.chunk_map.segmented().map(SegmentedMap::group) == Some(group) {
        return Ok(None);
    }
    // The root still exists but names something else — a different group, or a flat map.
    Ok(Some(Resolution::Superseded))
}

/// The resolve-retry rule's arbiter (`0016:2463-2471`, decision 7(h)): given an anomaly
/// in a group's `seg:` range, decide whether it is a **concurrent retirement** (the root
/// moved off this generation — the dropped arm [`root_dropped`] names, restart or
/// not-found) or an **invariant violation** on a generation the root still names
/// (`Err(fault)`, fail closed, never a torn map).
///
/// Every anomaly [`read_segments`] can meet — a table past the reader's ceiling, a row
/// the root does not name, a key the `seg:` grammar refuses, a value past the per-record
/// ceiling, a named segment that is absent, one that will not decode, one whose extent
/// disagrees with the root — comes through here rather than being judged where it was
/// noticed: they share one benign cause (the generation the caller holds was retired,
/// its records mid-deletion), and deciding any of them locally would turn an ordinary
/// overwrite into a hard read failure for the reader racing it. That is why
/// [`read_group_range`] hands back a described [`GroupRange::Anomaly`] instead of raising
/// one: there is exactly ONE place in this module that answers "retired, or corrupt?".
async fn retired_or<T>(
    store: &dyn MetadataStore,
    root_key: &[u8],
    group: &SegmentGroup,
    fault: ChunkMapError,
) -> Result<Resolution<T>> {
    match root_dropped(store, root_key, group).await? {
        // The root moved off this generation while it was being read: not this reader's
        // fault to raise, and which dropped arm it is was decided by what the re-read saw.
        Some(dropped) => Ok(dropped),
        // The root still names THIS generation, and either its own table is past the
        // reader's ceiling or its range does not hold exactly what that table says it
        // does. A live generation neither loses a segment nor grows one, so this is
        // corruption or a protocol violation — fail closed, for this object only.
        None => Err(fault.into()),
    }
}

/// The outcome of walking a segment group's own range.
enum GroupRange {
    /// Every row under the range, keyed by its **parsed** index — none past the root's
    /// claim.
    Rows(BTreeMap<u32, Bytes>),
    /// The range cannot be answered as the root's table describes it. Carried back as a
    /// *described* anomaly rather than raised here, so [`read_segments`] settles it
    /// through the one resolve-retry arbiter ([`retired_or`]).
    Anomaly(ChunkMapError),
}

/// Read one segment group's own range, `seg:<nonce>:<epoch>:`, in bounded pages — the
/// single place anything in this module reads a group's `seg:` records
/// (`0016:2393-2400`; never a global `seg:` scan, never another group's or another
/// epoch's).
///
/// [`MetadataStore::scan`] is complete-or-fail-loud at `SCAN_CAP`
/// (`crates/traits/src/lib.rs:286`): a damaged or half-retired generation whose range
/// holds more records than any root names would either buffer all of them or fail the
/// whole call with a STORE error, which per-object containment cannot catch — one
/// damaged object would then end a fleet-wide maintenance pass. So the range is read
/// with [`MetadataStore::scan_page`] (`crates/traits/src/lib.rs:1105`, #634/PR #645),
/// [`SEGMENT_PAGE_LIMIT`] rows at a time.
///
/// `accounted` — the root's own claim — is refused above [`MAX_ROOT_SEGMENTS`] **before
/// the first page is asked for** (`0016:2432-2440`). That refusal is *described* like
/// every other anomaly, not raised here: an over-ceiling table is one more shape a reader
/// can meet on a generation retired under it, and deciding it locally would answer
/// [`ChunkMapError::TooManySegments`] for an object whose live generation resolves
/// perfectly. Settling it costs one **root** `get` ([`retired_or`]) and never a range
/// read, so the refusal stays unread either way.
///
/// A row past the claim, a key this module's grammar refuses, or a value past
/// [`MAX_VALUE_BYTES`] ends the walk where it is met — so the rows this function keeps
/// are at most the root's claim, and the pages it asks for at most one more than
/// `claim / SEGMENT_PAGE_LIMIT`. (What the store has already spent materialising a page
/// it hands back is the seam's bound, not this walk's — getwyrd/wyrd#674.)
///
/// Rows are collected into a [`BTreeMap`] keyed by their **parsed** index — never the
/// order a page returned them in: the paging contract states byte-lexicographic key
/// order (`crates/traits/src/lib.rs:1105` clause 1), but the fixed-width key is a
/// debuggability property, not a licence for this resolver to lean on it.
async fn read_group_range(
    store: &dyn MetadataStore,
    group: &SegmentGroup,
    accounted: usize,
) -> Result<GroupRange> {
    if accounted > MAX_ROOT_SEGMENTS {
        return Ok(GroupRange::Anomaly(ChunkMapError::TooManySegments {
            segments: accounted,
        }));
    }
    let prefix = seg_range_prefix(group);
    let mut rows: BTreeMap<u32, Bytes> = BTreeMap::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        // A row the store refused as too large is walked in its place, by its key, so the
        // checks below meet it in the order they meet every other row.
        let (page, next) = page_under(store, &prefix, after.as_deref(), SEGMENT_PAGE_LIMIT).await?;
        for (key, value) in page {
            // A key under the range this module's own grammar cannot parse is an anomaly
            // of the range, NOT a verdict: `Ok(Anomaly)`, so the retired-versus-corrupt
            // call is made once, by `read_segments`, for every shape alike.
            let (nonce, epoch, index) = match parse_seg_key(&key) {
                Ok(parsed) => parsed,
                Err(malformed) => return Ok(GroupRange::Anomaly(malformed)),
            };
            // The range prefix already pins both, so a mismatch means the store answered
            // with a row outside the prefix it was asked for: the resolver pins the group
            // itself rather than trusting a backend's prefix handling, or another epoch's
            // segment could be spliced into this generation's map.
            if nonce != *group.nonce() || epoch != group.epoch() {
                return Ok(GroupRange::Anomaly(ChunkMapError::SegmentKeyMalformed {
                    key: String::from_utf8_lossy(&key).into_owned(),
                }));
            }
            // Checked BEFORE the row is kept, so the walk ends at the first row the
            // root's table cannot account for instead of reading the rest of the range.
            if usize::try_from(index).unwrap_or(usize::MAX) >= accounted {
                return Ok(GroupRange::Anomaly(ChunkMapError::SegmentUnknown {
                    nonce: group.nonce().to_string(),
                    epoch: group.epoch(),
                    index,
                }));
            }
            // A row no conforming publication wrote (`0016:1467` bounds a segment value
            // to V/2) and the tightest backend in play would have refused to store
            // (`crates/traits/src/lib.rs:995-999`): this resolver neither decodes nor
            // retains it. Described, not raised — an oversized row is one more shape a
            // retired generation can show a reader.
            match segment_value(index, value) {
                Ok(value) => rows.insert(index, value),
                Err(over_ceiling) => return Ok(GroupRange::Anomaly(over_ceiling)),
            };
        }
        // Clause 3 of the paging contract: `next` is `None` only when the prefix is
        // exhausted, and the cursor is exclusive, so the walk strictly advances.
        match next {
            Some(cursor) => after = Some(cursor),
            None => return Ok(GroupRange::Rows(rows)),
        }
    }
}

/// The bytes stored as segment `index`, or [`ChunkMapError::SegmentValueOverCeiling`] when they
/// are past the value ceiling, whether the store returned them or refused to.
fn segment_value(index: u32, value: StoredValue) -> std::result::Result<Bytes, ChunkMapError> {
    let (bytes, ceiling) = match value {
        StoredValue::Read(value) if value.len() <= MAX_VALUE_BYTES => return Ok(value),
        StoredValue::Read(value) => (value.len(), MAX_VALUE_BYTES),
        StoredValue::Refused(RefusedValue { bytes, ceiling }) => (bytes, ceiling),
    };
    Err(ChunkMapError::SegmentValueOverCeiling {
        index,
        bytes,
        ceiling,
    })
}

/// Re-read the root at `root_key` for a resolve: its record, or `None` when it is absent. A root
/// that will not decode ([`decode_root_record`]) and one the store refused as too large to read
/// are the same fault of that object, [`ChunkMapError::RootRecordUndecodable`].
async fn read_root_record(
    store: &dyn MetadataStore,
    root_key: &[u8],
) -> Result<Option<InodeRecord>> {
    match value_at(store, root_key).await? {
        None => Ok(None),
        Some(StoredValue::Read(bytes)) => Ok(Some(decode_root_record(&bytes)?)),
        Some(StoredValue::Refused(refused)) => Err(ChunkMapError::RootRecordUndecodable {
            detail: refused.to_string(),
        }
        .into()),
    }
}

/// Decode a **root** record the resolver re-read for itself, attributing any failure —
/// structural or plain-unparsable bytes alike — to that object via
/// [`ChunkMapError::RootRecordUndecodable`].
///
/// The [`decode_segment_record`] rule for the other record a resolve reads, and it is here
/// for the same reason: every fault this module raises about an object's own bytes leaves
/// it as a *typed* chunk-map anomaly, so a consumer that must tell "this object is
/// unreadable" (contain it, keep walking) from "the store is failing" (end the pass) can.
/// A raw decoder error escaping here is indistinguishable from a backend outage at that
/// consumer, and reads as the wider fault — the whole store's, not the one record's.
fn decode_root_record(value: &[u8]) -> std::result::Result<InodeRecord, ChunkMapError> {
    decode::<InodeRecord>(value).map_err(|err| ChunkMapError::RootRecordUndecodable {
        detail: match err.downcast::<ChunkMapError>() {
            Ok(typed) => typed.to_string(),
            Err(err) => err.to_string(),
        },
    })
}

/// Decode one `seg:` value into its [`SegmentRecord`], attributing any failure —
/// structural or plain-unparsable bytes alike — to this one segment's index via
/// [`ChunkMapError::SegmentRecordUndecodable`], so [`retired_or`] has one typed anomaly
/// to arbitrate regardless of *why* the record could not be read.
fn decode_segment_record(
    index: u32,
    value: &[u8],
) -> std::result::Result<SegmentRecord, ChunkMapError> {
    decode::<SegmentRecord>(value).map_err(|err| {
        let detail = match err.downcast::<ChunkMapError>() {
            Ok(typed) => typed.to_string(),
            Err(err) => err.to_string(),
        };
        ChunkMapError::SegmentRecordUndecodable { index, detail }
    })
}

/// Read a segmented map's segments through the bounded per-group range
/// ([`read_group_range`]), settling every anomaly it can show through the single
/// resolve-retry arbiter ([`retired_or`]) rather than a bare refusal at whichever check
/// noticed it first. [`Resolution::Superseded`] / [`Resolution::Gone`] are the retired
/// arms, kept apart all the way out (a delete is not churn).
async fn read_segments(
    store: &dyn MetadataStore,
    root_key: &[u8],
    map: &SegmentedMap,
) -> Result<Resolution<BTreeMap<u32, SegmentRecord>>> {
    let group = map.group();
    let rows = match read_group_range(store, group, map.segment_count() as usize).await? {
        GroupRange::Anomaly(fault) => return retired_or(store, root_key, group, fault).await,
        GroupRange::Rows(rows) => rows,
    };
    let mut found: BTreeMap<u32, SegmentRecord> = BTreeMap::new();
    for (index, value) in rows {
        match decode_segment_record(index, &value) {
            Ok(record) => {
                found.insert(index, record);
            }
            Err(fault) => return retired_or(store, root_key, group, fault).await,
        }
    }
    for segment in map.segments() {
        let Some(record) = found.get(&segment.index) else {
            let absent = ChunkMapError::SegmentAbsent {
                nonce: group.nonce().to_string(),
                epoch: group.epoch(),
                index: segment.index,
            };
            return retired_or(store, root_key, group, absent).await;
        };
        if record.byte_offset() != segment.byte_offset || record.byte_len() != segment.byte_len {
            let mismatch = ChunkMapError::SegmentBoundsMismatch {
                index: segment.index,
                root: (segment.byte_offset, segment.byte_len),
                segment: (record.byte_offset(), record.byte_len()),
            };
            return retired_or(store, root_key, group, mismatch).await;
        }
    }
    // A resolution that read every segment can still be STALE: the root is read at one
    // instant and the `seg:` range at another, and a supersede that flipped the root in
    // between leaves the retired generation's records in place until the drain reaches
    // them (`0016:2452-2462` — the root always moves first). So the same re-read that
    // settles an absent segment also settles a COMPLETE read — one extra `get` per
    // segmented resolve, and only for the segmented shape (a flat map is one value, read
    // atomically with the root).
    if let Some(dropped) = root_dropped(store, root_key, group).await? {
        return Ok(dropped);
    }
    Ok(Resolution::Answer(found))
}

/// The `seg:` records of a segmented generation a writer is about to **retire** by its group,
/// keyed by index — read and checked exactly as every resolve reads them ([`read_segments`]):
/// one bounded range read, every segment the root's table names present, decodable and within
/// the table's bounds, and no row past it, with each anomaly settled by one re-read of the root.
/// `Ok(None)` when that generation was retired under the read (the root moved on, or is gone).
///
/// This is the completeness half of the proof a `{generation}` obligation rests on
/// ([`prove_retirable`]): the drain walks whatever rows the range holds, so a row missing here
/// would be one it never marks.
pub(super) async fn read_retiring_segments(
    store: &dyn MetadataStore,
    root_key: &[u8],
    map: &SegmentedMap,
) -> Result<Option<BTreeMap<u32, SegmentRecord>>> {
    Ok(match read_segments(store, root_key, map).await? {
        Resolution::Answer(segments) => Some(segments),
        Resolution::Superseded | Resolution::Gone => None,
    })
}

/// Resolve one **snapshot's** chunk map to its ordered chunk list, or the arm saying that
/// generation was retired under the read (decision 7(h)). A flat map resolves to a borrow
/// of the record and reads nothing.
async fn resolve_snapshot<'a>(
    store: &dyn MetadataStore,
    root_key: &[u8],
    record: &'a InodeRecord,
) -> Result<Resolution<Cow<'a, [ChunkRef]>>> {
    let map = match &record.chunk_map {
        ChunkMap::Flat(chunks) => return Ok(Resolution::Answer(Cow::Borrowed(chunks))),
        ChunkMap::Segmented(map) => map,
    };
    Ok(read_segments(store, root_key, map)
        .await?
        .map(|segments| Cow::Owned(assemble_segments(segments))))
}

/// A segmented generation's ordered chunk list, assembled from its `seg:` records.
///
/// Ordered by the segment's own parsed index — `BTreeMap`'s iteration order — so the
/// object's bytes are assembled in the order its table names, never the order a page
/// happened to answer in.
fn assemble_segments(segments: BTreeMap<u32, SegmentRecord>) -> Vec<ChunkRef> {
    let mut chunks = Vec::new();
    for (_index, segment) in segments {
        chunks.extend(segment.into_chunks());
    }
    chunks
}

/// Resolve a caller's own **committed snapshot** to its ordered chunk list — the entry
/// for a consumer that has just read the root itself by its **id** and **borrows** it
/// ([`read_object`](crate::read::read_object), the custodian's passes). A consumer that
/// owns its snapshot and hands the list on resolves through [`resolve_chunk_map_owned`]
/// instead: borrowing here and then taking an owned list would deep-copy a flat map's every
/// [`ChunkRef`]. A consumer that came by a **name** resolves through
/// [`resolve_named_chunk_map`] instead of either: a restart here re-reads the root by id,
/// and an id is issued again once its object is gone.
///
/// A flat map costs no read at all; a segmented one costs the bounded range
/// `seg:<nonce>:<epoch>:` plus the one re-read that settles it (decision 7(e)).
/// `root_key` is the inode's own key ([`inode_key`]): the resolver needs the root's
/// *identity*, not just its decoded value, because an anomaly is settled by re-reading it
/// — an API taking only a store and an already-decoded record could not tell a concurrent
/// retirement from corruption.
///
/// If that generation was **superseded mid-resolve** the resolution is dropped and the
/// read restarts against the live root ([`resolve_current_chunk_map`]): an overwrite is
/// not a deletion, so answering "no such object" — or, worse, a torn half-map — for one is
/// the data loss decision 7(h) exists to prevent. If instead the root turned out to be
/// **gone**, the object was deleted under the read: that is already the final answer, so it
/// is returned as one rather than restarted onto a root just observed absent. `Ok(None)`
/// therefore means exactly one thing either way: the object has no live committed
/// generation.
pub async fn resolve_chunk_map<'a>(
    store: &dyn MetadataStore,
    root_key: &[u8],
    record: &'a InodeRecord,
) -> Result<Option<ResolvedChunkMap<'a>>> {
    match resolve_snapshot(store, root_key, record).await? {
        Resolution::Answer(chunks) => Ok(Some(ResolvedChunkMap {
            record: Cow::Borrowed(record),
            chunks,
        })),
        Resolution::Superseded => resolve_current_chunk_map(store, root_key).await,
        Resolution::Gone => Ok(None),
    }
}

/// A resolved chunk map **owned outright**, for a consumer that holds its committed
/// snapshot by value and hands the list on (the gateway's streamed read moving it into
/// its reader task) — the answer of [`resolve_chunk_map_owned`] and
/// [`resolve_named_chunk_map`].
///
/// It carries the served generation's **framing** field by field instead of the whole
/// [`InodeRecord`]: the record's `chunk_map` is what [`Self::chunks`] was moved out of, so
/// keeping the record whole would mean either cloning it (and with it every chunk and
/// placement vector) or carrying a record whose map no longer says what it held. Every
/// field comes from the same generation the chunks came from — the caller's own snapshot,
/// or the live root a retired resolution restarted onto — for the reason
/// [`ResolvedChunkMap`] carries its `record`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedResolvedChunkMap {
    /// That generation's logical content length ([`InodeRecord::size`]).
    pub size: u64,
    /// That generation's version ([`InodeRecord::version`]).
    pub version: u64,
    /// That generation's content digest ([`InodeRecord::etag`]).
    pub etag: Option<String>,
    /// That generation's declared `Content-Type` ([`InodeRecord::content_type`]).
    pub content_type: Option<String>,
    /// That generation's publication time ([`InodeRecord::modified`]).
    pub modified: Option<u64>,
    /// That generation's ordered chunk list.
    pub chunks: Vec<ChunkRef>,
}

impl OwnedResolvedChunkMap {
    /// Split an owned `record` into its framing plus `chunks`, dropping the record's own
    /// `chunk_map` — the caller has already resolved that map into `chunks`.
    fn framed_by(record: InodeRecord, chunks: Vec<ChunkRef>) -> Self {
        let InodeRecord {
            size,
            version,
            etag,
            content_type,
            modified,
            chunk_map: _,
            state: _,
        } = record;
        Self {
            size,
            version,
            etag,
            content_type,
            modified,
            chunks,
        }
    }
}

/// [`resolve_chunk_map`] for a caller that **owns** its committed snapshot and needs an
/// owned chunk list: same resolution, same restart and deletion rules, same `Ok(None)`.
///
/// What owning the record buys is the flat case on a snapshot that is still live — the
/// primary read path. Its chunk list is **moved** out of `record` (the record's own
/// allocation, every placement vector untouched), where borrowing the record and then
/// taking an owned list would deep-copy every [`ChunkRef`] (#686, restoring the move the
/// streamed read made in `bbdb7c5`). A segmented map is assembled from its `seg:` records,
/// owned already. A generation superseded mid-resolve restarts through
/// [`resolve_current_chunk_map`], whose owned answer is passed on as is (that restart's
/// own copy of a flat successor's list is unchanged here).
pub async fn resolve_chunk_map_owned(
    store: &dyn MetadataStore,
    root_key: &[u8],
    record: InodeRecord,
) -> Result<Option<OwnedResolvedChunkMap>> {
    match resolve_snapshot_owned(store, root_key, record).await? {
        Resolution::Answer(resolved) => Ok(Some(resolved)),
        Resolution::Superseded => {
            Ok(resolve_current_chunk_map(store, root_key)
                .await?
                .map(|resolved| {
                    // `resolve_current_chunk_map` always builds both `Cow`s as `Owned` (it
                    // owns the root it re-read), so `into_owned` unwraps them without copying.
                    OwnedResolvedChunkMap::framed_by(
                        resolved.record.into_owned(),
                        resolved.chunks.into_owned(),
                    )
                }))
        }
        Resolution::Gone => Ok(None),
    }
}

/// Resolve one **owned** snapshot's chunk map, or the arm saying that generation was retired
/// under the read (decision 7(h)) — no restart: the step [`resolve_chunk_map_owned`] takes
/// before restarting by the root's key, and [`resolve_named_chunk_map`] before restarting by
/// the name.
///
/// A flat map's list is **moved** out of `record`, never copied (#686): nothing to read and
/// nothing to settle, since a flat map is one value, read atomically with the root. A
/// segmented one is assembled from its `seg:` records, owned already.
async fn resolve_snapshot_owned(
    store: &dyn MetadataStore,
    root_key: &[u8],
    record: InodeRecord,
) -> Result<Resolution<OwnedResolvedChunkMap>> {
    let InodeRecord {
        size,
        version,
        etag,
        content_type,
        modified,
        chunk_map,
        state: _,
    } = record;
    let framed = |chunks| OwnedResolvedChunkMap {
        size,
        version,
        etag,
        content_type,
        modified,
        chunks,
    };
    match chunk_map {
        ChunkMap::Flat(chunks) => Ok(Resolution::Answer(framed(chunks))),
        ChunkMap::Segmented(map) => Ok(read_segments(store, root_key, &map)
            .await?
            .map(|segments| framed(assemble_segments(segments)))),
    }
}

/// Resolve the chunk map of the root the store holds **now**, reading the root itself —
/// for a caller whose own record may already be stale (a maintenance pass's scan
/// snapshot), and the restart [`resolve_chunk_map`] takes when its caller's generation
/// was retired under it.
///
/// `Ok(None)` means there is no **live committed generation**: the root is absent
/// (deleted) or not `Committed` — the same condition every consumer already reads as "no
/// such object". A generation **superseded** mid-resolve is retried up to
/// [`MAX_RESOLVE_RESTARTS`] times, then fails closed with a typed error: giving up must
/// never be spelled "this object owns no bytes". A **deletion** met mid-resolve is not
/// churn and spends no attempt — there is no successor generation to restart onto, so it
/// answers `Ok(None)` where it is seen, on the last allowed attempt exactly as on the
/// first.
///
/// A root the restart lands on whose bytes will not **decode** — the object was replaced
/// under the read by a record this build cannot parse, or one the store refuses as too large
/// to read — is likewise typed ([`ChunkMapError::RootRecordUndecodable`]), so it stays this
/// object's fault at every consumer rather than arriving as an unattributable error.
pub async fn resolve_current_chunk_map(
    store: &dyn MetadataStore,
    root_key: &[u8],
) -> Result<Option<ResolvedChunkMap<'static>>> {
    for _ in 0..MAX_RESOLVE_RESTARTS {
        // Typed, not raw: the root this restart landed on is one object's record, so bytes
        // that will not parse, or that the store will not return, are that object's fault —
        // see [`read_root_record`].
        let Some(record) = read_root_record(store, root_key).await? else {
            return Ok(None);
        };
        if record.state != InodeState::Committed {
            return Ok(None);
        }
        match resolve_snapshot(store, root_key, &record).await? {
            Resolution::Answer(chunks) => {
                return Ok(Some(ResolvedChunkMap {
                    chunks: Cow::Owned(chunks.into_owned()),
                    record: Cow::Owned(record),
                }))
            }
            // Deleted under the resolve: the same answer the absent-root check above
            // gives, and it must be given HERE — deferring it to another attempt would
            // spend a restart that cannot succeed, and on the last one would report a
            // plain delete as `MapResolutionUnstable`.
            Resolution::Gone => return Ok(None),
            // Overwritten under the resolve: re-read the root and resolve whatever
            // generation replaced it.
            Resolution::Superseded => {}
        }
    }
    Err(ChunkMapError::MapResolutionUnstable {
        attempts: MAX_RESOLVE_RESTARTS,
    }
    .into())
}

// ---------------------------------------------------------------------------
// NAME-addressed resolution: the binding held over everything a read serves
// (issue #1246; parent #687)
// ---------------------------------------------------------------------------
//
// A dirent names an inode id, and an id is issued again once its object is gone. A read
// that turns a name into an id and then reads by that id can therefore meet ANOTHER
// object's record there: the name deleted and its id re-issued between the two reads. The
// resolvers above hold no name, which is right for the custodian (it addresses by id on
// purpose) and wrong for a read that answers for a name — including their restart, which
// re-reads the root by id alone. The two entries below are the one place a name becomes a
// served generation; every name-addressed read takes its record from them.

/// A name as one read found it bound: its dirent's key, the dirent's exact bytes as read,
/// and the inode id they name.
///
/// A commit that acts on the object the name bound carries [`NamePin::require`] in its own
/// batch, so it lands only while the name still binds that id — the dirent pin the staged
/// supersede flip carries beside its root (`staged_publication.rs`, `flip_batch`). The pin
/// names the bytes as read, never [`encode`] of the decoded value, for the reason
/// [`BucketRecord`] gives: a dirent in another spelling would fail every such commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamePin {
    key: Vec<u8>,
    bytes: Bytes,
    inode: InodeId,
}

impl NamePin {
    /// Read `name` under `parent`: its pin, or `None` when the name is unbound. A dirent
    /// that does not decode is an error, never a pin.
    pub async fn read(
        store: &dyn MetadataStore,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<Self>> {
        let key = dirent_key(parent, name);
        let Some(bytes) = store.get(&key).await? else {
            return Ok(None);
        };
        let inode = decode::<DirentRecord>(&bytes)?.inode;
        Ok(Some(Self { key, bytes, inode }))
    }

    /// The inode id the name bound when it was read.
    pub fn inode(&self) -> InodeId {
        self.inode
    }

    /// `batch` requiring the name's dirent to hold the bytes this pin read.
    pub fn require(&self, batch: WriteBatch) -> WriteBatch {
        batch.require(self.key.clone(), self.bytes.clone())
    }

    /// Whether the name's dirent holds the bytes this pin read, now. One read: it says nothing
    /// about any other key at the same instant ([`Self::bound_root`] does).
    pub async fn holds(&self, store: &dyn MetadataStore) -> Result<bool> {
        Ok(value_at(store, &self.key)
            .await?
            .is_some_and(|found| found.is(&self.bytes)))
    }

    /// The name's dirent and the record at the id it names, read at **one instant**: one
    /// [`MetadataStore::get_many`] of the two keys (ADR-0051), which a store answers from a
    /// single read version. [`BoundRoot::Bound`] says the dirent held the bytes this pin read
    /// and the id held exactly what the arm carries, together; [`BoundRoot::Moved`] that the
    /// dirent did not.
    ///
    /// This is the exact check that separate reads cannot make. An id can be issued to another
    /// object and back to a new object under the same name between two reads, and the dirent
    /// then reads back byte-equal although the root read in between was the other object's. A
    /// root naming no chunk (an empty object) can even come back byte for byte. Read at one
    /// instant, neither can happen between the two keys.
    ///
    /// A read, not a guard: it says what held at that instant and pins nothing. A commit that
    /// acts on the answer still carries [`Self::require`].
    ///
    /// # Errors
    ///
    /// The store's own error, unchanged: a failed read says nothing about what either key held.
    /// A value the store refuses as too large to read fails the whole read, naming the key
    /// ([`refusal_of`]); a refused **dirent** is reported as [`BoundRoot::Moved`], since the
    /// bytes this pin read were under the ceiling and the dirent no longer holds them. Also an
    /// error if the store answers other than one entry for each of the two keys, which cannot
    /// be paired with them.
    async fn bound_root(&self, store: &dyn MetadataStore) -> Result<BoundRoot> {
        let root_key = inode_key(self.inode);
        let answered = match store.get_many(&[&self.key, &root_key]).await {
            Err(refused) if refusal_of(&refused, &self.key).is_some() => {
                return Ok(BoundRoot::Moved);
            }
            read => read?,
        };
        let [dirent, root] = <[Option<Bytes>; 2]>::try_from(answered).map_err(|answered| {
            format!(
                "get_many answered {} entries for a name's dirent and its record — refused \
                 rather than paired with the wrong keys",
                answered.len()
            )
        })?;
        if dirent.as_ref() != Some(&self.bytes) {
            return Ok(BoundRoot::Moved);
        }
        Ok(BoundRoot::Bound(root))
    }

    /// Whether, at **one instant**, the name's dirent holds the bytes this pin read and the id
    /// it names holds `root`, byte for byte ([`Self::bound_root`]). A record the store now
    /// refuses as too large to read is not `root`, which some read returned.
    ///
    /// For a finding made by reads **after** the one that showed the binding (a segmented
    /// map's range, a commit's refusal): it is the name's to report only if the name still
    /// binds the record it was made about. An error from the check is the check's own: it says
    /// nothing about what the id held.
    pub async fn still_binds(&self, store: &dyn MetadataStore, root: &Bytes) -> Result<bool> {
        match self.bound_root(store).await {
            Err(refused) if refusal_of(&refused, &inode_key(self.inode)).is_some() => Ok(false),
            read => Ok(read? == BoundRoot::Bound(Some(root.clone()))),
        }
    }

    /// What the id this pin names holds, read for a commit that will act on it by the name (the
    /// gateway's overwrite, [`commit_named_chunk_map_superseding_leased`]).
    ///
    /// The name's dirent and the id's record are read at one instant ([`Self::bound_root`]), so
    /// every answer is about what the name bound then: a record that decodes is
    /// [`NamedPrior::Record`], no record is [`NamedPrior::Dangling`], bytes that will not
    /// decode are their decode error, and a dirent that no longer holds the bytes this pin read
    /// is [`NamedPrior::Moved`]. If the read fails, its own error is returned.
    ///
    /// A record the store refuses as too large to read fails that read and leaves no bytes to
    /// report, so it is never reported as this name's record: the answer is
    /// [`NamedPrior::Moved`] if the name's dirent has changed, and the store's own error
    /// unchanged if it has not.
    pub async fn prior(&self, store: &dyn MetadataStore) -> Result<NamedPrior> {
        let root_key = inode_key(self.inode);
        let root = match self.bound_root(store).await {
            Err(refused) if refusal_of(&refused, &root_key).is_some() => {
                return if self.holds(store).await? {
                    Err(refused)
                } else {
                    Ok(NamedPrior::Moved)
                };
            }
            read => match read? {
                BoundRoot::Moved => return Ok(NamedPrior::Moved),
                BoundRoot::Bound(root) => root,
            },
        };
        match root {
            None => Ok(NamedPrior::Dangling),
            Some(bytes) => Ok(NamedPrior::Record(decode::<InodeRecord>(&bytes)?)),
        }
    }
}

/// What one read of a name's dirent and its id's record found ([`NamePin::bound_root`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum BoundRoot {
    /// The dirent held the bytes the pin read, and at that same instant the id held these
    /// bytes (`None`: no record).
    Bound(Option<Bytes>),
    /// The dirent did not hold the bytes the pin read: the name is unbound or bound anew.
    Moved,
}

/// What a pinned name's id holds, for a commit by the name ([`NamePin::prior`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NamedPrior {
    /// The record the id held while the name bound it, the two read at one instant. It may have
    /// moved since: the commit acting on it requires the name's dirent and this record together.
    Record(InodeRecord),
    /// The id held no record while the name bound it, the two read at one instant: a dirent
    /// naming nothing.
    Dangling,
    /// The name's dirent no longer holds what the pin read. A commit pinned on the name could
    /// only lose.
    Moved,
}

/// A name-addressed read whose binding would not hold still: on every attempt it made (a
/// first one and [`MAX_RESOLVE_RESTARTS`] restarts) the name, the record its id held, or the
/// generation that record named changed before the read could confirm them together. Fail
/// closed: the read answers neither a record the name may not bind nor "no such object" for a
/// name that kept being bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameBindingUnstable {
    /// How many attempts were spent.
    pub attempts: usize,
}

impl fmt::Display for NameBindingUnstable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the name's binding kept changing under the read after {} attempts",
            self.attempts
        )
    }
}

impl std::error::Error for NameBindingUnstable {}

/// How many attempts a name-addressed lookup makes before [`NameBindingUnstable`]: a first one,
/// then [`MAX_RESOLVE_RESTARTS`] restarts. That is the budget a by-id resolve spends on a
/// segmented generation (its first pass, then [`resolve_current_chunk_map`]'s restarts), so a
/// read by name gives up no sooner than the read by id it replaces.
const NAMED_ATTEMPTS: usize = MAX_RESOLVE_RESTARTS + 1;

/// The committed record `name` under `parent` binds, for a read that answers from the root's
/// own fields and reads no chunk (HEAD). `Ok(None)` when the name is unbound or its record is
/// absent or not `Committed`; [`NameBindingUnstable`] when the binding would not hold still.
/// [`resolve_named_chunk_map`] states what the answer is held to.
pub async fn resolve_named_record(
    store: &dyn MetadataStore,
    parent: InodeId,
    name: &str,
) -> Result<Option<InodeRecord>> {
    resolve_named(
        store,
        parent,
        name,
        |_| {},
        // The record is the answer: nothing is read past the root.
        |_| false,
        |record, _| std::future::ready(Ok(Resolution::Answer(record))),
    )
    .await
}

/// The ordered chunk list and framing of the committed generation `name` under `parent`
/// binds, **owned** — the entry for every read that came by name (the gateway's GETs,
/// [`read_path`](crate::read::read_path)). `Ok(None)` when the name is unbound, its record is
/// absent or not `Committed`, or its generation was deleted under the read;
/// [`NameBindingUnstable`] when the binding would not hold still.
///
/// **The binding.** The answer is a generation the name bound at one instant inside this
/// call. The name's dirent is read, to learn its id; then the dirent and the id's root are read
/// together, at one instant ([`NamePin::bound_root`], one `get_many`). If the dirent still holds
/// the bytes first read, the name bound exactly that root at that instant; if it does not, the
/// read starts again from the name.
///
/// Reading the two keys one after the other would not do, however often: the id can be issued
/// to another object and back to a new object under the same name inside one lookup, and the
/// dirent then reads back byte-equal although the root read in between was the other object's.
/// The root of an **empty** object can come back byte for byte as well.
///
/// What follows depends on whether the answer needs a read past the root. A flat chunk map and
/// the record itself (HEAD) do not: they are the root's own bytes, so the instant that showed
/// the binding is the instant the answer is from, and nothing more is read. A **segmented** map
/// is read from its group's range afterwards, so the binding is shown once more when that read
/// is done, by the same read of the two keys ([`NamePin::still_binds`]): the root's bytes name
/// a segment group of their own (a fresh 128-bit nonce) and cannot come back once replaced, so
/// a root that is the same at both instants was the name's root throughout.
///
/// **Errors.** A root whose bytes will not decode was read at the instant the name bound it, so
/// the error is the name's and is reported as it is. An error raised by a later read (a segment
/// its group cannot account for) is reported only once the name is shown to bind that root
/// still. If the name has moved, the error was about an object the name no longer binds, and
/// the read starts again from the name. If the check itself fails, the check's own error is
/// reported, never the one it was asked about: that error is not known to be about the name's
/// object. A root the store refuses as too large to read leaves no bytes to check: the read
/// starts again if the name's dirent has changed, and otherwise the store's own error is
/// reported unchanged, never as the record's fault.
///
/// **The restart.** A segmented generation found retired mid-resolve (decision 7(h)) restarts
/// from the **name**, never from the root's key: an overwrite of the name is served from its
/// new generation, and a name deleted and its id re-issued answers "no such object". The same
/// holds for a binding that moved before it was confirmed. The lookup makes a first attempt
/// and at most [`MAX_RESOLVE_RESTARTS`] restarts.
pub async fn resolve_named_chunk_map(
    store: &dyn MetadataStore,
    parent: InodeId,
    name: &str,
) -> Result<Option<OwnedResolvedChunkMap>> {
    resolve_named_chunk_map_noting(store, parent, name, |_| {}).await
}

/// [`resolve_named_chunk_map`], handing each root record to `decoded` as the lookup decodes it,
/// before anything is served from it. Production passes a no-op; #686's ownership test notes
/// the record's own buffers here, so the move it checks is the one this very path makes.
async fn resolve_named_chunk_map_noting(
    store: &dyn MetadataStore,
    parent: InodeId,
    name: &str,
    decoded: impl Fn(&InodeRecord),
) -> Result<Option<OwnedResolvedChunkMap>> {
    resolve_named(
        store,
        parent,
        name,
        decoded,
        // A flat map is the root's own value; a segmented one is read from its group's range.
        |record| record.chunk_map.as_flat().is_none(),
        |record, root_key| async move { resolve_snapshot_owned(store, &root_key, record).await },
    )
    .await
}

/// The one loop behind [`resolve_named_record`] and [`resolve_named_chunk_map`]: read the
/// name, read the name and its id's root at one instant, and `serve` that root (without
/// restarting). An answer `serve` takes from the root alone is returned as it is; one it read
/// past the root for (`reads_past_root`) is returned once the name is shown to bind that root
/// still. A generation `serve` finds superseded, a binding that moved, or an error about a
/// record the name no longer binds, is retried from the name. `decoded` sees each committed
/// root as decoded, before `serve` takes it.
async fn resolve_named<T, Fut>(
    store: &dyn MetadataStore,
    parent: InodeId,
    name: &str,
    decoded: impl Fn(&InodeRecord),
    reads_past_root: impl Fn(&InodeRecord) -> bool,
    serve: impl Fn(InodeRecord, Vec<u8>) -> Fut,
) -> Result<Option<T>>
where
    Fut: Future<Output = Result<Resolution<T>>>,
{
    for _ in 0..NAMED_ATTEMPTS {
        let Some(pin) = NamePin::read(store, parent, name).await? else {
            return Ok(None);
        };
        let root_key = inode_key(pin.inode());
        let root = match pin.bound_root(store).await {
            // No bytes to report: the store's own error while the dirent still reads as it
            // did, and a restart from the name once it does not.
            Err(refused) if refusal_of(&refused, &root_key).is_some() => {
                if pin.holds(store).await? {
                    return Err(refused);
                }
                continue;
            }
            read => match read? {
                // Rebound or unbound since the pin was read: start again from the name.
                BoundRoot::Moved => continue,
                BoundRoot::Bound(root) => root,
            },
        };
        // From here `root` is what the name bound, at one instant inside this call.
        let Some(root) = root else {
            return Ok(None);
        };
        // Typed, not raw, as on the by-id restart: the root is one object's record, so bytes
        // that will not parse are that object's fault ([`decode_root_record`]), and the object
        // is the one the name bound.
        let record = decode_root_record(&root)?;
        if record.state != InodeState::Committed {
            return Ok(None);
        }
        decoded(&record);
        let read_on = reads_past_root(&record);
        match serve(record, root_key).await {
            Ok(Resolution::Answer(answer)) => {
                if !read_on || pin.still_binds(store, &root).await? {
                    return Ok(Some(answer));
                }
            }
            // Deleted under the read: nothing later to restart onto, as for an id.
            Ok(Resolution::Gone) => return Ok(None),
            // Retired under the read: start again from the name, which may have moved.
            Ok(Resolution::Superseded) => {}
            // Raised by a read past the root, about the record read under the id: the name's
            // to report only while the name still binds that record. A moved binding starts
            // again from the name; a check that fails reports itself (`?`), never the error it
            // could not confirm.
            Err(err) => {
                if pin.still_binds(store, &root).await? {
                    return Err(err);
                }
            }
        }
    }
    Err(NameBindingUnstable {
        attempts: NAMED_ATTEMPTS,
    }
    .into())
}

/// The name-addressed lookup moves a flat chunk list out of the record it decoded (#686 on the
/// named path). A child of this module because the record is decoded inside the lookup, and
/// only [`resolve_named_chunk_map_noting`] shows it to a test.
#[cfg(test)]
#[path = "named_resolution.rs"]
mod named_resolution;

// ---------------------------------------------------------------------------
// The placement move — the maintenance WRITE side of a resolved chunk map
// (proposal 0016 decision 7(f))
// ---------------------------------------------------------------------------

/// What preparing a placement move produced ([`repoint_chunk`]).
///
/// **No arm has written anything.** The move reads, weighs and builds; only the caller's
/// own [`MetadataStore::commit`] of a [`Self::Prepared`] batch changes the store, so a
/// refusal and a conflict alike leave every record byte-identical.
#[derive(Debug)]
pub enum Repoint {
    /// The move as ONE compare-and-swap batch, carrying the three pins [`repoint_chunk`]
    /// documents.
    ///
    /// Handed back rather than committed so the caller can add **its own evidence for the
    /// same move** — an obligation's delete, an orphan mark per displaced fragment — and
    /// land all of it in ONE atomic mutation (`0005:277`, ADR-0015). Committing the
    /// placement and the evidence separately would leave a window in which a fragment has
    /// moved and nothing records where it went.
    Prepared(WriteBatch),
    /// The record the move would leave behind crosses the value ceiling every backend
    /// inherits ([`flat_value_ceiling_crossed`]): refused before anything was written.
    /// Weighed on the generation the caller planned from alone — a refusal carries no
    /// batch, so no pin confirms the root still names it. While it does, this is not
    /// transient: it fails every pass until the record shrinks, an operator signal rather
    /// than a retry — so confirm the generation is still current (a fresh resolve) before
    /// escalating; on one the root has since left, the next plan ends it.
    Refused {
        /// The re-encoded record's own length.
        bytes: usize,
        /// The ceiling it crossed.
        ceiling: usize,
    },
    /// The flat record's `version` is already `u64::MAX`: refused before anything was
    /// written rather than wrapped, since a wrapped version is a smaller number a stale
    /// reader could mistake for an older generation. Like [`Self::Refused`], judged on the
    /// planned generation alone: the object's own state rather than a race, so not
    /// transient while that generation is live.
    VersionExhausted {
        /// The version that cannot be advanced.
        version: u64,
    },
    /// The chunk is no longer where, or what, the caller planned from: no chunk starting at
    /// the offset equals the planned [`ChunkRef`], or the generation was retired under the
    /// plan. Nothing is written — a stale plan never lands over a newer placement; the
    /// caller keeps its obligation and re-plans next pass.
    Conflict,
}

/// [`repoint_chunk`] was handed a replacement placement that does not name exactly one D
/// server per fragment of the chunk it moves. A fault of the **call**, not of the object —
/// so deliberately not a [`ChunkMapError`], which a maintenance loop contains as "this
/// object is unreadable": a planner that builds a wrong-length vector surfaces as a bug.
/// Stricter than [`ChunkRef::placement_is_valid`], which admits the empty vector for pre-M3
/// records: a move says where every fragment now lives, and an empty or short vector would
/// be identity-filled on read ([`ChunkRef::placed_dserver`]) to servers the fragments are
/// not on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MalformedReplacement {
    /// The chunk's fragment count ([`ChunkRef::fragment_count`]).
    pub expected: u16,
    /// The length of the placement the move was handed.
    pub actual: usize,
}

impl fmt::Display for MalformedReplacement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { expected, actual } = self;
        write!(f, "replacement needs {expected} D servers, got {actual}")
    }
}

impl std::error::Error for MalformedReplacement {}

/// Move ONE chunk's fragment `placement` in whichever record holds its [`ChunkRef`] — the
/// flat inode record, or the one `seg:` record of a segmented map — and hand back the
/// compare-and-swap batch that lands it ([`Repoint`]). The write counterpart of
/// [`resolve_chunk_map`]: without it a chunk living in a `seg:` record can be read by every
/// consumer and repaired by none.
///
/// # Addressing
///
/// `byte_offset` is the first object byte the chunk covers and `prior` is the reference the
/// caller planned from. The chunk moved is the one that **begins at that offset and equals
/// `prior`** (`chunk_at`); anything else is [`Repoint::Conflict`]. A zero-length chunk can
/// begin exactly where a segment ends, so both segments touching that offset are candidates
/// (`segment_may_hold`) and equality, not the offset, decides which record is written.
///
/// # The three pins
///
/// 1. The **root generation's** bytes, `encode(generation)`, in both arms: a supersede
///    moves the root first (`0016:2452-2462`), so a move racing one loses the CAS. The
///    segmented arm never `put`s the root — its placement lives in the segment — so the
///    root's bytes are unchanged by the move.
/// 2. In the segmented arm, the **segment record's own bytes as read here** — a fresh
///    read, not the bytes the caller's resolve saw ([`ResolvedChunkMap`] keeps only the
///    flattened chunks). A concurrent edit to a *sibling* chunk that landed before this
///    read is therefore merged; one that lands after it fails the CAS.
/// 3. The **`ChunkRef` itself**: the moved chunk must equal `prior`, placement included,
///    so an edit to the planned chunk is a [`Repoint::Conflict`] rather than an overwrite.
///
/// The flat arm is [`commit_chunk_map`]'s idiom — the next version and `..generation.clone()`,
/// so ADR-0047 metadata is preserved — with the version advanced **checked**
/// ([`Repoint::VersionExhausted`]) and `state` left as it was: a move is not a publication,
/// so unlike [`commit_chunk_map`] it never marks a generation `Committed`.
///
/// The re-encoded record — flat root or segment — is weighed against the full
/// [`MAX_VALUE_BYTES`] through [`flat_value_ceiling_crossed`] before anything is built.
///
/// `placement` must name one D server per fragment of `prior`, or the call fails with
/// [`MalformedReplacement`] before anything is read.
///
/// # Anomalies
///
/// A candidate segment record that is absent, is larger than [`MAX_VALUE_BYTES`] (weighed
/// before it is decoded, as `read_group_range` weighs a row), will not decode, or disagrees
/// with the root's table goes through the resolver's own arbiter (`retired_or`): a retired
/// generation is a [`Repoint::Conflict`], one the root still names is structural
/// corruption and surfaces as the typed [`ChunkMapError`] — never a silent skip, and never
/// a rewrite of a record the read side refuses.
///
/// # Bounded
///
/// Segments are found in the root's own table; no `seg:` range is walked. At most two
/// records are read (two only for a zero-length chunk on a segment boundary), one at a time.
///
/// The custodian's reconstruction pass is the caller (#777); `06-runtime-view.md` §6.3 and
/// `08-crosscutting-concepts.md` §8.7 describe the move from the maintenance loop's side.
pub async fn repoint_chunk(
    store: &dyn MetadataStore,
    inode: InodeId,
    generation: &InodeRecord,
    byte_offset: u64,
    prior: &ChunkRef,
    placement: Vec<DServerId>,
) -> Result<Repoint> {
    let expected = prior.fragment_count();
    if placement.len() != usize::from(expected) {
        return Err(MalformedReplacement {
            expected,
            actual: placement.len(),
        }
        .into());
    }
    let root_key = inode_key(inode);
    let root_pin = WriteBatch::new().require(root_key.clone(), encode(generation));
    let map = match &generation.chunk_map {
        ChunkMap::Flat(chunks) => {
            let Some(at) = chunk_at(chunks, byte_offset, prior) else {
                return Ok(Repoint::Conflict);
            };
            let Some(version) = generation.version.checked_add(1) else {
                return Ok(Repoint::VersionExhausted {
                    version: generation.version,
                });
            };
            let mut next_chunks = chunks.clone();
            next_chunks[at].placement = placement;
            let next = InodeRecord {
                chunk_map: ChunkMap::Flat(next_chunks),
                version,
                ..generation.clone()
            };
            return Ok(weighed(root_pin, root_key, encode(&next)));
        }
        ChunkMap::Segmented(map) => map,
    };
    let group = map.group();
    for segment in map
        .segments()
        .iter()
        .filter(|segment| segment_may_hold(segment, byte_offset, prior.len))
    {
        // Infallible for a table that decoded: `SegmentedMap::new` refused every index
        // this could reject.
        let key = seg_key(group, segment.index)?;
        let stored = value_at(store, &key)
            .await?
            .map(|value| segment_value(segment.index, value));
        let fault = match stored {
            None => ChunkMapError::SegmentAbsent {
                nonce: group.nonce().to_string(),
                epoch: group.epoch(),
                index: segment.index,
            },
            // `read_group_range`'s own refusal: never decoded, so never rewritten either.
            Some(Err(over_ceiling)) => over_ceiling,
            Some(Ok(bytes)) => match decode_segment_record(segment.index, &bytes) {
                Err(undecodable) => undecodable,
                Ok(record)
                    if record.byte_offset() != segment.byte_offset
                        || record.byte_len() != segment.byte_len =>
                {
                    ChunkMapError::SegmentBoundsMismatch {
                        index: segment.index,
                        root: (segment.byte_offset, segment.byte_len),
                        segment: (record.byte_offset(), record.byte_len()),
                    }
                }
                Ok(record) => {
                    // `segment_may_hold` admitted only offsets at or past the start.
                    let within = byte_offset - segment.byte_offset;
                    let Some(at) = chunk_at(record.chunks(), within, prior) else {
                        continue;
                    };
                    let mut chunks = record.into_chunks();
                    chunks[at].placement = placement;
                    let next = SegmentRecord::new(chunks, segment.byte_offset)?;
                    return Ok(weighed(
                        root_pin.require(key.clone(), bytes),
                        key,
                        encode(&next),
                    ));
                }
            },
        };
        // Only a dropped generation comes back `Ok`; one the root still names is `Err`.
        retired_or::<()>(store, &root_key, group, fault).await?;
        return Ok(Repoint::Conflict);
    }
    Ok(Repoint::Conflict)
}

/// Finish a move: refuse `next` past the value ceiling, else add its `put` to `pins`.
fn weighed(pins: WriteBatch, key: Vec<u8>, next: Bytes) -> Repoint {
    match flat_value_ceiling_crossed(&next) {
        Some(ceiling) => Repoint::Refused {
            bytes: next.len(),
            ceiling,
        },
        None => Repoint::Prepared(pins.put(key, next)),
    }
}

/// Whether `segment` can hold a chunk of length `len` that begins at object byte
/// `byte_offset`: the offset falls inside the segment, or — for a zero-length chunk
/// only — exactly on its end, where a trailing empty chunk begins. A chunk with bytes
/// lives only in the segment its first byte falls in. Total: the table's spans are
/// checked at decode, so nothing here overflows.
pub(super) fn segment_may_hold(segment: &SegmentRef, byte_offset: u64, len: u64) -> bool {
    let Some(within) = byte_offset.checked_sub(segment.byte_offset) else {
        return false;
    };
    within < segment.byte_len || (len == 0 && within == segment.byte_len)
}

/// The position in `chunks` of the chunk that **begins at `byte_offset`** and **equals
/// `prior`** — the whole addressing rule of a placement move, shared by both shapes. The
/// offset is an address a caller can carry across a segment boundary it never saw; the
/// equality is the pin that turns a map rewritten under the plan into a conflict instead
/// of an overwrite. Several chunks can begin at one offset only when some are empty, so
/// equality — not position — picks among them.
pub(super) fn chunk_at(chunks: &[ChunkRef], byte_offset: u64, prior: &ChunkRef) -> Option<usize> {
    let mut at = 0u64;
    for (index, chunk) in chunks.iter().enumerate() {
        if at > byte_offset {
            break;
        }
        if at == byte_offset && chunk == prior {
            return Some(index);
        }
        at = at.checked_add(chunk.len)?;
    }
    None
}
