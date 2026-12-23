use super::*;
use crate::multipart::{
    decode_fence_generation, RecordError, RetireObligation, RetiredMap, MAX_BATCH_BYTES,
    MAX_BATCH_OPS, MPUFENCE_KEY, RETIRE_VALUE_CEILING,
};
use crate::staged_publication::{batch_bytes, batch_ops};

// ---------------------------------------------------------------------------
// Retiring a removed map: inline marks, or one generation obligation
// (proposal 0016 decision 4 rule 1, `0016:1079-1106`; X111, `0016:2650`)
// ---------------------------------------------------------------------------
//
// [`unlink`] and the superseding commits remove the last reference to a committed map. A small
// flat map keeps today's shape: one `orphan:` mark per fragment, in the batch that unbinds it.
// Past one batch's budget, and for every segmented map, the batch instead installs ONE
// `retire:bytes:g:<inode>:<version>` obligation naming the removed map, and the custodian's
// drain marks its fragments in bounded batches before it deletes anything (decision 4 rule 2).
// Grace then starts at the drain, never earlier than an inline mark would have started it
// (`0016:1098-1104`).
//
// Two rules decide which, and they are the whole of this module:
//
// * **The gate.** The obligation path is taken only while the orphan-identity cleanup's marker
//   is valid ([`Marker`], X111): until then a stale mark could make GC reclaim inside the grace
//   the drain's own mark would give. The routed batch pins the marker and the fence record as
//   the gate read them, so a restore (or anything else that invalidates the marker) landing
//   between that read and the commit makes the commit lose and remove nothing. With no valid
//   marker the operation does exactly what it did before the routing existed: inline marks for a
//   flat map, [`ChunkMapError::SegmentedMapUnsupported`] for a segmented one.
// * **The proof.** An obligation names the removed map by its chunk list (flat) or its segment
//   group (segmented). Before the batch removes the root, the operation proves that the drain can
//   finish what it names, and that it names everything the map named: every `seg:` row the root's
//   table expects is present (the resolver's own completeness checks, [`resolve_chunk_map`]),
//   and every chunk's committed placement is one the drain's committed rule accepts — empty or
//   exactly the fragment count ([`ChunkRef::checked_fragments`]). Otherwise the operation refuses
//   with [`UnretirableGeneration`] and writes nothing. A multipart Complete superseding a prior
//   runs the same proof ([`prove_retirable`]).
//
// The budget is the whole batch, counted as the staged-publication committer counts every batch
// it sends: each precondition, put and delete one operation against [`MAX_BATCH_OPS`], and every
// key, value and expected value against [`MAX_BATCH_BYTES`] — the operation's own CAS, deletes and
// lease guards included, not only its marks. It binds both shapes: the inline batch decides the
// route, and the routed batch, once the obligation and the gate's pins are in it, is measured
// again before it is sent. A routed batch past either budget — a leased overwrite whose own lease
// guards leave no room for the obligation's four entries — is refused ([`Unretirable::OverBudget`])
// rather than sent.
//
// deferred: #660 — seeded Tier-0 DST of the routed removal and its gate pin. #1085's brief keeps
// seeded DST out of scope; the race is driven deterministically at the commit boundary in
// `crates/custodian/tests/retirement_routing.rs` (a restore's fence generation landing between
// the gate read and the routed commit).

/// Why a removed map cannot be retired through one `retire:bytes:g:` obligation: the obligation
/// would not name everything the map named, or would name something the custodian's drain cannot
/// finish. Either way installing it would leave fragments no record names and no mark evidences
/// once the root is gone (`docs/principles.md` §5 C-1) — the damage is then unreachable, since
/// the inode that exposed it is the record the operation removes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unretirable {
    /// The generation's `seg:` range does not hold exactly what its root's table names — a
    /// segment absent, undecodable, past the table, or with other bounds than the table's — while
    /// the root still names that generation: the resolver's own refusal, unchanged. An obligation
    /// naming the group would drain across the hole and report itself finished, and the fragments
    /// the missing row named would stay on disk for good.
    Segments(ChunkMapError),
    /// A chunk whose committed placement is neither empty nor its scheme's fragment count. The
    /// drain refuses to mark from such a placement (its committed rule is
    /// [`ChunkRef::checked_fragments`]), so the obligation would be held for good.
    Placement {
        /// The chunk.
        chunk: ChunkId,
        /// The segment index whose record holds it, or `None` for a flat map's chunk.
        segment: Option<u32>,
        /// The fragment count its scheme gives.
        expected: u16,
        /// The length of its placement.
        actual: usize,
    },
    /// The obligation itself is no record the drain can read: a chunk scheme the coder does not
    /// support ([`RetireObligation`]'s own rule).
    Obligation(RecordError),
    /// The obligation's value is past [`RETIRE_VALUE_CEILING`]: the drain could never write its
    /// cursor back into it.
    ValueOverCeiling {
        /// The value's length.
        bytes: usize,
        /// [`RETIRE_VALUE_CEILING`].
        limit: usize,
    },
    /// The routed batch — the operation's own entries with the gate's pins and the obligation
    /// added — is past [`MAX_BATCH_OPS`] operations or [`MAX_BATCH_BYTES`] bytes, so it cannot
    /// be one commit. The generation itself is sound: the operation's other entries (a leased
    /// overwrite's lease guard per new chunk) leave no room for the obligation.
    OverBudget {
        /// The batch's operations: every precondition, put and delete.
        ops: u64,
        /// The batch's bytes: every key, value and expected value.
        bytes: u64,
    },
}

/// A removal **refused** because the generation it removes cannot be retired
/// ([`Unretirable`]): [`unlink`], [`commit_chunk_map_superseding`],
/// [`commit_chunk_map_superseding_leased`] and a multipart Complete superseding a prior answer
/// with it, having written nothing. A typed error rather than [`CommitOutcome::Conflict`]: no
/// retry changes the answer — a damaged record needs a human's repair, and a routed batch past
/// the budget ([`Unretirable::OverBudget`]) a plan with fewer chunks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnretirableGeneration {
    /// The operation that refused.
    pub operation: &'static str,
    /// The inode whose generation it is.
    pub inode: InodeId,
    /// That generation's version.
    pub version: u64,
    /// Why it cannot be retired.
    pub reason: Unretirable,
}

impl fmt::Display for UnretirableGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} refused to retire inode {} version {}: ",
            self.operation, self.inode, self.version
        )?;
        match &self.reason {
            Unretirable::Segments(fault) => write!(
                f,
                "its segments do not resolve to what its root names ({fault}), so a retirement \
                 obligation naming its group would leave the missing records' fragments named by \
                 nothing"
            )?,
            Unretirable::Placement {
                chunk,
                segment,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "chunk {chunk} has a placement of {actual} entries where its scheme has \
                     {expected} fragments"
                )?;
                if let Some(segment) = segment {
                    write!(f, " (segment {segment})")?;
                }
                f.write_str(", which the retirement drain cannot mark from")?;
            }
            Unretirable::Obligation(fault) => write!(
                f,
                "its retirement obligation is not a record the drain can read: {fault}"
            )?,
            Unretirable::ValueOverCeiling { bytes, limit } => write!(
                f,
                "its retirement obligation would be {bytes} bytes, past the {limit}-byte ceiling \
                 its drain can write a cursor back within"
            )?,
            Unretirable::OverBudget { ops, bytes } => {
                return write!(
                    f,
                    "the batch that removes it and installs its retirement obligation would \
                     carry {ops} operations and {bytes} bytes, past one batch's \
                     {MAX_BATCH_OPS} operations or {MAX_BATCH_BYTES} bytes; nothing was \
                     written, and the generation is sound: the operation's own entries (a \
                     leased overwrite's lease guard per new chunk) leave no room for the \
                     obligation, so a plan with fewer chunks fits"
                )
            }
        }
        f.write_str("; nothing was written, and the object needs repair before it can be removed")
    }
}

impl std::error::Error for UnretirableGeneration {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.reason {
            Unretirable::Segments(fault) => Some(fault),
            Unretirable::Obligation(fault) => Some(fault),
            Unretirable::Placement { .. }
            | Unretirable::ValueOverCeiling { .. }
            | Unretirable::OverBudget { .. } => None,
        }
    }
}

/// The orphan-identity marker as one routing read found it **valid** — it decodes exactly and
/// names the restore-fence generation the fence record holds — with the bytes of both records,
/// which the routed batch pins ([`Self::pin`]).
///
/// No clock is read: validity is the two records' content, not an instant. GC's own reading of
/// the marker also waits one grace window after certification before it judges a mark by its
/// event (`wyrd_custodian::orphan_identity`); routing need not, because the drain's marks are
/// structured marks GC holds while that wait lasts.
pub(super) struct RoutingGate {
    marker: Bytes,
    fence: Option<Bytes>,
}

impl RoutingGate {
    /// Two keyed reads, the marker's first: with no marker the fence record is not read. A fence
    /// record that does not decode names no generation, so no marker is valid under it. A record
    /// the store refuses as too large to read is one that does not decode, for both.
    async fn read(store: &impl MetadataStore) -> Result<Option<Self>> {
        let Some(StoredValue::Read(marker)) = value_at(store, MARKER_KEY).await? else {
            return Ok(None);
        };
        let Some(decoded) = Marker::decode(&marker) else {
            return Ok(None);
        };
        let fence = match value_at(store, MPUFENCE_KEY).await? {
            None => None,
            Some(StoredValue::Read(value)) => Some(value),
            Some(StoredValue::Refused(_)) => return Ok(None),
        };
        let current = match fence.as_deref() {
            None => None,
            Some(value) => match decode_fence_generation(value) {
                Ok(fence) => Some(fence.generation()),
                Err(_) => return Ok(None),
            },
        };
        Ok((current == decoded.fence_generation()).then_some(Self { marker, fence }))
    }

    /// Pin both records as read: the marker's exact bytes, and the fence record's (or its
    /// absence). A post-restore pass opens a new fence generation as its first write, so a
    /// restore landing after the read makes the batch lose.
    fn pin(&self, batch: WriteBatch) -> WriteBatch {
        let batch = batch.require(MARKER_KEY.to_vec(), self.marker.clone());
        match &self.fence {
            Some(fence) => batch.require(MPUFENCE_KEY.to_vec(), fence.clone()),
            None => batch.require_absent(MPUFENCE_KEY.to_vec()),
        }
    }
}

/// How an operation retires the committed map it removes, judged before it builds its own batch
/// ([`judge`]) and applied to that batch once built ([`retire`]).
pub(super) enum Retirement<'a> {
    /// A flat map: inline marks while the whole batch fits one batch's budget; past it, under a
    /// valid marker, the obligation. Decided only once the batch is built, since every operation
    /// in it counts.
    Flat(&'a [ChunkRef]),
    /// A segmented map, proven retirable, under a valid marker: the obligation is the only path.
    Obligation {
        gate: RoutingGate,
        // Boxed: the record and its payload dwarf the other variants.
        obligation: Box<RetireObligation>,
    },
    /// The root no longer names the generation the caller read: its own CAS on that generation
    /// would lose, so it answers [`CommitOutcome::Conflict`] without sending it.
    Moved,
}

/// Judge the shape of the map `prior` (inode `id`) names, for `operation` — **before** the
/// operation's stamp and lease checks, so a segmented map with no valid marker is refused with
/// [`ChunkMapError::SegmentedMapUnsupported`] at every lease state, as it always was, and a
/// damaged one with [`UnretirableGeneration`].
pub(super) async fn judge<'a>(
    store: &impl MetadataStore,
    operation: &'static str,
    id: InodeId,
    prior: &'a InodeRecord,
) -> Result<Retirement<'a>> {
    let map = match &prior.chunk_map {
        ChunkMap::Flat(chunks) => return Ok(Retirement::Flat(chunks)),
        ChunkMap::Segmented(map) => map,
    };
    let Some(gate) = RoutingGate::read(store).await? else {
        return Err(ChunkMapError::SegmentedMapUnsupported { operation }.into());
    };
    if !prove_retirable(store, operation, id, prior).await? {
        return Ok(Retirement::Moved);
    }
    let obligation = generation_obligation(
        operation,
        id,
        prior,
        RetiredMap::Segmented(map.group().clone()),
    )?;
    Ok(Retirement::Obligation {
        gate,
        obligation: Box::new(obligation),
    })
}

/// Add `retirement` of `prior` (inode `id`) to `batch`, the operation's own preconditions and
/// mutations: inline `orphan:` marks stamped `orphaned_at_millis`, or the gate's pins and the
/// generation obligation under `require_absent`. `None` when the root moved off the generation
/// ([`Retirement::Moved`]).
///
/// A flat map stays inline when the whole inline batch fits [`MAX_BATCH_OPS`] and
/// [`MAX_BATCH_BYTES`] — read no gate, prove nothing — and also when no valid marker is found,
/// which is the behaviour this routing replaced. Past the budget under a valid marker, the
/// placements are proven before the obligation is built.
///
/// The budget is judged on the inline batch **counted, not built** ([`inline_fits`]): the marks
/// are rendered only once the inline route is taken, so a routed removal allocates nothing per
/// fragment. The routed batch is measured whole once built ([`install`]) and refused
/// ([`Unretirable::OverBudget`]) past either budget — never sent.
pub(super) async fn retire(
    store: &impl MetadataStore,
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
    retirement: Retirement<'_>,
    batch: WriteBatch,
    orphaned_at_millis: u64,
) -> Result<Option<WriteBatch>> {
    let chunks = match retirement {
        Retirement::Moved => return Ok(None),
        Retirement::Obligation { gate, obligation } => {
            return Ok(Some(install(
                operation,
                id,
                prior,
                batch,
                &gate,
                &obligation,
            )?))
        }
        Retirement::Flat(chunks) => chunks,
    };
    if inline_fits(&batch, chunks, orphaned_at_millis) {
        return Ok(Some(inline_marks(batch, chunks, orphaned_at_millis)));
    }
    let Some(gate) = RoutingGate::read(store).await? else {
        return Ok(Some(inline_marks(batch, chunks, orphaned_at_millis)));
    };
    proven_placements(operation, id, prior, None, chunks)?;
    let obligation =
        generation_obligation(operation, id, prior, RetiredMap::Flat(chunks.to_vec()))?;
    Ok(Some(install(
        operation,
        id,
        prior,
        batch,
        &gate,
        &obligation,
    )?))
}

/// **The proof** (module comment): that a `{generation}` obligation retiring `prior` (inode `id`)
/// names everything its map named, in a form the drain can finish — every `seg:` row its root's
/// table expects, through the resolver's own bounded range read and completeness checks, and for
/// every chunk, flat or in a row, a placement the drain's committed rule accepts. Refused with
/// [`UnretirableGeneration`].
///
/// `Ok(false)` when a segmented map's resolve met its generation retired under it — the root
/// moved on or is gone. Nothing is proven then, and the caller's own CAS on `prior` loses.
///
/// A multipart Complete calls this on the prior it is about to supersede, the same proof the
/// routed [`unlink`] and superseding commits make: every installer of a generation obligation
/// goes through it. Reads a segmented map's `seg:` range once (at most [`MAX_ROOT_SEGMENTS`]
/// records, the resolver's bound) plus one re-read of the root; reads nothing for a flat map.
pub(crate) async fn prove_retirable(
    store: &impl MetadataStore,
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
) -> Result<bool> {
    let map = match &prior.chunk_map {
        ChunkMap::Flat(chunks) => {
            proven_placements(operation, id, prior, None, chunks)?;
            return Ok(true);
        }
        ChunkMap::Segmented(map) => map,
    };
    let root_key = inode_key(id);
    let segments = match resolve::read_retiring_segments(store, &root_key, map).await {
        Ok(Some(segments)) => segments,
        Ok(None) => return Ok(false),
        Err(fault) => {
            return Err(match fault.downcast::<ChunkMapError>() {
                Ok(typed) => refusal(operation, id, prior, Unretirable::Segments(*typed)).into(),
                Err(fault) => fault,
            })
        }
    };
    for (index, segment) in &segments {
        proven_placements(operation, id, prior, Some(*index), segment.chunks())?;
    }
    Ok(true)
}

/// Every chunk of `chunks` (segment `segment`'s, or a flat map's) has a placement the drain
/// accepts.
fn proven_placements(
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
    segment: Option<u32>,
    chunks: &[ChunkRef],
) -> std::result::Result<(), UnretirableGeneration> {
    for chunk in chunks {
        if let Err(malformed) = chunk.checked_fragments() {
            let reason = Unretirable::Placement {
                chunk: chunk.id,
                segment,
                expected: malformed.expected,
                actual: malformed.actual,
            };
            return Err(refusal(operation, id, prior, reason));
        }
    }
    Ok(())
}

/// The `retire:bytes:g:<id>:<version>` obligation naming `map`, refused when the drain could not
/// read it or not write its cursor back into it.
fn generation_obligation(
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
    map: RetiredMap,
) -> std::result::Result<RetireObligation, UnretirableGeneration> {
    let obligation = RetireObligation::superseded_generation(id, prior.version, map)
        .map_err(|fault| refusal(operation, id, prior, Unretirable::Obligation(fault)))?;
    let bytes = obligation.value().len();
    if bytes > RETIRE_VALUE_CEILING {
        let reason = Unretirable::ValueOverCeiling {
            bytes,
            limit: RETIRE_VALUE_CEILING,
        };
        return Err(refusal(operation, id, prior, reason));
    }
    Ok(obligation)
}

fn refusal(
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
    reason: Unretirable,
) -> UnretirableGeneration {
    UnretirableGeneration {
        operation,
        inode: id,
        version: prior.version,
        reason,
    }
}

/// `batch` with one `orphan:` mark per fragment `chunks` place, keyed by the D server each
/// placement names ([`ChunkRef::fragments`]) — the shape [`unlink`] and the superseding commits
/// have always written.
fn inline_marks(mut batch: WriteBatch, chunks: &[ChunkRef], orphaned_at_millis: u64) -> WriteBatch {
    for chunk in chunks {
        for (index, dserver) in chunk.fragments() {
            let frag = FragmentId {
                chunk: chunk.id,
                index,
            };
            batch = batch.put(
                orphan_key(dserver, frag),
                orphaned_at_millis.to_string().into_bytes(),
            );
        }
    }
    batch
}

/// Whether `batch` plus [`inline_marks`]`(chunks, orphaned_at_millis)` fits one batch's budget
/// — its operations within [`MAX_BATCH_OPS`] and its bytes within [`MAX_BATCH_BYTES`], counted
/// as every committed batch is ([`batch_ops`], [`batch_bytes`]) — **without building the
/// marks**.
///
/// The operations are counted first, one per fragment from each chunk's fragment count, with no
/// mark rendered. Only when they fit, so at most [`MAX_BATCH_OPS`] marks remain, are the marks'
/// bytes counted, each key through [`orphan_key_len`] (the same rendering [`orphan_key`] writes,
/// unallocated). A map past the operation budget is judged in one pass over its chunk list.
fn inline_fits(batch: &WriteBatch, chunks: &[ChunkRef], orphaned_at_millis: u64) -> bool {
    let ops = batch_ops(batch).saturating_add(marks_ops(chunks));
    ops <= u64::from(MAX_BATCH_OPS)
        && batch_bytes(batch).saturating_add(marks_bytes(chunks, orphaned_at_millis))
            <= MAX_BATCH_BYTES
}

/// The operations [`inline_marks`] adds for `chunks`: one put per fragment.
fn marks_ops(chunks: &[ChunkRef]) -> u64 {
    chunks
        .iter()
        .map(|chunk| u64::from(chunk.fragment_count()))
        .sum()
}

/// The bytes [`inline_marks`] adds for `chunks`: each mark's key and its value, the decimal
/// `orphaned_at_millis`.
fn marks_bytes(chunks: &[ChunkRef], orphaned_at_millis: u64) -> u64 {
    let value = orphaned_at_millis
        .checked_ilog10()
        .map_or(1, |digits| u64::from(digits) + 1);
    chunks
        .iter()
        .flat_map(|chunk| {
            chunk.fragments().map(move |(index, dserver)| {
                let frag = FragmentId {
                    chunk: chunk.id,
                    index,
                };
                orphan_key_len(dserver, frag) as u64 + value
            })
        })
        .sum()
}

/// `batch` with the gate's pins, the obligation's `require_absent` and its put — four entries —
/// measured whole as the committer measures every batch ([`batch_ops`], [`batch_bytes`]) and
/// refused ([`Unretirable::OverBudget`]) past [`MAX_BATCH_OPS`] or [`MAX_BATCH_BYTES`]: the
/// operation's own entries (a leased overwrite's lease guards) may leave no room for the four.
fn install(
    operation: &'static str,
    id: InodeId,
    prior: &InodeRecord,
    batch: WriteBatch,
    gate: &RoutingGate,
    obligation: &RetireObligation,
) -> std::result::Result<WriteBatch, UnretirableGeneration> {
    let key = obligation.key();
    let batch = gate
        .pin(batch)
        .require_absent(key.clone())
        .put(key, obligation.value());
    let (ops, bytes) = (batch_ops(&batch), batch_bytes(&batch));
    if ops > u64::from(MAX_BATCH_OPS) || bytes > MAX_BATCH_BYTES {
        return Err(refusal(
            operation,
            id,
            prior,
            Unretirable::OverBudget { ops, bytes },
        ));
    }
    Ok(batch)
}

/// The budget counts and edges, the ceiling, and the refusals' fields, on this module's own
/// helpers; then the routing through [`unlink`] and both superseding commits over a real store.
#[cfg(test)]
mod tests;
