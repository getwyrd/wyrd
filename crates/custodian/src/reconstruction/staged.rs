//! Reconstruction's **staged** half (proposal 0016 decision 2's reconstruction row, `0016:825`;
//! its failure rows `0016:885-889`; the pre-mark and write-deadline rules, `0016:1285-1358`):
//! rebuilding a chunk that no committed chunk map names but a multipart upload's committed part
//! (`part:`) does, while the upload is still `Open`, by a fenced **re-place**.
//!
//! Scrub verifies a committed part's fragments exactly as it verifies a committed map's
//! (`crate::scrub`) and queues the ordinary obligation, which the pass used to keep and never
//! discharge: the part stayed a fragment short until it was published, or for good if it never
//! was. Here the chunk is rebuilt and moved by the destination-pre-mark rule every move that
//! adopts a pre-written fragment follows:
//!
//! ```text
//! choose:   per missing fragment, a server in a free failure domain, in this pass's fleet, with
//!           no desired:dserver:<S_new> record, at a position whose mark is absent or can be
//!           re-stamped (a mark that rules out one position never rules out its server)
//! pre-mark: require(mpu == Open@E) ∧ require(part == prior) ∧ each P_new's mark as read
//!           ∧ require_absent(desired:dserver:<S_new>)
//!           ──► orphan:<P_new> = { t, event }        t: the context clock, read now; FRESH
//!               delete vacated:<P_new> and vacated-spare:<P_new>, what an earlier committed move
//!               or a retirement drain owed it (`crate::vacated`)
//!               — except a P_new the part record already names (a fragment rebuilt in place):
//!               delete orphan:<P_new>, and mark nothing there
//! gate:     the move's writes are authorized together, once, only while the clock reads
//!           earlier than t + W_repoint
//! write:    every put_fragment(P_new, rebuilt shard, deadline = t + W_write) sent at once;
//!           the D server refuses each at or after its deadline
//! adopt:    require(mpu == Open@E) ∧ require(part == prior) ∧ require(orphan:<P_new> == pre-mark)
//!           (none for a P_new in place) ∧ require_absent(desired:dserver:<S_new>)
//!           ∧ each vacated P_old's mark as read
//!           ──► part: P_old → P_new, delete orphan:<P_new>, orphan:<P_old> = t',
//!               delete repair:<chunk>
//! ```
//!
//! **A position the part record already names is never marked** — the rule the committed movers
//! keep (`crate::premark`'s module doc, whose reasoning holds here unchanged). A fragment rebuilt in
//! place is written to a position that never stops being named while the move runs, so there is
//! nothing for a pre-mark to evidence. A pre-mark there would outlive its move whenever the move
//! ends without adopting — a Complete fencing it, a store fault or a stopped custodian at the
//! adoption, a write the D server answered may-have-landed — and the next pass, finding the chunk
//! whole, drains the obligation without touching it; once the part is published and a later
//! Complete supersedes the object, writing no mark of its own, GC would reclaim the fragment on
//! that old stamp before the retirement drain marked it (C-1, `docs/principles.md` §5). So the
//! pre-mark batch deletes whatever mark the position holds instead — under its exact bytes and
//! the batch's pins, so only while the position is still named — and writes none. It is
//! committed all the same, before any write: its stamp, at which the session was still `Open@E`
//! and the part record still named the position, anchors the write gate and the deadline. Nothing
//! marks a position the part record names without moving a record those pins cover (a fence
//! rewrites the session, a re-upload the part record, and the drain each installs marks only
//! after), so the position is still unmarked when the adoption lands.
//!
//! **An unreference stamped before the in-place batch and committed after it is covered by GC**
//! (#1100). On this path that is a competing re-place of the same fragment whose adoption was
//! built before the batch: it marks the position it vacates with a legacy mark under a stamp it
//! read before, and pins nothing this batch moves. That stamp says nothing about this move's
//! write, so GC never retires such a mark's key on it: it leaves its own observed mark there
//! first, stamped after a pass of its own read the mark, and retires that a late-write deadline
//! later — as on the committed path (`crate::premark`, `crate::gc`). The write, authorized before
//! the competing adoption applied, lands or is refused inside that deadline, under a mark.
//!
//! **No outcome strands a fragment.** Every fragment the re-place writes is, at every instant,
//! either named by the part record or covered by its pre-mark — or, rebuilt in place behind a
//! late competing adoption, by the mark GC leaves (above): the pre-mark is durable before the
//! write is sent, and only the batch that adopts the fragment deletes it. So:
//!
//! - a fence before the pre-mark — a Complete, an Abort or a reaper moving the session out of
//!   `Open@E`, or a writer replacing the part record — makes the pre-mark batch lose, and nothing
//!   is written at all;
//! - a fence after it makes the adoption lose (X29, `0016:888`): the part record is left
//!   byte-identical, the pre-mark stands over whatever was written to a new position, so GC
//!   reclaims it after grace, and the obligation stays queued — while a fragment rebuilt in place
//!   stays named, under no mark, or is marked by the fence's own drain. A repair blocked by a
//!   Complete is retried once the chunk is published (`0016:825`);
//! - GC recording its decision to reclaim a pre-mark (`reclaiming`, `crate::gc`,
//!   `0016:1312-1336`) makes the adoption lose on the pre-mark's exact bytes, whatever the
//!   adoption's latency;
//! - a write the D server refuses, or whose landing it cannot certify, adopts nothing, and
//!   whatever landed is under the pre-mark, or on a position the part record still names;
//! - and the adoption is the one batch that removes the obligation, so the obligation goes only
//!   once the repair is durable.
//!
//! **One fact for the drain fence** (`0016:885`: the fence that closes an intent's placement
//! closes a re-place's destination too). A destination is fenced by the *presence* of a
//! `desired:dserver:<S>` record, whatever its value — the fact `require_absent` tests. The
//! choice of destination reads exactly that fact and both batches pin it, so a server with any
//! desired-state record is passed over when destinations are chosen, never chosen, written to and
//! then refused at the adoption on every pass. A drain recorded after the choice makes the
//! pre-mark lose (nothing written) or the adoption lose (the pre-mark stands over what was).
//!
//! **One clock for the move's lifecycle** (ADR-0009). The pre-mark and each vacated position's
//! mark are stamped from [`ReconstructionContext::clock`] as their batches are built, the
//! `W_repoint` gate reads the same clock, and the destination write's deadline is fixed from the
//! pre-mark's own stamp: `t + W_write` ([`ReconstructionContext::staged_write_window_millis`]).
//! The D server enforces that deadline on its own clock, within `δ_clock` of this one
//! (`ChunkStore::put_fragment`, #638), and GC ages the marks on the same deployment clock. So:
//!
//! - however long the pass spent reading and assessing before it reached this repair, the stamp
//!   is read when the pre-mark is built, not when the pass began, so no write is ever sent with a
//!   deadline that had already passed when it was authorized;
//! - a destination's existing mark, whatever event wrote it and however young it is, is
//!   re-stamped fresh under a precondition on its exact bytes, so an earlier move's pre-mark is
//!   never reused as this one's;
//! - no write is authorized on a pre-mark `W_repoint` old or older (`0016:1339-1349`); and a
//!   worker that stalls after authorizing one delivers a write whose deadline is already fixed,
//!   which the D server refuses once it passes. A fragment this re-place writes therefore lands
//!   before `t + W_write` on the acceptor's clock, strictly inside its pre-mark's grace
//!   (`G_orphan > W_repoint + W_write + δ_clock`, `0016:1348`): no fragment is written after its
//!   evidence may have been reclaimed;
//! - and the writes of one move are authorized together, under the one pre-mark they all sit
//!   under, then sent together. One write's latency therefore never ages the pre-mark past the
//!   gate for the next: each write has the whole of `W_write` from the pre-mark to land in,
//!   however long the others take, so a chunk missing several fragments is repaired in one pass
//!   whenever every write is legal.
//!
//! **What it cannot read, it does not rewrite** (ADR-0045). A session record that will not
//! decode, or a vacated position whose `orphan:` value is none of the three mark shapes — or
//! either one whose value the store refuses to return — withholds the whole repair before anything
//! is written — named NEEDS-HUMAN, the obligation kept, the pass not certified
//! ([`Assessment::Withheld`]). A destination position whose mark will not decode, or is already
//! `reclaiming`, is never written: another position is chosen.

use std::collections::{HashMap, HashSet};
use std::future::Future;

use wyrd_core::metadata::{
    self, decode_orphan_mark, encode_orphan_mark, orphan_key, value_at, EcScheme, OrphanMark,
    StoredValue,
};
use wyrd_core::multipart::{decode_part_record, decode_session_record, PartRecord, SessionState};
use wyrd_core::write::encode_ec_fragment;
use wyrd_core::{erasure, repair};
use wyrd_traits::{
    write_deadline_outcome, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId,
    MetadataStore, Result, WriteBatch,
};

use super::{
    emit_staged, gather, Assessment, ReconstructionContext, RepairOutcome, RepairPlan, Target,
};
use crate::desired_state::desired_key;
use crate::gc::{object_name, staged_fragments_observing, StagedSet, W_REPOINT_MILLIS};
use crate::premark::{self, Candidate, DestinationMark};
use crate::vacated::end_all_owed;

/// This pass's reading of the staged classes: the protection class every staged reader shares,
/// and, for each chunk the pass owes a repair on, the committed part record that names it — both
/// from one walk ([`read`]).
#[derive(Default)]
pub(super) struct StagedReading {
    /// The staged protection class ([`StagedSet`]), exactly as GC, restore and the drain-status
    /// query build it.
    pub(super) set: StagedSet,
    /// One entry per committed part this pass owes a repair inside, held once however many of
    /// its chunks are owed — and only once a repair is owed inside it.
    parts: Vec<StagedPart>,
    /// For each owed chunk a committed part names, the first such part in the walk's key order —
    /// the first-reference rule the committed reading applies (`super::read_committed`).
    sites: HashMap<ChunkId, StagedSite>,
    /// Owed chunks that more than one committed part site names. Chunk ids are minted fresh per
    /// write and nothing copies one between parts, so only an inconsistent record gets here; but
    /// only the first site is repaired, so the obligation must never drain on the first site's
    /// word while another may still name a missing fragment. Such a chunk is repaired at its
    /// first site and its obligation is KEPT, loudly (`aliased-staged-record`), until a human
    /// resolves the records.
    aliased: HashSet<ChunkId>,
}

/// One committed part this pass owes a repair inside, as the walk read it: the snapshot every
/// repair inside it is built from and pinned to.
struct StagedPart {
    /// The owning session's `mpu:` key and its value exactly as the session listing read it, or its
    /// refusal, which withholds the repair as bytes that do not decode do ([`assess`]).
    session_key: Vec<u8>,
    session: StoredValue,
    /// The part record's key and its value exactly as read — the other pin of both batches,
    /// `require(part == prior)`.
    key: Vec<u8>,
    prior: Vec<u8>,
    /// Those bytes, decoded.
    record: PartRecord,
}

/// Where an owed chunk sits in [`StagedReading::parts`].
struct StagedSite {
    part: usize,
    /// The chunk's index within that part's own chunk list.
    index: usize,
}

/// What a staged [`RepairPlan`] repoints and where its rebuilt fragments go, fixed before
/// anything is written.
pub(super) struct StagedTarget {
    /// Index into [`StagedReading::parts`].
    part: usize,
    /// The part's session record as read, `Open`. Both batches of the re-place require these
    /// bytes — `require(mpu == Open@E)` — and every session transition rewrites them, bumping the
    /// epoch, so any fence fails the re-place.
    session: Vec<u8>,
    /// One per missing fragment, in the plan's `missing` order.
    destinations: Vec<Destination>,
    /// The part record the adoption writes ([`repointed_part`]).
    next: Vec<u8>,
}

/// Where one rebuilt fragment goes, and the two marks the move pins: the destination position's,
/// which the pre-mark replaces, and the vacated position's, which the adoption replaces.
struct Destination {
    /// The fragment index it rebuilds — one of the plan's `missing`.
    index: usize,
    dserver: DServerId,
    /// The mark at the destination position, as the choice of destination read it.
    mark: DestinationMark,
    /// The mark at the position the move vacates — the part record's current placement for
    /// this index — as the assessment read it.
    vacated: VacatedMark,
}

impl Destination {
    /// Whether the fragment is rebuilt on the server `placement` — the part record's, as read —
    /// already names for it: its position stays named, so it is neither vacated nor ever marked.
    fn in_place(&self, placement: &[DServerId]) -> bool {
        placement.get(self.index) == Some(&self.dserver)
    }
}

/// The `orphan:` mark at a position the move vacates, as read.
enum VacatedMark {
    /// No mark: the adoption writes one, under `require_absent`.
    Absent,
    /// A legacy or structured mark from another event: re-stamped with the adoption's own
    /// instant, under a precondition on these exact bytes.
    Stamped(Vec<u8>),
    /// GC has already recorded its decision to reclaim the position. No writer replaces such a
    /// mark (`metadata::OrphanMark`), and none needs to: it already evidences the vacated bytes,
    /// and GC finishes the reclaim.
    Reclaiming,
}

/// Read this pass's [`StagedReading`] for `queue`, through the one staged walk
/// ([`staged_fragments_observing`]): owned entries, then committed parts, session by session in
/// bounded pages, before the committed namespace (`super::reconcile` says why). A part is held
/// only when it names a chunk this pass owes a repair on and no earlier part in key order already
/// does.
pub(super) async fn read(meta: &dyn MetadataStore, queue: &[ChunkId]) -> Result<StagedReading> {
    let owed: HashSet<ChunkId> = queue.iter().copied().collect();
    let mut parts = Vec::new();
    let mut sites = HashMap::new();
    let mut aliased = HashSet::new();
    let set = staged_fragments_observing(meta, |read| {
        let mut held = None;
        for (index, chunk) in read.record.chunks().iter().enumerate() {
            if !owed.contains(&chunk.id) {
                continue;
            }
            if sites.contains_key(&chunk.id) {
                aliased.insert(chunk.id);
                continue;
            }
            let part = *held.get_or_insert_with(|| {
                parts.push(StagedPart {
                    session_key: read.session_key.to_vec(),
                    session: read.session.clone(),
                    key: read.key.to_vec(),
                    prior: read.value.to_vec(),
                    record: read.record.clone(),
                });
                parts.len() - 1
            });
            sites.insert(chunk.id, StagedSite { part, index });
        }
    })
    .await?;
    Ok(StagedReading {
        set,
        parts,
        sites,
        aliased,
    })
}

/// Assess an owed chunk that no committed chunk map names, against the committed part that names
/// it — `None` when no committed part does (the caller then keeps an obligation an owned entry
/// still names, and drains one nothing names).
///
/// A chunk whose upload has left `Open` is kept: every other state has already fenced a
/// re-place, and the repair runs once the chunk is published (`0016:825`). An `Open` upload's
/// chunk is gathered and verified exactly as a committed one is, against the scheme its part
/// record carries, and settles the same way ([`super::Gathered::settle`]): at full redundancy
/// its obligation drains as a duplicate finding, and below `k` it is `Unreachable` or
/// `Unrepairable`. Otherwise its destinations are chosen here, before anything is written, and one
/// no usable destination can take is `Blocked`, off the repairable-backlog gauge like a committed
/// chunk with no free domain.
pub(super) async fn assess(
    ctx: &ReconstructionContext<'_>,
    stores: &HashMap<DServerId, &dyn ChunkStore>,
    staged: &StagedReading,
    chunk: ChunkId,
) -> Result<Option<Assessment>> {
    let Some(site) = staged.sites.get(&chunk) else {
        return Ok(None);
    };
    let part = &staged.parts[site.part];
    // Only an `Open` session's part may be repointed: the re-place is fenced exactly like a part
    // upload, and every other state has fenced it already. Both batches pin these same bytes, so
    // a session fenced after this read fails them too.
    let session = match part.session.decoded_with_bytes(decode_session_record) {
        Ok((read, session)) if matches!(session.state(), SessionState::Open {}) => read.to_vec(),
        Ok(_) => {
            emit_staged(chunk, "session-not-open");
            return Ok(Some(Assessment::Staged));
        }
        Err(fault) => {
            emit_withheld(chunk, &object_name(&part.session_key), &fault);
            return Ok(Some(Assessment::Withheld));
        }
    };
    let chunk_ref = &part.record.chunks()[site.index];
    // A staged placement is trusted only at exactly one D server per fragment
    // (`crate::gc::StagedSet`'s rule), and the staged class holds a chunk whose record breaks it,
    // which the caller keeps before asking here — so this holds by construction. Checked all the
    // same: a rebuild indexes the placement by fragment.
    if chunk_ref.placement.len() != usize::from(chunk_ref.fragment_count()) {
        emit_staged(chunk, "untrusted-staged-record");
        return Ok(Some(Assessment::Staged));
    }
    let (k, m) = match chunk_ref.scheme {
        // A single-copy chunk has no second source to rebuild from: classified exactly as the
        // committed assessment classifies one (`super::assess`), before any fragment is fetched,
        // so a staged and a committed single-copy chunk raise the same signal for the same
        // obligation. Recovering a single copy is a replica-copy concern on both paths, not
        // erasure reconstruction's.
        EcScheme::None => return Ok(Some(Assessment::Unrepairable)),
        EcScheme::ReedSolomon { k, m } => (usize::from(k), usize::from(m)),
    };
    let gathered = gather(ctx, stores, chunk, &chunk_ref.placement, chunk_ref.scheme).await?;
    if let Some(settled) = gathered.settle(k) {
        // The first site at full redundancy says nothing about the other sites an aliased chunk
        // has: draining here would discard the only record that one of them may still name a
        // missing fragment (review of PR #826).
        if matches!(settled, Assessment::Drain) && staged.aliased.contains(&chunk) {
            emit_staged(chunk, "aliased-staged-record");
            return Ok(Some(Assessment::Staged));
        }
        return Ok(Some(settled));
    }

    // The mark at each position the move would vacate, read now, so that one no writer can parse,
    // or the store refuses to return, withholds the repair before anything is written (ADR-0045) —
    // and so the adoption can pin the bytes it replaces.
    let mut vacated = Vec::with_capacity(gathered.missing.len());
    for &index in &gathered.missing {
        let key = orphan_key(chunk_ref.placement[index], fragment(chunk, index));
        vacated.push(match value_at(ctx.meta, &key).await? {
            None => VacatedMark::Absent,
            Some(StoredValue::Refused(refused)) => {
                emit_withheld(chunk, &object_name(&key), &refused.to_string());
                return Ok(Some(Assessment::Withheld));
            }
            Some(StoredValue::Read(current)) => match decode_orphan_mark(&current) {
                Ok(mark) if mark.is_reclaiming() => VacatedMark::Reclaiming,
                Ok(_) => VacatedMark::Stamped(current.to_vec()),
                Err(fault) => {
                    emit_withheld(chunk, &object_name(&key), &fault.to_string());
                    return Ok(Some(Assessment::Withheld));
                }
            },
        });
    }
    let admission = StagedAdmission { ctx, stores, chunk };
    let Some(chosen) = premark::choose(
        ctx.topology,
        &gathered.survivor_domains,
        &gathered.missing,
        &admission,
    )
    .await?
    else {
        return Ok(Some(Assessment::Blocked));
    };
    // `chosen` is in `missing` order, as `vacated` is.
    let destinations: Vec<Destination> = chosen
        .into_iter()
        .zip(vacated)
        .map(|((index, dserver, mark), vacated)| Destination {
            index,
            dserver,
            mark,
            vacated,
        })
        .collect();
    let Some(next) = repointed_part(part, site.index, &destinations) else {
        emit_withheld(
            chunk,
            &object_name(&part.key),
            "the repointed part record could not be derived from the stored bytes",
        );
        return Ok(Some(Assessment::Withheld));
    };
    Ok(Some(Assessment::Repairable(Box::new(RepairPlan {
        target: Target::Staged(StagedTarget {
            part: site.part,
            session,
            destinations,
            next,
        }),
        chunk_id: chunk,
        k,
        m,
        survivors: gathered.survivors,
        missing: gathered.missing,
        placement: chunk_ref.placement.clone(),
        len: chunk_ref.len as usize,
    }))))
}

/// What the staged re-place admits as a destination ([`premark::Admission`]): a server in this
/// pass's fleet, fenced by no desired-state record ([`candidate`]), at a position whose mark
/// allows a write ([`position`]). The choice itself is the one every move of a chunk's fragments
/// makes ([`premark::choose`]): a position ruled out never rules out its server, so a chunk
/// missing several fragments is never blocked by one bad position while a valid assignment
/// exists — the servers swap fragments instead.
struct StagedAdmission<'a, 'c> {
    ctx: &'a ReconstructionContext<'c>,
    stores: &'a HashMap<DServerId, &'a dyn ChunkStore>,
    chunk: ChunkId,
}

impl premark::Admission for StagedAdmission<'_, '_> {
    fn candidate(
        &self,
        dserver: DServerId,
    ) -> impl Future<Output = Result<Option<Candidate>>> + Send {
        candidate(self.ctx, self.stores, self.chunk, dserver)
    }

    fn position(
        &self,
        dserver: DServerId,
        index: usize,
    ) -> impl Future<Output = Result<Option<DestinationMark>>> + Send {
        position(self.ctx, self.chunk, dserver, index)
    }
}

/// `dserver` as a server a rebuilt fragment of `chunk` may go to, or `None` when it may take none:
/// outside this pass's fleet view, or fenced by a `desired:dserver:<S>` record — present at all,
/// whatever its value, the fact both batches pin with `require_absent`. Each is named on the audit
/// seam.
async fn candidate(
    ctx: &ReconstructionContext<'_>,
    stores: &HashMap<DServerId, &dyn ChunkStore>,
    chunk: ChunkId,
    dserver: DServerId,
) -> Result<Option<Candidate>> {
    let domain = match ctx.topology.domain_of(dserver) {
        Some(domain) if stores.contains_key(&dserver) => domain,
        _ => {
            emit_passed_over(chunk, &format!("dserver {dserver}"), "outside-fleet");
            return Ok(None);
        }
    };
    if value_at(ctx.meta, &desired_key(dserver)).await?.is_some() {
        emit_passed_over(chunk, &format!("dserver {dserver}"), "desired-state");
        return Ok(None);
    }
    Ok(Some(Candidate {
        dserver,
        domain: domain.clone(),
    }))
}

/// The mark at the position fragment `index` of `chunk` would take on `dserver`, or `None` when
/// that position may not be written: its mark is already `reclaiming` (a fragment written there
/// could be deleted by the reclaim in progress, and no writer replaces such a mark), or no writer
/// can parse it (never overwritten, ADR-0045). Each is named on the audit seam; the server may
/// still take another fragment.
async fn position(
    ctx: &ReconstructionContext<'_>,
    chunk: ChunkId,
    dserver: DServerId,
    index: usize,
) -> Result<Option<DestinationMark>> {
    let frag = fragment(chunk, index);
    Ok(
        match premark::destination_mark(ctx.meta, dserver, frag).await? {
            Ok(mark) => Some(mark),
            Err(premark::Unusable::Reclaiming) => {
                emit_passed_over(
                    chunk,
                    &object_name(&orphan_key(dserver, frag)),
                    "reclaiming",
                );
                None
            }
            Err(premark::Unusable::Unreadable(fault)) => {
                emit_unreadable_destination(
                    chunk,
                    &object_name(&orphan_key(dserver, frag)),
                    &fault,
                );
                None
            }
        },
    )
}

/// Re-place `plan`'s missing fragment(s) of a committed part's chunk: rebuild, pre-mark each
/// destination the part record does not already name (and clear the mark from each one it does),
/// authorize every write at once under the `W_repoint` gate and send them together under the
/// deadline, and adopt in one commit pinned to the session, the part record, each pre-mark and
/// each destination's drain key — the sequence, and why no outcome strands a fragment or leaves a
/// mark on a position the part record names, is this module's own doc.
///
/// [`RepairOutcome::Aborted`] when the move stopped before it could adopt anything and is simply
/// started again next pass — a pre-mark batch that lost its precondition, a pre-mark `W_repoint`
/// old before a write was authorized, a write the D server refused past its deadline or could not
/// certify; [`RepairOutcome::Conflict`] when the adoption lost, which the pass does not certify
/// over, as for a committed repair; [`RepairOutcome::Refused`] when the repointed part record
/// would cross the value ceiling. A store fault fails the pass, as on the committed path; every
/// pre-mark already written covers whatever landed on a new position, and a fragment rebuilt in
/// place lands on a position the part record still names, under no mark.
pub(super) async fn repair(
    ctx: &ReconstructionContext<'_>,
    stores: &HashMap<DServerId, &dyn ChunkStore>,
    staged: &StagedReading,
    target: &StagedTarget,
    plan: &RepairPlan,
) -> Result<RepairOutcome> {
    let part = &staged.parts[target.part];
    let (k, m, chunk) = (plan.k, plan.m, plan.chunk_id);

    // REFUSE, AND WRITE NOTHING AT ALL, a repoint whose record would cross the value ceiling —
    // the committed path's rule (`super::repair_chunk`), judged on the very bytes the adoption
    // writes.
    if let Some(ceiling) = metadata::flat_value_ceiling_crossed(&target.next) {
        return Ok(RepairOutcome::Refused {
            bytes: target.next.len(),
            ceiling,
        });
    }

    // Rebuild the chunk from any `k` survivors and re-derive every shard (`erasure::encode` is
    // deterministic, so a rebuilt shard is byte-identical to the original), then resolve each
    // destination's store — all before anything is written.
    let data = erasure::reconstruct(k, m, plan.len, &plan.survivors)?;
    let shards = erasure::encode(k, m, &data)?;
    let mut writes = Vec::with_capacity(target.destinations.len());
    for dest in &target.destinations {
        // Chosen from this pass's fleet (`candidate`), so always found; fail safe regardless.
        let Some(&store) = stores.get(&dest.dserver) else {
            emit_staged_aborted(chunk, "destination-outside-fleet");
            return Ok(RepairOutcome::Aborted);
        };
        let bytes = encode_ec_fragment(
            chunk,
            dest.index as u16,
            k as u8,
            m as u8,
            &shards[dest.index],
        );
        writes.push((store, fragment(chunk, dest.index), bytes));
    }

    // PRE-MARK every destination, durably, before any write is sent: from here on a fragment the
    // move writes is covered by evidence GC acts on, or sits on a position the part record still
    // names, whichever way the adoption goes. Stamped from the context's clock as the batch is
    // built, under this move's own event, FRESH whatever mark was there before — and pinned to the
    // session, the part record and each destination's drain key, so a fence or a drain that
    // already landed writes nothing at all. A destination the part record already names (a
    // fragment rebuilt in place) gets no pre-mark: the batch deletes whatever mark it holds, under
    // that mark's exact bytes, and writes none (the module doc says why). The batch is committed
    // even when it marks nothing, before any write: its stamp, at which every pin still held,
    // anchors the write gate and the deadline.
    let stamp = ctx.clock.now_millis();
    let premark = encode_orphan_mark(&OrphanMark::structured(stamp, move_event(chunk, stamp))?);
    let mut batch = WriteBatch::new()
        .require(part.session_key.clone(), target.session.clone())
        .require(part.key.clone(), part.prior.clone());
    for dest in &target.destinations {
        let key = orphan_key(dest.dserver, fragment(chunk, dest.index));
        batch = match &dest.mark {
            DestinationMark::Absent => batch.require_absent(key.clone()),
            DestinationMark::Stamped(current) => batch.require(key.clone(), current.clone()),
        };
        // Whatever an earlier move or drain still owed the position ends here, as in a committed
        // move's pre-mark (`crate::premark`): the pre-mark is the fresher evidence.
        batch = end_all_owed(batch, dest.dserver, fragment(chunk, dest.index));
        batch = match (&dest.mark, dest.in_place(&plan.placement)) {
            (_, false) => batch.put(key, premark.clone()),
            // Rebuilt in place: the position stays named, so a mark there is stale — deleted,
            // and none is written. An unreference whose mark is stamped before this batch and
            // commits after it is covered by GC's observed mark (the module doc, #1100).
            (DestinationMark::Stamped(_), true) => batch.delete(key),
            (DestinationMark::Absent, true) => batch,
        }
        .require_absent(desired_key(dest.dserver));
    }
    if ctx.meta.commit(batch).await? == CommitOutcome::Conflict {
        emit_staged_aborted(chunk, "pre-mark-lost");
        return Ok(RepairOutcome::Aborted);
    }

    // deferred: #825 — settling this move's pre-marks. Every abort from here on leaves each
    // pre-mark standing, which is what keeps whatever landed beneath it evidenced; two residuals
    // of that are the follow-up's. A pre-mark whose write never landed (the gate below refused
    // it, or the D server did) stays in the `orphan:` ledger, since GC's sweep keeps every
    // structured mark (`crate::gc::LATE_WRITE_DEADLINE_MILLIS`) — a mark kept too long, never a
    // fragment left without one. And a write the D server answered `WriteEffect::Unknown` may land
    // after GC has reclaimed its pre-mark, which can leave bytes behind only on a destination that
    // already held them from an earlier aborted attempt (`crates/traits/src/lib.rs:862-902`).
    //
    // AUTHORIZE every write at once, only while the pre-mark is younger than `W_repoint`
    // (`0016:1339-1349`: a caller-side deadline gating a caller-side action), then SEND them
    // together, each carrying the deadline fixed at the pre-mark's own stamp, which the D server
    // refuses at or after. One gate for the move, never one per write: the writes sit under the
    // one pre-mark that authorizes them, so a slow but legal write never ages it past the gate
    // for the next one — which would refuse that write on every pass while each pass rewrote the
    // first, leaving the chunk degraded for good. Sent together, each write has the whole window
    // from the pre-mark to land in, however long the others take. The fan-out is the write path's
    // own (`wyrd_core::write::write_fragments`): the futures are polled on this task, no task is
    // spawned, and every write has answered before the move goes on, so nothing outlives the pass.
    // Each await is bounded as every fragment write's is, by the D-server client's own request
    // timeout set at composition — the caller-side half of `W_write`
    // (`crates/chunkstore-grpc/src/client.rs:264-271`).
    if ctx.clock.now_millis() >= stamp.saturating_add(W_REPOINT_MILLIS) {
        emit_staged_aborted(chunk, "pre-mark-stale");
        return Ok(RepairOutcome::Aborted);
    }
    let deadline = stamp.saturating_add(ctx.staged_write_window_millis);
    let sent = writes
        .into_iter()
        .map(|(store, frag, bytes)| store.put_fragment(frag, bytes, Some(deadline)));
    // A write the D server refused, or one whose landing it could not certify, adopts nothing:
    // whatever landed is under its pre-mark. Any other fault fails the pass, as on the committed
    // path.
    let mut refused = None;
    for answered in futures_util::future::join_all(sent).await {
        let Err(fault) = answered else {
            continue;
        };
        let Some(refusal) = write_deadline_outcome(fault.as_ref()) else {
            return Err(fault);
        };
        if refusal.effect.may_have_landed() {
            refused = Some("write-unverified");
        } else {
            refused.get_or_insert("write-deadline-expired");
        }
    }
    if let Some(reason) = refused {
        emit_staged_aborted(chunk, reason);
        return Ok(RepairOutcome::Aborted);
    }

    // ADOPT, in ONE commit: the part record repointed, each pre-mark consumed, each vacated
    // position marked, the obligation drained. It lands only while the session is still `Open`
    // at the epoch this pass read, the part record is still the one it read, every pre-mark still
    // holds the exact bytes written above (GC swaps a mark to `reclaiming` before it deletes
    // anything), and no drain has been recorded on a destination since it was chosen. A
    // destination rebuilt in place carries no pre-mark, so it has none to consume.
    //
    // The vacated position is marked when it stops being named, stamped from the same clock. The
    // mark is the legacy shape the committed path's repair leaves on a vacated position
    // (`super::repair_chunk`): it is written AFTER its fragment — nothing this move does writes
    // under it — which is the shape GC's sweep of marks with no fragment beneath them retires
    // (`crate::gc`).
    let vacated_mark = encode_orphan_mark(&OrphanMark::legacy(ctx.clock.now_millis()));
    let mut adopt = WriteBatch::new()
        .require(part.session_key.clone(), target.session.clone())
        .require(part.key.clone(), part.prior.clone())
        .put(part.key.clone(), target.next.clone());
    // An aliased chunk's obligation outlives this repair: only its first site is repointed
    // ([`StagedReading::aliased`]), so the next pass keeps it queued and says why.
    if !staged.aliased.contains(&chunk) {
        adopt = adopt.delete(repair::repair_key(chunk));
    }
    for dest in &target.destinations {
        adopt = adopt.require_absent(desired_key(dest.dserver));
        if dest.in_place(&plan.placement) {
            // Rebuilt in place: the position stays named, so nothing is vacated, and it carries
            // no pre-mark to consume.
            continue;
        }
        let key = orphan_key(dest.dserver, fragment(chunk, dest.index));
        adopt = adopt.require(key.clone(), premark.clone()).delete(key);
        let vacated = plan.placement[dest.index];
        let key = orphan_key(vacated, fragment(chunk, dest.index));
        adopt = match &dest.vacated {
            VacatedMark::Absent => adopt
                .require_absent(key.clone())
                .put(key, vacated_mark.clone()),
            VacatedMark::Stamped(current) => adopt
                .require(key.clone(), current.clone())
                .put(key, vacated_mark.clone()),
            VacatedMark::Reclaiming => adopt,
        };
    }
    Ok(match ctx.meta.commit(adopt).await? {
        CommitOutcome::Committed => RepairOutcome::Committed,
        // Lost: nothing was adopted and the obligation stays queued. Each fragment written to a
        // new position stays under its pre-mark, which GC reclaims after grace; one rebuilt in
        // place stays on a position the part record still names, under no mark.
        CommitOutcome::Conflict => RepairOutcome::Conflict,
    })
}

/// The bytes the adoption writes under the part record's key: the stored value with the chunk at
/// `chunk_index` placed on `destinations`, and nothing else changed — or `None` if they cannot be
/// derived.
///
/// A [`PartRecord`] has no writer-side constructor (`crates/core/src/multipart.rs:2491`), so the
/// new value is derived from the stored bytes themselves. The one decoder accepts exactly the
/// canonical encoding ([`decode_part_record`]'s canonical-bytes gate, `multipart.rs:1927-1937`),
/// which spells the chunk list as `metadata::encode` spells it, so that list is found in the
/// stored bytes and replaced by the repointed one, and every other byte is kept. The result is
/// kept only if the same decoder reads it back as exactly the record intended — the repointed
/// chunks and every other field as stored — so this never writes a part record the decoder would
/// refuse, nor one that differs from the stored record in anything but the placement it moves.
fn repointed_part(
    part: &StagedPart,
    chunk_index: usize,
    destinations: &[Destination],
) -> Option<Vec<u8>> {
    let mut chunks = part.record.chunks().to_vec();
    for dest in destinations {
        chunks[chunk_index].placement[dest.index] = dest.dserver;
    }
    let stored = metadata::encode(&part.record.chunks());
    let at = part
        .prior
        .windows(stored.len())
        .position(|window| window == &stored[..])?;
    let mut next = Vec::with_capacity(part.prior.len());
    next.extend_from_slice(&part.prior[..at]);
    next.extend_from_slice(&metadata::encode(&chunks));
    next.extend_from_slice(&part.prior[at + stored.len()..]);
    let read_back = decode_part_record(&next).ok()?;
    (read_back.chunks() == chunks.as_slice()
        && read_back.len() == part.record.len()
        && read_back.digest() == part.record.digest()
        && read_back.committed_at_millis() == part.record.committed_at_millis()
        && read_back.session_epoch() == part.record.session_epoch())
    .then_some(next)
}

/// This move's identity on its pre-marks — 0016's per-move nonce (`0016:1174-1187`), minted when
/// the move begins: the chunk and the pre-mark's own stamp, never a coordinate successive moves
/// share (the session epoch, the part record). This move never takes the same-identity arm (it
/// re-stamps every mark it meets, under a precondition on the mark's exact bytes), so two moves of
/// one chunk minting the same identity in one millisecond cost nothing but the identity.
fn move_event(chunk: ChunkId, stamp: u64) -> String {
    format!("replace:{}:{stamp}", wyrd_traits::chunk_hex(chunk))
}

fn fragment(chunk: ChunkId, index: usize) -> FragmentId {
    FragmentId {
        chunk,
        index: index as u16,
    }
}

/// Emit a staged repair **withheld** because a record it would have to rewrite or pin cannot be
/// read — the upload's session record, the `orphan:` mark at a position the move would vacate,
/// or the part record's own bytes — on the durability-plane seam. NEEDS-HUMAN: nothing was
/// written, the record is left byte for byte as it is, the obligation stays queued, and the pass
/// does not certify until the record is repaired.
fn emit_withheld(chunk: ChunkId, record: &str, fault: &str) {
    tracing::warn!(monotonic_counter.reconstruction_withheld_staged_repairs = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.reconstruction.audit",
        action = "withheld-staged-repair",
        chunk = %wyrd_traits::chunk_hex(chunk),
        record = %record,
        fault = %fault,
        "reconstruction withheld a staged repair: a record it would have to rewrite cannot be read, and it never overwrites what it cannot parse; NOTHING was written and the obligation stays queued — NEEDS-HUMAN",
    );
}

/// Emit why a staged re-place stopped before it could adopt anything, on the same seam (the
/// `reconstruction_aborted` offset itself is `super::emit_aborted`'s).
fn emit_staged_aborted(chunk: ChunkId, reason: &'static str) {
    tracing::info!(
        target: "wyrd.custodian.reconstruction.audit",
        action = "staged-aborted",
        reason,
        chunk = %wyrd_traits::chunk_hex(chunk),
        "a staged re-place stopped before adopting anything; every fragment it wrote stays under its pre-mark, and the obligation stays queued",
    );
}

/// Emit a server (`outside-fleet`, `desired-state`) or a position (`reclaiming`) a staged
/// re-place of `chunk` will not place a fragment on, on the same seam. Another is chosen.
fn emit_passed_over(chunk: ChunkId, subject: &str, reason: &'static str) {
    tracing::info!(
        target: "wyrd.custodian.reconstruction.audit",
        action = "destination-passed-over",
        reason,
        subject = %subject,
        chunk = %wyrd_traits::chunk_hex(chunk),
        "a staged re-place passed over a destination it may not use; another is chosen",
    );
}

/// Emit a destination position whose `orphan:` mark is none of the three mark shapes, on the same
/// seam: NEEDS-HUMAN — the mark is never overwritten (ADR-0045) and is left for a human byte for
/// byte, as GC leaves one; the re-place chooses another position.
fn emit_unreadable_destination(chunk: ChunkId, mark: &str, fault: &str) {
    tracing::warn!(monotonic_counter.reconstruction_unreadable_destination_marks = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.reconstruction.audit",
        action = "unreadable-destination-mark",
        chunk = %wyrd_traits::chunk_hex(chunk),
        mark = %mark,
        fault = %fault,
        "a staged re-place passed over a destination whose orphan mark it cannot read; the mark is left in place and another position is chosen — NEEDS-HUMAN",
    );
}
