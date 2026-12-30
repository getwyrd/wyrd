//! The **`retire:bytes:` mode** of the retirement drain (#1062): every fragment position an
//! obligation names is orphan-marked, and only then is the record that named it deleted (proposal
//! 0016 decision 4 rule 2, `0016:1123`: evidence precedes the lifting of protection). The
//! obligation goes with its last record or, for a row whose bytes no record names, with its last
//! mark — never with a position it names left unmarked.
//!
//! # The rows, and what one entry is
//!
//! An obligation has one component that carries its bytes, walked entry by entry in the order its
//! cursor counts them ([`RetireCursor`], whose `item` is the next position inside an entry):
//!
//! | Row | Entry | Its positions | Deleted once they are marked |
//! |---|---|---|---|
//! | `{parts: <set>}`, `{parts: all}` | a part number | its `part:` record's chunks, at their recorded placement | the `part:` and `psum:` records |
//! | `{chunks}` | a chunk of the list | its fragments | — |
//! | flat `{generation}` | a chunk of the list | its fragments | — |
//! | segmented `{generation}` | a segment index | its `seg:` record's chunks, at the placement read **now** (`0016:2432-2440`) | the `seg:` record |
//!
//! A segmented `{generation}` also stands for a **flat** one whose chunk list was too long for one
//! obligation: the batch that removed it wrote the list out as the `seg:` records of a group of its
//! own (#1180). The walk is the same: nothing but the obligation names those records either.
//!
//! A `session` component (`{session}`, `{session, all}`, `{session, parts}`) owes the session's
//! owned `sidx:` residue. Walking that range is the session leg's ([`super::sessions`]); this mode
//! reads one row of it, and while the range is not empty the obligation never goes. For a session
//! in `Aborting` or `Completed`, which the owned walk drains, the step **waits**
//! ([`OWNED_RESIDUE_FIRST`]); for any other — its record absent, undecodable or still before the
//! teardown — the obligation is the only deleter in reach of that residue and is **held**
//! ([`Hold::OwnedResidue`]).
//!
//! # The mark guard: the `reclaiming` check, then three arms
//!
//! Every position's mark is read through the one codec (`metadata::decode_orphan_mark`), and its
//! event identity is this obligation's token — the one GC's keyed protection looks up
//! (`crate::gc`, `retirement_draining`), so a mark this drain wrote protects its fragment until the
//! obligation is gone:
//!
//! * **(0)** a `reclaiming` mark, whatever event it carries, is **never replaced**
//!   (`metadata.rs:154-168`): GC deletes its key blind after destroying the fragment, so a value
//!   written over it would vanish with it. The step stops there, its cursor at or before the
//!   position. Where no record the drain keeps names the position, GC finishes the reclaim and
//!   deletes the key, and a later step takes arm (c) — the step **waits** ([`AWAITING_GC`]), unless
//!   a settlement record nobody can read keeps GC from it for good ([`super::unmarkable`]). Where
//!   a `part:` record the drain keeps names it, GC never moves (the staged class outranks the mark,
//!   `gc.rs:654-668`, and its sweep keeps the key, `gc.rs:887-893`): the step **holds**
//!   ([`Hold::ReclaimingRetained`]), audited as needing a human. It never deletes the record on
//!   the strength of that mark: GC would then resume the reclaim with no grace this retirement
//!   gave.
//! * **(a)** this obligation's own event ⇒ skipped, no mutation, its stamp intact.
//! * **(b)** another event, or a legacy mark (no identity) ⇒ re-stamped under
//!   `require(orphan:<pos> == prior)`, with this event and a fresh stamp.
//! * **(c)** absent ⇒ written under `require_absent(orphan:<pos>)`.
//!
//! A commit that loses a precondition re-reads the obligation and plans again, which re-reads
//! every mark: a value GC moved to `reclaiming` meanwhile is arm (0), never a retry of (b).
//!
//! **A mark nobody can read** — none of the three shapes, or refused by the store — is kept as it is,
//! as GC keeps it. Where no record the drain keeps names the position, it holds back its own fragment
//! and nothing else (#1181): the drain leaves the grace it gives the position on record beside the
//! mark, and goes on ([`super::unmarkable`]). That record evidences the position as this obligation's
//! own mark would, and what the rules below say of a marked position holds for it. Where a `part:`
//! record the drain keeps names it, the step **holds** ([`Hold::UnreadableMark`]).
//!
//! # Marks before deletes, in two commits
//!
//! A record is deleted only in a step **after** the one whose commit marked its last position:
//! the step deletes an entry's records only when every one of its positions already carried this
//! obligation's mark when the step read it (arm (a)), or lies before the stored cursor, which no
//! step moves past a position it has not marked. So no batch both marks a position and deletes the
//! record naming it, and between the two commits the position carries both. A step marks as far
//! as its budget reaches ([`super::MARKS_PER_STEP`] positions, [`super::ENTRIES_PER_MARKING_STEP`]
//! entries); the cursor stops at the first entry it has not finished, with the count of that
//! entry's positions marked. Marks it wrote past that entry are not in the cursor: the next step
//! reads them again, finds them its own, and deletes the records they cover.
//!
//! Each mark carries the stamp the leg read for this step from the loop's clock
//! ([`super::visit`]), so grace for drained bytes starts at the drain (`0016:1098-1104`).
//!
//! # Placements are validated before marking
//!
//! A `part:` record or a `{chunks}` list carries a staged placement, held to exactly one D server
//! per fragment (`crate::gc::staged_placement`, the rule GC's staged class applies); a generation's
//! chunks are committed ones, empty (the identity fallback) or exactly that length
//! (`ChunkRef::checked_fragments`). An entry whose placement fails is never marked from and never
//! deleted ([`Hold::UntrustedPlacement`]); one whose record is absent or will not decode, neither
//! ([`Hold::RecordUnreadable`]). That includes the entry the stored cursor counts marks inside
//! when a range walk finds its record gone — its page empty, or its first record past it: the
//! record was the only list of the entry's remaining positions, so the walk never takes its
//! absence for the end of the component. The step stops there, and the obligation and its cursor
//! stay: the safe direction, since GC reclaims no fragment it holds no mark for, and its staged
//! class holds every fragment of an untrusted `part:` record's chunk whole.
//!
//! **Except for an `Aborting` session's `part:` record** (the parent module's *Untrusted records*):
//! on a pass that sees the whole fleet its untrusted chunks are found by chunk id. Its **items**,
//! which the cursor's `item` counts, are its trusted chunks' placed positions in record order and
//! then its untrusted chunks in chunk-id order, **one item a chunk**: a step resumes inside the
//! trusted positions as for any entry, and an untrusted chunk is covered only once every fragment
//! bearing its id that the fleet's listings find has been read in that one step — marked, or
//! already this obligation's. A listing is no order a cursor can count into: a fragment that leaves
//! it moves every later one down, so a count would step over one never marked. Nothing adds one to
//! a part's chunk once the session has left `Open` — the part's commit followed every write's `Ok`,
//! and reconstruction's re-place runs only for an `Open` upload and marks its target first — so a
//! chunk covered stays covered. The record is deleted, as any entry's, in a step after the one
//! that marked its last item. The step lists the fleet once, when it reaches the untrusted chunks,
//! and stops after that entry. A chunk listed past what one step reads is held
//! ([`Hold::ListingPastStep`]); on a pass that does not see the whole fleet the entry is held
//! before anything of it is marked ([`Hold::PartialFleet`]); for a session in any other state, or
//! one whose record cannot be read, the hold above stays.
//!
//! # Segments before parts
//!
//! For a session token `s:<id>:<E>` whose `retire:records:` obligation still owes `{seg}` (one
//! rolled-back `Completing` attempt's segments), this mode deletes no `part:` record under the same
//! token until that records obligation is gone; it may still write marks. The post-restore check
//! requires every surviving segment's chunks to be held by a surviving part
//! (`crate::restore`, `check_attempt`), so draining the two independently would make an honest
//! half-drained state read as damage. The check is one keyed read; while it holds, a step with
//! nothing else to do **waits** ([`SEGMENTS_FIRST`]).
//!
//! # Bounded
//!
//! A step reads one `sidx:` row, the records obligation, at most
//! [`super::ENTRIES_PER_MARKING_STEP`] records (one keyed read each for a part-number set, one page
//! for `all` or a segment range) and at most [`super::MARKS_PER_STEP`] marks — less one, when it
//! reads the session record of an untrusted `part:` record, and less [`super::unmarkable::READS`]
//! for each mark it may not write over — and lists the fleet at most once; its
//! batch carries at most two operations per mark and two per deleted entry beside its fixed two
//! ([`super::READS_PER_MARKING_STEP`]).

use std::collections::BTreeSet;

use wyrd_core::metadata::{
    self, decode_orphan_mark, encode_orphan_mark, orphan_key, seg_key, seg_range_prefix, value_at,
    ChunkRef, OrphanMark, SegmentGroup, SegmentRecord, StoredValue, MAX_SEGMENT_INDEX,
};
use wyrd_core::multipart::{
    decode_part_record, decode_retire_obligation, decode_session_record, mpu_key, parse_part_key,
    part_key, part_range, psum_key, retire_key, sidx_range, PartNumber, PartNumberSet, PartScope,
    RetireComponent, RetireCursor, RetireMode, RetirePayload, RetireToken, RetiredMap,
    SessionState, UploadId, MAX_PART_NUMBER,
};
use wyrd_traits::{ChunkId, DServerId, FragmentId, MetadataStore, Result};

use super::unmarkable::{self, Past};
use super::{
    advanced_value, listing_past_step, segment_index, Budget, ByChunk, Held, Hold, Planned, Step,
    Write, ENTRIES_PER_MARKING_STEP, LISTED_PER_CHUNK, MARKS_PER_STEP,
};
use crate::gc::{checked_page, object_name, staged_placement};

/// A wait: a `reclaiming` mark over a position no record the drain keeps names. GC finishes the
/// reclaim and deletes the key; the next step marks the position afresh.
pub(super) const AWAITING_GC: &str = "awaiting-gc";

/// A wait: the session token's `retire:records:` obligation still owes its segments, so no
/// `part:` record goes yet.
pub(super) const SEGMENTS_FIRST: &str = "segments-first";

/// A wait: the session still owns `sidx:` residue, which the owned walk ([`super::sessions`])
/// empties first; the obligation goes only after it.
pub(super) const OWNED_RESIDUE_FIRST: &str = "owned-residue-first";

/// A wait that no state should produce — a step that read and changed nothing with no cause to
/// name. Counted rather than taken for progress.
const NO_PROGRESS: &str = "no-progress";

/// The longest value a decodable `orphan:` mark has: the `reclaiming` shape with a twenty-digit
/// stamp and an event of [`metadata::MAX_ORPHAN_EVENT_LEN`] bytes —
/// `{"orphaned_at_millis":` (22) + 20 + `,"event":"` (10) + 256 + `","reclaiming":true}` (20) =
/// 328, the figure the codec's tests pin. What a re-stamp's precondition carries at most.
pub(super) const MARK_MAX_BYTES: usize = 72 + metadata::MAX_ORPHAN_EVENT_LEN;

/// Plan the next step of the `retire:bytes:` obligation at `key`, whose stored bytes are `prior`,
/// stamping every mark it writes `stamp_millis` (module doc). `by_chunk` is what an untrusted
/// `part:` record of an `Aborting` session is retired through.
pub(super) async fn plan(
    meta: &dyn MetadataStore,
    key: &[u8],
    prior: &[u8],
    token: &RetireToken,
    payload: &RetirePayload,
    stamp_millis: u64,
    by_chunk: &ByChunk<'_>,
) -> Result<Planned> {
    let event = token.to_string();
    let stamp = match OrphanMark::structured(stamp_millis, event.clone()) {
        Ok(mark) => encode_orphan_mark(&mark).to_vec(),
        Err(fault) => {
            let detail = format!("its token is not an orphan-mark event: {fault}");
            return Ok(Planned::Held(Held::of(Hold::Undecodable, detail)));
        }
    };
    if payload.session() {
        if let Some(waiting) = owned_residue(meta, token).await? {
            return Ok(waiting);
        }
    }
    let work = if payload.parts().is_some() {
        Some(RetireComponent::Parts)
    } else if !payload.chunks().is_empty() {
        Some(RetireComponent::Chunks)
    } else if payload.generation().is_some() {
        Some(RetireComponent::Generation)
    } else {
        None
    };
    let cursor = payload.cursor().copied();
    if let Some(cursor) = cursor {
        if Some(cursor.component()) != work {
            let detail = format!(
                "a bytes-mode cursor in `{}`, which this build does not drain",
                cursor.component().name()
            );
            return Ok(Planned::Held(Held::of(Hold::CursorRefused, detail)));
        }
    }
    let Some(work) = work else {
        // `{session}` alone, its owned range empty: nothing else is owed.
        return Ok(Planned::Step(Step::default()));
    };
    let at = cursor.map(|cursor| (cursor.entry(), cursor.item()));
    let budget = Budget::for_step(key, prior);
    let mut walk = Walk::new(meta, by_chunk, token, event, stamp, &budget);
    let tail = match (work, token) {
        (RetireComponent::Parts, RetireToken::Session { upload_id, .. }) => {
            walk.may_delete = segments_drained(meta, token).await?;
            match payload.parts() {
                Some(PartScope::Set(set)) => parts_set(&mut walk, upload_id, set, at).await?,
                _ => parts_all(&mut walk, upload_id, at).await?,
            }
        }
        (RetireComponent::Chunks, _) => list(&mut walk, payload.chunks(), Rule::Staged, at).await?,
        (RetireComponent::Generation, _) => match payload.generation().map(|g| g.map()) {
            Some(RetiredMap::Flat(chunks)) => list(&mut walk, chunks, Rule::Committed, at).await?,
            Some(RetiredMap::Segmented(group)) => segments(&mut walk, group, at).await?,
            None => Tail::Ended,
        },
        _ => {
            // Decode ties `parts` to a session token; anything else is no row of the table.
            let detail = "a `parts` component under a generation token".to_owned();
            return Ok(Planned::Held(Held::of(Hold::CursorRefused, detail)));
        }
    };
    Ok(walk.finish(payload, work, at, tail))
}

/// What a step does while its session still owns staged residue, if its `sidx:` range is not
/// empty: wait for the owned walk ([`super::sessions`]) when the session is one it drains — in
/// `Aborting` or `Completed` — and otherwise hold, naming the range's first key. One row of the
/// range is read, and the session record when it is not empty.
async fn owned_residue(meta: &dyn MetadataStore, token: &RetireToken) -> Result<Option<Planned>> {
    let RetireToken::Session { upload_id, .. } = token else {
        let detail = "a `session` component under a generation token".to_owned();
        return Ok(Some(Planned::Held(Held::of(Hold::CursorRefused, detail))));
    };
    let (left, _) = checked_page(meta, &sidx_range(upload_id), "retire-sidx", None, 1).await?;
    let Some((first, _)) = left.first() else {
        return Ok(None);
    };
    let session = value_at(meta, &mpu_key(upload_id)).await?;
    let walked = session.is_some_and(|session| {
        session.decoded(decode_session_record).is_ok_and(|session| {
            matches!(
                session.state(),
                SessionState::Aborting {} | SessionState::Completed { .. }
            )
        })
    });
    if walked {
        return Ok(Some(Planned::Wait(OWNED_RESIDUE_FIRST)));
    }
    Ok(Some(Planned::Held(Held {
        reason: Hold::OwnedResidue,
        detail: "the session still owns staged residue under its `sidx:` range, and its record is \
                 absent, cannot be read or is not past `Open`, so no owned walk empties it; this \
                 obligation stays"
            .to_owned(),
        position: None,
        record: Some(first.clone()),
    })))
}

/// Whether the session token's `retire:records:` obligation owes no segments any more — absent, or
/// owing none. One that will not decode, or that the store refuses to return, might owe them, so
/// the drain waits on it (the records leg holds it and names it).
async fn segments_drained(meta: &dyn MetadataStore, token: &RetireToken) -> Result<bool> {
    let key = retire_key(RetireMode::Records, token);
    Ok(match value_at(meta, &key).await? {
        None => true,
        Some(value) => value
            .decoded(|value| decode_retire_obligation(&key, value))
            .is_ok_and(|(_, _, owed)| owed.segments().is_none()),
    })
}

/// What a mark read at a position says the guard must do (module doc, *The mark guard*).
pub(super) enum Arm {
    /// (c): no mark.
    Absent,
    /// (a): this obligation's own event, not `reclaiming`.
    Own,
    /// (b): another event's mark, or a legacy one: these exact bytes.
    Other(Vec<u8>),
    /// (0): a `reclaiming` mark, whatever event it carries.
    Reclaiming,
    /// None of the three shapes, or one the store refuses to return, with the fault.
    Unreadable(String),
}

/// Read the mark at `key` and say which arm of the guard it takes for `event`.
pub(super) async fn read_arm(meta: &dyn MetadataStore, key: &[u8], event: &str) -> Result<Arm> {
    let stored = match value_at(meta, key).await? {
        None => return Ok(Arm::Absent),
        Some(StoredValue::Refused(refused)) => return Ok(Arm::Unreadable(refused.to_string())),
        Some(StoredValue::Read(stored)) => stored,
    };
    Ok(match decode_orphan_mark(&stored) {
        Err(fault) => Arm::Unreadable(fault.to_string()),
        // Arm (0) is checked first, so no event — this obligation's own included — gets past it.
        Ok(mark) if mark.is_reclaiming() => Arm::Reclaiming,
        Ok(mark) if mark.event() == Some(event) => Arm::Own,
        // A legacy mark names no event, so it is never this retirement's (`0016:1204-1209`).
        Ok(_) => Arm::Other(stored.to_vec()),
    })
}

/// One entry of the component the step walks.
struct Entry {
    /// The cursor's `entry` for it.
    index: u32,
    /// The record that names its positions, as the store spells its key; `None` for a chunk of
    /// the obligation's own list.
    record: Option<Vec<u8>>,
    /// What the step deletes once every position carries this obligation's mark.
    deletes: Vec<Vec<u8>>,
    positions: Vec<(DServerId, FragmentId)>,
    /// Whether a record the drain keeps until the entry is marked — a `part:` record, which GC's
    /// staged class protects — names these positions (module doc, arm (0)).
    retained: bool,
}

/// What lies past the entries a step met.
enum Tail {
    /// Nothing: the component ends with them.
    Ended,
    /// The next entry, which the step did not reach.
    At(u32),
}

/// Why a walk stopped inside what it read.
enum Stop {
    /// Reads, operations or bytes are spent.
    Budget,
    /// Arm (0) over a position GC will finish.
    AwaitingGc,
    /// A hold, at an entry the step reached.
    Held(Held),
}

/// What a run of positions came to ([`Walk::run`]).
struct Run {
    /// How many of them, from the first, the step covered: read as this obligation's, or queued to
    /// be marked in its batch. It ends at the first one the step only claims.
    covered: usize,
    /// Whether every one covered already carried this obligation's mark, or its settlement record,
    /// before this step.
    evidenced: bool,
}

/// One step's walk: what it has read, written and deleted, and where its cursor goes.
struct Walk<'s> {
    meta: &'s dyn MetadataStore,
    by_chunk: &'s ByChunk<'s>,
    /// Whether the obligation's session is `Aborting`, once this step has read its record: an
    /// untrusted `part:` record is retired by chunk id only for such a session.
    aborting: Option<bool>,
    token: &'s RetireToken,
    event: String,
    stamp: Vec<u8>,
    reads_left: usize,
    ops_left: usize,
    bytes_left: usize,
    /// What the step's batch carries so far, but for where the cursor goes.
    step: Step,
    /// Whether records may be deleted this step (segments before parts).
    may_delete: bool,
    /// Every entry met so far is finished — its records deleted, or, for a row with none, every
    /// position marked — so the next entry's records may go too.
    finished_so_far: bool,
    /// The first entry the walk met, where a step with no stored cursor begins.
    first_met: Option<u32>,
    /// Where the cursor goes: the first unfinished entry, and how many of its positions are
    /// marked once this step commits. `None` while every entry met is finished.
    resume: Option<(u32, u32)>,
    stop: Option<Stop>,
}

impl<'s> Walk<'s> {
    fn new(
        meta: &'s dyn MetadataStore,
        by_chunk: &'s ByChunk<'s>,
        token: &'s RetireToken,
        event: String,
        stamp: Vec<u8>,
        budget: &Budget,
    ) -> Self {
        Self {
            meta,
            by_chunk,
            aborting: None,
            token,
            event,
            stamp,
            reads_left: MARKS_PER_STEP,
            ops_left: budget.ops,
            bytes_left: budget.bytes,
            step: Step::default(),
            may_delete: true,
            finished_so_far: true,
            first_met: None,
            resume: None,
            stop: None,
        }
    }

    /// Walk one entry's positions from `from`, applying the guard to each, and delete its records
    /// if every position already carried this obligation's mark.
    async fn entry(&mut self, entry: &Entry, from: u32) -> Result<()> {
        self.first_met.get_or_insert(entry.index);
        let total = entry.positions.len();
        let Some(rest) = entry.positions.get(from as usize..) else {
            let detail = format!("the cursor names item {from} of an entry of {total} positions");
            let held = Held {
                reason: Hold::CursorRefused,
                detail,
                position: None,
                record: entry.record.clone(),
            };
            self.held_at(entry.index, from, held);
            return Ok(());
        };
        let run = self.run(rest, entry).await?;
        let covered = from as usize + run.covered;
        let marked = covered == total;
        let finished = marked && (entry.deletes.is_empty() || self.delete(entry, run.evidenced));
        if !finished {
            self.unfinished(entry.index, covered as u32);
        }
        Ok(())
    }

    /// Apply the guard to each of `positions`, a run of `entry`'s, in order, until one stops the
    /// step: queue a mark where one is owed, and say how many it covered and whether each of
    /// those already carried this obligation's mark.
    async fn run(&mut self, positions: &[(DServerId, FragmentId)], entry: &Entry) -> Result<Run> {
        let mut run = Run {
            covered: 0,
            evidenced: true,
        };
        let mut claimed = false;
        for &(dserver, frag) in positions {
            let key = orphan_key(dserver, frag);
            // Reserve the worst case before the read: two operations and a re-stamp's bytes, or
            // those of a settlement record under its longer key.
            let cost = 2 * (key.len() + unmarkable::KEY_LONGER) + MARK_MAX_BYTES + self.stamp.len();
            if self.reads_left == 0 || self.ops_left < 2 || self.bytes_left < cost {
                self.stop = Some(Stop::Budget);
                break;
            }
            self.reads_left -= 1;
            let past = match read_arm(self.meta, &key, &self.event).await? {
                Arm::Reclaiming | Arm::Unreadable(_) if !entry.retained => {
                    if self.reads_left < unmarkable::READS {
                        self.stop = Some(Stop::Budget);
                        break;
                    }
                    self.reads_left -= unmarkable::READS;
                    let at = (dserver, frag);
                    unmarkable::past(self.meta, at, self.token, &self.event, &self.stamp).await?
                }
                arm => Past::Marked(arm),
            };
            match past {
                Past::Marked(Arm::Own) | Past::Answered => {}
                Past::Marked(Arm::Absent) => {
                    self.mark(key, None, cost);
                    run.evidenced = false;
                }
                Past::Marked(Arm::Other(read)) => {
                    self.mark(key, Some(read), cost);
                    run.evidenced = false;
                }
                Past::Owe(record) => {
                    self.record(record, cost);
                    run.evidenced = false;
                }
                Past::Claim(record) => {
                    self.record(record, cost);
                    self.step.claimed = true;
                    claimed = true;
                }
                Past::AwaitGc(withdrawn) => {
                    if let Some(claim) = withdrawn {
                        self.record(claim, cost);
                    }
                    self.stop = Some(Stop::AwaitingGc);
                    break;
                }
                Past::Held(detail) => {
                    self.stop = Some(Stop::Held(Held {
                        reason: Hold::UnreadableRecords,
                        detail,
                        position: Some(key),
                        record: entry.record.clone(),
                    }));
                    break;
                }
                // Under a record the drain keeps, from here on.
                Past::Marked(Arm::Reclaiming) => {
                    let detail = "a `reclaiming` mark over a position a record this drain keeps \
                                  still names: GC never finishes it (the staged class outranks \
                                  it) and the drain never replaces it, so neither moves — needs \
                                  a human (operator repair)"
                        .to_owned();
                    self.stop = Some(Stop::Held(Held {
                        reason: Hold::ReclaimingRetained,
                        detail,
                        position: Some(key),
                        record: entry.record.clone(),
                    }));
                    break;
                }
                Past::Marked(Arm::Unreadable(fault)) => {
                    self.stop = Some(Stop::Held(Held {
                        reason: Hold::UnreadableMark,
                        detail: format!("the mark cannot be read: {fault}"),
                        position: Some(key),
                        record: entry.record.clone(),
                    }));
                    break;
                }
            }
            // Past a claim the step goes on, so that one commit claims every such position it
            // reaches, but the cursor stays before the first: a claim answers for nothing.
            if !claimed {
                run.covered += 1;
            }
        }
        Ok(run)
    }

    /// Part `n`'s record as [`load_part`] read it, walked from `from` when every chunk of it is
    /// trusted. When one is not, it is retired by chunk id if its session is `Aborting`
    /// ([`Self::by_chunk_part`]), and held otherwise.
    async fn part(
        &mut self,
        upload_id: &UploadId,
        n: u32,
        from: u32,
        loaded: std::result::Result<PartEntry, Held>,
    ) -> Result<()> {
        let PartEntry { entry, damaged } = match loaded {
            Ok(part) => part,
            Err(held) => {
                self.held_at(n, from, held);
                return Ok(());
            }
        };
        let Some((chunks, held)) = damaged else {
            return self.entry(&entry, from).await;
        };
        let aborting = match self.aborting {
            Some(aborting) => aborting,
            None if self.reads_left == 0 => {
                self.stop = Some(Stop::Budget);
                self.unfinished(n, from);
                return Ok(());
            }
            None => {
                // Out of the positions' share of the step's reads, so the step's bound holds.
                self.reads_left -= 1;
                let session = value_at(self.meta, &mpu_key(upload_id)).await?;
                let aborting = session.is_some_and(|session| {
                    session
                        .decoded(decode_session_record)
                        .is_ok_and(|session| matches!(session.state(), SessionState::Aborting {}))
                });
                *self.aborting.insert(aborting)
            }
        };
        if !aborting {
            self.held_at(n, from, held);
            return Ok(());
        }
        self.by_chunk_part(&entry, &chunks, from).await
    }

    /// Part `entry` of an `Aborting` session, whose chunks `untrusted` the staged rule refuses,
    /// retired by chunk id from item `from` (module doc, *Placements are validated before
    /// marking*): its trusted positions from the cursor, then its untrusted chunks one item each,
    /// a chunk covered only once every fragment of it the listings find was read in this step.
    /// The step lists the fleet once, when it reaches those chunks, and ends after this entry.
    async fn by_chunk_part(
        &mut self,
        entry: &Entry,
        untrusted: &BTreeSet<ChunkId>,
        from: u32,
    ) -> Result<()> {
        let record = entry.record.clone().unwrap_or_default();
        if let Err(held) = self.by_chunk.whole(&record) {
            // A short fleet changes nothing of the record, its trusted positions included.
            self.held_at(entry.index, from, held);
            return Ok(());
        }
        self.first_met.get_or_insert(entry.index);
        let trusted = entry.positions.len();
        let items = trusted + untrusted.len();
        let mut covered = from as usize;
        if covered > items {
            let detail = format!(
                "the cursor names item {from} of a part retired by chunk id, whose items are \
                 {trusted} trusted position(s) and {} untrusted chunk(s)",
                untrusted.len()
            );
            let held = Held {
                reason: Hold::CursorRefused,
                detail,
                position: None,
                record: entry.record.clone(),
            };
            self.held_at(entry.index, from, held);
            return Ok(());
        }
        let mut evidenced = true;
        if let Some(rest) = entry.positions.get(covered..) {
            let run = self.run(rest, entry).await?;
            covered += run.covered;
            evidenced = run.evidenced;
        }
        let wanted: BTreeSet<ChunkId> = untrusted
            .iter()
            .skip(covered.saturating_sub(trusted))
            .copied()
            .collect();
        if covered >= trusted && self.stop.is_none() && !wanted.is_empty() {
            match self.by_chunk.listed(&wanted, &record).await {
                Ok(listed) => {
                    for chunk in &wanted {
                        let fragments = listed.get(chunk).map_or(&[][..], Vec::as_slice);
                        if fragments.len() > LISTED_PER_CHUNK {
                            let held =
                                listing_past_step(*chunk, fragments.len(), entry.record.clone());
                            self.stop = Some(Stop::Held(held));
                            break;
                        }
                        let run = self.run(fragments, entry).await?;
                        if run.covered < fragments.len() {
                            // Stopped inside the chunk: none of it is counted, and the next step
                            // reads it whole again.
                            break;
                        }
                        covered += 1;
                        evidenced &= run.evidenced;
                    }
                }
                Err(held) => self.stop = Some(Stop::Held(held)),
            }
            // One listing per step: the next entry waits for the next step.
            self.stop.get_or_insert(Stop::Budget);
        }
        let finished = covered == items && self.delete(entry, evidenced);
        if !finished {
            self.unfinished(entry.index, covered as u32);
        }
        Ok(())
    }

    /// Queue an arm (b) or (c) mark at `key`, spending its operations and bytes.
    fn mark(&mut self, key: Vec<u8>, prior: Option<Vec<u8>>, cost: usize) {
        self.ops_left -= 2;
        self.bytes_left -= cost;
        let value = Some(self.stamp.clone());
        self.step.marks.push(Write { key, prior, value });
    }

    /// Queue a settlement record's write, spending the same.
    fn record(&mut self, record: Write, cost: usize) {
        self.ops_left -= 2;
        self.bytes_left -= cost;
        self.step.records.push(record);
    }

    /// Queue `entry`'s record deletes, if it may go now: every position already carried this
    /// obligation's mark (`evidenced`), every entry before it is finished, segments are drained,
    /// and the budget holds them.
    fn delete(&mut self, entry: &Entry, evidenced: bool) -> bool {
        let bytes: usize = entry.deletes.iter().map(Vec::len).sum();
        let may = evidenced
            && self.finished_so_far
            && self.may_delete
            && self.ops_left >= entry.deletes.len()
            && self.bytes_left >= bytes;
        if may {
            self.ops_left -= entry.deletes.len();
            self.bytes_left -= bytes;
            self.step.deletes.extend(entry.deletes.iter().cloned());
        }
        may
    }

    /// The entry at `index` is not finished, with `marked` of its positions marked: the cursor
    /// stops at the first such entry.
    fn unfinished(&mut self, index: u32, marked: u32) {
        self.finished_so_far = false;
        self.resume.get_or_insert((index, marked));
    }

    /// Stop at the entry at `index` for `held`, the cursor at or before it.
    fn held_at(&mut self, index: u32, from: u32, held: Held) {
        self.first_met.get_or_insert(index);
        self.unfinished(index, from);
        self.stop = Some(Stop::Held(held));
    }

    /// Stop at the stored cursor's own entry and item for the hold [`partial_entry_gone`] built:
    /// the cursor stays where it is, and what lies past it is that entry.
    fn held_at_cursor(&mut self, (entry, item, held): (u32, u32, Held)) -> Tail {
        self.held_at(entry, item, held);
        Tail::At(entry)
    }

    /// The step this walk adds up to: the obligation deleted when every entry is finished and the
    /// component has ended; otherwise its marks and deletes with the cursor moved — or, when it
    /// read and changed nothing, the hold or the wait that stopped it.
    fn finish(
        self,
        payload: &RetirePayload,
        work: RetireComponent,
        at: Option<(u32, u32)>,
        tail: Tail,
    ) -> Planned {
        let resume = match (self.resume, tail) {
            (Some(resume), _) => resume,
            (None, Tail::At(next)) => (next, 0),
            (None, Tail::Ended) => {
                // Every entry finished and none after them: the obligation goes, in the batch
                // with the marks that finished a row with no records.
                return Planned::Step(self.step);
            }
        };
        let began = at.or(self.first_met.map(|first| (first, 0)));
        let Step {
            marks,
            records,
            deletes,
            ..
        } = &self.step;
        let idle = marks.is_empty() && records.is_empty() && deletes.is_empty();
        if idle && Some(resume) == began {
            return match self.stop {
                Some(Stop::Held(held)) => Planned::Held(held),
                Some(Stop::AwaitingGc) => Planned::Wait(AWAITING_GC),
                _ if !self.may_delete => Planned::Wait(SEGMENTS_FIRST),
                _ => Planned::Wait(NO_PROGRESS),
            };
        }
        let cursor = RetireCursor::new(work, resume.0, resume.1);
        match advanced_value(payload, RetireMode::Bytes, cursor) {
            Ok(value) => Planned::Step(Step {
                value: Some(value),
                ..self.step
            }),
            Err((reason, detail)) => Planned::Held(Held::of(reason, detail)),
        }
    }
}

/// `{parts: <set>}`: the members from the cursor's, each read by its own key.
async fn parts_set(
    walk: &mut Walk<'_>,
    upload_id: &UploadId,
    set: &PartNumberSet,
    at: Option<(u32, u32)>,
) -> Result<Tail> {
    let first = at.map_or(set.runs()[0].0, |(entry, _)| entry);
    let mut members = set.members_from(first);
    let mut visited = 0;
    loop {
        let Some(n) = members.next() else {
            return Ok(Tail::Ended);
        };
        if walk.stop.is_some() || visited == ENTRIES_PER_MARKING_STEP {
            return Ok(Tail::At(n));
        }
        visited += 1;
        let from = from_for(at, n);
        let key = part_key(upload_id, part_number(n));
        let value = value_at(walk.meta, &key).await?;
        let loaded = load_part(upload_id, n, key, value.as_ref());
        walk.part(upload_id, n, from, loaded).await?;
    }
}

/// `{parts: all}`: the session's own part range from the cursor's part number, one page of it.
async fn parts_all(
    walk: &mut Walk<'_>,
    upload_id: &UploadId,
    at: Option<(u32, u32)>,
) -> Result<Tail> {
    let first = at.map_or(1, |(entry, _)| entry);
    let after = first
        .checked_sub(1)
        .filter(|n| *n >= 1)
        .map(|n| part_key(upload_id, part_number(n)));
    let range = part_range(upload_id);
    let (page, next) = checked_page(
        walk.meta,
        &range,
        "retire-parts",
        after.as_deref(),
        ENTRIES_PER_MARKING_STEP,
    )
    .await?;
    let mut last = None;
    for (key, value) in page {
        let expected = last.map_or(first, next_part);
        if walk.stop.is_some() {
            return Ok(Tail::At(expected));
        }
        let n = match parse_part_key(&key) {
            Ok((id, n)) if id == *upload_id => n.get(),
            _ => {
                let detail = format!("{} is not a part record of the session", object_name(&key));
                let held = Held {
                    reason: Hold::RecordUnreadable,
                    detail,
                    position: None,
                    record: Some(key),
                };
                walk.held_at(expected, from_for(at, expected), held);
                return Ok(Tail::At(expected));
            }
        };
        if last.is_none() && at.is_some_and(|(entry, _)| n != entry) {
            // The page begins after the part before the cursor's, so a first record past the
            // cursor's part says that part's record is gone.
            if let Some(held) =
                partial_entry_gone(at, |entry| part_key(upload_id, part_number(entry)))
            {
                return Ok(walk.held_at_cursor(held));
            }
        }
        let loaded = load_part(upload_id, n, key, Some(&value));
        walk.part(upload_id, n, from_for(at, n), loaded).await?;
        last = Some(n);
    }
    if last.is_none() {
        // An empty page: no record is left from the cursor's part on, that part's included.
        if let Some(held) = partial_entry_gone(at, |entry| part_key(upload_id, part_number(entry)))
        {
            return Ok(walk.held_at_cursor(held));
        }
    }
    Ok(match (next, last) {
        (None, _) => Tail::Ended,
        (Some(_), Some(n)) if n < MAX_PART_NUMBER => Tail::At(next_part(n)),
        (Some(_), Some(_)) => Tail::Ended,
        (Some(_), None) => Tail::At(first),
    })
}

/// The hold for a range walk whose page shows the cursor's entry gone — the page is empty, or its
/// first record lies past that entry — while the stored cursor counts marks inside it. The record
/// was the only list of the entry's remaining positions, so this is never the end of the entry,
/// nor of the component: the obligation would go with positions it names left unmarked, whose
/// fragments GC would then keep for good (it reclaims none it holds no mark for), and with no
/// audit naming them. The step holds at the cursor instead, naming the record `key_of(entry)`
/// spells. `None` when the cursor counts no marks (or there is none): the cursor says no step got
/// inside the entry, so the walk reads on from the first record it finds.
fn partial_entry_gone(
    at: Option<(u32, u32)>,
    key_of: impl FnOnce(u32) -> Vec<u8>,
) -> Option<(u32, u32, Held)> {
    let (entry, item) = at.filter(|&(_, item)| item > 0)?;
    let held = Held {
        reason: Hold::RecordUnreadable,
        detail: format!(
            "the cursor counts {item} marked position(s) of entry {entry}, whose record is gone; \
             nothing is left to name the rest of its positions"
        ),
        position: None,
        record: Some(key_of(entry)),
    };
    Some((entry, item, held))
}

/// The part number after `n` that a cursor can name.
fn next_part(n: u32) -> u32 {
    n.saturating_add(1).min(MAX_PART_NUMBER)
}

/// Part `n` of a decoded set or of the session's own range: a part number by construction.
fn part_number(n: u32) -> PartNumber {
    PartNumber::new(n).expect("a part-number set and a parsed part key hold only part numbers")
}

/// The position inside entry `n` the step begins at: the cursor's item for the cursor's entry,
/// the first position for any other.
fn from_for(at: Option<(u32, u32)>, n: u32) -> u32 {
    match at {
        Some((entry, item)) if entry == n => item,
        _ => 0,
    }
}

/// A `part:` record read as an entry, with the chunks of it whose placement the staged rule
/// refuses — none of whose positions is in the entry — and the hold naming the first of them.
struct PartEntry {
    entry: Entry,
    damaged: Option<(BTreeSet<ChunkId>, Held)>,
}

/// Part `n`'s record at `key`, read as `value`, as an entry: its trusted chunks' positions at the
/// placement it records, each held to the staged rule, the chunks the rule refuses set apart, and
/// its `part:` and `psum:` records to delete. Absent, undecodable or refused by the store, it is a
/// hold.
fn load_part(
    upload_id: &UploadId,
    n: u32,
    key: Vec<u8>,
    value: Option<&StoredValue>,
) -> std::result::Result<PartEntry, Held> {
    let unreadable = |detail: String, key: &Vec<u8>| Held {
        reason: Hold::RecordUnreadable,
        detail,
        position: None,
        record: Some(key.clone()),
    };
    let Some(value) = value else {
        return Err(unreadable(
            format!("part {n} is owed and its record is absent"),
            &key,
        ));
    };
    let record = match value.decoded(decode_part_record) {
        Ok(record) => record,
        Err(fault) => {
            // Never retired by chunk id: the key names no chunk, so finding the record's bytes
            // would mean trusting the value the decoder refused.
            let detail = format!(
                "{fault}; a `part:` key names no chunk, so its bytes cannot be found by chunk id \
                 either — needs a human (operator repair)"
            );
            return Err(unreadable(detail, &key));
        }
    };
    let mut positions = Vec::new();
    let mut damaged: Option<(BTreeSet<ChunkId>, Held)> = None;
    for chunk in record.chunks() {
        match staged_placement(chunk) {
            Ok(fragments) => positions.extend(fragments.map(|(index, dserver)| {
                let frag = FragmentId {
                    chunk: chunk.id,
                    index,
                };
                (dserver, frag)
            })),
            Err(m) => {
                let (chunks, _) = damaged.get_or_insert_with(|| {
                    let held = untrusted(chunk, m.expected, m.actual, Some(key.clone()));
                    (BTreeSet::new(), held)
                });
                chunks.insert(chunk.id);
            }
        }
    }
    let psum = psum_key(upload_id, part_number(n));
    let entry = Entry {
        index: n,
        record: Some(key.clone()),
        deletes: vec![key, psum],
        positions,
        retained: true,
    };
    Ok(PartEntry { entry, damaged })
}

/// The hold for `chunk`, whose placement names `actual` D servers for a scheme of `expected`
/// fragments, found in `record` (none: the obligation's own list).
fn untrusted(chunk: &ChunkRef, expected: u16, actual: usize, record: Option<Vec<u8>>) -> Held {
    Held {
        reason: Hold::UntrustedPlacement,
        detail: format!(
            "chunk {} names {actual} D server(s) for a scheme of {expected} fragment(s); nothing \
             is marked from it and nothing naming it is deleted",
            chunk.id
        ),
        position: None,
        record,
    }
}

/// Which placement rule a list row's chunks are held to.
#[derive(Clone, Copy)]
enum Rule {
    /// A staged chunk (`{chunks}`): exactly one D server per fragment.
    Staged,
    /// A committed generation's chunk: empty (the identity fallback) or exactly that length.
    Committed,
}

impl Rule {
    fn positions(
        self,
        chunk: &ChunkRef,
    ) -> std::result::Result<Vec<(DServerId, FragmentId)>, metadata::MalformedPlacement> {
        let at = |(index, dserver): (u16, DServerId)| {
            let frag = FragmentId {
                chunk: chunk.id,
                index,
            };
            (dserver, frag)
        };
        Ok(match self {
            Self::Staged => staged_placement(chunk)?.map(at).collect(),
            Self::Committed => chunk.checked_fragments()?.map(at).collect(),
        })
    }
}

/// `{chunks}` and a flat `{generation}`: the obligation's own chunk list from the cursor's index.
/// No record names these positions, so an entry is finished once marked, and the obligation goes
/// with the batch that marks the last.
async fn list(
    walk: &mut Walk<'_>,
    chunks: &[ChunkRef],
    rule: Rule,
    at: Option<(u32, u32)>,
) -> Result<Tail> {
    let first = at.map_or(0, |(entry, _)| entry);
    for (index, chunk) in chunks.iter().enumerate().skip(first as usize) {
        // A list is one value, at most `MAX_VALUE_BYTES`, so its index fits.
        let index = u32::try_from(index).expect("a chunk list's index fits a cursor");
        if walk.stop.is_some() {
            return Ok(Tail::At(index));
        }
        let from = from_for(at, index);
        match rule.positions(chunk) {
            Ok(positions) => {
                let entry = Entry {
                    index,
                    record: None,
                    deletes: Vec::new(),
                    positions,
                    retained: false,
                };
                walk.entry(&entry, from).await?;
            }
            Err(m) => {
                let held = untrusted(chunk, m.expected, m.actual, None);
                walk.held_at(index, from, held);
            }
        }
    }
    Ok(Tail::Ended)
}

/// A segmented `{generation}`: the group's `seg:` records, one page read from the start of the
/// range — the records before the cursor are gone, so the first one is the cursor's, and one below
/// it is a hold. Each record's placement is the one it holds now (`0016:2432-2440`).
async fn segments(
    walk: &mut Walk<'_>,
    group: &SegmentGroup,
    at: Option<(u32, u32)>,
) -> Result<Tail> {
    let prefix = seg_range_prefix(group);
    let (page, next) = checked_page(
        walk.meta,
        &prefix,
        "retire-generation",
        None,
        ENTRIES_PER_MARKING_STEP,
    )
    .await?;
    let start = at.map_or(0, |(entry, _)| entry);
    let mut last: Option<u32> = None;
    for (key, value) in page {
        let expected = last.map_or(start, |index| index.saturating_add(1));
        if walk.stop.is_some() {
            return Ok(Tail::At(expected));
        }
        let Some(index) = segment_index(group, &key) else {
            let detail = format!("{} is not a segment key of the group", object_name(&key));
            let held = Held {
                reason: Hold::MalformedSegmentKey,
                detail,
                position: None,
                record: Some(key),
            };
            walk.held_at(expected, from_for(at, expected), held);
            return Ok(Tail::At(expected));
        };
        if let (None, Some((entry, item))) = (last, at) {
            if index < entry {
                let detail = format!(
                    "the cursor is at segment {entry} and segment {index} is still below it"
                );
                let held = Held {
                    reason: Hold::SegmentCursorPastRecords,
                    detail,
                    position: None,
                    record: Some(key),
                };
                return Ok(walk.held_at_cursor((entry, item, held)));
            }
            if index > entry {
                // The records before the cursor's are gone, so a first record past it says the
                // cursor's own segment record is gone too.
                if let Some(held) = partial_entry_gone(at, segment_key_of(group, &prefix)) {
                    return Ok(walk.held_at_cursor(held));
                }
            }
        }
        let from = from_for(at, index);
        let segment = match value.decoded(metadata::decode::<SegmentRecord>) {
            Ok(segment) => segment,
            Err(fault) => {
                let held = Held {
                    reason: Hold::RecordUnreadable,
                    detail: fault,
                    position: None,
                    record: Some(key),
                };
                walk.held_at(index, from, held);
                return Ok(Tail::At(index));
            }
        };
        let mut positions = Vec::new();
        for chunk in segment.chunks() {
            match Rule::Committed.positions(chunk) {
                Ok(found) => positions.extend(found),
                Err(m) => {
                    let held = untrusted(chunk, m.expected, m.actual, Some(key.clone()));
                    walk.held_at(index, from, held);
                    return Ok(Tail::At(index));
                }
            }
        }
        let entry = Entry {
            index,
            record: Some(key.clone()),
            deletes: vec![key],
            positions,
            retained: false,
        };
        walk.entry(&entry, from).await?;
        last = Some(index);
    }
    if last.is_none() {
        // An empty page: no record of the group is left, the cursor's segment's included.
        if let Some(held) = partial_entry_gone(at, segment_key_of(group, &prefix)) {
            return Ok(walk.held_at_cursor(held));
        }
    }
    Ok(match (next, last) {
        (None, _) => Tail::Ended,
        // Unreachable from the segments a Complete, or a removal of a long flat map, writes: a step
        // reads at most `MARKS_PER_STEP` marks, and a page of sixteen such segments names thousands
        // of positions, so a step ends inside the page, its cursor on the first segment it did not
        // finish. Reached only by a group of segments small enough to finish sixteen in one step.
        (Some(_), Some(index)) if index < MAX_SEGMENT_INDEX => Tail::At(index + 1),
        (Some(_), Some(_)) => Tail::Ended,
        (Some(_), None) => Tail::At(start),
    })
}

/// How a hold names segment `index`'s record: its key, or, for an index no key spells (which no
/// cursor decode admits carries), the group's range.
fn segment_key_of<'g>(
    group: &'g SegmentGroup,
    prefix: &'g [u8],
) -> impl FnOnce(u32) -> Vec<u8> + 'g {
    move |index| seg_key(group, index).unwrap_or_else(|_| prefix.to_vec())
}
