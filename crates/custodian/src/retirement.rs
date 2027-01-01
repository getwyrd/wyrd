//! The **retirement leg**: the custodian drains the `retire:` ledger, the obligations a
//! multipart transition installs for work too large for its own batch (proposal 0016 decision 4
//! rule 1, `0016:1081`; the batch inventory's *Retirement drain step* row, `0016:668`).
//!
//! An obligation is one small record, installed atomically with the transition that created the
//! work, and drained here in bounded batches, idempotently. The mode lives in the key, so it is
//! never a misread field (`0016:434-441`), and the two modes are opposite instructions:
//!
//! * **`retire:records:`** (#1061): records to delete whose bytes something else still protects
//!   — a publication's published parts (`{parts}`: each member's `part:` and `psum:` record,
//!   whose bytes the published object now names) and one rolled-back `Completing` attempt's
//!   segments (`{seg}`: the group's `seg:` records, whose chunks the session's own `part:`
//!   records still name), or both in one payload. **It deletes; it never writes an `orphan:`
//!   mark.**
//! * **`retire:bytes:`** (#1062, [`marks`]): bytes nothing will name once the obligation is
//!   drained — a session's teardown (`{session}`, `{session, all}`, `{session, parts}`), a
//!   Complete's unnamed parts (`{parts}`), a losing or re-uploaded part's chunks (`{chunks}`), a
//!   superseded generation (`{generation}`, flat or segmented). **It marks every position the
//!   obligation names, and only then deletes the records that named them** (decision 4 rule 2,
//!   `0016:1123`); the module [`marks`] says how, and what holds an obligation instead.
//!
//! # One leg, bounded per pass
//!
//! [`crate::reconcile_step`] runs the leg on the **reconstruction** input, after the
//! reconstruction loop, so the deployed custodian runs it every reconstruction pass
//! (`crates/server/src/custodian.rs`, `run_reconstruction_until`). With no reconstruction input
//! but the multipart reaper's ([`crate::reaper`]), it runs the leg **record-only**
//! ([`reconcile_record_only`]): the operator one-shot `wyrd custodian --reap-abandoned-uploads`,
//! which has no fleet, so a record that could only be retired by chunk id is held for a pass that
//! has one. When the reaper's profile check **refuses** on the reconstruction input, the step runs
//! the **records drain alone** ([`drain_records_alone`], *The records drain alone* below): the
//! ledger walk over the `retire:records:` obligations, with no session leg and no `retire:bytes:`
//! step. One pass of the ledger walk
//! (the session leg before it has bounds of its own, [`sessions`]):
//!
//! * visits at most [`VISITS_PER_PASS`] obligations, read in pages of [`LEDGER_PAGE`]; every
//!   obligation read counts, whether it progresses, cannot progress, or is not this build's to
//!   drain;
//! * reads at most [`LEDGER_PAGES_PER_PASS`] ledger pages and [`READS_PER_PASS`] times in all —
//!   a records step reads at most [`READS_PER_STEP`] times, a marking step at most
//!   [`READS_PER_MARKING_STEP`];
//! * commits at most [`STEPS_PER_PASS`] drain steps, of either mode, plus one write of its resume
//!   point ([`COMMITS_PER_PASS`]).
//!
//! None of those depends on the ledger's size. The walk resumes after the last obligation the
//! previous pass visited and returns to the head once it reaches the end, so an obligation that
//! cannot progress delays the rest by at most a lap and never blocks them: every obligation
//! present for a whole lap is visited once per lap.
//!
//! # Where the walk resumes: [`LEDGER_CURSOR_KEY`]
//!
//! The deployed loop builds fresh contexts every pass and shared mutable globals are ruled out
//! (ADR-0035), so the position lives in the store, beside the ledger rather than in it, the way
//! GC keeps its `orphan:` walk position (`crate::gc`, `ORPHAN_CURSOR_KEY`). It is a position,
//! never evidence: whatever it holds, the walk only reads from there, so a stale or damaged value
//! costs at most a lap. It is **not** the obligation's own drain cursor, which `0016:612-619`
//! puts inside the obligation ([`wyrd_core::multipart::RetireCursor`]); it says only which
//! obligation the next pass looks at first.
//!
//! # The records drain alone: [`RECORDS_CURSOR_KEY`]
//!
//! A reaper that refuses a step (`crate::reaper`, *The profile check*) stops what the stored
//! budget profile sizes: its own fence, the session leg's terminal delete and owned walk, and the
//! marking mode's session walks, which build staged references (`0016:2063-2072`). A **records**
//! step is none of those. It is sized by the store's batch limits alone ([`Budget::for_step`]);
//! a `{parts}` step derives its deletes from the payload's own part-number set without a read, a
//! `{seg}` step reads one batch-bounded page; neither reads `mpuctl` or a session record; it
//! writes no mark, and the records it deletes are ones whose bytes something else still protects.
//! So on a refused step with a fleet the walk still runs over the `retire:records:` range, and
//! over nothing else ([`drain_records_alone`]): a published upload's leftover `part:` and `psum:`
//! records never outlive a refusal, which matters because GC's orphan-identity cleanup
//! (`crate::orphan_identity`) cannot certify while a leftover `part:` record still names a marked
//! position, and until it certifies GC reclaims no marked fragment at all.
//!
//! That walk reads the `retire:records:` prefix only, under the same per-pass budgets as the whole
//! walk, and keeps a position of its own, [`RECORDS_CURSOR_KEY`], never [`LEDGER_CURSOR_KEY`]. So
//! neither walk can starve the other: each position is moved only by its own walk, the whole
//! walk's lap is exactly what it is with no refusal ever, and the records walk's lap is over the
//! records obligations alone — however many `retire:bytes:` obligations a long refusal lets pile
//! up ahead of them in key order, it reads none of them. Every `retire:records:` obligation
//! present for a whole lap of refused steps is visited once in that lap. Its position is a
//! position, never evidence, as the whole walk's is: both walks drain a records obligation by the
//! same step, under `require(retire:… == prior)`, so a stale position costs at most a lap. It
//! answers [`Reconciled::Blocked`] or [`Reconciled::Changed`] as the whole walk does and otherwise
//! [`Reconciled::Partial`], never [`Reconciled::Satisfied`]: it read only part of the ledger. The
//! operator one-shot and the loop with no fleet do not run it: a refusal there writes nothing.
//!
//! # A publication's own drain
//!
//! A Complete's flip installs its obligations in its own batch, and proposal 0016 lets a gateway
//! drain them inline or the custodian drain them later, in either order (`0016:910-925`). The
//! gateway whose Complete published an upload runs [`drain_publication`] once its flip has landed
//! (`crates/server/src/multipart.rs`): the obligations of that upload's two `retire:` session
//! ranges, at most a page of each, and the superseded generation's row, each drained by the step
//! below, at most [`STEPS_PER_PASS`] steps in all, with no fleet. It is the same step under the
//! same precondition, so it and the walk can meet on one obligation the way two passes can: the
//! one whose commit lands moves the obligation, and the other re-reads it. What it leaves stays
//! in the ledger for the walk, and it moves neither walk's position.
//!
//! # One step
//!
//! Decode the obligation against its key, with its cursor; derive the next batch from the cursor;
//! commit `require(retire:… == prior)` + the step's work + the obligation put back with the
//! advanced cursor. The step that finishes the obligation deletes it instead, in the same batch.
//! A records step's work is its deletes; a marking step's is its marks, each under its own
//! precondition, and the deletes of records whose positions an earlier step marked ([`marks`]).
//! A step works in one component at a time, in the payload's order (`parts`, then `seg`), so
//! moving from one component to the next is always a commit boundary. Every batch stays within
//! [`MAX_BATCH_BYTES`] and [`MAX_BATCH_OPS`], its precondition counted. A precondition that fails
//! re-reads the obligation and plans again, within the pass's step budget.
//!
//! **A marking step stamps its marks with the loop's one clock, read for that step** (ADR-0009):
//! [`ReconstructionContext::clock`], the source the deployed loop's `now_millis` is also read
//! from, read after the step has its obligation in hand — never the pass's `now_millis`, which was
//! read before the pass's earlier legs ran. An obligation installed while those legs ran gets
//! marks no older than itself, so its grace runs in full from the drain (`0016:1098-1104`).
//!
//! * `{parts}`: the members from the cursor, found by one binary search over the set's runs
//!   ([`wyrd_core::multipart::PartNumberSet::members_from`]), never a scan from the first run;
//!   for each, `part:<id>:<n>` and `psum:<id>:<n>` are deleted. The cursor is the next member.
//! * `{seg}`: the group's `seg:` records from the cursor, page by page; the cursor is the next
//!   segment index. A `{seg}` payload names a nonce and an epoch, never an extent, so nothing but
//!   a read says where the range ends: the component is finished only when the store says no
//!   record follows the batch, and a read of the group's **whole** range, from its start, finds
//!   nothing below the cursor. A page the store cut short (`scan_page` may return fewer rows than
//!   asked, with `next` set) is never the end: one more one-row read past it finds the record the
//!   cursor moves to, or that there is none. A cursor past the last record with records still
//!   below it is held, never taken for the end.
//!
//! # What a pass certifies
//!
//! [`Reconciled::Satisfied`] says the ledger owes nothing, so a pass answers it only when it read
//! the **whole** ledger, from its head to its end, and found no obligation of either mode in it.
//! A pass that resumed part-way, stopped short of the end, or read an obligation it did not
//! finish — its step budget spent on preconditions another writer kept moving, say, or a marking
//! step waiting on GC or on its session's segments ([`marks`]) — answers [`Reconciled::Partial`]
//! when it changed and held nothing: the next pass goes on from there. A ledger longer than one
//! pass's visits therefore never certifies in one pass.
//!
//! # What holds one obligation, and only that one
//!
//! An obligation the step cannot act on is **held**: left byte-identical, named on the audit seam
//! with its [`Hold`] reason, and the pass answers [`Reconciled::Blocked`], while the walk goes on
//! to the next obligation. A value that does not decode against its key; an advanced value that
//! would cross [`MAX_VALUE_BYTES`], which the step measures and **never submits** (FoundationDB
//! refuses one for good, `2103 value_too_large`, so submitting it would end the pass every time
//! and starve every obligation after it); a `{seg}` cursor below which records remain; a key
//! under the group's range that is not one of its segments; and a step whose commit failed. A
//! store fault reading the ledger, or a segment page, still fails the pass, as in every leg.
//!
//! An obligation installed by this build is within
//! [`wyrd_core::multipart::RETIRE_VALUE_CEILING`], which leaves the cursor's room under
//! [`MAX_VALUE_BYTES`], with one exception below. A removed flat generation whose chunk list is too
//! long for that is owed by a segment group instead, its list written out as the group's `seg:`
//! records in the batch that removed it (#1180), and drained as any segmented generation is.
//!
//! The exception is a multipart part's `{chunks}` list, whose length its installer does not
//! measure. The cap on a part's chunks is sized for RS(6,3), so the list fits under that scheme and
//! can be too long under one with many more fragments a chunk. The ceiling hold is the backstop for
//! such a list, and for an obligation an earlier build installed without the room.
//!
//! A marking step adds its own holds ([`marks`]): a session whose owned `sidx:` range is not empty
//! and that the owned walk does not drain ([`Hold::OwnedResidue`]), a record whose placement it
//! cannot trust or cannot read ([`Hold::UntrustedPlacement`], [`Hold::RecordUnreadable`]), an
//! untrusted record of an `Aborting` session on a pass that does not see the whole fleet
//! ([`Hold::PartialFleet`]), and, over a position a record the drain keeps still names, a mark
//! nobody can read ([`Hold::UnreadableMark`]) or a `reclaiming` one ([`Hold::ReclaimingRetained`]),
//! which both need a human. Over any other position neither holds the obligation: the drain leaves a
//! mark nobody can read in place, with the grace it gives the position on record beside it, and goes
//! on ([`unmarkable`]). It is held there only when no such record can be read or written either
//! ([`Hold::UnreadableRecords`], a human's too).
//!
//! # The session leg, first
//!
//! Before it walks the ledger the pass runs the **session leg** ([`sessions`], #1013): for every
//! session in `Aborting` or `Completed`, the owned `sidx:` walk and then the **terminal session
//! delete** — the session record, its surviving `slot:` records, its `seggrp:` marker when no
//! `seg:` record names the nonce, and the one `mpuctl` decrement, in one batch preconditioned on
//! the session record's exact bytes (`0016:674`). It runs first so a session's residue is gone
//! before its `{session}` obligation is read, which then drains instead of waiting. The walk keeps
//! two small records of its own per session, removed with it at the latest: how far it has got
//! inside one entry ([`owned_walk_key`]), and where its next page starts once it has passed entries
//! it holds ([`owned_scan_key`]).
//!
//! # Untrusted records, retired by chunk id
//!
//! For an `Aborting` session only, a record whose placement the drain cannot trust — a `part:`
//! record or an owned `sidx:` entry whose placement is not its scheme's fragment count, or an
//! `sidx:` value that will not decode under a key naming its chunk — is retired **by chunk id**:
//! every fragment bearing that chunk id that the fleet's own listings find is marked, and for an
//! `sidx:` entry that decodes every position it names as well, and only then is the record
//! deleted (#659; decision 4 rule 2, `0016:1123`). A
//! `part:` record's chunk has no write in flight (its commit follows every write's `Ok`); an
//! `sidx:` entry's may (`wyrd_core::multipart::stage`, *The write deadline*), which is why the
//! positions such an entry names are marked too. **Residual:** a write that lands after the
//! listing at a position the entry does not name — its value undecodable, or its placement
//! damaged where the write went — has no mark and no record, and GC keeps it for good: kept,
//! never lost, never reclaimed automatically.
//!
//! **Only on a pass that sees the whole fleet** ([`ByChunk`]): `fleet.len()` equal to the
//! operator's configured fleet size, the gate the deployed loop puts on GC
//! (`crates/server/src/custodian.rs`, `run_reconstruction_until`). A listing finds only what the
//! servers it reaches hold, so retiring a record on a partial one would leave a missing server's
//! fragments with no mark and no record. On any other pass the record is held
//! ([`Hold::PartialFleet`]) and nothing of it changes.
//!
//! **One chunk's listed fragments are walked within one step.** The positions a record names
//! itself — a `part:` record's trusted chunks, an `sidx:` entry's placement — are a fixed order,
//! so a step resumes inside them from a cursor. A listing is no such order: a fragment that leaves
//! it shifts every later one, so a count into it could step over a fragment never marked. So a
//! step that reaches a chunk's listed fragments reads every one of them, and progress is counted
//! a whole chunk at a time. A chunk whose listing shows more fragments than one step reads
//! ([`LISTED_PER_CHUNK`]) is held ([`Hold::ListingPastStep`]), its record and fragments kept.
//!
//! **The cost.** A listing is one `list_fragments` per configured server, taken by a step only
//! when it reaches the listed fragments of such a record, at most once per step. The ledger walk
//! spends a step on every obligation it plans, so it lists at most [`STEPS_PER_PASS`] times a
//! pass. The session leg spends a step only on a commit that marks or deletes something, and a
//! walk step that does neither ends its session's visit for the pass, so it lists at most
//! `SESSION_STEPS_PER_PASS` times for steps that do and once more for each `Aborting` session
//! whose step lists and then marks and deletes nothing — at most the sessions `mpuctl` admits
//! (`max_sessions`, 46 at the shipped profile), again every pass while such a session's hold
//! stands. That is at most `(16 + 16 + 46)` listings of the fleet a pass. A step that marks and
//! deletes nothing is not charged, whether or not it moves the walk's bookmark: a held session
//! would then spend a step every pass, and enough of them would starve every session listed after
//! them. It does not reuse GC's listing: GC runs as a fenced pass of its own, after this one, so a
//! GC fault never costs the drain its pass.
//!
//! For any other state the hold stays: an `Open` session's record keeps protecting its chunk. A
//! `part:` value that will not decode is never retired: its key names no chunk, so finding its
//! bytes would mean trusting the value the decoder refused. It is held as
//! [`Hold::RecordUnreadable`], audited as needing a human.

mod marks;
mod sessions;
mod unmarkable;

pub use sessions::{owned_scan_key, owned_walk_key, OWNED_SCAN_PREFIX, OWNED_WALK_PREFIX};

use std::collections::{BTreeMap, BTreeSet};

use wyrd_core::metadata::{
    self, seg_key, seg_range_prefix, value_at, InodeId, SegmentGroup, StoredValue, MAX_VALUE_BYTES,
};
use wyrd_core::multipart::{
    decode_retire_obligation, part_key, psum_key, retire_key, retire_session_range, PartNumber,
    PartScope, RetireComponent, RetireCursor, RetireMode, RetirePayload, RetireToken,
    SessionRecord, SessionState, UploadId, MAX_BATCH_BYTES, MAX_BATCH_OPS, RETIRE_RECORDS_PREFIX,
};
use wyrd_testkit::Clock;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, MetadataStore, Result, WriteBatch,
};

use crate::gc::{checked_page, object_name, position_name, DELTA_CLOCK_MILLIS};
use crate::reconciliation::Reconciled;
use crate::reconstruction::ReconstructionContext;

/// The prefix of the whole retirement ledger, both modes: the walk reads it in key order, so it
/// visits every obligation whatever its mode and decides by the key's own mode.
const RETIRE_PREFIX: &[u8] = b"retire:";

/// Where the retirement walk resumes: the last `retire:` key a pass visited, the exclusive cursor
/// the next pass reads after, or empty to start at the head of the ledger (as does an absent
/// record). Outside `retire:`, so the walk never reads its own bookmark (module doc).
pub const LEDGER_CURSOR_KEY: &[u8] = b"custodian:retire-cursor";

/// Where the **records drain alone** resumes ([`drain_records_alone`]): the last `retire:records:`
/// key a refused step's walk visited, or empty to start at the head of that range (as does an
/// absent record). A position of its own, so a refused step never moves [`LEDGER_CURSOR_KEY`] and
/// the whole walk never moves this one (module doc, *The records drain alone*).
///
/// Written only by [`drain_records_alone`], a blind put when the position moved, and never
/// deleted: once the walk reaches the end of the range it holds the empty value. Under the
/// `custodian:` prefix beside [`LEDGER_CURSOR_KEY`], outside `retire:`, `inode:`, `pending:` and
/// `orphan:`, so neither ledger walk nor any reference-set scan reads it (ADR-0046 decision 1).
pub const RECORDS_CURSOR_KEY: &[u8] = b"custodian:retire-records-cursor";

/// The most obligations one pass visits. Every obligation read counts as a visit, whatever
/// becomes of it, so a ledger of obligations that cannot progress costs a pass exactly what a
/// ledger of productive ones does.
pub const VISITS_PER_PASS: usize = 64;

/// The most obligations one page of the ledger holds. A page carries the obligations' values,
/// each up to [`MAX_VALUE_BYTES`], so this bounds what one read holds in memory: 1.6 MB.
pub const LEDGER_PAGE: usize = 16;

/// The most ledger pages one pass reads: the pages [`VISITS_PER_PASS`] fills, and one more for a
/// short page that does not end the ledger. A store may answer a short page that is not the last
/// (one cut at the seam's byte budget carries a cursor), though a page of [`LEDGER_PAGE`] rows is
/// too small to be cut; the cap makes the bound the walk's own, and a pass that runs out of
/// pages saves its position.
pub const LEDGER_PAGES_PER_PASS: usize = VISITS_PER_PASS / LEDGER_PAGE + 1;

/// The most drain steps one pass plans. Each plans one batch and commits it at most once; a
/// precondition that failed and the re-plan after it spend another step.
pub const STEPS_PER_PASS: usize = 16;

/// The most store reads one **records** step makes: a re-read of the obligation after its
/// precondition failed, and for a `{seg}` component a page of the group's records from the
/// cursor, one row past that page when the store cut it short, and, at the end of the group, one
/// read of its whole range from the start.
pub const READS_PER_STEP: usize = 4;

/// The operations every step spends besides its work: the obligation's own precondition, and
/// its put (the advanced cursor) or its delete (the step that finishes it).
const STEP_FIXED_OPS: usize = 2;

/// The most entries one **marking** step visits: `part:` records it reads (one keyed read each,
/// or one page of a session's range) or `seg:` records it reads (one page), and so the most
/// entries whose records it deletes. One ledger page's worth, so a step holds at most sixteen
/// record values in memory, 1.6 MB at the value ceiling.
pub const ENTRIES_PER_MARKING_STEP: usize = 16;

/// The most fragment positions one **marking** step reads the `orphan:` mark of, and so the most
/// marks it writes. Derived from the operation budget (`0016:668`, `B` marks a batch): every mark
/// costs two operations, its own precondition and its put, and every entry whose records the step
/// deletes at most two (a `part:` and its `psum:`), beside the step's fixed two —
/// `(500 - 2 - 2 × 16) / 2` = 233. Its bytes are far inside [`MAX_BATCH_BYTES`]: a mark's key is
/// at most 73 bytes and its value at most 328 (`metadata::MAX_ORPHAN_EVENT_LEN`), so 233 of them,
/// precondition and put, come to under 200 KB.
pub const MARKS_PER_STEP: usize =
    (MAX_BATCH_OPS as usize - STEP_FIXED_OPS - 2 * ENTRIES_PER_MARKING_STEP) / 2;

/// The most store reads one **marking** step makes: a re-read of the obligation after its
/// precondition failed, one row of the session's owned `sidx:` range, the session token's
/// `retire:records:` obligation (segments before parts, [`marks`]) — or, while that owned range is
/// not empty, the session record instead, and nothing after it — one read per entry
/// ([`ENTRIES_PER_MARKING_STEP`]) and one per position ([`MARKS_PER_STEP`]): 252. A step that
/// retires an untrusted record by chunk id reads its session record once out of the positions'
/// share, and lists the fleet at most once (module doc, *Untrusted records*). Out of that share too
/// come the reads a mark it may not write over costs it ([`unmarkable`]).
pub const READS_PER_MARKING_STEP: usize = 3 + ENTRIES_PER_MARKING_STEP + MARKS_PER_STEP;

/// The most fragments the fleet's listings may show of one chunk that is retired by chunk id
/// (module doc, *Untrusted records*): a step reads all of one chunk's listed fragments or counts
/// none of them, and a step that resumes at that chunk has [`MARKS_PER_STEP`] reads, less the one
/// a `part:` record's session record costs. A chunk listed past it is held
/// ([`Hold::ListingPastStep`]).
pub const LISTED_PER_CHUNK: usize = MARKS_PER_STEP - 1;

// A marking step is the one that reads most, so it is the per-step bound the pass is sized by.
const _: () = assert!(READS_PER_MARKING_STEP >= READS_PER_STEP);
// Its operations fit the batch budget: the fixed two, two per mark, two per deleted entry.
const _: () = assert!(
    STEP_FIXED_OPS + 2 * MARKS_PER_STEP + 2 * ENTRIES_PER_MARKING_STEP <= MAX_BATCH_OPS as usize
);

/// The most store reads one pass of the ledger walk makes: the resume point, the ledger pages and
/// every step's, each at the marking step's bound — 4,038.
pub const READS_PER_PASS: usize =
    1 + LEDGER_PAGES_PER_PASS + READS_PER_MARKING_STEP * STEPS_PER_PASS;

/// The most commits one pass of the ledger walk makes: one per step, and the resume point when it
/// moved.
pub const COMMITS_PER_PASS: usize = STEPS_PER_PASS + 1;

/// The longest key a backend accepts — FoundationDB's 10 KB, the tightest in play
/// (`crates/traits/src/lib.rs`, *Operational envelope*). Every key the walk reads is one the store
/// already holds, so it is within this; a resume point past it is damage, and handed to a
/// backend as a cursor it would be refused on every pass.
pub(crate) const LEDGER_KEY_MAX_LEN: usize = 10_000;

/// Why an obligation is **held**: left byte-identical this pass, named on the audit seam, and the
/// pass answers [`Reconciled::Blocked`]. Holding one never stops the walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    /// The value does not decode against its key ([`decode_retire_obligation`]), the store refuses
    /// to return it, or the key is not a `retire:` key the grammar spells. Acting on it would mean
    /// guessing what it owes.
    Undecodable,
    /// The value the step would put back, with its advanced cursor, is past [`MAX_VALUE_BYTES`].
    /// The store would refuse it for good, so it is never sent. An obligation installed within
    /// [`wyrd_core::multipart::RETIRE_VALUE_CEILING`] never meets this.
    ValuePastCeiling,
    /// A `{seg}` cursor past the group's last record, with records still below it. The payload
    /// names no extent, so only the whole range read from its start says the group is drained;
    /// here it says it is not, and the cursor was written by no drain.
    SegmentCursorPastRecords,
    /// A key under the group's `seg:` range that is not one of its segments' keys. Deleting it
    /// would act on a record nothing spells; skipping it would finish the group with it left.
    MalformedSegmentKey,
    /// The cursor the step would write is one decode refuses. No drain step derives one; held
    /// rather than written.
    CursorRefused,
    /// The step's commit failed: a store fault, or an outcome the store could not report. The
    /// next visit re-reads the obligation, which shows whether it landed.
    CommitFailed,
    /// A `session` component whose session still owns staged residue — its `sidx:` range is not
    /// empty — and is not one the owned walk drains ([`sessions`]): its record is absent, cannot be
    /// read, or is not past `Open`. The obligation is then the only deleter in reach of those
    /// entries, so it stays. (A session in `Aborting` or `Completed` is walked, and the obligation
    /// waits for the walk instead, with nothing at fault.)
    OwnedResidue,
    /// A record — or an obligation's own chunk list — whose placement is not exactly one D server
    /// per fragment of its scheme (the staged rule, `crate::gc::staged_placement`) or, for a
    /// committed generation's chunk, neither empty nor that length
    /// (`ChunkRef::checked_fragments`). The drain marks nothing from it and deletes nothing
    /// under it: its true positions are unknown. Its fragments stay — GC reclaims none it holds no
    /// mark for, and its staged class holds every fragment of an untrusted `part:` record's chunk
    /// whole. For an `Aborting` session on a whole-fleet pass such a `part:` or `sidx:` record is
    /// retired by chunk id instead (module doc, *Untrusted records*).
    UntrustedPlacement,
    /// A record the obligation names is absent, will not decode, is one the store refuses to
    /// return, or sits under a key that is not the record the obligation names: the positions it
    /// held are unknown, so nothing of it is marked or deleted. A `part:` value that will not
    /// decode is never retired by chunk id either (its key names no chunk): it needs a human.
    RecordUnreadable,
    /// An untrusted record of an `Aborting` session, met on a pass whose fleet is short of the
    /// operator's configured fleet — a server left out at startup or unreachable this pass — or
    /// whose listing of a server failed. Retiring it by chunk id would mark only what the
    /// reachable servers hold and strand the rest with no record, so it waits, unchanged, for a
    /// pass that sees the whole fleet (module doc, *Untrusted records*).
    PartialFleet,
    /// An untrusted record of an `Aborting` session one of whose chunks the fleet's listings show
    /// more fragments of than one step reads ([`LISTED_PER_CHUNK`]). Retiring it by chunk id
    /// needs every fragment of the chunk a listing shows read within one step (module doc,
    /// *Untrusted records*), so it is held, the record and every fragment of the chunk kept —
    /// needs a human (operator repair).
    ListingPastStep,
    /// The `mpuctl` admission ledger a terminal session delete must decrement is absent, cannot be
    /// read, or counts no session. The session record stays, and so does the ledger: a count
    /// this drain cannot read is not one it may rewrite — needs a human.
    AdmissionLedger,
    /// An `orphan:` mark over a position a record the drain keeps still names — a `part:` record, or
    /// an owned `sidx:` entry — is none of the three shapes (`metadata::decode_orphan_mark`), or one
    /// the store refuses to return: it is kept byte-identical, as GC keeps it, and nothing after it
    /// is marked.
    UnreadableMark,
    /// At a position no record the drain keeps names, neither the mark nor either of the settlement
    /// records beside it can be read, or the mark is `reclaiming` and neither record can be: there is
    /// no key left to put the position's grace on record under ([`unmarkable`]). All three are kept
    /// byte-identical; the drain goes on once a human repairs or clears one of them.
    UnreadableRecords,
    /// A `reclaiming` mark over a position a record the drain keeps still names — a `part:` record
    /// it deletes only once the position carries its own mark. GC never finishes such a mark (the
    /// staged class outranks it) and the drain never replaces one, so nothing moves without a
    /// human; no in-tree path makes this state, so it means damage or a store edit.
    ReclaimingRetained,
}

impl Hold {
    /// The reason as the audit event spells it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Undecodable => "undecodable",
            Self::ValuePastCeiling => "value-past-ceiling",
            Self::SegmentCursorPastRecords => "segment-cursor-past-records",
            Self::MalformedSegmentKey => "malformed-segment-key",
            Self::CursorRefused => "cursor-refused",
            Self::CommitFailed => "commit-failed",
            Self::OwnedResidue => "owned-residue",
            Self::UntrustedPlacement => "untrusted-placement",
            Self::RecordUnreadable => "record-unreadable",
            Self::PartialFleet => "partial-fleet",
            Self::ListingPastStep => "listing-past-step",
            Self::AdmissionLedger => "admission-ledger",
            Self::UnreadableMark => "unreadable-mark",
            Self::UnreadableRecords => "unreadable-settlement-records",
            Self::ReclaimingRetained => "reclaiming-under-retained-record",
        }
    }
}

/// Whether a `Completed` session's **tombstone window** has passed — the input the terminal
/// session delete reads for a `Completed` session (`0016:574`): deleting its record early would
/// turn an identical Complete retry from `AlreadyCompleted` into `NoSuchUpload`
/// (`wyrd_core::multipart::complete_answer`). The deployed loop and the operator one-shot pass
/// [`Self::Window`] with `W_tombstone` ([`crate::reaper::W_TOMBSTONE_MILLIS`], through
/// [`crate::ReaperPolicy::tombstone`]), so each `Completed` session is judged on its own stamp.
/// An operator's expiry authorization of a session whose clock is foreign to the step's reaper is
/// not this input's to decide ([`sessions`], *The terminal delete*). An `Aborting` session reads no
/// tombstone input.
///
/// [`Self::Retain`] and [`Self::Elapsed`] judge no session: each says the same of every
/// `Completed` session a pass reads, whatever its stamp or its clock. They are what a test or a
/// library caller asks for when the window is not what it exercises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tombstone {
    /// Keep every `Completed` session record.
    Retain,
    /// The window has passed for every `Completed` session this pass reads: one whose obligations
    /// and owned residue are gone is deleted as an `Aborting` one is.
    Elapsed,
    /// `W_tombstone`, in milliseconds, **judged per session** (`0016:2211`): a `Completed` session
    /// stamped under the clock the step's reaper reads is past its window once
    /// `now - completed_at_millis > W_tombstone`, `now` read from the step's one clock. A session
    /// stamped under any other clock is never judged, and neither is one whose stamp is ahead of
    /// that clock by more than the clock-skew budget ([`Tombstone::judge`]).
    Window(u64),
}

/// What the tombstone input says of one `Completed` session ([`Tombstone::judge`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Keep the record: the input is [`Tombstone::Retain`], or the window has not passed. A retry
    /// with the recorded fingerprint still answers `AlreadyCompleted`.
    Inside,
    /// The window has passed: the record goes once nothing is owed for it.
    Elapsed,
    /// The session was stamped under a clock the step's reaper does not read — or the step ran
    /// no reaper, so no clock is its own. The window is measured from a stamp no clock of this
    /// custodian can judge, so it is never judged (`0016:1891-1909`, `:2211-2213`): the record
    /// stays until an operator authorizes its expiry.
    Foreign,
    /// `completed_at_millis` is ahead of the reading `now` by more than the clock-skew budget
    /// ([`crate::gc::DELTA_CLOCK_MILLIS`]): no clock within that budget of this one wrote it by
    /// then, so it is not judged, and the record stays (`0016:1966-1975`, the #557 class).
    Ahead {
        /// The session's `completed_at_millis`.
        stamp: u64,
        /// The reading it was judged against.
        now: u64,
    },
}

impl Tombstone {
    /// **The one tombstone judgment** (`0016:2211`): what this input says of `session`, for the
    /// reaper whose clock identity is `ours` reading `clock`. The reaper names a session it holds
    /// by it ([`crate::reaper`]) and the terminal delete decides by it ([`sessions`]), so the two
    /// never disagree on what the window is.
    ///
    /// For [`Self::Window`] the clock guard comes **first**: a session whose `clock_source` is not
    /// `ours` is [`Verdict::Foreign`] before its stamp is read, and the clock is read only for a
    /// session the guard admits. The window is strict, as 0016 states it: a session exactly
    /// `W_tombstone` old is still [`Verdict::Inside`].
    ///
    /// **The clock** (ADR-0009): `clock` is the step's one source — the deployed loop's
    /// `LoopClock`, the deployment wall clock that stamps `completed_at_millis` — and `ours` is
    /// its `clock_source` spelling ([`crate::ReaperContext::clock_source`]). Nothing here names a
    /// clock of its own, so a context reading another clock judges under that clock's name.
    ///
    /// A session that is not `Completed` has no tombstone window: [`Verdict::Inside`].
    pub(crate) fn judge(
        self,
        session: &SessionRecord,
        ours: Option<&str>,
        clock: &(dyn Clock + Sync),
    ) -> Verdict {
        let SessionState::Completed { completion, .. } = session.state() else {
            return Verdict::Inside;
        };
        let window = match self {
            Self::Retain => return Verdict::Inside,
            Self::Elapsed => return Verdict::Elapsed,
            Self::Window(window) => window,
        };
        if ours.is_none_or(|ours| session.clock_source() != ours) {
            return Verdict::Foreign;
        }
        let stamp = completion.completed_at_millis;
        let now = clock.now_millis();
        if stamp > now.saturating_add(DELTA_CLOCK_MILLIS) {
            Verdict::Ahead { stamp, now }
        } else if now.saturating_sub(stamp) > window {
            Verdict::Elapsed
        } else {
            Verdict::Inside
        }
    }
}

/// What a step needs to retire an untrusted record **by chunk id**: the pass's fleet, to list,
/// and whether it is the whole operator-configured fleet (module doc, *Untrusted records*) — or
/// `None` on a **record-only** pass ([`reconcile_record_only`]), which has no fleet to list.
pub(crate) struct ByChunk<'c> {
    fleet: Option<(Fleet<'c>, usize)>,
}

/// A pass's fleet: each D server by its stable id.
type Fleet<'c> = &'c [(DServerId, &'c dyn ChunkStore)];

impl<'c> ByChunk<'c> {
    fn of(ctx: &'c ReconstructionContext<'_>) -> Self {
        Self {
            fleet: Some((ctx.fleet, ctx.operator_fleet_size)),
        }
    }

    /// A record-only pass's: no fleet, so every untrusted record is held as
    /// [`Hold::PartialFleet`] and nothing is retired by chunk id.
    fn none() -> Self {
        Self { fleet: None }
    }

    /// Whether this pass's fleet is the whole operator-configured fleet (`fleet.len() ==
    /// operator_fleet_size`, the deployed GC gate, mirrored) — no listing taken — or the hold
    /// naming `record` for one that is not, or for a record-only pass, which lists nothing.
    fn whole(&self, record: &[u8]) -> std::result::Result<(), Held> {
        let Some((fleet, operator_fleet_size)) = self.fleet else {
            return Err(partial_fleet(
                record,
                "a record-only pass (`wyrd custodian --reap-abandoned-uploads`) lists no D \
                 server: retiring by chunk id waits for a pass that sees the whole fleet"
                    .to_owned(),
            ));
        };
        if fleet.len() == operator_fleet_size {
            return Ok(());
        }
        Err(partial_fleet(
            record,
            format!(
                "{} of {} operator-configured D server(s) in this pass's fleet: retiring by chunk \
                 id waits for a pass that sees the whole fleet",
                fleet.len(),
                operator_fleet_size
            ),
        ))
    }

    /// Every fragment bearing one of `chunks` that the fleet's listings find, grouped by chunk, each
    /// chunk's in position order — or the hold for a pass that cannot list the whole fleet: its
    /// fleet is short of the operator's ([`Self::whole`]), or a listing failed. `record` is what
    /// the hold names.
    async fn listed(
        &self,
        chunks: &BTreeSet<ChunkId>,
        record: &[u8],
    ) -> std::result::Result<Listed, Held> {
        self.whole(record)?;
        let fleet = self.fleet.map(|(fleet, _)| fleet).unwrap_or_default();
        // Keyed by position, so a server listed twice, or a fragment listed twice, is one position.
        let mut found = BTreeMap::new();
        for &(dserver, store) in fleet {
            let listing = match store.list_fragments().await {
                Ok(listing) => listing,
                // A server that failed its listing is one this pass did not see: the fleet is not
                // whole after all, so nothing is retired on what the others hold.
                Err(fault) => {
                    return Err(partial_fleet(
                        record,
                        format!(
                            "listing D server {dserver} failed: {fault}; retiring by chunk id \
                             waits for a pass that lists the whole fleet"
                        ),
                    ))
                }
            };
            found.extend(
                listing
                    .into_iter()
                    .filter(|frag| chunks.contains(&frag.chunk))
                    .map(|frag| ((frag.chunk, dserver, frag.index), (dserver, frag))),
            );
        }
        let mut listed = Listed::new();
        for ((chunk, _, _), position) in found {
            listed.entry(chunk).or_default().push(position);
        }
        Ok(listed)
    }
}

/// What the fleet's listings found of the chunks a step retires by chunk id: each chunk's
/// fragments, in position order.
type Listed = BTreeMap<ChunkId, Vec<(DServerId, FragmentId)>>;

/// The [`Hold::PartialFleet`] hold naming `record`.
fn partial_fleet(record: &[u8], detail: String) -> Held {
    Held {
        reason: Hold::PartialFleet,
        detail,
        position: None,
        record: Some(record.to_vec()),
    }
}

/// The [`Hold::ListingPastStep`] hold for `chunk` of `record`, whose listing showed `listed`
/// fragments.
fn listing_past_step(chunk: ChunkId, listed: usize, record: Option<Vec<u8>>) -> Held {
    Held {
        reason: Hold::ListingPastStep,
        detail: format!(
            "the fleet's listings show {listed} fragment(s) of chunk {chunk}, more than the \
             {LISTED_PER_CHUNK} one step reads; retiring it by chunk id needs them all read in one \
             step, so the record and every fragment of the chunk stay — needs a human (operator \
             repair)"
        ),
        position: None,
        record,
    }
}

/// One pass's budgets and what it did.
struct Pass {
    visits_left: usize,
    steps_left: usize,
    /// A step committed.
    changed: bool,
    /// An obligation was held.
    held: bool,
    /// An obligation was read: work was owed, so the pass certifies nothing, whatever became of
    /// it — drained a step, held, waiting, or left after its step budget was spent.
    owed: bool,
}

// deferred: #660 — two drainers of one obligation (the `require(retire:… == prior)` precondition
// is what serializes them; their interleavings are #660's). The one seeded Tier-0 row this leg
// carries is the marking step's exact-value re-stamp racing GC's swap to `reclaiming`
// (`crates/dst/tests/custodian.rs`, #1062).
/// One retirement pass over the store `ctx` names — the leg [`crate::reconcile_step`] runs after
/// reconstruction: the session leg ([`sessions`]), then the ledger walk. Each answers
/// [`Reconciled::Blocked`] if it held anything, else [`Reconciled::Changed`] if it committed a
/// step, else [`Reconciled::Satisfied`] only if it read the whole of its input and found nothing
/// owed, else [`Reconciled::Partial`] (module doc, *What a pass certifies*); the pass answers the
/// least certified of the two. Every marking step reads its stamp from `ctx.clock`
/// ([`ReconstructionContext::clock`]), the loop's one time source. `clock_source` is the
/// `clock_source` of the reaper this step ran, `None` for a step with none ([`Drain`]).
pub(crate) async fn reconcile(
    ctx: &ReconstructionContext<'_>,
    clock_source: Option<&str>,
) -> Result<Reconciled> {
    let drain = Drain {
        meta: ctx.meta,
        clock: ctx.clock,
        tombstone: ctx.tombstone,
        clock_source,
    };
    run(&drain, &ByChunk::of(ctx)).await
}

/// The same pass with **no fleet** — the record-only drain the reaper's operator one-shot runs
/// (`wyrd custodian --reap-abandoned-uploads`, [`crate::reaper`]). Everything the leg does by a
/// record's own placement runs exactly as on a fleet pass; retiring an untrusted record **by
/// chunk id** needs the fleet's listings, so every such record is held as
/// [`Hold::PartialFleet`] and waits, unchanged, for a pass that sees the whole fleet. `clock` is
/// the one source every marking step stamps from (ADR-0009); `tombstone` is the input the
/// terminal delete reads for a `Completed` session; `clock_source` is the `clock_source` of the
/// reaper that ran before it ([`Drain`]).
pub(crate) async fn reconcile_record_only(
    meta: &dyn MetadataStore,
    clock: &(dyn Clock + Sync),
    tombstone: Tombstone,
    clock_source: &str,
) -> Result<Reconciled> {
    let drain = Drain {
        meta,
        clock,
        tombstone,
        clock_source: Some(clock_source),
    };
    run(&drain, &ByChunk::none()).await
}

/// What the leg reads through, whichever context built it: the store, the loop's one clock and
/// the tombstone input ([`ReconstructionContext`]'s fields of those names), and the clock
/// identity the step judges sessions under.
pub(crate) struct Drain<'c> {
    pub(crate) meta: &'c dyn MetadataStore,
    pub(crate) clock: &'c (dyn Clock + Sync),
    pub(crate) tombstone: Tombstone,
    /// The `clock_source` of the reaper this step ran ([`crate::ReaperContext::clock_source`]):
    /// the clock whose windows this custodian judges. A `Completed` session stamped under any
    /// other is **foreign** to it, and only such a session's operator expiry authorization is
    /// honoured by the terminal delete (`0016:2211-2213`; [`sessions`], *The terminal delete*).
    /// `None` for a step that ran no reaper: foreignness is then not established, and no
    /// authorization is honoured.
    pub(crate) clock_source: Option<&'c str>,
}

/// The session leg, then the ledger walk.
async fn run(ctx: &Drain<'_>, by_chunk: &ByChunk<'_>) -> Result<Reconciled> {
    // The session leg first (module doc, *The session leg, first*): what it answers joins the
    // ledger walk's, the least certified of the two.
    let sessions = sessions::reconcile(ctx, by_chunk).await?;
    let whole = Walk::Whole {
        clock: ctx.clock,
        by_chunk,
    };
    let ledger = walk_ledger(ctx.meta, whole).await?;
    Ok(sessions.least_certified(ledger))
}

/// **The records drain alone** — what [`crate::reconcile_step`] runs on the reconstruction input
/// in place of the leg when the reaper's profile check refused: one pass of the ledger walk over
/// the `retire:records:` obligations, and nothing else. No session leg, no `retire:bytes:` step,
/// no fleet, no clock: a records step stamps nothing and reads nothing the stored budget profile
/// sizes (module doc, *The records drain alone*). Bounded as the whole walk is, from a position of
/// its own ([`RECORDS_CURSOR_KEY`]). It never answers [`Reconciled::Satisfied`].
pub(crate) async fn drain_records_alone(meta: &dyn MetadataStore) -> Result<Reconciled> {
    walk_ledger(meta, Walk::RecordsAlone).await
}

/// **A publication's own drain** (#670, module doc *A publication's own drain*): the obligations
/// upload `upload_id` owes, drained by the gateway whose Complete just published it rather than
/// left for the walk to reach. It reads the first [`LEDGER_PAGE`] obligations of each of the
/// upload's two `retire:` ranges ([`retire_session_range`]) and, when `superseded` names the
/// generation the publication replaced as `(inode, version)`, that generation's `retire:bytes:g:`
/// row. Each is drained by the walk's own step (`visit`), stepped again while its steps commit:
/// one batch per step, conditioned on the obligation's exact bytes, every mark stamped from
/// `clock` once its obligation is in hand. With **no fleet**, as on the record-only drain
/// (`ByChunk::none`): a record that could only be retired by chunk id is held, unchanged. At
/// most [`STEPS_PER_PASS`] steps in all. Whatever it leaves (waiting, held, or past the budget)
/// stays in the ledger as a pass leaves it, for the walk. It moves no walk position and certifies
/// nothing: [`Reconciled::Blocked`] if it held anything, else [`Reconciled::Changed`] if a step
/// committed, else [`Reconciled::Partial`].
// deferred: #660 — seeded Tier-0 DST coverage of two drainers of one obligation (this drain and
// the custodian's walk), which each step's `require(retire:… == prior)` serializes as it does
// any two.
pub async fn drain_publication(
    meta: &dyn MetadataStore,
    clock: &(dyn Clock + Sync),
    upload_id: &UploadId,
    superseded: Option<(InodeId, u64)>,
) -> Result<Reconciled> {
    // Each obligation as its page read it, or none to read it at its first step.
    let mut owed: Vec<(Vec<u8>, Option<StoredValue>)> = Vec::new();
    for mode in [RetireMode::Records, RetireMode::Bytes] {
        let range = retire_session_range(mode, upload_id);
        let (page, _) = checked_page(meta, &range, "retire-publication", None, LEDGER_PAGE).await?;
        owed.extend(page.into_iter().map(|(key, value)| (key, Some(value))));
    }
    if let Some((inode, version)) = superseded {
        let token = RetireToken::Generation { inode, version };
        owed.push((retire_key(RetireMode::Bytes, &token), None));
    }
    let by_chunk = ByChunk::none();
    let walk = Walk::Whole {
        clock,
        by_chunk: &by_chunk,
    };
    let mut pass = Pass {
        visits_left: owed.len(),
        steps_left: STEPS_PER_PASS,
        changed: false,
        held: false,
        owed: false,
    };
    let mut changed = false;
    for (key, read) in owed {
        let mut read = read;
        while pass.steps_left > 0 {
            let value = match read.take() {
                Some(value) => value,
                None => match value_at(meta, &key).await? {
                    Some(value) => value,
                    // Drained: its last step deleted it.
                    None => break,
                },
            };
            pass.changed = false;
            visit(meta, walk, &mut pass, &key, value).await?;
            // A step that committed moved the obligation on, so it is read again and stepped
            // again; anything else (a hold, a wait, the steps spent) ends its turn.
            if !pass.changed {
                break;
            }
            changed = true;
        }
    }
    Ok(if pass.held {
        Reconciled::Blocked
    } else if changed {
        Reconciled::Changed
    } else {
        Reconciled::Partial
    })
}

/// Which obligations one pass of the ledger walk drains, and what it needs to drain them.
#[derive(Clone, Copy)]
enum Walk<'c> {
    /// Every obligation, in the mode its key names — the leg's own walk: the clock a marking step
    /// stamps from, and what a step needs to retire a record by chunk id.
    Whole {
        clock: &'c (dyn Clock + Sync),
        by_chunk: &'c ByChunk<'c>,
    },
    /// The `retire:records:` obligations only ([`drain_records_alone`]). It carries no clock and
    /// no fleet, so a marking step cannot be planned from it.
    RecordsAlone,
}

impl Walk<'_> {
    /// The range this walk reads, the record its position is kept in, and the page's name on the
    /// audit seam.
    const fn range(&self) -> (&'static [u8], &'static [u8], &'static str) {
        match self {
            Self::Whole { .. } => (RETIRE_PREFIX, LEDGER_CURSOR_KEY, "retire-ledger"),
            Self::RecordsAlone => (
                RETIRE_RECORDS_PREFIX,
                RECORDS_CURSOR_KEY,
                "retire-records-ledger",
            ),
        }
    }
}

/// One pass of the `retire:` ledger walk, within the bounds the module doc states: over the whole
/// ledger, or over its `retire:records:` range alone ([`Walk`]).
async fn walk_ledger(meta: &dyn MetadataStore, walk: Walk<'_>) -> Result<Reconciled> {
    let (prefix, cursor_key, page_name) = walk.range();
    let stored = value_at(meta, cursor_key).await?;
    let start = match &stored {
        None => None,
        Some(StoredValue::Read(key)) if key.is_empty() => None,
        // A position outside this walk's own range is not one it wrote: read as the head, as one
        // the store refuses to return is.
        Some(StoredValue::Read(key))
            if key.starts_with(prefix) && key.len() <= LEDGER_KEY_MAX_LEN =>
        {
            Some(key.to_vec())
        }
        Some(unusable) => {
            let (key, len) = position_name(unusable);
            emit_unusable_cursor(&object_name(cursor_key), &key, len);
            None
        }
    };

    let mut pass = Pass {
        visits_left: VISITS_PER_PASS,
        steps_left: STEPS_PER_PASS,
        changed: false,
        held: false,
        owed: false,
    };
    let from_head = start.is_none();
    let mut position = start;
    let mut pages_left = LEDGER_PAGES_PER_PASS;
    let mut reached_end = false;
    'walk: while pass.visits_left > 0 && pass.steps_left > 0 && pages_left > 0 {
        pages_left -= 1;
        // Never more than the visits left, and `checked_page` refuses a longer page, so the visit
        // counter cannot run out inside a page.
        let limit = pass.visits_left.min(LEDGER_PAGE);
        let (page, next) =
            checked_page(meta, prefix, page_name, position.as_deref(), limit).await?;
        for (key, value) in page {
            if pass.steps_left == 0 {
                // The steps are spent: the walk stops before this obligation rather than passing
                // it by, so the next pass resumes here and no obligation is skipped for a lap.
                break 'walk;
            }
            pass.visits_left -= 1;
            visit(meta, walk, &mut pass, &key, value).await?;
            position = Some(key);
        }
        if next.is_none() {
            reached_end = true;
            break;
        }
    }

    // Persist where the next pass resumes — after the last obligation visited, or the head once
    // the walk reached the end — and only when it moved, so a small ledger read whole every pass
    // writes nothing. A blind put, as GC's: whatever lands, the walk only reads from there.
    let resume: Vec<u8> = if reached_end {
        Vec::new()
    } else {
        position.unwrap_or_default()
    };
    let unchanged = match &stored {
        None => resume.is_empty(),
        Some(stored) => stored.is(&resume),
    };
    if !unchanged {
        meta.commit(WriteBatch::new().put(cursor_key, resume))
            .await?;
    }

    // Certify only what this pass saw: the whole ledger, head to end, owing nothing. A pass that
    // resumed part-way did not read the obligations before its start this pass — earlier passes
    // may have left them half drained — and one that read an obligation it did not finish knows
    // work is left. The records drain alone read one range of the ledger, never the whole of it,
    // so it certifies nothing however empty that range was.
    let saw_whole_ledger = from_head && reached_end && matches!(walk, Walk::Whole { .. });
    Ok(if pass.held {
        Reconciled::Blocked
    } else if pass.changed {
        Reconciled::Changed
    } else if pass.owed || !saw_whole_ledger {
        Reconciled::Partial
    } else {
        Reconciled::Satisfied
    })
}

/// Visit one obligation read from the ledger as (`key`, `value`): drain it a step in the mode its
/// key names if the pass has a step left, or hold it if it cannot be. A marking step reads its
/// stamp from the walk's clock here, once its obligation's bytes are in hand — the ledger page's,
/// or the re-read's after a lost precondition — so the stamp is never older than the obligation it
/// evidences. The records drain alone plans no marking step: a `retire:bytes:` obligation it met
/// would be passed by, owed and unchanged, with no step spent.
async fn visit(
    meta: &dyn MetadataStore,
    walk: Walk<'_>,
    pass: &mut Pass,
    key: &[u8],
    value: StoredValue,
) -> Result<()> {
    let mut stored = value;
    loop {
        let decoded = stored.decoded_with_bytes(|read| decode_retire_obligation(key, read));
        let (prior, (mode, token, payload)) = match decoded {
            Ok(decoded) => decoded,
            Err(fault) => {
                hold(pass, key, Hold::Undecodable, &fault);
                return Ok(());
            }
        };
        pass.owed = true;
        // What a marking step needs, which only the whole walk carries. The records drain alone
        // reads the `retire:records:` range, where no key names this mode; were one met all the
        // same, it is passed by here — before a step is spent on it — and never planned.
        let marking = match (mode, walk) {
            (RetireMode::Records, _) => None,
            (RetireMode::Bytes, Walk::Whole { clock, by_chunk }) => Some((clock, by_chunk)),
            (RetireMode::Bytes, Walk::RecordsAlone) => return Ok(()),
        };
        if pass.steps_left == 0 {
            // Only after a lost precondition (the walk visits nothing once the steps are spent):
            // the obligation is still here and still owed, so the pass answers `Partial` for it
            // and the next pass re-reads it.
            return Ok(());
        }
        pass.steps_left -= 1;
        let planned = match marking {
            None => match plan(meta, key, prior, &token, &payload).await? {
                Ok(step) => Planned::Step(step),
                Err((reason, detail)) => Planned::Held(Held::of(reason, detail)),
            },
            Some((clock, by_chunk)) => {
                // The stamp this step's marks carry: the loop's one clock (ADR-0009), read now —
                // after this step read its obligation — never the pass's `now_millis`, which was
                // read before reconstruction ran and could predate an obligation installed since.
                let stamp_millis = clock.now_millis();
                marks::plan(meta, key, prior, &token, &payload, stamp_millis, by_chunk).await?
            }
        };
        let step = match planned {
            Planned::Step(step) => step,
            Planned::Held(held) => {
                hold_at(pass, key, &held);
                return Ok(());
            }
            Planned::Wait(reason) => {
                // Owed, unchanged, and nothing at fault: the pass answers `Partial` for it.
                emit_wait(key, reason);
                return Ok(());
            }
        };
        let (deleted, marked) = (step.deletes.len(), step.marks.len());
        let mut batch = WriteBatch::new().require(key.to_vec(), prior.to_vec());
        for write in step.marks.into_iter().chain(step.records) {
            batch = match write.prior {
                // Arm (b): the mark the step read, replaced only if it still holds those bytes.
                Some(read) => batch.require(write.key.clone(), read),
                // Arm (c): written only if the position is still unmarked.
                None => batch.require_absent(write.key.clone()),
            };
            batch = match write.value {
                Some(value) => batch.put(write.key, value),
                None => batch.delete(write.key),
            };
        }
        batch.deletes.extend(step.deletes);
        batch = match step.value {
            Some(value) => batch.put(key.to_vec(), value),
            None => batch.delete(key.to_vec()),
        };
        match meta.commit(batch).await {
            Ok(CommitOutcome::Committed) => {
                pass.changed = true;
                emit_step(deleted, marked);
                if !step.claimed {
                    return Ok(());
                }
                // A claim answers for nothing ([`unmarkable`]): the marks under those this step made
                // are read again now, not a pass later.
            }
            // Another writer moved the obligation, or a mark, between the read and the commit:
            // read the obligation again and plan from what is there now — every mark re-read, so
            // a mark GC moved to `reclaiming` meanwhile is met as one, never re-stamped — or stop
            // if it is gone (its drain finished).
            Ok(CommitOutcome::Conflict) => {}
            Err(fault) => {
                hold(pass, key, Hold::CommitFailed, &fault.to_string());
                return Ok(());
            }
        }
        match value_at(meta, key).await? {
            Some(now) => stored = now,
            None => return Ok(()),
        }
    }
}

/// What a step planned: a batch to commit, a hold, or — a marking step only — nothing to do this
/// step, with nothing at fault ([`marks`], the wait reasons).
enum Planned {
    Step(Step),
    Held(Held),
    Wait(&'static str),
}

/// One planned step: the marks it writes, the settlement records it writes or takes away beside marks
/// it may not write over ([`unmarkable`]), the records it deletes, and the obligation's next value —
/// `None` when the step finishes its work and so deletes the obligation too. A records step writes
/// no mark and no settlement record.
#[derive(Default)]
struct Step {
    marks: Vec<Write>,
    records: Vec<Write>,
    /// Whether one of `records` is a claim, which a further step answers for.
    claimed: bool,
    deletes: Vec<Vec<u8>>,
    value: Option<Vec<u8>>,
}

/// One `orphan:` mark or settlement record a marking step writes: its key, the bytes it read there
/// (`None` when there were none), and what it puts, or `None` to delete it.
struct Write {
    key: Vec<u8>,
    prior: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
}

/// What a records step can do instead of a [`Step`]: hold the obligation, with the reason and the
/// detail the audit event carries.
type HeldRecords = (Hold, String);

/// A hold, with what the audit event names: the reason, the detail, and — for a marking step —
/// the `orphan:` position and the record the hold is about.
#[derive(Clone)]
struct Held {
    reason: Hold,
    detail: String,
    position: Option<Vec<u8>>,
    record: Option<Vec<u8>>,
}

impl Held {
    fn of(reason: Hold, detail: String) -> Self {
        Self {
            reason,
            detail,
            position: None,
            record: None,
        }
    }
}

/// Plan the next step of the `retire:records:` obligation at `key`, whose stored bytes are
/// `prior`: the component and entry its cursor names (the first component at its start when it
/// has none), and from there one batch.
async fn plan(
    meta: &dyn MetadataStore,
    key: &[u8],
    prior: &[u8],
    token: &RetireToken,
    payload: &RetirePayload,
) -> Result<std::result::Result<Step, HeldRecords>> {
    let budget = Budget::for_step(key, prior);
    let cursor = payload.cursor().copied();
    let component = match cursor {
        Some(cursor) => cursor.component(),
        None if payload.parts().is_some() => RetireComponent::Parts,
        None => RetireComponent::Seg,
    };
    let entry = cursor.map_or(0, |cursor| cursor.entry());
    let (deletes, next) = match component {
        RetireComponent::Parts => match parts_step(token, payload, entry, &budget) {
            Ok(planned) => planned,
            Err(held) => return Ok(Err(held)),
        },
        RetireComponent::Seg => match seg_step(meta, payload, entry, &budget).await? {
            Ok(planned) => planned,
            Err(held) => return Ok(Err(held)),
        },
        other => {
            // Decode admits only `parts` and `seg` under `retire:records:`, and a cursor only in
            // a component the payload carries; anything else is a value this step cannot act on.
            let detail = format!("a records-mode cursor in `{}`", other.name());
            return Ok(Err((Hold::CursorRefused, detail)));
        }
    };
    let value = match next {
        None => None,
        Some(cursor) => match advanced_value(payload, RetireMode::Records, cursor) {
            Ok(value) => Some(value),
            Err(held) => return Ok(Err(held)),
        },
    };
    Ok(Ok(Step {
        deletes,
        value,
        ..Step::default()
    }))
}

/// The obligation's value with its drain moved to `cursor`, as the step puts it back: checked as
/// decode checks a stored cursor ([`RetirePayload::advanced`]), and measured — a value past
/// [`MAX_VALUE_BYTES`] is held, never sent.
fn advanced_value(
    payload: &RetirePayload,
    mode: RetireMode,
    cursor: RetireCursor,
) -> std::result::Result<Vec<u8>, HeldRecords> {
    match payload.advanced(mode, cursor) {
        Ok(advanced) => {
            let value = metadata::encode(&advanced).to_vec();
            if value.len() > MAX_VALUE_BYTES {
                let detail = format!(
                    "the advanced value is {} bytes, past {MAX_VALUE_BYTES}; it was not sent",
                    value.len()
                );
                return Err((Hold::ValuePastCeiling, detail));
            }
            Ok(value)
        }
        Err(fault) => Err((Hold::CursorRefused, fault.to_string())),
    }
}

/// What one step's batch may carry besides its fixed operations (`0016:622-648`: `B` is the
/// smaller of the byte- and the operation-derived count). The fixed part is charged at its
/// largest: the obligation's precondition (its key and the exact bytes read) and its put (its
/// key and a value at the ceiling, which is the most the step ever sends).
struct Budget {
    ops: usize,
    bytes: usize,
}

impl Budget {
    fn for_step(key: &[u8], prior: &[u8]) -> Self {
        let fixed_bytes = 2 * key.len() + prior.len() + MAX_VALUE_BYTES;
        Self {
            ops: MAX_BATCH_OPS as usize - STEP_FIXED_OPS,
            bytes: (MAX_BATCH_BYTES as usize).saturating_sub(fixed_bytes),
        }
    }

    /// How many items fit, each costing `ops` operations and `bytes` bytes.
    fn items(&self, ops: usize, bytes: usize) -> usize {
        (self.ops / ops).min(self.bytes / bytes.max(1))
    }
}

/// The next records-step of a `{parts}` component: the members from `entry` (the set's first
/// member when the drain starts), as many as the budget holds at two deletes each. The cursor
/// after it is the next member, or, past the last, the start of `seg` if the payload carries one;
/// `None` when there is nothing after.
fn parts_step(
    token: &RetireToken,
    payload: &RetirePayload,
    entry: u32,
    budget: &Budget,
) -> std::result::Result<(Vec<Vec<u8>>, Option<RetireCursor>), HeldRecords> {
    let (Some(PartScope::Set(set)), RetireToken::Session { upload_id, .. }) =
        (payload.parts(), token)
    else {
        let detail = "a records-mode `parts` component that is not a part-number set".to_owned();
        return Err((Hold::CursorRefused, detail));
    };
    let probe = member_keys(upload_id, set.runs()[0].0);
    let per_member = probe.0.len() + probe.1.len();
    let take = budget.items(2, per_member).max(1);
    let mut members = set.members_from(entry);
    let mut deletes = Vec::with_capacity(2 * take);
    for member in members.by_ref().take(take) {
        let (part, psum) = member_keys(upload_id, member);
        deletes.push(part);
        deletes.push(psum);
    }
    let next = match members.next() {
        Some(member) => Some(RetireCursor::new(RetireComponent::Parts, member, 0)),
        None if payload.segments().is_some() => Some(RetireCursor::new(RetireComponent::Seg, 0, 0)),
        None => None,
    };
    Ok((deletes, next))
}

/// The `part:` and `psum:` keys of part `member` of `upload_id`. Every member of a decoded set is
/// a [`PartNumber`], so the conversion cannot fail.
fn member_keys(upload_id: &UploadId, member: u32) -> (Vec<u8>, Vec<u8>) {
    let number = PartNumber::new(member).expect("a part-number set holds only part numbers");
    (part_key(upload_id, number), psum_key(upload_id, number))
}

/// The next records-step of a `{seg}` component: the group's records from segment `entry`, as
/// many as the budget holds. When a record follows them the cursor is its index. When none does,
/// the group is finished only if a read of its whole range from the start finds nothing below
/// `entry`: a cursor past the last record with records below it is held, never a finish.
///
/// What follows the batch is the page's own extra row when it has one. A page with no extra row is
/// the end of the group only when the store says so (`next` is `None`): a store may return fewer
/// rows than asked (`scan_page`'s page bound, a backend's lowered scan cap), and then one more
/// one-row read past the page finds the record the cursor moves to, or that none follows. Taking
/// a short page for the end would delete the obligation with records left that nothing drains.
///
/// The page from the cursor holds at most `MAX_BATCH_OPS - 1` records, values included, and no
/// more bytes than the seam's page budget (`wyrd_traits::SCAN_PAGE_BYTES`): a page cut there is
/// short and carries a cursor, which the one-row read above tells from the end.
async fn seg_step(
    meta: &dyn MetadataStore,
    payload: &RetirePayload,
    entry: u32,
    budget: &Budget,
) -> Result<std::result::Result<(Vec<Vec<u8>>, Option<RetireCursor>), HeldRecords>> {
    let Some(group) = payload.segments() else {
        let detail = "a `seg` cursor on a payload with no segment group".to_owned();
        return Ok(Err((Hold::CursorRefused, detail)));
    };
    let prefix = seg_range_prefix(group);
    let at = |index: u32| seg_key(group, index).map_err(|fault| fault.to_string());
    let take = budget.items(1, at(0).map_or(0, |key| key.len())).max(1);
    let after = match entry.checked_sub(1) {
        None => None,
        Some(index) => match at(index) {
            Ok(key) => Some(key),
            Err(detail) => return Ok(Err((Hold::CursorRefused, detail))),
        },
    };
    let (page, more) =
        checked_page(meta, &prefix, "retire-seg", after.as_deref(), take + 1).await?;
    let mut records = Vec::with_capacity(page.len());
    for (key, _) in page {
        match segment_index(group, &key) {
            Some(index) => records.push((index, key)),
            None => return Ok(Err(stray(&key))),
        }
    }
    let following = if records.len() > take {
        records.pop().map(|(index, _)| index)
    } else if let (Some(_), Some((_, last))) = (&more, records.last()) {
        // The store cut the page short and says more may follow: read one row past it. An empty
        // read is terminal (`scan_page`), so `None` here is the store saying the group ends.
        let (ahead, _) = checked_page(meta, &prefix, "retire-seg", Some(last), 1).await?;
        match ahead.first() {
            None => None,
            Some((key, _)) => match segment_index(group, key) {
                Some(index) => Some(index),
                None => return Ok(Err(stray(key))),
            },
        }
    } else {
        None
    };
    let deletes = records.into_iter().map(|(_, key)| key).collect();
    if let Some(index) = following {
        let cursor = RetireCursor::new(RetireComponent::Seg, index, 0);
        return Ok(Ok((deletes, Some(cursor))));
    }
    if entry > 0 {
        // No record follows the batch. Whether the group is drained is a question about its
        // whole range, which only a read from its start answers.
        let (first, _) = checked_page(meta, &prefix, "retire-seg", None, 1).await?;
        let cursor_key = match at(entry) {
            Ok(key) => key,
            Err(detail) => return Ok(Err((Hold::CursorRefused, detail))),
        };
        if let Some((first, _)) = first.first() {
            if *first < cursor_key {
                let detail = format!(
                    "the cursor is at segment {entry}, past the group's last record, and {} is \
                     still below it",
                    object_name(first)
                );
                return Ok(Err((Hold::SegmentCursorPastRecords, detail)));
            }
        }
    }
    Ok(Ok((deletes, None)))
}

/// The segment index `key` names, if it is one of `group`'s segment keys spelled exactly as
/// [`seg_key`] spells it; `None` for anything else under the group's range.
fn segment_index(group: &SegmentGroup, key: &[u8]) -> Option<u32> {
    let (_, _, index) = metadata::parse_seg_key(key).ok()?;
    let canonical = seg_key(group, index).ok()?;
    (canonical == key).then_some(index)
}

/// The hold for `key`, found under a group's `seg:` range but not one of its segment keys.
fn stray(key: &[u8]) -> HeldRecords {
    let detail = format!("{} is not a segment key of the group", object_name(key));
    (Hold::MalformedSegmentKey, detail)
}

/// Hold the obligation at `key` for `reason`: nothing written, the pass marked blocked, the
/// obligation named on the audit seam.
fn hold(pass: &mut Pass, key: &[u8], reason: Hold, detail: &str) {
    hold_at(pass, key, &Held::of(reason, detail.to_owned()));
}

/// [`hold`], naming beside the obligation the `orphan:` position and the record the hold is about,
/// when it has them (empty when it has not).
fn hold_at(pass: &mut Pass, key: &[u8], held: &Held) {
    pass.held = true;
    let name = |key: &Option<Vec<u8>>| key.as_deref().map(object_name).unwrap_or_default();
    tracing::warn!(monotonic_counter.retirement_obligations_held = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.retirement.audit",
        action = "retire-obligation-held",
        key = %object_name(key),
        hold = held.reason.as_str(),
        detail = %held.detail,
        position = %name(&held.position),
        record = %name(&held.record),
        "the retirement drain held an obligation it cannot act on; it is left byte-identical and \
         the walk goes on to the next — operator signal",
    );
}

/// Count one committed step, the records it deleted and the marks it wrote on the durability seam.
fn emit_step(deleted: usize, marked: usize) {
    tracing::info!(monotonic_counter.retirement_steps_committed = 1_u64);
    tracing::info!(monotonic_counter.retirement_records_deleted = deleted as u64);
    tracing::info!(monotonic_counter.retirement_marks_written = marked as u64);
}

/// Count a marking step that found nothing to do yet, with nothing at fault: a `reclaiming` mark
/// GC is still finishing, or its session's segments still to be drained first ([`marks`]).
fn emit_wait(key: &[u8], reason: &'static str) {
    tracing::info!(monotonic_counter.retirement_steps_waiting = 1_u64);
    tracing::debug!(
        target: "wyrd.custodian.retirement",
        key = %object_name(key),
        wait = reason,
        "the retirement drain left an obligation unchanged this step; it is owed, and the next \
         pass returns to it",
    );
}

/// Name a resume point a walk cannot use: not a key of the range it reads, longer than any key a
/// backend accepts, or a value the store refuses to return. The walk restarts from the head of its
/// range and rewrites it. `record` is the position record that held it — the whole walk's, or the
/// records drain's own.
fn emit_unusable_cursor(record: &str, cursor: &str, len: usize) {
    tracing::warn!(
        target: "wyrd.custodian.retirement.audit",
        action = "unusable-retire-cursor",
        record = %record,
        cursor = %cursor,
        len,
        "the retirement drain could not resume from the persisted ledger position (not a \
         bounded key of the range it walks); restarting from the head and rewriting it — \
         operator signal",
    );
}
