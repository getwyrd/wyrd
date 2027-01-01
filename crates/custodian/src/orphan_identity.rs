//! The **orphan-identity cleanup** and the gate it opens (proposal 0016 decision 4, its keyed
//! protection and migration gate, `0016:1228-1282`; X111, `0016:2650`; issue #1083).
//!
//! GC's keyed protection (`crate::gc`, `retirement_draining`) reclaims a marked fragment once the
//! obligation the mark names has drained. That is sound only if every mark names the event that
//! last unreferenced its fragment. A **stale** mark — one older than its fragment's latest
//! unreference, left by a restored image, an older custodian or a move — breaks it: a multipart
//! Complete supersedes a prior generation by installing one `retire:bytes:g:` obligation and
//! writes no mark of its own, so a stale mark on a fragment of that prior is judged by its old
//! stamp and the fragment is reclaimed inside the grace a reader of the prior relies on.
//!
//! So until a one-time cleanup has proved that every mark names its fragment's last unreference,
//! and recorded that proof durably ([`MARKER_KEY`]), GC treats every mark as protecting
//! ([`gate_open`]). This module is that cleanup.
//!
//! # The gate
//!
//! GC reclaims a marked fragment only while a **valid** marker is observed, and only from **one
//! grace window after the instant the marker's lap certified**: `now >= certified_at + grace`.
//! Before that, `Stamped` and `reclaiming` marks are held exactly as with no marker. The delay
//! covers a supersede the lap itself saw: a `reclaiming` mark that only a pending obligation still
//! names is left by the lap (rule (b) below), GC finishes such a mark with no grace of its own
//! (`gc.rs`, the resume arm), and a reader of the generation that supersede retired is owed one
//! grace from it. The lap saw the obligation, so the supersede happened before the lap certified,
//! and one grace from certification covers it.
//!
//! A marker is **valid** while it decodes exactly and names the restore-fence generation still
//! current ([`MPUFENCE_KEY`]; an absent record is a value too). Every post-restore pass opens a new
//! generation as its first write (`crate::restore`, `open_generation`), so a marker a restored
//! image brings back is invalid, and marked reclamation stops again until the cleanup has walked
//! the restored ledger and one more grace window has passed.
//!
//! A valid marker whose certification instant is ahead of the loop clock by more than the
//! clock-skew budget (`crate::gc::DELTA_CLOCK_MILLIS`) — the clock ran ahead when the lap
//! certified and was set back since — would hold the gate shut for as long as the clock had
//! jumped. The cleanup names it on the audit seam and walks the ledger again; the lap that
//! certifies replaces it, and the gate opens one grace window from that certification.
//!
//! # One pass of the lap
//!
//! A **lap** walks the `orphan:` ledger from its head to its end in **windows** of at most
//! [`ORPHAN_WINDOW`] marks, read in pages from the stored position. Each pass judges **one window**
//! against **one reading of every reference class taken in that same pass**, read after the window
//! and each read whole, in pages, before the next begins — source before destination, GC's own
//! order (`crate::gc::reconcile`, `0016:782-800`):
//!
//! 1. the staged class: every session under `mpu:`, its owned `sidx:` entries then its `part:`
//!    records, as `crate::gc::staged_fragments` reads them;
//! 2. the committed maps: every `inode:` record, in pages, each committed root resolved through the
//!    shared resolver ([`metadata::resolve_chunk_map`]), whose segment checks are never re-made
//!    here;
//! 3. the pending `retire:bytes:` obligations, each resolved to the positions it names.
//!
//! Each move a reference makes runs along that order — a part commit from `sidx:` to `part:`,
//! publication from staged to committed, a supersede or unlink from committed to pending in one
//! batch — so a reference that moves while the pass reads is seen in at least one class. As it
//! reads, the pass keeps only the evidence for the window's positions, and only what decides each
//! one's verdict ([`Evidence`]): memory O(window), whatever the namespace's size. Nothing of a class
//! reading crosses a pass. Between passes the lap keeps only its position (the last mark judged),
//! the restore-fence generation it began under, its own incarnation, and whether it is still
//! clean ([`LAP_KEY`]). The indexes a pass reaches the window's positions through hold at most a
//! constant number of entries per window position, and nothing of an obligation's segment group
//! outlives its read, so a pass's memory is O(window) whatever the retirement backlog or the
//! staged class holds.
//!
//! # The per-mark rules
//!
//! When classes overlap the verdict is the most conservative any of them gives: **block > leave >
//! drop**. A drop needs every class that names the position to allow it.
//!
//! - an undecodable mark, or one the store refuses to return ⇒ leave, never acted on (ADR-0045
//!   decision 3);
//! - (b) a `reclaiming` mark ⇒ leave (no writer replaces one, `metadata.rs:154-169`): **block** when
//!   the committed or the staged class, or a whole-chunk namer, names the position; otherwise GC
//!   finishes it once the gate opens;
//! - a structured mark whose own `retire:bytes:` obligation is present ⇒ leave: **block** when the
//!   committed class, the staged class or another obligation also names the position. The staged
//!   records its own payload owes are not "the staged class": the session's residue through
//!   `{session}`, and part `n` through `{parts}` holding `n` or `all`. Every other staged record,
//!   of the same upload or not, still blocks;
//! - any other mark (legacy, or structured with its obligation gone): named by a committed map or a
//!   pending obligation through a trusted placement ⇒ **drop**; named by any staged record or by
//!   any whole-chunk namer (an untrusted placement) ⇒ **block**, whatever else names it; named by
//!   nothing ⇒ leave (it is GC's ordinary input).
//!
//! **An ended upload's part records are its teardown's namers, not the staged class.** A `part:`
//! record that a present `retire:bytes:` obligation owes by its payload — `{parts}` holding its
//! number, or `all`, under its own upload's token — is judged as a namer of that obligation,
//! through the record's own placement: a legacy or other-event mark there is **dropped** under
//! the record's and the obligation's exact bytes, and a placement that cannot be trusted names the
//! chunk whole and **blocks**. A `reclaiming` mark still blocks under it (rule (b)), and a mark of
//! that teardown's own event is left, as before. Only a session's end installs such an obligation,
//! in the batch that ends the session — an Abort's, the reaper's or the restore fence's
//! `{session, all}`, and a Complete's `{parts}` for the parts it left unnamed — so the record is
//! never a published one; a published part's record is owed by a `retire:records:` obligation,
//! which this reading does not read, and stays in the staged class. Its only remover is that
//! obligation's marking drain, which marks every position the record names, re-stamping a mark of
//! any other event, in a commit before the one that deletes the record
//! (`crate::retirement::marks`); until then GC's staged class holds the fragment whatever its mark.
//! So the drop loses nothing: the position is never without the record or the drain's fresh mark.
//! It matters under a reaper refusal, which pauses that marking drain: kept in the staged class,
//! such a record would block every lap for as long as the refusal lasted. The record is read with
//! the staged class, first, and reclassified when the obligation reading, third, meets its
//! obligation. The obligation exists before its record goes and is deleted only after its last
//! record, so a reading that misses it leaves the record staged, which blocks.
//!
//! An **`Open`** upload's part record is owed by no obligation and stays in the staged class. No
//! in-tree writer leaves a mark under one: the staged re-place rebuilds a fragment in place under
//! no mark, and pre-marks only a new position, which the part record does not name until the
//! adoption that consumes the pre-mark (`crate::reconstruction::staged`, #1175). A mark there is a
//! restored image's or a pre-0016 custodian's, and the block names the record for a human.
//!
//! This cleanup never re-stamps a mark: no identity it could carry is sure to be the event that
//! next unreferences its fragment. (GC does replace a legacy mark nothing names with its own
//! observed mark, `crate::gc`, #1100. That mark carries GC's reserved event, which spells no
//! retirement token, so the rules here read it as "any other mark", exactly as they read the
//! legacy mark it replaced: dropped where a committed map or an obligation names its position,
//! left where nothing does.) **Every drop is conditional**: its batch requires the mark's exact
//! bytes, the exact bytes of every record the verdict read (the inode, the `seg:` record of the
//! root that named the position as the resolver read it, the obligation and the `seg:` record of
//! its group), and the lap record as the pass read it. An unlink or supersede deletes or replaces
//! the inode in the batch that puts its mark or installs its obligation (`metadata::unlink`), so a
//! drop and an unreference cannot both commit on the same reading.
//!
//! A dropped mark leaves its fragment unmarked until the drain marks it, as its unmarked siblings of
//! the same retired generation are. GC's expired-lease arm (`crate::gc`,
//! `ExpiredPendingPolicy::Reclaim`, opt-in through `--gc-expired-pending`) reclaims nothing while a
//! `retire:bytes:` obligation is present, so an expired `pending:` entry on its chunk does not
//! reach it before the drain's mark and grace.
//!
//! deferred: #660 — seeded Tier-0 DST of this module's drops and certification; the races are
//! driven deterministically, at each read and commit boundary, by
//! `tests/orphan_identity_cleanup.rs` and the unit tests here.
//!
//! # What the certification rests on
//!
//! The marker proves once that no stale mark sits on a position anything names, and nothing
//! re-checks it: once it is valid a pass reads two keys and walks nothing. It stays true only while
//! **no writer leaves a mark on a position a placement still names** — except a teardown's own
//! mark, written in a commit before the one that deletes the record it owes, which is the event
//! that unreferences the position. Every in-tree mark writer keeps that rule:
//!
//! - an unlink or supersede whose whole batch fits one batch's budget marks each position in the
//!   batch that stops naming it (`wyrd_core::metadata::unlink`, and
//!   `commit_chunk_map_superseding_leased`, the supersede a production overwrite runs,
//!   `wyrd_core::write::commit_overwrite`; `commit_chunk_map_superseding`, its unleased form,
//!   keeps the same rule and has only test callers);
//!   one past it, or over a segmented map, writes no mark: it installs the generation's
//!   `retire:bytes:g:` obligation, and only while this module's marker is valid
//!   (`crates/core/src/metadata/retirement.rs`);
//! - a multipart Complete's supersede writes no mark at all: it installs the generation's
//!   `retire:bytes:g:` obligation (`crates/core/src/multipart/complete.rs`, `FlipPlan::flip`);
//! - the marking drain marks under its own obligation's token before the commit that deletes the
//!   record (`crate::retirement::marks`, `crates/custodian/src/retirement/marks.rs:34-62`), and the
//!   session leg's walk of a fenced session's owned `sidx:` entries the same way
//!   (`crate::retirement::sessions`);
//! - a committed move pre-marks only a destination the placement does not name, and deletes the
//!   mark at one it does — a fragment rebuilt in place (`crate::premark`,
//!   `crates/custodian/src/premark.rs:37-60`, `:564-579`); the staged re-place keeps the same rule
//!   against its part record (`crates/custodian/src/reconstruction/staged.rs:576-594`, #1175);
//! - a vacated position is marked in the adoption that stops naming it
//!   (`crates/custodian/src/premark.rs:636-696`,
//!   `crates/custodian/src/reconstruction/staged.rs:664-694`) — or, when nobody could read the mark
//!   there, in a commit after it that requires the settlement record that adoption wrote, which
//!   every pre-mark of the position deletes before a placement can name it again
//!   (`crate::vacated`): the mover's own, which also requires the placement record not to name the
//!   position (`crates/custodian/src/premark.rs:750-806`), or a GC pass's, over a position its own
//!   reading of the placements and the staged records found unnamed
//!   (`crates/custodian/src/vacated.rs:439-548`). A custodian older than that record does not delete
//!   it, so beside one a GC pass could mark a position a placement names: none may run on a store
//!   that may hold such a record (`crate::vacated`). The settlement record the marking drain leaves
//!   where it cannot read a mark is settled by that same GC pass, under the same reading;
//! - GC moves a mark to `reclaiming` only on a position its own reading found unnamed
//!   (`crate::gc`, `record_intents`, `crates/custodian/src/gc.rs:1069` onward), and writes its
//!   observed mark (#1100) only over a mark that already stood at such a position, under that
//!   mark's exact bytes: a mover that has taken the position since replaced the mark with its
//!   pre-mark first, and the observed mark's commit loses to it;
//! - `crate::gc::mark_orphaned` is a public blind put of a mark at whatever position it is handed,
//!   and checks no placement. It has no production caller: only tests seed marks with it. A
//!   production caller would have to keep the rule itself.
//!
//! One exception is an inconsistent record, already flagged for a human: a chunk two staged parts
//! name (`aliased-staged-record`, `crates/custodian/src/reconstruction/staged.rs:156-162`) is
//! re-placed at its first site only, so a position that move vacates can stay named by the other.
//! The marks the lap exists for — a restored image's, and those of an older custodian that ran
//! before this one — are handled by its own walk: a restore starts a new lap. **An older custodian
//! that runs after the marker is the case nothing here covers** (#1182): a rollback, or a leader
//! one release older, can leave a mark on a named position, opens no fence generation, and so
//! leaves the marker valid; no lap starts, and GC can reclaim inside a superseded generation's
//! grace. Two things outside this module stand against it, and the certification depends on both,
//! as it depends on the post-restore pass running after a restore:
//!
//! - the rule there already is: until the first production release, no custodian older than the
//!   settlement record (`vacated:`, #1311) may run on a store once one may exist
//!   (`docs/design/architecture/08-crosscutting-concepts.md`, section 8.7;
//!   `crates/custodian/src/vacated.rs:43-49`);
//! - an operator step for when one ran all the same: the post-restore pass, run once more with the
//!   writers stopped, opens a new fence generation, which makes the marker invalid and starts a
//!   lap (`docs/design/architecture/m4-first-deployment-blueprint.md`, "After a custodian
//!   rollback, or an older release leading"). No command deletes the marker itself.
//!
//! A writer added later that leaves a mark on a named
//! position breaks the certification silently: `tests/orphan_identity_cleanup.rs` (V1) drives the
//! writer that once did, the staged in-place rebuild, through a lost adoption after the marker.
//!
//! # Completion
//!
//! The marker is written only by a lap that covered the whole ledger from its head, judged every
//! mark against a complete reference set (no unreadable record, GC's own refusal), blocked on
//! nothing, and saw every drop it attempted settle (committed, or re-read and found moot). Any other
//! lap ends with its blocks named on the audit seam, and the next lap starts again from the head.
//!
//! A lap **begins by writing its record** ([`LAP_KEY`]), before it judges anything, and every drop,
//! lap-state and marker commit of the lap requires that record's exact bytes, and the latter two
//! the fence record's as read. A concurrent pass that moved the lap, or a restore landing in
//! between, makes the pass write nothing. The one record a pass cannot require is one the store
//! refuses to return, as an oversized lap record or marker: the begin, or the marker's write,
//! leaves out that key's precondition and replaces the record all the same ([`require_as_read`]).
//! That loses nothing the promise above rests on. The begin precedes every read the pass judges
//! from, so nothing judged is older than it; every commit after it still requires this lap's own
//! bytes and the fence as read, and of any two passes that replaced one refused lap record only
//! the later has its bytes there. So whatever lands in between costs at most one more lap. The
//! fence alone would not do: restoring the same backup twice writes the same fence bytes both
//! times. The lap record does: it names a generation no image can hold a lap record for, and the
//! second restore removes it.
//!
//! Nor is the record's absence, or anything a later pass could write again, what those commits
//! rest on. Each lap's record carries an **incarnation** drawn when the lap begins
//! ([`incarnation`]) from neither the store nor the clock — the two things a restore of the same
//! backup and a repeated clock reading reproduce. So a lap begun after that restore, in the same
//! millisecond and under the same fence bytes as the lap of a pass still in flight, writes other
//! bytes, and the pass in flight commits nothing into it: no drop, no position, no marker.
//!
//! # The bound
//!
//! - **Passes per clean lap**: at most `⌈L / (W − a)⌉ + 1` for a ledger of `L` marks, a window of
//!   `W` ([`ORPHAN_WINDOW`]) and `a < W` marks added ahead of the position per pass. Each pass judges
//!   `W` entries; the one more is the pass that finds the end of a ledger whose last window was
//!   exactly full. Nothing in it is the namespace's size.
//! - **Reads per pass**: three keyed reads (fence, marker, lap record) and one reading of the loop
//!   clock; at most `W` ledger entries;
//!   every staged record, `inode:` record and `retire:bytes:` obligation once, plus each segmented
//!   root's `seg:` range and its one re-read of the root (the resolver's), and each segmented
//!   generation obligation's `seg:` range; plus one keyed read for each drop that loses its commit.
//!   Linear in the store's reference records plus `W`, never the namespace times the ledger.
//! - **Writes per pass**: one commit to begin a lap (its first pass only), the drops' batches, and
//!   one lap-state or marker commit.
//! - Once the marker is valid, a pass reads the fence record and the marker and does nothing else.
//!
//! Dependency boundary (ADR-0010): the `traits` / `core` seams plus `tracing`, as every loop here.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use wyrd_core::metadata::identity_marker::{canonical, fence_text, fields, parse_fence};
use wyrd_core::metadata::{
    self, decode_orphan_mark, orphan_key, parse_orphan_key, seg_key, seg_range_prefix, value_at,
    ChunkMapError, ChunkRef, InodeRecord, InodeState, OrphanMark, SegmentGroup, SegmentRecord,
    StoredValue, ORPHAN_PREFIX,
};
use wyrd_core::multipart::{
    decode_fence_generation, decode_owned_entry, decode_part_record, decode_retire_obligation,
    parse_mpu_key, parse_part_key, parse_retire_key, parse_sidx_key, part_range, sidx_range,
    PartScope, RetirePayload, RetireToken, RetiredMap, UploadId, MAX_BATCH_BYTES, MAX_BATCH_OPS,
    MPUFENCE_KEY, MPU_PREFIX, RETIRE_BYTES_PREFIX,
};
use wyrd_testkit::Clock;
use wyrd_traits::{
    BoxError, ChunkId, CommitOutcome, DServerId, FragmentId, MetadataStore, Result, ScanPage,
    ValueCeilingExceeded, WriteBatch,
};

use crate::gc::{
    checked_page, object_name, position_name, staged_page, staged_placement, DELTA_CLOCK_MILLIS,
    ORPHAN_WINDOW,
};
use crate::reconciliation::Reconciled;
use crate::reconstruction::ReconstructionContext;

/// The **completion marker** ([`MARKER_KEY`], a [`Marker`]): written once, by the pass whose lap
/// certified, and read by every GC pass ([`gate_open`]), every cleanup pass, and every
/// `metadata::unlink` or superseding commit whose removed map would not fit one batch inline:
/// those route the map through one retirement obligation only while the marker is valid. The
/// record's key and codec live in `wyrd_core::metadata` for those writers, and are this module's
/// re-export; [`reconcile`] is still the only writer of the record.
pub use wyrd_core::metadata::{Marker, MARKER_KEY};

/// The **lap record**: the one thing a lap keeps between passes — its position, the fence
/// generation it began under, its incarnation, and whether it is still clean ([`Lap`]). Absent
/// means no lap is under way: the next pass begins one by writing it, before it judges anything.
///
/// Written and deleted only by [`reconcile`]: written at the head by the pass that begins a lap,
/// rewritten by every pass that ends inside the ledger, deleted by the pass that ends a lap
/// (certified or not). Every write is conditioned on the bytes the pass read, so two passes never
/// both move it — but for a value the store refuses to return, which the pass that begins the next
/// lap replaces without that condition ([`require_as_read`]). Under `custodian:`, beside
/// [`MARKER_KEY`], so no reference-set scan or ledger walk reads it. A value that does not decode
/// exactly, that the store refuses to return, or that names another generation, restarts the lap
/// from the head: it is a position, never evidence.
pub const LAP_KEY: &[u8] = b"custodian:orphan-identity-lap";

/// The most staged records whose identity one marked position keeps ([`Evidence::staged`]).
///
/// Two: an owned `sidx:` entry and the `part:` record its part commit moves it to are every record
/// one upload writes for a chunk. A position named by more keeps the first two and the key of the
/// next, which is never exempt from a block — so the evidence one position keeps is bounded
/// whatever a damaged store holds, and a position past the bound is judged conservatively.
const STAGED_NAMERS: usize = 2;

/// The most `inode:` records one page of the committed reading holds: the staged walk's page
/// (`crate::gc`, `STAGED_PAGE`) and its derivation, 512 values of at most `MAX_VALUE_BYTES`.
const COMMITTED_PAGE: usize = 512;

/// The most `retire:bytes:` obligations one page of the obligation reading holds: the retirement
/// drain's own ledger page (`crate::retirement::LEDGER_PAGE`), since an obligation value may run to
/// the value ceiling.
const OBLIGATION_PAGE: usize = crate::retirement::LEDGER_PAGE;

/// The most `seg:` records one page of a segmented generation obligation's group holds: the shared
/// resolver's own page ([`metadata::SEGMENT_PAGE_LIMIT`]).
const SEGMENT_PAGE: usize = metadata::SEGMENT_PAGE_LIMIT;

/// The most records one pass **names** on the audit seam. Every one is counted
/// ([`Diagnostics`]); past this many a pass names no more, and says how many it left unnamed, so a
/// store with thousands of damaged records costs a pass a bounded audit trail, not one line each.
/// It bounds the names only: the counters carry every record met, named or not.
pub const NAMED_PER_PASS: usize = 16;

// ───────────────────────────── the records ─────────────────────────────

/// The value under [`LAP_KEY`]: the fence generation the lap began under, its incarnation,
/// whether it is still clean, and the last mark it judged — stored as the position that mark
/// names, so a stored position is always one [`orphan_key`] spells — or `head` before its first
/// window.
///
/// Stored as `fence=<generation|none> lap=<incarnation> clean=<yes|no>
/// after=<head|dserver:chunk:index>`, decimals canonical and the incarnation exactly 16 lowercase
/// hex digits, decoded exactly as [`Marker`] is. Only a
/// canonical position is one the walk could have judged: anything else under `orphan:` —
/// `orphan:~`, `orphan:\xff`, a truncated or over-long key — sorts wherever its bytes put it, and
/// resuming after one could pass over every mark between the head and it. So such a value
/// restarts the lap, as GC's own cursor rule refuses an unusable cursor (`crate::gc`,
/// `is_resumable_cursor`). A lap at the head is clean, so `clean=no after=head` is a state the
/// walk cannot be in, and no lap record either. A canonical position past the real marks is not
/// detectable by its spelling and is trusted (module doc).
///
/// **Why a lap writes this record before it judges anything.** Every drop, lap-state and marker
/// commit of the lap requires these exact bytes. A restored image cannot carry them: a lap record
/// in an image names a fence generation no newer than the image's own fence, and the post-restore
/// pass opens a newer one before anything else (`crate::restore`, `open_generation`). The fence
/// record alone does not tell two restores apart — restoring the same backup twice writes the same
/// fence bytes both times — but the lap record does: the second restore removes it, so a pass in
/// flight across it commits nothing.
///
/// **Why a lap has an incarnation.** The record's absence is not enough either: the next pass
/// begins a lap again, and a record spelled from the generation and the clock alone would then be
/// byte-identical to the one the pass in flight requires whenever the clock reads the same
/// millisecond — its drops, its position and its marker would land in a lap that judged none of
/// what the restore brought back. So each lap carries an incarnation ([`incarnation`]) that
/// neither the store nor the clock determines. It tells any two laps apart, of one generation or
/// not, and a pass of an earlier lap can commit nothing into a later one. Within one lap the
/// record never returns to bytes it held before either — its position only moves forward, and
/// `clean` only from `yes` to `no` — so the bytes a pass requires name one lap at one position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Lap {
    fence_generation: Option<u64>,
    incarnation: u64,
    clean: bool,
    after: Option<Position>,
}

impl Lap {
    /// A lap beginning at the head under `fence_generation`, clean, told from every other lap by
    /// `incarnation`.
    fn begin(fence_generation: Option<u64>, incarnation: u64) -> Self {
        Self {
            fence_generation,
            incarnation,
            clean: true,
            after: None,
        }
    }

    /// The stored bytes.
    fn encode(&self) -> Vec<u8> {
        let after = match self.after {
            None => "head".to_owned(),
            Some((dserver, frag)) => format!("{dserver}:{}:{}", frag.chunk, frag.index),
        };
        format!(
            "fence={} lap={:016x} clean={} after={after}",
            fence_text(self.fence_generation),
            self.incarnation,
            if self.clean { "yes" } else { "no" },
        )
        .into_bytes()
    }

    /// Decode stored bytes, exactly: `None` for anything [`Self::encode`] would not write, which
    /// includes a generation of 0, an incarnation that is not 16 lowercase hex digits, a position
    /// with a field missing, added or non-canonical, and a lap at the head that is not clean.
    fn decode(value: &[u8]) -> Option<Self> {
        let [fence, incarnation, clean, after] = fields(value, ["fence", "lap", "clean", "after"])?;
        let clean = match clean {
            "yes" => true,
            "no" => false,
            _ => return None,
        };
        let after = if after == "head" {
            if !clean {
                return None;
            }
            None
        } else {
            let mut position = after.split(':');
            let dserver: DServerId = canonical(position.next()?)?;
            let chunk: ChunkId = canonical(position.next()?)?;
            let index: u16 = canonical(position.next()?)?;
            if position.next().is_some() {
                return None;
            }
            Some((dserver, FragmentId { chunk, index }))
        };
        let lap = Self {
            fence_generation: parse_fence(fence)?,
            incarnation: parse_incarnation(incarnation)?,
            clean,
            after,
        };
        (lap.encode() == value).then_some(lap)
    }
}

/// A fresh **lap incarnation**: what tells one lap's record from every other lap's, drawn when
/// the lap begins.
///
/// It is deliberately a function of nothing a lap shares with another: not the fence generation
/// (restoring one backup twice opens the same generation both times), not the loop clock (two laps
/// can begin in one millisecond, and a clock can be set back to a reading it gave before), and not
/// a counter in the store (a restore puts every record back as the image held it). A pass still
/// in flight when its lap is replaced therefore finds other bytes under [`LAP_KEY`] and commits
/// nothing ([`Lap`]).
///
/// The draw is std's per-thread hash keys through a fresh [`RandomState`], as a move's pre-mark
/// nonce is drawn (`crate::premark`, `move_event`): seeded from the OS once per thread and
/// advanced by every `RandomState` made on it, so no two laps begun in one process draw the same
/// keys, two processes draw independent ones, and a 64-bit hash under distinct keys repeats with
/// negligible chance. No new crate, and no field on the step's context. Under the deterministic
/// simulator (`madsim`) those keys are drawn from the run's seed, so a seed still replays to the
/// same run. Not a security boundary: the incarnation only has to differ between laps.
fn incarnation() -> u64 {
    RandomState::new().build_hasher().finish()
}

/// A stored lap incarnation: exactly the 16 lowercase hex digits [`Lap::encode`] writes — so no
/// sign, no prefix and no other width reaches the radix parse.
fn parse_incarnation(text: &str) -> Option<u64> {
    let spelled = text.len() == 16
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if spelled {
        u64::from_str_radix(text, 16).ok()
    } else {
        None
    }
}

/// The restore-fence record as one read found it: its value, which a lap-state or marker write is
/// conditioned on, and the generation it names — or why it names none, as one the store refuses to
/// return does.
struct Fence {
    value: Option<StoredValue>,
    generation: std::result::Result<Option<u64>, String>,
}

impl Fence {
    async fn read(meta: &dyn MetadataStore) -> Result<Self> {
        let value = value_at(meta, MPUFENCE_KEY).await?;
        let generation = match &value {
            None => Ok(None),
            Some(value) => value
                .decoded(decode_fence_generation)
                .map(|fence| Some(fence.generation())),
        };
        Ok(Self { value, generation })
    }
}

/// Add a precondition that `key` still holds `read` — the bytes, or the absence, a pass read.
///
/// A value the store refused gave no bytes to require, so it adds none. Only the lap record and the
/// marker reach here refused (a fence that cannot be read runs no lap), and neither is evidence:
/// each is only replaced, by a batch that requires the fence as read, and past the begin this lap's
/// own record too (module doc, *Completion*).
fn require_as_read(batch: WriteBatch, key: &[u8], read: Option<&StoredValue>) -> WriteBatch {
    match read {
        Some(StoredValue::Read(bytes)) => batch.require(key.to_vec(), bytes.clone()),
        Some(StoredValue::Refused(_)) => batch,
        None => batch.require_absent(key.to_vec()),
    }
}

// ─────────────────────────────── the gate ───────────────────────────────

/// **The gate GC reads once per pass**: whether a marked fragment may be judged by its mark at
/// `now_millis`, under a GC grace of `grace_window_millis`.
///
/// Open only while the marker decodes exactly, names the restore-fence generation the fence record
/// holds now, and certified at least one grace window ago. Anything else — no marker, a marker
/// that does not decode, a fence record that does not decode, either of them refused by the store,
/// another generation, a certification younger than one grace — is closed, and GC then holds every
/// `Stamped` and `reclaiming` mark. A certification ahead of the clock (the clock was set back
/// since) reads as younger than one grace here, which is the safe side; the cleanup, not this gate,
/// walks the ledger again to replace it ([`run`]).
///
/// One clock (ADR-0009): the certification instant is the loop clock's, read by the certifying
/// cleanup step (`crate::reconcile_step` hands both the same source), and `now_millis` is the GC
/// pass's reading of that clock. Two keyed reads, the marker's first: with no marker the fence
/// record is not read.
pub(crate) async fn gate_open(
    meta: &dyn MetadataStore,
    now_millis: u64,
    grace_window_millis: u64,
) -> Result<bool> {
    let marker = value_at(meta, MARKER_KEY).await?;
    let Some(marker) = decode_marker(marker.as_ref()) else {
        return Ok(false);
    };
    let fence = Fence::read(meta).await?;
    let current =
        matches!(fence.generation, Ok(generation) if generation == marker.fence_generation());
    Ok(current
        && now_millis
            >= marker
                .certified_at_millis()
                .saturating_add(grace_window_millis))
}

/// The marker a read of [`MARKER_KEY`] found: none for a value that does not decode exactly, or
/// that the store refuses to return.
fn decode_marker(read: Option<&StoredValue>) -> Option<Marker> {
    let bytes = read.and_then(StoredValue::read)?;
    Marker::decode(bytes)
}

// ─────────────────────────────── one pass ───────────────────────────────

/// One cleanup pass, the leg [`crate::reconcile_step`] runs on the reconstruction input after the
/// retirement leg — or, when the reaper refused, after the records drain alone — whatever the
/// reaper answered. Its outcome:
///
/// - [`Reconciled::Satisfied`] once the marker is valid (two reads, nothing else);
/// - [`Reconciled::Changed`] when this pass certified, or dropped marks;
/// - [`Reconciled::Blocked`] when the lap is not clean: a block, an unreadable record or an unsettled
///   drop this pass or earlier in the lap, or a fence record that does not decode — each named on
///   the audit seam;
/// - [`Reconciled::Partial`] otherwise: the lap is under way.
///
/// A store fault ends the pass with its error, having committed whatever drops it had committed;
/// the lap record is not moved, so the next pass judges the same window again.
pub(crate) async fn reconcile(
    ctx: &ReconstructionContext<'_>,
    now_millis: u64,
) -> Result<Reconciled> {
    Ok(run(ctx.meta, ctx.clock, now_millis, ORPHAN_WINDOW)
        .await?
        .outcome)
}

/// What one pass did — the outcome [`reconcile`] answers, and what the unit tests read.
#[derive(Debug)]
pub(crate) struct Pass {
    pub outcome: Reconciled,
    /// Whether this pass wrote the marker.
    pub certified: bool,
    /// Whether the lap record this pass read was refused and the lap restarted from the head.
    pub restarted: bool,
    /// Marks this pass dropped (commits landed).
    pub dropped: usize,
    /// Drops that lost their commit and were found moot on a fresh read.
    pub moot: usize,
    /// Drops that lost their commit with the mark still as read.
    pub unsettled: usize,
    /// Whether this pass's lap-state or marker write lost its precondition and wrote nothing.
    pub lap_lost: bool,
    /// Every block, unreadable record and malformed key this pass met, counted and named.
    pub diagnostics: Diagnostics,
}

impl Pass {
    fn new(restarted: bool) -> Self {
        Self {
            outcome: Reconciled::Partial,
            certified: false,
            restarted,
            dropped: 0,
            moot: 0,
            unsettled: 0,
            lap_lost: false,
            diagnostics: Diagnostics::default(),
        }
    }
}

/// One pass with a window of at most `window` marks. Production passes [`ORPHAN_WINDOW`]; the unit
/// tests drive the same function with smaller windows.
pub(crate) async fn run(
    meta: &dyn MetadataStore,
    clock: &(dyn Clock + Sync),
    now_millis: u64,
    window: usize,
) -> Result<Pass> {
    let fence = Fence::read(meta).await?;
    let generation = match &fence.generation {
        Ok(generation) => *generation,
        Err(fault) => {
            // No generation to run a lap under, and none a marker could name: a human repairs the
            // fence record (the post-restore pass refuses it too, `crate::restore`).
            let mut pass = Pass::new(false);
            pass.diagnostics
                .note(Cause::UnreadableRecord, MPUFENCE_KEY, fault);
            pass.outcome = Reconciled::Blocked;
            pass.diagnostics.finish();
            return Ok(pass);
        }
    };
    let marker = value_at(meta, MARKER_KEY).await?;
    if let Some(valid) =
        decode_marker(marker.as_ref()).filter(|marker| marker.fence_generation() == generation)
    {
        let reading = now_millis.max(clock.now_millis());
        if !ahead_of(valid.certified_at_millis(), reading) {
            let mut pass = Pass::new(false);
            pass.outcome = Reconciled::Satisfied;
            return Ok(pass);
        }
        // A certification instant no clock within the skew budget of this one could have read by
        // now: the loop clock ran ahead when the lap certified and has been set back since. The
        // gate stays closed until that instant plus one grace window, so marked reclamation would
        // stop for as long as the clock had jumped. Walk again: a lap that certifies replaces the
        // marker (its commit requires these bytes), and the gate opens one grace window from then.
        // The marker stays valid meanwhile; only its instant is ahead.
        emit_marker_ahead(valid.certified_at_millis(), reading);
    }
    let stored = value_at(meta, LAP_KEY).await?;
    let resumed = stored.as_ref().and_then(StoredValue::read);
    let resumed = resumed.and_then(|bytes| {
        Lap::decode(bytes)
            .filter(|lap| lap.fence_generation == generation)
            .map(|lap| (lap, bytes.clone()))
    });
    // A value that does not decode exactly or that the store refuses to return, or a lap of another
    // generation (a restore landed since it began): restart from the head. The value is a position,
    // never evidence, so this costs a lap and nothing else.
    let restarted = stored.is_some() && resumed.is_none();
    let (lap, lap_bytes) = match resumed {
        Some(resumed) => resumed,
        None => {
            if let Some(unusable) = &stored {
                emit_lap_restarted(&position_name(unusable).0);
            }
            // Begin the lap by writing its record, before anything is judged: every later commit
            // of the lap requires these bytes, which no restored image carries and no other lap
            // writes — the incarnation is this lap's alone, whatever the clock reads (`Lap`). The
            // write requires the fence, the marker and the lap record as read, so a restore, a
            // certification or another pass's begin since this pass's reads makes it write nothing.
            // A marker or lap record the store refused has no bytes to require: what lands at that
            // key meanwhile is replaced here, before anything is judged, and costs a lap at most.
            let begun = Lap::begin(generation, incarnation());
            let bytes = Bytes::from(begun.encode());
            let batch = require_as_read(WriteBatch::new(), MPUFENCE_KEY, fence.value.as_ref());
            let batch = require_as_read(batch, MARKER_KEY, marker.as_ref());
            let batch = require_as_read(batch, LAP_KEY, stored.as_ref())
                .put(LAP_KEY.to_vec(), bytes.clone());
            if meta.commit(batch).await? != CommitOutcome::Committed {
                let mut pass = Pass::new(restarted);
                pass.lap_lost = true;
                emit_pass(&pass, false);
                return Ok(pass);
            }
            (begun, bytes)
        }
    };
    let mut pass = Pass::new(restarted);

    let mut reading = Reading::default();
    let walked = reading
        .read_window(meta, lap.after, window, &mut pass.diagnostics)
        .await?;
    reading.read_staged(meta, &mut pass.diagnostics).await?;
    reading.read_committed(meta, &mut pass.diagnostics).await?;
    reading
        .read_obligations(meta, &mut pass.diagnostics)
        .await?;

    let mut drops = Vec::new();
    let mut blocked = false;
    for (position, judged) in reading.marks_in_position_order() {
        // Never acted on: a mark that does not decode, or that the store refused to return.
        let Some((value, _)) = &judged.mark else {
            continue;
        };
        match judged.verdict() {
            Verdict::Leave => {}
            Verdict::Block(cause, record) => {
                blocked = true;
                pass.diagnostics.note_mark(cause, position, &record);
            }
            Verdict::Drop(guard) => drops.push(Drop {
                position,
                key: judged.key.clone(),
                value: value.clone(),
                guard,
            }),
        }
    }
    // A drop needs every class that names its position to allow it, and a reading that met an
    // unreadable record cannot say what that record names: GC's own refusal (`crate::gc`), carried
    // over. Such a pass drops nothing; its lap is not clean anyway.
    if !reading.incomplete {
        commit_drops(meta, drops, &lap_bytes, &mut pass).await?;
    }

    let clean = lap.clean
        && !blocked
        && !reading.incomplete
        && pass.unsettled == 0
        && (walked.at_end || walked.last.is_some());
    // Every lap-state and marker write requires the fence record as this pass read it and the lap
    // record as this pass read or began it: a restore that opened a generation or removed the lap
    // record, or a concurrent pass that moved the lap, since this pass's first reads makes the
    // write lose, and the pass writes nothing.
    let guarded = || {
        require_as_read(WriteBatch::new(), MPUFENCE_KEY, fence.value.as_ref())
            .require(LAP_KEY.to_vec(), lap_bytes.clone())
    };
    let batch = match (&walked.last, walked.at_end, clean) {
        (_, true, true) => {
            // The clock is read here, after every class reading: the certification instant is
            // never earlier than any record the lap judged by.
            let certified_at = now_millis.max(clock.now_millis());
            let marker_value = Marker::new(generation, certified_at)
                .expect("a decoded fence generation is never 0");
            let batch = require_as_read(guarded(), MARKER_KEY, marker.as_ref())
                .put(MARKER_KEY.to_vec(), marker_value.encode())
                .delete(LAP_KEY.to_vec());
            if meta.commit(batch).await? == CommitOutcome::Committed {
                pass.certified = true;
                emit_certified(generation, certified_at);
            } else {
                pass.lap_lost = true;
            }
            None
        }
        // A lap that ends unclean — at the ledger's end, or on a window that left it no position
        // to resume from — starts again at the head.
        (_, true, false) | (None, false, _) => Some(guarded().delete(LAP_KEY.to_vec())),
        (Some(after), false, _) => {
            let next = Lap {
                clean,
                after: Some(*after),
                ..lap
            };
            Some(guarded().put(LAP_KEY.to_vec(), next.encode()))
        }
    };
    if let Some(batch) = batch {
        pass.lap_lost = meta.commit(batch).await? != CommitOutcome::Committed;
    }
    pass.diagnostics.finish();
    pass.outcome = if pass.certified || (clean && pass.dropped > 0) {
        Reconciled::Changed
    } else if !clean {
        Reconciled::Blocked
    } else {
        // Under way — or a lap-state write that lost to a concurrent pass or a restore, which
        // wrote nothing.
        Reconciled::Partial
    };
    emit_pass(&pass, walked.at_end);
    Ok(pass)
}

/// Whether the certification instant `stamp` is ahead of the loop clock's reading `now` by more
/// than the clock-skew budget every time-dependent check shares ([`DELTA_CLOCK_MILLIS`]) — the
/// reaper's and the tombstone judgment's own test: no clock within that budget of this one could
/// have read it by now.
const fn ahead_of(stamp: u64, now: u64) -> bool {
    stamp > now.saturating_add(DELTA_CLOCK_MILLIS)
}

/// Where a window ended.
struct Walked {
    /// The position of the last mark the window read under a key [`orphan_key`] spells, if any.
    last: Option<Position>,
    /// Whether the window reached the end of the ledger.
    at_end: bool,
}

// ───────────────────────────── the evidence ─────────────────────────────

/// A marked position: the D server, and the fragment its mark names.
type Position = (DServerId, FragmentId);

/// The records a drop of one mark requires besides the mark itself: one namer's record (the inode,
/// or the obligation) and, when a segment group named the position, the `seg:` record that named
/// it — or, for an ended upload's part record, that record and the teardown obligation that owes
/// it — each with its bytes exactly as this pass read them. At most two, shared by reference.
#[derive(Debug, Clone)]
struct Guard {
    records: Vec<(Vec<u8>, Bytes)>,
}

/// Which staged record names a position, for the own-obligation exemption: the upload, and whether
/// it is the session's residue (an owned `sidx:` entry) or part `n` (a `part:` record) — and what
/// an ended upload's teardown obligation is judged by when it owes the record.
#[derive(Debug, Clone)]
struct StagedNamer {
    upload: UploadId,
    kind: StagedKind,
    key: Vec<u8>,
    /// The record's bytes exactly as this pass read them, when it names the position through a
    /// placement the staged rule trusts ([`staged_placement`]): what a drop requires of a `part:`
    /// record its verdict read, shared by reference with the page that held them. `None` when it
    /// names the position's chunk whole, which licenses no drop.
    trusted: Option<Bytes>,
    /// The present `retire:bytes:` obligation that owes this `part:` record by its payload, with
    /// its bytes as read — set by the obligation reading, never for an owned entry. Such a record
    /// is an ended upload's: that teardown's namer, and no longer the staged class (module doc).
    owed_by: Option<(Vec<u8>, Bytes)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StagedKind {
    Residue,
    Part(u32),
}

/// What one pass keeps about one marked position: only what decides its verdict, so the evidence
/// is bounded whatever names the position and however often (P2). Each field keeps the first
/// record that set it; a later record of the same kind changes no verdict.
#[derive(Debug, Default)]
struct Evidence {
    /// A committed map names the position through a trusted placement: the inode (and the `seg:`
    /// record) a drop requires.
    committed: Option<Guard>,
    /// A committed map whose placement cannot be trusted names the position's chunk whole.
    committed_whole: Option<Vec<u8>>,
    /// The staged records naming the position (or its chunk, whole), the first
    /// [`STAGED_NAMERS`] of them.
    staged: Vec<StagedNamer>,
    /// The first staged record past [`STAGED_NAMERS`]: never exempt.
    staged_overflow: Option<Vec<u8>>,
    /// An obligation names the position through a trusted placement (directly: a `{chunks}` list or
    /// a generation): the obligation (and its `seg:` record) a drop requires.
    obligation: Option<Guard>,
    /// An obligation whose placement cannot be trusted names the position's chunk whole.
    obligation_whole: Option<Vec<u8>>,
    /// An obligation other than the mark's own names the position, directly or through a staged
    /// record it owes.
    other_obligation: Option<Vec<u8>>,
    /// The mark's own `retire:bytes:` obligation is present.
    own_present: bool,
    /// The first staged record naming the position that the mark's own obligation does not owe —
    /// set when that obligation is read.
    own_unowed: Option<Vec<u8>>,
}

impl Evidence {
    /// The records this evidence keeps, counted: bounded by a constant whatever names the position
    /// (the P2 unit tests read it). Every field is named, so a field added later is counted or
    /// does not compile.
    #[cfg(test)]
    fn retained(&self) -> usize {
        let Self {
            committed,
            committed_whole,
            staged,
            staged_overflow,
            obligation,
            obligation_whole,
            other_obligation,
            own_present: _,
            own_unowed,
        } = self;
        let guard = |g: &Option<Guard>| g.as_ref().map_or(0, |g| g.records.len());
        // A staged namer is one record, and one more when it keeps the obligation that owes it.
        let namers: usize = staged
            .iter()
            .map(|namer| 1 + usize::from(namer.owed_by.is_some()))
            .sum();
        guard(committed)
            + guard(obligation)
            + namers
            + [
                committed_whole,
                staged_overflow,
                obligation_whole,
                other_obligation,
                own_unowed,
            ]
            .iter()
            .filter(|field| field.is_some())
            .count()
    }

    /// Keep `namer` if the position has kept fewer than [`STAGED_NAMERS`], else only the first
    /// overflow key: whether it was kept.
    fn add_staged(&mut self, namer: StagedNamer) -> bool {
        if self.staged.len() < STAGED_NAMERS {
            self.staged.push(namer);
            true
        } else {
            self.staged_overflow.get_or_insert(namer.key);
            false
        }
    }

    /// Whether any staged record names the position.
    fn staged_any(&self) -> Option<&[u8]> {
        self.staged
            .first()
            .map(|namer| namer.key.as_slice())
            .or(self.staged_overflow.as_deref())
    }

    /// The **staged class** proper: the first staged record naming the position that no present
    /// `retire:bytes:` obligation owes — an `Open` upload's part, a published part awaiting its
    /// records drain, an owned entry — or the record past [`STAGED_NAMERS`], which is never
    /// reclassified. `None` when every staged record naming the position is an ended upload's
    /// part record, its teardown's namer.
    fn staged_class(&self) -> Option<&[u8]> {
        self.staged
            .iter()
            .find(|namer| namer.owed_by.is_none())
            .map(|namer| namer.key.as_slice())
            .or(self.staged_overflow.as_deref())
    }

    /// An ended upload's part record that names the position's chunk whole: its teardown owes it,
    /// and its placement cannot be trusted.
    fn teardown_whole(&self) -> Option<&[u8]> {
        self.staged
            .iter()
            .find(|namer| namer.owed_by.is_some() && namer.trusted.is_none())
            .map(|namer| namer.key.as_slice())
    }

    /// The records a drop requires when an ended upload's part record names the position through
    /// a trusted placement: that record and the teardown obligation that owes it, each exactly as
    /// this pass read it.
    fn teardown_guard(&self) -> Option<Guard> {
        self.staged.iter().find_map(|namer| {
            let (record, owed_by) = (namer.trusted.as_ref()?, namer.owed_by.as_ref()?);
            Some(Guard {
                records: vec![(namer.key.clone(), record.clone()), owed_by.clone()],
            })
        })
    }
}

/// What a window read of one mark holds: its key, its value exactly as read with what it decodes
/// to, and the evidence the class readings gather for its position.
#[derive(Debug)]
struct Judged {
    key: Vec<u8>,
    /// `None` for a value that does not decode, or that the store refused to return.
    mark: Option<(Bytes, OrphanMark)>,
    /// The retirement token a structured, not-`reclaiming` mark names, if any: its own obligation.
    own: Option<RetireToken>,
    evidence: Evidence,
}

/// What a pass names on the audit seam and counts: why its lap cannot certify, or — the one cause
/// that is no block ([`Cause::blocks`]) — a ledger key no writer spells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Cause {
    /// A `reclaiming` mark that a committed or staged record, or a whole-chunk namer, still names.
    ReclaimingNamed,
    /// A structured mark whose own obligation is present and that something else also names.
    SharedWithOwnObligation,
    /// A stale mark a staged record names — one no present teardown obligation owes.
    StagedNamed,
    /// A stale mark on a chunk a record whose placement cannot be trusted names whole.
    UntrustedNamer,
    /// A record of a reference class the pass could not read.
    UnreadableRecord,
    /// A ledger key no writer spells (named, not a block).
    MalformedKey,
    /// A whole window of keys no writer spells: the lap has no position to resume from.
    NoPosition,
    /// A drop that lost its commit with the mark still as read.
    UnsettledDrop,
}

impl Cause {
    fn name(self) -> &'static str {
        match self {
            Self::ReclaimingNamed => "reclaiming-mark-named",
            Self::SharedWithOwnObligation => "own-obligation-shared",
            Self::StagedNamed => "staged-named",
            Self::UntrustedNamer => "untrusted-placement",
            Self::UnreadableRecord => "unreadable-record",
            Self::MalformedKey => "malformed-orphan-key",
            Self::NoPosition => "no-resumable-position",
            Self::UnsettledDrop => "drop-unsettled",
        }
    }

    /// Whether this keeps the lap from certifying, and so is counted as a block. Every cause does
    /// but a ledger key no writer spells: the lap names it and walks past it, and it is counted on
    /// a counter of its own. A whole window of such keys is a block ([`Cause::NoPosition`]): it
    /// leaves the lap no position to go on from.
    const fn blocks(self) -> bool {
        !matches!(self, Self::MalformedKey)
    }
}

/// A mark's verdict.
#[derive(Debug)]
enum Verdict {
    /// The mark stays, byte-identical, and the lap goes on clean.
    Leave,
    /// The mark stays and the lap cannot certify: `Cause`, naming the record.
    Block(Cause, Vec<u8>),
    /// The mark goes, under the guard's records.
    Drop(Guard),
}

impl Judged {
    /// The per-mark rules (module doc), most conservative first.
    fn verdict(&self) -> Verdict {
        let ev = &self.evidence;
        let Some((_, mark)) = &self.mark else {
            // Undecodable or refused: never acted on (ADR-0045 decision 3).
            return Verdict::Leave;
        };
        let committed = ev
            .committed
            .as_ref()
            .and_then(|guard| guard.records.first().map(|(key, _)| key.clone()))
            .or_else(|| ev.committed_whole.clone());
        let whole = ev
            .committed_whole
            .clone()
            .or_else(|| ev.obligation_whole.clone())
            .or_else(|| ev.teardown_whole().map(<[u8]>::to_vec));
        if mark.is_reclaiming() {
            // Every staged record blocks a `reclaiming` mark, an ended upload's part record
            // included: no writer replaces such a mark, so the teardown's drain could not re-stamp
            // it, and GC would finish it with no grace the teardown gave.
            return match committed
                .or_else(|| ev.staged_any().map(<[u8]>::to_vec))
                .or(whole)
            {
                Some(record) => Verdict::Block(Cause::ReclaimingNamed, record),
                None => Verdict::Leave,
            };
        }
        if self.own.is_some() && ev.own_present {
            return match committed
                .or_else(|| ev.own_unowed.clone())
                .or_else(|| ev.staged_overflow.clone())
                .or_else(|| ev.other_obligation.clone())
            {
                Some(record) => Verdict::Block(Cause::SharedWithOwnObligation, record),
                None => Verdict::Leave,
            };
        }
        // The staged class proper. An ended upload's part record is not in it: its teardown
        // obligation owes it, so it is a pending namer, judged below through its own placement.
        if let Some(record) = ev.staged_class() {
            return Verdict::Block(Cause::StagedNamed, record.to_vec());
        }
        if let Some(record) = whole {
            return Verdict::Block(Cause::UntrustedNamer, record);
        }
        match ev
            .committed
            .clone()
            .or_else(|| ev.obligation.clone())
            .or_else(|| ev.teardown_guard())
        {
            Some(guard) => Verdict::Drop(guard),
            None => Verdict::Leave,
        }
    }
}

/// One pass's reading: the window's marks, the indexes the class readings reach them through, and
/// whether any class met a record it could not read.
#[derive(Default)]
struct Reading {
    marks: HashMap<Position, Judged>,
    /// Window positions by chunk: what a whole-chunk namer reaches.
    by_chunk: HashMap<ChunkId, Vec<Position>>,
    /// Window positions by the token their mark names: what an obligation's own marks are found by.
    by_token: HashMap<String, Vec<Position>>,
    /// Window positions a **retained** staged namer of an upload names ([`Evidence::staged`]): what
    /// a session-scoped obligation names through that upload's records. A position is listed once
    /// per upload among its retained namers, so this holds at most [`STAGED_NAMERS`] entries per
    /// window position, whatever the staged class holds: a namer past the bound is only the
    /// position's overflow key, which blocks whatever an obligation owes, so no obligation needs
    /// to reach the position through it.
    by_upload: HashMap<UploadId, Vec<Position>>,
    /// A record some class could not read: its positions are unknown.
    incomplete: bool,
}

impl Reading {
    /// Everything this reading keeps until the pass ends, counted: each window mark and its
    /// evidence, and every entry of every index. Bounded by the window times a constant, whatever
    /// the namespace, the staged class or the retirement backlog holds (the P2 unit tests read
    /// it). Every field is named, so a pass-wide accumulator added later is counted or does not
    /// compile.
    #[cfg(test)]
    fn retained(&self) -> usize {
        let Self {
            marks,
            by_chunk,
            by_token,
            by_upload,
            incomplete: _,
        } = self;
        // An index counts its keys and every position listed under them.
        fn index<K>(index: &HashMap<K, Vec<Position>>) -> usize {
            index.len() + index.values().map(Vec::len).sum::<usize>()
        }
        marks
            .values()
            .map(|judged| 1 + judged.evidence.retained())
            .sum::<usize>()
            + index(by_chunk)
            + index(by_token)
            + index(by_upload)
    }

    fn marks_in_position_order(&self) -> Vec<(Position, &Judged)> {
        let mut marks: Vec<_> = self.marks.iter().map(|(&p, j)| (p, j)).collect();
        marks.sort_unstable_by_key(|&((dserver, frag), _)| (dserver, frag.chunk, frag.index));
        marks
    }

    fn unreadable(&mut self, diagnostics: &mut Diagnostics, key: &[u8], fault: &str) {
        self.incomplete = true;
        diagnostics.note(Cause::UnreadableRecord, key, fault);
    }

    // ── the window ──

    /// Read the window: at most `budget` ledger entries after the position `after`, in checked
    /// pages.
    async fn read_window(
        &mut self,
        meta: &dyn MetadataStore,
        after: Option<Position>,
        budget: usize,
        diagnostics: &mut Diagnostics,
    ) -> Result<Walked> {
        let mut cursor = after.map(|(dserver, frag)| orphan_key(dserver, frag));
        let mut last = None;
        let mut read = 0;
        loop {
            let (page, next) = checked_page(
                meta,
                ORPHAN_PREFIX,
                "orphan-identity-window",
                cursor.as_deref(),
                budget - read,
            )
            .await?;
            read += page.len();
            for (key, value) in page {
                match parse_orphan_key(&key).filter(|&(d, f)| orphan_key(d, f) == key) {
                    Some(position) => {
                        self.add_mark(position, key.clone(), &value);
                        last = Some(position);
                    }
                    // Not a mark of any position: GC never acts on it, so neither does the lap. The
                    // next window starts after the last position before it, and reads it again.
                    None => diagnostics.note(Cause::MalformedKey, &key, "no writer spells it"),
                }
                cursor = Some(key);
            }
            if next.is_none() {
                return Ok(Walked { last, at_end: true });
            }
            if read == budget {
                if last.is_none() {
                    diagnostics.note(
                        Cause::NoPosition,
                        cursor.as_deref().unwrap_or_default(),
                        "a whole window of ledger keys no writer spells: the lap has no position \
                         to resume from, and restarts at the head",
                    );
                }
                return Ok(Walked {
                    last,
                    at_end: false,
                });
            }
        }
    }

    fn add_mark(&mut self, position: Position, key: Vec<u8>, value: &StoredValue) {
        let mark = value
            .decoded_with_bytes(decode_orphan_mark)
            .ok()
            .map(|(read, mark)| (read.clone(), mark));
        let own = mark
            .as_ref()
            .filter(|(_, mark)| !mark.is_reclaiming())
            .and_then(|(_, mark)| mark.retire_token());
        if mark.is_some() {
            self.by_chunk
                .entry(position.1.chunk)
                .or_default()
                .push(position);
            if let Some(token) = &own {
                self.by_token
                    .entry(token.to_string())
                    .or_default()
                    .push(position);
            }
        }
        self.marks.insert(
            position,
            Judged {
                key,
                mark,
                own,
                evidence: Evidence::default(),
            },
        );
    }

    /// The window positions of `chunk` (empty when none is in the window).
    fn positions_of(&self, chunk: ChunkId) -> Vec<Position> {
        self.by_chunk.get(&chunk).cloned().unwrap_or_default()
    }

    // ── 1. the staged class ──

    /// Every session under `mpu:`, then its owned `sidx:` entries, then its `part:` records — the
    /// reader `crate::gc::staged_fragments` is, keeping per-record identity for the exemption.
    async fn read_staged(
        &mut self,
        meta: &dyn MetadataStore,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (sessions, next) = staged_page(meta, MPU_PREFIX, after.as_deref()).await?;
            for (session_key, _session) in &sessions {
                let upload = match parse_mpu_key(session_key) {
                    Ok(upload) => upload,
                    Err(fault) => {
                        self.unreadable(diagnostics, session_key, &fault.to_string());
                        continue;
                    }
                };
                let mut within: Option<Vec<u8>> = None;
                loop {
                    let range = sidx_range(&upload);
                    let (page, next) = staged_page(meta, &range, within.as_deref()).await?;
                    for (key, value) in &page {
                        self.owned_entry(key, value, diagnostics);
                    }
                    match (next, page.into_iter().last()) {
                        (Some(_), Some((last, _))) => within = Some(last),
                        _ => break,
                    }
                }
                let mut within: Option<Vec<u8>> = None;
                loop {
                    let range = part_range(&upload);
                    let (page, next) = staged_page(meta, &range, within.as_deref()).await?;
                    for (key, value) in &page {
                        self.part(key, value, diagnostics);
                    }
                    match (next, page.into_iter().last()) {
                        (Some(_), Some((last, _))) => within = Some(last),
                        _ => break,
                    }
                }
            }
            match (next, sessions.into_iter().last()) {
                (Some(_), Some((last, _))) => after = Some(last),
                _ => return Ok(()),
            }
        }
    }

    fn owned_entry(&mut self, key: &[u8], value: &StoredValue, diagnostics: &mut Diagnostics) {
        match value.decoded_with_bytes(|value| decode_owned_entry(key, value)) {
            Ok((read, (_part, chunk, entry))) => {
                let Ok((upload, _, _)) = parse_sidx_key(key) else {
                    // `decode_owned_entry` parsed this key already.
                    return;
                };
                let staged = entry.staged();
                let planned = ChunkRef {
                    id: chunk,
                    scheme: staged.scheme(),
                    len: 0,
                    placement: staged.placement().to_vec(),
                };
                self.staged_chunk(&upload, StagedKind::Residue, (key, read), &planned);
            }
            Err(fault) => match parse_sidx_key(key) {
                // The value is damaged, or refused by the store; the key still names its chunk,
                // which it then holds whole.
                Ok((upload, _part, chunk)) => {
                    let positions = self.positions_of(chunk);
                    self.name_staged(&upload, StagedKind::Residue, key, None, positions);
                }
                Err(_) => self.unreadable(diagnostics, key, &fault),
            },
        }
    }

    fn part(&mut self, key: &[u8], value: &StoredValue, diagnostics: &mut Diagnostics) {
        let (upload, n) = match parse_part_key(key) {
            Ok(parsed) => parsed,
            Err(fault) => return self.unreadable(diagnostics, key, &fault.to_string()),
        };
        match value.decoded_with_bytes(decode_part_record) {
            Ok((read, record)) => {
                for chunk in record.chunks() {
                    self.staged_chunk(&upload, StagedKind::Part(n.get()), (key, read), chunk);
                }
            }
            Err(fault) => self.unreadable(diagnostics, key, &fault),
        }
    }

    /// A staged record naming `chunk`: at its placement, held to the staged rule
    /// ([`staged_placement`]), or the chunk whole when the placement cannot be trusted.
    fn staged_chunk(
        &mut self,
        upload: &UploadId,
        kind: StagedKind,
        (key, read): (&[u8], &Bytes),
        chunk: &ChunkRef,
    ) {
        let (trusted, positions): (Option<&Bytes>, Vec<Position>) = match staged_placement(chunk) {
            Ok(frags) => (
                Some(read),
                frags
                    .map(|(index, dserver)| {
                        (
                            dserver,
                            FragmentId {
                                chunk: chunk.id,
                                index,
                            },
                        )
                    })
                    .filter(|position| self.marks.contains_key(position))
                    .collect(),
            ),
            Err(_) => (None, self.positions_of(chunk.id)),
        };
        self.name_staged(upload, kind, key, trusted, positions);
    }

    /// The staged record at `key` names `positions` — through a placement the staged rule trusts,
    /// with its bytes as read, or, when `trusted` is `None`, its chunk whole.
    fn name_staged(
        &mut self,
        upload: &UploadId,
        kind: StagedKind,
        key: &[u8],
        trusted: Option<&Bytes>,
        positions: Vec<Position>,
    ) {
        for position in positions {
            let Some(judged) = self.marks.get_mut(&position) else {
                continue;
            };
            // Listed under the upload only when this namer is kept, and only once per upload: a
            // kept namer of the same upload has listed the position already.
            let listed = judged
                .evidence
                .staged
                .iter()
                .any(|namer| namer.upload == *upload);
            let kept = judged.evidence.add_staged(StagedNamer {
                upload: upload.clone(),
                kind,
                key: key.to_vec(),
                trusted: trusted.cloned(),
                owed_by: None,
            });
            if kept && !listed {
                self.by_upload
                    .entry(upload.clone())
                    .or_default()
                    .push(position);
            }
        }
    }

    // ── 2. the committed maps ──

    /// Every `inode:` record, in pages, each committed root resolved through the shared resolver.
    async fn read_committed(
        &mut self,
        meta: &dyn MetadataStore,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (page, next) = checked_page(
                meta,
                b"inode:",
                "orphan-identity-committed",
                after.as_deref(),
                COMMITTED_PAGE,
            )
            .await?;
            for (key, value) in &page {
                self.committed_root(meta, key, value, diagnostics).await?;
            }
            match (next, page.into_iter().last()) {
                (Some(_), Some((last, _))) => after = Some(last),
                _ => return Ok(()),
            }
        }
    }

    async fn committed_root(
        &mut self,
        meta: &dyn MetadataStore,
        key: &[u8],
        value: &StoredValue,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        let decoded = value.decoded_with_bytes(metadata::decode::<InodeRecord>);
        let (value, record) = match decoded {
            Ok(decoded) => decoded,
            Err(fault) => {
                self.unreadable(diagnostics, key, &fault);
                return Ok(());
            }
        };
        if record.state != InodeState::Committed {
            return Ok(());
        }
        // Through the resolver, which checks each `seg:` record against the root's table — an
        // absent segment, an extents mismatch — and settles a root retired under the read
        // (`metadata.rs`, `read_segments`). The store it reads through only remembers what it
        // handed out, so a drop can require the exact bytes the verdict rests on without a second
        // read of any of them.
        let observed = Observed::new(meta);
        let resolved = match metadata::resolve_chunk_map(&observed, key, &record).await {
            Ok(Some(resolved)) => resolved,
            Ok(None) => return Ok(()),
            Err(err) => match err.downcast::<ChunkMapError>() {
                Ok(fault) => {
                    self.unreadable(diagnostics, key, &fault.to_string());
                    return Ok(());
                }
                Err(err) => return Err(err),
            },
        };
        if !resolved
            .chunks
            .iter()
            .any(|chunk| self.by_chunk.contains_key(&chunk.id))
        {
            return Ok(());
        }
        let seen = observed.into_seen();
        // The root as last read: the resolver's own re-read when it made one (a segmented root, or
        // a restart onto the live root), else the page's bytes.
        let root = seen
            .iter()
            .rev()
            .find(|(read, _)| read.as_slice() == key)
            .map_or_else(|| value.clone(), |(_, bytes)| bytes.clone());
        let mut segment_of: HashMap<ChunkId, (Vec<u8>, Bytes)> = HashMap::new();
        if let Some(map) = resolved.record.chunk_map.segmented() {
            let prefix = seg_range_prefix(map.group());
            for (seg, bytes) in seen.iter().filter(|(read, _)| read.starts_with(&prefix)) {
                // Only which record holds which chunk is read here; the resolver has already
                // decoded and checked each of these records, and the positions come from its
                // answer, never from this. Only the window's chunks are kept.
                if let Ok(segment) = metadata::decode::<SegmentRecord>(bytes) {
                    for chunk in segment.chunks() {
                        if !self.by_chunk.contains_key(&chunk.id) {
                            continue;
                        }
                        segment_of
                            .entry(chunk.id)
                            .or_insert_with(|| (seg.clone(), bytes.clone()));
                    }
                }
            }
        }
        for chunk in resolved.chunks.iter() {
            if !self.by_chunk.contains_key(&chunk.id) {
                continue;
            }
            let mut guard = vec![(key.to_vec(), root.clone())];
            if resolved.record.chunk_map.is_segmented() {
                match segment_of.get(&chunk.id) {
                    Some(segment) => guard.push(segment.clone()),
                    // Its record is not among those read: no drop can be guarded, so none is made.
                    None => {
                        self.unreadable(diagnostics, key, "a resolved chunk no segment read names");
                        continue;
                    }
                }
            }
            match chunk.checked_fragments() {
                Ok(frags) => {
                    for (index, dserver) in frags {
                        let position = (
                            dserver,
                            FragmentId {
                                chunk: chunk.id,
                                index,
                            },
                        );
                        if let Some(judged) = self.marks.get_mut(&position) {
                            judged.evidence.committed.get_or_insert_with(|| Guard {
                                records: guard.clone(),
                            });
                        }
                    }
                }
                Err(_) => {
                    for position in self.positions_of(chunk.id) {
                        if let Some(judged) = self.marks.get_mut(&position) {
                            judged.evidence.committed_whole.get_or_insert(key.to_vec());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    // ── 3. the pending obligations ──

    /// Every `retire:bytes:` obligation, in pages, each resolved to the positions it names.
    async fn read_obligations(
        &mut self,
        meta: &dyn MetadataStore,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (page, next) = checked_page(
                meta,
                RETIRE_BYTES_PREFIX,
                "orphan-identity-obligations",
                after.as_deref(),
                OBLIGATION_PAGE,
            )
            .await?;
            for (key, value) in &page {
                self.obligation(meta, key, value, diagnostics).await?;
            }
            match (next, page.into_iter().last()) {
                (Some(_), Some((last, _))) => after = Some(last),
                _ => return Ok(()),
            }
        }
    }

    async fn obligation(
        &mut self,
        meta: &dyn MetadataStore,
        key: &[u8],
        value: &StoredValue,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        let decoded = value.decoded_with_bytes(|value| decode_retire_obligation(key, value));
        let (value, (_mode, token, payload)) = match decoded {
            Ok(decoded) => decoded,
            Err(fault) => {
                self.unreadable(diagnostics, key, &fault);
                // Its marks' own obligation is present all the same, owing nothing this pass can
                // read: every staged record naming them is unowed.
                if let Ok((_, token)) = parse_retire_key(key) {
                    self.own_obligation(&token, None);
                }
                return Ok(());
            }
        };
        self.own_obligation(&token, Some(&payload));
        // A session-scoped obligation names positions through its session's staged records — only
        // when its payload owes staged records at all (`owes`), and only through the namers each
        // position kept: a position past the bound blocks on its overflow key whatever this owes.
        let owes_staged = payload.session() || payload.parts().is_some();
        if let (RetireToken::Session { upload_id, .. }, true) = (&token, owes_staged) {
            let Self {
                marks, by_upload, ..
            } = self;
            for position in by_upload.get(upload_id).into_iter().flatten() {
                if let Some(judged) = marks.get_mut(position) {
                    let mut names = false;
                    for namer in &mut judged.evidence.staged {
                        if !owes(&token, &payload, namer) {
                            continue;
                        }
                        names = true;
                        // A `part:` record this present `retire:bytes:` obligation owes is an
                        // ended upload's: the obligation's namer, through the record's own
                        // placement, and no longer the staged class (module doc). An owned entry
                        // is not reclassified: the session leg's walk removes it, not this drain.
                        if matches!(namer.kind, StagedKind::Part(_)) {
                            namer
                                .owed_by
                                .get_or_insert_with(|| (key.to_vec(), value.clone()));
                        }
                    }
                    if names && judged.own.as_ref() != Some(&token) {
                        judged.evidence.other_obligation.get_or_insert(key.to_vec());
                    }
                }
            }
        }
        let guard = vec![(key.to_vec(), value.clone())];
        if !payload.chunks().is_empty() {
            self.name_by_list(&token, &guard, payload.chunks(), Rule::Staged);
        }
        match payload.generation().map(|generation| generation.map()) {
            Some(RetiredMap::Flat(chunks)) => {
                self.name_by_list(&token, &guard, chunks, Rule::Committed)
            }
            Some(RetiredMap::Segmented(group)) => {
                self.name_by_group(meta, &token, &guard, group, diagnostics)
                    .await?
            }
            None => {}
        }
        Ok(())
    }

    /// The window marks whose own obligation this is: present, and owing exactly what `payload`
    /// owes — every staged record naming them that it does not owe is recorded (`None`: a payload
    /// this pass could not read, owing nothing it can name).
    fn own_obligation(&mut self, token: &RetireToken, payload: Option<&RetirePayload>) {
        let Self {
            marks, by_token, ..
        } = self;
        for position in by_token.get(&token.to_string()).into_iter().flatten() {
            if let Some(judged) = marks.get_mut(position) {
                let ev = &mut judged.evidence;
                ev.own_present = true;
                let unowed = ev
                    .staged
                    .iter()
                    .find(|namer| payload.is_none_or(|payload| !owes(token, payload, namer)))
                    .map(|namer| namer.key.clone());
                if let Some(unowed) = unowed {
                    ev.own_unowed.get_or_insert(unowed);
                }
            }
        }
    }

    /// An obligation naming `chunks` directly (a `{chunks}` list or a flat generation), each held
    /// to `rule`.
    fn name_by_list(
        &mut self,
        token: &RetireToken,
        guard: &[(Vec<u8>, Bytes)],
        chunks: &[ChunkRef],
        rule: Rule,
    ) {
        for chunk in chunks {
            if self.by_chunk.contains_key(&chunk.id) {
                self.name_by_obligation(token, guard, chunk, rule);
            }
        }
    }

    async fn name_by_group(
        &mut self,
        meta: &dyn MetadataStore,
        token: &RetireToken,
        guard: &[(Vec<u8>, Bytes)],
        group: &SegmentGroup,
        diagnostics: &mut Diagnostics,
    ) -> Result<()> {
        // Read once per obligation that names the group, as the retirement drain reads it when it
        // drains that obligation (`crate::retirement::marks`). No writer installs two obligations
        // over one group, so on a store the writers made each `seg:` record is handed out once a
        // pass. Nothing of the group is remembered past this read: a pass-wide set of the groups
        // read would grow with the retirement backlog, not the window.
        let prefix = seg_range_prefix(group);
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (page, next) = checked_page(
                meta,
                &prefix,
                "orphan-identity-obligation-segments",
                after.as_deref(),
                SEGMENT_PAGE,
            )
            .await?;
            for (seg, bytes) in &page {
                // One of the group's segment keys, spelled exactly as `seg_key` spells it — the
                // retirement drain's own test (`crate::retirement`, `segment_index`).
                let ours = metadata::parse_seg_key(seg)
                    .ok()
                    .and_then(|(_, _, index)| seg_key(group, index).ok())
                    .is_some_and(|canonical| canonical == *seg);
                if !ours {
                    self.unreadable(
                        diagnostics,
                        seg,
                        "not a segment key of the obligation's group",
                    );
                    continue;
                }
                let decoded = bytes.decoded_with_bytes(metadata::decode::<SegmentRecord>);
                let (bytes, segment) = match decoded {
                    Ok(decoded) => decoded,
                    Err(fault) => {
                        self.unreadable(diagnostics, seg, &fault);
                        continue;
                    }
                };
                let mut guarded = guard.to_vec();
                guarded.push((seg.clone(), bytes.clone()));
                for chunk in segment.chunks() {
                    if self.by_chunk.contains_key(&chunk.id) {
                        self.name_by_obligation(token, &guarded, chunk, Rule::Committed);
                    }
                }
            }
            match (next, page.into_iter().last()) {
                (Some(_), Some((last, _))) => after = Some(last),
                _ => return Ok(()),
            }
        }
    }

    fn name_by_obligation(
        &mut self,
        token: &RetireToken,
        guard: &[(Vec<u8>, Bytes)],
        chunk: &ChunkRef,
        rule: Rule,
    ) {
        let obligation = guard[0].0.clone();
        match rule.positions(chunk) {
            Some(positions) => {
                for position in positions {
                    if let Some(judged) = self.marks.get_mut(&position) {
                        let ev = &mut judged.evidence;
                        ev.obligation.get_or_insert_with(|| Guard {
                            records: guard.to_vec(),
                        });
                        if judged.own.as_ref() != Some(token) {
                            ev.other_obligation.get_or_insert(obligation.clone());
                        }
                    }
                }
            }
            None => {
                for position in self.positions_of(chunk.id) {
                    if let Some(judged) = self.marks.get_mut(&position) {
                        let ev = &mut judged.evidence;
                        if judged.own.as_ref() != Some(token) {
                            ev.obligation_whole.get_or_insert(obligation.clone());
                            ev.other_obligation.get_or_insert(obligation.clone());
                        }
                    }
                }
            }
        }
    }
}

/// Whether `payload`, under `token`, owes the staged record `namer`: the session's residue through
/// `{session}`, part `n` through `{parts}` holding `n` or `all` — and nothing of another upload.
fn owes(token: &RetireToken, payload: &RetirePayload, namer: &StagedNamer) -> bool {
    let RetireToken::Session { upload_id, .. } = token else {
        return false;
    };
    if *upload_id != namer.upload {
        return false;
    }
    match namer.kind {
        StagedKind::Residue => payload.session(),
        StagedKind::Part(n) => match payload.parts() {
            Some(PartScope::All) => true,
            Some(PartScope::Set(set)) => set.contains(n),
            None => false,
        },
    }
}

/// Which placement rule an obligation's chunks are held to — the retirement drain's
/// (`crate::retirement`, `marks`): a `{chunks}` list's staged chunks to exactly one D server per
/// fragment, a generation's committed ones to the committed rule.
#[derive(Clone, Copy)]
enum Rule {
    Staged,
    Committed,
}

impl Rule {
    /// The positions `chunk` names under this rule, or `None` when its placement cannot be trusted.
    fn positions(self, chunk: &ChunkRef) -> Option<Vec<Position>> {
        let at = |(index, dserver): (u16, DServerId)| {
            (
                dserver,
                FragmentId {
                    chunk: chunk.id,
                    index,
                },
            )
        };
        match self {
            Self::Staged => staged_placement(chunk).ok().map(|f| f.map(at).collect()),
            Self::Committed => chunk.checked_fragments().ok().map(|f| f.map(at).collect()),
        }
    }
}

// ─────────────────────────────── the drops ───────────────────────────────

/// A mark this pass judged droppable: its key and value as read, and the guard's records.
struct Drop {
    position: Position,
    key: Vec<u8>,
    value: Bytes,
    guard: Guard,
}

impl Drop {
    /// The operations this drop adds to a batch, its precondition and delete counted.
    fn ops(&self) -> usize {
        2 + self.guard.records.len()
    }

    /// The bytes this drop adds to a batch, at most.
    fn bytes(&self) -> usize {
        2 * self.key.len()
            + self.value.len()
            + self
                .guard
                .records
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
    }
}

/// The batch dropping `drops`: each mark's delete under its exact bytes and its guard's records,
/// a record shared by two drops required once, all under the lap record as the pass read or began
/// it.
fn drop_batch(drops: &[&Drop], lap: &Bytes) -> WriteBatch {
    let mut batch = WriteBatch::new().require(LAP_KEY.to_vec(), lap.clone());
    let mut required: HashSet<&[u8]> = HashSet::new();
    for drop in drops {
        batch = batch.require(drop.key.clone(), drop.value.clone());
        for (key, value) in &drop.guard.records {
            if required.insert(key.as_slice()) {
                batch = batch.require(key.clone(), value.clone());
            }
        }
        // From this commit until the drain marks it the fragment is unmarked. The opt-in
        // expired-lease arm (`crate::gc`) does not reach it: a committed map still names it, or
        // the obligation that does is present, and that arm reclaims nothing while one is.
        batch = batch.delete(drop.key.clone());
    }
    batch
}

/// Commit `drops` in batches inside the transaction envelope ([`MAX_BATCH_OPS`],
/// [`MAX_BATCH_BYTES`]). A batch that loses a precondition is retried drop by drop, and a drop that
/// loses alone is settled on a fresh read of its mark: gone or rewritten is moot (a fresh mark is
/// one an unreference wrote, behind the lap), still as read is unsettled and keeps the lap from
/// certifying.
async fn commit_drops(
    meta: &dyn MetadataStore,
    drops: Vec<Drop>,
    lap: &Bytes,
    pass: &mut Pass,
) -> Result<()> {
    let ops_budget = MAX_BATCH_OPS as usize - 1;
    let bytes_budget = usize::try_from(MAX_BATCH_BYTES).unwrap_or(usize::MAX);
    let mut start = 0;
    while start < drops.len() {
        let (mut ops, mut bytes, mut end) = (0, 0, start);
        while end < drops.len()
            && (end == start
                || (ops + drops[end].ops() <= ops_budget
                    && bytes + drops[end].bytes() <= bytes_budget))
        {
            ops += drops[end].ops();
            bytes += drops[end].bytes();
            end += 1;
        }
        let batch: Vec<&Drop> = drops[start..end].iter().collect();
        if meta.commit(drop_batch(&batch, lap)).await? == CommitOutcome::Committed {
            for drop in &batch {
                pass.dropped += 1;
                emit_dropped(drop.position);
            }
        } else {
            for drop in &batch {
                if meta.commit(drop_batch(&[drop], lap)).await? == CommitOutcome::Committed {
                    pass.dropped += 1;
                    emit_dropped(drop.position);
                    continue;
                }
                match value_at(meta, &drop.key).await? {
                    Some(now) if now.is(&drop.value) => {
                        pass.unsettled += 1;
                        pass.diagnostics
                            .note_mark(Cause::UnsettledDrop, drop.position, &drop.key);
                    }
                    _ => pass.moot += 1,
                }
            }
        }
        start = end;
    }
    Ok(())
}

// ──────────────────────────── the read-through ────────────────────────────

/// A read-only view of a store that remembers every value it hands out, so the committed reading
/// can require the exact bytes the shared resolver read without reading any of them again. The rows
/// a read hands out beside values the store refused are values it hands out too. Built per root and
/// dropped after it: it holds at most that root's `seg:` range and its re-read.
struct Observed<'a> {
    inner: &'a dyn MetadataStore,
    seen: Mutex<Vec<(Vec<u8>, Bytes)>>,
}

impl<'a> Observed<'a> {
    fn new(inner: &'a dyn MetadataStore) -> Self {
        Self {
            inner,
            seen: Mutex::new(Vec::new()),
        }
    }

    fn remember(&self, key: &[u8], value: &Bytes) {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((key.to_vec(), value.clone()));
    }

    /// Remember the rows `fault` carries, if it is the store's refusal of others: the read's caller
    /// is handed them with it.
    fn remember_carried(&self, fault: &BoxError) {
        if let Some(refusal) = fault.downcast_ref::<ValueCeilingExceeded>() {
            for (key, value) in &refusal.admissible {
                self.remember(key, value);
            }
        }
    }

    fn into_seen(self) -> Vec<(Vec<u8>, Bytes)> {
        self.seen
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl MetadataStore for Observed<'_> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await?;
        if let Some(value) = &value {
            self.remember(key, value);
        }
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let values = self.inner.get_many(keys).await;
        let values = values.inspect_err(|fault| self.remember_carried(fault))?;
        for (key, value) in keys.iter().zip(&values) {
            if let Some(value) = value {
                self.remember(key, value);
            }
        }
        Ok(values)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let rows = self.inner.scan(prefix).await;
        let rows = rows.inspect_err(|fault| self.remember_carried(fault))?;
        for (key, value) in &rows {
            self.remember(key, value);
        }
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await;
        let (rows, next) = page.inspect_err(|fault| self.remember_carried(fault))?;
        for (key, value) in &rows {
            self.remember(key, value);
        }
        Ok((rows, next))
    }

    async fn commit(&self, _batch: WriteBatch) -> Result<CommitOutcome> {
        Err(BoxError::from(
            "the orphan-identity reading is read-only: it commits nothing through a resolve",
        ))
    }
}

// ───────────────────────────── the audit seam ─────────────────────────────

/// Every block, unreadable record and malformed key one pass met.
///
/// **All are counted**, per cause, and the counters carry each cause's count in full: they are
/// exported once, when the pass ends ([`Diagnostics::finish`]), from the counts alone — never
/// from what was named, so a cause first met after the names ran out is counted like any other.
/// A pass a store fault ends early exports what it had counted all the same (`Drop`).
///
/// **The first [`NAMED_PER_PASS`] are named** on the audit seam as they are met — before the
/// pass's next store read, so a fault a `?` later cannot take a name with it — and the rest are
/// summed in one audit event at the end.
#[derive(Debug, Default)]
pub(crate) struct Diagnostics {
    /// The records named, in the order met.
    pub named: Vec<(Cause, Vec<u8>)>,
    /// Everything met, counted per cause.
    pub counted: BTreeMap<Cause, usize>,
    /// Whether [`Diagnostics::finish`] has run: the counts are exported once.
    finished: bool,
}

impl Diagnostics {
    fn total(&self) -> usize {
        self.counted.values().sum()
    }

    fn note(&mut self, cause: Cause, record: &[u8], detail: &str) {
        *self.counted.entry(cause).or_default() += 1;
        if self.named.len() < NAMED_PER_PASS {
            emit_named(cause, &object_name(record), detail);
            self.named.push((cause, record.to_vec()));
        }
    }

    fn note_mark(&mut self, cause: Cause, (dserver, frag): Position, record: &[u8]) {
        let detail = format!(
            "the mark orphan:{dserver}:{}:{} is left in place",
            frag.chunk, frag.index
        );
        self.note(cause, record, &detail);
    }

    /// End the pass's diagnostics: export every cause's count, and say how many records were
    /// left unnamed. Once: a second call, or the drop after it, does nothing.
    fn finish(&mut self) {
        if std::mem::replace(&mut self.finished, true) {
            return;
        }
        for (&cause, &count) in &self.counted {
            emit_counted(cause, count);
        }
        let unnamed = self.total() - self.named.len();
        if unnamed > 0 {
            emit_unnamed(unnamed);
        }
    }
}

/// A pass that a store fault ends returns through a `?`, past its own [`Diagnostics::finish`].
/// What it counted before the fault is exported here instead, so the counters do not read zero
/// for exactly the passes that met damage and then failed.
impl std::ops::Drop for Diagnostics {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Count `count` records of `cause` on the durability-plane counters (ADR-0011 / ADR-0012): one
/// event per cause per pass, whatever the count. A block goes to `orphan_identity_blocks` under
/// its cause; a ledger key no writer spells, which blocks nothing, to its own counter — GC counts
/// the same keys on `gc_malformed_orphan_keys`.
fn emit_counted(cause: Cause, count: usize) {
    let count = count as u64;
    if cause.blocks() {
        tracing::warn!(
            monotonic_counter.orphan_identity_blocks = count,
            cause = cause.name()
        );
    } else {
        tracing::warn!(monotonic_counter.orphan_identity_malformed_keys = count);
    }
}

fn emit_named(cause: Cause, record: &str, detail: &str) {
    tracing::warn!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = cause.name(),
        record = %record,
        detail = %detail,
        "the orphan-identity cleanup met a record that keeps its lap from certifying, or a ledger key no writer spells; marked reclamation stays stopped until the lap certifies — operator signal",
    );
}

fn emit_unnamed(count: usize) {
    tracing::warn!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "unnamed",
        count,
        "the orphan-identity cleanup met more records than one pass names; the rest are counted, not named",
    );
}

fn emit_dropped((dserver, frag): Position) {
    tracing::info!(monotonic_counter.orphan_identity_marks_dropped = 1_u64);
    tracing::info!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "drop-mark",
        dserver,
        chunk = %wyrd_traits::chunk_hex(frag.chunk),
        index = frag.index,
        "the orphan-identity cleanup dropped a stale mark on a position a record still names",
    );
}

fn emit_certified(generation: Option<u64>, certified_at_millis: u64) {
    tracing::info!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "certified",
        fence = %fence_text(generation),
        certified_at_millis,
        "the orphan-identity cleanup certified the ledger; GC judges marks by their own event one grace window from now",
    );
}

fn emit_pass(pass: &Pass, at_end: bool) {
    tracing::info!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "pass",
        outcome = ?pass.outcome,
        at_end,
        certified = pass.certified,
        restarted = pass.restarted,
        dropped = pass.dropped,
        moot = pass.moot,
        unsettled = pass.unsettled,
        lap_lost = pass.lap_lost,
        diagnostics = pass.diagnostics.total(),
        "one orphan-identity cleanup pass",
    );
}

fn emit_marker_ahead(certified_at_millis: u64, now_millis: u64) {
    tracing::warn!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "marker-ahead-of-clock",
        certified_at_millis,
        now_millis,
        skew_budget_millis = DELTA_CLOCK_MILLIS,
        "the orphan-identity marker certified at an instant ahead of the loop clock by more than the clock-skew budget; the cleanup walks the ledger again so the gate opens one grace window from a certification this clock has reached",
    );
}

fn emit_lap_restarted(stored: &str) {
    tracing::warn!(
        target: "wyrd.custodian.orphan_identity.audit",
        action = "lap-restarted",
        stored = %stored,
        "the orphan-identity lap record did not decode exactly or named another restore generation; the lap restarts from the head",
    );
}

#[cfg(test)]
mod tests;
