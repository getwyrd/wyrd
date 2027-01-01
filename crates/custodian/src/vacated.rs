//! The **settlement record** of a vacated position (#1311): what the store holds while a fragment a
//! committed move left behind is owed its grace and has no mark that says so.
//!
//! A repair or an evacuation of a committed chunk marks the position it vacates in the commit that
//! repoints the placement ([`crate::premark`]), under a precondition on the mark it read there. No
//! writer may replace a mark nobody can read, whether it does not decode or the store refuses to
//! return it (ADR-0045 decision 3), and what a human makes of it later may be older than the move,
//! or nothing. So for such a position that commit writes, instead of the mark, a record under a key
//! of its own ([`vacated_key`]) that carries the mark it would have written:
//!
//! ```text
//! owe:     the repoint ──► vacated:<P> = the mark orphan:<P> would have got, stamped at the move
//! settle:  require(vacated:<P> as read) ∧ require(orphan:<P> as read)
//!          ──► delete vacated:<P>, and by what orphan:<P> holds:
//!              absent, or older than the move   write the owed mark
//!              as young as the move, or younger leave it
//!              reclaiming, the grace over       leave it: GC finishes the reclaim
//!              reclaiming, inside the grace     no commit: the record stands
//!              refused, or no mark at all       no commit: the record stands, the mark is named
//! ```
//!
//! **While a record stands, GC deletes no fragment at its position**, whatever the record holds. A
//! marked fragment's swap to `reclaiming` requires the record absent, in the swap's own commit; the
//! two deletes that make no commit of their own first look for it by its key
//! (`crate::gc`, `Sweep::judge`). So whoever replaces or clears the mark, and whenever, the fragment
//! is kept until the record is settled, and from then on a mark at least as young as the move
//! evidences it, or its grace is over.
//!
//! **A `reclaiming` mark ends no grace that a record still says is owed** (#1326). GC did not write
//! one it finds there, since its swap requires the record absent: another writer did, an operator
//! putting an old value back over a damaged one, say. GC finishes such a mark with no look at its
//! age, and no writer replaces it, so only the record keeps the fragment. It stands until the grace
//! is over, counted from the record's own stamp whatever the mark is stamped ([`Debt::grace_over`]);
//! then GC settles it, and finishes the reclaim. The move that wrote the record leaves it to GC,
//! whose window alone says when that is.
//!
//! **A record names a position no placement names.** Only the commit that stops naming the position
//! writes one, and every mover's pre-mark of the position deletes it, whatever it holds
//! ([`crate::premark`], `crate::reconstruction`'s `staged` module): the pre-mark is fresh evidence, so
//! nothing is owed any more, and the record is gone before the placement can name the position again.
//! That is also why settling needs no precondition on the placement: it requires the record.
//!
//! **No custodian older than the record may run on a store that may hold one**: until the first
//! production release there is no rolling upgrade to this one, no rollback from it, and no older
//! move still in flight when it starts (ADR-0050 decision 7;
//! `docs/design/architecture/08-crosscutting-concepts.md`, section 8.7). An older one breaks the rule
//! above: it moves the fragment back, or off again, and leaves the record, stamped at a move long
//! past. GC may settle on that stamp, so that a fragment a later move left loses its grace, or a
//! position a placement names is marked.
//!
//! What is done about a record left so all the same is extra care, not support for mixed versions:
//!
//! - while a placement or a staged record names the position, GC leaves the record as it is
//!   ([`settle_all`]);
//! - once the object is removed the position may be named by a `retire:bytes:` obligation alone, and
//!   carries no mark until the drain writes one. So GC settles nothing while any obligation is
//!   present: the record's own stamp would end the removal's grace before it began;
//! - a GC pass reclaims nothing under a mark it has just written from a record (`crate::gc`,
//!   `reconcile`), so a move back that its reading of the placements missed loses no fragment to it;
//! - the next move off the position over a mark nobody can read replaces the record with its own. One
//!   that does not decode it leaves, under its exact bytes: that holds the fragment too, until a
//!   human repairs it. One the store refuses to return has no bytes to require, so there the move is
//!   held ([`Held`]).
//!
//! **Two actors settle it.** The move that wrote it tries at once ([`crate::premark`], `settle`).
//! Whatever it leaves, because it stopped, or could not tell that it landed, or nobody could read
//! the mark still, every GC pass finishes ([`settle_all`]).
//!
//! # The retirement drain's record
//!
//! The drain writes the same record at a position its obligation names whose mark nobody can read
//! (#1181, `crate::retirement`'s `unmarkable` module, which says how), so that the obligation can go
//! with the mark still there. Only GC settles that one. Four things differ from a move's:
//!
//! - **It names its obligation**, as every mark of the drain does: it is structured, its event the
//!   obligation's token, its stamp the drain's. A move's is legacy.
//! - **It waits for no obligation.** The wait above is for a stamp older than the removal, and this
//!   one is the removal's own grace. Its own obligation may still be present; the mark settling
//!   leaves is then the one the drain would have written, which it finds as its own. Were it to wait
//!   for others, an obligation held for good would keep the fragment for good.
//! - **It is claimed first.** GC may take a readable mark at an owed position for its reclaim up to
//!   the instant a record stands there, and a drain that read a mark nobody could read may write long
//!   after an operator has replaced it. So the drain first writes a **claim** ([`Record::Claim`]):
//!   while it stands GC licenses no delete there, as under any record. It states no grace. Only once
//!   the drain has read the mark again under it, and found it as unreadable as before, does the
//!   record replace the claim. A claim is the drain's for as long as its obligation is present; one
//!   left after that is spent, and GC deletes it.
//! - **It may stand under the spare key** ([`SLOTS`]), when the record under the first cannot be
//!   read: that one is left byte for byte, and goes on holding the fragment until a human repairs it.
//!
//! The drain never returns to a position it has answered for. So its record is that position's one
//! evidence from then on, as a move's is of the position it vacated: if it is damaged later, it holds
//! the fragment as any record does, and a human who clears it leaves the fragment to its mark alone.

use bytes::Bytes;
use wyrd_core::metadata::{
    decode_orphan_mark, encode_orphan_mark, orphan_key, parse_vacated_key, parse_vacated_spare_key,
    vacated_key, vacated_spare_key, value_at, OrphanMark, StoredValue, VACATED_PREFIX,
    VACATED_SPARE_PREFIX,
};
use wyrd_core::multipart::{parse_retire_key, RecordError, RetireMode};
use wyrd_traits::{CommitOutcome, DServerId, FragmentId, MetadataStore, Result, WriteBatch};

use crate::gc::{checked_page, object_name, ReferenceSet, StagedSet};

/// The most records one page of [`settle_all`]'s walk holds. A record is at most
/// [`wyrd_core::metadata::MAX_ORPHAN_EVENT_LEN`] bytes and a few fields, so what bounds a page is
/// that the walk never holds every record at once (proposal 0016 decision 4.2's rule for
/// retirement obligations, `0016:1236-1242`).
const PAGE: usize = 512;

/// One of the keys a position's settlement record may stand under.
pub(crate) struct Slot {
    prefix: &'static [u8],
    /// How [`checked_page`] names a walk of the prefix.
    walk: &'static str,
    pub(crate) key: fn(DServerId, FragmentId) -> Vec<u8>,
    parse: fn(&[u8]) -> Option<(DServerId, FragmentId)>,
}

/// Every key a position's settlement record may stand under, in the order a writer takes them and a
/// reader looks. A move writes only the first; the drain takes the second when the record under the
/// first cannot be read. A record under either holds the fragment.
pub(crate) const SLOTS: [Slot; 2] = [
    Slot {
        prefix: VACATED_PREFIX,
        walk: "settlement-record",
        key: vacated_key,
        parse: parse_vacated_key,
    },
    Slot {
        prefix: VACATED_SPARE_PREFIX,
        walk: "spare-settlement-record",
        key: vacated_spare_key,
        parse: parse_vacated_spare_key,
    },
];

/// The `orphan:` mark at a vacated position, as one read met it.
pub(crate) enum Vacated {
    /// No mark.
    Absent,
    /// A legacy or structured mark, stamped `at_millis`: any writer may replace it, under these
    /// exact bytes.
    Stamped { current: Bytes, at_millis: u64 },
    /// GC has decided to reclaim the position: no writer replaces the mark
    /// (`wyrd_core::metadata::OrphanMark`), and it evidences the vacated bytes.
    Reclaiming(Bytes),
    /// None of the three shapes: a human's, and no writer replaces it (ADR-0045 decision 3). Its
    /// bytes, and the decoder's words.
    Undecodable { current: Bytes, fault: String },
    /// The store refuses to return it, by its refusal: a human's too, with no bytes to require.
    Refused(String),
}

impl Vacated {
    /// Whether nobody can read the mark: a human's to repair, so no writer replaces it, and it
    /// evidences nothing until then.
    pub(crate) fn is_unreadable(&self) -> bool {
        matches!(self, Self::Undecodable { .. } | Self::Refused(_))
    }

    pub(crate) fn read(stored: Option<StoredValue>) -> Self {
        let current = match stored {
            None => return Self::Absent,
            Some(StoredValue::Refused(refused)) => return Self::Refused(refused.to_string()),
            Some(StoredValue::Read(current)) => current,
        };
        match decode_orphan_mark(&current) {
            Ok(mark) if mark.is_reclaiming() => Self::Reclaiming(current),
            Ok(mark) => Self::Stamped {
                current,
                at_millis: mark.orphaned_at_millis(),
            },
            Err(fault) => Self::Undecodable {
                current,
                fault: fault.to_string(),
            },
        }
    }
}

/// Why no commit may settle a [`Debt`] now, by the mark at its position.
pub(crate) enum Unsettled {
    /// The store refuses to return it, by its refusal: a human's.
    Refused(String),
    /// It is none of the three shapes, by the decoder's words: a human's too.
    Undecodable(String),
    /// It is `reclaiming`, and the grace the debt states is not known to be over: with the record
    /// gone GC would delete the fragment at once.
    WithinGrace,
}

/// One settlement record: the position it names, and the mark owed there.
pub(crate) struct Debt {
    pub(crate) dserver: DServerId,
    pub(crate) frag: FragmentId,
    /// The key it stands under, one of [`SLOTS`]'.
    record: Vec<u8>,
    /// The record's exact bytes, which every commit that settles it requires.
    value: Bytes,
    owed: OrphanMark,
}

impl Debt {
    /// The debt of a move that vacates `frag`'s position on `dserver` and would mark it `owed`.
    pub(crate) fn new(dserver: DServerId, frag: FragmentId, owed: OrphanMark) -> Self {
        Self {
            dserver,
            frag,
            record: vacated_key(dserver, frag),
            value: encode_orphan_mark(&owed),
            owed,
        }
    }

    /// Add this debt's record to `adopt`, the commit that vacates its position, over `standing`,
    /// the bytes already under the record's key.
    ///
    /// Nothing should be: the placement still names the position, and whatever last placed the
    /// fragment there deleted the record. Only a custodian older than the record would not have,
    /// and none may have run here (the module doc). One left all the same is replaced under its
    /// exact bytes, since the grace owed now is counted from this move; one that cannot be read is
    /// never rewritten: it holds the fragment as it stands,
    /// and `Err` says why it could not be read. Either way `adopt` requires what is there, so a
    /// position is never vacated over a record that has gone meanwhile. One the store refuses to
    /// return has no bytes to require, and holds the move instead ([`Held`]).
    pub(crate) fn owe(
        &self,
        adopt: WriteBatch,
        standing: Option<Bytes>,
    ) -> (WriteBatch, std::result::Result<(), String>) {
        let key = self.record.clone();
        let Some(standing) = standing else {
            let adopt = adopt.require_absent(key.clone());
            return (adopt.put(key, self.value.clone()), Ok(()));
        };
        let states = Record::decode(&standing);
        let adopt = adopt.require(key.clone(), standing);
        match states {
            Ok(_) => (adopt.put(key, self.value.clone()), Ok(())),
            Err(fault) => (adopt, Err(fault.to_string())),
        }
    }

    /// Whether the grace this debt states is over at `now_millis`, counted from the record's own
    /// stamp. The test GC puts to a stamped mark, on the same reading of the same clock (ADR-0009)
    /// and with the same `grace_window_millis` (`crate::gc`, `Sweep::judge`), so a position keeps its
    /// fragment as long under its record as it would have under the mark the record carries.
    fn grace_over(&self, now_millis: u64, grace_window_millis: u64) -> bool {
        let owed_from = self.owed.orphaned_at_millis();
        now_millis >= owed_from.saturating_add(grace_window_millis)
    }

    /// The one commit that settles this debt over `mark`, as just read: it requires the record and
    /// the mark as read, writes `fresh` where a mark is owed, and deletes the record. `fresh` is
    /// stamped at the move or later. Over a `reclaiming` mark there is such a commit only if the
    /// grace is over, which `grace_over` says: false where the caller cannot tell.
    pub(crate) fn settling(
        &self,
        mark: Vacated,
        fresh: &OrphanMark,
        grace_over: bool,
    ) -> std::result::Result<WriteBatch, Unsettled> {
        let key = orphan_key(self.dserver, self.frag);
        let batch = WriteBatch::new();
        let batch = match mark {
            Vacated::Absent => batch
                .require_absent(key.clone())
                .put(key, encode_orphan_mark(fresh)),
            // It gives the fragment all the grace it is owed, and it may be the pre-mark of a move
            // now taking the fragment back, whose adoption requires its exact bytes.
            Vacated::Stamped { current, at_millis }
                if at_millis >= self.owed.orphaned_at_millis() =>
            {
                batch.require(key, current)
            }
            Vacated::Stamped { current, .. } => batch
                .require(key.clone(), current)
                .put(key, encode_orphan_mark(fresh)),
            Vacated::Reclaiming(current) if grace_over => batch.require(key, current),
            Vacated::Reclaiming(_) => return Err(Unsettled::WithinGrace),
            Vacated::Undecodable { fault, .. } => return Err(Unsettled::Undecodable(fault)),
            Vacated::Refused(refused) => return Err(Unsettled::Refused(refused)),
        };
        Ok(batch
            .require(self.record.clone(), self.value.clone())
            .delete(self.record.clone()))
    }

    /// Whether this very record still stands. The read is bounded as every custodian read is, by
    /// the `MetadataStore` implementation's own network bound (#508/#636).
    pub(crate) async fn stands(&self, meta: &dyn MetadataStore) -> Result<bool> {
        let now = value_at(meta, &self.record).await?;
        Ok(now.is_some_and(|now| now.is(&self.value)))
    }
}

/// Why a committed move may not vacate a position: nobody can read the mark there, and the store
/// refuses to return the settlement record standing beside it. A move over such a mark leaves its
/// evidence in the record ([`Debt::owe`]), and this one has no bytes to require or to replace it
/// under, so it could be gone by the time the move lands. The move is **held**: the placement keeps
/// naming the position, which protects the fragment, and both values are left as they are (ADR-0045
/// decision 3) until a human clears the record. Only an older custodian leaves one at a position a
/// placement names, and nothing is owed under it there.
pub(crate) struct Held {
    pub(crate) dserver: DServerId,
    pub(crate) frag: FragmentId,
    /// The store's refusal of the record.
    pub(crate) fault: String,
}

impl Held {
    /// Whether a move of `frag` off `dserver` is held, asked before it writes anything. The adoption
    /// asks again of its own readings ([`crate::premark`]), which are what it commits on. One keyed
    /// read, and a second only over a refused record, each bounded as [`Debt::stands`]'s is.
    pub(crate) async fn at(
        meta: &dyn MetadataStore,
        dserver: DServerId,
        frag: FragmentId,
    ) -> Result<Option<Self>> {
        let record = value_at(meta, &vacated_key(dserver, frag)).await?;
        let Some(StoredValue::Refused(refused)) = record else {
            return Ok(None);
        };
        let mark = Vacated::read(value_at(meta, &orphan_key(dserver, frag)).await?);
        Ok(mark.is_unreadable().then(|| Self {
            dserver,
            frag,
            fault: refused.to_string(),
        }))
    }
}

/// What a settlement record says.
pub(crate) enum Record {
    /// The mark owed at the position: a legacy or structured one.
    Owed(OrphanMark),
    /// The retirement drain of the obligation at this key is about to owe one there, and owes
    /// nothing yet (the module doc).
    Claim(Vec<u8>),
}

/// A claim is this, its obligation's `retire:bytes:` key, and [`CLAIM_CLOSE`].
const CLAIM_OPEN: &[u8] = br#"{"claimed_by":""#;
const CLAIM_CLOSE: &[u8] = br#""}"#;

impl Record {
    /// The value of a claim by the drain of `obligation`, a `retire:bytes:` key.
    pub(crate) fn claim(obligation: &[u8]) -> Vec<u8> {
        [CLAIM_OPEN, obligation, CLAIM_CLOSE].concat()
    }

    /// What `value` says. No writer owes a `reclaiming` mark, GC's own decision, nor GC's observed
    /// mark, so a record that holds either says nothing; nor does a claim by anything but a key the one grammar spells, so
    /// what decodes is exactly what was written.
    pub(crate) fn decode(value: &[u8]) -> std::result::Result<Self, RecordError> {
        let malformed = |detail: &str| RecordError::MalformedRecordValue {
            namespace: "vacated:",
            detail: detail.to_owned(),
        };
        if let Some(claimed) = value.strip_prefix(CLAIM_OPEN) {
            let obligation = claimed.strip_suffix(CLAIM_CLOSE).unwrap_or(claimed);
            return match parse_retire_key(obligation) {
                Ok((RetireMode::Bytes, _)) if Self::claim(obligation) == value => {
                    Ok(Self::Claim(obligation.to_vec()))
                }
                _ => Err(malformed("it is a claim that names no obligation")),
            };
        }
        let owed = decode_orphan_mark(value)?;
        if owed.is_reclaiming() {
            return Err(malformed(
                "it carries a `reclaiming` mark, which no move owes",
            ));
        }
        if owed.is_observed() {
            return Err(malformed(
                "it carries GC's observed mark, which no move owes",
            ));
        }
        Ok(Self::Owed(owed))
    }
}

/// Whether any settlement record stands at `frag`'s position on `dserver`. Its presence is the
/// whole answer, so one that does not decode, or that the store refuses to return, stands all the
/// same. One keyed read for each of [`SLOTS`], bounded as [`Debt::stands`]'s is.
pub(crate) async fn owed_at(
    meta: &dyn MetadataStore,
    dserver: DServerId,
    frag: FragmentId,
) -> Result<bool> {
    for slot in &SLOTS {
        if value_at(meta, &(slot.key)(dserver, frag)).await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `batch`, but that it lands only while no settlement record stands at `frag`'s position on
/// `dserver`.
pub(crate) fn require_none_owed(
    batch: WriteBatch,
    dserver: DServerId,
    frag: FragmentId,
) -> WriteBatch {
    SLOTS.iter().fold(batch, |batch, slot| {
        batch.require_absent((slot.key)(dserver, frag))
    })
}

/// `batch`, and with it nothing is owed at `frag`'s position on `dserver` any more, whatever stood
/// there: a mover's pre-mark, which is fresh evidence (the module doc).
pub(crate) fn end_all_owed(batch: WriteBatch, dserver: DServerId, frag: FragmentId) -> WriteBatch {
    SLOTS
        .iter()
        .fold(batch, |batch, slot| batch.delete((slot.key)(dserver, frag)))
}

/// What one walk of the settlement records came to ([`settle_all`]).
#[derive(Default)]
pub(crate) struct Settled {
    /// Whether it settled any.
    pub(crate) any: bool,
    /// Whether it left one that a later pass may settle: its position is protected by this pass's
    /// reading of the reference classes, or may be named by a retirement still owed, or holds a
    /// `reclaiming` mark inside the fragment's grace, or the record or the mark changed under it, or
    /// it is a claim of a drain still under way.
    /// One under a mark nobody can read waits for a human instead, as that mark does, and is not
    /// counted.
    pub(crate) waiting: bool,
    /// Whether any retirement obligation is present, once a record has asked.
    retirement_owed: Option<bool>,
}

/// Settle every record a move or a drain left (the module doc), one of [`SLOTS`] after the other,
/// page by page, in key order. GC's own leg: it runs once `referenced` and `staged` have been read,
/// and then the pass's window of the `orphan:` ledger. The marks written here are stamped at their
/// moves and drains, and so may be past their grace already; that window holds none of them, so the
/// pass that writes one reclaims nothing under it.
///
/// **A mark is never written on a position a placement names.** The records are read after both
/// classes. If a class names the position, or cannot say because it is incomplete, the record is
/// left as it is: the reading may be older than the move that wrote it, so the debt may still be
/// owed. If neither does, the position was not named when they were read, and a mover that places
/// a fragment there since has deleted the record in its pre-mark, so the commit loses. (One older
/// than the record would not have: the module doc says why none may run here.)
///
/// **Nor is the position's grace taken from a removal that has not marked it yet**, should an older
/// custodian's record still stand there: the position is then named by a `retire:bytes:` obligation
/// alone (the module doc). So nothing is settled while one is present
/// ([`crate::gc::retirement_owed`]), whatever it names: an obligation can be too large to look
/// through here, and GC holds an expired lease's garbage on the same reading. It is read once, after
/// both classes and at the first record that could be settled, so a removal that commits after it is
/// still in those classes, and an obligation already drained left its marks before it went: the
/// commit requires the mark as read, and one read since shows the drain's. The retirement leg
/// drains obligations in bounded steps, and names each one it cannot drain without a human, so the
/// wait ends with the last of them (`crate::retirement`). A record under a `reclaiming` mark does
/// not wait for that: the drain of a position so marked waits for GC to finish that reclaim, which
/// GC does not do while the record stands, so the two would wait for each other for good, and
/// settling writes no mark there. Nor does the drain's own record, whose stamp is the removal's own
/// grace (the module doc).
///
/// **What that one waits for is the fragment's grace**, which another writer's `reclaiming` mark does
/// not end (the module doc). It is judged at `now_millis`, the pass's own time, with the window the
/// pass gives every orphan, so the wait ends by itself; then the record is settled under the mark's
/// exact bytes, and the pass finishes the reclaim if its window held that mark.
///
/// Every record is reached on every pass, whatever became of those before it: one that cannot be
/// settled yet is passed over, never waited for. A commit that loses is not retried here; the next
/// pass reads both again. A store fault ends the pass before it reclaims anything, with every
/// record settled before it settled for good. Each await is bounded as every custodian one is, by
/// the `MetadataStore` implementation's own network bound (#508/#636).
pub(crate) async fn settle_all(
    meta: &dyn MetadataStore,
    referenced: &ReferenceSet,
    staged: &StagedSet,
    now_millis: u64,
    grace_window_millis: u64,
) -> Result<Settled> {
    let mut settled = Settled::default();
    for slot in &SLOTS {
        let window = (now_millis, grace_window_millis);
        settle_slot(meta, slot, referenced, staged, window, &mut settled).await?;
    }
    Ok(settled)
}

/// [`settle_all`] over the records under one of [`SLOTS`]; `now_millis` and `grace_window_millis`
/// are `window`.
async fn settle_slot(
    meta: &dyn MetadataStore,
    slot: &Slot,
    referenced: &ReferenceSet,
    staged: &StagedSet,
    (now_millis, grace_window_millis): (u64, u64),
    settled: &mut Settled,
) -> Result<()> {
    let mut after: Option<Vec<u8>> = None;
    loop {
        let (page, next) =
            checked_page(meta, slot.prefix, slot.walk, after.as_deref(), PAGE).await?;
        for (key, stored) in &page {
            let position = (slot.parse)(key).filter(|&(d, f)| (slot.key)(d, f) == *key);
            let Some((dserver, frag)) = position else {
                emit_malformed_key(&object_name(key));
                continue;
            };
            let debt = match stored.decoded_with_bytes(Record::decode) {
                Ok((value, Record::Owed(owed))) => Debt {
                    dserver,
                    frag,
                    record: key.clone(),
                    value: value.clone(),
                    owed,
                },
                Ok((claim, Record::Claim(obligation))) => {
                    // The drain's, until its obligation goes. The drain has then answered for the
                    // position otherwise, and never returns to it: a token is never reused.
                    let spent = value_at(meta, &obligation).await?.is_none();
                    let drop = WriteBatch::new()
                        .require(key.clone(), claim.clone())
                        .delete(key.clone());
                    if spent && meta.commit(drop).await? == CommitOutcome::Committed {
                        settled.any = true;
                    } else {
                        settled.waiting = true;
                        emit_waiting(dserver, frag, "draining-retirement");
                    }
                    continue;
                }
                Err(fault) => {
                    emit_unreadable_record(&object_name(key), &fault);
                    continue;
                }
            };
            let mark = orphan_key(dserver, frag);
            let read = Vacated::read(value_at(meta, &mark).await?);
            let reclaiming = matches!(read, Vacated::Reclaiming(_));
            let grace_over = debt.grace_over(now_millis, grace_window_millis);
            let settling = match debt.settling(read, &debt.owed, grace_over) {
                Ok(batch) => Some(batch),
                Err(Unsettled::WithinGrace) => None,
                Err(Unsettled::Refused(fault) | Unsettled::Undecodable(fault)) => {
                    emit_unreadable_mark(&object_name(&mark), frag, &fault);
                    continue;
                }
            };
            let protection = referenced
                .protection(dserver, frag)
                .or_else(|| staged.protection(dserver, frag));
            let left = match (protection, settling) {
                (Some(reason), _) => Some(reason),
                (None, None) => Some("within-grace"),
                (None, Some(batch)) => {
                    let drains = debt.owed.retire_token().is_some();
                    let retiring = !reclaiming
                        && !drains
                        && match settled.retirement_owed {
                            Some(owed) => owed,
                            None => {
                                let owed = crate::gc::retirement_owed(meta).await?;
                                *settled.retirement_owed.insert(owed)
                            }
                        };
                    if retiring {
                        Some("retirement-owed")
                    } else {
                        match meta.commit(batch).await? {
                            CommitOutcome::Committed => None,
                            CommitOutcome::Conflict => Some("mark-changed"),
                        }
                    }
                }
            };
            match left {
                Some(reason) => {
                    settled.waiting = true;
                    emit_waiting(dserver, frag, reason);
                }
                None => {
                    settled.any = true;
                    emit_settled(dserver, frag);
                }
            }
        }
        match (next, page.into_iter().last()) {
            (Some(_), Some((last, _))) => after = Some(last),
            _ => return Ok(()),
        }
    }
}

/// Emit a record GC settled on the durability-plane seam (ADR-0011 / ADR-0012), once its commit has
/// landed: the position holds a mark at least as young as the move, or the drain, that left the
/// record, or a `reclaiming` one and the fragment's grace is over.
fn emit_settled(dserver: DServerId, frag: FragmentId) {
    tracing::info!(monotonic_counter.gc_vacated_marks_settled = 1_u64);
    tracing::info!(
        target: "wyrd.custodian.gc.audit",
        action = "settle-vacated-mark",
        dserver,
        chunk = %wyrd_traits::chunk_hex(frag.chunk),
        index = frag.index,
        "gc settled the mark of a position a move or a removal left and could not mark: the fragment there keeps its whole grace, counted from then",
    );
}

/// Emit a record GC left for a later pass on the same seam: a class protects its position (the
/// class's own reason), another writer put a `reclaiming` mark there inside the fragment's grace
/// (`within-grace`), a removal that may name it has not finished marking what it left
/// (`retirement-owed`), the record is the claim of a removal's drain under way
/// (`draining-retirement`), or the record or the mark changed after the pass read it
/// (`mark-changed`).
fn emit_waiting(dserver: DServerId, frag: FragmentId, reason: &str) {
    tracing::info!(
        target: "wyrd.custodian.gc.audit",
        action = "skip-vacated-mark",
        reason,
        dserver,
        chunk = %wyrd_traits::chunk_hex(frag.chunk),
        index = frag.index,
        "gc left the mark of a vacated position to a later pass; the settlement record stands, so nothing there is reclaimed meanwhile",
    );
}

/// Emit the mark at a vacated position that nobody can read, over a record that waits for it, on
/// the same seam: NEEDS-HUMAN. The action string the movers publish for the same mark, so one grep
/// finds both.
fn emit_unreadable_mark(mark: &str, frag: FragmentId, fault: &str) {
    tracing::warn!(monotonic_counter.gc_unreadable_vacated_marks = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.gc.audit",
        action = "unreadable-vacated-mark",
        chunk = %wyrd_traits::chunk_hex(frag.chunk),
        mark = %mark,
        fault = %fault,
        "gc cannot read the orphan mark at a position a move or a removal left; the mark is left in place and the bytes there are kept until it is repaired or cleared, and for no less than their grace, counted from then — NEEDS-HUMAN",
    );
}

/// Emit a settlement record that states no debt on the same seam: it holds the fragment at its
/// position, and is left byte for byte (ADR-0045 decision 3) — NEEDS-HUMAN. Named by its key, which
/// names the position.
fn emit_unreadable_record(record: &str, fault: &str) {
    tracing::warn!(monotonic_counter.gc_unreadable_vacated_records = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.gc.audit",
        action = "unreadable-vacated-record",
        record = %record,
        fault = %fault,
        "gc cannot read the settlement record at a position a move or a removal left; the record is left in place and the bytes at the position are kept until it is repaired or cleared — NEEDS-HUMAN",
    );
}

/// Emit a key under one of [`SLOTS`] that no writer spells on the same seam: it names no position,
/// holds nothing, and is left in place for a human.
fn emit_malformed_key(key: &str) {
    tracing::warn!(monotonic_counter.gc_malformed_vacated_keys = 1_u64);
    tracing::warn!(
        target: "wyrd.custodian.gc.audit",
        action = "malformed-vacated-key",
        key = %key,
        "gc found a settlement-record key no writer spells; it holds nothing and is left in place — operator signal",
    );
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Mutex;

    use async_trait::async_trait;
    use wyrd_core::metadata::{
        encode, inode_key, pending_key, ChunkMap, ChunkRef, EcScheme, InodeRecord, InodeState,
        PendingEntry,
    };
    use wyrd_metadata_redb::RedbMetadataStore;
    use wyrd_traits::{
        ChunkId, ChunkStore, Health, OversizedValue, ScanPage, ValueCeilingExceeded,
        MAX_VALUE_BYTES,
    };

    use super::*;
    use crate::gc::{referenced_fragments, staged_fragments};
    use crate::orphan_identity::{Marker, MARKER_KEY};
    use crate::reconciliation::Reconciled;
    use crate::{ExpiredPendingPolicy, GcContext};

    const NOW: u64 = 10_000_000;
    const GRACE: u64 = 60_000;
    /// The one D server.
    const DISK: DServerId = 1;

    /// In-memory redb, but that it refuses to return a value past the ceiling.
    struct Store(RedbMetadataStore);

    impl Store {
        /// A store GC's orphan-identity gate is open over, holding `rows`.
        async fn holding(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> Self {
            let store = Self(RedbMetadataStore::in_memory().unwrap());
            let marker = Marker::new(None, 0).expect("generation none is a marker's");
            let mut batch = WriteBatch::new().put(MARKER_KEY.to_vec(), marker.encode());
            batch.puts.extend(rows);
            store.land(batch).await;
            store
        }

        async fn land(&self, batch: WriteBatch) {
            let landed = self.0.commit(batch).await.unwrap();
            assert_eq!(landed, CommitOutcome::Committed);
        }

        async fn value(&self, key: &[u8]) -> Option<Bytes> {
            self.0.get(key).await.unwrap()
        }

        /// Whether `key` holds exactly `value`, found out by a commit that requires it and writes
        /// nothing: redb returns no value past the ceiling, but it compares one.
        async fn holds(&self, key: Vec<u8>, value: &Bytes) -> bool {
            let required = WriteBatch::new().require(key, value.clone());
            self.0.commit(required).await.unwrap() == CommitOutcome::Committed
        }

        async fn settle_at(&self, now: u64) -> Settled {
            let referenced = referenced_fragments(self).await.unwrap();
            let staged = staged_fragments(self).await.unwrap();
            settle_all(self, &referenced, &staged, now, GRACE)
                .await
                .unwrap()
        }
    }

    type Rows = Vec<(Vec<u8>, Bytes)>;

    fn refusing(rows: Rows, next: Option<Vec<u8>>) -> Result<ScanPage> {
        let (over, admissible): (Rows, Rows) = rows
            .into_iter()
            .partition(|(_, value)| value.len() > MAX_VALUE_BYTES);
        if over.is_empty() {
            return Ok((admissible, next));
        }
        let sized = |(key, value): (Vec<u8>, Bytes)| OversizedValue {
            key,
            bytes: value.len(),
        };
        Err(Box::new(ValueCeilingExceeded {
            ceiling: MAX_VALUE_BYTES,
            oversized: over.into_iter().map(sized).collect(),
            admissible,
            next,
        }))
    }

    #[async_trait]
    impl MetadataStore for Store {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            let found = self.0.get(key).await?.map(|value| (key.to_vec(), value));
            let (rows, _) = refusing(found.into_iter().collect(), None)?;
            Ok(rows.into_iter().next().map(|(_, value)| value))
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Rows> {
            refusing(self.0.scan(prefix).await?, None).map(|(rows, _)| rows)
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<ScanPage> {
            let (rows, next) = self.0.scan_page(prefix, after, limit).await?;
            refusing(rows, next)
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            self.0.commit(batch).await
        }
    }

    /// The fragments on [`DISK`]: GC reads their names and deletes them.
    struct Disk(Mutex<BTreeSet<ChunkId>>);

    #[async_trait]
    impl ChunkStore for Disk {
        async fn put_fragment(&self, id: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
            self.0.lock().unwrap().insert(id.chunk);
            Ok(())
        }

        async fn get_fragment(&self, _: FragmentId) -> Result<Option<Bytes>> {
            Ok(None)
        }

        async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
            Ok(self.0.lock().unwrap().iter().copied().map(frag).collect())
        }

        async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
            self.0.lock().unwrap().remove(&id.chunk);
            Ok(())
        }

        async fn health(&self) -> Result<Health> {
            Ok(Health::Healthy)
        }
    }

    fn frag(chunk: ChunkId) -> FragmentId {
        FragmentId { chunk, index: 0 }
    }

    fn mark(chunk: ChunkId) -> Vec<u8> {
        orphan_key(DISK, frag(chunk))
    }

    fn record(chunk: ChunkId) -> Vec<u8> {
        vacated_key(DISK, frag(chunk))
    }

    fn stamped(millis: u64) -> Bytes {
        encode_orphan_mark(&OrphanMark::legacy(millis))
    }

    /// The root of an object of one chunk, placed on `placement`.
    fn root(chunk: ChunkId, placement: Vec<DServerId>) -> (Vec<u8>, Bytes) {
        let record = InodeRecord {
            size: 5,
            chunk_map: ChunkMap::Flat(vec![ChunkRef {
                id: chunk,
                scheme: EcScheme::None,
                len: 5,
                placement,
            }]),
            state: InodeState::Committed,
            version: 1,
            modified: None,
            etag: None,
            content_type: None,
        };
        (inode_key(7), encode(&record))
    }

    /// A record nobody can read a debt from, whether it does not decode, carries GC's own decision,
    /// or is refused by the store, holds its fragment against each of GC's three deletes: of a mark
    /// past its grace, of a reclaim an earlier pass had begun, and of an expired lease's fragment. It
    /// and the mark are left byte for byte, and the pass does not certify. The fragment beside it
    /// goes, and so does each held one once the record has been cleared.
    #[tokio::test]
    async fn a_record_that_cannot_be_read_holds_its_fragment() {
        const BESIDE: ChunkId = 0x50;
        let reclaiming = OrphanMark::legacy(1_000).into_reclaiming();
        let entry = PendingEntry {
            lease_expiry_millis: 1_000,
            owner: None,
            staged: None,
        };
        for damaged in [
            Bytes::from("no mark"),
            encode_orphan_mark(&reclaiming),
            // GC's observed mark, which only GC writes and only to the ledger (#1100).
            encode_orphan_mark(&OrphanMark::observed(1_000)),
            Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]),
        ] {
            let held = [0x51, 0x52, 0x53];
            let marks = BTreeMap::from([
                (mark(0x51), stamped(1_000)),
                (mark(0x52), encode_orphan_mark(&reclaiming)),
            ]);
            let mut rows: Rows = held.map(|chunk| (record(chunk), damaged.clone())).into();
            rows.extend(marks.clone());
            rows.push((pending_key(0x53), encode(&entry)));
            rows.push((mark(BESIDE), stamped(1_000)));
            let store = Store::holding(rows).await;
            let disk = Disk(Mutex::new(BTreeSet::from([BESIDE, 0x51, 0x52, 0x53])));
            let pass = || async {
                let ctx = GcContext {
                    meta: &store,
                    fleet: &[(DISK, &disk)],
                    grace_window_millis: GRACE,
                    expired_pending: ExpiredPendingPolicy::Reclaim,
                    observation_clock: None,
                    profile: wyrd_core::multipart::Budget::shipped(),
                };
                crate::gc::reconcile(&ctx, NOW).await.unwrap()
            };

            assert_eq!(pass().await, Reconciled::Changed, "the one beside went");
            assert_eq!(pass().await, Reconciled::Partial, "the others are due");
            assert_eq!(*disk.0.lock().unwrap(), BTreeSet::from(held));
            for chunk in held {
                assert!(store.holds(record(chunk), &damaged).await, "{chunk:#x}");
                let left = store.value(&mark(chunk)).await;
                assert_eq!(left.as_ref(), marks.get(&mark(chunk)), "{chunk:#x}");
            }

            let clear = |batch: WriteBatch, chunk| batch.delete(record(chunk));
            store
                .land(held.into_iter().fold(WriteBatch::new(), clear))
                .await;
            assert_eq!(pass().await, Reconciled::Changed);
            assert_eq!(*disk.0.lock().unwrap(), BTreeSet::new());
        }
    }

    /// More records than a page holds, all but the last of them under a mark nobody can read, or
    /// stating no debt, or under a key no writer spells. The last is settled in the same pass, and
    /// none of the others is touched; none of them is a wait the next pass could end, either.
    #[tokio::test]
    async fn every_record_is_reached_whatever_is_left_before_it() {
        let last = ChunkId::from(u32::MAX);
        let mut rows: Rows = Vec::new();
        for chunk in 1_000..1_000 + 2 * PAGE as ChunkId {
            if chunk % 2 == 0 {
                rows.push((record(chunk), stamped(NOW)));
                rows.push((mark(chunk), Bytes::from("no mark")));
            } else {
                rows.push((record(chunk), Bytes::from("no record")));
            }
        }
        rows.push((b"vacated:01:77:0".to_vec(), stamped(NOW)));
        assert!(
            record(last) > record(1_000 + 2 * PAGE as ChunkId),
            "it is last"
        );
        let store = Store::holding(rows.clone()).await;
        store
            .land(WriteBatch::new().put(record(last), stamped(NOW)))
            .await;

        let settled = store.settle_at(NOW).await;

        assert!(settled.any && !settled.waiting);
        assert_eq!(store.value(&record(last)).await, None);
        assert_eq!(store.value(&mark(last)).await, Some(stamped(NOW)));
        for (key, value) in rows {
            assert_eq!(
                store.value(&key).await,
                Some(value),
                "{}",
                object_name(&key)
            );
        }
    }

    /// A record at a position a placement names, as a mover of an older custodian could leave it, is
    /// left with no mark written: one there would outlive its event. So is any record while a
    /// placement cannot be read, for it may name the position. Once neither holds it is settled.
    #[tokio::test]
    async fn a_position_that_is_named_or_may_be_is_never_marked() {
        const CHUNK: ChunkId = 0x51;
        for named in [
            root(CHUNK, vec![DISK]),
            (inode_key(7), Bytes::from("no root")),
        ] {
            let owed = (record(CHUNK), stamped(NOW));
            let store = Store::holding([owed, named]).await;

            let settled = store.settle_at(NOW).await;

            assert!(settled.waiting && !settled.any);
            assert_eq!(store.value(&mark(CHUNK)).await, None);
            assert_eq!(store.value(&record(CHUNK)).await, Some(stamped(NOW)));

            let (key, moved) = root(CHUNK, vec![DISK + 1]);
            store.land(WriteBatch::new().put(key, moved)).await;
            let settled = store.settle_at(NOW).await;
            assert!(settled.any && !settled.waiting);
            assert_eq!(store.value(&mark(CHUNK)).await, Some(stamped(NOW)));
            assert_eq!(store.value(&record(CHUNK)).await, None);
        }
    }

    /// While any removal is owed, a record waits, whatever stands at its position, and settling goes
    /// on once it has drained. Only one under a `reclaiming` mark does not wait for that: the drain
    /// would wait for the reclaim, which GC does not finish while the record stands. It waits for the
    /// fragment's grace instead, to its last millisecond, whether a removal is owed or not, and
    /// whatever the mark is stamped.
    #[tokio::test]
    async fn a_record_waits_for_a_removal_except_over_a_reclaim() {
        const CHUNK: ChunkId = 0x51;
        let obligation = b"retire:bytes:g:7:1".to_vec();
        let reclaiming = |at| encode_orphan_mark(&OrphanMark::legacy(at).into_reclaiming());
        // What stands there, and whether it is one GC is to finish.
        let marks = [
            (None, false),
            (Some(stamped(1_000)), false),
            (Some(stamped(NOW + 1)), false),
            (Some(reclaiming(1_000)), true),
            (Some(reclaiming(NOW)), true),
            (Some(reclaiming(NOW + 10 * GRACE)), true),
        ];
        for (left, reclaims) in marks {
            for (now, over) in [
                (NOW, false),
                (NOW + GRACE - 1, false),
                (NOW + GRACE, true),
                (NOW + GRACE + 1, true),
            ] {
                let at = format!("{left:?} at {now}");
                let owed = (obligation.clone(), Bytes::from("whatever it owes"));
                let rows = [(record(CHUNK), stamped(NOW)), owed];
                let marked = left.clone().map(|left| (mark(CHUNK), left));
                let store = Store::holding(rows.into_iter().chain(marked)).await;
                for drained in [false, true] {
                    if drained {
                        let drain = WriteBatch::new().delete(obligation.clone());
                        store.land(drain).await;
                    }
                    let waits = if reclaims { !over } else { !drained };
                    // The pass after the drain has nothing left to settle where this one did.
                    let settles = !waits && (drained != reclaims);

                    let settled = store.settle_at(now).await;

                    let did = (settled.waiting, settled.any);
                    assert_eq!(did, (waits, settles), "{at}, {drained}");
                    let stands = store.value(&record(CHUNK)).await.is_some();
                    assert_eq!(stands, waits, "{at}, {drained}: the record");
                    if waits || reclaims {
                        let mark = store.value(&mark(CHUNK)).await;
                        assert_eq!(mark, left, "{at}, {drained}: it is left as it is");
                    }
                }
            }
        }
    }

    /// A move over a record an older custodian left standing: one that states a debt is replaced by
    /// this move's, under its exact bytes; one that does not is pinned and left, and says why.
    #[tokio::test]
    async fn a_standing_record_is_replaced_only_if_it_can_be_read() {
        const CHUNK: ChunkId = 0x51;
        let debt = Debt::new(DISK, frag(CHUNK), OrphanMark::legacy(NOW));
        for (standing, replaced) in [(stamped(1_000), true), (Bytes::from("no record"), false)] {
            let store = Store::holding([(record(CHUNK), standing.clone())]).await;
            let read = store.value(&record(CHUNK)).await;
            let (adopt, recorded) = debt.owe(WriteBatch::new(), read);
            assert_eq!(recorded.is_ok(), replaced);

            let raced = Store::holding([(record(CHUNK), stamped(2_000))]).await;
            let lost = raced.commit(adopt.clone()).await.unwrap();
            assert_eq!(lost, CommitOutcome::Conflict, "it pins what it read");

            store.land(adopt).await;
            let left = if replaced { stamped(NOW) } else { standing };
            assert_eq!(store.value(&record(CHUNK)).await, Some(left));
        }
    }

    /// A claim names a `retire:bytes:` obligation, spelled as the one writer spells it. Nothing else
    /// is one: it says nothing, as any value but a mark that is owed does.
    #[test]
    fn a_record_states_a_debt_or_a_claim_or_nothing() {
        let session = format!("retire:bytes:s:{}:1", "a1".repeat(16));
        for obligation in ["retire:bytes:g:7:1", &session] {
            let claim = Record::claim(obligation.as_bytes());
            assert!(matches!(
                Record::decode(&claim),
                Ok(Record::Claim(by)) if by == obligation.as_bytes()
            ));
        }
        assert!(matches!(
            Record::decode(&stamped(NOW)),
            Ok(Record::Owed(owed)) if owed.orphaned_at_millis() == NOW
        ));
        let decided = encode_orphan_mark(&OrphanMark::legacy(NOW).into_reclaiming());
        for says_nothing in [
            &decided[..],
            b"",
            br#"{"claimed_by":""#,
            br#"{"claimed_by":""}"#,
            br#"{"claimed_by":"retire:bytes:g:7:1""#,
            br#"{"claimed_by":"retire:bytes:g:7:1"} "#,
            br#"{"claimed_by":"retire:bytes:g:07:1"}"#,
            br#"{"claimed_by":"retire:records:g:7:1"}"#,
            br#"{"claimed_by":"orphan:1:2:3"}"#,
        ] {
            assert!(Record::decode(says_nothing).is_err(), "{says_nothing:?}");
        }
    }

    /// Under either key, a drain's record is settled whatever obligation is present, with the stamp
    /// it carries and under its obligation's name; its claim stands, and writes nothing, for as long
    /// as its obligation does, and is deleted after that.
    #[tokio::test]
    async fn a_drains_record_waits_for_no_removal_and_its_claim_for_its_own() {
        const CHUNK: ChunkId = 0x51;
        let obligation = b"retire:bytes:g:7:1".to_vec();
        let owed = (obligation.clone(), Bytes::from("whatever it owes"));
        let debt = OrphanMark::structured(NOW, "g:7:1").unwrap();
        for slot in &SLOTS {
            let record = (slot.key)(DISK, frag(CHUNK));

            let debt = encode_orphan_mark(&debt);
            let store = Store::holding([(record.clone(), debt.clone()), owed.clone()]).await;
            let settled = store.settle_at(NOW + 1).await;
            assert!(settled.any && !settled.waiting);
            assert_eq!(store.value(&record).await, None);
            assert_eq!(store.value(&mark(CHUNK)).await, Some(debt));

            let claim = Bytes::from(Record::claim(&obligation));
            let store = Store::holding([(record.clone(), claim.clone()), owed.clone()]).await;
            let settled = store.settle_at(NOW + 10 * GRACE).await;
            assert!(settled.waiting && !settled.any);
            assert_eq!(store.value(&record).await, Some(claim));
            store
                .land(WriteBatch::new().delete(obligation.clone()))
                .await;
            let settled = store.settle_at(NOW).await;
            assert!(settled.any && !settled.waiting);
            assert_eq!(store.value(&record).await, None);
            assert_eq!(store.value(&mark(CHUNK)).await, None, "it stated no grace");
        }
    }
}
