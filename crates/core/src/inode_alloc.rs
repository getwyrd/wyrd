//! The inode allocator and the startup seed of the counter it hands ids out from (#687, #1247).
//!
//! This module owns every write of the persisted counter `meta:next_inode`
//! ([`NEXT_INODE_KEY`]): [`allocate`] hands an id out and [`seed_floor`] raises the counter at
//! startup. Both live in core so every write path (the CLI's `put`, the S3 gateway's PUT and
//! multipart Complete) and the simulator run the same code over any `MetadataStore`. Core has no
//! async runtime (ADR-0009), so the caller supplies the clock and the wait ([`AllocRuntime`]), as
//! multipart Create does ([`crate::multipart::create::CreateRuntime`]).
//!
//! # The counter is a hint
//!
//! The counter says where the next free id probably is, and nothing here trusts it. It can be
//! absent (a store an older gateway wrote, a lost key), lower than ids in use (a restore, an
//! operator's edit), at the end of the id space, or bytes that are not a number. Whatever bytes
//! a read of it returns, [`allocate`]:
//!
//! 1. **hands out only a free id**: one with no `inode:` record and no outstanding
//!    `retire:bytes:g:<id>:` obligation. A store precondition constrains one key, never a range
//!    (`wyrd_traits::Precondition`), so the two halves are checked at different points. The
//!    claim commit carries `require_absent(inode_key(id))` beside its compare-and-set on the
//!    counter, so the inode half holds **at the commit**. The obligation range is read empty
//!    after the counter read and before that commit, so that half holds **at the read**. Two
//!    writers handed one id cannot both create it: the create requires the inode key absent
//!    ([`crate::metadata::create_leased`]).
//! 2. **never returns `0` (the root) and never overflows.** Ids run from [`FIRST_ID`] to
//!    `u64::MAX - 1`. [`NO_SUCCESSOR`] is never handed out. As a counter value it means "start
//!    again from [`FIRST_ID`]", so a stray `inode:<u64::MAX>` record cannot close the id space
//!    while free ids remain (maintainer decision on #687, 2026-12-17).
//! 3. **keeps its progress in the counter.** It walks from the counter past occupied ids and
//!    commits the counter just past the id it hands out. A walk that runs long first writes the
//!    counter forward past the ids it passed (the progress write) and goes on from there. While
//!    the counter only moves under these writes, no allocation examines an id below it again.
//! 4. **is bounded by a retry budget** ([`ALLOC_BUDGET_MILLIS`]): no store call starts once the
//!    budget is spent, neither a commit nor a read, and the one call in flight runs to the
//!    backend's own deadline (every `MetadataStore` call terminates, `wyrd_traits::MetadataStore`).
//!    So an allocation returns no later than the budget plus one store call. The budget is
//!    checked before every call, because one allocation makes several: the counter read, then
//!    for each id the walk examines its `inode:` read and, for an id with no record, the
//!    obligation scan, then the commit.
//!
//! # Resets
//!
//! An absent, lowered or unparsable counter, and a counter at [`NO_SUCCESSOR`], start the walk
//! again from the reset point, so ids below the old counter are examined again. That is
//! intended: an id freed by `unlink` since then is free again and may be handed out. So is an
//! id handed out before the reset and not yet created: nothing durable is keyed by it, so it
//! can be handed out twice, and the create's `require_absent` lets one of the two writers
//! commit while the other answers `Conflict`. Re-issuing an id is safe because nothing durable
//! derives from the inode id: chunk ids come from a random epoch (ADR-0019, #1245), and a name
//! serves or overwrites only the object it binds (#1246). What survives a reset is forward
//! progress: an allocation either returns a free id or leaves the counter past every occupied
//! id it examined while it still had budget to commit, so repeated allocations walk an occupied
//! run once between two resets. A run longer than one budget can walk is not free, though: each
//! allocation that walks it fails with [`AllocBudgetSpent`], and writes fail until those
//! allocations' progress writes have carried the counter past it.
//!
//! # A counter the store refuses
//!
//! A value past the store's ceiling ([`wyrd_traits::ValueCeilingExceeded`]) comes back as no
//! bytes at all, so nothing here replaces it: a replacement's compare-and-set requires the exact
//! bytes it replaces, and one made without it could overwrite a peer's counter and hand one id to
//! two writers. The counter stays as it is until an operator repairs it, and until then
//! [`allocate`] fails closed: it returns the store's own error and writes nothing over the
//! counter. [`seed_floor`] names it on the audit seam and lets the gateway start, so what is
//! already stored is served.
//!
//! # What is left open
//!
//! After the counter is damaged, a writer that was handed id `n` **earlier** can create `n` and
//! unlink it, which installs a `retire:bytes:g:<n>:` obligation, between this allocator's range
//! read and its claim commit. The id is then handed out over that obligation. Nothing is lost:
//! the reused object's own retirement at the same version is refused by the obligation's
//! `require_absent` and answers `Conflict` until the custodian drains the old obligation.
//! Closing it needs a range precondition in the store seam (#1249).

use std::future::Future;

use bytes::Bytes;
use wyrd_traits::{BoxError, CommitOutcome, MetadataStore, Result, WriteBatch};

use crate::metadata::{inode_key, page_under, refusal_of, value_at, InodeId, RefusedValue};
use crate::multipart::{retire_generation_range, RetireMode};

/// The persisted counter: where the next allocation starts its walk.
pub const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";

/// The lowest id an allocation hands out. `0` is the root inode.
pub const FIRST_ID: InodeId = 1;

/// The one id with no successor. It is never handed out, because the counter after it would be
/// `u64::MAX + 1`. A counter holding it sends the next allocation back to [`FIRST_ID`].
pub const NO_SUCCESSOR: InodeId = InodeId::MAX;

/// The retry budget of one [`allocate`], in milliseconds of the caller's clock.
///
/// A **time budget, not an attempt count** (#427): the counter is a single hot key, so a burst
/// of N concurrent creates serialises one per round against it, and a fixed count would reject
/// the (count + 1)-th writer though the backend is healthy. Over TiKV or FoundationDB every
/// attempt is a network round trip (proposal 0015 §"Composition, not refactor" item 3).
///
/// It is a **retry** budget, not a deadline (maintainer decision on #687, 2026-12-17): no
/// commit, progress write included, starts once it is spent, and a commit in flight when it
/// runs out is not cancelled. That commit is bounded by the backend's own deadline (TiKV's
/// default is 50 s, `crates/metadata-tikv/src/lib.rs`), never by this budget. Reads follow the
/// same rule, so a slow store costs at most one call past the budget, never one per read.
pub const ALLOC_BUDGET_MILLIS: u64 = 2_000;
/// The first backoff after a lost compare-and-set.
const BASE_BACKOFF_MILLIS: u64 = 2;
/// The longest backoff between two attempts.
const MAX_BACKOFF_MILLIS: u64 = 64;
/// Cap on the backoff shift, so `1 << attempt` cannot overflow (2 ms << 5 is already
/// [`MAX_BACKOFF_MILLIS`]).
const MAX_BACKOFF_SHIFT: u32 = 5;

/// How many compare-and-sets [`seed_floor`] makes before it leaves the counter to the
/// allocator.
const SEED_ATTEMPTS: u32 = 8;

/// The caller's runtime, which core does not have (ADR-0009): the clock the allocation budget
/// is measured on, and the wait between attempts.
///
/// **One clock per lifecycle.** One allocation's budget is the whole lifecycle this clock
/// serves: it is read to set the deadline and then compared against the same source. Nothing
/// the allocation writes is stamped with it. The gateway passes tokio's monotonic clock, which
/// madsim virtualises under the simulator; the simulator passes madsim's.
pub trait AllocRuntime {
    /// Milliseconds on the caller's monotonic clock. Only differences are used.
    fn now_millis(&mut self) -> u64;

    /// Wait `millis` milliseconds before the next attempt.
    fn wait(&mut self, millis: u64) -> impl Future<Output = ()> + Send;
}

/// An [`allocate`] that spent its budget without handing out an id: the counter kept moving
/// under it, the walk past occupied ids took the whole budget, or the store was too slow to
/// make the attempt's calls within it. Whatever the walk passed in time to commit is already in
/// the counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocBudgetSpent {
    /// The budget that was spent, in milliseconds.
    pub budget_millis: u64,
}

impl std::fmt::Display for AllocBudgetSpent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "alloc_inode: could not allocate an inode within {} ms (persistent metadata \
             conflict, or no free id found in that time)",
            self.budget_millis
        )
    }
}

impl std::error::Error for AllocBudgetSpent {}

/// The counter's value when it is a number this module wrote: ASCII digits only, read as a
/// `u64`. Anything else states nothing.
///
/// One grammar for both writers, so the allocator and the seed never disagree about whether
/// the same bytes are a number. It is stricter than `str::parse::<u64>`, which also takes a
/// leading `+`: no writer emits one, so such bytes are damage.
fn parse_counter(bytes: &[u8]) -> Option<InodeId> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

/// The id a walk over `counter` starts from, or `None` when its bytes do not parse. An absent
/// counter and one at [`NO_SUCCESSOR`] both start at [`FIRST_ID`], and so does one below it.
fn start_of(counter: Option<&[u8]>) -> Option<InodeId> {
    match counter {
        None => Some(FIRST_ID),
        Some(bytes) => parse_counter(bytes).map(|next| match next {
            NO_SUCCESSOR => FIRST_ID,
            next => next.max(FIRST_ID),
        }),
    }
}

/// The id after `id` in the walk: `id + 1`, or [`FIRST_ID`] after the last id that has a
/// successor. Never `0`, never [`NO_SUCCESSOR`].
fn after(id: InodeId) -> InodeId {
    match id.checked_add(1) {
        Some(next) if next < NO_SUCCESSOR => next,
        _ => FIRST_ID,
    }
}

/// Allocate an inode id (see the module docs for what holds whatever the counter says).
///
/// Each attempt reads the counter and walks from where it points to the first free id, then
/// commits in one batch the counter's compare-and-set on the bytes it read, `require_absent` on
/// that id's `inode:` record, and the counter just past it. The walk gets half of what is left
/// of the budget; if it runs out first, the attempt commits the counter past the ids it passed
/// and the next attempt goes on from there. A lost compare-and-set backs off (capped
/// exponential) and retries. Every store call, read or commit, starts only while budget
/// remains, so the allocation returns no later than the budget plus one call.
///
/// # Errors
///
/// [`AllocBudgetSpent`] when the budget ran out, and any store error as the store raised it. One
/// of those is about the counter itself: a value the store refuses to return
/// ([`wyrd_traits::ValueCeilingExceeded`]) fails every allocation until it is repaired (the
/// module docs, *A counter the store refuses*). Bytes that are not a number fail none.
///
/// A commit whose result is unknown is returned as it is, never retried: if it landed, the id
/// it would have handed out is not used, which costs nothing.
pub async fn allocate(
    meta: &impl MetadataStore,
    runtime: &mut impl AllocRuntime,
) -> Result<InodeId> {
    let deadline = runtime.now_millis().saturating_add(ALLOC_BUDGET_MILLIS);
    // Every way out of this function, an error, a spent budget or the caller dropping the
    // future mid-call, ends at the witness's drop, which reports a replacement whose fate it
    // never learnt.
    let mut witness = DamageWitness::new(CounterWriter::Allocation);
    let mut attempt: u32 = 0;
    loop {
        if spent(runtime, deadline) {
            break;
        }
        let current = witness.read(meta).await?;
        let start = start_of(current.as_deref()).unwrap_or(FIRST_ID);
        let now = runtime.now_millis();
        let walk_until = now.saturating_add(deadline.saturating_sub(now) / 2);
        let walked = walk(meta, runtime, start, walk_until, deadline).await?;
        let (batch, next, claim) = match walked {
            Walk::Free(id) => (
                guarded(&current).require_absent(inode_key(id)),
                id + 1,
                Some(id),
            ),
            Walk::Passed { next } => (guarded(&current), next, None),
            Walk::Spent => break,
        };
        // No commit starts once the budget is spent: a walk whose last read ran past it
        // leaves what it passed to the next allocation.
        if spent(runtime, deadline) {
            break;
        }
        let batch = batch.put(NEXT_INODE_KEY.to_vec(), next.to_string().into_bytes());
        witness.replacing(current.as_ref(), next);
        let outcome = meta.commit(batch).await;
        witness.resolved(&outcome);
        match (outcome?, claim) {
            (CommitOutcome::Committed, Some(id)) => return Ok(id),
            // Progress recorded: the next attempt reads it back and walks on from there.
            (CommitOutcome::Committed, None) => continue,
            (CommitOutcome::Conflict, _) => {}
        }
        // Lost the compare-and-set, or the id's record appeared: back off (capped), but give
        // up once the backoff would run past the budget.
        let backoff = BASE_BACKOFF_MILLIS
            .saturating_mul(1u64 << attempt.min(MAX_BACKOFF_SHIFT))
            .min(MAX_BACKOFF_MILLIS);
        if runtime.now_millis().saturating_add(backoff) >= deadline {
            break;
        }
        runtime.wait(backoff).await;
        attempt = attempt.saturating_add(1);
    }
    // A lost compare-and-set over unreadable bytes is reported as "left in place" only after a
    // re-read saw them so, and that read is a store call: made only while budget remains. With
    // none left, the witness's drop reports their fate as unknown.
    if !spent(runtime, deadline) {
        witness.settle(meta).await?;
    }
    Err(AllocBudgetSpent {
        budget_millis: ALLOC_BUDGET_MILLIS,
    }
    .into())
}

/// Whether the allocation's budget is spent: checked before every store call it starts, so no
/// call starts after the deadline and only the one in flight can run past it.
fn spent(runtime: &mut impl AllocRuntime, deadline: u64) -> bool {
    runtime.now_millis() >= deadline
}

/// Where a walk ended.
enum Walk {
    /// The first id from the start that is free.
    Free(InodeId),
    /// The walk's time ran out. Every id from the start up to `next` (exclusive) was occupied.
    Passed { next: InodeId },
    /// The budget was spent before the walk's next read could start.
    Spent,
}

/// Walk from `start` to the first free id, until `walk_until`. Every id it examines after the
/// first is one it passed, so a walk that stops on time has always passed at least one.
async fn walk(
    meta: &impl MetadataStore,
    runtime: &mut impl AllocRuntime,
    start: InodeId,
    walk_until: u64,
    deadline: u64,
) -> Result<Walk> {
    let mut id = start;
    loop {
        match is_free(meta, runtime, id, deadline).await? {
            None => return Ok(Walk::Spent),
            Some(true) => return Ok(Walk::Free(id)),
            Some(false) => {}
        }
        id = after(id);
        if runtime.now_millis() >= walk_until {
            return Ok(Walk::Passed { next: id });
        }
    }
}

/// Whether `id` has no `inode:` record and no outstanding generation obligation, as two reads
/// observe it, or `None` when the budget was spent before one of them could start. The inode
/// half is pinned again at the claim commit; the obligation half holds at the range read only.
async fn is_free(
    meta: &impl MetadataStore,
    runtime: &mut impl AllocRuntime,
    id: InodeId,
    deadline: u64,
) -> Result<Option<bool>> {
    if spent(runtime, deadline) {
        return Ok(None);
    }
    // Presence is all either read asks for, so a value the store refuses as too large to read
    // occupies its id as any other does.
    if value_at(meta, &inode_key(id)).await?.is_some() {
        return Ok(Some(false));
    }
    if spent(runtime, deadline) {
        return Ok(None);
    }
    // One key is enough to know the range is not empty. A precondition cannot pin a range, so
    // an obligation installed after this read and before the claim commit is not seen (the
    // module docs, "What is left open") — deferred: #1249
    let (obligations, _) = page_under(
        meta,
        &retire_generation_range(RetireMode::Bytes, id),
        None,
        1,
    )
    .await?;
    Ok(Some(obligations.is_empty()))
}

/// A batch that lands only while the counter still holds exactly `current`.
fn guarded(current: &Option<Bytes>) -> WriteBatch {
    match current {
        Some(bytes) => WriteBatch::new().require(NEXT_INODE_KEY.to_vec(), bytes.clone()),
        None => WriteBatch::new().require_absent(NEXT_INODE_KEY.to_vec()),
    }
}

/// Raise the persisted counter so the next [`allocate`] starts at or above `floor`: the seed
/// `Gateway::recover` runs at startup, with `floor` one past the highest id the `inode:` records
/// name (`metadata::high_water_marks`).
///
/// It only moves the counter to a later start, under a compare-and-set on the bytes it read, so
/// a concurrent allocator already past `floor` wins and is left alone. An absent counter is set
/// to `floor`. One that does not parse is replaced with `floor` and attributed on the audit seam
/// (`wyrd.metadata.recovery.audit`) with what happened to it. A `floor` of [`NO_SUCCESSOR`]
/// names no id to resume from (a stray `inode:<u64::MAX>`), so it is read as [`FIRST_ID`]: a
/// readable counter stays as it is rather than being sent back to the start on every restart.
///
/// **Total and bounded** (#652, #1247). It runs before the gateway serves anything, so it never
/// fails over the counter's value. It makes at most [`SEED_ATTEMPTS`] compare-and-sets with no
/// wait between them, then returns `Ok(())` with the counter as its last read saw it. Giving
/// up costs nothing an allocation relies on: [`allocate`] neither trusts the counter nor fails
/// on bytes that do not parse, so the seed only saves the first allocation a walk.
///
/// A counter the store refuses to return ([`wyrd_traits::ValueCeilingExceeded`]) ends the seed
/// the same way: it is attributed on the audit seam, left as it is, and answered `Ok(())`. Here
/// the allocator does not make up for it: every allocation fails until the counter is repaired
/// (the module docs, *A counter the store refuses*).
///
/// # Errors
///
/// Only an error of the store itself, as the store raised it.
pub async fn seed_floor(meta: &impl MetadataStore, floor: InodeId) -> Result<()> {
    let floor = if floor == NO_SUCCESSOR {
        FIRST_ID
    } else {
        floor.max(FIRST_ID)
    };
    // As in `allocate`: however this seed ends, its future dropped mid-call included, the
    // witness's drop reports a replacement whose fate it never learnt.
    let mut witness = DamageWitness::new(CounterWriter::Recovery);
    for _ in 0..SEED_ATTEMPTS {
        let current = match witness.read(meta).await {
            Ok(current) => current,
            Err(fault) => return leave_refused(fault, floor),
        };
        // Bytes that do not parse state no start, so they never satisfy the floor.
        if start_of(current.as_deref()).is_some_and(|start| start >= floor) {
            return Ok(());
        }
        let batch = guarded(&current).put(NEXT_INODE_KEY.to_vec(), floor.to_string().into_bytes());
        witness.replacing(current.as_ref(), floor);
        let outcome = meta.commit(batch).await;
        witness.resolved(&outcome);
        if outcome? == CommitOutcome::Committed {
            return Ok(());
        }
        // Lost to a concurrent writer of the counter: re-read and re-check the floor.
    }
    if let Err(fault) = witness.settle(meta).await {
        return leave_refused(fault, floor);
    }
    tracing::warn!(
        target: "wyrd.metadata.recovery",
        action = "next-inode-seed-gave-up",
        floor,
        attempts = SEED_ATTEMPTS,
        "startup recovery could not raise the inode counter to its floor: every \
         compare-and-set lost. The gateway starts anyway; the allocator does not trust the \
         counter and repairs it on first use",
    );
    Ok(())
}

/// How the seed ends on a counter read that failed with `fault`. The store's refusal of the
/// counter's value is that value's fault, so it is attributed, warned of and left in place, and
/// the gateway starts. Any other error is the store's, and is returned unchanged.
fn leave_refused(fault: BoxError, floor: InodeId) -> Result<()> {
    let Some(refused) = refusal_of(&fault, NEXT_INODE_KEY) else {
        return Err(fault);
    };
    attribute_refused(refused);
    tracing::warn!(
        target: "wyrd.metadata.recovery",
        action = "next-inode-seed-gave-up",
        floor,
        "startup recovery could not raise the inode counter to its floor: the store refuses to \
         return the counter's value. The gateway starts anyway and serves what is stored; every \
         inode allocation fails until the counter is repaired",
    );
    Ok(())
}

/// Attribute a counter the store refuses to return, on the seam and under the action
/// [`DamageWitness::attribute`] uses. There are no bytes to quote and none that will replace them,
/// so the event carries the value's length and why it was refused instead.
fn attribute_refused(refused: RefusedValue) {
    tracing::warn!(monotonic_counter.recovery_unreadable_inode_counter = 1_u64);
    tracing::warn!(
        target: "wyrd.metadata.recovery.audit",
        action = "unreadable-next-inode-counter",
        key = %NEXT_INODE_KEY.escape_ascii(),
        detail = %refused,
        unreadable_len = refused.bytes,
        writer = CounterWriter::Recovery.name(),
        outcome = COUNTER_REFUSED,
        "the store refuses to return the persisted inode counter, so nothing can replace it under \
         a compare-and-set: it is attributed here and left in place. The gateway starts, and \
         every inode allocation fails until the counter is repaired",
    );
}

/// How many bytes of an unreadable counter the audit event quotes: enough to recognise a torn
/// counter, never a log flood (the seam sets no ceiling on a value's size). The full length is
/// reported beside it.
const DAMAGED_COUNTER_QUOTE_BYTES: usize = 64;

/// The `outcome` when startup recovery's compare-and-set replaced the unreadable bytes.
const COUNTER_REPLACED: &str = "replaced-by-this-recovery";
/// The `outcome` when an allocation's compare-and-set replaced them.
const COUNTER_REPLACED_BY_ALLOCATION: &str = "replaced-by-this-allocation";
/// The `outcome` when the bytes were gone at the writer's next read: another writer replaced
/// them, so this one changed nothing. An audit record that claims a repair no one made sends
/// an operator looking for it.
const COUNTER_SUPERSEDED: &str = "superseded-by-a-concurrent-writer";
/// The `outcome` when the writer gave up and a re-read after its last lost compare-and-set
/// still found the bytes. The next allocation repairs them.
const COUNTER_LEFT_IN_PLACE: &str = "left-in-place";
/// The `outcome` when the writer cannot say: the replacing commit returned an error (a
/// `CommitUnknownResult` may have landed), the writer gave up with no budget left to re-read or
/// stopped on a store error, or it was dropped mid-call (a client hung up on the PUT).
const COUNTER_OUTCOME_UNKNOWN: &str = "outcome-unknown";
/// The `outcome` for a counter the store refuses to return. Unlike [`COUNTER_LEFT_IN_PLACE`], no
/// later allocation repairs it: an operator has to.
const COUNTER_REFUSED: &str = "left-in-place-refused-by-the-store";

/// Which of the two counter writers met an unreadable value.
#[derive(Debug, Clone, Copy)]
enum CounterWriter {
    Recovery,
    Allocation,
}

impl CounterWriter {
    fn name(self) -> &'static str {
        match self {
            CounterWriter::Recovery => "recovery",
            CounterWriter::Allocation => "allocation",
        }
    }

    fn replaced(self) -> &'static str {
        match self {
            CounterWriter::Recovery => COUNTER_REPLACED,
            CounterWriter::Allocation => COUNTER_REPLACED_BY_ALLOCATION,
        }
    }
}

/// Attributes each unreadable counter value a writer tries to replace **once**, with what
/// happened to it, after that is known. Attributing before the commit resolves would have a
/// losing writer claim a repair it never made, and attributing every lost attempt would hand
/// an operator several obligations for one stored value.
///
/// **Cancellation-safe.** A value is held from the moment the compare-and-set that replaces it
/// is about to start, so a writer dropped while that commit is in flight (a client that hangs
/// up mid-PUT drops the allocation) still reports it: [`Drop`] attributes whatever is held as
/// [`COUNTER_OUTCOME_UNKNOWN`], since the replacement may have landed. Every other report takes
/// the value out first, so a writer that finishes never reports it twice.
struct DamageWitness {
    writer: CounterWriter,
    /// An unreadable value this writer is replacing, or lost a compare-and-set over, with the
    /// value it tried to write, until its fate is known.
    unresolved: Option<(Bytes, InodeId)>,
}

impl DamageWitness {
    fn new(writer: CounterWriter) -> Self {
        Self {
            writer,
            unresolved: None,
        }
    }

    /// Read the counter for the writer's next attempt. Any answer about the value under the key
    /// settles the fate of a value held from the attempt before, a refusal to return it too: the
    /// held bytes were returned once, so a refused value is not them.
    async fn read(&mut self, meta: &impl MetadataStore) -> Result<Option<Bytes>> {
        let read = meta.get(NEXT_INODE_KEY).await;
        match &read {
            Ok(current) => self.observe(current.as_ref()),
            Err(fault) if refusal_of(fault, NEXT_INODE_KEY).is_some() => self.observe(None),
            Err(_) => {}
        }
        read
    }

    /// What a fresh read of the counter found: an unresolved value that is no longer there was
    /// replaced by someone else.
    fn observe(&mut self, current: Option<&Bytes>) {
        if let Some((bytes, wrote)) = self.unresolved.take() {
            if current == Some(&bytes) {
                self.unresolved = Some((bytes, wrote));
            } else {
                self.attribute(&bytes, wrote, COUNTER_SUPERSEDED);
            }
        }
    }

    /// A compare-and-set over `current` that writes `wrote` is about to start. From here until
    /// [`Self::resolved`], unreadable `current` bytes are held, so a drop reports them.
    ///
    /// Called right after [`Self::observe`] of the same read, which leaves held only a value
    /// equal to `current`, so nothing held is overwritten unreported.
    fn replacing(&mut self, current: Option<&Bytes>, wrote: InodeId) {
        if let Some(bytes) = current.filter(|bytes| parse_counter(bytes).is_none()) {
            self.unresolved = Some((bytes.clone(), wrote));
        }
    }

    /// How the compare-and-set [`Self::replacing`] announced resolved. A lost one stays held:
    /// the next read, or the re-read on giving up, says what happened to the bytes.
    fn resolved(&mut self, outcome: &Result<CommitOutcome>) {
        let outcome = match outcome {
            Ok(CommitOutcome::Conflict) => return,
            Ok(CommitOutcome::Committed) => self.writer.replaced(),
            Err(_) => COUNTER_OUTCOME_UNKNOWN,
        };
        if let Some((bytes, wrote)) = self.unresolved.take() {
            self.attribute(&bytes, wrote, outcome);
        }
    }

    /// The writer gives up: re-read the counter and report a held value as left in place only
    /// if the read still finds it. The value stays held across the read, so a writer dropped
    /// mid-read still reports it. An error is the re-read's own, for the writer to answer.
    async fn settle(&mut self, meta: &impl MetadataStore) -> Result<()> {
        let Some(held) = self.unresolved.as_ref().map(|(bytes, _)| bytes.clone()) else {
            return Ok(());
        };
        let now = meta.get(NEXT_INODE_KEY).await;
        let outcome = match &now {
            Ok(now) if now.as_ref() == Some(&held) => COUNTER_LEFT_IN_PLACE,
            Ok(_) => COUNTER_SUPERSEDED,
            // Not the held bytes: those were returned once.
            Err(fault) if refusal_of(fault, NEXT_INODE_KEY).is_some() => COUNTER_SUPERSEDED,
            Err(_) => COUNTER_OUTCOME_UNKNOWN,
        };
        if let Some((bytes, wrote)) = self.unresolved.take() {
            self.attribute(&bytes, wrote, outcome);
        }
        now.map(drop)
    }

    /// Attribute a counter value that does not parse, on the durability plane's audit seam:
    /// the seam and shape the `inode:` walk uses for a row it cannot account for
    /// (`metadata::high_water_marks`).
    ///
    /// The key and the quoted bytes are rendered with [`slice::escape_ascii`], not
    /// `String::from_utf8_lossy`: lossy rendering maps every invalid byte onto one replacement
    /// character, so two damaged values would print the same. Escaping is injective.
    fn attribute(&self, value: &[u8], repair_to: InodeId, outcome: &str) {
        let quote = &value[..value.len().min(DAMAGED_COUNTER_QUOTE_BYTES)];
        tracing::warn!(monotonic_counter.recovery_unreadable_inode_counter = 1_u64);
        tracing::warn!(
            target: "wyrd.metadata.recovery.audit",
            action = "unreadable-next-inode-counter",
            key = %NEXT_INODE_KEY.escape_ascii(),
            unreadable = %quote.escape_ascii(),
            unreadable_len = value.len(),
            repair_to,
            writer = self.writer.name(),
            outcome,
            "the persisted inode counter does not parse as a u64: it is attributed here with \
             the bytes it held and the value meant to replace them, and `outcome` says whether \
             this writer replaced them, a concurrent writer did, they were left in place, or \
             the writer cannot tell. One damaged key neither stops the gateway from starting \
             nor leaves it write-dead",
        );
    }
}

impl Drop for DamageWitness {
    /// The writer stopped without learning a held value's fate: it returned an error, gave up
    /// with no budget left to re-read, or was dropped mid-call. The replacement may have
    /// landed, so the fate is unknown, and the value is still attributed with the bytes it held.
    fn drop(&mut self) {
        if let Some((bytes, wrote)) = self.unresolved.take() {
            self.attribute(&bytes, wrote, COUNTER_OUTCOME_UNKNOWN);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digits(id: InodeId) -> Vec<u8> {
        id.to_string().into_bytes()
    }

    /// `allocate` commits the counter as `id + 1`, so `id` must never be [`NO_SUCCESSOR`]. Two
    /// guards keep it off: a counter holding it starts the walk again from [`FIRST_ID`], and
    /// the walk never steps onto it.
    #[test]
    fn the_walk_never_starts_at_or_steps_onto_the_id_with_no_successor() {
        assert_eq!(start_of(Some(&digits(NO_SUCCESSOR))), Some(FIRST_ID));
        assert_eq!(
            start_of(Some(&digits(NO_SUCCESSOR - 1))),
            Some(NO_SUCCESSOR - 1)
        );
        assert_eq!(after(NO_SUCCESSOR - 2), NO_SUCCESSOR - 1);
        assert_eq!(after(NO_SUCCESSOR - 1), FIRST_ID);
        assert_eq!(after(NO_SUCCESSOR), FIRST_ID);
    }

    /// The other resets: absent, zero (the root) and unparsable counters.
    #[test]
    fn a_counter_that_names_no_usable_id_starts_at_the_first_id_or_states_nothing() {
        assert_eq!(start_of(None), Some(FIRST_ID));
        assert_eq!(start_of(Some(b"0")), Some(FIRST_ID));
        assert_eq!(start_of(Some(b"7")), Some(7));
        assert_eq!(start_of(Some(b"+7")), None);
        assert_eq!(start_of(Some(b"")), None);
        assert_eq!(start_of(Some(b"not-a-number")), None);
        assert_eq!(start_of(Some(b"18446744073709551616")), None);
        assert_eq!(after(0), FIRST_ID);
    }

    /// Only the refusal of the counter's own value lets the seed end `Ok`. Any other error, a
    /// refusal that names another key included, is the store's and comes back.
    #[test]
    fn the_seed_answers_ok_only_to_a_refusal_of_the_counter() {
        let refusal = |key: &[u8]| {
            BoxError::from(wyrd_traits::ValueCeilingExceeded {
                ceiling: 10,
                oversized: vec![wyrd_traits::OversizedValue {
                    key: key.to_vec(),
                    bytes: 11,
                }],
                admissible: Vec::new(),
                next: None,
            })
        };
        assert!(leave_refused(refusal(NEXT_INODE_KEY), 5).is_ok());
        for fault in [refusal(b"inode:1"), "the store is down".into()] {
            let raised = fault.to_string();
            let returned = leave_refused(fault, 5).expect_err("not the counter's fault");
            assert_eq!(returned.to_string(), raised);
        }
    }
}
