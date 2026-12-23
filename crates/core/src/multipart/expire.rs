//! The operator's **expiry authorization** of a `Completed` multipart session — FU-6's second verb
//! (#1019), the exit for the one state the first verb cannot reach (`0016:1891-1908`,
//! `:1986-1998`).
//!
//! The reaper's clock guard declines to judge a session stamped under a clock it does not own,
//! and a `Completed` session's tombstone window is measured from that session's own
//! `completed_at_millis` (`0016:2206-2210`). Under a foreign clock that window can never be
//! judged, and abort does not apply to a terminal session, so the session would keep its record
//! and its admission slot for good (`0016:255-262`). [`operator_expire`] is the operator
//! supplying the judgment the clock cannot: it records an authorization on the session record
//! ([`SessionState::Completed::operator_expiry_authorized`]), and the retirement drain's ordinary
//! terminal delete then ends the session — the `Completed ∧ foreign ∧ authorized` term of
//! `0016:2211-2213`, judged where it is consumed
//! (`crates/custodian/src/retirement/sessions.rs`, `terminal`).
//!
//! | Read | Answer | Written |
//! |---|---|---|
//! | `Completed@E`, foreign, unauthorized | [`OperatorExpireOutcome::Authorized`] | `require(mpu:<id> == bytes read)`; put the session with the authorization ([`SessionRecord::expiry_authorized`]) |
//! | `Completed@E`, already authorized | [`OperatorExpireOutcome::AlreadyAuthorized`] | nothing |
//! | `Completed@E` under [`WALL_CLOCK_SOURCE`] | [`OperatorExpireOutcome::LocalClock`] | nothing |
//! | `Open`, `Completing`, `Aborting` | [`OperatorExpireOutcome::NotCompleted`] | nothing |
//! | no record | [`OperatorExpireOutcome::NoSuchUpload`] | nothing |
//!
//! # It deletes nothing
//!
//! The verb writes one annotation and ends there. Deleting the record, its `slot:` records and
//! releasing the `mpuctl` slot stay the terminal delete's, with every precondition that delete
//! has: the session's exact bytes, no `retire:` obligation naming it, and its owned `sidx:`
//! range observed empty — on the drain's own schedule.
//!
//! # The local clock, and why it is checked here and again where it is consumed
//!
//! A `Completed` session under [`WALL_CLOCK_SOURCE`] — the clock the deployed reaper is built
//! with (`crates/server/src/custodian.rs`, `reaper_pass`) — has a window the reaper can judge, so
//! the verb refuses it: authorizing every tombstone is not what the verb is for. That check is
//! the operator's guard rail, not the protocol's. Decode accepts the authorization on a
//! `Completed` record under any clock, and the terminal delete honours it only for a session
//! foreign to the reaper running that step, so an authorization a restore or a hand edit left on
//! a locally-clocked record ends nothing.
//!
//! # The commit is a CAS on the session's exact bytes
//!
//! Every session transition requires the record's exact current bytes (the record's
//! *Serialization identity*), and this one more than most: the session's only other writer
//! once it is `Completed` is the terminal delete, which **deletes** it. A put without
//! `require(mpu:<id> == read)` that lost the race to that delete would resurrect the session —
//! a record with no slot, no admission count and nothing to delete it again.
//!
//! # A commit that did not say `Committed`
//!
//! As [`super::abort::operator_abort`] does, the verb runs at most [`EXPIRE_ROUNDS`] commits and
//! after each one reads the session again and answers from what it finds:
//!
//! * **`Conflict`**: the record moved — a rival expiry authorized it, which answers
//!   [`OperatorExpireOutcome::AlreadyAuthorized`], or the terminal delete removed it, which
//!   answers [`OperatorExpireOutcome::NoSuchUpload`] — or a conflict no read explains (TiKV's
//!   locking read meeting another writer's lock) left it as it was, which spends a round.
//! * **[`CommitUnknownResult`]**: never read as `Conflict`. A read that finds the session exactly
//!   as a commit of this verb leaves it is [`OperatorExpireOutcome::AuthorizedUnattributed`],
//!   since a rival expiry of the same bytes leaves it the same; no record, while such a commit is
//!   unsettled, is [`OperatorExpireOutcome::AbsentAfterDoubt`], since the terminal delete may have
//!   ended the session it authorized. Only a commit the store acknowledged is
//!   [`OperatorExpireOutcome::Authorized`].
//!
//! The doubt is kept as [`super::abort::abort_session`] keeps it: a commit that may still land is
//! held until a read finds the session no longer the bytes it requires, and an out-of-flight one
//! until any read succeeds. A commit a read has shown can never land no longer counts as this
//! expiry's: an authorization found after it is a rival's,
//! [`OperatorExpireOutcome::AlreadyAuthorized`]. A verb that stops in doubt returns
//! [`ExpireError::InDoubt`], never an answer it did not read.
//!
//! # Runtime-free (ADR-0009)
//!
//! Core reads no clock, draws no randomness and never sleeps here. The authorization stamps no
//! time: the record carries the session's own `created_at_millis`, `clock_source` and
//! `completed_at_millis` unchanged, and a round that lost is retried at once.

use std::fmt;

use bytes::Bytes;
use wyrd_traits::{BoxError, CommitOutcome, CommitUnknownResult, MetadataStore, WriteBatch};

use super::abort::ABORT_ROUNDS;
use super::{
    decode_session_record, mpu_key, RecordError, SessionRecord, SessionState, UploadId,
    WALL_CLOCK_SOURCE,
};
use crate::metadata::{self, StoredValue};

/// How many commits one [`operator_expire`] makes at most: [`ABORT_ROUNDS`], the operator abort's
/// budget.
///
/// A `Completed` session moves only twice more in its life — authorized, then deleted — and either
/// move ends the verb at the read after it. So a round is spent only by what spends one without
/// moving the session: a conflict no read explains, and a commit whose outcome the store could not
/// report and a read then found unapplied. Those share the operator abort's budget for the same
/// two causes. It bounds the work one expiry does, not its correctness: one that spends it ends
/// with an error that says whether a commit of it may still land.
pub const EXPIRE_ROUNDS: u32 = ABORT_ROUNDS;

/// What an operator expiry ([`operator_expire`]) answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorExpireOutcome {
    /// A commit of this expiry the store acknowledged: the `Completed@epoch` session carries the
    /// authorization.
    Authorized {
        /// The session's epoch, unchanged by the authorization.
        epoch: u64,
    },
    /// The session carries the authorization exactly as a commit of this expiry leaves it, found
    /// by a read after a commit of it whose outcome the store could not report. A rival expiry
    /// of the same bytes leaves the same record, so this does not say whose commit landed.
    AuthorizedUnattributed {
        /// The epoch read.
        epoch: u64,
    },
    /// The session already carried the authorization when read — on the first read, or after a
    /// commit of this expiry lost to a rival one, or after every commit of it whose outcome the
    /// store could not report was shown by a read never to land. Nothing of this expiry was
    /// written.
    AlreadyAuthorized {
        /// The epoch read.
        epoch: u64,
    },
    /// The session is not `Completed`: expiry does not apply. Nothing was written.
    NotCompleted {
        /// The state read: `Open`, `Completing` or `Aborting`.
        state: &'static str,
        /// The epoch read.
        epoch: u64,
    },
    /// The session is `Completed` under the clock the deployed reaper owns
    /// ([`WALL_CLOCK_SOURCE`]), so its tombstone window is judged by the custodian: there is
    /// nothing for an operator to authorize. Nothing was written.
    LocalClock {
        /// The session's `clock_source`.
        clock_source: String,
        /// The epoch read.
        epoch: u64,
    },
    /// No `mpu:<id>` record, with nothing of this expiry in doubt. Nothing was written.
    NoSuchUpload,
    /// No `mpu:<id>` record, read while a commit of this expiry whose outcome the store could not
    /// report may have landed unseen: the terminal delete may have ended the session it
    /// authorized since. Not "nothing was written".
    AbsentAfterDoubt,
}

/// An operator expiry that ended with neither an answer nor a refusal.
///
/// # Error class
///
/// [`wyrd_traits::classify`] reads [`Self::InDoubt`] as
/// [`ErrorClass::Indeterminate`](wyrd_traits::ErrorClass::Indeterminate), whatever stopped the
/// expiry: its [`source`](std::error::Error::source) is the store's own [`CommitUnknownResult`].
/// [`Self::Stopped`] keeps its cause's class.
#[derive(Debug)]
pub enum ExpireError {
    /// A commit of this expiry may have landed, or may still land, and the expiry stopped before a
    /// read could say which. Never "nothing was written".
    InDoubt(Box<ExpireInDoubt>),
    /// The expiry stopped, and no commit of it is in doubt: none landed, and none can land later.
    Stopped {
        /// The upload the expiry was for.
        upload_id: UploadId,
        /// What stopped it.
        cause: ExpireStop,
    },
}

/// What an [`ExpireError::InDoubt`] reports.
#[derive(Debug)]
pub struct ExpireInDoubt {
    /// The upload whose authorization is in doubt.
    pub upload_id: UploadId,
    /// Whether a commit of this expiry may still be applied **after** it returned
    /// ([`CommitUnknownResult::may_still_commit`]). Once one said so, only a read that found the
    /// session moved clears it.
    pub may_still_commit: bool,
    /// The store's report of the unknown outcome that keeps the doubt: the first that said
    /// `may_still_commit`, or else the latest one no successful read has settled. It is the
    /// error's [`source`](std::error::Error::source).
    pub outcome: CommitUnknownResult,
    /// What stopped the expiry before it could settle the doubt.
    pub cause: ExpireStop,
}

/// What stopped an expiry ([`ExpireError::Stopped`], [`ExpireInDoubt::cause`]).
#[derive(Debug)]
pub enum ExpireStop {
    /// All [`EXPIRE_ROUNDS`] commits were made and the session was still `Completed` without the
    /// authorization.
    RoundsSpent {
        /// Commits made.
        rounds: u32,
    },
    /// The stored `mpu:` value is not a valid session record (ADR-0045).
    Record(RecordError),
    /// A store operation failed.
    Store(BoxError),
}

impl fmt::Display for ExpireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InDoubt(doubt) => write!(
                f,
                "multipart expiry: upload {} is in doubt: an authorization commit of this expiry \
                 {}; re-read the session to learn whether it is authorized ({})",
                doubt.upload_id,
                if doubt.may_still_commit {
                    "may still be applied"
                } else {
                    "may have been applied"
                },
                doubt.cause,
            ),
            Self::Stopped { upload_id, cause } => write!(
                f,
                "multipart expiry: upload {upload_id}: {cause}; no authorization commit of this \
                 expiry is in doubt (none landed, and none can land later)"
            ),
        }
    }
}

impl fmt::Display for ExpireStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RoundsSpent { rounds } => write!(
                f,
                "all {rounds} commit rounds were spent and the session is still not authorized"
            ),
            Self::Record(torn) => write!(f, "the stored session record is invalid: {torn}"),
            Self::Store(fault) => write!(f, "store fault: {fault}"),
        }
    }
}

impl std::error::Error for ExpireError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            // The unknown outcome, never the stop cause: a doubtful expiry must read
            // `Indeterminate` even when a transient fault is what stopped it.
            Self::InDoubt(doubt) => Some(&doubt.outcome),
            Self::Stopped { cause, .. } => match cause {
                ExpireStop::Record(torn) => Some(torn),
                ExpireStop::Store(fault) => Some(fault.as_ref()),
                ExpireStop::RoundsSpent { .. } => None,
            },
        }
    }
}

/// **The operator expiry** (FU-6's second verb, `0016:1905-1908`): authorize the terminal delete
/// of the `Completed` session `upload_id` names, for the operator to run where no clock will
/// judge its tombstone window — a session stamped under a clock other than
/// [`WALL_CLOCK_SOURCE`], the one the deployed reaper owns. The module doc's table says what each
/// state answers; `wyrd mpu expire` (`crates/server/src/cli.rs`) is its caller.
///
/// One commit a round: `require(mpu:<id> == bytes read)` and the put of
/// [`SessionRecord::expiry_authorized`], at most [`EXPIRE_ROUNDS`] of them, each followed by a
/// read of the session that the next round answers from (module doc, *A commit that did not say
/// `Committed`*).
///
/// # Termination
///
/// At most [`EXPIRE_ROUNDS`] commits, each followed by one read, after one first read. Each store
/// call is bounded by the store's own contract (every operation terminates,
/// `crates/traits/src/lib.rs`, "Operational envelope").
///
/// **Not cancel-safe once a commit is sent.** Dropping the future after that can leave an
/// authorization that lands with no answer naming it; the drain then ends the session as it would
/// after any authorization. Bound an expiry through the store's own deadlines, never by dropping
/// the future: a commit the store abandons at its deadline comes back as a
/// [`CommitUnknownResult`], which this function reports.
pub async fn operator_expire(
    store: &impl MetadataStore,
    upload_id: &UploadId,
) -> Result<OperatorExpireOutcome, ExpireError> {
    let key = mpu_key(upload_id);
    let mut doubt = Doubt::default();
    let mut rounds = 0u32;
    // Nothing is in doubt yet, so this read has nothing to settle, and any error of it ends the
    // expiry.
    let mut found = match store.get(&key).await {
        Ok(found) => found.map(StoredValue::Read),
        Err(fault) => return Err(doubt.end(upload_id, ExpireStop::Store(fault))),
    };
    loop {
        // `found` is always the result of a read that succeeded, or that the store refused over
        // the value itself. Both questions are asked of the doubt before this read settles it.
        let landed = doubt.landed(found.as_ref());
        let in_doubt = doubt.may_have_landed();
        doubt.settle(found.as_ref());
        let Some(read) = found else {
            return Ok(if in_doubt {
                OperatorExpireOutcome::AbsentAfterDoubt
            } else {
                OperatorExpireOutcome::NoSuchUpload
            });
        };
        let decoded = read
            .into_bytes("mpu:")
            .and_then(|read| Ok((decode_session_record(&read)?, read)));
        let (record, read) = match decoded {
            Ok(decoded) => decoded,
            Err(torn) => return Err(doubt.end(upload_id, ExpireStop::Record(torn))),
        };
        let authorized = match plan(&record) {
            Plan::Answer(answer) => return Ok(answer),
            Plan::Authorized if landed => {
                return Ok(OperatorExpireOutcome::AuthorizedUnattributed {
                    epoch: record.epoch(),
                })
            }
            Plan::Authorized => {
                return Ok(OperatorExpireOutcome::AlreadyAuthorized {
                    epoch: record.epoch(),
                })
            }
            Plan::Commit(authorized) => authorized,
        };
        if rounds == EXPIRE_ROUNDS {
            return Err(doubt.end(upload_id, ExpireStop::RoundsSpent { rounds }));
        }
        rounds += 1;
        let put = metadata::encode(&*authorized);
        let batch = WriteBatch::new()
            .require(key.clone(), read.clone())
            .put(key.clone(), put.clone());
        match store.commit(batch).await {
            Ok(CommitOutcome::Committed) => {
                return Ok(OperatorExpireOutcome::Authorized {
                    epoch: authorized.epoch(),
                })
            }
            // The record moved, or a conflict no read explains left it as it was: the read below
            // says which, and the next round answers from it.
            Ok(CommitOutcome::Conflict) => {}
            Err(fault) => {
                let Some(unknown) = fault.downcast_ref::<CommitUnknownResult>() else {
                    // A definite failure of this commit; an earlier commit's doubt still stands.
                    return Err(doubt.end(upload_id, ExpireStop::Store(fault)));
                };
                doubt.observe(unknown, &read, put);
            }
        }
        // A value the store refuses as too large to read settles the doubt as any damaged record
        // does: it is neither what a commit of this expiry put nor what it required.
        found = match metadata::value_at(store, &key).await {
            Ok(found) => found,
            Err(fault) => return Err(doubt.end(upload_id, ExpireStop::Store(fault))),
        };
    }
}

/// What one round of [`operator_expire`] does with the session it read.
enum Plan {
    /// Answer with this, writing nothing.
    Answer(OperatorExpireOutcome),
    /// The session already carries the authorization: write nothing, and answer whose it may be.
    Authorized,
    /// Commit this record — the session read, with the authorization. Boxed: the record is far
    /// larger than any answer.
    Commit(Box<SessionRecord>),
}

/// The module doc's table, for one read of the session.
fn plan(record: &SessionRecord) -> Plan {
    let epoch = record.epoch();
    // `None` for every state but `Completed`.
    let Some(authorized) = record.expiry_authorized() else {
        return Plan::Answer(OperatorExpireOutcome::NotCompleted {
            state: state_name(record.state()),
            epoch,
        });
    };
    if record.clock_source() == WALL_CLOCK_SOURCE {
        return Plan::Answer(OperatorExpireOutcome::LocalClock {
            clock_source: record.clock_source().to_owned(),
            epoch,
        });
    }
    if record.is_expiry_authorized() {
        return Plan::Authorized;
    }
    Plan::Commit(Box::new(authorized))
}

/// `state`'s `kind`, as the record spells it.
const fn state_name(state: &SessionState) -> &'static str {
    match state {
        SessionState::Open {} => "Open",
        SessionState::Completing { .. } => "Completing",
        SessionState::Aborting {} => "Aborting",
        SessionState::Completed { .. } => "Completed",
    }
}

/// What this expiry knows about its own commits whose outcome the store could not report —
/// [`super::abort`]'s doubt, for a commit that puts one record.
#[derive(Debug, Default)]
struct Doubt {
    /// Each such commit that may have landed unseen or may still land. Finding one's put at
    /// `mpu:<id>` is finding that a commit of this expiry, or a rival one of the same bytes,
    /// landed. A commit a read has shown can never land is dropped ([`Self::settle`]), so a rival
    /// authorization found after it is not taken for this expiry's.
    puts: Vec<Attempt>,
    /// **Held**: the first outcome that said `may_still_commit`, with the session bytes its batch
    /// requires. Only a read that finds the session no longer those bytes clears it.
    held: Option<(CommitUnknownResult, Bytes)>,
    /// **Unsettled**: the latest out-of-flight outcome no successful read has followed yet.
    unsettled: Option<CommitUnknownResult>,
}

/// One commit of this expiry whose outcome the store could not report.
#[derive(Debug)]
struct Attempt {
    /// The session record it puts, encoded: the authorized record.
    put: Bytes,
    /// The session bytes its batch requires, while the store said it may still commit
    /// ([`CommitUnknownResult::may_still_commit`]): it can land only while the session is still
    /// those bytes. `None` for a commit out of flight, which can land no later than the read
    /// that follows it.
    in_flight_on: Option<Bytes>,
}

impl Doubt {
    fn observe(&mut self, outcome: &CommitUnknownResult, required: &Bytes, put: Bytes) {
        self.puts.push(Attempt {
            put,
            in_flight_on: outcome.may_still_commit.then(|| required.clone()),
        });
        if !outcome.may_still_commit {
            self.unsettled = Some(outcome.clone());
        } else if self.held.is_none() {
            self.held = Some((outcome.clone(), required.clone()));
        }
    }

    /// Whether a read that found `found` found a commit of this expiry landed.
    fn landed(&self, found: Option<&StoredValue>) -> bool {
        found.is_some_and(|found| self.puts.iter().any(|attempt| found.is(&attempt.put)))
    }

    /// Whether a commit of this expiry may have landed unseen: one may still land (`held`), or
    /// one out of flight has no successful read after it (`unsettled`). Asked before
    /// [`Self::settle`], a read that then finds no record cannot say that commit never landed:
    /// the terminal delete removes an authorized session.
    fn may_have_landed(&self) -> bool {
        self.held.is_some() || self.unsettled.is_some()
    }

    /// A successful read of `mpu:<id>` that found `found`: no out-of-flight commit is unsettled
    /// any more, and a held commit whose required bytes are gone can never land.
    ///
    /// A read that found none of [`Self::puts`] also drops every commit it shows can never land:
    /// one out of flight, which did not land before this read (an authorized session is never
    /// written back, only deleted) and cannot land after it; and one still in flight on
    /// bytes the session no longer is. A commit still in flight on the bytes found stays: it may
    /// yet land, and a later read that finds its put cannot tell it from a rival's.
    fn settle(&mut self, found: Option<&StoredValue>) {
        let is = |bytes: &Bytes| found.is_some_and(|found| found.is(bytes));
        self.unsettled = None;
        if self
            .held
            .as_ref()
            .is_some_and(|(_, required)| !is(required))
        {
            self.held = None;
        }
        if !self.landed(found) {
            self.puts
                .retain(|attempt| attempt.in_flight_on.as_ref().is_some_and(is));
        }
    }

    /// The error an expiry stopped by `cause` ends with: in doubt while a commit of it may still
    /// land or was never settled, else stopped.
    fn end(self, upload_id: &UploadId, cause: ExpireStop) -> ExpireError {
        let upload_id = upload_id.clone();
        match self.held.map(|(outcome, _)| outcome).or(self.unsettled) {
            Some(outcome) => ExpireError::InDoubt(Box::new(ExpireInDoubt {
                upload_id,
                may_still_commit: outcome.may_still_commit,
                outcome,
                cause,
            })),
            None => ExpireError::Stopped { upload_id, cause },
        }
    }
}
