//! What the marking drain does at a position of its own whose mark it may not write over (#1181):
//! one nobody can read, because it does not decode or the store refuses to return it, or a
//! `reclaiming` one that GC cannot finish. No record the drain keeps names such a position, so
//! nothing but the drain's own evidence stands between it and the rest of the obligation.
//!
//! The evidence is a **settlement record** beside the mark ([`crate::vacated`]), which GC settles
//! once the mark can be read, and under which it deletes nothing until then. It takes two commits,
//! since GC reclaims under any readable mark at the position, and an operator may put an old one
//! there at any time, this drain's own steps included:
//!
//! ```text
//! claim: read the mark ─► require(no record) ──► put the claim: GC licenses no delete from here on
//! owe:   read the claim, then the mark again ──► replace the claim, under its exact bytes, by the
//!                                                mark this drain owes, stamped by this step
//! ```
//!
//! A reclaim GC had licensed before the claim landed shows at that second read: it left the mark
//! `reclaiming`, or deleted it, and the drain leaves the fragment to it. So no grace is recorded over
//! a fragment that a reclaim may still take, though a store that refuses the mark gives no bytes to
//! require of it. If the mark can be read by then, the guard takes it as any other, and GC deletes
//! the spent claim when the obligation has gone. The position is answered for by the second commit,
//! not by the claim; the cursor stays before it until then, and the pass plans again at once
//! ([`super::visit`]).
//!
//! **No record that cannot be read is replaced** (ADR-0045 decision 3). It holds the fragment as it
//! stands, but states no grace, so the drain leaves its own under the position's other key
//! ([`SLOTS`]). When neither can be read the obligation is held ([`super::Hold::UnreadableRecords`]).
//!
//! **A `reclaiming` mark** is GC's to finish, and the drain waits, as at any position. GC does not
//! finish one while a settlement record stands, so the drain takes its own claim away; a record that
//! states a grace GC settles by itself once that is over. One that cannot be read it never settles,
//! and there the drain leaves its own evidence, and goes on. (GC licensed no reclaim beside such a
//! record either, unless the record was damaged after it had: then the drain's evidence may stand
//! over a fragment that reclaim is about to take. Nothing at the position tells the two apart.)

use wyrd_core::metadata::{orphan_key, value_at};
use wyrd_core::multipart::{retire_key, RetireMode, RetireToken};
use wyrd_traits::{DServerId, FragmentId, MetadataStore, Result};

use super::marks::{read_arm, Arm};
use super::Write;
use crate::gc::object_name;
use crate::vacated::{Record, SLOTS};

/// The reads one such position costs a step beside the first of its mark: each settlement record,
/// and the mark again.
pub(super) const READS: usize = SLOTS.len() + 1;

/// How much longer the longest key of [`SLOTS`] is than the position's `orphan:` key.
pub(super) const KEY_LONGER: usize = "vacated-spare:".len() - "orphan:".len();

/// What a step does at such a position.
pub(super) enum Past {
    /// The mark can be read, and written over if need be: the guard's.
    Marked(Arm),
    /// This drain's own evidence stands: nothing.
    Answered,
    /// Leaves its evidence, in place of its claim.
    Owe(Write),
    /// Claims the position, which a later step answers for.
    Claim(Write),
    /// Waits for GC to finish the reclaim, and takes away the claim that keeps GC from it.
    AwaitGc(Option<Write>),
    /// Holds the obligation: no settlement record there can be read, by why.
    Held(String),
}

/// What the drain of `token`, whose marks name `event` and are written as `stamp`, does at `frag`'s
/// position on `dserver`, where it has just met a mark it may not write over.
pub(super) async fn past(
    meta: &dyn MetadataStore,
    (dserver, frag): (DServerId, FragmentId),
    token: &RetireToken,
    event: &str,
    stamp: &[u8],
) -> Result<Past> {
    // deferred: #660 — seeded Tier-0 DST of this handoff racing GC and an operator's repair. Its
    // orderings are driven one by one, with no seed, by
    // `tests/unreadable_mark_on_an_owed_position.rs`.
    let claim = Record::claim(&retire_key(RetireMode::Bytes, token));
    let (mut answered, mut claimed, mut free) = (false, None, None);
    let mut unreadable = Vec::new();
    for slot in &SLOTS {
        let key = (slot.key)(dserver, frag);
        let Some(stored) = value_at(meta, &key).await? else {
            free.get_or_insert((key, None));
            continue;
        };
        match stored.decoded_with_bytes(Record::decode) {
            Ok((_, Record::Owed(owed))) if owed.event() == Some(event) => answered = true,
            Ok((value, _)) if *value == claim => claimed = Some((key, Some(claim.clone()))),
            // Another writer's, which only a custodian older than the record can have left at a
            // position an obligation names: replaced under its exact bytes, as a move replaces it.
            Ok((value, _)) => {
                free.get_or_insert((key, Some(value.to_vec())));
            }
            Err(fault) => unreadable.push(format!("`{}`: {fault}", object_name(&key))),
        }
    }
    // After the records, never before: what a claim read above rests on (the module doc).
    let reclaiming = match read_arm(meta, &orphan_key(dserver, frag), event).await? {
        Arm::Reclaiming => true,
        Arm::Unreadable(_) => false,
        arm => return Ok(Past::Marked(arm)),
    };
    let write = |(key, prior), value| Write { key, prior, value };
    Ok(if answered {
        Past::Answered
    } else if reclaiming && unreadable.is_empty() {
        Past::AwaitGc(claimed.map(|at| write(at, None)))
    } else if let Some(at) = claimed {
        Past::Owe(write(at, Some(stamp.to_vec())))
    } else if let Some(at) = free {
        Past::Claim(write(at, Some(claim)))
    } else {
        Past::Held(format!(
            "neither the mark nor a settlement record beside it can be read or replaced: {} — \
             needs a human (operator repair)",
            unreadable.join("; ")
        ))
    })
}
