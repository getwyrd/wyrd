//! The **reconciliation control-loop scaffold** (proposal 0005 §"The four custodian
//! loops", `0005:255-260`; §"Declarative management hook", `0005:346-356`).
//!
//! All four maintenance loops (GC, scrub, reconstruction, rebalance) are continuous
//! reconciliation loops on the single active custodian: read authoritative state,
//! converge reality toward the recorded intent. M3.3 stood up the **scaffold** — the
//! shape of one reconciliation step, gated by the leadership fence — and M3.4 hangs
//! the first running loop, **GC**, off it (`0005:524-527`). Scrub / reconstruction /
//! rebalance (slices 5–7) remain deferred (`0005:79-83`).

use crate::gc::{self, GcContext};
use crate::leadership::{Custodian, FenceError, FencedZone};
use crate::orphan_identity;
use crate::reaper::{self, Reaped, ReaperContext};
use crate::rebalance::{self, RebalanceContext};
use crate::reconstruction::{self, ReconstructionContext};
use crate::retirement;
use crate::scrub::{self, ScrubContext};

/// The observable outcome of a reconciliation step — "changed" vs "satisfied" are
/// distinct, observable moments (`0005:351-352`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconciled {
    /// Reality already matched the desired state; nothing was done.
    Satisfied,
    /// Reality diverged and the step converged it (a stand-in until the loops land).
    Changed,
    /// The loop ran over everything it could read and **refuses to certify the rest**: at
    /// least one committed object's chunk map could not be read
    /// (`crate::gc::ReferenceSet::unresolvable`) — or one staged multipart record
    /// (`crate::gc::StagedSet::unresolvable`), or, for scrub, a staged chunk's part placement
    /// could not be used — so the set the loop reasoned over is incomplete. Rebalance answers it
    /// for a drain record it could not read too (`crate::desired_state::DrainRecords::unreadable`).
    ///
    /// A third outcome rather than a flavour of the other two, because it is a different
    /// **claim**. `Satisfied` says every referenced fragment was checked and matched — over
    /// an incomplete set that is a clean bill for part of the store, wearing the name of one
    /// for all of it (the rubric's *Absent or unsupported entries*: never silent success,
    /// never a silent skip). `Changed` says the loop converged something, which a refusal
    /// did not.
    ///
    /// It is deliberately **not** an error: the fault is one object's, it is attributed on
    /// the durability seam, and every other object in the store is still protected, verified
    /// and reclaimed exactly as usual — the containment shape this repo already uses for a
    /// record it cannot trust (`ReconciliationStatus::PendingMalformed`,
    /// `crates/custodian/src/desired_state.rs`). An `Err` here would end the step for every
    /// healthy object instead, and [`reconcile_step`] would stop before the loops that
    /// follow it ever ran.
    Blocked,
    /// The loop read a **bounded window** of its input and stopped short of the end: nothing
    /// it read diverged, and the rest is unvisited. GC answers this when its walk of the
    /// `orphan:` ledger (`crate::gc::OrphanWindow`) did not reach the ledger's end this pass
    /// (PR #802 review), and when a reclaim intent it recorded lost to a mark that changed after
    /// the pass read it and nothing was reclaimed: the mark's new value is one the pass never
    /// read (#804). Likewise when its sweep of a mark with no fragment beneath it lost to a mark a
    /// fresh read then found still at the key, and nothing was reclaimed or swept (#800).
    /// Likewise when it left to a later pass the mark a move still owes a position it vacated, or
    /// kept a fragment for one (`crate::vacated`, #1311). Likewise when it held a mark whose
    /// reclamation is due behind the closed orphan-identity gate and nothing else changed
    /// (`sweep.gate_held`, `crate::orphan_identity`, #1176): the mark waits on the cleanup, and a
    /// pass with due marks and no valid marker is not a certification.
    ///
    /// Distinct from [`Reconciled::Satisfied`] because that outcome is a **certification** —
    /// "reality already matched the desired state" — and a caller that drives reconciliation
    /// until it is satisfied would stop on it. Over a partial walk that stop leaves eligible
    /// garbage unvisited in the windows the pass never read, so the pass must answer something
    /// a caller keeps driving on. Distinct from [`Reconciled::Blocked`] because nothing is
    /// wrong: the next pass resumes where this one stopped, and the whole ledger is read once
    /// per lap. Distinct from [`Reconciled::Changed`] because the loop converged nothing.
    Partial,
}

impl Reconciled {
    /// The outcome of a step whose loops reported `self` and `other` — the **least
    /// certified** of the two, so a step never claims more than its weakest loop did.
    ///
    /// `Blocked` outranks `Changed`, `Changed` outranks `Partial`, and `Partial` outranks
    /// `Satisfied`. A blocked loop beside a converging one is still a step that cannot
    /// certify the store: the enqueues and reclamations the other loop made are durable in
    /// the store either way, while the refusal is the only thing that tells the caller its
    /// picture has a hole in it. `Changed` and `Partial` both mean "drive again"; `Changed`
    /// wins the pair because it carries the evidence that something converged, and `Partial`
    /// exists only to deny a `Satisfied` that a partial walk could not honestly give.
    pub(crate) fn least_certified(self, other: Reconciled) -> Reconciled {
        match (self, other) {
            (Reconciled::Blocked, _) | (_, Reconciled::Blocked) => Reconciled::Blocked,
            (Reconciled::Changed, _) | (_, Reconciled::Changed) => Reconciled::Changed,
            (Reconciled::Partial, _) | (_, Reconciled::Partial) => Reconciled::Partial,
            (Reconciled::Satisfied, Reconciled::Satisfied) => Reconciled::Satisfied,
        }
    }
}

/// A reconciliation step was refused or could not complete: either the actor was
/// **fenced** (a superseded leadership term) or a store access underneath a loop
/// failed.
#[derive(Debug)]
pub enum ReconcileError {
    /// The custodian's leadership term is stale — the step is rejected by the fence.
    Fenced(FenceError),
    /// A metadata- or chunk-store access underneath a loop failed.
    Store(wyrd_traits::BoxError),
}

impl std::fmt::Display for ReconcileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReconcileError::Fenced(e) => write!(f, "{e}"),
            ReconcileError::Store(e) => write!(f, "reconciliation store access: {e}"),
        }
    }
}

impl std::error::Error for ReconcileError {}

/// One reconciliation step on the single active custodian — **the** fenced control
/// point every maintenance loop runs through (the anti-#141 guard: when a custodian
/// runtime eventually drives it, it runs *this* code, never a parallel test-only
/// entry). It is **fenced**: the step is admitted only while `custodian` holds the
/// zone's current leadership term, so a superseded custodian's reconciliation is
/// rejected (`0005:362-367`).
///
/// The supplied maintenance inputs select which loops the step dispatches: `gc`
/// runs the **GC loop** ([`gc::reconcile`], `0005:288-295`), `scrub` runs the
/// **scrub loop** ([`scrub::reconcile`], `0005:262-267`), `reconstruction` runs the
/// **reconstruction loop** ([`reconstruction::reconcile`], `0005:269-286`) and, after it, the
/// **retirement leg** ([`retirement`]: the teardown of multipart sessions that have left `Open`,
/// `0016:672-674`, then the `retire:` ledger's drain, `0016:668`) and then the **orphan-identity
/// cleanup** ([`orphan_identity`], #1083), `reaper` runs the
/// **multipart reaper** ([`reaper`]: it fences abandoned and over-age `Open` sessions to
/// `Aborting`, `0016:1796-2277`) before that retirement leg, so a session it fences is drained
/// in the same step — and with no `reconstruction` input it runs the retirement leg itself,
/// **record-only** (no fleet: nothing is retired by chunk id), the shape the operator one-shot
/// takes (`wyrd custodian --reap-abandoned-uploads`). When the reaper's budget-profile check
/// refuses — before its pass, or at the check it makes again as the pass's last read, just before
/// the retirement leg — the step is [`Reconciled::Blocked`] and runs neither the session leg nor
/// any `retire:bytes:` step, so no session record, slot, staging entry or `orphan:` mark changes
/// by it. What a refused step still runs depends on its input. With the `reconstruction` input it
/// runs the **records drain alone** ([`retirement::drain_records_alone`]: the `retire:records:`
/// obligations, whose steps need nothing the profile sizes) and the cleanup, so a refusal that
/// recurs never keeps GC's orphan-identity gate shut. With no `reconstruction` input it runs
/// nothing more and writes nothing, as the one-shot always has. A reconstruction error does not
/// cost the reaper, the retirement leg and the cleanup their turn: they run, and the step then
/// returns that error.
/// `rebalance`
/// runs the **rebalance loop** — drain/decommission evacuation ([`rebalance::reconcile`],
/// `0005:297-303`) — and all `None` exercises the fence alone (no maintenance inputs
/// wired). When several are supplied the step runs each independent loop and reports the
/// **least certified** of their outcomes ([`Reconciled::least_certified`], which ranks
/// [`Reconciled::Partial`] between `Changed` and `Satisfied`):
/// [`Reconciled::Blocked`] if any loop refused to certify, else [`Reconciled::Changed`] if
/// any converged.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_step(
    zone: &FencedZone,
    custodian: &Custodian,
    gc: Option<&GcContext<'_>>,
    scrub: Option<&ScrubContext<'_>>,
    reconstruction: Option<&ReconstructionContext<'_>>,
    rebalance: Option<&RebalanceContext<'_>>,
    reaper: Option<&ReaperContext<'_>>,
    now_millis: u64,
) -> Result<Reconciled, ReconcileError> {
    zone.authorize(custodian.term())
        .map_err(ReconcileError::Fenced)?;

    let mut outcome = Reconciled::Satisfied;
    if let Some(ctx) = gc {
        outcome = outcome.least_certified(
            gc::reconcile(ctx, now_millis)
                .await
                .map_err(ReconcileError::Store)?,
        );
    }
    if let Some(ctx) = scrub {
        outcome = outcome.least_certified(
            scrub::reconcile(ctx, now_millis)
                .await
                .map_err(ReconcileError::Store)?,
        );
    }
    if let Some(ctx) = reconstruction {
        let repaired = reconstruction::reconcile(ctx, now_millis)
            .await
            .map_err(ReconcileError::Store);
        // The retirement leg runs on the reconstruction input, never GC's: the deployed loop runs
        // a reconstruction pass every interval whatever the fleet's state, while a GC pass waits
        // for the whole fleet, and a GC-only pass reads no `retire:` range
        // (`tests/gc_reclaim_intent.rs`, leg D). After reconstruction, so a store fault in the
        // drain never costs a pass its repairs. The reaper runs between the two: after
        // reconstruction for the same reason, and before the drain so a session it fences is
        // walked and drained in this step rather than the next.
        //
        // Both run whatever reconstruction answered, and its error is returned once they have:
        // they read neither the repair queue nor anything reconstruction writes, so a fault there
        // — one that recurs every interval — must not keep every abandoned upload holding its
        // admission slot, and every fenced one its staged bytes.
        //
        // The leg judges a `Completed` session's clock against the reaper's own `clock_source`
        // (an operator's expiry authorization ends only a session foreign to it); a step with no
        // reaper establishes no foreignness, so it honours no authorization.
        //
        // A reaper REFUSAL stops what the stored budget profile sizes — the session leg and every
        // `retire:bytes:` step, whose walks build staged references — and nothing else of the
        // leg: the `retire:records:` obligations still drain, alone
        // (`retirement::drain_records_alone`). A records step is sized by the store's batch limits
        // only, reads neither `mpuctl` nor a session record, writes no mark, and deletes only
        // records whose bytes something else still protects, so no profile is needed to run it —
        // and it must run: the cleanup below blocks on a published upload's leftover `part:`
        // record for as long as that record names a marked position, this drain is that record's
        // only remover, and until the cleanup certifies GC reclaims no marked fragment anywhere.
        // A refusal that held it would hold the gate shut through that record (#1083, D4). The
        // step still answers `Blocked` for the refusal. A reaper FAULT is not a refusal: it ends
        // this leg with its error, as it always has, and the next step's reaper tries again.
        let retired = async {
            let retired = if reap(reaper, &mut outcome).await? {
                retirement::reconcile(ctx, reaper.map(|reaper| reaper.clock_source)).await
            } else {
                retirement::drain_records_alone(ctx.meta).await
            };
            outcome = outcome.least_certified(retired.map_err(ReconcileError::Store)?);
            Ok(())
        }
        .await;
        // The orphan-identity cleanup (`crate::orphan_identity`, #1083): on the reconstruction
        // input for the reason the retirement leg is — it runs every interval, while GC waits for
        // the whole fleet — and after it, whatever the reaper answered and whatever either leg
        // returned, so a record the drain retired this step no longer blocks this step's lap. The
        // cleanup keeps one window's evidence and holds nothing the profile sizes, and until it
        // certifies GC reclaims no marked fragment at all, so a refusal that recurs must not pin
        // the gate shut. Never on the no-fleet arm below: that arm is the operator's record-only
        // one-shot, which must not hold a lap position or write the marker GC trusts. Its own
        // fault is returned after reconstruction's and the retirement leg's, and costs neither of
        // them anything.
        //
        // deferred: #660 — seeded Tier-0 DST of the cleanup's conditional drops and its
        // certification. #1083's brief keeps seeded DST out of scope; the races are driven
        // deterministically at each read and commit boundary in
        // `tests/orphan_identity_cleanup.rs` (R1–R3, T2, D3) and `orphan_identity::tests` (K2,
        // T2).
        let cleaned = async {
            let cleaned = orphan_identity::reconcile(ctx, now_millis)
                .await
                .map_err(ReconcileError::Store)?;
            outcome = outcome.least_certified(cleaned);
            Ok(())
        }
        .await;
        outcome = outcome.least_certified(reconstruction_first(repaired, [retired, cleaned])?);
    } else if let Some(reaper) = reaper {
        // No fleet: the reaper, then the retirement leg record-only, from the reaper's own store,
        // clock, tombstone input and clock identity (the operator one-shot). A refusal here runs
        // nothing more — not the records drain the fleet arm runs alone, and no cleanup: GC does
        // not run without a fleet, so no gate waits on either, and the one-shot's refusal leaves
        // the store exactly as it found it.
        if reap(Some(reaper), &mut outcome).await? {
            outcome = outcome.least_certified(
                retirement::reconcile_record_only(
                    reaper.meta,
                    reaper.clock,
                    reaper.policy.tombstone(),
                    reaper.clock_source,
                )
                .await
                .map_err(ReconcileError::Store)?,
            );
        }
    }
    if let Some(ctx) = rebalance {
        outcome = outcome.least_certified(
            rebalance::reconcile(ctx)
                .await
                .map_err(ReconcileError::Store)?,
        );
    }
    Ok(outcome)
}

/// What a step's reconstruction pass answered, joined with whether the legs after it failed: the
/// reaper and the retirement leg, then the orphan-identity cleanup. Reconstruction's own error comes
/// first — it is the error the step returned before those legs ran on every answer — then theirs,
/// in the order they ran. Every error after the one returned is named on the audit seam rather
/// than lost.
fn reconstruction_first<const N: usize>(
    repaired: Result<Reconciled, ReconcileError>,
    after: [Result<(), ReconcileError>; N],
) -> Result<Reconciled, ReconcileError> {
    let mut later = after.into_iter().filter_map(Result::err);
    let answer = match repaired {
        Ok(repaired) => later.next().map_or(Ok(repaired), Err),
        Err(fault) => Err(fault),
    };
    for also in later {
        tracing::warn!(
            target: "wyrd.custodian.reconcile",
            error = %also,
            "a leg after reconstruction also failed this step; the first error is the one returned",
        );
    }
    answer
}

/// Run the multipart reaper when the step carries one, joining what it answers into `outcome`,
/// and answer whether the **whole** retirement leg may run after it.
///
/// It may not when the reaper's profile check refused ([`Reaped::Refused`]): the stored budget
/// profile is not the one this custodian is sized for — or it is unknown: the ledger does not
/// decode, or is absent while sessions exist — and the session leg's and the marking mode's walks
/// build the staged references that profile sizes, so neither runs that step, which is
/// [`Reconciled::Blocked`]. The reaper makes that check again as its pass's last read, so the leg
/// is never authorized by a ledger read before the reaper's pass ran — a first Create that installs
/// another profile while the pass runs refuses the step as a stored mismatch does (the reaper's
/// module doc, step 5, states what that last read cannot see).
/// What a refused step runs instead is the caller's: on the reconstruction input, the records
/// drain alone, which builds no staged reference; with no fleet, nothing ([`reconcile_step`]).
/// The loops that read no multipart record — reconstruction before it, rebalance after — run as
/// they would. A session the reaper only *held* is one session's, not the store's: the leg still
/// runs, and drains every session the reaper never had to judge (a foreign-clocked one's teardown
/// included, `0016:1891-1909`). With no reaper the leg runs as it always has.
async fn reap(
    reaper: Option<&ReaperContext<'_>>,
    outcome: &mut Reconciled,
) -> Result<bool, ReconcileError> {
    let Some(reaper) = reaper else {
        return Ok(true);
    };
    match reaper::reconcile(reaper)
        .await
        .map_err(ReconcileError::Store)?
    {
        Reaped::Ran(reaped) => {
            *outcome = outcome.least_certified(reaped);
            Ok(true)
        }
        Reaped::Refused => {
            *outcome = outcome.least_certified(Reconciled::Blocked);
            Ok(false)
        }
    }
}
