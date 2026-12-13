//! The composition root's multipart **session verbs** (#668): `CreateMultipartUpload` over core's
//! Create ([`create_session`], #894) and `AbortMultipartUpload` over core's Abort
//! ([`abort_session`], #895). [`crate::Gateway`]'s
//! [`MultipartGateway`](wyrd_gateway_core::MultipartGateway) impl calls [`create`] and [`abort`].
//!
//! # A commit once sent is never abandoned
//!
//! Core's Create and Abort are **not cancel-safe once a commit is sent**
//! (`crates/core/src/multipart/create.rs:328-335`, `abort.rs:297-301`): a future dropped after
//! that can land a batch no answer names, and a request future is dropped whenever its client
//! goes away. So each call runs on a task of its own, spawned on the role's runtime with its own
//! handle on the store, and the request only awaits the task's handle. Dropping the request drops
//! the handle, which detaches the task and never aborts it: the task runs core's call to its end,
//! settling or reporting every commit it sent.
//!
//! That task is the request's own commit, not a helper task, so the rule that a spawned helper is
//! aborted on drop (AGENTS.md, *Await discipline*) does not apply to it: aborting it is exactly the
//! drop `create.rs:328-335` forbids. What bounds it is the store. No timeout wraps a core call
//! here or between the router and core; every store call ends by the store's own deadlines
//! (`crates/traits/src/lib.rs`, "Operational envelope"), and a commit the store abandons at its
//! deadline comes back to core as a `CommitUnknownResult`, which core settles or reports. That is
//! how both functions ask to be bounded.
//!
//! A batch whose outcome core could not settle ([`CreateError::InDoubt`],
//! [`AbortError::InDoubt`]) is an `Err`, never a protocol answer: the wire answers it `500
//! InternalError`, and it is logged here, from the task, with the upload id it names.
//!
//! # What each verb sends core
//!
//! Create spells the session's target exactly as a `PutObject` to the same key does: the bucket's
//! marker to check, the root inode as parent and `<bucket>/<key>` as the name
//! (`create.rs:49-60`; ADR-0046 decision 3). It passes the shipped budget profile
//! ([`Budget::shipped`]), the one a custodian built from this tree holds too. A ledger recording
//! another profile is refused [`Refusal::ProfileSkew`], and since core raises no alarm and the
//! seam's arm carries neither profile, the alarm is raised here, naming both
//! ([`alarm_profile_skew`]).
//!
//! Abort takes only the store and the upload id, so the bucket and key the request names are
//! checked here first, against the session's own target
//! ([`SessionRecord::parent`](wyrd_core::multipart::SessionRecord::parent),
//! [`SessionRecord::object`](wyrd_core::multipart::SessionRecord::object)): an upload id acts
//! only on the upload it was minted for, and any other target answers `NoSuchUpload`, as an
//! unknown id does. The target never changes over a session's life (core's transitions keep it),
//! so the check cannot go stale before the fence.
//!
//! **The fence is the whole of Abort here.** Once it lands ([`AbortOutcome::Fenced`]), or the
//! session was already `Aborting`, the answer is `204` and the gateway sends nothing more: no
//! drain, no teardown commit, and nothing started after the fence. The session and its
//! `retire:bytes:` obligation stay for the custodian's reaper, which proposal 0016 names as the
//! driver of the `Aborting` exit (`0016:575`). That is why the S3 front door serves these verbs only where the deployment
//! declares the reaper (`wyrd_gateway_s3::MULTIPART_REAPER_ENV`).
//!
//! # One clock (ADR-0009)
//!
//! A session's `created_at_millis` is the one clock reading this module makes, from the access
//! layer's wall clock ([`crate::now_millis`]), and the session records it as
//! [`WALL_CLOCK_SOURCE`]. The session's lifecycle is the reaper's to judge, and the deployed
//! reaper reads the wall clock under that same name (`crates/server/src/custodian.rs`,
//! `reaper_pass`); a session stamped under any other name would be foreign to it and never judged.

use std::sync::Arc;

use tracing::Instrument;
use wyrd_core::metadata::SegmentNonce;
use wyrd_core::multipart::abort::{abort_session, AbortError};
use wyrd_core::multipart::create::{create_session, CreateError, CreateRequest, CreateRuntime};
use wyrd_core::multipart::{
    decode_session_record, mpu_key, AbortOutcome, Backpressure, Budget, CreateOutcome, InvalidPart,
    Refusal, UploadId, WALL_CLOCK_SOURCE,
};
use wyrd_gateway_core::{
    MultipartAbortAnswer, MultipartBackpressure, MultipartCreateAnswer, MultipartInvalidPart,
    MultipartRefusal,
};
use wyrd_traits::{BoxError, MetadataStore, Result};

use crate::{now_millis, ROOT};

/// The target of every multipart signal this adapter raises on the audit seam.
const AUDIT_TARGET: &str = "wyrd.gateway.multipart.audit";

/// `CreateMultipartUpload` of `key` in `container`, run to its end on a task of its own.
pub(crate) async fn create<M>(
    meta: &Arc<M>,
    metrics: Option<tracing::Dispatch>,
    container: &str,
    key: &str,
    content_type: Option<String>,
) -> Result<MultipartCreateAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
{
    let meta = Arc::clone(meta);
    let bucket = container.to_string();
    let object = format!("{container}/{key}");
    // The session's one clock reading (module doc, *One clock*).
    let created_at_millis = now_millis();
    let task = tokio::spawn(
        async move {
            let request = CreateRequest {
                bucket: &bucket,
                parent: ROOT,
                object: &object,
                content_type: content_type.as_deref(),
                created_at_millis,
                clock_source: WALL_CLOCK_SOURCE,
            };
            let outcome =
                create_session(&*meta, &Budget::shipped(), &request, &mut GatewayRuntime).await;
            create_answer(outcome, metrics.as_ref())
        }
        .instrument(tracing::Span::current()),
    );
    joined(task.await)
}

/// `AbortMultipartUpload` of upload `upload_id` on `key` in `container`: the target check, then
/// core's Abort run to its end on a task of its own. Its answer is the fence; the teardown is the
/// reaper's (module doc).
pub(crate) async fn abort<M>(
    meta: &Arc<M>,
    container: &str,
    key: &str,
    upload_id: &str,
) -> Result<MultipartAbortAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
{
    // An id that does not parse names no upload (the seam's contract).
    let Ok(upload_id) = UploadId::new(upload_id) else {
        return Ok(MultipartAbortAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    // The target check (module doc): a session read here with another target is answered as an
    // unknown id is, and a record that does not decode is an error, never a skip. A read sends no
    // commit, so a request dropped here leaves nothing behind.
    match meta.get(&mpu_key(&upload_id)).await? {
        None => {
            return Ok(MultipartAbortAnswer::Refused(
                MultipartRefusal::NoSuchUpload,
            ))
        }
        Some(bytes) => {
            let session = decode_session_record(&bytes).map_err(|torn| -> BoxError {
                format!("multipart abort: upload {upload_id}: the stored session record is invalid: {torn}").into()
            })?;
            if session.parent() != ROOT || session.object() != format!("{container}/{key}") {
                return Ok(MultipartAbortAnswer::Refused(
                    MultipartRefusal::NoSuchUpload,
                ));
            }
        }
    }
    let meta = Arc::clone(meta);
    let task = tokio::spawn(
        async move { abort_answer(abort_session(&*meta, &upload_id).await) }
            .instrument(tracing::Span::current()),
    );
    joined(task.await)
}

/// The answer of a spawned core call, or the task's own failure (a panic) as an `Err`.
fn joined<T>(joined: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    joined.map_err(|failed| -> BoxError { Box::new(failed) })?
}

/// Core's Create outcome as the seam's answer. A [`Refusal::ProfileSkew`] is alarmed here, while
/// both profiles are still in hand.
fn create_answer(
    outcome: std::result::Result<CreateOutcome, CreateError>,
    metrics: Option<&tracing::Dispatch>,
) -> Result<MultipartCreateAnswer> {
    match outcome {
        Ok(CreateOutcome::Created { upload_id }) => Ok(MultipartCreateAnswer::Created {
            upload_id: upload_id.as_str().to_string(),
        }),
        Ok(CreateOutcome::Refused(refusal)) => {
            if let Refusal::ProfileSkew { local, ledger } = &refusal {
                alarm_profile_skew(local, ledger, metrics);
            }
            Ok(MultipartCreateAnswer::Refused(seam_refusal(refusal)))
        }
        Err(err) => {
            if let CreateError::InDoubt(doubt) = &err {
                tracing::error!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %doubt.upload_id,
                    segment_nonce = %doubt.segment_nonce,
                    may_still_commit = doubt.may_still_commit,
                    error = %err,
                    "CreateMultipartUpload left a batch in doubt; answered 500, never a protocol \
                     answer",
                );
            }
            Err(Box::new(err))
        }
    }
}

/// Core's Abort outcome as the seam's answer.
fn abort_answer(
    outcome: std::result::Result<AbortOutcome, AbortError>,
) -> Result<MultipartAbortAnswer> {
    match outcome {
        Ok(AbortOutcome::Fenced) => Ok(MultipartAbortAnswer::Fenced),
        Ok(AbortOutcome::AlreadyAborting) => Ok(MultipartAbortAnswer::AlreadyAborting),
        Ok(AbortOutcome::Refused(refusal)) => {
            Ok(MultipartAbortAnswer::Refused(seam_refusal(refusal)))
        }
        Err(err) => {
            if let AbortError::InDoubt(doubt) = &err {
                tracing::error!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %doubt.upload_id,
                    may_still_commit = doubt.may_still_commit,
                    error = %err,
                    "AbortMultipartUpload left a fence in doubt; answered 500, never a protocol \
                     answer",
                );
            }
            Err(Box::new(err))
        }
    }
}

/// Core's refusal as the seam's, arm for arm. `ProfileSkew` drops both profiles: they were
/// alarmed before this mapping ([`create_answer`]).
fn seam_refusal(refusal: Refusal) -> MultipartRefusal {
    match refusal {
        Refusal::NoSuchUpload => MultipartRefusal::NoSuchUpload,
        Refusal::NoSuchBucket => MultipartRefusal::NoSuchContainer,
        Refusal::OperationAborted => MultipartRefusal::OperationAborted,
        Refusal::InvalidPart {
            part_number,
            reason,
        } => MultipartRefusal::InvalidPart {
            part_number: part_number.get(),
            reason: match reason {
                InvalidPart::Absent => MultipartInvalidPart::Absent,
                InvalidPart::DigestMismatch => MultipartInvalidPart::DigestMismatch,
                InvalidPart::OutOfOrder => MultipartInvalidPart::OutOfOrder,
            },
        },
        Refusal::EntityTooLarge { chunks, limit } => {
            MultipartRefusal::EntityTooLarge { chunks, limit }
        }
        Refusal::SessionTooLarge { bytes, limit } => {
            MultipartRefusal::SessionTooLarge { bytes, limit }
        }
        Refusal::SlowDown { pressure } => MultipartRefusal::SlowDown {
            pressure: match pressure {
                Backpressure::SessionCap {
                    count,
                    max_sessions,
                } => MultipartBackpressure::SessionCap {
                    count,
                    max_sessions,
                },
                Backpressure::InflightParts { max_inflight_parts } => {
                    MultipartBackpressure::InflightParts { max_inflight_parts }
                }
                Backpressure::AdmissionContention { attempts } => {
                    MultipartBackpressure::AdmissionContention { attempts }
                }
            },
        },
        Refusal::ProfileSkew { .. } => MultipartRefusal::ProfileSkew,
        Refusal::CompleteAttemptsExhausted => MultipartRefusal::CompleteAttemptsExhausted,
    }
}

/// The alarm `0016:348` asks of a gateway whose profile differs from the ledger's: it "refuses to
/// admit and alarms". Two signals, each to its own destination: a counter into the role's metrics
/// sink, and an audit event naming both profiles on the process's log. Raised once per refused
/// Create.
fn alarm_profile_skew(local: &Budget, ledger: &Budget, metrics: Option<&tracing::Dispatch>) {
    emit_metric(metrics, || {
        tracing::warn!(monotonic_counter.multipart_profile_skew_refusals = 1_u64);
    });
    tracing::warn!(
        target: AUDIT_TARGET,
        action = "profile-skew",
        local = ?local,
        ledger = ?ledger,
        "CreateMultipartUpload refused: this gateway's multipart budget profile differs from the \
         one the fleet ledger mpuctl records, so it admits no upload until they agree — operator \
         signal",
    );
}

/// Run `f`, which must only raise `tracing` metric events, against the role's metrics sink: the
/// carried dispatch when the role wired one, else the ambient subscriber. The same rule as the S3
/// front door's request plane (`wyrd_gateway_s3`'s `emit_into`): the sink is carried, because a
/// task the role spawns does not inherit a scoped dispatch.
pub(crate) fn emit_metric(dispatch: Option<&tracing::Dispatch>, f: impl FnOnce()) {
    match dispatch {
        Some(dispatch) => tracing::dispatcher::with_default(dispatch, f),
        None => f(),
    }
}

/// What core's Create asks of its caller's runtime (`create.rs:70-83`): identities and backoff
/// jitter from the operating system's randomness ([`crate::random_u64`]), and the backoff wait on the
/// role's runtime.
struct GatewayRuntime;

impl CreateRuntime for GatewayRuntime {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        let upload_id =
            UploadId::new(random_token()).expect("32 lowercase hex characters are an upload id");
        let nonce =
            SegmentNonce::new(random_token()).expect("32 lowercase hex characters are a nonce");
        (upload_id, nonce)
    }

    fn jitter(&mut self) -> u64 {
        crate::random_u64()
    }

    fn wait(&mut self, millis: u64) -> impl std::future::Future<Output = ()> + Send {
        tokio::time::sleep(std::time::Duration::from_millis(millis))
    }
}

/// A fresh 128-bit token as 32 lowercase hex characters: two independent draws of
/// [`crate::random_u64`].
fn random_token() -> String {
    format!("{:016x}{:016x}", crate::random_u64(), crate::random_u64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_minted_identity_is_two_distinct_well_formed_tokens() {
        let (upload_id, nonce) = GatewayRuntime.mint();
        assert_eq!(upload_id.as_str().len(), 32);
        assert_eq!(nonce.as_str().len(), 32);
        assert_ne!(upload_id.as_str(), nonce.as_str());
        let (again, _) = GatewayRuntime.mint();
        assert_ne!(upload_id, again, "each mint draws a fresh id");
    }
}
