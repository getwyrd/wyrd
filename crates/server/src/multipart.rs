//! The composition root's multipart verbs. The **session verbs** (#668):
//! `CreateMultipartUpload` over core's Create ([`create_session`], #894) and
//! `AbortMultipartUpload` over core's Abort ([`abort_session`], #895). `ListMultipartUploads`
//! over the session records (#1193). The **part verbs** (#1194): `UploadPart` over core's
//! composed part upload ([`commit::upload_part`]: staging, #932 and #933, then the part commit,
//! #1027), and `ListParts` over the session's part summaries. And `CompleteMultipartUpload`
//! (#670) over core's Complete ([`complete_upload`], #658), whose publication starts the drain of
//! what the upload leaves owed ([`drain_publication`], #659). [`crate::Gateway`]'s
//! [`MultipartGateway`](wyrd_gateway_core::MultipartGateway) impl calls [`create`], [`abort`],
//! [`list_uploads`], [`upload_part`], [`list_parts`] and [`complete`], and the S3 front door's
//! restore gate calls [`unfinished_restore`] (*The restore gate*).
//!
//! # A commit once sent is never abandoned
//!
//! Core's Create, Abort, part upload and Complete are **not cancel-safe once a commit is sent**
//! (`crates/core/src/multipart/create.rs:328-335`, `abort.rs:297-301`, `stage.rs:1489`,
//! `commit.rs:1623`, `complete.rs:925`, `:1534`): a future dropped after that can land a batch no
//! answer names (for Complete, a fence, a segment batch or a flip), and a request
//! future is dropped whenever its client goes away. So each call runs on a task of its own,
//! spawned on the role's runtime with its own handles on the stores, and the request only awaits
//! the task's handle. Dropping the request drops the handle, which detaches the task and never
//! aborts it: the task runs core's call to its end, settling or reporting every commit it sent.
//! An UploadPart whose client went away mid-body still ends: its body then fails, and staging
//! stops on that ([`Stop::Body`]).
//!
//! That task is the request's own commit, not a helper task, so the rule that a spawned helper is
//! aborted on drop (AGENTS.md, *Await discipline*) does not apply to it: aborting it is exactly the
//! drop those functions forbid. What bounds it is the store. No timeout wraps a core call here or
//! between the router and core; every store call ends by the store's own deadlines
//! (`crates/traits/src/lib.rs`, "Operational envelope"), every fragment write by its `W_write`
//! deadline, and the part body by the S3 front door, which fails a body that sends nothing for
//! 30 s or whose transport fails (`wyrd_gateway_s3`, `multipart_body`); staging stops on that
//! failure. A commit the store abandons at its deadline comes back to core as a
//! `CommitUnknownResult`, which core settles by reads or reports. That is how these functions ask
//! to be bounded.
//!
//! A batch whose outcome core could not settle ([`CreateError::InDoubt`],
//! [`AbortError::InDoubt`], [`CompleteError::InDoubt`], and for a part [`StageError::InDoubt`]
//! and [`CommitError::InDoubt`], the quiesce renewal's included) is an `Err`, never a protocol
//! answer: the wire answers it `500 InternalError`, and it is logged here, from the task, with the
//! upload id it names. So is a Complete that stopped ([`CompleteError::Stopped`]: among its
//! causes, a fence it holds and could not release, a session stamped under another clock, a
//! damaged record): its report says what became of its fence, and a fence it leaves standing is
//! the reaper's to settle.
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
//! Complete names its target to core the same way, as the request's bucket, the root and
//! `<bucket>/<key>`: core refuses a session minted for another target `NoSuchUpload`
//! (`complete.rs:1091-1093`) and publishes only there. With it go the list of named parts, the
//! fence's stamp and the clock it is read on (*One clock*), and the inode a publication onto a
//! free name creates (*Complete*).
//!
//! Abort, UploadPart and ListParts take only an upload id to core, so the bucket and key the
//! request names are checked here first, against the session's own target
//! ([`SessionRecord::parent`], [`SessionRecord::object`]; [`session_on_target`]): an upload id
//! acts only on the upload it was minted for, and any other target answers `NoSuchUpload`, as an
//! unknown id does. The target never changes over a session's life (core's transitions keep it),
//! so the check cannot go stale before core reads the session itself. Complete makes the same
//! check here although core makes it again, so that a Complete on another target is answered
//! before its ETags are judged or an inode is minted for it.
//!
//! Abort and Complete read the bucket's record before that check, as ListMultipartUploads does
//! (#1224): a bucket with no record answers `NoSuchBucket`, whatever state the upload is in. An
//! `Aborting` or `Completed` upload does not keep its bucket from being deleted and outlives it
//! until the reaper retires it, so a replay of either in that window is answered as a request
//! into a missing bucket, never as a success.
//!
//! **The fence is the whole of Abort here.** Once it lands ([`AbortOutcome::Fenced`]), or the
//! session was already `Aborting`, the answer is `204` and the gateway sends nothing more: no
//! drain, no teardown commit, and nothing started after the fence. The session and its
//! `retire:bytes:` obligation stay for the custodian's reaper, which proposal 0016 names as the
//! driver of the `Aborting` exit (`0016:575`). That is why the S3 front door serves these verbs only where the deployment
//! declares the reaper (`wyrd_gateway_s3::MULTIPART_REAPER_ENV`).
//!
//! # UploadPart
//!
//! The seam's order first: the part number's range (`1..=`[`MAX_PARTS_PER_SESSION`], S3's
//! `1..=10000`), whatever the upload id; then the id; then the target. Then the session's state,
//! as decision 3's table answers it ([`upload_part_answer`]): every state but `Open` answers
//! `NoSuchUpload` (`0016:975`). Only for an `Open` session does the clock check come next (*One
//! clock*, below), since only then would anything be stamped. Only then does the part start, on
//! its task. Each check is a read or a comparison, so a part refused by any of them writes
//! nothing.
//!
//! The body streams into staging as it arrives; nothing here holds it whole. Where the request
//! signed its payload ([`ContentHash::Expected`]), the body is held to that digest on its way in
//! ([`PayloadChecked`]): a body whose bytes are not the ones signed ends in
//! [`GatewayError::PayloadMismatch`] instead of a clean end, staging stops on it ([`Stop::Body`]),
//! and no commit is attempted, so no part is committed or replaced. What staging registered
//! before the end stays under the attempt's own slot and owned entries, for the reaper to reclaim
//! with the session (`stage.rs`, [`StageError::Stopped`]). The body's own failure is handed back
//! as it came (the payload check's, an `aws-chunked` decode refusal, the transport's), so the
//! wire answers it as it answers the same failure on a PUT. A refused or failed part keeps its
//! slot until the reaper clears it, so an upload that has had [`MAX_INFLIGHT_PARTS`] of them
//! answers `SlowDown` from then on (#1188 releases the slot in the compensation).
//!
//! What staging is given: the chunk size and erasure scheme objects are stored under, the
//! gateway's lease TTL, the custodian's `W_write` ([`wyrd_custodian::gc::W_WRITE_MILLIS`], the
//! window the custodian judges staged writes by), the shipped profile's [`MAX_INFLIGHT_PARTS`]
//! and [`MAX_PART_CHUNKS`], and [`PART_BODY_READ_MILLIS`] as the bound on one body read. That
//! bound is not the one that stops a client gone quiet: staging measures a read of the body it is
//! handed, and one read of a de-framed `aws-chunked` body lasts until a whole chunk has arrived,
//! which a slow client that never stops sending can take minutes over. So the quiet client is
//! stopped where the transport is seen, by the S3 front door (30 s without a byte), and staging's
//! own bound is the upload's residency ceiling, past which no read could matter: by then the
//! reaper has fenced the upload and the part's next renewal stops it. The fleet a chunk is placed
//! on is the one the chunk store names for a chunk's fragments ([`store_topology`]), the
//! placement a single PUT records.
//!
//! # ListParts
//!
//! The listing only reads, so it needs no task of its own. It makes the target check, then
//! answers the session's state as decision 3's table does ([`list_parts_answer`]: `Open` lists
//! the parts committed so far, `Completing` the frozen set, `0016:978`; any other state
//! `NoSuchUpload`), then reads the session's part summaries in one scan of `psum:<id>:`, the
//! fields ListParts needs (`0016:352`). A key or summary that does not decode is an error, never
//! skipped (ADR-0045). **It reads the session again after that scan**, and answers the part set
//! only if that read still finds the session `Open` or `Completing`; otherwise `NoSuchUpload`.
//! That read is the answer's observation point: an abort or a completion that committed while the
//! scan ran never shows as a part set a teardown was taking apart. One that commits after it is
//! not seen: the answer is a snapshot as of that read, and nothing holds the session until the
//! response is sent. The scan is bounded: the gateway admits part numbers up to
//! [`MAX_PARTS_PER_SESSION`], far below [`SCAN_CAP`](wyrd_traits::SCAN_CAP).
//!
//! A part's `modified` time is its summary's `committed_at_millis`, which the seam promises in
//! epoch milliseconds ([`ListedPart::modified`]). As for an upload's creation time (below), that
//! holds only for a session stamped under [`WALL_CLOCK_SOURCE`]: a listing of a session under any
//! other clock fails with an error naming the upload and its clock ([`foreign_part_stamps`]),
//! and never shows those stamps as dates. This gateway writes no part into such a session (*One
//! clock*), so only a restore, a hand edit or a differently clocked gateway leaves one.
//!
//! # Complete
//!
//! The seam's order first, as for a part: the range of every part number the list names
//! (`1..=10000`), whatever the upload id; then the id; then the target. Then the ETags: core
//! names a part by its SHA-256 ([`Digest`]), the ETag this gateway answers for every part, 64
//! lowercase hex characters. A list naming a part by any other spelling names no part this
//! gateway recorded, so it is answered here, without asking core ([`unrecorded_etag`]): as core
//! answers a list naming a part by another digest, the session's state first, then the list's
//! order, then `InvalidPart`. Core takes a named part only as a digest, so such a list could reach
//! it only under a made-up one, after an inode id was spent on it (below). Core would also check
//! the session's clock and its spent attempts between the order and the digests; a part no
//! digest names is `InvalidPart` whatever those hold. Each of these checks is a read or a
//! comparison, so a Complete refused by any of them writes nothing.
//!
//! Then core's Complete runs on its task ([`complete_upload`]). It answers the session's state as
//! decision 3's table does ([`complete_answer`]: `Open` is fenced, `Completing` answers
//! `OperationAborted`, and `Completed` answers the identical request from the tombstone and any
//! other `NoSuchUpload`), checks the session's clock, validates the list against the part set it
//! fences, and publishes. Before core, the task mints the inode a publication onto a free name
//! creates, from the store's shared allocator, as a PUT that creates an object mints one
//! (`wyrd_core::inode_alloc::allocate`): core takes it before it fences, so one id is spent on
//! every Complete that reaches core, whatever it answers. An id no publication used holds no
//! record, so the allocator may hand it out again after a reset of the counter (#1247).
//!
//! No part size is checked here. A minimum part size is S3's rule, not Wyrd's (0016 sets none),
//! and the S3 front door applies it before it calls the seam (`wyrd_gateway_s3`'s
//! `multipart_complete`).
//!
//! # After a publication
//!
//! A flip that publishes installs the upload's `retire:` obligations in the same batch: the part
//! records (`retire:records:s:`), the bytes of the parts the list did not name
//! (`retire:bytes:s:`), and the generation the publication replaced at its key, when that held
//! bytes (`retire:bytes:g:`). Once core answers `Published`, the gateway starts their drain on a
//! task of its own ([`drain_after`]): the custodian walk's own steps ([`drain_publication`]), one
//! batch each, conditioned on the obligation's exact bytes, at most a pass's worth of them. The
//! answer does not wait for it and nothing depends on it finishing: what it leaves stays in the
//! ledger, and the custodian's walk drains it. An identical request answered from the tombstone
//! starts nothing; the call that published started it.
//!
//! # The restore gate
//!
//! After a metadata restore, the post-restore pass (`wyrd custodian --reconcile-after-restore`)
//! must run before any gateway is re-enabled. That deployment order is the guarantee that no
//! gateway serves a multipart verb from a restored image whose sessions the pass has not settled,
//! and the gate is defence in depth beside it. [`unfinished_restore`] reads the store's
//! restore-fence record (`mpufence`, [`MPUFENCE_KEY`]) and nothing else, and the S3 front door
//! refuses every multipart verb `503 ServiceUnavailable` while that record names a pass that began
//! and has not completed (`crate::cli`'s `StoreRestoreGate`). A record that cannot be read or
//! does not decode fails the gate closed. The record cannot be the guarantee: a restore rewinds it with everything
//! else, so an image taken after an earlier pass completed carries a completed record, and one
//! taken before any pass carries none, and in both the gate sees nothing unfinished although this
//! restore's pass has not run.
//!
//! # ListMultipartUploads
//!
//! The listing only reads, so it needs no task of its own: a request dropped mid-read leaves
//! nothing behind, and each read is bounded by the store's own deadline, as above. It reads the
//! bucket's marker first, as a container listing does (`Gateway::list_container`), so an absent
//! bucket answers [`MultipartRefusal::NoSuchContainer`], never an empty list. Then it reads every
//! session in one scan of `mpu:` (`0016:350`). Session records are global, keyed by upload id
//! alone ([`mpu_key`]), and the target lives in the record, so the bucket is a filter applied to
//! each record, never a key range: a session is the bucket's when its parent is the root and its
//! name is `<bucket>/<key>`, the target Create writes. Of those, it keeps the ones core's table
//! lists ([`list_uploads_answer`]: `Open` and `Completing`, `0016:979`), sorted by key, then upload
//! id, the order the seam promises and the wire pages by. A key or record that does not decode is
//! an error, never skipped (ADR-0045): a listing that skipped it would name less than the bucket
//! holds. The scan is bounded: admission holds the live sessions to the ledger's `max_sessions`,
//! at most half of [`SCAN_CAP`](wyrd_traits::SCAN_CAP) by derivation (`knobs.rs`, `MAX_SESSIONS`),
//! and a scan past the cap fails loud rather than truncating.
//!
//! An upload's `initiated` time is its session's `created_at_millis`, and the seam promises it in
//! epoch milliseconds ([`ListedUpload::initiated`]). Only a stamp under [`WALL_CLOCK_SOURCE`] is
//! that. [`create`] stamps every session so, but a record that decodes may name any clock (one a
//! restore, a hand edit or a differently clocked gateway left; `0016:1957-1964`), and its stamp
//! is then a reading of that clock: shown as a date it would be a made-up one, a logical
//! millisecond 1,000 reading as one second into 1970. So a session this listing would name whose
//! clock is any other fails the listing, with an error naming the upload and its clock
//! ([`foreign_clock`]): it is never shown with that stamp and never left out. The reaper alarms
//! on such a session every pass and never judges it, and its exit is an abort, its client's
//! while it is `Open` or an operator's (`wyrd mpu abort`, `0016:1986-2000`), after which it is
//! `Aborting` and no listing names it. A foreign-clocked session the listing does not name,
//! another bucket's or one `Aborting` or `Completed`, shows no time and so fails nothing.
//!
//! An upload the listing names has a key, or the listing fails. The front door opens no upload on
//! an empty key: a path that names none is the bucket's own. But [`create`] opens the upload the
//! seam is asked for and does not refuse an empty key, and a record that decodes may target
//! `<bucket>/` however it came to be (a restore, a hand edit). The front door pages the listing
//! by a key and upload id marker pair, and it reads an empty key marker as no marker, as S3 does,
//! where no key is empty. So a page that ended on such an upload would name a resume point that
//! the next request reads as "from the start", and that request would be answered the same page
//! again, without end. No request on the front door can abort such an upload either. So a session
//! this listing would name whose key is empty fails the listing as a foreign clock does, with an
//! error naming the upload and its exit, the operator's abort ([`empty_key`]): it is never listed
//! and never left out. One the listing does not name, `Aborting` or `Completed`, is on no page
//! and so fails nothing.
//!
//! # One clock (ADR-0009)
//!
//! A session's `created_at_millis`, and every lease, deadline and stamp of a part attempt (its
//! slot's reservation time, its leases, its part's `committed_at_millis`), are read from the
//! access layer's wall clock ([`crate::now_millis`]), and the session records that clock as
//! [`WALL_CLOCK_SOURCE`]. Both lifecycles are the reaper's to judge, by the deployment wall clock,
//! and the deployed reaper reads it under that same name (`crates/server/src/custodian.rs`,
//! `reaper_pass`); a session stamped under any other name would be foreign to it and never
//! judged. A part attempt's timer ([`PartRuntime`]) is the runtime's; it may wake early or late
//! against that clock, and staging reads the clock again when it wakes.
//!
//! The reaper reads a session's `clock_source` once and then trusts every stamp under that
//! session, so every writer of one must share it (`0016:1966-1980`). UploadPart writes several,
//! so before anything is reserved it compares the session's `clock_source` with its own,
//! [`WALL_CLOCK_SOURCE`], and refuses a session stamped under any other: nothing is written, the
//! refusal is raised to the operator as a counter and an audit event naming both clocks, as the
//! reaper raises a foreign session ([`alarm_foreign_clock`]), and the request is answered
//! [`GatewayError::ForeignClock`], which the S3 front door answers `503 ServiceUnavailable`
//! (`0016:1974-1976`). The check follows the state answer: a session that is not `Open` takes no
//! stamp whatever its clock, so it answers `NoSuchUpload` and raises no alarm.
//!
//! Complete stamps two things, both read from that clock and both under [`WALL_CLOCK_SOURCE`]:
//! its fence's `fenced_at_millis`, which the reaper measures `W_completing` from, and the flip's
//! `completed_at_millis`, which it measures `W_tombstone` from and which the published object's
//! `modified` shares (core reads the clock it is handed once, at the flip). Core compares the
//! session's `clock_source` with the request's before it fences and stops on any other, which
//! answers `500` here as every stopped Complete does. The drain after a publication stamps the
//! marks it writes from the same clock ([`AccessClock`]): the one this gateway's deletes and
//! overwrites stamp their marks from, and the deployed custodian's GC measures them by.
//!
//! The listings make no clock reading of their own: each hands a stamp on as a wall-clock time
//! only when the session names that same clock (*ListParts*, *ListMultipartUploads*), and the S3
//! front door shows that stamp as stored, compared with no clock of its own either. So a shown
//! creation or commit time is one reading of one clock, the same in every listing.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use sha2::{Digest as _, Sha256};
use tracing::Instrument;
use wyrd_core::metadata;
use wyrd_core::metadata::{EcScheme, SegmentNonce};
use wyrd_core::multipart::abort::{abort_session, AbortError};
use wyrd_core::multipart::commit::{self, CommitError, UploadPartError};
use wyrd_core::multipart::complete::{
    complete_upload, CompleteError, CompleteRequest, NamedParts as CoreNamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{create_session, CreateError, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{StageClock, StageError, StageRequest, StageRuntime, Stop};
use wyrd_core::multipart::{
    complete_answer, decode_fence_generation, decode_part_summary, decode_session_record,
    list_parts_answer, list_uploads_answer, mpu_key, parse_mpu_key, parse_psum_key, psum_range,
    upload_part_answer, AbortOutcome, AttemptId, Backpressure, Budget, CompleteAnswer,
    CompleteOutcome, CreateOutcome, Digest, InvalidPart, ListPartsAnswer, ListUploadsAnswer,
    PartNumber, Publication, Refusal, SessionRecord, SessionState, UploadId, UploadPartAnswer,
    UploadPartOutcome, MAX_INFLIGHT_PARTS, MAX_PARTS_PER_SESSION, MAX_PART_CHUNKS, MPUFENCE_KEY,
    MPU_PREFIX, WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_custodian::reaper::W_SESSION_MILLIS;
use wyrd_custodian::retirement::drain_publication;
use wyrd_gateway_core::{
    ContentHash, GatewayError, ListedPart, ListedUpload, MultipartAbortAnswer,
    MultipartBackpressure, MultipartCompleteAnswer, MultipartCreateAnswer, MultipartInvalidPart,
    MultipartListPartsAnswer, MultipartListUploadsAnswer, MultipartPublication, MultipartRefusal,
    MultipartUploadPartAnswer, NamedParts,
};
use wyrd_testkit::Clock;
use wyrd_traits::{BoxError, ChunkId, MetadataStore, PlacementChunkStore, Result};

use crate::{now_millis, random_token, AllocClock, ChunkIds, ROOT};

/// The target of every multipart signal this adapter raises on the audit seam.
const AUDIT_TARGET: &str = "wyrd.gateway.multipart.audit";

/// How long one read of a part body may stay pending before staging stops the part
/// ([`StageRequest::body_idle_millis`], [`Stop::BodyIdle`]): the upload's residency ceiling,
/// `W_session` ([`W_SESSION_MILLIS`]), measured on the clock that owns the part's leases. It is
/// not the bound on a client gone quiet, which the S3 front door applies to the transport (module
/// doc, *UploadPart*), and it never cuts off a body that is still arriving, however long one
/// `aws-chunked` chunk takes. No read can matter past it: by then the reaper has fenced the
/// upload, and the part's next renewal stops it.
const PART_BODY_READ_MILLIS: u64 = W_SESSION_MILLIS;

/// The object a multipart verb names: a key in a container, as the request spelled them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Target<'a> {
    /// The container (the S3 bucket).
    pub(crate) container: &'a str,
    /// The object key, relative to the container.
    pub(crate) key: &'a str,
}

impl Target<'_> {
    /// The name a session on this target records ([`SessionRecord::object`]): `<container>/<key>`,
    /// as Create spells it and a `PutObject` to the same key names its dirent.
    fn object(&self) -> String {
        format!("{}/{}", self.container, self.key)
    }
}

/// What an UploadPart needs of the gateway, owned, so the task that runs it can outlive the
/// request that started it (module doc, *A commit once sent is never abandoned*).
pub(crate) struct PartWriter<M, C> {
    /// The metadata store.
    pub(crate) meta: Arc<M>,
    /// The chunk store the part's fragments are written to.
    pub(crate) chunks: Arc<C>,
    /// The gateway's chunk-id minter, its sequence shared with the PUT paths.
    pub(crate) chunk_ids: ChunkIds,
    /// Bytes per chunk, as objects are stored.
    pub(crate) chunk_size: usize,
    /// The erasure scheme objects are stored under.
    pub(crate) scheme: EcScheme,
    /// How long a lease the attempt writes runs past the reading it is written at.
    pub(crate) lease_ttl_millis: u64,
    /// The role's metrics sink, for the counter a foreign-clocked session raises
    /// ([`alarm_foreign_clock`]); `None` sends it to the ambient subscriber.
    pub(crate) metrics: Option<tracing::Dispatch>,
}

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
    // The bucket's record, as ListMultipartUploads reads it (#1224): an upload outlives a deleted
    // bucket while the reaper retires it, and a replay into a bucket with no record answers that
    // the bucket is missing, never as if it were there.
    // deferred: #1234 — an upload replayed into a re-created bucket
    if !bucket_exists(&**meta, container).await? {
        return Ok(MultipartAbortAnswer::Refused(
            MultipartRefusal::NoSuchContainer,
        ));
    }
    // The target check (module doc). A read sends no commit, so a request dropped here leaves
    // nothing behind.
    let target = Target { container, key };
    if session_on_target(&**meta, &upload_id, target, "abort")
        .await?
        .is_none()
    {
        return Ok(MultipartAbortAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    }
    let meta = Arc::clone(meta);
    let task = tokio::spawn(
        async move { abort_answer(abort_session(&*meta, &upload_id).await) }
            .instrument(tracing::Span::current()),
    );
    joined(task.await)
}

/// `CompleteMultipartUpload` of upload `upload_id` on `target`, publishing the parts
/// `named_parts` names (module doc, *Complete*): the part numbers' range, the upload id, the
/// target and the named ETags are checked first, then core's Complete runs to its end on a task
/// of its own, and a publication it lands starts the upload's drain ([`drain_after`]).
pub(crate) async fn complete<M>(
    meta: &Arc<M>,
    target: Target<'_>,
    upload_id: &str,
    named_parts: NamedParts,
) -> Result<MultipartCompleteAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
{
    // The range first, whatever the upload id (the seam's contract): the first number in the list
    // outside S3's `1..=10000`.
    let mut named = Vec::with_capacity(named_parts.as_slice().len());
    for (part_number, etag) in named_parts.into_vec() {
        let Some(number) = admitted_part_number(part_number) else {
            return Ok(MultipartCompleteAnswer::Refused(
                MultipartRefusal::PartNumberOutOfRange { part_number },
            ));
        };
        named.push((number, etag));
    }
    let Ok(upload_id) = UploadId::new(upload_id) else {
        return Ok(MultipartCompleteAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    // The bucket's record, as for Abort (#1224): a replay of a completed upload into a bucket
    // with no record answers that the bucket is missing, never the recorded publication. A
    // bucket a delete holds still has its record; core's validation refuses it.
    // deferred: #1234 — an upload replayed into a re-created bucket
    if !bucket_exists(&**meta, target.container).await? {
        return Ok(MultipartCompleteAnswer::Refused(
            MultipartRefusal::NoSuchContainer,
        ));
    }
    // The target check (module doc). A read sends no commit, so a request dropped here leaves
    // nothing behind.
    let Some(session) = session_on_target(&**meta, &upload_id, target, "complete").await? else {
        return Ok(MultipartCompleteAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    let mut parts = Vec::with_capacity(named.len());
    for (part_number, etag) in &named {
        let Ok(digest) = Digest::from_hex(etag) else {
            return Ok(unrecorded_etag(session.state(), &named, *part_number));
        };
        parts.push((*part_number, digest));
    }
    // Never empty: the seam's list cannot be.
    let parts = CoreNamedParts::new(parts).map_err(|empty| -> BoxError { Box::new(empty) })?;
    let meta = Arc::clone(meta);
    let bucket = target.container.to_string();
    let object = target.object();
    let task = tokio::spawn(
        async move {
            // The inode a flip that finds the name free creates, minted as a PUT that creates an
            // object mints one (`Gateway::commit_written`): from the store's shared allocator,
            // never a per-process counter. Core takes it before its fence, so one id is spent on
            // every Complete that gets this far, whatever it answers; an unused id holds nothing.
            let fresh_inode =
                match wyrd_core::inode_alloc::allocate(&*meta, &mut AllocClock::new()).await {
                    Ok(fresh_inode) => fresh_inode,
                    Err(err) => {
                        tracing::error!(
                            target: "wyrd.gateway.multipart",
                            upload_id = %upload_id,
                            error = %err,
                            "CompleteMultipartUpload could not mint the inode its publication may \
                             create; answered 500 with nothing sent to the session",
                        );
                        return Err(err);
                    }
                };
            let request = CompleteRequest {
                bucket: &bucket,
                parent: ROOT,
                object: &object,
                parts: &parts,
                // The fence's stamp, which the reaper measures `W_completing` from (module doc,
                // *One clock*).
                fenced_at_millis: now_millis(),
                clock_source: WALL_CLOCK_SOURCE,
            };
            let publish = PublishRequest { fresh_inode };
            let outcome = complete_upload(&*meta, &upload_id, &request, &publish, now_millis).await;
            complete_outcome(&meta, &upload_id, outcome)
        }
        .instrument(tracing::Span::current()),
    );
    joined(task.await)
}

/// What a Complete answers whose list names part `part_number` by an ETag that is not 64
/// lowercase hex characters, the only spelling of an ETag this gateway answers (module doc,
/// *Complete*). No recorded part carries it, so core is not asked: the answer is the one core
/// gives a list naming a part by another digest. The session's state first ([`complete_answer`],
/// with no fingerprint: such a list is never the identical retry), then the list's order, then
/// `InvalidPart` at that part, whatever the session's clock and spent attempts, which core checks
/// before the digests.
fn unrecorded_etag(
    state: &SessionState,
    named: &[(PartNumber, String)],
    part_number: PartNumber,
) -> MultipartCompleteAnswer {
    let refusal = match complete_answer(Some(state), None) {
        CompleteAnswer::Refused(refusal) => seam_refusal(refusal),
        // Only a request whose fingerprint matches is answered from the tombstone, and one with
        // no fingerprint never does; answered as any other list on a `Completed` session.
        CompleteAnswer::AlreadyCompleted(_) => MultipartRefusal::NoSuchUpload,
        CompleteAnswer::Fences => match named.windows(2).find(|pair| pair[1].0 <= pair[0].0) {
            // Strictly ascending, each once (core's `InvalidPart::OutOfOrder`), at the later of
            // the first pair that breaks it.
            Some(pair) => MultipartRefusal::InvalidPart {
                part_number: pair[1].0.get(),
                reason: MultipartInvalidPart::OutOfOrder,
            },
            None => MultipartRefusal::InvalidPart {
                part_number: part_number.get(),
                reason: MultipartInvalidPart::DigestMismatch,
            },
        },
    };
    MultipartCompleteAnswer::Refused(refusal)
}

/// The generation of the store's restore-fence record (`mpufence`, [`MPUFENCE_KEY`]) when it names
/// a post-restore pass that began and has not completed: the restore gate's one read (module doc,
/// *The restore gate*). `None` when the record is absent or its generation is complete. A record
/// that does not decode is an error, never taken for either (ADR-0045), so the gate fails closed
/// on it.
pub(crate) async fn unfinished_restore<M>(meta: &M) -> Result<Option<u64>>
where
    M: MetadataStore,
{
    let Some(value) = meta.get(MPUFENCE_KEY).await? else {
        return Ok(None);
    };
    let fence = decode_fence_generation(&value).map_err(|torn| -> BoxError {
        format!("multipart restore gate: the restore-fence record is invalid: {torn}").into()
    })?;
    Ok((!fence.is_complete()).then(|| fence.generation()))
}

/// `UploadPart` of part `part_number` of upload `upload_id` on `target`: the part number's range,
/// the upload id, the target, the session's state and then its clock source are checked first,
/// then core's composed part upload runs to its end on a task of its own, the body held to the
/// payload check `expected` carries (module doc, *UploadPart*).
pub(crate) async fn upload_part<M, C, S>(
    part: PartWriter<M, C>,
    target: Target<'_>,
    upload_id: &str,
    part_number: u32,
    body: S,
    expected: ContentHash,
) -> Result<MultipartUploadPartAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
    C: PlacementChunkStore + Send + Sync + 'static,
    S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
{
    // The range first, whatever the upload id (the seam's contract): S3's `1..=10000`, which is
    // the session's part capacity.
    let Some(number) = admitted_part_number(part_number) else {
        return Ok(MultipartUploadPartAnswer::Refused(
            MultipartRefusal::PartNumberOutOfRange { part_number },
        ));
    };
    let Ok(upload_id) = UploadId::new(upload_id) else {
        return Ok(MultipartUploadPartAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    // The target check (module doc), before anything is reserved: a part sent to another target
    // writes nothing at all.
    let Some(session) = session_on_target(&*part.meta, &upload_id, target, "upload part").await?
    else {
        return Ok(MultipartUploadPartAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    // The state answer (`0016:975`): every state but `Open` refuses the part, whatever the
    // session's clock, since nothing would be stamped into it.
    if let UploadPartAnswer::Refused(refusal) = upload_part_answer(Some(session.state())) {
        return Ok(MultipartUploadPartAnswer::Refused(seam_refusal(refusal)));
    }
    // The clock check (module doc, *One clock*), before anything is reserved: every stamp this
    // part writes is read from the wall clock, so a session stamped under another source takes
    // none of them. The source never changes over a session's life, so the check cannot go stale
    // before staging reads the session itself.
    if session.clock_source() != WALL_CLOCK_SOURCE {
        alarm_foreign_clock(&upload_id, session.clock_source(), part.metrics.as_ref());
        return Err(Box::new(GatewayError::ForeignClock {
            upload_id: upload_id.as_str().to_string(),
            upload_clock: session.clock_source().to_string(),
            gateway_clock: WALL_CLOCK_SOURCE.to_string(),
        }));
    }
    let task = tokio::spawn(
        async move {
            let topology = store_topology(&*part.chunks, part.scheme);
            let attempt_id = AttemptId::new(random_token())
                .expect("32 lowercase hex characters are an attempt id");
            let request = StageRequest {
                upload_id: &upload_id,
                part_number: number,
                attempt_id: &attempt_id,
                max_inflight_parts: MAX_INFLIGHT_PARTS,
                lease_ttl_millis: part.lease_ttl_millis,
                chunk_size: part.chunk_size,
                scheme: part.scheme,
                topology: &topology,
                write_window_millis: wyrd_custodian::gc::W_WRITE_MILLIS,
                max_part_chunks: MAX_PART_CHUNKS,
                body_idle_millis: PART_BODY_READ_MILLIS,
            };
            let mut runtime = PartRuntime {
                chunk_ids: part.chunk_ids,
            };
            let body = PayloadChecked::new(body, expected);
            let outcome =
                commit::upload_part(&*part.meta, &*part.chunks, &mut runtime, &request, body).await;
            upload_part_outcome(outcome)
        }
        .instrument(tracing::Span::current()),
    );
    joined(task.await)
}

/// `ListParts` of upload `upload_id` on `target`: its complete part set, ascending by part
/// number, as a session read taken after the part scan finds it (module doc, *ListParts*). It
/// writes nothing.
pub(crate) async fn list_parts<M>(
    meta: &M,
    target: Target<'_>,
    upload_id: &str,
) -> Result<MultipartListPartsAnswer>
where
    M: MetadataStore,
{
    let Ok(upload_id) = UploadId::new(upload_id) else {
        return Ok(MultipartListPartsAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    let Some(session) = session_on_target(meta, &upload_id, target, "list parts").await? else {
        return Ok(MultipartListPartsAnswer::Refused(
            MultipartRefusal::NoSuchUpload,
        ));
    };
    if let ListPartsAnswer::Refused(refusal) = list_parts_answer(Some(session.state())) {
        return Ok(MultipartListPartsAnswer::Refused(seam_refusal(refusal)));
    }
    // A part's commit stamp is epoch milliseconds only under the wall clock's name (module doc,
    // *ListParts*). Checked here, for a session the table lists, and no earlier.
    if session.clock_source() != WALL_CLOCK_SOURCE {
        return Err(foreign_part_stamps(
            &upload_id,
            session.object(),
            session.clock_source(),
        ));
    }
    let mut parts = Vec::new();
    for (key, value) in meta.scan(&psum_range(&upload_id)).await? {
        let torn = |reason: &dyn std::fmt::Display| -> BoxError {
            format!(
                "multipart list parts: upload {upload_id}: the part summary at {} is invalid: \
                 {reason}",
                String::from_utf8_lossy(&key)
            )
            .into()
        };
        let (owner, number) = parse_psum_key(&key).map_err(|err| torn(&err))?;
        if owner != upload_id {
            return Err(torn(&format!(
                "the key names upload {owner}, outside the range read"
            )));
        }
        let summary = decode_part_summary(&value).map_err(|err| torn(&err))?;
        parts.push(ListedPart {
            part_number: number.get(),
            etag: summary.digest.to_hex(),
            size: summary.len,
            modified: summary.committed_at_millis,
        });
    }
    // The observation point (module doc, *ListParts*): the session read again after the scan,
    // which answers the part set only while it is still listable.
    let still = session_on_target(meta, &upload_id, target, "list parts").await?;
    if let ListPartsAnswer::Refused(refusal) =
        list_parts_answer(still.as_ref().map(SessionRecord::state))
    {
        return Ok(MultipartListPartsAnswer::Refused(seam_refusal(refusal)));
    }
    // Key order is part-number order, but a scan's order is the store's to choose (trait
    // contract), so the answer is sorted here: the seam promises ascending part numbers.
    parts.sort_by_key(|part| part.part_number);
    Ok(MultipartListPartsAnswer::Listed(parts))
}

/// `ListMultipartUploads` of `container`: every session on it that core's table lists, sorted by
/// key, then upload id (module doc, *ListMultipartUploads*). It writes nothing.
pub(crate) async fn list_uploads<M>(meta: &M, container: &str) -> Result<MultipartListUploadsAnswer>
where
    M: MetadataStore,
{
    if !bucket_exists(meta, container).await? {
        return Ok(MultipartListUploadsAnswer::Refused(
            MultipartRefusal::NoSuchContainer,
        ));
    }
    let in_bucket = format!("{container}/");
    let mut uploads = Vec::new();
    for (key, value) in meta.scan(MPU_PREFIX).await? {
        let torn = |reason: &dyn std::fmt::Display| -> BoxError {
            format!(
                "multipart list uploads: the session record at {} is invalid: {reason}",
                String::from_utf8_lossy(&key)
            )
            .into()
        };
        let upload_id = parse_mpu_key(&key).map_err(|err| torn(&err))?;
        let session = decode_session_record(&value).map_err(|err| torn(&err))?;
        // Another bucket's session is not this listing's: a filter, never a skip of a record
        // this listing owns.
        if session.parent() != ROOT {
            continue;
        }
        let Some(object_key) = session.object().strip_prefix(&in_bucket) else {
            continue;
        };
        match list_uploads_answer(Some(session.state())) {
            ListUploadsAnswer::Listed => {
                // An upload on the bucket's empty key is one no page can be resumed after (module
                // doc). Checked here, for a session this listing names: one it does not name is
                // on no page.
                if object_key.is_empty() {
                    return Err(empty_key(&upload_id, session.object()));
                }
                // The stamp is epoch milliseconds only under the wall clock's name (module doc).
                // Checked here, for a session this listing names, and no earlier: one it does
                // not name shows no time.
                if session.clock_source() != WALL_CLOCK_SOURCE {
                    return Err(foreign_clock(
                        &upload_id,
                        session.object(),
                        session.clock_source(),
                    ));
                }
                uploads.push(ListedUpload {
                    key: object_key.to_string(),
                    upload_id: upload_id.as_str().to_string(),
                    initiated: session.created_at_millis(),
                });
            }
            ListUploadsAnswer::NotListed => {}
        }
    }
    // `scan` order is the store's to choose (trait contract); the seam promises this one.
    uploads.sort_by(|a, b| {
        a.key
            .cmp(&b.key)
            .then_with(|| a.upload_id.cmp(&b.upload_id))
    });
    Ok(MultipartListUploadsAnswer::Listed(uploads))
}

/// Whether `container` has a bucket record: the plain read ListMultipartUploads, Abort and
/// Complete make before they read a session (ADR-0046 decision 4).
async fn bucket_exists<M>(meta: &M, container: &str) -> Result<bool>
where
    M: MetadataStore,
{
    Ok(meta.get(&metadata::bucket_key(container)).await?.is_some())
}

/// The target check (module doc): the session `upload_id` names, if it is on `target`. `None`
/// when no session has that id or it is on another target, which every verb answers as it
/// answers an unknown id. A record that does not decode is an error naming `verb`, never a skip.
async fn session_on_target<M>(
    meta: &M,
    upload_id: &UploadId,
    target: Target<'_>,
    verb: &str,
) -> Result<Option<SessionRecord>>
where
    M: MetadataStore,
{
    let Some(bytes) = meta.get(&mpu_key(upload_id)).await? else {
        return Ok(None);
    };
    let session = decode_session_record(&bytes).map_err(|torn| -> BoxError {
        format!(
            "multipart {verb}: upload {upload_id}: the stored session record is invalid: {torn}"
        )
        .into()
    })?;
    let on_target = session.parent() == ROOT && session.object() == target.object();
    Ok(on_target.then_some(session))
}

/// `part_number` as a part number this gateway admits: S3's `1..=10000`, which is
/// [`MAX_PARTS_PER_SESSION`], the session's part capacity.
fn admitted_part_number(part_number: u32) -> Option<PartNumber> {
    if !(1..=MAX_PARTS_PER_SESSION).contains(&part_number) {
        return None;
    }
    PartNumber::new(part_number).ok()
}

/// The fleet a part's chunks are placed on: the D servers the chunk store names for a chunk's
/// fragments ([`PlacementChunkStore::placement`]), the placement a single PUT records
/// (`write::plan_write`), each in a failure domain of its own. Each domain is labelled by its
/// fragment's position, zero-padded, so the selector, which takes equally loaded domains in
/// label order, hands back that same placement. Staging leaves out a server with a drain record
/// at every plan (`stage.rs` module doc, *Order, and the drain fence*).
fn store_topology(chunks: &impl PlacementChunkStore, scheme: EcScheme) -> Topology {
    let fragments = match scheme {
        EcScheme::None => 1,
        EcScheme::ReedSolomon { k, m } => u16::from(k) + u16::from(m),
    };
    // deferred: #1189 — one chunk's placement, not the fleet: a drain record on a placed server
    // leaves fewer domains than fragments, and a spare server is never offered.
    let mut topology = Topology::default();
    for (position, dserver) in chunks.placement(fragments).into_iter().enumerate() {
        topology.register(dserver, format!("fragment-{position:05}"));
    }
    topology
}

/// Core's part upload outcome as the seam's answer.
fn upload_part_outcome(
    outcome: std::result::Result<UploadPartOutcome, UploadPartError>,
) -> Result<MultipartUploadPartAnswer> {
    match outcome {
        Ok(UploadPartOutcome::Committed {
            part_number,
            digest,
        }) => Ok(MultipartUploadPartAnswer::Committed {
            part_number: part_number.get(),
            etag: digest.to_hex(),
        }),
        Ok(UploadPartOutcome::Refused(refusal)) => {
            Ok(MultipartUploadPartAnswer::Refused(seam_refusal(refusal)))
        }
        // The body's own failure, handed back as it came (module doc, *UploadPart*): no commit
        // was attempted.
        Err(UploadPartError::Stage(StageError::Stopped {
            cause: Stop::Body(failed),
            ..
        })) => Err(failed),
        Err(err) => {
            if let Some((upload_id, may_still_commit)) = part_in_doubt(&err) {
                tracing::error!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %upload_id,
                    may_still_commit,
                    error = %err,
                    "UploadPart left a batch in doubt; answered 500, never a protocol answer",
                );
            }
            Err(Box::new(err))
        }
    }
}

/// The upload and the `may_still_commit` of a part attempt's batch in doubt, if `err` reports
/// one: staging's, the part commit's, or the commit's quiesce renewal's.
fn part_in_doubt(err: &UploadPartError) -> Option<(&UploadId, bool)> {
    match err {
        UploadPartError::Stage(StageError::InDoubt(doubt))
        | UploadPartError::Commit(CommitError::Renewal {
            error: StageError::InDoubt(doubt),
            ..
        }) => Some((&doubt.upload_id, doubt.may_still_commit)),
        UploadPartError::Commit(CommitError::InDoubt(doubt)) => {
            Some((&doubt.upload_id, doubt.may_still_commit))
        }
        UploadPartError::Stage(StageError::Stopped { .. })
        | UploadPartError::Commit(CommitError::Renewal { .. } | CommitError::Stopped { .. }) => {
            None
        }
    }
}

/// Why a listing that would name upload `upload_id`, on `object`, fails: its session's creation
/// stamp is a reading of the clock `clock_source` names, not of the wall clock, so it is no epoch
/// time the listing can show (module doc, *ListMultipartUploads*). It names the upload, its
/// clock and the operator's exit, for the log; the wire answers it `500 InternalError`.
fn foreign_clock(upload_id: &UploadId, object: &str, clock_source: &str) -> BoxError {
    format!(
        "multipart list uploads: upload {upload_id} on {object:?} is stamped under clock source \
         {clock_source:?}, not the wall clock ({WALL_CLOCK_SOURCE:?}), so its creation stamp is no \
         wall-clock time and the listing that would show it is refused; an operator abort of the \
         upload (`wyrd mpu abort --upload-id {upload_id}`) lets its bucket list again"
    )
    .into()
}

/// Why ListParts of upload `upload_id`, on `object`, fails: its session names the clock
/// `clock_source`, not the wall clock, so its parts' commit stamps are readings of that clock and
/// no epoch time the listing can show (module doc, *ListParts*). It names the upload, its clock
/// and the operator's exit, for the log; the wire answers it `500 InternalError`, as the upload
/// listing answers the same session ([`foreign_clock`]).
fn foreign_part_stamps(upload_id: &UploadId, object: &str, clock_source: &str) -> BoxError {
    format!(
        "multipart list parts: upload {upload_id} on {object:?} is stamped under clock source \
         {clock_source:?}, not the wall clock ({WALL_CLOCK_SOURCE:?}), so its parts' commit \
         stamps are no wall-clock times and the listing that would show them is refused; an \
         abort of the upload (`wyrd mpu abort --upload-id {upload_id}`) ends it"
    )
    .into()
}

/// Why a listing that would name upload `upload_id` fails: its session's target `object` is the
/// bucket's name and its `/` with no key after them, the bucket's empty key, which no page of the
/// listing can be resumed after and no request on the front door can name (module doc,
/// *ListMultipartUploads*). It names the upload, its target and the operator's exit, for the log;
/// the wire answers it `500 InternalError`.
fn empty_key(upload_id: &UploadId, object: &str) -> BoxError {
    format!(
        "multipart list uploads: upload {upload_id} targets {object:?}, the empty key of its \
         bucket, which no listing page can be resumed after and no S3 request can name, so the \
         listing that would show it is refused; an operator abort of the upload (`wyrd mpu abort \
         --upload-id {upload_id}`) lets its bucket list again"
    )
    .into()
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

/// Core's Complete outcome as the seam's answer. A publication this call's flip landed starts the
/// upload's drain ([`drain_after`]); an identical retry answered from the tombstone starts
/// nothing, since the call that published started it.
fn complete_outcome<M>(
    meta: &Arc<M>,
    upload_id: &UploadId,
    outcome: std::result::Result<CompleteOutcome, CompleteError>,
) -> Result<MultipartCompleteAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
{
    match outcome {
        Ok(CompleteOutcome::Published(publication)) => {
            drain_after(meta, upload_id, &publication);
            Ok(MultipartCompleteAnswer::Published(seam_publication(
                &publication,
            )))
        }
        Ok(CompleteOutcome::AlreadyCompleted(publication)) => Ok(
            MultipartCompleteAnswer::AlreadyCompleted(seam_publication(&publication)),
        ),
        Ok(CompleteOutcome::Refused(refusal)) => {
            Ok(MultipartCompleteAnswer::Refused(seam_refusal(refusal)))
        }
        Err(err) => {
            match &err {
                CompleteError::InDoubt(doubt) => tracing::error!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %doubt.upload_id,
                    may_still_commit = doubt.may_still_commit,
                    error = %err,
                    "CompleteMultipartUpload left a commit in doubt; answered 500, never a \
                     protocol answer",
                ),
                CompleteError::Stopped(stopped) => tracing::error!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %stopped.upload_id,
                    error = %err,
                    "CompleteMultipartUpload stopped; answered 500, never a protocol answer",
                ),
            }
            Err(Box::new(err))
        }
    }
}

/// A publication as the seam carries it: the ETag as core composed it, `-N` suffix included, and
/// the flip's stamp, a wall-clock reading (module doc, *One clock*).
fn seam_publication(publication: &Publication) -> MultipartPublication {
    MultipartPublication {
        etag: publication.etag.to_string(),
        modified: publication.completed_at_millis,
    }
}

/// Start the drain of what upload `upload_id`'s publication left owed (module doc, *After a
/// publication*): the obligations of its two `retire:` session ranges, and the generation the
/// flip superseded, one version below the published one on the same inode. A flip onto a free
/// name superseded nothing, and the row it would name is absent, which costs one read.
///
/// Detached on purpose, and never aborted with the request: it is bounded by itself
/// ([`STEPS_PER_PASS`](wyrd_custodian::retirement::STEPS_PER_PASS) steps, each one batch the store
/// bounds), and every step is a whole batch conditioned on its obligation's exact bytes, so where
/// it stops (its budget, a hold, the process ending) the ledger is as a custodian pass leaves it,
/// and the custodian's walk drains the rest. The answer does not wait for it.
fn drain_after<M>(meta: &Arc<M>, upload_id: &UploadId, publication: &Publication)
where
    M: MetadataStore + Send + Sync + 'static,
{
    let meta = Arc::clone(meta);
    let upload_id = upload_id.clone();
    let superseded = publication
        .version
        .checked_sub(1)
        .map(|version| (publication.inode, version));
    tokio::spawn(
        async move {
            match drain_publication(&*meta, &AccessClock, &upload_id, superseded).await {
                Ok(drained) => tracing::debug!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %upload_id,
                    drained = ?drained,
                    "the post-Complete drain ran; the custodian drains whatever it left",
                ),
                Err(err) => tracing::warn!(
                    target: "wyrd.gateway.multipart",
                    upload_id = %upload_id,
                    error = %err,
                    "the post-Complete drain stopped on an error; the custodian drains what it \
                     left",
                ),
            }
        }
        .instrument(tracing::Span::current()),
    );
}

/// The access layer's wall clock ([`now_millis`]) as the retirement drain's clock: what a mark the
/// post-Complete drain writes is stamped with. GC measures a mark's grace on the deployment wall
/// clock, the one the deployed custodian reads (`crates/server/src/custodian.rs`, `LoopClock`
/// over `wall_clock_millis`) and the one this gateway's own deletes and overwrites stamp their
/// marks from (`crate::now_millis`, `metadata::unlink`, `write::commit_overwrite`), so every mark
/// of one fragment's lifecycle is read from one clock (ADR-0009).
struct AccessClock;

impl Clock for AccessClock {
    fn now_millis(&self) -> u64 {
        now_millis()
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

/// The alarm `0016:1974-1976` asks of a writer refusing a foreign-clocked session, "the same
/// alarm the reaper raises" (`wyrd_custodian::reaper`, `emit_foreign`): a counter into the role's
/// metrics sink, and an audit event naming the upload and both clock sources. Raised once per
/// refused UploadPart.
fn alarm_foreign_clock(upload_id: &UploadId, session: &str, metrics: Option<&tracing::Dispatch>) {
    emit_metric(metrics, || {
        tracing::warn!(monotonic_counter.multipart_foreign_clock_refusals = 1_u64);
    });
    tracing::warn!(
        target: AUDIT_TARGET,
        action = "foreign-clock",
        upload_id = %upload_id,
        clock_source = %session,
        gateway_clock_source = WALL_CLOCK_SOURCE,
        "UploadPart refused: the upload is stamped under a clock this gateway does not stamp \
         under, so it writes no part into it; abort the upload, or serve it from a gateway under \
         its clock — operator signal",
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

    fn wait(&mut self, millis: u64) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(Duration::from_millis(millis))
    }
}

/// A part body held to its request's payload check ([`ContentHash`]). Its pieces pass through
/// unchanged. Where the request signed a digest ([`ContentHash::Expected`]), their SHA-256 is
/// taken as they pass, and the body's end is answered [`GatewayError::PayloadMismatch`]
/// **instead of** a clean end when the digest of what arrived is not the one signed: staging
/// reads that as the body failing ([`Stop::Body`]) and stops before any commit. After an error,
/// or a clean end, it yields nothing more and never polls the inner stream again. `Unpin` for the
/// reason `HashingSource` is (`lib.rs`).
struct PayloadChecked<S> {
    inner: S,
    /// The running digest and the signed one; `None` for an unverified body.
    check: Option<(Sha256, String)>,
    finished: bool,
}

impl<S> PayloadChecked<S> {
    fn new(inner: S, expected: ContentHash) -> Self {
        let check = match expected {
            ContentHash::Expected(signed) => Some((Sha256::new(), signed)),
            ContentHash::Unverified => None,
        };
        Self {
            inner,
            check,
            finished: false,
        }
    }
}

impl<S> Stream for PayloadChecked<S>
where
    S: Stream<Item = Result<Bytes>> + Unpin,
{
    type Item = Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(piece))) => {
                if let Some((hasher, _)) = &mut this.check {
                    hasher.update(&piece);
                }
                Poll::Ready(Some(Ok(piece)))
            }
            Poll::Ready(Some(Err(failed))) => {
                this.finished = true;
                Poll::Ready(Some(Err(failed)))
            }
            Poll::Ready(None) => {
                this.finished = true;
                let Some((hasher, signed)) = this.check.take() else {
                    return Poll::Ready(None);
                };
                let arrived = crate::hex(&hasher.finalize());
                if crate::constant_time_eq(arrived.as_bytes(), signed.as_bytes()) {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Err(Box::new(GatewayError::PayloadMismatch))))
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// What core's part upload asks of its caller's runtime ([`StageRuntime`]): the access layer's
/// wall clock (module doc, *One clock*), the gateway's chunk ids ([`ChunkIds`]), and the
/// runtime's timer.
struct PartRuntime {
    chunk_ids: ChunkIds,
}

impl StageClock for PartRuntime {
    fn now_millis(&self) -> u64 {
        now_millis()
    }
}

impl StageRuntime for PartRuntime {
    fn next_chunk_id(&mut self) -> ChunkId {
        self.chunk_ids.mint()
    }

    fn wait(&self, millis: u64) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(Duration::from_millis(millis))
    }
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
