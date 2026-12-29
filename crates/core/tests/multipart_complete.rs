//! Issue #1007 — `CompleteMultipartUpload`'s **fence phase**,
//! `wyrd_core::multipart::complete::fence_complete`, driven over a real store
//! (`RedbMetadataStore::in_memory()`) on a multi-thread tokio runtime (proposal 0016's
//! *Complete fence* and *Fence release* rows, `0016:661`, `:664`, and decision 3, `0016:895-1036`).
//!
//! Every session here is made by Create (`create_session`, #894). Parts are planted as canonical
//! `part:` / `psum:` records through the key and record helpers, with no staging. A
//! `Completing`, `Completed` or `Aborting` session is that session's record overwritten with
//! canonical bytes the decoder accepts.
//!
//! * **(E)** Answers by state (`0016:976`): a `Completed` tombstone answers an identical request
//!   with the recorded publication and a different list `NoSuchUpload`; another publisher's
//!   `Completing` fence answers `OperationAborted` and is left byte-for-byte as it was, `seg:`
//!   range included; `Aborting`, absent and another target answer `NoSuchUpload`. None of them
//!   commits.
//! * **(D1)** Typos — an absent part, a digest mismatch, part numbers out of order — answer
//!   `InvalidPart` and leave the session `Open` with `attempts` as it was.
//! * **(D2)** A part replaced between the first read and the fence: the request fences, fails
//!   against the frozen set, releases, and answers `InvalidPart`, with `attempts` given back.
//!   After D1 and D2 a valid request still fences. After a rejected request an Abort fences
//!   (`0016:1033`).
//! * **(D4)** A fence the Complete owns and cannot release stops with the error that says the
//!   fence still stands, never with an answer.
//! * **(H)** A bucket deleted while the session is open answers `NoSuchBucket`, and the session is
//!   `Open` again with `attempts` given back (`0016:1035`).
//! * **(G0-fence)** An unknown outcome on a fence that landed, or on the release, returns the
//!   in-doubt error with nothing sent after it; a failed first read returns an error, never an
//!   answer. A fence that did not land is (G6)'s.
//! * **The budget, away from zero.** D2, H and a held fence from `Open@E` with attempts already
//!   spent: the fence charges one more, a release restores that exact count.
//! * **Paging.** A frozen set larger than one page is read whole, and a page breaking the paging
//!   contract is a store fault.
//! * **A store fault behind the fence** tries one release; the error says what became of the
//!   fence, for each thing that release can do.
//! * **The stated bounds** are numbers written here, not the constants: a release that loses a
//!   `Conflict` (the TiKV lock) tries again and lands, and it stops at that bound.
//! * **A later `Open`.** A fence that loses to a session moved to a later `Open` charges and
//!   restores the attempts of the session it fenced, not of the one it first read.
//! * **The order of the checks.** The bucket comes first, the first bad part is the one reported,
//!   and an `Open` session's checks run in the order `fence_complete` documents.
//! * Beside those: the budget at its cap, a foreign clock, a fence that loses its CAS, a release
//!   that finds the session moved, a definite fence failure and a torn session record.
//!
//! The wrapper keeps its state in struct fields, never in a `static` (ADR-0035).
//!
//! # Issue #1008: the flat publication
//!
//! The legs from *the flat publication* on drive the verb,
//! `wyrd_core::multipart::complete::complete_upload`: the fence above, then one root flip through
//! #653's committer (proposal 0016's *Root flip* row, `0016:663`; decision 3, `0016:910-941`).
//! Their parts are staged by `UploadPart` (`commit::upload_part`, #1027) onto a placement-aware
//! chunk-store double, so the object they publish is read back through `read::read_object`. An
//! ordinary `PutObject` here goes through the single-PUT write path (`write.rs`). Every
//! interference is forced by the same wrapper, at the flip's commit point:
//!
//! * **(A)** parts staged out of order publish one flat root that reads back byte for byte, with
//!   the multipart ETag on the inode and in the `Completed` session; an identical retry answers
//!   the recorded publication.
//! * **(D2-tail)** after D1's typos and D2's parts replaced before the fence, a valid list
//!   publishes.
//! * **(C)** a subset Complete retires the published parts' records and the unnamed part's bytes,
//!   in two obligations that never name a published chunk.
//! * **(F)** a flip that loses to an ordinary overwrite publishes the version after the one it
//!   lost to, and retires that generation; flips that all lose release the fence.
//! * **(F2)** a zero-byte prior is superseded with no obligation for it.
//! * **(H2)** a bucket marker deleted just before the flip answers `NoSuchBucket`.
//! * **(J)** a flip the store refuses for good releases the fence and stops.
//!
//! # Issue #1009: segmented publication
//!
//! The legs from *segmented publication* on name parts that total more than one flat map holds,
//! so the verb writes the attempt's `seg:` records through the committer's segment phase before
//! the flip (proposal 0016's *Segment write*, *Root flip* and *Fence release* rows,
//! `0016:662-664`; decision 7(b)-(d), `0016:2342-2401`). Most stage the **wide fixture**: chunk
//! refs wide enough that the committer's segment count is not `⌈chunks / MAX_SEG_CHUNKS⌉`. The
//! same wrapper forces every interference behind the landed segment batch:
//!
//! * **(B)** the root is `ChunkMap::Segmented`, naming the group (the session's nonce, the
//!   `Completing` epoch), with the committer's segment count as the session's cursor; it reads
//!   back byte for byte. One flat map's worth of chunks stays flat, and one chunk more does not.
//! * **(D3)** a fence that wrote segments stays charged after every flip lost, its release
//!   installs the attempt's `retire:records:{seg}` obligation, and the cap stops the fourth
//!   valid Complete with zero commits (X58, `0016:2577`).
//! * **(H2-seg)**, **(J-seg)** a bucket deleted, and a flip refused for good, after the segments
//!   land: released with the segment obligation, charged.
//! * **(M)** the **deep fixture**, parts planted rather than staged, has a segment phase of two
//!   batches. When the second loses after the first landed, the next round resumes at the cursor
//!   the first left and publishes; when it is refused for good, the release goes from that cursor,
//!   following it there when the read before the release fails.
//!
//! Leg K of #1008, a list past one flat map refused, is replaced by (B).
//!
//! # Issue #1010: unknown outcomes
//!
//! The legs from *unknown outcomes* on drive the verb into commits whose outcome the store could
//! not report, and check that the request re-reads the session and answers only from what it can
//! attribute to itself (`0016:942-964`). The wrapper gains a **hold** step, which keeps a batch
//! with `may_still_commit: true` and lands it when the test says or a later step does, and gates
//! that order two requests racing on one store. Every leg is a wrapper step, never timing:
//!
//! * **(G1)** a flip applied and answered unknown is `Published` once, from the `Completed`
//!   record it put: the version advanced once, one set of obligations, for a flat object and for
//!   a round that wrote its segment batch first. A session found rolled back to `Open` instead
//!   answers `OperationAborted`, with nothing of the request able to land.
//! * **(G2)** a held flip, then every later commit `Conflict`: the request ends in doubt when its
//!   rounds run out, releasing nothing, and the held flip lands afterwards, published once.
//! * **(G3)** after an unknown flip outcome the read of the session fails: the in-doubt error,
//!   never an answer, about the flip only in a round with no segment batch to send.
//! * **(G4)** a segment batch answered unknown, applied or not: the request resumes from the cursor
//!   at the same epoch, writes no `seg:` record twice, and publishes once.
//! * **(G5)** two Completes build byte-identical fences: the one whose fence answered unknown finds
//!   those bytes and ends in doubt, whether its own fence or the rival's put them.
//! * **(G6)** an initial fence answered unknown that did not land is sent again and publishes once.
//!
//! The G0 legs for the flip and the segment batch are replaced by (G1), (G3) and (G4), and the G0
//! cases for a fence that did not land by (G6).
//!
//! The legs from *what settles, keeps, moves and clears a doubt* on pin the doubt bookkeeping that
//! a leg ending `Published` never reaches:
//!
//! * **(G6-held)** while a held fence may still land, no check before the fence answers: the fence
//!   is sent again, and the request ends in doubt when those rounds run out, or when the store
//!   refuses a fence sent again for good. A read that finds the session moved off the bytes the
//!   held fence requires clears it, and the check answers again.
//! * **(G6-rolled-back)** after an unknown fence, a read that finds the session `Open` with an
//!   attempt spent since, the shape the reaper's rollback leaves, answers `OperationAborted` and
//!   never fences again with the request's stamp, which the rollback may have found too old. One
//!   with no attempt spent since, a rival's fence released with its attempt given back, is fenced
//!   again.
//! * **(G3-fence)** a read that fails after an unknown fence outcome is the in-doubt error about
//!   the fence, never "no fence placed", about the first held outcome when there is one.
//! * **(G3-torn)** a read after an unknown fence or flip outcome that finds a session record that
//!   does not decode settles nothing: the in-doubt error, never a stop that blames the record.
//! * **(G6-spent)** an unknown fence a read showed did not land is settled: fences that then all
//!   lose stop with no fence placed and nothing in doubt.
//! * **(G2-refused)** a round refused for good while a flip is held ends in doubt, with no release.
//! * **(G2-unread)** so does a failed read of the bucket marker or the target while a flip is held.
//! * **(G2-first)** the first held outcome is the one reported, over a later out-of-flight one and
//!   a later held one.
//! * **(G2-settled)** an unknown flip a read showed did not land is settled: flips that then all
//!   lose release the fence and answer `OperationAborted`.
//! * **(G4-landed)** a held segment batch that lands later is settled by the read that finds the
//!   cursor moved, and the request releases from there.
//! * **(G4-repin)** a second held segment batch moves the bytes the doubt is kept against, so the
//!   cursor moving past the first does not clear it.
//! * **(G4-unbuilt)** a flip that cannot be built while a segment batch is held ends in doubt,
//!   with no release for the held batch to race.
//!
//! (G5) runs two requests on one store; each opens every gate when it returns, so a request that
//! stops before the commit its run expects fails the leg instead of hanging it.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, Stream};
use sha2::{Digest as _, Sha256};
use wyrd_core::metadata::{
    self, ChunkMap, ChunkRef, DirentRecord, EcScheme, InodeId, InodeRecord, ObjectMeta,
    SegmentGroup, SegmentNonce,
};
use wyrd_core::multipart::abort::abort_session;
use wyrd_core::multipart::commit::upload_part;
use wyrd_core::multipart::complete::{
    complete_upload, fence_complete, CompleteError, CompleteRequest, DoubtfulCommit, FenceOutcome,
    FenceState, HeldFence, InDoubt, NamedParts, PublishRequest, Stop, Stopped,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{StageClock, StageRequest, StageRuntime};
use wyrd_core::multipart::{
    complete_fingerprint, decode_part_record, decode_part_summary, decode_retire_obligation,
    decode_session_record, mpu_key, multipart_etag, part_key, part_range, psum_key, psum_range,
    retire_key, AbortOutcome, AttemptId, Budget, CompleteOutcome, CreateOutcome, Digest,
    InvalidPart, PartNumber, PartNumberSet, PartScope, PartSummary, Publication, RecordError,
    Refusal, RetireMode, RetirePayload, RetireToken, RetiredMap, SessionRecord, SessionState,
    UploadId, UploadPartOutcome, MAX_COMPLETE_ATTEMPTS, MAX_INFLIGHT_PARTS, MAX_PART_CHUNKS,
    MAX_SEG_CHUNKS, MPU_PREFIX, RETIRE_BYTES_PREFIX, RETIRE_RECORDS_PREFIX,
};
use wyrd_core::placement::Topology;
use wyrd_core::read::read_object;
use wyrd_core::staged_publication::{self, PublicationError, SegmentBatchInfo};
use wyrd_core::write;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    classify, BoxError, ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, DServerId,
    ErrorClass, FragmentId, Health, MetadataStore, PlacementChunkStore, Result as StoreResult,
    ScanPage, TransientFault, WriteBatch, WriteDeadlineExpired,
};

// ─────────────────────────────── fixtures ───────────────────────────────

const BUCKET: &str = "photos";
/// The root inode every Alpha object dirent lives under, as `<bucket>/<key>` (ADR-0046).
const ROOT: InodeId = 0;
const CLOCK: &str = "wall";
const CREATED_AT: u64 = 1_000;
const COMMITTED_AT: u64 = 1_500;
const FENCED_AT: u64 = 2_000;
const MARKER: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;
/// No leg may hang the suite: a schedule that never settles fails here instead.
const LEG_TIMEOUT: Duration = Duration::from_secs(120);
/// More commits than any Complete may make. A Complete past it never stops committing.
const RUNAWAY_COMMITS: usize = 100;
/// What a scripted plain fault says.
const FAULT: &str = "the test wrapper's store failed";
/// The stated bound on one Complete's release commits, written out rather than read from the
/// constant, so a change to the bound has to change this number too.
const STATED_RELEASE_ROUNDS: u32 = 4;
/// The stated bound on one Complete's fence commits, written out for the same reason.
const STATED_FENCE_ROUNDS: u32 = 4;

async fn within<T>(leg: impl Future<Output = T>) -> T {
    tokio::time::timeout(LEG_TIMEOUT, leg)
        .await
        .expect("the leg settled in time")
}

/// A profile admitting `n` sessions: every per-session cap at 1, so `U_ref` is 2.
fn profile_of(n: u64) -> Budget {
    let json = format!(
        "{{\"w_ref\":{},\"max_part_chunks\":1,\"max_parts_per_session\":1,\
         \"max_inflight_parts\":1,\"max_staged_chunks\":1}}",
        2 * n
    );
    let profile: Budget = metadata::decode(json.as_bytes()).expect("a legal profile");
    assert_eq!(profile.max_sessions(), n);
    profile
}

/// Identity number `n`: upload id `n` and a nonce derived from it, both 32 lowercase hex.
fn identity(n: u128) -> (UploadId, SegmentNonce) {
    (
        UploadId::new(format!("{n:032x}")).unwrap(),
        SegmentNonce::new(format!("{:032x}", n ^ 0x5a5a_5a5a)).unwrap(),
    )
}

/// The runtime Create needs: one fixed identity, no jitter, no wait.
struct Fixed(Option<(UploadId, SegmentNonce)>);

impl CreateRuntime for Fixed {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        self.0.take().expect("one identity per create")
    }

    fn jitter(&mut self) -> u64 {
        0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).unwrap()
}

/// The digest whose 32 bytes are all `byte`.
fn digest(byte: u8) -> Digest {
    Digest::from_bytes([byte; 32])
}

/// The named list `(part number, digest byte)`, in the order given.
fn named(list: &[(u32, u8)]) -> NamedParts {
    NamedParts::new(list.iter().map(|&(n, d)| (part(n), digest(d))).collect()).unwrap()
}

/// The summary a one-chunk part `n` with `digest` carries.
fn summary(n: u32, digest: Digest) -> PartSummary {
    PartSummary {
        chunks: 1,
        len: u64::from(n) * 10,
        digest,
        committed_at_millis: COMMITTED_AT,
    }
}

/// The blind batch that plants part `n` with `digest`: its `part:` record and its `psum:`
/// summary, together, as the part commit writes them (`0016:660`), each in the codec's own
/// canonical spelling — checked by decoding it and re-encoding it.
fn plant_part(id: &UploadId, n: u32, digest: Digest) -> WriteBatch {
    let summary = summary(n, digest);
    let record = format!(
        "{{\"chunks\":[{{\"id\":{},\"scheme\":\"None\",\"len\":{},\"placement\":[]}}],\
         \"len\":{},\"digest\":\"{digest}\",\"committed_at_millis\":{COMMITTED_AT},\
         \"session_epoch\":0}}",
        1_000 + n,
        summary.len,
        summary.len,
    );
    let decoded = decode_part_record(record.as_bytes()).expect("a canonical part");
    assert_eq!(metadata::encode(&decoded), record.as_bytes());
    assert_eq!(decoded.digest(), &digest);
    let psum = metadata::encode(&summary);
    assert_eq!(decode_part_summary(&psum).unwrap(), summary);
    WriteBatch::new()
        .put(part_key(id, part(n)), Bytes::from(record))
        .put(psum_key(id, part(n)), psum)
}

/// The JSON spelling of a string, escapes included — the encoder's own.
fn json_string(text: &str) -> String {
    String::from_utf8(metadata::encode(&text).to_vec()).unwrap()
}

/// `open`'s session at `epoch` and `attempts` in `state` (a JSON state object), in the codec's
/// canonical spelling — checked by decoding it and re-encoding it.
fn session_bytes(open: &Bytes, epoch: u64, attempts: u32, state: &str) -> Bytes {
    let record = decode_session_record(open).unwrap();
    let bytes = format!(
        "{{\"parent\":{},\"object\":{},\"created_at_millis\":{},\"clock_source\":{},\
         \"segment_nonce\":\"{}\",\"epoch\":{epoch},\"attempts\":{attempts},\"state\":{state}}}",
        record.parent(),
        json_string(record.object()),
        record.created_at_millis(),
        json_string(record.clock_source()),
        record.segment_nonce(),
    );
    let decoded = decode_session_record(bytes.as_bytes()).expect("a canonical session");
    assert_eq!(metadata::encode(&decoded), bytes.as_bytes());
    Bytes::from(bytes)
}

const OPEN: &str = r#"{"kind":"Open"}"#;
const ABORTING: &str = r#"{"kind":"Aborting"}"#;

/// `open`'s session fenced by **another** publisher at epoch 1: `Completing@1`, one attempt
/// spent, two segments written.
fn completing(open: &Bytes) -> Bytes {
    let record = decode_session_record(open).unwrap();
    let state = format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":1900,\"segments_written\":2,\
         \"publish_target\":{{\"parent\":{},\"name\":{},\"epoch\":1}}}}",
        record.parent(),
        json_string(record.object()),
    );
    session_bytes(open, 1, 1, &state)
}

/// What the `Completed` tombstone below records.
fn recorded(list: &NamedParts) -> Publication {
    Publication {
        inode: 7,
        version: 3,
        etag: multipart_etag(list.as_slice()).unwrap(),
        completed_at_millis: 3_000,
    }
}

/// `open`'s session published by a Complete naming `list`: a `Completed` tombstone at epoch 2
/// recording [`recorded`] and `list`'s fingerprint.
fn completed(open: &Bytes, list: &NamedParts) -> Bytes {
    let publication = recorded(list);
    let state = format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":{},\"version\":{},\"etag\":\"{}\",\
         \"completed_at_millis\":{},\"complete_fingerprint\":\"{}\"}}}}",
        publication.inode,
        publication.version,
        publication.etag,
        publication.completed_at_millis,
        complete_fingerprint(list.as_slice()).unwrap(),
    );
    session_bytes(open, 2, 1, &state)
}

fn unknown(may_still_commit: bool) -> BoxError {
    BoxError::from(CommitUnknownResult {
        backend: "test wrapper",
        code: None,
        detail: "the wrapper withheld the outcome".to_owned(),
        may_still_commit,
    })
}

fn fault(transient: bool) -> BoxError {
    if transient {
        BoxError::from(TransientFault::new(FAULT))
    } else {
        BoxError::from(FAULT)
    }
}

// ──────────────────────────── the logging wrapper ────────────────────────────

/// What [`Logged`] does with one commit of the Complete under test.
#[derive(Debug, Clone)]
enum OnCommit {
    /// Delegate unchanged.
    Pass,
    /// Answer `Ok(Conflict)` without applying the batch or changing any record, as TiKV does when
    /// its locking read meets another writer's lock (`abort.rs:249-251`).
    ConflictUnmoved,
    /// Answer a definite store error (not an unknown outcome), unapplied.
    Fail { transient: bool },
    /// Apply the batch or not, then answer `CommitUnknownResult { may_still_commit }`.
    Unknown {
        applied: bool,
        may_still_commit: bool,
    },
    /// Keep the batch unapplied and answer `CommitUnknownResult { may_still_commit: true }`; it
    /// lands when the test releases it ([`Logged::release_held`]), as the hold step of Abort's
    /// wrapper does (`multipart_abort.rs:961-980`), or when a later step lands it
    /// ([`OnCommit::Land`]). Several may be held at once; they land oldest first (#1010).
    Hold,
    /// Apply the batch held longest ([`OnCommit::Hold`]) to the inner store first, which must
    /// take it, then do the step it carries: a held batch the store applies while the request
    /// is still running, after a read of it found the session where the batch required it.
    Land(Box<OnCommit>),
    /// Open this gate, then do the step it carries: a commit telling the test it has arrived.
    Reach(Gate, Box<OnCommit>),
    /// Wait for this gate, then do the step it carries: a commit held back while another request
    /// runs, in an order the test chooses. A leg that waits opens every gate it uses once each of
    /// its requests returns ([`then_open`]), so a request that stops before the commit the order
    /// expects fails the leg instead of hanging it.
    Wait(Gate, Box<OnCommit>),
    /// Do the step it carries, then open this gate.
    Then(Box<OnCommit>, Gate),
    /// Apply this blind batch to the inner store first — re-plant a part, remove the bucket,
    /// move the session — then do the step it carries.
    WriteFirst(WriteBatch, Box<OnCommit>),
    /// Do the step it carries, then apply this batch to the inner store, which must take it:
    /// another writer between the commit and the request's next read, such as the reaper
    /// rolling back the fence that commit just put (#1010).
    WriteAfter(Box<OnCommit>, WriteBatch),
    /// Arm this for the reads after it — a read that fails only behind the fence — then do the
    /// step it carries.
    Arm(Arm, Box<OnCommit>),
    /// Run this real operation on the inner store first — an `UploadPart`, an ordinary
    /// `PutObject` — then do the step it carries (#1008).
    Run(Interfere, Box<OnCommit>),
}

/// A real operation [`Logged`] runs on its inner store just before a commit of the Complete under
/// test: what another client does at that instant, through the production path it would use.
#[async_trait]
trait Interference: Send + Sync {
    async fn run(&self, store: &RedbMetadataStore);
}

/// An [`Interference`] a script step carries.
#[derive(Clone)]
struct Interfere(Arc<dyn Interference>);

impl fmt::Debug for Interfere {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Interfere")
    }
}

/// A one-shot signal between a scripted step and the test. [`Gate::open`] lets one
/// [`Gate::wait`] through, whichever of the two comes first.
#[derive(Debug, Clone, Default)]
struct Gate(Arc<tokio::sync::Notify>);

impl Gate {
    fn open(&self) {
        self.0.notify_one();
    }

    async fn wait(&self) {
        self.0.notified().await;
    }
}

/// `request`, then every gate in `gates` opened. Each gate a leg uses has one [`Gate::wait`], and
/// a gate holds at most one opening, so opening one a step already opened changes nothing. What
/// it changes is a request that returns before the step that would open a gate another request
/// waits on: that wait goes on, and the leg fails its assertions instead of waiting out
/// [`LEG_TIMEOUT`].
async fn then_open<T>(request: impl Future<Output = T>, gates: &[&Gate]) -> T {
    let outcome = request.await;
    for gate in gates {
        gate.open();
    }
    outcome
}

/// Something [`Logged`] does to reads from the moment it is armed.
#[derive(Debug, Clone)]
enum Arm {
    /// Every `get` of a key under this prefix fails with a plain fault.
    FailGets(Vec<u8>),
    /// The next `get` of a key under this prefix fails with a plain fault; later ones do not.
    FailGetOnce(Vec<u8>),
    /// The next `get` of a key under this prefix opens this gate once it has read; later ones do
    /// not: a request's read the test orders another request's commit after.
    OpenOnGet(Vec<u8>, Gate),
    /// Every `scan_page` under this prefix fails with a plain fault.
    FailScans(Vec<u8>),
    /// The next `scan_page` calls answer these pages, one each, instead of asking the store: what
    /// a backend breaking the paging contract would answer.
    NextPages(Vec<ScanPage>),
}

impl OnCommit {
    fn write_first(write: WriteBatch, then: Self) -> Self {
        Self::WriteFirst(write, Box::new(then))
    }

    fn write_after(then: Self, write: WriteBatch) -> Self {
        Self::WriteAfter(Box::new(then), write)
    }

    fn arm(arm: Arm, then: Self) -> Self {
        Self::Arm(arm, Box::new(then))
    }

    fn land(then: Self) -> Self {
        Self::Land(Box::new(then))
    }
}

#[derive(Default)]
struct Script {
    plan: VecDeque<OnCommit>,
    /// What every commit past `plan` does (`Pass` when unset).
    then: Option<OnCommit>,
    /// Every `get` of a key under this prefix fails with a plain fault.
    fail_gets_under: Option<Vec<u8>>,
    /// The next `get` of a key under this prefix fails with a plain fault.
    fail_get_once_under: Option<Vec<u8>>,
    /// The next `get` of a key under this prefix opens this gate once it has read.
    open_on_get: Option<(Vec<u8>, Gate)>,
    /// The batches [`OnCommit::Hold`] kept back, oldest first.
    held: VecDeque<WriteBatch>,
    /// Every `scan_page` under this prefix fails with a plain fault.
    fail_scans_under: Option<Vec<u8>>,
    /// What the next `scan_page` calls answer.
    next_pages: VecDeque<ScanPage>,
    /// Every `scan_page` asked of this wrapper: `(after, limit)`, in order.
    scans: Vec<(Option<Vec<u8>>, usize)>,
    /// Every batch the Complete under test committed through this wrapper, in order.
    commits: Vec<WriteBatch>,
}

/// A store wrapper that logs every batch of the Complete under test and acts on each as scripted.
/// Fixture writes go to `inner` directly, so they are neither logged nor scripted.
struct Logged {
    inner: RedbMetadataStore,
    script: Mutex<Script>,
}

impl Logged {
    fn script(&self, plan: Vec<OnCommit>, then: Option<OnCommit>) {
        let mut script = self.state();
        script.plan = plan.into();
        script.then = then;
    }

    fn arm(&self, arm: Arm) {
        let mut script = self.state();
        match arm {
            Arm::FailGets(prefix) => script.fail_gets_under = Some(prefix),
            Arm::FailGetOnce(prefix) => script.fail_get_once_under = Some(prefix),
            Arm::OpenOnGet(prefix, gate) => script.open_on_get = Some((prefix, gate)),
            Arm::FailScans(prefix) => script.fail_scans_under = Some(prefix),
            Arm::NextPages(pages) => script.next_pages = pages.into(),
        }
    }

    /// Apply the batch held longest to the inner store now; what it met.
    async fn release_held(&self) -> CommitOutcome {
        let held = self.state().held.pop_front().expect("a batch is held");
        self.inner.commit(held).await.unwrap()
    }

    /// Every armed read fault gone, for a request after the faulty one.
    fn clear_read_faults(&self) {
        let mut script = self.state();
        script.fail_gets_under = None;
        script.fail_scans_under = None;
    }

    /// Every `scan_page` asked so far, and the log emptied.
    fn take_scans(&self) -> Vec<(Option<Vec<u8>>, usize)> {
        std::mem::take(&mut self.state().scans)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap()
    }

    /// Every batch committed so far, and the log emptied.
    fn take_commits(&self) -> Vec<WriteBatch> {
        std::mem::take(&mut self.state().commits)
    }

    async fn step(&self, act: OnCommit, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        match act {
            OnCommit::Pass => self.inner.commit(batch).await,
            OnCommit::ConflictUnmoved => {
                // A real store yields here; so must this one, or no timeout could fire.
                tokio::task::yield_now().await;
                Ok(CommitOutcome::Conflict)
            }
            OnCommit::Fail { transient } => Err(fault(transient)),
            OnCommit::Unknown {
                applied,
                may_still_commit,
            } => {
                if applied {
                    assert_eq!(self.inner.commit(batch).await?, CommitOutcome::Committed);
                }
                Err(unknown(may_still_commit))
            }
            OnCommit::Hold => {
                self.state().held.push_back(batch);
                Err(unknown(true))
            }
            OnCommit::Land(then) => {
                assert_eq!(
                    self.release_held().await,
                    CommitOutcome::Committed,
                    "the held batch lands"
                );
                Box::pin(self.step(*then, batch)).await
            }
            OnCommit::Reach(gate, then) => {
                gate.open();
                Box::pin(self.step(*then, batch)).await
            }
            OnCommit::Wait(gate, then) => {
                gate.wait().await;
                Box::pin(self.step(*then, batch)).await
            }
            OnCommit::Then(then, gate) => {
                let outcome = Box::pin(self.step(*then, batch)).await;
                gate.open();
                outcome
            }
            OnCommit::WriteFirst(write, then) => {
                assert_eq!(self.inner.commit(write).await?, CommitOutcome::Committed);
                Box::pin(self.step(*then, batch)).await
            }
            OnCommit::WriteAfter(then, write) => {
                let outcome = Box::pin(self.step(*then, batch)).await;
                assert_eq!(
                    self.inner.commit(write).await?,
                    CommitOutcome::Committed,
                    "the write after the commit lands"
                );
                outcome
            }
            OnCommit::Arm(arm, then) => {
                self.arm(arm);
                Box::pin(self.step(*then, batch)).await
            }
            OnCommit::Run(interfere, then) => {
                interfere.0.run(&self.inner).await;
                Box::pin(self.step(*then, batch)).await
            }
        }
    }
}

#[async_trait]
impl MetadataStore for Logged {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        let (fails, opens) = {
            let mut script = self.state();
            let once = script
                .fail_get_once_under
                .take_if(|prefix| key.starts_with(prefix))
                .is_some();
            let opens = script
                .open_on_get
                .take_if(|(prefix, _)| key.starts_with(prefix))
                .map(|(_, gate)| gate);
            let fails = once
                || script
                    .fail_gets_under
                    .as_ref()
                    .is_some_and(|prefix| key.starts_with(prefix));
            (fails, opens)
        };
        let read = if fails {
            Err(fault(false))
        } else {
            self.inner.get(key).await
        };
        if let Some(gate) = opens {
            gate.open();
        }
        read
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        {
            let mut script = self.state();
            script.scans.push((after.map(<[u8]>::to_vec), limit));
            let fails = script
                .fail_scans_under
                .as_ref()
                .is_some_and(|under| prefix.starts_with(under));
            if fails {
                return Err(fault(false));
            }
            if let Some(page) = script.next_pages.pop_front() {
                return Ok(page);
            }
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        let (act, made) = {
            let mut script = self.state();
            script.commits.push(batch.clone());
            let act = script.plan.pop_front().or_else(|| script.then.clone());
            (act.unwrap_or(OnCommit::Pass), script.commits.len())
        };
        assert!(
            made <= RUNAWAY_COMMITS,
            "the complete never stopped committing ({made} commits)"
        );
        self.step(act, batch).await
    }
}

// ─────────────────────────────── the upload ───────────────────────────────

/// One session made by Create on a store with its bucket, with parts planted.
struct Upload {
    store: Logged,
    id: UploadId,
    object: String,
    /// The exact bytes Create stored: `Open@0`, no attempt spent.
    open: Bytes,
}

/// A store holding the bucket and session 1, made by Create, with each `(n, digest byte)` of
/// `parts` planted as a committed part.
async fn upload(parts: &[(u32, u8)]) -> Upload {
    upload_with(parts, None).await
}

/// [`upload`], with the session created declaring `content_type`.
async fn upload_with(parts: &[(u32, u8)], content_type: Option<&str>) -> Upload {
    let inner = RedbMetadataStore::in_memory().unwrap();
    let bucket = WriteBatch::new().put(metadata::bucket_key(BUCKET), MARKER);
    assert_eq!(
        inner.commit(bucket).await.unwrap(),
        CommitOutcome::Committed
    );
    let object = format!("{BUCKET}/object-1");
    let request = CreateRequest {
        bucket: BUCKET,
        parent: ROOT,
        object: &object,
        content_type,
        created_at_millis: CREATED_AT,
        clock_source: CLOCK,
    };
    let outcome = create_session(
        &inner,
        &profile_of(8),
        &request,
        &mut Fixed(Some(identity(1))),
    )
    .await
    .expect("the create ran");
    let CreateOutcome::Created { upload_id: id } = outcome else {
        panic!("expected Created, got {outcome:?}");
    };
    for &(n, d) in parts {
        let plant = plant_part(&id, n, digest(d));
        assert_eq!(inner.commit(plant).await.unwrap(), CommitOutcome::Committed);
    }
    let open = inner.get(&mpu_key(&id)).await.unwrap().unwrap();
    let record = decode_session_record(&open).unwrap();
    assert!(matches!(record.state(), SessionState::Open {}));
    assert_eq!((record.epoch(), record.attempts()), (0, 0));
    Upload {
        store: Logged {
            inner,
            script: Mutex::new(Script::default()),
        },
        id,
        object,
        open,
    }
}

/// [`upload`], with the session moved to `Open@epoch` and `attempts` already spent. Its bytes are
/// what an earlier fence and rollback leave.
async fn upload_at(parts: &[(u32, u8)], epoch: u64, attempts: u32) -> Upload {
    let up = upload(parts).await;
    up.plant(session_bytes(&up.open, epoch, attempts, OPEN))
        .await;
    up
}

impl Upload {
    /// A request for this upload's own target naming `parts`, on the session's own clock.
    fn request<'a>(&'a self, parts: &'a NamedParts) -> CompleteRequest<'a> {
        CompleteRequest {
            bucket: BUCKET,
            parent: ROOT,
            object: &self.object,
            parts,
            fenced_at_millis: FENCED_AT,
            clock_source: CLOCK,
        }
    }

    async fn complete(&self, parts: &NamedParts) -> Result<FenceOutcome, CompleteError> {
        fence_complete(&self.store, &self.id, &self.request(parts)).await
    }

    /// The session's stored bytes and record.
    async fn session(&self) -> (Bytes, SessionRecord) {
        let bytes = self.store.inner.get(&mpu_key(&self.id)).await.unwrap();
        let bytes = bytes.expect("the session");
        let record = decode_session_record(&bytes).expect("a valid session");
        (bytes, record)
    }

    /// Overwrite the session record with `bytes`.
    async fn plant(&self, bytes: Bytes) {
        let put = WriteBatch::new().put(mpu_key(&self.id), bytes);
        assert_eq!(
            self.store.inner.commit(put).await.unwrap(),
            CommitOutcome::Committed
        );
    }

    /// Every record in the store, in key order.
    async fn snapshot(&self) -> Vec<(Vec<u8>, Bytes)> {
        let mut all = self.store.inner.scan(b"").await.unwrap();
        all.sort();
        all
    }
}

// ─────────────────────────────── assertions ───────────────────────────────

/// The refusal an answered request was refused with.
fn refused(outcome: Result<FenceOutcome, CompleteError>) -> Refusal {
    match outcome {
        Ok(FenceOutcome::Answered(CompleteOutcome::Refused(refusal))) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn held(outcome: Result<FenceOutcome, CompleteError>) -> Box<HeldFence> {
    match outcome {
        Ok(FenceOutcome::Held(fence)) => fence,
        other => panic!("expected the held fence, got {other:?}"),
    }
}

/// The stopped error for `id`, which never classifies as indeterminate and carries no
/// `CommitUnknownResult` anywhere on its source chain.
fn stopped_error(
    outcome: Result<FenceOutcome, CompleteError>,
    id: &UploadId,
) -> (String, Box<Stopped>) {
    let err = match outcome {
        Err(err @ CompleteError::Stopped(_)) => err,
        other => panic!("expected the stopped error, got {other:?}"),
    };
    assert_ne!(
        classify(&err),
        ErrorClass::Indeterminate,
        "nothing is in doubt: {err}"
    );
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        assert!(
            !cause.is::<CommitUnknownResult>(),
            "no unknown outcome: {err}"
        );
        source = cause.source();
    }
    let text = err.to_string();
    assert!(text.contains(id.as_str()), "it names the upload id: {text}");
    let has_source = std::error::Error::source(&err).is_some();
    let CompleteError::Stopped(stopped) = err else {
        unreachable!()
    };
    assert_eq!(&stopped.upload_id, id);
    assert_says_only(&text, &stopped.fence);
    assert!(
        text.contains(&stopped.cause.to_string()),
        "it says the cause: {text}"
    );
    assert_eq!(
        has_source,
        matches!(
            stopped.cause,
            Stop::Store(_) | Stop::Record(_) | Stop::Target(_) | Stop::Publication(_)
        ),
        "the source is the cause's own error: {text}"
    );
    (text, stopped)
}

/// The error's text says what `fence` says and none of what the other states say: a caller reading
/// it is never told a fence that stands has gone, or the other way round.
fn assert_says_only(text: &str, fence: &FenceState) {
    let said = match fence {
        FenceState::NotPlaced => "no fence of this complete landed".to_owned(),
        FenceState::Stands { epoch } => format!("fence at Completing@{epoch} still stands"),
        FenceState::Released { epoch } => format!("fence at Completing@{epoch} was taken down"),
        FenceState::Gone { epoch } => format!("fence at Completing@{epoch} no longer stands"),
        FenceState::Unknown { epoch } => {
            format!("fence at Completing@{epoch} may or may not stand")
        }
    };
    assert!(text.contains(&said), "expected {said:?} in: {text}");
    for other in [
        "no fence of this complete landed",
        "still stands",
        "was taken down",
        "no longer stands",
        "may or may not stand",
    ] {
        assert_eq!(
            text.contains(other),
            said.contains(other),
            "{other:?} in: {text}"
        );
    }
}

/// `cause` is the plain fault the wrapper's armed reads fail with, not a commit's fault.
fn assert_read_fault(cause: &Stop) {
    assert!(
        matches!(cause, Stop::Store(fault) if fault.to_string() == FAULT && !fault.is::<TransientFault>()),
        "{cause:?}"
    );
}

/// The in-doubt error for `id` about `commit`: it classifies as indeterminate, its source is the
/// store's own unknown outcome, and it carries `may_still_commit` as the store said it.
fn in_doubt_error(
    outcome: Result<FenceOutcome, CompleteError>,
    id: &UploadId,
    commit: DoubtfulCommit,
    may_still_commit: bool,
) -> Box<InDoubt> {
    let err = match outcome {
        Err(err @ CompleteError::InDoubt(_)) => err,
        other => panic!("expected the in-doubt error, never an answer: got {other:?}"),
    };
    assert_eq!(classify(&err), ErrorClass::Indeterminate, "{err}");
    let source = std::error::Error::source(&err)
        .and_then(|source| source.downcast_ref::<CommitUnknownResult>())
        .expect("the source is the store's unknown outcome");
    assert_eq!(source.may_still_commit, may_still_commit);
    let text = err.to_string();
    assert!(
        text.contains(id.as_str()) && text.contains("in doubt"),
        "{text}"
    );
    let about = match commit {
        DoubtfulCommit::Fence { epoch } => format!("its fence at Completing@{epoch}"),
        DoubtfulCommit::Release { epoch } => {
            format!("the release of its fence at Completing@{epoch}")
        }
        DoubtfulCommit::Flip { epoch } => format!("its root flip from Completing@{epoch}"),
        DoubtfulCommit::Publication { epoch } => {
            format!("a segment batch or the root flip of its publication from Completing@{epoch}")
        }
    };
    assert!(text.contains(&about), "expected {about:?} in: {text}");
    let may = if may_still_commit {
        "may still be applied"
    } else {
        "may have been applied"
    };
    assert!(text.contains(may), "expected {may:?} in: {text}");
    let CompleteError::InDoubt(doubt) = err else {
        unreachable!()
    };
    assert_eq!(
        text.contains("followed a fault behind the fence"),
        doubt.fault_behind_fence.is_some(),
        "the text says a fault only when there was one: {text}"
    );
    if let Some(fault) = &doubt.fault_behind_fence {
        assert!(
            text.contains(&fault.to_string()),
            "it says the fault: {text}"
        );
    }
    assert_eq!(&doubt.upload_id, id);
    assert_eq!(doubt.commit, commit);
    assert_eq!(doubt.may_still_commit, may_still_commit);
    assert_eq!(doubt.outcome.may_still_commit, may_still_commit);
    doubt
}

/// A fence or release batch for `id`: one `require` on `mpu:<id>` and one put there, nothing
/// else. Returns the bytes it requires and the bytes it puts.
fn session_cas(batch: &WriteBatch, id: &UploadId) -> (Bytes, Bytes) {
    assert_eq!(batch.preconditions.len(), 1, "{batch:?}");
    assert_eq!(batch.preconditions[0].key, mpu_key(id));
    assert_eq!(batch.puts.len(), 1, "{batch:?}");
    assert_eq!(batch.puts[0].0, mpu_key(id));
    assert!(batch.deletes.is_empty(), "{batch:?}");
    let required = batch.preconditions[0].expected.clone();
    (
        required.expect("an exact-value require"),
        batch.puts[0].1.clone(),
    )
}

/// `before`'s session fenced by this Complete: `Completing@E+1`, stamped `FENCED_AT`, no segment
/// written, its own target at the new epoch, one more attempt spent.
fn assert_fenced(fenced: &SessionRecord, before: &SessionRecord) {
    let epoch = before.epoch() + 1;
    assert_eq!(fenced.epoch(), epoch);
    assert_eq!(
        fenced.attempts(),
        before.attempts() + 1,
        "the fence spends one attempt"
    );
    let SessionState::Completing {
        fenced_at_millis,
        segments_written,
        publish_target,
    } = fenced.state()
    else {
        panic!("expected Completing, got {:?}", fenced.state());
    };
    assert_eq!((*fenced_at_millis, *segments_written), (FENCED_AT, 0));
    assert_eq!(publish_target.parent, before.parent());
    assert_eq!(publish_target.name, before.object());
    assert_eq!(publish_target.epoch, epoch);
}

/// A rejected request that fenced and released: exactly two commits, the fence (requiring the
/// bytes read, putting `Completing@E+1`) and the release (requiring the fence's bytes, putting
/// `Open@E+2` with `attempts` as before), and the store holds what the release put.
async fn assert_fenced_and_released(up: &Upload, before: (&Bytes, &SessionRecord)) {
    let commits = up.store.take_commits();
    assert_eq!(commits.len(), 2, "a fence and its release: {commits:?}");
    assert_batches_fenced_and_released(up, &commits, before).await;
}

/// `commits` are a fence and its release, as [`assert_fenced_and_released`] states, and `before` is
/// the session that fence was built on.
async fn assert_batches_fenced_and_released(
    up: &Upload,
    commits: &[WriteBatch],
    before: (&Bytes, &SessionRecord),
) {
    let (before_bytes, before) = before;
    let (required, fence) = session_cas(&commits[0], &up.id);
    assert_eq!(&required, before_bytes, "the fence requires the bytes read");
    assert_fenced(&decode_session_record(&fence).unwrap(), before);
    let (required, release) = session_cas(&commits[1], &up.id);
    assert_eq!(
        required, fence,
        "the release requires the fence's own bytes"
    );
    let (stored, after) = up.session().await;
    assert_eq!(stored, release, "the release landed");
    assert!(matches!(after.state(), SessionState::Open {}), "Open again");
    assert_eq!(after.epoch(), before.epoch() + 2, "Open@E+2");
    assert_eq!(
        after.attempts(),
        before.attempts(),
        "the attempt is given back"
    );
    let expected = session_bytes(&up.open, before.epoch() + 2, before.attempts(), OPEN);
    assert_eq!(
        release, expected,
        "Create's session, at Open@E+2, nothing else changed"
    );
}

/// The parts every D leg plants, and the valid list over them.
const PARTS: [(u32, u8); 3] = [(1, 0x11), (2, 0x22), (3, 0x33)];

/// `attempts` already spent when a request arrives, away from zero: a release that restores a
/// constant, a fence that charges one, and a report of the count that is always zero all fail here.
const SPENT: [u32; 2] = [1, MAX_COMPLETE_ATTEMPTS - 1];
/// The epoch a session with attempts already spent is planted at. Its fence is at `E+1`.
const LATE_EPOCH: u64 = 4;

/// The fence commit goes through, with `arm` armed for the reads behind it.
fn fence_then(arm: Arm) -> OnCommit {
    OnCommit::arm(arm, OnCommit::Pass)
}

/// The fence commit goes through, with part 2 replaced just before it lands: D2's fixture.
fn fence_with_part_2_replaced(id: &UploadId) -> OnCommit {
    OnCommit::write_first(plant_part(id, 2, digest(0x23)), OnCommit::Pass)
}

/// The refusal D2's fixture answers.
fn part_2_replaced() -> Refusal {
    Refusal::InvalidPart {
        part_number: part(2),
        reason: InvalidPart::DigestMismatch,
    }
}

// ───────────────────────────── (E) answers by state ─────────────────────────────

/// **(E)** A `Completed` tombstone planted with a publication answers an identical request with
/// the **recorded** publication — same ETag, inode and version — and a different list
/// `NoSuchUpload`. Neither commits, and the store is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_completed_tombstone_answers_an_identical_retry_with_the_recorded_publication() {
    within(async {
        let up = upload(&PARTS).await;
        let list = named(&PARTS);
        up.plant(completed(&up.open, &list)).await;
        let before = up.snapshot().await;

        let outcome = up.complete(&list).await;
        let Ok(FenceOutcome::Answered(CompleteOutcome::AlreadyCompleted(publication))) = outcome
        else {
            panic!("expected AlreadyCompleted, got {outcome:?}");
        };
        assert_eq!(publication, recorded(&list), "the recorded publication");

        for other in [
            named(&PARTS[..2]),
            named(&[(1, 0x11), (2, 0x22), (3, 0x34)]),
        ] {
            assert_eq!(refused(up.complete(&other).await), Refusal::NoSuchUpload);
        }
        assert!(up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(up.snapshot().await, before, "nothing written");
    })
    .await;
}

/// **(E)** Against another publisher's `Completing` fence the request answers
/// `OperationAborted`, sends no commit, and leaves that session record and its `seg:` range
/// byte-for-byte as they were (`0016:953-958`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_another_publishers_completing_fence_is_refused_and_left_untouched() {
    within(async {
        let up = upload(&PARTS).await;
        let theirs = completing(&up.open);
        up.plant(theirs.clone()).await;
        let group = SegmentGroup::from_nonce(up.session().await.1.segment_nonce().clone(), 1);
        let mut segments = WriteBatch::new();
        for index in 0..2u32 {
            let chunk = ChunkRef {
                id: 900 + u128::from(index),
                scheme: EcScheme::None,
                len: 10,
                placement: Vec::new(),
            };
            let record = metadata::SegmentRecord::new(vec![chunk], u64::from(index) * 10).unwrap();
            segments = segments.put(
                metadata::seg_key(&group, index).unwrap(),
                metadata::encode(&record),
            );
        }
        assert_eq!(
            up.store.inner.commit(segments).await.unwrap(),
            CommitOutcome::Committed
        );
        let seg_range = metadata::seg_range_prefix(&group);
        let segs_before = up.store.inner.scan(&seg_range).await.unwrap();
        assert_eq!(segs_before.len(), 2);
        let before = up.snapshot().await;

        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::OperationAborted
        );

        assert!(up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(
            up.session().await.0,
            theirs,
            "their fence is byte-for-byte unchanged"
        );
        let mut segs_after = up.store.inner.scan(&seg_range).await.unwrap();
        let mut segs_before = segs_before;
        segs_after.sort();
        segs_before.sort();
        assert_eq!(segs_after, segs_before, "their seg: range is unchanged");
        assert_eq!(up.snapshot().await, before, "nothing written");
    })
    .await;
}

/// **(E)** A request naming another target than the session's own, by parent or by object, answers
/// `NoSuchUpload` whatever state the session is in: the list and the state are of no interest for
/// an upload the request cannot complete. Nothing is written, and an identical list against a
/// tombstone gets no publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_another_target_answers_no_such_upload_in_every_state() {
    within(async {
        let up = upload(&PARTS).await;
        let list = named(&PARTS);
        let other_object = format!("{BUCKET}/another-object");
        let by_parent = CompleteRequest {
            parent: ROOT + 1,
            ..up.request(&list)
        };
        let by_object = CompleteRequest {
            object: &other_object,
            ..up.request(&list)
        };
        let states = [
            ("Open", up.open.clone()),
            ("Completing", completing(&up.open)),
            ("Completed", completed(&up.open, &list)),
        ];
        for (state, bytes) in states {
            up.plant(bytes.clone()).await;
            for (how, request) in [("parent", by_parent), ("object", by_object)] {
                assert_eq!(
                    refused(fence_complete(&up.store, &up.id, &request).await),
                    Refusal::NoSuchUpload,
                    "{state}, another {how}"
                );
                assert!(up.store.take_commits().is_empty(), "{state}: zero commits");
                assert_eq!(up.session().await.0, bytes, "{state}: left as it was");
            }
        }
    })
    .await;
}

/// **(E)** `Aborting`, an absent record, and a request naming another target than the session's
/// own all answer `NoSuchUpload`, with no commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_aborting_absent_or_another_target_answers_no_such_upload() {
    within(async {
        let up = upload(&PARTS).await;
        let list = named(&PARTS);

        let other = format!("{BUCKET}/another-object");
        let request = CompleteRequest {
            object: &other,
            ..up.request(&list)
        };
        let outcome = fence_complete(&up.store, &up.id, &request).await;
        assert_eq!(refused(outcome), Refusal::NoSuchUpload, "another target");
        assert_eq!(up.session().await.0, up.open);

        let (absent, _) = identity(2);
        let outcome = fence_complete(&up.store, &absent, &up.request(&list)).await;
        assert_eq!(refused(outcome), Refusal::NoSuchUpload, "no record");

        up.plant(session_bytes(&up.open, 1, 0, ABORTING)).await;
        assert_eq!(
            refused(up.complete(&list).await),
            Refusal::NoSuchUpload,
            "Aborting"
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
    })
    .await;
}

// ─────────────────── (D1, D2) the budget a client's mistakes never spend ───────────────────

/// **(D1, D2)** On one session:
///
/// * **D1** — `MAX_COMPLETE_ATTEMPTS` requests in a row with invalid lists (an absent part, a
///   digest mismatch, part numbers out of order) each answer `InvalidPart`, and after each the
///   session is `Open` with `attempts` as it was before that request.
/// * **D2** — `MAX_COMPLETE_ATTEMPTS` requests in a row, each naming a list valid against the
///   part set when first read, while the wrapper re-plants part 2 with a new digest just before
///   the fence commits. Each fences, fails against the frozen set, releases, and answers
///   `InvalidPart`, with the session `Open` again and `attempts` given back.
///
/// Then a request with a valid list **fences** — the held fence at `Completing@E'+1` with
/// `attempts` one higher — rather than answering `CompleteAttemptsExhausted`: the #636 wedge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_typos_and_a_part_replaced_before_the_fence_never_spend_the_budget() {
    within(async {
        let up = upload(&PARTS).await;

        // D1.
        let typos = [
            (named(&[(1, 0x11), (4, 0x44)]), 4, InvalidPart::Absent),
            (
                named(&[(1, 0x11), (2, 0x99)]),
                2,
                InvalidPart::DigestMismatch,
            ),
            (named(&[(2, 0x22), (1, 0x11)]), 1, InvalidPart::OutOfOrder),
            // A part named twice is out of order, at the second naming.
            (
                named(&[(1, 0x11), (2, 0x22), (2, 0x22)]),
                2,
                InvalidPart::OutOfOrder,
            ),
            // The first part out of place is the one reported, not the lowest or the last.
            (
                named(&[(1, 0x11), (3, 0x33), (2, 0x22), (1, 0x11)]),
                2,
                InvalidPart::OutOfOrder,
            ),
        ];
        assert!(typos.len() >= MAX_COMPLETE_ATTEMPTS as usize);
        for (k, (list, part_number, reason)) in typos.iter().enumerate() {
            let (before_bytes, before) = up.session().await;
            let refusal = refused(up.complete(list).await);
            assert_eq!(
                refusal,
                Refusal::InvalidPart {
                    part_number: part(*part_number),
                    reason: *reason,
                },
                "typo {k}"
            );
            let (after_bytes, after) = up.session().await;
            assert!(
                matches!(after.state(), SessionState::Open {}),
                "typo {k}: Open"
            );
            assert_eq!(
                after.attempts(),
                before.attempts(),
                "typo {k}: no attempt spent"
            );
            // A typo does not fence: a fence would stop every in-flight `UploadPart`.
            assert!(up.store.take_commits().is_empty(), "typo {k}: zero commits");
            assert_eq!(after_bytes, before_bytes, "typo {k}: the session's bytes");
        }

        // D2.
        let mut current = 0x22u8;
        for k in 0..MAX_COMPLETE_ATTEMPTS {
            let list = named(&[(1, 0x11), (2, current), (3, 0x33)]);
            let replaced = current + 1;
            up.store.script(
                vec![OnCommit::write_first(
                    plant_part(&up.id, 2, digest(replaced)),
                    OnCommit::Pass,
                )],
                None,
            );
            let (before_bytes, before) = up.session().await;
            let refusal = refused(up.complete(&list).await);
            assert_eq!(
                refusal,
                Refusal::InvalidPart {
                    part_number: part(2),
                    reason: InvalidPart::DigestMismatch,
                },
                "replacement {k}"
            );
            assert_fenced_and_released(&up, (&before_bytes, &before)).await;
            current = replaced;
        }

        // A valid request fences.
        let (before_bytes, before) = up.session().await;
        assert_eq!(before.attempts(), 0, "no request spent the budget");
        let list = named(&[(1, 0x11), (2, current), (3, 0x33)]);
        let fence = held(up.complete(&list).await);
        assert_fenced(fence.session(), &before);
        assert_eq!(fence.epoch(), before.epoch() + 1, "Completing@E'+1");
        assert_eq!(fence.session().attempts(), 1, "one attempt higher");
        assert_eq!(fence.attempts_before(), 0);
        assert_eq!(fence.upload_id(), &up.id);
        let (stored, _) = up.session().await;
        assert_eq!(&stored, fence.session_bytes(), "the store holds the fence");
        assert_eq!(fence.named_parts(), list.as_slice());
        let frozen: BTreeMap<PartNumber, PartSummary> = [(1, 0x11), (2, current), (3, 0x33)]
            .into_iter()
            .map(|(n, d)| (part(n), summary(n, digest(d))))
            .collect();
        assert_eq!(fence.frozen_parts(), &frozen, "the frozen set");
        assert_eq!(
            fence.bucket_marker().map(|marker| marker.as_ref()),
            Some(MARKER),
            "the marker bytes read"
        );
        let commits = up.store.take_commits();
        assert_eq!(commits.len(), 1, "one fence commit and nothing after it");
        let (required, put) = session_cas(&commits[0], &up.id);
        assert_eq!((required, &put), (before_bytes, fence.session_bytes()));
    })
    .await;
}

/// **(D)** After a rejected request, an Abort answers `Fenced` (`0016:1033`): the request left the
/// session `Open`, never in `Completing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_after_a_rejected_request_an_abort_fences() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![OnCommit::write_first(
                plant_part(&up.id, 2, digest(0x23)),
                OnCommit::Pass,
            )],
            None,
        );
        let refusal = refused(up.complete(&named(&PARTS)).await);
        assert!(
            matches!(refusal, Refusal::InvalidPart { .. }),
            "{refusal:?}"
        );

        let outcome = abort_session(&up.store.inner, &up.id).await;
        assert!(matches!(outcome, Ok(AbortOutcome::Fenced)), "{outcome:?}");
    })
    .await;
}

// ──────────────────── (D4) a fence it owns and cannot release ────────────────────

/// **(D4)** Set up as D2: the fence lands with a definite success and the frozen list is
/// invalid. The wrapper answers every release `Conflict` without applying it or changing the
/// session (the TiKV lock case). The request returns the **stopped** error: it names the upload
/// and the epoch of the fence it still holds (1), says the fence still stands, its cause says the
/// release rounds ran out, and it carries no `CommitUnknownResult`. The session is `Completing@1`,
/// byte-identical to the fence's bytes, after exactly [`STATED_RELEASE_ROUNDS`] release commits.
///
/// A second run answers the release with a definite store error: the same stopped error, with
/// that store error as its cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d4_a_fence_it_owns_and_cannot_release_stops_with_the_fence_standing() {
    within(async {
        // Release rounds run out.
        let up = upload(&PARTS).await;
        up.store.script(
            vec![fence_with_part_2_replaced(&up.id)],
            Some(OnCommit::ConflictUnmoved),
        );
        let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Stands { epoch: 1 });
        assert!(
            matches!(stopped.cause, Stop::ReleaseRoundsSpent { rounds } if rounds == STATED_RELEASE_ROUNDS),
            "{:?}",
            stopped.cause
        );
        assert!(text.contains("Completing@1") && text.contains("still stands"), "{text}");
        assert!(text.contains("release rounds"), "{text}");
        let commits = up.store.take_commits();
        let (_, fence) = session_cas(&commits[0], &up.id);
        let releases = &commits[1..];
        assert_eq!(releases.len() as u32, STATED_RELEASE_ROUNDS, "at most the stated bound");
        for release in releases {
            assert_eq!(session_cas(release, &up.id).0, fence, "each release requires the fence");
        }
        let (stored, record) = up.session().await;
        assert_eq!(stored, fence, "Completing@1, byte-identical to the fence's bytes");
        assert!(matches!(record.state(), SessionState::Completing { .. }));
        assert_eq!(record.epoch(), 1);

        // The release fails for good.
        let up = upload(&PARTS).await;
        up.store.script(
            vec![
                OnCommit::write_first(plant_part(&up.id, 2, digest(0x23)), OnCommit::Pass),
                OnCommit::Fail { transient: true },
            ],
            None,
        );
        let outcome = up.complete(&named(&PARTS)).await;
        let err = outcome.as_ref().err();
        assert_eq!(err.map(|err| classify(err)), Some(ErrorClass::Transient));
        let source = err
            .and_then(std::error::Error::source)
            .and_then(|source| source.downcast_ref::<TransientFault>())
            .map(ToString::to_string);
        assert!(
            source.as_ref().is_some_and(|text| text.contains(FAULT)),
            "the store error is the cause: {source:?}"
        );
        let (text, stopped) = stopped_error(outcome, &up.id);
        assert_eq!(stopped.fence, FenceState::Stands { epoch: 1 });
        assert!(
            matches!(&stopped.cause, Stop::Store(fault) if fault.is::<TransientFault>()),
            "{:?}",
            stopped.cause
        );
        assert!(text.contains("Completing@1") && text.contains("still stands"), "{text}");
        let commits = up.store.take_commits();
        assert_eq!(commits.len(), 2, "the fence and one release");
        assert_eq!(up.session().await.0, session_cas(&commits[0], &up.id).1);
    })
    .await;
}

/// **(D4's other side: the TiKV lock case)** A release that loses a `Conflict` with the session
/// unchanged tries again, and the one that lands answers the rejection, with the session `Open`
/// and the attempts it had: one lost `Conflict`, and as many as the bound leaves room for. A
/// bound of one release would leave a fence standing on a single lock conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_loses_a_conflict_with_the_session_unchanged_tries_again_and_lands() {
    within(async {
        for lost in [1, STATED_RELEASE_ROUNDS as usize - 1] {
            let up = upload_at(&PARTS, LATE_EPOCH, SPENT[0]).await;
            let mut plan = vec![fence_with_part_2_replaced(&up.id)];
            plan.extend(vec![OnCommit::ConflictUnmoved; lost]);
            up.store.script(plan, None);
            let (before_bytes, before) = up.session().await;

            assert_eq!(
                refused(up.complete(&named(&PARTS)).await),
                part_2_replaced(),
                "{lost} lost"
            );

            let commits = up.store.take_commits();
            assert_eq!(
                commits.len(),
                1 + lost + 1,
                "the fence, {lost} lost, the one that lands"
            );
            let (_, fence) = session_cas(&commits[0], &up.id);
            let (_, release) = session_cas(&commits[lost + 1], &up.id);
            for attempt in &commits[1..] {
                assert_eq!(
                    session_cas(attempt, &up.id),
                    (fence.clone(), release.clone()),
                    "every try is the same batch"
                );
            }
            assert_batches_fenced_and_released(
                &up,
                &[commits[0].clone(), commits[lost + 1].clone()],
                (&before_bytes, &before),
            )
            .await;
        }
    })
    .await;
}

// ───────────────────────────── (H) bucket deleted ─────────────────────────────

/// **(H)** With the bucket record removed while the session is open, the request answers
/// `NoSuchBucket` (`0016:1035`). Removed before the request, nothing is fenced; removed by the
/// wrapper just before the fence commits, the request fences, finds the bucket gone behind its
/// fence, and releases it. Either way the session is `Open` with `attempts` as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h_a_bucket_deleted_while_the_session_is_open_answers_no_such_bucket() {
    within(async {
        let remove = || WriteBatch::new().delete(metadata::bucket_key(BUCKET));

        let up = upload(&PARTS).await;
        assert_eq!(
            up.store.inner.commit(remove()).await.unwrap(),
            CommitOutcome::Committed
        );
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchBucket
        );
        assert!(up.store.take_commits().is_empty(), "nothing is fenced");
        assert_eq!(up.session().await.0, up.open, "the session's bytes");

        let up = upload(&PARTS).await;
        up.store
            .script(vec![OnCommit::write_first(remove(), OnCommit::Pass)], None);
        let (before_bytes, before) = up.session().await;
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchBucket
        );
        assert_fenced_and_released(&up, (&before_bytes, &before)).await;
    })
    .await;
}

// ──────────────────── (G0-fence) unknown outcomes stop in doubt ────────────────────

/// **(G0-fence)** The wrapper applies the initial fence and answers `CommitUnknownResult`, with
/// either `may_still_commit`. The read after it finds the fence's own bytes, which a rival's
/// byte-identical fence would leave too, so each time the request returns the in-doubt error
/// carrying that outcome, never a `CompleteOutcome` (the list is valid, so a fence taken as won
/// would be held), and sends no further commit. The unapplied fence is (G6)'s (#1010).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g0_an_unknown_fence_outcome_returns_the_in_doubt_error_and_nothing_more() {
    within(async {
        for may_still_commit in [false, true] {
            let up = upload(&PARTS).await;
            up.store.script(
                vec![OnCommit::Unknown {
                    applied: true,
                    may_still_commit,
                }],
                None,
            );
            let outcome = up.complete(&named(&PARTS)).await;
            let doubt = in_doubt_error(
                outcome,
                &up.id,
                DoubtfulCommit::Fence { epoch: 1 },
                may_still_commit,
            );
            assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
            let commits = up.store.take_commits();
            assert_eq!(commits.len(), 1, "no commit after the unknown fence");
            let (stored, _) = up.session().await;
            assert_eq!(stored, session_cas(&commits[0], &up.id).1, "the fence");
        }
    })
    .await;
}

/// **(G0-fence)** The wrapper answers `CommitUnknownResult` on the release of a fence the request
/// owns (set up as D2). The request returns the in-doubt error about the release, carrying that
/// outcome, and sends no further commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g0_an_unknown_release_outcome_returns_the_in_doubt_error_and_nothing_more() {
    within(async {
        for (applied, may_still_commit) in [(false, true), (true, false)] {
            let up = upload(&PARTS).await;
            up.store.script(
                vec![
                    OnCommit::write_first(plant_part(&up.id, 2, digest(0x23)), OnCommit::Pass),
                    OnCommit::Unknown {
                        applied,
                        may_still_commit,
                    },
                ],
                None,
            );
            let outcome = up.complete(&named(&PARTS)).await;
            let doubt = in_doubt_error(
                outcome,
                &up.id,
                DoubtfulCommit::Release { epoch: 1 },
                may_still_commit,
            );
            assert!(doubt.fault_behind_fence.is_none(), "a rejection: {doubt:?}");
            let commits = up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "the fence, the release, and nothing after"
            );
            let (_, record) = up.session().await;
            let expect_open = applied;
            assert_eq!(
                matches!(record.state(), SessionState::Open {}),
                expect_open,
                "applied={applied}: {:?}",
                record.state()
            );
        }
    })
    .await;
}

/// **(G0-fence)** The first read of `mpu:<id>` fails with a store error: the request returns an
/// error, never an answer, and sends no commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g0_a_failed_first_read_of_the_session_is_an_error_never_an_answer() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.arm(Arm::FailGets(MPU_PREFIX.to_vec()));
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(&stopped.cause, Stop::Store(fault) if fault.to_string() == FAULT),
            "{:?}",
            stopped.cause
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
    })
    .await;
}

// ──────────────────────────────── beside those ────────────────────────────────

/// A session that has spent `MAX_COMPLETE_ATTEMPTS` fences answers `CompleteAttemptsExhausted`
/// with no commit (`0016:661`), and stays abortable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_budget_at_its_cap_refuses_without_a_commit() {
    within(async {
        let up = upload(&PARTS).await;
        let spent = session_bytes(&up.open, 6, MAX_COMPLETE_ATTEMPTS, OPEN);
        up.plant(spent.clone()).await;
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::CompleteAttemptsExhausted
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(up.session().await.0, spent);
        let outcome = abort_session(&up.store.inner, &up.id).await;
        assert!(matches!(outcome, Ok(AbortOutcome::Fenced)), "{outcome:?}");

        // `attempts` above the cap, as a lowered knob leaves it, refuses the same way.
        let up = upload(&PARTS).await;
        let above = session_bytes(&up.open, 6, MAX_COMPLETE_ATTEMPTS + 1, OPEN);
        up.plant(above.clone()).await;
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::CompleteAttemptsExhausted
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(up.session().await.0, above);
    })
    .await;
}

/// A request whose clock is not the session's is stopped before anything is written: its fence
/// stamp would mix clocks in one session's lifecycle (`0016:1966-1976`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_on_a_foreign_clock_is_stopped_before_anything_is_written() {
    within(async {
        let up = upload(&PARTS).await;
        let list = named(&PARTS);
        let request = CompleteRequest {
            clock_source: "logical",
            ..up.request(&list)
        };
        let outcome = fence_complete(&up.store, &up.id, &request).await;
        let (_, stopped) = stopped_error(outcome, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(&stopped.cause, Stop::ForeignClock { session, request }
                if session == CLOCK && request == "logical"),
            "{:?}",
            stopped.cause
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(up.session().await.0, up.open);
    })
    .await;
}

/// A fence commit that answers `Conflict` is answered from what the store then holds: a rival
/// publisher's fence that landed first answers `OperationAborted` and is left as it is; a
/// conflict with the session unchanged spends a round and the request fences on the next; and a
/// session that stays unchanged through every round stops with no fence placed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fence_that_loses_its_cas_is_answered_from_what_the_store_holds() {
    within(async {
        let up = upload(&PARTS).await;
        let theirs = completing(&up.open);
        let rival = WriteBatch::new().put(mpu_key(&up.id), theirs.clone());
        up.store
            .script(vec![OnCommit::write_first(rival, OnCommit::Pass)], None);
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::OperationAborted
        );
        assert_eq!(up.store.take_commits().len(), 1, "one fence, lost");
        assert_eq!(up.session().await.0, theirs, "their fence is untouched");

        let up = upload(&PARTS).await;
        up.store.script(vec![OnCommit::ConflictUnmoved], None);
        let fence = held(up.complete(&named(&PARTS)).await);
        assert_eq!(fence.epoch(), 1);
        assert_eq!(
            up.store.take_commits().len(),
            2,
            "one round spent, then the fence"
        );

        let up = upload(&PARTS).await;
        up.store.script(Vec::new(), Some(OnCommit::ConflictUnmoved));
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(stopped.cause, Stop::FenceRoundsSpent { rounds } if rounds == STATED_FENCE_ROUNDS),
            "{:?}",
            stopped.cause
        );
        assert_eq!(up.store.take_commits().len() as u32, STATED_FENCE_ROUNDS);
        assert_eq!(up.session().await.0, up.open, "no fence placed");

        // The last round the bound leaves still fences.
        let up = upload(&PARTS).await;
        let lost = STATED_FENCE_ROUNDS as usize - 1;
        up.store.script(vec![OnCommit::ConflictUnmoved; lost], None);
        let fence = held(up.complete(&named(&PARTS)).await);
        assert_eq!(fence.epoch(), 1);
        assert_eq!(up.store.take_commits().len(), lost + 1, "the bound's last round");
    })
    .await;
}

/// A release that finds the session moved off its fence is answered from the new state, and what
/// it finds is never overwritten: a teardown fence (`Aborting`) answers `NoSuchUpload`, a reaper
/// rollback (`Open` again) leaves the rejection as the answer, and a rival's `Completing` answers
/// `OperationAborted`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_finds_the_session_moved_answers_from_its_new_state() {
    within(async {
        type MovedTo = fn(&Bytes) -> Bytes;
        let cases: [(&str, MovedTo, Refusal); 3] = [
            (
                "Aborting",
                |open| session_bytes(open, 2, 1, ABORTING),
                Refusal::NoSuchUpload,
            ),
            (
                "Open",
                |open| session_bytes(open, 2, 1, OPEN),
                part_2_replaced(),
            ),
            (
                "a rival's Completing",
                completing,
                Refusal::OperationAborted,
            ),
        ];
        for (label, moved_to, expected) in cases {
            let up = upload(&PARTS).await;
            let moved = moved_to(&up.open);
            up.store.script(
                vec![
                    fence_with_part_2_replaced(&up.id),
                    OnCommit::write_first(
                        WriteBatch::new().put(mpu_key(&up.id), moved.clone()),
                        OnCommit::Pass,
                    ),
                ],
                None,
            );
            assert_eq!(
                refused(up.complete(&named(&PARTS)).await),
                expected,
                "{label}"
            );
            assert_eq!(
                up.store.take_commits().len(),
                2,
                "{label}: the fence, one release"
            );
            assert_eq!(up.session().await.0, moved, "{label}: left as it moved");
        }
    })
    .await;
}

/// A release that finds a `Completed` tombstone answers by the request's fingerprint, one that
/// finds no record answers `NoSuchUpload`, and one that finds a torn record stops with the fence
/// gone: this Complete did not take it down, and the read says it is no longer there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_finds_a_tombstone_no_record_or_a_torn_record() {
    within(async {
        let list = named(&PARTS);
        let moved_and_replaced = |up: &Upload, write: WriteBatch| {
            up.store.script(
                vec![
                    fence_with_part_2_replaced(&up.id),
                    OnCommit::write_first(write, OnCommit::Pass),
                ],
                None,
            );
        };

        // Its own list: the recorded publication.
        let up = upload(&PARTS).await;
        let tombstone = completed(&up.open, &list);
        moved_and_replaced(&up, WriteBatch::new().put(mpu_key(&up.id), tombstone));
        let outcome = up.complete(&list).await;
        let Ok(FenceOutcome::Answered(CompleteOutcome::AlreadyCompleted(publication))) = outcome
        else {
            panic!("expected AlreadyCompleted, got {outcome:?}");
        };
        assert_eq!(publication, recorded(&list));

        // Another list: the upload id is consumed.
        let up = upload(&PARTS).await;
        let tombstone = completed(&up.open, &named(&PARTS[..1]));
        moved_and_replaced(
            &up,
            WriteBatch::new().put(mpu_key(&up.id), tombstone.clone()),
        );
        assert_eq!(refused(up.complete(&list).await), Refusal::NoSuchUpload);
        assert_eq!(up.session().await.0, tombstone);

        // No record.
        let up = upload(&PARTS).await;
        moved_and_replaced(&up, WriteBatch::new().delete(mpu_key(&up.id)));
        assert_eq!(refused(up.complete(&list).await), Refusal::NoSuchUpload);

        // A torn record: an error, with the torn record as its cause.
        let up = upload(&PARTS).await;
        let torn = Bytes::from_static(br#"{"parent":0}"#);
        moved_and_replaced(&up, WriteBatch::new().put(mpu_key(&up.id), torn.clone()));
        let (_, stopped) = stopped_error(up.complete(&list).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Gone { epoch: 1 });
        assert!(
            matches!(
                stopped.cause,
                Stop::Record(RecordError::MalformedRecordValue { .. })
            ),
            "{:?}",
            stopped.cause
        );
        assert_eq!(
            up.store.inner.get(&mpu_key(&up.id)).await.unwrap(),
            Some(torn)
        );
    })
    .await;
}

/// A release that answers `Conflict` and whose re-read then fails cannot say whether the fence
/// stands, and does not claim it: a `Conflict` on an exact-bytes check usually means another writer
/// moved the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_conflict_whose_re_read_fails_does_not_claim_the_fence_stands() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![
                fence_with_part_2_replaced(&up.id),
                OnCommit::arm(
                    Arm::FailGets(MPU_PREFIX.to_vec()),
                    OnCommit::ConflictUnmoved,
                ),
            ],
            None,
        );
        let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Unknown { epoch: 1 });
        assert!(!text.contains("still stands"), "{text}");
        assert_read_fault(&stopped.cause);
        assert_eq!(up.store.take_commits().len(), 2, "the fence, one release");
    })
    .await;
}

// ──────────────────────── the budget, away from zero ────────────────────────

/// **(D2, away from zero)** A session with attempts already spent: the fence charges one more,
/// and the release restores exactly the count it read, not zero and not a constant.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_request_restores_the_attempts_it_read() {
    within(async {
        for spent in SPENT {
            let up = upload_at(&PARTS, LATE_EPOCH, spent).await;
            up.store
                .script(vec![fence_with_part_2_replaced(&up.id)], None);
            let (before_bytes, before) = up.session().await;
            assert_eq!(before.attempts(), spent);
            assert_eq!(
                refused(up.complete(&named(&PARTS)).await),
                part_2_replaced(),
                "spent {spent}"
            );
            assert_fenced_and_released(&up, (&before_bytes, &before)).await;
            assert_eq!(up.session().await.1.attempts(), spent, "spent {spent}");
        }
    })
    .await;
}

/// **(H, away from zero)** The bucket removed just before the fence commits: `NoSuchBucket`, and
/// the session is `Open` again with exactly the attempts it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bucket_deleted_behind_the_fence_restores_the_attempts_it_read() {
    within(async {
        for spent in SPENT {
            let up = upload_at(&PARTS, LATE_EPOCH, spent).await;
            let remove = WriteBatch::new().delete(metadata::bucket_key(BUCKET));
            up.store
                .script(vec![OnCommit::write_first(remove, OnCommit::Pass)], None);
            let (before_bytes, before) = up.session().await;
            assert_eq!(
                refused(up.complete(&named(&PARTS)).await),
                Refusal::NoSuchBucket,
                "spent {spent}"
            );
            assert_fenced_and_released(&up, (&before_bytes, &before)).await;
            assert_eq!(up.session().await.1.attempts(), spent, "spent {spent}");
        }
    })
    .await;
}

/// **(A held fence, away from zero)** It charges one more than the session had, and it reports the
/// count it read: the value the next slice's release puts back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_fence_charges_one_more_and_reports_the_attempts_it_read() {
    within(async {
        for spent in SPENT {
            let up = upload_at(&PARTS, LATE_EPOCH, spent).await;
            let (_, before) = up.session().await;
            let fence = held(up.complete(&named(&PARTS)).await);
            assert_fenced(fence.session(), &before);
            assert_eq!(fence.epoch(), LATE_EPOCH + 1);
            assert_eq!(fence.session().attempts(), spent + 1, "spent {spent}");
            assert_eq!(fence.attempts_before(), spent, "spent {spent}");
            assert_eq!(up.session().await.1.attempts(), spent + 1, "spent {spent}");
        }
    })
    .await;
}

// ──────────────────────────── a fence that lost to a later Open ────────────────────────────

/// **A fence that lost to a later `Open`.** The first fence commit loses because the session moved
/// to a later `Open` with **different** attempts, in either direction. The retry fences that
/// session, and the request is then rejected. The retry charges one more than **that** session
/// had, and the release restores that count, not the one first read: restoring the first read's
/// would hand back, or take away, an attempt a rival settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_fence_that_is_rejected_restores_the_attempts_of_the_session_it_fenced() {
    within(async {
        let first_read = 1;
        for later_attempts in [first_read + 1, first_read - 1] {
            let up = upload_at(&PARTS, LATE_EPOCH, first_read).await;
            let (first_bytes, _) = up.session().await;
            let later = session_bytes(&up.open, LATE_EPOCH + 2, later_attempts, OPEN);
            let later_record = decode_session_record(&later).unwrap();
            let moved = WriteBatch::new().put(mpu_key(&up.id), later.clone());
            up.store.script(
                vec![
                    OnCommit::write_first(moved, OnCommit::Pass),
                    fence_with_part_2_replaced(&up.id),
                ],
                None,
            );

            assert_eq!(
                refused(up.complete(&named(&PARTS)).await),
                part_2_replaced(),
                "later attempts {later_attempts}"
            );

            let commits = up.store.take_commits();
            assert_eq!(commits.len(), 3, "the lost fence, the fence, its release");
            assert_eq!(session_cas(&commits[0], &up.id).0, first_bytes);
            assert_batches_fenced_and_released(&up, &commits[1..], (&later, &later_record)).await;
            let (_, after) = up.session().await;
            assert_eq!(after.attempts(), later_attempts, "that session's count");
            assert_eq!(
                after.epoch(),
                LATE_EPOCH + 4,
                "Open@E'+2, from the later Open"
            );
        }
    })
    .await;
}

/// **A fence that lost to a later `Open`, then held.** The held fence charges one more than the
/// session it fenced, and reports that session's count as the one a release puts back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_fence_that_is_held_reports_the_attempts_of_the_session_it_fenced() {
    within(async {
        let first_read = 1;
        for later_attempts in [first_read + 1, first_read - 1] {
            let up = upload_at(&PARTS, LATE_EPOCH, first_read).await;
            let later = session_bytes(&up.open, LATE_EPOCH + 2, later_attempts, OPEN);
            let moved = WriteBatch::new().put(mpu_key(&up.id), later.clone());
            up.store
                .script(vec![OnCommit::write_first(moved, OnCommit::Pass)], None);

            let fence = held(up.complete(&named(&PARTS)).await);

            assert_fenced(fence.session(), &decode_session_record(&later).unwrap());
            assert_eq!(fence.attempts_before(), later_attempts);
            assert_eq!(fence.session().attempts(), later_attempts + 1);
            assert_eq!(fence.epoch(), LATE_EPOCH + 3);
            let commits = up.store.take_commits();
            assert_eq!(commits.len(), 2, "the lost fence, the fence");
            assert_eq!(session_cas(&commits[1], &up.id).0, later);
        }
    })
    .await;
}

// ──────────────────────────── the order of the checks ────────────────────────────

/// **The first bad part is the one reported**, walking the list in the client's order, whatever is
/// wrong with the ones after it. Before the fence nothing is written; behind it, the request is
/// released as any rejection is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_bad_part_of_a_list_is_the_one_reported() {
    within(async {
        let up = upload(&PARTS).await;
        let lists = [
            (
                "two wrong digests",
                named(&[(1, 0x11), (2, 0x99), (3, 0x98)]),
                part_2_replaced(),
            ),
            (
                "a wrong digest, then an absent part",
                named(&[(1, 0x11), (2, 0x99), (4, 0x44)]),
                part_2_replaced(),
            ),
            (
                "an absent part, then another",
                named(&[(1, 0x11), (4, 0x44), (5, 0x55)]),
                Refusal::InvalidPart {
                    part_number: part(4),
                    reason: InvalidPart::Absent,
                },
            ),
        ];
        for (label, list, expected) in lists {
            assert_eq!(refused(up.complete(&list).await), expected, "{label}");
            assert!(up.store.take_commits().is_empty(), "{label}: zero commits");
        }
        assert_eq!(up.session().await.0, up.open);

        // Behind the fence: both of the last two parts replaced as it commits.
        let up = upload(&PARTS).await;
        let replaced = OnCommit::write_first(
            plant_part(&up.id, 2, digest(0x23)),
            OnCommit::write_first(plant_part(&up.id, 3, digest(0x34)), OnCommit::Pass),
        );
        up.store.script(vec![replaced], None);
        let (before_bytes, before) = up.session().await;
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            part_2_replaced()
        );
        assert_fenced_and_released(&up, (&before_bytes, &before)).await;
    })
    .await;
}

/// **The bucket is checked first.** A deleted bucket and a bad part together answer `NoSuchBucket`,
/// and the part set is not read for it: that check is one read, and the parts of a bucket that is
/// gone have nothing to say. Before the fence nothing is written; behind it, the fence is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_bucket_answers_before_any_bad_part() {
    within(async {
        let remove = || WriteBatch::new().delete(metadata::bucket_key(BUCKET));

        let up = upload(&PARTS).await;
        assert_eq!(
            up.store.inner.commit(remove()).await.unwrap(),
            CommitOutcome::Committed
        );
        let bad = named(&[(1, 0x11), (2, 0x99)]);
        assert_eq!(refused(up.complete(&bad).await), Refusal::NoSuchBucket);
        assert!(up.store.take_commits().is_empty(), "nothing is fenced");
        assert!(up.store.take_scans().is_empty(), "the parts are not read");
        assert_eq!(up.session().await.0, up.open);

        let up = upload(&PARTS).await;
        up.store.script(
            vec![OnCommit::write_first(
                plant_part(&up.id, 2, digest(0x23)).delete(metadata::bucket_key(BUCKET)),
                OnCommit::Pass,
            )],
            None,
        );
        let (before_bytes, before) = up.session().await;
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchBucket
        );
        assert_fenced_and_released(&up, (&before_bytes, &before)).await;
        assert_eq!(
            up.store.take_scans().len(),
            1,
            "only the check before the fence read the parts"
        );
    })
    .await;
}

/// **An `Open` session's checks run in the order `fence_complete` documents**: the order of the
/// list, then the clock, then the budget, then the epoch ceiling, then the bucket and the parts.
/// Each leg fails two adjacent checks at once and expects the earlier one, with nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_sessions_checks_run_in_the_documented_order() {
    within(async {
        let out_of_order = named(&[(2, 0x22), (1, 0x11)]);
        let bad_digest = named(&[(1, 0x99)]);

        // The order of the list, then the clock.
        let up = upload(&PARTS).await;
        let request = CompleteRequest {
            clock_source: "logical",
            ..up.request(&out_of_order)
        };
        assert_eq!(
            refused(fence_complete(&up.store, &up.id, &request).await),
            Refusal::InvalidPart {
                part_number: part(1),
                reason: InvalidPart::OutOfOrder,
            },
            "the order, before the clock"
        );

        // The clock, then the budget.
        let up = upload_at(&PARTS, LATE_EPOCH, MAX_COMPLETE_ATTEMPTS).await;
        let list = named(&PARTS);
        let request = CompleteRequest {
            clock_source: "logical",
            ..up.request(&list)
        };
        let outcome = fence_complete(&up.store, &up.id, &request).await;
        let (_, stopped) = stopped_error(outcome, &up.id);
        assert!(
            matches!(stopped.cause, Stop::ForeignClock { .. }),
            "the clock, before the budget: {:?}",
            stopped.cause
        );
        assert!(up.store.take_commits().is_empty());

        // The budget, then the epoch ceiling.
        let up = upload_at(&PARTS, u64::MAX, MAX_COMPLETE_ATTEMPTS).await;
        assert_eq!(
            refused(up.complete(&list).await),
            Refusal::CompleteAttemptsExhausted,
            "the budget, before the epoch"
        );
        assert!(up.store.take_commits().is_empty());

        // The budget, then the parts: a session out of budget reads no part.
        let up = upload_at(&PARTS, LATE_EPOCH, MAX_COMPLETE_ATTEMPTS).await;
        assert_eq!(
            refused(up.complete(&bad_digest).await),
            Refusal::CompleteAttemptsExhausted,
            "the budget, before the parts"
        );
        assert!(up.store.take_scans().is_empty(), "no part read");
        assert!(up.store.take_commits().is_empty());

        // The epoch ceiling, then the parts.
        let up = upload_at(&PARTS, u64::MAX, 0).await;
        let (_, stopped) = stopped_error(up.complete(&bad_digest).await, &up.id);
        assert!(
            matches!(stopped.cause, Stop::EpochExhausted),
            "the epoch, before the parts: {:?}",
            stopped.cause
        );
        assert!(up.store.take_scans().is_empty(), "no part read");
        assert!(up.store.take_commits().is_empty());
    })
    .await;
}

/// **What is frozen is what the fence froze.** A part the list does not name, planted just before
/// the fence commits, is in the held fence's set: it is read behind the fence, not carried over from
/// the check before it, and the next slice assembles from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_fence_carries_the_set_read_behind_the_fence() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![OnCommit::write_first(
                plant_part(&up.id, 4, digest(0x44)),
                OnCommit::Pass,
            )],
            None,
        );
        let fence = held(up.complete(&named(&PARTS)).await);
        assert_eq!(fence.frozen_parts().len(), 4, "named or not");
        assert_eq!(
            fence.frozen_parts().get(&part(4)),
            Some(&summary(4, digest(0x44)))
        );
    })
    .await;
}

// ──────────────────────────── a frozen set past one page ────────────────────────────

/// Two more parts than a page holds, so the second page is short and the walk ends on it.
const PAGED_PARTS: u32 = metadata::SEGMENT_PAGE_LIMIT as u32 + 2;

fn paged_parts() -> Vec<(u32, u8)> {
    (1..=PAGED_PARTS)
        .map(|n| (n, u8::try_from(n % 251).unwrap()))
        .collect()
}

/// The frozen set is read whole across pages: a part on the second page validates, and the held
/// fence carries every part. Each of the two validations walks two pages, the second continuing
/// from the last key of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_on_the_second_page_is_found_and_the_whole_set_is_frozen() {
    within(async {
        let parts = paged_parts();
        let up = upload(&parts).await;
        let tail = parts[parts.len() - 1];
        let list = named(&[(1, parts[0].1), tail]);

        let fence = held(up.complete(&list).await);

        let frozen = fence.frozen_parts();
        assert_eq!(frozen.len(), parts.len(), "named or not");
        for &(n, d) in &parts {
            assert_eq!(
                frozen.get(&part(n)),
                Some(&summary(n, digest(d))),
                "part {n}"
            );
        }
        let limit = metadata::SEGMENT_PAGE_LIMIT;
        let cursor = psum_key(&up.id, part(PAGED_PARTS - 2));
        let walk = [(None, limit), (Some(cursor), limit)];
        let expected: Vec<_> = walk.iter().chain(walk.iter()).cloned().collect();
        assert_eq!(up.store.take_scans(), expected, "two walks of two pages");
    })
    .await;
}

/// A part on the second page, changed before the fence commits: the check behind the fence reads
/// that page too, so the request is rejected and the fence released. A wrong digest for a part
/// on that page is refused before any fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_on_the_second_page_is_seen_behind_the_fence() {
    within(async {
        let parts = paged_parts();
        let tail = parts[parts.len() - 1];
        let list = named(&[tail]);

        let up = upload(&parts).await;
        up.store.script(
            vec![OnCommit::write_first(
                plant_part(&up.id, tail.0, digest(tail.1.wrapping_add(1))),
                OnCommit::Pass,
            )],
            None,
        );
        let (before_bytes, before) = up.session().await;
        assert_eq!(
            refused(up.complete(&list).await),
            Refusal::InvalidPart {
                part_number: part(tail.0),
                reason: InvalidPart::DigestMismatch,
            }
        );
        assert_fenced_and_released(&up, (&before_bytes, &before)).await;

        let up = upload(&parts).await;
        let wrong = named(&[(tail.0, tail.1.wrapping_add(1))]);
        assert_eq!(
            refused(up.complete(&wrong).await),
            Refusal::InvalidPart {
                part_number: part(tail.0),
                reason: InvalidPart::DigestMismatch,
            }
        );
        assert!(up.store.take_commits().is_empty(), "refused before a fence");
    })
    .await;
}

/// The `psum:` page of part `n` under `id`, as a backend would answer it.
fn psum_entry(id: &UploadId, n: u32) -> (Vec<u8>, Bytes) {
    (
        psum_key(id, part(n)),
        metadata::encode(&summary(n, digest(0x11))),
    )
}

/// A page that breaks the paging contract is a store fault, never a part set: a key repeated in a
/// page or across pages, a key below the last one read, or a key of another upload. Before the
/// fence, that stops with no fence placed; behind it, the fence is taken down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_that_breaks_the_paging_contract_is_a_store_fault() {
    within(async {
        let (other_upload, _) = identity(2);
        let up = upload(&PARTS).await;
        let id = up.id.clone();
        let cases: Vec<(&str, Vec<ScanPage>)> = vec![
            (
                "a key repeated in a page",
                vec![(vec![psum_entry(&id, 1), psum_entry(&id, 1)], None)],
            ),
            (
                "a key repeated across pages",
                vec![
                    (vec![psum_entry(&id, 1)], Some(psum_key(&id, part(1)))),
                    (vec![psum_entry(&id, 1)], None),
                ],
            ),
            (
                "a key below the last one read",
                vec![(vec![psum_entry(&id, 2), psum_entry(&id, 1)], None)],
            ),
            (
                "a key of another upload, ascending",
                vec![(vec![psum_entry(&id, 1), psum_entry(&other_upload, 2)], None)],
            ),
        ];
        let list = named(&[(1, 0x11)]);
        let says_broken = |stopped: &Stopped, label: &str| {
            assert!(
                matches!(&stopped.cause, Stop::Store(fault)
                    if fault.to_string().contains("out of order or outside the range")),
                "{label}: {:?}",
                stopped.cause
            );
        };
        for (label, pages) in cases {
            // Before the fence.
            up.store.arm(Arm::NextPages(pages.clone()));
            let (_, stopped) = stopped_error(up.complete(&list).await, &up.id);
            assert_eq!(stopped.fence, FenceState::NotPlaced, "{label}");
            says_broken(&stopped, label);
            assert!(up.store.take_commits().is_empty(), "{label}: zero commits");
            assert_eq!(up.session().await.0, up.open, "{label}: no fence");

            // Behind it, on a session of its own (every upload here is identity 1, so the
            // same page answers there too).
            let behind = upload(&PARTS).await;
            behind
                .store
                .script(vec![fence_then(Arm::NextPages(pages))], None);
            let (_, stopped) = stopped_error(behind.complete(&list).await, &behind.id);
            assert_eq!(stopped.fence, FenceState::Released { epoch: 1 }, "{label}");
            says_broken(&stopped, label);
        }
    })
    .await;
}

/// A key under the session's `psum:` range that does not parse, and a summary that does not decode,
/// are typed errors, never parts (ADR-0045).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torn_part_set_is_a_typed_error() {
    within(async {
        let list = named(&PARTS);
        let mut bad_key = psum_range(&identity(1).0);
        bad_key.extend_from_slice(b"not-a-number");
        let torn: [(&str, Vec<u8>, Bytes); 2] = [
            (
                "a key that does not parse",
                bad_key,
                metadata::encode(&1u32),
            ),
            (
                "a summary that does not decode",
                psum_key(&identity(1).0, part(2)),
                Bytes::from_static(b"{}"),
            ),
        ];
        for (label, key, value) in torn {
            // Already torn before the fence: no fence is placed.
            let up = upload(&PARTS).await;
            let plant = WriteBatch::new().put(key.clone(), value.clone());
            up.store.inner.commit(plant.clone()).await.unwrap();
            let (_, stopped) = stopped_error(up.complete(&list).await, &up.id);
            assert_eq!(stopped.fence, FenceState::NotPlaced, "{label}");
            assert!(
                matches!(stopped.cause, Stop::Record(_)),
                "{label}: {:?}",
                stopped.cause
            );
            assert!(up.store.take_commits().is_empty(), "{label}: zero commits");

            // Torn behind the fence: the fence is taken down, and the cause is the torn record.
            let up = upload(&PARTS).await;
            up.store
                .script(vec![OnCommit::write_first(plant, OnCommit::Pass)], None);
            let (before_bytes, before) = up.session().await;
            let (_, stopped) = stopped_error(up.complete(&list).await, &up.id);
            assert_eq!(stopped.fence, FenceState::Released { epoch: 1 }, "{label}");
            assert!(
                matches!(stopped.cause, Stop::Record(_)),
                "{label}: {:?}",
                stopped.cause
            );
            assert_fenced_and_released(&up, (&before_bytes, &before)).await;
        }
    })
    .await;
}

// ──────────────────────── a store fault behind the fence ────────────────────────

/// The reads a validation behind the fence can fail on, as an arm for the fence commit: the
/// session's `psum:` range, and the bucket marker.
fn faults_behind_the_fence(up: &Upload) -> [(&'static str, Arm); 2] {
    [
        ("a psum: page", Arm::FailScans(psum_range(&up.id))),
        (
            "the bucket marker",
            Arm::FailGets(metadata::bucket_key(BUCKET)),
        ),
    ]
}

/// **A store fault behind the fence, the release lands.** One best-effort release takes the fence
/// down: the error says so, its cause is the fault, and the session is `Open@E+2` with `attempts`
/// exactly as read — at zero and away from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_takes_the_fence_down_when_the_release_lands() {
    within(async {
        for spent in [0, SPENT[0], SPENT[1]] {
            for which in 0..2 {
                let up = upload_at(&PARTS, LATE_EPOCH, spent).await;
                let [first, second] = faults_behind_the_fence(&up);
                let (label, arm) = if which == 0 { first } else { second };
                up.store.script(vec![fence_then(arm)], None);
                let (before_bytes, before) = up.session().await;

                let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);

                let epoch = LATE_EPOCH + 1;
                assert_eq!(stopped.fence, FenceState::Released { epoch }, "{label}");
                assert_read_fault(&stopped.cause);
                assert!(text.contains("was taken down"), "{text}");
                assert_fenced_and_released(&up, (&before_bytes, &before)).await;
                assert_eq!(up.session().await.1.attempts(), spent, "{label}");
            }
        }
    })
    .await;
}

/// **Store faults never wedge a session.** More faults in a row than the budget allows fences,
/// and then a request that meets no fault still fences: the #636 wedge, reached through the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_faults_behind_the_fence_never_spend_the_budget() {
    within(async {
        let up = upload(&PARTS).await;
        for _ in 0..=MAX_COMPLETE_ATTEMPTS {
            up.store
                .script(vec![fence_then(Arm::FailScans(psum_range(&up.id)))], None);
            let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
            assert!(matches!(stopped.fence, FenceState::Released { .. }));
            up.store.clear_read_faults();
        }
        assert_eq!(up.session().await.1.attempts(), 0);
        let fence = held(up.complete(&named(&PARTS)).await);
        assert_eq!(fence.attempts_before(), 0);
    })
    .await;
}

/// **A store fault behind the fence, the release fails for good.** The fence stands and the error
/// says so — never `NotPlaced`, which would tell the caller no fence landed. The cause is the fault
/// that stopped validation, and only one release was tried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_says_the_fence_stands_when_the_release_fails() {
    within(async {
        for which in 0..2 {
            let up = upload(&PARTS).await;
            let [first, second] = faults_behind_the_fence(&up);
            let (label, arm) = if which == 0 { first } else { second };
            up.store.script(
                vec![fence_then(arm), OnCommit::Fail { transient: true }],
                None,
            );

            let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);

            assert_eq!(stopped.fence, FenceState::Stands { epoch: 1 }, "{label}");
            assert_read_fault(&stopped.cause);
            assert!(
                text.contains("Completing@1") && text.contains("still stands"),
                "{text}"
            );
            let commits = up.store.take_commits();
            assert_eq!(commits.len(), 2, "{label}: the fence, one release");
            let (stored, record) = up.session().await;
            assert_eq!(
                stored,
                session_cas(&commits[0], &up.id).1,
                "{label}: the fence's bytes"
            );
            assert!(matches!(record.state(), SessionState::Completing { .. }));
        }
    })
    .await;
}

/// **A store fault behind the fence, the release answers `Conflict` with the session unchanged**
/// (the TiKV lock). One release is all a best-effort release gets: the fence stands, and the cause
/// is still the fault, not spent rounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_tries_one_release_only() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![fence_then(Arm::FailScans(psum_range(&up.id)))],
            Some(OnCommit::ConflictUnmoved),
        );
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Stands { epoch: 1 });
        assert_read_fault(&stopped.cause);
        let commits = up.store.take_commits();
        assert_eq!(commits.len(), 2, "the fence, one release");
        assert_eq!(up.session().await.0, session_cas(&commits[0], &up.id).1);
    })
    .await;
}

/// **A store fault behind the fence, the release's outcome is unknown.** The in-doubt error about
/// the release, carrying that outcome and the fault that made it try, and nothing sent after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_with_an_unknown_release_is_in_doubt() {
    within(async {
        for (applied, may_still_commit) in [(false, true), (true, false)] {
            let up = upload(&PARTS).await;
            up.store.script(
                vec![
                    fence_then(Arm::FailScans(psum_range(&up.id))),
                    OnCommit::Unknown {
                        applied,
                        may_still_commit,
                    },
                ],
                None,
            );
            let doubt = in_doubt_error(
                up.complete(&named(&PARTS)).await,
                &up.id,
                DoubtfulCommit::Release { epoch: 1 },
                may_still_commit,
            );
            assert_read_fault(
                doubt
                    .fault_behind_fence
                    .as_ref()
                    .expect("an operator still sees the fault"),
            );
            assert_eq!(up.store.take_commits().len(), 2, "the fence, the release");
        }
    })
    .await;
}

/// **A store fault behind the fence, the release finds the session moved.** Answered from the new
/// state, as a rejection's release is. An `Open` session has no rejection to answer, so that is the
/// error, saying the fence is gone and it was not this Complete that took it down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_whose_release_finds_the_session_moved() {
    within(async {
        let moved_by = |up: &Upload, write: WriteBatch| {
            up.store.script(
                vec![
                    fence_then(Arm::FailScans(psum_range(&up.id))),
                    OnCommit::write_first(write, OnCommit::Pass),
                ],
                None,
            );
        };

        let up = upload(&PARTS).await;
        let aborting = session_bytes(&up.open, 2, 1, ABORTING);
        moved_by(
            &up,
            WriteBatch::new().put(mpu_key(&up.id), aborting.clone()),
        );
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchUpload
        );
        assert_eq!(up.session().await.0, aborting, "left as it moved");

        let up = upload(&PARTS).await;
        moved_by(&up, WriteBatch::new().delete(mpu_key(&up.id)));
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchUpload
        );

        // A rival's fence: refused, and left as it is.
        let up = upload(&PARTS).await;
        let theirs = completing(&up.open);
        moved_by(&up, WriteBatch::new().put(mpu_key(&up.id), theirs.clone()));
        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::OperationAborted
        );
        assert_eq!(up.session().await.0, theirs, "left as it moved");

        // A tombstone answers by the request's own list, as a rejection's release does.
        let list = named(&PARTS);
        let up = upload(&PARTS).await;
        let tombstone = completed(&up.open, &list);
        moved_by(&up, WriteBatch::new().put(mpu_key(&up.id), tombstone));
        let outcome = up.complete(&list).await;
        let Ok(FenceOutcome::Answered(CompleteOutcome::AlreadyCompleted(publication))) = outcome
        else {
            panic!("expected AlreadyCompleted, got {outcome:?}");
        };
        assert_eq!(publication, recorded(&list));

        let up = upload(&PARTS).await;
        let tombstone = completed(&up.open, &named(&PARTS[..1]));
        moved_by(&up, WriteBatch::new().put(mpu_key(&up.id), tombstone));
        assert_eq!(refused(up.complete(&list).await), Refusal::NoSuchUpload);

        let up = upload(&PARTS).await;
        let rolled_back = session_bytes(&up.open, 2, 1, OPEN);
        moved_by(
            &up,
            WriteBatch::new().put(mpu_key(&up.id), rolled_back.clone()),
        );
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Gone { epoch: 1 });
        assert_read_fault(&stopped.cause);
        assert_eq!(up.session().await.0, rolled_back, "left as it moved");

        let up = upload(&PARTS).await;
        let torn = Bytes::from_static(br#"{"parent":0}"#);
        moved_by(&up, WriteBatch::new().put(mpu_key(&up.id), torn));
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Gone { epoch: 1 });
        assert_read_fault(&stopped.cause);
    })
    .await;
}

/// **A store fault behind the fence, the release answers `Conflict` and the re-read fails.** It
/// does not claim the fence stands, and the cause stays the fault that stopped validation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_behind_the_fence_whose_re_read_fails_does_not_claim_the_fence_stands() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![
                fence_then(Arm::FailScans(psum_range(&up.id))),
                OnCommit::arm(
                    Arm::FailGets(MPU_PREFIX.to_vec()),
                    OnCommit::ConflictUnmoved,
                ),
            ],
            None,
        );
        let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::Unknown { epoch: 1 });
        assert!(!text.contains("still stands"), "{text}");
        assert_read_fault(&stopped.cause);
        assert_eq!(up.store.take_commits().len(), 2, "the fence, one release");
    })
    .await;
}

/// A read that fails **before** the fence, on the part set or the bucket, or after a fence commit
/// that answered `Conflict`, stops with no fence placed: that is the one error that may say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fault_before_the_fence_lands_is_stopped_with_no_fence_placed() {
    within(async {
        let up = upload(&PARTS).await;
        let [(_, psum), (_, bucket)] = faults_behind_the_fence(&up);
        for arm in [psum, bucket] {
            up.store.arm(arm);
            let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
            assert_eq!(stopped.fence, FenceState::NotPlaced);
            assert_read_fault(&stopped.cause);
            assert!(up.store.take_commits().is_empty(), "zero commits");
            up.store.clear_read_faults();
        }

        up.store.script(
            vec![OnCommit::arm(
                Arm::FailGets(MPU_PREFIX.to_vec()),
                OnCommit::ConflictUnmoved,
            )],
            None,
        );
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert_read_fault(&stopped.cause);
        assert_eq!(up.store.take_commits().len(), 1, "one fence, not applied");
        assert_eq!(up.session().await.0, up.open);
    })
    .await;
}

/// The state answers before the list: a list out of order or naming a part twice is refused for its
/// order only by an `Open` session (`0016:976`). Against the other states it gets what any list
/// not matching the tombstone gets, with no commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_state_answers_before_the_order_of_the_list() {
    within(async {
        let lists = [
            named(&[(2, 0x22), (1, 0x11)]),
            named(&[(1, 0x11), (1, 0x11)]),
        ];
        let up = upload(&PARTS).await;
        let tombstone = named(&PARTS);
        let states = [
            (completing(&up.open), Refusal::OperationAborted),
            (completed(&up.open, &tombstone), Refusal::NoSuchUpload),
            (
                session_bytes(&up.open, 1, 0, ABORTING),
                Refusal::NoSuchUpload,
            ),
        ];
        for (state, expected) in states {
            up.plant(state.clone()).await;
            for list in &lists {
                assert_eq!(refused(up.complete(list).await), expected);
            }
            assert!(up.store.take_commits().is_empty(), "zero commits");
            assert_eq!(up.session().await.0, state, "left as it was");
        }
    })
    .await;
}

/// A session too near the epoch ceiling for a fence **and** its release is stopped before anything
/// is written: a fence that could not be taken down again would wedge the session on a client's
/// mistake.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_at_the_epoch_ceiling_is_stopped_before_anything_is_written() {
    within(async {
        for epoch in [u64::MAX - 1, u64::MAX] {
            let up = upload_at(&PARTS, epoch, 0).await;
            let (before, _) = up.session().await;
            let (text, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
            assert_eq!(stopped.fence, FenceState::NotPlaced);
            assert!(
                matches!(stopped.cause, Stop::EpochExhausted),
                "{:?}",
                stopped.cause
            );
            assert!(text.contains("epoch too high"), "{text}");
            assert!(up.store.take_commits().is_empty(), "zero commits");
            assert_eq!(up.session().await.0, before);
        }
    })
    .await;
}

/// A fence commit the store refuses for good stops the request with no fence placed, and a
/// stored session record that does not decode is a typed error writing nothing (ADR-0045).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_definite_fence_failure_or_a_torn_session_is_stopped_with_no_fence_placed() {
    within(async {
        let up = upload(&PARTS).await;
        up.store
            .script(vec![OnCommit::Fail { transient: true }], None);
        let outcome = up.complete(&named(&PARTS)).await;
        assert_eq!(
            outcome.as_ref().err().map(|err| classify(err)),
            Some(ErrorClass::Transient)
        );
        let (_, stopped) = stopped_error(outcome, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(stopped.cause, Stop::Store(_)),
            "{:?}",
            stopped.cause
        );
        assert_eq!(up.store.take_commits().len(), 1);
        assert_eq!(up.session().await.0, up.open);

        let up = upload(&PARTS).await;
        let torn = Bytes::from_static(br#"{"parent":0}"#);
        let put = WriteBatch::new().put(mpu_key(&up.id), torn.clone());
        assert_eq!(
            up.store.inner.commit(put).await.unwrap(),
            CommitOutcome::Committed
        );
        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);
        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(
                stopped.cause,
                Stop::Record(RecordError::MalformedRecordValue { .. })
            ),
            "{:?}",
            stopped.cause
        );
        assert!(up.store.take_commits().is_empty(), "zero commits");
    })
    .await;
}

/// An empty list is not a request: `NamedParts` refuses it, so no Complete can be asked for one.
#[test]
fn an_empty_list_is_not_a_request() {
    assert_eq!(NamedParts::new(Vec::new()), Err(RecordError::NoPartsNamed));
}

// ═════════════════════════════ #1008: the flat publication ═════════════════════════════

/// Bytes per staged chunk: small, so a part spans several chunks.
const CHUNK: usize = 64;
/// Six fragments per chunk.
const RS42: EcScheme = EcScheme::ReedSolomon { k: 4, m: 2 };
/// Twelve D servers, each its own failure domain.
const SERVERS: u64 = 12;
/// The lease every part attempt is staged with: above the part commit's five-second dispatch
/// margin, which it must exceed.
const TTL: u64 = 10_000;
/// `W_write` for a staged fragment.
const W: u64 = 3_000;
/// The body-idle bound: never reached, since no leg moves the staging clock.
const IDLE: u64 = 100 * TTL;
/// When the caller read the clock for the flip: the session's clock, after the fence.
const COMPLETED_AT: u64 = 2_500;
/// The inode a flip onto a free name creates.
const FRESH_INODE: InodeId = 500;
/// The content type the (A) session is created with.
const CONTENT_TYPE: &str = "video/mp4";
/// The inode an ordinary `PutObject` creates the target under, when a leg needs a prior.
const PUT_INODE: InodeId = 900;
/// The stated bound on one Complete's flips, written out rather than read from `R_PUBLISH`, so a
/// change to the bound has to change this number too.
const STATED_PUBLISH_ROUNDS: u32 = 3;
/// The stated flat ceiling, written out rather than read from `MAX_MAP_CHUNKS`, for the same
/// reason.
const STATED_FLAT_CHUNKS: u64 = 158;

/// What every leg's Complete publishes with, beside the publication stamp's clock, which reads
/// [`COMPLETED_AT`] unless a leg says otherwise.
const PUBLISH: PublishRequest = PublishRequest {
    fresh_inode: FRESH_INODE,
};

/// `len` deterministic body bytes, distinct per `seed`.
fn body(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn sha256(bytes: &[u8]) -> Digest {
    Digest::from_bytes(Sha256::digest(bytes).into())
}

type Body = Pin<Box<dyn Stream<Item = StoreResult<Bytes>> + Send>>;

fn stream_of(body: &[u8]) -> Body {
    let pieces = if body.is_empty() {
        Vec::new()
    } else {
        vec![Ok(Bytes::copy_from_slice(body))]
    };
    Box::pin(stream::iter(pieces))
}

fn topology() -> Topology {
    let mut topology = Topology::default();
    for id in 0..SERVERS {
        topology.register(id, format!("d{id:02}"));
    }
    topology
}

// ──────────────────────── the placement-aware chunk store ────────────────────────

/// In-process D servers addressed by id: what staging writes each fragment to, at the server its
/// placement names, and what `read_object` reads them back from. A put past its deadline is
/// refused at its publication point, as `PlacementChunkStore::put_fragment_at` requires.
#[derive(Clone)]
struct Fleet(Arc<FleetState>);

struct FleetState {
    servers: Mutex<HashMap<DServerId, HashMap<FragmentId, Bytes>>>,
    clock: ManualClock,
}

impl Fleet {
    fn new(clock: &ManualClock) -> Self {
        Self::serving(clock, 0..SERVERS)
    }

    /// One empty D server for each id in `ids`.
    fn serving(clock: &ManualClock, ids: impl IntoIterator<Item = DServerId>) -> Self {
        Self(Arc::new(FleetState {
            servers: Mutex::new(ids.into_iter().map(|id| (id, HashMap::new())).collect()),
            clock: clock.clone(),
        }))
    }

    /// Every chunk id a fragment of which is stored anywhere.
    fn chunks(&self) -> BTreeSet<ChunkId> {
        self.0
            .servers
            .lock()
            .unwrap()
            .values()
            .flat_map(|held| held.keys().map(|id| id.chunk).collect::<Vec<_>>())
            .collect()
    }
}

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(
        &self,
        _id: FragmentId,
        _fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> StoreResult<()> {
        Err("Fleet: a write must address a D server".into())
    }

    async fn get_fragment(&self, _id: FragmentId) -> StoreResult<Option<Bytes>> {
        Ok(None)
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        Ok(self
            .0
            .servers
            .lock()
            .unwrap()
            .values()
            .flat_map(|held| held.keys().copied().collect::<Vec<_>>())
            .collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        for held in self.0.servers.lock().unwrap().values_mut() {
            held.remove(&id);
        }
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

#[async_trait]
impl PlacementChunkStore for Fleet {
    async fn get_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
    ) -> StoreResult<Option<Bytes>> {
        Ok(self
            .0
            .servers
            .lock()
            .unwrap()
            .get(&dserver)
            .and_then(|held| held.get(&id).cloned()))
    }

    async fn put_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> StoreResult<()> {
        if let Some(deadline) = deadline_millis {
            if let Some(refused) =
                WriteDeadlineExpired::if_elapsed(id, deadline, self.0.clock.now_millis())
            {
                return Err(Box::new(refused));
            }
        }
        self.0
            .servers
            .lock()
            .unwrap()
            .get_mut(&dserver)
            .ok_or_else(|| format!("Fleet: unknown D server {dserver}"))?
            .insert(id, fragment);
        Ok(())
    }
}

// ─────────────────────────── staging and ordinary writes ───────────────────────────

/// The clock every part is staged and committed on, and a timer that never fires: no leg moves
/// the clock, so no renewal falls due and no staging bound is reached.
struct Runtime {
    clock: ManualClock,
    next_chunk: Arc<AtomicU64>,
}

impl StageClock for Runtime {
    fn now_millis(&self) -> u64 {
        self.clock.now_millis()
    }
}

impl StageRuntime for Runtime {
    fn next_chunk_id(&mut self) -> ChunkId {
        ChunkId::from(self.next_chunk.fetch_add(1, Ordering::SeqCst) + 1)
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// What every `UploadPart` and ordinary `PutObject` of one leg shares: the chunk store, the
/// staging clock, the erasure scheme parts are staged in, one chunk-id sequence (so no two writes
/// mint the same chunk) and the session.
#[derive(Clone)]
struct Stager {
    fleet: Fleet,
    clock: ManualClock,
    topology: Arc<Topology>,
    scheme: EcScheme,
    upload: UploadId,
    next_chunk: Arc<AtomicU64>,
    next_attempt: Arc<AtomicU64>,
}

impl Stager {
    /// `UploadPart` of `bytes` as part `n` in chunks of `chunk_size`, erasure-coded in the
    /// stager's scheme, through #1027's composed verb (reserve, stage, commit) on `store`. It
    /// must commit; returns the part's digest.
    async fn upload(
        &self,
        store: &RedbMetadataStore,
        n: u32,
        bytes: &[u8],
        chunk_size: usize,
    ) -> Digest {
        let attempt = self.next_attempt.fetch_add(1, Ordering::SeqCst) + 1;
        let attempt =
            AttemptId::new(format!("{:032x}", 0xa77e_0000_u128 + u128::from(attempt))).unwrap();
        let request = StageRequest {
            upload_id: &self.upload,
            part_number: part(n),
            attempt_id: &attempt,
            max_inflight_parts: MAX_INFLIGHT_PARTS,
            lease_ttl_millis: TTL,
            chunk_size,
            scheme: self.scheme,
            topology: &self.topology,
            write_window_millis: W,
            max_part_chunks: MAX_PART_CHUNKS,
            body_idle_millis: IDLE,
        };
        let mut runtime = Runtime {
            clock: self.clock.clone(),
            next_chunk: Arc::clone(&self.next_chunk),
        };
        let outcome =
            upload_part(store, &self.fleet, &mut runtime, &request, stream_of(bytes)).await;
        match outcome {
            Ok(UploadPartOutcome::Committed {
                part_number,
                digest,
            }) => {
                assert_eq!(part_number, part(n));
                assert_eq!(digest, sha256(bytes), "part {n}'s digest is its body's");
                digest
            }
            other => panic!("expected part {n} committed, got {other:?}"),
        }
    }

    /// An ordinary `PutObject` of `bytes` at `name`, through the single-PUT write path
    /// (`write.rs`: plan, place, intent, fragments, commit, release), stamped `at`: a create under
    /// `fresh` when the name is free, else an overwrite of the inode its dirent names. Returns
    /// the inode, the version it committed and that version's chunk list.
    async fn put_object(
        &self,
        store: &RedbMetadataStore,
        name: &str,
        fresh: InodeId,
        bytes: &[u8],
        at: u64,
    ) -> (InodeId, u64, Vec<ChunkRef>) {
        let next = Arc::clone(&self.next_chunk);
        let mut plan = write::plan_write(bytes, CHUNK, RS42, || {
            ChunkId::from(next.fetch_add(1, Ordering::SeqCst) + 1)
        })
        .unwrap();
        plan.place(&self.topology).unwrap();
        plan.object_meta = ObjectMeta {
            etag: Some(sha256(bytes).to_hex()),
            content_type: None,
            modified: Some(at),
        };
        write::intent(store, &plan, at + TTL).await.unwrap();
        write::write_fragments(&self.fleet, &plan).await.unwrap();
        let dirent = store.get(&metadata::dirent_key(ROOT, name)).await.unwrap();
        let (id, outcome) = match dirent {
            None => (
                fresh,
                write::commit_create(store, None, ROOT, name, fresh, &plan, at)
                    .await
                    .unwrap(),
            ),
            Some(dirent) => {
                let DirentRecord { inode: id } = metadata::decode(&dirent).unwrap();
                let prior = inode_at(store, id).await.expect("the bound inode");
                let outcome = write::commit_overwrite(store, None, id, &prior, &plan, at)
                    .await
                    .unwrap();
                (id, outcome)
            }
        };
        assert_eq!(outcome, CommitOutcome::Committed, "the PutObject lands");
        write::release(store, &plan).await.unwrap();
        let record = inode_at(store, id).await.expect("the published inode");
        (id, record.version, plan.chunk_refs())
    }
}

/// The inode record `id`, if present.
async fn inode_at(store: &impl MetadataStore, id: InodeId) -> Option<InodeRecord> {
    let bytes = store.get(&metadata::inode_key(id)).await.unwrap();
    bytes.map(|bytes| metadata::decode(&bytes).expect("a valid inode"))
}

/// Another client's `UploadPart` of part `n`, landing just before a commit of the Complete.
struct ReUpload {
    stager: Stager,
    n: u32,
    bytes: Vec<u8>,
    chunk_size: usize,
}

#[async_trait]
impl Interference for ReUpload {
    async fn run(&self, store: &RedbMetadataStore) {
        self.stager
            .upload(store, self.n, &self.bytes, self.chunk_size)
            .await;
    }
}

/// Another client's ordinary `PutObject` overwrite of `name`, landing just before a commit of the
/// Complete. It keeps what it published, so a leg can name the generation it superseded.
struct Overwrite {
    stager: Stager,
    name: String,
    bytes: Vec<u8>,
    at: u64,
    landed: Mutex<Vec<(u64, Vec<ChunkRef>)>>,
}

#[async_trait]
impl Interference for Overwrite {
    async fn run(&self, store: &RedbMetadataStore) {
        let (_, version, chunks) = self
            .stager
            .put_object(store, &self.name, PUT_INODE, &self.bytes, self.at)
            .await;
        self.landed.lock().unwrap().push((version, chunks));
    }
}

/// One session made by Create, with a stager for it and nothing staged yet.
struct Rig {
    up: Upload,
    stager: Stager,
}

async fn rig() -> Rig {
    rig_with(None).await
}

/// [`rig`], with the session created declaring `content_type`.
async fn rig_with(content_type: Option<&str>) -> Rig {
    let up = upload_with(&[], content_type).await;
    let clock = ManualClock::new(CREATED_AT);
    let stager = Stager {
        fleet: Fleet::new(&clock),
        clock,
        topology: Arc::new(topology()),
        scheme: RS42,
        upload: up.id.clone(),
        next_chunk: Arc::new(AtomicU64::new(0)),
        next_attempt: Arc::new(AtomicU64::new(0)),
    };
    Rig { up, stager }
}

impl Rig {
    /// `UploadPart` of part `n` in [`CHUNK`]-byte chunks, outside the wrapper. Returns its digest.
    async fn stage(&self, n: u32, bytes: &[u8]) -> Digest {
        self.stager
            .upload(&self.up.store.inner, n, bytes, CHUNK)
            .await
    }

    /// The verb, through the wrapper.
    async fn complete(&self, parts: &NamedParts) -> Result<CompleteOutcome, CompleteError> {
        complete_upload(
            &self.up.store,
            &self.up.id,
            &self.up.request(parts),
            &PUBLISH,
            || COMPLETED_AT,
        )
        .await
    }

    /// An ordinary `PutObject` at the session's own target, outside the wrapper.
    async fn put_target(&self, bytes: &[u8], at: u64) -> (InodeId, u64, Vec<ChunkRef>) {
        self.stager
            .put_object(&self.up.store.inner, &self.up.object, PUT_INODE, bytes, at)
            .await
    }

    /// A step that re-uploads part `n` as `bytes` in `chunk_size`-byte chunks, then does `then`.
    fn re_upload(&self, n: u32, bytes: &[u8], chunk_size: usize, then: OnCommit) -> OnCommit {
        let interference = ReUpload {
            stager: self.stager.clone(),
            n,
            bytes: bytes.to_vec(),
            chunk_size,
        };
        OnCommit::Run(Interfere(Arc::new(interference)), Box::new(then))
    }

    /// An overwrite of the session's target as `bytes`, for a [`Self::run`] step.
    fn overwrite(&self, bytes: &[u8], at: u64) -> Arc<Overwrite> {
        Arc::new(Overwrite {
            stager: self.stager.clone(),
            name: self.up.object.clone(),
            bytes: bytes.to_vec(),
            at,
            landed: Mutex::new(Vec::new()),
        })
    }

    /// The inode the session's target name is bound to, if any.
    async fn target(&self) -> Option<InodeId> {
        let key = metadata::dirent_key(ROOT, &self.up.object);
        let dirent = self.up.store.inner.get(&key).await.unwrap()?;
        let DirentRecord { inode } = metadata::decode(&dirent).unwrap();
        Some(inode)
    }

    /// What `read_object` returns for `inode`, which must be a committed object.
    async fn read(&self, inode: InodeId) -> Vec<u8> {
        read_object(&self.up.store.inner, &self.stager.fleet, inode)
            .await
            .expect("the read ran")
            .expect("a committed object")
    }

    /// Every `retire:` obligation under `prefix`, each decoded against its own key: one that does
    /// not decode fails the leg.
    async fn obligations(&self, prefix: &[u8]) -> Vec<(RetireMode, RetireToken, RetirePayload)> {
        let mut found = Vec::new();
        for (key, value) in self.up.store.inner.scan(prefix).await.unwrap() {
            let decoded = decode_retire_obligation(&key, &value);
            found.push(decoded.unwrap_or_else(|torn| {
                panic!("{} does not decode: {torn}", String::from_utf8_lossy(&key))
            }));
        }
        found
    }

    /// The chunk ids part `n`'s `part:` record names, which must exist.
    async fn part_chunks(&self, n: u32) -> BTreeSet<ChunkId> {
        let key = part_key(&self.up.id, part(n));
        let value = self.up.store.inner.get(&key).await.unwrap();
        let record = decode_part_record(&value.expect("the part record")).unwrap();
        record.chunks().iter().map(|chunk| chunk.id).collect()
    }

    /// **C-1, whole-store**: every chunk a fragment of which the fleet stores is named by a
    /// published root (flat, or through its `seg:` records), a `part:` record, an owned `sidx:`
    /// entry or a `retire:bytes:` obligation's chunk list (an ordinary overwrite's superseded
    /// chunks carry `orphan:` marks instead, so `superseded` names them).
    async fn assert_every_fragment_named(&self, superseded: &BTreeSet<ChunkId>) {
        let inner = &self.up.store.inner;
        let mut named = superseded.clone();
        for (key, value) in inner.scan(b"inode:").await.unwrap() {
            let record: InodeRecord = metadata::decode(&value).unwrap();
            let resolved = metadata::resolve_chunk_map(inner, &key, &record)
                .await
                .unwrap()
                .expect("a live root");
            named.extend(resolved.chunks.iter().map(|chunk| chunk.id));
        }
        for (_, value) in inner.scan(wyrd_core::multipart::PART_PREFIX).await.unwrap() {
            let record = decode_part_record(&value).unwrap();
            named.extend(record.chunks().iter().map(|chunk| chunk.id));
        }
        for (key, _) in inner.scan(wyrd_core::multipart::SIDX_PREFIX).await.unwrap() {
            named.insert(wyrd_core::multipart::parse_sidx_key(&key).unwrap().2);
        }
        for (_, _, payload) in self.obligations(RETIRE_BYTES_PREFIX).await {
            named.extend(payload.chunks().iter().map(|chunk| chunk.id));
            if let Some(RetiredMap::Flat(chunks)) = payload.generation().map(|g| g.map()) {
                named.extend(chunks.iter().map(|chunk| chunk.id));
            }
        }
        let unnamed: Vec<_> = self
            .stager
            .fleet
            .chunks()
            .difference(&named)
            .copied()
            .collect();
        assert!(
            unnamed.is_empty(),
            "stored chunks nothing names: {unnamed:?}"
        );
    }

    /// **C-1 for `seg:` records** (`0016:662-664`): every `seg:` record in the store belongs to a
    /// group that a published root names, that a `retire:records:` obligation owes, or that a
    /// `retire:bytes:` obligation owes as a superseded segmented generation. Every obligation
    /// decodes against its own key.
    async fn assert_every_segment_named(&self) {
        let inner = &self.up.store.inner;
        let mut named = HashSet::new();
        for (_, value) in inner.scan(b"inode:").await.unwrap() {
            let record: InodeRecord = metadata::decode(&value).unwrap();
            if let ChunkMap::Segmented(map) = &record.chunk_map {
                named.insert(map.group().clone());
            }
        }
        for (_, _, payload) in self.obligations(b"retire:").await {
            named.extend(payload.segments().cloned());
            if let Some(RetiredMap::Segmented(group)) = payload.generation().map(|g| g.map()) {
                named.insert(group.clone());
            }
        }
        for (key, _) in inner.scan(metadata::SEG_PREFIX).await.unwrap() {
            let (nonce, epoch, _) = metadata::parse_seg_key(&key).unwrap();
            assert!(
                named.contains(&SegmentGroup::from_nonce(nonce, epoch)),
                "{} is named by no root and no obligation",
                String::from_utf8_lossy(&key)
            );
        }
    }

    /// The chunk list the records of `parts` give, in that order: the object a Complete naming
    /// them publishes.
    async fn object_chunks(&self, parts: &[u32]) -> Vec<ChunkRef> {
        let mut chunks = Vec::new();
        for &n in parts {
            let key = part_key(&self.up.id, part(n));
            let value = self.up.store.inner.get(&key).await.unwrap();
            let record = decode_part_record(&value.expect("the part record")).unwrap();
            chunks.extend_from_slice(record.chunks());
        }
        chunks
    }

    /// The `seg:` records of `group` in the store.
    async fn segments_of(&self, group: &SegmentGroup) -> usize {
        let prefix = metadata::seg_range_prefix(group);
        self.up.store.inner.scan(&prefix).await.unwrap().len()
    }
}

/// `outcome` as the fence phase's, for the assertions above that read one.
fn as_fence(
    outcome: Result<CompleteOutcome, CompleteError>,
) -> Result<FenceOutcome, CompleteError> {
    outcome.map(FenceOutcome::Answered)
}

/// The publication a request answered `Published` with.
fn published(outcome: Result<CompleteOutcome, CompleteError>) -> Publication {
    match outcome {
        Ok(CompleteOutcome::Published(publication)) => publication,
        other => panic!("expected Published, got {other:?}"),
    }
}

/// The named list over `parts`, each with its staged digest.
fn list_of(parts: &[(u32, Digest)]) -> NamedParts {
    NamedParts::new(parts.iter().map(|&(n, d)| (part(n), d)).collect()).unwrap()
}

/// The set of part numbers `numbers`.
fn set_of(numbers: &[u32]) -> PartScope {
    PartScope::Set(PartNumberSet::from_numbers(numbers.iter().map(|&n| part(n))).unwrap())
}

/// The session token at the fence epoch `epoch`.
fn session_token(id: &UploadId, epoch: u64) -> RetireToken {
    RetireToken::Session {
        upload_id: id.clone(),
        epoch,
        part: None,
    }
}

/// `batch`'s exact-value precondition at `key`, if it has one.
fn required(batch: &WriteBatch, key: &[u8]) -> Option<Bytes> {
    batch
        .preconditions
        .iter()
        .find(|p| p.key == key)
        .and_then(|p| p.expected.clone())
}

/// The version a flip `batch` puts at inode `id`.
fn flip_version(batch: &WriteBatch, id: InodeId) -> u64 {
    let key = metadata::inode_key(id);
    let (_, value) = batch
        .puts
        .iter()
        .find(|(k, _)| *k == key)
        .expect("the flip puts the root");
    metadata::decode::<InodeRecord>(value).unwrap().version
}

/// `flip` is a root flip of the fence `fence` put: it requires the fence's bytes and the bucket
/// marker validated behind it, puts the session at `Completed`, and installs every obligation it
/// puts under `require_absent`.
fn assert_flip(flip: &WriteBatch, up: &Upload, fence: &Bytes) {
    assert_eq!(
        required(flip, &mpu_key(&up.id)).as_ref(),
        Some(fence),
        "the fence pin"
    );
    assert_eq!(
        required(flip, &metadata::bucket_key(BUCKET)).as_deref(),
        Some(MARKER),
        "the bucket marker pin"
    );
    let (_, session) = flip
        .puts
        .iter()
        .find(|(k, _)| *k == mpu_key(&up.id))
        .expect("the flip moves the session");
    let session = decode_session_record(session).unwrap();
    assert!(matches!(session.state(), SessionState::Completed { .. }));
    for (key, _) in flip.puts.iter().filter(|(k, _)| k.starts_with(b"retire:")) {
        assert!(
            flip.preconditions
                .iter()
                .any(|p| p.key == *key && p.expected.is_none()),
            "{} is installed under require_absent",
            String::from_utf8_lossy(key)
        );
    }
}

/// `up`'s session is `Open@2` with no attempt spent — the fence at `Completing@1` released by
/// `release`, the last batch, which required the fence's bytes — and no name is bound.
async fn assert_released_with_nothing_published(
    rig: &Rig,
    fence: &WriteBatch,
    release: &WriteBatch,
) {
    assert_released(rig, fence, release).await;
    assert_eq!(rig.target().await, None, "no dirent for the key");
}

/// `up`'s session is `Open@2` with no attempt spent — the fence at `Completing@1` released by
/// `release`, which required the fence's bytes — and the flip published nothing: no inode under
/// [`FRESH_INODE`] and no flip obligation.
async fn assert_released(rig: &Rig, fence: &WriteBatch, release: &WriteBatch) {
    let up = &rig.up;
    let (_, fenced) = session_cas(fence, &up.id);
    let (required, put) = session_cas(release, &up.id);
    assert_eq!(
        required, fenced,
        "the release requires the fence's own bytes"
    );
    let expected = session_bytes(&up.open, 2, 0, OPEN);
    assert_eq!(put, expected, "Open@E+2, the attempt given back");
    assert_eq!(up.session().await.0, expected, "the release landed");
    assert_eq!(
        inode_at(&up.store.inner, FRESH_INODE).await,
        None,
        "no inode"
    );
    assert!(
        rig.obligations(RETIRE_RECORDS_PREFIX).await.is_empty(),
        "no flip obligation"
    );
}

/// Three parts of several chunks each: part 1 is 100 bytes, a non-final part whose length is not
/// a whole multiple of [`CHUNK`].
fn three_bodies() -> [(u32, Vec<u8>); 3] {
    [(1, body(100, 1)), (2, body(128, 2)), (3, body(70, 3))]
}

/// Stage `bodies` in the order given; returns each part's digest by part number.
async fn stage_all(rig: &Rig, bodies: &[(u32, Vec<u8>)]) -> BTreeMap<u32, Digest> {
    let mut digests = BTreeMap::new();
    for (n, bytes) in bodies {
        digests.insert(*n, rig.stage(*n, bytes).await);
    }
    digests
}

// ───────────────────────── (A) publish and read back ─────────────────────────

/// **(A)** Parts staged out of order — 3, 1, 2 — with part 1 a non-final part of 100 bytes in
/// 64-byte chunks. A Complete naming all three answers `Published` in two commits, the fence and
/// the flip, and:
///
/// * `read_object` returns the three bodies concatenated in part order, byte for byte;
/// * the root is a flat map of every part's chunks, in part order, at version 1 under the fresh
///   inode, stamped with the publication time and the session's content type, and the dirent
///   names it;
/// * the inode's ETag and the session's `Completion.etag` are both `multipart_etag` over the
///   named `(part, digest)` list, and the session is `Completed@2` with that list's
///   `complete_fingerprint`, the publication stamp, and the fence's attempt still spent.
///
/// An identical retry then answers `AlreadyCompleted` with that same publication, sending nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parts_staged_out_of_order_publish_one_flat_object_that_reads_back() {
    within(async {
        let rig = rig_with(Some(CONTENT_TYPE)).await;
        let bodies = three_bodies();
        assert_ne!(
            bodies[0].1.len() % CHUNK,
            0,
            "a non-final part off the chunk size"
        );
        let out_of_order = [bodies[2].clone(), bodies[0].clone(), bodies[1].clone()];
        let digests = stage_all(&rig, &out_of_order).await;
        let list = list_of(&[(1, digests[&1]), (2, digests[&2]), (3, digests[&3])]);
        let (_, before) = rig.up.session().await;

        let publication = published(rig.complete(&list).await);

        let commits = rig.up.store.take_commits();
        assert_eq!(commits.len(), 2, "the fence and the flip");
        let (_, fence) = session_cas(&commits[0], &rig.up.id);
        assert_flip(&commits[1], &rig.up, &fence);
        let etag = multipart_etag(list.as_slice()).unwrap();
        assert_eq!(
            publication,
            Publication {
                inode: FRESH_INODE,
                version: 1,
                etag,
                completed_at_millis: COMPLETED_AT,
            }
        );
        let concatenated: Vec<u8> = bodies.iter().flat_map(|(_, b)| b.clone()).collect();
        assert_eq!(rig.read(FRESH_INODE).await, concatenated, "byte for byte");
        assert_eq!(rig.target().await, Some(FRESH_INODE), "the dirent names it");

        let inode = inode_at(&rig.up.store.inner, FRESH_INODE).await.unwrap();
        let ChunkMap::Flat(chunks) = &inode.chunk_map else {
            panic!("expected a flat root, got {:?}", inode.chunk_map);
        };
        let mut in_part_order = Vec::new();
        for n in 1..=3 {
            let key = part_key(&rig.up.id, part(n));
            let record = rig.up.store.inner.get(&key).await.unwrap().unwrap();
            in_part_order.extend(decode_part_record(&record).unwrap().chunks().to_vec());
        }
        assert_eq!(chunks, &in_part_order, "every part's chunks, in part order");
        assert_eq!(inode.size, concatenated.len() as u64);
        assert_eq!(inode.version, 1);
        assert_eq!(inode.etag, Some(etag.to_string()), "the inode's ETag");
        assert_eq!(inode.modified, Some(COMPLETED_AT));
        assert_eq!(
            inode.content_type.as_deref(),
            Some(CONTENT_TYPE),
            "the session's content type"
        );

        let (_, after) = rig.up.session().await;
        let SessionState::Completed { completion, .. } = after.state() else {
            panic!("expected Completed, got {:?}", after.state());
        };
        assert_eq!(completion.etag, etag, "the session's ETag");
        assert_eq!(
            completion.complete_fingerprint,
            complete_fingerprint(list.as_slice()).unwrap()
        );
        assert_eq!((completion.inode, completion.version), (FRESH_INODE, 1));
        assert_eq!(completion.completed_at_millis, COMPLETED_AT);
        assert_eq!(after.epoch(), before.epoch() + 2, "Completed@E+2");
        assert_eq!(
            after.attempts(),
            before.attempts() + 1,
            "the fence's attempt stays spent"
        );
        rig.assert_every_fragment_named(&BTreeSet::new()).await;

        let again = rig.complete(&list).await;
        let Ok(CompleteOutcome::AlreadyCompleted(recorded)) = again else {
            panic!("expected AlreadyCompleted, got {again:?}");
        };
        assert_eq!(recorded, publication, "the recorded publication");
        assert!(
            rig.up.store.take_commits().is_empty(),
            "the retry sends nothing"
        );
    })
    .await;
}

// ─────────────────── (D2-tail) after D1 and D2, a valid list publishes ───────────────────

/// **(D2-tail)** On one session: `MAX_COMPLETE_ATTEMPTS` typos (D1), each refused with nothing
/// written; then `MAX_COMPLETE_ATTEMPTS` requests each valid when first read while another
/// client's `UploadPart` replaces part 2 just before the fence commits (D2), each fenced,
/// rejected and released. Then a valid list answers `Published`, not
/// `CompleteAttemptsExhausted`, and the object reads back with part 2's last body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d2_tail_after_typos_and_replaced_parts_a_valid_list_publishes() {
    within(async {
        let rig = rig().await;
        let mut bodies = three_bodies();
        let digests = stage_all(&rig, &bodies).await;
        let mut current = digests[&2];

        // D1.
        let typos = [
            list_of(&[(1, digests[&1]), (4, digests[&1])]),
            list_of(&[(1, digests[&1]), (2, digests[&1])]),
            list_of(&[(2, digests[&2]), (1, digests[&1])]),
        ];
        assert!(typos.len() >= MAX_COMPLETE_ATTEMPTS as usize);
        for typo in &typos {
            let refusal = refused(as_fence(rig.complete(typo).await));
            assert!(
                matches!(refusal, Refusal::InvalidPart { .. }),
                "{refusal:?}"
            );
            assert!(
                rig.up.store.take_commits().is_empty(),
                "a typo fences nothing"
            );
        }

        // D2.
        for k in 0..MAX_COMPLETE_ATTEMPTS {
            let list = list_of(&[(1, digests[&1]), (2, current), (3, digests[&3])]);
            let replacement = body(128, 0x40 + k as u8);
            rig.up.store.script(
                vec![rig.re_upload(2, &replacement, CHUNK, OnCommit::Pass)],
                None,
            );
            let (before_bytes, before) = rig.up.session().await;
            assert_eq!(
                refused(as_fence(rig.complete(&list).await)),
                part_2_replaced(),
                "replacement {k}"
            );
            assert_fenced_and_released(&rig.up, (&before_bytes, &before)).await;
            current = sha256(&replacement);
            bodies[1].1 = replacement;
        }

        let (_, before) = rig.up.session().await;
        assert_eq!(before.attempts(), 0, "no request spent the budget");
        let list = list_of(&[(1, digests[&1]), (2, current), (3, digests[&3])]);
        let publication = published(rig.complete(&list).await);
        let concatenated: Vec<u8> = bodies.iter().flat_map(|(_, b)| b.clone()).collect();
        assert_eq!(rig.read(publication.inode).await, concatenated);
        assert_eq!(rig.up.session().await.1.attempts(), 1);
    })
    .await;
}

// ─────────────────────────── (C) a subset Complete ───────────────────────────

/// **(C)** Stage parts 1, 2 and 3; a Complete naming 1 and 3 publishes parts 1 + 3 (`0016:1034`).
/// The flip installs exactly two obligations, each decoding against its key: `retire:records:`
/// naming **only** parts 1 and 3, and `retire:bytes:` naming part 2, its bytes and then its
/// records.
/// No chunk of part 1 or 3 is in any `retire:bytes:` obligation, and part 2's `part:` record is
/// still there for that obligation's drain to read (`0016:910-925`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_subset_complete_retires_the_published_records_and_the_unnamed_bytes() {
    within(async {
        let rig = rig().await;
        let bodies = three_bodies();
        let digests = stage_all(&rig, &bodies).await;
        let list = list_of(&[(1, digests[&1]), (3, digests[&3])]);

        let publication = published(rig.complete(&list).await);

        let expected: Vec<u8> = [&bodies[0].1, &bodies[2].1]
            .into_iter()
            .flatten()
            .copied()
            .collect();
        assert_eq!(rig.read(publication.inode).await, expected, "parts 1 + 3");
        let token = session_token(&rig.up.id, 1);

        let records = rig.obligations(RETIRE_RECORDS_PREFIX).await;
        assert_eq!(
            records.len(),
            1,
            "one retire:records: obligation: {records:?}"
        );
        let (mode, found, payload) = &records[0];
        assert_eq!((mode, found), (&RetireMode::Records, &token));
        assert_eq!(
            payload.parts(),
            Some(&set_of(&[1, 3])),
            "only the published parts"
        );
        assert!(!payload.session() && payload.chunks().is_empty());
        assert!(payload.generation().is_none() && payload.segments().is_none());

        let bytes = rig.obligations(RETIRE_BYTES_PREFIX).await;
        assert_eq!(bytes.len(), 1, "one retire:bytes: obligation: {bytes:?}");
        let (mode, found, payload) = &bytes[0];
        assert_eq!((mode, found), (&RetireMode::Bytes, &token));
        assert_eq!(payload.parts(), Some(&set_of(&[2])), "the unnamed part");
        assert!(!payload.session() && payload.generation().is_none());

        let published_chunks: BTreeSet<ChunkId> =
            [rig.part_chunks(1).await, rig.part_chunks(3).await]
                .into_iter()
                .flatten()
                .collect();
        for (_, token, payload) in &bytes {
            let mut owed: BTreeSet<ChunkId> = payload.chunks().iter().map(|c| c.id).collect();
            if let Some(RetiredMap::Flat(chunks)) = payload.generation().map(|g| g.map()) {
                owed.extend(chunks.iter().map(|c| c.id));
            }
            assert!(
                owed.is_disjoint(&published_chunks),
                "{token}: no published chunk is owed"
            );
        }
        assert!(
            !rig.part_chunks(2).await.is_empty(),
            "part 2's record is still there"
        );
        rig.assert_every_fragment_named(&BTreeSet::new()).await;
    })
    .await;
}

// ──────────────────── (F) the version comes from the re-read prior ────────────────────

/// **(F)** The target exists at version 1, from an ordinary `PutObject`. An ordinary overwrite
/// lands just before the first flip, taking it to version 2, so that flip loses. The retry
/// re-reads the prior and publishes version **3**, never 2 again (`0016:1025`), and installs a
/// `retire:bytes:g:` obligation naming generation 2 by its chunk list. The flip that lost
/// offered 2; the object reads back as the parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f_a_flip_that_loses_to_an_overwrite_publishes_the_next_version_and_retires_it() {
    within(async {
        let rig = rig().await;
        let (id, version, v1_chunks) = rig.put_target(&body(90, 0x71), 1_100).await;
        assert_eq!((id, version), (PUT_INODE, 1));
        let bodies = [(1, body(100, 1)), (2, body(80, 2))];
        let digests = stage_all(&rig, &bodies).await;
        let interloper = rig.overwrite(&body(150, 0x72), 1_200);
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::Run(Interfere(interloper.clone()), Box::new(OnCommit::Pass)),
            ],
            None,
        );
        let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

        let publication = published(rig.complete(&list).await);

        assert_eq!((publication.inode, publication.version), (PUT_INODE, 3));
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            3,
            "the fence, the flip that lost, the flip that won"
        );
        assert_eq!(
            flip_version(&commits[1], PUT_INODE),
            2,
            "offered against version 1"
        );
        assert_eq!(
            flip_version(&commits[2], PUT_INODE),
            3,
            "recomputed from version 2"
        );
        let landed = interloper.landed.lock().unwrap().clone();
        let [(2, v2_chunks)] = landed.as_slice() else {
            panic!("expected one overwrite to version 2, got {landed:?}");
        };
        let inode = inode_at(&rig.up.store.inner, PUT_INODE).await.unwrap();
        assert_eq!(inode.version, 3);
        assert_eq!(
            inode.etag,
            Some(multipart_etag(list.as_slice()).unwrap().to_string())
        );
        let (_, after) = rig.up.session().await;
        let SessionState::Completed { completion, .. } = after.state() else {
            panic!("expected Completed, got {:?}", after.state());
        };
        assert_eq!((completion.inode, completion.version), (PUT_INODE, 3));
        let concatenated: Vec<u8> = bodies.iter().flat_map(|(_, b)| b.clone()).collect();
        assert_eq!(rig.read(PUT_INODE).await, concatenated);

        let generations: Vec<_> = rig
            .obligations(RETIRE_BYTES_PREFIX)
            .await
            .into_iter()
            .filter(|(_, token, _)| matches!(token, RetireToken::Generation { .. }))
            .collect();
        assert_eq!(generations.len(), 1, "{generations:?}");
        let (_, token, payload) = &generations[0];
        assert_eq!(
            token,
            &RetireToken::Generation {
                inode: PUT_INODE,
                version: 2
            }
        );
        let owed = payload.generation().expect("a generation");
        assert_eq!(
            owed.map(),
            &RetiredMap::Flat(v2_chunks.clone()),
            "generation 2's chunks"
        );
        // Generation 1 was superseded by the ordinary overwrite, which marked its fragments.
        let superseded: BTreeSet<ChunkId> = v1_chunks.iter().map(|c| c.id).collect();
        rig.assert_every_fragment_named(&superseded).await;
    })
    .await;
}

/// **(F, exhausted)** Every flip loses, each to an ordinary overwrite that lands just before it:
/// [`STATED_PUBLISH_ROUNDS`] flips, each offering the version after the one just read, then the
/// release. The request answers `OperationAborted`, the session is `Open@2` with the attempt
/// given back, and nothing it named is published. The session stays usable: a later request
/// with no interference publishes the next version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f_when_every_flip_loses_the_fence_is_released_and_the_session_stays_usable() {
    within(async {
        let rig = rig().await;
        rig.put_target(&body(90, 0x71), 1_100).await;
        let digests = stage_all(&rig, &[(1, body(100, 1)), (2, body(80, 2))]).await;
        let mut plan = vec![OnCommit::Pass];
        for k in 0..STATED_PUBLISH_ROUNDS {
            let interloper = rig.overwrite(&body(150, 0x72 + k as u8), 1_200 + u64::from(k));
            plan.push(OnCommit::Run(
                Interfere(interloper),
                Box::new(OnCommit::Pass),
            ));
        }
        rig.up.store.script(plan, None);
        let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

        let refusal = refused(as_fence(rig.complete(&list).await));

        assert_eq!(refusal, Refusal::OperationAborted);
        let commits = rig.up.store.take_commits();
        let flips = STATED_PUBLISH_ROUNDS as usize;
        assert_eq!(
            commits.len(),
            1 + flips + 1,
            "the fence, the flips, the release"
        );
        for (k, flip) in commits[1..=flips].iter().enumerate() {
            assert_eq!(
                flip_version(flip, PUT_INODE),
                k as u64 + 2,
                "flip {k} recomputed from the prior it read"
            );
        }
        let (_, fenced) = session_cas(&commits[0], &rig.up.id);
        let (required, put) = session_cas(&commits[flips + 1], &rig.up.id);
        assert_eq!(
            required, fenced,
            "the release requires the fence's own bytes"
        );
        let open = session_bytes(&rig.up.open, 2, 0, OPEN);
        assert_eq!(put, open, "Open@E+2, the attempt given back");
        assert_eq!(rig.up.session().await.0, open);
        let inode = inode_at(&rig.up.store.inner, PUT_INODE).await.unwrap();
        assert_eq!(
            inode.version,
            1 + u64::from(STATED_PUBLISH_ROUNDS),
            "the last overwrite's"
        );
        assert_ne!(
            inode.etag,
            Some(multipart_etag(list.as_slice()).unwrap().to_string())
        );
        assert!(
            rig.obligations(RETIRE_RECORDS_PREFIX).await.is_empty(),
            "no flip obligation"
        );

        let publication = published(rig.complete(&list).await);
        assert_eq!(
            (publication.inode, publication.version),
            (PUT_INODE, 2 + u64::from(STATED_PUBLISH_ROUNDS))
        );
    })
    .await;
}

// ───────────────────────── (F2) an empty prior owes nothing ─────────────────────────

/// **(F2)** The target exists as a zero-byte object, from an ordinary `PutObject` of an empty
/// body (an empty chunk map, `write.rs:166-168`, `:277-281`). A Complete over it answers
/// `Published` at version 2 and installs **no** generation obligation for that prior: it names no
/// chunk, and an obligation naming none would not decode. Every obligation it installs decodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f2_superseding_a_zero_byte_prior_installs_no_obligation_for_it() {
    within(async {
        let rig = rig().await;
        let (id, version, chunks) = rig.put_target(&[], 1_100).await;
        assert_eq!((id, version), (PUT_INODE, 1));
        assert!(chunks.is_empty(), "a zero-byte object names no chunk");
        let prior = inode_at(&rig.up.store.inner, PUT_INODE).await.unwrap();
        assert_eq!(prior.chunk_map, ChunkMap::Flat(Vec::new()));
        let bodies = [(1, body(100, 1)), (2, body(80, 2))];
        let digests = stage_all(&rig, &bodies).await;
        let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

        let publication = published(rig.complete(&list).await);

        assert_eq!((publication.inode, publication.version), (PUT_INODE, 2));
        let concatenated: Vec<u8> = bodies.iter().flat_map(|(_, b)| b.clone()).collect();
        assert_eq!(rig.read(PUT_INODE).await, concatenated);
        let bytes = rig.obligations(RETIRE_BYTES_PREFIX).await;
        assert!(
            bytes.is_empty(),
            "no generation, and no part left unnamed: {bytes:?}"
        );
        let records = rig.obligations(RETIRE_RECORDS_PREFIX).await;
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].2.parts(), Some(&set_of(&[1, 2])));
        // Every `retire:` key in the store decodes, under either mode.
        assert_eq!(rig.obligations(b"retire:").await.len(), 1);
    })
    .await;
}

// ──────────────────────── (H2) the bucket removed just before the flip ────────────────────────

/// **(H2)** The bucket marker is deleted after the validation behind the fence, just before the
/// flip commits. The flip pins the marker's exact bytes (`create.rs:698-705`, `0016:663`), so it
/// loses, and the request answers `NoSuchBucket`: never `OperationAborted`, and never a second
/// flip. No dirent or inode exists for the key, and the session is `Open@2` with the attempt
/// given back. A bucket deleted and created again in that window, its marker present but no
/// longer the bytes validated, answers the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_a_bucket_removed_just_before_the_flip_answers_no_such_bucket() {
    within(async {
        let marker = metadata::bucket_key(BUCKET);
        let recreated = br#"{"name":"photos","created_at_millis":2}"#;
        for (label, write) in [
            ("removed", WriteBatch::new().delete(marker.clone())),
            (
                "recreated",
                WriteBatch::new().put(marker.clone(), &recreated[..]),
            ),
        ] {
            let rig = rig().await;
            let digests = stage_all(&rig, &[(1, body(100, 1)), (2, body(80, 2))]).await;
            rig.up.store.script(
                vec![OnCommit::Pass, OnCommit::write_first(write, OnCommit::Pass)],
                None,
            );
            let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

            assert_eq!(
                refused(as_fence(rig.complete(&list).await)),
                Refusal::NoSuchBucket,
                "{label}"
            );

            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                3,
                "{label}: the fence, one flip, the release"
            );
            let (_, fence) = session_cas(&commits[0], &rig.up.id);
            assert_flip(&commits[1], &rig.up, &fence);
            assert_released_with_nothing_published(&rig, &commits[0], &commits[2]).await;
        }
    })
    .await;
}

// ───────────────────── a flip that loses its fence to another writer ─────────────────────

/// **Another writer takes the fence before the flip.** Just before the flip commits, the session
/// moves off the fence: the reaper's rollback to `Open@2`, or a teardown fence to `Aborting@2`.
/// The flip loses, and the request is answered from what the session now is —
/// `OperationAborted`, and `NoSuchUpload` — with no release, since the fence is no longer this
/// Complete's to take down, and no other flip. Nothing is published, and the session is left as
/// it moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flip_that_loses_its_fence_to_another_writer_is_answered_from_the_new_state() {
    within(async {
        for (label, state, expected) in [
            ("rolled back", OPEN, Refusal::OperationAborted),
            ("torn down", ABORTING, Refusal::NoSuchUpload),
        ] {
            let rig = rig().await;
            let digests = stage_all(&rig, &[(1, body(100, 1))]).await;
            let moved = session_bytes(&rig.up.open, 2, 1, state);
            let write = WriteBatch::new().put(mpu_key(&rig.up.id), moved.clone());
            rig.up.store.script(
                vec![OnCommit::Pass, OnCommit::write_first(write, OnCommit::Pass)],
                None,
            );

            let outcome = rig.complete(&list_of(&[(1, digests[&1])])).await;

            assert_eq!(refused(as_fence(outcome)), expected, "{label}");
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "{label}: the fence and one flip, no release"
            );
            assert_eq!(rig.up.session().await.0, moved, "{label}: left as it moved");
            assert_eq!(rig.target().await, None, "{label}: nothing published");
            assert!(rig.obligations(RETIRE_RECORDS_PREFIX).await.is_empty());
        }
    })
    .await;
}

// ──────────────────── a damaged part or target behind the fence ────────────────────

/// The session's target name bound to [`PUT_INODE`], whose record is `inode`.
fn bound_to(inode: &InodeRecord) -> WriteBatch {
    WriteBatch::new()
        .put(
            metadata::dirent_key(ROOT, "photos/object-1"),
            metadata::encode(&DirentRecord { inode: PUT_INODE }),
        )
        .put(metadata::inode_key(PUT_INODE), metadata::encode(inode))
}

/// A target at the last version, which has no successor: no flip onto it can be built
/// ([`PublicationError::VersionOverflow`]).
fn bound_at_last_version() -> WriteBatch {
    bound_to(&InodeRecord {
        version: u64::MAX,
        state: metadata::InodeState::Committed,
        ..InodeRecord::default()
    })
}

/// A target of one chunk whose scheme has no data shard, its placement as long as that scheme asks:
/// no obligation naming it decodes ([`RecordError::ChunkSchemeUnsupported`]).
fn bound_to_unsupported_scheme() -> WriteBatch {
    let chunk = ChunkRef {
        id: 1,
        scheme: EcScheme::ReedSolomon { k: 0, m: 1 },
        len: 1,
        placement: vec![0],
    };
    bound_to(&InodeRecord {
        size: chunk.len,
        chunk_map: vec![chunk].into(),
        state: metadata::InodeState::Committed,
        ..InodeRecord::default()
    })
}

/// **A damaged part or target behind the fence stops, after one release.** In each case the list
/// is valid against the part set the fence froze, and a record publication reads next is not
/// what it must be:
///
/// * part 2's `part:` record deleted, or replaced by one whose summary is not the frozen one,
///   just before the fence commits ([`Stop::PartDisagrees`]): the pair is written in one batch,
///   so this is damage;
/// * the target's dirent names an inode that has no record ([`Stop::Target`]);
/// * the target's inode is at the last version, which has no successor ([`Stop::Publication`]);
/// * the target's inode names a chunk of a scheme the coder does not support, so no obligation
///   retiring it is a record the drain can read ([`Stop::Record`], that record's own fault).
///
/// No flip is sent. The fence is released (`Open@2`, the attempt given back) and the stopped error
/// says so, with that cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_part_or_target_behind_the_fence_stops_after_one_release() {
    within(async {
        // The part record.
        for label in ["deleted", "replaced"] {
            let rig = rig().await;
            let digests = stage_all(&rig, &[(1, body(100, 1)), (2, body(80, 2))]).await;
            let key = part_key(&rig.up.id, part(2));
            let damage = if label == "deleted" {
                WriteBatch::new().delete(key)
            } else {
                // A canonical part record, without the `psum:` summary that would pair with it.
                let planted = plant_part(&rig.up.id, 2, digests[&2]);
                assert_eq!(planted.puts[0].0, key);
                WriteBatch::new().put(key, planted.puts[0].1.clone())
            };
            rig.up
                .store
                .script(vec![OnCommit::write_first(damage, OnCommit::Pass)], None);
            let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

            let (_, stopped) = stopped_error(as_fence(rig.complete(&list).await), &rig.up.id);

            assert_eq!(stopped.fence, FenceState::Released { epoch: 1 }, "{label}");
            assert!(
                matches!(
                    stopped.cause,
                    Stop::PartDisagrees { part_number } if part_number == part(2)
                ),
                "{label}: {:?}",
                stopped.cause
            );
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "{label}: the fence and its release, no flip"
            );
            assert_released_with_nothing_published(&rig, &commits[0], &commits[1]).await;
        }

        // The target.
        let dangling = WriteBatch::new().put(
            metadata::dirent_key(ROOT, "photos/object-1"),
            metadata::encode(&DirentRecord { inode: 777 }),
        );
        type Says = fn(&Stop) -> bool;
        let cases: [(&str, WriteBatch, Says); 3] = [
            (
                "dangling",
                dangling,
                |cause| matches!(cause, Stop::Target(torn) if torn.to_string().contains("777")),
            ),
            ("at the last version", bound_at_last_version(), |cause| {
                matches!(
                    cause,
                    Stop::Publication(PublicationError::VersionOverflow { inode: PUT_INODE })
                )
            }),
            (
                "of an unsupported scheme",
                bound_to_unsupported_scheme(),
                |cause| {
                    let fault = RecordError::ChunkSchemeUnsupported {
                        chunk_id: 1,
                        k: 0,
                        m: 1,
                    };
                    matches!(cause, Stop::Record(found) if *found == fault)
                },
            ),
        ];
        for (label, plant, says) in cases {
            let rig = rig().await;
            assert_eq!(rig.up.object, "photos/object-1");
            let digests = stage_all(&rig, &[(1, body(100, 1))]).await;
            let planted = rig.up.store.inner.commit(plant).await.unwrap();
            assert_eq!(planted, CommitOutcome::Committed);

            let outcome = rig.complete(&list_of(&[(1, digests[&1])])).await;

            let (_, stopped) = stopped_error(as_fence(outcome), &rig.up.id);
            assert_eq!(stopped.fence, FenceState::Released { epoch: 1 }, "{label}");
            assert!(says(&stopped.cause), "{label}: {:?}", stopped.cause);
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "{label}: the fence and its release, no flip"
            );
            assert_released(&rig, &commits[0], &commits[1]).await;
        }
    })
    .await;
}

// ─────────────────── a read that fails after a lost flip, or before one ───────────────────

/// **A read that fails after a lost flip is a fault behind the fence.** The flip answers
/// `Conflict` with nothing changed (the TiKV lock), and the read that would judge it fails: the
/// session, the bucket marker, or the target's dirent before the next flip. A part record that
/// cannot be read before any flip is the same. Each ends in the stopped error with that read's
/// fault as its cause, after one release that takes the fence down, and no other flip is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_after_a_lost_flip_releases_the_fence_and_stops() {
    within(async {
        let dirent = metadata::dirent_key(ROOT, "photos/object-1");
        let after_a_lost_flip = [
            ("the session", MPU_PREFIX.to_vec()),
            ("the bucket marker", metadata::bucket_key(BUCKET)),
            ("the target's dirent", dirent),
        ];
        for (label, prefix) in after_a_lost_flip {
            let rig = rig().await;
            let digests = stage_all(&rig, &[(1, body(100, 1))]).await;
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::arm(Arm::FailGets(prefix), OnCommit::ConflictUnmoved),
                ],
                None,
            );

            let outcome = rig.complete(&list_of(&[(1, digests[&1])])).await;

            let (_, stopped) = stopped_error(as_fence(outcome), &rig.up.id);
            assert_eq!(stopped.fence, FenceState::Released { epoch: 1 }, "{label}");
            assert_read_fault(&stopped.cause);
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                3,
                "{label}: the fence, one flip, the release"
            );
            assert_released_with_nothing_published(&rig, &commits[0], &commits[2]).await;
        }

        let rig = rig().await;
        let digests = stage_all(&rig, &[(1, body(100, 1))]).await;
        let parts = part_range(&rig.up.id);
        rig.up
            .store
            .script(vec![fence_then(Arm::FailGets(parts))], None);
        let outcome = rig.complete(&list_of(&[(1, digests[&1])])).await;
        let (_, stopped) = stopped_error(as_fence(outcome), &rig.up.id);
        assert_eq!(stopped.fence, FenceState::Released { epoch: 1 });
        assert_read_fault(&stopped.cause);
        let commits = rig.up.store.take_commits();
        assert_eq!(commits.len(), 2, "the fence and its release, no flip");
        assert_released_with_nothing_published(&rig, &commits[0], &commits[1]).await;
    })
    .await;
}

// ──────────────────────── (J) a flip the store refuses for good ────────────────────────

/// **(J)** The store answers the flip with a definite error that is neither `Conflict` nor an
/// unknown outcome. The request sends no other flip and releases the fence (`Open@2`, the attempt
/// given back), then returns the stopped error with that store error as its cause, saying the
/// fence was taken down. No dirent or inode exists. When that release fails too, the stopped
/// error says the fence still stands, with the flip's error still its cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn j_a_flip_the_store_refuses_for_good_releases_the_fence_and_stops() {
    within(async {
        let rig = rig().await;
        let digests = stage_all(&rig, &[(1, body(100, 1)), (2, body(80, 2))]).await;
        rig.up.store.script(
            vec![OnCommit::Pass, OnCommit::Fail { transient: true }],
            None,
        );
        let list = list_of(&[(1, digests[&1]), (2, digests[&2])]);

        let outcome = rig.complete(&list).await;

        assert_eq!(
            outcome.as_ref().err().map(|err| classify(err)),
            Some(ErrorClass::Transient),
            "the store error's own class"
        );
        let (text, stopped) = stopped_error(as_fence(outcome), &rig.up.id);
        assert_eq!(stopped.fence, FenceState::Released { epoch: 1 });
        assert!(
            matches!(&stopped.cause, Stop::Store(fault) if fault.is::<TransientFault>()),
            "{:?}",
            stopped.cause
        );
        assert!(text.contains("was taken down"), "{text}");
        let commits = rig.up.store.take_commits();
        assert_eq!(commits.len(), 3, "the fence, one flip, the release");
        assert_released_with_nothing_published(&rig, &commits[0], &commits[2]).await;

        // The release fails for good as well: the fence stands.
        let rig = self::rig().await;
        let digests = stage_all(&rig, &[(1, body(100, 1))]).await;
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::Fail { transient: true },
                OnCommit::Fail { transient: false },
            ],
            None,
        );
        let list = list_of(&[(1, digests[&1])]);
        let (_, stopped) = stopped_error(as_fence(rig.complete(&list).await), &rig.up.id);
        assert_eq!(stopped.fence, FenceState::Stands { epoch: 1 });
        assert!(
            matches!(&stopped.cause, Stop::Store(fault) if fault.is::<TransientFault>()),
            "the flip's error is the cause: {:?}",
            stopped.cause
        );
        let commits = rig.up.store.take_commits();
        assert_eq!(commits.len(), 3, "the fence, one flip, one release");
        assert_eq!(
            rig.up.session().await.0,
            session_cas(&commits[0], &rig.up.id).1
        );
        assert_eq!(rig.target().await, None);
    })
    .await;
}

// ─────────────────────── (F3) a segmented prior is retired by its group ───────────────────────

/// A segmented object at `name` under inode `id`, published by #653's committer: `count` chunk
/// refs, past one flat map, under a fence record of the test's own whose value is the segment
/// cursor. Its chunks are refs only; no leg reads them. Returns the group its root names.
async fn put_segmented(
    store: &RedbMetadataStore,
    name: &str,
    id: InodeId,
    count: u64,
) -> SegmentGroup {
    let fence_key = b"test-fence".to_vec();
    let cursor = |n: u32| Bytes::from(n.to_string());
    let seed = WriteBatch::new().put(fence_key.clone(), cursor(0));
    assert_eq!(store.commit(seed).await.unwrap(), CommitOutcome::Committed);
    let chunks: Vec<ChunkRef> = (0..count)
        .map(|i| ChunkRef {
            id: 70_000 + u128::from(i),
            scheme: EcScheme::None,
            len: 10,
            placement: vec![0],
        })
        .collect();
    let segments = staged_publication::planned_segments(&chunks).unwrap();
    assert!(segments > 0, "a segmented map");
    let group = SegmentGroup::new(format!("{:032x}", 0xfeed_u32), 1).unwrap();
    let step = |info: SegmentBatchInfo| {
        WriteBatch::new()
            .require(fence_key.clone(), cursor(info.first_index))
            .put(fence_key.clone(), cursor(info.written))
    };
    let flip = WriteBatch::new()
        .require(fence_key.clone(), cursor(segments))
        .put(fence_key.clone(), Bytes::from_static(b"done"));
    let publication = staged_publication::Publication {
        parent: ROOT,
        name,
        root: staged_publication::RootTarget::Fresh { id },
        group: group.clone(),
        chunks: &chunks,
        meta: &ObjectMeta::default(),
        fence_key: &fence_key,
        segment_contribution: &step,
        resume_from: 0,
        byte_budget: None,
        ops_budget: None,
        flip_contribution: flip,
    };
    let outcome = staged_publication::publish(store, &publication)
        .await
        .unwrap();
    assert_eq!(outcome, CommitOutcome::Committed);
    group
}

/// **(F3)** The target is a segmented object at version 1. A Complete over it publishes version 2
/// and retires the superseded generation by the segment group its root named
/// (`retire:bytes:g:<inode>:1`, `{generation: {segments}}`, `0016:2417`), never by a chunk list:
/// its chunks live in `seg:` records the drain resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f3_a_segmented_prior_is_retired_by_its_segment_group() {
    within(async {
        let rig = rig().await;
        let group = put_segmented(
            &rig.up.store.inner,
            &rig.up.object,
            PUT_INODE,
            STATED_FLAT_CHUNKS + 1,
        )
        .await;
        let prior = inode_at(&rig.up.store.inner, PUT_INODE).await.unwrap();
        assert!(prior.chunk_map.is_segmented());
        let bodies = [(1, body(100, 1))];
        let digests = stage_all(&rig, &bodies).await;

        let publication = published(rig.complete(&list_of(&[(1, digests[&1])])).await);

        assert_eq!((publication.inode, publication.version), (PUT_INODE, 2));
        assert_eq!(rig.read(PUT_INODE).await, bodies[0].1);
        let generations: Vec<_> = rig
            .obligations(RETIRE_BYTES_PREFIX)
            .await
            .into_iter()
            .filter(|(_, token, _)| matches!(token, RetireToken::Generation { .. }))
            .collect();
        assert_eq!(generations.len(), 1, "{generations:?}");
        let (_, token, payload) = &generations[0];
        assert_eq!(
            token,
            &RetireToken::Generation {
                inode: PUT_INODE,
                version: 1
            }
        );
        let owed = payload.generation().expect("a generation");
        assert_eq!(
            owed.map(),
            &RetiredMap::Segmented(group),
            "by its segment group"
        );
    })
    .await;
}

// ═════════════════════════════ #1009: segmented publication ═════════════════════════════

/// The wide fixture's erasure scheme: 32 fragments per chunk, one on each of its D servers.
const WIDE: EcScheme = EcScheme::ReedSolomon { k: 16, m: 16 };
/// The wide fixture's D servers, each its own failure domain.
const WIDE_SERVERS: u64 = 32;
/// Its first D-server id, so every id renders 20 digits, the widest a `u64` has.
const WIDE_SERVER_BASE: DServerId = u64::MAX - WIDE_SERVERS;
/// Where its chunk-id sequence starts, so every chunk id renders 19 digits.
const WIDE_CHUNK_BASE: u64 = 1_000_000_000_000_000_000;
/// Its parts.
const WIDE_PARTS: u32 = 3;
/// The chunks of each of its parts; the last part's body is 9 bytes short of that many whole
/// chunks.
const WIDE_PART_CHUNKS: usize = 55;
/// The segment batches every segmented publication of staged parts here sends: its `seg:` records
/// total far less than one batch's byte budget, and far fewer rows than its operation budget. (B)
/// checks it, so a leg that scripts the flip by its position fails there first if it ever changes.
/// The deep fixture sends [`DEEP_SEGMENT_BATCHES`].
const SEGMENT_BATCHES: usize = 1;
/// The fences one session may spend, written out rather than read from `MAX_COMPLETE_ATTEMPTS`,
/// so a change to the cap has to change this number too.
const STATED_COMPLETE_ATTEMPTS: u32 = 3;

/// A session made by Create, with a stager for the **wide fixture**: [`WIDE_SERVERS`] D servers
/// with 20-digit ids, parts erasure-coded [`WIDE`] with one fragment on each, and 19-digit chunk
/// ids. Every chunk ref then encodes far wider than the sizing scheme's widest
/// (`MAX_CHUNKREF_BYTES`), so the committer closes a segment by its bytes long before
/// [`MAX_SEG_CHUNKS`] refs.
async fn wide_rig() -> Rig {
    let up = upload_with(&[], None).await;
    let clock = ManualClock::new(CREATED_AT);
    let ids: Vec<DServerId> = (0..WIDE_SERVERS).map(|i| WIDE_SERVER_BASE + i).collect();
    let mut topology = Topology::default();
    for &id in &ids {
        topology.register(id, format!("w{id}"));
    }
    let stager = Stager {
        fleet: Fleet::serving(&clock, ids),
        clock,
        topology: Arc::new(topology),
        scheme: WIDE,
        upload: up.id.clone(),
        next_chunk: Arc::new(AtomicU64::new(WIDE_CHUNK_BASE)),
        next_attempt: Arc::new(AtomicU64::new(0)),
    };
    Rig { up, stager }
}

/// The wide fixture staged by `UploadPart`: its session, the parts' bodies, the list naming
/// them all, the object's chunk list and the segment count the committer plans for it.
struct Staged {
    rig: Rig,
    bodies: Vec<(u32, Vec<u8>)>,
    list: NamedParts,
    chunks: Vec<ChunkRef>,
    planned: u32,
}

/// [`WIDE_PARTS`] parts of the wide fixture, staged in order: past one flat map.
async fn staged_wide() -> Staged {
    let rig = wide_rig().await;
    let bodies: Vec<(u32, Vec<u8>)> = (1..=WIDE_PARTS)
        .map(|n| {
            let short = if n == WIDE_PARTS { 9 } else { 0 };
            (n, body(WIDE_PART_CHUNKS * CHUNK - short, n as u8))
        })
        .collect();
    let digests = stage_all(&rig, &bodies).await;
    let named: Vec<(u32, Digest)> = digests.iter().map(|(&n, &d)| (n, d)).collect();
    let numbers: Vec<u32> = digests.keys().copied().collect();
    let chunks = rig.object_chunks(&numbers).await;
    let planned = staged_publication::planned_segments(&chunks).unwrap();
    Staged {
        rig,
        bodies,
        list: list_of(&named),
        chunks,
        planned,
    }
}

impl Staged {
    /// The bodies concatenated in part order: the object.
    fn object(&self) -> Vec<u8> {
        self.bodies.iter().flat_map(|(_, b)| b.clone()).collect()
    }
}

/// The deep fixture's parts, each [`MAX_PART_CHUNKS`] chunks of [`CHUNK`] bytes with one fragment
/// apiece ([`EcScheme::None`]): refs that narrow fill a segment by its count,
/// [`MAX_SEG_CHUNKS`], long before its bytes, so the plan has one segment per part. That is more
/// segments than one batch's operation envelope holds (each row is a precondition and a put, and
/// `MAX_BATCH_OPS` is 500), in far fewer bytes than its byte envelope.
const DEEP_PARTS: u32 = 250;
/// The segment batches the deep fixture's segment phase is split into. The legs that use it
/// check it, so a change to the envelope fails there first.
const DEEP_SEGMENT_BATCHES: usize = 2;
/// Where the deep fixture's chunk ids start.
const DEEP_CHUNK_BASE: u64 = 1_000_000;

/// The **deep fixture**: a session made by Create with [`DEEP_PARTS`] parts **planted** as the
/// part commit writes them, as the fence-phase legs plant theirs, rather than staged: a segment
/// phase of [`DEEP_SEGMENT_BATCHES`] batches needs about 40,000 chunks, and staging that many by
/// `UploadPart` takes over half a minute per session, where planting them takes well under a
/// second. The Complete reads nothing a planted part lacks: its `part:` and `psum:` records. No
/// fragment is stored, so the object is not read back; the legs check instead that the root
/// resolves to the planted chunk list, and (B) reads a staged segmented object back.
async fn planted_deep() -> Deep {
    let rig = rig().await;
    let mut named = Vec::new();
    for n in 1..=DEEP_PARTS {
        let first = DEEP_CHUNK_BASE + u64::from(n - 1) * u64::from(MAX_PART_CHUNKS);
        let (plant, digest) = plant_deep_part(&rig.up.id, n, first);
        assert_eq!(
            rig.up.store.inner.commit(plant).await.unwrap(),
            CommitOutcome::Committed
        );
        named.push((n, digest));
    }
    let numbers: Vec<u32> = (1..=DEEP_PARTS).collect();
    let chunks = rig.object_chunks(&numbers).await;
    let planned = staged_publication::planned_segments(&chunks).unwrap();
    Deep {
        rig,
        list: list_of(&named),
        chunks,
        planned,
    }
}

/// The deep fixture: its session, the list naming every part, the object's chunk list and the
/// segment count the committer plans for it.
struct Deep {
    rig: Rig,
    list: NamedParts,
    chunks: Vec<ChunkRef>,
    planned: u32,
}

/// The blind batch that plants the deep fixture's part `n`: its `part:` record naming
/// [`MAX_PART_CHUNKS`] one-fragment chunks of [`CHUNK`] bytes with ids from `first` on, and its
/// `psum:` summary, together, as the part commit writes them (`0016:660`), each in the codec's
/// own canonical spelling (checked by decoding and re-encoding it). Returns the part's digest.
fn plant_deep_part(id: &UploadId, n: u32, first: u64) -> (WriteBatch, Digest) {
    let digest = sha256(&n.to_be_bytes());
    let chunks: Vec<String> = (0..u64::from(MAX_PART_CHUNKS))
        .map(|i| {
            let chunk = first + i;
            format!(
                "{{\"id\":{chunk},\"scheme\":\"None\",\"len\":{CHUNK},\"placement\":[{}]}}",
                chunk % SERVERS
            )
        })
        .collect();
    let len = u64::from(MAX_PART_CHUNKS) * CHUNK as u64;
    let record = format!(
        "{{\"chunks\":[{}],\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{COMMITTED_AT},\"session_epoch\":0}}",
        chunks.join(",")
    );
    let decoded = decode_part_record(record.as_bytes()).expect("a canonical part");
    assert_eq!(metadata::encode(&decoded), record.as_bytes());
    let summary = PartSummary {
        chunks: MAX_PART_CHUNKS,
        len,
        digest,
        committed_at_millis: COMMITTED_AT,
    };
    let psum = metadata::encode(&summary);
    assert_eq!(decode_part_summary(&psum).unwrap(), summary);
    let batch = WriteBatch::new()
        .put(part_key(id, part(n)), Bytes::from(record))
        .put(psum_key(id, part(n)), psum);
    (batch, digest)
}

/// The segment cursor `batch` leaves the session at: the `segments_written` of the `Completing`
/// record it puts at `mpu:<id>`.
fn cursor_left(batch: &WriteBatch, id: &UploadId) -> u32 {
    let session = put_at(batch, &mpu_key(id)).expect("the batch moves the session");
    let session = decode_session_record(&session).expect("a valid session");
    let SessionState::Completing {
        segments_written, ..
    } = session.state()
    else {
        panic!("expected a Completing session, got {session:?}");
    };
    *segments_written
}

/// The `seg:` records of `group` that `batch` puts, by index.
fn segments_put(batch: &WriteBatch, group: &SegmentGroup) -> Vec<u32> {
    let prefix = metadata::seg_range_prefix(group);
    batch
        .puts
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(k, _)| metadata::parse_seg_key(k).unwrap().2)
        .collect()
}

/// `a` and `b` are the same batch, precondition for precondition and write for write.
fn assert_same_batch(a: &WriteBatch, b: &WriteBatch, what: &str) {
    assert_eq!(
        a.preconditions, b.preconditions,
        "{what}: its preconditions"
    );
    assert_eq!(a.puts, b.puts, "{what}: its puts");
    assert_eq!(a.deletes, b.deletes, "{what}: its deletes");
}

/// The value `batch` puts at `key`, if it puts one.
fn put_at(batch: &WriteBatch, key: &[u8]) -> Option<Bytes> {
    batch
        .puts
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
}

/// `fence`'s bytes, a session at `Completing` with no segment written, with the segment cursor
/// at `cursor` and nothing else changed: the one field a segment batch moves (`0016:613-620`).
/// Checked canonical by decoding it and re-encoding it.
fn at_cursor(fence: &Bytes, cursor: u32) -> Bytes {
    let text = std::str::from_utf8(fence).unwrap();
    let unwritten = "\"segments_written\":0,";
    assert_eq!(
        text.matches(unwritten).count(),
        1,
        "a fence at cursor 0: {text}"
    );
    let moved = text.replace(unwritten, &format!("\"segments_written\":{cursor},"));
    let decoded = decode_session_record(moved.as_bytes()).expect("a canonical session");
    assert_eq!(metadata::encode(&decoded), moved.as_bytes());
    Bytes::from(moved)
}

/// The group `fence` writes its segments under: the session's nonce at the fence epoch.
fn group_of(fence: &Bytes) -> SegmentGroup {
    let fenced = decode_session_record(fence).unwrap();
    SegmentGroup::from_nonce(fenced.segment_nonce().clone(), fenced.epoch())
}

/// `release` takes the fence `fence` put down from the cursor `moved` holds (`0016:664`): it
/// requires `moved`, puts the session at `Open@E+2` with the fence's attempt still spent, and
/// installs `retire:records:s:<id>:<E+1>` under `require_absent`, owing `{seg: (nonce, E+1)}`
/// and nothing else, which decodes against its key. Nothing else is in the batch, and the store
/// holds what it put.
async fn assert_released_charged(rig: &Rig, fence: &Bytes, moved: &Bytes, release: &WriteBatch) {
    let up = &rig.up;
    let session_key = mpu_key(&up.id);
    let fenced = decode_session_record(fence).unwrap();
    let group = group_of(fence);
    let token = session_token(&up.id, group.epoch());
    let key = retire_key(RetireMode::Records, &token);
    assert_eq!(
        (
            release.preconditions.len(),
            release.puts.len(),
            release.deletes.len()
        ),
        (2, 2, 0),
        "the session and the obligation: {release:?}"
    );
    assert_eq!(
        required(release, &session_key).as_ref(),
        Some(moved),
        "the release requires the session at the cursor the segment batch left"
    );
    assert!(
        release
            .preconditions
            .iter()
            .any(|p| p.key == key && p.expected.is_none()),
        "the obligation is installed under require_absent"
    );
    let open = session_bytes(&up.open, fenced.epoch() + 1, fenced.attempts(), OPEN);
    assert_eq!(
        put_at(release, &session_key),
        Some(open.clone()),
        "Open@E+2, the fence's attempt still spent"
    );
    assert_eq!(up.session().await.0, open, "the release landed");
    let value = put_at(release, &key).expect("the release installs the obligation");
    let (mode, decoded, payload) = decode_retire_obligation(&key, &value).expect("it decodes");
    assert_eq!((mode, decoded), (RetireMode::Records, token));
    assert_eq!(payload.segments(), Some(&group), "the attempt's group");
    assert!(
        !payload.session()
            && payload.parts().is_none()
            && payload.chunks().is_empty()
            && payload.generation().is_none(),
        "it owes the segments alone: {payload:?}"
    );
    assert_eq!(
        up.store.inner.get(&key).await.unwrap(),
        Some(value),
        "installed"
    );
}

// ───────────────────── (B) past one flat map, a segmented root ─────────────────────

/// **(B) Segmented.** The wide fixture: three parts staged by `UploadPart`, past one flat map,
/// whose chunk refs are wide enough that the committer's plan has more segments than
/// `⌈chunks / MAX_SEG_CHUNKS⌉`. A Complete naming all three answers `Published` in three
/// commits, the fence, one segment batch and the flip, and:
///
/// * the segment batch requires the fence's own bytes and moves only the session's
///   `segments_written`, to the committer's count, writing that many `seg:` records; the flip
///   requires the session at that cursor. The count is the committer's, never re-derived from
///   the chunk count;
/// * the root is `ChunkMap::Segmented`, naming the group (the session's `segment_nonce`, 1): the
///   nonce Create minted, at the `Completing` epoch. It names the committer's count of segments,
///   every one durable, and no other `seg:` record is in the store;
/// * `read_object` returns the bodies concatenated, byte for byte, and the map resolves to every
///   part's chunks in part order;
/// * the session is `Completed@2` with the fence's attempt spent, and an identical retry answers
///   the recorded publication, sending nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_past_one_flat_map_publishes_a_segmented_root_that_reads_back() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let id = &rig.up.id;
        assert!(
            staged.chunks.len() as u64 > STATED_FLAT_CHUNKS,
            "past one flat map"
        );
        let by_count = (staged.chunks.len() as u32).div_ceil(MAX_SEG_CHUNKS);
        assert!(
            staged.planned > by_count,
            "wide refs close a segment early: {} segments, not {by_count}",
            staged.planned
        );
        let (_, before) = rig.up.session().await;

        let publication = published(rig.complete(&staged.list).await);

        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            2 + SEGMENT_BATCHES,
            "the fence, the segment batch, the flip"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let group = SegmentGroup::from_nonce(before.segment_nonce().clone(), 1);
        assert_eq!(group_of(&fence), group);
        let moved = at_cursor(&fence, staged.planned);
        let batch = &commits[1];
        assert_eq!(
            required(batch, &mpu_key(id)),
            Some(fence.clone()),
            "the segment batch requires the fence's own bytes"
        );
        assert_eq!(
            put_at(batch, &mpu_key(id)),
            Some(moved.clone()),
            "and moves only the cursor, to the committer's count"
        );
        let prefix = metadata::seg_range_prefix(&group);
        let written = batch
            .puts
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .count();
        assert_eq!(
            written, staged.planned as usize,
            "every segment, in one batch"
        );
        assert_flip(&commits[2], &rig.up, &moved);

        assert_eq!((publication.inode, publication.version), (FRESH_INODE, 1));
        assert_eq!(rig.target().await, Some(FRESH_INODE), "the dirent names it");
        let inode = inode_at(&rig.up.store.inner, FRESH_INODE).await.unwrap();
        let ChunkMap::Segmented(map) = &inode.chunk_map else {
            panic!("expected a segmented root, got {:?}", inode.chunk_map);
        };
        assert_eq!(
            map.group(),
            &group,
            "the session's nonce at the Completing epoch"
        );
        assert_eq!(map.segment_count(), staged.planned, "the committer's count");
        assert_eq!(
            rig.segments_of(&group).await,
            staged.planned as usize,
            "every segment durable"
        );
        let all = rig.up.store.inner.scan(metadata::SEG_PREFIX).await.unwrap();
        assert_eq!(all.len(), staged.planned as usize, "no other seg: record");
        assert_eq!(inode.size, staged.object().len() as u64);
        assert_eq!(
            rig.read(FRESH_INODE).await,
            staged.object(),
            "byte for byte"
        );
        let resolved = metadata::resolve_chunk_map(
            &rig.up.store.inner,
            &metadata::inode_key(FRESH_INODE),
            &inode,
        )
        .await
        .unwrap()
        .expect("a live root");
        assert_eq!(
            &*resolved.chunks,
            staged.chunks.as_slice(),
            "every part's chunks, in part order"
        );
        let etag = multipart_etag(staged.list.as_slice()).unwrap();
        assert_eq!(inode.etag, Some(etag.to_string()));

        let (_, after) = rig.up.session().await;
        assert!(matches!(after.state(), SessionState::Completed { .. }));
        assert_eq!(
            (after.epoch(), after.attempts()),
            (2, 1),
            "Completed@2, the fence's attempt spent"
        );
        rig.assert_every_segment_named().await;
        rig.assert_every_fragment_named(&BTreeSet::new()).await;

        let again = rig.complete(&staged.list).await;
        let Ok(CompleteOutcome::AlreadyCompleted(recorded)) = again else {
            panic!("expected AlreadyCompleted, got {again:?}");
        };
        assert_eq!(recorded, publication, "the recorded publication");
        assert!(
            rig.up.store.take_commits().is_empty(),
            "the retry sends nothing"
        );
    })
    .await;
}

/// **(B, at the boundary)** Parts staged in the narrow scheme: part 1 of exactly
/// [`STATED_FLAT_CHUNKS`] chunks, part 2 of one. Naming part 1 alone publishes one flat root of
/// its chunks, in the fence and the flip; naming both, one chunk more, publishes a segmented root
/// in the fence, one segment batch and the flip. Both read back byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_one_flat_map_stays_flat_and_one_chunk_more_is_segmented() {
    within(async {
        let flat = STATED_FLAT_CHUNKS as usize;
        let bodies = [(1, body(flat * CHUNK, 1)), (2, body(10, 2))];
        for named in [vec![1], vec![1, 2]] {
            let rig = rig().await;
            let digests = stage_all(&rig, &bodies).await;
            let pairs: Vec<(u32, Digest)> = named.iter().map(|n| (*n, digests[n])).collect();
            let chunks = rig.object_chunks(&named).await;

            let publication = published(rig.complete(&list_of(&pairs)).await);

            let commits = rig.up.store.take_commits();
            let inode = inode_at(&rig.up.store.inner, publication.inode)
                .await
                .unwrap();
            let object: Vec<u8> = bodies
                .iter()
                .filter(|(n, _)| named.contains(n))
                .flat_map(|(_, b)| b.clone())
                .collect();
            assert_eq!(rig.read(publication.inode).await, object, "{named:?}");
            if named.len() == 1 {
                assert_eq!(chunks.len(), flat);
                assert_eq!(commits.len(), 2, "the fence and the flip");
                assert_eq!(inode.chunk_map.as_flat(), Some(chunks.as_slice()));
            } else {
                assert_eq!(chunks.len(), flat + 1);
                assert_eq!(
                    commits.len(),
                    2 + SEGMENT_BATCHES,
                    "the fence, the segment batch, the flip"
                );
                assert!(inode.chunk_map.is_segmented(), "{:?}", inode.chunk_map);
                rig.assert_every_segment_named().await;
            }
        }
    })
    .await;
}

// ─────────────── (D3) a fence that wrote segments stays charged, up to the cap ───────────────

/// **(D3) A fence that wrote segments stays charged, and the cap stops the next one** (X58,
/// `0016:2577`). On a fresh session with the wide fixture staged, the wrapper lets every segment
/// batch land and answers every flip `Conflict` without applying it.
/// [`STATED_COMPLETE_ATTEMPTS`] valid Completes in a row each:
///
/// * fence at a new epoch `E_i` (1, 3, 5);
/// * write the attempt's `seg:` records durably, in one segment batch;
/// * lose [`STATED_PUBLISH_ROUNDS`] flips, each requiring the session at the cursor that batch
///   left, with no segment batch sent again;
/// * release from that cursor and answer `OperationAborted`.
///
/// After each, the session is `Open@E_i+1` with `attempts` one higher than before (charged, not
/// given back), and the release installed a `retire:records:` obligation naming the group
/// `(segment_nonce, E_i)`, which decodes. The next valid Complete answers
/// `CompleteAttemptsExhausted` with zero commits: no fence, and no `seg:` record of a new epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d3_a_fence_that_wrote_segments_stays_charged_and_the_cap_stops_the_next_one() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let id = &rig.up.id;
        let flips = STATED_PUBLISH_ROUNDS as usize;
        let mut groups = HashSet::new();
        for attempt in 0..STATED_COMPLETE_ATTEMPTS {
            let (read, before) = rig.up.session().await;
            assert!(matches!(before.state(), SessionState::Open {}));
            assert_eq!(
                before.attempts(),
                attempt,
                "every earlier fence still charged"
            );
            let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
            plan.extend(std::iter::repeat_n(OnCommit::ConflictUnmoved, flips));
            rig.up.store.script(plan, None);

            let refusal = refused(as_fence(rig.complete(&staged.list).await));

            assert_eq!(refusal, Refusal::OperationAborted, "attempt {attempt}");
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                1 + SEGMENT_BATCHES + flips + 1,
                "attempt {attempt}: the fence, the segment batch, the flips, the release"
            );
            let (required_read, fence) = session_cas(&commits[0], id);
            assert_eq!(required_read, read, "the fence requires the bytes read");
            let fenced = decode_session_record(&fence).unwrap();
            assert_fenced(&fenced, &before);
            assert_eq!(fenced.epoch(), 2 * u64::from(attempt) + 1, "a new epoch");
            let moved = at_cursor(&fence, staged.planned);
            assert_eq!(put_at(&commits[1], &mpu_key(id)), Some(moved.clone()));
            for flip in &commits[1 + SEGMENT_BATCHES..1 + SEGMENT_BATCHES + flips] {
                assert_flip(flip, &rig.up, &moved);
            }
            let group = group_of(&fence);
            assert_eq!(
                rig.segments_of(&group).await,
                staged.planned as usize,
                "attempt {attempt}: its seg: records are durable"
            );
            assert_released_charged(rig, &fence, &moved, &commits[commits.len() - 1]).await;
            let (_, after) = rig.up.session().await;
            assert_eq!(
                after.attempts(),
                before.attempts() + 1,
                "attempt {attempt}: charged, not given back"
            );
            assert_eq!(rig.target().await, None, "nothing published");
            groups.insert(group);
        }
        let owed: Vec<SegmentGroup> = rig
            .obligations(RETIRE_RECORDS_PREFIX)
            .await
            .into_iter()
            .filter_map(|(_, _, payload)| payload.segments().cloned())
            .collect();
        assert_eq!(
            owed.len(),
            groups.len(),
            "one obligation per attempt: {owed:?}"
        );
        assert_eq!(owed.into_iter().collect::<HashSet<_>>(), groups);
        rig.assert_every_segment_named().await;

        let (read, _) = rig.up.session().await;
        let segments = rig.up.store.inner.scan(metadata::SEG_PREFIX).await.unwrap();
        let refusal = refused(as_fence(rig.complete(&staged.list).await));
        assert_eq!(refusal, Refusal::CompleteAttemptsExhausted);
        assert!(rig.up.store.take_commits().is_empty(), "zero commits");
        assert_eq!(rig.up.session().await.0, read, "no fence");
        let after = rig.up.store.inner.scan(metadata::SEG_PREFIX).await.unwrap();
        assert_eq!(after, segments, "no seg: record of a new epoch");
        assert_eq!(
            after.len(),
            STATED_COMPLETE_ATTEMPTS as usize * staged.planned as usize
        );
    })
    .await;
}

// ──────────────── (H2-seg) the bucket removed after the segments land ────────────────

/// **(H2-seg)** H2, segmented: the bucket marker is deleted after the segment batch lands, just
/// before the flip. The flip loses on the marker's pin, and the request answers `NoSuchBucket`
/// after one release, never a second round. That release requires the session at the cursor the
/// segment batch left, puts it at `Open@2` with the fence's attempt still spent, and installs a
/// `retire:records:` obligation naming the group `(segment_nonce, 1)`: the fence epoch `E+1` of
/// a session found at `Open@0`. It decodes. No name is bound, and every `seg:` record the attempt
/// wrote is named by that obligation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_seg_a_bucket_removed_after_the_segments_land_releases_with_their_obligation() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
        let removed = WriteBatch::new().delete(metadata::bucket_key(BUCKET));
        plan.push(OnCommit::write_first(removed, OnCommit::Pass));
        rig.up.store.script(plan, None);

        let refusal = refused(as_fence(rig.complete(&staged.list).await));

        assert_eq!(refusal, Refusal::NoSuchBucket);
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + SEGMENT_BATCHES + 2,
            "the fence, the segment batch, one flip, the release"
        );
        let (_, fence) = session_cas(&commits[0], &rig.up.id);
        let moved = at_cursor(&fence, staged.planned);
        assert_flip(&commits[1 + SEGMENT_BATCHES], &rig.up, &moved);
        assert_released_charged(rig, &fence, &moved, &commits[commits.len() - 1]).await;
        let (_, after) = rig.up.session().await;
        assert_eq!(
            (after.epoch(), after.attempts()),
            (2, 1),
            "Open@2, the attempt charged"
        );
        let group = SegmentGroup::from_nonce(after.segment_nonce().clone(), 1);
        assert_eq!(group_of(&fence), group, "(segment_nonce, E+1)");
        assert_eq!(rig.segments_of(&group).await, staged.planned as usize);
        assert_eq!(rig.target().await, None, "no dirent for the key");
        rig.assert_every_segment_named().await;
    })
    .await;
}

// ──────────────── (J-seg) a flip refused for good after the segments land ────────────────

/// **(J-seg)** J, segmented: the store answers the flip with a definite error, after the segment
/// batch landed. The request sends no other round. It reads the session, finds the cursor the
/// batch left, and releases from there in one commit, with the segment obligation and the
/// attempt still spent; then it returns the stopped error with that store error as its cause,
/// saying the fence was taken down.
///
/// When that read fails too, the release is sent from the cursor this Complete last knew, 0, and
/// answers `Conflict`; its own read finds the session at the later cursor of the same fence, and
/// the release goes again from there, without spending its one round. The error is the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn j_seg_a_flip_refused_for_good_after_the_segments_land_releases_with_their_obligation() {
    within(async {
        for read_fails in [false, true] {
            let staged = staged_wide().await;
            let rig = &staged.rig;
            let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
            let refused_for_good = OnCommit::Fail { transient: true };
            plan.push(if read_fails {
                OnCommit::arm(Arm::FailGetOnce(MPU_PREFIX.to_vec()), refused_for_good)
            } else {
                refused_for_good
            });
            rig.up.store.script(plan, None);

            let outcome = rig.complete(&staged.list).await;

            let (text, stopped) = stopped_error(as_fence(outcome), &rig.up.id);
            assert_eq!(
                stopped.fence,
                FenceState::Released { epoch: 1 },
                "the read after the flip fails: {read_fails}"
            );
            assert!(
                matches!(&stopped.cause, Stop::Store(fault) if fault.is::<TransientFault>()),
                "the flip's error is the cause: {:?}",
                stopped.cause
            );
            assert!(text.contains("was taken down"), "{text}");
            let commits = rig.up.store.take_commits();
            let releases = if read_fails { 2 } else { 1 };
            assert_eq!(
                commits.len(),
                1 + SEGMENT_BATCHES + 1 + releases,
                "the read after the flip fails: {read_fails}; the fence, the segment batch, one flip, the releases"
            );
            let (_, fence) = session_cas(&commits[0], &rig.up.id);
            let moved = at_cursor(&fence, staged.planned);
            if read_fails {
                let stale = &commits[commits.len() - 2];
                assert_eq!(
                    session_cas(stale, &rig.up.id).0,
                    fence,
                    "the release from cursor 0 requires the fence's own bytes"
                );
            }
            assert_released_charged(rig, &fence, &moved, &commits[commits.len() - 1]).await;
            assert_eq!(rig.target().await, None);
            rig.assert_every_segment_named().await;
        }
    })
    .await;
}

// ──────────────── (M) a segment phase of two batches, the second one lost ────────────────

/// **(M) A later segment batch that loses resumes from the cursor the earlier one left.** The
/// deep fixture: a segment phase of [`DEEP_SEGMENT_BATCHES`] batches. The first lands, requiring
/// the fence's own bytes and moving the session's cursor to `k`, strictly between 0 and the
/// committer's count. The second requires the session at `k` and answers `Conflict` without
/// applying. The round is judged from the store, which holds this fence at `k`, so the next round
/// resumes there (`0016:2392-2401`): it sends that second batch again, byte for byte, and never a
/// batch from cursor 0, which would require bytes the session has left and lose every round. Then
/// the flip, requiring the session at the committer's count.
///
/// The request answers `Published` in five commits: the fence, the two batches, the second again
/// and the flip. Every `seg:` record is written once. The root is segmented under the group (the
/// session's nonce, 1) and names every segment; it resolves to every part's chunks in part order,
/// and the session is `Completed@2` with the fence's attempt spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m_a_later_segment_batch_that_loses_resumes_from_the_cursor_the_earlier_one_left() {
    within(async {
        let deep = planted_deep().await;
        let rig = &deep.rig;
        let id = &rig.up.id;
        let (_, before) = rig.up.session().await;
        rig.up.store.script(
            vec![OnCommit::Pass, OnCommit::Pass, OnCommit::ConflictUnmoved],
            None,
        );

        let publication = published(rig.complete(&deep.list).await);

        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + DEEP_SEGMENT_BATCHES + 2,
            "the fence, the two segment batches, the second again, the flip"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let group = group_of(&fence);
        assert_eq!(
            group,
            SegmentGroup::from_nonce(before.segment_nonce().clone(), 1)
        );
        let (first, lost, again) = (&commits[1], &commits[2], &commits[3]);
        assert_eq!(
            required(first, &mpu_key(id)),
            Some(fence.clone()),
            "the first batch requires the fence's own bytes"
        );
        let landed = cursor_left(first, id);
        assert!(
            0 < landed && landed < deep.planned,
            "the first batch leaves the cursor mid-plan: {landed} of {}",
            deep.planned
        );
        assert_eq!(segments_put(first, &group), (0..landed).collect::<Vec<_>>());
        assert_eq!(
            required(lost, &mpu_key(id)),
            Some(at_cursor(&fence, landed)),
            "the second batch starts at the cursor the first left"
        );
        assert_eq!(cursor_left(lost, id), deep.planned, "and ends the phase");
        assert_eq!(
            segments_put(lost, &group),
            (landed..deep.planned).collect::<Vec<_>>()
        );
        assert_same_batch(
            again,
            lost,
            "the next round resumes at the cursor the first batch left",
        );
        assert_flip(&commits[4], &rig.up, &at_cursor(&fence, deep.planned));

        assert_eq!((publication.inode, publication.version), (FRESH_INODE, 1));
        let inode = inode_at(&rig.up.store.inner, FRESH_INODE).await.unwrap();
        let ChunkMap::Segmented(map) = &inode.chunk_map else {
            panic!("expected a segmented root, got {:?}", inode.chunk_map);
        };
        assert_eq!(map.group(), &group);
        assert_eq!(map.segment_count(), deep.planned, "the committer's count");
        assert_eq!(
            rig.segments_of(&group).await,
            deep.planned as usize,
            "every segment durable"
        );
        let resolved = metadata::resolve_chunk_map(
            &rig.up.store.inner,
            &metadata::inode_key(FRESH_INODE),
            &inode,
        )
        .await
        .unwrap()
        .expect("a live root");
        assert_eq!(
            &*resolved.chunks,
            deep.chunks.as_slice(),
            "every part's chunks, in part order"
        );
        let len: u64 = deep.chunks.iter().map(|chunk| chunk.len).sum();
        assert_eq!(inode.size, len);
        let (_, after) = rig.up.session().await;
        assert!(matches!(after.state(), SessionState::Completed { .. }));
        assert_eq!(
            (after.epoch(), after.attempts()),
            (2, 1),
            "Completed@2, the fence's attempt spent"
        );
        rig.assert_every_segment_named().await;
    })
    .await;
}

/// **(M-release)** The deep fixture's second segment batch is refused for good (a definite store
/// error) after the first landed, moving the cursor to `k`, strictly between 0 and the
/// committer's count. No other round is sent. The request reads the session, finds this fence at
/// `k`, and releases from there in one commit: it requires the session at `k`, keeps the fence's
/// attempt spent, and installs the `{seg}` obligation, which owes the `k` records that landed. It
/// returns the stopped error with that store error as its cause, saying the fence was taken down.
///
/// When that read fails too, the release is sent from the cursor this Complete last knew, 0, and
/// answers `Conflict`. Its own read finds this fence at `k`, mid-plan; the release follows the
/// cursor there and goes again, without spending its one round. The error is the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m_a_later_segment_batch_refused_for_good_releases_from_the_cursor_the_earlier_one_left() {
    within(async {
        for read_fails in [false, true] {
            let deep = planted_deep().await;
            let rig = &deep.rig;
            let id = &rig.up.id;
            let refused_for_good = OnCommit::Fail { transient: true };
            let second = if read_fails {
                OnCommit::arm(Arm::FailGetOnce(MPU_PREFIX.to_vec()), refused_for_good)
            } else {
                refused_for_good
            };
            rig.up
                .store
                .script(vec![OnCommit::Pass, OnCommit::Pass, second], None);

            let outcome = rig.complete(&deep.list).await;

            let (text, stopped) = stopped_error(as_fence(outcome), id);
            assert_eq!(
                stopped.fence,
                FenceState::Released { epoch: 1 },
                "the read after the batch fails: {read_fails}"
            );
            assert!(
                matches!(&stopped.cause, Stop::Store(fault) if fault.is::<TransientFault>()),
                "the batch's error is the cause: {:?}",
                stopped.cause
            );
            assert!(text.contains("was taken down"), "{text}");
            let commits = rig.up.store.take_commits();
            let releases = if read_fails { 2 } else { 1 };
            assert_eq!(
                commits.len(),
                1 + DEEP_SEGMENT_BATCHES + releases,
                "the read after the batch fails: {read_fails}; the fence, the two segment batches, the releases"
            );
            let (_, fence) = session_cas(&commits[0], id);
            let group = group_of(&fence);
            let landed = cursor_left(&commits[1], id);
            assert!(
                0 < landed && landed < deep.planned,
                "the first batch leaves the cursor mid-plan: {landed} of {}",
                deep.planned
            );
            let moved = at_cursor(&fence, landed);
            assert_eq!(
                required(&commits[2], &mpu_key(id)),
                Some(moved.clone()),
                "the refused batch starts at the cursor the first left"
            );
            if read_fails {
                let stale = &commits[commits.len() - 2];
                assert_eq!(
                    session_cas(stale, id).0,
                    fence,
                    "the release from cursor 0 requires the fence's own bytes"
                );
            }
            assert_released_charged(rig, &fence, &moved, &commits[commits.len() - 1]).await;
            assert_eq!(
                rig.segments_of(&group).await,
                landed as usize,
                "the records the first batch wrote, and no others"
            );
            assert_eq!(rig.target().await, None);
            rig.assert_every_segment_named().await;
        }
    })
    .await;
}

// ═════════════════════════════ #1010: unknown outcomes ═════════════════════════════

/// Parts 1 and 2 staged on `rig`, the list naming both, and the object it publishes: what the
/// flat legs below complete.
async fn two_parts(rig: &Rig) -> (NamedParts, Vec<u8>) {
    let bodies = [(1, body(100, 1)), (2, body(80, 2))];
    let digests = stage_all(rig, &bodies).await;
    let object = bodies.iter().flat_map(|(_, b)| b.clone()).collect();
    (list_of(&[(1, digests[&1]), (2, digests[&2])]), object)
}

/// What a request naming `list` publishes on a free name: version 1 under [`FRESH_INODE`], with
/// `list`'s multipart ETag and the publication stamp.
fn fresh_publication(list: &NamedParts) -> Publication {
    Publication {
        inode: FRESH_INODE,
        version: 1,
        etag: multipart_etag(list.as_slice()).unwrap(),
        completed_at_millis: COMPLETED_AT,
    }
}

/// `rig`'s object is published **once**, by a request naming `list`, with the frozen parts
/// `unnamed` left out:
///
/// * `publication` is [`fresh_publication`], the dirent names that inode, its version advanced
///   once, to 1, and it reads back as `object`;
/// * the session is `Completed@2`, recording that publication and `list`'s fingerprint, with one
///   fence's attempt spent;
/// * the store holds exactly one set of obligations under the fence epoch's token: the flip's
///   `retire:records:` naming the published parts and, when a part was left out, its
///   `retire:bytes:` naming those; no other `retire:` record.
async fn assert_published_once(
    rig: &Rig,
    list: &NamedParts,
    publication: &Publication,
    object: &[u8],
    unnamed: &[u32],
) {
    let expected = fresh_publication(list);
    assert_eq!(publication, &expected, "the publication");
    assert_eq!(rig.target().await, Some(FRESH_INODE), "the dirent names it");
    let inode = inode_at(&rig.up.store.inner, FRESH_INODE)
        .await
        .expect("the published inode");
    assert_eq!(inode.version, 1, "the version advanced once");
    assert_eq!(rig.read(FRESH_INODE).await, object, "byte for byte");
    let (_, after) = rig.up.session().await;
    let SessionState::Completed { completion, .. } = after.state() else {
        panic!("expected Completed, got {:?}", after.state());
    };
    assert_eq!(
        Publication::of(completion),
        expected,
        "the recorded publication"
    );
    assert_eq!(
        completion.complete_fingerprint,
        complete_fingerprint(list.as_slice()).unwrap(),
        "the list's fingerprint"
    );
    assert_eq!(
        (after.epoch(), after.attempts()),
        (2, 1),
        "Completed@2, one fence's attempt spent"
    );
    let named: Vec<u32> = list.as_slice().iter().map(|(n, _)| n.get()).collect();
    let token = session_token(&rig.up.id, 1);
    let mut owed = vec![(RetireMode::Records, set_of(&named))];
    if !unnamed.is_empty() {
        owed.push((RetireMode::Bytes, set_of(unnamed)));
    }
    let all = rig.obligations(b"retire:").await;
    assert_eq!(all.len(), owed.len(), "one set of obligations: {all:?}");
    for (mode, parts) in owed {
        assert!(
            all.iter().any(|(m, t, payload)| *m == mode
                && *t == token
                && payload.parts() == Some(&parts)),
            "{mode:?} for {parts:?} under {token}: {all:?}"
        );
    }
}

// ─────────────── (G1) a flip that landed, answered unknown ───────────────

/// **(G1)** The wrapper applies the flip and answers `CommitUnknownResult`, with either
/// `may_still_commit`. The request reads the session, finds the `Completed` record its own flip
/// put, and answers `Published` with that flip's publication, once: nothing is sent after the
/// flip, the inode version advanced once, and exactly one set of obligations exists.
///
/// Both for a flat object and for the wide fixture, whose round sends its segment batch before
/// the flip: there the outcome is about a round with a segment batch, and the flip that landed is
/// still this request's. The segmented root names the group and the committer's count, and every
/// `seg:` record is named by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g1_a_flip_that_landed_answered_unknown_is_published_once() {
    within(async {
        for may_still_commit in [false, true] {
            let staged = staged_wide().await;
            let rig = &staged.rig;
            let id = &rig.up.id;
            let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
            plan.push(OnCommit::Unknown {
                applied: true,
                may_still_commit,
            });
            rig.up.store.script(plan, None);

            let publication = published(rig.complete(&staged.list).await);

            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                1 + SEGMENT_BATCHES + 1,
                "wide, may_still_commit={may_still_commit}: the fence, the segment batch, the \
                 flip, and nothing after"
            );
            let (_, fence) = session_cas(&commits[0], id);
            let group = group_of(&fence);
            let flip = &commits[commits.len() - 1];
            assert_flip(flip, &rig.up, &at_cursor(&fence, staged.planned));
            assert_eq!(
                put_at(flip, &mpu_key(id)),
                Some(rig.up.session().await.0),
                "the session is the record the flip put"
            );
            let inode = inode_at(&rig.up.store.inner, FRESH_INODE).await.unwrap();
            let ChunkMap::Segmented(map) = &inode.chunk_map else {
                panic!("expected a segmented root, got {:?}", inode.chunk_map);
            };
            assert_eq!(map.group(), &group);
            assert_eq!(map.segment_count(), staged.planned, "the committer's count");
            assert_published_once(rig, &staged.list, &publication, &staged.object(), &[]).await;
            rig.assert_every_segment_named().await;
        }
        for may_still_commit in [false, true] {
            let rig = rig().await;
            let (list, object) = two_parts(&rig).await;
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::Unknown {
                        applied: true,
                        may_still_commit,
                    },
                ],
                None,
            );

            let publication = published(rig.complete(&list).await);

            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "may_still_commit={may_still_commit}: the fence, the flip, and nothing after"
            );
            let (_, fence) = session_cas(&commits[0], &rig.up.id);
            assert_flip(&commits[1], &rig.up, &fence);
            assert_eq!(
                put_at(&commits[1], &mpu_key(&rig.up.id)),
                Some(rig.up.session().await.0),
                "the session is the record the flip put"
            );
            assert_published_once(&rig, &list, &publication, &object, &[]).await;
        }
    })
    .await;
}

/// **(G1-open)** The flip's outcome is unknown, unapplied, with either `may_still_commit`, and
/// before the read after it the session is rolled back to `Open@2`, as the reaper's
/// `W_completing` rollback leaves it (#625). That read finds no flip of the request landed and the
/// session off its fence, so nothing of the request can land any more: it answers
/// `OperationAborted`, the answer that tells the client to retry, and sends nothing after the
/// flip. It never fences again: its fence stamp is the one the rollback found past
/// `W_completing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g1_open_a_session_rolled_back_under_an_unknown_flip_answers_operation_aborted() {
    within(async {
        for may_still_commit in [false, true] {
            let rig = rig().await;
            let (list, _) = two_parts(&rig).await;
            let rolled_back = session_bytes(&rig.up.open, 2, 1, OPEN);
            let rollback = WriteBatch::new().put(mpu_key(&rig.up.id), rolled_back.clone());
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::write_first(
                        rollback,
                        OnCommit::Unknown {
                            applied: false,
                            may_still_commit,
                        },
                    ),
                ],
                None,
            );

            let outcome = rig.complete(&list).await;

            assert!(
                matches!(
                    outcome,
                    Ok(CompleteOutcome::Refused(Refusal::OperationAborted))
                ),
                "may_still_commit={may_still_commit}: {outcome:?}"
            );
            assert_eq!(
                rig.up.store.take_commits().len(),
                2,
                "the fence, the flip, and nothing after"
            );
            assert_eq!(
                rig.up.session().await.0,
                rolled_back,
                "the rollback's session"
            );
            assert_eq!(rig.target().await, None, "nothing published");
        }
    })
    .await;
}

// ─────────────── (G2) a held flip ───────────────

/// **(G2) A held flip.** The wrapper keeps the flip (`may_still_commit: true`) and answers every
/// later commit `Conflict` without applying it. Every read after finds the session still at the
/// bytes the held flip requires, so the doubt stands: the request flips again until its
/// [`STATED_PUBLISH_ROUNDS`] rounds run out, then returns the in-doubt error about the held flip
/// and sends no release, which would race it. Released afterwards, the held flip lands: the object
/// is published once, with one set of obligations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g2_a_held_flip_ends_in_doubt_when_the_rounds_run_out_and_lands_once() {
    within(async {
        let rig = rig().await;
        let id = &rig.up.id;
        let (list, object) = two_parts(&rig).await;
        rig.up.store.script(
            vec![OnCommit::Pass, OnCommit::Hold],
            Some(OnCommit::ConflictUnmoved),
        );

        let doubt = in_doubt_error(
            as_fence(rig.complete(&list).await),
            id,
            DoubtfulCommit::Flip { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + STATED_PUBLISH_ROUNDS as usize,
            "the fence and one flip per round, and no release"
        );
        let (_, fence) = session_cas(&commits[0], id);
        for flip in &commits[1..] {
            assert_flip(flip, &rig.up, &fence);
        }
        assert_eq!(rig.up.session().await.0, fence, "the fence still stands");
        assert_eq!(rig.target().await, None, "nothing published yet");

        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the held flip lands"
        );
        assert_eq!(
            put_at(&commits[1], &mpu_key(id)),
            Some(rig.up.session().await.0),
            "the session is the record the held flip put"
        );
        let publication = fresh_publication(&list);
        assert_published_once(&rig, &list, &publication, &object, &[]).await;
    })
    .await;
}

// ─────────────── (G3) a failed re-read ───────────────

/// **(G3) A failed re-read.** After an unknown flip outcome, applied or not, with either
/// `may_still_commit`, every read of `mpu:<id>` fails. The request returns the in-doubt error about
/// that round, carrying that outcome, never an answer, and sends nothing after it. What it is about
/// follows from the round, since the committer does not say which of a round's commits the
/// outcome came from:
///
/// * a flat object: the flip, the round's only commit;
/// * the wide fixture's first round, whose flip follows its segment batch: the publication;
/// * the wide fixture's second round, after the first flip answered `Conflict`: resumed at the
///   committer's count with no segment batch to send, the flip.
///
/// Applied, the object is published and the session `Completed`; not applied, the session is the
/// fence at the cursor the round required.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g3_a_failed_re_read_after_an_unknown_flip_outcome_is_in_doubt_never_an_answer() {
    within(async {
        for (applied, may_still_commit) in [(true, false), (false, true)] {
            let unread = || {
                OnCommit::arm(
                    Arm::FailGets(MPU_PREFIX.to_vec()),
                    OnCommit::Unknown {
                        applied,
                        may_still_commit,
                    },
                )
            };
            let case = format!("applied={applied}, may_still_commit={may_still_commit}");

            let rig = rig().await;
            let (list, _) = two_parts(&rig).await;
            rig.up.store.script(vec![OnCommit::Pass, unread()], None);
            let doubt = in_doubt_error(
                as_fence(rig.complete(&list).await),
                &rig.up.id,
                DoubtfulCommit::Flip { epoch: 1 },
                may_still_commit,
            );
            assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
            let commits = rig.up.store.take_commits();
            assert_eq!(commits.len(), 2, "{case}: the fence, the flip, nothing after");
            let (stored, record) = rig.up.session().await;
            if applied {
                assert!(matches!(record.state(), SessionState::Completed { .. }));
            } else {
                assert_eq!(stored, session_cas(&commits[0], &rig.up.id).1, "the fence");
            }

            for resumed in [false, true] {
                let staged = staged_wide().await;
                let rig = &staged.rig;
                let id = &rig.up.id;
                let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
                if resumed {
                    plan.push(OnCommit::ConflictUnmoved);
                }
                plan.push(unread());
                rig.up.store.script(plan, None);
                let commit = if resumed {
                    DoubtfulCommit::Flip { epoch: 1 }
                } else {
                    DoubtfulCommit::Publication { epoch: 1 }
                };

                let doubt = in_doubt_error(
                    as_fence(rig.complete(&staged.list).await),
                    id,
                    commit,
                    may_still_commit,
                );

                assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
                let commits = rig.up.store.take_commits();
                let flips = if resumed { 2 } else { 1 };
                assert_eq!(
                    commits.len(),
                    1 + SEGMENT_BATCHES + flips,
                    "{case}, resumed={resumed}: the fence, the segment batch, the flips, nothing after"
                );
                let (_, fence) = session_cas(&commits[0], id);
                let moved = at_cursor(&fence, staged.planned);
                for flip in &commits[1 + SEGMENT_BATCHES..] {
                    assert_flip(flip, &rig.up, &moved);
                }
                let (stored, after) = rig.up.session().await;
                if applied {
                    assert!(matches!(after.state(), SessionState::Completed { .. }));
                } else {
                    assert_eq!(stored, moved, "the fence at the committer's count");
                }
            }
        }
    })
    .await;
}

// ─────────────── (G4) an unknown segment write ───────────────

/// **(G4) An unknown segment write.** The wide fixture. The segment batch answers
/// `CommitUnknownResult { may_still_commit: false }`, applied in one run and not in the other. The
/// request reads the session and resumes from the `segments_written` it finds, at the same epoch,
/// with no second fence:
///
/// * applied, the cursor is at the committer's count, so the next round reads every record back
///   and sends the flip alone;
/// * not applied, the cursor is 0, so the next round sends that segment batch again, byte for
///   byte, and then the flip.
///
/// Across the batches that landed every `seg:` record is written exactly once, and no batch after
/// them puts one. The request answers `Published` once: a segmented root naming the group (the
/// session's nonce, 1) and every segment, which reads back byte for byte, with one set of
/// obligations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g4_an_unknown_segment_batch_resumes_from_the_cursor_and_publishes_once() {
    within(async {
        for applied in [true, false] {
            let staged = staged_wide().await;
            let rig = &staged.rig;
            let id = &rig.up.id;
            let (_, before) = rig.up.session().await;
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::Unknown {
                        applied,
                        may_still_commit: false,
                    },
                ],
                None,
            );

            let publication = published(rig.complete(&staged.list).await);

            let commits = rig.up.store.take_commits();
            let again = if applied { 0 } else { SEGMENT_BATCHES };
            assert_eq!(
                commits.len(),
                1 + SEGMENT_BATCHES + again + 1,
                "applied={applied}: the fence, the segment batch, {again} sent again, the flip"
            );
            let (required_first, fence) = session_cas(&commits[0], id);
            assert_eq!(required_first, rig.up.open, "the fence, from Open@0");
            for later in &commits[1..] {
                assert_ne!(
                    required(later, &mpu_key(id)),
                    Some(rig.up.open.clone()),
                    "no second fence"
                );
            }
            let group = group_of(&fence);
            assert_eq!(
                group,
                SegmentGroup::from_nonce(before.segment_nonce().clone(), 1),
                "the same epoch"
            );
            let moved = at_cursor(&fence, staged.planned);
            let unknown = &commits[1];
            assert_eq!(required(unknown, &mpu_key(id)), Some(fence.clone()));
            assert_eq!(put_at(unknown, &mpu_key(id)), Some(moved.clone()));
            let every: Vec<u32> = (0..staged.planned).collect();
            assert_eq!(segments_put(unknown, &group), every);
            let landed = if applied { 1 } else { 2 };
            if !applied {
                assert_same_batch(
                    &commits[landed],
                    unknown,
                    "the batch that did not land, sent again from cursor 0",
                );
            }
            assert_eq!(
                segments_put(&commits[landed], &group),
                every,
                "every record, in the batch that landed"
            );
            for after in &commits[landed + 1..] {
                assert!(
                    segments_put(after, &group).is_empty(),
                    "no seg: record written twice"
                );
            }
            assert_flip(commits.last().unwrap(), &rig.up, &moved);

            let inode = inode_at(&rig.up.store.inner, FRESH_INODE).await.unwrap();
            let ChunkMap::Segmented(map) = &inode.chunk_map else {
                panic!("expected a segmented root, got {:?}", inode.chunk_map);
            };
            assert_eq!(map.group(), &group);
            assert_eq!(map.segment_count(), staged.planned, "the committer's count");
            assert_eq!(rig.segments_of(&group).await, staged.planned as usize);
            let all = rig.up.store.inner.scan(metadata::SEG_PREFIX).await.unwrap();
            assert_eq!(all.len(), staged.planned as usize, "no other seg: record");
            assert_published_once(rig, &staged.list, &publication, &staged.object(), &[]).await;
            rig.assert_every_segment_named().await;
        }
    })
    .await;
}

// ─────────────── (G5) an unknown initial fence never proves ownership ───────────────

/// **(G5) An unknown initial fence never proves ownership.** Parts 1, 2 and 3 staged. With the
/// clock fixed, Complete A names parts 1 and 2 and Complete B parts 1 and 3; both read `Open@0`
/// and build byte-identical fences, since a `Completing` record names no request.
///
/// * **Run 1.** The wrapper holds A's fence back while B's commits (a definite success), then
///   answers A's `CommitUnknownResult { may_still_commit: false }`, unapplied. A's read finds
///   `Completing@1` at exactly the bytes it proposed: B's. B's flip waits until A has made that
///   read, or has returned.
/// * **Run 2.** B reads `Open@0`, and its fence is held back while A's fence is applied and
///   answered `CommitUnknownResult { may_still_commit: false }`; then B's fence goes on and
///   conflicts. A's read finds `Completing@1` at exactly the bytes it proposed: its own.
///
/// Both times A returns the in-doubt error about its fence and sends nothing after it: no `seg:`
/// record and no flip. In run 1, B publishes parts 1 + 3 once. In run 2, B answers
/// `Refused(OperationAborted)`, nothing is published, and the session stays `Completing@1` for the
/// reaper (#625).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g5_an_unknown_initial_fence_never_proves_ownership() {
    within(async {
        for run in [1, 2] {
            let rig = rig().await;
            let id = &rig.up.id;
            let bodies = three_bodies();
            let digests = stage_all(&rig, &bodies).await;
            let a_list = list_of(&[(1, digests[&1]), (2, digests[&2])]);
            let b_list = list_of(&[(1, digests[&1]), (3, digests[&3])]);
            // `arrived`: the first request's fence reached the wrapper. `a_read`: A read the
            // session after its fence, or returned without that read; either way no later commit
            // can change what A answers. `b_fenced` (run 1): B's fence landed. Each request opens
            // all three when it returns, so one that stops before the commit its run expects ends
            // the leg in a failed assertion, never a hang.
            let (arrived, a_read, b_fenced) = (Gate::default(), Gate::default(), Gate::default());
            let gates = [&arrived, &a_read, &b_fenced];
            let a_request = then_open(rig.complete(&a_list), &gates);
            let a_unknown = |applied| {
                OnCommit::arm(
                    Arm::OpenOnGet(MPU_PREFIX.to_vec(), a_read.clone()),
                    OnCommit::Unknown {
                        applied,
                        may_still_commit: false,
                    },
                )
            };
            let (a, b) = if run == 1 {
                rig.up.store.script(
                    vec![
                        // A's fence: held back until B's has landed, then unknown, unapplied.
                        OnCommit::Reach(
                            arrived.clone(),
                            Box::new(OnCommit::Wait(b_fenced.clone(), Box::new(a_unknown(false)))),
                        ),
                        // B's fence.
                        OnCommit::Then(Box::new(OnCommit::Pass), b_fenced.clone()),
                        // B's flip, once A has read the session.
                        OnCommit::Wait(a_read.clone(), Box::new(OnCommit::Pass)),
                    ],
                    None,
                );
                let b = async {
                    arrived.wait().await;
                    then_open(rig.complete(&b_list), &gates).await
                };
                tokio::join!(a_request, b)
            } else {
                rig.up.store.script(
                    vec![
                        // B's fence: held back until A has read the session after its own.
                        OnCommit::Reach(
                            arrived.clone(),
                            Box::new(OnCommit::Wait(a_read.clone(), Box::new(OnCommit::Pass))),
                        ),
                        // A's fence: applied, then unknown.
                        a_unknown(true),
                    ],
                    None,
                );
                let a = async {
                    arrived.wait().await;
                    a_request.await
                };
                let (b, a) = tokio::join!(then_open(rig.complete(&b_list), &gates), a);
                (a, b)
            };

            let doubt = in_doubt_error(as_fence(a), id, DoubtfulCommit::Fence { epoch: 1 }, false);
            assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
            let commits = rig.up.store.take_commits();
            let (a_fence, b_fence) = if run == 1 {
                (&commits[0], &commits[1])
            } else {
                (&commits[1], &commits[0])
            };
            let (a_required, a_put) = session_cas(a_fence, id);
            let (b_required, b_put) = session_cas(b_fence, id);
            assert_eq!(
                (&a_required, &b_required),
                (&rig.up.open, &rig.up.open),
                "run {run}: both read Open@0"
            );
            assert_eq!(a_put, b_put, "run {run}: byte-identical fences");
            assert!(
                commits.iter().all(|c| !c
                    .puts
                    .iter()
                    .any(|(k, _)| k.starts_with(metadata::SEG_PREFIX))),
                "run {run}: no seg: record written"
            );
            let segments = rig.up.store.inner.scan(metadata::SEG_PREFIX).await.unwrap();
            assert!(segments.is_empty(), "run {run}: no seg: record");
            if run == 1 {
                assert_eq!(
                    commits.len(),
                    3,
                    "A's fence, B's fence, B's flip: nothing of A's after its fence"
                );
                assert_flip(&commits[2], &rig.up, &b_put);
                let publication = published(b);
                let object: Vec<u8> = [&bodies[0].1, &bodies[2].1]
                    .into_iter()
                    .flatten()
                    .copied()
                    .collect();
                assert_published_once(&rig, &b_list, &publication, &object, &[2]).await;
            } else {
                assert_eq!(
                    commits.len(),
                    2,
                    "B's fence, A's fence, and nothing after either"
                );
                assert!(
                    matches!(b, Ok(CompleteOutcome::Refused(Refusal::OperationAborted))),
                    "{b:?}"
                );
                let (stored, record) = rig.up.session().await;
                assert_eq!(stored, a_put, "the session stays at the fence");
                assert!(
                    matches!(record.state(), SessionState::Completing { .. }),
                    "{record:?}"
                );
                assert_eq!(record.epoch(), 1, "Completing@1, for the reaper");
                assert_eq!(rig.target().await, None, "nothing published");
                assert_eq!(inode_at(&rig.up.store.inner, FRESH_INODE).await, None);
                assert!(rig.obligations(RETIRE_RECORDS_PREFIX).await.is_empty());
            }
        }
    })
    .await;
}

// ─────────────── (G6) an unknown initial fence that did not land ───────────────

/// **(G6) An unknown initial fence that did not land is sent again.** The first fence answers
/// `CommitUnknownResult`, unapplied, and the read after it finds `Open@0` unchanged:
///
/// * `may_still_commit: false`: that fence is out of flight and did not land, so it never will;
/// * `may_still_commit: true`: the wrapper keeps it (the hold step), so it may still land, and the
///   fence is sent again without the check before it.
///
/// Either way the request sends the fence again, byte for byte, gets a definite success and
/// publishes once. Released afterwards, the held fence meets the session it required gone and
/// conflicts: the retried fence's success settled it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_an_unknown_initial_fence_that_did_not_land_is_sent_again_and_publishes_once() {
    within(async {
        for may_still_commit in [false, true] {
            let rig = rig().await;
            let (list, object) = two_parts(&rig).await;
            let first = if may_still_commit {
                OnCommit::Hold
            } else {
                OnCommit::Unknown {
                    applied: false,
                    may_still_commit,
                }
            };
            rig.up.store.script(vec![first], None);

            let publication = published(rig.complete(&list).await);

            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                3,
                "may_still_commit={may_still_commit}: the fence, the fence again, the flip"
            );
            assert_same_batch(&commits[1], &commits[0], "the fence sent again");
            let (required_first, fence) = session_cas(&commits[0], &rig.up.id);
            assert_eq!(required_first, rig.up.open, "from Open@0");
            assert_flip(&commits[2], &rig.up, &fence);
            assert_published_once(&rig, &list, &publication, &object, &[]).await;
            if may_still_commit {
                let completed = rig.up.session().await.0;
                assert_eq!(
                    rig.up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held fence can no longer land"
                );
                assert_eq!(rig.up.session().await.0, completed, "nothing moved");
            }
        }
    })
    .await;
}

// ═══════════════ #1010: what settles, keeps, moves and clears a doubt ═══════════════
//
// Each leg below pins one rule of the doubt bookkeeping (the module doc of `complete.rs`,
// *Unknown outcomes*) that the G legs above can pass without: a leg that ends `Published` never
// asks what was in doubt.

/// The bucket marker removed: a blind batch for a [`OnCommit::WriteFirst`] step.
fn bucket_removed() -> WriteBatch {
    WriteBatch::new().delete(metadata::bucket_key(BUCKET))
}

// ─────────────── (G6-held) no check answers while a held fence may land ───────────────

/// **(G6-held) No check answers while a held fence may land.** The first fence is held
/// (`may_still_commit: true`), and the bucket marker is removed just before it, so the check
/// before the fence would now refuse the request. The read after it finds `Open@0` unchanged,
/// the bytes the held fence requires, so that fence may still land, and an answer now would leave
/// the session to a fence no answer names. The request sends the fence again without that check:
///
/// * the fence sent again lands: the held one can never land now, and the check behind the fence
///   refuses the request, which releases its own fence and answers `NoSuchBucket`. Released
///   afterwards, the held fence conflicts;
/// * every fence sent again answers `Conflict` with the session unchanged: the request spends its
///   [`STATED_FENCE_ROUNDS`] fence commits and returns the in-doubt error about the held fence,
///   never `NoSuchBucket` and never "no fence placed". Released afterwards, the held fence lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_held_no_check_before_the_fence_answers_while_a_held_fence_may_land() {
    within(async {
        for retried_lands in [true, false] {
            let up = upload(&PARTS).await;
            let (open, before) = up.session().await;
            let retried = if retried_lands {
                OnCommit::Pass
            } else {
                OnCommit::ConflictUnmoved
            };
            up.store.script(
                vec![OnCommit::write_first(bucket_removed(), OnCommit::Hold)],
                Some(retried),
            );

            let outcome = up.complete(&named(&PARTS)).await;

            let commits = up.store.take_commits();
            if retried_lands {
                assert_eq!(refused(outcome), Refusal::NoSuchBucket);
                assert_eq!(
                    commits.len(),
                    3,
                    "the fence held, the fence again, its release"
                );
                assert_same_batch(&commits[1], &commits[0], "the fence sent again");
                assert_batches_fenced_and_released(&up, &commits[1..], (&open, &before)).await;
                let released = up.session().await.0;
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held fence can no longer land"
                );
                assert_eq!(up.session().await.0, released, "nothing moved");
            } else {
                let doubt =
                    in_doubt_error(outcome, &up.id, DoubtfulCommit::Fence { epoch: 1 }, true);
                assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
                assert_eq!(
                    commits.len() as u32,
                    STATED_FENCE_ROUNDS,
                    "every fence round, and nothing else"
                );
                for again in &commits[1..] {
                    assert_same_batch(again, &commits[0], "the fence sent again");
                }
                assert_eq!(
                    up.session().await.0,
                    open,
                    "Open@0, as the held fence requires"
                );
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Committed,
                    "the held fence lands after the request returned"
                );
                assert_eq!(
                    up.session().await.0,
                    session_cas(&commits[0], &up.id).1,
                    "the session is the fence the in-doubt error warned of"
                );
            }
        }
    })
    .await;
}

/// **(G6-held) A read that finds the session moved clears a held fence.** The first fence is
/// held, and just before it another request fences the session and releases it again, leaving it
/// at `Open@2`, and the bucket marker is removed. The read after the held fence finds `Open@2`.
/// The held fence requires `Open@0`, which never comes back, so it can no longer land and nothing
/// is in doubt: the check before the fence runs again and answers `NoSuchBucket`, with nothing
/// sent after the held fence. Released afterwards, the held fence conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_held_a_read_that_finds_the_session_moved_clears_a_held_fence() {
    within(async {
        let up = upload(&PARTS).await;
        let later = session_bytes(&up.open, 2, 0, OPEN);
        let moved = bucket_removed().put(mpu_key(&up.id), later.clone());
        up.store
            .script(vec![OnCommit::write_first(moved, OnCommit::Hold)], None);

        assert_eq!(
            refused(up.complete(&named(&PARTS)).await),
            Refusal::NoSuchBucket
        );

        assert_eq!(
            up.store.take_commits().len(),
            1,
            "the held fence, and nothing after it"
        );
        assert_eq!(
            up.store.release_held().await,
            CommitOutcome::Conflict,
            "the held fence can no longer land"
        );
        assert_eq!(
            up.session().await.0,
            later,
            "the session as the other request left it"
        );
    })
    .await;
}

/// **(G6-held) A fence sent again and refused for good while the first is held.** The first fence
/// is held, and the read after it finds `Open@0` unchanged, the bytes the held fence requires. The
/// fence sent again is refused for good (a definite store error). Without a doubt that stops the
/// request with no fence placed, but the held fence may still land, so "no fence placed" may be
/// false: the request returns the in-doubt error about the held fence and sends nothing more.
/// Released afterwards, the held fence lands, the fence the error warned of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_held_a_fence_sent_again_and_refused_for_good_ends_in_doubt() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![OnCommit::Hold, OnCommit::Fail { transient: true }],
            None,
        );

        let outcome = up.complete(&named(&PARTS)).await;

        let doubt = in_doubt_error(outcome, &up.id, DoubtfulCommit::Fence { epoch: 1 }, true);
        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = up.store.take_commits();
        assert_eq!(
            commits.len(),
            2,
            "the held fence, the fence again, and nothing after"
        );
        assert_same_batch(&commits[1], &commits[0], "the fence sent again");
        assert_eq!(up.session().await.0, up.open, "nothing landed yet");
        assert_eq!(
            up.store.release_held().await,
            CommitOutcome::Committed,
            "the held fence lands"
        );
        assert_eq!(
            up.session().await.0,
            session_cas(&commits[0], &up.id).1,
            "the fence the in-doubt error warned of"
        );
    })
    .await;
}

// ─────────────── (G6-rolled-back) the session `Open` again after an unknown fence ───────────────

/// `open`'s session as a request here fences it from `Open@0`: `Completing@1`, stamped
/// [`FENCED_AT`], no segment written, one attempt spent.
fn own_fence(open: &Bytes) -> Bytes {
    let record = decode_session_record(open).unwrap();
    let state = format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":{FENCED_AT},\"segments_written\":0,\
         \"publish_target\":{{\"parent\":{},\"name\":{},\"epoch\":1}}}}",
        record.parent(),
        json_string(record.object()),
    );
    session_bytes(open, 1, 1, &state)
}

/// `mpu:<id>` moved from exactly `from` to `to`: a writer that read `from`.
fn session_moved(id: &UploadId, from: &Bytes, to: &Bytes) -> WriteBatch {
    WriteBatch::new()
        .require(mpu_key(id), from.clone())
        .put(mpu_key(id), to.clone())
}

/// **(G6-rolled-back) An `Open` session with an attempt spent since is never fenced again.** The
/// first fence's outcome is unknown, and the read after it finds the session `Open` again with one
/// attempt more than `Open@0`: a fence came down and kept its attempt, which is what the reaper's
/// `W_completing` rollback does (#625). The bucket marker and every part are still valid, so only
/// that read stops the request. The fence rolled back may have been this request's, rolled back
/// because its stamp was past `W_completing`, and a fence with that stamp again would be past the
/// window from the start. So the request answers `OperationAborted`, which tells the client to
/// retry with a fresh stamp, and sends no fence after the first:
///
/// * the fence lands, the reaper rolls it back to `Open@2` (conditioned on the fence's bytes, so
///   the leg proves the fence landed), and the outcome comes back unknown, with either
///   `may_still_commit`;
/// * the same, and then another Complete fences `Open@2` and releases it with its own attempt
///   given back, leaving `Open@4` with the attempt the rollback kept;
/// * the fence does not land, and the session is already that `Open@2` (a rival's fence rolled
///   back): out of flight, or held, and released afterwards the held fence conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_rolled_back_an_open_session_with_an_attempt_spent_since_is_never_fenced_again() {
    within(async {
        let landed = |may_still_commit| OnCommit::Unknown {
            applied: true,
            may_still_commit,
        };
        for case in 0..5 {
            let up = upload(&PARTS).await;
            let fence = own_fence(&up.open);
            let rolled_back = session_bytes(&up.open, 2, 1, OPEN);
            let rollback = session_moved(&up.id, &fence, &rolled_back);
            let given_back = session_bytes(&up.open, 4, 1, OPEN);
            let rival = WriteBatch::new().put(mpu_key(&up.id), rolled_back.clone());
            let (label, step, found) = match case {
                0 => (
                    "landed, rolled back, out of flight",
                    OnCommit::write_after(landed(false), rollback),
                    &rolled_back,
                ),
                1 => (
                    "landed, rolled back, may still commit",
                    OnCommit::write_after(landed(true), rollback),
                    &rolled_back,
                ),
                2 => (
                    "landed, rolled back, then a rival's fence given back",
                    OnCommit::write_after(
                        OnCommit::write_after(landed(false), rollback),
                        session_moved(&up.id, &rolled_back, &given_back),
                    ),
                    &given_back,
                ),
                3 => (
                    "not landed, a rival's fence rolled back, out of flight",
                    OnCommit::write_first(
                        rival,
                        OnCommit::Unknown {
                            applied: false,
                            may_still_commit: false,
                        },
                    ),
                    &rolled_back,
                ),
                _ => (
                    "not landed, a rival's fence rolled back, held",
                    OnCommit::write_first(rival, OnCommit::Hold),
                    &rolled_back,
                ),
            };
            up.store.script(vec![step], None);

            let outcome = up.complete(&named(&PARTS)).await;

            assert!(
                matches!(
                    outcome,
                    Ok(FenceOutcome::Answered(CompleteOutcome::Refused(
                        Refusal::OperationAborted
                    )))
                ),
                "{label}: {outcome:?}"
            );
            let commits = up.store.take_commits();
            assert_eq!(
                commits.len(),
                1,
                "{label}: the first fence, and no fence after it"
            );
            assert_eq!(
                session_cas(&commits[0], &up.id),
                (up.open.clone(), fence.clone()),
                "{label}: the fence from Open@0, stamped FENCED_AT"
            );
            if case == 4 {
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held fence can no longer land"
                );
            }
            assert_eq!(
                up.session().await.0,
                *found,
                "{label}: the session as the others left it"
            );
        }
    })
    .await;
}

/// **(G6-rolled-back) An `Open` session with no attempt spent since is fenced again.** The first
/// fence's outcome is unknown and it does not land, and before the read after it another Complete
/// fences `Open@0` and releases its fence with the attempt given back, leaving `Open@2` with no
/// attempt spent. Only a Complete that owned its fence gives the attempt back, and a fence of this
/// request has no owner, so no fence of this request was rolled back: the request fences `Open@2`
/// with its one stamp and holds that fence, the bucket and every part being valid. Out of flight
/// or held; released afterwards, the held fence conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_rolled_back_an_open_session_with_no_attempt_spent_since_is_fenced_again() {
    within(async {
        for kept in [false, true] {
            let up = upload(&PARTS).await;
            let given_back = session_bytes(&up.open, 2, 0, OPEN);
            let rival = WriteBatch::new().put(mpu_key(&up.id), given_back.clone());
            let first = if kept {
                OnCommit::Hold
            } else {
                OnCommit::Unknown {
                    applied: false,
                    may_still_commit: false,
                }
            };
            up.store
                .script(vec![OnCommit::write_first(rival, first)], None);

            let fence = held(up.complete(&named(&PARTS)).await);

            let commits = up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "held={kept}: the first fence, and the fence of Open@2"
            );
            assert_eq!(
                session_cas(&commits[0], &up.id),
                (up.open.clone(), own_fence(&up.open)),
                "held={kept}: the first fence, from Open@0"
            );
            let (required_again, again) = session_cas(&commits[1], &up.id);
            assert_eq!(required_again, given_back, "fenced from Open@2");
            let record = decode_session_record(&again).unwrap();
            assert_eq!((record.epoch(), record.attempts()), (3, 1));
            assert!(
                matches!(
                    record.state(),
                    SessionState::Completing {
                        fenced_at_millis: FENCED_AT,
                        segments_written: 0,
                        ..
                    }
                ),
                "{record:?}"
            );
            assert_eq!(fence.session_bytes(), &again, "the fence handed back");
            assert_eq!(fence.attempts_before(), 0);
            if kept {
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held fence can no longer land"
                );
            }
            assert_eq!(up.session().await.0, again, "the request's fence stands");
        }
    })
    .await;
}

// ─────────────── (G3-fence) a failed re-read after an unknown fence ───────────────

/// **(G3-fence) A failed re-read after an unknown fence outcome.** Every read of `mpu:<id>` fails
/// once the fence's outcome came back unknown, so no read settles it. The request returns the
/// in-doubt error about the fence, never "no fence placed", and sends nothing after it:
///
/// * the fence applied and answered `may_still_commit: false`: the fence stands, and the error
///   says it may have been applied;
/// * the fence held: the error says it may still be applied, and released afterwards it lands;
/// * the fence held, then, after a read found `Open@0` unchanged, the fence sent again and
///   answered `may_still_commit: false`, unapplied: the error is about the first, held outcome,
///   which no read has cleared, and released afterwards the held fence lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g3_fence_a_failed_re_read_after_an_unknown_fence_outcome_is_in_doubt() {
    within(async {
        let unread = |then| OnCommit::arm(Arm::FailGets(MPU_PREFIX.to_vec()), then);
        let out_of_flight = |applied| OnCommit::Unknown {
            applied,
            may_still_commit: false,
        };
        let cases = [
            (vec![unread(out_of_flight(true))], false),
            (vec![unread(OnCommit::Hold)], true),
            (vec![OnCommit::Hold, unread(out_of_flight(false))], true),
        ];
        for (plan, held) in cases {
            let up = upload(&PARTS).await;
            let sent = plan.len();
            up.store.script(plan, None);

            let outcome = up.complete(&named(&PARTS)).await;

            let doubt = in_doubt_error(outcome, &up.id, DoubtfulCommit::Fence { epoch: 1 }, held);
            assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
            let commits = up.store.take_commits();
            assert_eq!(
                commits.len(),
                sent,
                "held={held}: the fences, and nothing after"
            );
            for again in &commits[1..] {
                assert_same_batch(again, &commits[0], "the fence sent again");
            }
            if held {
                assert_eq!(up.session().await.0, up.open, "nothing landed yet");
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Committed,
                    "the held fence lands"
                );
            }
            assert_eq!(
                up.session().await.0,
                session_cas(&commits[0], &up.id).1,
                "held={held}: the fence the in-doubt error is about"
            );
        }
    })
    .await;
}

// ─────────────── (G3-torn) a session record that does not decode ───────────────

/// A session record that does not decode: what damage, or a record format this build cannot
/// read, leaves at `mpu:<id>`.
const TORN: &[u8] = b"not a record";

/// `mpu:<id>` overwritten with [`TORN`]: a blind batch for an [`OnCommit::WriteAfter`] step.
fn session_torn(id: &UploadId) -> WriteBatch {
    WriteBatch::new().put(mpu_key(id), TORN)
}

/// **(G3-torn, fence) A session record that does not decode after an unknown fence outcome.** The
/// fence's outcome comes back unknown, and before the read after it the session record is
/// overwritten with bytes that do not decode. That read succeeds, but a record it cannot decode
/// says nothing of what the fence did, so it settles nothing: the request returns the in-doubt
/// error about the fence, never "no fence placed" blaming the record, and sends nothing after the
/// fence. The record is left as it was:
///
/// * the fence applied, `may_still_commit: false`: it landed before the damage;
/// * the fence unapplied, `may_still_commit: false`: the request cannot tell that apart;
/// * the fence held: the error says it may still be applied. Released afterwards, it conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g3_torn_a_session_that_does_not_decode_after_an_unknown_fence_is_in_doubt() {
    within(async {
        let out_of_flight = |applied| OnCommit::Unknown {
            applied,
            may_still_commit: false,
        };
        let cases = [
            (out_of_flight(true), false),
            (out_of_flight(false), false),
            (OnCommit::Hold, true),
        ];
        for (first, held) in cases {
            let label = format!("{first:?}");
            let up = upload(&PARTS).await;
            up.store.script(
                vec![OnCommit::write_after(first, session_torn(&up.id))],
                None,
            );

            let outcome = up.complete(&named(&PARTS)).await;

            let doubt = in_doubt_error(outcome, &up.id, DoubtfulCommit::Fence { epoch: 1 }, held);
            assert!(doubt.fault_behind_fence.is_none(), "{label}: {doubt:?}");
            assert_eq!(
                up.store.take_commits().len(),
                1,
                "{label}: the fence, and nothing after it"
            );
            if held {
                assert_eq!(
                    up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held fence can no longer land"
                );
            }
            let stored = up.store.inner.get(&mpu_key(&up.id)).await.unwrap();
            assert_eq!(stored.as_deref(), Some(TORN), "{label}: the record as left");
        }
    })
    .await;
}

/// **(G3-torn, publication) A session record that does not decode after an unknown flip
/// outcome.** The fence lands, the flip's outcome comes back unknown, and before the read after it
/// the session record is overwritten with bytes that do not decode. That read finds neither a flip
/// of the request nor its fence, but a record it cannot decode says nothing of what landed before
/// it, so it settles nothing: the request returns the in-doubt error about the flip, never "the
/// fence no longer stands" blaming the record, and sends nothing after the flip, no release
/// included:
///
/// * the flip applied, `may_still_commit: false`: the object is published, as the error warns;
/// * the flip unapplied, `may_still_commit: false`: nothing is published;
/// * the flip held: the error says it may still be applied. Released afterwards, it conflicts, and
///   nothing is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g3_torn_a_session_that_does_not_decode_after_an_unknown_flip_is_in_doubt() {
    within(async {
        let out_of_flight = |applied| OnCommit::Unknown {
            applied,
            may_still_commit: false,
        };
        let cases = [
            (out_of_flight(true), false, true),
            (out_of_flight(false), false, false),
            (OnCommit::Hold, true, false),
        ];
        for (flip, held, applied) in cases {
            let label = format!("{flip:?}");
            let rig = rig().await;
            let id = &rig.up.id;
            let (list, _) = two_parts(&rig).await;
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::write_after(flip, session_torn(id)),
                ],
                None,
            );

            let doubt = in_doubt_error(
                as_fence(rig.complete(&list).await),
                id,
                DoubtfulCommit::Flip { epoch: 1 },
                held,
            );

            assert!(doubt.fault_behind_fence.is_none(), "{label}: {doubt:?}");
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "{label}: the fence, the flip, and nothing after"
            );
            let (_, fence) = session_cas(&commits[0], id);
            assert_flip(&commits[1], &rig.up, &fence);
            if held {
                assert_eq!(
                    rig.up.store.release_held().await,
                    CommitOutcome::Conflict,
                    "the held flip can no longer land"
                );
            }
            let published = applied.then_some(FRESH_INODE);
            assert_eq!(rig.target().await, published, "{label}: the name");
            let stored = rig.up.store.inner.get(&mpu_key(id)).await.unwrap();
            assert_eq!(stored.as_deref(), Some(TORN), "{label}: the record as left");
        }
    })
    .await;
}

// ─────────────── (G6-spent) an unknown fence a read settled ───────────────

/// **(G6-spent) An unknown fence a read settled.** The first fence answers `CommitUnknownResult {
/// may_still_commit: false }`, unapplied, and the read after it finds `Open@0` unchanged: that
/// fence did not land and never will, so nothing is in doubt any more. Every fence sent again
/// answers `Conflict` with the session unchanged. The request spends its [`STATED_FENCE_ROUNDS`]
/// fence commits and stops with no fence placed and nothing in doubt, as a request whose every
/// fence lost does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g6_spent_an_unknown_fence_a_read_settled_stops_with_no_fence_placed() {
    within(async {
        let up = upload(&PARTS).await;
        up.store.script(
            vec![OnCommit::Unknown {
                applied: false,
                may_still_commit: false,
            }],
            Some(OnCommit::ConflictUnmoved),
        );

        let (_, stopped) = stopped_error(up.complete(&named(&PARTS)).await, &up.id);

        assert_eq!(stopped.fence, FenceState::NotPlaced);
        assert!(
            matches!(stopped.cause, Stop::FenceRoundsSpent { rounds } if rounds == STATED_FENCE_ROUNDS),
            "{:?}",
            stopped.cause
        );
        let commits = up.store.take_commits();
        assert_eq!(commits.len() as u32, STATED_FENCE_ROUNDS);
        for again in &commits[1..] {
            assert_same_batch(again, &commits[0], "the fence sent again");
        }
        assert_eq!(up.session().await.0, up.open, "no fence placed");
    })
    .await;
}

// ─────────────── (G2-refused) a round refused for good while a flip is held ───────────────

/// **(G2-refused) A round refused for good while a flip is held.** The first flip is held, the
/// read after it finds the fence unchanged, and the next flip is refused for good (a definite
/// store error). Without a doubt that ends the request with one release, but the release requires
/// the bytes the held flip requires, and the held flip may still land. So no release is sent: the
/// request returns the in-doubt error about the held flip, and the fence still stands. Released
/// afterwards, the held flip lands, and the object is published once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g2_refused_a_round_refused_for_good_while_a_flip_is_held_sends_no_release() {
    within(async {
        let rig = rig().await;
        let id = &rig.up.id;
        let (list, object) = two_parts(&rig).await;
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::Hold,
                OnCommit::Fail { transient: true },
            ],
            None,
        );

        let doubt = in_doubt_error(
            as_fence(rig.complete(&list).await),
            id,
            DoubtfulCommit::Flip { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            3,
            "the fence, the held flip, the refused flip, and no release"
        );
        let (_, fence) = session_cas(&commits[0], id);
        for flip in &commits[1..] {
            assert_flip(flip, &rig.up, &fence);
        }
        assert_eq!(rig.up.session().await.0, fence, "the fence still stands");
        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the held flip lands"
        );
        assert_published_once(&rig, &list, &fresh_publication(&list), &object, &[]).await;
    })
    .await;
}

// ─────────────── (G2-unread) a read that fails while a flip is held ───────────────

/// **(G2-unread) A read that fails while a flip is held sends no release.** The fence lands, the
/// flip is held, and the read after it finds the fence unchanged, the bytes the held flip requires.
/// The next read of the round then fails: the bucket marker's, or the target's dirent before the
/// next flip. Without a doubt that ends the request with one release, but the release requires the
/// bytes the held flip requires, and the held flip may still land. So no release is sent: the
/// request returns the in-doubt error about the held flip, and the fence still stands. With the
/// faults cleared and the held flip released, it lands, and the object is published once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g2_unread_a_read_that_fails_while_a_flip_is_held_sends_no_release() {
    within(async {
        let unreadable = [
            ("the bucket marker", metadata::bucket_key(BUCKET)),
            (
                "the target's dirent",
                metadata::dirent_key(ROOT, "photos/object-1"),
            ),
        ];
        for (label, prefix) in unreadable {
            let rig = rig().await;
            let id = &rig.up.id;
            let (list, object) = two_parts(&rig).await;
            rig.up.store.script(
                vec![
                    OnCommit::Pass,
                    OnCommit::arm(Arm::FailGets(prefix), OnCommit::Hold),
                ],
                None,
            );

            let doubt = in_doubt_error(
                as_fence(rig.complete(&list).await),
                id,
                DoubtfulCommit::Flip { epoch: 1 },
                true,
            );

            assert!(doubt.fault_behind_fence.is_none(), "{label}: {doubt:?}");
            let commits = rig.up.store.take_commits();
            assert_eq!(
                commits.len(),
                2,
                "{label}: the fence, the held flip, and no release"
            );
            let (_, fence) = session_cas(&commits[0], id);
            assert_flip(&commits[1], &rig.up, &fence);
            assert_eq!(
                rig.up.session().await.0,
                fence,
                "{label}: the fence still stands"
            );
            assert_eq!(rig.target().await, None, "{label}: nothing published yet");
            rig.up.store.clear_read_faults();
            assert_eq!(
                rig.up.store.release_held().await,
                CommitOutcome::Committed,
                "{label}: the held flip lands"
            );
            assert_published_once(&rig, &list, &fresh_publication(&list), &object, &[]).await;
        }
    })
    .await;
}

// ─────────────── (G2-first) the first held outcome is the one reported ───────────────

/// **(G2-first) The first held outcome is the one reported.** A flip is held, and a later commit
/// of the request comes back unknown too before the request ends in doubt. The in-doubt error is
/// about the held outcome, the first that said `may_still_commit`, whatever came after it:
///
/// * a flat object: the next flip answers `may_still_commit: false`, unapplied, and the read
///   after it fails. The error says the commit may still be applied: an out-of-flight outcome
///   never hides a held one;
/// * the wide fixture: the round-1 flip, sent after the segment batch, is held; the round-2 flip,
///   resumed at the committer's count with no segment batch to send, is held too; the round-3
///   flip answers `Conflict` and the rounds run out. The error is about the round-1 outcome, a
///   commit of a round with a segment batch, not the later flip.
///
/// Released afterwards, the first held flip lands and the object is published once; a second
/// held flip then conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g2_first_the_first_held_outcome_is_the_one_reported() {
    within(async {
        let rig = rig().await;
        let id = &rig.up.id;
        let (list, object) = two_parts(&rig).await;
        let unread = OnCommit::arm(
            Arm::FailGets(MPU_PREFIX.to_vec()),
            OnCommit::Unknown {
                applied: false,
                may_still_commit: false,
            },
        );
        rig.up
            .store
            .script(vec![OnCommit::Pass, OnCommit::Hold, unread], None);

        let doubt = in_doubt_error(
            as_fence(rig.complete(&list).await),
            id,
            DoubtfulCommit::Flip { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            3,
            "the fence, the held flip, the unread flip"
        );
        let (_, fence) = session_cas(&commits[0], id);
        assert_eq!(rig.up.session().await.0, fence, "the fence still stands");
        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the held flip lands"
        );
        assert_published_once(&rig, &list, &fresh_publication(&list), &object, &[]).await;

        let staged = staged_wide().await;
        let rig = &staged.rig;
        let id = &rig.up.id;
        let mut plan = vec![OnCommit::Pass; 1 + SEGMENT_BATCHES];
        plan.extend([OnCommit::Hold, OnCommit::Hold]);
        rig.up.store.script(plan, Some(OnCommit::ConflictUnmoved));

        let doubt = in_doubt_error(
            as_fence(rig.complete(&staged.list).await),
            id,
            DoubtfulCommit::Publication { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + SEGMENT_BATCHES + STATED_PUBLISH_ROUNDS as usize,
            "the fence, the segment batch, one flip per round, and no release"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let moved = at_cursor(&fence, staged.planned);
        for flip in &commits[1 + SEGMENT_BATCHES..] {
            assert_flip(flip, &rig.up, &moved);
        }
        assert_eq!(
            rig.up.session().await.0,
            moved,
            "the fence at the committer's count"
        );
        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the first held flip lands"
        );
        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Conflict,
            "the second can no longer land"
        );
        let publication = fresh_publication(&staged.list);
        assert_published_once(rig, &staged.list, &publication, &staged.object(), &[]).await;
    })
    .await;
}

// ─────────────── (G2-settled) an unknown flip a read settled ───────────────

/// **(G2-settled) An unknown flip a read settled.** The first flip answers `CommitUnknownResult {
/// may_still_commit: false }`, unapplied, and the read after it finds the fence unchanged: that
/// flip did not land and never will, so nothing is in doubt any more. Every later flip answers
/// `Conflict` with the session unchanged until the [`STATED_PUBLISH_ROUNDS`] rounds run out. The
/// request then ends as one whose every flip lost does: it releases its fence and answers
/// `OperationAborted`, the session `Open@2` with the attempt given back, never the in-doubt error
/// that would leave the fence to the reaper.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g2_settled_an_unknown_flip_a_read_settled_ends_as_lost_flips_do() {
    within(async {
        let rig = rig().await;
        let (list, _) = two_parts(&rig).await;
        let mut plan = vec![
            OnCommit::Pass,
            OnCommit::Unknown {
                applied: false,
                may_still_commit: false,
            },
        ];
        plan.extend(vec![
            OnCommit::ConflictUnmoved;
            STATED_PUBLISH_ROUNDS as usize - 1
        ]);
        rig.up.store.script(plan, None);

        let outcome = rig.complete(&list).await;

        assert_eq!(refused(as_fence(outcome)), Refusal::OperationAborted);
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + STATED_PUBLISH_ROUNDS as usize + 1,
            "the fence, one flip per round, the release"
        );
        let (_, fence) = session_cas(&commits[0], &rig.up.id);
        let release = &commits[commits.len() - 1];
        for flip in &commits[1..commits.len() - 1] {
            assert_flip(flip, &rig.up, &fence);
        }
        assert_released_with_nothing_published(&rig, &commits[0], release).await;
    })
    .await;
}

// ─────────────── (G4-landed) a held segment batch that lands later ───────────────

/// **(G4-landed) A held segment batch that lands is settled by the read that finds it.** The
/// wide fixture, whose segment phase is one batch ([`SEGMENT_BATCHES`]). That batch is held, and
/// the read after it finds the fence at cursor 0, the bytes the batch requires, so it may still
/// land. The next round sends it again from cursor 0; just before that commit the held batch
/// lands, moving the cursor to the committer's count, and the bucket marker is removed. The batch
/// sent again answers `Conflict`, and the read after it finds the fence at the committer's count:
/// the held batch landed, so nothing is in doubt any more. The removed marker then ends the
/// request as it ends one with no doubt: one release, from that cursor, with the attempt still
/// spent and the segment obligation installed, and `NoSuchBucket`. Every `seg:` record was
/// written once, by the held batch, and that obligation names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g4_landed_a_held_segment_batch_that_lands_is_settled_by_the_read_that_finds_it() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let id = &rig.up.id;
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::Hold,
                OnCommit::write_first(bucket_removed(), OnCommit::land(OnCommit::Pass)),
            ],
            None,
        );

        let refusal = refused(as_fence(rig.complete(&staged.list).await));

        assert_eq!(refusal, Refusal::NoSuchBucket);
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            4,
            "the fence, the segment batch held, the segment batch again, the release"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let group = group_of(&fence);
        assert_eq!(
            required(&commits[1], &mpu_key(id)),
            Some(fence.clone()),
            "the held batch requires the fence at cursor 0"
        );
        assert_same_batch(&commits[2], &commits[1], "the segment batch sent again");
        let moved = at_cursor(&fence, staged.planned);
        assert_eq!(put_at(&commits[1], &mpu_key(id)), Some(moved.clone()));
        assert_released_charged(rig, &fence, &moved, &commits[3]).await;
        assert_eq!(
            rig.segments_of(&group).await,
            staged.planned as usize,
            "every record, written once, by the held batch"
        );
        assert_eq!(rig.target().await, None, "nothing published");
        rig.assert_every_segment_named().await;
    })
    .await;
}

// ─────────────── (G4-repin) a second held segment batch ───────────────

/// **(G4-repin) A second held segment batch moves what the doubt is kept against.** The deep
/// fixture: a segment phase of [`DEEP_SEGMENT_BATCHES`] batches. Round 1's first batch is held,
/// and the read after it finds the fence at cursor 0. Round 2 sends that batch again; it lands
/// and moves the cursor to `k`, strictly between 0 and the committer's count. Round 2's second
/// batch, which requires the session at `k`, is held too, and the bucket marker is removed just
/// before it. The read after it finds the fence at `k`. The first held batch can no longer land,
/// but the second requires exactly those bytes and still may: the doubt is now kept against `k`,
/// not cleared because the cursor left 0. So the removed marker sends no release: the request
/// returns the in-doubt error about the first held outcome, with the fence standing at `k`.
/// Released afterwards, the first held batch conflicts and the second lands, moving the cursor to
/// the committer's count, which a release from `k` would have raced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g4_repin_a_second_held_segment_batch_moves_what_the_doubt_is_kept_against() {
    within(async {
        let deep = planted_deep().await;
        let rig = &deep.rig;
        let id = &rig.up.id;
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::Hold,
                OnCommit::Pass,
                OnCommit::write_first(bucket_removed(), OnCommit::Hold),
            ],
            None,
        );

        let doubt = in_doubt_error(
            as_fence(rig.complete(&deep.list).await),
            id,
            DoubtfulCommit::Publication { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            4,
            "the fence, the first batch held, the first batch again, the second held, no release"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let group = group_of(&fence);
        assert_same_batch(&commits[2], &commits[1], "the first batch sent again");
        let landed = cursor_left(&commits[2], id);
        assert!(
            0 < landed && landed < deep.planned,
            "the first batch leaves the cursor mid-plan: {landed} of {}",
            deep.planned
        );
        let at_k = at_cursor(&fence, landed);
        assert_eq!(
            required(&commits[3], &mpu_key(id)),
            Some(at_k.clone()),
            "the second batch requires the session at k"
        );
        assert_eq!(
            cursor_left(&commits[3], id),
            deep.planned,
            "and ends the phase"
        );
        assert_eq!(rig.up.session().await.0, at_k, "the fence stands at k");
        assert_eq!(rig.segments_of(&group).await, landed as usize);

        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Conflict,
            "the first held batch can no longer land"
        );
        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the second still could, and does"
        );
        assert_eq!(
            rig.up.session().await.0,
            at_cursor(&fence, deep.planned),
            "the fence at the committer's count"
        );
        assert_eq!(
            rig.segments_of(&group).await,
            deep.planned as usize,
            "every record, each written once"
        );
    })
    .await;
}

// ─────────────── (G4-unbuilt) a flip that cannot be built under a held batch ───────────────

/// **(G4-unbuilt) A flip that cannot be built while a segment batch is held sends no release.** The
/// wide fixture, whose segment phase is one batch ([`SEGMENT_BATCHES`]). That batch is held, and
/// just after it the target name is bound to an inode at the last version
/// ([`bound_at_last_version`]). The read after the held batch finds the fence at cursor 0, the
/// bytes that batch requires, so it may still land. The next round's flip cannot be built
/// ([`PublicationError::VersionOverflow`]). Without a doubt that ends the request with one release
/// from cursor 0, which the held batch would race. So no release is sent: the request returns the
/// in-doubt error about the held round, and the fence stands at cursor 0. Released afterwards, the
/// held batch lands, moving the cursor to the committer's count and writing every `seg:` record
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g4_unbuilt_a_flip_that_cannot_be_built_while_a_segment_batch_is_held_sends_no_release() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let id = &rig.up.id;
        rig.up.store.script(
            vec![
                OnCommit::Pass,
                OnCommit::write_after(OnCommit::Hold, bound_at_last_version()),
            ],
            None,
        );

        let doubt = in_doubt_error(
            as_fence(rig.complete(&staged.list).await),
            id,
            DoubtfulCommit::Publication { epoch: 1 },
            true,
        );

        assert!(doubt.fault_behind_fence.is_none(), "{doubt:?}");
        let commits = rig.up.store.take_commits();
        assert_eq!(
            commits.len(),
            1 + SEGMENT_BATCHES,
            "the fence, the segment batch held, and no flip or release after it"
        );
        let (_, fence) = session_cas(&commits[0], id);
        let group = group_of(&fence);
        assert_eq!(
            required(&commits[1], &mpu_key(id)),
            Some(fence.clone()),
            "the held batch requires the fence at cursor 0"
        );
        assert_eq!(rig.up.session().await.0, fence, "the fence at cursor 0");
        assert_eq!(rig.segments_of(&group).await, 0, "no seg: record yet");

        assert_eq!(
            rig.up.store.release_held().await,
            CommitOutcome::Committed,
            "the held batch lands"
        );
        assert_eq!(
            rig.up.session().await.0,
            at_cursor(&fence, staged.planned),
            "the fence at the committer's count"
        );
        assert_eq!(
            rig.segments_of(&group).await,
            staged.planned as usize,
            "every record, written once"
        );
        assert_eq!(rig.target().await, Some(PUT_INODE), "the name as bound");
    })
    .await;
}

// ─────────────────────────────── the publication stamp ───────────────────────────────

/// `W_tombstone`, the custodian reaper's tombstone window (`wyrd_custodian`'s
/// `reaper::W_TOMBSTONE_MILLIS`), written out: this crate's tests do not depend on the custodian.
/// It is measured on the session clock from the publication stamp (`0016:2520`), so a stamp read
/// before the flip's send spends part of the window before the publication exists.
const W_TOMBSTONE: u64 = 120_000;

/// An [`Interference`] on one commit of the Complete under test: it records the session clock's
/// reading as the commit is sent, then moves that clock on by `by` before the store applies it —
/// the time the commit takes in the store, as the session clock sees it.
struct Takes {
    clock: ManualClock,
    by: u64,
    sent_at: Mutex<Option<u64>>,
}

impl Takes {
    fn new(clock: &ManualClock, by: u64) -> Arc<Self> {
        Arc::new(Self {
            clock: clock.clone(),
            by,
            sent_at: Mutex::new(None),
        })
    }

    /// The script step: this, then the commit applied unchanged.
    fn step(self: &Arc<Self>) -> OnCommit {
        self.then(OnCommit::Pass)
    }

    /// The script step: this, then `then`.
    fn then(self: &Arc<Self>, then: OnCommit) -> OnCommit {
        OnCommit::Run(Interfere(self.clone()), Box::new(then))
    }

    /// The session clock's reading as the commit was sent.
    fn sent_at(&self) -> u64 {
        self.sent_at.lock().unwrap().expect("the commit was sent")
    }
}

#[async_trait]
impl Interference for Takes {
    async fn run(&self, _store: &RedbMetadataStore) {
        *self.sent_at.lock().unwrap() = Some(self.clock.now_millis());
        self.clock.advance(self.by);
    }
}

/// `rig`'s Complete of `list` through the wrapper, its session clock reading `clock`.
async fn complete_on(
    rig: &Rig,
    list: &NamedParts,
    clock: &ManualClock,
) -> Result<CompleteOutcome, CompleteError> {
    complete_upload(
        &rig.up.store,
        &rig.up.id,
        &rig.up.request(list),
        &PUBLISH,
        || clock.now_millis(),
    )
    .await
}

/// The publication stamp `rig`'s `Completed` session record holds.
async fn stamp_of(rig: &Rig) -> u64 {
    let (_, session) = rig.up.session().await;
    let SessionState::Completed { completion, .. } = session.state() else {
        panic!("expected Completed, got {:?}", session.state());
    };
    completion.completed_at_millis
}

/// **A segment phase longer than `W_tombstone` does not spend the window (`0016:2520`).** A
/// segmented publication whose fence takes a second and whose segment batch takes
/// `W_tombstone + 1` on the session clock. The stamp the session record holds is no earlier than
/// the clock's reading after the last segment write — it is the reading at the flip's send — the
/// Complete answers it, and the identical retry straight after is answered `AlreadyCompleted`
/// with that publication, sending nothing, with the whole window left. A stamp read before the
/// segment phase would be `W_tombstone + 1` old the moment it was published: the reaper could end
/// the tombstone before the client could retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stamp_a_segment_phase_longer_than_w_tombstone_spends_none_of_the_window() {
    within(async {
        let staged = staged_wide().await;
        let rig = &staged.rig;
        let clock = ManualClock::new(COMPLETED_AT);
        let fence = Takes::new(&clock, 1_000);
        let segments = Takes::new(&clock, W_TOMBSTONE + 1);
        let flip = Takes::new(&clock, 0);
        rig.up
            .store
            .script(vec![fence.step(), segments.step(), flip.step()], None);

        let publication = published(complete_on(rig, &staged.list, &clock).await);

        assert_eq!(
            rig.up.store.take_commits().len(),
            2 + SEGMENT_BATCHES,
            "the fence, the segment batch, the flip"
        );
        let after_segments = segments.sent_at() + W_TOMBSTONE + 1;
        let stamp = stamp_of(rig).await;
        assert!(
            stamp >= after_segments,
            "stamped {stamp}, before the last segment write ended at {after_segments}"
        );
        assert_eq!(stamp, flip.sent_at(), "the reading at the flip's send");
        assert_eq!(
            publication.completed_at_millis, stamp,
            "the Complete answers the recorded stamp"
        );

        let again = complete_on(rig, &staged.list, &clock).await;
        let Ok(CompleteOutcome::AlreadyCompleted(recorded)) = again else {
            panic!("expected AlreadyCompleted, got {again:?}");
        };
        assert_eq!(recorded, publication, "the recorded publication");
        assert!(
            rig.up.store.take_commits().is_empty(),
            "the retry sends nothing"
        );
        assert_eq!(
            (stamp + W_TOMBSTONE).checked_sub(clock.now_millis()),
            Some(W_TOMBSTONE),
            "the whole window is left for the retry"
        );
    })
    .await;
}

/// **A flip the store holds for `D` is stamped at its send, and leaves `W_tombstone − D`.** A flat
/// publication whose fence takes a second and whose flip the store holds for `D`, three quarters
/// of `W_tombstone`, before it commits. The stamp is the session clock's reading immediately
/// before the flip's send — not the one the request started at, not one after the commit — and
/// the Complete answers it. The identical retry straight after is answered `AlreadyCompleted`
/// with that publication, sending nothing, and the window left on the session clock is
/// `W_tombstone − D`, no less: the flip's latency is the only part of it spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stamp_a_delayed_flip_is_stamped_at_its_send_and_leaves_the_window_less_the_delay() {
    within(async {
        const DELAY: u64 = W_TOMBSTONE / 4 * 3;
        let rig = rig().await;
        let (list, _) = two_parts(&rig).await;
        let clock = ManualClock::new(COMPLETED_AT);
        let started = clock.now_millis();
        let fence = Takes::new(&clock, 1_000);
        let flip = Takes::new(&clock, DELAY);
        rig.up.store.script(vec![fence.step(), flip.step()], None);

        let publication = published(complete_on(&rig, &list, &clock).await);

        assert_eq!(
            rig.up.store.take_commits().len(),
            2,
            "the fence and the flip"
        );
        let stamp = stamp_of(&rig).await;
        assert_eq!(
            stamp,
            flip.sent_at(),
            "the reading immediately before the flip's send"
        );
        assert!(
            stamp > started && stamp < clock.now_millis(),
            "neither the reading the request started at ({started}) nor one after the commit \
             ({}): {stamp}",
            clock.now_millis()
        );
        assert_eq!(
            publication.completed_at_millis, stamp,
            "the Complete answers the recorded stamp"
        );

        let again = complete_on(&rig, &list, &clock).await;
        let Ok(CompleteOutcome::AlreadyCompleted(recorded)) = again else {
            panic!("expected AlreadyCompleted, got {again:?}");
        };
        assert_eq!(recorded, publication, "the recorded publication");
        assert!(
            rig.up.store.take_commits().is_empty(),
            "the retry sends nothing"
        );
        assert_eq!(
            (stamp + W_TOMBSTONE).checked_sub(clock.now_millis()),
            Some(W_TOMBSTONE - DELAY),
            "the window left is W_tombstone − D, no less"
        );
    })
    .await;
}

/// **A flip that landed answered unknown is matched by the record it sent, its stamp the
/// reading at its send.** A flat publication whose flip the store applies and answers
/// `CommitUnknownResult` (either `may_still_commit`) while the session clock moves on by
/// `W_tombstone / 4`. The read after it finds the `Completed` record the flip put — stamped at the
/// flip's send — and the Complete answers `Published` with that publication, sending nothing
/// after the flip. The record kept for the flip in doubt is the one built for the stamp sent; a
/// record built for any other reading of the clock would not match what landed, and the request
/// would answer `AlreadyCompleted` instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stamp_a_landed_flip_answered_unknown_is_matched_by_the_record_it_sent() {
    within(async {
        for may_still_commit in [false, true] {
            let rig = rig().await;
            let (list, object) = two_parts(&rig).await;
            let clock = ManualClock::new(COMPLETED_AT);
            let fence = Takes::new(&clock, 1_000);
            let flip = Takes::new(&clock, W_TOMBSTONE / 4);
            let landed = OnCommit::Unknown {
                applied: true,
                may_still_commit,
            };
            rig.up
                .store
                .script(vec![fence.step(), flip.then(landed)], None);

            let outcome = complete_on(&rig, &list, &clock).await;

            let Ok(CompleteOutcome::Published(publication)) = outcome else {
                panic!("may_still_commit={may_still_commit}: expected Published, got {outcome:?}");
            };
            assert_eq!(
                rig.up.store.take_commits().len(),
                2,
                "may_still_commit={may_still_commit}: the fence, the flip, and nothing after"
            );
            let stamp = stamp_of(&rig).await;
            assert_eq!(
                stamp,
                flip.sent_at(),
                "may_still_commit={may_still_commit}: the reading at the flip's send"
            );
            assert_eq!(
                publication.completed_at_millis, stamp,
                "may_still_commit={may_still_commit}: the Complete answers the recorded stamp"
            );
            let expected = Publication {
                completed_at_millis: stamp,
                ..fresh_publication(&list)
            };
            assert_eq!(publication, expected, "may_still_commit={may_still_commit}");
            assert_eq!(rig.read(FRESH_INODE).await, object, "byte for byte");
        }
    })
    .await;
}
