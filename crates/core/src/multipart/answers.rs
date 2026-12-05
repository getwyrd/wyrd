use super::*;

// ===========================================================================
// 11. The multipart ETag and the Complete request identity (`0016:894-1037`; the
//     composition ADR-0047 deferred, `0016:3064-3070`, ADR-0047:73-89, `:112`)
// ===========================================================================

/// The named-part list a Complete sent, validated as the **one** order both digests below are
/// defined over: at least one part, strictly ascending part numbers, none named twice.
///
/// It **refuses** any other list ([`RecordError::NoPartsNamed`],
/// [`RecordError::PartsOutOfOrder`], [`RecordError::DuplicatePart`]) and never sorts it:
/// ascending part numbers are a Complete *validation* (`0016:707`, `:994`), so the order a
/// valid request names is already the canonical one, and a sort would compose — and
/// fingerprint — an assembly in an order the client never sent. It hands the same slice back,
/// so "the parts the client named" means one thing to both digests.
fn canonical_named_parts(
    named: &[(PartNumber, Digest)],
) -> Result<&[(PartNumber, Digest)], RecordError> {
    if named.is_empty() {
        return Err(RecordError::NoPartsNamed);
    }
    for ((previous, _), (current, _)) in named.iter().zip(named.iter().skip(1)) {
        let (part_number, previous) = (current.get(), previous.get());
        match part_number.cmp(&previous) {
            Ordering::Greater => {}
            Ordering::Equal => return Err(RecordError::DuplicatePart { part_number }),
            Ordering::Less => {
                return Err(RecordError::PartsOutOfOrder {
                    part_number,
                    previous,
                })
            }
        }
    }
    Ok(named)
}

/// A composed **multipart ETag**, `<64 lowercase hex>-<N>`: the value [`multipart_etag`]
/// computes, a [`Completion`] records, and an identical retry is answered with.
///
/// A validated type rather than a `String`: the only ways to obtain one are to compose it
/// ([`multipart_etag`]) or to parse its one canonical spelling ([`MultipartEtag::parse`]), so
/// `N` is always in `[1, MAX_PART_NUMBER]` and the text form round-trips byte for byte. A
/// second spelling of one ETag would be a second identity for one object, and a record
/// carrying it would be one that a whole-record CAS on its exact bytes (`0016:555-558`) could
/// never match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MultipartEtag {
    pub(super) composed: Digest,
    pub(super) parts: u32,
}

impl MultipartEtag {
    /// The validating parser, the exact inverse of [`fmt::Display`]: 64 lowercase-hex
    /// characters, one `-`, then the count `N` in **canonical** decimal (no sign, no leading
    /// zero) within `[1, MAX_PART_NUMBER]`.
    ///
    /// Each rule has its own error: a hex half that is not a digest is
    /// [`RecordError::DigestNotHex`]; a missing separator or a non-canonical count is
    /// [`RecordError::MultipartEtagMalformed`]; and a canonical count outside the range — zero,
    /// one past [`MAX_PART_NUMBER`], or one wider than any integer type — is
    /// [`RecordError::EtagPartCountOutOfRange`], never "malformed".
    pub fn parse(text: &str) -> Result<Self, RecordError> {
        let malformed = || RecordError::MultipartEtagMalformed {
            etag: text.to_string(),
        };
        let (hex, count) = text.split_once('-').ok_or_else(malformed)?;
        let composed = Digest::from_hex(hex)?;
        if !is_canonical_decimal(count) {
            return Err(malformed());
        }
        // The count is canonical, so a failed `u32` parse can only be an overflow — a count
        // past `u32::MAX`, hence past `MAX_PART_NUMBER` — and it gets the same range error.
        let parts = count
            .parse::<u32>()
            .ok()
            .filter(|parts| (1..=MAX_PART_NUMBER).contains(parts))
            .ok_or_else(|| RecordError::EtagPartCountOutOfRange {
                count: count.to_string(),
            })?;
        Ok(Self { composed, parts })
    }

    /// The SHA-256 over the parts' raw digests in part order — the hex half.
    pub const fn composed(&self) -> Digest {
        self.composed
    }

    /// `N`: how many parts the object was assembled from — the `-N` suffix.
    pub const fn parts(&self) -> u32 {
        self.parts
    }
}

impl fmt::Display for MultipartEtag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.composed, self.parts)
    }
}

impl Serialize for MultipartEtag {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for MultipartEtag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(DeError::custom)
    }
}

/// The **multipart ETag** — the composition this module settles on ADR-0047's basis, which
/// closed the digest algorithm and deferred only the composition to the multipart slice
/// (`docs/design/adr/0047-object-metadata-model.md:73-89`, `:112`; `0016:3064-3070`):
///
/// ```text
/// etag = lowercase_hex( SHA-256( d_1 || d_2 || ... || d_N ) ) + "-" + N
/// ```
///
/// `d_i` is the **raw 32-byte** digest of the *i*-th part the Complete named — never its hex
/// text, with no separator and no part number mixed in — in the list's own order, which
/// `canonical_named_parts` requires to be strictly ascending; `N` is how many parts the list
/// names, not the highest part number. The value is therefore a pure function of the recorded
/// part digests and their order, so a retry naming the same parts re-derives the same ETag —
/// the one property the commit protocol needs from it (`0016:3066-3069`).
///
/// **Never MD5.** S3's own multipart ETag is an MD5 of MD5s; ADR-0047 rejected re-opening the
/// dependency wall for a legacy equality S3 itself does not guarantee, and clients compare the
/// value only for equality.
///
/// A list that is empty, not strictly ascending, or names a part twice is a typed error —
/// never an ETag over a sorted or de-duplicated copy of it.
pub fn multipart_etag(named: &[(PartNumber, Digest)]) -> Result<MultipartEtag, RecordError> {
    let named = canonical_named_parts(named)?;
    let composed = Digest::sha256(|hasher| {
        for (_, digest) in named {
            hasher.update(digest.as_bytes());
        }
    });
    let parts = u32::try_from(named.len())
        .expect("a strictly ascending list of part numbers is at most MAX_PART_NUMBER long");
    Ok(MultipartEtag { composed, parts })
}

/// The **request identity** a `Completed` tombstone answers a retry on (`0016:898-908`): a
/// SHA-256 over the `(part_number, digest)` pairs the Complete named, in its order —
///
/// ```text
/// fingerprint = SHA-256( be32(n_1) || d_1 || be32(n_2) || d_2 || ... || be32(n_N) || d_N )
/// ```
///
/// with `be32(n_i)` the part number as 4 big-endian bytes and `d_i` its raw 32-byte digest.
/// Every pair is the same 36 bytes wide, so two different lists never share a preimage.
///
/// Separate from [`multipart_etag`] on purpose: the ETag hashes the digests alone, so two
/// assemblies of the same bodies under **different part numbers** share an ETag. The
/// fingerprint mixes the numbers in, so a client reusing a consumed upload id with a
/// different list is answered `NoSuchUpload` — never told *its* assembly succeeded while the
/// store holds another one.
///
/// It refuses exactly the lists [`multipart_etag`] refuses, with the same errors (both go
/// through `canonical_named_parts`), so no identity is ever taken of a request that could not
/// have been published.
pub fn complete_fingerprint(named: &[(PartNumber, Digest)]) -> Result<Digest, RecordError> {
    let named = canonical_named_parts(named)?;
    Ok(Digest::sha256(|hasher| {
        for (part_number, digest) in named {
            hasher.update(part_number.get().to_be_bytes());
            hasher.update(digest.as_bytes());
        }
    }))
}

// ===========================================================================
// 12. Typed outcomes — every answer is a value, never "an error", and none names an HTTP
//     status (`0016:969-978`; the S3 status/XML mapping is #508's)
// ===========================================================================
//
// No enum in this section or the next is `#[non_exhaustive]`, deliberately. Every consumer is
// in this workspace (`publish = false`), and each protocol gateway maps these values onto its
// own wire answers: a new variant must break every such mapping at compile time, never fall
// into a `_ =>` arm that answers it with a silently wrong status.

/// Why a part a Complete named is invalid (`0016:993-999`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidPart {
    /// The named part has no `part:` record — never committed, or superseded.
    Absent,
    /// The named part's recorded digest is not the one the client named.
    DigestMismatch,
    /// The named part numbers are not strictly ascending — out of order, or one named twice
    /// (the protocol answer to [`RecordError::PartsOutOfOrder`] and
    /// [`RecordError::DuplicatePart`]).
    OutOfOrder,
}

/// Which ceiling produced a backpressure refusal — designed behaviour, not a failure
/// (`0016:130-136`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backpressure {
    /// The fleet admission ledger is at its stored `max_sessions`.
    SessionCap {
        /// The live session count the ledger records.
        count: u64,
        /// The limit **the ledger** was checked against — never a local derivation.
        max_sessions: u64,
    },
    /// Every `MAX_INFLIGHT_PARTS` slot index of this session is taken — by live parts, or by
    /// the residue of parts that crashed mid-stream and never released their slot
    /// (`0016:349`, F11a).
    InflightParts {
        /// The size of the session's slot key space.
        max_inflight_parts: u32,
    },
    /// The create spent its contention budget ([`Budget::admission_cas_attempts`] of the profile
    /// in effect): it lost or could not settle this many of its admission commits. Each loss is
    /// the ledger moving, an outcome the store could not report, or (on TiKV) a lock another
    /// writer held with nothing moved.
    AdmissionContention {
        /// Attempts spent.
        attempts: u32,
    },
}

/// A **typed** protocol answer other than success. #508 maps each to its S3 status and error
/// code; this module pins the answers and names no status code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// No session can serve this request: the upload id is unknown, the session has left the
    /// states this verb acts on (which, per verb, is [`answer`]'s table, `0016:972-978`), or it
    /// already completed a **different** assembly.
    NoSuchUpload,
    /// The target bucket has no `bucket:` record (ADR-0046 §4).
    NoSuchBucket,
    /// A conflicting operation on the upload intervened, and the client may retry:
    ///
    /// * the session is fenced into `Completing` by a publisher that still owns it. There is
    ///   **no** client path that resumes a `Completing` session (`0016:980-986`);
    /// * or a part attempt lost its commit while the session stayed, or came back, `Open`
    ///   ([`commit::commit_part`], `0016:1597-1647`): a rival attempt for the **same part
    ///   number** committed first, a repair rewrote the prior part record a re-upload required,
    ///   or a Complete fenced the session and rolled it back to a newer `Open` epoch between the
    ///   attempt's last renewal and its commit (`0016:1607-1620`). What the attempt staged was
    ///   compensated in one batch (its chunks owed to a `retire:bytes:` obligation, its slot
    ///   released, its owned entries deleted), so the session is still usable and the client
    ///   may upload the part again.
    OperationAborted,
    /// The named-part list is invalid (`0016:993-999`): a named part is absent from the frozen
    /// part set or carries another digest, or the part numbers are not strictly ascending. The
    /// fence is **released** before this is answered, so a client typo never wedges a session.
    InvalidPart {
        /// The offending part number.
        part_number: PartNumber,
        /// What was wrong with it.
        reason: InvalidPart,
    },
    /// A part, or the session's cumulative staged chunks, is past a ceiling the protocol
    /// enforces by **refusal** rather than by an over-envelope commit. The session stays
    /// usable and abortable, and anything already staged is compensated.
    EntityTooLarge {
        /// The chunk count the request would have installed.
        chunks: u64,
        /// The ceiling it crossed.
        limit: u64,
    },
    /// A session that does not fit the value ceiling every backend inherits ([`MAX_VALUE_BYTES`]):
    /// `bytes` is the value that would cross it, past `limit`. Two verbs answer it.
    ///
    /// * **Create**: the session it asked for could not reach every later state inside the
    ///   ceiling. `bytes` is the widest encoding its record can reach in any later state
    ///   (`Completing` carries the object name, JSON escapes included, twice; `Completed` carries
    ///   a fixed payload that is wider for a short name). Refused before any read or write,
    ///   because a session admitted at `Open` that could not later be fenced would hold its
    ///   admission slot forever (#894).
    /// * **Complete**: a part set its flip installs inside one obligation value, the published
    ///   parts' `retire:records:{parts}` or the unnamed parts' `retire:bytes:{parts}`, encodes
    ///   past the ceiling, so that flip could never land (#842). `bytes` is the obligation's
    ///   stored value, `{"parts":…}`, not the bare set. Part numbers spread past S3's range (1 to
    ///   10,000) are what reach it. Answered with nothing written when the set read before the
    ///   fence is already too large, and otherwise against the set the fence froze, with that
    ///   fence released and its attempt given back, so the session stays `Open` and can still be
    ///   aborted ([`complete`], #1011). The ceiling here is [`RETIRE_VALUE_CEILING`], which keeps
    ///   room for the drain's cursor (#1061).
    SessionTooLarge {
        /// The value that would cross the ceiling, in bytes: the widest encoding the session's
        /// record could reach (Create), or the part-set obligation's (Complete).
        bytes: u64,
        /// The ceiling it crosses: [`MAX_VALUE_BYTES`] (Create) or [`RETIRE_VALUE_CEILING`]
        /// (Complete).
        limit: u64,
    },
    /// Designed backpressure.
    SlowDown {
        /// Which ceiling engaged.
        pressure: Backpressure,
    },
    /// This process's [`Budget`] disagrees with the one stored in `mpuctl`, so it **refuses
    /// to admit and alarms** rather than silently deferring to either value (`0016:348`).
    ProfileSkew {
        /// What this process derives from its own configuration.
        local: Budget,
        /// What the ledger records.
        ledger: Budget,
    },
    /// The session has spent all `MAX_COMPLETE_ATTEMPTS` fences; its only exit is Abort
    /// (`0016:1477`).
    CompleteAttemptsExhausted,
}

/// What a publication established — a winning flip's, or the one a `Completed` tombstone
/// recorded and hands back to an identical retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    /// The inode the object key resolves to.
    pub inode: InodeId,
    /// The version the flip recorded — `prior.version + 1` computed from the **re-read**
    /// prior at that attempt, never a fence-frozen number (`0016:925-932`).
    pub version: u64,
    /// The published object's ETag, `-N` suffix included — what the client is answered.
    pub etag: MultipartEtag,
    /// When the flip landed (logical milliseconds).
    pub completed_at_millis: u64,
}

impl Publication {
    /// The publication a `Completed` tombstone recorded, field for field. The ETag is the
    /// recorded one, never recomputed: the part records it was composed from may already be
    /// retired (see [`Completion`]).
    pub fn of(completion: &Completion) -> Self {
        Self {
            inode: completion.inode,
            version: completion.version,
            etag: completion.etag,
            completed_at_millis: completion.completed_at_millis,
        }
    }
}

/// What `CreateMultipartUpload` answers ([`create::create_session`], #894) — named here so the
/// create answers in this vocabulary rather than inventing its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOutcome {
    /// A session record and its `seggrp:` reservation are durable and the admission counter
    /// has been incremented exactly once.
    Created {
        /// The session's id.
        upload_id: UploadId,
    },
    /// A typed refusal.
    Refused(Refusal),
}

/// What a slot reservation answers (#657).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReserveOutcome {
    /// An in-flight slot index is held by this attempt.
    Reserved {
        /// The index claimed.
        index: SlotIndex,
        /// The attempt holding it.
        attempt_id: AttemptId,
    },
    /// A typed refusal.
    Refused(Refusal),
}

/// What `UploadPart` answers once a part body has been staged and validated (#657) — the
/// body half of the verb; the *lifecycle* half (whether the session may accept a part at all)
/// is [`UploadPartAnswer`], decision 3's table cell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadPartOutcome {
    /// The part is durable: its `part:` + `psum:` records exist, its slot is released and its
    /// owned `sidx:` entries are gone — all in one batch.
    Committed {
        /// The part number.
        part_number: PartNumber,
        /// Its content digest.
        digest: Digest,
    },
    /// A typed refusal. Anything this attempt staged has been **compensated** whenever the
    /// session was still live enough to own the cleanup.
    Refused(Refusal),
}

/// What `CompleteMultipartUpload` answers once its named-part list has been validated against
/// the frozen part set (#658) — the assembly half of the verb; the *lifecycle* half is
/// [`CompleteAnswer`], decision 3's table cell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompleteOutcome {
    /// The object is published: this call's flip won.
    Published(Publication),
    /// A `Completed` tombstone answered an **identical** retry inside its window, with the
    /// **recorded** publication (`0016:898-908`).
    AlreadyCompleted(Publication),
    /// A typed refusal; nothing was published and the session is not left fenced.
    Refused(Refusal),
}

/// What `AbortMultipartUpload` answers ([`abort::abort_session`], #895) — the body half of the
/// verb; the *lifecycle* half is [`AbortAnswer`], decision 3's table cell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AbortOutcome {
    /// The fence landed: the session is `Aborting` and its teardown obligation is durable.
    /// **This is the response** — byte reclamation is the drain's, asynchronously and in
    /// bounded batches, so a 10,000-part teardown never rides inside one request
    /// (`0016:1000-1003`).
    Fenced,
    /// The session was already `Aborting` — idempotent success.
    AlreadyAborting,
    /// A typed refusal.
    Refused(Refusal),
}

// ===========================================================================
// 13. Decision 3 — the verb × state answer table, as total pure functions
//     (`0016:894-1037`, the table at `0016:969-978`)
// ===========================================================================

/// The five multipart verbs decision 3 answers (`0016:969-978`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verb {
    /// Stage one part's bytes against an `Open` session.
    UploadPart,
    /// Fence and assemble the named parts into the published object.
    CompleteMultipartUpload,
    /// Fence for teardown without publishing.
    AbortMultipartUpload,
    /// List the parts staged (or frozen) under one session.
    ListParts,
    /// List the fleet's in-progress sessions.
    ListMultipartUploads,
}

impl Verb {
    /// Every verb the table answers, in its row order, so a caller or test can enumerate the
    /// product without re-deriving it. The compiler does not check this list; it checks
    /// [`answer`], whose match is exhaustive, so a new verb cannot compile until it is answered
    /// there — and the one answering it there adds it here.
    pub const ALL: [Self; 5] = [
        Self::UploadPart,
        Self::CompleteMultipartUpload,
        Self::AbortMultipartUpload,
        Self::ListParts,
        Self::ListMultipartUploads,
    ];
}

/// What `UploadPart` answers in a state (`0016:974`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadPartAnswer {
    /// The session is `Open`: the part is accepted.
    Accepted,
    /// A typed refusal.
    Refused(Refusal),
}

/// What `CompleteMultipartUpload` answers in a state (`0016:975`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompleteAnswer {
    /// The session is `Open`: this call may fence and publish.
    Fences,
    /// A `Completed` tombstone whose recorded `complete_fingerprint` **matches** the
    /// request's: the identical retry is answered with the **recorded** publication — its
    /// ETag exactly as the original Complete answered it (`0016:898-908`).
    AlreadyCompleted(Publication),
    /// A typed refusal.
    Refused(Refusal),
}

/// What `AbortMultipartUpload` answers in a state (`0016:976`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AbortAnswer {
    /// The session is `Open`: the fence commit **is** the response.
    Fences,
    /// The session is already `Aborting`: idempotent success.
    AlreadyAborting,
    /// A typed refusal.
    Refused(Refusal),
}

/// What `ListParts` answers in a state (`0016:977`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListPartsAnswer {
    /// The session is `Open`: the still-growing part set.
    OpenSet,
    /// The session is `Completing`: the frozen part set the fence read.
    FrozenSet,
    /// A typed refusal.
    Refused(Refusal),
}

/// Whether `ListMultipartUploads` lists a session in a state (`0016:978`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListUploadsAnswer {
    /// In progress (`Open` or `Completing`): listed.
    Listed,
    /// Not in progress (`Aborting`, `Completed`, or no record): not listed.
    NotListed,
}

/// One cell of decision 3's table, so the whole verb × state product can be enumerated
/// through a single entry point ([`answer`]) and asserted **total**.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// `UploadPart`'s answer.
    UploadPart(UploadPartAnswer),
    /// `CompleteMultipartUpload`'s answer.
    Complete(CompleteAnswer),
    /// `AbortMultipartUpload`'s answer.
    Abort(AbortAnswer),
    /// `ListParts`' answer.
    ListParts(ListPartsAnswer),
    /// `ListMultipartUploads`'s answer.
    ListUploads(ListUploadsAnswer),
}

/// What `UploadPart` answers against `state` (`None` = the record is absent).
///
/// A part accepted after the fence would be invisible to the publication that already read
/// the set — a silently lost part — so every state but `Open` refuses (`0016:1030`).
pub fn upload_part_answer(state: Option<&SessionState>) -> UploadPartAnswer {
    match state {
        Some(SessionState::Open {}) => UploadPartAnswer::Accepted,
        Some(
            SessionState::Completing { .. }
            | SessionState::Aborting {}
            | SessionState::Completed { .. },
        )
        | None => UploadPartAnswer::Refused(Refusal::NoSuchUpload),
    }
}

/// What `CompleteMultipartUpload` answers against `state` (`None` = the record is absent),
/// for a request whose named parts fingerprint to `request_fingerprint` — `None` when the
/// request has no valid named-part list to fingerprint ([`complete_fingerprint`] refused it),
/// which can match no recorded fingerprint.
///
/// The tombstone cell is the one 0016 spends most words on, and the **only** cell with a
/// condition: within its window a `Completed` session answers the recorded publication when
/// the request's fingerprint matches the recorded one, and `NoSuchUpload` otherwise — the
/// honest answer, since the upload id is consumed and no session exists that could publish
/// the assembly being asked for (`0016:898-908`).
///
/// **The one function [`answer`] delegates to for this verb**, never a second inline copy of
/// the same table: a duplicate would let a fix to one copy leave the other's cell silently
/// wrong.
pub fn complete_answer(
    state: Option<&SessionState>,
    request_fingerprint: Option<&Digest>,
) -> CompleteAnswer {
    match state {
        Some(SessionState::Open {}) => CompleteAnswer::Fences,
        Some(SessionState::Completing { .. }) => CompleteAnswer::Refused(Refusal::OperationAborted),
        Some(SessionState::Completed { completion, .. })
            if request_fingerprint == Some(&completion.complete_fingerprint) =>
        {
            CompleteAnswer::AlreadyCompleted(Publication::of(completion))
        }
        Some(SessionState::Aborting {} | SessionState::Completed { .. }) | None => {
            CompleteAnswer::Refused(Refusal::NoSuchUpload)
        }
    }
}

/// What `AbortMultipartUpload` answers against `state` (`None` = the record is absent).
///
/// A `Completing` session refuses an Abort with `OperationAborted`, as it does a Complete: an
/// Abort that could preempt a live publisher would race the flip it is fencing against
/// (`0016:976`, `:980-986`).
pub fn abort_answer(state: Option<&SessionState>) -> AbortAnswer {
    match state {
        Some(SessionState::Open {}) => AbortAnswer::Fences,
        Some(SessionState::Completing { .. }) => AbortAnswer::Refused(Refusal::OperationAborted),
        Some(SessionState::Aborting {}) => AbortAnswer::AlreadyAborting,
        Some(SessionState::Completed { .. }) | None => AbortAnswer::Refused(Refusal::NoSuchUpload),
    }
}

/// What `ListParts` answers against `state` (`None` = the record is absent).
pub fn list_parts_answer(state: Option<&SessionState>) -> ListPartsAnswer {
    match state {
        Some(SessionState::Open {}) => ListPartsAnswer::OpenSet,
        Some(SessionState::Completing { .. }) => ListPartsAnswer::FrozenSet,
        Some(SessionState::Aborting {} | SessionState::Completed { .. }) | None => {
            ListPartsAnswer::Refused(Refusal::NoSuchUpload)
        }
    }
}

/// Whether `ListMultipartUploads` lists a session in `state` (`None` = the record is
/// absent). A session the reaper fenced at `W_session` is `Aborting`, so it drops out of the
/// listing — the S3-visible signal that the upload expired (`0016:988-991`).
pub fn list_uploads_answer(state: Option<&SessionState>) -> ListUploadsAnswer {
    match state {
        Some(SessionState::Open {} | SessionState::Completing { .. }) => ListUploadsAnswer::Listed,
        Some(SessionState::Aborting {} | SessionState::Completed { .. }) | None => {
            ListUploadsAnswer::NotListed
        }
    }
}

/// Decision 3's answer table (`0016:969-978`) as **one total pure function** over the 5-verb
/// × 5-state product — `Open` / `Completing` / `Aborting` / `Completed` / absent.
///
/// `request_fingerprint` is consulted **only** for the one conditional cell
/// (`CompleteMultipartUpload` against a `Completed` tombstone) and ignored everywhere else, so
/// the function can be called uniformly over the whole product.
///
/// Every match below and in the per-verb functions is exhaustive, with no wildcard arm, so
/// answering a new verb or state is a compile-time obligation rather than a silent gap.
pub fn answer(
    verb: Verb,
    state: Option<&SessionState>,
    request_fingerprint: Option<&Digest>,
) -> Answer {
    match verb {
        Verb::UploadPart => Answer::UploadPart(upload_part_answer(state)),
        Verb::CompleteMultipartUpload => {
            Answer::Complete(complete_answer(state, request_fingerprint))
        }
        Verb::AbortMultipartUpload => Answer::Abort(abort_answer(state)),
        Verb::ListParts => Answer::ListParts(list_parts_answer(state)),
        Verb::ListMultipartUploads => Answer::ListUploads(list_uploads_answer(state)),
    }
}
