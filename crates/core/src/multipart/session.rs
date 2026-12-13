use super::*;

// ===========================================================================
// 6. The session record — the `mpu:<upload-id>` value (`0016:350`)
// ===========================================================================

/// The target dirent identity a `Completing` session's fence will flip: parent bucket inode +
/// object name — **never** a frozen inode id (`0016:350`, `:561-563`), plus the `Completing`
/// fence epoch `E`: the attempt's epoch within the session's segment group, so the group this
/// attempt writes is the session's own `segment_nonce` at `E`
/// ([`SessionRecord::attempt_segment_group`]). It carries no nonce of its own — the session
/// names its nonce once, in every state. Stamped onto the session record the moment it fences
/// into `Completing`.
///
/// A plain value with no invariant of its own: its component types ([`InodeId`], `String`,
/// `u64`) each validate their own shape, and the **identity** it must hold against the session
/// that carries it — parent/name/epoch must agree with the session's own — is a cross-record
/// relation, checked in [`SessionRecord`]'s own decode (legs 1c, 1c-epoch), not here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishTarget {
    /// The bucket inode the publish will bind the name under.
    pub parent: InodeId,
    /// The object name the publish will bind.
    pub name: String,
    /// The `Completing` fence epoch this attempt is writing under.
    pub epoch: u64,
}

/// What a `Completed` session's fence actually published (`0016:350`): the generation it
/// created or superseded, and a fingerprint of the *ordered* `(part_number, digest)` list the
/// winning Complete named, so a retried `CompleteMultipartUpload` against the same upload id
/// can be told apart from a genuinely different assembly (iteration-10 finding 9).
///
/// This record is the **only** source of a retry's answer: by the time a tombstone answers,
/// its `retire:records:` obligation may have deleted every `part:` record the ETag was
/// composed from (`0016:964-968`), so nothing is left to recompute it from. The ETag is
/// therefore stored **whole** — the composed [`MultipartEtag`], `-N` suffix included — and
/// handed back verbatim ([`Publication::of`]); a bare digest would make a retry answer an
/// ETag the original Complete never returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    /// The published inode.
    pub inode: InodeId,
    /// The published generation's version.
    pub version: u64,
    /// The published object's ETag, exactly as the winning Complete answered it: the
    /// [`multipart_etag`] composition (ADR-0047's SHA-256 basis — never MD5), validated
    /// against its grammar at decode (`0016:3064-3070`: "the value is in any case recorded
    /// in the `Completed` session record").
    pub etag: MultipartEtag,
    /// When the flip landed (logical milliseconds).
    pub completed_at_millis: u64,
    /// The [`complete_fingerprint`] of the named-part list the winning Complete sent.
    pub complete_fingerprint: Digest,
}

/// A session's lifecycle state (`0016:350`, the state machine at `:528-602`) — decoded on its
/// own, independent of the rest of [`SessionRecord`], so a malformed state shape is attributed
/// before any cross-field identity check runs (the Defect field's "each validating inside its
/// own `Deserialize`").
///
/// Only `Completing` carries the fence stamps — `0016:350` states them as landing "on
/// Completing also": `fenced_at_millis`, `segments_written` and `publish_target`. A value
/// carrying one under any other state, or missing one while claiming `Completing`, is a
/// decode error, never a silently-defaulted value (leg 1j; `0016:403-415` names this exact
/// example: a `Completing`-only `fenced_at_millis` on an `Open` session). Derived
/// `Deserialize` gives both directions for free: a struct variant with required fields
/// rejects a value missing one, and `deny_unknown_fields` on the enum rejects a field that
/// does not belong to the resolved variant — including one that belongs to a *different*
/// variant, which is exactly the forbidden-field case leg 1j demonstrates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum SessionState {
    /// Accepting `UploadPart`s; no write to this record.
    ///
    /// **Deliberately a zero-field struct variant, not a unit variant.** Serde's generated
    /// `Deserialize` for an internally-tagged **unit** variant does not consult the rest of
    /// the map at all once the tag matches, so a stray sibling field is silently ignored even
    /// under the enum's own `deny_unknown_fields` — verified against this exact serde version
    /// before relying on it (a unit `Open` let `{"kind":"Open","fenced_at_millis":9}` decode).
    /// An empty struct variant does not have that gap: it goes through the same
    /// per-field-name check every non-empty variant does, so an unexpected sibling is
    /// `unknown field`, which is what leg 1j needs.
    Open {},
    /// Fenced for `Complete`: segments are being written (or awaiting the flip) at `epoch`.
    Completing {
        /// When the fence landed (logical milliseconds); `W_completing` is measured from it.
        fenced_at_millis: u64,
        /// The segment-write cursor (`0016` §3). Bounded at decode by the `seg:` key
        /// grammar's [`crate::metadata::MAX_SEGMENT_INDEX`]` + 1` — see
        /// [`RecordError::SegmentCursorUnaddressable`].
        segments_written: u32,
        /// The dirent identity and fence epoch this attempt is publishing under.
        publish_target: PublishTarget,
    },
    /// Fenced for teardown without publishing; draining. Same zero-field-variant reasoning as
    /// `Open`.
    Aborting {},
    /// Published; draining.
    Completed {
        /// What the fence actually published.
        completion: Completion,
        /// An operator's authorization to end this tombstone without its window
        /// (`wyrd mpu expire`, FU-6's second verb, [`expire::operator_expire`]; `0016:1905-1908`,
        /// the `operator_expiry_authorized` term of `0016:2211-2213`). The retirement drain's
        /// terminal delete honours it only for a session whose `clock_source` is not the
        /// consuming reaper's — a window it cannot judge — and judges that itself; decode
        /// judges nothing about the clock (`crates/custodian/src/retirement/sessions.rs`,
        /// `terminal`).
        ///
        /// **One spelling each way**, so a whole-record CAS can match the stored bytes (the
        /// record's *Serialization identity*): unauthorized is the field **omitted** — never
        /// `false` — and authorized is `true`, the last key of the state object, after
        /// `completion`. `false` and `null` are refused at decode (`de_expiry_authorized`), and
        /// so is the field under any other state, by this enum's `deny_unknown_fields`.
        #[serde(
            default,
            skip_serializing_if = "expiry_unauthorized",
            deserialize_with = "de_expiry_authorized"
        )]
        operator_expiry_authorized: bool,
    },
}

/// Whether a `Completed` session's [`SessionState::Completed::operator_expiry_authorized`] is
/// the absent value, which is spelled by omitting the field. A `fn` of `&bool` because that is
/// the signature `skip_serializing_if` calls.
fn expiry_unauthorized(authorized: &bool) -> bool {
    !*authorized
}

/// The **one** spelling of a present [`SessionState::Completed::operator_expiry_authorized`]:
/// `true`. The absent value is the field omitted (`#[serde(default)]`), so `false` would be a
/// second spelling of it that the encoder never writes back — the hole [`de_content_type`]
/// closes for `content_type` — and `null` is refused by `bool`'s own `Deserialize`. Called only
/// for a present key.
fn de_expiry_authorized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    let authorized = bool::deserialize(deserializer).map_err(|err| {
        DeError::custom(format!(
            "operator_expiry_authorized: {err} (an unauthorized session is spelled by omitting \
             the field)"
        ))
    })?;
    if authorized {
        Ok(true)
    } else {
        Err(DeError::custom(
            "operator_expiry_authorized: false is not a spelling this record accepts (an \
             unauthorized session is spelled by omitting the field)",
        ))
    }
}

/// The **one** spelling of an absent `content_type` this record accepts: the field omitted
/// (`#[serde(default)]` on the wire below), never a present-but-`null` field.
///
/// `Option<String>`'s own `Deserialize` accepts both and maps them to the same `None`, which
/// would make two stored spellings of one quantity — the line [`AdmissionRecord`]'s doc
/// already settles as a decode error for `max_sessions`. Here it is worse than redundant: the
/// record is CAS'd whole (`0016:555-558`) and [`crate::metadata::encode`] **omits** an absent
/// `content_type` (the `skip_serializing_if` on [`SessionRecord`]'s field), so `null` is a
/// spelling this codec can decode but can never re-emit — decode→encode would silently rewrite
/// the stored bytes, which is exactly the identity a whole-record CAS turns on. Requiring a
/// string when the key is present makes the accepted set **exactly** the encoder's own output,
/// so `encode(decode(bytes)) == bytes` holds for every value that decodes at all, not merely
/// for the shapes this codec happens to write.
///
/// [`crate::metadata::InodeRecord`]'s own optional trio stops at `skip_serializing_if`
/// (`metadata.rs:1406-1419`) because it must keep decoding records written before those fields
/// existed; this record class has **no** stored corpus to stay compatible with — its first
/// writer is #656–#659 — so the stricter shape costs nothing and closes the spelling.
///
/// It never returns `None`: serde calls it only for a **present** key, and absence is the
/// `#[serde(default)]` beside it. The `Option` in the signature is the field's type, not a
/// second absence channel.
fn de_content_type<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some).map_err(|err| {
        DeError::custom(format!(
            "content_type: {err} (an absent content type is spelled by omitting the field)"
        ))
    })
}

/// Decode the session's `segment_nonce` through [`SegmentNonce::new`], the nonce rule's one
/// home (`metadata.rs:996-1006`). [`SegmentNonce`] deliberately has no `Deserialize`, so a
/// derive cannot produce one unvalidated; this is the same route [`SegmentGroup`]'s own
/// `Deserialize` takes (`metadata.rs:1060-1071`), for a nonce that stands alone on the record
/// rather than inside a group. A present nonce that is not exactly
/// [`crate::metadata::SEG_NONCE_HEX_LEN`] lowercase hex characters is a decode error naming
/// the field — structural, so never a value (ADR-0045).
fn de_segment_nonce<'de, D: Deserializer<'de>>(deserializer: D) -> Result<SegmentNonce, D::Error> {
    let nonce = String::deserialize(deserializer)
        .map_err(|err| DeError::custom(format!("segment_nonce: {err}")))?;
    SegmentNonce::new(nonce).map_err(|err| DeError::custom(format!("segment_nonce: {err}")))
}

/// The [`SessionRecord::clock_source`] spelling of the **deployment wall clock**:
/// `SystemTime::now()`, which madsim virtualises (ADR-0009, `0016:1951-1957`).
///
/// A Create that stamps `created_at_millis` from that clock passes exactly this string as
/// [`create::CreateRequest::clock_source`], and so does every later writer of a stamp into the
/// session (`0016:1966-1980`). The deployed custodian's reaper judges only sessions that carry
/// it; a session under any other spelling is foreign to it and never judged against a window
/// (`0016:1957-1964`). No production caller creates a session yet (#668 is the first), so today
/// the only writers of it are tests. It names a clock, it does not prove one: the reaper trusts
/// that a writer naming it read the wall clock.
pub const WALL_CLOCK_SOURCE: &str = "wall";

/// The wire shape of [`SessionRecord`] — every field the session carries regardless of state,
/// plus `state` itself, whose own [`SessionState`] `Deserialize` enforces which of the
/// state-dependent fields may accompany it (leg 1j). `deny_unknown_fields` closes the shape
/// against a field this build does not know (leg 1m), `de_content_type` closes the one
/// field that is genuinely optional against its second spelling, and `de_segment_nonce`
/// validates the nonce through its one constructor.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRecordWire {
    parent: InodeId,
    object: String,
    #[serde(default, deserialize_with = "de_content_type")]
    content_type: Option<String>,
    created_at_millis: u64,
    clock_source: String,
    #[serde(deserialize_with = "de_segment_nonce")]
    segment_nonce: SegmentNonce,
    epoch: u64,
    attempts: u32,
    state: SessionState,
}

/// A multipart upload **session**, the `mpu:<upload-id>` value (`0016:350`): target bucket
/// (`parent`) + object name, `content_type`, `created_at_millis`, `clock_source`,
/// `segment_nonce`, `epoch`, `attempts`, and the lifecycle [`SessionState`].
///
/// # The segment-group nonce
///
/// **Stored** in every state, not derived: the nonce is independent of the upload id, since
/// segment records outlive the `mpu:` tombstone (`0016:499-509`), so nothing else on the
/// record reproduces it. Create mints it and reserves `seggrp:<nonce>` (`0016:508-518`,
/// `:656`); each `Completing` attempt writes under `(nonce, publish_target.epoch)`
/// ([`SessionRecord::attempt_segment_group`]), which the batch ending the attempt names for
/// deletion (`0016:665`, X57 at `:880`); a rollback to `Open@E+1` drops `publish_target` but
/// keeps the nonce for the next attempt (`0016:538-552`); and the terminal delete, from any
/// state, names the marker Create reserved (`0016:673`). Its one accepted position is after
/// `clock_source`, before `epoch` (the canonical-bytes check below). Proposal 0016's `mpu:`
/// row (`0016:350`) does not list the field yet.
///
/// # Serialization identity
///
/// **`encode(decode(bytes)) == bytes` for every value this record accepts** — the property a
/// whole-record CAS on the session turns on: every transition is a compare-and-set on the
/// session record's **exact current bytes** (`0016:555-558`). It is stated over the accepted
/// set rather than over the shapes this codec happens to write, so no accepted value can be
/// one whose re-encode differs from what the store holds.
///
/// Eight of the nine fields are required, so their spelling is forced — `segment_nonce`
/// entirely so, since [`SegmentNonce`] admits exactly one spelling of each nonce (32
/// lowercase hex characters). The `Completed` state's
/// [`operator_expiry_authorized`](SessionState::Completed::operator_expiry_authorized) is held
/// to one spelling each way by the same two halves as below: omitted when absent, `true` when
/// present (its one accepted position is the last key of the state object, after
/// `completion`), `false` and `null` refused at decode. `content_type` is genuinely optional
/// (`0016:350`) and is the whole of the argument:
///
/// * absent is spelled by **omitting** the field — `skip_serializing_if` below, the
///   convention [`crate::metadata::InodeRecord`] states at length for its own optional trio
///   (`metadata.rs:1394-1419`) and `AGENTS.md:170-172` makes a repo rule. Emitting
///   `"content_type":null` for an absent value instead would put bytes in the store that a
///   later decode→encode could not reproduce;
/// * and `null` — `Option`'s other spelling of the same `None` — is refused at decode
///   (`de_content_type`), because it is the mirror hole: a spelling accepted on read that
///   the encoder can never write back.
///
/// Both halves are needed. Under this repo's two CAS shapes a rewrite-on-decode is durable
/// either way: `require(key, encode(prior))` (`metadata.rs:1794`, `:1919`) turns it into a
/// permanent `Conflict`, and `require(key, current)` on the raw bytes read
/// (`metadata.rs:2012`) lets the CAS win and silently write the record back in the other
/// spelling. Which shape a session transition uses is #656–#659's to choose, so this record
/// forecloses both.
///
/// The byte-level half, as for [`AdmissionRecord`]: decode **is** a canonicalisation check.
/// [`decode_session_record`] re-encodes what it decoded and requires the input bytes back
/// (`require_canonical`), so a foreign JSON spelling of the same value — fields reordered,
/// whitespace inserted — is [`RecordError::NoncanonicalRecordValue`], never a value whose
/// re-encoding a CAS could not match against the store.
///
/// No free constructor: a `SessionRecord` minted from loose fields could not be relied on to hold
/// the identity [`decode_session_record`] enforces — precisely the reason [`AdmissionRecord`] and
/// [`Budget`] omit one too. The writer-side routes are the one creation route Create uses
/// (`SessionRecord::open`, crate-private, #894), which can only mint an `Open` session, and the
/// transitions of a record that already decoded: the teardowns ([`Self::open_teardown`],
/// [`Self::completing_teardown`]), which change only `epoch` and `state`, the reaper's
/// `W_completing` rollback ([`Self::completing_rollback`], #1098), which changes only `epoch` and
/// `state` too, the Complete fence
/// and its release (`SessionRecord::complete_fence` and `SessionRecord::fence_released`,
/// crate-private, #1007), which also move `attempts`, the segment cursor's move
/// (`SessionRecord::with_segments_written`, crate-private, #1009), which changes only
/// `segments_written`, the root flip's move to `Completed` (`SessionRecord::completed`,
/// crate-private, #1008), which changes only `epoch` and `state`, and the operator's expiry
/// authorization of a `Completed` session ([`Self::expiry_authorized`], FU-6), which changes
/// only `operator_expiry_authorized`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SessionRecordWire")]
pub struct SessionRecord {
    parent: InodeId,
    object: String,
    /// Omitted when absent, never emitted as `null`: see this type's "Serialization
    /// identity". The decode half is `de_content_type`.
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    created_at_millis: u64,
    clock_source: String,
    /// Present in every state; see this type's "The segment-group nonce". Serializes as its
    /// plain 32-character string; the decode half is `de_segment_nonce`.
    segment_nonce: SegmentNonce,
    epoch: u64,
    attempts: u32,
    state: SessionState,
}

impl SessionRecord {
    /// The session **Create** installs (`0016:350`, `:657`): `Open` at epoch 0 (the first value
    /// of the monotone counter every fence bumps, `0016:528-560`) with no Complete fence spent
    /// (`attempts` 0), stamped `created_at_millis` by the clock `clock_source` names (the
    /// caller's, `0016:1957-1990`), and carrying the segment-group nonce Create reserves beside
    /// it.
    ///
    /// The **one** creation route for this record ([`create::create_session`] is its only
    /// caller). It holds the identity [`decode_session_record`] enforces: the cross-field rules
    /// bind only `Completing`, an absent `content_type` is omitted rather than spelled `null`,
    /// and every other field is required, so [`crate::metadata::encode`] writes exactly the
    /// canonical spelling the decoder requires back.
    pub(crate) fn open(
        parent: InodeId,
        object: String,
        content_type: Option<String>,
        created_at_millis: u64,
        clock_source: String,
        segment_nonce: SegmentNonce,
    ) -> Self {
        Self {
            parent,
            object,
            content_type,
            created_at_millis,
            clock_source,
            segment_nonce,
            epoch: 0,
            attempts: 0,
            state: SessionState::Open {},
        }
    }

    /// The most bytes this session's record can encode to in **any** state it can later reach
    /// (`Open` again after a rolled-back Complete, `Completing`, `Aborting`, `Completed`), with
    /// every number the decoder accepts at its widest: `epoch` and every timestamp at
    /// `u64::MAX`, `attempts` at `u32::MAX`, the segment cursor at its format bound, the
    /// published inode and version at `u64::MAX`, and an ETag naming [`MAX_PART_NUMBER`] parts.
    /// `Completed` is measured carrying the operator's expiry authorization, its widest form,
    /// which [`Self::expiry_authorized`] can add to any `Completed` session. Measured with the
    /// real encoder, so the JSON escapes of the object name count, and `Completing` carries that
    /// name twice (as `object` and as `publish_target.name`).
    ///
    /// Create refuses a session whose widest state would cross [`MAX_VALUE_BYTES`]: admitted at
    /// `Open`, it could reach a state the tightest backend refuses to store, so every fence of it
    /// (Abort's, Complete's, the restore fence) would fail forever and its admission slot would
    /// never be released.
    pub(crate) fn widest_reachable_bytes(&self) -> usize {
        let widest = |state: SessionState| {
            metadata::encode(&Self {
                epoch: u64::MAX,
                attempts: u32::MAX,
                state,
                ..self.clone()
            })
            .len()
        };
        let completing = SessionState::Completing {
            fenced_at_millis: u64::MAX,
            segments_written: metadata::MAX_SEGMENT_INDEX + 1,
            publish_target: PublishTarget {
                parent: self.parent,
                name: self.object.clone(),
                epoch: u64::MAX,
            },
        };
        // A digest is fixed-width (64 hex characters), so any value is its widest.
        let digest = Digest::from_bytes([0xff; 32]);
        let completed = SessionState::Completed {
            completion: Completion {
                inode: InodeId::MAX,
                version: u64::MAX,
                etag: MultipartEtag {
                    composed: digest,
                    parts: MAX_PART_NUMBER,
                },
                completed_at_millis: u64::MAX,
                complete_fingerprint: digest,
            },
            operator_expiry_authorized: true,
        };
        [
            SessionState::Open {},
            SessionState::Aborting {},
            completing,
            completed,
        ]
        .into_iter()
        .map(widest)
        .fold(0, usize::max)
    }

    /// Whether `other` is **this session** at some point of its life, possibly a later one:
    /// every field no transition changes is equal. Every later state change is a fenced CAS
    /// (`0016:350`) that moves only `epoch`, `attempts` (the Complete fence, `0016:661`) and
    /// `state`; the publish target (`parent`, `object`), `content_type`, the `created_at_millis`
    /// stamp, its `clock_source` and the segment-group nonce stay as Create wrote them. Create
    /// uses it to recognise its own session after a fence moved it past `Open@0` (#894), so the
    /// destructuring below makes a new field a compile error here until it is classified.
    pub(crate) fn same_session(&self, other: &Self) -> bool {
        let Self {
            parent,
            object,
            content_type,
            created_at_millis,
            clock_source,
            segment_nonce,
            epoch: _,
            attempts: _,
            state: _,
        } = self;
        *parent == other.parent
            && *object == other.object
            && *content_type == other.content_type
            && *created_at_millis == other.created_at_millis
            && *clock_source == other.clock_source
            && *segment_nonce == other.segment_nonce
    }

    /// The bucket inode the session targets.
    pub const fn parent(&self) -> InodeId {
        self.parent
    }

    /// The object name the session targets.
    pub fn object(&self) -> &str {
        &self.object
    }

    /// The client's declared content type, if any.
    pub fn content_type(&self) -> Option<&str> {
        self.content_type.as_deref()
    }

    /// When the session was created (logical milliseconds).
    pub const fn created_at_millis(&self) -> u64 {
        self.created_at_millis
    }

    /// The clock source that stamped this session's timestamps (`0016:1957-1990`).
    pub fn clock_source(&self) -> &str {
        &self.clock_source
    }

    /// The session's segment-group nonce, in **every** state — already validated at decode,
    /// so it can be handed straight to [`crate::metadata::seggrp_key`] (the marker the
    /// terminal delete removes, `0016:673`) or [`crate::metadata::seg_group_prefix`] without
    /// re-parsing.
    pub const fn segment_nonce(&self) -> &SegmentNonce {
        &self.segment_nonce
    }

    /// The segment group the current `Completing` attempt writes under: the session's own
    /// [`segment_nonce`](Self::segment_nonce) at `publish_target.epoch` — the range a writer
    /// that ends the attempt names for deletion ([`crate::metadata::seg_range_prefix`];
    /// `0016:665`, `:2193-2196`). `None` in every other state: only `Completing` has an
    /// attempt in its segment-write phase. Built from the nonce already validated at decode
    /// ([`SegmentGroup::from_nonce`]), never re-parsed.
    pub fn attempt_segment_group(&self) -> Option<SegmentGroup> {
        match &self.state {
            SessionState::Completing { publish_target, .. } => Some(SegmentGroup::from_nonce(
                self.segment_nonce.clone(),
                publish_target.epoch,
            )),
            SessionState::Open {} | SessionState::Aborting {} | SessionState::Completed { .. } => {
                None
            }
        }
    }

    /// The session's current epoch; every transition is a fenced CAS that bumps it.
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Complete fences attempted so far. `MAX_COMPLETE_ATTEMPTS` (decision 3) is a live
    /// **knob**, so it is enforced where a fence is *admitted*, never here: a decode that
    /// consulted it would make every session written under a higher cap unreadable the day it
    /// was lowered — including to the teardown path (`0016:390-402`).
    pub const fn attempts(&self) -> u32 {
        self.attempts
    }

    /// The session's lifecycle state.
    pub const fn state(&self) -> &SessionState {
        &self.state
    }

    /// The **teardown fence of an `Open@E` session**: this session at `Aborting@E+1`, and the
    /// `retire:bytes:s:<upload-id>:<E>` obligation `{session, all}` owing its staged residue
    /// **and** every part (`0016:2187`), for a writer to commit together (`0016:664`, `:823`).
    /// `{session}` alone would leave the committed parts with no deleter; `all` is sound because
    /// no part commits outside `Open` (`0016:711-716`), so the fence freezes the part range.
    ///
    /// `upload_id` is the one the session's own `mpu:` key names. `None` unless the session is
    /// `Open` below `u64::MAX`: every fence bumps the epoch (`0016:704-708`).
    pub fn open_teardown(&self, upload_id: &UploadId) -> Option<OpenTeardown> {
        if !matches!(self.state, SessionState::Open {}) {
            return None;
        }
        let next = self.epoch.checked_add(1)?;
        Some(OpenTeardown {
            session: Self {
                epoch: next,
                state: SessionState::Aborting {},
                ..self.clone()
            },
            obligation: RetireObligation::session_teardown(upload_id, self.epoch),
        })
    }

    /// The **restore fence of a `Completing@E` session** (0016 D-B, `0016:665`): this session at
    /// `Aborting@E+1`, and two obligations to commit with it, each under `require_absent`:
    ///
    /// * `retire:bytes:s:<upload-id>:<E>` owing `{session, all}`, not `0016:665`'s
    ///   `{session, parts: <set>}` (why: the [`RetirePayload`] rows table);
    /// * `retire:records:s:<upload-id>:<E>` owing `{seg: <nonce, E>}`
    ///   ([`Self::attempt_segment_group`]), the only deleter of that attempt's segment records
    ///   (X57, `0016:880`) — whatever `segments_written` says: a damaged cursor must not decide.
    ///
    /// `upload_id` is the one the session's `mpu:` key names. `None` unless the session is
    /// `Completing` below `u64::MAX`: every fence bumps the epoch (`0016:704-708`).
    pub fn completing_teardown(&self, upload_id: &UploadId) -> Option<CompletingTeardown> {
        let group = self.attempt_segment_group()?;
        let next = self.epoch.checked_add(1)?;
        Some(CompletingTeardown {
            session: Self {
                epoch: next,
                state: SessionState::Aborting {},
                ..self.clone()
            },
            bytes: RetireObligation::session_teardown(upload_id, self.epoch),
            records: RetireObligation::attempt_segments(upload_id, group),
        })
    }

    /// The **`W_completing` rollback of a `Completing@E` session** (0016 D-E, `0016:568-580`,
    /// pseudocode `0016:2197-2199`): this session back at `Open@E+1`, and the one obligation to
    /// commit with it under `require_absent`, `retire:records:s:<upload-id>:<E>` owing
    /// `{seg: <nonce, E>}` ([`Self::attempt_segment_group`]) — the deleter of exactly the segment
    /// records this attempt wrote, and of no later epoch's. It is Complete's own release from a
    /// segment cursor above 0 (`complete::OwnFence::release_batch`, `0016:664`), taken by the
    /// reaper for a completer that is gone, and it is that release at **every** cursor, as 0016's
    /// pseudocode spells the rollback (`0016:2197-2199`): `attempts` stays as the fence left it,
    /// charged, and the obligation is installed. At cursor 0 that is not what Complete's own
    /// release does — it gives the attempt back and installs nothing. A segment batch moves the
    /// cursor in the commit that writes its records, so a cursor of 0 means the attempt wrote
    /// none: the obligation's drain then reads one empty range, and the client is left one
    /// Complete attempt fewer. The epoch bump is what invalidates any publication batch the
    /// crashed completer might still land (`0016:1927-1928`).
    ///
    /// `upload_id` is the one the session's `mpu:` key names. `None` unless the session is
    /// `Completing` below `u64::MAX`: every fence bumps the epoch (`0016:704-708`).
    pub fn completing_rollback(&self, upload_id: &UploadId) -> Option<CompletingRollback> {
        let group = self.attempt_segment_group()?;
        Some(CompletingRollback {
            session: self.fence_released(self.attempts)?,
            records: RetireObligation::attempt_segments(upload_id, group),
        })
    }

    /// The **Complete fence of an `Open@E` session** (`0016:661`): this session at
    /// `Completing@E+1`, stamped `fenced_at_millis`, with no segment written yet, its publish
    /// target its own `parent` and `object` at the new epoch, and one more Complete fence spent
    /// (`attempts + 1`). The `W_completing` rollback is measured from that stamp (`0016:1005-1009`),
    /// so it must be a reading of the clock this session's [`clock_source`](Self::clock_source)
    /// names; [`complete::fence_complete`] checks that before it builds one.
    ///
    /// It holds the identity [`decode_session_record`] enforces: the publish target agrees with
    /// the session's own target and epoch, and the cursor starts at 0. `None` unless the session
    /// is `Open` below `u64::MAX`, or when `attempts` is at `u32::MAX`. The cap
    /// [`MAX_COMPLETE_ATTEMPTS`] is not checked here: it is a knob, enforced where a fence is
    /// admitted (see [`Self::attempts`]).
    pub(crate) fn complete_fence(&self, fenced_at_millis: u64) -> Option<Self> {
        if !matches!(self.state, SessionState::Open {}) {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        Some(Self {
            epoch,
            attempts: self.attempts.checked_add(1)?,
            state: SessionState::Completing {
                fenced_at_millis,
                segments_written: 0,
                publish_target: PublishTarget {
                    parent: self.parent,
                    name: self.object.clone(),
                    epoch,
                },
            },
            ..self.clone()
        })
    }

    /// The **segment-write cursor's move** (`0016:613-620`, `:662`): this `Completing` session
    /// with `segments_written` at `written`, every other field as it is. A segment batch requires
    /// the session at the cursor it starts from and puts it at the count it leaves durable, so the
    /// cursor moves only in the batch that writes the records it counts ([`complete`], #1009).
    ///
    /// `None` unless the session is `Completing`, or for a cursor past the bound its decode
    /// enforces ([`RecordError::SegmentCursorUnaddressable`]), so no record it returns is one the
    /// decoder refuses.
    pub(crate) fn with_segments_written(&self, written: u32) -> Option<Self> {
        let SessionState::Completing {
            fenced_at_millis,
            publish_target,
            ..
        } = &self.state
        else {
            return None;
        };
        if written > metadata::MAX_SEGMENT_INDEX + 1 {
            return None;
        }
        Some(Self {
            state: SessionState::Completing {
                fenced_at_millis: *fenced_at_millis,
                segments_written: written,
                publish_target: publish_target.clone(),
            },
            ..self.clone()
        })
    }

    /// The **release of a Complete fence** (`0016:664`): this `Completing@E` session back at
    /// `Open@E+1`, with its fence stamps dropped and `attempts` set to the value given. For a
    /// fence that wrote no segment that value is the one read before the fence: such a fence
    /// minted no `seg:` epoch, which is all the cap bounds (`0016:661`), so a rejected request
    /// spends nothing (#1007). For a fence whose segment batch landed it is the fence's own
    /// count: that fence minted a segment epoch, and the release installs the attempt's
    /// `retire:records:{seg}` obligation beside it, so the attempt stays charged and the cap
    /// bounds how many such obligations one session can install (X58, `0016:2577`; [`complete`],
    /// #1009).
    ///
    /// The segment-group nonce stays, for the next attempt (`0016:538-552`). `None` unless the
    /// session is `Completing` below `u64::MAX`.
    pub(crate) fn fence_released(&self, attempts: u32) -> Option<Self> {
        if !matches!(self.state, SessionState::Completing { .. }) {
            return None;
        }
        Some(Self {
            epoch: self.epoch.checked_add(1)?,
            attempts,
            state: SessionState::Open {},
            ..self.clone()
        })
    }

    /// The **root flip of a `Completing@E` session** (`0016:663`, `:942-944`): this session at
    /// `Completed@E+1`, recording `completion`. The flip commits it in the same batch as the root
    /// it records, so no state has the object published and the session not `Completed`, or the
    /// reverse (`0016:942-949`). `attempts` stays as the fence left it: the fence that published
    /// spent its attempt.
    ///
    /// `None` unless the session is `Completing` below `u64::MAX`.
    pub(crate) fn completed(&self, completion: Completion) -> Option<Self> {
        if !matches!(self.state, SessionState::Completing { .. }) {
            return None;
        }
        Some(Self {
            epoch: self.epoch.checked_add(1)?,
            state: SessionState::Completed {
                completion,
                operator_expiry_authorized: false,
            },
            ..self.clone()
        })
    }

    /// The **operator's expiry authorization of a `Completed` session** (FU-6's second verb,
    /// `0016:1905-1908`): this session with
    /// [`operator_expiry_authorized`](SessionState::Completed::operator_expiry_authorized) set,
    /// every other field as it is. The epoch does not move: it numbers the session's fences, and
    /// the obligations a fence installed and the owned walk's marks are keyed by it, so an
    /// annotation that fences nothing leaves it alone; the CAS on the session's exact bytes is
    /// what serializes the authorization against the terminal delete
    /// ([`expire::operator_expire`]).
    ///
    /// `None` unless the session is `Completed`. One already authorized is returned as it is.
    pub fn expiry_authorized(&self) -> Option<Self> {
        let SessionState::Completed { completion, .. } = &self.state else {
            return None;
        };
        Some(Self {
            state: SessionState::Completed {
                completion: completion.clone(),
                operator_expiry_authorized: true,
            },
            ..self.clone()
        })
    }

    /// Whether this session is `Completed` with the operator's expiry authorization
    /// ([`SessionState::Completed::operator_expiry_authorized`]).
    pub const fn is_expiry_authorized(&self) -> bool {
        matches!(
            self.state,
            SessionState::Completed {
                operator_expiry_authorized: true,
                ..
            }
        )
    }
}

/// What [`SessionRecord::completing_teardown`] mints, committed together or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletingTeardown {
    session: SessionRecord,
    bytes: RetireObligation,
    records: RetireObligation,
}

impl CompletingTeardown {
    /// The session at `Aborting@E+1`.
    pub const fn session(&self) -> &SessionRecord {
        &self.session
    }

    /// The `retire:bytes:` obligation, `{session, all}`.
    pub const fn bytes(&self) -> &RetireObligation {
        &self.bytes
    }

    /// The `retire:records:` obligation, `{seg}`.
    pub const fn records(&self) -> &RetireObligation {
        &self.records
    }
}

/// What [`SessionRecord::completing_rollback`] mints, committed together or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletingRollback {
    session: SessionRecord,
    records: RetireObligation,
}

impl CompletingRollback {
    /// The session at `Open@E+1`, `attempts` as the fence left them.
    pub const fn session(&self) -> &SessionRecord {
        &self.session
    }

    /// The `retire:records:` obligation, `{seg}` for the attempt at `E`.
    pub const fn records(&self) -> &RetireObligation {
        &self.records
    }
}

/// What [`SessionRecord::open_teardown`] mints, committed together or not at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenTeardown {
    session: SessionRecord,
    obligation: RetireObligation,
}

impl OpenTeardown {
    /// The session as the fence leaves it; its encoding is the codec's own spelling.
    pub const fn session(&self) -> &SessionRecord {
        &self.session
    }

    /// The obligation installed beside it, under `require_absent` (`0016:369-373`).
    pub const fn obligation(&self) -> &RetireObligation {
        &self.obligation
    }
}

/// The session's own cross-field rule, over a [`SessionState`] whose own shape
/// [`SessionState`]'s `Deserialize` has already judged — the one place a [`SessionRecord`] can
/// come into existence:
///
/// * **1c** `publish_target.parent`/`name` must equal the session's own `parent`/`object`.
/// * **1c-epoch** `publish_target.epoch` must equal the session's own `epoch`.
/// * `segments_written` must not exceed the `seg:` key grammar's
///   [`crate::metadata::MAX_SEGMENT_INDEX`]` + 1` records — the format bound, never the
///   `MAX_ROOT_SEGMENTS` capacity knob (see [`RecordError::SegmentCursorUnaddressable`]).
impl TryFrom<SessionRecordWire> for SessionRecord {
    type Error = RecordError;

    fn try_from(wire: SessionRecordWire) -> Result<Self, RecordError> {
        if let SessionState::Completing {
            segments_written,
            publish_target,
            ..
        } = &wire.state
        {
            if *segments_written > metadata::MAX_SEGMENT_INDEX + 1 {
                return Err(RecordError::SegmentCursorUnaddressable {
                    segments_written: *segments_written,
                });
            }
            if publish_target.parent != wire.parent || publish_target.name != wire.object {
                return Err(RecordError::PublishTargetKeyMismatch {
                    session_parent: wire.parent,
                    session_object: wire.object,
                    target_parent: publish_target.parent,
                    target_name: publish_target.name.clone(),
                });
            }
            if publish_target.epoch != wire.epoch {
                return Err(RecordError::PublishTargetEpochMismatch {
                    session_epoch: wire.epoch,
                    target_epoch: publish_target.epoch,
                });
            }
        }
        Ok(Self {
            parent: wire.parent,
            object: wire.object,
            content_type: wire.content_type,
            created_at_millis: wire.created_at_millis,
            clock_source: wire.clock_source,
            segment_nonce: wire.segment_nonce,
            epoch: wire.epoch,
            attempts: wire.attempts,
            state: wire.state,
        })
    }
}

/// Decode the `mpu:` value ([`mpu_key`]) with its rejection attributed, the peer of
/// [`decode_admission_record`] for this record — necessary rather than cosmetic, because
/// [`SessionRecord`]'s `#[serde(try_from = ...)]` funnels its [`RecordError`] through serde's
/// `Error::custom` on the way out of a plain [`crate::metadata::decode`] call, stringifying it
/// before a `downcast` could recover the variant (the reason `decode_admission_record` reaches
/// its own wire struct directly instead of decoding into the validated type).
pub fn decode_session_record(value: &[u8]) -> Result<SessionRecord, RecordError> {
    let wire: SessionRecordWire =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "mpu:",
            detail: err.to_string(),
        })?;
    require_canonical(SessionRecord::try_from(wire)?, value, "mpu:")
}

/// [`SessionRecord::open_teardown`]: only an `Open` session below `u64::MAX` has one, and what it
/// mints is the same record at `Aborting@E+1` and a `{session, all}` obligation that decodes
/// against the very key it carries.
#[cfg(test)]
mod open_teardown {
    use super::*;

    fn session(state: &str, epoch: u64) -> SessionRecord {
        let json = format!(
            "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\"clock_source\":\"wall\",\
             \"segment_nonce\":\"0123456789abcdef0123456789abcdef\",\"epoch\":{epoch},\
             \"attempts\":1,\"state\":{state}}}"
        );
        decode_session_record(json.as_bytes()).expect("a canonical session")
    }

    #[test]
    fn only_an_open_session_has_a_teardown_and_its_obligation_matches_its_key() {
        let id = UploadId::new("ab".repeat(16)).expect("an upload id");
        let open = session(r#"{"kind":"Open"}"#, 3);
        let teardown = open.open_teardown(&id).expect("Open@3 has a teardown");
        assert_eq!(teardown.session(), &session(r#"{"kind":"Aborting"}"#, 4));
        let obligation = teardown.obligation();
        let token = RetireToken::Session {
            upload_id: id.clone(),
            epoch: 3,
            part: None,
        };
        assert_eq!(obligation.key(), retire_key(RetireMode::Bytes, &token));
        let value = metadata::encode(obligation.payload());
        let decoded = decode_retire_obligation(&obligation.key(), &value).expect("it decodes");
        let payload = obligation.payload().clone();
        assert!(payload.session() && payload.parts() == Some(&PartScope::All));
        assert_eq!(decoded, (RetireMode::Bytes, token, payload));

        assert_eq!(
            session(r#"{"kind":"Open"}"#, u64::MAX).open_teardown(&id),
            None
        );
        let target = "{\"parent\":42,\"name\":\"o\",\"epoch\":3}";
        let completing = format!(
            "{{\"kind\":\"Completing\",\"fenced_at_millis\":900,\"segments_written\":0,\
             \"publish_target\":{target}}}"
        );
        let completed = format!(
            "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
             \"{}-1\",\"completed_at_millis\":950,\"complete_fingerprint\":\"{}\"}}}}",
            "ab".repeat(32),
            "cd".repeat(32)
        );
        for state in [r#"{"kind":"Aborting"}"#, &completing, &completed] {
            assert_eq!(session(state, 3).open_teardown(&id), None, "{state}");
        }
    }

    /// [`SessionRecord::completing_teardown`]: only `Completing` below `u64::MAX` has one, minting
    /// `Aborting@E+1`, `{session, all}` and `{seg: (nonce, E)}`, each decoding against its key.
    #[test]
    fn only_a_completing_session_has_one_and_both_obligations_match_their_keys() {
        let completing = |epoch: u64| {
            format!(
                "{{\"kind\":\"Completing\",\"fenced_at_millis\":900,\"segments_written\":0,\
                 \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":{epoch}}}}}"
            )
        };
        let id = UploadId::new("ab".repeat(16)).expect("an upload id");
        let teardown = session(&completing(3), 3).completing_teardown(&id);
        let teardown = teardown.expect("Completing@3 has a teardown");
        assert_eq!(teardown.session(), &session(r#"{"kind":"Aborting"}"#, 4));
        let (upload_id, epoch, part) = (id.clone(), 3, None);
        let token = RetireToken::Session {
            upload_id,
            epoch,
            part,
        };
        let owed = [
            (RetireMode::Bytes, teardown.bytes()),
            (RetireMode::Records, teardown.records()),
        ];
        for (mode, obligation) in owed {
            assert_eq!(obligation.key(), retire_key(mode, &token));
            let value = metadata::encode(obligation.payload());
            let decoded = decode_retire_obligation(&obligation.key(), &value).expect("it decodes");
            let payload = obligation.payload().clone();
            assert_eq!(decoded, (mode, token.clone(), payload), "{mode:?}");
        }
        let bytes = teardown.bytes().payload();
        assert!(bytes.session() && bytes.parts() == Some(&PartScope::All));
        let records = teardown.records().payload();
        let group = SegmentGroup::new("0123456789abcdef0123456789abcdef", 3).expect("a group");
        assert!(!records.session() && records.parts().is_none());
        assert_eq!(records.segments(), Some(&group));

        let last = session(&completing(u64::MAX), u64::MAX);
        assert_eq!(last.completing_teardown(&id), None);
        let completed = format!(
            "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
             \"{0}-1\",\"completed_at_millis\":950,\"complete_fingerprint\":\"{0}\"}}}}",
            "ab".repeat(32)
        );
        for state in [r#"{"kind":"Open"}"#, r#"{"kind":"Aborting"}"#, &completed] {
            assert_eq!(session(state, 3).completing_teardown(&id), None, "{state}");
        }
    }

    /// [`SessionRecord::completing_rollback`]: only `Completing` below `u64::MAX` has one, minting
    /// `Open@E+1` with the fence stamps dropped and `attempts` as the fence left them, and
    /// `{seg: (nonce, E)}` decoding against its key — whatever the segment cursor says.
    #[test]
    fn only_a_completing_session_rolls_back_and_its_obligation_matches_its_key() {
        let completing = |epoch: u64, written: u32| {
            format!(
                "{{\"kind\":\"Completing\",\"fenced_at_millis\":900,\
                 \"segments_written\":{written},\
                 \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":{epoch}}}}}"
            )
        };
        let id = UploadId::new("ab".repeat(16)).expect("an upload id");
        let token = RetireToken::Session {
            upload_id: id.clone(),
            epoch: 3,
            part: None,
        };
        let group = SegmentGroup::new("0123456789abcdef0123456789abcdef", 3).expect("a group");
        for written in [0, 2] {
            let rollback = session(&completing(3, written), 3).completing_rollback(&id);
            let rollback = rollback.expect("Completing@3 rolls back");
            // `attempts` 1 as the fence left it (the test sessions carry 1): charged, not given back.
            assert_eq!(rollback.session(), &session(r#"{"kind":"Open"}"#, 4));
            let records = rollback.records();
            assert_eq!(records.key(), retire_key(RetireMode::Records, &token));
            let value = metadata::encode(records.payload());
            let decoded = decode_retire_obligation(&records.key(), &value).expect("it decodes");
            let payload = records.payload().clone();
            assert_eq!(decoded, (RetireMode::Records, token.clone(), payload));
            assert!(!records.payload().session() && records.payload().parts().is_none());
            assert_eq!(
                records.payload().segments(),
                Some(&group),
                "written {written}"
            );
        }

        let last = session(&completing(u64::MAX, 0), u64::MAX);
        assert_eq!(last.completing_rollback(&id), None);
        let completed = format!(
            "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
             \"{0}-1\",\"completed_at_millis\":950,\"complete_fingerprint\":\"{0}\"}}}}",
            "ab".repeat(32)
        );
        for state in [r#"{"kind":"Open"}"#, r#"{"kind":"Aborting"}"#, &completed] {
            assert_eq!(session(state, 3).completing_rollback(&id), None, "{state}");
        }
    }
}

/// The root flip's writer-side records (#1008): [`SessionRecord::completed`] moves only a
/// `Completing` session below `u64::MAX`, and each of the flip's three obligation rows decodes
/// against the very key it carries, with an empty flat generation refused as the decode refuses it.
#[cfg(test)]
mod flip_records {
    use super::*;

    const NONCE: &str = "0123456789abcdef0123456789abcdef";

    fn session(state: &str, epoch: u64) -> SessionRecord {
        let json = format!(
            "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\"clock_source\":\"wall\",\
             \"segment_nonce\":\"{NONCE}\",\"epoch\":{epoch},\"attempts\":2,\"state\":{state}}}"
        );
        decode_session_record(json.as_bytes()).expect("a canonical session")
    }

    fn completing(epoch: u64) -> String {
        format!(
            "{{\"kind\":\"Completing\",\"fenced_at_millis\":900,\"segments_written\":0,\
             \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":{epoch}}}}}"
        )
    }

    fn completion() -> Completion {
        Completion {
            inode: 7,
            version: 4,
            etag: MultipartEtag::parse(&format!("{}-2", "ab".repeat(32))).expect("an etag"),
            completed_at_millis: 950,
            complete_fingerprint: Digest::from_bytes([0xcd; 32]),
        }
    }

    fn chunk(id: u128) -> ChunkRef {
        ChunkRef {
            id,
            scheme: EcScheme::None,
            len: 10,
            placement: vec![3],
        }
    }

    /// `obligation` decodes against its own key as `(mode, token, its own payload)`.
    fn assert_decodes(obligation: &RetireObligation, mode: RetireMode, token: &RetireToken) {
        assert_eq!(obligation.key(), retire_key(mode, token));
        let value = metadata::encode(obligation.payload());
        let decoded = decode_retire_obligation(&obligation.key(), &value).expect("it decodes");
        assert_eq!(decoded, (mode, token.clone(), obligation.payload().clone()));
    }

    #[test]
    fn only_a_completing_session_completes_one_epoch_on_with_its_attempts_kept() {
        let flipped = session(&completing(3), 3).completed(completion());
        let flipped = flipped.expect("Completing@3 completes");
        assert_eq!(flipped.epoch(), 4);
        assert_eq!(flipped.attempts(), 2, "the fence's attempt stays spent");
        assert_eq!(
            flipped.state(),
            &SessionState::Completed {
                completion: completion(),
                operator_expiry_authorized: false,
            }
        );
        let encoded = metadata::encode(&flipped);
        assert_eq!(
            decode_session_record(&encoded).expect("it decodes"),
            flipped
        );

        let last = session(&completing(u64::MAX), u64::MAX);
        assert_eq!(last.completed(completion()), None, "no epoch past u64::MAX");
        for state in [r#"{"kind":"Open"}"#, r#"{"kind":"Aborting"}"#] {
            assert_eq!(session(state, 3).completed(completion()), None, "{state}");
        }
    }

    #[test]
    fn the_flips_obligations_decode_against_their_keys() {
        let id = UploadId::new("ab".repeat(16)).expect("an upload id");
        let token = RetireToken::Session {
            upload_id: id.clone(),
            epoch: 3,
            part: None,
        };
        let set = |numbers: &[u32]| {
            PartNumberSet::from_numbers(numbers.iter().map(|&n| PartNumber::new(n).unwrap()))
                .expect("a non-empty set")
        };

        let published = RetireObligation::published_parts(&id, 3, set(&[1, 3]));
        assert_decodes(&published, RetireMode::Records, &token);
        assert_eq!(
            published.payload().parts(),
            Some(&PartScope::Set(set(&[1, 3])))
        );
        assert!(!published.payload().session());

        let unnamed = RetireObligation::unnamed_parts(&id, 3, set(&[2]));
        assert_decodes(&unnamed, RetireMode::Bytes, &token);
        assert_eq!(unnamed.payload().parts(), Some(&PartScope::Set(set(&[2]))));
        assert!(!unnamed.payload().session());

        let generation = RetireToken::Generation {
            inode: 7,
            version: 4,
        };
        let flat = RetiredMap::Flat(vec![chunk(1), chunk(2)]);
        let superseded = RetireObligation::superseded_generation(7, 4, flat.clone());
        let superseded = superseded.expect("a flat generation with chunks");
        assert_decodes(&superseded, RetireMode::Bytes, &generation);
        let owed = superseded.payload().generation().expect("a generation");
        assert_eq!((owed.inode(), owed.version(), owed.map()), (7, 4, &flat));

        let group = SegmentGroup::new(NONCE, 5).expect("a group");
        let segmented = RetiredMap::Segmented(group);
        let superseded = RetireObligation::superseded_generation(7, 4, segmented.clone());
        let superseded = superseded.expect("a segmented generation");
        assert_decodes(&superseded, RetireMode::Bytes, &generation);
        assert_eq!(
            superseded.payload().generation().map(RetireGeneration::map),
            Some(&segmented)
        );

        assert_eq!(
            RetireObligation::superseded_generation(7, 4, RetiredMap::Flat(Vec::new())),
            Err(RecordError::RetireObligationOwesNothing {
                component: "generation.chunks"
            }),
            "a zero-byte prior owes nothing, so it gets no obligation"
        );
    }
}

/// [`SessionRecord::with_segments_written`] (#1009): only a `Completing` session moves its segment
/// cursor, with every other field kept, and the bound it refuses past is exactly the one its decode
/// enforces, so every record it returns decodes and none past that bound is ever minted.
#[cfg(test)]
mod segment_cursor {
    use super::*;

    fn json(state: &str) -> String {
        format!(
            "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\"clock_source\":\"wall\",\
             \"segment_nonce\":\"0123456789abcdef0123456789abcdef\",\"epoch\":3,\
             \"attempts\":1,\"state\":{state}}}"
        )
    }

    fn session(state: &str) -> SessionRecord {
        decode_session_record(json(state).as_bytes()).expect("a canonical session")
    }

    fn completing(segments_written: u32) -> String {
        format!(
            "{{\"kind\":\"Completing\",\"fenced_at_millis\":900,\
             \"segments_written\":{segments_written},\
             \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":3}}}}"
        )
    }

    #[test]
    fn the_cursor_moves_up_to_the_decode_bound_and_never_past_it() {
        let fence = session(&completing(0));
        let bound = metadata::MAX_SEGMENT_INDEX + 1;
        for written in [0, 1, 512, bound - 1, bound] {
            let moved = fence.with_segments_written(written);
            let moved = moved.expect("a cursor the decoder accepts");
            assert_eq!(
                moved,
                session(&completing(written)),
                "only the cursor moves"
            );
            let encoded = metadata::encode(&moved);
            assert_eq!(decode_session_record(&encoded), Ok(moved), "{written}");
        }
        for past in [bound + 1, bound + 2, u32::MAX] {
            assert_eq!(fence.with_segments_written(past), None, "{past}");
            assert_eq!(
                decode_session_record(json(&completing(past)).as_bytes()),
                Err(RecordError::SegmentCursorUnaddressable {
                    segments_written: past
                }),
                "the decoder refuses the same cursor: {past}"
            );
        }
        let completed = format!(
            "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
             \"{0}-1\",\"completed_at_millis\":950,\"complete_fingerprint\":\"{0}\"}}}}",
            "ab".repeat(32)
        );
        for state in [r#"{"kind":"Open"}"#, r#"{"kind":"Aborting"}"#, &completed] {
            assert_eq!(session(state).with_segments_written(1), None, "{state}");
        }
    }
}
