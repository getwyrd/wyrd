use super::*;

// ===========================================================================
// 1. Errors — every structural violation is a typed error, never a value
//    (ADR-0045; `0016:390-414`)
// ===========================================================================

/// A structural violation of a multipart **key**, or of a stored multipart **record value**
/// — never a silently-corrected default (ADR-0045, parse-don't-validate; `0016:390-414`).
///
/// Every value-level variant names **one** rule, so a consumer can tell which rule a stored
/// record broke without parsing a message; that is what lets [`decode_admission_record`]
/// attribute a torn `mpuctl` to the exact relation it violates rather than to "undecodable".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordError {
    /// A key whose prefix, field count or field syntax does not parse — including a key
    /// whose bytes are not UTF-8, a truncated key and one with a trailing component.
    MalformedKey {
        /// The namespace expected.
        namespace: &'static str,
        /// The key as UTF-8 (lossy), for the operator signal.
        key: String,
    },
    /// A token component (upload id, attempt id) that is not exactly [`TOKEN_HEX_LEN`]
    /// lowercase-hex characters.
    TokenNotHex {
        /// The rejected token.
        token: String,
    },
    /// A part number outside `[1, MAX_PART_NUMBER]` — the **format** bound the fixed-width
    /// key grammar can spell, never a live capacity knob.
    PartNumberOutOfRange {
        /// The number found.
        part_number: u64,
    },
    /// A slot index outside `[0, MAX_SLOT_INDEX]` — the **format** bound.
    SlotIndexOutOfRange {
        /// The index found.
        index: u64,
    },
    /// A `retire:` key whose mode component is neither `bytes` nor `records`
    /// (`0016:434-440`).
    UnknownRetireMode {
        /// The mode as read.
        mode: String,
    },
    /// A digest that is not 64 **lowercase**-hex characters (a SHA-256, ADR-0047).
    DigestNotHex {
        /// The rejected text.
        digest: String,
    },
    /// A record **value** whose bytes are not a well-formed record of its class at all: not
    /// JSON, the wrong shape, a field missing or of the wrong type or outside its wire type's
    /// range, or — under `deny_unknown_fields` — a field this build does not know.
    MalformedRecordValue {
        /// The record class expected (`mpuctl`).
        namespace: &'static str,
        /// The decoder's own message, for the operator signal.
        detail: String,
    },
    /// A record **value** that parses and passes every rule of its class, but whose bytes are
    /// not this codec's own spelling of the value they carry — fields reordered, whitespace
    /// inserted, an equivalent `\u` escape. JSON calls the spellings equal; a whole-record CAS
    /// on **exact bytes** (`0016:555-558`) does not, so a value only a foreign spelling can
    /// produce is one no decode→encode caller could ever CAS against: two stored spellings of
    /// one record are the same hazard for `require` that two key spellings are for
    /// `require_absent` (the module's own canonical-key rule above).
    NoncanonicalRecordValue {
        /// The record class expected.
        namespace: &'static str,
    },
    /// **G1** — a profile whose `max_part_chunks` is `0` (`0016:1466`, `> 0`). The
    /// **totality precondition** of the whole record rather than a peer of the rules below:
    /// at zero the `U_ref` of `0016:1469` is `0`, so the `MAX_SESSIONS` quotient of
    /// `0016:1470` has no divisor and the ledger's identity is undefined, not merely wrong.
    MaxPartChunksZero,
    /// **G2** — a profile whose `max_inflight_parts` is `0` (`0016:1471`, range `[1, …]`): no
    /// slot can ever be reserved, so no part can ever be committed and no session can ever
    /// progress.
    MaxInflightPartsZero,
    /// **G3** — a profile promising more parts per session than the `part:`/`psum:`/`sidx:`
    /// key grammar can address ([`MAX_PART_NUMBER`]): the session's later parts would name
    /// records no parser could read. A **format** bound of the encoding, never a live knob —
    /// `0016`'s knob table states no operator range for `MAX_PARTS_PER_SESSION` at all.
    PartsPerSessionUnaddressable {
        /// The cap found.
        max_parts_per_session: u32,
    },
    /// **G4** — a profile with more parts in flight than the session may ever hold
    /// (`0016:1471` clamp 1).
    InflightPartsExceedParts {
        /// The in-flight cap found.
        max_inflight_parts: u32,
        /// The per-session part cap it exceeds.
        max_parts_per_session: u32,
    },
    /// **G5** — a profile whose worst-case owned `sidx:` population per session,
    /// `max_inflight_parts × max_part_chunks`, is past `SCAN_CAP/2` (`0016:1471`, `:2098`):
    /// the per-session `scan("sidx:<id>:")` every teardown depends on would fail
    /// complete-or-fail-loud, stranding that session's residue with no pass that enumerates
    /// it.
    StagingRangeUnscannable {
        /// The owned population that profile can reach, exact.
        owned_sidx: u128,
    },
    /// **G6** — a profile whose staged-chunk ceiling is below one maximal part (`0016:1468`,
    /// the lower end of the settled range): at least one maximal part must remain stageable,
    /// or the ceiling refuses the very first part every session must be able to commit.
    StagedChunksBelowPart {
        /// The staged ceiling found.
        max_staged_chunks: u32,
        /// The per-part chunk cap it is below.
        max_part_chunks: u32,
    },
    /// **G7** — a profile whose reference budget `W_ref` is below one session's own
    /// worst-case footprint `U_ref` (`0016:1473`, the range `[U_ref, deployment RAM]`): the
    /// derivation yields a ledger that can never admit a session.
    BudgetBelowFootprint {
        /// The budget found.
        w_ref: u64,
        /// The per-session footprint it is below (`0016:1469`), exact — this is the one
        /// quantity a torn record can drive past `u64`, so it is reported at the width it was
        /// computed at rather than saturated into the field's.
        u_ref: u128,
    },
    /// **G8** — a `mpuctl` whose stored `max_sessions` is not what its **own** profile
    /// derives (`0016:1470`). The identity this record exists for: `max_sessions` is derived,
    /// never chosen, and a stored limit disagreeing with the profile beside it admits
    /// sessions past the memory bound the reconcile pass is sized for (`0016:2593`, X64).
    MaxSessionsNotDerived {
        /// The limit the record carries.
        stored: u64,
        /// What its own profile derives.
        derived: u64,
    },
    /// A `Completing` session's `publish_target` names a different `(parent, name)` than the
    /// session's own `parent`/`object` (`0016:350`, `:561-563`). `publish_target` is the dirent
    /// identity the fence will flip, never a frozen inode id — a record whose two spellings
    /// disagree would publish one client's upload under another key.
    PublishTargetKeyMismatch {
        /// The session's own parent bucket inode.
        session_parent: InodeId,
        /// The session's own object name.
        session_object: String,
        /// `publish_target.parent`.
        target_parent: InodeId,
        /// `publish_target.name`.
        target_name: String,
    },
    /// A session's `publish_target` carries a fence epoch that disagrees with the session's
    /// own `epoch` — the F18 class (`0016:350`, `:560-563`): `publish_target`'s epoch is the
    /// epoch half of the segment group **this** `Completing` attempt writes (the session's
    /// own nonce at that epoch), so a record whose two epochs disagree addresses another
    /// attempt's segment-group.
    PublishTargetEpochMismatch {
        /// The session's own epoch.
        session_epoch: u64,
        /// `publish_target`'s epoch.
        target_epoch: u64,
    },
    /// A `Completing` session whose `segments_written` cursor counts more segments than the
    /// fixed-width `seg:` key grammar can address — [`crate::metadata::MAX_SEGMENT_INDEX`]` +
    /// 1` records, indices `0..=MAX_SEGMENT_INDEX` (`metadata.rs:275-286`, the same
    /// format-bound-vs-capacity-knob line [`RecordError::PartsPerSessionUnaddressable`] draws
    /// for parts). No recovery can have written a segment record past that index, so a cursor
    /// claiming it describes writes that structurally cannot exist — trusted, it would let a
    /// resumed completer skip the whole segment-write phase and flip a root whose segment
    /// records are missing. The mutable capacity knob `MAX_ROOT_SEGMENTS` is deliberately
    /// **not** enforced here, for the same reason `attempts` does not consult
    /// `MAX_COMPLETE_ATTEMPTS`: lowering a knob must never make stored sessions unreadable.
    SegmentCursorUnaddressable {
        /// The cursor found.
        segments_written: u32,
    },
    /// A `PartRecord` chunk's stored `EcScheme::ReedSolomon` is not one
    /// [`crate::erasure::supported`] can encode/decode — `k == 0`, `m == 0`, or any other pair
    /// the coder rejects (ADR-0045's invariant table, the #285 class read applies at
    /// `crate::read::ReadError::InvalidEcScheme`, mirrored here at decode so untrusted stored
    /// geometry never reaches the read path at all).
    ChunkSchemeUnsupported {
        /// The chunk whose stored scheme is invalid.
        chunk_id: ChunkId,
        /// The rejected data-fragment count.
        k: u8,
        /// The parity-fragment count that accompanied it.
        m: u8,
    },
    /// A `SlotRecord` born already lapsed: `lease_expiry_millis <= reserved_at_millis`
    /// (`0016:349`). A slot in this shape is reapable the instant it is written, so a live
    /// part attempt can have its staging reclaimed out from under it.
    SlotLeaseAlreadyLapsed {
        /// When the slot was reserved.
        reserved_at_millis: u64,
        /// The lease expiry the record carries, at or before `reserved_at_millis`.
        lease_expiry_millis: u64,
    },
    /// A `PartRecord` whose own `len` does not equal the checked sum of its `chunks`' logical
    /// lengths (`0016:351`) — mirrors [`crate::metadata::SegmentRecord`]'s
    /// `SegmentLengthMismatch` (`metadata.rs:1170-1185`) for the analogous record here.
    PartLengthMismatch {
        /// The `len` the record declares.
        declared: u64,
        /// The checked sum of `chunks`' logical lengths.
        chunks: u64,
    },
    /// The checked sum of a `PartRecord`'s `chunks`' logical lengths overflows `u64` — a typed
    /// error rather than a silent wrap that a same-width comparison against `len` could then
    /// happily confirm. Mirrors `SegmentLengthOverflow` (`metadata.rs:1208-1218`).
    PartLengthOverflow {
        /// How many chunks the absurd list carries.
        chunks: usize,
    },
    /// A session record whose bytes differ from the ones a batch of the attempt required, at the
    /// same or a lower epoch, **whatever its state**. Every fence and every rollback bumps the
    /// epoch ([`SessionRecord::epoch`], `0016:364`, `:704-708`), so no legal history wrote it:
    /// this is damage, never a rollback or a fence the batch lost to, and no batch is sent under
    /// it.
    SessionEpochNotRisen {
        /// The epoch the stored record carries.
        found: u64,
        /// The epoch of the bytes the attempt required.
        required: u64,
    },
    /// A part record a part commit required is gone while the session is still the bytes that
    /// commit required. A `part:` record's only remover is the retirement drain (`0016:351`),
    /// which reaches a part only after its session has left `Open`, so this is damage, not a
    /// rival's commit.
    PartRecordMissing {
        /// The part number whose record is gone.
        part_number: u32,
    },
    /// A session record a batch of the attempt required is gone, and a read of the attempt's slot
    /// key made **after** that finds a record there, the attempt's own or another's. A terminal
    /// session delete removes every surviving `slot:` record in the same batch as the session
    /// record (`0016:674`), and a reservation requires the session's `Open` bytes
    /// ([`stage::reserve_slot`]), so no legal history leaves a slot behind a missing session: this
    /// is damage, not that delete.
    SessionRecordMissing {
        /// The epoch of the bytes the batch required.
        required: u64,
    },
    /// A part-number set run whose bounds are reversed, `lo > hi` (`0016:382-388`). A reversed
    /// run names no part at all, and its endpoints are a second spelling of the empty set.
    PartNumberRunReversed {
        /// The run's lower bound.
        lo: u32,
        /// The run's upper bound.
        hi: u32,
    },
    /// A part-number set whose runs are not **strictly ascending and non-adjacent**
    /// (`0016:382-388`): the encoding is coalesced, so an out-of-order, overlapping or abutting
    /// run is a **second spelling** of one set — `[[1,2],[3,4]]` for `[[1,4]]` — and two
    /// spellings of one obligation defeat the `require_absent` installation guard exactly as two
    /// spellings of one key would (`0016:369-373`; the module's canonical-key rule in the
    /// header).
    PartNumberRunsNotCoalesced {
        /// The offending run's lower bound.
        lo: u32,
        /// The upper bound of the run before it.
        previous_hi: u32,
    },
    /// A retirement obligation, or one component of it, that owes **nothing** (`0016:355-356`):
    /// an empty payload, an explicitly empty part set ([`PartNumberSet::from_runs`]), a
    /// present-but-empty chunk list — the payload's own or a flat generation's, both judged by the
    /// module's `checked_chunks` — or a generation naming neither of its two reclamation sources
    /// ([`RetiredMap`]). A drain that met one would
    /// mark nothing, delete the obligation, and record the work as done: residue nothing drains,
    /// and no record left naming it.
    ///
    /// Each spelling is refused where it is read and reports **which** component owes nothing, so
    /// an operator is not left to find the empty list inside an otherwise plausible value.
    RetireObligationOwesNothing {
        /// Which part of the payload owes nothing (`payload` for the whole value).
        component: &'static str,
    },
    /// A `parts: "all"` wildcard outside the one shape that installs it — the `retire:bytes:`
    /// session teardown `{session, all}` the reaper's `Open` arm commits (`0016:2187`). The
    /// wildcard is an instruction to enumerate the session's own `part:<id>:` range **at drain
    /// time**, and only the teardown fence that installs it makes that range immutable
    /// (`0016:664`, `:2187`): without the teardown component the same obligation names whatever a
    /// still-live session happens to hold when the drain arrives, which is a set no writer chose.
    /// The mode half of the rule is [`RetireModeMismatch`](Self::RetireModeMismatch) — under
    /// `retire:records:` the wildcard would delete **every** part record of a session, including
    /// the staged parts whose records are the only protection their bytes have and the only
    /// source of their placements (`0016:919-921`, X104).
    RetireAllPartsWithoutSession,
    /// A retirement payload component stored under the **other** mode's key prefix
    /// (`0016:434-441`). The mode lives in the key precisely so this is a decode error and never
    /// a misread boolean: a record-mode component under `retire:bytes:` would orphan-mark bytes a
    /// live object still names, and a byte-mode component under `retire:records:` would delete
    /// the only records naming durable bytes with no orphan evidence ever written.
    RetireModeMismatch {
        /// The mode the key names.
        key_mode: RetireMode,
        /// The component that may not live under it.
        component: &'static str,
    },
    /// A retirement payload component whose **token scope** disagrees with the key's token
    /// (`0016:358-366`): a generation component under a session (`s:`) token, or a
    /// session-scoped component under a generation (`g:`) token. Either would let a drain
    /// reclaim one identity's data while clearing another identity's obligation
    /// (`0016:369-373`, outcome (a)).
    RetireTokenScopeMismatch {
        /// The token kind the key carries (`s:` or `g:`).
        token: &'static str,
        /// The component found under it.
        component: &'static str,
    },
    /// A session-scoped component whose part scope disagrees with the token's **optional
    /// `:<part-number>:<attempt-id>` suffix** (`0016:358-366`). The suffix exists only for the
    /// per-part obligations (a re-uploaded part's superseded chunks, a losing writer's
    /// compensation, `0016:659`, `:672`); the whole-session obligations a fence, a publication or
    /// a rollback installs carry no suffix (`0016:662-665`, `:2187`, `:2193`). A whole-session
    /// obligation filed under one part's token is cleared by that part's drain and is never
    /// enumerated by the session's own emptiness gate (`0016:374-380`); a per-part obligation
    /// filed session-wide names an attempt nothing can attribute.
    RetireTokenSuffixMismatch {
        /// The component found.
        component: &'static str,
        /// Whether the key's token named a part attempt.
        token_names_part: bool,
    },
    /// A generation payload under a `g:` token naming a **different** `(inode, version)`: the
    /// obligation would evidence one generation's fragments while clearing another's — one
    /// generation's bytes reclaimed and the other's obligation gone, with no record left naming
    /// either (`0016:369-373`, outcome (a)).
    RetireGenerationIdentityMismatch {
        /// The inode the key's token names.
        key_inode: InodeId,
        /// The version the key's token names.
        key_version: u64,
        /// The inode the payload names.
        payload_inode: InodeId,
        /// The version the payload names.
        payload_version: u64,
    },
    /// A `generation` payload naming **both** reclamation sources — an inline `chunks` list and a
    /// `segments` group — when a generation has exactly one ([`RetiredMap`]).
    ///
    /// Either source names every chunk of the generation on its own, and no writer installs both:
    /// a flat root's chunks go into the obligation as its inline list, and a segmented root's stay
    /// in the `seg:` range its group names. A flat root's list too long for one obligation is
    /// written out to such a range **instead** (#1180), never beside it. `0016`'s two spellings of
    /// the row (`:355` `chunks, segments?`; `:2417` `chunks?, segments`) are the two sources, not a
    /// union. A payload carrying both would leave the drain (#656–#659) to invent a meaning for a
    /// value no writer installs — orphan-mark the inline list *and* walk a segment range, for a
    /// generation only one of them ever described.
    RetireGenerationBothSources {
        /// The inode the generation names.
        inode: InodeId,
        /// The version it names.
        version: u64,
    },
    /// A `retire:records:` payload naming a segment group of a **different epoch** than its
    /// token's (`0016:2350-2380`).
    ///
    /// A segment group's epoch is the `Completing` fence epoch that wrote those segments
    /// (`0016:354`), and the obligation retiring them is installed **by the fence that ends that
    /// very attempt**, whose `require(mpu == Completing@E)` precondition is what the token's
    /// epoch records (`0016:663-665`, `:2357-2362`). So the token's epoch is `E` — the epoch
    /// whose segment keys the payload names — **exactly**. Admitting a window instead would give
    /// one obligation two legal keys, and `require_absent(retire:<mode>:<token>)` cannot refuse a
    /// second installation of an obligation spelled under a key it never looked at
    /// (`0016:369-373`): the same obligation is then installed and drained twice.
    ///
    /// Draining a misfiled one deletes a **different** attempt's `seg:` records — and a later
    /// attempt's may already have been adopted by a winning root flip, so the deletion strips a
    /// *published* object of its segment map while orphan-marking nothing: the F18 class the
    /// epoch-scoped key space exists to make impossible (`0016:2364-2380`).
    RetireSegmentEpochMismatch {
        /// The session epoch the key's token names.
        key_epoch: u64,
        /// The epoch of the segment group the payload names.
        segment_epoch: u64,
    },
    /// A [`crate::metadata::PendingEntry`] carrying **exactly one** of `owner` / `staged`
    /// (`0016:442-457`). Both (an owned `sidx:` entry) or neither (an ordinary `pending:` lease)
    /// are the only shapes any writer produces; a torn value leaves every reader — under either
    /// namespace — to guess which one it is, so it is refused under both.
    TornOwnedEntry {
        /// The ownership field the value carries.
        present: &'static str,
        /// The one it lacks.
        absent: &'static str,
    },
    /// A lease-bearing staging value whose **shape disagrees with the namespace naming it**
    /// (`0016:353`, `:442-457`): an owned entry (`owner` and `staged` present) read under
    /// `pending:` or handed to a `pending:` writer, or an ordinary lease (neither) read under
    /// `sidx:`. The two key spaces share one value shape by design, so which of the two a value
    /// is must be decided against its key: an owned entry accepted as an ordinary lease has its
    /// ownership erased by the next renewal's put or its fragments reclaimed by an expiry sweep,
    /// and an ordinary lease accepted under a session's `sidx:` range is residue attributed to a
    /// session that never staged it.
    PendingEntryNamespaceMismatch {
        /// The namespace the value was read under or offered to (`pending:` or `sidx:`).
        namespace: &'static str,
        /// The shape it carries (`owned` or `ordinary`).
        shape: &'static str,
    },
    /// An owned entry whose stored `owner` is not the upload id its own `sidx:` key names
    /// (`0016:353`). Honouring it would renew — or reclaim — one session's staged data under
    /// another session's identity, through the per-session `sidx:<upload-id>:` range that is the
    /// only way any pass enumerates owned entries (`0016:475-491`).
    OwnedEntryOwnerMismatch {
        /// The upload id the key names.
        key_owner: UploadId,
        /// The upload id the value claims.
        entry_owner: UploadId,
    },
    /// A [`StagedPlacement`] whose stored `EcScheme::ReedSolomon` is not one
    /// [`crate::erasure::supported`] can encode/decode — the rule
    /// [`RecordError::ChunkSchemeUnsupported`] applies to a committed chunk, applied to the
    /// **planned** geometry an owned entry carries (ADR-0045's invariant table, the #285 class).
    /// Reported without a chunk id because the value carries none: the id is in the key.
    StagedSchemeUnsupported {
        /// The rejected data-fragment count.
        k: u8,
        /// The parity-fragment count that accompanied it.
        m: u8,
    },
    /// A Complete's named-part list naming **no** part: there is no assembly to publish and
    /// no request identity a tombstone could match.
    NoPartsNamed,
    /// A named-part list naming one part number twice. Ascending part numbers are a Complete
    /// **validation** (`0016:707`, `:994`), and a repeat is not ascending: it is refused, never
    /// settled by whichever entry a map happened to keep — that would publish an assembly the
    /// client did not name.
    DuplicatePart {
        /// The part number named more than once.
        part_number: u32,
    },
    /// A named-part list whose part numbers are not strictly ascending (`0016:707`, `:994`).
    /// Refused, **never sorted**: sorting would publish, and fingerprint, an order the client
    /// never sent.
    PartsOutOfOrder {
        /// The part number found out of order.
        part_number: u32,
        /// The part number immediately before it in the list.
        previous: u32,
    },
    /// Text that is not the grammar of a composed [`MultipartEtag`], `<64 lowercase-hex>-<N>`
    /// with `N` in canonical decimal: no `-` separator, or a count that is not canonical — a
    /// sign, a leading zero, a non-digit or a second `-`, or no digits at all. A hex half that
    /// is not a digest is [`RecordError::DigestNotHex`].
    MultipartEtagMalformed {
        /// The rejected text.
        etag: String,
    },
    /// A composed [`MultipartEtag`] whose count is canonical decimal but outside
    /// `[1, MAX_PART_NUMBER]`. A Complete names a non-empty, strictly ascending list of part
    /// numbers the key space can address, so no assembly has zero parts or more than
    /// [`MAX_PART_NUMBER`]; a stored ETag claiming either names an assembly that cannot exist.
    EtagPartCountOutOfRange {
        /// The count as read — its canonical digits, deliberately **not** parsed into an
        /// integer: no integer width holds every canonical count, and one past the width would
        /// otherwise be reported as malformed rather than as the out-of-range number it is.
        count: String,
    },
    /// A retirement obligation's drain [`RetireCursor`] standing in a component the payload
    /// does not carry. The cursor is a position in the payload's own work, so one in work the
    /// payload never owed would have the drain resume where there is nothing to drain, and
    /// finish an obligation whose real work it never reached.
    RetireCursorComponentAbsent {
        /// The component the cursor names.
        component: &'static str,
    },
    /// A retirement obligation's drain [`RetireCursor`] naming no entry of the work its payload
    /// **lists**: a part number that is not a member of the `{parts}` set (past its last member,
    /// or between two runs), or an index at or past the length of a `{chunks}` list or a flat
    /// `{generation}` list. The drain writes the cursor at the next entry it has not drained, so
    /// a cursor off the list was written by no drain, and trusting it would skip work or finish
    /// the obligation with its records left.
    RetireCursorOutsideWork {
        /// The component the cursor names.
        component: &'static str,
        /// The entry it names.
        entry: u32,
    },
    /// A retirement obligation's drain [`RetireCursor`] past the key grammar's bound, for work
    /// the payload names only by a store range: a segment index past
    /// [`crate::metadata::MAX_SEGMENT_INDEX`] (`{seg}`, a segmented `{generation}`), or a part
    /// number outside `[1, MAX_PART_NUMBER]` (`{session}`, `{parts: "all"}`). Decode cannot
    /// know where such a range ends, only where its keys can end.
    RetireCursorUnaddressable {
        /// The component the cursor names.
        component: &'static str,
        /// The entry it names.
        entry: u32,
        /// The largest entry the key grammar can spell for it.
        max: u32,
    },
    /// A `retire:records:` obligation's drain [`RetireCursor`] naming an item inside its entry.
    /// A records-mode entry has no items: a `{parts}` member is its two records, deleted in one
    /// batch, and a `{seg}` index is one record. Only a `retire:bytes:` entry can need more
    /// marks than one batch carries.
    RetireCursorItemInRecordsMode {
        /// The component the cursor names.
        component: &'static str,
        /// The item it names.
        item: u32,
    },
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MalformedKey { namespace, key } => {
                write!(f, "malformed {namespace} key {key:?}")
            }
            Self::TokenNotHex { token } => write!(
                f,
                "{token:?} is not {TOKEN_HEX_LEN} lowercase-hex characters (a 128-bit token)"
            ),
            Self::PartNumberOutOfRange { part_number } => write!(
                f,
                "part number {part_number} is outside the format bound [1, {MAX_PART_NUMBER}]"
            ),
            Self::SlotIndexOutOfRange { index } => write!(
                f,
                "slot index {index} is outside the format bound [0, {MAX_SLOT_INDEX}]"
            ),
            Self::UnknownRetireMode { mode } => write!(
                f,
                "retire: key mode {mode:?} is neither `bytes` nor `records`"
            ),
            Self::DigestNotHex { digest } => write!(
                f,
                "{digest:?} is not 64 lowercase-hex characters (a SHA-256 digest)"
            ),
            Self::MalformedRecordValue { namespace, detail } => {
                write!(f, "malformed {namespace} record value: {detail}")
            }
            Self::NoncanonicalRecordValue { namespace } => write!(
                f,
                "{namespace} record value decodes but is not this codec's spelling of it: a \
                 CAS on its re-encoded bytes could never match the store"
            ),
            Self::MaxPartChunksZero => write!(f, "`max_part_chunks` is zero, so U_ref is zero"),
            Self::MaxInflightPartsZero => {
                write!(f, "`max_inflight_parts` is zero: no slot can be reserved")
            }
            Self::PartsPerSessionUnaddressable {
                max_parts_per_session,
            } => write!(
                f,
                "`max_parts_per_session` {max_parts_per_session} is past the format bound \
                 {MAX_PART_NUMBER} the part: key grammar can address"
            ),
            Self::InflightPartsExceedParts {
                max_inflight_parts,
                max_parts_per_session,
            } => write!(
                f,
                "`max_inflight_parts` {max_inflight_parts} exceeds `max_parts_per_session` \
                 {max_parts_per_session}"
            ),
            Self::StagingRangeUnscannable { owned_sidx } => write!(
                f,
                "owned sidx: entries per session {owned_sidx} is past SCAN_CAP/2 ({SCAN_HALF})"
            ),
            Self::StagedChunksBelowPart {
                max_staged_chunks,
                max_part_chunks,
            } => write!(
                f,
                "`max_staged_chunks` {max_staged_chunks} is below one maximal part's \
                 `max_part_chunks` {max_part_chunks}"
            ),
            Self::BudgetBelowFootprint { w_ref, u_ref } => write!(
                f,
                "`w_ref` {w_ref} is below one session's worst-case footprint U_ref {u_ref}"
            ),
            Self::MaxSessionsNotDerived { stored, derived } => write!(
                f,
                "stored `max_sessions` {stored} is not the {derived} its own profile derives"
            ),
            Self::PublishTargetKeyMismatch {
                session_parent,
                session_object,
                target_parent,
                target_name,
            } => write!(
                f,
                "publish_target ({target_parent}, {target_name:?}) disagrees with the \
                 session's own ({session_parent}, {session_object:?})"
            ),
            Self::PublishTargetEpochMismatch {
                session_epoch,
                target_epoch,
            } => write!(
                f,
                "publish_target epoch {target_epoch} disagrees with the session's own epoch \
                 {session_epoch}"
            ),
            Self::SegmentCursorUnaddressable { segments_written } => write!(
                f,
                "`segments_written` {segments_written} is past the {} segment records the \
                 `seg:` key grammar can address",
                metadata::MAX_SEGMENT_INDEX as u64 + 1
            ),
            Self::ChunkSchemeUnsupported { chunk_id, k, m } => write!(
                f,
                "chunk {chunk_id:032x}: invalid stored EC scheme rs({k},{m}); unsupported by \
                 the erasure coder"
            ),
            Self::SlotLeaseAlreadyLapsed {
                reserved_at_millis,
                lease_expiry_millis,
            } => write!(
                f,
                "slot lease_expiry_millis {lease_expiry_millis} is at or before its own \
                 reserved_at_millis {reserved_at_millis}"
            ),
            Self::PartLengthMismatch { declared, chunks } => write!(
                f,
                "declared `len` {declared} does not equal the chunks' summed length {chunks}"
            ),
            Self::PartLengthOverflow { chunks } => {
                write!(f, "summing {chunks} chunks' logical lengths overflows u64")
            }
            Self::SessionEpochNotRisen { found, required } => write!(
                f,
                "a session record at epoch {found} differs from the bytes required at epoch \
                 {required}: only a higher epoch can replace them"
            ),
            Self::PartRecordMissing { part_number } => write!(
                f,
                "part {part_number}'s record is gone while its session is still the bytes the \
                 commit required"
            ),
            Self::SessionRecordMissing { required } => write!(
                f,
                "the session record required at epoch {required} is gone while the slot key \
                 still holds a record; a terminal delete removes both in one batch"
            ),
            Self::PartNumberRunReversed { lo, hi } => {
                write!(f, "part-number run [{lo}, {hi}] is reversed")
            }
            Self::PartNumberRunsNotCoalesced { lo, previous_hi } => write!(
                f,
                "part-number run starting at {lo} overlaps or abuts the run ending at \
                 {previous_hi}: the encoding is coalesced, strictly ascending, non-adjacent runs"
            ),
            Self::RetireObligationOwesNothing { component } => {
                write!(f, "the retirement obligation's `{component}` owes nothing")
            }
            Self::RetireAllPartsWithoutSession => write!(
                f,
                "the `{ALL_PARTS}` part-number wildcard is stored without the `session` \
                 teardown component: only the teardown that installs it freezes the part range \
                 it names"
            ),
            Self::RetireModeMismatch {
                key_mode,
                component,
            } => write!(
                f,
                "a `{component}` retirement component is stored under a `{}` key",
                String::from_utf8_lossy(key_mode.prefix())
            ),
            Self::RetireTokenScopeMismatch { token, component } => write!(
                f,
                "a `{component}` retirement component is stored under a `{token}` token: the \
                 component's scope disagrees with its key"
            ),
            Self::RetireTokenSuffixMismatch {
                component,
                token_names_part,
            } => write!(
                f,
                "a `{component}` retirement component is stored under a token that {} a part \
                 attempt",
                if *token_names_part {
                    "names"
                } else {
                    "does not name"
                }
            ),
            Self::RetireGenerationIdentityMismatch {
                key_inode,
                key_version,
                payload_inode,
                payload_version,
            } => write!(
                f,
                "a generation payload for inode {payload_inode} version {payload_version} is \
                 stored under the token for inode {key_inode} version {key_version}"
            ),
            Self::RetireGenerationBothSources { inode, version } => write!(
                f,
                "the retired generation for inode {inode} version {version} names both an inline \
                 chunk list and a segment group: a generation is owed by one or the other"
            ),
            Self::RetireSegmentEpochMismatch {
                key_epoch,
                segment_epoch,
            } => write!(
                f,
                "a records obligation naming the epoch-{segment_epoch} segment group is stored \
                 under the session token for epoch {key_epoch}: the fence that ends an attempt \
                 installs its obligation, so the token names that attempt's own epoch"
            ),
            Self::TornOwnedEntry { present, absent } => write!(
                f,
                "pending entry carries `{present}` but not `{absent}`: both ownership fields or \
                 neither is the only valid shape"
            ),
            Self::PendingEntryNamespaceMismatch { namespace, shape } => write!(
                f,
                "a `{namespace}` value is never an {shape} pending entry, and this one is"
            ),
            Self::OwnedEntryOwnerMismatch {
                key_owner,
                entry_owner,
            } => write!(
                f,
                "owned entry names owner {entry_owner} but its sidx: key names upload id \
                 {key_owner}"
            ),
            Self::StagedSchemeUnsupported { k, m } => write!(
                f,
                "invalid staged EC scheme rs({k},{m}); unsupported by the erasure coder"
            ),
            Self::NoPartsNamed => write!(f, "the named-part list names no part"),
            Self::DuplicatePart { part_number } => write!(
                f,
                "part number {part_number} is named twice in a list that must be strictly \
                 ascending"
            ),
            Self::PartsOutOfOrder {
                part_number,
                previous,
            } => write!(
                f,
                "part number {part_number} follows {previous} in a list that must be strictly \
                 ascending: refused, never sorted"
            ),
            Self::MultipartEtagMalformed { etag } => write!(
                f,
                "{etag:?} is not `<64 lowercase-hex>-<N>` with a canonical decimal `N`, a \
                 composed multipart ETag"
            ),
            Self::EtagPartCountOutOfRange { count } => write!(
                f,
                "a multipart ETag's part count {count} is outside [1, {MAX_PART_NUMBER}]"
            ),
            Self::RetireCursorComponentAbsent { component } => write!(
                f,
                "the retirement obligation's drain cursor stands in `{component}`, a component \
                 its payload does not carry"
            ),
            Self::RetireCursorOutsideWork { component, entry } => write!(
                f,
                "the retirement obligation's drain cursor names entry {entry} of `{component}`, \
                 which the payload's own list does not hold"
            ),
            Self::RetireCursorUnaddressable {
                component,
                entry,
                max,
            } => write!(
                f,
                "the retirement obligation's drain cursor names entry {entry} of `{component}`, \
                 past the {max} its key grammar can spell"
            ),
            Self::RetireCursorItemInRecordsMode { component, item } => write!(
                f,
                "a retire:records: drain cursor names item {item} inside a `{component}` entry, \
                 and a records-mode entry has no items"
            ),
        }
    }
}

impl std::error::Error for RecordError {}

pub(super) fn malformed_key(namespace: &'static str, key: &[u8]) -> RecordError {
    RecordError::MalformedKey {
        namespace,
        key: String::from_utf8_lossy(key).into_owned(),
    }
}
