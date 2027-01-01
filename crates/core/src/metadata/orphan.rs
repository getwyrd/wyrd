use super::*;

/// The longest unreference-event identity an [`OrphanMark`] may carry, in bytes.
///
/// Every identity proposal 0016 enumerates is short ASCII (`0016:1174-1187`): a `retire:`
/// token (the longest, a per-part session token, is 94 bytes), an `<upload-id>:<epoch>`, an
/// `{inode, version}` pair, or a per-move nonce. The bound is what caps a decodable mark's
/// size, and so what a commit carrying marks costs: GC's reclaim intent carries each mark
/// twice — the exact-value precondition and the `reclaiming` value — for a whole batch of
/// marks in one commit, and an event free to grow to the value ceiling would put that commit
/// past the backend's transaction envelope on every pass. At this bound a mark encodes to at
/// most 328 bytes (pinned by this module's codec tests).
pub const MAX_ORPHAN_EVENT_LEN: usize = 256;

/// The one event identity no unreference writes: GC's own record that **a pass of its own read a
/// mark at this position**, and when ([`OrphanMark::observed`]; proposal 0016 decision 4.2, X96;
/// #1100).
///
/// A legacy mark carries the stamp its writer read while it built its commit, which says nothing
/// of when that commit applied. A write authorized before the commit applied — a fragment rebuilt
/// in place on a position the record still named — may land up to `W_write` after it applied,
/// however old the stamp. So GC does not retire a legacy mark's key on the writer's stamp: it
/// replaces the mark with this one, stamped from a clock reading taken after it read the mark, and
/// retires that only once the late-write deadline has passed since (`crates/custodian/src/gc.rs`).
///
/// It is a structured mark, so a reader older than the rule decodes it as one: it judges a
/// fragment under it by the stamp, which is never earlier than the mark it replaced, and keeps a
/// fragment-less one as the mark of an event it does not know. It holds no `:`; every identity a
/// writer spells does (a `retire:` token, an `<upload-id>:<epoch>`, a `repoint:` nonce), so it
/// names no retirement ([`OrphanMark::retire_token`]) and no writer's event, and
/// [`OrphanMark::structured`] refuses it.
pub const OBSERVED_EVENT: &str = "gc-observed";

/// The value of an `orphan:` mark, decoded: when its fragment became orphaned, which
/// unreference event wrote the mark, and whether GC has recorded its decision to reclaim the
/// fragment.
///
/// **Three stored shapes, one codec** ([`encode_orphan_mark`], [`decode_orphan_mark`]; proposal 0016,
/// `0016:1190-1216` and `:1321-1338`), defined here beside [`orphan_key`] for the reason the key
/// is: every writer and every reader of a mark goes through one definition, so no two of them
/// can spell a shape differently.
///
/// | Shape | Stored bytes | Carries |
/// |---|---|---|
/// | legacy | `1700000000000` | `orphaned_at_millis` alone: the bare decimal every writer before 0016 writes |
/// | structured | `{"orphaned_at_millis":N,"event":"E"}` | the identity of the unreference event that wrote it, too |
/// | reclaiming | `{"orphaned_at_millis":N,"event":"E","reclaiming":true}` | GC's recorded decision to reclaim; `event` is absent when the mark GC replaced was legacy |
///
/// A structured mark whose event is [`OBSERVED_EVENT`] is GC's **observed** mark
/// ([`Self::observed`]): the same stored shape, written by GC alone, in place of a legacy mark.
///
/// **Decoding accepts exactly what encoding writes** (ADR-0045). The shapes are told apart by
/// the bytes' own form — ASCII digits or a JSON object — and a decoded value is re-encoded and
/// refused unless it comes back byte for byte. So a legacy value round-trips unchanged, a reader
/// that only reads the ledger never rewrites a mark or restarts a grace clock
/// (`0016:1208-1211`), and an exact-value compare-and-swap may be built from a decoded mark and
/// match the stored bytes. Every other value — a non-canonical decimal (`007`, `+7`), fields
/// reordered, unknown or `null`, `"reclaiming":false`, an event outside [`Self::structured`]'s
/// grammar — is a [`RecordError`](crate::multipart::RecordError), never a value: a maintenance
/// pass keeps such a mark and its fragment and names it, and never acts on it (ADR-0045 decision
/// 3).
///
/// **No writer overwrites a `reclaiming` mark.** GC writes one by an exact-value
/// compare-and-swap from the bytes it read, commits it before it deletes the fragment, and
/// deletes the key after — blind (`0016:1312-1320`). From the instant it lands, any commit
/// preconditioned on the mark's earlier bytes (an adoption of a pre-marked position) fails.
/// The writer side of that, which 0016 leaves implicit: a writer that finds a `reclaiming` mark
/// must not replace it, neither with a fresh stamp nor with its own identity. GC's blind key
/// delete would take the new value with it, leaving whatever that writer meant it to evidence
/// with no evidence at all; and a position whose fragment GC is deleting is no place for a new
/// write either. A writer that needs the position marked waits until the key is gone — or holds
/// GC's observed mark, which is an ordinary mark to every writer — and writes under the
/// precondition of what it then reads. GC itself is the one that ends a `reclaiming` mark: it
/// deletes the key, or, where the mark it replaced was a legacy one, replaces it under its exact
/// bytes with an observed mark ([`OrphanMark::observed`]), which no adoption's precondition can
/// match either. Every mark writer that reads before it writes — the three-arm drain
/// (#659), the repoint pre-mark (#663) — inherits this rule. The writers that mark a position in
/// the same commit that dereferences it (a delete, a supersede) do not read first: GC swaps a
/// mark to `reclaiming` only on a position nothing referenced when it looked, and once every move
/// that re-places a chunk adopts under its mark's precondition (#663), nothing can reference that
/// position again before its key is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanMark {
    orphaned_at_millis: u64,
    event: Option<String>,
    reclaiming: bool,
}

impl OrphanMark {
    /// A legacy mark: the instant alone, stored as the bare decimal every writer before proposal
    /// 0016 writes.
    pub fn legacy(orphaned_at_millis: u64) -> Self {
        Self {
            orphaned_at_millis,
            event: None,
            reclaiming: false,
        }
    }

    /// A structured mark, naming the unreference event that wrote it.
    ///
    /// The identity grammar is the one [`decode_orphan_mark`] holds a stored value to: 1 to
    /// [`MAX_ORPHAN_EVENT_LEN`] bytes of visible ASCII other than `"` and `\` — every identity
    /// 0016 enumerates, and nothing JSON would escape, so a mark's encoded size is its event's
    /// size plus a constant. Anything else is refused here, so no writer can encode a mark the
    /// decoder would refuse. So is [`OBSERVED_EVENT`], which is no unreference's identity: only
    /// [`Self::observed`] builds a mark that carries it.
    pub fn structured(
        orphaned_at_millis: u64,
        event: impl Into<String>,
    ) -> std::result::Result<Self, crate::multipart::RecordError> {
        let event = checked_orphan_event(event.into())?;
        if event == OBSERVED_EVENT {
            return Err(crate::multipart::RecordError::MalformedRecordValue {
                namespace: "orphan:",
                detail: format!("event {event:?} is reserved for the mark GC writes"),
            });
        }
        Ok(Self {
            orphaned_at_millis,
            event: Some(event),
            reclaiming: false,
        })
    }

    /// GC's **observed** mark ([`OBSERVED_EVENT`]): a pass read a legacy mark at this position and
    /// replaced it, and `observed_at_millis` is that pass's clock reading, taken after it read the
    /// mark — or the replaced mark's own stamp where that is later, so the stamp never moves
    /// backwards. The stamp is where the fragment-less sweep's late-write deadline and a fragment's
    /// grace are both counted from.
    pub fn observed(observed_at_millis: u64) -> Self {
        Self {
            orphaned_at_millis: observed_at_millis,
            event: Some(OBSERVED_EVENT.to_string()),
            reclaiming: false,
        }
    }

    /// Whether this is GC's observed mark, in either state: its stamp is a GC pass's own reading,
    /// taken after the commit that unreferenced the position had applied.
    pub fn is_observed(&self) -> bool {
        self.event.as_deref() == Some(OBSERVED_EVENT)
    }

    /// Whether the stamp is one a **writer** read before its commit applied, with nothing to say
    /// when it did: a legacy mark, or the `reclaiming` mark GC made of one. GC never deletes such
    /// a mark's key; it leaves an observed mark there first ([`Self::observed`]).
    pub fn is_writer_stamped_legacy(&self) -> bool {
        self.event.is_none()
    }

    /// This mark in its terminal `reclaiming` state: the same stamp and the same event (none,
    /// for a legacy mark), so the compare-and-swap that writes it disturbs nothing the grace
    /// test was measured from (`0016:1331-1332`).
    pub fn into_reclaiming(self) -> Self {
        Self {
            reclaiming: true,
            ..self
        }
    }

    /// The instant the fragment became orphaned — where its grace window starts.
    pub fn orphaned_at_millis(&self) -> u64 {
        self.orphaned_at_millis
    }

    /// The identity of the unreference event that wrote the mark; `None` for a legacy mark, and
    /// for a `reclaiming` mark that replaced one.
    pub fn event(&self) -> Option<&str> {
        self.event.as_deref()
    }

    /// Whether GC has recorded its decision to reclaim the fragment: the reclamation is already
    /// decided, and what remains is to finish it (`0016:1321-1333`).
    pub fn is_reclaiming(&self) -> bool {
        self.reclaiming
    }

    /// The retirement token this mark's event spells, if it spells one: the obligation whose
    /// `retire:bytes:` key ([`crate::multipart::retire_key`]) is still present while that
    /// retirement drains, and whose absence says it has drained (`0016:1242-1247`).
    ///
    /// Read through the `retire:` key grammar's own parser ([`crate::multipart::parse_retire_key`]),
    /// so an event is a token only in the one spelling a retirement is installed under. An event
    /// that is not a token — a repoint pre-mark's per-move nonce, an owned-staging walk's
    /// `<upload-id>:<epoch>` — names no obligation, and answers `None`.
    pub fn retire_token(&self) -> Option<crate::multipart::RetireToken> {
        let event = self.event.as_deref()?;
        let mut key = crate::multipart::RETIRE_BYTES_PREFIX.to_vec();
        key.extend_from_slice(event.as_bytes());
        match crate::multipart::parse_retire_key(&key) {
            Ok((crate::multipart::RetireMode::Bytes, token)) => Some(token),
            _ => None,
        }
    }
}

/// The JSON form of the structured and `reclaiming` shapes. Field order is the stored order;
/// `event` and `reclaiming` are omitted when absent or false, never written as defaults, so a
/// structured mark and a `reclaiming` one differ by exactly the `"reclaiming":true` suffix.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OrphanMarkWire {
    orphaned_at_millis: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    reclaiming: bool,
}

/// An event identity [`OrphanMark::structured`] and [`decode_orphan_mark`] both accept: 1 to
/// [`MAX_ORPHAN_EVENT_LEN`] bytes of visible ASCII other than `"` and `\`.
fn checked_orphan_event(
    event: String,
) -> std::result::Result<String, crate::multipart::RecordError> {
    let visible = |b: &u8| matches!(b, 0x21..=0x7e) && *b != b'"' && *b != b'\\';
    if (1..=MAX_ORPHAN_EVENT_LEN).contains(&event.len()) && event.bytes().all(|b| visible(&b)) {
        Ok(event)
    } else {
        Err(crate::multipart::RecordError::MalformedRecordValue {
            namespace: "orphan:",
            detail: format!(
                "event {event:?} is not 1 to {MAX_ORPHAN_EVENT_LEN} bytes of visible ASCII \
                 other than `\"` and `\\`"
            ),
        })
    }
}

/// Encode an [`OrphanMark`] in its shape: the bare decimal for a legacy mark — byte for byte
/// what every writer before proposal 0016 writes — and the JSON object otherwise.
pub fn encode_orphan_mark(mark: &OrphanMark) -> Bytes {
    if mark.event.is_none() && !mark.reclaiming {
        return Bytes::from(mark.orphaned_at_millis.to_string());
    }
    encode(&OrphanMarkWire {
        orphaned_at_millis: mark.orphaned_at_millis,
        event: mark.event.clone(),
        reclaiming: mark.reclaiming,
    })
}

/// Decode an `orphan:` value into its [`OrphanMark`], accepting exactly the bytes
/// [`encode_orphan_mark`] writes and refusing everything else (see [`OrphanMark`]).
///
/// A value that is not a mark of any shape is
/// [`RecordError::MalformedRecordValue`](crate::multipart::RecordError::MalformedRecordValue);
/// one that reads as a mark in some other spelling than this codec's — a leading zero,
/// whitespace inside the object, reordered fields, a default written out — is
/// [`RecordError::NoncanonicalRecordValue`](crate::multipart::RecordError::NoncanonicalRecordValue),
/// because a compare-and-swap built from the decoded mark could never match those bytes.
pub fn decode_orphan_mark(
    value: &[u8],
) -> std::result::Result<OrphanMark, crate::multipart::RecordError> {
    let malformed = |detail: String| crate::multipart::RecordError::MalformedRecordValue {
        namespace: "orphan:",
        detail,
    };
    let mark = if !value.is_empty() && value.iter().all(u8::is_ascii_digit) {
        // The legacy shape. Digits alone reach `from_str`, so no sign can; a leading zero reads
        // as a number here and is refused as non-canonical below.
        let at = std::str::from_utf8(value)
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .ok_or_else(|| malformed("a bare decimal past u64".to_string()))?;
        OrphanMark::legacy(at)
    } else {
        let wire: OrphanMarkWire =
            serde_json::from_slice(value).map_err(|err| malformed(err.to_string()))?;
        OrphanMark {
            orphaned_at_millis: wire.orphaned_at_millis,
            event: wire.event.map(checked_orphan_event).transpose()?,
            reclaiming: wire.reclaiming,
        }
    };
    if encode_orphan_mark(&mark).as_ref() != value {
        return Err(crate::multipart::RecordError::NoncanonicalRecordValue {
            namespace: "orphan:",
        });
    }
    Ok(mark)
}
