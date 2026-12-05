use super::*;

// ===========================================================================
// 5b. The restore-fence generation — the `mpufence` record VALUE (`0016:723-728`, X17b)
// ===========================================================================

/// The **restore-fence generation**, the value under [`MPUFENCE_KEY`]: which post-restore pass
/// last started on this store (`generation`, counted from 1) and whether that pass finished its
/// fence (`complete`). One record, written whole.
///
/// The post-restore pass (`wyrd_custodian::restore`) writes it twice: `{generation: N+1,
/// complete: false}` before its first write of any other record, and `{N+1, complete: true}`
/// after its last, only if every write it made was acknowledged committed and no upload
/// session needs a human. Both writes carry a precondition on the bytes the pass last saw
/// there, so a write that lands late never overwrites a newer pass's generation.
///
/// # What it cannot say
///
/// It is a claim about the pass that **wrote** it, kept in the store that pass fenced. A
/// metadata restore rewinds the whole store, this record included, so an image captured after
/// an earlier pass completed comes back reading `complete` until the next pass starts and
/// overwrites it. Read alone, it cannot tell this restore's completion from one the image
/// carried; a gateway gate on it needs a restore-scoped signal beside it (#508). Until then the
/// guarantee is the deployment ordering `0016:3017-3021` allows: the post-restore pass runs
/// before any gateway is re-enabled.
///
/// # Serialization identity
///
/// Closed and canonical, as [`AdmissionRecord`] is and for the same reason (both writes are a
/// compare-and-set on exact bytes): every field is required, unknown fields are refused, and
/// [`decode_fence_generation`] requires the input to be this codec's own spelling. A
/// `generation` of 0 is outside the field's wire type and refused at decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceGeneration {
    generation: NonZeroU64,
    complete: bool,
}

impl FenceGeneration {
    /// The not-complete record the pass that follows `prior` writes before anything else:
    /// generation 1 on a store whose record is absent, else `prior`'s generation plus one,
    /// whether or not `prior` completed. `None` after generation `u64::MAX`: there is no next.
    pub fn next(prior: Option<&Self>) -> Option<Self> {
        let generation = match prior {
            None => NonZeroU64::MIN,
            Some(prior) => prior.generation.checked_add(1)?,
        };
        Some(Self {
            generation,
            complete: false,
        })
    }

    /// This generation, recorded complete.
    pub const fn completed(self) -> Self {
        Self {
            generation: self.generation,
            complete: true,
        }
    }

    /// Which post-restore pass this is, counted from 1.
    pub const fn generation(&self) -> u64 {
        self.generation.get()
    }

    /// Whether that pass finished its fence with no upload session left for a human.
    pub const fn is_complete(&self) -> bool {
        self.complete
    }
}

/// Decode the `mpufence` value ([`MPUFENCE_KEY`]): a value that is not a well-formed
/// [`FenceGeneration`] (generation 0 included) is [`RecordError::MalformedRecordValue`], and
/// another spelling of a valid one is [`RecordError::NoncanonicalRecordValue`].
pub fn decode_fence_generation(value: &[u8]) -> Result<FenceGeneration, RecordError> {
    let record: FenceGeneration =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "mpufence",
            detail: err.to_string(),
        })?;
    require_canonical(record, value, "mpufence")
}

/// The canonical-bytes gate every `decode_*` in this module closes with: re-encode what
/// decoded and require the input bytes back, or the value is refused as
/// [`RecordError::NoncanonicalRecordValue`].
///
/// This is what turns each decoder's accepted set into **exactly** the encoder's image, byte
/// for byte — the property a whole-record CAS turns on (`0016:555-558`): serde reads a foreign
/// spelling of the same value (fields reordered, whitespace inserted, an equivalent `\u`
/// escape) without complaint, and every such spelling is a stored record that a decode→encode
/// caller could never CAS against (`require(key, encode(prior))`, `metadata.rs:1794`, `:1919`,
/// would `Conflict` forever) or would silently rewrite (`require(key, current)` on the raw
/// bytes, `metadata.rs:2012`). Two spellings of one record are the `require` hazard that two
/// spellings of one key are for `require_absent`, and this module already refuses the latter
/// (the canonical-key rule in the header) — so stored bytes only this codec's own writer could
/// have produced are the only bytes it will vouch for.
///
/// It lives at the `decode_*` seam and **only** there, because only that seam holds the bytes:
/// the store-wide [`crate::metadata::decode`] surface (S1) hands serde the parse and never
/// sees the input again, so canonicality is the one rule of these records S1 cannot check —
/// the reason the identity tests reach these entry points for it.
pub(super) fn require_canonical<T: Serialize>(
    record: T,
    value: &[u8],
    namespace: &'static str,
) -> Result<T, RecordError> {
    if metadata::encode(&record).as_ref() == value {
        Ok(record)
    } else {
        Err(RecordError::NoncanonicalRecordValue { namespace })
    }
}
