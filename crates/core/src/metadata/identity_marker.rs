//! The orphan-identity cleanup's **completion marker** (proposal 0016 decision 4, X111,
//! `0016:2650`): the record the custodian's cleanup writes once it has proved that every
//! `orphan:` mark names the event that last unreferenced its fragment, and the spelling every
//! `custodian:` position record shares.
//!
//! The cleanup that writes it, and the gate GC reads it through, are the custodian's
//! (`wyrd_custodian::orphan_identity`). The record lives here, beside the other records a
//! protocol writer and the custodian both read, because a writer in this crate reads it too:
//! [`unlink`](super::unlink) and the superseding commits route a removed map through one retirement
//! obligation only while the marker is valid (`0016:2650`), and this crate cannot depend on the
//! custodian (ADR-0010).

/// The **completion marker**: written once, by the cleanup pass whose lap certified, and read by
/// every GC pass, every cleanup pass, and every [`unlink`](super::unlink) or superseding commit whose removed map
/// would not fit one batch inline. Its value is a [`Marker`]: the restore-fence generation the lap
/// ran under and the instant it certified.
///
/// Written only by the cleanup, conditioned on the fence record, the lap record and the marker
/// itself as that pass read them; replaced only by a later certification, after a restore made it
/// invalid or its instant was found ahead of the loop clock; never deleted. Outside `orphan:`,
/// `inode:` and `pending:`, under the `custodian:` prefix the reaper's and the retirement walk's
/// position records use, so no reference-set scan or ledger walk reads it (ADR-0046 decision 1).
pub const MARKER_KEY: &[u8] = b"custodian:orphan-identity-marker";

/// The value under [`MARKER_KEY`]: the restore-fence generation the certifying lap ran under
/// (`None` when no fence record existed) and the instant it certified, in the loop clock's
/// milliseconds.
///
/// Stored as `fence=<generation|none> certified_at=<millis>`, decimals canonical. Decoding accepts
/// exactly what [`Marker::encode`] writes: anything else — another spelling, a generation of 0,
/// a field missing or added — is no marker at all, and the gate stays closed.
///
/// A marker is **valid** while it decodes exactly and names the restore-fence generation the
/// fence record (`crate::multipart::MPUFENCE_KEY`) holds now — an absent record is a value too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Marker {
    fence_generation: Option<u64>,
    certified_at_millis: u64,
}

impl Marker {
    /// A marker for a lap under `fence_generation` that certified at `certified_at_millis`;
    /// `None` for generation 0, which no fence record holds.
    pub fn new(fence_generation: Option<u64>, certified_at_millis: u64) -> Option<Self> {
        (fence_generation != Some(0)).then_some(Self {
            fence_generation,
            certified_at_millis,
        })
    }

    /// The restore-fence generation the lap ran under.
    pub fn fence_generation(&self) -> Option<u64> {
        self.fence_generation
    }

    /// The instant the lap certified.
    pub fn certified_at_millis(&self) -> u64 {
        self.certified_at_millis
    }

    /// The stored bytes.
    pub fn encode(&self) -> Vec<u8> {
        format!(
            "fence={} certified_at={}",
            fence_text(self.fence_generation),
            self.certified_at_millis
        )
        .into_bytes()
    }

    /// Decode stored bytes, exactly: `None` for anything [`Self::encode`] would not write.
    pub fn decode(value: &[u8]) -> Option<Self> {
        let [fence, certified] = fields(value, ["fence", "certified_at"])?;
        let marker = Self::new(parse_fence(fence)?, canonical(certified)?)?;
        (marker.encode() == value).then_some(marker)
    }
}

/// The text of a fence generation in a stored `custodian:` record.
pub fn fence_text(generation: Option<u64>) -> String {
    generation.map_or_else(|| "none".to_owned(), |generation| generation.to_string())
}

/// A stored fence generation: `none`, or a canonical decimal of at least 1.
pub fn parse_fence(text: &str) -> Option<Option<u64>> {
    if text == "none" {
        return Some(None);
    }
    canonical::<u64>(text)
        .filter(|&generation| generation >= 1)
        .map(Some)
}

/// A canonical decimal: ASCII digits only — so no sign reaches `from_str` — and no leading zero
/// but in `0` itself.
pub fn canonical<T: std::str::FromStr>(text: &str) -> Option<T> {
    let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let canonical = text == "0" || !text.starts_with('0');
    if digits && canonical {
        text.parse().ok()
    } else {
        None
    }
}

/// The values of exactly the `name=value` fields `names`, in that order, separated by single
/// spaces — or `None` for any other text.
pub fn fields<'v, const N: usize>(value: &'v [u8], names: [&str; N]) -> Option<[&'v str; N]> {
    let text = std::str::from_utf8(value).ok()?;
    let mut parts = text.split(' ');
    let mut out = [""; N];
    for (slot, name) in out.iter_mut().zip(names) {
        *slot = parts.next()?.strip_prefix(name)?.strip_prefix('=')?;
    }
    parts.next().is_none().then_some(out)
}

/// The codec's one spelling, and every other spelling refused.
#[cfg(test)]
mod tests;
