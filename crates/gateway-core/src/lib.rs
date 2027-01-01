//! The **shared gateway seam** — the protocol-agnostic object surface every
//! client-facing gateway front-door (S3 today; NFS / a future verb next) is generic
//! over, so a wire layer never names a concrete backend composition.
//!
//! # Why this crate exists (issue #364 carry-forward, T5-a crate boundary)
//! The S3 wire surface must **not calcify inside `crates/server`** (the composition
//! root). Extracting it to a dedicated [`wyrd-gateway-s3`] crate needs a seam both the
//! wire layer and the composing binary can name without either depending on the other's
//! internals: the wire crate is generic over [`ObjectGateway`] (defined here), and
//! `wyrd-server`'s `Gateway` *implements* it. Because the seam lives in this neutral
//! crate — not in `gateway-s3` and not in `server` — a second gateway front-door
//! (`gateway-nfs`, …) implements the *same* seam without depending on the S3 crate, and
//! the ADR-0010 rule holds: concretes are wired only at the composition root, never in a
//! wire layer.
//!
//! The seam is deliberately **narrow and neutral**: object PUT (streaming), object GET
//! (streaming), object DELETE (idempotent). No S3 vocabulary (SigV4, `aws-chunked`,
//! buckets) leaks in — those are the S3 crate's concern. The one cross-layer value the
//! seam carries is [`ContentHash`]: an *optional* integrity check a protocol may have
//! authenticated the body against, verified by the implementer **before commit** and
//! **after** the body has streamed (never buffered).

#![forbid(unsafe_code)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::Stream;
use wyrd_traits::Result;

/// A GET response body: a boxed byte stream. Boxed (not a concrete stream type) so the
/// seam names no runtime detail — an implementer over `tokio` channels and one over a
/// synchronous reader both fit, and the S3 layer feeds it straight into an HTTP body.
pub type ObjectStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// A GET response: the committed object's total byte length **and** its streamed body.
///
/// The length is carried alongside the stream so a wire layer can set an accurate framing
/// header (S3's `Content-Length`). Once the `200 OK` status line is on the wire the body
/// stream carries no in-band error channel, so a fault *mid-stream* (e.g. a fragment
/// reclaimed by a racing DELETE) can only end the body early. With an accurate declared
/// length a client **detects** that short read as a truncated response instead of mistaking
/// it for a complete object; without it, a single-chunk object silently truncates to zero
/// bytes and the client cannot tell (issue #364 carry-forward: streaming GET fault framing).
pub struct ObjectRead {
    /// The object's total length in bytes (its committed inode size).
    pub size: u64,
    /// The object body as a bounded, chunk-at-a-time byte stream.
    pub stream: ObjectStream,
    /// The object's content digest (opaque change-token), if recorded — the wire layer
    /// quotes it as S3's `ETag`. `None` for a record written before object metadata was
    /// modelled, in which case the wire layer omits the header (ADR-0047).
    pub etag: Option<String>,
    /// The `Content-Type` the writer declared, round-tripped verbatim. `None` falls back
    /// to `application/octet-stream` on the wire.
    pub content_type: Option<String>,
    /// Content-publication time (epoch millis); the wire layer renders it as an RFC-7231
    /// `Last-Modified`. `None` when unrecorded.
    pub modified: Option<u64>,
}

/// A **HEAD** response: the same header-bearing metadata [`ObjectRead`] carries, without a
/// body stream. Deliberately its own type rather than `ObjectRead` with the `stream` field
/// ignored — resolving one would force a metadata-only lookup to conjure a stream it never
/// plays out (or spawn a reader task solely to satisfy the type), which defeats the point of
/// a HEAD costing metadata round-trips, not data reads (issue #506).
pub struct ObjectMeta {
    /// The object's total length in bytes (its committed inode size) — the wire layer's
    /// `Content-Length`.
    pub size: u64,
    /// The object's content digest (opaque change-token), if recorded — the wire layer
    /// quotes it as S3's `ETag`. `None` for a record written before object metadata was
    /// modelled, in which case the wire layer omits the header (ADR-0047).
    pub etag: Option<String>,
    /// The `Content-Type` the writer declared, round-tripped verbatim. `None` falls back
    /// to `application/octet-stream` on the wire.
    pub content_type: Option<String>,
    /// Content-publication time (epoch millis); the wire layer renders it as an RFC-7231
    /// `Last-Modified`. `None` when unrecorded.
    pub modified: Option<u64>,
}

/// A byte range a client asked for, in **object-byte terms** (issue #510) — the seam names
/// NO HTTP `Range` vocabulary (the suffix/open/closed forms below are byte-offset math, not
/// the `bytes=` header grammar). The wire layer parses the client's `Range:` header into one
/// of these and maps the [`RangeOutcome`] back onto 206/416/`Content-Range`.
///
/// The range is carried UNRESOLVED (not a pre-clamped `(offset, len)`): the implementer
/// resolves it against the object's own size *at read time*, so the span, the metadata, and
/// the streamed bytes all come from ONE inode resolve. A pre-resolved `(offset, len)` derived
/// from a *separate* metadata lookup would reopen a TOCTOU window — a racing overwrite between
/// that lookup and the body read could emit a `206` whose `Content-Range`/`ETag` name one
/// version while the bytes are another, poisoning an ETag-keyed cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=a-b` — the inclusive byte range `[a, b]` (`b >= a`; the wire layer rejects an
    /// inverted range as malformed before it reaches here).
    FromTo(u64, u64),
    /// `bytes=a-` — from byte `a` to the end of the object.
    From(u64),
    /// `bytes=-n` — the final `n` bytes of the object. `n == 0` resolves to
    /// [`RangeOutcome::Unsatisfiable`] (a grammatically valid but empty suffix → 416).
    Suffix(u64),
}

/// The result of a ranged read (issue #510): the object's metadata AND the range outcome,
/// both from a **single** inode resolve so a `206`'s headers and body can never mix object
/// versions. The outer `None` (on the seam's `Result<Option<RangeRead>>`) means no committed
/// object — the wire layer answers `404 NoSuchKey`.
pub struct RangeRead {
    /// The object's metadata, resolved from the SAME snapshot as [`Self::outcome`]'s stream,
    /// so the wire layer frames the `206`'s `Content-Range`/`ETag`/`Last-Modified` (and a
    /// `416`'s `bytes */{size}`) against the version the bytes came from.
    pub meta: ObjectMeta,
    /// Whether the range was satisfiable against this object's size, and — when it was — the
    /// covering-chunk stream.
    pub outcome: RangeOutcome,
}

/// Whether a [`ByteRange`] resolved to a satisfiable span (with its stream) or not.
pub enum RangeOutcome {
    /// A satisfiable span `[offset, offset + len)` with `len >= 1`, plus a stream over ONLY
    /// the chunks overlapping the span (never the whole object, discarded wire-side).
    Satisfiable {
        /// The absolute start byte of the span.
        offset: u64,
        /// The span length (`>= 1`) — the wire layer's `206` `Content-Length`.
        len: u64,
        /// The span's bytes, chunk-at-a-time.
        stream: ObjectStream,
    },
    /// Syntactically valid but not satisfiable against this object's size (start at/after the
    /// end, or any range against a zero-byte object) — the wire layer answers `416` with
    /// `Content-Range: bytes */{size}` (`size` from [`RangeRead::meta`]).
    Unsatisfiable,
}

/// What tells one published version of a key from another: its ETag and publication time. An
/// overwrite's time is ordered after its predecessor's (#768), so equal bytes written again
/// still differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation {
    /// [`ObjectRead::etag`].
    pub etag: Option<String>,
    /// [`ObjectRead::modified`].
    pub modified: Option<u64>,
}

/// What one write committed ([`ObjectGateway::publish_object_streaming`]): the fields of the
/// published object a caller cannot know before the commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedObject {
    /// The committed object's ETag, unquoted, as [`ObjectGateway::put_object_streaming`]
    /// answers it.
    pub etag: String,
    /// The publication time the commit **stored**, in epoch milliseconds (ADR-0047). It can be
    /// later than the writer's clock: an overwrite is ordered after the version it replaced
    /// (#768). `None` when the gateway reports none.
    pub modified: Option<u64>,
}

/// Resolve a [`ByteRange`] against a known object `size` into a concrete `(offset, len)`
/// span, clamping to the object as RFC 9110 §14.1.2 requires (an end past the last byte is
/// truncated; a suffix larger than the object is the whole object). `None` when the range is
/// unsatisfiable (start at/after the end, a zero-length suffix, or any range against a
/// zero-byte object) — the caller answers `416`. Shared by the seam's default implementation
/// and every overriding gateway so the span math has ONE definition.
pub fn resolve_byte_range(range: ByteRange, size: u64) -> Option<(u64, u64)> {
    match range {
        ByteRange::FromTo(a, b) => {
            if a >= size || b < a {
                None
            } else {
                let end = b.min(size - 1); // clamp to the last byte
                Some((a, end - a + 1))
            }
        }
        ByteRange::From(a) => {
            if a >= size {
                None
            } else {
                Some((a, size - a))
            }
        }
        ByteRange::Suffix(n) => {
            // A zero-length suffix (`bytes=-0`) is unsatisfiable, as is any suffix against a
            // zero-byte object.
            if size == 0 || n == 0 {
                None
            } else {
                let n = n.min(size); // a suffix longer than the object is the whole object
                Some((size - n, n))
            }
        }
    }
}

/// Adapt a full-object body `stream` into the sub-span `[offset, offset + len)` by skipping
/// the leading `offset` bytes and yielding the next `len` — the wire-side slice the seam's
/// **default** [`ObjectGateway::get_object_range`] uses for a gateway with no chunk-aware
/// ranged read. A mid-stream error is forwarded once and ends the slice. This buffers no more
/// than one source chunk at a time (each `Bytes::slice` is a cheap refcount), so the "stream,
/// don't buffer" invariant holds even in the default.
fn slice_object_stream(inner: ObjectStream, offset: u64, len: u64) -> ObjectStream {
    use futures_util::StreamExt;
    Box::pin(futures_util::stream::unfold(
        (inner, offset, len),
        |(mut inner, mut skip, mut remaining)| async move {
            loop {
                if remaining == 0 {
                    return None;
                }
                match inner.next().await {
                    None => return None,
                    // Forward the error, then end the slice (state `remaining = 0`).
                    Some(Err(err)) => return Some((Err(err), (inner, 0, 0))),
                    Some(Ok(mut chunk)) => {
                        if skip > 0 {
                            let s = (skip as usize).min(chunk.len());
                            chunk = chunk.slice(s..);
                            skip -= s as u64;
                            if chunk.is_empty() {
                                continue; // this source chunk was entirely before the span
                            }
                        }
                        let take = (remaining as usize).min(chunk.len());
                        let out = chunk.slice(0..take);
                        remaining -= take as u64;
                        return Some((Ok(out), (inner, skip, remaining)));
                    }
                }
            }
        },
    ))
}

/// One object in a container listing (issue #507): the object's key **relative to the
/// container** (the container segment already stripped) plus the wire-relevant metadata a
/// listing row carries. The S3 wire layer renders it as `<Contents>`; this type names **no** S3
/// vocabulary (buckets, delimiters, tokens) — those stay in the S3 crate (ADR-0010, ADR-0046
/// dec. 6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// The object key, relative to the container (the container segment stripped).
    pub key: String,
    /// The object's total length in bytes (its committed inode size).
    pub size: u64,
    /// The object's content digest (opaque change-token), if recorded — the wire layer
    /// quotes it as S3's `ETag`. `None` for a record written before object metadata was
    /// modelled (ADR-0047).
    pub etag: Option<String>,
    /// Content-publication time (epoch millis); the wire layer renders it as an ISO-8601
    /// `<LastModified>`. `None` when unrecorded.
    pub modified: Option<u64>,
}

/// What one page of a container listing asks for ([`ContainerGateway::list_container`], #1328).
///
/// Names are relative to the container and compare as raw bytes. The names under
/// [`prefix`](Self::prefix) are listed in that order, as objects or, with a
/// [`separator`](Self::separator), rolled up into groups; an object and a group are one entry
/// each.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ListingRequest<'a> {
    /// List only the names that start with this. Empty for every name.
    pub prefix: &'a str,
    /// Roll up the names that hold this text past the prefix. Such a name's **group** is the name
    /// up to and including the first place it occurs there, and every name of one group is
    /// listed as one entry. Never empty; `None` rolls up nothing.
    pub separator: Option<&'a str>,
    /// List only the entries past this point. `None` for a listing from its start.
    pub after: Option<ResumePoint<'a>>,
    /// The most entries the page may hold. With 0 the page is empty and no name is read: the
    /// answer says only whether the container exists.
    pub limit: usize,
}

/// Where a page of a container listing resumes ([`ListingRequest::after`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumePoint<'a> {
    /// The entries that sort strictly after this name, whether or not anything has it. A group is
    /// compared by the group itself, so a name inside a group of the request, or naming it, is past
    /// the whole group.
    Name(&'a str),
    /// The entries that sort after **every** name that starts with this: what follows a
    /// [`ListingEntry::Group`]. It holds whatever the request's prefix and separator are, so a
    /// walk that stops rolling up is not listed the names of a group it already has. No name says
    /// this: whatever text follows the group, a name of the group may sort after it.
    Group(&'a str),
}

/// One page of a container listing: the answer to a [`ListingRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListingPage {
    /// The page's entries, in order. Fewer than the request's limit only when nothing follows.
    pub entries: Vec<ListingEntry>,
    /// Whether an entry follows these. Exact: a name that cannot be listed never makes it `true`.
    /// `entries` is never empty then, and the next page is asked for after the last of them: after
    /// an object's [`ResumePoint::Name`], or a group's [`ResumePoint::Group`].
    pub more: bool,
}

/// One entry of a [`ListingPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListingEntry {
    /// An object.
    Object(ListedObject),
    /// A group of names ([`ListingRequest::separator`]) that holds an object at least.
    Group(String),
}

/// One container in [`ContainerGateway::list_containers`]'s answer: its name and its creation
/// time, as its record holds them (#1222, ADR-0046 decision 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedContainer {
    /// The container's name.
    pub name: String,
    /// When the container was created, in milliseconds since the Unix epoch, as its record
    /// holds it; the wire layer renders it (S3's `CreationDate`).
    pub created_millis: u64,
}

/// The payload-integrity instruction a gateway hands its object-store for a streaming PUT.
///
/// Neutral by design: a protocol that authenticated the body against a known hash (S3's
/// signed `x-amz-content-sha256`) asks the store to [`Expected`](ContentHash::Expected)
/// that hash; a protocol that already authenticated the body some other way (S3's
/// per-chunk `aws-chunked` signatures) or deliberately left it unsigned asks for
/// [`Unverified`](ContentHash::Unverified). The store verifies an `Expected` hash against
/// the streamed body **before** it commits, so a body that does not match the claim is
/// rejected before it is ever published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContentHash {
    /// The streamed body must hash (SHA-256, lower-case hex) to this value; the write is
    /// rejected before commit if it does not.
    Expected(String),
    /// No content-hash check — the body's integrity is guaranteed elsewhere (unsigned,
    /// or already authenticated chunk-by-chunk) or deliberately unchecked.
    Unverified,
}

/// The neutral errors a gateway object-store surfaces through the boxed [`Result`], so a
/// wire layer can map them onto its protocol's status codes without depending on the
/// implementer's internals. A wire layer downcasts the boxed error to this.
#[derive(Debug, PartialEq, Eq)]
pub enum GatewayError {
    /// A concurrent writer won the commit; this write was rejected rather than allowed to
    /// corrupt the object.
    Conflict,
    /// A directory entry pointed at an object record the store does not hold.
    DanglingDirent,
    /// The container the object key names has no record (ADR-0046 decision 4): it was never
    /// created, or its record was removed before this verb's commit. Nothing was read, written
    /// or removed. A wire layer answers it as its protocol's missing container (S3:
    /// `404 NoSuchBucket`), never as a missing object.
    NoSuchContainer,
    /// A streaming PUT's delivered bytes did not hash to the [`ContentHash::Expected`]
    /// value — rejected before the write was published.
    PayloadMismatch,
    /// A single PUT's declared length is above the largest object one PUT can publish
    /// (`limit` bytes, fixed by the implementer's chunk size) — refused before any of its
    /// bytes were read or written (#671).
    EntityTooLarge {
        /// The object length the PUT declared.
        declared: u64,
        /// The largest single PUT the implementer accepts, in bytes.
        limit: u64,
    },
    /// A PUT's body delivered more or fewer bytes than its declared length — refused, never
    /// published (#671). A body is stopped as soon as it passes the declared length.
    LengthMismatch {
        /// The object length the PUT declared.
        declared: u64,
    },
    /// A multipart upload's records are stamped under a clock other than the one the
    /// implementer stamps under, so a part of it is refused before anything is written
    /// (#1194). Every writer of a time stamp into an upload must share the upload's clock, or
    /// the reaper that judges the upload by that clock would read a stamp of another one
    /// (proposal 0016, *The clock lifecycle and its owner*). No change to the request clears
    /// it, and only an operator can (the implementer raises an alarm naming both clocks), so a
    /// wire layer answers it as a service fault: `503`, as proposal 0016 asks.
    ForeignClock {
        /// The upload the request named.
        upload_id: String,
        /// The clock source the upload's records name.
        upload_clock: String,
        /// The clock source the implementer stamps under.
        gateway_clock: String,
    },
    /// A chunk of the object cannot be rebuilt from the fragments that are readable now: fewer
    /// than the `need` its erasure code requires (#464). The object's record is intact and no
    /// wrong byte was produced. Storage servers that are down may return, so a wire layer that
    /// has sent nothing yet answers it as a retryable service fault (S3: `503`), never as a
    /// missing object. Carried as an item of a GET's body stream
    /// ([`ObjectRead::stream`]), where the read of a chunk happens.
    ObjectUnavailable {
        /// The chunk that cannot be rebuilt.
        chunk_id: wyrd_traits::ChunkId,
        /// How many of its fragments were readable and valid.
        have: usize,
        /// How many its erasure code needs.
        need: usize,
    },
}

impl std::fmt::Display for GatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GatewayError::Conflict => write!(f, "put rejected: a concurrent writer won the commit"),
            GatewayError::DanglingDirent => write!(f, "dangling directory entry: object missing"),
            GatewayError::NoSuchContainer => {
                write!(f, "the container the object key names does not exist")
            }
            GatewayError::PayloadMismatch => {
                write!(f, "payload does not match the expected content hash")
            }
            GatewayError::EntityTooLarge { declared, limit } => write!(
                f,
                "object of {declared} bytes is larger than the {limit}-byte single PUT limit"
            ),
            GatewayError::LengthMismatch { declared } => write!(
                f,
                "body length does not match the declared object length of {declared} bytes"
            ),
            GatewayError::ForeignClock {
                upload_id,
                upload_clock,
                gateway_clock,
            } => write!(
                f,
                "upload {upload_id} is stamped under clock source {upload_clock:?}, not this \
                 gateway's {gateway_clock:?}, so no part of it is written here"
            ),
            GatewayError::ObjectUnavailable {
                chunk_id,
                have,
                need,
            } => write!(
                f,
                "object unavailable: chunk {chunk_id:032x} has {have} readable fragments of the \
                 {need} its erasure code needs"
            ),
        }
    }
}

impl std::error::Error for GatewayError {}

/// The object surface a client-facing gateway front-door drives — the seam a wire layer
/// (e.g. [`wyrd-gateway-s3`]) is generic over. An implementer (`wyrd-server`'s `Gateway`)
/// maps each method onto its composed write/read/delete paths; the wire layer never sees
/// a concrete backend.
///
/// Every method streams — a PUT source and a GET response are byte streams, never a
/// buffered whole object — so the "stream, don't buffer" invariant (0015:789 OOM cliff)
/// holds at the seam, not merely inside one implementation.
///
/// **Containers.** A key is `{container}/{name}`: the container an object is stored in is the
/// key's segment before its first `/` (the flat encoding of ADR-0046 decision 3, the one
/// [`ContainerGateway::list_container`] lists by). An implementer that keeps containers answers
/// every method on a key whose container has no record with [`GatewayError::NoSuchContainer`]
/// — never a missing object, and never a write or a removal — and commits a write or a removal
/// only under a precondition on that record in the same commit (ADR-0046 decision 4), so no
/// object is published into, or removed from, a container that is gone. No method takes a
/// container of its own: the container travels in the key, and the trait stays object-only
/// (ADR-0046 decision 6).
pub trait ObjectGateway: Send + Sync + 'static {
    /// Store the object whose bytes arrive over `source` under `key`, creating it or
    /// overwriting an existing one, without ever holding the whole object in memory.
    /// `expected` is the payload-integrity check (verified before commit); a body that
    /// fails it is rejected before publication. `content_type` is the writer's declared
    /// `Content-Type` (round-tripped verbatim, `None` if the client sent none). Returns
    /// the committed object's **ETag** — the content digest as an opaque change-token; the
    /// wire layer quotes it as S3's `ETag` header (ADR-0047). A concurrent writer loses
    /// with [`GatewayError::Conflict`] rather than corrupting the object.
    ///
    /// `declared_len` is the object length the client declared up front (#671). An
    /// implementer refuses a length above the largest object one PUT can publish with
    /// [`GatewayError::EntityTooLarge`] **before polling `source`**, so an oversize PUT is
    /// refused from its headers and none of its bytes are written; and it holds `source` to
    /// `declared_len`, answering [`GatewayError::LengthMismatch`] as soon as the body passes
    /// it, or when the body ends short of it, never publishing either.
    fn put_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        expected: ContentHash,
        content_type: Option<String>,
    ) -> impl Future<Output = Result<String>> + Send
    where
        S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static;

    /// [`put_object_streaming`](Self::put_object_streaming), answering what the write
    /// **committed** ([`PublishedObject`]): the ETag, and the publication time as it is stored.
    /// For a caller whose answer must describe the object it wrote (an S3 `CopyObject`, #766).
    ///
    /// The time is the one this write's own commit stored, never one read back after it: by
    /// then another writer may have published, and the answer would describe that writer's
    /// object. An implementer that keeps publication times overrides this. The default answers
    /// `None` for a time `put_object_streaming` does not report, which the wire layer omits; it
    /// never invents one.
    fn publish_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        expected: ContentHash,
        content_type: Option<String>,
    ) -> impl Future<Output = Result<PublishedObject>> + Send
    where
        S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        async move {
            let etag = self
                .put_object_streaming(key, source, declared_len, expected, content_type)
                .await?;
            Ok(PublishedObject {
                etag,
                modified: None,
            })
        }
    }

    /// [`publish_object_streaming`](Self::publish_object_streaming), committing only while
    /// `key` still holds the generation `read` describes: the write of a copy onto itself
    /// (#766), whose bytes are that generation's. A key written or removed since answers
    /// [`GatewayError::Conflict`] and nothing is published.
    ///
    /// The default refuses every call: an implementer that cannot make the check part of its
    /// commit must not publish.
    fn republish_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        content_type: Option<String>,
        read: Generation,
    ) -> impl Future<Output = Result<PublishedObject>> + Send
    where
        S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        let _ = (key, source, declared_len, content_type, read);
        async move { Err(GatewayError::Conflict.into()) }
    }

    /// Read the object under `key` as its total length plus a bounded, chunk-at-a-time body
    /// stream (so a GET never materialises the whole object), or `None` if `key` has no
    /// committed object. The length lets the wire layer frame the response so a body truncated
    /// by a mid-stream fault is detectable (see [`ObjectRead`]).
    fn get_object_streaming(
        self: Arc<Self>,
        key: &str,
    ) -> impl Future<Output = Result<Option<ObjectRead>>> + Send;

    /// Read the byte `range` of the object under `key` (issue #510): the object's metadata
    /// **and** the range outcome, resolved from ONE inode snapshot so a `206`'s headers and
    /// body can never mix versions. `None` if `key` has no committed object.
    ///
    /// The seam names no HTTP vocabulary: the wire layer parses the client's `Range:` header
    /// into a [`ByteRange`] and maps the returned [`RangeOutcome`] back onto 206/416. The
    /// implementer resolves the range against its OWN freshly-read size ([`resolve_byte_range`]),
    /// so the span, the `Content-Range` size, and the streamed bytes are all one version — a
    /// range pre-resolved against a *separate* metadata lookup would reopen the head-then-read
    /// TOCTOU (a racing overwrite could emit a version-mixed 206 that poisons an ETag-keyed
    /// cache). A satisfiable read streams **only the chunks overlapping the span**, never the
    /// whole object discarded wire-side (issue #510 anti-wire-side-discard oracle), and its
    /// `206` `Content-Length` is the SPAN length, so a body cut short by a mid-stream fault is
    /// still a detectable truncation of the requested span (issue #364, applied to the span).
    ///
    /// The **default** is correctness-preserving, not a landmine: it reads the whole object
    /// through [`get_object_streaming`](Self::get_object_streaming) (one resolve → meta + full
    /// stream) and slices the span off wire-side. That is exactly the whole-object read the
    /// chunk-aware override avoids for large objects — but as a default it is *correct* and
    /// *atomic* (meta and bytes from the one streaming resolve), so a gateway that does not
    /// override still answers a ranged GET of an existing object with a correct `206`/`416`
    /// rather than a `404` after the wire layer has advertised `Accept-Ranges: bytes`. The
    /// composition root's real gateway overrides it with a chunk-map walk that fetches only the
    /// covering chunks.
    fn get_object_range(
        self: Arc<Self>,
        key: &str,
        range: ByteRange,
    ) -> impl Future<Output = Result<Option<RangeRead>>> + Send {
        async move {
            let Some(read) = self.get_object_streaming(key).await? else {
                return Ok(None);
            };
            let ObjectRead {
                size,
                stream,
                etag,
                content_type,
                modified,
            } = read;
            let meta = ObjectMeta {
                size,
                etag,
                content_type,
                modified,
            };
            let outcome = match resolve_byte_range(range, size) {
                None => RangeOutcome::Unsatisfiable,
                Some((offset, len)) => RangeOutcome::Satisfiable {
                    offset,
                    len,
                    stream: slice_object_stream(stream, offset, len),
                },
            };
            Ok(Some(RangeRead { meta, outcome }))
        }
    }

    /// Resolve `key`'s metadata **only** — size, ETag, Content-Type, and publication time
    /// (ADR-0047) — without opening its fragment stream. `None` if `key` has no committed
    /// object. This is the seam a wire layer's **HEAD** answers from (issue #506): unlike
    /// [`get_object_streaming`](Self::get_object_streaming), resolving it costs metadata
    /// round-trips, not data reads, so a HEAD of a large object is cheap.
    fn head_object(&self, key: &str) -> impl Future<Output = Result<Option<ObjectMeta>>> + Send;

    /// Remove the object under `key`. **Idempotent**: `Ok(true)` if an object was removed,
    /// `Ok(false)` if `key` was already absent — deleting a missing key is a success.
    fn delete_object(&self, key: &str) -> impl Future<Output = Result<bool>> + Send;

    /// Remove the object under each of `keys` as **one** request (a bulk delete): each key's
    /// answer is [`delete_object`](Self::delete_object)'s, in `keys`' order, with at most
    /// `fanout` removals in flight at once.
    ///
    /// An implementer that keeps containers reads each container the keys name **once**, before
    /// any removal, and every key's removal requires that creation of its container in the same
    /// commit, as one `delete_object`'s attempts do (#1224). A container removed and created
    /// again while the request runs never loses an object to it: the keys still to go answer
    /// [`GatewayError::NoSuchContainer`]. A key whose container had no record, or was held by a
    /// delete, when it was read answers `NoSuchContainer` too. `Err` for the whole request means
    /// that read itself failed, and no key was touched.
    ///
    /// The default makes one `delete_object` per key, each reading its container on its own:
    /// enough for a gateway with no container concept.
    fn delete_objects(
        &self,
        keys: &[String],
        fanout: usize,
    ) -> impl Future<Output = Result<Vec<Result<bool>>>> + Send {
        use futures_util::StreamExt;
        // The futures are made up front, not by a closure in the stream: a closure there leaves
        // the future's `Send` resting on a higher-ranked bound the compiler cannot prove.
        let removals: Vec<_> = keys.iter().map(|key| self.delete_object(key)).collect();
        async move {
            Ok(futures_util::stream::iter(removals)
                .buffered(fanout.max(1))
                .collect()
                .await)
        }
    }
}

/// The answer to [`ContainerGateway::create_container`]: a value, never an error, naming no
/// HTTP status — the wire layer maps each arm onto its protocol's answer. Not
/// `#[non_exhaustive]`, as the multipart answers below are not: a new arm must break every wire
/// mapping at compile time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerCreateAnswer {
    /// This call created the container: its record did not exist, and this call's commit wrote
    /// it.
    Created,
    /// The container's record already exists — written earlier, or by a concurrent create that
    /// committed first. Nothing was written. The wire layer maps it to S3's
    /// `BucketAlreadyOwnedByYou` on the single-owner Alpha deployment.
    AlreadyExists,
    /// This gateway has no container concept and creates none: the trait's default. The
    /// composition root's real gateway never answers it.
    Unsupported,
}

/// The answer to [`ContainerGateway::delete_container`] (#1224): a value, never an error, naming
/// no HTTP status, as [`ContainerCreateAnswer`] is. Not `#[non_exhaustive]`, for the same reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerDeleteAnswer {
    /// This call removed the container: it held the container's deletion fence, found the
    /// container empty, and removed the record, its creation identity and the fence in one
    /// commit.
    Deleted,
    /// The container has no record. Nothing was written. The wire layer maps it to its
    /// protocol's missing container (S3: `404 NoSuchBucket`).
    NotFound,
    /// The container holds an object, or an upload that may still publish one (open, or
    /// completing). Nothing was removed, and this call released the fence it took, so writes are
    /// open again. S3: `409 BucketNotEmpty`.
    NotEmpty,
    /// Another delete of the container holds its fence, or this call's own fence was taken over
    /// before it finished. Nothing was removed or released by this call. S3:
    /// `409 OperationAborted`.
    Busy,
    /// This gateway has no container concept and deletes none: the trait's default. The
    /// composition root's real gateway never answers it.
    Unsupported,
}

/// The **container** side of the gateway seam — ADR-0046 decision 6: [`ObjectGateway`] stays
/// object-only and bucket-free, and container operations arrive as this narrow companion
/// trait speaking container vocabulary (create, head, delete, list the containers and list one
/// container's objects).
/// Implemented by `wyrd-server` at the composition root per ADR-0010; the S3 crate alone
/// projects containers as buckets.
pub trait ContainerGateway: Send + Sync + 'static {
    /// Create `container`: commit its record, gated on the record being **absent** in the same
    /// commit (ADR-0046 decisions 2 and 4), so of any number of concurrent creates of one name
    /// exactly one answers [`ContainerCreateAnswer::Created`] and the rest
    /// [`ContainerCreateAnswer::AlreadyExists`]. The record is immutable: a create of an
    /// existing container changes nothing. `container` is the name as the wire layer validated
    /// it; this seam applies no naming rules of its own.
    ///
    /// The default answers [`ContainerCreateAnswer::Unsupported`] — an explicit refusal, never a
    /// silent success — so a gateway with no container concept (and the wire crate's own
    /// object-focused test doubles) needs no bespoke impl; the composition root's real gateway
    /// overrides it.
    fn create_container(
        &self,
        container: &str,
    ) -> impl Future<Output = Result<ContainerCreateAnswer>> + Send {
        let _ = container;
        std::future::ready(Ok(ContainerCreateAnswer::Unsupported))
    }

    /// Delete `container` (#1224, ADR-0046 decisions 4 and 5): only an empty container is
    /// removed, and no object or upload can be published into it or removed from it while the
    /// delete decides.
    ///
    /// The implementer takes the container's **deletion fence** first, exclusively, in one commit
    /// gated on the record and on the fence being absent. While the fence stands, every write into
    /// the container is refused as a write into a missing container
    /// ([`GatewayError::NoSuchContainer`]). Then the emptiness check: no object, and no upload
    /// that is open or completing. An empty container has its record, its creation identity and
    /// the fence removed in one commit ([`ContainerDeleteAnswer::Deleted`]); a non-empty one has
    /// the fence alone removed, re-opening writes ([`ContainerDeleteAnswer::NotEmpty`]). Each of
    /// those commits requires the fence's exact bytes, so only the fence's holder can make it.
    /// A container with no record is [`ContainerDeleteAnswer::NotFound`].
    ///
    /// A fence another delete holds answers [`ContainerDeleteAnswer::Busy`] and changes nothing,
    /// **unless it is older than the implementer's take-over window**: ownership of the fence
    /// expires, and a later delete takes an expired fence over by a compare-and-set on its exact
    /// bytes. This is how a fence left by a delete that crashed is cleared: the store cannot tell
    /// a crashed holder from a stalled one, so the window is sized so a live delete finishes well
    /// inside it. A live delete that crosses the window anyway (a stall, or a forward step of the
    /// wall clock) has its fence taken over, and then finds every later step refused: it removes
    /// and releases nothing and answers [`ContainerDeleteAnswer::Busy`], never
    /// [`ContainerDeleteAnswer::Deleted`]. It loses its answer, never the container's contents.
    /// A fence stamped ahead of the clock is never taken over. A fence that does not decode is an
    /// error and stays as it is.
    ///
    /// A delete that fails part-way after its fence may have landed (a store error, or a commit
    /// whose outcome the store cannot report) cleans up before it answers the error, and does not
    /// end that cleanup while a fence of it can still appear. A take of the fence whose outcome is
    /// unknown may be applied by the store **after** the error (`CommitUnknownResult` with
    /// `may_still_commit`), and a release sent before it lands finds nothing: so the implementer
    /// first makes such a take unable to land (the composition root writes a fresh value the take
    /// requires as read), then releases the fence by its exact bytes. Only a store that fails
    /// every round of that cleanup leaves a fence, or a take that may still land; a later delete
    /// takes that fence over once it expires. An implementer runs the delete to its end even
    /// when the caller drops the future.
    ///
    /// The default answers [`ContainerDeleteAnswer::Unsupported`], as
    /// [`create_container`](Self::create_container)'s default does.
    fn delete_container(
        &self,
        container: &str,
    ) -> impl Future<Output = Result<ContainerDeleteAnswer>> + Send {
        let _ = container;
        std::future::ready(Ok(ContainerDeleteAnswer::Unsupported))
    }

    /// Whether `container` exists: `true` exactly when its record does (ADR-0046 decision 4, a
    /// plain read). The default answers `false`, as [`list_container`](Self::list_container)'s
    /// default answers "no such container": a gateway with no container concept has none.
    fn head_container(&self, container: &str) -> impl Future<Output = Result<bool>> + Send {
        let _ = container;
        std::future::ready(Ok(false))
    }

    /// Every container there is, **complete** and sorted by name, each with its creation time
    /// (#1222, ADR-0046 decision 4: one scan of the container records plus a deterministic
    /// sort). The set is exactly the set of container records: no object and no multipart
    /// session is ever one. Unlike [`list_container`](Self::list_container)'s pages, the answer is
    /// one materialized, `SCAN_CAP`-bounded [`Vec`], and a scan past the cap is `Err`, never a
    /// silently truncated list; any paging is the wire layer's, over this one sorted view.
    ///
    /// The default answers no containers, as [`head_container`](Self::head_container)'s default
    /// answers that none exists: a gateway with no container concept has none.
    fn list_containers(&self) -> impl Future<Output = Result<Vec<ListedContainer>>> + Send {
        std::future::ready(Ok(Vec::new()))
    }

    /// One page of `container`'s listing (#507, #1328, ADR-0046): what `request` asks for, each
    /// object with its size, etag and modified time. [`ListingPage::more`] says how the next page is
    /// asked for.
    ///
    /// `None` when `container` has **no record** — the wire layer maps that to S3's
    /// `NoSuchBucket`. An existing but empty container answers an empty page, which lists as an
    /// empty `200`, not a `404`: the existence read (ADR-0046 decision 4) is the implementer's,
    /// so this seam names no bucket vocabulary and a non-container gateway simply has none.
    ///
    /// **What a page reads.** A page costs what it returns and what it steps over, never what the
    /// container holds, so a container of any size is listed page by page. The implementer reads
    /// names from the resume point on, and only names under the prefix. It reads a bounded number
    /// of names for each entry of the page and for the one entry past it that decides
    /// [`more`](ListingPage::more), and passes over the rest of a group once the group is listed.
    ///
    /// The exception is a name that **cannot be listed**: one with no object record, or whose
    /// record is not published. Only the record shows that, so such a name is read, left out and
    /// counted for nothing, and what a page reads grows with how many of them there are before its
    /// answer is settled. The implementer reads them a bounded window at a time and holds one window
    /// at most. It also bounds the time the whole page may take, and a page not settled by then is an
    /// `Err`: never a short page, nor one that guesses [`more`](ListingPage::more).
    ///
    /// **Damage counts where the walk meets it.** An entry or a record that cannot be read fails the
    /// page that needs it to settle its answer, and is never skipped or answered as an absent name.
    /// So does a published object whose name is not text, on the page that would list it by that
    /// name. A page that does not need it does not fail: one of another prefix, one that ends
    /// before it, or one that lists its group by an earlier name or resumes past the group. So a
    /// listing that succeeds does not show that the rest of the container is sound.
    ///
    /// **Pages are read at different times**, and so may be the parts of one page. An object that
    /// is there, and unchanged, throughout a walk of the pages is listed exactly once; one written
    /// or removed meanwhile may or may not be.
    ///
    /// A default of `Ok(None)` (no such container) keeps a gateway that has no container
    /// concept — and the wire crate's own object-focused test doubles — free of a bespoke
    /// impl; the composition root's real gateway overrides it.
    fn list_container(
        &self,
        container: &str,
        request: ListingRequest<'_>,
    ) -> impl Future<Output = Result<Option<ListingPage>>> + Send {
        let _ = (container, request);
        std::future::ready(Ok(None))
    }
}

// ---------------------------------------------------------------------------------------------
// The multipart side of the seam (issue #666, the first slice of #508).
//
// Every answer below is a VALUE, never an error, and none names an HTTP status: the wire layer
// maps each arm onto its protocol's answer. The vocabulary mirrors `wyrd_core::multipart`'s
// typed outcomes arm for arm, with plain types in place of core's validated ones, so this crate
// stays free of a `wyrd-core` dependency (ADR-0010: concretes meet only at the composition root).
//
// No enum here is `#[non_exhaustive]`, deliberately, as in core: every consumer is in this
// workspace, and a new arm must break every wire mapping at compile time, never fall into a
// `_ =>` arm that answers it with a silently wrong status.
// ---------------------------------------------------------------------------------------------

/// Why a part a multipart Complete named is invalid. Mirrors core's
/// `multipart::InvalidPart` arm for arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultipartInvalidPart {
    /// The named part was never committed under this upload, or was superseded.
    Absent,
    /// The ETag the client named is not the one the part recorded.
    DigestMismatch,
    /// The named part numbers are not strictly ascending: out of order, or one named twice.
    OutOfOrder,
}

/// Which ceiling produced a [`MultipartRefusal::SlowDown`]: designed backpressure, not a
/// failure. Mirrors core's `multipart::Backpressure` arm for arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultipartBackpressure {
    /// The fleet's live-upload count is at its stored limit.
    SessionCap {
        /// The live upload count the ledger records.
        count: u64,
        /// The limit the ledger was checked against.
        max_sessions: u64,
    },
    /// Every in-flight part slot of this upload is taken.
    InflightParts {
        /// How many parts one upload may have in flight at once.
        max_inflight_parts: u32,
    },
    /// The create lost the serialized admission race this many times.
    AdmissionContention {
        /// Attempts spent.
        attempts: u32,
    },
}

/// A typed multipart answer other than success, shared by every [`MultipartGateway`] verb.
///
/// Mirrors core's `multipart::Refusal` arm for arm, plus two arms of the seam's own:
/// [`PartNumberOutOfRange`](Self::PartNumberOutOfRange) (core only ever sees a validated part
/// number, so it has no such arm) and [`NotImplemented`](Self::NotImplemented) (the answer of a
/// gateway that does not serve multipart).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartRefusal {
    /// No upload can serve this request: the upload id is unknown, does not parse as an upload
    /// id at all, names an upload that has left the states this verb acts on, or names one that
    /// already completed a **different** assembly.
    NoSuchUpload,
    /// The target container does not exist. Core's arm is `NoSuchBucket`; the seam speaks
    /// container vocabulary, and the S3 crate alone projects containers as buckets.
    NoSuchContainer,
    /// The upload is being completed by a publisher that still owns it; no client verb resumes
    /// it.
    OperationAborted,
    /// The named-part list of a Complete is invalid. The upload stays usable.
    InvalidPart {
        /// The offending part number.
        part_number: u32,
        /// What was wrong with it.
        reason: MultipartInvalidPart,
    },
    /// A part, or the upload's cumulative staged chunks, is past a ceiling the protocol
    /// enforces by refusal. The upload stays usable and abortable.
    EntityTooLarge {
        /// The chunk count the request would have installed.
        chunks: u64,
        /// The ceiling it crossed.
        limit: u64,
    },
    /// The upload's own record, or a value a Complete would install for it, would cross the
    /// value ceiling every metadata backend inherits. On a Create, the record the upload asked
    /// for (its key and content type) could not reach every later state inside the ceiling, so
    /// nothing was admitted.
    SessionTooLarge {
        /// The value that would cross the ceiling, in bytes.
        bytes: u64,
        /// The ceiling it crosses, in bytes.
        limit: u64,
    },
    /// Designed backpressure.
    SlowDown {
        /// Which ceiling engaged.
        pressure: MultipartBackpressure,
    },
    /// This process's multipart budget disagrees with the one the fleet ledger records, so it
    /// refuses rather than defer to either. Core's arm carries both budgets and raises no alarm
    /// of its own: the gateway that implements the seam raises it, naming both budgets, before
    /// it answers this arm. They are an operator's diagnosis, not anything a client is answered
    /// with, so the seam carries the arm without them.
    ProfileSkew,
    /// The upload has spent all its Complete attempts; its only exit is Abort.
    CompleteAttemptsExhausted,
    /// The seam's own arm: a part number outside the range a part may take (S3 numbers parts
    /// from 1), named by `upload_part` or in `complete_multipart_upload`'s list.
    PartNumberOutOfRange {
        /// The offending part number, as the caller sent it.
        part_number: u32,
    },
    /// The seam's own arm: this gateway does not serve multipart uploads. It is what every
    /// [`MultipartGateway`] default body answers.
    NotImplemented,
}

/// What a completed upload published.
///
/// Core's publication also names the inode and version it flipped; the seam names no inode
/// (as [`ObjectRead`] and [`ObjectMeta`] name none), so those stay behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartPublication {
    /// The published object's ETag, its `-N` part-count suffix included. The wire layer quotes
    /// it as S3's `ETag`.
    pub etag: String,
    /// When the publication landed (epoch millis).
    pub modified: u64,
}

/// One part in a [`MultipartGateway::list_parts`] answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedPart {
    /// The part number.
    pub part_number: u32,
    /// The part's ETag (its content digest, lowercase hex), unquoted.
    pub etag: String,
    /// The part's length in bytes.
    pub size: u64,
    /// When the part was committed (epoch millis).
    pub modified: u64,
}

/// One in-progress upload in a [`MultipartGateway::list_multipart_uploads`] answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedUpload {
    /// The object key the upload targets, relative to the container.
    pub key: String,
    /// The upload's id.
    pub upload_id: String,
    /// When the upload was created (epoch millis).
    pub initiated: u64,
}

/// What [`MultipartGateway::create_multipart_upload`] answers. Mirrors core's
/// `multipart::CreateOutcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartCreateAnswer {
    /// The upload exists and is open for parts.
    Created {
        /// The upload's id, which every later verb on it names.
        upload_id: String,
    },
    /// A typed refusal.
    Refused(MultipartRefusal),
}

/// What [`MultipartGateway::upload_part`] answers. Mirrors core's
/// `multipart::UploadPartOutcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartUploadPartAnswer {
    /// The part is durable.
    Committed {
        /// The part number.
        part_number: u32,
        /// The part's ETag (its content digest, lowercase hex), unquoted.
        etag: String,
    },
    /// A typed refusal.
    Refused(MultipartRefusal),
}

/// What [`MultipartGateway::complete_multipart_upload`] answers. Mirrors core's
/// `multipart::CompleteOutcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartCompleteAnswer {
    /// The object is published by this call.
    Published(MultipartPublication),
    /// An identical earlier Complete already published it; this is that publication, as it was
    /// recorded.
    AlreadyCompleted(MultipartPublication),
    /// A typed refusal; nothing was published.
    Refused(MultipartRefusal),
}

/// What [`MultipartGateway::abort_multipart_upload`] answers. Mirrors core's
/// `multipart::AbortOutcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartAbortAnswer {
    /// The abort is accepted and durable. Reclaiming the parts' bytes happens afterwards, in
    /// the background; it is not part of this answer.
    Fenced,
    /// The upload was already being aborted: an idempotent success.
    AlreadyAborting,
    /// A typed refusal.
    Refused(MultipartRefusal),
}

/// What [`MultipartGateway::list_parts`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartListPartsAnswer {
    /// The upload's **complete** part set, ascending by part number.
    Listed(Vec<ListedPart>),
    /// A typed refusal.
    Refused(MultipartRefusal),
}

/// What [`MultipartGateway::list_multipart_uploads`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartListUploadsAnswer {
    /// The container's **complete** set of in-progress uploads, sorted by key, then upload id.
    Listed(Vec<ListedUpload>),
    /// A typed refusal.
    Refused(MultipartRefusal),
}

/// The parts a multipart Complete names: `(part number, ETag)` pairs in the order the client
/// sent them, each ETag with the wire's quoting removed.
///
/// **Never empty.** [`NamedParts::new`] refuses an empty list, so a Complete that names no
/// part (core refuses it as `RecordError::NoPartsNamed`) cannot reach the seam and needs no
/// [`MultipartRefusal`] arm. The wire layer finds it while decoding the request and answers it
/// as malformed there (S3: `MalformedXML`), as ADR-0045 places structural checks at decode.
/// Nothing else is checked here: the part numbers' range and order are the implementer's (see
/// [`MultipartGateway`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedParts(Vec<(u32, String)>);

impl NamedParts {
    /// The list, or `None` if it is empty.
    pub fn new(parts: Vec<(u32, String)>) -> Option<Self> {
        if parts.is_empty() {
            None
        } else {
            Some(Self(parts))
        }
    }

    /// The pairs, in the order the client sent them. Never empty.
    pub fn as_slice(&self) -> &[(u32, String)] {
        &self.0
    }

    /// The pairs by value, in the order the client sent them. Never empty.
    pub fn into_vec(self) -> Vec<(u32, String)> {
        self.0
    }
}

/// The **multipart** side of the gateway seam — ADR-0046 decision 6, as for
/// [`ContainerGateway`]: [`ObjectGateway`] stays object-only and bucket-free, and multipart
/// uploads arrive as this narrow companion trait in neutral container/object vocabulary.
/// Implemented by `wyrd-server` at the composition root per ADR-0010; the S3 crate alone
/// speaks S3's multipart wire forms.
///
/// Each verb names the container and the object key as **separate** strings: an upload
/// targets a container and an object in it.
///
/// **Answers are values.** Every protocol outcome, success or refusal, is an arm of the verb's
/// answer type. `Err` means what it means on
/// [`put_object_streaming`](ObjectGateway::put_object_streaming): the store failed, the body
/// stream failed, or (for [`upload_part`](Self::upload_part) only) the body failed its
/// [`ContentHash`] check as [`GatewayError::PayloadMismatch`], or the upload is stamped under
/// another clock than the implementer's, as [`GatewayError::ForeignClock`]. It is never a
/// protocol outcome.
///
/// **Arguments arrive unvalidated.** The upload id is a `&str` and the part number a `u32`;
/// validating them is the implementer's. An upload id that does not parse answers
/// [`MultipartRefusal::NoSuchUpload`] (it cannot name an upload), and a part number out of
/// range answers [`MultipartRefusal::PartNumberOutOfRange`]. When a request has more than one
/// fault, the part-number range check wins: it runs first, before the upload id is parsed or
/// anything is looked up (as S3 servers order it). [`upload_part`](Self::upload_part) with an
/// out-of-range part number therefore answers `PartNumberOutOfRange` whatever its upload id,
/// and in [`complete_multipart_upload`](Self::complete_multipart_upload) the first
/// out-of-range number in the list is the one carried. A Complete that names no part never
/// reaches the seam: [`NamedParts`] cannot be empty.
///
/// **Listings are complete.** As with [`ContainerGateway::list_containers`], the listing verbs
/// return the whole set and the wire layer paginates.
///
/// Every method has a default body answering [`MultipartRefusal::NotImplemented`], so a
/// gateway with no multipart support (the wire crate's own object-focused test doubles) needs
/// only an empty `impl`.
pub trait MultipartGateway: Send + Sync + 'static {
    /// Open a new multipart upload of `key` in `container`. `content_type` is the writer's
    /// declared `Content-Type` for the object the upload will publish (`None` if the client
    /// sent none), round-tripped verbatim as on
    /// [`put_object_streaming`](ObjectGateway::put_object_streaming).
    fn create_multipart_upload(
        &self,
        container: &str,
        key: &str,
        content_type: Option<String>,
    ) -> impl Future<Output = Result<MultipartCreateAnswer>> + Send {
        let _ = (container, key, content_type);
        std::future::ready(Ok(MultipartCreateAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }

    /// Store part `part_number` of upload `upload_id`, its bytes arriving over `body`, without
    /// ever holding the whole part in memory (the seam's streaming invariant, as on
    /// [`put_object_streaming`](ObjectGateway::put_object_streaming)). `expected` is the
    /// payload-integrity check, verified before the part commits; a body that fails it is
    /// `Err(`[`GatewayError::PayloadMismatch`]`)`. An upload stamped under another clock than
    /// the implementer's takes no part: `Err(`[`GatewayError::ForeignClock`]`)`, before
    /// anything is written.
    fn upload_part<S>(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: S,
        expected: ContentHash,
    ) -> impl Future<Output = Result<MultipartUploadPartAnswer>> + Send
    where
        S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        let _ = (container, key, upload_id, part_number, body, expected);
        std::future::ready(Ok(MultipartUploadPartAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }

    /// Assemble upload `upload_id` into the object `key` from `named_parts`: the ordered,
    /// non-empty list of `(part number, ETag)` the client sent (see [`NamedParts`]).
    fn complete_multipart_upload(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
        named_parts: NamedParts,
    ) -> impl Future<Output = Result<MultipartCompleteAnswer>> + Send {
        let _ = (container, key, upload_id, named_parts);
        std::future::ready(Ok(MultipartCompleteAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }

    /// Abort upload `upload_id`, so it publishes nothing and its parts are reclaimed.
    fn abort_multipart_upload(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
    ) -> impl Future<Output = Result<MultipartAbortAnswer>> + Send {
        let _ = (container, key, upload_id);
        std::future::ready(Ok(MultipartAbortAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }

    /// List the parts committed under upload `upload_id`: the complete set, ascending by part
    /// number.
    fn list_parts(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
    ) -> impl Future<Output = Result<MultipartListPartsAnswer>> + Send {
        let _ = (container, key, upload_id);
        std::future::ready(Ok(MultipartListPartsAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }

    /// List `container`'s in-progress uploads: the complete set, sorted by key, then upload id.
    fn list_multipart_uploads(
        &self,
        container: &str,
    ) -> impl Future<Output = Result<MultipartListUploadsAnswer>> + Send {
        let _ = container;
        std::future::ready(Ok(MultipartListUploadsAnswer::Refused(
            MultipartRefusal::NotImplemented,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::{GatewayError, NamedParts};

    #[test]
    fn named_parts_refuses_an_empty_list() {
        assert_eq!(NamedParts::new(Vec::new()), None);
    }

    #[test]
    fn named_parts_keeps_every_pair_in_the_order_sent() {
        // Out of order on purpose: ordering is the implementer's check, never this type's.
        let sent = vec![(3, "c".to_string()), (1, "a".to_string())];
        let named = NamedParts::new(sent.clone()).expect("a non-empty list is accepted");
        assert_eq!(named.as_slice(), sent.as_slice());
        assert_eq!(named.into_vec(), sent);
    }

    /// The log line of a foreign-clock refusal is the operator's diagnosis: it names the upload
    /// and both clocks.
    #[test]
    fn a_foreign_clock_names_the_upload_and_both_clocks() {
        let refused = GatewayError::ForeignClock {
            upload_id: "0123abcd".to_string(),
            upload_clock: "logical".to_string(),
            gateway_clock: "wall".to_string(),
        }
        .to_string();
        for named in ["0123abcd", "\"logical\"", "\"wall\""] {
            assert!(refused.contains(named), "{named} in {refused:?}");
        }
    }
}
