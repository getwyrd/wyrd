use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use wyrd_gateway_core::{
    resolve_byte_range, ByteRange, ObjectGateway, ObjectMeta, ObjectRead, ObjectStream,
    RangeOutcome, RangeRead,
};

use crate::dates::{date_header, epoch_secs_now, http_date, parse_http_date, shown_modified};
use crate::error::{error_response, gateway_error_response};
use crate::request_id::RequestId;
use crate::AppState;

/// Serve an object `GET`, honouring the `Range` header (206 partial content, 416 unsatisfiable)
/// and the `If-Match`/`If-None-Match`/`If-Modified-Since`/`If-Unmodified-Since` preconditions
/// (304/412) — issue #510. The preconditions run BEFORE any body work, off a metadata-only
/// [`ObjectGateway::head_object`] resolve (no chunk read), so a 304/412 costs no data read at
/// all — and are skipped entirely when the request carries none, so a plain or purely-ranged GET
/// pays no extra metadata round-trip. A satisfiable ranged read then fetches its metadata AND its
/// bytes from ONE resolve inside [`ObjectGateway::get_object_range`], so the `206` (or the `416`)
/// is coherent — there is no head-then-read gap in which a racing overwrite could emit a
/// version-mixed 206 that poisons an ETag-keyed cache. A plain GET keeps the single-lookup
/// streaming path, now advertising `Accept-Ranges: bytes`.
pub(crate) async fn serve_get<G>(
    state: &AppState<G>,
    headers: &axum::http::HeaderMap,
    object_key: &str,
    request_id: RequestId,
) -> Response
where
    G: ObjectGateway,
{
    let cond = Conditionals::from_headers(headers);
    // A multi-range, non-`bytes`, or syntactically malformed `Range` parses to `None` and is
    // IGNORED — S3 serves the full 200 for anything it cannot honour (brief out-of-scope:
    // multi-range and malformed values answer the full 200 exactly as real S3 does).
    let range = honoured_range(headers);

    // Conditionals (RFC 9110 §13.2.2 precedence, S3 comparison semantics — see
    // `evaluate_conditionals`) are evaluated against the metadata of the SAME resolve that yields
    // the body, NEVER a separate `head_object` snapshot. A separate head-then-read would reopen a
    // check-then-act window: an `If-Match` could pass against a stale snapshot while a racing
    // overwrite's bytes went out under it — a self-coherent 206 of a version the precondition never
    // authorised (issue #510 carry-forward item 2). Binding both to the one resolve costs a body
    // resolve on a request that turns out to be 304/412 (the stream is then dropped unread), a
    // trade the sign-off judged worth making to keep the precondition fence intact.
    match range {
        // A ranged read: `get_object_range` resolves the object ONCE and returns its metadata AND
        // the covering-chunk stream from that one snapshot. The conditionals judge THAT metadata,
        // so the 206's `Content-Range`/`ETag`, its bytes, and the precondition verdict are all the
        // same version (no TOCTOU); an unsatisfiable range answers `416` with that snapshot's size,
        // never a whole-object read discarded wire-side.
        Some(range) => match Arc::clone(&state.gateway)
            .get_object_range(object_key, range)
            .await
        {
            Ok(Some(RangeRead { mut meta, outcome })) => {
                // One clock reading for this response (#768): every surface below shows the
                // stored time capped at it, and the response's `Date` is rendered from it.
                let now_secs = epoch_secs_now();
                meta.modified = shown_modified(meta.modified, now_secs);
                if let Some(verdict) =
                    evaluate_conditionals(&cond, meta.etag.as_deref(), meta.modified, now_secs)
                {
                    // A 304/412 short-circuits before the range is applied (§13.2); the
                    // (possibly-open) covering-chunk stream in `outcome` is dropped unread.
                    return precondition_response(
                        verdict,
                        meta.etag.as_deref(),
                        meta.modified,
                        now_secs,
                        request_id,
                    );
                }
                match outcome {
                    RangeOutcome::Satisfiable {
                        offset,
                        len,
                        stream,
                    } => match first_piece_read(stream).await {
                        Ok(stream) => {
                            partial_content_response(&meta, offset, len, stream, now_secs)
                        }
                        Err(err) => gateway_error_response(request_id, &err),
                    },
                    RangeOutcome::Unsatisfiable => range_not_satisfiable(request_id, meta.size),
                }
            }
            // The object had no committed record (or vanished before the resolve): `NoSuchKey`.
            Ok(None) => no_such_key(request_id),
            Err(err) => gateway_error_response(request_id, &err),
        },
        // No honoured range: the full object (200), now advertising `Accept-Ranges: bytes`. The
        // full-object resolve carries the same metadata the conditionals judge, so a 304/412 and
        // the served body agree on version; a firing precondition drops the (unused) body stream.
        None => match Arc::clone(&state.gateway)
            .get_object_streaming(object_key)
            .await
        {
            Ok(Some(mut read)) => {
                // One clock reading for this response (#768), as in the ranged arm above.
                let now_secs = epoch_secs_now();
                read.modified = shown_modified(read.modified, now_secs);
                if let Some(verdict) =
                    evaluate_conditionals(&cond, read.etag.as_deref(), read.modified, now_secs)
                {
                    return precondition_response(
                        verdict,
                        read.etag.as_deref(),
                        read.modified,
                        now_secs,
                        request_id,
                    );
                }
                match first_piece_read(std::mem::replace(
                    &mut read.stream,
                    Box::pin(futures_util::stream::empty()),
                ))
                .await
                {
                    Ok(stream) => {
                        read.stream = stream;
                        full_object_response(read, now_secs)
                    }
                    Err(err) => gateway_error_response(request_id, &err),
                }
            }
            Ok(None) => no_such_key(request_id),
            Err(err) => gateway_error_response(request_id, &err),
        },
    }
}

/// Serve an object `HEAD` (issue #506), honouring the conditional preconditions (304/412),
/// advertising `Accept-Ranges: bytes`, and — now that it advertises range support — honouring
/// `Range` itself (issue #510 carry-forward item 3). Metadata-only throughout: it never opens the
/// fragment stream. A HEAD carries no body, so a satisfiable `Range` is resolved from the metadata
/// size alone (no chunk read) and answered with a body-less `206` mirroring GET's
/// `Content-Range`/SPAN-`Content-Length`; an unsatisfiable one answers `416`. Conditionals are
/// evaluated FIRST (§13.2), from the same `head_object` metadata.
pub(crate) async fn serve_head<G>(
    state: &AppState<G>,
    headers: &axum::http::HeaderMap,
    object_key: &str,
    request_id: RequestId,
) -> Response
where
    G: ObjectGateway,
{
    let cond = Conditionals::from_headers(headers);
    // A multi-range / non-`bytes` / malformed `Range` parses to `None` and is ignored (the full
    // metadata 200), exactly as on GET.
    let range = honoured_range(headers);
    match state.gateway.head_object(object_key).await {
        Ok(Some(mut meta)) => {
            // One clock reading for this response (#768): every surface below shows the stored
            // time capped at it, and the response's `Date` is rendered from it.
            let now_secs = epoch_secs_now();
            meta.modified = shown_modified(meta.modified, now_secs);
            // 1. Conditionals first (same precedence and S3 semantics as GET).
            if let Some(verdict) =
                evaluate_conditionals(&cond, meta.etag.as_deref(), meta.modified, now_secs)
            {
                return precondition_response(
                    verdict,
                    meta.etag.as_deref(),
                    meta.modified,
                    now_secs,
                    request_id,
                );
            }
            // 2. A satisfiable `Range` → a body-less `206` with `Content-Range` and the SPAN
            //    `Content-Length`; an unsatisfiable one → `416`. Resolved from the metadata size,
            //    so a ranged HEAD stays metadata-only (no chunk read for a body a HEAD never sends).
            if let Some(range) = range {
                return match resolve_byte_range(range, meta.size) {
                    Some((offset, len)) => {
                        head_partial_content_response(&meta, offset, len, now_secs)
                    }
                    None => range_not_satisfiable(request_id, meta.size),
                };
            }
            // 3. Unranged HEAD: the full metadata 200 with the object's real size, not 0 — a
            //    HEAD's `Content-Length` must match what a follow-up GET would declare (issue #506).
            let builder = apply_object_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", meta.size.to_string()),
                meta.content_type.as_deref(),
                meta.etag.as_deref(),
                meta.modified,
                now_secs,
            );
            builder
                .body(Body::empty())
                .expect("static response is always valid")
        }
        Ok(None) => no_such_key(request_id),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// Apply the object-metadata headers common to a `200`/`206` object response — `Content-Type`
/// (with the S3 default fallback), `Accept-Ranges: bytes`, `ETag`, and `Last-Modified` —
/// degrading an un-renderable stored value to no header rather than panicking the response build
/// (ADR-0047, symmetric with the PUT path). `Accept-Ranges: bytes` is advertised on every object
/// read so a client learns range support even from an unranged GET/HEAD (issue #510). The
/// `Content-Length` is set by the caller (the object size on a 200, the SPAN length on a 206), so
/// it is not touched here.
///
/// `modified` is the **shown** time ([`shown_modified`]), and `now_secs` the clock reading it was
/// capped at: the response's `Date` is rendered from that same reading ([`date_header`]), so the
/// `Last-Modified` it carries is never later than its `Date` (#768, RFC 9110 §8.8.2.1). With no
/// readable clock (`None`) nothing was capped and no `Date` is written here.
pub(crate) fn apply_object_headers(
    mut builder: axum::http::response::Builder,
    content_type: Option<&str>,
    etag: Option<&str>,
    modified: Option<u64>,
    now_secs: Option<u64>,
) -> axum::http::response::Builder {
    builder = builder
        // The stored content type, or the S3 default when none was recorded (an old record, or a
        // PUT that declared none) — and also when the stored value is not a valid HTTP header
        // value (ADR-0047): the seam commits the client's declared type verbatim, so an
        // un-renderable one degrades to the default rather than panicking the read.
        .header("content-type", content_type_header(content_type))
        .header("accept-ranges", "bytes");
    // ETag and Last-Modified are additive: a record predating the metadata model carries neither
    // (ADR-0047). A stored etag decoded liberally (ADR-0045) may carry a non-header byte;
    // `etag_header`/`http_date` degrade such a value to no header rather than panicking the read.
    if let Some(value) = etag.and_then(etag_header) {
        builder = builder.header("etag", value);
    }
    if let Some(value) = modified.and_then(http_date) {
        builder = builder.header("last-modified", value);
    }
    if let Some(value) = date_header(now_secs) {
        builder = builder.header("date", value);
    }
    builder
}

/// Read the first piece of a GET body before any response header is sent (#464), and hand the
/// body back whole: that piece, then the rest of `stream`.
///
/// A `200` or `206` declares its `Content-Length` and cannot be taken back. A body that fails
/// after it is a connection cut short: deliberate for a fault in the middle (#364, a detectable
/// short read), but an opaque transport error for an object that cannot be served at all. The
/// first piece is where that is known, so its failure is returned here, while the status line is
/// still unsent, and the caller answers it as a structured error (a chunk with too few readable
/// fragments as `503`). Later pieces fail as before.
///
/// It runs only once the preconditions have passed, so a `304`/`412` still reads no chunk. The
/// one piece held here is at most one chunk, as the stream's own bound already allows.
///
/// The read is held to [`FIRST_PIECE_BUDGET`]. The gateway dials its D servers with no request
/// timeout, so a chunk with fewer than `k` answers and one D server that never answers would
/// otherwise keep the client waiting, with no status line, for as long as the implementer gives
/// a fragment read. Past the
/// budget the stream is dropped and the answer is the same retryable `503`
/// ([`FirstPieceTimedOut`]). The implementer finishes the chunk read it has in hand, so what that
/// read found out about its fragments is not lost, and reads no further chunk.
async fn first_piece_read(mut stream: ObjectStream) -> wyrd_traits::Result<ObjectStream> {
    use futures_util::StreamExt;
    match tokio::time::timeout(FIRST_PIECE_BUDGET, stream.next()).await {
        Ok(Some(Ok(first))) => Ok(Box::pin(
            futures_util::stream::once(std::future::ready(Ok(first))).chain(stream),
        )),
        Ok(Some(Err(err))) => Err(err),
        // An empty body (a zero-length object): nothing to read, nothing that can fail.
        Ok(None) => Ok(Box::pin(futures_util::stream::empty())),
        Err(_elapsed) => Err(Box::new(FirstPieceTimedOut::new())),
    }
}

/// How long a GET waits for the first piece of its body before it answers `503` instead
/// ([`first_piece_read`]). The time a D server gives itself for one request by default
/// (`wyrd-server`'s `dserver::DEFAULT_REQUEST_TIMEOUT`), so one that is slow but alive has
/// normally answered, and the client is not held longer than a request body may idle
/// ([`crate::multipart_body::REQUEST_BODY_IDLE`]).
pub(crate) const FIRST_PIECE_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// The first piece of a GET body was not read within [`FIRST_PIECE_BUDGET`] (#464). Nothing was
/// sent, and nothing says the object is lost: answered as a retryable service fault.
///
/// It carries a [`wyrd_traits::TransientFault`] as its source, so the seam's classifier
/// (`wyrd_traits::classify`) counts it as transient on the request plane, as its `503` says.
#[derive(Debug)]
pub(crate) struct FirstPieceTimedOut(wyrd_traits::TransientFault);

impl FirstPieceTimedOut {
    fn new() -> Self {
        Self(wyrd_traits::TransientFault::new(
            "a GET body's first piece outlasted its read budget",
        ))
    }
}

impl std::fmt::Display for FirstPieceTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the first piece of the GET body was not read within {} s",
            FIRST_PIECE_BUDGET.as_secs()
        )
    }
}

impl std::error::Error for FirstPieceTimedOut {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// A full-object `200` streaming response (the hot GET path), now advertising
/// `Accept-Ranges: bytes`. Declares the exact object length so a body truncated by a mid-stream
/// fault is a detectable short read, not a silent "complete" 200 (issue #364 carry-forward).
/// `read.modified` is the shown time, capped at `now_secs` ([`apply_object_headers`]).
fn full_object_response(read: ObjectRead, now_secs: Option<u64>) -> Response {
    let ObjectRead {
        size,
        stream,
        etag,
        content_type,
        modified,
    } = read;
    apply_object_headers(
        Response::builder()
            .status(StatusCode::OK)
            .header("content-length", size.to_string()),
        content_type.as_deref(),
        etag.as_deref(),
        modified,
        now_secs,
    )
    .body(Body::from_stream(stream))
    .expect("streaming response is always valid")
}

/// A `206 Partial Content` response over the resolved span `[offset, offset + len)`. Declares
/// `Content-Length = len` (the SPAN length, NOT the object size) and `Content-Range: bytes
/// {offset}-{offset+len-1}/{size}`, so the access-log body wrapper's declared==streamed
/// accounting holds for the SPAN — a 206 that declared the full size would be logged as truncated
/// on every ranged GET (issue #364 span invariant, brief note on `content-length`).
/// `meta.modified` is the shown time, capped at `now_secs` ([`apply_object_headers`]).
fn partial_content_response(
    meta: &ObjectMeta,
    offset: u64,
    len: u64,
    stream: ObjectStream,
    now_secs: Option<u64>,
) -> Response {
    // A satisfiable range always has `len >= 1`, so `offset + len - 1` is the inclusive last byte.
    let last = offset + len - 1;
    apply_object_headers(
        Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header("content-length", len.to_string())
            .header(
                "content-range",
                format!("bytes {offset}-{last}/{}", meta.size),
            ),
        meta.content_type.as_deref(),
        meta.etag.as_deref(),
        meta.modified,
        now_secs,
    )
    .body(Body::from_stream(stream))
    .expect("streaming response is always valid")
}

/// Map an [`evaluate_conditionals`] verdict to its wire response — a `304 Not Modified` carrying
/// the object's cache validators, or a `412 Precondition Failed`. Shared by the GET (ranged and
/// unranged) and HEAD arms so a precondition answers identically everywhere, judged against the
/// same `etag`/`modified` the arm resolved (issue #510 carry-forward item 2). `modified` is the
/// shown time and `now_secs` the clock reading it was capped at (#768).
fn precondition_response(
    verdict: Precondition,
    etag: Option<&str>,
    modified: Option<u64>,
    now_secs: Option<u64>,
    request_id: RequestId,
) -> Response {
    match verdict {
        Precondition::NotModified => not_modified_response(etag, modified, now_secs),
        Precondition::Failed => precondition_failed(request_id),
    }
}

/// A HEAD's `206 Partial Content` for a satisfiable `Range`: the same `Content-Range` and SPAN
/// `Content-Length` as GET's [`partial_content_response`], but body-less — a HEAD never carries a
/// body (RFC 9110 §9.3.2). The span is resolved from the metadata size alone, so a ranged HEAD
/// costs no chunk read (issue #510 carry-forward item 3). `meta.modified` is the shown time,
/// capped at `now_secs` ([`apply_object_headers`]).
fn head_partial_content_response(
    meta: &ObjectMeta,
    offset: u64,
    len: u64,
    now_secs: Option<u64>,
) -> Response {
    // A satisfiable range always has `len >= 1`, so `offset + len - 1` is the inclusive last byte.
    let last = offset + len - 1;
    apply_object_headers(
        Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header("content-length", len.to_string())
            .header(
                "content-range",
                format!("bytes {offset}-{last}/{}", meta.size),
            ),
        meta.content_type.as_deref(),
        meta.etag.as_deref(),
        meta.modified,
        now_secs,
    )
    .body(Body::empty())
    .expect("static response is always valid")
}

/// A `304 Not Modified` for a passing `If-None-Match`/`If-Modified-Since` gate. It carries the
/// cache validators (`ETag`, `Last-Modified`) and advertises range support, but NO body and no
/// `Content-Type`/`Content-Length` (RFC 9110 §15.4.5). `finish_response` records a 304 as a
/// complete body-less transfer, so it needs no declared length. Like the `200`/`206` renderer
/// ([`apply_object_headers`]), `modified` is the shown time and the `Date` is rendered from the
/// clock reading `now_secs` it was capped at, so this `Last-Modified` too is never later than
/// its `Date` (#768).
pub(crate) fn not_modified_response(
    etag: Option<&str>,
    modified: Option<u64>,
    now_secs: Option<u64>,
) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::NOT_MODIFIED)
        .header("accept-ranges", "bytes");
    if let Some(value) = etag.and_then(etag_header) {
        builder = builder.header("etag", value);
    }
    if let Some(value) = modified.and_then(http_date) {
        builder = builder.header("last-modified", value);
    }
    if let Some(value) = date_header(now_secs) {
        builder = builder.header("date", value);
    }
    builder
        .body(Body::empty())
        .expect("static response is always valid")
}

/// A `412 Precondition Failed` for a failing `If-Match`/`If-Unmodified-Since` gate.
pub(crate) fn precondition_failed(request_id: RequestId) -> Response {
    error_response(
        request_id,
        StatusCode::PRECONDITION_FAILED,
        "PreconditionFailed",
        "At least one of the preconditions you specified did not hold",
    )
}

/// **GetObjectTagging** (`GET /{bucket}/{key}?tagging`, #1284), as a deliberate read-only stub:
/// this gateway stores no object tags (object tagging is past the 0.1 Alpha, epic #513), so every
/// object that exists has the empty tag set, and that is what it answers, `200`. It is served
/// because aws-cli reads the source's tags before it copies an object in parts, and an empty set
/// makes it send no tag of its own. A key with no object answers `404 NoSuchKey` and a bucket
/// with no record `404 NoSuchBucket`, as a HEAD of the object does, from the same metadata-only
/// lookup. PutObjectTagging, DeleteObjectTagging and the bucket's tagging stay `501`: a tag taken
/// and not stored would be lost without a word.
pub(crate) async fn get_object_tagging<G>(
    state: &AppState<G>,
    request_id: RequestId,
    object_key: &str,
) -> Response
where
    G: ObjectGateway,
{
    match state.gateway.head_object(object_key).await {
        Ok(Some(_)) => crate::listing::list_response(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet/></Tagging>"
                .to_string(),
        ),
        Ok(None) => no_such_key(request_id),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// A `416 Range Not Satisfiable` for an unsatisfiable `Range`, carrying `Content-Range: bytes
/// */{size}` so the client learns the object's true length (RFC 9110 §14.4 / §15.5.17; S3's
/// `InvalidRange`).
fn range_not_satisfiable(request_id: RequestId, size: u64) -> Response {
    let mut response = error_response(
        request_id,
        StatusCode::RANGE_NOT_SATISFIABLE,
        "InvalidRange",
        "The requested range is not satisfiable",
    );
    if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
        response.headers_mut().insert("content-range", value);
    }
    response
}

/// The `404 NoSuchKey` an absent object answers with, shared by the GET/HEAD paths and by a
/// copy whose source is absent.
pub(crate) fn no_such_key(request_id: RequestId) -> Response {
    error_response(
        request_id,
        StatusCode::NOT_FOUND,
        "NoSuchKey",
        "the specified key does not exist",
    )
}

/// The request's honoured `Range`, or `None` when it cannot be honoured (→ the full 200).
///
/// Reads ALL `Range` field lines, not just the first: under HTTP field combination (RFC 9110
/// §5.2) repeated `Range` lines are semantically ONE comma-separated multi-range set — which
/// [`parse_range`] already refuses in its in-line form. `HeaderMap::get` observes only the
/// first stored value, so going through it would honour `Range: bytes=0-1` + `Range:
/// bytes=4-5` as a `206` of the first span while silently discarding the second — a
/// half-served request instead of the documented full-200 degradation (issue #510 review).
fn honoured_range(headers: &axum::http::HeaderMap) -> Option<ByteRange> {
    let mut values = headers.get_all("range").iter();
    let first = values.next()?;
    if values.next().is_some() {
        return None;
    }
    first.to_str().ok().and_then(parse_range)
}

/// Parse a `Range` header value into a single [`ByteRange`], or `None` when the value is a
/// multi-range (`bytes=a-b,c-d`), a non-`bytes` unit, or syntactically malformed — in every
/// `None` case the caller serves the full 200 exactly as real S3 does (brief: multi-range and
/// malformed values are out of scope and answer 200). Only the `bytes` unit is honoured; `If-Range`
/// is out of scope (Alpha).
///
/// The range-unit token is matched ASCII case-insensitively (`bytes` / `Bytes` / `BYTES`): RFC 9110
/// §14.1 range-unit names are case-insensitive, so a `Range: Bytes=0-15` must serve the requested
/// slice (206) rather than silently degrade to the full 200 (PR #611 review). Only the unit is
/// case-folded — the range-spec after `=` keeps its strict, no-tolerance parsing below.
fn parse_range(value: &str) -> Option<ByteRange> {
    let (unit, spec) = value.trim().split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    // A comma is a multi-range set — ignore it (out of scope → full 200).
    if spec.contains(',') {
        return None;
    }
    let (start, end) = spec.split_once('-')?;
    // Each position must be EMPTY or all-ASCII-digits — no sign, no interior whitespace, no
    // other byte. `u64::from_str` itself tolerates a leading `+` (`"+8".parse()` == `Ok(8)`), so
    // a `bytes=+8-+15` would otherwise be honoured as a 206; real S3 treats any such non-digit
    // byte (or interior whitespace) as malformed and serves the full 200. Reject it here, before
    // parsing, with no trim tolerance — so `+`, a space, or garbage falls on the malformed→200
    // side, not the 206 side.
    match (digits_or_empty(start)?, digits_or_empty(end)?) {
        // `bytes=-n` — a suffix of the final `n` bytes. `n == 0` is grammatically VALID but
        // unsatisfiable (`resolve_byte_range` answers it with a 416), distinct from a *malformed*
        // value which parses to `None` → 200. Real S3 answers `InvalidRange` for `bytes=-0`, so
        // it must fall on the 416 side, not the ignore-and-200 side.
        (None, Some(n)) => Some(ByteRange::Suffix(n)),
        // `bytes=a-` — from `a` to the end.
        (Some(a), None) => Some(ByteRange::From(a)),
        // `bytes=a-b` — inclusive. `b < a` is malformed; ignore it (→ full 200).
        (Some(a), Some(b)) => (b >= a).then_some(ByteRange::FromTo(a, b)),
        // `bytes=-` — empty on both sides — malformed.
        (None, None) => None,
    }
}

/// One `Range` position: `Some(None)` when EMPTY (a suffix/open form's absent side),
/// `Some(Some(n))` when it is a run of ASCII digits, and `None` when it holds ANY other byte (a
/// sign, whitespace, or garbage) — which makes the whole range malformed (`?` → full 200). This
/// is deliberately STRICTER than `u64::from_str`, which accepts a leading `+`, so a `bytes=+8-…`
/// is rejected rather than silently honoured.
pub(crate) fn digits_or_empty(s: &str) -> Option<Option<u64>> {
    if s.is_empty() {
        return Some(None);
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        // All ASCII digits, but still `None` if it overflows `u64` — an un-representable range is
        // ignored (→ full 200), the same safe degrade as any value we cannot honour.
        s.parse().ok().map(Some)
    } else {
        None
    }
}

/// The conditional-precondition headers a GET/HEAD may carry (RFC 9110 §13.1), read off the
/// request head. Borrowed from the header map — no allocation, and the `to_str` skips a
/// non-ASCII value (an unparsable header is simply absent, which the gates treat as "ignore").
pub(crate) struct Conditionals<'a> {
    if_match: Option<&'a str>,
    if_none_match: Option<&'a str>,
    if_modified_since: Option<&'a str>,
    if_unmodified_since: Option<&'a str>,
}

impl<'a> Conditionals<'a> {
    pub(crate) fn from_headers(headers: &'a axum::http::HeaderMap) -> Self {
        Self::from_named(
            headers,
            [
                "if-match",
                "if-none-match",
                "if-modified-since",
                "if-unmodified-since",
            ],
        )
    }

    /// The same four preconditions under other header names, in the order `if-match`,
    /// `if-none-match`, `if-modified-since`, `if-unmodified-since`: a copy carries them for its
    /// source as `x-amz-copy-source-if-*` ([`COPY_SOURCE_CONDITIONS`](crate::copy::COPY_SOURCE_CONDITIONS)).
    pub(crate) fn from_named(
        headers: &'a axum::http::HeaderMap,
        [if_match, if_none_match, if_modified_since, if_unmodified_since]: [&str; 4],
    ) -> Self {
        fn value<'h>(headers: &'h axum::http::HeaderMap, name: &str) -> Option<&'h str> {
            headers.get(name).and_then(|v| v.to_str().ok())
        }
        Self {
            if_match: value(headers, if_match),
            if_none_match: value(headers, if_none_match),
            if_modified_since: value(headers, if_modified_since),
            if_unmodified_since: value(headers, if_unmodified_since),
        }
    }
}

/// The precondition verdict the GET/HEAD gates can short-circuit with.
pub(crate) enum Precondition {
    /// `304 Not Modified` — `If-None-Match` matched, or `If-Modified-Since` was not modified.
    NotModified,
    /// `412 Precondition Failed` — `If-Match` did not match, or `If-Unmodified-Since` was
    /// modified.
    Failed,
}

/// Evaluate the conditional preconditions in RFC 9110 §13.2.2 PRECEDENCE (If-Match >
/// If-Unmodified-Since; If-None-Match > If-Modified-Since) but with **S3 comparison semantics**,
/// not full RFC (S3 itself deviates): exact opaque ETag equality plus `*`; weak comparators and
/// multi-ETag lists are out of scope (stock aws clients send a single value); date comparison
/// truncates the epoch-millis to SECONDS (IMF-fixdate has second resolution). A record
/// with no stored ETag (`etag == None`) fails a specific `If-Match` (no current entity-tag) and a
/// record with no stored `modified` ignores the date conditionals — degrade safely, never panic.
/// An unparsable date header is ignored (RFC 9110). `None` ⇒ no precondition fired; serve the
/// object. A copy writes on this verdict, so it refuses both of those date cases itself
/// ([`copy_object`](crate::copy::copy_object), #766).
///
/// `modified` is the **shown** time, not the stored one: the caller caps it at the same clock
/// reading `now_secs` ([`shown_modified`], #768), so `If-Modified-Since` / `If-Unmodified-Since`
/// judge the time the response shows, and a client that sends back a `Last-Modified` it was shown
/// is compared against that same kind of value. A future date in the header is accepted, as
/// [`parse_http_date`] always has. `now_secs` is also the RFC-850 two-digit-year pivot; a clock
/// that could not be read (`None`, [`epoch_secs_now`]) capped nothing, and the pivot then falls
/// back to the epoch as it did before the clock became optional (#619) — a parsing default, never
/// a time that is shown.
pub(crate) fn evaluate_conditionals(
    cond: &Conditionals<'_>,
    etag: Option<&str>,
    modified: Option<u64>,
    now_secs: Option<u64>,
) -> Option<Precondition> {
    let now_secs = now_secs.unwrap_or(0);
    // 1. If-Match takes precedence over If-Unmodified-Since (only one of the two is consulted).
    if let Some(im) = cond.if_match {
        // Strong comparison (§13.1.1): a weak `W/`-tag never matches → 412.
        if !etag_matches(im, etag, true) {
            return Some(Precondition::Failed);
        }
    } else if let Some(ius) = cond.if_unmodified_since {
        // If-Unmodified-Since: FAIL if the object was modified strictly AFTER the given instant.
        if let (Some(m), Some(since)) = (modified, parse_http_date(ius, now_secs)) {
            if m / 1_000 > since {
                return Some(Precondition::Failed);
            }
        }
    }
    // 2. If-None-Match takes precedence over If-Modified-Since.
    if let Some(inm) = cond.if_none_match {
        // A listed entity-tag matched → the "none match" precondition is false → for a safe
        // method (GET/HEAD) that is `304 Not Modified`. Weak comparison (§13.1.2).
        if etag_matches(inm, etag, false) {
            return Some(Precondition::NotModified);
        }
    } else if let Some(ims) = cond.if_modified_since {
        // If-Modified-Since: `304` if the object was NOT modified after the given instant.
        if let (Some(m), Some(since)) = (modified, parse_http_date(ims, now_secs)) {
            if m / 1_000 <= since {
                return Some(Precondition::NotModified);
            }
        }
    }
    None
}

/// Whether an `If-Match`/`If-None-Match` header value matches the object's stored ETag under S3
/// comparison semantics: `*` matches any existing entity; otherwise an exact opaque-value match on
/// the quoted value.
///
/// The wildcard tests **existence of a current representation**, not possession of a persisted
/// entity-tag (RFC 9110 §13.1.1: `If-Match: *` is false only "if the origin server does not have
/// a current representation"). Every caller evaluates conditionals AFTER resolving the object, so
/// existence is already established here and `*` matches unconditionally — including a
/// pre-ADR-0047 record whose stored ETag is `None`. Gating `*` on `stored.is_some()` would 412 an
/// `If-Match: *` overwrite guard and serve a full 200 to an `If-None-Match: *` cache probe on
/// exactly those legacy records.
///
/// `strong` selects RFC 9110's comparison function. `If-Match` uses the **strong** comparison
/// (§13.1.1): a weak entity-tag (`W/`-prefixed) NEVER matches, so `If-Match: W/"<etag>"` fails →
/// 412 — silently accepting it as a match is exactly the precondition the RFC forbids weak
/// comparison on. `If-None-Match` uses the **weak** comparison (§13.1.2), where the `W/` indicator
/// is ignored before comparing the opaque value. Weak comparators are otherwise out of *support*
/// (stock aws clients send a single strong value); this narrow split only refuses to weak-match
/// where it would be wrong, it does not add weak-tag support. A record with no stored ETag never
/// matches a **specific** tag (no current entity-tag), so a specific `If-Match` fails on it — as
/// the design requires (degrade safely on a pre-ADR-0047 record).
pub(crate) fn etag_matches(header_value: &str, stored: Option<&str>, strong: bool) -> bool {
    let value = header_value.trim();
    if value == "*" {
        return true;
    }
    // Under strong comparison a weak entity-tag cannot match; under weak comparison the `W/`
    // indicator is stripped before the opaque values are compared.
    let inner = match value.strip_prefix("W/") {
        Some(_) if strong => return false,
        Some(weak) => weak,
        None => value,
    };
    let inner = inner.trim_matches('"');
    stored == Some(inner)
}

pub(crate) fn empty_response(status: StatusCode) -> Response {
    let mut builder = Response::builder().status(status);
    // **A body-less 2xx must still DECLARE its zero length.** A successful PUT answers `200` with
    // an empty body, and hyper may drop a zero-length body without ever polling it — which sends
    // the access wrapper straight to its `Drop` arm. With no declared length there is nothing to
    // compare the bytes sent against, so an ordinary successful PUT was recorded as
    // `transfer="aborted"`: a client that hung up, except no client hung up. Declaring `0` makes
    // the accounting exact (`bytes >= declared` ⇒ delivered), and it is what the response should
    // carry on the wire anyway. (Codex review, cross-vendor pass.)
    //
    // `204` is exempt: HTTP says a No Content response should not carry `Content-Length`, and it
    // never reaches the wrapper — `finish_response` records it as complete at head time.
    if status != StatusCode::NO_CONTENT {
        builder = builder.header("content-length", "0");
    }
    builder
        .body(Body::empty())
        .expect("static response is always valid")
}

/// The `200` a successful object PUT answers with (ADR-0047): a body-less response that
/// declares its zero length (see [`empty_response`] for why the length is load-bearing)
/// and carries the committed object's **ETag** — the content digest, S3-quoted — so a
/// client can validate integrity and cache the object without a follow-up GET.
///
/// The seam types the ETag as an opaque `String`, so a NON-hex-digest implementation of
/// [`ObjectGateway`] behind this wire layer could hand back a value that is not a valid
/// HTTP header value; render it through [`etag_header`] — omitting the header rather than
/// poisoning the builder and panicking the handler — symmetric with the GET arm.
pub(crate) fn put_object_response(etag: &str) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("content-length", "0");
    if let Some(value) = etag_header(etag) {
        builder = builder.header("etag", value);
    }
    builder
        .body(Body::empty())
        .expect("static response is always valid")
}

/// S3 renders `ETag` as a **quoted** string (`"<hex>"`). The stored value is the opaque
/// change-token (lowercase-hex SHA-256, ADR-0047); quoting is a wire concern applied
/// identically on PUT and GET so the two agree.
pub(crate) fn quote_etag(etag: &str) -> String {
    format!("\"{etag}\"")
}

/// The `ETag` header value for a PUT or GET response, or `None` when the change-token
/// cannot be rendered as a valid HTTP header value. The stored `etag` is committed by the
/// write path (ADR-0047) and decoded **liberally** at the metadata boundary (ADR-0045), so
/// a corrupt record or an out-of-band edit can leave a value carrying a non-header byte
/// (e.g. CR/LF) — and on PUT, the seam types the committed ETag as an opaque `String` a
/// non-digest [`ObjectGateway`] implementation could fill arbitrarily. Quoting such a
/// value and setting it directly would make the whole response fail to build and panic the
/// `.expect(...)` — on GET, denying **every** read of the object. So an un-renderable etag
/// DEGRADES to no `ETag` header, symmetric with [`content_type_header`]; it never breaks
/// the request. A well-formed digest — the only value this path ever mints — always
/// renders, so this is a defence against stored corruption and foreign seam
/// implementations, not the happy path.
///
/// Validity is the RFC 7232 §2.3 entity-tag grammar (`etagc`: `%x21 / %x23-7E /
/// obs-text`), not merely "a valid header value": a stored tag containing `"` passes
/// `HeaderValue`'s byte check but quotes to the malformed `"abc"def"`, which caches
/// and strict clients may reject — a defeated degradation, sent on the wire instead
/// of omitted.
pub(crate) fn etag_header(etag: &str) -> Option<HeaderValue> {
    let etagc = |b: u8| b == 0x21 || (0x23..=0x7E).contains(&b) || b >= 0x80;
    if etag.bytes().all(etagc) {
        HeaderValue::from_str(&quote_etag(etag)).ok()
    } else {
        None
    }
}

/// The `Content-Type` a request declares for the object it writes, round-tripped verbatim on GET
/// (ADR-0047). `None` if the client sent none (or a non-ASCII value): GET then falls back to
/// `application/octet-stream`. Read by the object PUT, and by a copy that replaces the metadata.
pub(crate) fn declared_content_type(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.to_string())
}

/// The `Content-Type` header value for a GET response. The stored `content_type` is the
/// client's declared type committed **verbatim** at the seam (ADR-0047), so it may be any
/// string — including one that is not a valid HTTP header value (control bytes,
/// non-visible-ASCII). Rendering such a value directly would make the whole GET response
/// fail to build and panic the `.expect(...)` below, denying every read of the object. So
/// an absent OR un-renderable type falls back to the S3 default `application/octet-stream`,
/// exactly as an unrecorded type does — a malformed stored type degrades the content type,
/// it never breaks the read.
pub(crate) fn content_type_header(content_type: Option<&str>) -> HeaderValue {
    content_type
        .and_then(|value| HeaderValue::from_str(value).ok())
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"))
}

#[cfg(test)]
mod first_piece_tests {
    use super::*;
    use crate::error::classify;
    use futures_util::StreamExt;

    /// A body whose first piece never comes is given up on at the budget, as a retryable `503`,
    /// and not before it.
    #[tokio::test(start_paused = true)]
    async fn a_first_piece_that_never_comes_is_a_503_at_the_budget() {
        let never: ObjectStream = Box::pin(futures_util::stream::pending());
        let started = tokio::time::Instant::now();
        let Err(err) = first_piece_read(never).await else {
            panic!("a body that never yields is not a body")
        };
        assert_eq!(started.elapsed(), FIRST_PIECE_BUDGET);
        assert!(err.downcast_ref::<FirstPieceTimedOut>().is_some());
        let (status, code, _) = classify(&err);
        assert_eq!(
            (status, code),
            (StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
        );
        assert_eq!(
            wyrd_traits::classify(err.as_ref()),
            wyrd_traits::ErrorClass::Transient,
            "a read that ran out of time is counted as transient, as its 503 says"
        );
    }

    /// The body handed back is the whole body: the piece read ahead, then the rest, and a later
    /// failure is still an item of it.
    #[tokio::test]
    async fn the_piece_read_ahead_stays_in_the_body() {
        let body: ObjectStream = Box::pin(futures_util::stream::iter([
            Ok(bytes::Bytes::from_static(b"one")),
            Ok(bytes::Bytes::from_static(b"two")),
            Err("later fault".into()),
        ]));
        let mut body = first_piece_read(body).await.expect("the first piece reads");
        assert_eq!(body.next().await.unwrap().unwrap().as_ref(), b"one");
        assert_eq!(body.next().await.unwrap().unwrap().as_ref(), b"two");
        assert!(body.next().await.unwrap().is_err());
        assert!(body.next().await.is_none());

        let empty: ObjectStream = Box::pin(futures_util::stream::empty());
        let mut empty = first_piece_read(empty).await.expect("an empty body");
        assert!(empty.next().await.is_none());

        let failed: ObjectStream = Box::pin(futures_util::stream::iter([Err("first".into())]));
        assert!(first_piece_read(failed).await.is_err());
    }
}
