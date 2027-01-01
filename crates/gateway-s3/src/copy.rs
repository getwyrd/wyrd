//! **CopyObject** (#766): `PUT /{bucket}/{key}` with `x-amz-copy-source`, the server-side copy
//! `aws s3 mv` and `aws s3 cp s3://… s3://…` make of an object under aws-cli's multipart
//! threshold.
//!
//! **The copy rewrites the bytes; it never shares chunks.** GC and every delete path take each
//! chunk to have one owner, so two objects naming one chunk would let deleting either destroy
//! both. The source's body stream is handed to the ordinary streaming PUT, which brings its
//! leases, its size ceiling, the bucket-deletion fence and its compare-and-set commit with it:
//! the destination changes only by one atomic publication of complete bytes, and no state
//! outlives the request.
//!
//! **One generation of the source.** The bytes, size, content type and the metadata the
//! conditionals judge all come from the one resolve
//! [`ObjectGateway::get_object_streaming`] makes, never from a HEAD followed by a read, for the
//! reason [`serve_get`](crate::object::serve_get) gives.
//!
//! **A copy header is served or refused, never ignored.** The headers that change what the
//! request does must be signed ([`unsigned_copy_header`]); an `x-amz-copy-source-*` header this
//! gateway does not serve is `501`; and a date condition that cannot be judged refuses the copy,
//! where a GET ignores it ([`unreadable_date_condition`]).

use std::fmt;
use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use wyrd_gateway_core::{ContentHash, GatewayError, Generation, ObjectGateway};
use wyrd_traits::BoxError;

use crate::bulk_delete::{buffer_capped, BufferError};
use crate::dates::{date_header, epoch_secs_now, parse_http_date, shown_modified};
use crate::error::{error_response, gateway_error_response};
use crate::listing::{iso8601, list_response};
use crate::multipart::{verify_intact, xml10_text};
use crate::multipart_body::RequestBody;
use crate::object::{
    declared_content_type, etag_header, evaluate_conditionals, no_such_key, precondition_failed,
    quote_etag, Conditionals,
};
use crate::request_id::RequestId;
use crate::routing::{percent_decode_strict, DecodedQuery};
use crate::sigv4;
use crate::write_condition::write_condition;
use crate::AppState;

/// The header that makes an object PUT a copy, naming the object to copy.
pub(crate) const COPY_SOURCE: &str = "x-amz-copy-source";
const IF_MATCH: &str = "x-amz-copy-source-if-match";
const IF_NONE_MATCH: &str = "x-amz-copy-source-if-none-match";
const IF_MODIFIED_SINCE: &str = "x-amz-copy-source-if-modified-since";
const IF_UNMODIFIED_SINCE: &str = "x-amz-copy-source-if-unmodified-since";
/// The four preconditions on the source, in the order [`Conditionals::from_named`] takes them.
pub(crate) const COPY_SOURCE_CONDITIONS: [&str; 4] = [
    IF_MATCH,
    IF_NONE_MATCH,
    IF_MODIFIED_SINCE,
    IF_UNMODIFIED_SINCE,
];
/// The two that name a date, each with the ETag condition that outranks it: beside that one,
/// [`evaluate_conditionals`] does not consult the date.
const DATE_CONDITIONS: [(&str, &str); 2] = [
    (IF_MODIFIED_SINCE, IF_NONE_MATCH),
    (IF_UNMODIFIED_SINCE, IF_MATCH),
];
/// The header that names the bytes of the source an UploadPartCopy takes (`bytes=first-last`).
/// CopyObject does not take it.
pub(crate) const COPY_SOURCE_RANGE: &str = "x-amz-copy-source-range";
/// Whether the destination takes the source's metadata (`COPY`) or the request's (`REPLACE`).
const METADATA_DIRECTIVE: &str = "x-amz-metadata-directive";

/// The most of a copy's request body that is read, in bytes on the wire. A copy has no body; an
/// `aws-chunked` client still frames that nothing (a terminating chunk with its signature, and a
/// trailer), which fits here many times over. A body past this is not an empty one.
const MAX_COPY_BODY_BYTES: usize = 4096;

/// The first copy header of this request its signature does not cover, if any: one of
/// [`COPY_SOURCE`], the `x-amz-copy-source-if-*` preconditions, [`COPY_SOURCE_RANGE`] and
/// [`METADATA_DIRECTIVE`]. Each changes what a PUT does, so served unsigned, anyone on the path
/// could add one to a signed PUT and have it do something else. The PUT arm refuses it `403
/// AccessDenied`, as S3 does, and so does the UploadPart arm (UploadPartCopy, #1284).
pub(crate) fn unsigned_copy_header(headers: &HeaderMap) -> Option<&str> {
    headers
        .keys()
        .map(|name| name.as_str())
        .filter(|name| {
            *name == COPY_SOURCE
                || *name == METADATA_DIRECTIVE
                || *name == COPY_SOURCE_RANGE
                || name.starts_with("x-amz-copy-source-if-")
        })
        .find(|name| !sigv4::signature_covers(headers, name))
}

/// Serve a CopyObject into `object_key` (`{bucket}/{key}`, decoded), whose bucket name and key
/// length the PUT arm has already checked and whose copy headers it has found signed. Every
/// refusal below, and a source that fails while it is read, leaves the destination as it was:
/// only the PUT path's commit changes it, once every byte has arrived.
pub(crate) async fn copy_object<G>(
    state: &AppState<G>,
    request_id: RequestId,
    object_key: &str,
    headers: &HeaderMap,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Response
where
    G: ObjectGateway,
{
    // Conditions on the destination would have to hold at the commit, which takes none yet
    // (`write_condition`). Served without them, a copy asked to spare an existing object would
    // overwrite it.
    if let Some(name) = write_condition(headers) {
        return error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            &format!("the `{name}` header is not supported on CopyObject"),
        );
    }
    let source = match copy_source(headers, &[]) {
        Ok(source) => source,
        Err(refused) => return refused.response(request_id, "CopyObject"),
    };
    let replace = match headers.get(METADATA_DIRECTIVE).map(|v| v.as_bytes()) {
        None | Some(b"COPY") => false,
        Some(b"REPLACE") => true,
        Some(_) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "x-amz-metadata-directive must be `COPY` or `REPLACE`",
            )
        }
    };
    if let Some(refused) = malformed_source_condition(request_id, headers) {
        return refused;
    }
    // Both names are decoded, so every spelling of the destination compares equal to it. A copy
    // onto itself that keeps the metadata asks for nothing; S3 refuses it, and so does this.
    if source == object_key && !replace {
        return error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "this copy request is illegal because it is trying to copy an object to itself \
             without changing the object's metadata",
        );
    }
    // Nothing reaches the seam until the body is known to be empty and as signed.
    if let Err(refused) = read_empty_body(request_id, payload, body).await {
        return refused;
    }

    let read = match Arc::clone(&state.gateway)
        .get_object_streaming(&source)
        .await
    {
        Ok(Some(read)) => read,
        Ok(None) => return no_such_key(request_id),
        Err(err) => return gateway_error_response(request_id, &err),
    };
    // The unread stream is dropped, which costs no chunk read.
    if source_condition_fails(headers, read.etag.as_deref(), read.modified) {
        return precondition_failed(request_id);
    }

    // A copy onto itself is committed against the version it read, told apart by its ETag and
    // publication time. An object stored without them cannot be told from its replacement.
    if source == object_key && (read.etag.is_none() || read.modified.is_none()) {
        return error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "this object stores no version to copy it onto itself by; upload it again",
        );
    }

    let content_type = if replace {
        declared_content_type(headers)
    } else {
        read.content_type
    };
    // The ordinary PUT, from here on: it refuses a source over the single-PUT ceiling from
    // `read.size`, and a missing destination bucket, before it polls the stream, and holds the
    // stream to `read.size`. The store verified each chunk as it was read, so there is no
    // client digest left to check.
    // A copy onto itself writes back the bytes it read, so it may only replace the version they
    // came from: over a newer one it would undo that write.
    let published = if source == object_key {
        let generation = Generation {
            etag: read.etag,
            modified: read.modified,
        };
        state
            .gateway
            .republish_object_streaming(
                object_key,
                read.stream,
                read.size,
                content_type,
                generation,
            )
            .await
    } else {
        state
            .gateway
            .publish_object_streaming(
                object_key,
                read.stream,
                read.size,
                ContentHash::Unverified,
                content_type,
            )
            .await
    };
    match published {
        Ok(published) => copy_result("CopyObjectResult", &published.etag, published.modified),
        Err(err) => gateway_error_response(request_id, &source_fault(err)),
    }
}

/// The answer to a copy whose `x-amz-copy-source-if-*` conditions cannot be judged as sent, if
/// any, before the source is read: `400 InvalidArgument` for a date condition that names no
/// instant ([`unreadable_date_condition`]) and for an ETag condition that is not one tag
/// ([`one_entity_tag`]). CopyObject and UploadPartCopy share it.
pub(crate) fn malformed_source_condition(
    request_id: RequestId,
    headers: &HeaderMap,
) -> Option<Response> {
    if let Some(name) = unreadable_date_condition(headers, epoch_secs_now()) {
        return Some(error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            &format!("`{name}` is not an HTTP date, such as `Sun, 06 Nov 1994 08:49:37 GMT`"),
        ));
    }
    // The evaluator takes its value as one tag, whatever it holds: a list naming the source's
    // tag would read as a miss, and `if-none-match` would let the copy overwrite on it.
    let name = [IF_MATCH, IF_NONE_MATCH].into_iter().find(|name| {
        headers
            .get(*name)
            .is_some_and(|v| !one_entity_tag(v.as_bytes()))
    })?;
    Some(error_response(
        request_id,
        StatusCode::BAD_REQUEST,
        "InvalidArgument",
        &format!("`{name}` must be one entity tag, or `*`"),
    ))
}

/// Whether the `x-amz-copy-source-if-*` conditions of a copy refuse it (`412`), judged against
/// the ETag and stored time of the one resolve its bytes come from. The conditionals judge the
/// time a HEAD of the source would show, as `serve_get`'s do. A PUT has no `304`: either verdict
/// refuses the copy. So does a date condition on a source that stores no time to judge it by,
/// which the evaluator passes over.
pub(crate) fn source_condition_fails(
    headers: &HeaderMap,
    etag: Option<&str>,
    modified: Option<u64>,
) -> bool {
    let now_secs = epoch_secs_now();
    let undated = modified.is_none()
        && DATE_CONDITIONS
            .iter()
            .any(|(date, etag)| headers.contains_key(*date) && !headers.contains_key(*etag));
    undated
        || evaluate_conditionals(
            &Conditionals::from_named(headers, COPY_SOURCE_CONDITIONS),
            etag,
            shown_modified(modified, now_secs),
            now_secs,
        )
        .is_some()
}

/// Whether an ETag condition names one tag: `*`, or a tag, quoted or bare, possibly weak. A
/// list, a stray quote or an empty value is not one.
pub(crate) fn one_entity_tag(value: &[u8]) -> bool {
    let value = value.trim_ascii();
    let value = value.strip_prefix(b"W/").unwrap_or(value);
    let tag = match value {
        [b'"', tag @ .., b'"'] => tag,
        tag => tag,
    };
    !tag.is_empty()
        && !tag
            .iter()
            .any(|b| matches!(b, b'"' | b',') || b.is_ascii_whitespace())
}

/// The first date condition of a copy that names no instant, if any: its value is not text, or
/// [`parse_http_date`] cannot read it. The copy is refused `400 InvalidArgument`, even where an
/// ETag condition outranks the date.
///
/// [`evaluate_conditionals`] ignores such a date, as RFC 9110 §13.1.3 and §13.1.4 say to; a GET
/// or HEAD changes nothing by it. A copy that did so would overwrite its destination on a
/// condition nobody judged. The client's signature does not rule the case out: SigV4 folds a run
/// of whitespace to one space, so someone on the path can re-space a signed date until it no
/// longer parses.
pub(crate) fn unreadable_date_condition(
    headers: &HeaderMap,
    now_secs: Option<u64>,
) -> Option<&'static str> {
    DATE_CONDITIONS
        .into_iter()
        .map(|(date, _)| date)
        .find(|name| {
            headers.get(*name).is_some_and(|value| {
                value
                    .to_str()
                    .ok()
                    .and_then(|date| parse_http_date(date, now_secs.unwrap_or(0)))
                    .is_none()
            })
        })
}

/// The object a copy reads, `{bucket}/{key}` decoded, from [`COPY_SOURCE`] and with every
/// `x-amz-copy-source-*` header the operation does not serve refused: the four preconditions are
/// served on every copy, and `also_served` names what this operation takes beside them
/// (UploadPartCopy's [`COPY_SOURCE_RANGE`]).
pub(crate) fn copy_source(
    headers: &HeaderMap,
    also_served: &[&str],
) -> Result<String, SourceRefusal> {
    // A header beside the source that asks for a part of it, or for a key to decrypt it with,
    // would change what is copied; dropping it would answer `200` for another copy than the one
    // asked for.
    if let Some(name) = headers.keys().map(|name| name.as_str()).find(|name| {
        name.starts_with("x-amz-copy-source-")
            && !COPY_SOURCE_CONDITIONS.contains(name)
            && !also_served.contains(name)
    }) {
        return Err(SourceRefusal::Unserved(name.to_string()));
    }
    let raw = headers
        .get(COPY_SOURCE)
        .and_then(|value| value.to_str().ok())
        .ok_or(SourceRefusal::Malformed("it is not visible ASCII"))?;
    parse_copy_source(raw)
}

/// Parse an `x-amz-copy-source` value, `/bucket/key` or `bucket/key`, percent-encoded: the query
/// is taken off first, so an encoded `?` belongs to the key; the rest is decoded once, so `+` is
/// a plus and `%2520` is `%20`, as in a request path; then the name splits at its first `/`,
/// which is where the flat `{bucket}/{key}` name it answers splits too.
///
/// Stricter than the request path, which passes a malformed escape through as it came: the
/// client did not address the request to this name, it asked for the object by it, so a name
/// that cannot be read is refused rather than guessed. Unencoded whitespace is refused for a
/// further reason: SigV4 folds a run of it to one space, so the signature does not pin which key
/// the client named.
pub(crate) fn parse_copy_source(raw: &str) -> Result<String, SourceRefusal> {
    let (path, query) = match raw.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (raw, None),
    };
    if let Some(query) = query {
        // Copying the current version in place of the one asked for would be a wrong copy.
        let versioned = DecodedQuery::decode(query)
            .values("versionId")
            .next()
            .is_some();
        return Err(if versioned {
            SourceRefusal::Versioned
        } else {
            SourceRefusal::Malformed("a `?` in the key must be encoded as %3F")
        });
    }
    if path.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(SourceRefusal::Malformed(
            "whitespace in the key must be percent-encoded",
        ));
    }
    let decoded = percent_decode_strict(path)
        .ok_or(SourceRefusal::Malformed("it is not percent-encoded UTF-8"))?;
    let name = decoded.strip_prefix('/').unwrap_or(&decoded);
    match name.split_once('/') {
        Some((bucket, key)) if !bucket.is_empty() && !key.is_empty() => Ok(name.to_string()),
        _ => Err(SourceRefusal::Malformed("it must name /{bucket}/{key}")),
    }
}

/// Why the source headers of a copy were refused, before anything was read.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SourceRefusal {
    /// The value does not name an object, and why: `400 InvalidArgument`.
    Malformed(&'static str),
    /// It names a version, and this gateway keeps none: `501 NotImplemented`.
    Versioned,
    /// This `x-amz-copy-source-*` header is not served: `501 NotImplemented`.
    Unserved(String),
}

impl SourceRefusal {
    /// The refusal's answer, naming the S3 `operation` that refused the header.
    pub(crate) fn response(&self, request_id: RequestId, operation: &str) -> Response {
        let (status, code, message) = match self {
            Self::Malformed(why) => (
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                format!("invalid x-amz-copy-source: {why}"),
            ),
            Self::Versioned => (
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "copying a version of an object (x-amz-copy-source with versionId) is not \
                 supported"
                    .to_string(),
            ),
            Self::Unserved(name) => (
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                format!("the `{name}` header is not supported on {operation}"),
            ),
        };
        error_response(request_id, status, code, &message)
    }
}

/// Read a copy's request body and prove it empty, whole and as signed. A copy's bytes come from
/// its source, so a body is a request for something else: refused `400 InvalidRequest`, never
/// stored and never dropped. No length need be declared: an absent `Content-Length` is no body.
pub(crate) async fn read_empty_body(
    request_id: RequestId,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Result<(), Response> {
    let not_empty = || {
        error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "a copy takes its bytes from x-amz-copy-source: its request body must be empty",
        )
    };
    let bytes = match buffer_capped(body, MAX_COPY_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(BufferError::TooLarge) => return Err(not_empty()),
        Err(BufferError::Stalled(quiet)) => return Err(gateway_error_response(request_id, &quiet)),
        Err(BufferError::Read(_)) => {
            return Err(error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                "the request body did not arrive whole",
            ))
        }
    };
    if verify_intact(request_id, payload, bytes).await?.is_empty() {
        Ok(())
    } else {
        Err(not_empty())
    }
}

/// A source that read back shorter or longer than its committed size, carrying the write path's
/// own finding as its source. That path reports it as a body unlike its declared length, which
/// from a PUT is the client's fault; here no client sent the bytes, so it answers `500`.
#[derive(Debug)]
struct SourceLengthFault(BoxError);

impl fmt::Display for SourceLengthFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the copy's source did not read back at its stored size")
    }
}

impl std::error::Error for SourceLengthFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// `err` from the copy's write, with a length mismatch named as the source fault it is
/// ([`SourceLengthFault`]). Every other error answers as it does for a PUT.
fn source_fault(err: BoxError) -> BoxError {
    match err.downcast_ref::<GatewayError>() {
        Some(GatewayError::LengthMismatch { .. }) => Box::new(SourceLengthFault(err)),
        _ => err,
    }
}

/// `200` and the result document of a copy, `root` being `CopyObjectResult` or UploadPartCopy's
/// `CopyPartResult`: the ETag and time of what this copy committed, as a HEAD of an object shows
/// them. The clock is read here, after the commit, so the stored time is capped at the present
/// and not at the start of a long copy, and the response's `Date` is that same reading. A field the gateway does not report, or that cannot be rendered, is left
/// out: an ETag has to be one a header can carry ([`etag_header`]), as a HEAD's does, and one XML
/// 1.0 can ([`xml10_text`]), or the client could not read the answer to a copy that was made.
pub(crate) fn copy_result(root: &str, etag: &str, modified: Option<u64>) -> Response {
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <{root} xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    let now_secs = epoch_secs_now();
    if let Some(modified) = shown_modified(modified, now_secs).and_then(iso8601) {
        xml.push_str(&format!("<LastModified>{modified}</LastModified>"));
    }
    if let Some(etag) = etag_header(etag).and_then(|_| xml10_text(&quote_etag(etag))) {
        xml.push_str(&format!("<ETag>{etag}</ETag>"));
    }
    xml.push_str(&format!("</{root}>"));
    let mut response = list_response(xml);
    if let Some(date) = date_header(now_secs) {
        response.headers_mut().insert("date", date);
    }
    response
}
