//! **UploadPartCopy** (#1284): `PUT /{bucket}/{key}?partNumber=N&uploadId=U` with
//! `x-amz-copy-source`, the part aws-cli sends for each 8 MiB of an s3-to-s3 copy at or over its
//! multipart threshold.
//!
//! The part's bytes are a source object's, or the `x-amz-copy-source-range` of one, read and
//! rewritten: the source's stream is handed to the seam's ordinary
//! [`upload_part`](MultipartGateway::upload_part), which brings the part-size ceiling, the
//! in-flight slot and the commit with it. No chunk is shared with the source, for the reason
//! CopyObject gives ([`crate::copy`]). The source headers, the rule that they are signed, and the
//! `x-amz-copy-source-if-*` conditions are CopyObject's own code.
//!
//! **A part is the bytes asked for, or no part.** A range the source does not hold whole is
//! refused, never clamped to what is there, and a source that reads back short of its span fails
//! the part ([`held_to`]). Every refusal comes before the seam is called, so it commits no part
//! and leaves the upload as it was.

use std::fmt;
use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use wyrd_gateway_core::{
    ByteRange, ContentHash, MultipartGateway, MultipartListPartsAnswer, MultipartUploadPartAnswer,
    ObjectGateway, ObjectStream, RangeOutcome,
};
use wyrd_traits::BoxError;

use crate::copy::{
    copy_result, copy_source, malformed_source_condition, read_empty_body, source_condition_fails,
    COPY_SOURCE_RANGE,
};
use crate::error::{error_response, gateway_error_response};
use crate::multipart::{refusal_response, PartRequest};
use crate::multipart_body::RequestBody;
use crate::object::{digits_or_empty, no_such_key, precondition_failed};
use crate::request_id::RequestId;
use crate::sigv4;
use crate::AppState;

/// UploadPartCopy's arm, past the gates, its copy headers already found signed
/// ([`unsigned_copy_header`](crate::copy::unsigned_copy_header)).
///
/// In order: the source headers are parsed and the conditions and the range checked for form
/// (`400`, `501`); the request body is proven empty and as signed; the source is resolved once,
/// its metadata and its bytes from that one resolve; its conditions are judged (`412`); a range
/// it cannot satisfy whole is refused (`400 InvalidArgument`); and only then is the seam handed
/// the part. A committed part answers `200` with a `CopyPartResult`.
pub(crate) async fn upload_part_copy_response<G>(
    state: &AppState<G>,
    request_id: RequestId,
    part: PartRequest<'_>,
    headers: &HeaderMap,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Response
where
    G: ObjectGateway + MultipartGateway,
{
    let source = match copy_source(headers, &[COPY_SOURCE_RANGE]) {
        Ok(source) => source,
        Err(refused) => return refused.response(request_id, "UploadPartCopy"),
    };
    if let Some(refused) = malformed_source_condition(request_id, headers) {
        return refused;
    }
    let range = match headers.get(COPY_SOURCE_RANGE) {
        None => None,
        Some(value) => match value.to_str().ok().and_then(parse_copy_range) {
            Some(range) => Some(range),
            None => {
                return error_response(
                    request_id,
                    StatusCode::BAD_REQUEST,
                    "InvalidArgument",
                    "x-amz-copy-source-range must be of the form `bytes=first-last`, the \
                     zero-based offsets of the first and last bytes to copy",
                )
            }
        },
    };
    // Nothing is read from the source, and nothing reaches the seam, until the body is known to
    // be empty and as signed.
    if let Err(refused) = read_empty_body(request_id, payload, body).await {
        return refused;
    }

    // One resolve of the source answers its ETag, its time and its bytes, so the conditions
    // judge the version the part is made of.
    let source = match read_source(&state.gateway, &source, range).await {
        Ok(Some(source)) => source,
        Ok(None) => return no_such_key(request_id),
        Err(err) => return gateway_error_response(request_id, &err),
    };
    if source_condition_fails(headers, source.etag.as_deref(), source.modified) {
        return precondition_failed(request_id);
    }
    let Some((stream, len)) = source.span else {
        return error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            &format!(
                "the range specified is not valid for a source object of {} bytes",
                source.size
            ),
        );
    };

    let PartRequest {
        bucket,
        key,
        upload_id,
        part_number,
    } = part;
    // The store verified each chunk as it was read, so there is no client digest left to check.
    let answer = state
        .gateway
        .upload_part(
            bucket,
            key,
            &upload_id,
            part_number,
            held_to(stream, len),
            ContentHash::Unverified,
        )
        .await;
    match answer {
        Ok(MultipartUploadPartAnswer::Committed { etag, .. }) => {
            let modified = commit_time(state, bucket, key, &upload_id, part_number, &etag).await;
            copy_result("CopyPartResult", &etag, modified)
        }
        Ok(MultipartUploadPartAnswer::Refused(refusal)) => refusal_response(request_id, &refusal),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// Parse an `x-amz-copy-source-range` value: `bytes=first-last`, both offsets given, in ASCII
/// digits with no sign and no whitespace, `last` not before `first`. The open and suffix forms a
/// GET's `Range` takes are not part of it, and nothing here is ignored as a GET ignores a
/// `Range` it cannot read: `None` refuses the copy.
pub(crate) fn parse_copy_range(value: &str) -> Option<(u64, u64)> {
    let (unit, spec) = value.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (first, last) = spec.split_once('-')?;
    match (digits_or_empty(first)?, digits_or_empty(last)?) {
        (Some(first), Some(last)) if first <= last => Some((first, last)),
        _ => None,
    }
}

/// What one resolve of an UploadPartCopy's source gave: the metadata its conditions are judged
/// by, and the bytes of the part.
struct Source {
    size: u64,
    etag: Option<String>,
    modified: Option<u64>,
    /// The part's bytes and how many they are: the whole source, or the range asked for. `None`
    /// for a range the source does not hold whole.
    span: Option<(ObjectStream, u64)>,
}

/// Resolve `key` once for a part copy, `None` if it names no object. A `range` is read through
/// [`ObjectGateway::get_object_range`], which fetches only the chunks it covers; that seam clamps
/// a range running past the object's end, as a GET must, so a span shorter than the one asked for
/// is not taken.
async fn read_source<G>(
    gateway: &Arc<G>,
    key: &str,
    range: Option<(u64, u64)>,
) -> Result<Option<Source>, BoxError>
where
    G: ObjectGateway,
{
    let Some((first, last)) = range else {
        return Ok(Arc::clone(gateway)
            .get_object_streaming(key)
            .await?
            .map(|read| Source {
                size: read.size,
                etag: read.etag,
                modified: read.modified,
                span: Some((read.stream, read.size)),
            }));
    };
    let Some(read) = Arc::clone(gateway)
        .get_object_range(key, ByteRange::FromTo(first, last))
        .await?
    else {
        return Ok(None);
    };
    let span = match read.outcome {
        // `len >= 1`, and `last >= first`, so neither subtraction wraps.
        RangeOutcome::Satisfiable {
            offset,
            len,
            stream,
        } if offset == first && len - 1 == last - first => Some((stream, len)),
        RangeOutcome::Satisfiable { .. } | RangeOutcome::Unsatisfiable => None,
    };
    Ok(Some(Source {
        size: read.meta.size,
        etag: read.meta.etag,
        modified: read.meta.modified,
        span,
    }))
}

/// A source that did not read back as the `expected` bytes of its span: it ended after `read`,
/// or ran past them. No client sent these bytes, so it answers `500`, and the part is not
/// committed.
#[derive(Debug)]
struct SourceSpanFault {
    expected: u64,
    read: u64,
}

impl fmt::Display for SourceSpanFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the part copy's source did not read back as its {} bytes: the read stood at {}",
            self.expected, self.read
        )
    }
}

impl std::error::Error for SourceSpanFault {}

/// `stream` held to exactly `len` bytes: it fails, in place of ending, when the source ends
/// short of them, and fails on the first byte past them. The seam's part upload takes no declared
/// length, so without this a source cut short would commit as a shorter part.
fn held_to(
    stream: ObjectStream,
    len: u64,
) -> impl Stream<Item = Result<Bytes, BoxError>> + Send + Unpin + 'static {
    let fault = move |read| -> BoxError {
        Box::new(SourceSpanFault {
            expected: len,
            read,
        })
    };
    Box::pin(futures_util::stream::unfold(
        (Some(stream), 0u64),
        move |(stream, read)| async move {
            let mut stream = stream?;
            match stream.next().await {
                None if read == len => None,
                None => Some((Err(fault(read)), (None, read))),
                Some(Err(err)) => Some((Err(err), (None, read))),
                Some(Ok(chunk)) => {
                    let read = read.saturating_add(chunk.len() as u64);
                    if read > len {
                        Some((Err(fault(read)), (None, read)))
                    } else {
                        Some((Ok(chunk), (Some(stream), read)))
                    }
                }
            }
        },
    ))
}

/// The commit time the upload records for the part this copy just committed, in epoch
/// milliseconds, for the answer's `LastModified`. The seam's part upload answers the ETag alone,
/// so the time is read from the upload's part set, and taken only from the part under this
/// number that holds this ETag: a part a rival upload has since replaced with other bytes shows
/// no time here. Whatever keeps the read from answering leaves the time out; it never fails a
/// part that is committed.
async fn commit_time<G>(
    state: &AppState<G>,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    etag: &str,
) -> Option<u64>
where
    G: MultipartGateway,
{
    match state.gateway.list_parts(bucket, key, upload_id).await {
        Ok(MultipartListPartsAnswer::Listed(parts)) => parts
            .into_iter()
            .find(|part| part.part_number == part_number && part.etag == etag)
            .map(|part| part.modified),
        Ok(MultipartListPartsAnswer::Refused(_)) | Err(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_range_is_first_and_last_in_plain_digits() {
        assert_eq!(parse_copy_range("bytes=0-0"), Some((0, 0)));
        assert_eq!(parse_copy_range("bytes=5-10"), Some((5, 10)));
        assert_eq!(parse_copy_range("BYTES=5-10"), Some((5, 10)));
        assert_eq!(
            parse_copy_range("bytes=0-18446744073709551615"),
            Some((0, u64::MAX))
        );
        for refused in [
            "",
            "bytes",
            "bytes=",
            "bytes=-",
            "bytes=5-",
            "bytes=-5",
            "bytes=10-5",
            "bytes=+1-5",
            "bytes=1-+5",
            "bytes= 1-5",
            "bytes=1-5 ",
            "bytes=1 -5",
            "bytes=0-1,3-4",
            "bytes=0-1-2",
            "bytes=a-b",
            "octets=0-5",
            "0-5",
            "bytes=0-18446744073709551616",
        ] {
            assert_eq!(parse_copy_range(refused), None, "{refused:?}");
        }
    }

    fn source(chunks: Vec<Result<&'static [u8], &'static str>>) -> ObjectStream {
        Box::pin(futures_util::stream::iter(chunks.into_iter().map(
            |chunk| chunk.map(Bytes::from_static).map_err(BoxError::from),
        )))
    }

    async fn drained(
        stream: impl Stream<Item = Result<Bytes, BoxError>> + Unpin,
    ) -> Result<Vec<u8>, String> {
        use futures_util::TryStreamExt;
        stream
            .try_fold(Vec::new(), |mut all, chunk| async move {
                all.extend_from_slice(&chunk);
                Ok(all)
            })
            .await
            .map_err(|err| err.to_string())
    }

    #[tokio::test]
    async fn a_source_is_held_to_its_span() {
        let whole = held_to(source(vec![Ok(b"abc"), Ok(b"de")]), 5);
        assert_eq!(drained(whole).await, Ok(b"abcde".to_vec()));
        let empty = held_to(source(vec![]), 0);
        assert_eq!(drained(empty).await, Ok(Vec::new()));

        let short = drained(held_to(source(vec![Ok(b"abc")]), 5)).await;
        assert!(short.unwrap_err().contains("stood at 3"));
        let long = drained(held_to(source(vec![Ok(b"abc"), Ok(b"def")]), 5)).await;
        assert!(long.unwrap_err().contains("stood at 6"));
        let failed = drained(held_to(source(vec![Ok(b"abc"), Err("chunk lost")]), 5)).await;
        assert_eq!(failed.unwrap_err(), "chunk lost");
    }
}
