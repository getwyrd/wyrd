//! **CompleteMultipartUpload** (#670): `POST /{bucket}/{key}?uploadId=U`, whose body names the
//! parts the upload publishes. The request has passed the reaper and restore gates
//! (`multipart_response`) before it reaches here; nothing below runs for a gated one.
//!
//! # The body is the request
//!
//! The part list decides which bytes become the object. The request's SigV4 signature always
//! covers the method, the key, the upload id and the signed headers; whether it also covers the
//! part list is the client's choice of payload mode, answered in a match with no default arm, so
//! no mode added later is served without a decision ([`complete_body`]):
//!
//! * a signed payload digest must be the digest of the bytes delivered (`400
//!   XAmzContentSHA256Mismatch` otherwise);
//! * signed `aws-chunked` (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, with or without a trailer) is
//!   de-framed and verified chunk by chunk by the decoder a streaming PUT uses, its declared
//!   trailer checksum and its declared de-framed length included, and refused as there (`403
//!   SignatureDoesNotMatch`, `400 BadDigest`, `400 InvalidRequest`);
//! * `UNSIGNED-PAYLOAD` is **served with the part list outside the signature** (#1459), as AWS
//!   S3 serves it: it is what stock aws-cli v2 sends on every Complete (its CRT transfer client
//!   signs no body), so refusing it refuses that client's every upload over 8 MiB. See *What an
//!   unsigned part list costs* below;
//! * `STREAMING-UNSIGNED-PAYLOAD-TRAILER` is refused `400 InvalidRequest` before a byte of the
//!   body is read. No stock client sends a Complete that way (aws-cli 2.44.8 sends
//!   `UNSIGNED-PAYLOAD`, boto3 1.45.8 a signed digest), so nothing is lost by keeping it out.
//!
//! DeleteObjects keeps the stricter rule (an unsigned body is refused there): both stock clients
//! sign that body.
//!
//! ## What an unsigned part list costs
//!
//! Under `UNSIGNED-PAYLOAD` nothing ties the part list to the holder of the secret key: its
//! integrity rests on the transport. On a plaintext path (no TLS between the client and this
//! front door, or between a TLS terminator and it), a party that can alter the request in
//! flight, or that reads its headers and sends them again with a body of its own while the
//! signature is still fresh, chooses the list. The signature still fixes the key and the upload
//! id, so what that party chooses is bounded by what core checks of any list
//! (`wyrd_core::multipart`, Complete's validation):
//!
//! * every named part must be one this upload holds now, under the ETag named, and a part's
//!   ETag is the SHA-256 core computed over the bytes it stored for it. So the list cannot
//!   publish bytes that were never uploaded to this upload as one of its current parts, nor
//!   another upload's parts;
//! * the part numbers must be strictly ascending, so parts can be neither reordered nor
//!   repeated.
//!
//! What is left is **leaving parts out**: the party can publish, under the client's key, an
//! object made of a subset of the upload's parts (any subset that keeps S3's minimum part
//! size), and the parts left out are retired with the upload. The object's ETag then differs
//! from the one the client would compute, and its length from the one it uploaded, but a client
//! that checks neither is told `200`. A client that signs its Complete body is not exposed.
//! Recorded in the threat model (`docs/design/architecture/14-threat-model.md`, §14.5 and
//! §14.8).
//!
//! An `x-amz-checksum-*` header on a Complete is not a checksum of this body: in S3's API it
//! declares the checksum of the *object* the upload publishes. It is not verified here (the
//! gateway records no such checksum for a multipart object), as it was not before #1459, and
//! neither is `x-amz-mp-object-size`, which aws-cli sends. Neither stock client sends a
//! checksum header on a Complete by default.
//!
//! The body is read whole under [`MAX_COMPLETE_BODY_BYTES`], counted as it arrives on the wire,
//! framing included, and refused as it is read once it passes the cap, so an oversize body is
//! never held whole: `400 MalformedXML`, the answer S3 gives a part list it cannot take. A read
//! the transport ends in error is a torn body: `400 IncompleteBody`. One that waits on a client
//! that has gone quiet is ended by the body itself: `400 RequestTimeout` (#1191).
//!
//! # The grammar
//!
//! A `<CompleteMultipartUpload>` root (any namespace) holding at least one and at most
//! [`MAX_PARTS`] `<Part>` elements and nothing else but whitespace; each `<Part>` holds exactly one
//! `<PartNumber>`, canonical decimal digits ([`parse_part_number`], the rule the `partNumber`
//! query parameter is held to), and exactly one `<ETag>`, and beside them only `Checksum*`
//! members (`ChecksumCRC32`, `ChecksumCRC32C`, `ChecksumCRC64NVME`, `ChecksumSHA1`,
//! `ChecksumSHA256`: what aws-cli v2 sends by default). Every member is character data and
//! nothing else ([`char_data`]). The checksums are read for their form only and otherwise
//! ignored: a part's integrity is its ETag, the SHA-256 of its bytes, which core checks against
//! what the part's upload recorded. The ETag loses one pair of surrounding quotes, as the seam
//! carries it ([`NamedParts`]). Anything else, a document that is not well-formed XML, a DTD, a
//! body that is not UTF-8, is `400 MalformedXML`. The part numbers' range and order are not
//! checked here: the seam answers them (`MultipartGateway`).
//!
//! # The minimum part size, S3's rule alone
//!
//! S3 refuses a Complete whose non-final part is under 5 MiB with `400 EntityTooSmall`. That is
//! an S3 rule and not Wyrd's: proposal 0016 sets no minimum, and neither core nor the seam knows
//! one. So it is checked here, after the body is parsed and before Complete is called, from the
//! part set the seam's `list_parts` reports ([`short_part`]). The rule: when the list is
//! strictly ascending and every part it names is in the listing with the ETag it names, a named
//! part other than the last whose listed size is under [`MIN_PART_BYTES`] answers `400
//! EntityTooSmall`, and Complete is not called. Any other list goes to Complete as sent, so core's
//! answer stands; a listing the seam refuses (an upload completed, aborted or unknown) checks
//! nothing, so an identical retry is still answered from the tombstone; a listing that fails is
//! answered as any seam error is.
//!
//! For a list that matched, the check is exact: core publishes a part only if its recorded digest
//! is the ETag named, and one ETag is one content, so the size listed is the size of every part
//! Complete could publish. **For a list that did not match, it is not**: core validates against
//! the part set its fence freezes, so an UploadPart of the same upload that commits between this
//! listing and that fence can make the list match, and the Complete then publishes a non-final
//! part under 5 MiB. Only a writer of that upload can do it, racing its own Complete with a part
//! whose SHA-256 it named in advance, and the object it gets is one Wyrd's model allows. The gap
//! is accepted (`docs/design/architecture/06-runtime-view.md`, *CompleteMultipartUpload*).
//!
//! # The answer
//!
//! A publication, this call's or the one an identical retry is answered with from the tombstone,
//! is `200` and the `CompleteMultipartUploadResult` naming the object and its ETag, quoted. A
//! refusal is answered as every multipart refusal is (`refusal_response`), and an error as any
//! gateway error (`gateway_error_response`): a Complete the gateway could not settle is `500
//! InternalError`, never a protocol answer.

use std::collections::BTreeMap;

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use wyrd_gateway_core::{
    GatewayError, MultipartCompleteAnswer, MultipartGateway, MultipartListPartsAnswer,
    MultipartPublication, NamedParts,
};
use wyrd_traits::BoxError;

use crate::bulk_delete::{buffer_capped, char_data, malformed_xml, BufferError};
use crate::error::{error_response, gateway_error_response, xml_escape};
use crate::multipart::{refusal_response, xml10_text};
use crate::multipart_body::RequestBody;
use crate::request_id::RequestId;
use crate::routing::parse_part_number;
use crate::{crypto, sigv4, streaming, AppState};

/// The most parts one upload publishes: S3's part numbers run from 1 to 10,000, and a list names
/// each at most once.
const MAX_PARTS: usize = 10_000;

/// S3's smallest part but the last: 5 MiB.
pub(crate) const MIN_PART_BYTES: u64 = 5 * 1024 * 1024;

/// The longest `<Part>` a legal body carries, in bytes: part number 10000, the ETag (64 hex
/// characters) quoted with `&quot;`, the longest spelling of a quote a stock client writes, and
/// every checksum member S3 defines at its value's width (base64 of 4, 4, 8, 20 and 32 bytes).
/// 397 bytes.
const WIDEST_PART_BYTES: usize = "<Part></Part>".len()
    + "<PartNumber>10000</PartNumber>".len()
    + "<ETag>&quot;&quot;</ETag>".len()
    + 64
    + "<ChecksumCRC32></ChecksumCRC32>".len()
    + 8
    + "<ChecksumCRC32C></ChecksumCRC32C>".len()
    + 8
    + "<ChecksumCRC64NVME></ChecksumCRC64NVME>".len()
    + 12
    + "<ChecksumSHA1></ChecksumSHA1>".len()
    + 28
    + "<ChecksumSHA256></ChecksumSHA256>".len()
    + 44;

/// The most bytes a Complete body may carry as it arrives on the wire, `aws-chunked` framing
/// included. The widest legal list, [`MAX_PARTS`] parts of [`WIDEST_PART_BYTES`], is 3.97 MB;
/// the cap is twice that and more, room for indentation (aws-cli writes none, a hand-written body
/// may) and for `aws-chunked` framing, under 0.2% of the body at the 64 KiB chunks SDKs send. It
/// is the bound on what one Complete makes this front door hold, as
/// [`MAX_DELETE_BODY_BYTES`](crate::bulk_delete::MAX_DELETE_BODY_BYTES) is DeleteObjects'.
pub(crate) const MAX_COMPLETE_BODY_BYTES: usize = 8 * 1024 * 1024;

const _: () = assert!(
    MAX_COMPLETE_BODY_BYTES >= 2 * MAX_PARTS * WIDEST_PART_BYTES
        && MAX_COMPLETE_BODY_BYTES < 9 * 1024 * 1024,
    "MAX_COMPLETE_BODY_BYTES must hold twice the widest legal part list and stay under the 9 MiB \
     body the oversize-body test sends (crates/server/tests/s3_multipart_complete.rs)",
);

/// The most bytes of a buffered `aws-chunked` body the decoder is handed at a time ([`pieces`]).
/// A drain in its parse buffer then shifts about this much at most, less than the work of
/// verifying one chunk's signature.
const DECODE_PIECE_BYTES: usize = 1024;

/// What a Complete names: the object and the upload, each as sent.
pub(crate) struct CompleteRequest<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) key: &'a str,
    pub(crate) upload_id: String,
}

/// A named part, not the last, under [`MIN_PART_BYTES`]: its number and its listed size.
struct ShortPart {
    part_number: u32,
    size: u64,
}

/// Complete's arm, past the gates (module doc): the body read in its payload mode
/// ([`complete_body`]), read as a part list ([`parse_complete_request`]), held to S3's minimum part
/// size ([`short_part`]), then the seam's Complete.
pub(crate) async fn complete_response<G>(
    state: &AppState<G>,
    request_id: RequestId,
    request: CompleteRequest<'_>,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Response
where
    G: MultipartGateway,
{
    let CompleteRequest {
        bucket,
        key,
        upload_id,
    } = request;
    let xml = match complete_body(request_id, payload, body).await {
        Ok(xml) => xml,
        Err(refused) => return refused,
    };
    let Some(named) = parse_complete_request(&xml) else {
        return malformed_xml(request_id);
    };
    match short_part(&*state.gateway, bucket, key, &upload_id, &named).await {
        Ok(None) => {}
        Ok(Some(short)) => return entity_too_small(request_id, &short),
        Err(err) => return gateway_error_response(request_id, &err),
    }
    match state
        .gateway
        .complete_multipart_upload(bucket, key, &upload_id, named)
        .await
    {
        Ok(
            MultipartCompleteAnswer::Published(publication)
            | MultipartCompleteAnswer::AlreadyCompleted(publication),
        ) => complete_result(bucket, key, &publication),
        Ok(MultipartCompleteAnswer::Refused(refusal)) => refusal_response(request_id, &refusal),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// The body, read whole and held to the request's signature where its payload mode puts it
/// under one (module doc, *The body is the request*). `Err` carries the response the request
/// answers.
async fn complete_body(
    request_id: RequestId,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Result<Vec<u8>, Response> {
    match payload {
        sigv4::PayloadHash::Signed(expected) => {
            let bytes = read_capped(request_id, body).await?;
            let actual = crypto::hex(&crypto::sha256(&bytes));
            if !crypto::constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
                let mismatch: BoxError = Box::new(GatewayError::PayloadMismatch);
                return Err(gateway_error_response(request_id, &mismatch));
            }
            Ok(bytes)
        }
        sigv4::PayloadHash::Streaming(ctx) if ctx.signed => {
            let framed = read_capped(request_id, body).await?;
            let mut decoded = streaming::decode(pieces(framed), ctx);
            let mut xml = Vec::new();
            while let Some(piece) = decoded.next().await {
                match piece {
                    Ok(piece) => xml.extend_from_slice(&piece),
                    Err(refused) => return Err(gateway_error_response(request_id, &refused)),
                }
            }
            Ok(xml)
        }
        sigv4::PayloadHash::Streaming(_) => Err(unsigned_trailer_stream(request_id)),
        // The client left the part list outside the signature; it is served as sent, under the
        // same cap and idle timeout (module doc, *What an unsigned part list costs*).
        sigv4::PayloadHash::Unsigned => read_capped(request_id, body).await,
    }
}

/// The raw body, read whole under [`MAX_COMPLETE_BODY_BYTES`] and refused as it is read once past
/// it (module doc).
async fn read_capped(request_id: RequestId, body: RequestBody) -> Result<Vec<u8>, Response> {
    match buffer_capped(body, MAX_COMPLETE_BODY_BYTES).await {
        Ok(bytes) => Ok(bytes),
        Err(BufferError::TooLarge) => Err(malformed_xml(request_id)),
        Err(BufferError::Stalled(quiet)) => Err(gateway_error_response(request_id, &quiet)),
        Err(BufferError::Read(_)) => Err(error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "IncompleteBody",
            "the request body did not arrive whole",
        )),
    }
}

/// The buffered `aws-chunked` body as the decoder's source: zero-copy slices of at most
/// [`DECODE_PIECE_BYTES`], as a transport hands a streaming PUT its frames. The decoder copies
/// what it is handed into its parse buffer and drains each chunk's header and data from the
/// front of it, so every drain shifts what is left there. Handed the whole body as one piece,
/// each drain would shift the rest of the body, a cost of the body's length for every chunk;
/// handed bounded pieces, each shifts at most one piece, so the decode stays linear in the body.
fn pieces(framed: Vec<u8>) -> impl Stream<Item = Result<Bytes, BoxError>> + Send + Unpin {
    let framed = Bytes::from(framed);
    let starts = (0..framed.len()).step_by(DECODE_PIECE_BYTES);
    futures_util::stream::iter(
        starts.map(move |start| {
            Ok(framed.slice(start..framed.len().min(start + DECODE_PIECE_BYTES)))
        }),
    )
}

/// The refusal of a Complete sent as `STREAMING-UNSIGNED-PAYLOAD-TRAILER`: `400 InvalidRequest`,
/// before the body is read (module doc).
fn unsigned_trailer_stream(request_id: RequestId) -> Response {
    error_response(
        request_id,
        StatusCode::BAD_REQUEST,
        "InvalidRequest",
        "CompleteMultipartUpload is not served as STREAMING-UNSIGNED-PAYLOAD-TRAILER: send its \
         body with a signed payload digest, as signed aws-chunked, or as UNSIGNED-PAYLOAD",
    )
}

/// The part list a `<CompleteMultipartUpload>` body names, in the order sent, or `None` for any
/// body that is not one (module doc, *The grammar*).
fn parse_complete_request(xml: &[u8]) -> Option<NamedParts> {
    let text = std::str::from_utf8(xml).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    let root = doc.root_element();
    if root.tag_name().name() != "CompleteMultipartUpload" {
        return None;
    }
    let mut parts = Vec::new();
    for child in members(&root)? {
        if child.tag_name().name() != "Part" || parts.len() == MAX_PARTS {
            return None;
        }
        parts.push(named_part(&child)?);
    }
    NamedParts::new(parts)
}

/// One `<Part>`: its part number and its ETag, unquoted.
fn named_part(part: &roxmltree::Node) -> Option<(u32, String)> {
    let mut part_number = None;
    let mut etag = None;
    for member in members(part)? {
        let value = char_data(&member).ok()?;
        match member.tag_name().name() {
            "PartNumber" if part_number.is_none() => {
                part_number = Some(parse_part_number(&value)?);
            }
            "ETag" if etag.is_none() => etag = Some(unquoted(&value)?),
            "ChecksumCRC32" | "ChecksumCRC32C" | "ChecksumCRC64NVME" | "ChecksumSHA1"
            | "ChecksumSHA256" => {}
            // Another member, or a second part number or ETag.
            _ => return None,
        }
    }
    Some((part_number?, etag?))
}

/// The element children of `node`, or `None` when it holds text that is not whitespace between
/// them. Comments and processing instructions are not content and are passed over.
fn members<'a, 'input>(
    node: &roxmltree::Node<'a, 'input>,
) -> Option<Vec<roxmltree::Node<'a, 'input>>> {
    let mut elements = Vec::new();
    for child in node.children() {
        if child.is_element() {
            elements.push(child);
        } else if child.is_text()
            && !child
                .text()
                .unwrap_or("")
                .bytes()
                .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        {
            return None;
        }
    }
    Some(elements)
}

/// `etag` without the one pair of double quotes S3 writes around an ETag; taken as it is when it
/// has none. Empty, or with a stray quote, it is no ETag.
fn unquoted(etag: &str) -> Option<String> {
    let inner = match etag.strip_prefix('"') {
        Some(rest) => rest.strip_suffix('"')?,
        None => etag,
    };
    (!inner.is_empty() && !inner.contains('"')).then(|| inner.to_string())
}

/// The first named part, not the last, that the seam lists under [`MIN_PART_BYTES`], if the
/// named list matches the listing (module doc, *The minimum part size*). `None` checks nothing:
/// the list is not strictly ascending, names one part, names a part the listing does not hold
/// with that ETag, or the seam refused the listing.
async fn short_part<G>(
    gateway: &G,
    bucket: &str,
    key: &str,
    upload_id: &str,
    named: &NamedParts,
) -> Result<Option<ShortPart>, BoxError>
where
    G: MultipartGateway,
{
    let parts = named.as_slice();
    if parts.len() < 2 || parts.windows(2).any(|pair| pair[1].0 <= pair[0].0) {
        return Ok(None);
    }
    let listed = match gateway.list_parts(bucket, key, upload_id).await? {
        MultipartListPartsAnswer::Listed(listed) => listed,
        MultipartListPartsAnswer::Refused(_) => return Ok(None),
    };
    let listed: BTreeMap<u32, _> = listed.iter().map(|part| (part.part_number, part)).collect();
    let mut sizes = Vec::with_capacity(parts.len());
    for (part_number, etag) in parts {
        match listed.get(part_number) {
            Some(part) if part.etag == *etag => sizes.push((*part_number, part.size)),
            _ => return Ok(None),
        }
    }
    // The last part may be any size.
    sizes.pop();
    Ok(sizes
        .into_iter()
        .find(|(_, size)| *size < MIN_PART_BYTES)
        .map(|(part_number, size)| ShortPart { part_number, size }))
}

/// S3's refusal of a short part that is not the last: `400 EntityTooSmall`, naming the part and
/// both sizes. Nothing was sent to Complete, so the upload is as it was.
fn entity_too_small(request_id: RequestId, short: &ShortPart) -> Response {
    error_response(
        request_id,
        StatusCode::BAD_REQUEST,
        "EntityTooSmall",
        &format!(
            "your proposed upload is smaller than the minimum allowed size: part {} is {} bytes, \
             and every part but the last must be at least {MIN_PART_BYTES} bytes",
            short.part_number, short.size
        ),
    )
}

/// `200` and the `CompleteMultipartUploadResult` naming the published object and its ETag,
/// quoted, with its length declared as `initiate_response`'s is. A bucket or key XML 1.0 cannot
/// carry is left out, as there. So is the `Location` S3 also sends: this front door does not know
/// the URL its client reached it by, and an absent field is never made up.
fn complete_result(bucket: &str, key: &str, publication: &MultipartPublication) -> Response {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    if let Some(bucket) = xml10_text(bucket) {
        xml.push_str(&format!("<Bucket>{bucket}</Bucket>"));
    }
    if let Some(key) = xml10_text(key) {
        xml.push_str(&format!("<Key>{key}</Key>"));
    }
    xml.push_str(&format!(
        "<ETag>&quot;{}&quot;</ETag>",
        xml_escape(&publication.etag)
    ));
    xml.push_str("</CompleteMultipartUploadResult>");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/xml")
        .header("content-length", xml.len().to_string())
        .body(Body::from(xml))
        .expect("static response is always valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(xml: &str) -> Option<Vec<(u32, String)>> {
        parse_complete_request(xml.as_bytes()).map(NamedParts::into_vec)
    }

    #[test]
    fn the_widest_part_is_what_the_cap_is_sized_from() {
        assert_eq!(WIDEST_PART_BYTES, 397);
    }

    #[test]
    fn a_part_list_reads_in_the_order_sent_with_its_etags_unquoted() {
        let xml = "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                   <Part><ETag>&quot;aa&quot;</ETag><PartNumber>2</PartNumber></Part>\n  \
                   <Part><PartNumber>1</PartNumber><ETag>bb</ETag>\
                   <ChecksumCRC32>AAAAAA==</ChecksumCRC32><ChecksumSHA256>x</ChecksumSHA256></Part>\
                   </CompleteMultipartUpload>";
        assert_eq!(
            named(xml),
            Some(vec![(2, "aa".to_string()), (1, "bb".to_string())])
        );
    }

    #[test]
    fn anything_but_the_grammar_is_no_part_list() {
        let part = |inner: &str| {
            format!("<CompleteMultipartUpload><Part>{inner}</Part></CompleteMultipartUpload>")
        };
        for xml in [
            String::new(),
            "<CompleteMultipartUpload/>".to_string(),
            "<Complete><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></Complete>"
                .to_string(),
            part("<PartNumber>1</PartNumber>"),
            part("<ETag>a</ETag>"),
            part("<PartNumber>1</PartNumber><PartNumber>1</PartNumber><ETag>a</ETag>"),
            part("<PartNumber>1</PartNumber><ETag>a</ETag><ETag>a</ETag>"),
            part("<PartNumber>01</PartNumber><ETag>a</ETag>"),
            part("<PartNumber>+1</PartNumber><ETag>a</ETag>"),
            part("<PartNumber> 1</PartNumber><ETag>a</ETag>"),
            part("<PartNumber>4294967296</PartNumber><ETag>a</ETag>"),
            part("<PartNumber>1</PartNumber><ETag></ETag>"),
            part("<PartNumber>1</PartNumber><ETag>\"a</ETag>"),
            part("<PartNumber>1</PartNumber><ETag>a\"b</ETag>"),
            part("<PartNumber>1</PartNumber><ETag><b/></ETag>"),
            part("<PartNumber>1</PartNumber><ETag>a</ETag><Size>5</Size>"),
            part("junk<PartNumber>1</PartNumber><ETag>a</ETag>"),
            "<CompleteMultipartUpload>junk<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part>\
             </CompleteMultipartUpload>"
                .to_string(),
            "<CompleteMultipartUpload><Other/></CompleteMultipartUpload>".to_string(),
        ] {
            assert_eq!(named(&xml), None, "{xml}");
        }
        assert_eq!(parse_complete_request(b"\xff"), None, "not UTF-8");
    }

    /// The buffered body reaches the decoder as slices of at most [`DECODE_PIECE_BYTES`], in
    /// order, together the body and nothing else.
    #[tokio::test]
    async fn a_buffered_body_is_handed_on_in_bounded_pieces() {
        let framed: Vec<u8> = (0..3 * DECODE_PIECE_BYTES + 5)
            .map(|i| (i % 251) as u8)
            .collect();
        let handed: Vec<Bytes> = pieces(framed.clone())
            .map(|piece| piece.expect("a piece"))
            .collect()
            .await;
        assert_eq!(handed.len(), 4);
        assert!(handed
            .iter()
            .all(|piece| !piece.is_empty() && piece.len() <= DECODE_PIECE_BYTES));
        assert_eq!(handed.concat(), framed);
        assert_eq!(pieces(Vec::new()).count().await, 0);
    }

    /// A signed `aws-chunked` body several pieces long, its chunks straddling the pieces' edges,
    /// de-frames to the body that was signed.
    #[tokio::test]
    async fn a_signed_chunked_body_decodes_across_its_pieces() {
        let ctx = sigv4::StreamingContext {
            seed_signature: "0".repeat(64),
            signing_key: [7; 32],
            date_time: "20261213T000000Z".to_string(),
            scope: "20261213/us-east-1/s3/aws4_request".to_string(),
            signed: true,
            trailer: None,
            decoded_content_length: None,
        };
        let xml: Vec<u8> = (0..5 * DECODE_PIECE_BYTES)
            .map(|i| b'a' + (i % 26) as u8)
            .collect();
        let mut framed = Vec::new();
        let mut previous = ctx.seed_signature.clone();
        for data in xml.chunks(700).chain([&[][..]]) {
            previous = streaming::sign_chunk(&ctx, &previous, data);
            framed.extend_from_slice(
                format!("{:x};chunk-signature={previous}\r\n", data.len()).as_bytes(),
            );
            framed.extend_from_slice(data);
            framed.extend_from_slice(b"\r\n");
        }
        assert!(framed.len() > 5 * DECODE_PIECE_BYTES);
        let request_id = crate::request_id::RequestIds::new().mint();
        let decoded = complete_body(
            request_id,
            sigv4::PayloadHash::Streaming(ctx),
            RequestBody::of(Body::from(framed)),
        )
        .await
        .unwrap_or_else(|refused| panic!("refused: {}", refused.status()));
        assert_eq!(decoded, xml);
    }

    #[test]
    fn a_list_past_the_part_count_is_no_part_list() {
        let part = "<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part>";
        let at = |count: usize| {
            format!(
                "<CompleteMultipartUpload>{}</CompleteMultipartUpload>",
                part.repeat(count)
            )
        };
        assert_eq!(
            named(&at(MAX_PARTS)).map(|parts| parts.len()),
            Some(MAX_PARTS)
        );
        assert_eq!(named(&at(MAX_PARTS + 1)), None);
    }
}
