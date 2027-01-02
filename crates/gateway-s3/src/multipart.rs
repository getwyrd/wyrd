use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use bytes::Bytes;
use futures_util::StreamExt;
use wyrd_gateway_core::{
    ContentHash, GatewayError, MultipartAbortAnswer, MultipartBackpressure, MultipartCreateAnswer,
    MultipartGateway, MultipartInvalidPart, MultipartListPartsAnswer, MultipartListUploadsAnswer,
    MultipartRefusal, MultipartUploadPartAnswer, ObjectGateway,
};
use wyrd_traits::BoxError;

use crate::bulk_delete::{buffer_capped, BufferError};
use crate::copy::{unsigned_copy_header, COPY_SOURCE};
use crate::dispatch::{encryption_refusal, RoutedRequest, MAX_KEY_BYTES};
use crate::error::{error_response, gateway_error_response, xml_escape};
use crate::multipart_body::RequestBody;
use crate::multipart_complete::{complete_response, CompleteRequest};
use crate::multipart_copy::upload_part_copy_response;
use crate::multipart_listing::{
    list_parts_response, list_uploads_response, ParameterRefusal, PartsQuery, UploadsQuery,
};
use crate::object::{empty_response, put_object_response};
use crate::request_id::RequestId;
use crate::routing::DecodedQuery;
use crate::write_condition::{condition_not_served, write_condition};
use crate::{crypto, sigv4, streaming};
use crate::{AppState, MULTIPART_REAPER_ENV};

/// The most bytes the request body of a served multipart verb other than UploadPart and Complete
/// may carry, as it arrives on the wire (#668): `CreateMultipartUpload`, `AbortMultipartUpload`,
/// `ListMultipartUploads` and `ListParts`. None of them has a request body in S3's API, so
/// nothing in one is ever used; the cap bounds only what the front door holds while it checks
/// that the body arrived whole and as signed ([`intact_body`]). It counts the raw body,
/// `aws-chunked` framing included, so an empty body fits in every payload mode with room to
/// spare: a signed `aws-chunked` empty body is under 100 bytes. UploadPart's body is the part,
/// streamed to the seam as it arrives and never held here ([`upload_part_response`]); Complete's
/// is the part list it publishes, held under a cap of its own
/// ([`MAX_COMPLETE_BODY_BYTES`](crate::multipart_complete::MAX_COMPLETE_BODY_BYTES)).
pub(crate) const MAX_SESSION_BODY_BYTES: usize = 4096;

/// A well-formed S3 multipart request: the operation and its parsed arguments. The upload id is
/// the decoded value as sent: checking it is the verb's (the seam answers an id that does not
/// parse `NoSuchUpload`, see `MultipartGateway`), so an unknown or malformed id routes here
/// too. The part number has passed [`parse_part_number`](crate::routing::parse_part_number); its range is the seam's to check.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MultipartOp {
    /// `POST /{bucket}/{key}?uploads`.
    Create,
    /// `PUT /{bucket}/{key}?partNumber=N&uploadId=U`.
    UploadPart { upload_id: String, part_number: u32 },
    /// `POST /{bucket}/{key}?uploadId=U`.
    Complete { upload_id: String },
    /// `DELETE /{bucket}/{key}?uploadId=U`.
    Abort { upload_id: String },
    /// `GET /{bucket}/{key}?uploadId=U`.
    ListParts { upload_id: String },
    /// `GET /{bucket}?uploads`.
    ListUploads,
}

impl MultipartOp {
    /// The S3 operation's name.
    fn name(&self) -> &'static str {
        match self {
            Self::Create => "CreateMultipartUpload",
            Self::UploadPart { .. } => "UploadPart",
            Self::Complete { .. } => "CompleteMultipartUpload",
            Self::Abort { .. } => "AbortMultipartUpload",
            Self::ListParts { .. } => "ListParts",
            Self::ListUploads => "ListMultipartUploads",
        }
    }

    /// The query key that selects the operation, which a `501` names (as the denylist's refusal
    /// named it before these keys left the list).
    fn selector(&self) -> &'static str {
        match self {
            Self::Create | Self::ListUploads => "uploads",
            Self::UploadPart { .. } => "partNumber",
            Self::Complete { .. } | Self::Abort { .. } | Self::ListParts { .. } => "uploadId",
        }
    }
}

/// What a classified request names: a bucket alone (the bucket route), or an object in it (the
/// object route), each decoded from the path.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MultipartTarget<'a> {
    /// `/{bucket}` or `/{bucket}/`.
    Bucket { bucket: &'a str },
    /// `/{bucket}/{key}`.
    Object { bucket: &'a str, key: &'a str },
}

impl<'a> MultipartTarget<'a> {
    /// The decoded bucket name, on either route.
    pub(crate) fn bucket(&self) -> &'a str {
        match self {
            Self::Bucket { bucket } | Self::Object { bucket, .. } => bucket,
        }
    }
}

/// A multipart verb this front door serves: one whose arm calls the seam.
enum Served<'a> {
    /// UploadPart, whose body is the part: streamed to the seam as it arrives, never read whole
    /// here ([`upload_part_response`]).
    Part(PartRequest<'a>),
    /// CompleteMultipartUpload, whose body is the list of parts it publishes: read whole under a
    /// cap, held to its signature where its payload mode signs it, and parsed before the seam is
    /// called ([`complete_response`]).
    Complete(CompleteRequest<'a>),
    /// A verb whose request has no body in S3's API: whatever body it carries is read whole and
    /// checked first ([`intact_body`]).
    Bodiless(Bodiless<'a>),
}

/// What an UploadPart names: the object, the upload and the part number, each as sent.
pub(crate) struct PartRequest<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) key: &'a str,
    pub(crate) upload_id: String,
    pub(crate) part_number: u32,
}

/// The served verbs whose request has no body in S3's API.
enum Bodiless<'a> {
    Create {
        bucket: &'a str,
        key: &'a str,
    },
    Abort {
        bucket: &'a str,
        key: &'a str,
        upload_id: String,
    },
    /// ListMultipartUploads, with the listing parameters it was sent, already read
    /// ([`UploadsQuery::parse`]).
    ListUploads {
        bucket: &'a str,
        asked: UploadsQuery,
    },
    /// ListParts, with the listing parameters it was sent, already read ([`PartsQuery::parse`]).
    ListParts {
        bucket: &'a str,
        key: &'a str,
        upload_id: String,
        asked: PartsQuery,
    },
}

impl Served<'_> {
    /// The S3 operation's name, as [`MultipartOp::name`] spells it.
    fn name(&self) -> &'static str {
        match self {
            Self::Part(_) => "UploadPart",
            Self::Complete(_) => "CompleteMultipartUpload",
            Self::Bodiless(Bodiless::Create { .. }) => "CreateMultipartUpload",
            Self::Bodiless(Bodiless::Abort { .. }) => "AbortMultipartUpload",
            Self::Bodiless(Bodiless::ListUploads { .. }) => "ListMultipartUploads",
            Self::Bodiless(Bodiless::ListParts { .. }) => "ListParts",
        }
    }

    /// Whether the verb stores object data: opens the upload that will hold it, adds to it, or
    /// publishes it. A match with no default arm, so a new verb cannot skip the question.
    fn stores_data(&self) -> bool {
        match self {
            Self::Part(_) | Self::Complete(_) | Self::Bodiless(Bodiless::Create { .. }) => true,
            Self::Bodiless(
                Bodiless::Abort { .. } | Bodiless::ListUploads { .. } | Bodiless::ListParts { .. },
            ) => false,
        }
    }
}

/// Why a well-formed multipart request is not served: an operation on a route the classifier
/// never sends it on (`501`, kept so [`served`] stays total), or a served verb's parameters
/// refused before the gate.
enum Unserved {
    NotImplemented(MultipartOp),
    Refused(ParameterRefusal),
}

/// The verb `op` on `target` names, if this front door serves it, with the parameters it reads
/// from `query`; else why not.
fn served<'a>(
    op: MultipartOp,
    target: MultipartTarget<'a>,
    query: &DecodedQuery,
) -> Result<Served<'a>, Unserved> {
    match (op, target) {
        (MultipartOp::Create, MultipartTarget::Object { bucket, key }) => {
            Ok(Served::Bodiless(Bodiless::Create { bucket, key }))
        }
        (MultipartOp::Abort { upload_id }, MultipartTarget::Object { bucket, key }) => {
            Ok(Served::Bodiless(Bodiless::Abort {
                bucket,
                key,
                upload_id,
            }))
        }
        (MultipartOp::ListUploads, MultipartTarget::Bucket { bucket }) => {
            match UploadsQuery::parse(query) {
                Ok(asked) => Ok(Served::Bodiless(Bodiless::ListUploads { bucket, asked })),
                Err(refused) => Err(Unserved::Refused(refused)),
            }
        }
        (
            MultipartOp::UploadPart {
                upload_id,
                part_number,
            },
            MultipartTarget::Object { bucket, key },
        ) => Ok(Served::Part(PartRequest {
            bucket,
            key,
            upload_id,
            part_number,
        })),
        (MultipartOp::Complete { upload_id }, MultipartTarget::Object { bucket, key }) => {
            Ok(Served::Complete(CompleteRequest {
                bucket,
                key,
                upload_id,
            }))
        }
        (MultipartOp::ListParts { upload_id }, MultipartTarget::Object { bucket, key }) => {
            match PartsQuery::parse(query) {
                Ok(asked) => Ok(Served::Bodiless(Bodiless::ListParts {
                    bucket,
                    key,
                    upload_id,
                    asked,
                })),
                Err(refused) => Err(Unserved::Refused(refused)),
            }
        }
        // The classifier routes Create, Abort, UploadPart, Complete and ListParts only on an
        // object path, and ListUploads only on a bucket path (`routing.rs`, `classify_query`), so
        // none reaches here on the other.
        (
            op @ (MultipartOp::Create
            | MultipartOp::Abort { .. }
            | MultipartOp::UploadPart { .. }
            | MultipartOp::Complete { .. }
            | MultipartOp::ListParts { .. }),
            MultipartTarget::Bucket { .. },
        )
        | (op @ MultipartOp::ListUploads, MultipartTarget::Object { .. }) => {
            Err(Unserved::NotImplemented(op))
        }
    }
}

/// Answer a well-formed multipart request: the one point every multipart verb passes after
/// classification. Each is checked for what its request may not be (Create's key length, the
/// listing parameters of ListMultipartUploads and ListParts, an UploadPart whose copy headers are
/// not signed, a Complete that carries a write condition, and on a verb that stores data, a
/// header that asks for it to be encrypted), then passes two gates, here, before
/// its body is read and before any seam call: **the reaper gate** (#668), which refuses it `503
/// ServiceUnavailable` unless the deployment declared the multipart reaper
/// ([`S3Config::multipart_reaper_deployed`](crate::S3Config::multipart_reaper_deployed)), and
/// **the restore gate** (#670), which refuses it `503 ServiceUnavailable` while the store records
/// a post-restore pass that has not completed
/// ([`MultipartRestoreGate`](crate::MultipartRestoreGate)). UploadPart then streams its body to
/// the seam in its payload mode ([`upload_part_response`]), or as an UploadPartCopy the bytes of
/// its source ([`upload_part_copy_response`]), and Complete reads the part list its body is,
/// holds it to its signature where its payload mode signs it, and parses it
/// ([`complete_response`]). Every other verb's body
/// is read and checked first ([`intact_body`]), and only a request that arrived whole and as
/// signed reaches the seam.
pub(crate) async fn multipart_response<G>(
    state: &AppState<G>,
    request_id: RequestId,
    target: MultipartTarget<'_>,
    request: RoutedRequest<'_>,
    op: MultipartOp,
) -> Response
where
    G: ObjectGateway + MultipartGateway,
{
    let RoutedRequest {
        headers,
        query,
        payload,
        body,
    } = request;
    let verb = match served(op, target, query) {
        Ok(verb) => verb,
        Err(Unserved::NotImplemented(op)) => return multipart_not_implemented(request_id, &op),
        Err(Unserved::Refused(refused)) => return refused.response(request_id),
    };
    match &verb {
        // A Create opens the upload that will publish its key, so it is held to the key limit
        // the object PUT arm applies (`MAX_KEY_BYTES`), before admission.
        Served::Bodiless(Bodiless::Create { key, .. }) if key.len() > MAX_KEY_BYTES => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "KeyTooLongError",
                "your key is too long: an object key is at most 1024 bytes of UTF-8",
            );
        }
        // `x-amz-copy-source` makes an UploadPart an UploadPartCopy (#1284): its part is a range
        // of another object, and its body is empty. A header that makes the request one, or
        // changes the copy it makes, counts only if the client signed it, as on the object PUT
        // arm (#766): served unsigned, someone on the path could add one to a signed UploadPart
        // and have another object's bytes committed as the part. Refused here, before the gates,
        // before any body byte is read and before the seam stages anything.
        Served::Part(_) => {
            if let Some(name) = unsigned_copy_header(headers) {
                tracing::warn!(
                    target: "wyrd.gateway.s3.auth",
                    request_id = %request_id,
                    s3_code = "AccessDenied",
                    header = name,
                    "refused an UploadPart carrying a copy header its signature does not cover",
                );
                return error_response(
                    request_id,
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    &format!("the `{name}` header must be signed, and sent once"),
                );
            }
        }
        // Complete publishes the object, and a condition on that write is not served yet
        // (`write_condition`). Refused here, before the body is read and before any seam call,
        // so the upload is not fenced and the client can still complete it.
        Served::Complete(_) => {
            if let Some(name) = write_condition(headers) {
                return condition_not_served(request_id, name, verb.name());
            }
        }
        _ => {}
    }
    // Encryption the client asked for and would not get (`encryption_refusal`). Refused here,
    // before the gates, the body and any seam call, so no upload is opened, no part is staged,
    // and a refused Complete does not fence its upload.
    if verb.stores_data() {
        if let Some(refused) = encryption_refusal(request_id, headers) {
            return refused;
        }
    }
    if !state.config.multipart_reaper_deployed {
        return reaper_undeclared(request_id, verb.name());
    }
    if let Some(gate) = &state.restore_gate {
        match gate.unfinished_generation().await {
            Ok(None) => {}
            Ok(Some(generation)) => return restore_unfinished(request_id, verb.name(), generation),
            // A record the gate cannot read refuses the verb: the gate fails closed.
            Err(unreadable) => return gateway_error_response(request_id, &unreadable),
        }
    }
    let verb = match verb {
        // The source's bytes, in place of the request's: the same part upload past this point.
        Served::Part(part) if headers.contains_key(COPY_SOURCE) => {
            return upload_part_copy_response(state, request_id, part, headers, payload, body).await
        }
        Served::Part(part) => {
            return upload_part_response(state, request_id, part, payload, body).await
        }
        Served::Complete(complete) => {
            return complete_response(state, request_id, complete, payload, body).await
        }
        Served::Bodiless(verb) => verb,
    };
    // Nothing reaches the seam, which may commit, until the body has arrived whole and as signed.
    if let Err(refused) = intact_body(request_id, payload, body).await {
        return refused;
    }
    match verb {
        Bodiless::Create { bucket, key } => {
            // The client's declared `Content-Type`, read as the object PUT arm reads it; the
            // upload carries it to the object it publishes.
            let content_type = headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .map(|value| value.to_string());
            match state
                .gateway
                .create_multipart_upload(bucket, key, content_type)
                .await
            {
                Ok(MultipartCreateAnswer::Created { upload_id }) => {
                    initiate_response(bucket, key, &upload_id)
                }
                Ok(MultipartCreateAnswer::Refused(refusal)) => {
                    refusal_response(request_id, &refusal)
                }
                Err(err) => gateway_error_response(request_id, &err),
            }
        }
        Bodiless::Abort {
            bucket,
            key,
            upload_id,
        } => match state
            .gateway
            .abort_multipart_upload(bucket, key, &upload_id)
            .await
        {
            // The fence is durable and is the whole answer: the custodian's reaper tears the
            // upload down afterwards (`0016:575`); this request starts nothing more.
            Ok(MultipartAbortAnswer::Fenced | MultipartAbortAnswer::AlreadyAborting) => {
                empty_response(StatusCode::NO_CONTENT)
            }
            Ok(MultipartAbortAnswer::Refused(refusal)) => refusal_response(request_id, &refusal),
            Err(err) => gateway_error_response(request_id, &err),
        },
        // The seam answers the bucket's whole set of listed uploads, and the page is cut here
        // (`multipart_listing`). It only reads, so a dropped request leaves nothing behind.
        Bodiless::ListUploads { bucket, asked } => {
            match state.gateway.list_multipart_uploads(bucket).await {
                Ok(MultipartListUploadsAnswer::Listed(uploads)) => {
                    match list_uploads_response(bucket, &asked, &uploads) {
                        Ok(listed) => listed,
                        Err(refused) => refused.response(request_id),
                    }
                }
                Ok(MultipartListUploadsAnswer::Refused(refusal)) => {
                    refusal_response(request_id, &refusal)
                }
                Err(err) => gateway_error_response(request_id, &err),
            }
        }
        // The seam answers the upload's whole part set, and the page is cut here
        // (`multipart_listing`). It only reads, so a dropped request leaves nothing behind.
        Bodiless::ListParts {
            bucket,
            key,
            upload_id,
            asked,
        } => match state.gateway.list_parts(bucket, key, &upload_id).await {
            Ok(MultipartListPartsAnswer::Listed(parts)) => {
                list_parts_response(bucket, key, &upload_id, &asked, &parts)
            }
            Ok(MultipartListPartsAnswer::Refused(refusal)) => {
                refusal_response(request_id, &refusal)
            }
            Err(err) => gateway_error_response(request_id, &err),
        },
    }
}

/// UploadPart's arm, past the gate: the body streamed to the seam as it arrives, in the payload
/// mode SigV4 verified, as the object PUT arm streams a PUT's (`dispatch.rs`). Whatever the mode,
/// the raw body is held to the transport's rules ([`RequestBody`]): a client that sends nothing
/// for [`REQUEST_BODY_IDLE`](crate::multipart_body::REQUEST_BODY_IDLE) answers `400
/// RequestTimeout`, and a transport that fails `400 IncompleteBody`, neither with a part
/// committed or replaced.
///
/// * a signed digest goes to the seam as [`ContentHash::Expected`], which holds the body to it
///   before the part commits, so a body that is not the one signed answers `400
///   XAmzContentSHA256Mismatch` with no part committed or replaced;
/// * an `aws-chunked` body is de-framed and verified chunk by chunk as it streams, by the decoder
///   a streaming PUT uses, its refusals answered as on a PUT (`403 SignatureDoesNotMatch`, `400
///   InvalidRequest`), and it ends only where its framing ends and its transport ends with it
///   (#1192), so the part is the de-framed bytes and nothing else;
/// * `UNSIGNED-PAYLOAD` is the client's choice to leave the bytes unsigned: they go to the seam
///   [`ContentHash::Unverified`].
///
/// A committed part answers `200` with its ETag, quoted, as a PUT answers.
async fn upload_part_response<G>(
    state: &AppState<G>,
    request_id: RequestId,
    part: PartRequest<'_>,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Response
where
    G: MultipartGateway,
{
    let PartRequest {
        bucket,
        key,
        upload_id,
        part_number,
    } = part;
    let gateway = &state.gateway;
    let answer = match payload {
        sigv4::PayloadHash::Streaming(ctx) => {
            let decoded = streaming::decode(body, ctx);
            gateway
                .upload_part(
                    bucket,
                    key,
                    &upload_id,
                    part_number,
                    decoded,
                    ContentHash::Unverified,
                )
                .await
        }
        sigv4::PayloadHash::Signed(hex) => {
            gateway
                .upload_part(
                    bucket,
                    key,
                    &upload_id,
                    part_number,
                    body,
                    ContentHash::Expected(hex),
                )
                .await
        }
        sigv4::PayloadHash::Unsigned => {
            gateway
                .upload_part(
                    bucket,
                    key,
                    &upload_id,
                    part_number,
                    body,
                    ContentHash::Unverified,
                )
                .await
        }
    };
    match answer {
        Ok(MultipartUploadPartAnswer::Committed { etag, .. }) => put_object_response(&etag),
        Ok(MultipartUploadPartAnswer::Refused(refusal)) => refusal_response(request_id, &refusal),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// The `501` of a multipart operation this gateway does not serve yet, naming the operation and
/// the query key that selected it.
fn multipart_not_implemented(request_id: RequestId, op: &MultipartOp) -> Response {
    error_response(
        request_id,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        &format!(
            "the `{}` S3 subresource selects {}, which is not implemented",
            op.selector(),
            op.name()
        ),
    )
}

/// Hold a served verb to the body its request carried, before any seam call (#668): nothing
/// changes until the request has arrived whole and as signed, the rule bulk delete applies to its
/// own body (`bulk_delete::delete_objects`). The checks are [`read_intact_body`]'s, under
/// [`MAX_SESSION_BODY_BYTES`]; the bytes themselves are not used.
///
/// `Err` carries the response the request answers.
async fn intact_body(
    request_id: RequestId,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Result<(), Response> {
    read_intact_body(request_id, payload, body, MAX_SESSION_BODY_BYTES)
        .await
        .map(drop)
}

/// Read a small request body whole and prove it arrived whole and as signed: the bytes it
/// carries, de-framed. The body is read under `cap` bytes, counted on the wire (`aws-chunked`
/// framing included), refused as it is read once it passes the cap, so an oversize body is
/// never held whole. A read the transport ends in error is a torn body: fewer bytes than its
/// `Content-Length`, or `chunked` framing that is malformed or stops before its last chunk. A
/// client that stops sending is ended by the body's own bound, `400 RequestTimeout`
/// ([`RequestBody`]). Then the body is checked against its payload mode, in a match with no
/// default arm, so a new mode cannot skip the check:
///
/// * a signed digest must be the digest of the bytes delivered (`400 XAmzContentSHA256Mismatch`);
/// * `UNSIGNED-PAYLOAD` leaves the bytes outside the signature by the client's choice, so its
///   HTTP framing, checked by the read, is its whole check;
/// * an `aws-chunked` body is de-framed and verified by the decoder a streaming PUT uses, and its
///   refusal answers as it does there (`400 InvalidRequest` for bad framing, `403
///   SignatureDoesNotMatch` for a chunk signature that does not verify).
///
/// Used by the multipart session verbs ([`intact_body`]) and by CreateBucket, which reads its
/// `CreateBucketConfiguration` from the bytes (`bucket::create_bucket`, #1221). `Err` carries
/// the response the request answers.
pub(crate) async fn read_intact_body(
    request_id: RequestId,
    payload: sigv4::PayloadHash,
    body: RequestBody,
    cap: usize,
) -> Result<Vec<u8>, Response> {
    let bytes = match buffer_capped(body, cap).await {
        Ok(bytes) => bytes,
        Err(BufferError::TooLarge) => {
            return Err(error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "MaxMessageLengthExceeded",
                &format!("the request body is longer than the {cap} bytes this operation accepts"),
            ))
        }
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
    verify_intact(request_id, payload, bytes).await
}

/// The check half of [`read_intact_body`], over a small body already read whole: the bytes it
/// carries, de-framed, once they are proven as signed. CopyObject calls it on its own, since it
/// answers a body past its cap as a body it must not have (`copy::copy_object`, #766).
pub(crate) async fn verify_intact(
    request_id: RequestId,
    payload: sigv4::PayloadHash,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, Response> {
    match payload {
        sigv4::PayloadHash::Signed(expected) => {
            let actual = crypto::hex(&crypto::sha256(&bytes));
            if !crypto::constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
                let mismatch: BoxError = Box::new(GatewayError::PayloadMismatch);
                return Err(gateway_error_response(request_id, &mismatch));
            }
            Ok(bytes)
        }
        sigv4::PayloadHash::Unsigned => Ok(bytes),
        sigv4::PayloadHash::Streaming(ctx) => {
            let framed = futures_util::stream::iter([Ok(Bytes::from(bytes))]);
            let mut decoded = streaming::decode(framed, ctx);
            let mut content = Vec::new();
            while let Some(chunk) = decoded.next().await {
                match chunk {
                    Ok(chunk) => content.extend_from_slice(&chunk),
                    Err(refused) => return Err(gateway_error_response(request_id, &refused)),
                }
            }
            Ok(content)
        }
    }
}

/// The reaper gate's refusal: `503 ServiceUnavailable`, with no `Retry-After` (no wait ends it,
/// only the operator's declaration does), naming the operation and the variable.
fn reaper_undeclared(request_id: RequestId, operation: &str) -> Response {
    error_response(
        request_id,
        StatusCode::SERVICE_UNAVAILABLE,
        "ServiceUnavailable",
        &format!(
            "{operation} is refused: this deployment serves multipart uploads only once it \
             declares that a custodian runs the multipart reaper, the only exit for an abandoned \
             upload ({MULTIPART_REAPER_ENV}=true)"
        ),
    )
}

/// The restore gate's refusal (#670): `503 ServiceUnavailable`, with no `Retry-After` (the wait
/// is the operator's pass, of no length a client can know), naming the operation, the condition
/// and the generation the store records as unfinished.
fn restore_unfinished(request_id: RequestId, operation: &str, generation: u64) -> Response {
    error_response(
        request_id,
        StatusCode::SERVICE_UNAVAILABLE,
        "ServiceUnavailable",
        &format!(
            "{operation} is refused: this store's metadata was restored, and the post-restore \
             pass that settles its multipart uploads (restore-fence generation {generation}) has \
             begun and not completed; multipart uploads are served again once it has"
        ),
    )
}

/// `200` and the `InitiateMultipartUploadResult` naming the new upload, its length declared as
/// a listing's is ([`list_response`](crate::listing::list_response)) so the access log accounts
/// the transfer as complete. A bucket or key holding a character XML 1.0 cannot carry, which no
/// escape makes legal, is left out of the document rather than sent malformed: the client reads
/// the upload id, and it already knows both.
pub(crate) fn initiate_response(bucket: &str, key: &str, upload_id: &str) -> Response {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    if let Some(bucket) = xml10_text(bucket) {
        xml.push_str(&format!("<Bucket>{bucket}</Bucket>"));
    }
    if let Some(key) = xml10_text(key) {
        xml.push_str(&format!("<Key>{key}</Key>"));
    }
    xml.push_str(&format!("<UploadId>{}</UploadId>", xml_escape(upload_id)));
    xml.push_str("</InitiateMultipartUploadResult>");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/xml")
        .header("content-length", xml.len().to_string())
        .body(Body::from(xml))
        .expect("static response is always valid")
}

/// `s` escaped as XML 1.0 character data, or `None` if it holds a character XML 1.0 has no
/// place for (a C0 control other than tab, newline and carriage return, or U+FFFE / U+FFFF).
pub(crate) fn xml10_text(s: &str) -> Option<String> {
    let legal = |c: char| {
        matches!(c, '\t' | '\n' | '\r') || (c >= ' ' && c != '\u{FFFE}' && c != '\u{FFFF}')
    };
    s.chars().all(legal).then(|| xml_escape(s))
}

/// The S3 answer to each [`MultipartRefusal`], arm for arm: no arm falls into a default, so a
/// new one fails the build here rather than answering a wrong status.
pub(crate) fn refusal_response(request_id: RequestId, refusal: &MultipartRefusal) -> Response {
    let (status, code, message) = match refusal {
        MultipartRefusal::NoSuchUpload => (
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "the specified multipart upload does not exist: its upload id is unknown, names \
             another object, or the upload was completed or aborted"
                .to_string(),
        ),
        MultipartRefusal::NoSuchContainer => (
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "the specified bucket does not exist".to_string(),
        ),
        MultipartRefusal::OperationAborted => (
            StatusCode::CONFLICT,
            "OperationAborted",
            "a conflicting operation is in progress against this upload; try again".to_string(),
        ),
        MultipartRefusal::InvalidPart {
            part_number,
            reason,
        } => match reason {
            MultipartInvalidPart::Absent => (
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                format!("part {part_number} was not uploaded to this upload"),
            ),
            MultipartInvalidPart::DigestMismatch => (
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                format!("part {part_number}'s ETag is not the one its upload recorded"),
            ),
            MultipartInvalidPart::OutOfOrder => (
                StatusCode::BAD_REQUEST,
                "InvalidPartOrder",
                format!("part {part_number} is out of order: parts must be listed in ascending order, each once"),
            ),
        },
        MultipartRefusal::EntityTooLarge { chunks, limit } => (
            StatusCode::BAD_REQUEST,
            "EntityTooLarge",
            format!("the upload would hold {chunks} chunks, past its limit of {limit}"),
        ),
        MultipartRefusal::SessionTooLarge { bytes, limit } => (
            StatusCode::BAD_REQUEST,
            "MetadataTooLarge",
            format!(
                "the upload's record would reach {bytes} bytes, past the {limit}-byte limit on \
                 one metadata value; use a shorter key or Content-Type"
            ),
        ),
        MultipartRefusal::SlowDown { pressure } => (
            StatusCode::SERVICE_UNAVAILABLE,
            "SlowDown",
            match pressure {
                MultipartBackpressure::SessionCap {
                    count,
                    max_sessions,
                } => format!(
                    "please reduce your request rate: {count} of the {max_sessions} multipart \
                     uploads this deployment admits are open; complete or abort one first"
                ),
                MultipartBackpressure::InflightParts { max_inflight_parts } => format!(
                    "please reduce your request rate: this upload already has \
                     {max_inflight_parts} parts in flight"
                ),
                MultipartBackpressure::AdmissionContention { attempts } => format!(
                    "please reduce your request rate: the upload was not admitted in {attempts} \
                     contended attempts"
                ),
            },
        ),
        // No budgets in the message: they are the operator's diagnosis, raised on the gateway's
        // own alarm, not the client's business.
        MultipartRefusal::ProfileSkew => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "this gateway's multipart profile differs from the one the fleet ledger records, so \
             it admits no upload until the two agree"
                .to_string(),
        ),
        MultipartRefusal::CompleteAttemptsExhausted => (
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "this upload has used all its Complete attempts; abort it".to_string(),
        ),
        MultipartRefusal::PartNumberOutOfRange { part_number } => (
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            format!("part number {part_number} is out of range: it must be from 1 to 10000"),
        ),
        MultipartRefusal::NotImplemented => (
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "this gateway does not serve multipart uploads".to_string(),
        ),
    };
    error_response(request_id, status, code, &message)
}
