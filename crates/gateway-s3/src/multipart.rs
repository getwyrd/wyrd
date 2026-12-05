use axum::http::StatusCode;
use axum::response::Response;

use crate::error::error_response;
use crate::request_id::RequestId;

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

    /// The query key that selects the operation, which its `501` names (as the denylist's
    /// refusal named it before these keys left the list).
    fn selector(&self) -> &'static str {
        match self {
            Self::Create | Self::ListUploads => "uploads",
            Self::UploadPart { .. } => "partNumber",
            Self::Complete { .. } | Self::Abort { .. } | Self::ListParts { .. } => "uploadId",
        }
    }
}

/// The arm of each multipart operation: one per operation, each answering `501` until its verb
/// lands. #668–#670 each replace their own operation's arm, passing in what that verb reads. The
/// plain PUT arm's `x-amz-copy-source` refusal is not on this route, so the UploadPart arm must
/// refuse that header itself, or an UploadPartCopy would store its empty body as a part.
pub(crate) fn multipart_response(request_id: RequestId, op: MultipartOp) -> Response {
    match &op {
        MultipartOp::Create => multipart_not_implemented(request_id, &op),
        MultipartOp::UploadPart { .. } => multipart_not_implemented(request_id, &op),
        MultipartOp::Complete { .. } => multipart_not_implemented(request_id, &op),
        MultipartOp::Abort { .. } => multipart_not_implemented(request_id, &op),
        MultipartOp::ListParts { .. } => multipart_not_implemented(request_id, &op),
        MultipartOp::ListUploads => multipart_not_implemented(request_id, &op),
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
