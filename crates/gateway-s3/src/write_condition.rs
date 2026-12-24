//! **Conditions on a write.** A client puts `If-Match`, `If-None-Match` or `If-Unmodified-Since`
//! on a request that writes an object so that it happens only if the object at that key is still
//! what the client expects (RFC 9110 §13.1). The condition has to hold at the commit, and the
//! gateway seam takes none there yet. Until it does, a write that carries one is refused `501
//! NotImplemented` before anything is stored or removed: carried out with the condition ignored,
//! `If-None-Match: *` ("create only") would overwrite the object it was sent to spare.
//!
//! `501` and not `412`: a `412` says the condition was judged and found false, which a client
//! using `If-None-Match: *` as a lock would read as someone else holding it.
//!
//! Presence alone decides. The value is never read, so an empty, repeated, malformed or unsigned
//! one is refused too.

use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use crate::error::error_response;
use crate::request_id::RequestId;

/// The conditions every write that publishes or removes an object can carry: object PUT,
/// CopyObject (on its destination), CompleteMultipartUpload and DeleteObject. None is served yet.
// deferred: #1300
const WRITE_CONDITIONS: [&str; 3] = ["if-match", "if-none-match", "if-unmodified-since"];

/// The two more that S3 defines for DeleteObject alone, not served yet either.
// deferred: #1300
const DELETE_CONDITIONS: [&str; 2] = ["x-amz-if-match-last-modified-time", "x-amz-if-match-size"];

/// The first of [`WRITE_CONDITIONS`] this request carries, if any.
pub(crate) fn write_condition(headers: &HeaderMap) -> Option<&'static str> {
    WRITE_CONDITIONS
        .into_iter()
        .find(|name| headers.contains_key(*name))
}

/// The first condition a DeleteObject carries, if any: one of [`WRITE_CONDITIONS`] or
/// [`DELETE_CONDITIONS`].
pub(crate) fn delete_condition(headers: &HeaderMap) -> Option<&'static str> {
    write_condition(headers).or_else(|| {
        DELETE_CONDITIONS
            .into_iter()
            .find(|name| headers.contains_key(*name))
    })
}

/// The refusal of an `operation` that carries the condition `name`: `501 NotImplemented`.
pub(crate) fn condition_not_served(request_id: RequestId, name: &str, operation: &str) -> Response {
    error_response(
        request_id,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        &format!("the `{name}` header is not served yet on {operation}; nothing was changed"),
    )
}
