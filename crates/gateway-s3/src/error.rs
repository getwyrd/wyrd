use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use wyrd_gateway_core::GatewayError;
use wyrd_traits::BoxError;

use crate::multipart_body::RequestBodyError;
use crate::request_id::RequestId;
use crate::streaming;

/// XML-escape the five predefined entities so a value interpolated into an S3 error body
/// cannot inject markup. The error `<Message>` can echo attacker-influenced text — e.g. a
/// signed-header name from an unauthenticated request's `SignedHeaders` list — so escaping
/// it closes an XML/markup-injection vector (issue #364 carry-forward: XML error escaping).
///
/// A carriage return goes out as the character reference `&#xD;` (#668). Written raw, every
/// conforming parser reads it back as a line feed, alone or before one (XML 1.0 §2.11), so a key
/// holding `\r` came back as another key in every response that names it. A reference is not
/// normalized, so it reads back as the `\r` it stands for. No other character changes: a string
/// with no `\r` escapes exactly as before, and a character XML 1.0 cannot carry at all (a C0
/// control other than tab, line feed and carriage return) still passes through, since no escape
/// makes it legal; a response that must not send one leaves the name out instead.
pub(crate) fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\r' => out.push_str("&#xD;"),
            _ => out.push(c),
        }
    }
    out
}

/// An S3 error body. It carries the **`<RequestId>`** (#529): without it a client-reported
/// failure cannot be joined to the server's record of that request, and the operator is left
/// correlating by wall-clock timestamp across every node.
pub(crate) fn error_response(
    request_id: RequestId,
    status: StatusCode,
    code: &str,
    message: &str,
) -> Response {
    let code = xml_escape(code);
    let message = xml_escape(message);
    // `request_id` renders as hex, so it needs no escaping — but go through the same escape
    // as the rest rather than rely on that invariant holding if the rendering ever changes.
    let request_id = xml_escape(&request_id.to_string());
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <Error><Code>{code}</Code><Message>{message}</Message>\
         <RequestId>{request_id}</RequestId></Error>"
    );
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(xml))
        .expect("static response is always valid")
}

/// Renders an error's full `source()` chain — the detail the typed errors carry and that
/// nothing has ever read.
///
/// `metadata-fdb` classifies FoundationDB's error 1021 (`commit_unknown_result`) into a typed
/// value holding the native code and a `may_still_commit` discriminator; `chunkstore-grpc`
/// classifies a transport fault into `Unavailable`/`Timeout`/`Rpc`/`Connect` and keeps the
/// gRPC `Status` as its `source()`; `ReadError::InsufficientFragments` names the chunk and
/// how many fragments of how many it found. All of it is boxed into a `BoxError` on the way
/// up, and all of it was thrown away at the wire layer. Walking the chain recovers it.
struct CauseChain<'a>(&'a (dyn std::error::Error + 'static));

impl std::fmt::Display for CauseChain<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut source = self.0.source();
        let mut first = true;
        while let Some(cause) = source {
            if !first {
                write!(f, ": ")?;
            }
            write!(f, "{cause}")?;
            first = false;
            source = cause.source();
        }
        Ok(())
    }
}

/// Map a gateway error onto an S3-compatible HTTP response. A commit `Conflict`
/// (a concurrent writer won) is 409; a payload/hash mismatch is 400; a failed
/// `aws-chunked` chunk signature is 403 (fail-closed — the body was not signed by the
/// credential holder); malformed chunk framing is 400; anything else 500.
///
/// **And it records what happened.** This function took an `err: &BoxError` and, on every
/// path that was not one of the four recognised variants, never touched it: the error was
/// collapsed into one 500 and one 18-word string, and nothing was written anywhere. An FDB
/// `CommitUnknownResult` — *the write may or may not have landed*, the one condition where
/// the client's retry policy and the durability audit both depend on knowing — was reported
/// identically to a dangling dirent, a dead D-server, a scan-cap breach, an exhausted retry
/// budget, and an unreconstructable chunk. Five root causes, one indistinguishable message,
/// no server-side record (#528).
///
/// The log line carries the full `source()` chain, and rides in the `s3.request` span, so it
/// is joined to the client's `x-amz-request-id` (#529) without any further work.
///
/// The client-facing `<Message>` deliberately stays free of internal detail — **detail to the
/// log, request id to the client**. That is also why the 500 arm's message is unchanged: what
/// was missing was never a better string for the client, it was a record for the operator.
/// Record a backend fault on the error plane — the shared body of [`gateway_error_response`] and
/// the bulk-delete per-key path, so a fault is logged IDENTICALLY whether it fails the whole
/// request or only one key of a batch.
///
/// `key` names the object when the fault is scoped to ONE entry of a bulk operation. That case is
/// why this is split out: a bulk delete answers `200` with a per-key `<Error>` row, so the
/// request-level RED path sees a success and records nothing. Without this call the backend fault
/// reached the client as an XML row and left the operator NO request-id-linked diagnostic — no
/// cause chain, no `may_still_commit`, no typed class — for a fault that may have destroyed data
/// (PR #612 review).
pub(crate) fn record_gateway_error(
    request_id: RequestId,
    err: &BoxError,
    status: StatusCode,
    code: &str,
    key: Option<&str>,
) {
    if status.is_server_error() {
        // `may_still_commit` is a FIELD, not prose in the message: it is the one bit an operator
        // filters on. `true` means the batch may land AFTER this response, so a re-read that sees
        // nothing proves nothing — the single hardest state to reason about, and the reason the
        // client's generic 500 is not the whole story (#515).
        let may_still_commit = err
            .downcast_ref::<wyrd_traits::CommitUnknownResult>()
            .map(|u| u.may_still_commit);
        tracing::error!(
            target: "wyrd.gateway.s3.error",
            request_id = %request_id,
            s3_code = code,
            http_status = status.as_u16(),
            may_still_commit,
            object_key = key,
            error = %err,
            cause_chain = %CauseChain(err.as_ref()),
            "the gateway failed the request",
        );
    } else {
        tracing::warn!(
            target: "wyrd.gateway.s3.error",
            request_id = %request_id,
            s3_code = code,
            http_status = status.as_u16(),
            object_key = key,
            error = %err,
            cause_chain = %CauseChain(err.as_ref()),
            "the gateway refused the request",
        );
    }
}

pub(crate) fn gateway_error_response(request_id: RequestId, err: &BoxError) -> Response {
    let (status, code, message) = classify(err);

    // **The level follows the status, because the error plane is an alerting surface.**
    // A 4xx is the CLIENT being wrong — a bad payload hash, malformed `aws-chunked` framing,
    // a bad chunk signature, a concurrent writer losing a CAS (409, which a correct client
    // simply retries). Those are routine, they are the caller's fault, and firing them at
    // `error` means a wall of ordinary bad uploads drowns the plane an operator watches for
    // the gateway actually failing. It would also contradict this crate's own precedent: the
    // rejected-signature 403 is deliberately a `warn`, "the gateway is behaving correctly;
    // the caller is not". A 5xx is us. (Codex review of #533.)
    //
    // Both arms carry the identical fields — including `request_id` on the EVENT, not merely
    // inherited from the `s3.request` span: that span is an `info_span!`, so under an
    // error-only filter (`--log-level error`) it is never enabled and `with_current_span(true)`
    // has no fields to attach. This line, the one an operator reaches for at 3am, would be the
    // ONE that lost the `x-amz-request-id` the client is holding.
    record_gateway_error(request_id, err, status, code, None);
    let mut response = error_response(request_id, status, code, &message);
    // **Carry the typed failure class out to the request plane.** The class is derived HERE,
    // where the backend's error still exists, by the seam's own classifier (#577's
    // `wyrd_traits::classify`, which walks the `source()` chain so a wrapped fault is still
    // named) — and it is stamped on the response rather than re-derived from the status code
    // at the completion point. Re-deriving would be a second, divergent classifier: the S3
    // status mapping above deliberately answers `500 InternalError` for BOTH a transient
    // fault and a may-have-landed commit, so the wire status simply does not carry the
    // distinction the counter is supposed to report.
    response
        .extensions_mut()
        .insert(wyrd_traits::classify(err.as_ref()));
    response
}

/// The error → (status, S3 code, client message) mapping, split out so the *classification*
/// is one expression and [`gateway_error_response`] can record it before answering.
///
/// **The undetermined-commit class is recognised here, and deliberately NOT given a bespoke S3
/// code.** The gap this doc used to describe — "the typed errors live inside `metadata-fdb`, and
/// this crate must not name a concrete backend" — is closed: `wyrd_traits::CommitUnknownResult`
/// is now a seam type (#515), and `cmd_s3` resolves a real metadata backend by configuration
/// (#454), so a *"the write may or may not have landed"* really can arrive here.
///
/// It stays `500 InternalError` on the wire, and that is a decision rather than an oversight:
///
/// * **S3 has no code for "unknown".** AWS answers exactly this situation with `InternalError`,
///   and SDK retry policies are written against the standard codes. A bespoke code would be read
///   by a stock SDK as *non*-retryable, which is strictly worse than the truth.
/// * **The distinction does not change what a correct client does.** An S3 `PUT` (same key, same
///   bytes) and a `DELETE` are idempotent, so the safe action after either a clean transient
///   failure or a may-have-landed commit is the same: retry.
/// * **The party that needs the distinction is the OPERATOR**, and it is served — the error
///   record carries `may_still_commit` as a structured field, plus the whole cause chain, so
///   `may_still_commit=true` selects exactly the commits a re-read cannot settle.
///
/// Giving the client a distinct status/code is a product decision about the S3 contract, not a
/// classification bug, and it is not one to make silently inside a logging change.
pub(crate) fn classify(err: &BoxError) -> (StatusCode, &'static str, String) {
    if err
        .downcast_ref::<wyrd_traits::CommitUnknownResult>()
        .is_some()
    {
        // Recognised explicitly rather than falling through the `_` arm below — the class is now
        // nameable at the seam, and an error that reaches the client as a generic 500 should at
        // least have been *seen* by the classifier.
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            // The client-facing message stays free of internal detail, as every other arm does:
            // detail to the log, request id to the client.
            "the gateway could not complete the request".to_string(),
        );
    }
    if let Some(streaming) = err.downcast_ref::<streaming::StreamingError>() {
        return match streaming {
            streaming::StreamingError::ChunkSignature => (
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                "an aws-chunked chunk signature does not verify".to_string(),
            ),
            streaming::StreamingError::Framing(what) => (
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                format!("malformed aws-chunked streaming body: {what}"),
            ),
            // A declared `x-amz-checksum-*` streaming trailer that does not match the
            // bytes actually streamed (issue #505) — a content-integrity failure, S3's own
            // code for a checksum mismatch (distinct from `SignatureDoesNotMatch`: the
            // unsigned `-TRAILER` variant has no signature to fail, only a checksum to
            // mismatch). The object is never committed (`streaming::decode` aborts the
            // write on this `Err` before `put_object_streaming` ever sees a commit).
            streaming::StreamingError::ChecksumMismatch => (
                StatusCode::BAD_REQUEST,
                "BadDigest",
                "the declared x-amz-checksum-* trailer does not match the streamed body"
                    .to_string(),
            ),
        };
    }
    // A request body that failed on its transport (#1194, #1191, `multipart_body`): the client's
    // fault, never the gateway's. Checked before `IncompleteBody`, which is how the `aws-chunked`
    // decoder hands such a failure on, so a quiet client is answered `RequestTimeout` in every
    // payload mode. Nothing was committed or replaced: the route stopped on the body's error.
    if let Some(body) = request_body_error(err) {
        return match body {
            RequestBodyError::Stalled { .. } => (
                StatusCode::BAD_REQUEST,
                "RequestTimeout",
                "your socket connection to the server was not read from or written to within \
                 the timeout period"
                    .to_string(),
            ),
            RequestBodyError::Torn(_) => (
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                "the request body did not arrive whole".to_string(),
            ),
        };
    }
    // The transport carrying an `aws-chunked` body ended or failed before the body its
    // `Content-Length` declares had arrived (#1192): a client fault, answered as a body that
    // does not match its declared length is below. Never published. The transport's own error
    // is this one's source, so the log's cause chain still names it.
    if err.downcast_ref::<streaming::IncompleteBody>().is_some() {
        return (
            StatusCode::BAD_REQUEST,
            "IncompleteBody",
            "the request body did not arrive whole".to_string(),
        );
    }
    // The first piece of a GET body did not arrive within its budget (#464): nothing was sent and
    // nothing says the object is lost, so the same retryable answer as a chunk that cannot be
    // rebuilt right now.
    if err
        .downcast_ref::<crate::object::FirstPieceTimedOut>()
        .is_some()
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "the object's data is not readable right now; try again later".to_string(),
        );
    }
    match err.downcast_ref::<GatewayError>() {
        Some(GatewayError::Conflict) => (
            StatusCode::CONFLICT,
            "OperationAborted",
            "a concurrent writer won the commit".to_string(),
        ),
        // An object verb on a key whose bucket has no record (ADR-0046 decision 4, #1223): S3's
        // own answer for a missing bucket, never `NoSuchKey`. Nothing was read, written or
        // removed.
        Some(GatewayError::NoSuchContainer) => (
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "the specified bucket does not exist".to_string(),
        ),
        Some(GatewayError::PayloadMismatch) => (
            StatusCode::BAD_REQUEST,
            "XAmzContentSHA256Mismatch",
            "the delivered body does not match the signed x-amz-content-sha256".to_string(),
        ),
        // A single PUT past the flat-map ceiling (#671), refused from its declared length
        // before any body byte was read. The message names the limit; it does not point the
        // client at multipart, which this gateway still answers `501`.
        Some(GatewayError::EntityTooLarge { limit, .. }) => (
            StatusCode::BAD_REQUEST,
            "EntityTooLarge",
            format!("the object exceeds this gateway's {limit}-byte limit for a single PUT"),
        ),
        // A body that delivered more or fewer bytes than it declared (#671); never published.
        Some(GatewayError::LengthMismatch { .. }) => (
            StatusCode::BAD_REQUEST,
            "IncompleteBody",
            "the request body does not match its declared length".to_string(),
        ),
        // An UploadPart into an upload stamped under another clock than the gateway's (#1194):
        // refused before anything was written, and alarmed by the gateway. Proposal 0016 answers
        // it `503` (`0016:1974-1976`). The message names neither clock: they are the operator's
        // diagnosis, raised on the gateway's own alarm, not the client's business.
        Some(GatewayError::ForeignClock { .. }) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "this upload is stamped under a clock this gateway does not keep, so it takes no part \
             here until an operator resolves the upload"
                .to_string(),
        ),
        // A chunk of the object has too few readable fragments to rebuild (#464), found before
        // any response byte was sent. The servers holding the rest may return, so this is S3's
        // retryable `503`, which stock SDKs retry with backoff. The message names no chunk and no
        // counts: those are the operator's, in the log.
        Some(GatewayError::ObjectUnavailable { .. }) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "the object's data is not readable right now; try again later".to_string(),
        ),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "the gateway could not complete the request".to_string(),
        ),
    }
}

/// The request body failure `err` reports, if it reports one: the body's own error
/// ([`RequestBodyError`]), or that error as the `aws-chunked` decoder hands it on, as the source
/// of a [`streaming::IncompleteBody`] (#1192). No deeper cause is read: an error that only
/// carries a body failure somewhere further down its chain (a part commit left in doubt, say) is
/// answered as itself.
fn request_body_error(err: &BoxError) -> Option<&RequestBodyError> {
    if let Some(body) = err.downcast_ref::<RequestBodyError>() {
        return Some(body);
    }
    let decoded = err.downcast_ref::<streaming::IncompleteBody>()?;
    std::error::Error::source(decoded)?.downcast_ref::<RequestBodyError>()
}
