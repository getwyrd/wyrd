// wall-clock exempt: tests stamp arbitrary wall times into log/signature
// fixtures; no test asserts on a clocked lifecycle (#619).
#![allow(clippy::disallowed_methods)]
use super::*;

use axum::body::Body;
use axum::http::StatusCode;
use wyrd_gateway_core::{
    ByteRange, ContentHash, GatewayError, ListedObject, ListingEntry, ListingPage, ListingRequest,
    ObjectMeta, ObjectRead, ObjectStream, RangeOutcome, RangeRead, ResumePoint,
};
use wyrd_traits::BoxError;

use crate::access_log::AccessLogged;
use crate::bulk_delete::MAX_DELETE_BODY_BYTES;
use crate::dates::{date_header, http_date, parse_imf_fixdate, parse_rfc850_date, shown_modified};
use crate::dispatch::MAX_KEY_BYTES;
use crate::error::{classify, error_response, gateway_error_response, xml_escape};
use crate::listing::{iso8601, render_contents};
use crate::multipart::{initiate_response, MultipartOp};
use crate::object::{
    apply_object_headers, content_type_header, empty_response, etag_header, etag_matches,
    evaluate_conditionals, not_modified_response, Conditionals, Precondition,
};
use crate::routing::{
    classify_query, foreign_subresource_on_delete, parse_part_number, percent_decode_utf8,
    split_bucket_key, QueryRoute, QueryTarget,
};

mod copy;
mod responses;
mod routing;

/// The `Server` value is `wyrd/<version>` for a version that is a valid header value,
/// and falls back to `wyrd/unknown` — still present, still well-formed — for one that
/// is not, or when the composition root never set it (#779).
#[test]
fn server_header_value_renders_the_version_and_falls_back_when_unusable() {
    assert_eq!(server_header_value("1.2.3"), "wyrd/1.2.3");
    assert_eq!(
        server_header_value("0.0.0+git.abc1234"),
        "wyrd/0.0.0+git.abc1234"
    );
    assert_eq!(server_header_value("1.2.3.dirty"), "wyrd/1.2.3.dirty");
    assert_eq!(server_header_value("bad\nversion"), "wyrd/unknown");
    assert_eq!(server_header_value("v\u{e9}rsion"), "wyrd/unknown");
    assert_eq!(server_header_value("1.2 beta"), "wyrd/unknown");
    assert_eq!(server_header_value("1/2"), "wyrd/unknown");
    assert_eq!(server_header_value(""), "wyrd/unknown");
    assert_eq!(
        server_header_value(&S3Config::new(Vec::new()).server_version),
        "wyrd/unknown"
    );
}

/// An error whose real diagnosis lives in its `source()` chain — the shape every backend
/// error arrives in. `metadata-fdb`'s `CommitUnknownResult` carries the FDB code and
/// `may_still_commit` this way; `chunkstore-grpc`'s `TransportError` keeps the gRPC
/// `Status` as its source; `ReadError::InsufficientFragments` names chunk/have/need.
#[derive(Debug)]
struct Backend(&'static str, Option<Box<Backend>>);

impl std::fmt::Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Backend {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.1
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// **The fix.** An unrecognised backend error must be RECORDED — with its whole cause
/// chain — not silently collapsed into a bare 500.
///
/// Pre-fix, `gateway_error_response`'s `_` arm returned the 500 while the `err` binding
/// sat in scope, untouched: an FDB `commit_unknown_result` (the write MAY have landed),
/// a scan-cap breach, an exhausted retry budget, a dangling dirent and an unreconstructable
/// chunk all produced the same 18-word string and nothing else, anywhere. The capture
/// buffer is EMPTY — RED.
///
/// Mutation guard: delete the `tracing::error!` and this fails; the assertions cannot pass
/// against an empty buffer.
#[test]
fn an_unrecognised_backend_error_is_recorded_with_its_whole_cause_chain() {
    let capture = Capture::default();
    let dispatch = {
        use tracing_subscriber::layer::SubscriberExt;
        tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(capture.clone()),
            ),
        )
    };

    // The FDB undetermined-commit shape: the class, its native code, and the caller's
    // remedy — every bit of it present in the error and, pre-fix, every bit discarded.
    let err: BoxError = Box::new(Backend(
        "commit outcome is undetermined; the batch may or may not have been applied",
        Some(Box::new(Backend(
            "foundationdb error 1021 (commit_unknown_result); may_still_commit=false",
            None,
        ))),
    ));

    let response = tracing::dispatcher::with_default(&dispatch, || {
        gateway_error_response(RequestIds::new().mint(), &err)
    });

    // The client contract is unchanged — the fix was never a better string for the client.
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let logged = capture.contents();
    assert!(
        logged.contains("commit outcome is undetermined"),
        "the error itself must be recorded; pre-fix the buffer is EMPTY. got: {logged}"
    );
    assert!(
        logged.contains("1021") && logged.contains("may_still_commit=false"),
        "the CAUSE CHAIN must survive — the FDB code and the caller's remedy live there, \
         and a 500 that omits them is indistinguishable from four other root causes. \
         got: {logged}"
    );
    assert!(
        logged.contains(r#""target":"wyrd.gateway.s3.error""#),
        "a collector must be able to select the gateway's error plane. got: {logged}"
    );
}

/// **The failure record keeps its join key under an ERROR-ONLY filter** (codex review of
/// #533).
///
/// The `x-amz-request-id` a client quotes is only useful if the server-side line it selects
/// actually carries it. The request id lives on the `s3.request` span — but that is an
/// `info_span!`, and a production server run with `--log-level error` (or `RUST_LOG=error`)
/// never *enables* it, so `with_current_span(true)` has no fields to attach. Relying on the
/// span alone meant the 500 — the one line an operator is grepping for — was exactly the
/// line that lost the join key, and only under the filter a production deployment is most
/// likely to be running.
///
/// The subscriber here is the production one in miniature: an `EnvFilter` at `error`, plus a
/// JSON `fmt` layer with `with_current_span(true)` — the same construction as
/// `crates/server/src/logging.rs`. The event is emitted INSIDE an `info_span!` carrying the
/// id, so a span-only implementation would look correct at `info` and go blank here.
///
/// Mutation guard: drop `request_id = %request_id` from the `tracing::error!` and this
/// fails, while the `info`-level test above keeps passing — which is precisely the trap.
#[test]
fn the_failure_record_carries_the_request_id_even_when_info_spans_are_filtered_out() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::{fmt as tsfmt, EnvFilter, Layer};

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tsfmt::layer()
                .json()
                .with_writer(capture.clone())
                .with_current_span(true)
                .with_span_list(false)
                .with_filter(EnvFilter::new("error")),
        ),
    );

    let request_id = RequestIds::new().mint();
    let err: BoxError = Box::new(Backend("the backend fell over", None));

    tracing::dispatcher::with_default(&dispatch, || {
        // The real shape: the handler mints the id, opens the request span, and the error
        // is recorded from inside it. Under this filter the span is never enabled.
        let span = tracing::info_span!("s3.request", request_id = %request_id);
        let _guard = span.enter();
        gateway_error_response(request_id, &err);
    });

    let logged = capture.contents();
    assert!(
        !logged.is_empty(),
        "the error event must survive an error-only filter — it is `tracing::error!`",
    );
    assert!(
        logged.contains(&request_id.to_string()),
        "the failure record must carry the request id the CLIENT was handed, even with the \
         `info` span filtered out — otherwise the 500 has no join key under exactly the \
         log level a production gateway runs at. got: {logged}",
    );
}

/// **The ACCESS line keeps its join key under a target-scoped filter** (codex review of
/// #533).
///
/// `RUST_LOG=wyrd.gateway.s3.access=info` is the natural way to keep the access plane while
/// quietening everything else — and it enables *this event* without enabling the
/// `s3.request` span, whose target is the module path, not the event's. Inheriting the id
/// from the span alone meant the access line — the one record that proves a request even
/// REACHED the gateway, the first question of any field post-mortem — lost the join key
/// under exactly the directive an operator would reach for.
///
/// Driven through the REAL router with `oneshot`, not by re-emitting the event here: a test
/// that logged its own line would only prove the test can log. The request is unsigned, so
/// it is refused with a 403 — which is fine and is the point: the access line is emitted for
/// every request that arrives, whatever the verdict.
///
/// Mutation guard: drop `request_id = %request_id` from the access event and this fails.
#[tokio::test]
async fn the_access_line_carries_the_request_id_under_a_target_scoped_filter() {
    use tower::ServiceExt;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::{fmt as tsfmt, EnvFilter, Layer};

    struct NoGateway;
    // Object-focused double: the default `list_container` (`Ok(None)`) is exactly the
    // no-container answer these tests need, and the multipart defaults answer "not
    // implemented".
    impl ContainerGateway for NoGateway {}
    impl MultipartGateway for NoGateway {}
    impl ObjectGateway for NoGateway {
        async fn put_object_streaming<S>(
            &self,
            _key: &str,
            _source: S,
            _declared_len: u64,
            _expected: ContentHash,
            _content_type: Option<String>,
        ) -> wyrd_traits::Result<String>
        where
            S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>>
                + Send
                + Unpin
                + 'static,
        {
            Ok(String::new())
        }

        async fn get_object_streaming(
            self: Arc<Self>,
            _key: &str,
        ) -> wyrd_traits::Result<Option<ObjectRead>> {
            Ok(None)
        }

        async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
            Ok(None)
        }

        async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
            Ok(false)
        }
    }

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tsfmt::layer()
                .json()
                .with_writer(capture.clone())
                .with_current_span(true)
                .with_span_list(false)
                // The directive in question: the access plane ON, everything else — the
                // `s3.request` span included — OFF.
                .with_filter(EnvFilter::new("wyrd.gateway.s3.access=info")),
        ),
    );

    let router = S3Gateway::new(
        Arc::new(NoGateway),
        S3Config::new(vec![Credentials {
            access_key_id: "AKIA".into(),
            secret_access_key: "secret".into(),
        }]),
    )
    .router();

    // A thread-scoped default, not `with_default`: the request is `await`ed, and a
    // sync-scoped dispatcher would not be installed across the await points. `#[tokio::test]`
    // runs a current-thread runtime, so the whole future stays on this thread.
    let _guard = tracing::dispatcher::set_default(&dispatch);
    let response = router
        .oneshot(
            axum::http::Request::builder()
                .method("GET")
                .uri("/bucket/key")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("the router answers");

    // Unsigned ⇒ refused. Immaterial to the property: the access line is emitted for every
    // request that arrives, and it is the *arrival* this line exists to record.
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // Read the id off the head BEFORE draining — the drain consumes the response.
    let served_id = response
        .headers()
        .get(request_id::HEADER)
        .expect("every response carries the id")
        .to_str()
        .expect("ascii")
        .to_string();

    // Drain the body, as a real client does: the row is written when the TRANSFER ends, not
    // when the head is built (#529), so nothing is logged until the body is consumed.
    let _ = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("drain the body");

    let logged = capture.contents();
    assert!(
        logged.contains(r#""target":"wyrd.gateway.s3.access""#),
        "the access line must be emitted under its own target directive. got: {logged}",
    );
    assert!(
        logged.contains(&served_id),
        "the access line must carry the SAME id the client was handed in \
         `x-amz-request-id` — with the `s3.request` span filtered out, inheriting it from \
         the span records nothing, and the one line proving the request arrived has no join \
         key. got: {logged}",
    );
}

/// **A 4xx is the caller's fault and must not page the error plane** (codex review of
/// #533).
///
/// `wyrd.gateway.s3.error` is an alerting surface. A payload-hash mismatch, a bad chunk
/// signature, malformed framing, or a `Conflict` (409 — a concurrent writer won, which a
/// correct client just retries) are all *routine* and all the caller's doing. Firing them
/// at `error` buries the gateway's own failures under a wall of ordinary bad uploads, and
/// contradicts this crate's own precedent, where the rejected-signature 403 is deliberately
/// a `warn`.
///
/// The subscriber filters at `error`, so a `warn` is dropped: an empty buffer IS the
/// assertion. The 500 case is covered by the tests above, so both directions are pinned —
/// without that pairing, "log nothing at all" would pass this one.
#[test]
fn a_client_error_is_not_recorded_on_the_error_plane() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::{fmt as tsfmt, EnvFilter, Layer};

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tsfmt::layer()
                .json()
                .with_writer(capture.clone())
                .with_filter(EnvFilter::new("error")),
        ),
    );

    // 409: a concurrent writer won the CAS. The client retries; nothing is broken.
    let conflict: BoxError = Box::new(GatewayError::Conflict);
    let response = tracing::dispatcher::with_default(&dispatch, || {
        gateway_error_response(RequestIds::new().mint(), &conflict)
    });

    // The client contract is untouched — only the log LEVEL moved.
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(
        capture.contents().is_empty(),
        "a 4xx must not reach the error plane at `error` level — it is the caller being \
         wrong, not the gateway failing, and it would drown the signal an operator alerts \
         on. got: {}",
        capture.contents(),
    );
}

/// …and it is still RECORDED, at `warn`, with its request id — refused, not silently
/// dropped. (The pair to the test above: together they pin "warn, not error", where either
/// alone would also pass for "not logged at all".)
#[test]
fn a_client_error_is_still_recorded_at_warn_with_its_request_id() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::{fmt as tsfmt, EnvFilter, Layer};

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tsfmt::layer()
                .json()
                .with_writer(capture.clone())
                .with_filter(EnvFilter::new("warn")),
        ),
    );

    let request_id = RequestIds::new().mint();
    let conflict: BoxError = Box::new(GatewayError::Conflict);
    tracing::dispatcher::with_default(&dispatch, || gateway_error_response(request_id, &conflict));

    let logged = capture.contents();
    assert!(
        logged.contains(&request_id.to_string()),
        "a refused request must still carry its request id — the client was handed one and \
         will quote it. got: {logged}",
    );
    assert!(
        logged.contains(r#""level":"WARN""#),
        "a 4xx is a `warn`: the gateway is behaving correctly; the caller is not. \
         got: {logged}",
    );
}

/// **An undetermined commit is RECOGNISED, and the operator can filter on it** (codex
/// cross-vendor review).
///
/// `wyrd_traits::CommitUnknownResult` — *the write may or may not have landed* — used to fall
/// through the classifier's `_` arm into a generic 500, indistinguishable from a dangling
/// dirent or a dead D-server. It is now nameable at the seam (#515) and the S3 gateway
/// resolves a real metadata backend (#454), so it genuinely arrives here.
///
/// The wire contract is deliberately unchanged (`500 InternalError` — S3 has no code for
/// "unknown", and a bespoke one reads as non-retryable to a stock SDK). What changes is that
/// the class is *seen*: `may_still_commit` is a structured field on the error record, so
/// `may_still_commit=true` selects exactly the commits a re-read cannot settle — the hardest
/// state in the system to reason about, and the one an operator most needs to find.
#[test]
fn an_undetermined_commit_is_recorded_with_its_may_still_commit_flag() {
    use tracing_subscriber::layer::SubscriberExt;

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(capture.clone()),
        ),
    );

    let err: BoxError = Box::new(wyrd_traits::CommitUnknownResult {
        backend: "foundationdb",
        code: Some(1031),
        detail: "FoundationDB error 1031".to_string(),
        may_still_commit: true,
    });

    let response = tracing::dispatcher::with_default(&dispatch, || {
        gateway_error_response(RequestIds::new().mint(), &err)
    });

    // The wire contract is unchanged — a stock SDK still sees a retryable 500.
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let logged = capture.contents();
    assert!(
        logged.contains(r#""may_still_commit":true"#),
        "the operator must be able to select the commits a re-read CANNOT settle — that is \
         the whole distinction the client's generic 500 cannot carry: {logged}",
    );
    assert!(
        logged.contains("1031"),
        "…and the cause chain must still name the backend's own code: {logged}",
    );
}

/// The recognised classes keep their S3 contract exactly — this change adds a record, it
/// does not renegotiate any status code.
#[test]
fn the_recognised_error_classes_keep_their_s3_codes() {
    let conflict: BoxError = Box::new(GatewayError::Conflict);
    assert_eq!(classify(&conflict).0, StatusCode::CONFLICT);
    assert_eq!(classify(&conflict).1, "OperationAborted");

    // An object verb in a bucket with no record (ADR-0046 decision 4, #1223) is S3's missing
    // bucket, never a missing key and never the `500` an unrecognised error falls through to.
    let no_bucket: BoxError = Box::new(GatewayError::NoSuchContainer);
    assert_eq!(
        (classify(&no_bucket).0, classify(&no_bucket).1),
        (StatusCode::NOT_FOUND, "NoSuchBucket")
    );

    let mismatch: BoxError = Box::new(GatewayError::PayloadMismatch);
    assert_eq!(classify(&mismatch).0, StatusCode::BAD_REQUEST);
    assert_eq!(classify(&mismatch).1, "XAmzContentSHA256Mismatch");

    let sig: BoxError = Box::new(streaming::StreamingError::ChunkSignature);
    assert_eq!(classify(&sig).0, StatusCode::FORBIDDEN);
    assert_eq!(classify(&sig).1, "SignatureDoesNotMatch");
}

/// Buffering a body tells a client that has gone quiet from a torn body and from one past the cap
/// (#1191): each route answers the last two as its operation does, and the first `400
/// RequestTimeout`, after 30 s and no later. The clock here is virtual, so the bound every route
/// is handed is held to its value to the millisecond, as no test over a socket can.
#[tokio::test(start_paused = true)]
async fn a_buffered_body_tells_a_quiet_client_from_a_torn_or_oversize_body() {
    use futures_util::stream;
    use futures_util::StreamExt;

    use crate::bulk_delete::{buffer_capped, BufferError};
    use crate::multipart_body::{RequestBody, REQUEST_BODY_IDLE};

    let body = |then: Vec<wyrd_traits::Result<bytes::Bytes>>, ends: bool| {
        let sent = stream::iter(
            [Ok(bytes::Bytes::from_static(b"ab"))]
                .into_iter()
                .chain(then),
        );
        let raw = if ends {
            sent.boxed()
        } else {
            sent.chain(stream::pending()).boxed()
        };
        RequestBody::of(Body::from_stream(raw))
    };
    // Under a limit of its own, so that a body with no bound fails here instead of hanging.
    let started = tokio::time::Instant::now();
    let quiet = buffer_capped(body(vec![], false), 2);
    match tokio::time::timeout(REQUEST_BODY_IDLE * 2, quiet).await {
        Ok(Err(BufferError::Stalled(quiet))) => {
            assert_eq!(classify(&quiet).1, "RequestTimeout");
        }
        _ => panic!("a client that sends nothing more has gone quiet"),
    }
    // The stated bound as a literal, so that a change to the constant fails here. The timer wakes
    // on whole milliseconds, so it may be one late.
    let waited = started.elapsed();
    let bound = std::time::Duration::from_secs(30);
    assert!(
        waited >= bound && waited - bound <= std::time::Duration::from_millis(1),
        "quiet after {waited:?}, not {bound:?}"
    );
    assert!(matches!(
        buffer_capped(body(vec![Err("connection reset".into())], true), 2).await,
        Err(BufferError::Read(_))
    ));
    assert!(matches!(
        buffer_capped(body(vec![], false), 1).await,
        Err(BufferError::TooLarge)
    ));
    assert!(matches!(buffer_capped(body(vec![], true), 2).await, Ok(whole) if whole == b"ab"));
}

/// A request body's own failure (#1194, #1191) is the client's fault, whether it arrives as the
/// body's error or as the `aws-chunked` decoder hands it on: a body gone quiet answers `400
/// RequestTimeout`, a torn one `400 IncompleteBody`. An upload under another clock answers `503`.
#[tokio::test]
async fn part_body_failures_and_a_foreign_clock_keep_their_s3_codes() {
    use futures_util::StreamExt;

    use crate::multipart_body::{RequestBodyError, REQUEST_BODY_IDLE};

    let quiet = || -> BoxError {
        Box::new(RequestBodyError::Stalled {
            idle: REQUEST_BODY_IDLE,
        })
    };
    let (status, code, _) = classify(&quiet());
    assert_eq!((status, code), (StatusCode::BAD_REQUEST, "RequestTimeout"));
    let torn: BoxError = Box::new(RequestBodyError::Torn("connection reset".into()));
    let (status, code, _) = classify(&torn);
    assert_eq!((status, code), (StatusCode::BAD_REQUEST, "IncompleteBody"));

    // The decoder hands a failure of its source on as the source of its own error.
    let ctx = sigv4::StreamingContext {
        seed_signature: "0".repeat(64),
        signing_key: [0; 32],
        date_time: "20261211T000000Z".to_string(),
        scope: "20261211/us-east-1/s3/aws4_request".to_string(),
        signed: true,
        trailer: None,
        decoded_content_length: Some(1),
    };
    let mut decoded = streaming::decode(futures_util::stream::iter([Err(quiet())]), ctx);
    let handed_on = decoded
        .next()
        .await
        .expect("an item")
        .expect_err("the source's failure");
    let (status, code, _) = classify(&handed_on);
    assert_eq!((status, code), (StatusCode::BAD_REQUEST, "RequestTimeout"));

    let foreign: BoxError = Box::new(GatewayError::ForeignClock {
        upload_id: "U".to_string(),
        upload_clock: "logical".to_string(),
        gateway_clock: "wall".to_string(),
    });
    let (status, code, message) = classify(&foreign);
    assert_eq!(
        (status, code),
        (StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
    );
    assert!(
        !message.contains("logical") && !message.contains("wall"),
        "the clocks are the operator's to see, not the client's: {message}"
    );

    // A chunk with too few readable fragments (#464): retryable, and the counts stay in the log.
    let unavailable: BoxError = Box::new(GatewayError::ObjectUnavailable {
        chunk_id: 0xabc,
        have: 5,
        need: 6,
    });
    let (status, code, message) = classify(&unavailable);
    assert_eq!(
        (status, code),
        (StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
    );
    assert!(
        !message.contains("abc") && !message.contains('5') && !message.contains('6'),
        "the chunk and its fragment counts are the operator's to see: {message}"
    );
}

use std::sync::{Arc as StdArc, Mutex};

/// A `MakeWriter` that appends every line into a shared buffer, so a test can read back
/// exactly what the subscriber emitted — the only way to prove a log row EXISTS.
#[derive(Clone)]
struct Capture(StdArc<Mutex<Vec<u8>>>);

impl Default for Capture {
    /// Also installs a process-wide subscriber that records nothing (#988).
    ///
    /// `tracing` caches per callsite, for the whole process, whether anyone is interested.
    /// A test here runs beside tests with no subscriber; if one of those reaches a callsite
    /// first, the callsite can be cached as disabled and this test captures an empty log.
    /// With an interested global default, a thread without its own subscriber can no longer
    /// cache that answer. Each test's thread-scoped subscriber still takes precedence.
    fn default() -> Self {
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            tracing::subscriber::set_global_default(tracing_subscriber::registry())
                .expect("no other global subscriber in this test binary");
        });
        Self(StdArc::default())
    }
}

impl Capture {
    fn contents(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'w> tracing_subscriber::fmt::MakeWriter<'w> for Capture {
    type Writer = Self;
    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

/// A gateway that is never reached: the request under test is refused at the signature
/// check, which is the whole point — the id must be findable for a request that never got
/// near a backend.
struct NoGateway;

// Object-focused double: the default `list_container` (`Ok(None)`) is exactly the
// no-container answer these tests need, and the multipart defaults answer "not
// implemented".
impl ContainerGateway for NoGateway {}

impl MultipartGateway for NoGateway {}

impl ObjectGateway for NoGateway {
    async fn put_object_streaming<S>(
        &self,
        _key: &str,
        _source: S,
        _declared_len: u64,
        _expected: ContentHash,
        _content_type: Option<String>,
    ) -> wyrd_traits::Result<String>
    where
        S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>> + Send + Unpin + 'static,
    {
        Ok(String::new())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        _key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        Ok(None)
    }

    async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        Ok(None)
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        Ok(false)
    }
}

/// **The id the client is handed must select a server-side row** — including for a request
/// that never reaches the gateway (#529 review).
///
/// A span is not a log record. The `fmt` layer attaches a span's fields to the EVENTS under
/// it and writes no span lifecycle rows, so before the access line this crate emitted
/// *nothing at all*: an unsigned request got an `x-amz-request-id` in its 403 and that id
/// selected zero rows on the server. The id was findable only for requests that happened to
/// log something else — the opposite of the failures it exists for.
///
/// Driven through the REAL router with `oneshot`, not by re-emitting the event here: a test
/// that logged its own line would only prove the test can log. The request is unsigned, so
/// it is refused at the signature check — exactly the "common client failure" the review
/// named.
///
/// Mutation guard: delete the `tracing::info!` access line and this fails — the buffer is
/// empty.
#[tokio::test]
async fn the_id_handed_to_the_client_selects_a_server_side_row_even_when_refused() {
    use tower::ServiceExt;
    use tracing_subscriber::layer::SubscriberExt;

    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(capture.clone()),
        ),
    );

    let router = S3Gateway::new(
        Arc::new(NoGateway),
        S3Config::new(vec![crate::sigv4::Credentials {
            access_key_id: "AKIA".into(),
            secret_access_key: "secret".into(),
        }]),
    )
    .router();

    // A thread-scoped default, not `with_default`: the request is awaited, and a
    // sync-scoped dispatcher would not be installed across the await points.
    let _guard = tracing::dispatcher::set_default(&dispatch);
    let response = router
        .oneshot(
            axum::http::Request::builder()
                .method("GET")
                .uri("/bucket/key")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("the router answers");

    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "an unsigned request is refused — and that is precisely the case whose id must still \
         be findable",
    );

    let served_id = response
        .headers()
        .get(request_id::HEADER)
        .expect("every response carries the id")
        .to_str()
        .expect("ascii")
        .to_string();

    // Drain the body, as a real client does. The access row is written when the TRANSFER
    // ends, not when the head is built — a head-time row would claim `200` for a stream
    // that later truncates. Nothing is logged until the body is consumed, which is the
    // property, so the test must consume it.
    let _ = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("drain the body");

    let logged = capture.contents();
    assert!(
        !logged.is_empty(),
        "the request emitted NO server-side row — the `x-amz-request-id` handed to the \
         client selects nothing, which is the whole failure #529 exists to end",
    );
    assert!(
        logged.contains(&served_id),
        "the server-side row must carry the SAME id the client was handed ({served_id}), or \
         the join key joins to nothing. got: {logged}",
    );
    assert!(
        logged.contains(r#""target":"wyrd.gateway.s3.access""#),
        "the row must be on the access plane, so a collector can select it. got: {logged}",
    );
}

/// **The access row reports the transfer that actually happened** (#529 review).
///
/// A GET's body is a `Body::from_stream(...)` that hyper polls *after* the handler returns.
/// A row emitted at head time therefore claims `200` with a near-zero duration for a
/// transfer that may still truncate, fail, or be abandoned — a confident, wrong answer in
/// the one place a field post-mortem starts. The row is written from the body wrapper
/// instead, so it carries the observed outcome.
///
/// Driven directly against `AccessLogged` rather than through the router, because the
/// failure mode is a *mid-stream* error and no in-process gateway stub can produce one on
/// the wire. The three fates, each pinned:
///
/// * a stream that ends cleanly → `transfer="complete"` with the true byte count;
/// * a stream that errors after some bytes → `transfer="failed"` — the client got a 200 head
///   and a truncated body, and the row must NOT read "served";
/// * a body dropped before either → `transfer="aborted"`, so a client that hangs up
///   mid-download still leaves exactly one row rather than none.
#[tokio::test]
async fn the_access_row_reports_the_observed_transfer_not_the_status_line() {
    use tracing_subscriber::layer::SubscriberExt;

    async fn drive(
        chunks: Vec<Result<bytes::Bytes, axum::Error>>,
        declared: Option<u64>,
        drain: bool,
    ) -> String {
        let capture = Capture::default();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(capture.clone()),
            ),
        );
        let _guard = tracing::dispatcher::set_default(&dispatch);

        let logged = AccessLogged {
            inner: futures_util::stream::iter(chunks),
            request_id: RequestIds::new().mint(),
            started: SystemTime::now(),
            status: 200,
            bytes: 0,
            declared,
            finished: false,
            span: tracing::info_span!("s3.request"),
            // This test drives the ACCESS ROW, not the RED metrics: no sink, so the
            // metric event falls through to the ambient subscriber (#575).
            op: "get",
            class: ErrorClass::Terminal,
            // These cases drive an ordinary GET, not a partially-failed batch.
            partial_failure: false,
            metrics: None,
        };
        let body = Body::from_stream(logged);
        if drain {
            let _ = axum::body::to_bytes(body, usize::MAX).await;
        } else {
            drop(body); // the client hung up
        }
        capture.contents()
    }

    let complete = drive(vec![Ok(bytes::Bytes::from_static(b"hello"))], Some(5), true).await;
    assert!(
        complete.contains(r#""transfer":"complete""#) && complete.contains(r#""bytes":5"#),
        "a stream that ends cleanly is `complete`, with the bytes actually sent: {complete}",
    );

    let failed = drive(
        vec![
            Ok(bytes::Bytes::from_static(b"partial")),
            Err(axum::Error::new(std::io::Error::other("mid-stream fault"))),
        ],
        Some(99),
        true,
    )
    .await;
    assert!(
        failed.contains(r#""transfer":"failed""#),
        "a stream that errors mid-body must NOT be recorded as served — the client got a 200 \
         head and a truncated object, which is exactly what a head-time row would have \
         hidden: {failed}",
    );
    assert!(
        !failed.contains(r#""transfer":"complete""#),
        "and it must not ALSO claim completion — one row, one verdict: {failed}",
    );

    let aborted = drive(
        vec![Ok(bytes::Bytes::from_static(b"unread"))],
        Some(6),
        false,
    )
    .await;
    assert!(
        aborted.contains(r#""transfer":"aborted""#),
        "a body dropped before it finishes (the client hung up) must still leave ONE row — \
         without the Drop arm it would leave none: {aborted}",
    );

    // EOF is not the same as "all of it". A GET declares the object's exact `content-length`
    // so a short read is DETECTABLE — the response builder says so in as many words — and a
    // stream that ends cleanly but short truncated the object on the wire. Calling that
    // `complete` because the stream returned EOF hides the very fault this row exists for.
    // (Codex review of #532.)
    let truncated = drive(
        vec![Ok(bytes::Bytes::from_static(b"half"))],
        Some(1024),
        true,
    )
    .await;
    assert!(
        truncated.contains(r#""transfer":"truncated""#),
        "a stream that ends short of the declared content-length is a TRUNCATION, not a \
         completion — the client received a partial object: {truncated}",
    );
    assert!(
        !truncated.contains(r#""transfer":"complete""#),
        "…and it must not also claim completion — one row, one verdict: {truncated}",
    );

    // **Hyper drops a content-length body once it has written the declared bytes — it never
    // polls for EOF.** So an ORDINARY successful GET reaches the `Drop` arm, and a `Drop` that
    // says "aborted" unconditionally would mislabel every download in the fleet. The verdict
    // must come from the bytes actually sent. (Codex review of #532.)
    //
    // Simulated exactly: consume the declared 5 bytes, then drop without polling to EOF.
    let delivered_then_dropped = {
        let capture = Capture::default();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(capture.clone()),
            ),
        );
        let _guard = tracing::dispatcher::set_default(&dispatch);

        let mut logged = AccessLogged {
            inner: futures_util::stream::iter(vec![Ok(bytes::Bytes::from_static(b"hello"))]),
            request_id: RequestIds::new().mint(),
            started: SystemTime::now(),
            status: 200,
            bytes: 0,
            declared: Some(5),
            finished: false,
            span: tracing::info_span!("s3.request"),
            op: "get",
            class: ErrorClass::Terminal,
            // These cases drive an ordinary GET, not a partially-failed batch.
            partial_failure: false,
            metrics: None,
        };
        let _ = futures_util::StreamExt::next(&mut logged).await; // the 5 declared bytes
        drop(logged); // hyper stops here: no EOF poll
        capture.contents()
    };
    assert!(
        delivered_then_dropped.contains(r#""transfer":"complete""#),
        "a body that delivered every declared byte and was then dropped unpolled is a \
         SUCCESSFUL download — that is what hyper does with every content-length response, \
         and calling it `aborted` would mislabel every ordinary GET: \
         {delivered_then_dropped}",
    );
    assert!(
        !delivered_then_dropped.contains(r#""transfer":"aborted""#),
        "…and it must not read as a client that hung up: {delivered_then_dropped}",
    );
}

/// **A body-less response is `complete`, not `aborted`** (codex review of #532).
///
/// HTTP forbids a body on `204`/`304`/`1xx`, so hyper is *required* not to poll one — it drops
/// the body instead. The first draft wrapped every response unconditionally, so the `Drop` arm
/// fired and recorded `transfer="aborted"` for every successful DELETE (which answers `204`):
/// a systematic lie about the most ordinary success there is, and one that would have read as
/// a fleet of clients hanging up mid-download.
///
/// Driven against `finish_response` — the production function `handle` calls — with the body
/// left UNDRAINED, because that is exactly what hyper does with a `204` and what made the bug
/// fire. The body-carrying case is included as the control: there, an undrained body genuinely
/// IS an abandoned transfer, and must still say so.
#[tokio::test]
async fn a_bodyless_response_is_recorded_complete_not_aborted() {
    use tracing_subscriber::layer::SubscriberExt;

    async fn drive(response: Response, method: Method, drain: bool) -> String {
        let capture = Capture::default();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(capture.clone()),
            ),
        );
        let _guard = tracing::dispatcher::set_default(&dispatch);

        let span = tracing::info_span!("s3.request");
        let finished = finish_response(
            response,
            &method,
            &span,
            RequestIds::new().mint(),
            SystemTime::now(),
            // This case exercises response FINISHING, not routing: an ordinary object path
            // with no query keeps the label purely method-derived.
            op_label(&method, "/bucket/key", ""),
            ErrorClass::Terminal,
            false,
            None,
        );
        if drain {
            let _ = axum::body::to_bytes(finished.into_body(), usize::MAX).await;
        } else {
            drop(finished);
        }
        capture.contents()
    }

    // A successful DELETE: 204, no body, and hyper will never poll it.
    let logged = drive(
        empty_response(StatusCode::NO_CONTENT),
        Method::DELETE,
        false,
    )
    .await;
    assert!(
        logged.contains(r#""transfer":"complete""#),
        "a 204 carries no body and hyper never polls it — the row must say `complete`. \
         Wrapping it sent every successful DELETE to the Drop arm as `aborted`. got: {logged}",
    );
    assert!(
        !logged.contains(r#""transfer":"aborted""#),
        "…and it must NOT read as an abandoned transfer: there was no client to hang up. \
         got: {logged}",
    );

    // The control: a response that DOES carry a body, dropped without being read, is a
    // genuinely abandoned transfer and must still be recorded as one — otherwise the fix
    // above would have been "call everything complete", which reports nothing.
    let abandoned = drive(
        error_response(
            RequestIds::new().mint(),
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "unsigned",
        ),
        Method::GET,
        false,
    )
    .await;
    assert!(
        abandoned.contains(r#""transfer":"aborted""#),
        "a body that is dropped unread IS an abandoned transfer — the 204 fix must not \
         flatten every outcome to `complete`. got: {abandoned}",
    );

    // A successful PUT answers `200` with an EMPTY body, and hyper may drop a zero-length
    // body without ever polling it — straight to the `Drop` arm. With no declared length
    // there was nothing to compare the bytes sent against, so every ordinary successful PUT
    // was recorded as `aborted`: a client that hung up, except none did. `empty_response`
    // now declares `content-length: 0`, which makes the accounting exact.
    // (Codex review, cross-vendor pass.)
    let put_ok = drive(empty_response(StatusCode::OK), Method::PUT, false).await;
    assert!(
        put_ok.contains(r#""transfer":"complete""#) && !put_ok.contains(r#""transfer":"aborted""#),
        "a successful PUT (200, empty body, dropped unpolled by hyper) is a COMPLETED \
         request — recording it as an aborted transfer would mislabel every upload in the \
         fleet: {put_ok}",
    );

    // HEAD: hyper SUPPRESSES the body of any response to a HEAD and drops it unpolled, so a
    // wrapped HEAD lands in the `Drop` arm and reads as `aborted` — for an S3 client's most
    // routine probe. The response here carries a body (a 403 refusal); what makes it bodyless
    // on the wire is the METHOD, which is why the status alone was not enough.
    // (Codex review of #532.)
    let head = drive(
        error_response(
            RequestIds::new().mint(),
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "unsigned",
        ),
        Method::HEAD,
        false,
    )
    .await;
    assert!(
        head.contains(r#""transfer":"complete""#) && !head.contains(r#""transfer":"aborted""#),
        "a HEAD response is body-less on the wire whatever its status — hyper never polls it, \
         so it must be recorded `complete`, not as a client that hung up: {head}",
    );
}
