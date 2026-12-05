use std::time::SystemTime;

use axum::body::Body;
use axum::http::Method;
use axum::response::Response;
use wyrd_traits::ErrorClass;

use crate::emit_request_red;
use crate::request_id::RequestId;

/// Mint this request's id, run the dispatcher **inside a span carrying it**, and stamp the
/// id onto the response — every response, success or failure (#529).
///
/// The span is what makes the id a join key rather than a decoration: `tracing` attaches the
/// enclosing span's fields to every event emitted under it, so once the log subscriber (#527)
/// is installed, *everything* wyrd logs while serving this request — the gateway's own error
/// record, the read path's fragment faults — carries `request_id` automatically. A client
/// reporting a failure hands the operator a `jq` selector over the whole server-side trail.
/// The response body, wrapped so the **access row is written when the transfer actually ends**
/// (#529 review).
///
/// A GET's body is a `Body::from_stream(...)` that hyper polls *after* the handler returns, so an
/// access row emitted at head time claims `200` and a near-zero duration for a transfer that may
/// still truncate, error, or be abandoned by the client. That is worse than no row: it is a
/// confident, wrong answer, in the one place a field post-mortem starts.
///
/// So the row is written exactly once, from whichever of these happens first:
///
/// * the stream ends cleanly (`Ready(None)`) — `transfer = "complete"`;
/// * the stream yields an error — `transfer = "failed"`, and the object was truncated on the wire;
/// * the body is dropped before either (the client hung up, or hyper abandoned it) —
///   `transfer = "aborted"`. Without the `Drop` arm a disconnected client would leave NO row at
///   all, which is the same hole this whole change closes.
///
/// A non-streaming response (every error path, and PUT/DELETE) has a one-shot body, so it takes
/// the same path and its row is written the moment that single frame is consumed — same shape,
/// no special case.
/// Marks a response whose STATUS LINE is a success but which nevertheless carries backend
/// failures — today exactly one shape: a bulk `DeleteObjects` answering the protocol-required
/// `200` with per-key `<Error>` rows.
///
/// [`record_access`] derives `errored` from the status line and the stream outcome, so without
/// this marker a batch in which the backend failed to delete keys counted as a healthy request:
/// `s3_request_errors` stayed flat and a partially failed *destructive* batch was indistinguishable
/// from a clean one on the error dashboard (PR #612 review). It rides in the response extensions
/// beside the [`ErrorClass`] the same handler stamps, so the counter is keyed by the seam's own
/// typed class rather than the `Terminal` default.
#[derive(Clone, Copy)]
pub(crate) struct PartialFailure;

/// The single class a batch reports when several keys failed with DIFFERENT classes. One request
/// raises exactly one RED sample, so it must name one class — and it names the one carrying the
/// strongest operator obligation, so a batch mixing a routine transient fault with an
/// indeterminate commit is never filed under the routine one.
pub(crate) fn worst_class(a: ErrorClass, b: ErrorClass) -> ErrorClass {
    fn rank(class: ErrorClass) -> u8 {
        match class {
            // "may or may not have been applied" — on a DELETE the operator cannot even tell
            // whether the data is gone. Nothing else here demands attention sooner.
            ErrorClass::Indeterminate => 3,
            // Corruption: a durable repair obligation.
            ErrorClass::Integrity => 2,
            ErrorClass::Terminal => 1,
            ErrorClass::Transient => 0,
        }
    }
    if rank(b) > rank(a) {
        b
    } else {
        a
    }
}

pub(crate) struct AccessLogged<S> {
    pub(crate) inner: S,
    pub(crate) request_id: RequestId,
    pub(crate) started: SystemTime,
    pub(crate) status: u16,
    pub(crate) bytes: u64,
    /// The `content-length` the response DECLARED, when it declared one. A GET announces the
    /// object's exact size for precisely this reason — its own code says a body truncated by a
    /// mid-stream fault "is a detectable short read, not a silent complete 200". So a stream that
    /// ends cleanly but SHORT is a truncation, and the row must say so rather than call it
    /// complete just because the stream returned EOF. (Codex review of #532.)
    pub(crate) declared: Option<u64>,
    pub(crate) finished: bool,
    pub(crate) span: tracing::Span,
    /// The request plane's op label and failure class, carried to the completion point so
    /// the RED sample is raised from the same place — and at the same moment — as the
    /// access row (see [`record_access`]).
    pub(crate) op: &'static str,
    pub(crate) class: ErrorClass,
    /// Whether the head carried a [`PartialFailure`] marker — a success status hiding backend
    /// faults. Carried to the completion point exactly like `class`, so the RED sample raised
    /// there counts the request as errored.
    pub(crate) partial_failure: bool,
    pub(crate) metrics: Option<tracing::Dispatch>,
}

/// Write ONE access row **and raise this request's RED sample** — the single place both are
/// emitted, so the body-carrying and body-less paths cannot drift in what they record, and the
/// log row and the metric can never disagree about how an op ended.
///
/// `request_id` is a field of the EVENT, not merely inherited from `span`: a target-scoped
/// directive (`RUST_LOG=wyrd.gateway.s3.access=info` — the natural way to keep the access plane
/// and quieten the rest) enables this event without enabling the span, whose target is the module
/// path, so inheriting alone would lose the join key under exactly that directive.
///
/// **The RED sample rides here, and that placement is the whole point.** This function is called
/// when the transfer actually ENDS, not when the head is built (`finish_response`) — a GET's body
/// is polled after the handler returns, so a latency measured at head time would report a
/// near-zero duration for a transfer that may still run for seconds, truncate, or fail. The
/// access row already made that argument for `duration_ms`; the histogram is the same number, so
/// it belongs at the same point. It is also why a caller reading the metric back must first drain
/// the response body.
#[allow(clippy::too_many_arguments)]
fn record_access(
    span: &tracing::Span,
    request_id: RequestId,
    started: SystemTime,
    status: u16,
    bytes: u64,
    outcome: &'static str,
    op: &'static str,
    class: ErrorClass,
    partial_failure: bool,
    metrics: Option<&tracing::Dispatch>,
) {
    let duration_ms = started.elapsed().map(|d| d.as_millis()).unwrap_or(0);
    span.in_scope(|| {
        tracing::info!(
            target: "wyrd.gateway.s3.access",
            request_id = %request_id,
            http_status = status,
            bytes,
            duration_ms,
            transfer = outcome,
            "request served",
        );
    });
    // What counts as an ERROR for RED is the request's *observed* fate, not just its status
    // line. A 4xx/5xx is a failed request. So is a `200` head whose body then errored
    // (`failed`) or ended short of its declared length (`truncated`): the client did not get
    // the object, and counting it a success would be the "confident, wrong answer" this
    // module's own body-wrapping exists to prevent. `aborted` is NOT an error — that is a
    // client that hung up, which is not the gateway failing.
    //
    // `partial_failure` is the third way a request can have failed while LOOKING fine: a bulk
    // `DeleteObjects` must answer `200` with per-key `<Error>` rows even when the backend failed
    // to delete them (S3 says so), so neither the status nor the stream outcome can reveal it.
    // Counting that batch a success is exactly the "confident, wrong answer" this derivation
    // already refuses for a truncated body — and here the request is destructive.
    let errored = status >= 400 || matches!(outcome, "failed" | "truncated") || partial_failure;
    emit_request_red(metrics, op, class, duration_ms as u64, errored);
}

impl<S> AccessLogged<S> {
    /// Write the row, exactly once, with the class the **head** carried.
    ///
    /// Correct for every path whose failure was already decided when the head was built: the
    /// error response's own body cannot itself fail, so the verdict stamped on it by
    /// [`gateway_error_response`](crate::error::gateway_error_response) is still the most specific statement about the request when
    /// that one-shot frame is consumed. The one path this is *not* true for takes
    /// [`record_classified`](Self::record_classified) instead.
    fn record(&mut self, outcome: &'static str) {
        let class = self.class;
        self.record_classified(outcome, class);
    }

    /// Write the row, exactly once, with `class` **in place of** the head-time verdict — for
    /// the one path whose failure is not knowable until mid-body (see the `Err` arm of
    /// [`poll_next`](futures_util::Stream::poll_next)).
    fn record_classified(&mut self, outcome: &'static str, class: ErrorClass) {
        if self.finished {
            return;
        }
        self.finished = true;
        record_access(
            &self.span,
            self.request_id,
            self.started,
            self.status,
            self.bytes,
            outcome,
            self.op,
            class,
            self.partial_failure,
            self.metrics.as_ref(),
        );
    }
}

impl<S> futures_util::Stream for AccessLogged<S>
where
    S: futures_util::Stream<Item = Result<bytes::Bytes, axum::Error>> + Unpin,
{
    type Item = Result<bytes::Bytes, axum::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                self.bytes += chunk.len() as u64;
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(e))) => {
                // The client got a 200 head and then a truncated body. The row must say so —
                // this is precisely the case a head-time log would have reported as "served".
                //
                // **And the CLASS comes from THIS error, not from the head.** A streaming GET's
                // head is built before a single chunk has been read, so it carries no seam error
                // and `handle`'s head-time read defaults to `Terminal` (its documented fail-safe).
                // But the fault that actually ended the transfer arrives *here* — a D-server dying
                // mid-read raises a `TransientFault` inside the body stream — and reporting it
                // `terminal` would tell an operator "retrying cannot help" about the one failure
                // shape where retrying is the whole remedy. That is the precise
                // transient-vs-terminal distinction the counter exists to carry, inverted.
                //
                // So the seam's own classifier runs over the error the stream yielded (#577's
                // contract: consume the class, never re-derive it locally). It walks `source()`,
                // which is what makes this work through the `axum::Error` the body machinery wraps
                // every stream error in (`axum-core`'s `StreamBody::poll_frame` → `Error::new`,
                // whose `source()` is the original `BoxError`) — so the wrapping is transparent to
                // the verdict, exactly as it is for a fault a backend wrapped in its own error.
                let class = wyrd_traits::classify(&e);
                self.record_classified("failed", class);
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                // EOF is not the same as "all of it". A stream that ends short of the declared
                // `content-length` truncated the object on the wire — the client sees a failed
                // transfer, and a row calling it `complete` would hide exactly the fault this
                // logging exists to diagnose.
                //
                // A truncation has no error to classify — the stream simply stopped — so this
                // keeps the head-time class, which for a streaming GET is `Terminal`. That is not
                // a gap left by the `Err` arm above: `Terminal` is the same answer `classify`
                // returns for anything it cannot name, and this is precisely the unnameable case.
                let short = self.declared.is_some_and(|declared| self.bytes < declared);
                self.record(if short { "truncated" } else { "complete" });
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for AccessLogged<S> {
    fn drop(&mut self) {
        // Dropped without EOF — and that is NOT automatically an abandoned transfer.
        //
        // Hyper's HTTP/1 encoder stops polling a `content-length`-delimited body the moment the
        // declared number of bytes has been written, and then drops it: a perfectly successful GET
        // never yields `Ready(None)`. Recording `aborted` here unconditionally would therefore
        // mislabel every ordinary download — the exact opposite of what this row is for.
        // (Codex review of #532.)
        //
        // So the verdict comes from the bytes actually sent: all of what was declared ⇒ the client
        // got the whole object, whoever stopped polling first. Anything less ⇒ the transfer really
        // was abandoned (a client that hung up, or hyper tearing the connection down).
        let delivered = self.declared.is_some_and(|declared| self.bytes >= declared);
        self.record(if delivered { "complete" } else { "aborted" });
    }
}

/// Arrange for the access row to be written when the transfer actually ends, and hand back the
/// response to serve.
///
/// Two shapes, and the distinction is load-bearing:
///
/// * **A response with a body** is wrapped in [`AccessLogged`], so the row carries the *observed*
///   outcome — bytes actually sent, real duration, and whether the transfer completed, failed
///   mid-stream, or was abandoned. A GET's body is polled only after the handler returns, so a
///   row written here would claim `200` and a near-zero duration for a transfer that may still
///   truncate.
/// * **A body-less response** (`204`/`304`/`1xx` — HTTP forbids a body, so hyper is *required* not
///   to poll one and drops it instead) is complete the moment its head is written. Wrapping it
///   would send every successful DELETE, which answers `204`, straight to the `Drop` arm and
///   record it as `aborted` — a systematic lie about the most ordinary success there is, and one
///   that would read as a fleet of clients hanging up mid-download. (Codex review of #532.)
#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_response(
    response: Response,
    method: &Method,
    span: &tracing::Span,
    request_id: RequestId,
    started: SystemTime,
    op: &'static str,
    class: ErrorClass,
    partial_failure: bool,
    metrics: Option<tracing::Dispatch>,
) -> Response {
    let status = response.status();
    // Hyper never polls the body of a `204`/`304`/`1xx` (HTTP forbids one), and it SUPPRESSES the
    // body of any response to a `HEAD` — in both cases it drops the body instead. Wrapping those
    // would send them straight to the `Drop` arm as `aborted`: every successful DELETE, and every
    // HEAD probe (an S3 client's most routine call), recorded as a client that hung up.
    let bodyless =
        matches!(status.as_u16(), 204 | 304) || status.is_informational() || method == Method::HEAD;
    if bodyless {
        record_access(
            span,
            request_id,
            started,
            status.as_u16(),
            0,
            "complete",
            op,
            class,
            partial_failure,
            metrics.as_ref(),
        );
        return response;
    }
    let declared = response
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    response.map(|body| {
        Body::from_stream(AccessLogged {
            inner: body.into_data_stream(),
            request_id,
            started,
            status: status.as_u16(),
            bytes: 0,
            declared,
            finished: false,
            span: span.clone(),
            op,
            class,
            partial_failure,
            metrics,
        })
    })
}
