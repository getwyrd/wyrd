//! The gateway's **S3-compatible HTTP wire surface** — the "Stateless S3 front door"
//! that embeds the client library (m4-first-deployment-blueprint:59, §5 building-block
//! `05-building-block-view.md:132`, §7.5 `07-deployment-view.md:72`). It serves
//! **bucket-scoped object PUT / GET / DELETE** over HTTP, mapping each verb onto the
//! existing in-process client path ([`Gateway::put_object_streaming`] /
//! [`Gateway::get_object_streaming`] / [`Gateway::delete_object`]) so a wire round-trip is
//! byte-identical to the in-process one (blueprint:698-699). Every request is
//! **SigV4-verified before the body is read** ([`sigv4::verify`], §14 threat model
//! `14-threat-model.md:86`): there is no anonymous access, and an unsigned request never
//! forces the gateway to allocate for a body it will reject.
//!
//! # Streaming (invariant "stream, don't buffer", 0015:789)
//! Request and response bodies **stream**: a PUT is chunked + written as it arrives and a
//! GET reads chunk-by-chunk over a bounded channel, so the whole object is never resident
//! in the gateway heap. The signed `x-amz-content-sha256` is checked against the body's
//! running hash *after* it has streamed to the store (leased, uncommitted) and *before*
//! the commit, so a tampered body is rejected without ever being published.
//!
//! A **stock modern SDK** (boto3 / aws-sdk) sends an object PUT `aws-chunked`-framed with
//! `x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD`; that body is de-framed and
//! its per-chunk signatures verified as it streams ([`streaming::decode`]), so a real SDK
//! upload round-trips byte-identical rather than being refused (issue #364 carry-forward,
//! real-SDK streaming interop). A **default-configured** stock SDK actually goes further and
//! sends the checksum-**trailer** framing (`STREAMING-UNSIGNED-PAYLOAD-TRAILER` /
//! `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`, a declared `x-amz-checksum-*` trailer after
//! the terminating zero-length chunk) — also de-framed, trailer-signature-verified (signed
//! variant) and checksum-validated ([`checksum`]) as it streams, so that default upload is
//! accepted too rather than 403-ing (issue #505).
//!
//! # Crate boundary (issue #364 carry-forward, T5-a — extracted, ratified)
//! This wire surface is its **own crate** (`wyrd-gateway-s3`, architecture §5:132's named
//! `gateway-s3`), **not** a module inside `crates/server`. The earlier "keep it in server"
//! posture was rejected (iter-6): S3 is one of several planned gateways
//! (`14-threat-model.md` external principals, the §5 building-block view), so the wire layer
//! must not calcify inside the composition root. It is generic over the **shared gateway
//! seam** [`ObjectGateway`] (in the neutral `wyrd-gateway-core` crate) that every gateway
//! front-door implements, so a second front-door reuses the seam without depending on this
//! S3 crate, and `server` wires the concretes only at its composition root (ADR-0010).
//!
//! # Layering (ADR-0010)
//! [`S3Gateway`] is generic over `G: `[`ObjectGateway`] — it names **no** concrete backend.
//! Concretes are picked only at the composition root (`wyrd-server`'s `cli::cmd_s3`).
//!
//! # Scope boundary (brief §Out-of-scope)
//! The floor is object PUT/GET/DELETE with SigV4 header auth. Multipart, `ListObjectsV2`,
//! conditional requests, presigned URLs, and a full S3 error-code conformance sweep are
//! deferred (pre-M8). Bucket + key compose onto the M0 **flat namespace** (`ROOT`) as the
//! single object key `"{bucket}/{key}"` — no directory tree is invented.
//!
//! # TLS (§7.5 "TLS; S3 SigV4", two distinct identities)
//! The public S3 TLS identity ([`TlsIdentity`]) is modelled **separately** from the
//! internal step-ca mTLS fabric (blueprint:620-623, ADR-0036 req 5) so the two are never
//! conflated. Binding a real TLS listener needs a rustls crypto provider whose license is
//! outside the `deny.toml` allowlist — a **human-only** dependency/license decision
//! (INTEGRATION.md §4), pre-declared as NEEDS-HUMAN (build-notes item 5). Until that
//! decision the listener is exercised over loopback and an operator/#367 fronts it with
//! the public-TLS terminator ([`S3Gateway::serve`] takes an already-bound listener).

#![forbid(unsafe_code)]

pub mod checksum;
pub mod crypto;
pub mod request_id;
pub mod sigv4;
pub mod streaming;

mod access_log;
mod bucket;
mod bulk_delete;
mod copy;
mod dates;
mod dispatch;
mod error;
mod listing;
mod multipart;
mod multipart_body;
mod multipart_complete;
mod multipart_copy;
mod multipart_listing;
mod object;
mod routing;
mod write_condition;

use std::sync::Arc;
use std::time::SystemTime;

use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Method};
use axum::response::Response;
use axum::Router;
use futures_util::future::BoxFuture;
use tracing::Instrument;
use wyrd_gateway_core::{ContainerGateway, MultipartGateway, ObjectGateway};
use wyrd_traits::{BoxError, ErrorClass};

use crate::access_log::{finish_response, PartialFailure};
use crate::dispatch::dispatch;
use crate::request_id::RequestIds;
use crate::routing::{bucket_scoped_path, is_delete_subresource, DecodedQuery};
use crate::sigv4::Credentials;

/// The public S3 TLS identity — deliberately a **distinct** type from any internal
/// service-to-service mTLS material (blueprint:620-623, ADR-0036 req 5). Carried in
/// [`S3Config`] as the seam a deployed host / the first-deployment gate (#367) binds to a
/// real public certificate once the rustls provider dependency is greenlit (NEEDS-HUMAN).
#[derive(Debug, Clone)]
pub struct TlsIdentity {
    /// Path to the PEM-encoded public S3 server certificate chain.
    pub cert_pem: std::path::PathBuf,
    /// Path to the PEM-encoded private key for [`cert_pem`](TlsIdentity::cert_pem).
    pub key_pem: std::path::PathBuf,
}

/// Configuration for the S3 wire surface: the accepted credentials, the SigV4 signing
/// scope (`region`/`service`), and the optional public-TLS identity.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// The credential set the gateway will accept (a single static credential at M4).
    pub credentials: Vec<Credentials>,
    /// The SigV4 region the credential scope must name (e.g. `us-east-1`).
    pub region: String,
    /// The SigV4 service the credential scope must name (`s3`).
    pub service: String,
    /// The public S3 TLS identity, separate from internal mTLS (bound by #367).
    pub tls: Option<TlsIdentity>,
    /// The build identity this front door advertises on every response it produces, as
    /// `Server: wyrd/<server_version>` (#779). The composition root sets it to the
    /// identity baked into the binary (`wyrd_server::version::BUILD_IDENTITY`); this crate
    /// owns the header and its `wyrd/` shape, never the version. A caller that leaves it at
    /// the [`S3Config::new`] default advertises [`UNKNOWN_SERVER_VERSION`], so the header
    /// is still well-formed and makes no claim about a build it was not told.
    pub server_version: String,
    /// Whether the deployment has declared that a custodian runs the multipart reaper over the
    /// store this front door serves (#668). The reaper is the only exit for an abandoned upload,
    /// so a deployment without one is misconfigured (proposal 0016, the reaper requirement):
    /// until this is `true`, every multipart verb the front door serves is refused `503
    /// ServiceUnavailable` naming [`MULTIPART_REAPER_ENV`], before any [`MultipartGateway`]
    /// call. The composition root reads the declaration from that variable (ADR-0010);
    /// [`S3Config::new`] leaves it `false`, so a front door given no declaration refuses.
    pub multipart_reaper_deployed: bool,
}

/// The `server_version` an [`S3Config`] carries until the composition root supplies the
/// real build identity: an honest "not told", never a fabricated version.
pub const UNKNOWN_SERVER_VERSION: &str = "unknown";

/// The environment variable a deployment declares its multipart reaper through (#668): `true`
/// once a custodian runs the reaper over the store, `false` or absent until then. The
/// composition root reads it into [`S3Config::multipart_reaper_deployed`]; this crate only names
/// it, in the refusal an undeclared front door answers, so the operator reading that refusal
/// learns the one setting that ends it.
pub const MULTIPART_REAPER_ENV: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// **The restore gate** (#670): what the front door asks of the store it serves before any
/// multipart verb, at the reaper gate's point (#668): whether a post-restore pass has begun there
/// and not completed. A metadata restore brings back uploads torn down after its restore point,
/// open again while their staged bytes may already be reclaimed, and a Complete would publish
/// over those bytes (proposal 0016, D-B). The post-restore pass (`wyrd custodian
/// --reconcile-after-restore`) settles every such upload and records its progress in the store's
/// restore-fence record. While that record names a pass that has not completed, every multipart
/// verb this front door serves is refused `503 ServiceUnavailable`, before its body is read and
/// before any [`MultipartGateway`] call; object reads and writes are not gated.
///
/// It is defence in depth, never the guarantee: a restore rewinds the record too, so an image
/// taken after a pass completed reads complete until the next pass begins. What keeps a restored
/// store safe is the deployment order: the pass runs before any gateway is re-enabled. The
/// composition root implements the gate over that record and installs it
/// ([`S3Gateway::with_multipart_restore_gate`]); a front door given none gates nothing.
pub trait MultipartRestoreGate: Send + Sync + 'static {
    /// The generation of the post-restore pass the store records as begun and not completed:
    /// `Ok(None)` when it records none (no record, or its generation complete). `Err` when the
    /// record cannot be read or does not decode, which the front door answers as it answers any
    /// gateway error, so the verb is refused.
    fn unfinished_generation(&self) -> BoxFuture<'_, Result<Option<u64>, BoxError>>;
}

/// The product token of the `Server` header — the one place `wyrd/` is spelled.
const SERVER_PRODUCT: &str = "wyrd";

/// The `Server` header value for `version`: `wyrd/<version>`. RFC 9110 §10.2.4 makes the
/// value a `product`, `token ["/" token]`, so a version that is not a `token` (empty, or
/// carrying a space, a control byte, a non-ASCII byte or a delimiter) is replaced by
/// [`UNKNOWN_SERVER_VERSION`] with a warning rather than dropped or sent malformed: the
/// header stays present and inside its grammar.
fn server_header_value(version: &str) -> HeaderValue {
    let usable = if is_token(version) {
        version
    } else {
        tracing::warn!(
            target: "wyrd.gateway.s3",
            version = ?version,
            "server_version is not an RFC 9110 token; advertising `{SERVER_PRODUCT}/{UNKNOWN_SERVER_VERSION}`",
        );
        UNKNOWN_SERVER_VERSION
    };
    // Every token byte is a visible ASCII character, so this cannot fail; the fallback
    // keeps the header present even so.
    HeaderValue::from_str(&format!("{SERVER_PRODUCT}/{usable}"))
        .unwrap_or(HeaderValue::from_static(SERVER_PRODUCT))
}

/// RFC 9110 §5.6.2 `token`: one or more `tchar`.
fn is_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

impl S3Config {
    /// A config accepting exactly `credentials` in the default `s3` / `us-east-1` scope.
    pub fn new(credentials: Vec<Credentials>) -> Self {
        Self {
            credentials,
            region: "us-east-1".to_string(),
            service: "s3".to_string(),
            tls: None,
            server_version: UNKNOWN_SERVER_VERSION.to_string(),
            multipart_reaper_deployed: false,
        }
    }
}

/// The S3 HTTP front door over any [`ObjectGateway`] `G` — the concrete backend
/// composition is `G`'s business, chosen at the composition root, never named here.
pub struct S3Gateway<G> {
    gateway: Arc<G>,
    config: Arc<S3Config>,
    metrics: Option<tracing::Dispatch>,
    restore_gate: Option<Arc<dyn MultipartRestoreGate>>,
}

struct AppState<G> {
    gateway: Arc<G>,
    config: Arc<S3Config>,
    /// This process's request-id minter (#529). Shared, not per-request: the monotonic
    /// half of the id must be drawn from one counter.
    request_ids: Arc<RequestIds>,
    /// The `Server` header value stamped on every response (#779), rendered once from
    /// [`S3Config::server_version`] when the router is built rather than per request.
    server: HeaderValue,
    /// The `tracing` dispatch the **request plane's RED metrics** are emitted into
    /// (observability floor, proposal 0010 item 4) — see
    /// [`S3Gateway::with_metrics_dispatch`]. `None` ⇒ emit into the ambient subscriber,
    /// which is what a library caller and this crate's own tests get: the emission is
    /// unconditional, only the *sink* is a role's choice.
    metrics: Option<tracing::Dispatch>,
    /// The restore gate every multipart verb passes ([`MultipartRestoreGate`]); `None` gates
    /// nothing.
    restore_gate: Option<Arc<dyn MultipartRestoreGate>>,
}

// `Arc` makes the state cheap to clone regardless of the gateway type, so avoid a
// derive that would spuriously demand `G: Clone`.
impl<G> Clone for AppState<G> {
    fn clone(&self) -> Self {
        Self {
            gateway: Arc::clone(&self.gateway),
            config: Arc::clone(&self.config),
            request_ids: Arc::clone(&self.request_ids),
            server: self.server.clone(),
            // `Dispatch` is itself a cheap handle (an `Arc` inside), so cloning the state
            // per request does not clone the subscriber.
            metrics: self.metrics.clone(),
            restore_gate: self.restore_gate.clone(),
        }
    }
}

impl<G> S3Gateway<G>
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    /// Compose the front door over a gateway and its config.
    pub fn new(gateway: Arc<G>, config: S3Config) -> Self {
        Self {
            gateway,
            config: Arc::new(config),
            metrics: None,
            restore_gate: None,
        }
    }

    /// Refuse every multipart verb while `gate` reports a post-restore pass that has begun and
    /// not completed ([`MultipartRestoreGate`], #670). The composition root installs the gate
    /// over the store it serves (`wyrd_server::cli::serve_s3`); unset, nothing is gated.
    pub fn with_multipart_restore_gate(mut self, gate: Arc<dyn MultipartRestoreGate>) -> Self {
        self.restore_gate = Some(gate);
        self
    }

    /// Emit this front door's **request-plane RED metrics** into `dispatch` (observability
    /// floor, proposal 0010 §"Scope boundary" item 4): a per-op latency histogram and an
    /// error counter keyed by op **and** the typed failure class.
    ///
    /// The dispatch is the role's metrics sink — `wyrd_telemetry::DurabilityTelemetry::
    /// metrics_dispatch()`, composed at the `wyrd s3` role entry (`cli::cmd_s3`) with the
    /// export surface chosen by `ExporterConfig`. This crate takes a plain
    /// [`tracing::Dispatch`] and never names a telemetry backend: the whole OpenTelemetry /
    /// Prometheus / OTLP stack stays behind the shared seam at the composition root
    /// (ADR-0012; 0010's "no concrete telemetry backend leaks into a leaf crate").
    ///
    /// It is carried rather than scoped because `axum::serve` spawns a task per connection,
    /// which does not inherit a scoped dispatch — see `DurabilityTelemetry::metrics_dispatch`.
    /// Unset, the metrics are emitted into the ambient subscriber (today's behaviour).
    pub fn with_metrics_dispatch(mut self, dispatch: tracing::Dispatch) -> Self {
        self.metrics = Some(dispatch);
        self
    }

    /// The axum router: every method/path routes through the `handle` dispatcher, which
    /// verifies the SigV4 signature first and then dispatches by verb.
    pub fn router(self) -> Router {
        // Mint every RED series this front door can ever report, at zero, before it serves
        // anything — see [`preregister_red`].
        preregister_red(self.metrics.as_ref());
        let server = server_header_value(&self.config.server_version);
        let state = AppState {
            gateway: self.gateway,
            config: self.config,
            server,
            request_ids: Arc::new(RequestIds::new()),
            metrics: self.metrics,
            restore_gate: self.restore_gate,
        };
        Router::new().fallback(handle::<G>).with_state(state)
    }

    /// Serve on an already-bound listener until it stops (loopback at Check; a deployed
    /// host wraps the listener in the public-TLS terminator, #367).
    pub async fn serve(self, listener: tokio::net::TcpListener) -> std::io::Result<()> {
        axum::serve(listener, self.router()).await
    }
}

// ---- the request plane (observability floor, proposal 0010 §"Scope boundary" item 4) ----
//
// RED for the S3 front door: a per-op latency histogram and an error counter keyed by op and
// by the typed failure class. Counters, not traces — the ratified floor shape (0010
// §Alternatives: "adequate, not elegant"); a span graph is deferred to its own ADR.
//
// Emitted as `tracing` metric events so the shared `MetricsLayer` bridge carries them to
// whichever export surface the role wired (ADR-0012 dual export, no backend hardcoded). That
// is the one instrumentation path this workspace has (ADR-0012): the custodian's durability
// plane raises `monotonic_counter.` / `gauge.` events the same way
// (`crates/core/src/read.rs:191-200`, `crates/custodian/src/rebalance.rs:320-326`), and
// minting OTel meters directly here would fork a second path around the seam.
//
// The **rate** half of RED is deliberately not a separate counter: the OTel→Prometheus
// exporter renders a histogram's own `_count` series, so `s3_request_duration_ms_count` is the
// per-op request rate and a parallel `s3_requests_total` could only drift from it.

/// Every op label the request plane can report. A **bounded** label space (0010 §Open
/// questions: op + class only — no per-key / per-tenant labels): the front door dispatches
/// PUT / GET / DELETE, answers HEAD body-lessly, and refuses everything else as `other`, so a
/// client sending `TRACE` mints no new series. Enumerated here so [`preregister_red`] can
/// raise the whole space up front.
const OPS: [&str; 5] = ["put", "get", "delete", "head", "other"];

/// The op label for `method` — the request plane's stable, low-cardinality key.
fn op_label(method: &Method, path: &str, query: &str) -> &'static str {
    match *method {
        Method::PUT => "put",
        Method::GET => "get",
        Method::DELETE => "delete",
        Method::HEAD => "head",
        // **Bulk `DeleteObjects` is a POST on the wire but a DELETE as an OPERATION.** Labelling
        // by method alone filed every bulk delete under `other` — pooled with unsupported methods
        // — so the `delete` RED series was blind to the one path that removes up to 1000 objects
        // per request, and its latency and failures never reached a delete dashboard or alert
        // (PR #612 review). The predicate is the route's own interception (see `dispatch`), on the
        // same decoded keys, so this label can never name a request the bulk handler did not take.
        Method::POST
            if bucket_scoped_path(path).is_some()
                && is_delete_subresource(&DecodedQuery::decode(query)) =>
        {
            "delete"
        }
        _ => "other",
    }
}

/// Run `f` — which raises `tracing` metric events — against the role's metrics sink.
///
/// `Some` ⇒ the role configured a metrics dispatch ([`S3Gateway::with_metrics_dispatch`]);
/// enter it for the emission. `None` ⇒ emit into the ambient subscriber, which is what a
/// library caller gets. Entering a dispatch is sound from *any* task (it is a thread-local
/// set for the closure's duration), which is exactly why the sink is carried rather than
/// scoped around the serve future: `axum::serve` spawns a task per connection.
///
/// `f` must do nothing but emit — it runs with a metrics-only subscriber current, so an
/// ordinary log line raised inside it would land nowhere.
fn emit_into(dispatch: Option<&tracing::Dispatch>, f: impl FnOnce()) {
    match dispatch {
        Some(dispatch) => tracing::dispatcher::with_default(dispatch, f),
        None => f(),
    }
}

/// Raise every error **counter** series this front door can ever report, at **zero**, before
/// it serves a request.
///
/// A counter that only learns a label the first time that fault fires reports *nothing at
/// all* until something breaks — so a dashboard reads "no data" both when the gateway is
/// healthy and when it was never wired, and an alert on `rate(s3_request_errors[5m])` cannot
/// distinguish "no errors" from "no metric". #577 minted [`ErrorClass::ALL`] for exactly this
/// (its doc names this issue): a **closed** class set with a **stable** label form, so the
/// whole op × class space is enumerable up front rather than discovered during an incident.
///
/// **Only the counter.** The latency histogram is deliberately NOT pre-registered, and the
/// asymmetry is not an oversight: `add(0)` on a counter is value-neutral, but `record(0)` on
/// a histogram is a real observation — it would seed every op's distribution with a phantom
/// 0ms sample, dragging p50 toward zero and reporting a front door faster than it is. A
/// latency series that does not exist until the first request is served is the honest
/// alternative, and it costs nothing: unlike an error, a request arriving is the normal case,
/// so the series appears immediately in any deployment that is doing anything at all.
fn preregister_red(dispatch: Option<&tracing::Dispatch>) {
    emit_into(dispatch, || {
        for op in OPS {
            for class in ErrorClass::ALL {
                tracing::info!(
                    monotonic_counter.s3_request_errors = 0_u64,
                    op = op,
                    class = class.as_str(),
                );
            }
        }
    });
}

/// Raise one request's RED sample: always its latency, and — when the request failed — one
/// error keyed by op **and** the failure class.
///
/// The `class` label is #577's [`ErrorClass::as_str`], a value the seam **exports** with a
/// stable, bounded label form. It is *consumed*, never re-derived: `wyrd_traits::classify` is
/// the seam's one classifier (`gateway_error_response` runs it over the error's whole
/// `source()` chain and hands the verdict here through a response extension), so this counter
/// cannot drift from what the rest of the system calls the same fault — the whole point of
/// keying item 4's counter on item 6's typed class.
fn emit_request_red(
    dispatch: Option<&tracing::Dispatch>,
    op: &'static str,
    class: ErrorClass,
    duration_ms: u64,
    errored: bool,
) {
    emit_into(dispatch, || {
        tracing::info!(histogram.s3_request_duration_ms = duration_ms, op = op);
        if errored {
            tracing::info!(
                monotonic_counter.s3_request_errors = 1_u64,
                op = op,
                class = class.as_str(),
            );
        }
    });
}

async fn handle<G>(State(state): State<AppState<G>>, req: Request) -> Response
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    let request_id = state.request_ids.mint();
    // wall-clock exempt: request-latency observation stamp — owns no lifecycle
    // another clock also writes (#619).
    #[allow(clippy::disallowed_methods)]
    let started = SystemTime::now();
    let method = req.method().clone();
    // The request plane's op label + metrics sink, read before `state` is moved into the
    // dispatcher below.
    let op = op_label(
        &method,
        req.uri().path(),
        req.uri().query().unwrap_or_default(),
    );
    let metrics = state.metrics.clone();
    let server = state.server.clone();
    let span = tracing::info_span!(
        "s3.request",
        request_id = %request_id,
        method = %req.method(),
        path = %req.uri().path(),
    );
    let response = dispatch(state, req, request_id)
        .instrument(span.clone())
        .await;

    // **The failure class, as the seam classified it — not as this layer guesses it.**
    // `gateway_error_response` runs #577's `wyrd_traits::classify` over the error's whole
    // `source()` chain and stamps the verdict onto the response, so the RED counter keys on
    // the same typed class the retry policies and the audit log read (0010 item 4: "keyed by
    // the typed failure class from item 6").
    //
    // No extension ⇒ the response carries no seam error at all: the request was refused by
    // this layer before any backend was touched (an unsigned request's 403, an unparsable
    // path's 400, an unsupported subresource's 501, an absent key's 404, a bad verb's 405).
    // Those default to `Terminal`, which is not a fallback so much as the SAME answer
    // `classify` gives — its documented fail-safe default for anything it cannot otherwise
    // name — and it is correct here on the merits: retrying an unsigned request or a missing
    // key cannot help.
    //
    // **A streaming GET's `200` head also lands on that default, and for it the default is only
    // provisional.** Its body has not been read yet, so no seam error exists to stamp — but one
    // may arrive mid-transfer (a D-server dying mid-read). The body wrapper classifies *that*
    // error where it surfaces and overrides this verdict (`AccessLogged::poll_next`'s `Err`
    // arm), so a transient mid-stream fault is not reported `terminal`. Head time is simply too
    // early to know, which is the same reason the latency sample is not taken here either.
    let class = response
        .extensions()
        .get::<ErrorClass>()
        .copied()
        .unwrap_or(ErrorClass::Terminal);

    // A success status that nonetheless carried backend faults — see [`PartialFailure`]. Read
    // here, beside the class, because both must reach the completion point where the one RED
    // sample for this request is raised.
    let partial_failure = response.extensions().get::<PartialFailure>().is_some();

    // **The access line — without it the id is a promise this crate does not keep.**
    //
    // A span is not a log record: the `fmt` layer attaches a span's fields to the *events*
    // emitted under it, and does not write span lifecycle rows. So a request that fails before
    // the gateway is even reached — an unsigned or badly-signed request, an unparsable path, an
    // unsupported verb — emitted NOTHING, and the `x-amz-request-id` handed to the client
    // selected zero server-side rows. The id was findable only for requests that happened to log
    // something else, which is the opposite of the failures it exists for (#529 review).
    //
    // One row per request, whatever the verdict, is also the first question of any field
    // post-mortem — *did the request even reach us?* — and it is the one question no error log
    // can answer, because the failure mode may be that nothing arrived.
    //
    // `request_id` is recorded on the EVENT, not merely inherited from the span: a target-scoped
    // directive (`RUST_LOG=wyrd.gateway.s3.access=info` — the natural way to keep the access
    // plane and quieten the rest) enables this event without enabling the span, whose target is
    // the module path. Inheriting alone would lose the join key under exactly that directive.
    //
    // **It is emitted when the BODY finishes, not when the head is built.** A GET returns a
    // `Body::from_stream(...)` whose chunks are read only after this handler returns, so logging
    // here would record `200` and a near-zero duration for a transfer that may still truncate or
    // fail mid-stream — a row that is actively misleading in exactly the field-diagnosis case the
    // id exists for. The body is wrapped so the row carries the *observed* outcome: bytes
    // actually sent, the real duration, and whether the transfer completed (#529 review).
    let mut response = finish_response(
        response,
        &method,
        &span,
        request_id,
        started,
        op,
        class,
        partial_failure,
        metrics,
    );

    // Stamp it on the wire too. An SDK surfaces `x-amz-request-id` in its own error
    // reporting, so the tester who hits the failure can quote the id without any
    // client-side change.
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        response.headers_mut().insert(request_id::HEADER, value);
    }
    // And name the build that produced it (#779). Same place, same reason: every response
    // `dispatch` returns — success, 4xx, 5xx, and a streaming GET's head — passes through
    // here, so no handler can forget it. Responses hyper produces before the service is
    // entered (a malformed request line, an oversized header section) never reach `handle`
    // and carry no `Server` header.
    response.headers_mut().insert(header::SERVER, server);
    response
}

#[cfg(test)]
mod tests;
