//! The S3 client every validator scenario calls through (proposal 0017 §6-7).
//!
//! It is `aws-sdk-s3` pointed at an arbitrary `--endpoint`: static SigV4 credentials, retries
//! and stalled-stream protection **off**, and an endpoint resolution of the client's own in
//! place of the SDK's endpoint rules (`PathStyle`). Every request goes to that endpoint,
//! path-style, its bucket one path segment whatever the bucket is named, so the client reads
//! no name as an S3 Express bucket, an S3 on Outposts access point or an ARN, and every
//! request the validator reports on is at most one request on the wire, to the endpoint it
//! was given. On top of the SDK it adds eight things:
//!
//! * a plain-HTTP connector of its own (TLS is terminated in front of the gateway, proposal
//!   0017 §10), with one connection per request, which counts what the endpoint sent after
//!   each response's end: anything at all fails the response (`s3/wire.rs`);
//! * a typed error, [`S3Error`], whose every fact is the server's or the client's own
//!   measurement — in particular the request id is read from the `x-amz-request-id` header
//!   itself, because the SDK's generic accessor prefers `x-amzn-requestid` when both are
//!   present, and "no response" is said only when none arrived: a reply the HTTP parser refuses
//!   is [`S3Error::UnusableReply`], with the parser's reason;
//! * a strict reading of every response: one that is not a whole, well-formed, correctly
//!   framed S3 response is never reported as one — not as a clean S3 error, not as a
//!   success, not as a shorter object — save one that carries a `Content-Length` beside a
//!   `Transfer-Encoding`, which is read by its `Transfer-Encoding` alone as hyper drops the
//!   length (below; deferred: #1165). An error body is read by the client itself, not the
//!   SDK: empty is "no body", an `<Error>` without a `<Code>`, or with an empty one, is "no
//!   code in body", and anything but one whole `<Error>` document whose `<Code>` and
//!   `<Message>` hold only text is [`S3Error::Unreadable`]. Framing that cannot mark where a
//!   body ends is refused: a transfer coding other than exactly `chunked`, a `204` that frames
//!   a body, a `Transfer-Encoding` on a `304` to anything but a GET or a HEAD, or neither
//!   header on a GET object. So are bytes after the end the framing marks, a success of the
//!   PUT or DELETE of one object that carries a body, a 2xx other than `200` to
//!   [`S3Client::get_object`] (it sends no `Range`, and S3 answers it with `200`: a `206`
//!   carries part of an object, a `204` nothing), and a success the SDK cannot read, with the
//!   SDK's diagnostic kept. One framing a sender must not send is not reported: a
//!   `Content-Length` beside a `Transfer-Encoding` (RFC 9112 §6.2). RFC 9112 §6.3 has the
//!   `Transfer-Encoding` override the `Content-Length`, and says such a message "ought to be
//!   handled as an error"; hyper (from 1.13) drops the `Content-Length` from the head before
//!   the client reads it, so the client never sees it, and reads and reports the response as
//!   one with its `Transfer-Encoding` alone (deferred: #1165);
//! * a byte budget, [`BUFFERED_BODY_BUDGET`] (64 KiB), on every body the SDK buffers — on the
//!   PUT, GET and DELETE of one object, every error response and every PUT or DELETE
//!   response — and on every body the client reads whole itself (an [`Answer`]'s: a HEAD's, a
//!   probe's, a listing page's, a delete result's, a ranged or conditional GET's that is not a
//!   2xx), counted as the body arrives, so a body with no declared length is cut off at the
//!   budget rather than read whole;
//! * bounded waits ([`Deadlines`]): connect, operation, body-idle, and whole body, each
//!   expiring as a typed timeout naming its phase;
//! * bodies that stream both ways ([`PutSource`], [`ObjectBody`]), so what the client holds
//!   of an object is bounded independently of the object's size. A GET object is outside the
//!   budget: it streams, whether it is framed by a `Content-Length` or chunked;
//! * PUTs that end with their call ([`S3Client::put_object`]): a receipt only when the source
//!   had ended before the answer, and neither the source nor the connection left behind when
//!   the call returns;
//! * answers kept whole for the verbs `smoke` sends beyond those three (`s3/verbs.rs`, #938):
//!   HEAD, a ranged and a conditional GET, `ListObjectsV2` and `ListObjects` followed across
//!   pages, bulk `DeleteObjects` row by row, and one [`Probe`] of each operation the capability
//!   matrix may declare unsupported; and, for `smoke` alone (#939), a whole GET and one page of
//!   either listing reported the same way, and, beside a PUT's and a DELETE's outcome, the
//!   head of its answer, whether that answer's body ended before its framing did, and, for a
//!   PUT, whether its source had ended when the head arrived (`Seen`). Each reports the head as
//!   the server sent it, every header field line included but a `Content-Length` beside a
//!   `Transfer-Encoding`, which hyper drops (above), and reads the body itself, under the
//!   budget and the body deadlines,
//!   so a body that fails after a 2xx head is reported beside that 2xx, never in its place
//!   ([`Answer`], `s3/answer.rs`), and a 2xx that carries an S3 `<Error>` document in place
//!   of its success body is reported with that document's code and message beside the 2xx.
//!   Listings and delete results are read by the same strict rules as an error document
//!   (`s3/document.rs`). A request that fails before the SDK calls the connector is
//!   [`S3Error::RequestNotBuilt`], since nothing was sent: an endpoint `PathStyle` refuses, a
//!   bucket name the SDK reads as none (empty or all white space), a bucket name that makes the
//!   URL longer than an `http` URI may be, a [`Probe`]'s key or upload id too long for one. The
//!   SDK panics on a key too long for a URI, so [`S3Client::probe`] refuses it first, and every
//!   listing refuses a prefix and continuation too long for one, the continuation being the
//!   endpoint's to choose; the other verbs that name a key do not check it (`smoke` refuses a
//!   `--run-id` under which a key it writes would pass S3's 1,024 bytes).

mod answer;
mod body;
mod document;
mod error;
mod response;
mod verbs;
mod wire;

use std::fmt::Write as _;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use aws_sdk_s3::config::endpoint::{Endpoint, EndpointFuture, Params, ResolveEndpoint};
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::config::interceptors::BeforeDeserializationInterceptorContextRef;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{
    ConfigBag, Credentials as SdkCredentials, Intercept, Region, RuntimeComponents,
    StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::{BoxError, DisplayErrorContext, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use futures_util::future::{self, Either};

pub use answer::{Answer, BodyFailure, Fetched, Head, NoResult, Outcome};
pub use body::{ObjectBody, PutSource};
pub use document::{
    DeleteResult, DeleteRow, KeyError, ListEntry, Listing, ListingError, MAX_LISTING_PAGES,
};
pub use error::{BodyError, ErrorCode, Phase, ReplyFault, S3Error};
pub use response::BUFFERED_BODY_BUDGET;
pub use verbs::Probe;

use body::{source_of, Upload};
pub(crate) use response::BodyCut;
use response::{error_document, Framing, ResponseGuard};
use wire::WireClient;

use crate::ResolvedConfig;

/// The response header the request id is read from. The name is AWS's; the Wyrd gateway
/// stamps it on every response.
const REQUEST_ID_HEADER: &str = "x-amz-request-id";

/// The bound on every wait for the endpoint. All four run on tokio's runtime clock: the
/// SDK's operation timeout sleeps on its default tokio sleep, and the connect, body-idle and
/// whole-body deadlines are a `tokio::time::timeout`. A PUT's two deadlines sleep on the
/// timer of the PUT's own runtime ([`S3Client::put_object`]), which reads the same monotonic
/// clock, so every deadline of one request still has one source. The SDK also reads the wall
/// clock, to date SigV4 signatures; that stamp belongs to the server's freshness check, not to any
/// deadline here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deadlines {
    /// Establishing a TCP connection.
    pub connect: Duration,
    /// One whole request until its response head is read and deserialized. For a PUT that
    /// covers the upload, so the default is sized for a large object rather than a small
    /// one.
    pub operation: Duration,
    /// The wait for each next piece of a body the client reads itself: a GET object's, and the
    /// body of every [`Answer`] (`s3/answer.rs`).
    pub body_idle: Duration,
    /// A whole body the client reads itself, from the moment its response head is read to its
    /// end. The operation deadline ends with the response head, and the idle deadline restarts
    /// at every piece, so without this a peer that trickles a byte inside every idle window
    /// could hold a worker for as long as its declared length lasts. The default matches
    /// `operation`: the same object read back gets the budget its upload had.
    pub body: Duration,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            operation: Duration::from_secs(15 * 60),
            body_idle: Duration::from_secs(60),
            body: Duration::from_secs(15 * 60),
        }
    }
}

/// What a successful PUT reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutOutcome {
    /// The `ETag` the server returned, if it returned one.
    pub etag: Option<String>,
}

/// An S3 client for the bucket and endpoint of one resolved configuration.
#[derive(Debug, Clone)]
pub struct S3Client {
    /// The SDK client, on the client's own connector: no connection is kept for reuse
    /// (`s3/wire.rs`), and a PUT's is closed when the PUT returns ([`S3Client::put_object`]).
    sdk: aws_sdk_s3::Client,
    bucket: String,
    deadlines: Deadlines,
}

impl S3Client {
    /// A client for `config`'s endpoint, region, bucket and credentials, with the default
    /// [`Deadlines`].
    pub fn new(config: &ResolvedConfig) -> Self {
        Self::with_deadlines(config, Deadlines::default())
    }

    /// As [`S3Client::new`], with explicit deadlines.
    pub fn with_deadlines(config: &ResolvedConfig, deadlines: Deadlines) -> Self {
        // Every timeout is set or disabled explicitly, so none comes from the SDK's
        // behaviour-version defaults. The connector carries only the connect deadline, which
        // is what lets a connector-level timeout be reported as the connect phase.
        let timeouts = TimeoutConfig::builder()
            .connect_timeout(deadlines.connect)
            .disable_read_timeout()
            .operation_timeout(deadlines.operation)
            .disable_operation_attempt_timeout()
            .build();
        let credentials = SdkCredentials::new(
            config.credentials.access_key_id(),
            config.credentials.secret_access_key(),
            None,
            None,
            "wyrd-validate",
        );
        let sdk = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new(config.args.region.clone()))
            .endpoint_url(config.args.endpoint.as_str())
            .credentials_provider(credentials)
            .force_path_style(true)
            .endpoint_resolver(PathStyle)
            // Never a `CreateSession` request of the SDK's own before the one asked for. No
            // endpoint `PathStyle` resolves names the S3 Express auth scheme, which is what
            // turns session auth on, so this guards only against a later SDK that turns it on
            // some other way.
            .disable_s3_express_session_auth(true)
            .retry_config(RetryConfig::disabled())
            .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
            .timeout_config(timeouts)
            .http_client(WireClient)
            .build();
        Self {
            sdk: aws_sdk_s3::Client::from_conf(sdk),
            bucket: config.args.bucket.clone(),
            deadlines,
        }
    }

    /// PUT `key` from `source`, streaming it: the source is pulled only as fast as the
    /// connection drains.
    ///
    /// **A receipt.** The PUT is a receipt only if the source had **ended** when the response
    /// head arrived: it had given its whole declared length and then reported its end. For
    /// the client the response arrives at the moment hyper reads it off the socket and hands
    /// it over. A success that arrives sooner is [`BodyError::AcknowledgedEarly`], carrying
    /// the answer's request id, whether or not its body is then read whole. Having given the
    /// whole declared length is not enough: until the source reports its end, the SDK has not
    /// written the body's final chunk and checksum trailer and may still be holding the last
    /// bytes back, and the source may still run past its declared length. From the moment
    /// hyper hands the response over the
    /// source is not polled again, so whatever it would have done after that moment (reported
    /// its end, given another piece, failed, run past its declared length) counts for nothing.
    /// A source that runs past its declared length before the response arrives is still
    /// [`BodyError::SourceLength`].
    ///
    /// **The limit.** The client sees two things: what it handed to the HTTP stack, and the
    /// moment hyper reads the answer off the socket. It cannot see whether the server read
    /// the bytes it was handed: when the source ended first, a success is a receipt even if
    /// some of those bytes were still in the client's or the kernel's buffers as the server
    /// answered, or the server read them and threw them away. And it cannot see an answer
    /// that has reached its own kernel's receive buffer but that hyper has not read yet: a
    /// source that ends inside that window turns an answer the server sent early into a
    /// receipt. Closing the window would need the connector to read the socket ahead of
    /// hyper, which it does not: it looks at the socket only once a response has ended
    /// (`s3/wire.rs`).
    ///
    /// The read-back check of proposal 0017's oracle catches a false receipt only on a
    /// single-writer key that is read back before its next successful overwrite. That read
    /// hashes to a prior generation, or is a `404`: a fatal `integrity` or `oracle` failure.
    /// `smoke` (#939) writes each key once and reads it back right after its PUT, so it
    /// catches one there. Later scenarios will not catch every one. On the contention pool a
    /// read may return any value written to the key, and the key may settle on any of them, so
    /// a concurrent PUT the server never got can leave another permitted value and no
    /// mismatch. A single-writer write that is overwritten before anything reads it back
    /// leaves no trace either.
    ///
    /// **Nothing outlives the call.** When this returns, the source has been dropped and the
    /// connection closed, whatever the server did: answered early, stopped reading, or both.
    /// If the future is dropped instead, both are released promptly after. The request runs
    /// on a current-thread runtime of its own, on a thread of its own, and that runtime is
    /// shut down before the outcome is handed back. Shutting it down drops every task on it,
    /// the connection's task among them, and with that task its socket and the request body.
    /// A connection blocked mid-write waits only for its socket to drain and never polls the
    /// body again. The connector also ends its task when the response is read to its end or
    /// dropped (`s3/wire.rs`), but only the runtime's shutdown covers every path.
    ///
    /// **The cost, per PUT.** One thread for its length, and, as for every request the
    /// client makes (`s3/wire.rs`), a fresh TCP connection that the client closes: no
    /// connection is reused, and each one leaves a client socket in `TIME_WAIT`. That caps
    /// sustained requests (of every verb, together) between one client address
    /// and one gateway address at about the number of ephemeral ports divided by the
    /// `TIME_WAIT` time: about 470 a second with Linux's defaults (28,232 ports, 60 s). Past
    /// that, `connect` fails and the request is [`S3Error::NoResponse`], which proposal 0017's
    /// taxonomy would count against the server as `availability`. The cap is a default of the
    /// host, not a hard ceiling. It holds per pair of client address and gateway address, shared by
    /// every worker on that client, and an operator raises it with more client or gateway
    /// addresses, a wider `net.ipv4.ip_local_port_range`, or `net.ipv4.tcp_tw_reuse = 1`
    /// (Linux's default, `2`, reuses ports on loopback only).
    pub async fn put_object(&self, key: &str, source: PutSource) -> Result<PutOutcome, S3Error> {
        self.put_object_seen(key, source).await.0
    }

    /// [`S3Client::put_object`], with what the call saw of its answer ([`Seen`]): the head as
    /// it arrived (status and every header field line), whenever a response reached the
    /// client, whether the source had ended by then, and a cut of the answer's body. The
    /// outcome is the one `put_object` reports; the rest adds what that outcome does not keep,
    /// which 2xx a success was, the headers beside it, whether an answer the outcome calls
    /// unreadable was only cut short, and whether a head whose body a deadline then cut had
    /// come early, for `smoke` to hold the answer to the capability matrix's `PutObject` row
    /// (#939).
    pub(crate) async fn put_object_seen(
        &self,
        key: &str,
        source: PutSource,
    ) -> (Result<PutOutcome, S3Error>, Seen) {
        let recorded = Recorded::default();
        let outcome = self.put_recording(key, source, &recorded).await;
        (outcome, recorded.seen())
    }

    /// The body of [`S3Client::put_object_seen`]: the PUT, what it saw of its answer recorded
    /// into `recorded`.
    async fn put_recording(
        &self,
        key: &str,
        source: PutSource,
        recorded: &Recorded,
    ) -> Result<PutOutcome, S3Error> {
        let length = i64::try_from(source.length()).map_err(|_| S3Error::RequestNotBuilt {
            detail: format!(
                "declared length {} does not fit a Content-Length",
                source.length()
            ),
        })?;
        let (body, upload) = source.into_body();
        let request = self
            .sdk
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_length(length)
            .body(ByteStream::from_body_1_x(body))
            .customize()
            .interceptor(ResponseArrival(Arc::clone(&upload)))
            .interceptor(HeadSeen(Arc::clone(&recorded.head)))
            .interceptor(ResponseGuard::buffered(Arc::clone(&recorded.cut)))
            .send();
        let sent = on_own_runtime(upload.request_first(request)).await?;
        // The source has been dropped and the connection closed by here.
        //
        // How the source stood when the head arrived is kept for the caller whatever became of
        // the answer after it: the checks below read it only for a success head the SDK handed
        // back, and a head whose body a deadline cut is not one of those.
        if let Some(ended) = upload.source_ended_at_the_answer() {
            let _ = recorded.source_ended.set(ended);
        }
        // Whether an answer came early is settled by its head: a success head that arrived
        // before the source had ended is the early acknowledgement, whether its body is then
        // read whole or refused while being read (a PUT success carries no body, so any is
        // refused), since that body came after the head. A head the SDK cannot read is no
        // success head, and stays `Unreadable` with the SDK's diagnostic.
        let success_head = match &sent {
            Ok(_) => true,
            Err(SdkError::ResponseError(context)) => context.raw().status().is_success(),
            Err(_) => false,
        };
        if success_head {
            if let Some(early) = upload.acknowledged_early() {
                return Err(S3Error::Body(early));
            }
        }
        // A failure of the caller's source outranks however the SDK and hyper reported the
        // aborted request: it is the cause, and the server never saw a complete body.
        if let Some(failure) = upload.failure() {
            return Err(S3Error::Body(failure.clone()));
        }
        match sent {
            Ok(output) => Ok(PutOutcome {
                etag: output.e_tag().map(str::to_owned),
            }),
            Err(e) => Err(self.classify(e)),
        }
    }

    /// GET `key`. The returned body is read piece by piece with
    /// [`ObjectBody::next_piece`]; nothing is read ahead of the caller.
    ///
    /// The request sends no `Range`, and S3 answers it with `200`, so only a `200` is the
    /// object. Any other 2xx is [`S3Error::Unreadable`] with that status, its body not read: a
    /// `206` answers a range request (RFC 9110 §15.3.7) and carries part of an object.
    pub async fn get_object(&self, key: &str) -> Result<ObjectBody, S3Error> {
        let (guard, framing) = ResponseGuard::streaming_success();
        let output = self
            .sdk
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .customize()
            .interceptor(guard)
            .send()
            .await
            .map_err(|e| self.classify(e))?;
        // The guard records the framing of every success it lets through, and the SDK
        // returns an output only for a success it has let through.
        let framing = framing
            .get()
            .cloned()
            .expect("the response guard records the framing of every GET success");
        let declared = object_length(framing).map_err(S3Error::Body)?;
        Ok(ObjectBody::new(
            output.body,
            declared,
            self.deadlines.body_idle,
            self.deadlines.body,
        ))
    }

    /// DELETE `key`.
    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.delete_object_seen(key).await.0
    }

    /// [`S3Client::delete_object`], with what the call saw of its answer ([`Seen`]), as
    /// [`S3Client::put_object_seen`] reports a PUT's: which 2xx a success was and its headers,
    /// and a cut of the answer's body by its connection, for `smoke` to hold the answer to the
    /// capability matrix's `DeleteObject` row (#939).
    pub(crate) async fn delete_object_seen(&self, key: &str) -> (Result<(), S3Error>, Seen) {
        let recorded = Recorded::default();
        let outcome = self
            .sdk
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .customize()
            .interceptor(HeadSeen(Arc::clone(&recorded.head)))
            .interceptor(ResponseGuard::buffered(Arc::clone(&recorded.cut)))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| self.classify(e));
        (outcome, recorded.seen())
    }

    /// Map an SDK failure onto the one [`S3Error`] variant for where it happened.
    fn classify<E>(&self, err: SdkError<E, HttpResponse>) -> S3Error
    where
        E: std::error::Error + 'static,
    {
        let detail = DisplayErrorContext(&err).to_string();
        match &err {
            SdkError::ConstructionFailure(_) => S3Error::RequestNotBuilt { detail },
            SdkError::TimeoutError(_) => S3Error::Timeout {
                phase: Phase::Operation,
                limit: self.deadlines.operation,
            },
            // The connector's only timeout is the connect deadline (`with_deadlines`). Every
            // other dispatch failure (a refused or reset connection, a scheme the plain-HTTP
            // connector cannot speak, a reply that is not HTTP) has no response and falls through
            // to the last arm.
            SdkError::DispatchFailure(failure) if failure.is_timeout() => S3Error::Timeout {
                phase: Phase::Connect,
                limit: self.deadlines.connect,
            },
            SdkError::ServiceError(context) => {
                let raw = context.raw();
                let status = raw.status().as_u16();
                let request_id = request_id(raw);
                // A success status here is one the SDK could not read, a header that fails its
                // grammar for one: an error only in the SDK's account, which is kept whole.
                if raw.status().is_success() {
                    return S3Error::Unreadable {
                        status,
                        request_id,
                        detail,
                    };
                }
                // The body is read here, never through the SDK's error metadata: the SDK
                // makes up `NotFound` for a bodiless 404 and reads a cut-off or trailed
                // document as a clean one. The response guard has capped it at the budget.
                match raw.body().bytes().map(error_document) {
                    Some(Ok((code, message))) => S3Error::Service {
                        status,
                        code,
                        message,
                        request_id,
                    },
                    Some(Err(reading)) => S3Error::Unreadable {
                        status,
                        request_id,
                        detail: reading,
                    },
                    // The SDK reads every error body before it deserializes one
                    // (`aws-smithy-runtime` 1.16.0 `client/orchestrator.rs:526-536`), so this
                    // is not expected; reported as what it would be, a body nobody read.
                    None => S3Error::Unreadable {
                        status,
                        request_id,
                        detail,
                    },
                }
            }
            // Everything else is classified by whether a response arrived: a dispatch failure
            // has none, though the endpoint may have answered, which the connector then says
            // (`ReplyFault`); a response that was refused or could not be read (`ResponseError`:
            // the response guard's status, framing and budget refusals, a body that failed
            // mid-read) has one. `SdkError` is non-exhaustive, so a future variant lands here too.
            _ => match err.raw_response() {
                Some(raw) => S3Error::Unreadable {
                    status: raw.status().as_u16(),
                    request_id: request_id(raw),
                    detail,
                },
                None => match source_of::<ReplyFault>(&err) {
                    Some(fault) => S3Error::UnusableReply(fault.clone()),
                    None => S3Error::NoResponse { detail },
                },
            },
        }
    }
}

/// The length a GET success's `framing` declares for the object it streams: its
/// `Content-Length`, or `None` for chunked framing, which marks its own end; or why the body
/// cannot be read as the object.
fn object_length(framing: Framing) -> Result<Option<u64>, BodyError> {
    match framing {
        Framing::Length(n) => Ok(Some(n)),
        // Chunked framing marks its own end, so the body is accepted without a length.
        Framing::Chunked => Ok(None),
        // Without either a cut connection is indistinguishable from the end of the object, so
        // the body is refused rather than trusted.
        Framing::Undeclared => Err(BodyError::LengthUndeclared),
        Framing::Untrusted {
            transfer_encoding,
            content_length,
        } => Err(BodyError::Framing {
            transfer_encoding,
            content_length,
        }),
    }
}

/// The `x-amz-request-id` header, read directly.
fn request_id(raw: &HttpResponse) -> Option<String> {
    raw.headers().get(REQUEST_ID_HEADER).map(str::to_owned)
}

/// The client's own endpoint resolution, in place of the SDK's endpoint rules: every request
/// goes to the configured endpoint, path-style, whatever its bucket is named.
///
/// The URL is the endpoint's scheme, authority and path, then, for a request that names a
/// bucket, `/` and the bucket as one path segment ([`path_segment`]); a request that names none
/// (ListBuckets) goes to the endpoint itself. The SDK joins the operation's own path and query
/// on after it, with one `/` between (`aws-smithy-runtime-api` 1.19.2 `http/request.rs:149-167`).
/// An endpoint path therefore comes before the bucket with one `/` between, with or without its
/// trailing slash, where the rules set a path with no trailing slash straight against the bucket.
///
/// No bucket name is read. The SDK's rules read some (`aws-sdk-s3` 1.155.0
/// `config/endpoint.rs`): a name ending in `--x-s3` or `--xa-s3` as an S3 Express bucket,
/// signed for the `s3express` service and, on an endpoint that is a host name, sent
/// virtual-host style whatever path-style is set to, or refused where no host label can carry
/// it; a name in the shape of an S3 on Outposts access-point alias (it ends in `--op-s3`),
/// resolved to an `amazonaws.com` https URL whatever the endpoint; and a name starting `arn:`
/// as an ARN, refused path-style. Here each is one path segment, as every other name is.
///
/// The endpoint names no auth scheme, so the SDK chooses none of S3 Express's (its session
/// auth included: `s3_express.rs:913-934`) and signs every request as the operation's own
/// options say: SigV4 for `s3` in the configured region, with no double URI encoding and no
/// path normalisation (`operation/create_bucket.rs:106-110`), the signing the rules give a
/// path-style bucket on a custom endpoint (`config/endpoint.rs:1867-1894`). The region is only
/// ever that signing region, never part of a host name, so one of the rules' region rules does
/// not apply either: a region of `aws-global` is signed as given, where the rules sign it as
/// `us-east-1`. A region the SDK does not accept in a host name (`us-east-2!`, say; dots are
/// accepted) is still refused: the SDK checks that while
/// it builds the endpoint parameters, before this resolution is asked, so such a request is
/// never built. Nor do the rules' FIPS, dual-stack and accelerate rules apply: the client sets
/// none of those options.
///
/// The endpoint is checked as the rules check it (`endpoint_lib/parse_url.rs:49-62`): a URL,
/// `http` or `https`, with no query. A request to one the check refuses fails before anything
/// is sent.
#[derive(Debug)]
struct PathStyle;

impl ResolveEndpoint for PathStyle {
    fn resolve_endpoint<'a>(&'a self, params: &'a Params) -> EndpointFuture<'a> {
        let url = match params.endpoint() {
            Some(endpoint) => path_style_url(endpoint, params.bucket()),
            None => Err("no endpoint is configured".to_owned()),
        };
        EndpointFuture::ready(
            url.map(|url| Endpoint::builder().url(url).build())
                .map_err(BoxError::from),
        )
    }
}

/// The URL of a request at `endpoint` to `bucket`, or to no bucket ([`PathStyle`]); or why
/// `endpoint` is refused.
fn path_style_url(endpoint: &str, bucket: Option<&str>) -> Result<String, String> {
    let uri = endpoint
        .parse::<hyper::Uri>()
        .map_err(|e| format!("the endpoint {endpoint:?} is not a URL: {e}"))?;
    let scheme = match uri.scheme_str() {
        Some(scheme)
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            scheme.to_ascii_lowercase()
        }
        scheme => {
            return Err(format!(
                "the endpoint {endpoint:?} is not an http or https URL: its scheme is {}",
                scheme.unwrap_or("missing")
            ))
        }
    };
    if let Some(query) = uri.query() {
        return Err(format!(
            "the endpoint {endpoint:?} has a query, {query:?}, where a request's own path would \
             follow its path"
        ));
    }
    let authority = uri
        .authority()
        .ok_or_else(|| format!("the endpoint {endpoint:?} names no host"))?;
    let path = uri.path();
    Ok(match bucket {
        Some(bucket) => format!(
            "{scheme}://{authority}{}/{}",
            path.strip_suffix('/').unwrap_or(path),
            path_segment(bucket)
        ),
        None => format!("{scheme}://{authority}{path}"),
    })
}

/// `name` as one URI path segment: every byte but URI's unreserved characters (RFC 3986 §2.3)
/// percent-encoded, in upper-case hex, as the SDK's endpoint rules encode a bucket (`aws-sdk-s3`
/// 1.155.0 `endpoint_lib/uri_encode.rs:11-40`, the same set).
fn path_segment(name: &str) -> String {
    let mut segment = String::with_capacity(name.len());
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            segment.push(char::from(byte));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(segment, "%{byte:02X}");
        }
    }
    segment
}

/// Run `request` on a current-thread runtime of its own, on a thread of its own, and shut
/// that runtime down before handing back the outcome. The client's connector spawns each
/// connection's task onto the runtime it is called from (`tokio::spawn`, `s3/wire.rs`), so the
/// task lands on this runtime, and shutting it down drops the task, its socket and whatever
/// request body it holds, on this thread, before the outcome is sent.
///
/// If this future is dropped first, the thread sees its abandon signal close, stops polling
/// `request` and shuts the runtime down all the same.
///
/// On every path `request`, and the body it owns, is dropped before the outcome is handed
/// back: if the runtime cannot be built, the thread drops `request` before it reports that;
/// if the thread cannot be started, `std` has dropped the thread's closure, `request` with
/// it, by the time `spawn` returns the error.
///
/// The runtime is built on that thread, never here: dropping a runtime that never ran, on
/// the error path of a thread that failed to start, would happen inside the caller's async
/// context, where tokio refuses to drop one.
async fn on_own_runtime<F>(request: F) -> Result<F::Output, S3Error>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (outcome_tx, outcome_rx) = tokio::sync::oneshot::channel();
    // Never sent on: the receiver resolves when this future, and the sender with it, drops.
    let (_abandon, abandoned) = tokio::sync::oneshot::channel::<()>();
    std::thread::Builder::new()
        .name("wyrd-validate-put".to_owned())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(e) => {
                    // Released first: the caller returns as soon as the error arrives.
                    drop(request);
                    let _ = outcome_tx.send(Err(format!("cannot start the PUT's runtime: {e}")));
                    return;
                }
            };
            let outcome = runtime.block_on(async move {
                match future::select(std::pin::pin!(request), abandoned).await {
                    Either::Left((outcome, _)) => Some(outcome),
                    Either::Right(_) => None,
                }
            });
            // Drops every task on the runtime before returning. Blocking work (a DNS lookup
            // still in `getaddrinfo`) is left to finish on its own rather than waited for.
            runtime.shutdown_background();
            if let Some(outcome) = outcome {
                let _ = outcome_tx.send(Ok(outcome));
            }
        })
        .map_err(|e| S3Error::RequestNotBuilt {
            detail: format!("cannot start the PUT's thread: {e}"),
        })?;
    // The thread sends unless it was abandoned, which needs `_abandon` dropped, or it
    // panicked, in which case the panic has been reported on that thread already.
    outcome_rx
        .await
        .expect("the PUT's thread panicked before it had an outcome")
        .map_err(|detail| S3Error::RequestNotBuilt { detail })
}

/// Records on a PUT's [`Upload`] that its request has seen the response head. The SDK calls
/// `read_after_transmit` in the same poll in which the connector's future yields the
/// response, with no await in between, and before it reads the response body
/// (`aws-smithy-runtime` 1.15.0, `client/orchestrator.rs:504-511`). The body takes nothing
/// from hyper's handing the response over until this poll ends ([`Upload::request_first`]),
/// so what is recorded here, whether the source had ended, is how it stood at the response's
/// arrival.
#[derive(Debug)]
struct ResponseArrival(Arc<Upload>);

impl Intercept for ResponseArrival {
    fn name(&self) -> &'static str {
        "wyrd-validate PUT response arrival"
    }

    fn read_after_transmit(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.0.answered(request_id(context.response()));
        Ok(())
    }
}

/// What a PUT or a DELETE saw of its answer, beside the outcome the call reports
/// ([`S3Client::put_object_seen`], [`S3Client::delete_object_seen`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Seen {
    /// The head as it arrived: the status and every header field line. `None` when no
    /// response head arrived.
    pub(crate) head: Option<Head>,
    /// The cut, when the answer's body ended before its framing did with nothing the endpoint
    /// sent shown wrong ([`BodyCut`]). The call's outcome is then [`S3Error::Unreadable`], as it
    /// is for a body that arrived and is wrong; this is what tells the two apart. `None` for
    /// every other outcome.
    pub(crate) cut: Option<BodyCut>,
    /// For a PUT: whether its source had ended when the response head arrived, as the client
    /// recorded it at that moment (`body::Upload`). It stands however the answer's body then
    /// ended, a deadline that cut the wait for it included. `None` when no response head
    /// arrived, and for a DELETE, which has no source.
    pub(crate) source_ended: Option<bool>,
}

/// Where a PUT or a DELETE records what [`Seen`] reports: its interceptors the head
/// ([`HeadSeen`]) and a cut of the body ([`ResponseGuard::buffered`]), and a PUT itself how its
/// source stood when the head arrived.
#[derive(Debug, Default)]
struct Recorded {
    head: Arc<OnceLock<Head>>,
    cut: Arc<OnceLock<BodyCut>>,
    source_ended: OnceLock<bool>,
}

impl Recorded {
    /// What was recorded, once the call has returned.
    fn seen(&self) -> Seen {
        Seen {
            head: self.head.get().cloned(),
            cut: self.cut.get().cloned(),
            source_ended: self.source_ended.get().copied(),
        }
    }
}

/// Records the head of a call's response as it arrived, status and every header field line
/// ([`Head`]), at the hook `s3/answer.rs`'s capture records one: before any interceptor may
/// change the response. It reads only, and leaves the body to the SDK and the
/// [`ResponseGuard`]. Retries are off, so a call gets one response at most.
#[derive(Debug)]
struct HeadSeen(Arc<OnceLock<Head>>);

impl Intercept for HeadSeen {
    fn name(&self) -> &'static str {
        "wyrd-validate response head"
    }

    fn read_after_transmit(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let _ = self.0.set(Head::of(context.response()));
        Ok(())
    }
}
