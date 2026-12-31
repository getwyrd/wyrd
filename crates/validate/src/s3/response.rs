//! What the client accepts of a response before the SDK reads it (invariant: a response that
//! is not a whole, well-formed, correctly framed S3 response is never reported as one, save
//! one that carries a `Content-Length` beside a `Transfer-Encoding`, which hyper drops, so the
//! response is read by its `Transfer-Encoding` alone: [`Framing::Untrusted`]; deferred: #1165).
//!
//! The SDK reads every body it does not stream whole before it deserializes anything: every
//! error response, and every PUT or DELETE response, success included
//! (`aws-smithy-runtime` 1.16.0 `client/orchestrator.rs:526-536`). Only a successful GET
//! streams (`aws-sdk-s3` 1.152.0 `operation/get_object.rs:338-341`). So a [`ResponseGuard`]
//! sits on every call, at the one hook that runs after the response head arrives and before
//! the SDK touches the body, and:
//!
//! * for a body the SDK will buffer, refuses framing that cannot mark the body's end and caps
//!   the body as it arrives: an error response's at [`BUFFERED_BODY_BUDGET`], so a body with
//!   no declared length is cut off at the budget rather than read whole, and the success of
//!   the PUT or DELETE of one object at nothing, since S3 sends neither with a body (a
//!   `CopyObject` is a PUT whose success carries a `<CopyObjectResult>`; it is a probe, read
//!   as the last paragraph says, not guarded here);
//! * for a GET success, which streams, refuses any status but `200`: the one GET guarded here
//!   sends no `Range`, S3 answers it with `200`, and a `206` answers a range request (RFC 9110
//!   §15.3.7), so it carries part of an object and is never the object. For a `200` it records
//!   the framing for the caller to enforce piece by piece ([`super::ObjectBody`]), and leaves
//!   the body uncapped. The ranged and conditional GETs are not guarded here: they report the
//!   status beside the body, as the last paragraph says.
//!
//! The buffered body of an error response is then read by [`error_document`], strictly, by the
//! rules [`whole_document`] holds every document the client reads to.
//!
//! A read of a response body that fails is read one way, whoever was reading it
//! ([`failed_read`]): bytes the endpoint sent that are wrong (framing that is not framing, bytes
//! past the body's end) are a fact about the answer, and anything else is not: the body's end
//! was not seen.
//!
//! A buffered body that fails while it is read is one the SDK reports in words only, and
//! [`super::S3Error::Unreadable`] keeps those words. The failure that is no fact about the answer
//! is told apart as it happens, for the calls that report it beside their outcome
//! (`super::Seen`): a body that ended before its framing did ([`BodyCut`]), where a body that
//! arrived and is wrong is such a fact.
//!
//! The verbs that report an answer whole (`super::answer`) take the body from the SDK at the
//! same hook instead, and read it themselves; [`Framing`] and [`whole_document`] are shared
//! with them.

use std::error::Error;
use std::fmt;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{ready, Context, Poll};

use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::config::interceptors::BeforeDeserializationInterceptorContextMut;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::primitives::SdkBody;
use bytes::Bytes;
use http_body::Frame;

use super::body::{error_chain, source_of};
use super::error::ErrorCode;
use super::wire::Overrun;

/// The most bytes of a response body the client buffers: 64 KiB.
///
/// It applies to every body the SDK reads whole (on the PUT, GET and DELETE of one object:
/// every error response, and every PUT or DELETE response), to every body the client reads
/// whole itself (the body of an [`super::Answer`]: a HEAD's, a probe's, a listing page's, a
/// delete result's, and a ranged or conditional GET's that is not a 2xx), and to no successful
/// GET body, which streams. The success of the PUT or DELETE of one object has no body at all,
/// so one that sends a byte is refused at that byte, well inside the budget; a probe's success
/// may carry a document (a `CopyObject`'s `<CopyObjectResult>`), read under the budget as any
/// answer's body is. S3 error documents are small: a few hundred bytes, except
/// `SignatureDoesNotMatch`, which echoes the canonical request twice (as text, and as hex
/// bytes at three characters a byte) and the string to sign. For this client's requests that
/// is at most about 20 KiB, even with a 1024-byte key whose every byte is percent-encoded,
/// so a conforming server never comes near the budget. A body of exactly the budget is read;
/// one byte more is reported as unreadable, and the client stops reading it there: what the
/// endpoint sends beyond the budget is never held.
pub const BUFFERED_BODY_BUDGET: u64 = 64 * 1024;

/// How a response marks where its body ends (RFC 9112 §6.3), as far as the client trusts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Framing {
    /// A `Content-Length` and no `Transfer-Encoding`: hyper reads exactly this many bytes,
    /// and a connection that closes short of them is a transport error.
    Length(u64),
    /// `Transfer-Encoding: chunked` and no `Content-Length`: the body ends at its terminal
    /// chunk, and hyper reports a connection that closes before it as a transport error.
    Chunked,
    /// Neither header: the response declares no length. Its body ends when the connection
    /// closes (or, for a `204`, there is none), so for a body that has one a cut connection
    /// cannot be told apart from the end.
    Undeclared,
    /// Framing no conforming server sends: a `Transfer-Encoding` other than exactly
    /// `chunked`, a `Content-Length` that is not one decimal length, a `204` that frames a
    /// body (RFC 9112 §6.1, RFC 9110 §8.6), or a `Transfer-Encoding` on a `304` to anything
    /// but a GET (RFC 9112 §6.1). The header values as sent, joined when repeated.
    ///
    /// Not a `Content-Length` beside a `Transfer-Encoding`, though RFC 9112 §6.2 forbids
    /// sending both: §6.3 has the `Transfer-Encoding` override the `Content-Length`, and says
    /// such a message "ought to be handled as an error", but hyper drops the `Content-Length`
    /// from the head before the client reads it (`hyper` 1.13.0 `proto/h1/role.rs:1169-1173`).
    /// The response is framed by its `Transfer-Encoding` alone, and the client does not report
    /// that the server sent both (deferred: #1165).
    Untrusted {
        transfer_encoding: Option<String>,
        content_length: Option<String>,
    },
}

impl Framing {
    /// The framing of `response` to a request that was a GET or, with `get` false, a PUT or a
    /// DELETE, read from the raw header bytes: the SDK's UTF-8 view skips a value it cannot
    /// decode, and a skipped `Transfer-Encoding` would read as an absent one. Only what hyper
    /// itself reads as the same framing is trusted, so the body the SDK gets ends exactly
    /// where this says.
    pub(super) fn of(response: &HttpResponse, get: bool) -> Self {
        let headers = response.headers();
        let transfer_encoding: Vec<&[u8]> = headers.get_all_bytes("transfer-encoding").collect();
        let content_length: Vec<&[u8]> = headers.get_all_bytes("content-length").collect();
        let untrusted = || Self::Untrusted {
            transfer_encoding: joined(&transfer_encoding),
            content_length: joined(&content_length),
        };
        let framing = match (transfer_encoding.as_slice(), content_length.is_empty()) {
            ([], true) => Self::Undeclared,
            // One field line, the one token, case-insensitive, with only the optional
            // whitespace HTTP allows around a field value (SP and HTAB, RFC 9110 §5.6.3) and
            // no other: hyper reads the same line as chunked (`hyper` 1.10.1 `headers.rs:130-
            // 139`), and a value it cannot read as text (a UTF-8 non-breaking space, say) as
            // not chunked, which this refuses rather than trusts.
            ([coding], true) if ows_trimmed(coding).eq_ignore_ascii_case(b"chunked") => {
                Self::Chunked
            }
            ([], false) => decimal_length(&content_length).map_or_else(untrusted, Self::Length),
            _ => untrusted(),
        };
        // hyper gives a `204` and a `304` no body whatever their headers say (`hyper` 1.10.1
        // `proto/h1/role.rs:1268`); whatever bytes follow the head are caught as bytes after
        // the response (`super::wire`). The headers themselves are refused where no
        // conforming server sends them. A `204` carries neither (RFC 9112 §6.1, RFC 9110
        // §8.6), though `Content-Length: 0` agrees with the empty body and is let through. A
        // `304` may carry a `Content-Length` (RFC 9110 §8.6), and a `Transfer-Encoding` only
        // in answer to a GET (RFC 9112 §6.1).
        let refused = match response.status().as_u16() {
            204 => !matches!(framing, Self::Undeclared | Self::Length(0)),
            304 => !get && !transfer_encoding.is_empty(),
            _ => false,
        };
        if refused {
            return untrusted();
        }
        framing
    }
}

/// `value` without the optional whitespace around it: SP and HTAB only (RFC 9110 §5.6.3).
fn ows_trimmed(mut value: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    value
}

/// The `Content-Length` field lines: one or more comma-separated copies of one decimal length,
/// as hyper accepts (`hyper` 1.10.1 `headers.rs:45-70`). Digits only (no sign, no blank
/// element), and no value past `u64`. `None` for no line at all, and for lines that do not all
/// give one length.
pub(super) fn decimal_length(values: &[&[u8]]) -> Option<u64> {
    let mut length = None;
    for element in values.iter().flat_map(|value| value.split(|&b| b == b',')) {
        let digits = ows_trimmed(element);
        if digits.is_empty() {
            return None;
        }
        let n = digits.iter().try_fold(0u64, |n, &b| {
            b.is_ascii_digit()
                .then(|| n.checked_mul(10)?.checked_add(u64::from(b - b'0')))
                .flatten()
        })?;
        if *length.get_or_insert(n) != n {
            return None;
        }
    }
    length
}

/// Header field lines as sent, joined with `", "`, or `None` when there are none.
fn joined(values: &[&[u8]]) -> Option<String> {
    (!values.is_empty()).then(|| {
        values
            .iter()
            .map(|value| String::from_utf8_lossy(value))
            .collect::<Vec<_>>()
            .join(", ")
    })
}

/// Why a response was refused before the SDK read its body, or while it read it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refusal {
    /// The response's framing cannot mark where its body ends.
    Framing {
        transfer_encoding: Option<String>,
        content_length: Option<String>,
    },
    /// A buffered body ran past the budget as it arrived; `received` counts the piece that
    /// crossed it.
    OverBudget { received: u64 },
    /// A PUT or DELETE success carried a body, which S3 never sends with one; `received`
    /// counts the first piece of it.
    BodyOnSuccess { received: u64 },
    /// A 2xx other than `200` answered a GET that asked for the whole object: whatever it
    /// carries, S3 does not say it is that object.
    NotTheObject { status: u16 },
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Framing {
                transfer_encoding,
                content_length,
            } => write!(
                f,
                "the response's framing cannot mark where its body ends: Transfer-Encoding \
                 {transfer_encoding:?}, Content-Length {content_length:?}"
            ),
            Self::OverBudget { received } => write!(
                f,
                "the response body ran past the client's {BUFFERED_BODY_BUDGET}-byte budget \
                 for a body it buffers ({received} bytes received when it stopped reading)"
            ),
            Self::BodyOnSuccess { received } => write!(
                f,
                "the success carries a body, which an S3 PUT or DELETE success never has \
                 ({received} bytes received when the client stopped reading)"
            ),
            Self::NotTheObject { status } => write!(
                f,
                "the endpoint answered HTTP {status} to a GET of a whole object, which S3 \
                 answers with 200, so nothing it carries is reported as the object"
            ),
        }
    }
}

impl std::error::Error for Refusal {}

/// A body the SDK was buffering that ended before its framing did, with nothing the endpoint
/// sent shown wrong ([`FailedRead::Cut`]): the peer closed short of the declared
/// `Content-Length` or of a chunked body's terminal chunk, reset the connection, the socket
/// failed, or the client lost the connection itself. Both facts are the client's own
/// measurement, taken as the read failed. Nothing in it says the answer is wrong: only that its
/// end was not seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BodyCut {
    /// The body bytes that had arrived before the cut. None of a PUT's or a DELETE's success:
    /// the first byte of one is refused instead, as a body that success never has.
    pub(crate) received: u64,
    /// What the failed read reported, with its source chain.
    pub(crate) detail: String,
}

impl fmt::Display for BodyCut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the connection ended the response body after {} bytes, before its framing did: {}",
            self.received, self.detail
        )
    }
}

/// What a failed read of a response body is evidence of ([`failed_read`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailedRead {
    /// The body ended where its framing says, and the endpoint had sent at least this many
    /// bytes past that end (`super::wire`'s `Overrun`).
    Overrun(u64),
    /// Bytes arrived where the body's framing was due, and they are not framing: the endpoint
    /// sent them, so they are a fact about its answer.
    Malformed,
    /// Neither: nothing the endpoint sent is shown wrong. The body's end was not seen.
    Cut,
}

/// What `e`, a failed read of a response body, is evidence of. The one reading of such a
/// failure, for every body the client reads and whoever buffers it: the SDK ([`Budgeted`]), the
/// client itself (`super::answer`'s `read_whole`), or the caller piece by piece
/// ([`super::ObjectBody`]).
///
/// The rule: **a failed read is a fact about the answer only on bytes that arrived.** Two
/// failures are that. The connector finds bytes after the body's end (`Overrun`). And hyper's
/// decoder gives chunk framing it cannot read (a size line that is not hex or runs past `u64`,
/// a missing CRLF, an extension or trailer section past its limit) an I/O error of kind
/// `InvalidInput` or `InvalidData` (`hyper` 1.12.0 `proto/h1/decode.rs:266-283`, `:366-679`).
///
/// Every other failure is a cut, which claims less. hyper reports a connection that closes
/// before the body's end as `UnexpectedEof` (`decode.rs:160-164` short of a `Content-Length`,
/// `:255-259` inside chunk framing, `:491-497` inside chunk data), and a socket's own failure
/// (a reset, a timeout the kernel reports) under the kind the socket gave. A failure with no
/// I/O error beneath it is a cut too: hyper's own account of a connection that failed or was
/// dropped under a body (`proto/h1/dispatch.rs:132`, `:559`), a count the connector could not
/// take (a socket it could not check, a connection task that ended first: `super::wire`), and
/// any failure this does not know. None of them is a byte the endpoint sent.
///
/// [`Refusal`], this module's own finding about bytes that arrived, never comes here: the guard
/// raises it itself, on a read that did not fail.
pub(super) fn failed_read(e: &(dyn Error + 'static)) -> FailedRead {
    if let Some(overrun) = source_of::<Overrun>(e) {
        return FailedRead::Overrun(overrun.after);
    }
    match source_of::<std::io::Error>(e).map(std::io::Error::kind) {
        Some(ErrorKind::InvalidInput | ErrorKind::InvalidData) => FailedRead::Malformed,
        _ => FailedRead::Cut,
    }
}

/// The per-call interceptor described in the module docs.
#[derive(Debug)]
pub(super) struct ResponseGuard {
    /// Where a streamed success's framing is recorded; `None` for a call whose every
    /// response body is buffered.
    streamed: Option<Arc<OnceLock<Framing>>>,
    /// Where a cut of a buffered body is recorded ([`BodyCut`]); `None` for a GET, which
    /// reports none.
    cut: Option<Arc<OnceLock<BodyCut>>>,
}

impl ResponseGuard {
    /// For a PUT or a DELETE: the SDK buffers every response body, and a cut of it is recorded
    /// in `cut`.
    pub(super) fn buffered(cut: Arc<OnceLock<BodyCut>>) -> Self {
        Self {
            streamed: None,
            cut: Some(cut),
        }
    }

    /// For a GET that sends no `Range`: a `200` streams, and its framing is recorded in the
    /// returned slot. Any other 2xx is refused ([`Refusal::NotTheObject`]).
    pub(super) fn streaming_success() -> (Self, Arc<OnceLock<Framing>>) {
        let slot = Arc::new(OnceLock::new());
        let guard = Self {
            streamed: Some(Arc::clone(&slot)),
            cut: None,
        };
        (guard, slot)
    }
}

impl Intercept for ResponseGuard {
    fn name(&self) -> &'static str {
        "wyrd-validate response guard"
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let response = context.response_mut();
        let get = self.streamed.is_some();
        let success = response.status().is_success();
        let framing = Framing::of(response, get);
        // The SDK's own rule for which GET responses stream: a success status
        // (`aws-sdk-s3` 1.152.0 `operation/get_object.rs:338-341`). Which of them is the object
        // is this client's to say: only a `200`. The status is judged before the framing, so
        // another 2xx is refused as what it is however it is framed.
        if let Some(slot) = self.streamed.as_ref().filter(|_| success) {
            let status = response.status().as_u16();
            if status != 200 {
                return Err(Refusal::NotTheObject { status }.into());
            }
            // One response per call (retries are off), so the slot is empty here.
            let _ = slot.set(framing);
            return Ok(());
        }
        if let Framing::Untrusted {
            transfer_encoding,
            content_length,
        } = framing
        {
            return Err(Refusal::Framing {
                transfer_encoding,
                content_length,
            }
            .into());
        }
        // A declared length is not checked against the cap here: the count below refuses the
        // same body once more than the cap of it has arrived, declared or not. Every buffered
        // success is a PUT's or a DELETE's, and S3 sends neither a body, so its cap is
        // nothing at all.
        let cap = if success { Cap::NoBody } else { Cap::Budget };
        let body = response.take_body();
        *response.body_mut() = SdkBody::from_body_1_x(Budgeted {
            inner: body,
            cap,
            received: 0,
            exceeded: false,
            cut: self.cut.clone(),
        });
        Ok(())
    }
}

/// How much of a buffered body the client takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cap {
    /// An error response's body: up to [`BUFFERED_BODY_BUDGET`].
    Budget,
    /// A PUT or DELETE success: no byte.
    NoBody,
}

impl Cap {
    fn bytes(self) -> u64 {
        match self {
            Self::Budget => BUFFERED_BODY_BUDGET,
            Self::NoBody => 0,
        }
    }

    fn refusal(self, received: u64) -> Refusal {
        match self {
            Self::Budget => Refusal::OverBudget { received },
            Self::NoBody => Refusal::BodyOnSuccess { received },
        }
    }
}

/// A body the SDK buffers, failed as soon as more bytes of it than its [`Cap`] have arrived.
/// The piece that crosses the cap is never handed on, so the SDK holds at most
/// [`BUFFERED_BODY_BUDGET`]. The SDK drops the body at the first error (`aws-smithy-runtime`
/// 1.16.0 `client/orchestrator/http.rs:15-21`), and with it the connection (`super::wire`).
///
/// It keeps the default `is_end_stream` and `size_hint`, which promise nothing: the SDK's
/// collection reads neither, and an exact hint forwarded from a large declared length would
/// invite a consumer to reserve that much.
///
/// A read that fails is passed on as the failure it is. One that shows nothing the endpoint
/// sent wrong ([`FailedRead::Cut`]) is also recorded in `cut`, with the bytes counted so far
/// ([`BodyCut`]).
struct Budgeted {
    inner: SdkBody,
    cap: Cap,
    received: u64,
    exceeded: bool,
    /// Where a cut of this body is recorded, for a call that reports one.
    cut: Option<Arc<OnceLock<BodyCut>>>,
}

impl http_body::Body for Budgeted {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        if this.exceeded {
            // Never read past the cap, however often the body is polled after it.
            return Poll::Ready(Some(Err(this.cap.refusal(this.received).into())));
        }
        let frame = ready!(Pin::new(&mut this.inner).poll_frame(cx));
        if let Some(data) = frame
            .as_ref()
            .and_then(|f| f.as_ref().ok())
            .and_then(Frame::data_ref)
        {
            this.received = this.received.saturating_add(data.len() as u64);
            if this.received > this.cap.bytes() {
                this.exceeded = true;
                return Poll::Ready(Some(Err(this.cap.refusal(this.received).into())));
            }
        }
        if let (Some(Err(e)), Some(slot)) = (&frame, &this.cut) {
            if failed_read(e.as_ref()) == FailedRead::Cut {
                // One response per call (retries are off), and the SDK drops a body at its
                // first error, so the slot is empty here.
                let _ = slot.set(BodyCut {
                    received: this.received,
                    detail: error_chain(e.as_ref()),
                });
            }
        }
        Poll::Ready(frame)
    }
}

/// The `<Code>` and `<Message>` of an error response's buffered body, or why it is not an
/// S3 error document.
///
/// An empty body is [`ErrorCode::NoBody`]. Otherwise the body must be one well-formed XML
/// document (UTF-8, every element closed, no DTD, elements nested at most
/// [`MAX_DOCUMENT_DEPTH`] deep) whose root element is `<Error>`, with nothing but the
/// XML declaration, whitespace and comments before it and nothing but whitespace and
/// comments after it ([`whole_document`]). `<Code>` and `<Message>` are the root's child
/// elements of those names, each at most once, each holding text only (character references
/// and CDATA sections are text; an element, a comment or a processing instruction is not); a
/// document without a `<Code>`, or whose `<Code>` holds only whitespace, is
/// [`ErrorCode::MissingInXml`]. The SDK's own reading is not used: it accepts a document that
/// is cut off or followed by junk, reads a field up to the first markup inside it, and makes
/// up `NotFound` for a bodiless 404 (`aws-sdk-s3` 1.152.0 `protocol_serde.rs:25-30`).
pub(super) fn error_document(body: &[u8]) -> Result<(ErrorCode, Option<String>), String> {
    if body.is_empty() {
        return Ok((ErrorCode::NoBody, None));
    }
    let document = whole_document(body, "Error").map_err(|fault| match fault {
        NotADocument::NotUtf8(e) => format!("the error response body is not UTF-8: {e}"),
        NotADocument::TooDeep => format!(
            "the error response body nests elements more than {MAX_DOCUMENT_DEPTH} deep, and \
             an S3 error document is two deep"
        ),
        NotADocument::Malformed(e) => {
            format!("the error response body is not a well-formed XML document: {e}")
        }
        NotADocument::Root(name) => format!(
            "the error response body is an XML document whose root is <{name}>, not <Error>"
        ),
        NotADocument::Around => {
            "the <Error> document has something other than whitespace or comments around it"
                .to_string()
        }
    })?;
    let root = document.root_element();
    let mut code = None;
    let mut message = None;
    for child in root.children().filter(roxmltree::Node::is_element) {
        let name = child.tag_name().name();
        let slot = match name {
            "Code" => &mut code,
            "Message" => &mut message,
            _ => continue,
        };
        let text = text_only(child).ok_or_else(|| {
            format!("the <{name}> of the <Error> document holds markup, not only text")
        })?;
        if slot.replace(text).is_some() {
            return Err(format!("the <Error> document has more than one <{name}>"));
        }
    }
    Ok((named_code(code), message))
}

/// A `<Code>` as read: an absent one, or one that is empty, names no code. XML's whitespace
/// (`S`, XML 1.0 §2.3) is the only kind trimmed: a code is never read as anything else.
pub(super) fn named_code(code: Option<String>) -> ErrorCode {
    code.filter(|code| {
        !code
            .trim_matches(['\x20', '\x09', '\x0D', '\x0A'])
            .is_empty()
    })
    .map_or(ErrorCode::MissingInXml, ErrorCode::Code)
}

/// Why a body is not one whole XML document under the root it should have.
#[derive(Debug)]
pub(super) enum NotADocument {
    /// The body is not UTF-8.
    NotUtf8(std::str::Utf8Error),
    /// An element is nested more than [`MAX_DOCUMENT_DEPTH`] deep.
    TooDeep,
    /// The body is not well-formed XML (a DTD included, which the parser refuses).
    Malformed(roxmltree::Error),
    /// The document's root element has this name instead.
    Root(String),
    /// Something other than whitespace and comments sits before or after the root.
    Around,
}

impl NotADocument {
    /// The fault in words, for a body described as `what` that should be one `<root>`
    /// document.
    pub(super) fn describe(&self, what: &str, root: &str) -> String {
        match self {
            Self::NotUtf8(e) => format!("{what} is not UTF-8: {e}"),
            Self::TooDeep => {
                format!("{what} nests elements more than {MAX_DOCUMENT_DEPTH} deep")
            }
            Self::Malformed(e) => format!("{what} is not a well-formed XML document: {e}"),
            Self::Root(name) => {
                format!("{what} is an XML document whose root is <{name}>, not <{root}>")
            }
            Self::Around => format!(
                "the <{root}> document has something other than whitespace or comments around it"
            ),
        }
    }
}

/// `body` read strictly as one whole XML document whose root element is `<root>`: UTF-8,
/// every element closed, no DTD, elements nested at most [`MAX_DOCUMENT_DEPTH`] deep, and
/// nothing but the XML declaration, whitespace and comments before the root and nothing but
/// whitespace and comments after it. The one reading every document the client reads itself
/// goes through: the error document here, and a listing page (`super::document`).
pub(super) fn whole_document<'a>(
    body: &'a [u8],
    root: &str,
) -> Result<roxmltree::Document<'a>, NotADocument> {
    let text = std::str::from_utf8(body).map_err(NotADocument::NotUtf8)?;
    // Before the parser, which recurses once per level of nesting with no limit of its own
    // (`roxmltree` 0.21.1 `tokenizer.rs`, `parse_element` and `parse_content`): a body nested
    // a few thousand levels deep, well inside the budget, would overflow the stack, an abort
    // no caller can catch.
    if nests_deeper_than(body, MAX_DOCUMENT_DEPTH) {
        return Err(NotADocument::TooDeep);
    }
    let document = roxmltree::Document::parse(text).map_err(NotADocument::Malformed)?;
    let found = document.root_element();
    if found.tag_name().name() != root {
        return Err(NotADocument::Root(found.tag_name().name().to_string()));
    }
    // Outside the root the parser refuses text and elements and keeps no whitespace (the XML
    // declaration is not a node either), so what can sit there is comments and processing
    // instructions. A processing instruction is well-formed XML, but no part of an S3
    // document, before the root or after it.
    if document
        .root()
        .children()
        .any(|node| node != found && !node.is_comment())
    {
        return Err(NotADocument::Around);
    }
    Ok(document)
}

/// The text `element` holds, when it holds text only: character references and CDATA
/// sections are text; an element, a comment or a processing instruction is not. An empty
/// element holds the empty text.
pub(super) fn text_only(element: roxmltree::Node<'_, '_>) -> Option<String> {
    element
        .children()
        .map(|node| node.is_text().then(|| node.text()).flatten())
        .collect()
}

/// The deepest element nesting [`whole_document`] parses, the root being level one. An S3
/// error document is two levels deep (`<Error>` and its fields), a listing three
/// (`<Contents>` and its fields); this leaves room for an extension
/// element nested inside a field, and keeps the parser's recursion to a few kilobytes of stack
/// per level.
const MAX_DOCUMENT_DEPTH: usize = 16;

/// Whether `xml` has an element more than `limit` levels deep (the root is level one) before
/// anything the parser would stop at. Never less deep than the parser goes: comments, CDATA
/// sections and processing instructions are skipped to their first end, as the parser skips
/// them; inside a tag a quoted attribute value may hold `>` or `/>`, so quotes are honoured
/// there; every start tag is an element one level below the open ones, and opens that level
/// for what follows unless it ends with `/>`; every end tag closes one. Where the scan and the
/// parser could part ways (an unterminated construct, a `<!` that is neither a comment nor
/// CDATA, a tag that is not well formed) the document is malformed and the parser refuses it
/// there, so nothing past that point can deepen its recursion.
fn nests_deeper_than(xml: &[u8], limit: usize) -> bool {
    // The levels open here; never more than `limit`, since an element below them is refused.
    let mut open_levels = 0usize;
    let mut at = 0;
    while let Some(open) = xml[at..].iter().position(|&b| b == b'<') {
        let tag = &xml[at + open..];
        let len = if tag.starts_with(b"<!--") {
            end_of(tag, b"-->")
        } else if tag.starts_with(b"<![CDATA[") {
            end_of(tag, b"]]>")
        } else if tag.starts_with(b"<?") {
            end_of(tag, b"?>")
        } else if tag.starts_with(b"<!") {
            // A DTD (refused by the parser) or no XML at all.
            None
        } else if tag.starts_with(b"</") {
            open_levels = open_levels.saturating_sub(1);
            end_of(tag, b">")
        } else {
            // An element at level `open_levels + 1`.
            if open_levels >= limit {
                return true;
            }
            let end = start_tag_end(tag);
            if end.is_none_or(|end| tag[end - 2] != b'/') {
                open_levels += 1;
            }
            end
        };
        let Some(len) = len else {
            return false;
        };
        at += open + len;
    }
    false
}

/// The length of `xml` up to and including the first `end`, if there is one.
fn end_of(xml: &[u8], end: &[u8]) -> Option<usize> {
    xml.windows(end.len())
        .position(|window| window == end)
        .map(|at| at + end.len())
}

/// The length of the start tag `xml` opens with, up to and including its `>`: the first one
/// outside a quoted attribute value.
fn start_tag_end(xml: &[u8]) -> Option<usize> {
    let mut quote = None;
    for (at, &b) in xml.iter().enumerate().skip(1) {
        match (quote, b) {
            (None, b'"' | b'\'') => quote = Some(b),
            (Some(q), _) if b == q => quote = None,
            (None, b'>') => return Some(at + 1),
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    //! [`failed_read`], the one reading of a body read that failed, and what [`Budgeted`]
    //! records of it for a PUT or a DELETE. The failures are built here, each of the type the
    //! client meets it as: the legs that reach them over a socket
    //! (`tests/smoke_loopback.rs`, `tests/s3_client_*.rs`) cannot make a connection task end
    //! early, or pick the kind a socket fails with.

    use std::io;

    use http_body::Body as _;

    use super::*;

    /// `inner`, one level down a source chain: hyper and the SDK both wrap what they pass on.
    #[derive(Debug)]
    struct Wrapped(BoxError);

    impl fmt::Display for Wrapped {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("error reading a body from connection")
        }
    }

    impl Error for Wrapped {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(self.0.as_ref())
        }
    }

    /// What the connector fails a body with when it could not count what followed the response
    /// (`super::wire`'s `State::Lost`): a message, with no I/O error beneath it.
    fn lost() -> BoxError {
        "the connection's task ended before it counted what followed the response".into()
    }

    fn read_of(e: BoxError) -> FailedRead {
        // As found bare, and as found beneath a wrapper: the reading follows the source chain.
        let bare = failed_read(e.as_ref());
        let wrapped = Wrapped(e);
        assert_eq!(failed_read(&wrapped), bare, "{wrapped:?}");
        bare
    }

    #[test]
    fn a_failed_read_is_a_fact_about_the_answer_only_on_bytes_that_arrived() {
        // Bytes the endpoint sent: past the body's end, or where framing was due.
        assert_eq!(read_of(Overrun { after: 3 }.into()), FailedRead::Overrun(3));
        for kind in [ErrorKind::InvalidInput, ErrorKind::InvalidData] {
            assert_eq!(
                read_of(io::Error::new(kind, "Invalid chunk size line").into()),
                FailedRead::Malformed,
                "{kind:?}"
            );
        }
        // No byte the endpoint sent: a close before the body's end, and a socket's own failures.
        for kind in [
            ErrorKind::UnexpectedEof,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::BrokenPipe,
            ErrorKind::TimedOut,
            ErrorKind::Other,
        ] {
            assert_eq!(
                read_of(io::Error::new(kind, "the socket's account").into()),
                FailedRead::Cut,
                "{kind:?}"
            );
        }
        // Nor is a failure with no I/O error beneath it: the client lost the body itself.
        assert_eq!(read_of(lost()), FailedRead::Cut);
    }

    /// A body whose first read fails with `e`, after `before` (when it holds any bytes).
    #[derive(Debug)]
    struct Fails {
        before: Option<Bytes>,
        e: Option<BoxError>,
    }

    impl http_body::Body for Fails {
        type Data = Bytes;
        type Error = BoxError;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
            let this = self.get_mut();
            if let Some(before) = this.before.take().filter(|bytes| !bytes.is_empty()) {
                return Poll::Ready(Some(Ok(Frame::data(before))));
            }
            Poll::Ready(this.e.take().map(Err))
        }
    }

    /// The cut [`Budgeted`] records, under `cap`, of a buffered body that gives `before` and
    /// then fails with `e`; the body is read until it ends or fails, as the SDK reads one.
    async fn cut_recorded(cap: Cap, before: &'static [u8], e: BoxError) -> Option<BodyCut> {
        let slot = Arc::new(OnceLock::new());
        let mut body = Budgeted {
            inner: SdkBody::from_body_1_x(Fails {
                before: Some(Bytes::from_static(before)),
                e: Some(e),
            }),
            cap,
            received: 0,
            exceeded: false,
            cut: Some(Arc::clone(&slot)),
        };
        loop {
            let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
            match frame {
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
        slot.get().cloned()
    }

    #[tokio::test]
    async fn a_buffered_body_the_client_lost_is_recorded_as_cut_and_malformed_framing_is_not() {
        // A PUT's success, no byte of body yet. A body lost with no I/O error beneath the
        // failure is cut, as one whose connection closed is: neither is a byte the endpoint
        // sent, so neither may be read as an answer that is wrong.
        let cut = cut_recorded(Cap::NoBody, b"", lost()).await;
        assert_eq!(cut.as_ref().map(|cut| cut.received), Some(0), "{cut:?}");
        let eof = io::Error::new(
            ErrorKind::UnexpectedEof,
            "unexpected EOF during chunk size line",
        );
        let cut = cut_recorded(Cap::NoBody, b"", eof.into()).await;
        assert_eq!(cut.as_ref().map(|cut| cut.received), Some(0), "{cut:?}");
        // An error response's body, four bytes in: the count is what had arrived.
        let cut = cut_recorded(Cap::Budget, b"<Err", lost()).await;
        assert_eq!(cut.as_ref().map(|cut| cut.received), Some(4), "{cut:?}");
        // Bytes that arrived and are wrong are no cut: nothing is recorded, and the failure
        // stands as the answer's.
        let not_framing = io::Error::new(ErrorKind::InvalidInput, "Invalid chunk size line");
        assert_eq!(
            cut_recorded(Cap::NoBody, b"", not_framing.into()).await,
            None
        );
        assert_eq!(
            cut_recorded(Cap::NoBody, b"", Overrun { after: 1 }.into()).await,
            None
        );
    }
}
