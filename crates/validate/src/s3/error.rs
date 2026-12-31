//! The typed error every S3 call returns.
//!
//! One variant per place a call can fail, so the failure taxonomy (proposal 0017 §7) can
//! classify a failure by matching on it, never by reading a message. Every fact a variant
//! carries is either one the server sent (status, `<Code>`, `<Message>`, the
//! `x-amz-request-id` header) or one the client measured itself (byte counts, the deadline
//! that expired). Nothing is filled in on the server's behalf.

use std::fmt;
use std::time::Duration;

/// Why an S3 call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3Error {
    /// The endpoint answered with an S3 error response.
    Service {
        /// The response's HTTP status.
        status: u16,
        /// The `<Code>` the response carried, or why it carried none.
        code: ErrorCode,
        /// The `<Message>` element, when the document had one.
        message: Option<String>,
        /// The `x-amz-request-id` response header, read from that header itself.
        request_id: Option<String>,
    },
    /// A response arrived but cannot be read as S3's answer to the request: a success the SDK
    /// could not deserialize, a 2xx other than `200` to [`super::S3Client::get_object`] (which
    /// sends no `Range`, so S3 answers it with `200`; a `206` carries part of an object, and is
    /// never reported as one), an error response whose body is not one whole S3 `<Error>`
    /// document, a response whose framing cannot mark where its body ends, bytes after the end
    /// its framing marks, a PUT or DELETE success that carries a body, or a body the client
    /// buffers that runs past [`super::BUFFERED_BODY_BUDGET`].
    Unreadable {
        /// The response's HTTP status.
        status: u16,
        /// The `x-amz-request-id` response header, when present.
        request_id: Option<String>,
        /// What went wrong: the SDK's report with its source chain, or the client's own
        /// reading of the response.
        detail: String,
    },
    /// No response: the connection could not be made, or was lost before a whole response head
    /// arrived. Never said of an endpoint that answered with something the client could not take
    /// as its response, which is [`S3Error::UnusableReply`]. Part of a head, with nothing wrong
    /// in what arrived, is still no response.
    NoResponse {
        /// What the SDK reported, with its source chain.
        detail: String,
    },
    /// The endpoint answered, and the client has no response to report from it: the reply is not
    /// one an HTTP parser reads, or not one to a request the endpoint had been sent whole. Apart
    /// from [`S3Error::NoResponse`], where nothing answered, and from [`S3Error::Unreadable`],
    /// where a response head was read and the response is not S3's answer to the request.
    UnusableReply(ReplyFault),
    /// A deadline expired.
    Timeout {
        /// Which deadline.
        phase: Phase,
        /// The limit that was exceeded.
        limit: Duration,
    },
    /// The request was never started: the SDK refused to build it (an empty key, for one),
    /// or the client could not start the thread or the runtime a PUT runs on. Nothing was
    /// sent.
    RequestNotBuilt {
        /// What the SDK reported, with its source chain.
        detail: String,
    },
    /// An object body failed or cannot be trusted.
    Body(BodyError),
}

/// Why the client has no response to report though the endpoint answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyFault {
    /// The HTTP parser refused what arrived: a status line or a header that is not one, a head
    /// too large to hold, framing it cannot follow. No status is claimed for it: none that can
    /// be trusted was read.
    Unparsable {
        /// The parser's own reason.
        why: String,
    },
    /// A whole response head had arrived before the client sent any of its request, so it
    /// answers something else.
    BeforeRequest {
        /// The status in that head.
        status: u16,
    },
    /// A whole response head had arrived, but the connection failed before the client had
    /// written its whole request, and the client had not read the head by then. Whatever its
    /// status, the endpoint did not have the request it would answer.
    RequestCut {
        /// The status in that head.
        status: u16,
        /// How the connection failed.
        why: String,
    },
}

/// The `<Code>` of an S3 error response. The three cases stay apart: a code the server
/// named, an `<Error>` document that names none, and a response with no body at all (a
/// `HEAD` error has none, and the SDK fills in `NotFound` for a bodiless 404; that code is
/// the SDK's, not the server's, so it is never reported here).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorCode {
    /// The `<Code>` element's text.
    Code(String),
    /// A well-formed `<Error>` document without a `<Code>` element.
    MissingInXml,
    /// The error response had an empty body.
    NoBody,
}

/// The deadline that expired. See [`super::Deadlines`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Establishing the TCP connection.
    Connect,
    /// The whole request up to a deserialized response head: for a PUT, that includes the
    /// upload.
    Operation,
    /// Waiting for the next piece of a body the client reads itself: a GET object's, or an
    /// answer's (`super::Answer`).
    BodyIdle,
    /// Reading a whole body the client reads itself, from its response head to its end.
    Body,
}

/// Why an object body failed or cannot be trusted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BodyError {
    /// PUT: the caller's source yielded `produced` bytes against its declared length. Short
    /// is reported when the source ends; long at the first piece that crosses the declared
    /// length, before any of that piece is sent.
    SourceLength { declared: u64, produced: u64 },
    /// PUT: the caller's source failed after yielding `produced` bytes.
    SourceFailed { produced: u64, detail: String },
    /// PUT: the endpoint answered with success before the caller's source had ended, that is,
    /// before it had yielded its whole declared length and then reported its end. It had
    /// yielded `produced` of its `declared` bytes by then. Never a receipt, even when
    /// `produced` equals `declared`: until the source reports its end the body's final chunk
    /// has not been written, so the server cannot hold the object the caller sent. The source
    /// is not polled again once the client has the answer, so a source that would have
    /// reported its end, given its last piece, failed, or run past its declared length after
    /// that is reported here too.
    AcknowledgedEarly {
        declared: u64,
        produced: u64,
        /// The answer's `x-amz-request-id` header.
        request_id: Option<String>,
    },
    /// GET: reading the body failed after `received` bytes, with nothing the endpoint sent
    /// shown wrong (a cut connection, chunked framing that ends before its terminal chunk, a
    /// connection the client itself lost): the body's end was not seen. `declared` is the
    /// `Content-Length`, or `None` for a chunked body, which declares none.
    Transport {
        declared: Option<u64>,
        received: u64,
        detail: String,
    },
    /// GET: after `received` bytes of the body, bytes arrived where its chunk framing was due
    /// that are not framing (a chunk-size line that is not hex or runs past `u64`, a chunk with
    /// no CRLF after it). Bytes the endpoint sent, where [`BodyError::Transport`] is a body it
    /// stopped sending. `declared` as for [`BodyError::Transport`].
    Malformed {
        declared: Option<u64>,
        received: u64,
        detail: String,
    },
    /// GET: the body ended short of, or ran past, its declared `Content-Length`.
    Length { declared: u64, received: u64 },
    /// GET: the body reached the end its framing marks after `received` bytes, but the
    /// endpoint had sent at least `after` more bytes past that end: a body longer than its
    /// `Content-Length`, or bytes after a chunked body's terminal chunk and trailer section.
    /// `declared` is the `Content-Length`, or `None` for a chunked body.
    Overrun {
        declared: Option<u64>,
        received: u64,
        after: u64,
    },
    /// GET: the response declared neither a `Content-Length` nor chunked framing, so a cut
    /// connection could not be told apart from the end of the object.
    LengthUndeclared,
    /// GET: the response's framing cannot mark where the object ends, so its body is not read:
    /// a `Transfer-Encoding` other than exactly `chunked`, a `Content-Length` that is not one
    /// decimal length, or, on a ranged or conditional GET, a `204` that frames a body
    /// ([`super::S3Client::get_object`] refuses every `204` for its status, as
    /// [`S3Error::Unreadable`]). The two header values as sent, joined when repeated. Not a
    /// `Content-Length` beside a `Transfer-Encoding`, though RFC 9112 §6.2 forbids sending both
    /// and §6.3 says to handle such a message as an error: hyper drops the `Content-Length`
    /// from the head, so the response is framed by its `Transfer-Encoding` alone, which §6.3
    /// has override it (deferred: #1165).
    Framing {
        transfer_encoding: Option<String>,
        content_length: Option<String>,
    },
}

impl S3Error {
    /// What a call that failed so got from the endpoint, for a text that wraps this error to
    /// say before it: "no answer" only where the error does not say the endpoint answered.
    pub(crate) fn got(&self) -> &'static str {
        match self {
            Self::UnusableReply(_) => "an unusable reply",
            _ => "no answer",
        }
    }
}

impl fmt::Display for S3Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Service {
                status,
                code,
                message,
                request_id,
            } => {
                write!(f, "S3 error response: HTTP {status}, {code}")?;
                if let Some(message) = message {
                    write!(f, ", message {message:?}")?;
                }
                write_request_id(f, request_id.as_deref())
            }
            Self::Unreadable {
                status,
                request_id,
                detail,
            } => {
                write!(f, "unreadable S3 response: HTTP {status}")?;
                write_request_id(f, request_id.as_deref())?;
                write!(f, ": {detail}")
            }
            Self::NoResponse { detail } => write!(f, "no response from the endpoint: {detail}"),
            Self::UnusableReply(fault) => write!(f, "{fault}"),
            Self::Timeout { phase, limit } => {
                write!(f, "the {phase} deadline of {limit:?} expired")
            }
            Self::RequestNotBuilt { detail } => {
                write!(f, "the request was not built, nothing was sent: {detail}")
            }
            Self::Body(e) => write!(f, "object body: {e}"),
        }
    }
}

fn write_request_id(f: &mut fmt::Formatter<'_>, request_id: Option<&str>) -> fmt::Result {
    match request_id {
        Some(id) => write!(f, ", x-amz-request-id {id}"),
        None => write!(f, ", no x-amz-request-id"),
    }
}

impl fmt::Display for ReplyFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unparsable { why } => write!(
                f,
                "the endpoint answered, but its reply cannot be read as an HTTP response: {why}"
            ),
            Self::BeforeRequest { status } => write!(
                f,
                "the endpoint answered HTTP {status} before the client had sent any of its request"
            ),
            Self::RequestCut { status, why } => write!(
                f,
                "the endpoint answered HTTP {status}, but the connection failed before the \
                 client had sent its whole request: {why}"
            ),
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(f, "code {code}"),
            Self::MissingInXml => write!(f, "an <Error> document without a <Code>"),
            Self::NoBody => write!(f, "no body"),
        }
    }
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Connect => "connect",
            Self::Operation => "operation",
            Self::BodyIdle => "body-idle",
            Self::Body => "body",
        })
    }
}

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SourceLength { declared, produced } => write!(
                f,
                "the PUT source yielded {produced} bytes against a declared length of {declared}"
            ),
            Self::SourceFailed { produced, detail } => write!(
                f,
                "the PUT source failed after yielding {produced} bytes: {detail}"
            ),
            Self::AcknowledgedEarly {
                declared,
                produced,
                request_id,
            } => {
                write!(
                    f,
                    "the endpoint acknowledged the PUT before its source had ended, when it had \
                     yielded {produced} of {declared} bytes"
                )?;
                write_request_id(f, request_id.as_deref())
            }
            Self::Transport {
                declared: Some(declared),
                received,
                detail,
            } => write!(
                f,
                "reading the body failed after {received} of {declared} bytes: {detail}"
            ),
            Self::Transport {
                declared: None,
                received,
                detail,
            } => write!(
                f,
                "reading the chunked body failed after {received} bytes: {detail}"
            ),
            Self::Malformed {
                received, detail, ..
            } => write!(
                f,
                "after {received} bytes of the body the endpoint sent bytes that are not its \
                 framing: {detail}"
            ),
            Self::Length { declared, received } => write!(
                f,
                "the body carried {received} bytes against a declared Content-Length of \
                 {declared}"
            ),
            Self::Overrun {
                declared,
                received,
                after,
            } => {
                write!(
                    f,
                    "the body ended where its framing says, after {received} bytes"
                )?;
                if let Some(declared) = declared {
                    write!(f, " of a declared Content-Length of {declared}")?;
                }
                write!(
                    f,
                    ", but the endpoint sent at least {after} more bytes after that end"
                )
            }
            Self::LengthUndeclared => write!(
                f,
                "the response declared neither a Content-Length nor chunked framing, so its end \
                 cannot be told from a cut"
            ),
            Self::Framing {
                transfer_encoding,
                content_length,
            } => write!(
                f,
                "the response's framing cannot mark where the object ends: Transfer-Encoding \
                 {transfer_encoding:?}, Content-Length {content_length:?}"
            ),
        }
    }
}

impl std::error::Error for S3Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Body(e) => Some(e),
            Self::UnusableReply(fault) => Some(fault),
            _ => None,
        }
    }
}

impl std::error::Error for ReplyFault {}

impl std::error::Error for BodyError {}
