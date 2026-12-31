//! What the S3 client reported, as the capability matrix's observations ([`matrix::Answer`]):
//! the one place `smoke` turns a client result into a fact the matrix judges.
//!
//! The invariant: **every fact handed to the matrix is one the client measured, and nothing is
//! filled in.** A status is the head's own (never "200" for "the SDK called it a success"), a
//! header is read only when the head carries exactly one line of it (a `Content-Length` as the
//! client itself reads one to frame the body), and a body is what arrived: whole, cut with what
//! came before the cut, or refused with why. A body that ended before its framing did, with
//! nothing the endpoint sent shown wrong, is cut, whichever verb it answers and whoever was
//! reading it, the client or the SDK: a lost connection is no fact about the answer. Bytes that
//! arrived and are not the body's framing are one, on every verb alike: an answer no S3 server
//! sends. Whether a PUT's source had ended when its answer came is the client's record of that
//! moment, never a guess from how the answer's body ended. A request that got no response head
//! is [`matrix::Answer::NoAnswer`], or [`matrix::Answer::UnusableReply`] when the endpoint
//! answered with something the client cannot take as one; the matrix judges neither. An S3 error's
//! document is reduced to its code with an empty body, the convention the matrix's own refusal
//! checks read (`crates/validate/src/matrix.rs`, `refusal`): the client keeps the code and
//! message of an `<Error>`, not its bytes.

use std::collections::BTreeMap;

use crate::matrix::{self, Arrived, Body, Listed, Response};
use crate::s3::{
    Answer, BodyCut, BodyError, BodyFailure, DeleteResult, ErrorCode, Fetched, Head, Listing,
    NoResult, Outcome, PutOutcome, S3Error, Seen, MAX_LISTING_PAGES,
};

/// A head's own facts: its status, the `ETag` and `Content-Range` it carries once each (a
/// repeated one is not read as its first line: [`Head::header`]), and the length its
/// `Content-Length` declares, read by the one rule the client frames a body by
/// ([`Head::content_length`]): the copies of one decimal length a head may carry (`0, 0`, or
/// the same length on two lines) declare that length, as they do to the client when it reads
/// the body. Lines that give no one length declare none here; the client has refused that
/// head's body already, as framing that cannot mark its end.
fn of_head(head: &Head) -> Response {
    let mut response = Response::new(head.status);
    response.etag = head.header("etag").map(str::to_owned);
    response.content_range = head.header("content-range").map(str::to_owned);
    response.content_length = head.content_length();
    response
}

/// An answer kept whole ([`Answer`]): its head, and its body as [`Outcome`] reads it against
/// the status.
pub(super) fn of_answer(answer: &Answer) -> Response {
    let mut response = of_head(&answer.head);
    response.body = match &answer.outcome {
        Outcome::Success { body } if body.is_empty() => Body::Empty,
        Outcome::Success { body } => Body::Bytes(body.to_vec()),
        Outcome::Error { code, .. } => {
            response.error_code = Some(code.clone());
            Body::Empty
        }
        Outcome::Unreadable { detail, .. } => Body::Unreadable {
            why: detail.clone(),
        },
        Outcome::BodyFailed(failure) => of_body_failure(failure),
    };
    response
}

/// A body the client buffers that could not be read whole. A deadline, a cut and the budget
/// each leave the body unseen past a count; framing that cannot mark the end, bytes that
/// arrived where framing was due and are not framing, and bytes past the end the framing
/// marks, are an answer no S3 server sends, so not the body its status calls for.
fn of_body_failure(failure: &BodyFailure) -> Body {
    let why = failure.to_string();
    match failure {
        BodyFailure::Timeout { received, .. }
        | BodyFailure::Transport { received, .. }
        | BodyFailure::OverBudget { received } => Body::Cut {
            arrived: Arrived::Count(*received),
            why,
        },
        BodyFailure::Framing { .. }
        | BodyFailure::Malformed { .. }
        | BodyFailure::Overrun { .. } => Body::Unreadable { why },
    }
}

/// A call that reports an [`Answer`] (HEAD, a probe), or the client's error when none arrived.
pub(super) fn answered(result: Result<Answer, S3Error>) -> matrix::Answer {
    match result {
        Ok(answer) => matrix::Answer::Response(of_answer(&answer)),
        Err(e) => of_error(e, &Seen::default()),
    }
}

/// An [`S3Error`], with what its call saw of a response beside it (`seen`: nothing, for a verb
/// that reports its answer whole and so has an error only when none arrived).
/// [`S3Error::Service`] and [`S3Error::Unreadable`] carry a response. An unreadable one is a body
/// the SDK could not buffer, and the client's words for it do not say why; `seen` does. A body
/// that ended before its framing did, with nothing the endpoint sent shown wrong ([`BodyCut`]:
/// its connection closed or failed, or the client lost it), is cut, with the count of what
/// arrived first ([`of_cut`]): no fact about the answer, so nothing the matrix can call wrong.
/// Any other is a body that arrived and is not one the status calls for (framing that cannot
/// mark its end, bytes that are not framing where framing was due, a byte of body on a PUT's or
/// a DELETE's success, bytes after its end, a document that is not one). A deadline that
/// expired once the head had arrived carries a response too: the SDK's operation deadline
/// covers the body it buffers for a PUT or a DELETE, so a server that sends a head and then
/// stalls ends as [`S3Error::Timeout`], and the head it sent is still its answer
/// ([`cut_after`]). A reply the client could not take as a response
/// ([`S3Error::UnusableReply`]) has no head either, and is told apart from no answer. Every other
/// variant, and a deadline with no head recorded, is a call that got no head to judge (no
/// connection, a deadline before the head, a request never sent), or the client's own source
/// failing, which says nothing of the server.
fn of_error(e: S3Error, seen: &Seen) -> matrix::Answer {
    let head = seen.head.as_ref();
    let at = |status: u16| {
        let mut response = head.map(of_head).unwrap_or_else(|| Response::new(status));
        response.status = status;
        response
    };
    match (e, head) {
        (S3Error::Service { status, code, .. }, _) => {
            matrix::Answer::Response(at(status).with_error_code(code).with_body(Body::Empty))
        }
        (S3Error::Unreadable { status, detail, .. }, _) => {
            let body = match &seen.cut {
                Some(cut) => of_cut(cut),
                None => Body::Unreadable { why: detail },
            };
            matrix::Answer::Response(at(status).with_body(body))
        }
        (deadline @ S3Error::Timeout { .. }, Some(head)) => cut_after(head, &deadline),
        (reply @ S3Error::UnusableReply(_), _) => matrix::Answer::UnusableReply {
            why: reply.to_string(),
        },
        (other, _) => matrix::Answer::NoAnswer {
            why: other.to_string(),
        },
    }
}

/// A body the SDK was buffering that ended before its framing did ([`BodyCut`]): cut after the
/// bytes the client counted, as a body the client reads itself is when it ends so
/// ([`of_body_failure`]). The matrix reads a cut after no byte as an answer whose end was not
/// seen, and one after any byte as the body those bytes are.
fn of_cut(cut: &BodyCut) -> Body {
    Body::Cut {
        arrived: Arrived::Count(cut.received),
        why: cut.to_string(),
    }
}

/// `head`, whose body `deadline` cut off before the SDK had read it whole. The SDK does not
/// say how many body bytes came before the deadline, so none is claimed: the count is the
/// zero the client can vouch for, which the matrix reads as a body not seen (no check takes
/// it for bytes that arrived, `matrix.rs`'s `no_body` and `object_bytes`). The head's own
/// facts, its status and its headers, are judged as any head's.
fn cut_after(head: &Head, deadline: &S3Error) -> matrix::Answer {
    matrix::Answer::Response(of_head(head).with_body(Body::Cut {
        arrived: Arrived::Count(0),
        why: format!(
            "{deadline} after the {} head arrived, before its body was read whole",
            head.status
        ),
    }))
}

/// A PUT, and whether its request body had ended when the answer arrived: the matrix's
/// `PutObject` exercise. A success is read from its head, which the client records for every
/// response ([`crate::s3::S3Client::put_object_seen`]); a success the client refuses as
/// [`BodyError::AcknowledgedEarly`] is that head too.
///
/// Whether the body had ended is the client's own record of the moment the head arrived
/// ([`Seen::source_ended`]), whatever the call's outcome and however the answer's body then
/// ended: read whole, refused, cut by its connection, or never, a deadline ending the wait. So
/// a 2xx that came early is early for the matrix on every one of those paths, which calls it
/// `protocol` (`matrix.rs`, `required`); none of them is given an ended body it did not have.
/// A head with no such record beside it is not called ended either: nothing then shows the
/// body had ended first, which is how the client reads a success with no record
/// (`crate::s3`'s `Upload::acknowledged_early`). With no head there is no answer, and the
/// matrix never reads the flag.
pub(super) fn put(result: Result<PutOutcome, S3Error>, seen: &Seen) -> (matrix::Answer, bool) {
    let ended = seen.source_ended == Some(true);
    let answer = match (result, &seen.head) {
        (Ok(_) | Err(S3Error::Body(BodyError::AcknowledgedEarly { .. })), Some(head)) => {
            matrix::Answer::Response(of_head(head))
        }
        (Ok(_), None) => matrix::Answer::NoAnswer {
            why: "the PUT reported a success, but no response head was recorded".to_string(),
        },
        (Err(e), _) => of_error(e, seen),
    };
    (answer, ended)
}

/// A single-object DELETE: a success read from its head
/// ([`crate::s3::S3Client::delete_object_seen`]), an error as [`of_error`] reads it.
pub(super) fn deleted(result: Result<(), S3Error>, seen: &Seen) -> matrix::Answer {
    match (result, &seen.head) {
        (Ok(()), Some(head)) => matrix::Answer::Response(of_head(head)),
        (Ok(()), None) => matrix::Answer::NoAnswer {
            why: "the DELETE reported a success, but no response head was recorded".to_string(),
        },
        (Err(e), _) => of_error(e, seen),
    }
}

/// A GET of any form ([`Fetched`]) whose answer may carry at most `most` bytes: the object, or
/// the span asked. A 2xx's body is read to its end under the client's body deadlines, and what
/// arrived is kept: whole, or cut with every byte that came before the cut, so a wrong byte is
/// never hidden by a cut that followed it. Bytes past the end the framing marks, bytes that are
/// not framing where framing was due, and framing that cannot mark the object's end, are not
/// the object's bytes ([`of_object_failure`]).
///
/// What is held is bounded by `most`, not by what the endpoint sends: once more than `most`
/// bytes have arrived the body is read no further and dropped, which closes its connection, and
/// the first `most + 1` bytes are kept as a body cut there. That is the evidence the matrix
/// judges: it is longer than anything the answer may carry, so no check can take it for the
/// object (`integrity`), and nothing in it is made up.
pub(super) async fn fetched(result: Result<Fetched, S3Error>, most: u64) -> matrix::Answer {
    let (head, body) = match result {
        Err(e) => return of_error(e, &Seen::default()),
        Ok(Fetched::Other(answer)) => return matrix::Answer::Response(of_answer(&answer)),
        Ok(Fetched::Object { head, body }) => (head, body),
    };
    let mut response = of_head(&head);
    response.body = match body {
        Err(e) => of_object_failure(S3Error::Body(e), Vec::new()),
        Ok(mut object) => {
            // One byte past `most` is enough to show the body runs past it. `smoke` asks at most
            // 64 KiB; a `most` that does not fit a `usize` leaves the bound at `usize::MAX`.
            let keep = usize::try_from(most).map_or(usize::MAX, |most| most.saturating_add(1));
            let mut held = Vec::new();
            loop {
                match object.next_piece().await {
                    Ok(Some(piece)) => {
                        let room = keep - held.len();
                        held.extend_from_slice(&piece[..piece.len().min(room)]);
                        if held.len() == keep {
                            break Body::Cut {
                                arrived: Arrived::Bytes(held),
                                why: format!(
                                    "the body ran past the {most} bytes this answer may carry, \
                                     and was read no further"
                                ),
                            };
                        }
                    }
                    Ok(None) => break Body::Bytes(held),
                    Err(e) => break of_object_failure(e, held),
                }
            }
        }
    };
    matrix::Answer::Response(response)
}

/// A streamed object body that failed with `e` after `held` had arrived, as the body the matrix
/// judges. Three failures are bytes the endpoint sent, which no S3 server sends, so the body is
/// not the object's bytes: bytes past the end the framing marks, bytes that are not framing
/// where framing was due, and a head whose framing cannot mark the object's end. Every other
/// failure (a deadline, a connection that closed or failed, a body the client itself lost)
/// leaves the end unseen: a cut, with every byte that came before it, so that a wrong byte among
/// them is still judged.
fn of_object_failure(e: S3Error, held: Vec<u8>) -> Body {
    let why = e.to_string();
    match e {
        S3Error::Body(
            BodyError::Overrun { .. }
            | BodyError::Malformed { .. }
            | BodyError::Framing { .. }
            | BodyError::LengthUndeclared,
        ) => Body::Unreadable { why },
        _ => Body::Cut {
            arrived: Arrived::Bytes(held),
            why,
        },
    }
}

/// A listing being followed page by page, each page looked at before the next is asked for
/// ([`Pages::add`]). The answer it ends with stands as one response: the status of the page
/// that ended it, and the entries of every page read up to it, together.
#[derive(Debug)]
pub(super) struct Pages {
    /// What the listing should name: every key the run wrote under the prefix, each once, with
    /// its size (the exercise's own `expected`).
    expected: Vec<Listed>,
    entries: Vec<Listed>,
    read: usize,
}

/// What a listing being followed does after one more page.
#[derive(Debug)]
pub(super) enum Paged {
    /// Ask for the next page, continuing from this.
    Next(String),
    /// The listing has its answer; no page follows.
    Answer(matrix::Answer),
}

impl Pages {
    /// A listing that should name `expected` and nothing else, before its first page.
    pub(super) fn new(expected: Vec<Listed>) -> Self {
        Self {
            expected,
            entries: Vec::new(),
            read: 0,
        }
    }

    /// The last key the pages so far have listed, if any, which the client holds the next page
    /// to: a page that lists a key sorting before it is refused as no page of this listing, so
    /// [`Pages::add`] takes it as a page with no listing in it.
    pub(super) fn last_key(&self) -> Option<&str> {
        self.entries.last().map(|entry| entry.key.as_str())
    }

    /// One more page, as the client read it with what the next page would continue from. The
    /// listing goes on only from a `200` page that names a continuation and whose entries, with
    /// every earlier page's, still agree with what it should name ([`Pages::disagrees`]). Any
    /// other page ends it, and is its answer at once, before another page can be asked for: a
    /// page with no listing in it is that page's answer, read whole; a page whose status is not
    /// `200` is the listing's status (the client reads a listing only from a 2xx, so that is a
    /// 2xx other than the one the listing rows define); entries that already disagree are the
    /// listing the matrix compares, the pages read so far, which no later page could make
    /// match. So no later page, no failure of one and no page limit can lose those facts, and no
    /// request follows them. A listing that still agrees and is still truncated after
    /// [`MAX_LISTING_PAGES`] pages has no answer the matrix can judge, and none is made up for
    /// it. A key the pages have not listed yet is no disagreement: a later page may list it, so
    /// only the last page decides that one.
    pub(super) fn add(&mut self, page: Result<(Listing, Option<String>), NoResult>) -> Paged {
        self.read += 1;
        let (listing, next) = match page {
            Ok(page) => page,
            Err(cause) => return Paged::Answer(no_result(cause)),
        };
        let (status, entries) = match status_and_entries(listing, self.read) {
            Ok(read) => read,
            Err(why) => return Paged::Answer(matrix::Answer::NoAnswer { why }),
        };
        self.entries.extend(entries);
        match next {
            Some(next) if status == 200 && !self.disagrees() => {
                if self.read < MAX_LISTING_PAGES {
                    Paged::Next(next)
                } else {
                    Paged::Answer(matrix::Answer::NoAnswer {
                        why: format!(
                            "the listing was still truncated after {MAX_LISTING_PAGES} pages, \
                             so no page ended it"
                        ),
                    })
                }
            }
            _ => {
                let entries = std::mem::take(&mut self.entries);
                Paged::Answer(matrix::Answer::Response(
                    Response::new(status).with_body(Body::Listing(entries)),
                ))
            }
        }
    }

    /// Whether the entries read so far already show that the listing cannot be what it should
    /// name, whatever later pages hold: one of them is not an expected entry (a key the run
    /// never wrote, or one it wrote listed with another size), or one is listed more often
    /// than it is expected, on one page or across pages. That is the matrix's own listing rule
    /// (`crate::matrix`'s `listing`: the entries listed are exactly the ones expected) read on
    /// the pages so far: entries a later page adds can only fill in what is still missing,
    /// never take an entry back, so once these hold no listing can match.
    fn disagrees(&self) -> bool {
        let mut unlisted: BTreeMap<&Listed, usize> = BTreeMap::new();
        for want in &self.expected {
            *unlisted.entry(want).or_default() += 1;
        }
        self.entries
            .iter()
            .any(|entry| match unlisted.get_mut(entry) {
                Some(left) if *left > 0 => {
                    *left -= 1;
                    false
                }
                _ => true,
            })
    }
}

/// Page `read` of a listing, as the client read it: its head's status, and its entries. The
/// client reports a page it read with that page's head, and only it.
fn status_and_entries(listing: Listing, read: usize) -> Result<(u16, Vec<Listed>), String> {
    let Some(status) = listing.pages.first().map(|head| head.status) else {
        return Err(format!(
            "listing page {read} was read with no head recorded"
        ));
    };
    let entries = listing
        .entries
        .into_iter()
        .map(|entry| Listed {
            key: entry.key,
            size: entry.size,
        })
        .collect();
    Ok((status, entries))
}

/// A listing's first page, read once and never followed (the occupied-prefix guard's): the
/// answer the matrix judges, as [`Pages`] ends a listing on a page it does not follow (that
/// page's status and its entries), and, when the page held a listing, its entries and whether
/// it says more keys follow; when it held none, why.
pub(super) fn single_page(
    page: Result<(Listing, Option<String>), NoResult>,
) -> (matrix::Answer, Result<(Vec<Listed>, bool), String>) {
    let (listing, next) = match page {
        Ok(page) => page,
        Err(cause) => {
            let why = cause.to_string();
            return (no_result(cause), Err(why));
        }
    };
    match status_and_entries(listing, 1) {
        Ok((status, entries)) => (
            matrix::Answer::Response(
                Response::new(status).with_body(Body::Listing(entries.clone())),
            ),
            Ok((entries, next.is_some())),
        ),
        Err(why) => (matrix::Answer::NoAnswer { why: why.clone() }, Err(why)),
    }
}

/// A bulk delete: the `<DeleteResult>` as the matrix reads one (the keys under `<Deleted>`, and
/// each `<Error>` row with its code), or the answer that held none.
pub(super) fn delete_result(result: Result<DeleteResult, NoResult>) -> matrix::Answer {
    match result {
        Ok(result) => {
            let document = matrix::DeleteResult {
                deleted: result.deleted().map(str::to_owned).collect(),
                errors: result
                    .errors()
                    .map(|error| matrix::DeleteFailure {
                        key: error.key.clone(),
                        // The row's `<Code>` as sent; a row without one, described.
                        code: match &error.code {
                            ErrorCode::Code(code) => code.clone(),
                            other => other.to_string(),
                        },
                    })
                    .collect(),
            };
            matrix::Answer::Response(of_head(&result.head).with_body(Body::DeleteResult(document)))
        }
        Err(cause) => no_result(cause),
    }
}

/// Why a verb that reads a document has none: no answer, or the answer that held none.
fn no_result(cause: NoResult) -> matrix::Answer {
    match cause {
        NoResult::NoAnswer(e) => of_error(e, &Seen::default()),
        NoResult::Answered(answer) => matrix::Answer::Response(of_answer(&answer)),
    }
}

#[cfg(test)]
mod tests {
    //! A PUT's or a DELETE's answer whose head arrives and whose body never does, over a real
    //! loopback socket and the real client. The client buffers those bodies through the SDK,
    //! whose operation deadline is the only one on them: 15 minutes by default, which is what
    //! the binary runs with, so `tests/smoke_loopback.rs`'s relay legs cannot reach it. Here the
    //! client gets a deadline of one second, and the answer goes on to the matrix as `smoke`
    //! hands it on (`smoke.rs`, `Smoke::object` and `Smoke::delete_one`).
    //!
    //! And an answer whose connection closes before its body's end, with what the client
    //! recorded of the cut beside it ([`Seen`]): the count of body bytes that came first, which
    //! the relay legs see only through the run's verdict.
    //!
    //! And a PUT answered while its upload is still under way. The binary cannot be shown one
    //! either: `smoke` writes at most 64 KiB an object, which the client has handed to its
    //! socket whole before any answer can come back, so its source has always ended by then.
    //! Here the source gives half of what it declared and then nothing more.

    use std::ffi::OsString;
    use std::net::SocketAddr;
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::{stream, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::matrix::{classify, Exercise, FailureClass, Operation, Profile, RowResult};
    use crate::s3::{Deadlines, PutSource, S3Client};

    /// A `500` head declaring 100 bytes of body, none of which is ever sent.
    const HEAD_500: &[u8] = b"HTTP/1.1 500 Internal Server Error\r\n\
        x-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n\
        Content-Type: application/xml\r\nContent-Length: 100\r\n\r\n";

    /// A loopback endpoint for one request: it reads the request's head, writes `head` (when
    /// there is one), and then sends nothing more, holding the connection open until the
    /// client closes it.
    async fn stalling(head: Option<&'static [u8]>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.expect("accept");
            let mut seen = Vec::new();
            while !seen.ends_with(b"\r\n\r\n") {
                seen.push(peer.read_u8().await.expect("a whole request head"));
            }
            if let Some(head) = head {
                peer.write_all(head).await.expect("write the head");
            }
            // Whatever else the client sends (a PUT's body) is read and dropped, until it
            // closes the connection.
            let mut sink = [0u8; 4096];
            while matches!(peer.read(&mut sink).await, Ok(n) if n > 0) {}
        });
        addr
    }

    /// The gateway's answer to a PUT, framed chunked: a `200` with a strong `ETag`, a head the
    /// `PutObject` row passes, before any byte of its body.
    const HEAD_200_CHUNKED: &[u8] = b"HTTP/1.1 200 OK\r\n\
        x-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n\
        ETag: \"d41d8cd98f00b204e9800998ecf8427e\"\r\nTransfer-Encoding: chunked\r\n\r\n";

    /// A `503` head declaring 10 bytes of body.
    const HEAD_503: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\n\
        x-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n\
        Content-Type: application/xml\r\nContent-Length: 10\r\n\r\n";

    /// A loopback endpoint for one request: it reads the request whole (its head, then the
    /// body its `Content-Length` declares), writes `head` and then `after`, and closes.
    async fn answering(head: &'static [u8], after: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.expect("accept");
            let mut seen = Vec::new();
            while !seen.ends_with(b"\r\n\r\n") {
                seen.push(peer.read_u8().await.expect("a whole request head"));
            }
            let request = String::from_utf8_lossy(&seen).to_ascii_lowercase();
            assert!(
                !request.contains("\r\ntransfer-encoding:"),
                "the client framed its request chunked; this endpoint reads a Content-Length body"
            );
            let length: usize = request
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |length| {
                    length.trim().parse().expect("a numeric Content-Length")
                });
            let mut body = vec![0u8; length];
            peer.read_exact(&mut body)
                .await
                .expect("a whole request body");
            peer.write_all(head).await.expect("write the head");
            peer.write_all(after).await.expect("write what follows it");
            // The request was read whole, so this closes the connection cleanly behind the
            // answer.
            let _ = peer.shutdown().await;
        });
        addr
    }

    /// A loopback endpoint for one request: it reads the request's head and no further, writes
    /// `head` and then `after`, and closes its side behind them: an answer sent before the
    /// upload was read. What the client still sends is read and dropped until it closes, so
    /// the close reaches the client as an end of the answer, never as a reset.
    async fn answering_early(head: &'static [u8], after: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (peer, _) = listener.accept().await.expect("accept");
            let (mut from_client, mut to_client) = peer.into_split();
            let mut seen = Vec::new();
            while !seen.ends_with(b"\r\n\r\n") {
                seen.push(from_client.read_u8().await.expect("a whole request head"));
            }
            to_client.write_all(head).await.expect("write the head");
            to_client
                .write_all(after)
                .await
                .expect("write what follows it");
            let _ = to_client.shutdown().await;
            let mut sink = [0u8; 4096];
            while matches!(from_client.read(&mut sink).await, Ok(n) if n > 0) {}
        });
        addr
    }

    /// The client `smoke` uses, for `addr`, with an operation deadline of one second.
    fn client(addr: SocketAddr) -> S3Client {
        let endpoint = format!("http://{addr}");
        let pairs = [
            ("--endpoint", endpoint.as_str()),
            ("--region", "us-east-1"),
            ("--bucket", "validate"),
            ("--scenario", "smoke"),
            ("--duration", "1s"),
            ("--workers", "1"),
            ("--seed", "939"),
            ("--out", "unused"),
            ("--run-id", "observe-deadline"),
            ("--driver-placement", "loopback"),
        ];
        let args: Vec<String> = pairs
            .iter()
            .flat_map(|(flag, value)| [flag.to_string(), value.to_string()])
            .collect();
        let lookup = |name: &str| -> Option<OsString> {
            match name {
                "AWS_ACCESS_KEY_ID" => Some("AKIAIOSFODNN7EXAMPLE".into()),
                "AWS_SECRET_ACCESS_KEY" => Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
                _ => None,
            }
        };
        let config = crate::resolve_config(&args, &lookup).expect("the configuration resolves");
        S3Client::with_deadlines(
            &config,
            Deadlines {
                connect: Duration::from_secs(5),
                operation: Duration::from_secs(1),
                body_idle: Duration::from_secs(5),
                body: Duration::from_secs(5),
            },
        )
    }

    /// The profile an untagged build selects, as `smoke` selects it.
    fn profile() -> &'static Profile {
        matrix::select_reported(matrix::PROFILES, "0.0.0+git.0123abc").expect("a profile")
    }

    fn result_of(exercise: &Exercise) -> RowResult {
        let row = profile()
            .row(exercise.operation())
            .expect("the profile declares the row");
        classify(row, exercise)
    }

    /// An empty PUT, as `smoke` sends its first object.
    async fn put_empty(client: &S3Client) -> (Result<PutOutcome, S3Error>, Seen) {
        let none: Vec<Result<Bytes, std::io::Error>> = Vec::new();
        client
            .put_object_seen("observe/0", PutSource::new(0, stream::iter(none)))
            .await
    }

    /// A PUT whose upload is still under way when any answer comes: its source gives four of
    /// the eight bytes it declared, and then nothing more.
    async fn put_unfinished(client: &S3Client) -> (Result<PutOutcome, S3Error>, Seen) {
        let half = stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"half"))]);
        let source = PutSource::new(8, half.chain(stream::pending()));
        client.put_object_seen("observe/8", source).await
    }

    /// The row's result for a PUT as `smoke` judges one, and whether its request body had
    /// ended, as handed to the matrix.
    fn put_result(result: Result<PutOutcome, S3Error>, seen: &Seen) -> (RowResult, bool) {
        let (answer, ended) = put(result, seen);
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        (result_of(&exercise), ended)
    }

    /// A `200` with a strong `ETag` that arrives while the upload is under way, and whose body
    /// then never comes: the deadline ends the wait, and the head is still an early one. The
    /// matrix is told what the client recorded when the head arrived, not that the body had
    /// ended, and calls the answer `protocol`.
    #[tokio::test]
    async fn a_put_answered_200_early_whose_body_never_comes_is_still_early() {
        let client = client(stalling(Some(HEAD_200_CHUNKED)).await);
        let (result, seen) = put_unfinished(&client).await;
        assert!(
            matches!(result, Err(S3Error::Timeout { .. })),
            "the deadline did not end the PUT: {result:?}"
        );
        assert_eq!(seen.head.as_ref().map(|head| head.status), Some(200));
        assert_eq!(
            seen.source_ended,
            Some(false),
            "what the client recorded as the head arrived: {seen:?}"
        );
        let (result, ended) = put_result(result, &seen);
        assert!(!ended, "the matrix was told the request body had ended");
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 200 before the request body had ended")
            ),
            "{result:?}"
        );
    }

    /// The other side of that line: the same head and the same stall, after an upload that had
    /// ended. Nothing that arrived is wrong, and the body's end was not seen: unproved, and
    /// neither early nor a pass.
    #[tokio::test]
    async fn a_put_answered_200_on_time_whose_body_never_comes_is_cut_not_early() {
        let client = client(stalling(Some(HEAD_200_CHUNKED)).await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Timeout { .. })),
            "the deadline did not end the PUT: {result:?}"
        );
        assert_eq!(seen.source_ended, Some(true), "{seen:?}");
        let (result, ended) = put_result(result, &seen);
        assert!(ended, "the matrix was told the request body had not ended");
        assert!(
            matches!(
                &result,
                RowResult::Unsettled { why } if why.starts_with("200 cut off after the head")
            ),
            "{result:?}"
        );
    }

    /// An early `200` is early however its body then ends: whole, cut by its connection before
    /// the terminal chunk, or with bytes that are not chunk framing.
    #[tokio::test]
    async fn a_put_answered_200_early_is_early_however_its_body_ends() {
        for (after, how) in [
            (&b"0\r\n\r\n"[..], "whole"),
            (&b""[..], "cut before its terminal chunk"),
            (&b"zz\r\n"[..], "with bytes that are not framing"),
        ] {
            let client = client(answering_early(HEAD_200_CHUNKED, after).await);
            let (result, seen) = put_unfinished(&client).await;
            assert_eq!(
                seen.source_ended,
                Some(false),
                "a body {how}: what the client recorded as the head arrived: {result:?} {seen:?}"
            );
            let (result, ended) = put_result(result, &seen);
            assert!(
                !ended,
                "a body {how}: the matrix was told the body had ended"
            );
            assert!(
                matches!(
                    &result,
                    RowResult::Fatal {
                        class: FailureClass::Protocol,
                        detail,
                    } if detail.contains("answered 200 before the request body had ended")
                ),
                "a body {how}: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_put_answered_500_whose_body_never_comes_is_protocol_not_no_answer() {
        let client = client(stalling(Some(HEAD_500)).await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Timeout { .. })),
            "the deadline did not end the PUT: {result:?}"
        );
        assert_eq!(seen.head.as_ref().map(|head| head.status), Some(500));
        assert_eq!(seen.cut, None, "a deadline is no cut by the connection");
        let (answer, ended) = put(result, &seen);
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 500")
            ),
            "{result:?} for {exercise:?}"
        );
    }

    #[tokio::test]
    async fn a_delete_answered_500_whose_body_never_comes_is_protocol_not_no_answer() {
        let client = client(stalling(Some(HEAD_500)).await);
        let (result, seen) = client.delete_object_seen("observe/0").await;
        assert!(
            matches!(result, Err(S3Error::Timeout { .. })),
            "the deadline did not end the DELETE: {result:?}"
        );
        assert_eq!(seen.head.as_ref().map(|head| head.status), Some(500));
        let exercise = Exercise::DeleteObject {
            key: "observe/0".to_owned(),
            answer: deleted(result, &seen),
            follow_ups: Vec::new(),
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 500")
            ),
            "{result:?} for {exercise:?}"
        );
    }

    /// The other side of the line: a deadline before any head is no answer, and the matrix
    /// gives it no verdict.
    #[tokio::test]
    async fn a_put_with_no_head_before_the_deadline_is_still_no_answer() {
        let client = client(stalling(None).await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Timeout { .. })),
            "the deadline did not end the PUT: {result:?}"
        );
        assert_eq!(
            seen,
            Seen::default(),
            "something of a response was recorded"
        );
        let (answer, ended) = put(result, &seen);
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        let result = result_of(&exercise);
        assert!(
            matches!(result, RowResult::NoAnswer { .. }),
            "{result:?} for {exercise:?}"
        );
        assert_eq!(exercise.operation(), Operation::PutObject);
    }

    /// The upload was read whole, the head is one the row passes, and the connection closes
    /// before the terminal chunk of a body that is empty so far. The client's outcome is the
    /// one it gives a body that arrived and is wrong; what it recorded beside it says this one
    /// was cut, after no byte, and the row is left unproved, not failed.
    #[tokio::test]
    async fn a_put_answered_200_whose_connection_closes_before_its_last_chunk_is_cut() {
        let client = client(answering(HEAD_200_CHUNKED, b"").await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Unreadable { status: 200, .. })),
            "the PUT's outcome: {result:?}"
        );
        assert_eq!(seen.head.as_ref().map(|head| head.status), Some(200));
        assert_eq!(
            seen.cut.as_ref().map(|cut| cut.received),
            Some(0),
            "the cut the client recorded: {seen:?}"
        );
        let (answer, ended) = put(result, &seen);
        assert!(ended, "the request body had ended before the answer");
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Unsettled { why } if why.starts_with("200 cut off after the head")
            ),
            "{result:?} for {exercise:?}"
        );
    }

    /// The same head, followed by bytes that are not chunk framing: those arrived, so the
    /// client records no cut, and the answer is the body it is not.
    #[tokio::test]
    async fn a_put_answered_200_with_chunk_framing_that_is_not_one_is_protocol() {
        let client = client(answering(HEAD_200_CHUNKED, b"zz\r\n").await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Unreadable { status: 200, .. })),
            "the PUT's outcome: {result:?}"
        );
        assert_eq!(seen.cut, None, "bytes that arrived are no cut");
        let (answer, ended) = put(result, &seen);
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 200 with a body")
            ),
            "{result:?} for {exercise:?}"
        );
    }

    /// A cut keeps what came before it: four of an error body's ten declared bytes are counted,
    /// and the head they followed is still judged, a `503` the row does not define.
    #[tokio::test]
    async fn a_put_answered_503_whose_body_the_connection_cuts_keeps_its_count_and_its_status() {
        let client = client(answering(HEAD_503, b"<Err").await);
        let (result, seen) = put_empty(&client).await;
        assert!(
            matches!(result, Err(S3Error::Unreadable { status: 503, .. })),
            "the PUT's outcome: {result:?}"
        );
        assert_eq!(
            seen.cut.as_ref().map(|cut| cut.received),
            Some(4),
            "the cut the client recorded: {seen:?}"
        );
        let (answer, ended) = put(result, &seen);
        assert!(
            matches!(
                &answer,
                matrix::Answer::Response(Response {
                    status: 503,
                    body: Body::Cut {
                        arrived: Arrived::Count(4),
                        ..
                    },
                    ..
                })
            ),
            "{answer:?}"
        );
        let exercise = Exercise::PutObject {
            answer,
            request_body_ended: ended,
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 503")
            ),
            "{result:?} for {exercise:?}"
        );
    }

    /// A DELETE reports a cut the same way, and its head is still judged: a `200` where the
    /// row defines `204`.
    #[tokio::test]
    async fn a_delete_answered_200_whose_connection_closes_mid_body_is_cut_and_still_a_200() {
        let client = client(answering(HEAD_200_CHUNKED, b"").await);
        let (result, seen) = client.delete_object_seen("observe/0").await;
        assert!(
            matches!(result, Err(S3Error::Unreadable { status: 200, .. })),
            "the DELETE's outcome: {result:?}"
        );
        assert_eq!(
            seen.cut.as_ref().map(|cut| cut.received),
            Some(0),
            "the cut the client recorded: {seen:?}"
        );
        let answer = deleted(result, &seen);
        assert!(
            matches!(
                &answer,
                matrix::Answer::Response(Response {
                    status: 200,
                    body: Body::Cut { .. },
                    ..
                })
            ),
            "{answer:?}"
        );
        let exercise = Exercise::DeleteObject {
            key: "observe/0".to_owned(),
            answer,
            follow_ups: Vec::new(),
        };
        let result = result_of(&exercise);
        assert!(
            matches!(
                &result,
                RowResult::Fatal {
                    class: FailureClass::Protocol,
                    detail,
                } if detail.contains("answered 200; the row defines 204")
            ),
            "{result:?} for {exercise:?}"
        );
    }
}
