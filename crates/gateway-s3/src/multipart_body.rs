//! An UploadPart body as it comes off the transport (#1194): the raw request body, held to two
//! rules before anything de-frames or stages it, so that what the client did wrong reaches it as
//! a client error (`400`), never as a gateway fault (`500`, logged as one).
//!
//! * **A body that sends nothing for [`PART_BODY_IDLE`] fails** with
//!   [`PartBodyError::Stalled`] (`400 RequestTimeout`). The bound is measured on the transport:
//!   from the moment a read finds no byte waiting until one arrives. So it bounds how long a part
//!   waits on a client that has gone quiet, and never cuts off one that keeps sending, however
//!   slowly. Measured anywhere past the transport it would: an `aws-chunked` chunk is de-framed
//!   only once all of it has arrived (`streaming`, `Decoder::next_chunk`), so one chunk can take
//!   far longer than the bound to arrive while its bytes never stop. Time the part spends not
//!   reading (staging a chunk) is not counted, an empty piece does not count as sending, and an
//!   answer the waiting read only sees at or past the bound is as late as none, as staging
//!   judges its own reads (`wyrd_core::multipart::stage`, *The body*).
//! * **A transport that fails is a torn body**, [`PartBodyError::Torn`] (`400 IncompleteBody`):
//!   fewer bytes than the `Content-Length`, or `chunked` framing that is malformed or stops
//!   before its last chunk. That is the answer the other multipart verbs give the same failure
//!   (`multipart::intact_body`).
//!
//! On the `aws-chunked` path the decoder reads this stream, and it hands a failure of its source
//! on wrapped as [`streaming::IncompleteBody`](crate::streaming::IncompleteBody), with this
//! module's error as the wrapper's direct source. The error classifier looks for a
//! [`PartBodyError`] in exactly those two places, the error itself and that wrapper's source
//! (`error::classify`), so a quiet `aws-chunked` client is answered `RequestTimeout` too, and an
//! error that carries one only further down its chain is answered as itself.
//!
//! The bound is read on the runtime's clock and timer. It owns no lifecycle another clock
//! writes (ADR-0009): it paces one request's wait on its transport, and no record carries it.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use wyrd_traits::{BoxError, Result};

/// How long an UploadPart body may send nothing before it fails: 30 s, the ceiling the D server
/// puts on one request handler (`crates/server/src/dserver.rs`, `DEFAULT_REQUEST_TIMEOUT`). A
/// client that sends nothing holds one of its upload's in-flight slots, and the part's lease
/// renewals keep the reaper from judging the upload idle, so this bound is what ends such a
/// part.
pub(crate) const PART_BODY_IDLE: Duration = Duration::from_secs(30);

/// Why an UploadPart body failed on the transport.
#[derive(Debug)]
pub(crate) enum PartBodyError {
    /// The client sent nothing for `idle` while the part waited on it.
    Stalled {
        /// The bound it passed.
        idle: Duration,
    },
    /// The transport ended the body in error before its end.
    Torn(BoxError),
}

impl fmt::Display for PartBodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stalled { idle } => {
                write!(f, "the part body sent nothing for {} ms", idle.as_millis())
            }
            Self::Torn(_) => write!(f, "the part body did not arrive whole"),
        }
    }
}

impl std::error::Error for PartBodyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stalled { .. } => None,
            Self::Torn(cause) => Some(cause.as_ref()),
        }
    }
}

/// The raw body of an UploadPart, held to the module's two rules. Its pieces pass through
/// unchanged. After an error, or the end, it yields nothing more and never polls the transport
/// again. `Unpin` whenever the transport stream is, as the seam asks of a body.
pub(crate) struct PartBody<S> {
    raw: S,
    idle: Duration,
    /// The bound of the read now waiting, armed when that read first found nothing (no piece
    /// waiting, or an empty one); `None` while no read waits.
    stall: Option<Pin<Box<tokio::time::Sleep>>>,
    ended: bool,
}

impl<S> PartBody<S> {
    /// `raw`, failing once it sends nothing for `idle` while a read waits on it.
    pub(crate) fn new(raw: S, idle: Duration) -> Self {
        Self {
            raw,
            idle,
            stall: None,
            ended: false,
        }
    }

    /// The bound of the read now waiting, armed now if this read had not armed it yet.
    fn bound(&mut self) -> Pin<&mut tokio::time::Sleep> {
        let idle = self.idle;
        self.stall
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(idle)))
            .as_mut()
    }

    /// Whether the read now waiting has passed its bound: armed, and its deadline at or before
    /// the runtime's clock. Read on the clock the deadline was set on, not the timer's own poll,
    /// which reports only what the runtime's timer driver has seen, and a reader that never
    /// waits may never let the driver turn. With no read waiting, nothing has passed.
    fn past_bound(&self) -> bool {
        self.stall
            .as_ref()
            .is_some_and(|stall| stall.deadline() <= tokio::time::Instant::now())
    }

    /// End the body: the read now waiting passed its bound.
    fn stalled(&mut self) -> Poll<Option<Result<Bytes>>> {
        self.ended = true;
        Poll::Ready(Some(Err(Box::new(PartBodyError::Stalled {
            idle: self.idle,
        }))))
    }
}

impl<S> Stream for PartBody<S>
where
    S: Stream<Item = Result<Bytes>> + Unpin,
{
    type Item = Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        let read = Pin::new(&mut this.raw).poll_next(cx);
        // An empty piece is not sending: it is a read that found nothing, so the read's bound
        // runs, armed here if no wait armed it. Checked only on a wait, a transport with an
        // empty piece always ready would never meet it.
        if matches!(&read, Poll::Ready(Some(Ok(piece))) if piece.is_empty()) {
            this.bound();
        }
        // Any answer the read now has (a piece, a transport error, the end) is judged against
        // its bound before it is taken: seen at or past the deadline, it is as late as no answer,
        // the rule staging holds its own body reads to (`wyrd_core::multipart::stage`, *The
        // body*). The wake that brought it may have come in time, but a task polled late proves
        // nothing about when the bytes came, so a late answer fails the body as quiet, however
        // the scheduling fell. A read that found its answer waiting armed no bound, so time the
        // part spent not reading is never judged.
        if read.is_ready() && this.past_bound() {
            return this.stalled();
        }
        match read {
            Poll::Ready(Some(Ok(piece))) if piece.is_empty() => Poll::Ready(Some(Ok(piece))),
            Poll::Ready(Some(Ok(piece))) => {
                this.stall = None;
                Poll::Ready(Some(Ok(piece)))
            }
            Poll::Ready(Some(Err(torn))) => {
                this.ended = true;
                Poll::Ready(Some(Err(Box::new(PartBodyError::Torn(torn)))))
            }
            Poll::Ready(None) => {
                this.ended = true;
                Poll::Ready(None)
            }
            Poll::Pending => match this.bound().poll(cx) {
                Poll::Ready(()) => this.stalled(),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::rc::Rc;

    use futures_util::{FutureExt, StreamExt};

    use super::*;

    const IDLE: Duration = Duration::from_secs(30);

    /// A transport that sends `pieces`, the `i`th after its gap, then stays open sending
    /// nothing.
    fn trickle(
        pieces: Vec<(Duration, &'static [u8])>,
    ) -> impl Stream<Item = Result<Bytes>> + Unpin {
        Box::pin(
            futures_util::stream::iter(pieces)
                .then(|(gap, piece)| async move {
                    tokio::time::sleep(gap).await;
                    Ok(Bytes::from_static(piece))
                })
                .chain(futures_util::stream::pending()),
        )
    }

    fn stalled(err: &BoxError) -> Option<Duration> {
        match err.downcast_ref::<PartBodyError>() {
            Some(PartBodyError::Stalled { idle }) => Some(*idle),
            _ => None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_keeps_sending_is_never_cut_off_however_long_it_takes() {
        // Five pieces 29 s apart: two and a half minutes in all, never 30 s without a byte.
        let gap = IDLE - Duration::from_secs(1);
        let mut body = PartBody::new(trickle(vec![(gap, b"a"); 5]), IDLE);
        for _ in 0..5 {
            let piece = body.next().await.expect("a piece").expect("not stalled");
            assert_eq!(&piece[..], b"a");
        }
        let err = body
            .next()
            .await
            .expect("an answer")
            .expect_err("then stalled");
        assert_eq!(stalled(&err), Some(IDLE));
        assert!(body.next().await.is_none(), "nothing after the error");
    }

    #[tokio::test(start_paused = true)]
    async fn the_bound_runs_only_while_a_read_waits_and_ignores_empty_pieces() {
        let mut body = PartBody::new(
            trickle(vec![
                (Duration::ZERO, b"a"),
                (Duration::from_secs(20), b""),
                (Duration::from_secs(20), b"b"),
            ]),
            IDLE,
        );
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"a");
        // Time the reader spends not reading is not the client's.
        tokio::time::sleep(Duration::from_secs(120)).await;
        // The empty piece arrives 20 s into the read and does not restart its bound, so the
        // read fails at 30 s, before the byte due at 40 s.
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"");
        let err = body
            .next()
            .await
            .unwrap()
            .expect_err("stalled at the bound");
        assert_eq!(stalled(&err), Some(IDLE));
    }

    #[tokio::test(start_paused = true)]
    async fn empty_pieces_always_ready_do_not_hold_off_the_bound() {
        // A transport that never waits and never sends a byte: its read finds an empty piece
        // every time it looks.
        let mut body = PartBody::new(futures_util::stream::repeat_with(|| Ok(Bytes::new())), IDLE);
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"");
        tokio::time::advance(IDLE - Duration::from_millis(1)).await;
        assert_eq!(
            &body.next().await.unwrap().unwrap()[..],
            b"",
            "not yet at the bound"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        let err = body
            .next()
            .await
            .expect("an answer")
            .expect_err("stalled at the bound, measured from the first empty piece");
        assert_eq!(stalled(&err), Some(IDLE));
        assert!(body.next().await.is_none(), "nothing after the error");
    }

    #[tokio::test]
    async fn empty_pieces_meet_the_bound_on_the_clock_without_a_timer_turn() {
        // The reader never waits, so the runtime's timer driver never turns between its reads:
        // only the deadline read against the clock can see the bound pass.
        let idle = Duration::from_millis(20);
        let mut body = PartBody::new(futures_util::stream::repeat_with(|| Ok(Bytes::new())), idle);
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"");
        std::thread::sleep(idle * 3);
        let err = body
            .next()
            .await
            .expect("an answer")
            .expect_err("stalled once the bound has passed");
        assert_eq!(stalled(&err), Some(idle));
    }

    #[tokio::test(start_paused = true)]
    async fn a_byte_after_empty_pieces_restarts_the_bound() {
        let mut body = PartBody::new(
            futures_util::stream::iter([
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"a")),
                Ok(Bytes::new()),
            ])
            .chain(futures_util::stream::pending()),
            IDLE,
        );
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"");
        tokio::time::advance(IDLE - Duration::from_secs(1)).await;
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"a");
        // The byte ended that read's bound: the empty piece after it starts a fresh one.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"");
        let started = tokio::time::Instant::now();
        let err = body.next().await.unwrap().expect_err("then stalled");
        assert_eq!(stalled(&err), Some(IDLE));
        assert!(
            started.elapsed() >= IDLE,
            "a full bound from the empty piece: {:?}",
            started.elapsed()
        );
    }

    /// The answers a [`ByHand`] transport gives, in order: `None` is the body's end.
    type Answers = Rc<RefCell<VecDeque<Option<Result<Bytes>>>>>;

    /// A transport the test answers by hand: each poll takes the next answer queued in `answers`
    /// and finds nothing waiting while the queue is empty. The test polls the body itself, so no
    /// wake is owed.
    struct ByHand {
        answers: Answers,
    }

    impl Stream for ByHand {
        type Item = Result<Bytes>;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.answers.borrow_mut().pop_front() {
                Some(answer) => Poll::Ready(answer),
                None => Poll::Pending,
            }
        }
    }

    /// A body over a [`ByHand`] transport, and the queue that answers it.
    fn by_hand() -> (PartBody<ByHand>, Answers) {
        let answers = Answers::default();
        let body = PartBody::new(
            ByHand {
                answers: Rc::clone(&answers),
            },
            IDLE,
        );
        (body, answers)
    }

    /// One poll of `body`: `None` while it waits.
    fn poll_once(body: &mut PartBody<ByHand>) -> Option<Option<Result<Bytes>>> {
        body.next().now_or_never()
    }

    #[tokio::test(start_paused = true)]
    async fn a_piece_seen_only_past_the_bound_is_as_late_as_none() {
        let (mut body, answers) = by_hand();
        // In time: the read waits (its bound armed), and a byte is there 1 s short of the bound.
        assert!(poll_once(&mut body).is_none(), "nothing waiting yet");
        tokio::time::advance(IDLE - Duration::from_secs(1)).await;
        answers
            .borrow_mut()
            .push_back(Some(Ok(Bytes::from_static(b"a"))));
        let piece = poll_once(&mut body).expect("an answer").expect("a piece");
        assert_eq!(&piece.expect("in time")[..], b"a");
        // Time with no read waiting is not judged: two minutes pass between reads, and the next
        // read finds its byte waiting.
        tokio::time::advance(Duration::from_secs(120)).await;
        answers
            .borrow_mut()
            .push_back(Some(Ok(Bytes::from_static(b"b"))));
        let piece = poll_once(&mut body).expect("an answer").expect("a piece");
        assert_eq!(&piece.expect("no read waited")[..], b"b");
        // Late: the read waits, nothing polls it until 5 s past its bound, and by then a byte
        // is waiting. The byte proves nothing about when it came.
        assert!(poll_once(&mut body).is_none(), "nothing waiting yet");
        tokio::time::advance(IDLE + Duration::from_secs(5)).await;
        answers
            .borrow_mut()
            .push_back(Some(Ok(Bytes::from_static(b"c"))));
        let err = poll_once(&mut body)
            .expect("an answer")
            .expect("not the end")
            .expect_err("a late piece fails the body");
        assert_eq!(stalled(&err), Some(IDLE));
        assert_eq!(
            answers.borrow().len(),
            0,
            "the late piece was taken, not passed on"
        );
        assert!(body.next().await.is_none(), "nothing after the error");
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_seen_only_past_the_bound_is_as_late_as_none() {
        let (mut body, answers) = by_hand();
        answers
            .borrow_mut()
            .push_back(Some(Ok(Bytes::from_static(b"a"))));
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"a");
        // The read for what follows waits, and nothing polls it until past its bound, when the
        // transport's end is there. Taken, it would let the part commit.
        assert!(poll_once(&mut body).is_none(), "nothing waiting yet");
        tokio::time::advance(IDLE).await;
        answers.borrow_mut().push_back(None);
        let err = poll_once(&mut body)
            .expect("an answer")
            .expect("an error, not the end")
            .expect_err("a late end fails the body");
        assert_eq!(stalled(&err), Some(IDLE));
        assert!(body.next().await.is_none(), "nothing after the error");
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_or_error_seen_in_time_is_taken_as_it_is() {
        // The end, 1 ms short of the bound of the read that waited for it.
        let (mut body, answers) = by_hand();
        assert!(poll_once(&mut body).is_none(), "nothing waiting yet");
        tokio::time::advance(IDLE - Duration::from_millis(1)).await;
        answers.borrow_mut().push_back(None);
        assert!(
            matches!(poll_once(&mut body), Some(None)),
            "the end, in time"
        );
        // A transport error in time is a torn body; the same error past the bound is a stall.
        for (wait, late) in [(IDLE - Duration::from_millis(1), false), (IDLE, true)] {
            let (mut body, answers) = by_hand();
            assert!(poll_once(&mut body).is_none(), "nothing waiting yet");
            tokio::time::advance(wait).await;
            answers
                .borrow_mut()
                .push_back(Some(Err("connection reset".into())));
            let err = poll_once(&mut body)
                .expect("an answer")
                .expect("not the end")
                .expect_err("an error");
            assert_eq!(stalled(&err).is_some(), late, "after {wait:?}: {err}");
            if !late {
                assert!(matches!(
                    err.downcast_ref::<PartBodyError>(),
                    Some(PartBodyError::Torn(_))
                ));
            }
        }
    }

    #[test]
    fn a_body_error_says_what_the_client_did() {
        assert_eq!(
            PartBodyError::Stalled { idle: IDLE }.to_string(),
            "the part body sent nothing for 30000 ms"
        );
        assert_eq!(
            PartBodyError::Torn("reset".into()).to_string(),
            "the part body did not arrive whole"
        );
    }

    #[tokio::test]
    async fn a_transport_error_is_a_torn_body_and_ends_it() {
        let failing = futures_util::stream::iter([
            Ok(Bytes::from_static(b"a")),
            Err::<Bytes, BoxError>("connection reset".into()),
            Ok(Bytes::from_static(b"never read")),
        ]);
        let mut body = PartBody::new(failing, IDLE);
        assert_eq!(&body.next().await.unwrap().unwrap()[..], b"a");
        let torn = body.next().await.unwrap().expect_err("torn");
        assert!(matches!(
            torn.downcast_ref::<PartBodyError>(),
            Some(PartBodyError::Torn(_))
        ));
        assert_eq!(
            std::error::Error::source(torn.as_ref()).map(ToString::to_string),
            Some("connection reset".to_string()),
            "the transport's own error is kept as the cause"
        );
        assert!(body.next().await.is_none(), "nothing after the error");
    }
}
