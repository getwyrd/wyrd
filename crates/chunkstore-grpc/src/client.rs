//! [`GrpcChunkStore`]: a [`ChunkStore`] that lives on the *client* side of the
//! wire, dialing a D-server endpoint over tonic.

use std::future::Future;
use std::num::NonZeroUsize;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::time::{sleep, timeout};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};
use wyrd_proto::v0::chunk_store_client::ChunkStoreClient;
use wyrd_proto::v0::{
    FragmentDeleteRequest, FragmentGetRequest, FragmentListRequest, FragmentListResponse,
    FragmentPutRequest, HealthRequest,
};
use wyrd_traits::{
    BlockReadFault, BoxError, ChunkStore, ErrorClass, FragmentCursor, FragmentId, FragmentPage,
    Health, IntegrityFault, Result, TransientFault, WriteDeadlineExpired, WriteEffect,
};

use crate::conv;
use crate::error::TransportError;

/// The seam [`ErrorClass`] a gRPC status `code` reconstructs to, client-side.
///
/// The class rides the **existing** status conventions — no proto change (proposal 0010
/// §"Scope boundary" item 6, §Backward compatibility) — so this is the one place that says
/// which codes the wire's vocabulary maps onto which seam class.
///
/// [`Transient`](ErrorClass::Transient) is exactly proposal 0010's trio — unreachable,
/// timed out, busy — spelled in the codes this stack **actually** produces, which is not
/// the same as the codes one would guess:
///
/// * `UNAVAILABLE` — *unreachable*. tonic maps a failure to connect to `UNAVAILABLE`
///   itself (`tonic-0.14.6/src/status.rs:652-656`, citing the gRPC spec: "most likely a
///   transient condition that can be corrected if retried with a backoff").
/// * `CANCELLED` — *timed out*, counter-intuitively. tonic renders an expired channel
///   deadline as `Status::cancelled("Timeout expired")`
///   (`tonic-0.14.6/src/status.rs:644-646`), **not** as `DEADLINE_EXCEEDED`, and the
///   d-server's admission-control request-timeout cut arrives as `CANCELLED` or
///   `DEADLINE_EXCEEDED` (`crates/server/tests/dserver.rs:381`). Excluding it on the
///   textbook reading of `CANCELLED` ("the caller gave up") would make the seam's
///   transient class miss the timeout case altogether — the very case proposal 0010 names.
/// * `DEADLINE_EXCEEDED` — *timed out*, the spelling a server-set deadline uses.
/// * `RESOURCE_EXHAUSTED` — *busy*: the D server's admission control sheds load with it
///   (`crates/server/tests/dserver.rs:319`).
///
/// `DATA_LOSS` → [`Integrity`](ErrorClass::Integrity), the precedent this generalizes.
/// Everything else → [`Terminal`](ErrorClass::Terminal), the **fail-safe** default —
/// including `ABORTED`, a concurrency conflict whose retry (if any) belongs to the layer
/// that owns the precondition, never to a transport retry loop.
fn class_of(code: Code) -> ErrorClass {
    match code {
        Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded | Code::ResourceExhausted => {
            ErrorClass::Transient
        }
        Code::DataLoss => ErrorClass::Integrity,
        _ => ErrorClass::Terminal,
    }
}

/// Box a wire [`Status`] as the seam's error, preserving **both** the transport detail and
/// the seam class.
///
/// A known-transient status is wrapped in a [`TransientFault`] — the seam type that makes
/// "try again" survive the wire, reconstructed client-side exactly as `DATA_LOSS` already
/// reconstructs an [`IntegrityFault`]. The [`TransportError`] becomes its
/// [`source`](std::error::Error::source), so it stays reachable by a chain-walking
/// downcast and nothing that the class costs is detail: the wire `Status`, its code and
/// its message all survive underneath.
///
/// Every other status keeps boxing a bare [`TransportError`] — unchanged behaviour, and it
/// classifies [`Terminal`](ErrorClass::Terminal) through `classify`'s fail-safe default.
fn transport_error(status: Status) -> BoxError {
    if class_of(status.code()).is_transient() {
        let detail = format!(
            "the D server answered {:?}: {}",
            status.code(),
            status.message()
        );
        Box::new(TransientFault::with_source(
            detail,
            TransportError::from(status),
        ))
    } else {
        Box::new(TransportError::from(status))
    }
}

/// A channel that could not be **dialed** is unreachable — the seam's transient class by
/// definition (proposal 0010: transient covers unreachable / timed out / busy). No status
/// crosses the wire to carry the class (no server ever answered), so the client names it
/// here instead, keeping the [`TransportError::Connect`] as the source.
///
/// This is the *dial* only. A **malformed endpoint** is rejected by `Endpoint::try_from`
/// through the same `tonic::transport::Error` type, and it is emphatically not transient:
/// it is invalid config, which proposal 0010 names terminal, and no amount of retrying
/// fixes a URI. That site keeps boxing a bare [`TransportError::Connect`] and takes the
/// fail-safe terminal default — which is why this helper is not simply applied to every
/// `transport::Error` the connect path can raise.
///
/// A **DNS resolution failure** sits between those two lines and lands, decidedly, on the
/// transient side (#582, settled at sign-off). A typo'd hostname (NXDOMAIN) *is* invalid
/// config, and classifying it transient licenses retries against a name that will never
/// resolve — but the same wire answer is produced by a resolver outage, stale negative
/// caching, or the rollout window in which an orchestrator has not yet published a
/// restarting peer's name, and those are exactly "unreachable, may be back a second
/// later". The retry policy consuming this class (#575) is *bounded*, so the typo costs a
/// few wasted redials before surfacing; the opposite misclassification would turn every
/// rollout-window blip into a false permanent failure. Telling the two apart would mean
/// matching resolver `io::Error` text inside tonic's opaque error chain — platform- and
/// version-fragile — to move only the least costly of the two mistakes. Pinned by
/// `tests/error_class.rs::a_dns_resolution_failure_classifies_transient_on_dial`.
fn dial_error(e: tonic::transport::Error) -> BoxError {
    Box::new(TransientFault::with_source(
        "the D-server endpoint could not be dialed",
        TransportError::Connect(e),
    ))
}

/// Classify a `get_fragment` error status into one of four mutually distinguishable fault
/// categories (the seam contract, `wyrd_traits` / ADR-0010):
///
/// * `DATA_LOSS` → [`IntegrityFault`]: stored-data corruption the D server
///   detected on read (bit rot / a misplaced fragment). Consumer: repair-and-
///   continue, emit a corruption finding (scrub `emit_corruption`).
///
/// * `FAILED_PRECONDITION` → [`BlockReadFault`]: the block device physically
///   could not return the bytes (`EIO` / dead sector). Consumer: read around it
///   (permanent, no retry), do NOT emit a corruption finding — the same branch
///   a local `EIO` takes at `scrub.rs:108` (`Err(e) => return Err(e)`).
///
/// * a known-transient status → [`TransientFault`] wrapping the [`TransportError`]: the D
///   server is unreachable, slow, or shedding load. Consumer: the retry policy may act on
///   it, because it is a *known*-transient signal rather than an unclassified one.
///
/// * everything else → [`TransportError`]: a generic rpc fault, which classifies
///   [`Terminal`](ErrorClass::Terminal) by the fail-safe default.
fn classify_get_status(id: FragmentId, status: Status) -> BoxError {
    match status.code() {
        Code::DataLoss => Box::new(IntegrityFault {
            id,
            detail: status.message().to_string(),
        }),
        Code::FailedPrecondition => Box::new(BlockReadFault::new(id, status.message())),
        _ => transport_error(status),
    }
}

/// Classify a `put_fragment` error status (issue #638) into the D server's two **deadline
/// outcomes**, which a caller tells apart from a genuine backend fault by
/// `wyrd_traits::is_write_deadline_expired` — exactly the trick `classify_get_status` plays
/// for `get_fragment`'s fault categories:
///
/// * `FAILED_PRECONDITION` → [`WriteEffect::NotApplied`]: the D server refused a write whose
///   authorization deadline had elapsed *before* it published anything (proposal 0016
///   decision 5). Nothing landed, and that is definite.
/// * `ABORTED` → [`WriteEffect::Unknown`]: the D server began publishing in time but could
///   not verify the publication completed before the deadline. The bytes **may** be on that
///   server, so the caller must not count the write and must not record that nothing landed
///   either. Reconstructing this as the clean refusal would be the one wire lie that
///   matters — a caller would record "nothing landed" over possibly-durable bytes.
///
/// The outcome's `detail` is the **server's own** rendering (its deadline and its clock
/// reading), carried verbatim: this side never read that clock, so it must not fabricate the
/// readings — only restore the *class* and the *effect*.
///
/// `put_fragment`'s other special status, `INVALID_ARGUMENT` (a malformed fragment), keeps
/// surfacing through the wire `Status` code as it did before this issue, and everything else
/// falls to [`transport_error`]'s generic mapping (the transient trio plus the fail-safe
/// terminal default).
///
/// **Gated on `deadline_millis` — the request this reply answers must have carried one.**
/// Neither code is exclusive to this protocol: `:47` already documents `ABORTED` as a
/// concurrency conflict whose retry belongs to the layer owning the precondition, and
/// `FAILED_PRECONDITION` is `get_fragment`'s block-read fault. Wyrd's own D server emits
/// neither for any other reason on this RPC (`server.rs:118`), but a foreign implementation
/// of the same service, or a proxy in the path, can — and decoding on the code alone would
/// then manufacture a deadline verdict out of an unrelated fault. That is the one direction
/// that must not be got wrong: `NotApplied` tells the caller **nothing landed**, so a
/// fabricated one records "definitely not written" over bytes that may well be durable.
/// A request with no deadline has no deadline outcome by construction, so its statuses go
/// to [`transport_error`] exactly as they did before this issue.
fn classify_put_status(id: FragmentId, status: Status, deadline_millis: Option<u64>) -> BoxError {
    if deadline_millis.is_none() {
        return transport_error(status);
    }
    let effect = match status.code() {
        Code::FailedPrecondition => WriteEffect::NotApplied,
        Code::Aborted => WriteEffect::Unknown,
        _ => return transport_error(status),
    };
    Box::new(WriteDeadlineExpired {
        id,
        effect,
        detail: status.message().to_string(),
    })
}

/// How long one [`GrpcChunkStore::list_fragments`] call may take in all, unless
/// [`GrpcChunkStore::with_listing_budget`] says otherwise. One
/// [`GrpcChunkStore::list_fragments_page`] call has the same.
///
/// The channel's request timeout bounds each piece of a listing, not their number, so a D server
/// that keeps answering "more" could otherwise hold its caller for good: the custodian lists
/// inside a pass, and looks at a stop request only between passes. Five minutes leaves a large
/// server room (`docs/design/architecture/05-building-block-view.md`, L4) and still ends.
const DEFAULT_LISTING_BUDGET: Duration = Duration::from_secs(300);

/// How often one piece of a listing is asked for again after the D server shed it.
const SHED_RETRIES: u32 = 8;

/// The wait before asking again for a piece that has been shed `sheds` times before: 100 ms,
/// doubling up to 2 s. `None` once [`SHED_RETRIES`] are spent, 9.1 s of waiting in all.
fn shed_wait(sheds: u32) -> Option<Duration> {
    (sheds < SHED_RETRIES)
        .then(|| Duration::from_millis(100 << sheds.min(5)).min(Duration::from_secs(2)))
}

/// Check one piece of a listing asked for with `after` and `limit`, add its ids to `ids`, and
/// return the cursor of the next piece, or `None` when the listing is complete.
///
/// The ids must ascend from the position of `after` to that of `next`, which must lie after it.
/// That is what makes the listing name each fragment once, and what makes a D server that answers
/// "more" without advancing an error rather than an endless loop. There must be no more of them
/// than `limit`.
///
/// A first answer with no `next` is the whole listing. It may come from a D server older than
/// issue #1327, which promises no order and takes no limit, so neither is checked. A later answer
/// must repeat `after`, which such a D server cannot do. Without that, one that took over in the
/// middle on other storage could end the listing with whatever it holds there.
fn accept_piece(
    after: Option<FragmentCursor>,
    limit: u32,
    piece: FragmentListResponse,
    ids: &mut Vec<FragmentId>,
) -> Result<Option<FragmentCursor>> {
    if piece.after.map(conv::from_wire_cursor).transpose()? != after {
        return Err(Box::new(TransientFault::new(
            "the D server's answer does not continue the listing it was asked to continue: \
             another version may have taken over while it was listed",
        )));
    }
    let next = piece.next.map(conv::from_wire_cursor).transpose()?;
    let whole = after.is_none() && next.is_none();
    if !whole && piece.ids.len() > limit as usize {
        return Err(broken_listing(format!(
            "it holds {} ids, and at most {limit} were asked for",
            piece.ids.len()
        )));
    }
    let after = after.map(|cursor| cursor.after);
    let mut last = after;
    for id in piece.ids {
        let id = conv::from_wire_fragment_id(Some(id))?;
        if !whole && last.is_some_and(|last| id <= last) {
            return Err(broken_listing(format!("{id:?} is not after {last:?}")));
        }
        last = Some(id);
        ids.push(id);
    }
    if let Some(FragmentCursor { after: next, .. }) = next {
        if after.is_some_and(|after| next <= after) || last.is_some_and(|last| next < last) {
            return Err(broken_listing(format!(
                "after {last:?} it says to go on from {next:?}, which does not advance"
            )));
        }
    }
    Ok(next)
}

/// The D server broke the contract of a listing in pieces. Terminal: asking again would get the
/// same answer.
fn broken_listing(detail: String) -> BoxError {
    Box::new(TransportError::Rpc(Status::internal(format!(
        "the D server's answer is not a piece of its fragment listing: {detail}"
    ))))
}

/// A [`ChunkStore`] implemented over a gRPC channel to one D server.
///
/// The trait's `&self` methods clone the inner tonic client per call — tonic
/// clients are cheap, reference-counted handles to a shared connection pool, so
/// one `GrpcChunkStore` serves concurrent fan-out calls (the M2.4/M2.5 read and
/// write paths) without external locking.
pub struct GrpcChunkStore {
    client: ChunkStoreClient<Channel>,
    /// How long one fragment write may take, to the end of the D server's answer. Set by
    /// [`Self::connect_with_timeout`].
    put_timeout: Option<Duration>,
    listing_budget: Duration,
}

impl GrpcChunkStore {
    /// Dial `endpoint` (e.g. `"http://10.0.0.7:50051"`) and return a store that
    /// talks to the D server there.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self> {
        let channel = Endpoint::try_from(endpoint.into())
            .map_err(TransportError::Connect)?
            .connect()
            .await
            .map_err(dial_error)?;
        Ok(Self::new(channel))
    }

    /// Like [`Self::connect`], but applies a per-request `timeout` (and an equal
    /// connect timeout) to the channel.
    ///
    /// Tonic's default channel has **no** request deadline: an RPC to a server that has
    /// stopped responding mid-call — a `docker pause`d node or an injected network
    /// partition that leaves the connection established but the peer silent — would hang
    /// the future indefinitely. With a timeout, such a request instead fails with a
    /// transient [`Status`] — `CANCELLED`, which is how tonic renders an expired channel
    /// deadline (`tonic-0.14.6/src/status.rs:644-646`; **not** `DEADLINE_EXCEEDED`, as
    /// this note claimed before #577 checked it) — classified as the seam's
    /// [`ErrorClass::Transient`] and never an [`IntegrityFault`]. So a caller — e.g. the
    /// custodian reconstruction path driven by the Tier-1 consistency scenario — observes
    /// an *alive-but-unreachable* node and aborts the repair before commit rather than
    /// stalling.
    ///
    /// The channel's timer stops when the response headers arrive (`ResponseFuture::poll` in
    /// tonic's `transport/service/grpc_timeout.rs`), so it does not cover a server that starts an
    /// answer and never ends it. A [`put_fragment`](ChunkStore::put_fragment) is therefore held to
    /// `timeout` as a whole, and fails with the same class (#1274). A listing has its own budget
    /// ([`Self::with_listing_budget`]). The other calls are held to `timeout` only until their
    /// answer begins.
    pub async fn connect_with_timeout(
        endpoint: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self> {
        let channel = Endpoint::try_from(endpoint.into())
            .map_err(TransportError::Connect)?
            .timeout(timeout)
            .connect_timeout(timeout)
            .connect()
            .await
            .map_err(dial_error)?;
        Ok(Self {
            put_timeout: Some(timeout),
            ..Self::new(channel)
        })
    }

    /// Wrap an already-built channel — the seam a host uses to inject a
    /// pre-configured (load-balanced, lazily-connected, or simulated) channel.
    pub fn new(channel: Channel) -> Self {
        Self {
            client: ChunkStoreClient::new(channel),
            put_timeout: None,
            listing_budget: DEFAULT_LISTING_BUDGET,
        }
    }

    /// Let one [`list_fragments`](ChunkStore::list_fragments) call take at most `budget`, over
    /// all its requests and waits, instead of the default five minutes. Past it the call is an
    /// error, never a part of the listing. The same goes for one
    /// [`list_fragments_page`](ChunkStore::list_fragments_page) call.
    pub fn with_listing_budget(mut self, budget: Duration) -> Self {
        self.listing_budget = budget;
        self
    }

    /// Ask for the piece of the listing after `after`, of at most `limit` ids, and ask again if the
    /// D server sheds it.
    ///
    /// The D server admits a fixed number of requests and rejects the rest at once with
    /// `RESOURCE_EXHAUSTED` (`crates/server/src/dserver.rs`, `DEFAULT_MAX_CONCURRENT_REQUESTS`).
    /// A listing needs one admission per piece, so a single rejection must not throw away the
    /// pieces already read. Only that status is asked again: the service itself never answers
    /// with it, so it always means the request did no work. Any other failure ends the listing.
    async fn list_piece(
        &self,
        after: Option<FragmentCursor>,
        limit: u32,
    ) -> Result<FragmentListResponse> {
        let mut client = self.client.clone();
        let mut sheds = 0;
        loop {
            let request = FragmentListRequest {
                page_limit: Some(limit),
                after: after.map(conv::to_wire_cursor),
            };
            let status = match client.list_fragments(Request::new(request)).await {
                Ok(piece) => return Ok(piece.into_inner()),
                Err(status) => status,
            };
            let wait = match status.code() {
                Code::ResourceExhausted => shed_wait(sheds),
                _ => None,
            };
            let Some(wait) = wait else {
                return Err(transport_error(status));
            };
            sheds += 1;
            sleep(wait).await;
        }
    }

    /// The whole listing, piece by piece.
    async fn list_in_pieces(&self) -> Result<Vec<FragmentId>> {
        let mut ids = Vec::new();
        let mut after = None;
        loop {
            let piece = self.list_piece(after, conv::LIST_PAGE_IDS).await?;
            after = accept_piece(after, conv::LIST_PAGE_IDS, piece, &mut ids)?;
            if after.is_none() {
                return Ok(ids);
            }
        }
    }

    /// `listing`, or an error once this store's listing budget is spent.
    async fn within_budget<T>(&self, listing: impl Future<Output = Result<T>> + Send) -> Result<T> {
        timeout(self.listing_budget, listing)
            .await
            .unwrap_or_else(|_| {
                Err(Box::new(TransientFault::new(format!(
                    "listing the D server's fragments took longer than its budget of {:?}",
                    self.listing_budget
                ))))
            })
    }
}

#[async_trait]
impl ChunkStore for GrpcChunkStore {
    /// `deadline_millis` travels to the D server as `FragmentPutRequest.deadline_millis`
    /// (issue #638) and is enforced **there**, at the last instant before the D server's
    /// store publishes the write — with the accept queue behind it, which is why a write
    /// parked in that queue is refused rather than applied late — and *verified* once that
    /// publication has completed, so an `Ok(())` from this method means the D server
    /// published the fragment strictly before its deadline. This is the half of
    /// `W_write` a caller cannot provide for itself (proposal 0016 `:1557-1564`).
    /// The caller-side half — a bounded, fail-closed await — is the request timeout wired at
    /// composition by [`GrpcChunkStore::connect_with_timeout`]. It is applied here, around the
    /// whole call, because the channel's own timer stops at the response headers (#1274). It is
    /// a length of time, not the deadline: cancelling the await *at* the deadline would destroy
    /// the verdict this field exists to deliver — the server's definite "not applied", which a
    /// client-side timeout can never distinguish from "may still land".
    ///
    /// **Mixed-version caveat:** an old D server ignores the field, so a new client
    /// talking to one degrades to today's unenforced behaviour rather than failing. There
    /// is no capability exchange yet — a mixed-version fleet does **not** get the
    /// guarantee.
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        let mut client = self.client.clone();
        let request = FragmentPutRequest {
            id: Some(conv::to_wire_fragment_id(id)),
            fragment: fragment.to_vec(),
            deadline_millis,
        };
        let put = client.put_fragment(Request::new(request));
        let answered = match self.put_timeout {
            Some(limit) => timeout(limit, put).await.unwrap_or_else(|_| {
                // The status an expired channel timeout is given, so both read the same.
                Err(Status::cancelled(format!(
                    "the write was not fully answered within {limit:?}"
                )))
            }),
            None => put.await,
        };
        answered.map_err(|status| classify_put_status(id, status, deadline_millis))?;
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        let mut client = self.client.clone();
        let request = FragmentGetRequest {
            id: Some(conv::to_wire_fragment_id(id)),
        };
        let response = client
            .get_fragment(Request::new(request))
            .await
            .map_err(|status| classify_get_status(id, status))?;
        // Absent bytes preserve the trait's `Ok(None)` not-found contract — a
        // miss is not a transport error.
        Ok(response.into_inner().fragment.map(Bytes::from))
    }

    /// Reads the listing in pieces that each fit one message (issue #1327), within this store's
    /// listing budget ([`GrpcChunkStore::with_listing_budget`]). The answer is the whole listing
    /// or an error. Nothing read so far is returned with a failure, since a caller would take a
    /// shorter listing for the truth.
    ///
    /// **Mixed-version:** a D server older than the pieces answers the first request with its
    /// whole listing, or the call fails when that is too large for one message, as before.
    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.within_budget(self.list_in_pieces()).await
    }

    /// One piece, cut by the D server's store: the cursor goes there and comes back as it is, so
    /// it is that store that refuses to go on once its contents were swapped. The piece is asked
    /// for again when shed, and checked, as the pieces of [`Self::list_fragments`] are, within the
    /// same budget. It holds at most 65,536 ids, however large `limit` is.
    ///
    /// **Mixed-version:** a D server older than the pieces answers with its whole listing. That is
    /// a page if `limit` ids are enough for it. Otherwise it is an error, since that D server could
    /// not say whether the next page still comes from the same contents.
    async fn list_fragments_page(
        &self,
        after: Option<FragmentCursor>,
        limit: NonZeroUsize,
    ) -> Result<FragmentPage> {
        let limit = u32::try_from(limit.get())
            .map_or(conv::LIST_PAGE_IDS, |limit| limit.min(conv::LIST_PAGE_IDS));
        let piece = self.within_budget(self.list_piece(after, limit)).await?;
        let mut ids = Vec::new();
        let next = accept_piece(after, limit, piece, &mut ids)?;
        if ids.len() > limit as usize {
            return Err(broken_listing(format!(
                "it holds {} ids and no cursor, and at most {limit} were asked for. A D server \
                 older than listing in pieces answers like this",
                ids.len()
            )));
        }
        // Nor does such a D server promise an order.
        ids.sort_unstable();
        ids.dedup();
        Ok(FragmentPage { ids, next })
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        let mut client = self.client.clone();
        let request = FragmentDeleteRequest {
            id: Some(conv::to_wire_fragment_id(id)),
        };
        client
            .delete_fragment(Request::new(request))
            .await
            .map_err(transport_error)?;
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        let mut client = self.client.clone();
        let response = client
            .health(Request::new(HealthRequest {}))
            .await
            .map_err(transport_error)?;
        Ok(conv::from_wire_health(response.into_inner().status)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `:51` — every code of proposal 0010's transient trio must sit in [`class_of`]'s
    /// transient arm. The integration tests exercise `UNAVAILABLE` (dead server) and
    /// `CANCELLED` (expired channel deadline) through a real transport, but no test in the
    /// tree produces `DEADLINE_EXCEEDED` (a server-set deadline) or `RESOURCE_EXHAUSTED`
    /// (admission-control load shedding) on the wire — removing either from the match arm
    /// kept everything green (#581). This pins all four.
    #[test]
    fn the_transient_trio_codes_all_classify_transient() {
        for code in [
            Code::Unavailable,
            Code::Cancelled,
            Code::DeadlineExceeded,
            Code::ResourceExhausted,
        ] {
            assert_eq!(
                class_of(code),
                ErrorClass::Transient,
                "{code:?} is in proposal 0010's transient trio and must classify transient"
            );
        }
    }

    /// `:54`/`:55` — the two non-transient arms: `DATA_LOSS` reconstructs the integrity
    /// class, and an unlisted code falls through to the fail-safe terminal default
    /// (including `ABORTED`, whose retry belongs to the layer owning the precondition).
    #[test]
    fn data_loss_is_integrity_and_the_rest_fail_safe_to_terminal() {
        assert_eq!(class_of(Code::DataLoss), ErrorClass::Integrity);
        for code in [Code::Aborted, Code::Internal, Code::NotFound] {
            assert_eq!(
                class_of(code),
                ErrorClass::Terminal,
                "{code:?} is not in the transient or integrity sets — the default is terminal"
            );
        }
    }

    /// A write that carried NO deadline can have no deadline outcome, whatever status comes
    /// back. Neither code is exclusive to this protocol — `ABORTED` is the generic
    /// concurrency conflict (`:47`) and `FAILED_PRECONDITION` is `get_fragment`'s block-read
    /// fault — so a foreign server or a proxy in the path can emit either for its own
    /// reasons. Decoding on the code alone manufactured a deadline verdict out of that:
    /// `NotApplied` asserts **nothing landed**, which over possibly-durable bytes is the
    /// one wire lie that costs a caller correctness.
    ///
    /// Red without the gate: `classify_put_status` reads only `status.code()`, so both
    /// assertions below see a `WriteDeadlineExpired`.
    #[test]
    fn a_write_with_no_deadline_never_decodes_a_deadline_outcome() {
        let id = FragmentId {
            chunk: 0x638,
            index: 0,
        };
        for code in [Code::FailedPrecondition, Code::Aborted] {
            let err = classify_put_status(id, Status::new(code, "unrelated"), None);
            assert!(
                !wyrd_traits::is_write_deadline_expired(err.as_ref()),
                "{code:?} on a request with no deadline must fall through to the generic \
                 mapping, not reconstruct a deadline outcome"
            );
        }
    }

    /// The other half of the gate: with a deadline actually sent, both codes still decode
    /// into their outcomes — `FAILED_PRECONDITION` the definite refusal, `ABORTED` the
    /// indeterminate one. Pins that the fix narrowed the decode rather than removing it.
    #[test]
    fn a_write_with_a_deadline_still_decodes_both_outcomes() {
        let id = FragmentId {
            chunk: 0x638,
            index: 0,
        };
        for code in [Code::FailedPrecondition, Code::Aborted] {
            let err = classify_put_status(id, Status::new(code, "expired"), Some(1));
            assert!(
                wyrd_traits::is_write_deadline_expired(err.as_ref()),
                "{code:?} on a deadline-carrying request is a deadline outcome"
            );
        }
    }

    /// [`GrpcChunkStore::connect_with_timeout`] holds a write to a limit of its own, whatever the
    /// channel's timer covers (#1274). To show it, the store is given a channel that has no timer.
    /// The peer accepts the connection and never says a word. The class is the one an expired
    /// channel timeout has.
    #[tokio::test]
    async fn a_write_that_is_not_answered_in_time_fails_as_transient() {
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", silent.local_addr().unwrap());
        let limit = Duration::from_millis(50);
        let untimed = GrpcChunkStore::connect(endpoint.clone()).await.unwrap();
        let store = GrpcChunkStore {
            client: untimed.client,
            ..GrpcChunkStore::connect_with_timeout(endpoint, limit)
                .await
                .unwrap()
        };
        let put = store.put_fragment(fid(1, 0), Bytes::new(), None);
        let failed = timeout(Duration::from_secs(30), put)
            .await
            .expect("the write ends at its limit")
            .expect_err("nothing answered it");
        assert_eq!(
            wyrd_traits::classify(failed.as_ref()),
            ErrorClass::Transient,
            "{failed}"
        );
    }

    // ---- Listing in pieces (issue #1327) ----

    use std::sync::{Arc, Mutex};
    use tonic::Response;
    use wyrd_proto::v0::chunk_store_server::{ChunkStore as ChunkStoreRpc, ChunkStoreServer};
    use wyrd_proto::v0::{
        FragmentDeleteResponse, FragmentGetResponse, FragmentPutResponse, HealthResponse,
    };

    /// What the whole listing asks for in each of its pieces.
    const FULL: u32 = conv::LIST_PAGE_IDS;

    fn fid(chunk: u128, index: u16) -> FragmentId {
        FragmentId { chunk, index }
    }

    /// A cursor at `id`, with an incarnation the client must hand back as it got it.
    fn at(id: FragmentId) -> Option<FragmentCursor> {
        Some(FragmentCursor {
            after: id,
            incarnation: 0xD15C,
        })
    }

    /// A [`Peer`] fills in the `after` of the request it answers.
    fn piece(ids: &[FragmentId], next: Option<FragmentCursor>) -> FragmentListResponse {
        FragmentListResponse {
            ids: ids.iter().copied().map(conv::to_wire_fragment_id).collect(),
            next: next.map(conv::to_wire_cursor),
            after: None,
        }
    }

    type Answer = std::result::Result<FragmentListResponse, Status>;

    /// A D server as the wire allows it to be: it answers the `n`th listing request with whatever
    /// the test says, and keeps the cursors and the limits it was asked for.
    struct Peer {
        answer: Box<dyn Fn(usize) -> Answer + Send + Sync>,
        asked: Mutex<Vec<Option<FragmentCursor>>>,
        limits: Mutex<Vec<Option<u32>>>,
    }

    #[async_trait]
    impl ChunkStoreRpc for Peer {
        async fn list_fragments(
            &self,
            request: Request<FragmentListRequest>,
        ) -> std::result::Result<Response<FragmentListResponse>, Status> {
            let request = request.into_inner();
            self.limits.lock().unwrap().push(request.page_limit);
            let after = request.after;
            let nth = {
                let mut asked = self.asked.lock().unwrap();
                asked.push(after.map(|after| conv::from_wire_cursor(after).expect("a cursor")));
                asked.len() - 1
            };
            (self.answer)(nth).map(|piece| Response::new(FragmentListResponse { after, ..piece }))
        }
        async fn put_fragment(
            &self,
            _: Request<FragmentPutRequest>,
        ) -> std::result::Result<Response<FragmentPutResponse>, Status> {
            Err(Status::unimplemented("only listed"))
        }
        async fn get_fragment(
            &self,
            _: Request<FragmentGetRequest>,
        ) -> std::result::Result<Response<FragmentGetResponse>, Status> {
            Err(Status::unimplemented("only listed"))
        }
        async fn delete_fragment(
            &self,
            _: Request<FragmentDeleteRequest>,
        ) -> std::result::Result<Response<FragmentDeleteResponse>, Status> {
            Err(Status::unimplemented("only listed"))
        }
        async fn health(
            &self,
            _: Request<HealthRequest>,
        ) -> std::result::Result<Response<HealthResponse>, Status> {
            Err(Status::unimplemented("only listed"))
        }
    }

    /// A client of a [`Peer`] behind a real connection, and the peer.
    async fn dial(
        answer: impl Fn(usize) -> Answer + Send + Sync + 'static,
    ) -> (GrpcChunkStore, Arc<Peer>) {
        let peer = Arc::new(Peer {
            answer: Box::new(answer),
            asked: Mutex::new(Vec::new()),
            limits: Mutex::new(Vec::new()),
        });
        (dial_service(peer.clone()).await, peer)
    }

    /// A client of `service` behind a real connection.
    async fn dial_service(service: Arc<impl ChunkStoreRpc>) -> GrpcChunkStore {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let service = ChunkStoreServer::from_arc(service);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        GrpcChunkStore::connect(endpoint).await.unwrap()
    }

    /// A D server from before the pieces ignores the new fields and sends everything it holds, in
    /// any order, with no `next`. That is the whole listing, taken in one request.
    #[tokio::test]
    async fn an_old_d_servers_unordered_whole_listing_is_complete() {
        // Descending, and more than a new client asks for in one piece.
        let held: Vec<_> = (0..=u128::from(conv::LIST_PAGE_IDS))
            .rev()
            .map(|chunk| fid(chunk, 0))
            .collect();
        let whole = piece(&held, None);
        let (store, peer) = dial(move |_| Ok(whole.clone())).await;
        assert_eq!(store.list_fragments().await.unwrap(), held);
        assert_eq!(*peer.asked.lock().unwrap(), [None]);
        assert_eq!(*peer.limits.lock().unwrap(), [Some(FULL)]);
    }

    /// Everything a piece may get wrong ends the listing as an error. The first two are how an
    /// endless loop looks from here: "more", without having advanced.
    #[test]
    fn a_piece_that_is_not_what_was_asked_for_is_refused() {
        let after = at(fid(5, 0));
        let ascending =
            |count: u32| -> Vec<_> { (0..count).map(|i| fid(6 + u128::from(i), 0)).collect() };
        let too_many = ascending(FULL + 1);
        for (what, after, answer) in [
            ("the cursor again", after, piece(&[], after)),
            ("an earlier cursor", after, piece(&[], at(fid(4, 9)))),
            ("an id at the cursor", after, piece(&[fid(5, 0)], None)),
            ("an id before the cursor", after, piece(&[fid(1, 0)], None)),
            (
                "an id twice",
                None,
                piece(&[fid(1, 0), fid(1, 0)], at(fid(2, 0))),
            ),
            (
                "ids out of order",
                after,
                piece(&[fid(7, 0), fid(6, 0)], None),
            ),
            (
                "an id past its own cursor",
                after,
                piece(&[fid(8, 0)], at(fid(7, 0))),
            ),
            (
                "more ids than asked for, first",
                None,
                piece(&too_many, at(too_many[too_many.len() - 1])),
            ),
            (
                "more ids than asked for, last",
                after,
                piece(&too_many, None),
            ),
        ] {
            let refused = accept_piece(after, FULL, answering(after, answer), &mut Vec::new());
            let refused = refused.expect_err(what);
            assert_eq!(
                wyrd_traits::classify(refused.as_ref()),
                ErrorClass::Terminal,
                "{what}: asking again cannot help"
            );
        }

        let mut ids = vec![fid(5, 0)];
        let good = piece(&[fid(5, 1), fid(6, 0)], at(fid(6, 0)));
        let next = accept_piece(after, FULL, answering(after, good), &mut ids);
        assert_eq!(next.unwrap(), at(fid(6, 0)));
        assert_eq!(ids, [fid(5, 0), fid(5, 1), fid(6, 0)]);

        let as_many_as_asked = answering(after, piece(&ascending(FULL), None));
        accept_piece(after, FULL, as_many_as_asked, &mut Vec::new()).expect("a full piece");
    }

    /// `piece` as the answer to a request with `after`.
    fn answering(
        after: Option<FragmentCursor>,
        piece: FragmentListResponse,
    ) -> FragmentListResponse {
        FragmentListResponse {
            after: after.map(conv::to_wire_cursor),
            ..piece
        }
    }

    /// A D server older than the pieces can take over in the middle of a listing, on storage of its
    /// own. It answers with all it holds and no cursor. That must not end the listing, however
    /// well its ids happen to fit behind the cursor. Neither may an answer to another cursor.
    #[test]
    fn an_answer_that_does_not_continue_the_listing_is_refused() {
        let after = at(fid(5, 0));
        let other = after.map(|cursor| FragmentCursor {
            incarnation: cursor.incarnation + 1,
            ..cursor
        });
        for (what, answer) in [
            ("an old D server with nothing", piece(&[], None)),
            ("an old D server, ids that fit", piece(&[fid(6, 0)], None)),
            ("another incarnation", answering(other, piece(&[], None))),
        ] {
            let refused = accept_piece(after, FULL, answer, &mut Vec::new()).expect_err(what);
            assert_eq!(
                wyrd_traits::classify(refused.as_ref()),
                ErrorClass::Transient,
                "{what}: a new listing can succeed"
            );
        }
        let unasked = answering(after, piece(&[], None));
        accept_piece(None, FULL, unasked, &mut Vec::new()).expect_err("no cursor was sent");
    }

    /// The D server's admission control rejects a request at once when it is busy. A listing asks
    /// again for the piece it was refused, from the same cursor, and loses nothing.
    #[tokio::test]
    async fn a_shed_piece_is_asked_for_again_from_the_same_cursor() {
        let (store, peer) = dial(|nth| match nth {
            0 => Ok(piece(&[fid(1, 0)], at(fid(1, 0)))),
            1 | 2 => Err(Status::resource_exhausted("overloaded")),
            _ => Ok(piece(&[fid(2, 0)], None)),
        })
        .await;
        assert_eq!(
            store.list_fragments().await.unwrap(),
            [fid(1, 0), fid(2, 0)]
        );
        let cursor = at(fid(1, 0));
        assert_eq!(*peer.asked.lock().unwrap(), [None, cursor, cursor, cursor]);
    }

    /// Only a shed request is asked again. Any other failure of a later piece ends the call, with
    /// nothing of the pieces already read.
    #[tokio::test]
    async fn any_other_failure_of_a_later_piece_ends_the_listing() {
        for code in [Code::Unavailable, Code::Internal] {
            let (store, peer) = dial(move |nth| match nth {
                0 => Ok(piece(&[fid(1, 0)], at(fid(1, 0)))),
                1 => Err(Status::new(code, "the disk stopped answering")),
                _ => Ok(piece(&[], None)),
            })
            .await;
            store.list_fragments().await.unwrap_err();
            assert_eq!(peer.asked.lock().unwrap().len(), 2, "{code:?}");
        }
    }

    /// The waits before asking again double from 100 ms to a cap of 2 s, and there is an end to
    /// them: a D server that sheds everything fails the listing after 9.1 s.
    #[test]
    fn the_waits_for_a_shed_piece_grow_and_end() {
        let waits: Vec<_> = (0..).map_while(shed_wait).collect();
        let millis: Vec<_> = waits.iter().map(Duration::as_millis).collect();
        assert_eq!(millis, [100, 200, 400, 800, 1600, 2000, 2000, 2000]);
    }

    /// Abuse case (`docs/design/architecture/14-threat-model.md`, 14.6): a compromised D server
    /// that answers every request promptly, always advances, and never finishes cannot hold its
    /// caller. The listing ends at its budget, as an error without the ids read so far. A D server
    /// that sheds every request is cut off by the same budget.
    #[tokio::test]
    async fn a_listing_that_never_finishes_ends_at_its_budget() {
        let endless = |nth: usize| {
            let id = fid(nth as u128, 0);
            Ok(piece(&[id], at(id)))
        };
        let shedding = |_| Err(Status::resource_exhausted("overloaded"));
        for (what, (store, peer)) in [
            ("endless", dial(endless).await),
            ("shedding", dial(shedding).await),
        ] {
            let store = store.with_listing_budget(Duration::from_millis(500));
            let ended = timeout(Duration::from_secs(5), store.list_fragments())
                .await
                .expect("the listing ends by itself");
            let error = ended.expect_err("an unfinished listing is an error");
            assert!(
                error.to_string().contains("its budget of 500ms"),
                "{what}: {error}"
            );
            assert_eq!(
                wyrd_traits::classify(error.as_ref()),
                ErrorClass::Transient,
                "it timed out"
            );
            assert!(
                peer.asked.lock().unwrap().len() > 1,
                "{what}: it was asked more than once"
            );
        }
    }

    // ---- One piece at a time, through `ChunkStore::list_fragments_page` ----

    fn limit(ids: usize) -> NonZeroUsize {
        NonZeroUsize::new(ids).unwrap()
    }

    /// A real D server over a real connection: the caller gets the pieces the store cuts, and the
    /// store judges the cursor each of them ends on. So a root that is swapped between two calls
    /// fails the second one. Listing afresh for each call would answer it from the new root.
    #[tokio::test]
    async fn pages_asked_for_one_by_one_read_one_store_or_fail() {
        let held = [fid(1, 0), fid(1, 1), fid(2, 0)];
        for swapped in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("store");
            let disk = Arc::new(wyrd_chunkstore_fs::FsChunkStore::open(&root).unwrap());
            for id in held {
                let mut header = wyrd_chunk_format::FragmentHeader::new_v1(id.chunk, 1);
                header.ec_fragment_index = id.index;
                let body = Bytes::from(wyrd_chunk_format::encode(&header, b"x"));
                disk.put_fragment(id, body, None).await.unwrap();
            }
            let service = crate::ChunkStoreService::from_arc(disk);
            let store = dial_service(Arc::new(service)).await;

            let first = store.list_fragments_page(None, limit(2)).await.unwrap();
            assert_eq!(first.ids, held[..2]);
            assert!(first.next.is_some(), "there is more to list");
            if swapped {
                std::fs::rename(&root, dir.path().join("aside")).unwrap();
                std::fs::create_dir(&root).unwrap();
            }
            let second = store.list_fragments_page(first.next, limit(2)).await;
            if swapped {
                let error = second.expect_err("the second page is of another store");
                assert_eq!(
                    wyrd_traits::classify(error.as_ref()),
                    ErrorClass::Transient,
                    "a new listing can succeed: {error}"
                );
            } else {
                let second = second.unwrap();
                assert_eq!((&second.ids[..], second.next), (&held[2..], None));
            }
        }
    }

    /// One page is one request. It carries the caller's cursor as it is, and the caller's limit as
    /// far as one message allows, and the D server's cursor comes back as it is.
    #[tokio::test]
    async fn a_page_is_one_request_with_the_callers_cursor_and_limit() {
        let next = at(fid(6, 0));
        let (store, peer) = dial(move |_| Ok(piece(&[fid(6, 0)], next))).await;
        let after = at(fid(5, 0));
        for asked in [1, FULL as usize + 1, usize::MAX] {
            let page = store.list_fragments_page(after, limit(asked)).await;
            let page = page.unwrap();
            assert_eq!((&page.ids[..], page.next), (&[fid(6, 0)][..], next));
        }
        assert_eq!(*peer.asked.lock().unwrap(), [after; 3]);
        let most = Some(FULL);
        assert_eq!(*peer.limits.lock().unwrap(), [Some(1), most, most]);
    }

    /// A page is checked like any other piece, against the limit it was asked for with.
    #[tokio::test]
    async fn a_page_that_is_not_what_was_asked_for_is_refused() {
        for (what, answer) in [
            ("too many ids", piece(&[fid(6, 0), fid(7, 0)], None)),
            ("a cursor that does not advance", piece(&[], at(fid(5, 0)))),
        ] {
            let (store, _) = dial(move |_| Ok(answer.clone())).await;
            let page = store.list_fragments_page(at(fid(5, 0)), limit(1)).await;
            page.expect_err(what);
        }
    }

    /// A D server from before the pieces answers with all it holds, in no order, and no cursor.
    /// When that is no more than the page may hold, it is the only page. When it is more, there is
    /// nothing to cut it with that a later request could be checked against, so it is refused.
    #[tokio::test]
    async fn an_old_d_servers_listing_is_one_page_or_an_error() {
        let whole = piece(&[fid(2, 0), fid(1, 1), fid(1, 0)], None);
        let (store, _) = dial(move |_| Ok(whole.clone())).await;
        let page = store.list_fragments_page(None, limit(3)).await.unwrap();
        assert_eq!(page.ids, [fid(1, 0), fid(1, 1), fid(2, 0)]);
        assert_eq!(page.next, None);

        let page = store.list_fragments_page(None, limit(2)).await;
        let error = page.expect_err("more than a page, and no way to go on");
        assert_eq!(wyrd_traits::classify(error.as_ref()), ErrorClass::Terminal);
    }

    /// A page waits out a D server that sheds it, no longer than the listing budget.
    #[tokio::test]
    async fn a_page_that_is_always_shed_ends_at_the_budget() {
        let (store, _) = dial(|_| Err(Status::resource_exhausted("overloaded"))).await;
        let store = store.with_listing_budget(Duration::from_millis(500));
        let page = timeout(
            Duration::from_secs(5),
            store.list_fragments_page(None, limit(1)),
        );
        let error = page.await.expect("it ends by itself").unwrap_err();
        assert!(error.to_string().contains("its budget of 500ms"), "{error}");
    }
}
