//! [`ChunkStoreService`]: the D-server-side gRPC service, generic over the
//! [`ChunkStore`] it hosts.

use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use tonic::{Code, Request, Response, Status};
use wyrd_proto::v0::chunk_store_server::ChunkStore as ChunkStoreRpc;
use wyrd_proto::v0::{
    FragmentDeleteRequest, FragmentDeleteResponse, FragmentGetRequest, FragmentGetResponse,
    FragmentListRequest, FragmentListResponse, FragmentPutRequest, FragmentPutResponse,
    HealthRequest, HealthResponse,
};
use wyrd_traits::ChunkStore;

use crate::conv;

/// The largest whole listing the service sends to a client that does not ask for pieces: tonic's
/// default decode limit, which every client of this service runs with.
const MAX_WHOLE_LISTING_BYTES: usize = 4 * 1024 * 1024;

/// The wire status for a store error that is not one of `get_fragment`'s two *permanent*
/// fault categories — the outbound half of the seam's class mapping.
///
/// A **transient** store fault (`wyrd_traits::ErrorClass::Transient`: the store behind this
/// D server was itself unreachable, timed out, or busy) rides `UNAVAILABLE`, which the
/// client reconstructs as a `wyrd_traits::TransientFault` — the same trick `DATA_LOSS`
/// plays for `IntegrityFault`, using an existing status convention rather than a proto
/// change (proposal 0010 §Backward compatibility). Everything else stays `INTERNAL` and
/// classifies terminal by the seam's fail-safe default: unchanged behaviour for every
/// error whose class the store did not name.
fn transient_or_internal(e: &wyrd_traits::BoxError) -> Status {
    if wyrd_traits::classify(e.as_ref()).is_transient() {
        Status::new(Code::Unavailable, e.to_string())
    } else {
        Status::internal(e.to_string())
    }
}

/// Serves an injected `S: ChunkStore` over the gRPC `ChunkStore` contract.
///
/// `S` is held behind an [`Arc`] because tonic dispatches each request against
/// `&self` from its own task; the production injection is `FsChunkStore`, the
/// DST injection a fault-injecting fake. The service stays deliberately dumb —
/// it translates wire ⇆ trait types and delegates; **integrity verification is
/// the store's job** (the `ChunkStore` contract: implementations verify a
/// fragment's self-describing checksums on put and get), so a corrupt or
/// misfiled fragment is rejected by `S` and surfaced here as an error status.
pub struct ChunkStoreService<S> {
    inner: Arc<S>,
}

impl<S> ChunkStoreService<S> {
    /// Wrap `store` as a gRPC service.
    pub fn new(store: S) -> Self {
        Self {
            inner: Arc::new(store),
        }
    }

    /// Wrap a store already behind an [`Arc`] (e.g. one shared with other roles
    /// in the same process).
    pub fn from_arc(store: Arc<S>) -> Self {
        Self { inner: store }
    }
}

#[tonic::async_trait]
impl<S: ChunkStore + 'static> ChunkStoreRpc for ChunkStoreService<S> {
    async fn put_fragment(
        &self,
        request: Request<FragmentPutRequest>,
    ) -> std::result::Result<Response<FragmentPutResponse>, Status> {
        let request = request.into_inner();
        let id = conv::from_wire_fragment_id(request.id)?;
        // `deadline_millis` is additive-optional on the wire (issue #638): absent is
        // today's unbounded behaviour, so a pre-#638 client is unaffected. The
        // deadline is **passed to the store**, which enforces it at the point it
        // publishes the write and verifies that the publication completed in time —
        // deliberately not checked here. A check in this handler
        // would bound only when the D server *accepted* the write, leaving the gap
        // 0016 decision 5 is about (this handler's future can be dropped by a client
        // reset while the store's blocking write runs on to its publish point), and it
        // would give an embedded caller that holds the store directly (`FsChunkStore`,
        // leg E) a weaker guarantee than a networked one.
        self.inner
            .put_fragment(id, Bytes::from(request.fragment), request.deadline_millis)
            .await
            .map_err(|e| {
                // The store verifies the fragment's checksums before acknowledging
                // (write step 2). A malformed/failing-integrity fragment is the
                // **client's** fault — surface it as `INVALID_ARGUMENT`, not
                // `INTERNAL`, so the caller does not retry bytes that can never
                // verify; a true I/O failure stays internal.
                if wyrd_traits::is_integrity_fault(e.as_ref()) {
                    Status::invalid_argument(e.to_string())
                } else if let Some(deadline) = wyrd_traits::write_deadline_outcome(e.as_ref()) {
                    // The deadline outcome (issue #638) is an **expected, non-fault**
                    // one — the write was too late, this D server is healthy — so it
                    // rides its own codes, distinct from `INVALID_ARGUMENT`'s "bad
                    // bytes" and from the transient/internal fault path, and
                    // reconstructs client-side as a typed
                    // `wyrd_traits::WriteDeadlineExpired` (`client.rs`'s
                    // `classify_put_status`).
                    //
                    // **Two codes, because the two effects say different things about the
                    // bytes** and collapsing them would make the wire lie in the one case
                    // that matters:
                    //
                    // * `FAILED_PRECONDITION` — `NotApplied`: the gRPC code for "the
                    //   system is not in the state this operation requires and the client
                    //   should not retry until that changes", here not until the write is
                    //   re-authorized. Unambiguous on this RPC: `put_fragment` has never
                    //   produced it (its `BlockReadFault` meaning is `get_fragment`'s
                    //   alone).
                    // * `ABORTED` — `Unknown`: the store began publishing in time but
                    //   could not verify the publication landed in window, so the bytes'
                    //   state is undetermined. `DEADLINE_EXCEEDED` would read better and
                    //   is deliberately **not** used: intermediaries and tonic's own
                    //   channel deadline generate it, so a client could not tell "that D
                    //   server may hold your bytes" from "the RPC never arrived". Nothing
                    //   else on this RPC produces `ABORTED`.
                    match deadline.effect {
                        wyrd_traits::WriteEffect::NotApplied => {
                            Status::new(Code::FailedPrecondition, e.to_string())
                        }
                        wyrd_traits::WriteEffect::Unknown => {
                            Status::new(Code::Aborted, e.to_string())
                        }
                    }
                } else {
                    transient_or_internal(&e)
                }
            })?;
        Ok(Response::new(FragmentPutResponse {}))
    }

    async fn get_fragment(
        &self,
        request: Request<FragmentGetRequest>,
    ) -> std::result::Result<Response<FragmentGetResponse>, Status> {
        let request = request.into_inner();
        let id = conv::from_wire_fragment_id(request.id)?;
        // Three fault categories must be kept mutually distinguishable across the
        // wire seam (the seam contract, `wyrd_traits::IntegrityFault` / ADR-0010):
        //
        //  DATA_LOSS           — stored-data corruption (`IntegrityFault`): bit rot
        //                        or a misplaced fragment detected on read; the client
        //                        reconstructs an `IntegrityFault` → repair-and-continue,
        //                        scrub emits a corruption finding.
        //  FAILED_PRECONDITION — block-layer read fault (`BlockReadFault`): the block
        //                        device physically could not return the bytes (POSIX
        //                        `EIO` / dead sector); the client reconstructs a
        //                        `BlockReadFault` → read-around, scrub does NOT emit
        //                        corruption (the local/fs `EIO` path, `scrub.rs:108`).
        //  UNAVAILABLE         — a transient fault the hosted store itself named
        //                        (`wyrd_traits::ErrorClass::Transient`); the client
        //                        reconstructs a `TransientFault` → the retry policy may
        //                        act on it, because it is a KNOWN-transient signal.
        //  INTERNAL            — any other server-side failure; stays `TransportError`,
        //                        and classifies terminal by the seam's fail-safe default
        //                        (an unrecognised fault must not invite a retry storm).
        let fragment = self.inner.get_fragment(id).await.map_err(|e| {
            if wyrd_traits::is_integrity_fault(e.as_ref()) {
                Status::new(Code::DataLoss, e.to_string())
            } else if wyrd_traits::is_block_read_fault(e.as_ref()) {
                Status::new(Code::FailedPrecondition, e.to_string())
            } else {
                transient_or_internal(&e)
            }
        })?;
        // `None` travels as an absent field, not a NOT_FOUND status — the
        // client maps it back to the trait's `Ok(None)`.
        Ok(Response::new(FragmentGetResponse {
            fragment: fragment.map(|bytes| bytes.to_vec()),
        }))
    }

    async fn list_fragments(
        &self,
        request: Request<FragmentListRequest>,
    ) -> std::result::Result<Response<FragmentListResponse>, Status> {
        let request = request.into_inner();
        let after = request.after.map(conv::from_wire_cursor).transpose()?;
        let Some(limit) = request.page_limit else {
            // A client from before issue #1327: it takes this one answer as the whole listing,
            // so it gets all of it or an error. `OUT_OF_RANGE` is the code its own decoder
            // raises for a message this large, so what it sees for a listing that does not fit
            // keeps its class.
            if after.is_some() {
                return Err(Status::invalid_argument(
                    "`after` resumes a listing in pieces, so it needs a `page_limit`",
                ));
            }
            let ids = self
                .inner
                .list_fragments()
                .await
                .map_err(|e| transient_or_internal(&e))?;
            let whole = FragmentListResponse {
                ids: ids.into_iter().map(conv::to_wire_fragment_id).collect(),
                next: None,
                after: None,
            };
            let size = whole.encoded_len();
            if size > MAX_WHOLE_LISTING_BYTES {
                return Err(Status::out_of_range(format!(
                    "this D server holds {} fragments; listing them takes {size} bytes, more \
                     than the {MAX_WHOLE_LISTING_BYTES} of one message: ask for the listing in \
                     pieces (`page_limit`)",
                    whole.ids.len()
                )));
            }
            return Ok(Response::new(whole));
        };
        let limit = NonZeroUsize::new(limit.min(conv::LIST_PAGE_IDS) as usize)
            .ok_or_else(|| Status::invalid_argument("`page_limit` is zero"))?;
        let page = self
            .inner
            .list_fragments_page(after, limit)
            .await
            .map_err(|e| transient_or_internal(&e))?;
        Ok(Response::new(FragmentListResponse {
            ids: page
                .ids
                .into_iter()
                .map(conv::to_wire_fragment_id)
                .collect(),
            next: page.next.map(conv::to_wire_cursor),
            after: after.map(conv::to_wire_cursor),
        }))
    }

    async fn delete_fragment(
        &self,
        request: Request<FragmentDeleteRequest>,
    ) -> std::result::Result<Response<FragmentDeleteResponse>, Status> {
        let request = request.into_inner();
        let id = conv::from_wire_fragment_id(request.id)?;
        // Idempotent at the store; a true I/O failure becomes an error status.
        self.inner
            .delete_fragment(id)
            .await
            .map_err(|e| transient_or_internal(&e))?;
        Ok(Response::new(FragmentDeleteResponse {}))
    }

    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> std::result::Result<Response<HealthResponse>, Status> {
        let health = self
            .inner
            .health()
            .await
            .map_err(|e| transient_or_internal(&e))?;
        Ok(Response::new(HealthResponse {
            status: conv::to_wire_health(health) as i32,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wyrd_traits::{FragmentCursor, FragmentId, Health, TransientFault};

    /// A store that lists what it is given, as given, and leaves the pieces to the trait's
    /// default body. `None` is a store that cannot list just now.
    struct Listed(Option<Vec<FragmentId>>);

    #[tonic::async_trait]
    impl ChunkStore for Listed {
        async fn put_fragment(
            &self,
            _: FragmentId,
            _: Bytes,
            _: Option<u64>,
        ) -> wyrd_traits::Result<()> {
            unreachable!("only listed")
        }
        async fn get_fragment(&self, _: FragmentId) -> wyrd_traits::Result<Option<Bytes>> {
            unreachable!("only listed")
        }
        async fn list_fragments(&self) -> wyrd_traits::Result<Vec<FragmentId>> {
            self.0
                .clone()
                .ok_or_else(|| Box::new(TransientFault::new("the disk is busy")) as _)
        }
        async fn delete_fragment(&self, _: FragmentId) -> wyrd_traits::Result<()> {
            unreachable!("only listed")
        }
        async fn health(&self) -> wyrd_traits::Result<Health> {
            unreachable!("only listed")
        }
    }

    fn fid(chunk: u128, index: u16) -> FragmentId {
        FragmentId { chunk, index }
    }

    /// The cursor at `id` that the trait's default body hands out.
    fn at(id: FragmentId) -> Option<FragmentCursor> {
        Some(FragmentCursor {
            after: id,
            incarnation: 0,
        })
    }

    async fn ask(
        held: Option<Vec<FragmentId>>,
        page_limit: Option<u32>,
        after: Option<FragmentCursor>,
    ) -> std::result::Result<FragmentListResponse, Status> {
        ChunkStoreService::new(Listed(held))
            .list_fragments(Request::new(FragmentListRequest {
                page_limit,
                after: after.map(conv::to_wire_cursor),
            }))
            .await
            .map(Response::into_inner)
    }

    fn answer(
        after: Option<FragmentCursor>,
        ids: &[FragmentId],
        next: Option<FragmentCursor>,
    ) -> FragmentListResponse {
        FragmentListResponse {
            ids: ids.iter().copied().map(conv::to_wire_fragment_id).collect(),
            next: next.map(conv::to_wire_cursor),
            after: after.map(conv::to_wire_cursor),
        }
    }

    /// A store that lists in no order, and names one id twice, is still served in ordered pieces
    /// that meet without overlap. Each repeats the cursor it was asked with, and only the last one
    /// carries no `next`.
    #[tokio::test]
    async fn pieces_are_ordered_and_resume_strictly_after_the_cursor() {
        let held = || Some(vec![fid(2, 1), fid(1, 7), fid(3, 0), fid(1, 7), fid(2, 0)]);
        assert_eq!(
            ask(held(), Some(2), None).await.unwrap(),
            answer(None, &[fid(1, 7), fid(2, 0)], at(fid(2, 0)))
        );
        assert_eq!(
            ask(held(), Some(2), at(fid(2, 0))).await.unwrap(),
            answer(at(fid(2, 0)), &[fid(2, 1), fid(3, 0)], None),
            "a piece that ends exactly at the last fragment is the last piece"
        );
        assert_eq!(
            ask(held(), Some(2), at(fid(3, 0))).await.unwrap(),
            answer(at(fid(3, 0)), &[], None)
        );
    }

    /// However much the caller asks for, a piece fits one message, also when its ids are as wide
    /// as ids get.
    #[tokio::test]
    async fn a_piece_fits_one_message_whatever_was_asked_for() {
        let widest = (0..=conv::LIST_PAGE_IDS)
            .map(|i| fid(u128::MAX - u128::from(i), u16::MAX))
            .collect();
        let piece = ask(Some(widest), Some(u32::MAX), None).await.unwrap();
        assert_eq!(piece.ids.len(), conv::LIST_PAGE_IDS as usize);
        assert!(piece.next.is_some(), "one more fragment is held");
        assert!(piece.encoded_len() <= MAX_WHOLE_LISTING_BYTES);
    }

    /// Without `page_limit` the caller takes the answer for the whole listing. Too large for one
    /// message, it is refused with the code that caller's own decoder used to raise.
    #[tokio::test]
    async fn a_whole_listing_is_sent_whole_or_refused() {
        let held = vec![fid(2, 0), fid(1, 0)];
        assert_eq!(
            ask(Some(held.clone()), None, None).await.unwrap(),
            answer(None, &held, None)
        );
        let too_many = (0..200_000).map(|i| fid(u128::MAX - i, 0)).collect();
        let refused = ask(Some(too_many), None, None).await.unwrap_err();
        assert_eq!(refused.code(), Code::OutOfRange, "{refused}");
    }

    /// A request that cannot be answered as meant is refused, and a store that fails is an error
    /// in both forms of the call.
    #[tokio::test]
    async fn a_malformed_request_or_a_failing_store_is_an_error() {
        let held = || Some(vec![fid(1, 0)]);
        for (page_limit, after) in [(Some(0), None), (None, at(fid(1, 0)))] {
            let refused = ask(held(), page_limit, after).await.unwrap_err();
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
        }
        for page_limit in [None, Some(9)] {
            let failed = ask(None, page_limit, None).await.unwrap_err();
            assert_eq!(failed.code(), Code::Unavailable, "{failed}");
        }
    }
}
