//! A D server that holds more fragments than one gRPC message can name is still listed whole
//! (issue #1327).
//!
//! `ListFragments` used to answer with every id in one message, so past about 175,000 fragments
//! the client's decoder refused the answer and no maintenance pass over the fleet could finish.
//! These tests host the real [`ChunkStoreService`] on a loopback listener over a store that keeps
//! only ids, and list it through a real [`GrpcChunkStore`] with tonic's default message limits.
//!
//! The file names only what the wire contract had before the fix, so its first test also builds
//! and fails without the fix.

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use wyrd_chunkstore_grpc::{ChunkStoreServer, ChunkStoreService, GrpcChunkStore};
use wyrd_proto::v0::chunk_store_client::ChunkStoreClient;
use wyrd_proto::v0::FragmentListRequest;
use wyrd_traits::{ChunkStore, FragmentId, Health, Result};

/// More than twice what fits: an id costs about 24 bytes on the wire, so these encode to over
/// 9 MiB against tonic's 4 MiB decode limit.
const BEYOND_ONE_MESSAGE: usize = 400_000;
/// Fits one message with room to spare: about 2.4 MB.
const WITHIN_ONE_MESSAGE: usize = 100_000;

/// A D server's store reduced to the ids it holds. It lists them in no useful order, as the
/// trait allows, and can be told to fail from its `n`th listing call on.
struct Ids {
    held: Vec<FragmentId>,
    fail_from_call: usize,
    calls: AtomicUsize,
}

impl Ids {
    fn holding(count: usize) -> Arc<Self> {
        Self::failing_from(count, usize::MAX)
    }

    fn failing_from(count: usize, fail_from_call: usize) -> Arc<Self> {
        Arc::new(Self {
            held: ids(count),
            fail_from_call,
            calls: AtomicUsize::new(0),
        })
    }
}

/// `count` distinct ids, descending, nine fragments to a chunk (RS(6,3)). Both halves of each
/// chunk id are set, so an id costs what a production id costs on the wire.
fn ids(count: usize) -> Vec<FragmentId> {
    (0..count)
        .rev()
        .map(|i| FragmentId {
            chunk: (0x1327_u128 << 64) | (i / 9 + 1) as u128,
            index: (i % 9) as u16,
        })
        .collect()
}

#[async_trait]
impl ChunkStore for Ids {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
        unreachable!("this test only lists")
    }

    async fn get_fragment(&self, _: FragmentId) -> Result<Option<Bytes>> {
        unreachable!("this test only lists")
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call >= self.fail_from_call {
            return Err("the disk stopped answering".into());
        }
        Ok(self.held.clone())
    }

    async fn delete_fragment(&self, _: FragmentId) -> Result<()> {
        unreachable!("this test only lists")
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// Serve `store` as a D server on a loopback port and return its endpoint. The listener is bound
/// before this returns, so a client can dial at once.
async fn serve(store: Arc<Ids>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let endpoint = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        Server::builder()
            .add_service(ChunkStoreServer::new(ChunkStoreService::from_arc(store)))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve");
    });
    endpoint
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_larger_than_one_message_returns_every_id_exactly_once() {
    let store = Ids::holding(BEYOND_ONE_MESSAGE);
    let client = GrpcChunkStore::connect(serve(store.clone()).await)
        .await
        .expect("connect");

    let listed = client
        .list_fragments()
        .await
        .expect("a D server is listed whatever the number of fragments it holds");

    assert_eq!(
        listed.len(),
        BEYOND_ONE_MESSAGE,
        "no id is missing or listed twice"
    );
    assert_eq!(
        listed.into_iter().collect::<HashSet<_>>(),
        store.held.iter().copied().collect::<HashSet<_>>(),
        "the listing is exactly what the store holds"
    );
}

/// A store that fails part way through a listing fails the call. A shorter `Ok` would be read as
/// "those are all the fragments", and GC drops the marks of positions no listing reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_that_fails_part_way_is_an_error_not_a_shorter_listing() {
    let store = Ids::failing_from(BEYOND_ONE_MESSAGE, 2);
    let client = GrpcChunkStore::connect(serve(store.clone()).await)
        .await
        .expect("connect");

    let error = client
        .list_fragments()
        .await
        .expect_err("part of a listing is never returned as the listing");

    assert!(
        store.calls.load(Ordering::SeqCst) >= 2,
        "the failure came after a part had been served"
    );
    assert!(
        error.to_string().contains("the disk stopped answering"),
        "the call failed for the store's own reason: {error}"
    );
}

/// A client from before the fix sends an empty `FragmentListRequest` and takes the one answer as
/// the whole listing. So it gets the whole listing while that fits one message, and otherwise an
/// error, never a part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_client_gets_the_whole_listing_or_an_error() {
    for held in [0, 3, WITHIN_ONE_MESSAGE] {
        let store = Ids::holding(held);
        let mut old_client = ChunkStoreClient::connect(serve(store.clone()).await)
            .await
            .expect("connect");
        let answer = old_client
            .list_fragments(FragmentListRequest::default())
            .await
            .expect("a listing that fits one message is answered as before")
            .into_inner();
        let listed: HashSet<_> = answer
            .ids
            .iter()
            .map(|id| {
                let chunk = id.chunk.expect("a chunk id");
                (chunk.hi, chunk.lo, id.index)
            })
            .collect();
        assert_eq!(answer.ids.len(), held, "every id once, in one answer");
        assert_eq!(
            listed,
            store
                .held
                .iter()
                .map(|id| (
                    (id.chunk >> 64) as u64,
                    id.chunk as u64,
                    u32::from(id.index)
                ))
                .collect::<HashSet<_>>(),
        );
    }

    let mut old_client = ChunkStoreClient::connect(serve(Ids::holding(BEYOND_ONE_MESSAGE)).await)
        .await
        .expect("connect");
    old_client
        .list_fragments(FragmentListRequest::default())
        .await
        .expect_err("an old client is never handed a part it would take for the whole");
}
