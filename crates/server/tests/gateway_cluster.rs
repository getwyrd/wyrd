//! M2.8 definition of done (issue #155): the **static-endpoints gateway client
//! mode** — `wyrd put`/`get --endpoints …` — fans an object's erasure-coded
//! fragments across a `FanoutChunkStore<GrpcChunkStore>` built from a configured
//! endpoint list, holding metadata (and the persisted inode allocator) locally,
//! and round-trips objects byte-identically across a real, networked cluster.
//!
//! This is the in-process loopback proof of that composition (the C4-verify
//! criterion in the brief; the containerized `docker compose up` + `wyrd
//! put/get` flow is the supplementary manual / nightly tier). Like
//! `chunkstore-grpc/tests/round_trip.rs` and the Tier-2 test, it stands up real
//! gRPC D servers over loopback — real tonic transport, real HTTP/2 framing —
//! rather than an in-memory fake, then drives the *same* `cluster_store_put` /
//! `cluster_store_get` functions the CLI's `--endpoints` path uses, so the test
//! exercises the shipping client mode, not a stand-in.
//!
//! The load-bearing case (issue #155 iteration 2): storing **two distinct keys
//! across two separate gateway compositions** over one `--data-dir`. A
//! per-process inode counter (reset every invocation) would re-allocate inode 1
//! on the second PUT and fail it as a bogus `Conflict`, and would reuse chunk id
//! 1 — clobbering the first object's fragments on the shared chunk store. Routing
//! the cluster path through the persisted `meta:next_inode` allocator (and
//! random-epoch chunk ids, ADR-0019), exactly as the local-disk path does, is what makes
//! both objects survive and round-trip byte-identically.
//!
//! The other tests are PUTs over this composition whose metadata fails while a D server has gone
//! silent (issue #1274): they still answer, once their open writes have timed out.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::future::pending;
use std::pin::{pin, Pin};
use std::process::ExitCode;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body::Frame;
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::NamedService;
use tonic::transport::Server;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_chunkstore_grpc::{ChunkStoreServer, ChunkStoreService};
use wyrd_core::metadata::EcScheme;
use wyrd_core::write::BUFFERED_WRITE_WINDOW;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::{
    cluster_put_object, cluster_store_get, cluster_store_put, connect_fanout, open_cluster_meta,
    run, PUT_REQUEST_TIMEOUT,
};
use wyrd_server::DEFAULT_DURABILITY;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

/// Stand up one D-server service over a fresh `FsChunkStore`, bound to an
/// ephemeral loopback port, and return its dialable endpoint. The listener is
/// bound (accepting into the OS backlog) before we hand back the endpoint, so a
/// client can dial with no startup race. The temp dir and serve task are kept
/// alive for the test's duration.
async fn spawn_dserver() -> (String, tempfile::TempDir, tokio::task::JoinHandle<()>) {
    let dir = tempfile::tempdir().expect("temp dir");
    let store = FsChunkStore::open(dir.path()).expect("open store");
    let (endpoint, server) = serve(ChunkStoreServer::new(ChunkStoreService::new(store))).await;
    (endpoint, dir, server)
}

/// Serve `dserver` on an ephemeral loopback port; its dialable endpoint and its task.
async fn serve<S>(dserver: S) -> (String, tokio::task::JoinHandle<()>)
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");

    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(dserver)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve");
    });

    (format!("http://{addr}"), server)
}

/// A deterministic payload that spans several chunks at the test's chunk size,
/// so each chunk fans its own fragments out across the cluster. `seed` makes the
/// two objects' bytes distinct.
fn payload(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_gateway_round_trips_distinct_objects_across_separate_compositions() {
    // A four-server cluster of real, networked gRPC D servers over loopback. Four,
    // not three: the default rs(6,3) places 9 fragments per chunk needing any k=6,
    // so a single-server loss must stay above k (matching the documented compose).
    let mut endpoints = Vec::new();
    let mut dirs = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..4 {
        let (endpoint, dir, server) = spawn_dserver().await;
        endpoints.push(endpoint);
        dirs.push(dir);
        servers.push(server);
    }

    let data_dir = tempfile::tempdir().expect("data dir");
    let data_dir_path = data_dir.path().to_str().unwrap();

    // A small chunk size so each object spans several chunks under rs(6,3): every
    // chunk's 9 fragments fan out across the four D servers.
    let chunk_size = 8 * 1024;
    let one = payload(7, 40 * 1024 + 777);
    let two = payload(200, 33 * 1024 + 13);

    // Composition A: the command itself, `wyrd put --endpoints …`, stores the first object over
    // the data dir and releases the redb file lock as it ends. On a blocking thread, since the
    // command builds its own runtime and the D servers need this one.
    let input = tempfile::NamedTempFile::new().expect("input file");
    std::fs::write(input.path(), &one).expect("write the input file");
    let argv = [
        "wyrd",
        "put",
        input.path().to_str().unwrap(),
        "--key",
        "obj/one",
        "--data-dir",
        data_dir_path,
        "--chunk-size",
        &chunk_size.to_string(),
        "--endpoints",
        &endpoints.join(","),
    ]
    .map(String::from);
    let exit = tokio::task::spawn_blocking(move || run(argv.into_iter()))
        .await
        .expect("the command does not panic");
    assert_eq!(exit, ExitCode::SUCCESS, "first object must commit");

    // Composition B: a SECOND fresh composition over the SAME data dir stores a
    // DISTINCT key. With a per-process id counter this PUT would re-allocate inode
    // 1 and fail as a bogus `Conflict` (and reuse chunk id 1, clobbering obj/one's
    // fragments). The persisted allocator keeps the ids distinct.
    let meta = open_cluster_meta(data_dir_path).expect("open meta B");
    let fanout = connect_fanout(&endpoints).await.expect("connect fanout B");
    let outcome = cluster_store_put(
        &meta,
        &fanout,
        "obj/two",
        &two,
        chunk_size,
        DEFAULT_DURABILITY,
    )
    .await
    .expect("PUT obj/two");
    assert_eq!(
        outcome,
        CommitOutcome::Committed,
        "a distinct second key across a separate composition must commit, not conflict",
    );

    // BOTH objects round-trip byte-identically over the networked cluster. Reading
    // obj/one back proves obj/two's write did not clobber its fragments (no chunk-id
    // collision) — the corruption a per-process counter would have caused.
    let got_one = cluster_store_get(&meta, &fanout, "obj/one")
        .await
        .expect("GET obj/one reconstructs from gRPC fragments");
    assert_eq!(
        got_one.as_deref(),
        Some(&one[..]),
        "obj/one must survive obj/two's PUT byte-identically",
    );
    let got_two = cluster_store_get(&meta, &fanout, "obj/two")
        .await
        .expect("GET obj/two reconstructs from gRPC fragments");
    assert_eq!(
        got_two.as_deref(),
        Some(&two[..]),
        "obj/two read back over the networked gRPC cluster must be byte-identical",
    );

    // A missing key reports not-found, not an error, through the same path.
    assert!(
        cluster_store_get(&meta, &fanout, "obj/absent")
            .await
            .expect("a miss is Ok(None), not a transport error")
            .is_none(),
        "an unknown key returns None",
    );

    for server in servers {
        server.abort();
    }
}

/// Where a D server that has gone silent leaves the fragment writes it holds.
#[derive(Clone, Copy)]
enum Silence {
    /// It never begins to answer.
    NoAnswer,
    /// It begins to answer and never ends: the response headers, and nothing after them.
    HalfAnswer,
}

/// A D server that answers one fragment write of a PUT's window and is silent on the others,
/// though its connection stays up: a paused node, or one a partition has cut off.
///
/// It gives that answer last, once it has gone silent on every other write. So a client that has
/// read it has also received every response header there is to receive: the frames of one
/// connection arrive in the order they were sent.
#[derive(Clone)]
struct Silent<S> {
    dserver: S,
    silence: Silence,
    /// How many writes it has received.
    received: watch::Sender<usize>,
    /// How many of them it has gone silent on.
    silenced: watch::Sender<usize>,
}

impl<S> Service<http::Request<Body>> for Silent<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
    S::Error: Send,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<S::Response, S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), S::Error>> {
        self.dserver.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let answer = self.dserver.call(request);
        let silence = self.silence;
        let received = self.received.clone();
        let silenced = self.silenced.clone();
        Box::pin(async move {
            let answer = answer.await?;
            let mut nth = 0;
            received.send_modify(|received| {
                *received += 1;
                nth = *received;
            });
            if nth == 1 {
                let mut silenced = silenced.subscribe();
                let others = silenced.wait_for(|&n| n == BUFFERED_WRITE_WINDOW - 1).await;
                others.expect("the service holds the sender");
                return Ok(answer);
            }
            match silence {
                Silence::NoAnswer => {
                    silenced.send_modify(|silenced| *silenced += 1);
                    pending().await
                }
                Silence::HalfAnswer => {
                    let body = NeverEnds {
                        headers_sent: Some(silenced),
                    };
                    Ok(answer.map(|_| Body::new(body)))
                }
            }
        })
    }
}

impl<S: NamedService> NamedService for Silent<S> {
    const NAME: &'static str = S::NAME;
}

/// A response body that never yields a frame and never ends. The server asks it for its first
/// frame once it has queued the response headers, and that is when it counts itself.
struct NeverEnds {
    headers_sent: Option<watch::Sender<usize>>,
}

impl http_body::Body for NeverEnds {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, Infallible>>> {
        if let Some(silenced) = self.headers_sent.take() {
            silenced.send_modify(|silenced| *silenced += 1);
        }
        Poll::Pending
    }
}

const LEASE_ERROR: &str = "injected metadata fault";

/// A metadata store that fails the lease of the first chunk past the PUT's window.
struct FailsALease {
    inner: RedbMetadataStore,
    /// How many chunks the PUT has asked it to lease.
    leases: watch::Sender<usize>,
}

#[async_trait]
impl MetadataStore for FailsALease {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.inner.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        if batch
            .puts
            .iter()
            .any(|(key, _)| key.starts_with(b"pending:"))
        {
            self.leases.send_modify(|leases| *leases += 1);
            if *self.leases.borrow() > BUFFERED_WRITE_WINDOW {
                return Err(LEASE_ERROR.into());
            }
        }
        self.inner.commit(batch).await
    }
}

/// Issue #1274: the metadata fails in the middle of a PUT while its D server has gone silent. The
/// PUT waits for the writes it has open, and they end when the client's request timeout does, so
/// it still answers: the metadata error, not the timeouts, and nothing is published. Without a
/// timeout that covers the silence it never answers.
///
/// It drives [`cluster_put_object`], which is what `wyrd put --endpoints` runs, over real gRPC to a
/// [`Silent`] D server. The lease that fails is the one the PUT asks for once it has read the D
/// server's one full answer. From then on the D server sends nothing more, and only then is the
/// clock paused: tokio advances a paused clock to the next timer once nothing else can run, and it
/// does not wait for bytes that are still in a socket.
async fn a_put_beside_a_silent_dserver_answers_its_metadata_error(silence: Silence) {
    let (received, writes) = watch::channel(0);
    let dserver_dir = tempfile::tempdir().expect("temp dir");
    let store = FsChunkStore::open(dserver_dir.path()).expect("open store");
    let (endpoint, server) = serve(Silent {
        dserver: ChunkStoreServer::new(ChunkStoreService::new(store)),
        silence,
        received,
        silenced: watch::Sender::new(0),
    })
    .await;
    let endpoints = [endpoint];

    let (leases, mut leased) = watch::channel(0);
    let data_dir = tempfile::tempdir().expect("data dir");
    let data_dir_path = data_dir.path().to_str().unwrap();
    let open_meta = async {
        Ok(FailsALease {
            inner: open_cluster_meta(data_dir_path)?,
            leases,
        })
    };

    let chunk_size = 1024;
    let data = payload(3, 2 * BUFFERED_WRITE_WINDOW * chunk_size);
    let mut put = pin!(cluster_put_object(
        &endpoints,
        open_meta,
        "obj/failed",
        &data,
        chunk_size,
        EcScheme::None,
    ));
    tokio::select! {
        biased;
        lease_failed = leased.wait_for(|&n| n > BUFFERED_WRITE_WINDOW) => {
            lease_failed.expect("the PUT holds the metadata store");
        }
        answer = &mut put => panic!("the PUT answered with its writes still open: {answer:?}"),
    }

    tokio::time::pause();
    let answer = tokio::time::timeout(PUT_REQUEST_TIMEOUT + Duration::from_secs(1), put)
        .await
        .expect("the PUT answers once its open writes have timed out");
    assert_eq!(
        answer.expect_err("the PUT fails").to_string(),
        LEASE_ERROR,
        "the PUT answers the metadata error, not the timeouts it waited for"
    );
    assert_eq!(
        *writes.borrow(),
        BUFFERED_WRITE_WINDOW,
        "no write began after the metadata call failed"
    );
    let meta = open_cluster_meta(data_dir_path).expect("reopen meta");
    let fanout = connect_fanout(&endpoints).await.expect("connect fanout");
    assert!(
        cluster_store_get(&meta, &fanout, "obj/failed")
            .await
            .expect("a miss is Ok(None)")
            .is_none(),
        "the failed PUT published nothing"
    );

    server.abort();
}

#[tokio::test]
async fn a_put_answers_its_metadata_error_when_the_dserver_never_answers() {
    a_put_beside_a_silent_dserver_answers_its_metadata_error(Silence::NoAnswer).await;
}

/// The channel's own timer stops at the response headers, which the client has by the time the clock
/// is paused. So only the limit on the whole write can end this one.
#[tokio::test]
async fn a_put_answers_its_metadata_error_when_the_dserver_never_ends_its_answer() {
    a_put_beside_a_silent_dserver_answers_its_metadata_error(Silence::HalfAnswer).await;
}
