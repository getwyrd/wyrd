//! Tier-1 network DST: the **real** gRPC `ChunkStore` wire code run on madsim's
//! simulated network under seed-reproducible faults (proposal 0004, "DST and
//! integration tests (the heart of M2)"; ADR-0009). M2.1–M2.5 built the proto
//! service, the `GrpcChunkStore` client + D-server service, the parallel fan-out
//! write, and the any-`k` read — but exercised them only over an in-process tonic
//! loopback. This campaign drives the same code over `madsim-tonic` (cfg-aliased
//! as `tonic` under `--cfg madsim`), so every put/get is a simulated gRPC
//! round-trip the simulator can drop, partition, delay, or corrupt — and replay
//! from its seed.
//!
//! The five Tier-1 properties asserted (proposal 0004 §"Tier-1"):
//!   1. parallel-write durability — all `n` fragments readable on their distinct
//!      D servers after a fan-out commit;
//!   2. `k`-of-`n` over the network with drops — byte-identical reconstruction
//!      when up to `m` fragment fetches are dropped (clogged links);
//!   3. re-read-on-corruption — a checksum-failing fragment is treated as absent
//!      and read around; the read still succeeds;
//!   4. fail-closed partial write — an injected partition/timeout aborts the
//!      write **before commit**, leaving only leased garbage, never a
//!      half-committed chunk;
//!   5. commit suite over the network — concurrent-writer-one-wins re-runs
//!      unchanged with the gRPC `ChunkStore`, proving the trait seam is real.
//!
//! Properties 6–8 (issue #638) pin the D server's write-deadline enforcement, and
//! property 9 (issue #560) races a slow buffered PUT's lease renewals against the
//! custodian GC reclaiming expired-lease garbage, over D servers that publish each
//! write on their own schedule, on the simulated-TiKV metadata model
//! (`support/mod.rs`). Its streaming brink leg (issue #1276) runs the same race for a
//! streaming PUT, and its fault leg (issue #1274) fails one of the buffered PUT's
//! metadata calls while its fragment writes are on their way.
//!
//! Property 10 (issue #1327) lists a D server piece by piece while other clients add and delete
//! fragments, and fails one of the pieces or swaps the D server's storage before it: the listing
//! is complete, or it is an error.
//!
//! Determinism holds despite the parallel fan-out: `try_join_all` /
//! `FuturesUnordered` poll cooperatively on one task, so completion ordering is
//! decided by madsim's seed-driven scheduler, not the wall clock.
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`, which sweeps 50 seeds); a
//! normal `cargo test` neither builds nor runs this file.

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use madsim::net::NetSim;
use madsim::runtime::Handle;
use madsim::task::NodeId;
use madsim::time::{sleep, timeout};
use tonic::transport::Server;
use wyrd_chunk_format::{decode, encode, FragmentHeader};
use wyrd_chunkstore_grpc::{ChunkStoreServer, ChunkStoreService, FanoutChunkStore, GrpcChunkStore};
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, EcScheme};
use wyrd_core::{read, write};
use wyrd_custodian::{reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{NetFault, SeededNetFaults};
use wyrd_traits::{
    ChunkStore, CommitOutcome, CommitUnknownResult, DServerId, FragmentCursor, FragmentId,
    FragmentPage, Health, MetadataStore, Result, ScanPage, TransientFault, WriteBatch,
};

#[path = "support/mod.rs"]
mod support;

/// RS(6,3): `k = 6` data + `m = 3` parity = `n = 9` fragments per chunk — the
/// default erasure-coded data path (proposal 0004 graduation criteria).
const RS: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };
const K: usize = 6;
const M: usize = 3;
const N: usize = K + M;
/// One chunk per object keeps the placement 1:1 — fragment index `i` lands on D
/// server `i`, so a clogged/corrupt server maps to exactly one missing fragment.
const CHUNK: usize = 1 << 16;
const PORT: u16 = 50_051;
const LEASE_EXPIRY: u64 = 6_000;

/// A unique, deterministic chunk-id generator starting just above `base`.
fn ids_from(base: u128) -> impl FnMut() -> u128 {
    let mut n = base;
    move || {
        n += 1;
        n
    }
}

/// Per-D-server fault behaviour injected behind the gRPC service — the
/// "fault-injecting fake under DST" the service is generic over (proposal 0004
/// §"D server").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreFault {
    /// A well-behaved D server.
    None,
    /// Returns corrupted bytes on `get`, so the fragment fails its client-side
    /// checksum and is treated as absent (property 3).
    CorruptGet,
}

/// An in-memory `ChunkStore` standing in for a D server's `FsChunkStore` under
/// simulation. It honours the contract the service relies on — **verify on
/// put** (a non-fragment is rejected) — and can be told to corrupt its `get`
/// responses to model on-the-wire corruption the client must read around.
struct DStore {
    fragments: Mutex<HashMap<(u128, u16), Vec<u8>>>,
    fault: StoreFault,
}

impl DStore {
    fn new(fault: StoreFault) -> Self {
        Self {
            fragments: Mutex::new(HashMap::new()),
            fault,
        }
    }

    /// The simulated wall clock this D server judges deadlines against — madsim
    /// virtualises `SystemTime`, so this is the *simulator's* clock and stays
    /// seed-deterministic (ADR-0009; the wall-clock exemption the rubric grants exactly
    /// this case, #619). It is the same source the production `FsChunkStore` reads
    /// through its `SystemClock` when it runs under the simulator (property 6 below).
    fn now_millis() -> u64 {
        #[allow(clippy::disallowed_methods)]
        let now = std::time::SystemTime::now();
        now.duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

#[async_trait]
impl ChunkStore for DStore {
    /// This store's publication *is* the map insert, and it mirrors the production seam's
    /// **three-phase shape** exactly (the rubric's test-fidelity rule: a sim model must not
    /// be a stronger or weaker variant of the adapter it mirrors — issue #638 batch review).
    /// The publication lock is taken **first**, so the verdict is rendered at the publication
    /// point with nothing schedulable between judging and publishing; the insert follows;
    /// and the clock is read once more afterwards, so this store — like `FsChunkStore` — can
    /// never acknowledge a write it did not verify landed in window. A model that judged
    /// before contending for the lock, and never re-read, would be *weaker* than production
    /// and would keep acknowledging a write delayed past its deadline inside the store.
    ///
    /// It is deliberately **not** a stand-in for `FsChunkStore`'s enforcement: both the
    /// parked-write scenario (0016's failure-mode row) and the in-store elapsing are driven
    /// against the *real* `FsChunkStore` in properties 6 and 7 below, so nothing here
    /// substitutes for production enforcement.
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        // Verify integrity before acknowledging (the D-server contract); a
        // non-fragment is rejected, exactly as `FsChunkStore` would.
        decode(&fragment).map_err(|e| Box::new(e) as wyrd_traits::BoxError)?;
        let mut fragments = self.fragments.lock().unwrap();
        if let Some(deadline_millis) = deadline_millis {
            if let Some(refusal) = wyrd_traits::WriteDeadlineExpired::if_elapsed(
                id,
                deadline_millis,
                Self::now_millis(),
            ) {
                // Nothing was inserted, so the store is already in its pre-write state —
                // the `WriteEffect::NotApplied` postcondition, trivially, for a store whose
                // publication is a single map insert.
                return Err(Box::new(refusal));
            }
        }
        fragments.insert((id.chunk, id.index), fragment.to_vec());
        if let Some(deadline_millis) = deadline_millis {
            if let Some(unverified) = wyrd_traits::WriteDeadlineExpired::if_publication_unverified(
                id,
                deadline_millis,
                Self::now_millis(),
            ) {
                return Err(Box::new(unverified));
            }
        }
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        let stored = self
            .fragments
            .lock()
            .unwrap()
            .get(&(id.chunk, id.index))
            .cloned();
        Ok(match (self.fault, stored) {
            (StoreFault::CorruptGet, Some(mut bytes)) => {
                // Flip a byte so the stored payload checksum no longer matches —
                // the client's `decode` rejects it and reads around.
                if let Some(last) = bytes.last_mut() {
                    *last ^= 0xff;
                }
                Some(Bytes::from(bytes))
            }
            (_, stored) => stored.map(Bytes::from),
        })
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        Ok(self
            .fragments
            .lock()
            .unwrap()
            .keys()
            .map(|&(chunk, index)| FragmentId { chunk, index })
            .collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.fragments.lock().unwrap().remove(&(id.chunk, id.index));
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// A running simulated cluster: `N` D-server nodes, each serving the real gRPC
/// `ChunkStore` over madsim's network, plus a client node from which the data
/// path runs.
struct Cluster {
    handle: Handle,
    server_ids: Vec<NodeId>,
    client_id: NodeId,
    endpoints: Vec<String>,
}

impl Cluster {
    /// Stand up `N` D servers (D server `i` applies `faults[i]`) and a client
    /// node. Returns once every server is bound and accepting.
    async fn start(faults: [StoreFault; N]) -> Self {
        Self::start_serving(faults.map(|fault| Arc::new(DStore::new(fault)))).await
    }

    /// Stand up `N` D servers, D server `i` serving `stores[i]` over the real gRPC
    /// service, and a client node. Returns once every server is bound and accepting.
    async fn start_serving<S: ChunkStore + 'static>(stores: [Arc<S>; N]) -> Self {
        let handle = Handle::current();
        let mut server_ids = Vec::with_capacity(N);
        let mut endpoints = Vec::with_capacity(N);

        for (i, store) in stores.into_iter().enumerate() {
            let ip: IpAddr = format!("10.0.0.{}", i + 2).parse().unwrap();
            let node = handle.create_node().name(format!("d{i}")).ip(ip).build();
            let addr = format!("{ip}:{PORT}").parse().unwrap();
            node.spawn(async move {
                Server::builder()
                    .add_service(ChunkStoreServer::new(ChunkStoreService::from_arc(store)))
                    .serve(addr)
                    .await
                    .expect("d-server serve");
            });
            server_ids.push(node.id());
            endpoints.push(format!("http://{ip}:{PORT}"));
        }

        let client_ip: IpAddr = "10.0.0.1".parse().unwrap();
        let client = handle.create_node().name("client").ip(client_ip).build();
        let client_id = client.id();

        // Let every server bind before the client dials (deterministic in sim time).
        sleep(Duration::from_secs(1)).await;

        Self {
            handle,
            server_ids,
            client_id,
            endpoints,
        }
    }
}

/// Run `f` on the client node and await its result, surfacing a failed
/// assertion (a panic) as a test failure.
async fn on_client<F, Fut, T>(cluster: &Cluster, f: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send,
    T: Send + 'static,
{
    let node = cluster
        .handle
        .get_node(cluster.client_id)
        .expect("client node");
    node.spawn(async move { f().await })
        .await
        .expect("client task")
}

/// Property 1 — parallel-write durability. After a fan-out commit, every one of
/// the `n` fragments is readable on its own D server over the network.
#[madsim::test]
async fn parallel_write_durability_over_network() {
    let cluster = Cluster::start([StoreFault::None; N]).await;
    let endpoints = cluster.endpoints.clone();

    on_client(&cluster, move || async move {
        let meta = RedbMetadataStore::in_memory().expect("redb");
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(GrpcChunkStore::connect(e.clone()).await.expect("connect"));
        }
        let chunks = FanoutChunkStore::new(clients);
        let payload = b"all n fragments must survive on distinct D servers";

        let plan = write::plan_write(payload, CHUNK, RS, ids_from(1)).unwrap();
        let chunk_id = plan.chunks[0].id;
        write::intent(&meta, &plan, LEASE_EXPIRY).await.unwrap();
        write::write_fragments(&chunks, &plan).await.unwrap();
        write::commit_create(&meta, None, 0, "obj", 1, &plan, 0)
            .await
            .unwrap();
        write::release(&meta, &plan).await.unwrap();

        // Each of the n fragments is individually present on its placed D server.
        for index in 0..N as u16 {
            let got = chunks
                .get_fragment(FragmentId {
                    chunk: chunk_id,
                    index,
                })
                .await
                .unwrap();
            assert!(
                got.is_some(),
                "fragment {index} must be durable on its D server"
            );
        }

        let bytes = read::read_path(&meta, &chunks, 0, "obj").await.unwrap();
        assert_eq!(bytes.as_deref(), Some(&payload[..]));
    })
    .await;
}

/// Property 2 — `k`-of-`n` with drops. Clog up to `m` D-server links (chosen
/// from the seed) *after* a clean write; the any-`k` read reconstructs
/// byte-identical from the `k` survivors, never waiting on the dropped `m`.
#[madsim::test]
async fn k_of_n_read_survives_dropped_fetches() {
    let cluster = Cluster::start([StoreFault::None; N]).await;
    let endpoints = cluster.endpoints.clone();
    let server_ids = cluster.server_ids.clone();

    // Seed-reproducible choice of which (at most m) D servers to partition.
    let mut rng = rand_seed();
    let plan = SeededNetFaults::pick(&mut rng, N, M, NetFault::Drop);
    let clogged: Vec<NodeId> = plan.faults().keys().map(|&i| server_ids[i]).collect();

    on_client(&cluster, move || async move {
        let meta = RedbMetadataStore::in_memory().expect("redb");
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(GrpcChunkStore::connect(e.clone()).await.expect("connect"));
        }
        let chunks = FanoutChunkStore::new(clients);
        let payload = b"reconstruct from whichever k arrive first";

        write::write_new_object(
            &meta,
            &chunks,
            0,
            "obj",
            1,
            payload,
            CHUNK,
            RS,
            || 0,
            LEASE_EXPIRY,
            ids_from(1),
        )
        .await
        .unwrap();

        // Drop up to m fragment fetches by partitioning their D servers.
        let net = NetSim::current();
        for &id in &clogged {
            net.clog_node(id);
        }

        let bytes = read::read_path(&meta, &chunks, 0, "obj").await.unwrap();
        assert_eq!(
            bytes.as_deref(),
            Some(&payload[..]),
            "read must reconstruct from the k survivors despite {} dropped fetches",
            clogged.len()
        );
    })
    .await;
}

/// Property 3 — re-read-on-corruption. Up to `m` D servers (chosen from the
/// seed) corrupt their `get` responses; each corrupt fragment fails its checksum,
/// is treated as absent, and is read around — the read still succeeds.
#[madsim::test]
async fn corrupt_fragment_is_read_around() {
    let mut rng = rand_seed();
    let faulted = SeededNetFaults::pick(&mut rng, N, M, NetFault::Corrupt);
    let mut faults = [StoreFault::None; N];
    for &i in faulted.faults().keys() {
        faults[i] = StoreFault::CorruptGet;
    }

    let cluster = Cluster::start(faults).await;
    let endpoints = cluster.endpoints.clone();

    on_client(&cluster, move || async move {
        let meta = RedbMetadataStore::in_memory().expect("redb");
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(GrpcChunkStore::connect(e.clone()).await.expect("connect"));
        }
        let chunks = FanoutChunkStore::new(clients);
        let payload = b"a corrupt shard is never handed to the decoder";

        // Writes succeed (corruption is on get only); the read reads around.
        write::write_new_object(
            &meta,
            &chunks,
            0,
            "obj",
            1,
            payload,
            CHUNK,
            RS,
            || 0,
            LEASE_EXPIRY,
            ids_from(1),
        )
        .await
        .unwrap();

        let bytes = read::read_path(&meta, &chunks, 0, "obj").await.unwrap();
        assert_eq!(
            bytes.as_deref(),
            Some(&payload[..]),
            "read must succeed by reading around corrupt fragments"
        );
    })
    .await;
}

/// Property 4 — fail-closed partial write. A partitioned D server makes one
/// fan-out put hang; the write times out and aborts **before commit**, so the
/// object never exists and only leased garbage remains (reclaimed by the sweep).
#[madsim::test]
async fn partial_fanout_fails_closed() {
    let cluster = Cluster::start([StoreFault::None; N]).await;
    let endpoints = cluster.endpoints.clone();
    let server_ids = cluster.server_ids.clone();

    // Seed-reproducible choice of the single D server to partition mid-write.
    let mut rng = rand_seed();
    let victim = server_ids[(rng_u64(&mut rng) as usize) % N];

    on_client(&cluster, move || async move {
        let meta = RedbMetadataStore::in_memory().expect("redb");
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(GrpcChunkStore::connect(e.clone()).await.expect("connect"));
        }
        let chunks = FanoutChunkStore::new(clients);
        let payload = b"never a silent half-write";

        // Partition one D server, then attempt the fan-out write under a deadline.
        NetSim::current().clog_node(victim);

        let plan = write::plan_write(payload, CHUNK, RS, ids_from(1)).unwrap();
        write::intent(&meta, &plan, LEASE_EXPIRY).await.unwrap();

        let result = timeout(
            Duration::from_secs(5),
            write::write_fragments(&chunks, &plan),
        )
        .await;
        let aborted = match result {
            Err(_elapsed) => true,             // the partitioned put never returned
            Ok(Err(_transport_error)) => true, // or surfaced a transport error
            Ok(Ok(())) => false,
        };
        assert!(
            aborted,
            "a partial fan-out must not complete — the write fails closed"
        );

        // The protocol aborted *before* commit: the object does not exist.
        assert!(
            read::read_object(&meta, &chunks, 1)
                .await
                .unwrap()
                .is_none(),
            "a failed-closed write must never produce a committed chunk"
        );

        // What landed is harmless leased garbage the pending-ledger sweep reclaims.
        let reclaimed = write::sweep_expired_leases(&meta, LEASE_EXPIRY + 1)
            .await
            .unwrap();
        assert!(
            !reclaimed.is_empty(),
            "the aborted write must leave leased garbage to reclaim"
        );
    })
    .await;
}

/// Property 5 — the M0/M1 commit suite, re-run over the gRPC `ChunkStore`.
/// Concurrent writers each fan their fragments out over the network, then race
/// the metadata commit; the version compare-and-set still admits exactly one
/// winner. The commit point is unchanged — proving the trait seam is real.
#[madsim::test]
async fn exactly_one_concurrent_writer_wins_over_network() {
    let cluster = Cluster::start([StoreFault::None; N]).await;
    let endpoints = cluster.endpoints.clone();

    on_client(&cluster, move || async move {
        let meta = Arc::new(RedbMetadataStore::in_memory().expect("redb"));
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(GrpcChunkStore::connect(e.clone()).await.expect("connect"));
        }
        let chunks = Arc::new(FanoutChunkStore::new(clients));

        // An existing object at version 1, written over the network.
        let v0 = write::plan_write(b"v0", 4, RS, ids_from(1)).unwrap();
        write::intent(&*meta, &v0, LEASE_EXPIRY).await.unwrap();
        write::write_fragments(&*chunks, &v0).await.unwrap();
        write::commit_create(&*meta, None, 0, "obj", 1, &v0, 0)
            .await
            .unwrap();
        write::release(&*meta, &v0).await.unwrap();
        let prior = read::read_inode(&*meta, 1).await.unwrap().unwrap();

        // Four writers stage independently over gRPC, then race to commit; madsim
        // schedules their interleaving from the seed.
        let mut handles = Vec::new();
        for i in 0..4u128 {
            let meta = Arc::clone(&meta);
            let chunks = Arc::clone(&chunks);
            let prior = prior.clone();
            handles.push(madsim::task::spawn(async move {
                let plan =
                    write::plan_write(b"contended", 4, RS, ids_from(0x1000 * (i + 1))).unwrap();
                write::intent(&*meta, &plan, LEASE_EXPIRY).await.unwrap();
                write::write_fragments(&*chunks, &plan).await.unwrap();
                let outcome = write::commit_overwrite(&*meta, None, 1, &prior, &plan, 0)
                    .await
                    .unwrap();
                if outcome == wyrd_traits::CommitOutcome::Committed {
                    write::release(&*meta, &plan).await.unwrap();
                }
                outcome
            }));
        }

        let mut winners = 0;
        for handle in handles {
            if handle.await.unwrap() == wyrd_traits::CommitOutcome::Committed {
                winners += 1;
            }
        }

        assert_eq!(
            winners, 1,
            "exactly one concurrent writer must win the commit"
        );
        let after = read::read_inode(&*meta, 1).await.unwrap().unwrap();
        assert_eq!(
            after.version,
            prior.version + 1,
            "version bumped exactly once"
        );

        let bytes = read::read_path(&*meta, &*chunks, 0, "obj").await.unwrap();
        assert_eq!(bytes.as_deref(), Some(&b"contended"[..]));
    })
    .await;
}

/// A D server whose **accept queue** is modelled: it takes a `put_fragment`, holds it for
/// `park` of simulated time, and only then applies it — against the **real, production**
/// [`FsChunkStore`] behind it (issue #638; 0016's failure-mode row, `0016:1784`).
///
/// Two properties make it a faithful model rather than a convenient one:
///
/// * **The application outlives the request.** The parked write runs on a spawned task,
///   so dropping the request future — a client that reset the stream or gave up on its
///   own await — does **not** cancel it. That mirrors production exactly: the D server's
///   store hands its work to `spawn_blocking` (`crates/chunkstore-fs/src/lib.rs:216`),
///   and a cancelled tonic handler leaves that closure running on to its publish point.
///   A model that parked *inside* the request future could not reproduce 0016's scenario
///   at all — the caller "has long since timed out" there, so the write under test is
///   precisely one that is no longer attached to a caller.
/// * **It enforces nothing itself.** It only delays and delegates; every deadline
///   judgment below is made by the production `FsChunkStore`, reading the simulator's
///   clock through its own `SystemClock` (madsim virtualises `SystemTime`, ADR-0009).
struct ParkedFsDServer {
    inner: Arc<wyrd_chunkstore_fs::FsChunkStore>,
    park: Duration,
}

#[async_trait]
impl ChunkStore for ParkedFsDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let park = self.park;
        // Detached on purpose (see the type's doc): the write is already accepted, and
        // from here on nothing the caller does can stop it landing — which is the whole
        // hazard `W_write` exists to bound.
        let applied = madsim::task::spawn(async move {
            sleep(park).await;
            inner.put_fragment(id, fragment, deadline_millis).await
        });
        // The store's own error object travels back unchanged (`BoxError` is `Send +
        // Sync`), so a refusal still reaches the service as the typed
        // `WriteDeadlineExpired` and is mapped to its own status — nothing here
        // re-classifies anything.
        applied.await.expect("the parked write task must not panic")
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.inner.health().await
    }
}

/// Property 6 (issue #638) — 0016's own failure-mode row (`0016:1784`): "authorize a
/// fragment write, park it in the D server's accept queue past `W_write` (the caller has
/// long since timed out), fence and reap the session, and let the parked write proceed. The
/// D server MUST refuse it as past its deadline."
///
/// Staged exactly that way, and against the **real** `FsChunkStore` (the D server's
/// production store, reading the simulator's clock): the caller authorizes a write with
/// 200 ms of headroom, gives up on its await after 500 ms — so it is gone, learning
/// nothing, long before anything is applied — and the D server applies the parked write two
/// simulated seconds later. No caller-side bound can produce the outcome asserted here: the
/// caller has already stopped waiting, and its own timeout cannot reach a write the server
/// has accepted (the status quo 0016 rejects at `:1557-1564`), which would land after its
/// authorization elapsed — outcome (a), the unreferenced *and* unevidenced fragment.
///
/// The **control** is the same run's second write: identical park, identical abandoned
/// caller, no deadline. It lands. That is what makes the first write's absence attributable
/// to the deadline rather than to the caller's disappearance — without it, a D server that
/// simply dropped abandoned writes would pass.
#[madsim::test]
async fn a_write_parked_past_its_deadline_is_refused_by_the_real_d_server() {
    let handle = Handle::current();
    let ip: IpAddr = "10.0.0.2".parse().unwrap();
    let dserver = handle.create_node().name("d-parked").ip(ip).build();
    let addr = format!("{ip}:{PORT}").parse().unwrap();
    dserver.spawn(async move {
        // A real on-disk store, as a D server runs it; the tempdir is held for the
        // lifetime of the server task.
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Arc::new(ParkedFsDServer {
            inner: Arc::new(wyrd_chunkstore_fs::FsChunkStore::open(dir.path()).expect("fs store")),
            park: Duration::from_secs(2),
        });
        Server::builder()
            .add_service(ChunkStoreServer::new(ChunkStoreService::from_arc(store)))
            .serve(addr)
            .await
            .expect("d-server serve");
    });

    let client_ip: IpAddr = "10.0.0.1".parse().unwrap();
    let client_node = handle.create_node().name("client").ip(client_ip).build();
    // Let the server bind before the client dials (deterministic in sim time).
    sleep(Duration::from_secs(1)).await;

    let endpoint = format!("http://{ip}:{PORT}");
    client_node
        .spawn(async move {
            // Bounded, fail-closed dial (the rubric's await discipline,
            // `AGENTS.md:181-183`) — generous enough that it can never be what produces
            // the refusal this property is about (it is 300× the deadline's headroom).
            let client = GrpcChunkStore::connect_with_timeout(endpoint, Duration::from_secs(60))
                .await
                .expect("connect");
            let parked = FragmentId {
                chunk: 0x0016_0638,
                index: 0,
            };
            let control = FragmentId {
                chunk: 0x0016_0639,
                index: 0,
            };
            let body = |id: FragmentId| {
                let mut header = FragmentHeader::new_v1(id.chunk, 4);
                header.ec_fragment_index = id.index;
                Bytes::from(encode(&header, b"park"))
            };

            // Authorized now with 200 ms of headroom: live when the D server accepts the
            // write, long elapsed by the time it applies it. madsim virtualises
            // `SystemTime`, so this reads the simulator's clock — the same one the D
            // server's `FsChunkStore` judges against (ADR-0009, #619).
            #[allow(clippy::disallowed_methods)]
            let now = std::time::SystemTime::now();
            let deadline_millis = now
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 200;

            // The caller gives up after 500 ms — a quarter of the park. From here it is
            // not waiting for anything, exactly as 0016 stages it.
            assert!(
                timeout(
                    Duration::from_millis(500),
                    client.put_fragment(parked, body(parked), Some(deadline_millis)),
                )
                .await
                .is_err(),
                "the caller must still be parked when it gives up — if the D server \
                 answered inside 500 ms the scenario did not happen"
            );
            assert!(
                timeout(
                    Duration::from_millis(500),
                    client.put_fragment(control, body(control), None),
                )
                .await
                .is_err(),
                "the control write is parked the same way and abandoned the same way"
            );

            // Let both parked writes proceed to their application point, then look at
            // what the D server actually holds. Bounded, fail-closed reads (the rubric's
            // await discipline, `AGENTS.md:181-183`).
            sleep(Duration::from_secs(4)).await;

            let got = timeout(Duration::from_secs(60), client.get_fragment(parked))
                .await
                .expect("the read-back must be answered")
                .unwrap();
            assert!(
                got.is_none(),
                "the parked write landed after its authorization deadline and MUST have \
                 been refused by the D server — a caller-side bound cannot produce this: \
                 the caller stopped waiting 1.5 s before the write was applied"
            );

            let control_got = timeout(Duration::from_secs(60), client.get_fragment(control))
                .await
                .expect("the read-back must be answered")
                .unwrap();
            assert_eq!(
                control_got.as_deref(),
                Some(body(control).as_ref()),
                "the control — same park, same abandoned caller, no deadline — must land, \
                 which is what makes the refusal above the deadline's doing rather than \
                 the caller's disappearance"
            );
        })
        .await
        .expect("client task");
}

/// A [`wyrd_testkit::Clock`] anchored to the **real** `FsChunkStore`'s own on-disk
/// progress (issue #638): it answers `live` until the fragment's bytes appear under the
/// chunk directory — as the store's private scratch (`<index>.<seq>.tmp`) or, for a build
/// that judged too late, as the published `<index>.frag` — and `late` from that moment on,
/// i.e. from the instant the data write completed and the store is at its publication
/// point.
///
/// Property 6 parks the write in the D server's **accept queue**, so the store sees an
/// already-expired deadline the moment it is handed the write. This clock parks the
/// elapsing one layer deeper — *inside* the store, between its data write and its
/// publishing rename — which is the interval a D server that judged the deadline only on
/// entry would sail straight through.
struct AtStorePublicationPoint {
    chunk_dir: std::path::PathBuf,
    live: u64,
    late: u64,
}

impl wyrd_testkit::Clock for AtStorePublicationPoint {
    fn now_millis(&self) -> u64 {
        let bytes_on_disk = std::fs::read_dir(&self.chunk_dir)
            .map(|entries| {
                entries.flatten().any(|entry| {
                    matches!(
                        entry.path().extension().and_then(|e| e.to_str()),
                        Some("tmp") | Some("frag")
                    )
                })
            })
            .unwrap_or(false);
        if bytes_on_disk {
            self.late
        } else {
            self.live
        }
    }
}

/// Property 7 (issue #638) — the enforcement point, one layer below property 6: a write
/// whose deadline elapses **inside the D server's store**, after its bytes are on disk and
/// before it is published, must still be refused, and must leave nothing behind.
///
/// Property 6 stages 0016's own failure-mode row (the accept queue). This stages the
/// interval that row cannot reach: the store has already taken the write, has already
/// written its bytes, and only then discovers it is out of window. A D server whose guard
/// sits on entry — the shape a "check it when you accept it" implementation naturally
/// takes — publishes this write, and the read-back below finds it.
///
/// Everything is real: madsim's simulated network, the generated tonic client and service,
/// and the production `FsChunkStore` behind them. Only the store's clock is injected, and
/// it decides nothing about the write — it reports what the store's own directory shows.
#[madsim::test]
async fn a_write_that_expires_inside_the_d_servers_store_is_refused_before_publication() {
    let handle = Handle::current();
    let ip: IpAddr = "10.0.0.4".parse().unwrap();
    let dserver = handle.create_node().name("d-publish-point").ip(ip).build();
    let addr = format!("{ip}:{PORT}").parse().unwrap();

    let expiring = FragmentId {
        chunk: 0x0016_0640,
        index: 0,
    };
    let control = FragmentId {
        chunk: 0x0016_0641,
        index: 0,
    };

    dserver.spawn(async move {
        let dir = tempfile::tempdir().expect("temp dir");
        // `live` (9_500) and `late` (10_500) straddle the 10_000 deadline the client
        // sends below. The chunk directory watched is the one the expiring write uses;
        // the control write has no deadline, so it never consults the clock at all.
        let clock = AtStorePublicationPoint {
            chunk_dir: dir.path().join(format!("{:032x}", expiring.chunk)),
            live: 9_500,
            late: 10_500,
        };
        let store = Arc::new(
            wyrd_chunkstore_fs::FsChunkStore::open_with_clock(dir.path(), clock).expect("fs store"),
        );
        Server::builder()
            .add_service(ChunkStoreServer::new(ChunkStoreService::from_arc(store)))
            .serve(addr)
            .await
            .expect("d-server serve");
    });

    let client_ip: IpAddr = "10.0.0.3".parse().unwrap();
    let client_node = handle.create_node().name("client").ip(client_ip).build();
    // Let the server bind before the client dials (deterministic in sim time).
    sleep(Duration::from_secs(1)).await;

    let endpoint = format!("http://{ip}:{PORT}");
    client_node
        .spawn(async move {
            // Bounded, fail-closed dial (the rubric's await discipline,
            // `AGENTS.md:181-183`); generous, so nothing client-side can be what produces
            // the refusal.
            let client = GrpcChunkStore::connect_with_timeout(endpoint, Duration::from_secs(60))
                .await
                .expect("connect");
            let body = |id: FragmentId| {
                let mut header = FragmentHeader::new_v1(id.chunk, 4);
                header.ec_fragment_index = id.index;
                Bytes::from(encode(&header, b"pubp"))
            };

            // Bounded, fail-closed awaits (the rubric's await discipline,
            // `AGENTS.md:181-183`) — and generous, so nothing client-side can be what
            // produces the refusal.
            let err = timeout(
                Duration::from_secs(60),
                client.put_fragment(expiring, body(expiring), Some(10_000)),
            )
            .await
            .expect("the D server must answer")
            .expect_err(
                "a write whose deadline elapses between the store's data write and its \
                 publication must be refused at the publication point",
            );
            assert!(
                wyrd_traits::is_write_deadline_expired(err.as_ref()),
                "the refusal must cross the wire as the typed deadline class: {err}"
            );
            assert!(
                timeout(Duration::from_secs(60), client.get_fragment(expiring))
                    .await
                    .expect("the read-back must be answered")
                    .unwrap()
                    .is_none(),
                "and nothing may be left stored — a store that judged the deadline only \
                 when it accepted the write would have published these bytes"
            );

            // The control: same server, same store, no deadline — it lands. Without it a
            // D server that refused everything would pass.
            timeout(
                Duration::from_secs(60),
                client.put_fragment(control, body(control), None),
            )
            .await
            .expect("the D server must answer")
            .expect("a deadline-less write must store exactly as before");
            assert_eq!(
                timeout(Duration::from_secs(60), client.get_fragment(control))
                    .await
                    .expect("the read-back must be answered")
                    .unwrap()
                    .as_deref(),
                Some(body(control).as_ref()),
                "the control write is unaffected"
            );
        })
        .await
        .expect("client task");
}

/// A [`wyrd_testkit::Clock`] that steps past the deadline exactly when the store's
/// **publication completes** — when `<index>.frag` appears (issue #638).
///
/// Where [`AtStorePublicationPoint`] elapses between the data write and the rename, this
/// one elapses *across the rename itself*: the interval no pre-publication check can cover,
/// because `rename(2)` admits no predicate, cannot be cancelled, and on a hung device
/// returns whenever it returns.
struct AtStorePublicationCompletion {
    fragment_path: std::path::PathBuf,
    live: u64,
    late: u64,
}

impl wyrd_testkit::Clock for AtStorePublicationCompletion {
    fn now_millis(&self) -> u64 {
        if self.fragment_path.exists() {
            self.late
        } else {
            self.live
        }
    }
}

/// Property 8 (issue #638) — **a D server never acknowledges a publication it could not
/// verify landed in window**, asserted end to end over the simulated network.
///
/// Properties 6 and 7 cover writes the D server *refuses*. This one covers the case it
/// cannot refuse, because it only finds out afterwards: the first clock reading it can take
/// once publication returns is already past the deadline. The distinction is what makes
/// `Ok(())` mean anything — a D server that acknowledges here is telling its caller the
/// fragment landed inside `W_write` when it never checked, which is the same "bounds
/// acceptance, not effect" defect 0016 rejects for caller-side timeouts (`:1557-1564`), one
/// layer down and now on the server's side of the wire.
///
/// Three things must survive the wire, and only an end-to-end run proves it: the store's
/// verdict, its **effect** (`Unknown` — the bytes may be there, so the client must not hear
/// the clean refusal's definite "nothing landed"), and its class (`Indeterminate`).
/// Everything here is production but the injected clock: madsim's network, the generated
/// tonic client and service, and the real `FsChunkStore`.
#[madsim::test]
async fn a_publication_the_d_server_could_not_verify_is_reported_not_acknowledged() {
    let handle = Handle::current();
    let ip: IpAddr = "10.0.0.6".parse().unwrap();
    let dserver = handle.create_node().name("d-late-publish").ip(ip).build();
    let addr = format!("{ip}:{PORT}").parse().unwrap();

    let straggler = FragmentId {
        chunk: 0x0016_0642,
        index: 0,
    };
    let control = FragmentId {
        chunk: 0x0016_0643,
        index: 0,
    };

    dserver.spawn(async move {
        let dir = tempfile::tempdir().expect("temp dir");
        // `live` (9_500) and `late` (10_500) straddle the 10_000 deadline the client sends;
        // the step happens when the straggler's `.frag` appears, i.e. across its rename.
        let clock = AtStorePublicationCompletion {
            fragment_path: wyrd_chunkstore_fs::fragment_path(dir.path(), straggler),
            live: 9_500,
            late: 10_500,
        };
        let store = Arc::new(
            wyrd_chunkstore_fs::FsChunkStore::open_with_clock(dir.path(), clock).expect("fs store"),
        );
        Server::builder()
            .add_service(ChunkStoreServer::new(ChunkStoreService::from_arc(store)))
            .serve(addr)
            .await
            .expect("d-server serve");
    });

    let client_ip: IpAddr = "10.0.0.5".parse().unwrap();
    let client_node = handle.create_node().name("client").ip(client_ip).build();
    // Let the server bind before the client dials (deterministic in sim time).
    sleep(Duration::from_secs(1)).await;

    let endpoint = format!("http://{ip}:{PORT}");
    client_node
        .spawn(async move {
            // Bounded, fail-closed dial (the rubric's await discipline,
            // `AGENTS.md:181-183`); generous, so nothing client-side produces the outcome.
            let client = GrpcChunkStore::connect_with_timeout(endpoint, Duration::from_secs(60))
                .await
                .expect("connect");
            let body = |id: FragmentId| {
                let mut header = FragmentHeader::new_v1(id.chunk, 4);
                header.ec_fragment_index = id.index;
                Bytes::from(encode(&header, b"late"))
            };

            let err = timeout(
                Duration::from_secs(60),
                client.put_fragment(straggler, body(straggler), Some(10_000)),
            )
            .await
            .expect("the D server must answer")
            .expect_err(
                "the D server could not verify the publication landed in window, so it \
                 must not acknowledge the write",
            );
            let outcome = wyrd_traits::write_deadline_outcome(err.as_ref())
                .expect("the outcome must cross the wire as the typed deadline class");
            assert_eq!(
                outcome.effect,
                wyrd_traits::WriteEffect::Unknown,
                "and with its effect intact: that D server may hold the bytes, so telling \
                 the caller 'nothing landed' would be the one wire lie that matters: {err}"
            );
            assert_eq!(
                wyrd_traits::classify(err.as_ref()),
                wyrd_traits::ErrorClass::Indeterminate,
                "durable state changed, so the class must not read as terminal: {err}"
            );

            // The report is true on the far side of the wire as well.
            assert_eq!(
                timeout(Duration::from_secs(60), client.get_fragment(straggler))
                    .await
                    .expect("the read-back must be answered")
                    .unwrap()
                    .as_deref(),
                Some(body(straggler).as_ref()),
                "the report is honest in both directions: `Unknown` does not claim the \
                 bytes are absent, and here they are in fact present"
            );

            // The control: same server, same store, no deadline — acknowledged.
            timeout(
                Duration::from_secs(60),
                client.put_fragment(control, body(control), None),
            )
            .await
            .expect("the D server must answer")
            .expect("a deadline-less write must store exactly as before");
        })
        .await
        .expect("client task");
}

// ---- Property 9 (issue #560): a buffered PUT keeps its pending leases across a slow data
// phase, with several chunks in flight, racing the custodian GC; its brink leg also runs for a
// streaming PUT (issue #1276) ----

/// The pending-lease TTL of property 9's PUTs.
const PACED_TTL: u64 = 10_000;
/// Property 9's chunk size: small, so one object spans many RS(6,3) chunks.
const PACED_CHUNK: usize = 64;
/// Chunks per property-9 object: three windows of [`write::BUFFERED_WRITE_WINDOW`], so the write
/// slides its window past the first and a stall leaves chunks it never dispatched. In the steady
/// leg every D server takes at least `PACED_TTL / 8` per fragment write, so the data phase takes
/// at least two TTLs: no single lease stamp covers it.
const PACED_CHUNKS: usize = 3 * write::BUFFERED_WRITE_WINDOW;
/// The brink leg's chunk whose writes are held to just before the first lease's deadline: the
/// first chunk dispatched past the first window. Every other chunk is written in milliseconds and
/// none is renewed before it, so the renewal when it completes re-reads all the object's leases,
/// one metadata round trip each, before its batch lands.
const BRINK_CHUNK: usize = write::BUFFERED_WRITE_WINDOW;
/// Seeds each plain-`#[test]` sweep of a property-9 leg drives.
const PACED_SEEDS: u64 = 64;
/// The fault leg's wide chunks: 31 fragments, one more than `try_join_all` polls in a single pass,
/// so a chunk can be partly begun when a metadata call fails.
const WIDE: EcScheme = EcScheme::ReedSolomon { k: 20, m: 11 };
const WIDE_N: usize = 31;
/// How often the gate leg's GC starts a pass while the parked fragments land.
const GATE_GC_EVERY: u64 = 50;

/// Property 9's one clock: milliseconds of simulated time since the cluster was built. madsim
/// virtualises it, so it is seed-deterministic (ADR-0009). The write stamps, renews and commits
/// its leases on it, the D servers schedule their publications on it, and the custodian GC
/// classifies expired leases on it: one clock for the whole lease lifecycle.
#[derive(Debug, Clone, Copy)]
struct PacedClock {
    origin: madsim::time::Instant,
}

impl PacedClock {
    fn now(self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }
}

/// When property 9's D servers publish the fragment writes they receive, on [`PacedClock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pace {
    /// Throughput-bound: each D server publishes its writes one at a time, in the order they
    /// reach it, each taking a seed-chosen `[PACED_TTL/8, PACED_TTL/5]`. So a chunk's fragments
    /// complete out of order, and while one chunk completes the others in the window are still
    /// queued on the D servers.
    Steady,
    /// Latency-bound, a seed-chosen 1–5 ms per write, except from object chunk `from` on: the D
    /// servers park those writes on receipt and publish each at its own seed-chosen instant in
    /// `opens_at..=opens_at + spread`, past the chunks' leases. So the fragments of one chunk land
    /// apart from each other, with the custodian GC running between them.
    Gate {
        from: usize,
        opens_at: u64,
        spread: u64,
    },
    /// Latency-bound, except [`BRINK_CHUNK`]'s writes, which publish at `hold_until`, just before
    /// the first lease's deadline.
    Brink { hold_until: u64 },
    /// Latency-bound throughout.
    Quick,
}

/// A value in `lo..=hi`, drawn from `rng`.
fn between(rng: &mut rand_chacha::ChaCha8Rng, lo: u64, hi: u64) -> u64 {
    lo + rng_u64(rng) % (hi - lo + 1)
}

/// An RNG for one stream of a property-9 or property-10 run, drawn from the madsim run seed.
fn paced_rng(stream: u64) -> rand_chacha::ChaCha8Rng {
    use rand::SeedableRng;
    rand_chacha::ChaCha8Rng::seed_from_u64(Handle::current().seed() ^ stream)
}

/// What property 9's D servers did with the object's fragment writes, shared by all of them.
struct Pacer {
    clock: PacedClock,
    state: Mutex<PacerState>,
}

struct PacerState {
    pace: Pace,
    /// The id minted just before the object's chunk 0: chunk `i` is `base + 1 + i`.
    base: u128,
    /// When each D server is next free under [`Pace::Steady`].
    free_at: [u64; N],
    /// The object chunks each D server received a fragment write for, in the order they reached
    /// it. [`Pace::Steady`] publishes in this order, so the steady leg's outcome rests on it
    /// ([`assert_one_arrival_order`]).
    arrivals: [Vec<usize>; N],
    rng: rand_chacha::ChaCha8Rng,
    /// Every object chunk a D server received a fragment write for, by index.
    asked: BTreeSet<usize>,
    received: usize,
    landed: usize,
    /// The latest instant a received write is scheduled to publish at.
    last_publish_at: u64,
    /// When the PUT returned, once it has.
    returned_at: Option<u64>,
    /// The object's fragments that landed after the PUT returned.
    late: Vec<FragmentId>,
    /// Every fragment of the object that landed, and when.
    landings: Vec<(FragmentId, u64)>,
    /// When the custodian GC deleted each of the object's fragments it reclaimed.
    reclaimed: Vec<u64>,
    /// The fault leg's: how often, at most, the client yields before it sends a write, and whether
    /// a D server refuses a write once the metadata call has failed.
    yields: u64,
    refuse: bool,
    /// Every fragment write the client called for, in order, and those that answered.
    called: Vec<FragmentId>,
    answered: BTreeSet<FragmentId>,
    /// What had happened when the metadata call failed.
    fault: Option<AtFault>,
    /// The write a D server refused after that, and whether calls for other chunks were open.
    refused: Option<(FragmentId, bool)>,
}

/// Counts of the object's fragments when the fault leg's metadata call failed: writes called for,
/// writes answered, and fragments GC had deleted.
struct AtFault {
    called: usize,
    answered: usize,
    reclaimed: usize,
}

impl PacerState {
    /// Whether some chunk has had some of its `fragments` writes called for and not the others.
    fn partly_begun(&self, fragments: usize) -> bool {
        let mut begun: HashMap<u128, usize> = HashMap::new();
        for id in &self.called {
            *begun.entry(id.chunk).or_default() += 1;
        }
        begun.values().any(|&count| count < fragments)
    }

    /// The object's writes the client called for that have not answered.
    fn open(&self) -> impl Iterator<Item = FragmentId> + '_ {
        self.called
            .iter()
            .filter(|id| !self.answered.contains(id))
            .copied()
    }

    /// How many writes the D servers have received and neither published nor refused.
    fn unpublished(&self) -> usize {
        self.received - self.landed - usize::from(self.refused.is_some())
    }
}

impl Pacer {
    fn new(clock: PacedClock) -> Self {
        Self {
            clock,
            state: Mutex::new(PacerState {
                pace: Pace::Steady,
                base: 0,
                free_at: [0; N],
                arrivals: Default::default(),
                rng: paced_rng(0),
                asked: BTreeSet::new(),
                received: 0,
                landed: 0,
                last_publish_at: 0,
                returned_at: None,
                late: Vec::new(),
                landings: Vec::new(),
                reclaimed: Vec::new(),
                yields: 0,
                refuse: false,
                called: Vec::new(),
                answered: BTreeSet::new(),
                fault: None,
                refused: None,
            }),
        }
    }

    /// Pace the object whose chunk ids follow `base` by `pace`, drawing from `rng`.
    fn arm(&self, pace: Pace, base: u128, rng: rand_chacha::ChaCha8Rng) {
        let mut state = self.state.lock().unwrap();
        state.pace = pace;
        state.base = base;
        state.rng = rng;
    }

    /// The object chunk `id` belongs to, if it is one.
    fn chunk_of(state: &PacerState, id: FragmentId) -> Option<usize> {
        let chunk = id.chunk.checked_sub(state.base + 1)?;
        usize::try_from(chunk)
            .ok()
            .filter(|&chunk| chunk < PACED_CHUNKS)
    }

    /// The client called for the fragment write `id`: how often it yields before sending it.
    fn called(&self, id: FragmentId) -> u64 {
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        if Self::chunk_of(state, id).is_none() {
            return 0;
        }
        state.called.push(id);
        match state.yields {
            0 => 0,
            most => between(&mut state.rng, 0, most),
        }
    }

    /// The client's fragment write `id` answered.
    fn answered(&self, id: FragmentId) {
        let mut state = self.state.lock().unwrap();
        if Self::chunk_of(&state, id).is_some() {
            state.answered.insert(id);
        }
    }

    /// The metadata call the fault leg picked failed.
    fn metadata_failed(&self) {
        let mut state = self.state.lock().unwrap();
        state.fault = Some(AtFault {
            called: state.called.len(),
            answered: state.answered.len(),
            reclaimed: state.reclaimed.len(),
        });
    }

    /// Whether the D server about to publish the fragment write `id` refuses it instead: the first
    /// of the object's writes due once the metadata call has failed, if the leg refuses one.
    fn refuses(&self, id: FragmentId) -> bool {
        let mut state = self.state.lock().unwrap();
        let refuses = state.refuse
            && state.fault.is_some()
            && state.refused.is_none()
            && Self::chunk_of(&state, id).is_some();
        if refuses {
            let others_open = state.open().any(|open| open.chunk != id.chunk);
            state.refused = Some((id, others_open));
        }
        refuses
    }

    /// D server `dserver` received the fragment write `id`: when it publishes it.
    fn received(&self, dserver: usize, id: FragmentId) -> u64 {
        let now = self.clock.now();
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let Some(chunk) = Self::chunk_of(state, id) else {
            return now;
        };
        state.asked.insert(chunk);
        state.arrivals[dserver].push(chunk);
        state.received += 1;
        let publish_at = match state.pace {
            Pace::Steady => {
                let start = state.free_at[dserver].max(now);
                state.free_at[dserver] =
                    start + between(&mut state.rng, PACED_TTL / 8, PACED_TTL / 5);
                state.free_at[dserver]
            }
            Pace::Gate { from, .. } if chunk < from => now + between(&mut state.rng, 1, 5),
            Pace::Gate {
                opens_at, spread, ..
            } => (opens_at + between(&mut state.rng, 0, spread)).max(now),
            Pace::Brink { hold_until } if chunk == BRINK_CHUNK => hold_until.max(now),
            Pace::Brink { .. } | Pace::Quick => now + between(&mut state.rng, 1, 5),
        };
        state.last_publish_at = state.last_publish_at.max(publish_at);
        publish_at
    }

    /// A D server published the fragment write `id`.
    fn landed(&self, id: FragmentId) {
        let now = self.clock.now();
        let mut state = self.state.lock().unwrap();
        if Self::chunk_of(&state, id).is_some() {
            state.landed += 1;
            state.landings.push((id, now));
            if state.returned_at.is_some() {
                state.late.push(id);
            }
        }
    }

    /// A D server deleted the fragment `id`: the custodian GC reclaimed it.
    fn deleted(&self, id: FragmentId) {
        let now = self.clock.now();
        let mut state = self.state.lock().unwrap();
        if Self::chunk_of(&state, id).is_some() {
            state.reclaimed.push(now);
        }
    }

    /// The PUT returned at `at`: how many of the writes it dispatched the D servers had received
    /// and not yet published.
    fn returned(&self, at: u64) -> usize {
        let mut state = self.state.lock().unwrap();
        state.returned_at = Some(at);
        state.unpublished()
    }

    fn outstanding(&self) -> usize {
        self.state.lock().unwrap().unpublished()
    }

    /// The object chunks each D server received a fragment write for, in arrival order.
    fn arrivals(&self) -> [Vec<usize>; N] {
        self.state.lock().unwrap().arrivals.clone()
    }
}

/// The steady leg's premise (issue #1275): every D server received the object's chunks in one
/// order. [`Pace::Steady`] queues the writes on each D server separately and publishes them in
/// the order they arrived. With one order on every server, the chunk at the head of the queues
/// completes first everywhere, and chunks keep completing well inside half a TTL of each other.
/// With a different order on each server, every chunk can be last on some server: none completes
/// before the leases lapse, and `Conflict` is then the correct answer of a correct write path.
/// So a harness or madsim change that reorders arrivals must fail here, under its own name, and
/// not as a lease `Conflict` that points at the write path.
fn assert_one_arrival_order(arrivals: &[Vec<usize>; N]) {
    for (dserver, order) in arrivals.iter().enumerate() {
        assert_eq!(
            order, &arrivals[0],
            "steady-leg premise broken (#1275): D server {dserver} received the chunks in a \
             different order than D server 0. Pace::Steady publishes in arrival order, so the \
             lease outcome this leg asserts is not meaningful until the arrival order is one \
             again; this is a harness or madsim change, not a lease defect"
        );
    }
}

/// [`assert_one_arrival_order`] passes one order on every D server, whatever that order is.
#[test]
fn one_arrival_order_on_every_d_server_is_the_steady_legs_premise() {
    assert_one_arrival_order(&std::array::from_fn(|_| vec![2, 0, 1, 3]));
}

/// [`assert_one_arrival_order`] names the premise when a single D server saw two chunks swapped,
/// the smallest reordering there is.
#[test]
#[should_panic(expected = "steady-leg premise broken (#1275): D server 1 received")]
fn a_d_server_with_its_own_arrival_order_breaks_the_steady_legs_premise() {
    let mut arrivals: [Vec<usize>; N] = std::array::from_fn(|_| vec![0, 1, 2, 3]);
    arrivals[1].swap(1, 2);
    assert_one_arrival_order(&arrivals);
}

/// A property-9 D server: the in-memory [`DStore`] behind the real gRPC service, publishing each
/// write it receives when the [`Pacer`] says. The publication runs as its own task on the D
/// server, as the production store's blocking write runs on to its publish point after a client
/// reset drops the RPC handler (`chunkstore-grpc` `server.rs`, `0016` decision 5): a write whose
/// RPC the client dropped after the D server received it still lands.
struct PacedDServer {
    index: usize,
    store: Arc<DStore>,
    pacer: Arc<Pacer>,
}

#[async_trait]
impl ChunkStore for PacedDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        let publish_at = self.pacer.received(self.index, id);
        let store = Arc::clone(&self.store);
        let pacer = Arc::clone(&self.pacer);
        madsim::task::spawn(async move {
            sleep(Duration::from_millis(
                publish_at.saturating_sub(pacer.clock.now()),
            ))
            .await;
            if pacer.refuses(id) {
                return Err("the D server refused the write".into());
            }
            let put = store.put_fragment(id, fragment, deadline_millis).await;
            pacer.landed(id);
            put
        })
        .await
        .map_err(|err| wyrd_traits::BoxError::from(format!("publication task: {err:?}")))?
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.store.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.store.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.pacer.deleted(id);
        self.store.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.store.health().await
    }
}

/// The PUT's gRPC client for one property-9 D server. It records each fragment write as called for
/// and as answered, so a write whose call was dropped stays open in the [`Pacer`]. For the fault
/// leg's [`WIDE`] chunks it yields up to twice before it sends one, waking the task from inside the
/// poll, as a client does whose connection is not ready for another request.
struct PacedClient {
    inner: GrpcChunkStore,
    pacer: Arc<Pacer>,
}

#[async_trait]
impl ChunkStore for PacedClient {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        for _ in 0..self.pacer.called(id) {
            madsim::task::yield_now().await;
        }
        let put = self.inner.put_fragment(id, fragment, deadline_millis).await;
        self.pacer.answered(id);
        put
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.inner.health().await
    }
}

/// The metadata call of the PUT that the fault leg makes fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailedCall {
    /// The commit that leases this object chunk.
    Lease(usize),
    /// The first lease taken while a chunk is partly begun, or else the last chunk's. The chunks
    /// are [`WIDE`].
    LeaseMidChunk,
    /// The read of the leases in this renewal, counting from 1.
    RenewalRead(u64),
    /// The commit of this renewal, counting from 1.
    RenewalCommit(u64),
}

/// What became of a commit whose answer was lost: the simulated TiKV reports it as the production
/// adapter does, as a [`CommitUnknownResult`] that may still commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Applied,
    /// It lands just after the PUT has answered.
    LandsLater,
    NeverLands,
}

/// The fault leg's metadata fault.
#[derive(Debug, Clone, Copy)]
struct MetaFault {
    call: FailedCall,
    /// Of a commit; a read has none.
    fate: Fate,
}

/// A commit property 9's metadata store applied, in the order they applied.
#[derive(Debug, Clone)]
enum Applied {
    /// The custodian GC retired these `pending:` keys.
    Retired(Vec<Vec<u8>>),
    /// The write leased these `pending:` keys.
    Leased(Vec<Vec<u8>>),
    /// The write renewed these `pending:` keys. The batch had applied by `at`; the earliest lease
    /// it renewed lapsed at `deadline`, as the batch read it.
    Renewed {
        keys: Vec<Vec<u8>>,
        at: u64,
        deadline: u64,
    },
    /// The write published its object.
    Published,
}

/// Whether `batch` is a lease renewal: it puts only `pending:` entries, each required as read
/// (`metadata::renew_pending`). A lease is a blind put, and the create puts the inode.
fn is_renewal(batch: &WriteBatch) -> bool {
    !batch.puts.is_empty()
        && batch.deletes.is_empty()
        && batch.puts.iter().all(|(key, _)| {
            key.starts_with(b"pending:")
                && batch
                    .preconditions
                    .iter()
                    .any(|pre| &pre.key == key && pre.expected.is_some())
        })
}

/// Property 9's metadata store: the simulated-TiKV model, whose reads and commits each span a
/// network round trip, so GC can land between a renewal's read-back and its batch, or between the
/// create's lease guard and its commit. A renewal's batch can be made to take `renewal_lag` longer
/// to reach the store, as a slow metadata link delays it. It records every commit that applied,
/// in apply order (nothing is awaited between the model's apply and the record), and counts the
/// renewals that applied while D servers held writes of the object they had not yet published.
/// It also keeps, for each `pending:` key the write leased, the latest expiry the write gave it.
/// Under the fault leg one call of the PUT fails (`fault`), and `failed_with` is the error it got.
struct Ledger {
    inner: support::SimTikvMetadataStore,
    clock: PacedClock,
    pacer: Arc<Pacer>,
    renewal_lag: u64,
    applied: Mutex<Vec<Applied>>,
    renewed_while_writing: AtomicU64,
    /// Renewals the store refused: the writer had judged every lease live, and GC changed an entry
    /// before the batch landed.
    renewals_refused: AtomicU64,
    expiries: Mutex<HashMap<Vec<u8>, u64>>,
    fault: Option<MetaFault>,
    failed_with: Mutex<Option<String>>,
    /// The object's renewals begun.
    renewals: AtomicU64,
    /// The commit of [`Fate::LandsLater`].
    in_flight: Mutex<Option<WriteBatch>>,
}

impl Ledger {
    /// The `pending:` key of object chunk `chunk`.
    fn pending_key(&self, chunk: usize) -> Vec<u8> {
        metadata::pending_key(self.pacer.state.lock().unwrap().base + 1 + chunk as u128)
    }

    /// Fail the PUT's metadata call with `err`.
    fn fail<T>(&self, err: impl Into<wyrd_traits::BoxError>) -> Result<T> {
        let err = err.into();
        *self.failed_with.lock().unwrap() = Some(err.to_string());
        self.pacer.metadata_failed();
        Err(err)
    }

    /// The fate of the PUT's commit `batch`, if it is the call that fails.
    fn fails(&self, batch: &WriteBatch) -> Option<Fate> {
        let fault = self.fault?;
        let leases = |chunk| {
            batch.preconditions.is_empty()
                && matches!(&batch.puts[..], [(key, _)] if *key == self.pending_key(chunk))
        };
        let strikes = match fault.call {
            FailedCall::Lease(chunk) => leases(chunk),
            FailedCall::LeaseMidChunk => {
                let partly_begun = self.pacer.state.lock().unwrap().partly_begun(WIDE_N);
                leases(PACED_CHUNKS - 1) || partly_begun && (0..PACED_CHUNKS).any(leases)
            }
            FailedCall::RenewalCommit(nth) => {
                is_renewal(batch) && self.renewals.load(Ordering::SeqCst) == nth
            }
            FailedCall::RenewalRead(_) => false,
        };
        strikes.then_some(fault.fate)
    }

    async fn apply(&self, batch: WriteBatch, by_gc: bool) -> Result<CommitOutcome> {
        let pending = |key: &[u8]| key.starts_with(b"pending:");
        let renewal = !by_gc && is_renewal(&batch);
        let deadline = batch
            .preconditions
            .iter()
            .filter(|pre| pending(&pre.key))
            .filter_map(|pre| pre.expected.as_ref())
            .map(|bytes| {
                metadata::decode_pending_entry(bytes)
                    .expect("a lease")
                    .lease_expiry_millis
            })
            .min()
            .unwrap_or(u64::MAX);
        let leased: Vec<Vec<u8>> = batch
            .puts
            .iter()
            .filter(|(key, _)| pending(key))
            .map(|(key, _)| key.clone())
            .collect();
        let stamped: Vec<(Vec<u8>, u64)> = batch
            .puts
            .iter()
            .filter(|(key, _)| !by_gc && pending(key))
            .map(|(key, value)| {
                let entry = metadata::decode_pending_entry(value).expect("a lease");
                (key.clone(), entry.lease_expiry_millis)
            })
            .collect();
        let publishes = batch.puts.iter().any(|(key, _)| !pending(key));
        let retired: Vec<Vec<u8>> = batch
            .deletes
            .iter()
            .filter(|key| pending(key))
            .cloned()
            .collect();
        if renewal && self.renewal_lag > 0 {
            sleep(Duration::from_millis(self.renewal_lag)).await;
        }
        let outcome = self.inner.commit(batch).await?;
        let at = self.clock.now();
        if outcome == CommitOutcome::Conflict {
            if renewal {
                self.renewals_refused.fetch_add(1, Ordering::SeqCst);
            }
            return Ok(outcome);
        }
        let mut expiries = self.expiries.lock().unwrap();
        for (key, expiry) in stamped {
            let latest = expiries.entry(key).or_insert(expiry);
            *latest = (*latest).max(expiry);
        }
        drop(expiries);
        let mut applied = self.applied.lock().unwrap();
        if by_gc {
            if !retired.is_empty() {
                applied.push(Applied::Retired(retired));
            }
        } else if renewal {
            if self.pacer.outstanding() > 0 {
                self.renewed_while_writing.fetch_add(1, Ordering::SeqCst);
            }
            applied.push(Applied::Renewed {
                keys: leased,
                at,
                deadline,
            });
        } else {
            if !leased.is_empty() {
                applied.push(Applied::Leased(leased));
            }
            if publishes {
                applied.push(Applied::Published);
            }
        }
        Ok(outcome)
    }
}

#[async_trait]
impl MetadataStore for Ledger {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    /// The data phase reads only to renew, and every renewal covers the object's first chunk.
    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let read = wyrd_testkit::test_double_get_many(self, keys).await;
        if keys.contains(&self.pending_key(0).as_slice()) {
            let nth = self.renewals.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fault.map(|fault| fault.call) == Some(FailedCall::RenewalRead(nth)) {
                return self.fail(TransientFault::new("simulated-TiKV: the read timed out"));
            }
        }
        read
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
        let Some(fate) = self.fails(&batch) else {
            return self.apply(batch, false).await;
        };
        if fate == Fate::LandsLater {
            *self.in_flight.lock().unwrap() = Some(batch.clone());
        }
        match fate {
            Fate::Applied => {
                self.apply(batch, false).await?;
            }
            // The request is on its way, or lost, for as long as the writer waits for an answer.
            Fate::LandsLater | Fate::NeverLands => sleep(Duration::from_millis(2)).await,
        }
        self.fail(CommitUnknownResult {
            backend: "tikv (simulated)",
            code: None,
            detail: "the answer to the commit was lost".to_owned(),
            may_still_commit: true,
        })
    }
}

/// The custodian GC's handle on the [`Ledger`]: the same store, its commits recorded as GC's.
struct GcSide(Arc<Ledger>);

#[async_trait]
impl MetadataStore for GcSide {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.0.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.0.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.0.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.apply(batch, true).await
    }
}

/// The custodian GC over property 9's cluster: the real fenced [`reconcile_step`] running a GC
/// pass that reclaims expired-lease garbage ([`ExpiredPendingPolicy::Reclaim`]), deleting the
/// fragments over gRPC before it retires their `pending:` entries, on the write's clock.
struct Gc {
    meta: GcSide,
    fleet: Vec<GrpcChunkStore>,
    zone: FencedZone,
    custodian: Custodian,
    _coord: MemCoordination,
}

impl Gc {
    async fn new(meta: GcSide, endpoints: &[String]) -> Self {
        let mut fleet = Vec::new();
        for endpoint in endpoints {
            fleet.push(
                GrpcChunkStore::connect(endpoint.clone())
                    .await
                    .expect("connect"),
            );
        }
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-gc").await.unwrap();
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        Self {
            meta,
            fleet,
            zone,
            custodian,
            _coord: coord,
        }
    }

    /// One GC pass at `now_millis`. Returns whether it ran to its end: on the simulated-TiKV
    /// model, as on the real adapter, a blind batch that meets a key an in-flight commit holds
    /// locked (a renewal, the create) is an error, never a silent conflict, and the next pass
    /// retries.
    async fn pass(&self, now_millis: u64) -> bool {
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = self
            .fleet
            .iter()
            .enumerate()
            .map(|(index, store)| (index as DServerId, store as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta: &self.meta,
            fleet: &fleet,
            grace_window_millis: PACED_TTL,
            expired_pending: ExpiredPendingPolicy::Reclaim,
            observation_clock: None,
            profile: wyrd_core::multipart::Budget::shipped(),
        };
        match reconcile_step(
            &self.zone,
            &self.custodian,
            Some(&ctx),
            None,
            None,
            None,
            None,
            now_millis,
        )
        .await
        {
            Ok(_) => true,
            Err(err) => {
                assert!(
                    err.to_string().contains("lock race"),
                    "the GC pass failed for another reason: {err}"
                );
                false
            }
        }
    }
}

/// When the GC passes beside the write run: at a seed-chosen cadence of
/// `[PACED_TTL/20, PACED_TTL/4]`, except inside `dense = (from, to, every)`, where a pass starts
/// `every` ms after the last one ended.
#[derive(Debug, Clone, Copy)]
struct GcPlan {
    dense: Option<(u64, u64, u64)>,
}

/// GC passes beside the write until `done`, by `plan`. Returns how many ran to their end, and the
/// instant each pass started.
async fn gc_beside(
    gc: Gc,
    clock: PacedClock,
    mut rng: rand_chacha::ChaCha8Rng,
    plan: GcPlan,
    done: Arc<AtomicBool>,
) -> (u64, Vec<u64>) {
    let (mut passes, mut starts) = (0, Vec::new());
    while !done.load(Ordering::SeqCst) {
        let now = clock.now();
        let mut next = now + between(&mut rng, PACED_TTL / 20, PACED_TTL / 4);
        if let Some((from, to, every)) = plan.dense {
            if now < from {
                next = next.min(from);
            } else if now < to {
                next = now + every;
            }
        }
        sleep(Duration::from_millis(next - now)).await;
        if done.load(Ordering::SeqCst) {
            break;
        }
        starts.push(clock.now());
        if gc.pass(clock.now()).await {
            passes += 1;
        }
    }
    (passes, starts)
}

/// Which property-9 leg a PUT runs: the [`Pace`] and the GC plan, relative to its start.
#[derive(Debug, Clone, Copy)]
enum Leg {
    /// [`Pace::Steady`], GC at its cadence throughout.
    Steady,
    /// [`Pace::Gate`] from chunk `from`: each fragment of the parked chunks publishes at its own
    /// instant in the half TTL from two TTLs in. GC runs at its cadence throughout, and starts a
    /// pass every [`GATE_GC_EVERY`] ms across those landings.
    Gate { from: usize },
    /// [`Pace::Brink`]: [`BRINK_CHUNK`] publishes `early` ms before one TTL in, and the renewal
    /// when it completes takes `renewal_lag` ms longer to reach the store. GC runs every
    /// millisecond from 50 ms before one TTL in to 100 ms after it.
    Brink { early: u64, renewal_lag: u64 },
    /// One metadata call of the PUT fails while its fragment writes are on their way.
    /// [`Pace::Steady`], so that renewals come due; or, for [`FailedCall::LeaseMidChunk`],
    /// [`Pace::Quick`] and a client that yields up to twice before it sends each write, so that it
    /// takes several polls to begin a chunk. With `refuse`, a D server refuses the first write due
    /// after the fault. GC at its cadence throughout.
    Fault { fault: MetaFault, refuse: bool },
}

/// Which PUT path a property-9 run drives.
#[derive(Debug, Clone, Copy)]
enum Path {
    /// `write::write_new_object`.
    Buffered,
    /// `write::stream_write_data` and then `write::commit_create`, as the gateway's streaming PUT
    /// composes them.
    Streaming,
}

/// What one property-9 PUT did.
#[derive(Debug)]
struct PacedRun {
    /// The create's answer; `Conflict` too for a PUT that answered an error: a streaming one that
    /// ended with [`write::WriteError::LeaseLapsed`] before it had a plan to commit, or one that
    /// answered the error of the metadata call the fault leg made fail.
    outcome: CommitOutcome,
    /// Whether a streaming PUT ended with [`write::WriteError::LeaseLapsed`].
    lease_lapsed: bool,
    /// How long the PUT ran.
    took: u64,
    /// GC passes that ran to their end beside it.
    gc_passes: u64,
    /// Whether a GC pass started between the first and the last landing of one chunk's fragments.
    gc_between_landings: bool,
    /// The object chunks a D server received a fragment write for.
    asked: BTreeSet<usize>,
    /// The object's leases GC retired, and its fragments GC deleted, before the PUT returned.
    retired: usize,
    reclaimed: usize,
    /// Fragment writes the D servers had received and not published when the PUT returned.
    outstanding: usize,
    /// The object's fragments that landed after the PUT returned.
    late: usize,
    /// Renewals that applied while D servers held unpublished writes of the object.
    renewed_while_writing: u64,
    /// Renewals the store refused because GC had revoked a lease before they landed.
    renewals_refused: u64,
    /// Renewals that applied while every lease they extended was still live.
    renewed_in_time: usize,
    /// The first renewal that applied at or past its deadline: `(at, deadline)`.
    late_renewal: Option<(u64, u64)>,
    /// What a PUT that answered the metadata error had done, under the fault leg.
    faulted: Option<Faulted>,
}

/// What a PUT whose metadata call failed did with its fragment writes, as the client saw them.
#[derive(Debug)]
struct Faulted {
    /// Calls open when the metadata call failed, and calls made after it.
    open_at_fault: usize,
    called_after: usize,
    /// The PUT's fragments GC deleted after the metadata call failed and before the PUT answered.
    reclaimed_in_wait: usize,
    /// Whether a chunk had some of its fragment writes called for and not others.
    partly_begun: bool,
    /// Whether a D server refused a write after the fault while calls for other chunks were open.
    refused_beside_others: bool,
    /// The writes, outside the chunk of the refused one, whose call had not answered when the PUT
    /// did, or that landed on a D server after it.
    unwaited: BTreeSet<FragmentId>,
}

/// Start a cluster of [`PacedDServer`]s sharing one [`Pacer`]. Returns the cluster, the pacer and
/// each D server's store.
async fn start_paced() -> (Cluster, Arc<Pacer>, [Arc<DStore>; N]) {
    let pacer = Arc::new(Pacer::new(PacedClock {
        origin: madsim::time::Instant::now(),
    }));
    let stores: [Arc<DStore>; N] = std::array::from_fn(|_| Arc::new(DStore::new(StoreFault::None)));
    let servers: [Arc<PacedDServer>; N] = std::array::from_fn(|index| {
        Arc::new(PacedDServer {
            index,
            store: Arc::clone(&stores[index]),
            pacer: Arc::clone(&pacer),
        })
    });
    let cluster = Cluster::start_serving(servers).await;
    (cluster, pacer, stores)
}

/// One PUT of [`PACED_CHUNKS`] RS(6,3) chunks through `path`, over the cluster's real gRPC fan-out
/// to D servers paced by `leg`, while the custodian GC runs beside it on the same clock. Chunk ids
/// are minted above `base`. Once the PUT returns, any write the D servers still hold is let land.
///
/// Asserted at every seed, whichever way the race went, from the order the commits applied in:
///  * **no lease is revived** — no `pending:` key GC retired is ever leased or renewed again;
///  * **no publication over a lease GC retired**, nor **after a renewal that landed at or past
///    its deadline** — the lease it extended was already dead;
///  * **no renewal lands once GC has deleted a fragment** of the object — GC revokes the lease
///    first (#557), so the batch that pins it is refused from then on;
///  * **a published object is whole** — GC deleted none of its fragments, every one is on its D
///    server, it reads back byte-identical, and its pending entries are released;
///  * **a refused PUT publishes nothing**, and neither does one that answers an error, which only
///    the fault leg's may do, and then the error its metadata call failed with.
///
/// The gate and fault legs also run one more GC pass once every write has landed and every lease
/// has expired, and assert what is left of the refused PUT: **no lease**, but under the fault leg
/// that of a chunk that never had a fragment, and **no fragment but one GC could not see** — a
/// fragment of a chunk whose lease GC retired, which landed only after that chunk's last lease had
/// expired. GC retires an expired chunk's `pending:` entry once it has reclaimed every fragment its
/// listing found (`custodian::gc::reconcile`), so a fragment that lands after that listing is
/// left with no record naming it, and kept. The write cannot prevent that landing: it needs a
/// chunk whose own fragment writes outlast its lease, a stall the write fails closed on, and a D
/// server publishes a write it received however late. On `main` every buffered PUT whose data
/// phase outlasted the TTL left its fragments landing past their leases, and a crashed writer
/// still does. Bounding it is GC's: a late-write bound on retiring a `pending:` entry, as
/// `LATE_WRITE_DEADLINE_MILLIS` bounds sweeping an orphan mark. That is the custodian sweep, which
/// #560 leaves as it is.
async fn paced_put(
    cluster: &Cluster,
    pacer: &Arc<Pacer>,
    stores: &[Arc<DStore>; N],
    path: Path,
    leg: Leg,
    base: u128,
) -> PacedRun {
    let endpoints = cluster.endpoints.clone();
    let pacer = Arc::clone(pacer);
    let stores = stores.clone();
    let pace_rng = paced_rng(base as u64);
    let gc_rng = paced_rng(!(base as u64));
    let fault = match leg {
        Leg::Fault { fault, .. } => Some(fault),
        _ => None,
    };
    let wide = fault.is_some_and(|fault| fault.call == FailedCall::LeaseMidChunk);
    let (scheme, fragments) = if wide { (WIDE, WIDE_N) } else { (RS, N) };
    on_client(cluster, move || async move {
        let clock = pacer.clock;
        let start = clock.now();
        let (pace, plan, renewal_lag) = match leg {
            Leg::Steady => (Pace::Steady, GcPlan { dense: None }, 0),
            Leg::Gate { from } => {
                let (opens_at, spread) = (start + 2 * PACED_TTL, PACED_TTL / 2);
                (
                    Pace::Gate {
                        from,
                        opens_at,
                        spread,
                    },
                    GcPlan {
                        dense: Some((opens_at - 100, opens_at + spread + 100, GATE_GC_EVERY)),
                    },
                    0,
                )
            }
            Leg::Brink { early, renewal_lag } => (
                Pace::Brink {
                    hold_until: start + PACED_TTL - early,
                },
                GcPlan {
                    dense: Some((start + PACED_TTL - 50, start + PACED_TTL + 250, 1)),
                },
                renewal_lag,
            ),
            Leg::Fault { refuse, .. } => {
                let mut state = pacer.state.lock().unwrap();
                state.refuse = refuse;
                state.yields = if wide { 2 } else { 0 };
                let pace = if wide { Pace::Quick } else { Pace::Steady };
                (pace, GcPlan { dense: None }, 0)
            }
        };
        pacer.arm(pace, base, pace_rng);
        let mut clients = Vec::new();
        for e in &endpoints {
            clients.push(PacedClient {
                inner: GrpcChunkStore::connect(e.clone()).await.expect("connect"),
                pacer: Arc::clone(&pacer),
            });
        }
        let chunks = FanoutChunkStore::new(clients);
        let meta = Arc::new(Ledger {
            inner: support::SimTikvMetadataStore::new(),
            clock,
            pacer: Arc::clone(&pacer),
            renewal_lag,
            applied: Mutex::new(Vec::new()),
            renewed_while_writing: AtomicU64::new(0),
            renewals_refused: AtomicU64::new(0),
            expiries: Mutex::new(HashMap::new()),
            fault,
            failed_with: Mutex::new(None),
            renewals: AtomicU64::new(0),
            in_flight: Mutex::new(None),
        });
        // Under the fault leg, an object published before the PUT. GC must leave it alone.
        let kept: Vec<u8> = (0..PACED_CHUNK as u8).collect();
        if fault.is_some() {
            let outcome = write::write_new_object(
                &*meta,
                &chunks,
                0,
                "kept",
                2,
                &kept,
                PACED_CHUNK,
                RS,
                move || clock.now(),
                PACED_TTL,
                ids_from(base + 0x100),
            )
            .await
            .expect("the object beside the PUT is published");
            assert_eq!(outcome, CommitOutcome::Committed);
        }
        let done = Arc::new(AtomicBool::new(false));
        let gc = madsim::task::spawn(gc_beside(
            Gc::new(GcSide(Arc::clone(&meta)), &endpoints).await,
            clock,
            gc_rng,
            plan,
            Arc::clone(&done),
        ));
        let payload: Vec<u8> = (0..PACED_CHUNK * PACED_CHUNKS)
            .map(|i| (i * 7) as u8)
            .collect();

        let (outcome, lease_lapsed) = match path {
            Path::Buffered => {
                let answer = write::write_new_object(
                    &*meta,
                    &chunks,
                    0,
                    "obj",
                    1,
                    &payload,
                    PACED_CHUNK,
                    scheme,
                    move || clock.now(),
                    PACED_TTL,
                    ids_from(base),
                )
                .await;
                let failed_with = meta.failed_with.lock().unwrap().clone();
                assert_eq!(
                    answer.as_ref().err().map(ToString::to_string),
                    failed_with,
                    "the PUT answers the error its metadata call failed with, and no other"
                );
                (answer.unwrap_or(CommitOutcome::Conflict), false)
            }
            Path::Streaming => streaming_put(&meta, &chunks, &payload, clock, base).await,
        };
        let finished = clock.now();
        let outstanding = pacer.returned(finished);
        let (unanswered, reclaimed) = {
            // Read with `finished`, before anything is awaited: GC is still running.
            let state = pacer.state.lock().unwrap();
            (state.open().collect::<Vec<_>>(), state.reclaimed.len())
        };
        let in_flight = meta.in_flight.lock().unwrap().take();
        if let Some(batch) = in_flight {
            // `Conflict` if it is a renewal and GC has revoked one of the leases since.
            meta.apply(batch, false).await.expect("the commit lands");
        }
        done.store(true, Ordering::SeqCst);
        let (gc_passes, gc_starts) = gc.await.expect("GC task");

        // Let any write the D servers still hold land.
        let settle_at = pacer.state.lock().unwrap().last_publish_at + 10;
        let now = clock.now();
        sleep(Duration::from_millis(settle_at.saturating_sub(now))).await;
        assert_eq!(
            pacer.outstanding(),
            0,
            "every write a D server received has landed"
        );

        // The order the commits applied in, read for the ordering invariants.
        let ours: BTreeSet<Vec<u8>> = (1..=PACED_CHUNKS as u128)
            .map(|i| metadata::pending_key(base + i))
            .collect();
        let applied = meta.applied.lock().unwrap().clone();
        let mut retired: BTreeSet<Vec<u8>> = Default::default();
        let mut late_renewal = None;
        let mut renewed_in_time = 0;
        for event in &applied {
            match event {
                Applied::Retired(keys) => retired.extend(keys.iter().cloned()),
                Applied::Leased(keys) | Applied::Renewed { keys, .. } => {
                    for key in keys {
                        assert!(
                            !retired.contains(key),
                            "{} was leased again after GC retired it",
                            key.escape_ascii()
                        );
                    }
                    if let Applied::Renewed { at, deadline, .. } = *event {
                        if at < deadline {
                            renewed_in_time += 1;
                        } else if late_renewal.is_none() {
                            late_renewal = Some((at, deadline));
                        }
                    }
                }
                Applied::Published => {
                    let lost = retired.intersection(&ours).count();
                    assert_eq!(
                        lost, 0,
                        "published over {lost} lease(s) GC had already retired"
                    );
                    assert_eq!(
                        late_renewal, None,
                        "published after a renewal that landed at or past its deadline: it may \
                         have extended a lease GC had read as expired"
                    );
                }
            }
        }
        let (first_reclaim, late) = {
            let state = pacer.state.lock().unwrap();
            (state.reclaimed.first().copied(), state.late.clone())
        };
        let reclaimed_before_late_renewal = matches!(
            (first_reclaim, late_renewal),
            (Some(reclaim), Some((at, _))) if reclaim < at
        );
        assert!(
            !reclaimed_before_late_renewal,
            "a renewal landed after GC had deleted a fragment of the object: {late_renewal:?}"
        );

        match outcome {
            CommitOutcome::Committed => {
                assert!(
                    applied
                        .iter()
                        .any(|event| matches!(event, Applied::Published)),
                    "a committed PUT applied its publication"
                );
                assert_eq!(
                    first_reclaim, None,
                    "GC deleted none of a published object's fragments"
                );
                assert_whole(&meta, &chunks, "obj", 1, &payload).await;
                assert!(
                    meta.scan(b"pending:").await.unwrap().is_empty(),
                    "a winning commit releases every pending entry"
                );
            }
            CommitOutcome::Conflict => {
                assert_eq!(
                    read::resolve(&*meta, 0, "obj").await.unwrap(),
                    None,
                    "a refused PUT publishes nothing"
                );
            }
        }

        // When each fragment of the object landed, and whether a GC pass started between the first
        // and the last landing of one chunk's fragments.
        let landed_at: HashMap<FragmentId, u64> = pacer
            .state
            .lock()
            .unwrap()
            .landings
            .iter()
            .copied()
            .collect();
        let mut spans: HashMap<u128, (u64, u64)> = HashMap::new();
        for (frag, at) in &landed_at {
            let span = spans.entry(frag.chunk).or_insert((*at, *at));
            *span = (span.0.min(*at), span.1.max(*at));
        }
        let gc_between_landings = spans
            .values()
            .any(|&(first, last)| gc_starts.iter().any(|&at| first < at && at < last));

        if matches!(leg, Leg::Gate { .. } | Leg::Fault { .. }) {
            // The gate leg's leases have all lapsed by now; the fault leg's may still be live.
            let lapsed_at = meta.expiries.lock().unwrap().values().copied().max();
            let until_lapsed = lapsed_at.unwrap_or(0).saturating_sub(clock.now());
            sleep(Duration::from_millis(until_lapsed)).await;
            let gc = Gc::new(GcSide(Arc::clone(&meta)), &endpoints).await;
            assert!(gc.pass(clock.now()).await, "the reclaiming GC pass ran");
            // What the pass left of the object is only what GC could not see: a fragment of a
            // chunk whose lease GC had already retired, which landed after the last expiry the
            // write gave that chunk's lease ([`paced_put`]).
            let expiries = meta.expiries.lock().unwrap().clone();
            for (dserver, store) in stores.iter().enumerate() {
                for frag in store.list_fragments().await.unwrap() {
                    if !(base + 1..=base + PACED_CHUNKS as u128).contains(&frag.chunk) {
                        continue;
                    }
                    let key = metadata::pending_key(frag.chunk);
                    assert!(
                        retired.contains(&key),
                        "D server {dserver} still holds {frag:?}, whose lease GC never retired"
                    );
                    let expiry = expiries[&key];
                    let landed = landed_at[&frag];
                    assert!(
                        landed >= expiry,
                        "D server {dserver} still holds {frag:?}, which landed at {landed}, while \
                         its chunk's lease was live until {expiry}"
                    );
                }
            }
            // GC retires a lease with the last fragment it reclaims, so it keeps the lease of a
            // chunk that never had one (#1301): one leased but not begun when a metadata call
            // failed.
            let never_landed: BTreeSet<Vec<u8>> = match leg {
                Leg::Fault { .. } => (1..=PACED_CHUNKS as u128)
                    .filter(|i| !landed_at.keys().any(|frag| frag.chunk == base + i))
                    .map(|i| metadata::pending_key(base + i))
                    .collect(),
                _ => BTreeSet::new(),
            };
            let leases_left = meta
                .scan(b"pending:")
                .await
                .unwrap()
                .into_iter()
                .filter(|(key, _)| ours.contains(key) && !never_landed.contains(key))
                .count();
            assert_eq!(
                leases_left, 0,
                "GC retired every lease the refused PUT left"
            );
        }
        if fault.is_some() {
            assert_whole(&meta, &chunks, "kept", 2, &kept).await;
        }

        let state = pacer.state.lock().unwrap();
        let asked = state.asked.clone();
        let faulted = state.fault.as_ref().map(|at| {
            let refused = state.refused.map(|(id, _)| id.chunk);
            Faulted {
                open_at_fault: at.called - at.answered,
                called_after: state.called.len() - at.called,
                reclaimed_in_wait: reclaimed - at.reclaimed,
                partly_begun: state.partly_begun(fragments),
                refused_beside_others: matches!(state.refused, Some((_, true))),
                unwaited: unanswered
                    .iter()
                    .chain(&late)
                    .filter(|id| Some(id.chunk) != refused)
                    .copied()
                    .collect(),
            }
        });
        PacedRun {
            outcome,
            lease_lapsed,
            took: finished - start,
            gc_passes,
            gc_between_landings,
            asked,
            retired: applied
                .iter()
                .map(|event| match event {
                    Applied::Retired(keys) => keys.iter().filter(|key| ours.contains(*key)).count(),
                    _ => 0,
                })
                .sum(),
            reclaimed,
            outstanding,
            late: late.len(),
            renewed_while_writing: meta.renewed_while_writing.load(Ordering::SeqCst),
            renewals_refused: meta.renewals_refused.load(Ordering::SeqCst),
            renewed_in_time,
            late_renewal,
            faulted,
        }
    })
    .await
}

/// Assert that the published object `name`, whose inode is `inode_id`, is whole: **every** fragment
/// its committed map names is on its D server, and it reads back as `payload`. The read alone
/// would not notice a lost fragment, as long as `K` of each chunk are left.
async fn assert_whole(
    meta: &Ledger,
    chunks: &FanoutChunkStore<PacedClient>,
    name: &str,
    inode_id: u64,
    payload: &[u8],
) {
    let inode = read::read_inode(meta, inode_id)
        .await
        .unwrap()
        .expect("the committed inode");
    let map = inode
        .chunk_map
        .as_flat()
        .expect("a single PUT is a flat map");
    assert_eq!(map.len(), payload.len().div_ceil(PACED_CHUNK));
    for chunk_ref in map {
        for index in 0..N as u16 {
            let id = FragmentId {
                chunk: chunk_ref.id,
                index,
            };
            assert!(
                chunks.get_fragment(id).await.unwrap().is_some(),
                "fragment {id:?} the committed map of {name} names survives on its D server"
            );
        }
    }
    assert_eq!(
        read::read_path(meta, chunks, 0, name)
            .await
            .unwrap()
            .as_deref(),
        Some(payload),
        "{name} reads back byte-identical"
    );
}

/// A streaming PUT of `payload` through `write::stream_write_data`, committed and released as the
/// gateway's streaming PUT does. Returns its outcome and whether it ended with
/// [`write::WriteError::LeaseLapsed`], the one error it may answer.
async fn streaming_put(
    meta: &Ledger,
    chunks: &FanoutChunkStore<PacedClient>,
    payload: &[u8],
    clock: PacedClock,
    base: u128,
) -> (CommitOutcome, bool) {
    let body: Vec<Result<Bytes>> = payload
        .chunks(PACED_CHUNK)
        .map(|piece| Ok(Bytes::copy_from_slice(piece)))
        .collect();
    let plan = match write::stream_write_data(
        meta,
        chunks,
        futures_util::stream::iter(body),
        PACED_CHUNK,
        RS,
        move || clock.now(),
        PACED_TTL,
        ids_from(base),
    )
    .await
    {
        Ok(plan) => plan,
        Err(err) => {
            assert!(
                matches!(
                    err.downcast_ref::<write::WriteError>(),
                    Some(write::WriteError::LeaseLapsed { .. })
                ),
                "a streaming PUT that loses its leases answers LeaseLapsed, not {err}"
            );
            return (CommitOutcome::Conflict, true);
        }
    };
    let outcome = write::commit_create(meta, None, 0, "obj", 1, &plan, clock.now())
        .await
        .expect("the commit answers Committed or Conflict, never an error");
    if outcome == CommitOutcome::Committed {
        write::release(meta, &plan).await.expect("release");
    }
    (outcome, false)
}

/// The brink leg's seed-chosen timing: [`BRINK_CHUNK`] publishes up to 60 ms before one TTL in,
/// and the renewal when it completes takes up to 40 ms longer to reach the store. Its re-read of
/// the object's leases alone takes a round trip per lease, so its batch lands on either side of
/// the first lease's deadline.
fn brink() -> Leg {
    let mut rng = rand_seed();
    Leg::Brink {
        early: between(&mut rng, 0, 80),
        renewal_lag: between(&mut rng, 0, 160),
    }
}

/// Property 9 (issue #560), steady leg — throughput-bound D servers take a data phase of at least
/// two TTLs, each chunk completing well inside half a TTL of the last, while the custodian GC
/// runs beside it reclaiming expired-lease garbage: the PUT commits with every fragment intact,
/// and its renewals apply while other chunks' writes are still queued on the D servers.
#[madsim::test]
async fn buffered_put_keeps_its_leases_through_a_slow_data_phase_beside_gc() {
    let (cluster, pacer, stores) = start_paced().await;

    let run = paced_put(
        &cluster,
        &pacer,
        &stores,
        Path::Buffered,
        Leg::Steady,
        0x560_000,
    )
    .await;
    // The premise first: without it the outcome below says nothing about the leases (#1275).
    assert_one_arrival_order(&pacer.arrivals());
    assert_eq!(
        run.outcome,
        CommitOutcome::Committed,
        "a buffered PUT that keeps completing chunks keeps its leases through the commit"
    );
    assert!(
        run.took >= 2 * PACED_TTL,
        "the data phase ran {} ms, under the two TTLs no single stamp covers",
        run.took
    );
    assert!(
        run.gc_passes >= 4,
        "GC ran beside the PUT ({} passes)",
        run.gc_passes
    );
    assert!(
        run.renewed_while_writing >= 1,
        "a renewal applied while other chunks' writes were queued on the D servers"
    );
}

/// Property 9 (issue #560), gate leg — the D servers park every write from a seed-chosen chunk
/// on, and publish each of those fragments at its own instant in the half TTL from two TTLs in,
/// while the custodian GC runs throughout, a pass every [`GATE_GC_EVERY`] ms across the landings.
/// The leases lapse, and GC reclaims the chunks already written and retires their leases. When
/// the first parked chunk completes, its renewal is refused: the PUT dispatches no chunk past the
/// window it had in flight, waits out that window's writes, answers `Conflict` and publishes
/// nothing, and none of its writes is still in flight once it has answered. With every write
/// landed, one more GC pass reclaims the rest of the PUT but for what [`paced_put`] shows GC could
/// not see.
#[madsim::test]
async fn a_stalled_put_waits_out_its_writes_and_fails_closed_beside_gc() {
    let window = write::BUFFERED_WRITE_WINDOW;
    let from = 1 + (rng_u64(&mut rand_seed()) as usize) % (PACED_CHUNKS - window - 1);
    let (cluster, pacer, stores) = start_paced().await;

    let run = paced_put(
        &cluster,
        &pacer,
        &stores,
        Path::Buffered,
        Leg::Gate { from },
        0x560_100,
    )
    .await;
    assert_eq!(
        run.outcome,
        CommitOutcome::Conflict,
        "a two-TTL stall at chunk {from} loses the leases"
    );
    assert!(
        run.reclaimed >= 1 && run.retired >= 1,
        "GC reclaimed the stalled PUT's written chunks while it waited ({} fragments, {} leases)",
        run.reclaimed,
        run.retired
    );
    assert_eq!(
        run.asked.last().copied(),
        Some(from + window - 1),
        "the PUT stops at the lapsed lease: no chunk past the window in flight is dispatched"
    );
    assert_eq!(
        (run.outstanding, run.late),
        (0, 0),
        "the PUT waited out every write it had dispatched: none was still in flight on a D server \
         when it answered, and none landed after"
    );
    assert!(
        run.gc_between_landings,
        "a GC pass ran between two landings of one parked chunk's fragments"
    );
}

/// Property 9 (issue #560), brink leg — one chunk completes just before the first lease's
/// deadline, and the renewal it triggers lands on either side of that deadline while GC runs
/// every millisecond across it, reading the leases as expired once it passes and deleting their
/// fragments before it retires them. Whichever way the race goes, [`paced_put`]'s invariants hold:
/// in particular, a renewal that lands at or past its deadline is never relied on to publish.
#[madsim::test]
async fn a_renewal_racing_gc_at_the_deadline_never_publishes_over_a_lapsed_lease() {
    let (cluster, pacer, stores) = start_paced().await;
    paced_put(
        &cluster,
        &pacer,
        &stores,
        Path::Buffered,
        brink(),
        0x560_200,
    )
    .await;
}

/// The brink leg over [`PACED_SEEDS`] fixed seeds reaches every way the race can go, so the
/// invariants [`paced_put`] asserts are tested against each: a renewal that landed in time and a
/// PUT that committed; a renewal that landed at or past its deadline and a PUT that failed closed;
/// and a renewal refused because GC had revoked a lease before it landed.
#[test]
fn the_brink_leg_reaches_every_outcome_of_the_race() {
    let (mut committed, mut late_refused, mut revoked_first) = (0, 0, 0);
    for seed in 0..PACED_SEEDS {
        let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        let run = rt.block_on(async {
            let (cluster, pacer, stores) = start_paced().await;
            paced_put(
                &cluster,
                &pacer,
                &stores,
                Path::Buffered,
                brink(),
                0x560_200,
            )
            .await
        });
        match run.outcome {
            CommitOutcome::Committed => committed += 1,
            CommitOutcome::Conflict if run.late_renewal.is_some() => late_refused += 1,
            CommitOutcome::Conflict => {}
        }
        if run.renewals_refused > 0 {
            revoked_first += 1;
        }
    }
    assert!(committed >= 1, "no seed's renewal landed in time");
    assert!(
        late_refused >= 1,
        "no seed's renewal landed past its deadline"
    );
    assert!(
        revoked_first >= 1,
        "no seed's GC revoked a lease before the renewal landed"
    );
}

/// One fault-leg run: a seed-chosen lease or renewal of a buffered PUT fails, with a seed-chosen
/// fate for its commit, while the PUT's writes are on their way and GC runs beside it; and a D
/// server may refuse one of those writes afterwards. Asserted at every seed, beside [`paced_put`]'s
/// invariants (the PUT answers the metadata error and publishes nothing, GC reclaims what it left,
/// and an object published before it is untouched):
///  * no chunk's fragment write was called for after the metadata call failed;
///  * every call the PUT had made had answered when the PUT did, and none of those writes landed
///    after it, but for the other fragments of a chunk one of whose writes was refused.
async fn fault_run() -> (MetaFault, Faulted) {
    let mut rng = rand_seed();
    let call = match between(&mut rng, 0, 3) {
        0 => FailedCall::Lease(between(&mut rng, 1, PACED_CHUNKS as u64 - 1) as usize),
        1 => FailedCall::LeaseMidChunk,
        2 => FailedCall::RenewalRead(between(&mut rng, 1, 2)),
        _ => FailedCall::RenewalCommit(between(&mut rng, 1, 2)),
    };
    let fate = match between(&mut rng, 0, 2) {
        0 => Fate::Applied,
        1 => Fate::LandsLater,
        _ => Fate::NeverLands,
    };
    let fault = MetaFault { call, fate };
    let leg = Leg::Fault {
        fault,
        refuse: between(&mut rng, 0, 1) == 0,
    };
    let (cluster, pacer, stores) = start_paced().await;
    let run = paced_put(&cluster, &pacer, &stores, Path::Buffered, leg, 0x127_4000).await;
    let faulted = run.faulted.expect("the metadata call was made");
    assert_eq!(
        faulted.called_after, 0,
        "fragment writes began after the metadata call had failed ({leg:?})"
    );
    assert!(
        faulted.unwaited.is_empty(),
        "the PUT answered before {} of its writes had, {:?} the first ({leg:?})",
        faulted.unwaited.len(),
        faulted.unwaited.first()
    );
    (fault, faulted)
}

/// Property 9, fault leg (issue #1274) — a metadata call fails in the middle of a buffered PUT's
/// data phase. Whatever the seed picks, [`fault_run`]'s invariants hold: the PUT begins nothing
/// more, waits its writes out, and answers the metadata error.
#[madsim::test]
async fn a_put_whose_metadata_call_fails_waits_out_its_writes_beside_gc() {
    fault_run().await;
}

/// The fault leg over [`PACED_SEEDS`] fixed seeds reaches what its invariants are about: each kind
/// of call failing while writes are open, a chunk partly begun at the fault, a write refused in the
/// wait while other chunks' are open, and GC reclaiming fragments of the PUT during that wait.
#[test]
fn the_fault_leg_reaches_every_way_a_metadata_call_fails() {
    let (mut lease, mut read, mut commit) = (0, 0, 0);
    let (mut partly_begun, mut refused, mut reclaimed) = (0, 0, 0);
    for seed in 0..PACED_SEEDS {
        let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        let (fault, faulted) = rt.block_on(fault_run());
        if faulted.open_at_fault > 0 {
            match fault.call {
                FailedCall::Lease(_) | FailedCall::LeaseMidChunk => lease += 1,
                FailedCall::RenewalRead(_) => read += 1,
                FailedCall::RenewalCommit(_) => commit += 1,
            }
        }
        partly_begun += usize::from(faulted.partly_begun);
        refused += usize::from(faulted.refused_beside_others);
        reclaimed += usize::from(faulted.reclaimed_in_wait > 0);
    }
    let reached = [lease, read, commit, partly_begun, refused, reclaimed];
    assert!(
        reached.iter().all(|&seeds| seeds >= 1),
        "seeds that reached a failed (lease, renewal read, renewal commit) with writes open, a \
         chunk partly begun, a refused write beside others, a reclaim during the wait: {reached:?}"
    );
}

/// One streaming brink run. Asserted at every seed, beside [`paced_put`]'s invariants: if a renewal
/// **applied** at or past its deadline, the PUT ended with [`write::WriteError::LeaseLapsed`], no
/// D server received a write for a chunk after [`BRINK_CHUNK`], and nothing was published.
///
/// The timing is the buffered leg's ([`brink`]). At the renewal the streaming PUT holds the leases of
/// the nine chunks it has written, where the buffered one already holds those of all
/// [`PACED_CHUNKS`], so it re-reads fewer, but the same delays still land its batch on both sides of
/// the deadline and of GC's revocation (the sweep below counts them).
async fn streaming_brink_run() -> PacedRun {
    let (cluster, pacer, stores) = start_paced().await;
    let run = paced_put(
        &cluster,
        &pacer,
        &stores,
        Path::Streaming,
        brink(),
        0x127_6000,
    )
    .await;
    if let Some((at, deadline)) = run.late_renewal {
        assert!(
            run.lease_lapsed,
            "a renewal landed at {at}, past the deadline {deadline}, and the PUT went on to {:?}",
            run.outcome
        );
        assert_eq!(
            run.asked.last().copied(),
            Some(BRINK_CHUNK),
            "the PUT dispatched a chunk after its late renewal"
        );
    }
    run
}

/// Property 9, streaming brink leg (issue #1276) — [`BRINK_CHUNK`] completes just before the first
/// lease's deadline, and the renewal the next chunk's arrival triggers lands on either side of that
/// deadline while GC runs every millisecond across it. Whichever way the race goes,
/// [`streaming_brink_run`]'s invariants hold: a streaming PUT never publishes after a late renewal.
#[madsim::test]
async fn a_streaming_renewal_racing_gc_at_the_deadline_never_publishes_over_a_lapsed_lease() {
    streaming_brink_run().await;
}

/// The streaming brink leg over [`PACED_SEEDS`] fixed seeds reaches every way the race can go: a
/// renewal that landed in time and a PUT that committed; a renewal that applied at or past its
/// deadline; and a renewal refused because GC had revoked a lease first. The last ends the PUT
/// whether or not it reads its clock again, so only the second tests that it does.
#[test]
fn the_streaming_brink_leg_reaches_every_outcome_of_the_race() {
    let (mut committed, mut late, mut revoked_first) = (0, 0, 0);
    for seed in 0..PACED_SEEDS {
        let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        let run = rt.block_on(streaming_brink_run());
        if run.outcome == CommitOutcome::Committed && run.renewed_in_time > 0 {
            committed += 1;
        }
        if run.late_renewal.is_some() {
            late += 1;
        }
        if run.renewals_refused > 0 {
            revoked_first += 1;
        }
    }
    assert!(
        committed >= 1,
        "no seed's renewal landed in time for a PUT that committed"
    );
    assert!(late >= 1, "no seed's renewal applied past its deadline");
    assert!(
        revoked_first >= 1,
        "no seed's GC revoked a lease before the renewal landed"
    );
}

/// What reached the D server of a property-10 run, in the order it applied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Served {
    Piece,
    PieceFailed,
    Added,
    Deleted,
}

/// The D server of property 10: the **real** [`FsChunkStore`](wyrd_chunkstore_fs::FsChunkStore)
/// behind the real service, changed in three ways. It answers at most [`PIECE`] ids at a time, so
/// a few dozen fragments make a listing of many pieces. It takes a seed-chosen moment over each
/// piece, as a disk does. And it can meet one [`ListingFault`], once.
struct ListedDServer {
    inner: wyrd_chunkstore_fs::FsChunkStore,
    dir: tempfile::TempDir,
    rng: Mutex<rand_chacha::ChaCha8Rng>,
    log: Mutex<Vec<Served>>,
    /// The listing request that meets the fault, counted from 0.
    fail: Option<(usize, ListingFault)>,
}

/// What can happen to a D server of property 10 in the middle of a listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListingFault {
    /// The disk is busy, and says so.
    Busy,
    /// The disk stops answering.
    Broken,
    /// The disk goes away and a write arrives at the empty place it leaves, for the very chunk
    /// the listing has reached. Nothing fails by itself: the store has to notice.
    Swapped,
}

/// Ids per piece, at most.
const PIECE: usize = 4;
/// Fragments no one touches while the listing runs.
const HELD: usize = 40;

impl ListedDServer {
    fn new(fail: Option<(usize, ListingFault)>) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().join("store");
        Self {
            inner: wyrd_chunkstore_fs::FsChunkStore::open(root).expect("fs store"),
            dir,
            rng: Mutex::new(paced_rng(0x1327_0001)),
            log: Mutex::new(Vec::new()),
            fail,
        }
    }

    fn log(&self) -> Vec<Served> {
        self.log.lock().unwrap().clone()
    }
}

#[async_trait]
impl ChunkStore for ListedDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.inner
            .put_fragment(id, fragment, deadline_millis)
            .await?;
        self.log.lock().unwrap().push(Served::Added);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn list_fragments_page(
        &self,
        after: Option<FragmentCursor>,
        limit: NonZeroUsize,
    ) -> Result<FragmentPage> {
        let pause = between(&mut self.rng.lock().unwrap(), 5, 25);
        sleep(Duration::from_millis(pause)).await;
        let fault = {
            let mut log = self.log.lock().unwrap();
            let nth = log.iter().filter(|e| **e == Served::Piece).count();
            let met = log.contains(&Served::PieceFailed);
            let fault = self.fail.filter(|(fail, _)| *fail == nth && !met);
            log.push(fault.map_or(Served::Piece, |_| Served::PieceFailed));
            fault.map(|(_, fault)| fault)
        };
        match fault {
            None => {}
            Some(ListingFault::Busy) => {
                return Err(Box::new(wyrd_traits::TransientFault::new(
                    "the disk is busy",
                )))
            }
            Some(ListingFault::Broken) => return Err("the disk stopped answering".into()),
            Some(ListingFault::Swapped) => {
                let dir = self.dir.path();
                std::fs::rename(dir.join("store"), dir.join("aside")).expect("move the root");
                let id = after.expect("a piece after the first").after;
                let id = FragmentId { index: 0, ..id };
                self.inner.put_fragment(id, listed_body(id), None).await?;
            }
        }
        let piece = limit.min(NonZeroUsize::new(PIECE).unwrap());
        self.inner.list_fragments_page(after, piece).await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await?;
        self.log.lock().unwrap().push(Served::Deleted);
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        self.inner.health().await
    }
}

/// A valid fragment for `id`.
fn listed_body(id: FragmentId) -> Bytes {
    let mut header = FragmentHeader::new_v1(id.chunk, 6);
    header.ec_fragment_index = id.index;
    Bytes::from(encode(&header, b"listed"))
}

/// Seed-chosen fragments for one property-10 run: [`HELD`] that stay, and as many that come and
/// go. Both are drawn from the same few chunks, so they share directories and lie on either side
/// of any cursor.
fn listed_ids(rng: &mut rand_chacha::ChaCha8Rng) -> (BTreeSet<FragmentId>, Vec<FragmentId>) {
    let mut ids = BTreeSet::new();
    while ids.len() < 2 * HELD {
        ids.insert(FragmentId {
            chunk: u128::from(between(rng, 1, 30)) << 60,
            index: between(rng, 0, 8) as u16,
        });
    }
    let (mut held, mut passing) = (BTreeSet::new(), Vec::new());
    for id in ids {
        let stays = match (held.len() < HELD, passing.len() < HELD) {
            (true, true) => rng_u64(rng).is_multiple_of(2),
            (room, _) => room,
        };
        if stays {
            held.insert(id);
        } else {
            passing.push(id);
        }
    }
    (held, passing)
}

/// Property 10, first leg (issue #1327): a listing runs in pieces beside writes and deletes. Every
/// fragment held from its start to its end is in the answer, and nothing is in it twice. GC deletes
/// the marks of positions no listing reported, so a held fragment that fell between two pieces
/// would cost its mark.
///
/// The run must have reached the race: at least three pieces, with an add and a delete between the
/// first and the last.
#[madsim::test]
async fn a_listing_in_pieces_beside_writes_and_deletes_names_every_held_fragment_once() {
    let mut rng = paced_rng(0x1327_0002);
    let (held, passing) = listed_ids(&mut rng);
    let store = Arc::new(ListedDServer::new(None));
    let mut present = BTreeSet::new();
    for (i, &id) in held.iter().chain(&passing).enumerate() {
        // Every other passing fragment is there when the listing starts.
        if i < HELD || i % 2 == 0 {
            store
                .put_fragment(id, listed_body(id), None)
                .await
                .expect("fill");
            present.insert(id);
        }
    }
    store.log.lock().unwrap().clear();

    let cluster = Cluster::start_serving(std::array::from_fn(|_| store.clone())).await;
    let endpoint = cluster.endpoints[0].clone();
    let listed = on_client(&cluster, move || async move {
        let dial =
            || GrpcChunkStore::connect_with_timeout(endpoint.clone(), Duration::from_secs(10));
        let writer = dial().await.expect("connect");
        let lister = dial().await.expect("connect");
        let churn = madsim::task::spawn(async move {
            loop {
                sleep(Duration::from_millis(between(&mut rng, 0, 15))).await;
                let id = passing[rng_u64(&mut rng) as usize % passing.len()];
                if present.remove(&id) {
                    writer.delete_fragment(id).await.expect("delete");
                } else {
                    let body = listed_body(id);
                    writer.put_fragment(id, body, None).await.expect("put");
                    present.insert(id);
                }
            }
        });
        let listed = lister.list_fragments().await.expect("list");
        churn.abort();
        listed
    })
    .await;

    let once: BTreeSet<_> = listed.iter().copied().collect();
    assert_eq!(once.len(), listed.len(), "a fragment is listed twice");
    assert!(
        held.is_subset(&once),
        "held throughout and not listed: {:?}",
        held.difference(&once).collect::<Vec<_>>()
    );

    let log = store.log();
    let pieces = log.iter().filter(|e| **e == Served::Piece).count();
    assert!(pieces >= 3, "the listing took {pieces} pieces");
    let first = log.iter().position(|e| *e == Served::Piece).unwrap();
    let last = log.iter().rposition(|e| *e == Served::Piece).unwrap();
    for change in [Served::Added, Served::Deleted] {
        assert!(
            log[first..last].contains(&change),
            "nothing was {change:?} between two pieces: {log:?}"
        );
    }
}

/// Property 10, second leg (issue #1327): a seed-chosen piece after the first meets the
/// [`ListingFault`] the seed says. The whole call is an error, never the pieces that had been read,
/// and the run must have served at least one of those first.
#[madsim::test]
async fn a_listing_whose_later_piece_fails_is_an_error() {
    let mut rng = paced_rng(0x1327_0003);
    let (held, _) = listed_ids(&mut rng);
    // The held fragments fill at least this many pieces.
    let pieces = held.len().div_ceil(PIECE) as u64;
    let fail = between(&mut rng, 1, pieces - 1) as usize;
    let fault = match between(&mut rng, 0, 2) {
        0 => ListingFault::Busy,
        1 => ListingFault::Broken,
        _ => ListingFault::Swapped,
    };
    let store = Arc::new(ListedDServer::new(Some((fail, fault))));
    for &id in &held {
        store
            .put_fragment(id, listed_body(id), None)
            .await
            .expect("fill");
    }
    store.log.lock().unwrap().clear();

    let cluster = Cluster::start_serving(std::array::from_fn(|_| store.clone())).await;
    let endpoint = cluster.endpoints[0].clone();
    let listing = on_client(&cluster, move || async move {
        GrpcChunkStore::connect_with_timeout(endpoint, Duration::from_secs(10))
            .await
            .expect("connect")
            .list_fragments()
            .await
            .map_err(|e| wyrd_traits::classify(e.as_ref()))
    })
    .await;

    let class = listing.expect_err("part of a listing was returned as the listing");
    assert_eq!(
        class.is_transient(),
        fault != ListingFault::Broken,
        "{fault:?} keeps its class: {class:?}"
    );
    let mut served = vec![Served::Piece; fail];
    served.push(Served::PieceFailed);
    assert_eq!(
        store.log(),
        served,
        "{fail} pieces were served before the one that failed, and none after it"
    );
}

/// A seed-derived RNG for the per-test fault selection, drawn from madsim's
/// seeded global RNG so the whole campaign — *which* links are faulted included —
/// reproduces from the run seed (ADR-0009).
fn rand_seed() -> rand_chacha::ChaCha8Rng {
    use rand::SeedableRng;
    rand_chacha::ChaCha8Rng::seed_from_u64(madsim::runtime::Handle::current().seed())
}

/// One `u64` from a `ChaCha8Rng`, without pulling the `rand::Rng` trait into
/// scope at every call site.
fn rng_u64(rng: &mut rand_chacha::ChaCha8Rng) -> u64 {
    use rand::Rng;
    rng.next_u64()
}
