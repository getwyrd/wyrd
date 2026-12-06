//! Issue #576 / proposal 0010 §"Scope boundary" item 7: the d-server role answers the
//! standard gRPC health-checking protocol (`grpc.health.v1.Health/Check`), with
//! readiness reflecting the backing `ChunkStore`'s own `health()` — fail-closed on
//! `Err(_)` — rather than a supervisor's only signal being process existence.
//!
//! Three success criteria, each its own test:
//! (a) `Check` reports SERVING while the store is healthy;
//! (b) `Check` reports NOT_SERVING within a bounded wait once the store goes
//!     `Health::Unhealthy` **or** once `health()` returns `Err` (fail-closed — both
//!     asserted);
//! (c) the health check still answers (not shed with `RESOURCE_EXHAUSTED`) while the
//!     data plane is saturated at its admission bound.
//! Plus the default-invocation pin: the EMPTY-service `Check` — what `grpcurl` /
//! `grpc_health_probe` send when no service is named — tracks the store exactly like
//! the named service ([`the_default_empty_service_check_tracks_the_store`]; Codex P1
//! on #587: tonic-health defaults "" to SERVING, so an unmirrored empty status would
//! report ready forever).
//!
//! **The probe is dialed on the OPERATOR-CONFIGURED health address** — the same
//! `with_health_bind(..)` knob the `wyrd d-server --health-bind ADDR` flag plumbs
//! (`cli.rs`) — a stable, discoverable address, *not* an OS-assigned ephemeral port
//! read back through an in-process getter. Each test's serve helper reserves a concrete
//! loopback address, configures the server to bind the probe there, and waits until the
//! server holds it (retrying on a fresh address when another bind took the port first,
//! #1125); the test then dials exactly that address (the address it configured), so the
//! deployment boundary a real supervisor crosses is what is exercised.
//!
//! Driven in-process over real loopback gRPC (the same shape as
//! `crates/chunkstore-grpc/tests/round_trip.rs`), against the real `DServer::serve`
//! composition — not a stand-in.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tonic::server::NamedService;
use tonic_health::pb::health_check_response::ServingStatus as WireServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};
use wyrd_chunk_format::{encode, FragmentHeader};
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_chunkstore_grpc::{ChunkStoreServer, GrpcChunkStore};
use wyrd_coordination_mem::MemCoordination;
use wyrd_server::dserver::{AdmissionControl, DServer, DSERVER_GROUP, DSERVER_LIVENESS_SERVICE};
use wyrd_traits::{ChunkId, ChunkStore, Coordination, FragmentId, Health, Result};

fn fid(chunk: ChunkId, index: u16) -> FragmentId {
    FragmentId { chunk, index }
}

/// A valid v1 fragment whose header records `id`'s chunk and index.
fn fragment(id: FragmentId, payload: &[u8]) -> Bytes {
    let mut header = FragmentHeader::new_v1(id.chunk, payload.len() as u64);
    header.ec_fragment_index = id.index;
    Bytes::from(encode(&header, payload))
}

fn fs_store() -> (FsChunkStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let store = FsChunkStore::open(dir.path()).expect("open store");
    (store, dir)
}

/// Reserve a concrete loopback address by binding an ephemeral port, reading it back,
/// and dropping the listener — so the test can hand the server a **known, configured**
/// health-bind address (the operator's `--health-bind ADDR`) rather than discovering an
/// OS-assigned port after the fact. The port is FREE again once this returns, so any bind
/// in the window before the server's own (another test's `127.0.0.1:0` listener, another
/// reservation, a foreign process) can be handed it (#1125). Only
/// [`serve_controllable_trying_first`] calls this, and it owns that race: it retries on a
/// fresh reservation when the server loses the port.
async fn reserve_addr() -> SocketAddr {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve an ephemeral loopback port");
    let addr = probe.local_addr().expect("read reserved addr");
    drop(probe);
    addr
}

/// What [`ControllableStore::health`] reports — set by the test at will, read by the
/// production readiness-refresh task inside `DServer::serve`.
#[derive(Clone, Copy, Debug)]
enum HealthMode {
    Healthy,
    Unhealthy,
    /// `health()` itself fails — the fail-closed case (Design, §"Mapping":
    /// "`Err(_)` from `health()` ⇒ NOT_SERVING").
    Erroring,
    /// `health()` HANGS — never resolves (a stalled mount blocking a filesystem
    /// metadata call). The refresher must fail closed on its bounded timeout, not
    /// pin at the await with the last status visible forever.
    Stalling,
}

/// A `ChunkStore` whose `health()` the test controls at runtime, and whose
/// `get_fragment` can optionally **gate** (announce entry via `entered`, then park on
/// `gate`) so a data-plane request can be made to hold its admission slot for as long
/// as criterion (c) needs. `put`/`list`/`delete` always delegate straight through.
struct ControllableStore {
    inner: FsChunkStore,
    health: Arc<Mutex<HealthMode>>,
    entered: Option<mpsc::UnboundedSender<()>>,
    gate: Option<Arc<Semaphore>>,
}

#[async_trait]
impl ChunkStore for ControllableStore {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.inner.put_fragment(id, fragment, deadline_millis).await
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        if let Some(entered) = &self.entered {
            let _ = entered.send(());
        }
        if let Some(gate) = &self.gate {
            let _permit = gate.acquire().await.expect("gate not closed");
        }
        self.inner.get_fragment(id).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.inner.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.inner.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        let mode = *self.health.lock().unwrap();
        match mode {
            HealthMode::Healthy => Ok(Health::Healthy),
            HealthMode::Unhealthy => Ok(Health::Unhealthy),
            HealthMode::Erroring => Err("store cannot report its own health".into()),
            // The lock guard is dropped before parking, so the test can still flip
            // the mode while a probe hangs.
            HealthMode::Stalling => std::future::pending().await,
        }
    }
}

/// The store one serve ATTEMPT is built over: the test's [`ControllableStore`], shared
/// across attempts (a failed attempt drops only its own reference, not the test's store),
/// plus a witness that fires on the first `health()` read.
///
/// `DServer::serve` binds the probe listener on the configured address BEFORE it spawns
/// the readiness refresher, and the refresher's reads are the only `health()` calls while
/// the helper waits: no data-plane client exists yet, so the data plane's own `Health` RPC
/// cannot fire it. A failed probe bind returns before the refresher exists. So a fired
/// witness proves THIS server holds the configured probe port. Something merely answering
/// on that port proves nothing, because a foreign listener on a taken port answers too.
struct WitnessedStore {
    inner: Arc<ControllableStore>,
    health_read: watch::Sender<bool>,
}

#[async_trait]
impl ChunkStore for WitnessedStore {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.inner.put_fragment(id, fragment, deadline_millis).await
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
        // Fire on ENTRY, not on return: a `Stalling` read never returns.
        self.health_read.send_replace(true);
        self.inner.health().await
    }
}

/// How many health-bind addresses [`serve_controllable_trying_first`] tries before it gives
/// up. Losing the port is rare (#1125: an intermittent CI failure), so losing it this many
/// times in a row means something other than port churn is wrong, and the test fails.
const HEALTH_BIND_ATTEMPTS: usize = 8;

/// The named `grpc.health.v1` service the readiness status is ALSO keyed on — the
/// `ChunkStoreServer`'s own registered name. `DServer::serve` publishes the same
/// store-derived status on this name AND the empty-name overall service (the default
/// probe invocation) from one reading, so they can never disagree
/// ([`the_default_empty_service_check_tracks_the_store`] pins the empty name).
/// `ChunkStoreServer<T>`'s `NamedService::NAME` does not depend on `T`, so any
/// instantiation gives the same constant.
fn readiness_service_name() -> &'static str {
    <ChunkStoreServer<()> as NamedService>::NAME
}

/// One served D server: the **configured** health-probe address it holds (the address the
/// test dials), its data endpoint, a shutdown trigger, and the serve task.
type Served = (
    SocketAddr,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<()>>,
);

/// Bind, register, and serve one D server over `store` with the given admission posture
/// and health-refresh cadence, binding the health probe on a reserved, **configured**
/// address. The health endpoint the test dials is that returned address itself, the
/// configured one, not a getter read-back.
async fn serve_controllable(
    store: ControllableStore,
    admission: AdmissionControl,
    health_refresh_interval: Duration,
) -> Served {
    // A large-but-valid health bound (tokio's Semaphore rejects `usize::MAX`): the
    // default-envelope tests never mean to hit it.
    serve_controllable_bounded(store, admission, health_refresh_interval, 1 << 20).await
}

/// As [`serve_controllable`], with the probe surface's concurrency bound set
/// explicitly so a test can saturate it with a handful of held-open streams.
async fn serve_controllable_bounded(
    store: ControllableStore,
    admission: AdmissionControl,
    health_refresh_interval: Duration,
    health_max_concurrent_requests: usize,
) -> Served {
    // Lost ports are only recovered from here; the regression test is what inspects them.
    let (served, _lost) = serve_controllable_trying_first(
        store,
        admission,
        health_refresh_interval,
        health_max_concurrent_requests,
        None,
    )
    .await;
    served
}

/// As [`serve_controllable_bounded`], trying `first` as the health-bind address before any
/// fresh reservation, and reporting the addresses it lost on the way.
/// [`a_taken_health_port_is_retried_on_a_fresh_address`] uses it to hand the helper a port a
/// foreign server already holds.
///
/// Each attempt configures the server with `with_health_bind(addr)`, asserts the knob is
/// honoured, and waits until THIS server holds `addr` (the [`WitnessedStore`] witness)
/// before returning `addr` for the test to dial. If `serve` instead ends with the probe
/// bind's `AddrInUse` (the port was taken in the window before `serve` bound it, #1125),
/// the attempt is discarded and the next one binds a fresh reservation. So no test dials or
/// asserts anything until the configured port is this server's own; any other `serve`
/// failure still fails the test.
///
/// Alongside the server it returns the addresses it LOST, in the order it tried them: each
/// was configured on an attempt whose probe bind was refused with `AddrInUse`. Every
/// attempt is either lost or the one returned, so the attempts were exactly `lost` followed
/// by the returned address.
async fn serve_controllable_trying_first(
    store: ControllableStore,
    admission: AdmissionControl,
    health_refresh_interval: Duration,
    health_max_concurrent_requests: usize,
    mut first: Option<SocketAddr>,
) -> (Served, Vec<SocketAddr>) {
    let store = Arc::new(store);
    let mut lost = Vec::new();
    for _ in 0..HEALTH_BIND_ATTEMPTS {
        let health_bind = match first.take() {
            Some(addr) => addr,
            None => reserve_addr().await,
        };
        let (health_read, mut health_read_rx) = watch::channel(false);
        let witnessed = WitnessedStore {
            inner: Arc::clone(&store),
            health_read,
        };
        let coord = Arc::new(MemCoordination::new());
        let server = DServer::bind(witnessed, "127.0.0.1:0".parse().unwrap())
            .await
            .expect("bind")
            .with_admission_control(admission.clone())
            .with_health_bind(health_bind)
            .with_health_refresh_interval(health_refresh_interval)
            .with_health_max_concurrent_requests(health_max_concurrent_requests);
        // The server binds the probe exactly where we configured it — assert the knob is
        // honoured before serving, so the address the test dials is unambiguously the
        // configured one.
        assert_eq!(
            server.health_bind(),
            Some(health_bind),
            "the server binds the health probe on the configured address",
        );
        let endpoint = server.endpoint().to_string();
        let lease = server
            .register(&*coord, DSERVER_GROUP, Duration::from_secs(3600))
            .await
            .expect("register");
        let (tx, rx) = oneshot::channel();
        let stop = async move {
            let _ = rx.await;
        };
        let handle = tokio::spawn(server.serve(coord, lease, Duration::from_secs(3600), stop));

        // Wait until THIS server holds the configured probe port. The witness's sender
        // lives in the store `serve` owns, so `wait_for` errs only once `serve` has ended
        // without the refresher reading health, which means the probe bind failed.
        let bound = tokio::time::timeout(
            Duration::from_secs(5),
            health_read_rx.wait_for(|read| *read),
        )
        .await
        .expect("serve binds the health probe, or fails to, within the budget")
        .is_ok();
        if bound {
            return ((health_bind, endpoint, tx, handle), lost);
        }
        let err = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("the serve task ends once it has dropped its store")
            .expect("serve task joins")
            .expect_err("serve ended before reading health, so it failed");
        match err.downcast_ref::<std::io::Error>() {
            Some(io) if io.kind() == std::io::ErrorKind::AddrInUse => {
                // libtest captures this, so a pass stays quiet; a failing test shows it.
                eprintln!(
                    "health probe port {health_bind} was taken before serve bound it; \
                     retrying on a fresh address (#1125)"
                );
                lost.push(health_bind);
            }
            _ => panic!("serve failed for a reason other than a taken health port: {err}"),
        }
    }
    panic!(
        "the health probe lost all {HEALTH_BIND_ATTEMPTS} addresses it tried to another \
         bind: {lost:?}"
    );
}

/// Dial `endpoint`'s `grpc.health.v1.Health` service, retrying the TCP connect within a
/// bounded budget. The serve helpers return only once the server holds its configured
/// probe port, so the first dial normally lands; the retry absorbs a transient connect
/// error and cannot mask a missing or foreign bind, which the helpers rule out first.
async fn health_client(endpoint: &str) -> HealthClient<tonic::transport::Channel> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let endpoint =
        tonic::transport::Endpoint::try_from(endpoint.to_string()).expect("valid endpoint");
    loop {
        match endpoint.connect().await {
            Ok(channel) => return HealthClient::new(channel),
            Err(e) => {
                if tokio::time::Instant::now() >= deadline {
                    panic!("connect to the configured health endpoint within budget: {e}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// Poll `Check` for `service` until it reports `expected`, bounded by `budget` — the
/// "within a bounded wait" criterion (a)/(b) name, without coupling the test to the
/// production refresh cadence's exact timing.
async fn wait_for_check(
    client: &mut HealthClient<tonic::transport::Channel>,
    service: &str,
    expected: WireServingStatus,
    budget: Duration,
) -> HealthCheckResponse {
    tokio::time::timeout(budget, async {
        loop {
            let resp = client
                .check(HealthCheckRequest {
                    service: service.to_string(),
                })
                .await
                .expect("Check RPC succeeds (the health service is registered)")
                .into_inner();
            if resp.status == expected as i32 {
                return resp;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("service {service:?} did not reach {expected:?} within {budget:?}"))
}

/// Success criterion (a): `Check` reports SERVING while the backing store's `health()`
/// is `Health::Healthy`, dialed on the operator-configured health address.
///
/// Red pre-fix: `main` registers no `grpc.health.v1.Health` service, and there is no
/// `with_health_bind` / configurable probe address at all — so this fails to compile
/// (dependency + methods absent), which the gate counts as red (Falsifiability).
#[tokio::test]
async fn check_reports_serving_while_the_store_is_healthy() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health,
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;

    // Dial the CONFIGURED address (not a getter read-back of an ephemeral port).
    let mut client = health_client(&format!("http://{health_bind}")).await;
    let resp = wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        resp.status,
        WireServingStatus::Serving as i32,
        "a healthy store reads SERVING",
    );

    let _ = shutdown.send(());
    let _ = handle.await;
}

/// Success criterion (b): `Check` reports NOT_SERVING within a bounded wait once the
/// store reports `Health::Unhealthy` **or** once `health()` returns `Err` — both
/// asserted (fail-closed), dialed on the operator-configured health address.
#[tokio::test]
async fn check_reports_not_serving_once_unhealthy_or_erroring() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health: Arc::clone(&health),
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;
    let mut client = health_client(&format!("http://{health_bind}")).await;
    let name = readiness_service_name();

    // Baseline: converges to SERVING once the refresher's first read lands.
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // Half (a): an `Health::Unhealthy` store flips readiness to NOT_SERVING.
    *health.lock().unwrap() = HealthMode::Unhealthy;
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;

    // Recover, confirming the flip is not one-directional...
    *health.lock().unwrap() = HealthMode::Healthy;
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // ...then half (b): `health()` itself erroring ALSO flips readiness to NOT_SERVING
    // — the fail-closed case (a store that cannot even report its health must not read
    // as ready).
    *health.lock().unwrap() = HealthMode::Erroring;
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;

    let _ = shutdown.send(());
    let _ = handle.await;
}

/// The DEFAULT probe invocation — a plain `Health/Check` with the EMPTY `service`
/// field, what `grpcurl … grpc.health.v1.Health/Check` and `grpc_health_probe -addr …`
/// send when no service is named, and what a generic supervisor dials — must track the
/// store exactly like the named readiness service. tonic-health defaults the empty-name
/// status to SERVING, so publishing only the named status would leave the documented
/// invocation reporting ready forever, however unhealthy the store (Codex P1 on #587).
/// Also pins the fail-closed flip and recovery through the empty name.
#[tokio::test]
async fn the_default_empty_service_check_tracks_the_store() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health: Arc::clone(&health),
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;
    let mut client = health_client(&format!("http://{health_bind}")).await;

    // The empty service name — the request the documented invocations actually send.
    wait_for_check(
        &mut client,
        "",
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // An unhealthy store must flip the DEFAULT invocation too — this is the probe a
    // supervisor acts on; red on the pre-fix build (the "" status stayed SERVING).
    *health.lock().unwrap() = HealthMode::Unhealthy;
    wait_for_check(
        &mut client,
        "",
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;

    // And it recovers, in step with the named service (one reading, two keys).
    *health.lock().unwrap() = HealthMode::Healthy;
    wait_for_check(
        &mut client,
        "",
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;
    wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    let _ = shutdown.send(());
    let _ = handle.await;
}

/// A connected streaming `Health/Watch` client must not pin shutdown: tonic's graceful
/// shutdown waits for in-flight RPCs, and a Watch stream stays open until its CLIENT
/// hangs up — unbounded, that let one watcher hold the whole role past SIGTERM,
/// blocking lease revocation (Codex P1 on #587). The role now bounds the probe
/// surface's drain (`HEALTH_SHUTDOWN_GRACE`) and aborts a pinned stream. Red pre-fix:
/// `serve` never returns while the watcher stays connected, so this test times out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_watch_stream_does_not_pin_shutdown() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health,
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;
    let mut client = health_client(&format!("http://{health_bind}")).await;

    // Open the standard streaming Watch and receive its first update, proving the
    // stream is genuinely established and in flight — and KEEP it open.
    let mut watch = client
        .watch(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("Watch RPC establishes")
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(5), watch.message())
        .await
        .expect("first Watch update arrives")
        .expect("stream healthy");
    assert!(first.is_some(), "Watch delivers an initial status");

    // Order shutdown WITH the watcher still connected. The role must complete within
    // the data drain + the bounded probe grace — never hang on the pinned stream.
    let _ = shutdown.send(());
    let joined = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect(
            "serve() returns after shutdown despite a connected Health/Watch stream \
             (an unbounded probe drain would pin the role past SIGTERM)",
        );
    joined
        .expect("serve task joins")
        .expect("serve exits cleanly at shutdown");
}

/// A zero refresh interval must refuse at CONFIGURATION time: `tokio::time::interval`
/// panics on a zero period, and inside the spawned refresher that panic would silently
/// kill the refresh loop — readiness stuck at fail-closed NOT_SERVING while the data
/// plane keeps serving (Codex P2 on #587). The builder is where the misconfiguration
/// exists, so the builder is where it surfaces.
#[tokio::test]
#[should_panic(expected = "health refresh interval must be non-zero")]
async fn a_zero_refresh_interval_refuses_at_the_builder() {
    let (store, _dir) = fs_store();
    let _ = DServer::bind(store, "127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind")
        .with_health_refresh_interval(Duration::ZERO);
}

/// A `health()` that HANGS — a stalled mount blocking a filesystem metadata call —
/// must read NOT_SERVING within a bounded wait, not leave the last SERVING visible
/// indefinitely: the refresher bounds each probe read by the refresh cadence and fails
/// closed on expiry (Codex P2 on #587). Red pre-fix: the refresh loop pins at the
/// hung await, no tick ever fires again, and the status stays SERVING forever.
#[tokio::test]
async fn a_hanging_health_probe_fails_closed_within_a_bounded_wait() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health: Arc::clone(&health),
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;
    let mut client = health_client(&format!("http://{health_bind}")).await;

    // Converge to SERVING first, so the stall demonstrably OVERWRITES a healthy status
    // rather than riding the fail-closed initial state.
    wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // The store's health() now hangs forever. Within a bounded wait the probe must
    // flip to NOT_SERVING — the bounded per-read timeout firing, not the hung await
    // pinning the loop with SERVING on display.
    *health.lock().unwrap() = HealthMode::Stalling;
    wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;

    let _ = shutdown.send(());
    let _ = handle.await;
}

/// The probe surface's concurrency bound counts ESTABLISHED `Health/Watch` streams,
/// not just the instant they open — the permit rides the response body for the whole
/// stream lifetime (Codex P1 on #587: tower's own limit frees the permit at Response
/// time, so long-lived watches would escape it and a public probe port could be held
/// open unbounded). Past the bound, a new RPC is shed with RESOURCE_EXHAUSTED. Uses a
/// tiny bound via a short helper below so the test needn't open the production 16.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn established_watch_streams_count_against_the_probe_bound() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health,
        entered: None,
        gate: None,
    };
    // A deliberately TINY bound so a handful of held-open watches saturate it.
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable_bounded(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
        2,
    )
    .await;

    // Hold the bound's worth of Watch streams open — each retains a permit for its
    // lifetime, so the surface is now at capacity.
    let mut held = Vec::new();
    for _ in 0..2 {
        let mut client = health_client(&format!("http://{health_bind}")).await;
        let mut stream = client
            .watch(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("Watch establishes")
            .into_inner();
        // Await the first update so the stream is genuinely in flight (permit held).
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("watch delivers")
            .expect("healthy");
        held.push((client, stream));
    }

    // A further RPC must now be SHED (RESOURCE_EXHAUSTED) — the held watches occupy the
    // whole bound. Red pre-fix: tower freed each permit at Response time, so the bound
    // never counted the established streams and this Check would succeed.
    let mut client = health_client(&format!("http://{health_bind}")).await;
    let status = client
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .err()
        .map(|s| s.code());
    assert_eq!(
        status,
        Some(tonic::Code::ResourceExhausted),
        "a Check past the bound must be shed while the watches hold their permits"
    );

    // Drop one watcher — its stream closes and its permit frees — after which a Check
    // succeeds again. Tolerate a brief ResourceExhausted window while the server
    // observes the closed stream and drops its permit-holding body.
    held.pop();
    let recovered = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client
                .check(HealthCheckRequest {
                    service: String::new(),
                })
                .await
            {
                Ok(resp) => break resp.into_inner(),
                Err(status) => {
                    assert_eq!(
                        status.code(),
                        tonic::Code::ResourceExhausted,
                        "the only tolerated error while a permit frees is a shed"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    })
    .await
    .expect("a Check succeeds once a held watcher's permit is released");
    assert_eq!(recovered.status, WireServingStatus::Serving as i32);

    drop(held);
    let _ = shutdown.send(());
    let _ = handle.await;
}

/// The probe surface carries its OWN small admission envelope (Codex P1 on #587: a
/// publicly reachable probe bind must not be an unbounded DoS vector) — and that
/// envelope must not break normal probing: with several long-lived `Watch` streams
/// held open (a fleet of supervisors), a unary `Check` still answers within bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checks_still_answer_with_watch_streams_held_open() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health,
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;

    // Hold several Watch streams open concurrently — each is a long-lived RPC.
    let mut watchers = Vec::new();
    for _ in 0..4 {
        let mut client = health_client(&format!("http://{health_bind}")).await;
        let mut stream = client
            .watch(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("Watch establishes")
            .into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("watch delivers")
            .expect("stream healthy");
        assert!(first.is_some());
        watchers.push((client, stream));
    }

    // A plain Check still answers within bound alongside the held-open watchers.
    let mut client = health_client(&format!("http://{health_bind}")).await;
    wait_for_check(
        &mut client,
        "",
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    drop(watchers);
    let _ = shutdown.send(());
    let _ = handle.await;
}

/// On shutdown, readiness must flip to NOT_SERVING and reach watchers BEFORE the data
/// plane drains — a load balancer watching the probe must stop routing here before this
/// node stops accepting work (Codex P1 on #587). Observed as: a `Health/Watch` stream
/// open across a shutdown receives a NOT_SERVING update (pre-fix the refresher kept
/// publishing SERVING and the stream simply closed on drain, never signalling NOT_SERVING).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_publishes_not_serving_before_draining() {
    let (store, _dir) = fs_store();
    let controllable = ControllableStore {
        inner: store,
        health: Arc::new(Mutex::new(HealthMode::Healthy)),
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;

    // Open a Watch and read until it CONVERGES to SERVING — the stream's first frame may
    // be the fail-closed initial NOT_SERVING before the refresher's first healthy publish,
    // so wait for SERVING rather than asserting it is first.
    let mut client = health_client(&format!("http://{health_bind}")).await;
    let mut stream = client
        .watch(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("Watch establishes")
        .into_inner();
    let converged = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(update)) = stream.message().await {
            if update.status == WireServingStatus::Serving as i32 {
                return true;
            }
        }
        false
    })
    .await
    .expect("the watch resolves within the bound");
    assert!(
        converged,
        "a healthy store converges to SERVING on the watch"
    );

    // Fire shutdown while the watch is held open, then read updates until NOT_SERVING —
    // it MUST arrive before the stream ends (readiness flips before the drain).
    let _ = shutdown.send(());
    let saw_not_serving = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(update)) = stream.message().await {
            if update.status == WireServingStatus::NotServing as i32 {
                return true;
            }
        }
        false
    })
    .await
    .expect("the watch resolves within the bound");
    assert!(
        saw_not_serving,
        "the Watch stream must receive NOT_SERVING on shutdown, before the surface closes"
    );

    let _ = handle.await;
}

/// LIVENESS is store-INDEPENDENT: the dedicated `liveness` service reads SERVING and
/// STAYS SERVING even when the store goes Unhealthy (readiness flips, liveness does
/// not) — so a supervisor's liveness probe never restarts a node for a store that is
/// merely unready (Codex P2 on #587). Readiness ("" and the ChunkStore name) tracks the
/// store; liveness is "the process is up".
#[tokio::test]
async fn liveness_stays_serving_when_the_store_is_unhealthy() {
    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health: Arc::clone(&health),
        entered: None,
        gate: None,
    };
    let (health_bind, _endpoint, shutdown, handle) = serve_controllable(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
    )
    .await;
    let mut client = health_client(&format!("http://{health_bind}")).await;

    // Liveness is SERVING from the start (store-independent).
    wait_for_check(
        &mut client,
        DSERVER_LIVENESS_SERVICE,
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;
    // And readiness has converged to SERVING for the healthy store.
    wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // Store goes Unhealthy: readiness must flip to NOT_SERVING...
    *health.lock().unwrap() = HealthMode::Unhealthy;
    wait_for_check(
        &mut client,
        readiness_service_name(),
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;
    // ...but LIVENESS stays SERVING — a liveness probe must not restart a merely-unready
    // node. Give the refresher several cadences to (wrongly) touch it, then assert.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let live = client
        .check(HealthCheckRequest {
            service: DSERVER_LIVENESS_SERVICE.to_string(),
        })
        .await
        .expect("liveness Check succeeds")
        .into_inner();
    assert_eq!(
        live.status,
        WireServingStatus::Serving as i32,
        "liveness must stay SERVING while the store is unhealthy (readiness carries that)",
    );

    let _ = shutdown.send(());
    let _ = handle.await;
}

/// A health-bind failure after the caller registered must not leave a phantom
/// endpoint in discovery: `run_d_server` registers the data endpoint immediately
/// before calling `serve`, so if the probe port is already occupied, `serve` must
/// revoke the lease before returning rather than let discovery advertise a server
/// whose listeners are dropped until the lease expires (Codex P1 on #587).
#[tokio::test]
async fn a_health_bind_failure_revokes_the_registration() {
    let (store, _dir) = fs_store();
    let controllable = ControllableStore {
        inner: store,
        health: Arc::new(Mutex::new(HealthMode::Healthy)),
        entered: None,
        gate: None,
    };

    // Occupy the probe port so `serve`'s health bind fails. The blocker binds a port and
    // keeps holding it. Reserving a port and binding it again would leave a window in
    // which another bind could take it first (#1125).
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("hold a probe port");
    let occupied = blocker.local_addr().expect("read the held probe port");

    let coord = Arc::new(MemCoordination::new());
    let server = DServer::bind(controllable, "127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind")
        .with_health_bind(occupied);
    let lease = server
        .register(&*coord, DSERVER_GROUP, Duration::from_secs(3600))
        .await
        .expect("register");
    // Registered: discovery sees exactly this endpoint.
    assert_eq!(
        coord.discover(DSERVER_GROUP).await.unwrap().len(),
        1,
        "the data endpoint is registered before serve()"
    );

    let shutdown = async {};
    let err = server
        .serve(coord.clone(), lease, Duration::from_secs(3600), shutdown)
        .await
        .expect_err("serve fails when the health port is occupied");
    assert!(
        err.to_string().to_lowercase().contains("address")
            || err.to_string().to_lowercase().contains("in use"),
        "the failure is the health bind, not something else: {err}"
    );

    // The lease was revoked on the way out — discovery no longer advertises a
    // server whose listeners are gone.
    assert_eq!(
        coord.discover(DSERVER_GROUP).await.unwrap().len(),
        0,
        "a health-bind failure must revoke the registration, not leave a phantom endpoint"
    );
    drop(blocker);
}

/// Regression for #1125: the probe address the helper reserves is FREE until
/// `DServer::serve` binds it, so another bind can take it in between. The probe bind
/// then fails in the background task, and the test dials a foreign socket ("cannot
/// connect", or `Unimplemented` from another test's data plane). Reproduced
/// deterministically: a foreign D server's data plane, which serves no health service,
/// holds the first address the helper is handed. The helper must notice the lost bind,
/// retry on a fresh reservation, and return only once the configured probe address is
/// this server's own.
///
/// The test checks the retry itself, not only its outcome: the helper's first attempt must
/// have been handed the taken port and refused, and a later attempt must have produced the
/// server. Red without the retry: a single-attempt helper never serves this server's probe,
/// and a helper that skips the taken port loses nothing, so the test fails either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_health_port_is_retried_on_a_fresh_address() {
    // The foreign server: a D server serving only its data plane, on an OS-assigned
    // port, which is what another test's `DServer::bind(store, "127.0.0.1:0")` holds.
    let (foreign_store, _foreign_dir) = fs_store();
    let foreign_coord = Arc::new(MemCoordination::new());
    let foreign = DServer::bind(foreign_store, "127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind the foreign data plane");
    let taken: SocketAddr = foreign
        .endpoint()
        .strip_prefix("http://")
        .and_then(|addr| addr.parse().ok())
        .expect("the foreign endpoint is http://<loopback addr>");
    let foreign_lease = foreign
        .register(&*foreign_coord, DSERVER_GROUP, Duration::from_secs(3600))
        .await
        .expect("register the foreign server");
    let (foreign_shutdown, foreign_rx) = oneshot::channel::<()>();
    let foreign_handle = tokio::spawn(foreign.serve(
        foreign_coord,
        foreign_lease,
        Duration::from_secs(3600),
        async move {
            let _ = foreign_rx.await;
        },
    ));

    let (store, _dir) = fs_store();
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health: Arc::clone(&health),
        entered: None,
        gate: None,
    };
    // Hand the helper the TAKEN address first: the race, already won by the foreign server.
    let ((health_bind, _endpoint, shutdown, handle), lost) = serve_controllable_trying_first(
        controllable,
        AdmissionControl::default(),
        Duration::from_millis(20),
        1 << 20,
        Some(taken),
    )
    .await;

    // The retry happened. The helper's attempts were exactly `lost` (each refused with
    // `AddrInUse`) followed by the returned address, so `lost` starting with `taken` means
    // the first attempt was handed the taken port and refused, and the returned server came
    // from a later attempt: at least two in all. Only the prefix is pinned. Under real port
    // churn, a fresh reservation can be lost too and retried again, which is the recovery
    // under test and not a failure.
    let attempts = lost.len() + 1;
    assert_eq!(
        lost.first(),
        Some(&taken),
        "the first attempt is handed the taken port {taken} and refused; \
         the helper made {attempts} attempt(s) and lost {lost:?}",
    );
    assert!(
        attempts >= 2,
        "the helper retried after losing the taken port: {attempts} attempt(s)",
    );
    assert_ne!(
        health_bind, taken,
        "the helper must not hand back a port another server holds"
    );

    // The configured address the helper returns answers a `grpc.health.v1` probe, SERVING
    // for the healthy store, and not `Unimplemented` from the foreign data plane...
    let mut client = health_client(&format!("http://{health_bind}")).await;
    let name = readiness_service_name();
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;
    // ...and it is THIS server's probe: it tracks THIS test's store.
    *health.lock().unwrap() = HealthMode::Unhealthy;
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::NotServing,
        Duration::from_secs(5),
    )
    .await;

    // Tear both servers down. Each join is bounded and checked, so a shutdown that hangs,
    // a `serve` error, or a panicked serve task fails this test instead of being dropped.
    // A failed `send` only means that `serve` has already ended, and the join then reports
    // why. The probe client hangs up first, so the bound only has to cover the data drain
    // and the probe surface's bounded grace (`HEALTH_SHUTDOWN_GRACE`).
    drop(client);
    let _ = shutdown.send(());
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the retried server's serve() returns after shutdown")
        .expect("the retried server's serve task joins")
        .expect("the retried server exits cleanly at shutdown");
    let _ = foreign_shutdown.send(());
    tokio::time::timeout(Duration::from_secs(10), foreign_handle)
        .await
        .expect("the foreign server's serve() returns after shutdown")
        .expect("the foreign server's serve task joins")
        .expect("the foreign server exits cleanly at shutdown");
}

/// The library backstop for the CLI's `:0` refusal: `with_health_bind` on an ephemeral
/// port would bind where nothing can discover it — `health_bind()` and the startup log
/// keep reporting `:0` (Codex P2 on #587). The builder refuses loudly.
#[tokio::test]
#[should_panic(expected = "concrete port")]
async fn an_ephemeral_health_bind_refuses_at_the_builder() {
    let (store, _dir) = fs_store();
    let _ = DServer::bind(store, "127.0.0.1:0".parse().unwrap())
        .await
        .expect("bind")
        .with_health_bind("127.0.0.1:0".parse().unwrap());
}

/// Success criterion (c): the health check still answers — rather than being shed with
/// `RESOURCE_EXHAUSTED` — while the data plane is saturated at its admission bound
/// (`max_concurrent_requests` held by an in-flight data RPC), dialed on the configured
/// health address.
///
/// Green requires the health service to be composed genuinely outside the admission
/// stack (Design, §"Overload policy"): a health probe wired INSIDE the same
/// admission-layered builder would be shed exactly like a data request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_check_answers_while_the_data_plane_is_saturated() {
    let (store, _dir) = fs_store();
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0)); // closed: the held request parks until released
    let health = Arc::new(Mutex::new(HealthMode::Healthy));
    let controllable = ControllableStore {
        inner: store,
        health,
        entered: Some(entered_tx),
        gate: Some(gate.clone()),
    };
    // Server-wide admission limit of 1 — the same shape as
    // `crates/server/tests/dserver.rs`'s
    // `overload_across_connections_sheds_excess_with_a_retryable_status`, adapted here
    // to prove the HEALTH check is exempt from it, not that the data plane sheds.
    let admission = AdmissionControl {
        max_concurrent_requests: 1,
        ..AdmissionControl::default()
    };
    let (health_bind, endpoint, shutdown, handle) =
        serve_controllable(controllable, admission, Duration::from_millis(20)).await;

    let mut client = health_client(&format!("http://{health_bind}")).await;
    let name = readiness_service_name();
    // Converge to SERVING first, so the later assertion is unambiguous: a NOT_SERVING
    // read would also (trivially) not be RESOURCE_EXHAUSTED, which would not actually
    // prove the bypass.
    wait_for_check(
        &mut client,
        name,
        WireServingStatus::Serving,
        Duration::from_secs(5),
    )
    .await;

    // Saturate the one server-wide admission slot with a held data-plane request.
    let data_client = GrpcChunkStore::connect(endpoint)
        .await
        .expect("connect data client");
    let id = fid(0x5_1ED, 0);
    let frag = fragment(
        id,
        b"a fragment that never gets read while the slot is held",
    );
    data_client
        .put_fragment(id, frag, None)
        .await
        .expect("seed the fragment");
    let admitted = tokio::spawn(async move { data_client.get_fragment(id).await });
    entered_rx
        .recv()
        .await
        .expect("the data request is admitted and holds the one admission slot");

    // The health check must still answer — promptly, and with a real serving status,
    // not RESOURCE_EXHAUSTED — while that slot is held.
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        client.check(HealthCheckRequest {
            service: name.to_string(),
        }),
    )
    .await
    .expect(
        "the health check must be answered within the budget, not left to queue or be shed \
         behind the saturated data-plane admission bound",
    );
    let resp = outcome
        .expect("the health check succeeds (not shed with RESOURCE_EXHAUSTED)")
        .into_inner();
    assert_eq!(
        resp.status,
        WireServingStatus::Serving as i32,
        "the store is still healthy throughout — overload is not unreadiness (Design, \
         §\"Overload policy\")",
    );

    gate.add_permits(8);
    let _ = admitted.await;
    let _ = shutdown.send(());
    let _ = handle.await;
}
