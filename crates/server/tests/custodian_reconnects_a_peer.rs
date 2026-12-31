//! A D server that is **down when `wyrd custodian` starts** takes part again once it answers,
//! without a restart of the custodian (#562).
//!
//! Every leg runs the built binary as a subprocess on a redb store it prepared, over real gRPC D
//! servers on loopback, and reads what the role did off its stderr and off the D servers' disks.
//! redb holds an exclusive lock, so the store is closed before the role starts and opened again
//! only after it has stopped.
//!
//! * **(a)** GC runs only over the whole configured fleet, so it is paused while one server is
//!   down. Once that server answers, the same process reclaims the garbage on every server. Two
//!   servers that return one after the other are each taken back in, and GC waits for the second.
//! * **(b)** While it is down, a chunk that is short only because of it is reported as
//!   unreachable, never as lost data; once it answers, the chunk is repaired.
//! * **(c)** A server that drops again after it was taken back in is handled as any server that
//!   drops mid-run: GC pauses, repair reads around it, and GC resumes when it returns.
//! * **(d)** The dials of several servers that stay down run side by side, so a pass waits about
//!   one connect timeout for them, not one for each.
//! * The restore one-shot still refuses a fleet with a server down.
//! * A name lookup that hangs costs a pass one connect timeout like any other dial. It is the only
//!   one its server has, however many passes it outlasts, no other server waits for it, and its own
//!   server takes part once it is over. It never holds up the role's exit: not on Ctrl-C, and not
//!   when no server is reachable at startup.
//!
//! A server that is down keeps its port: a socket bound to it, and never listening, holds it for
//! the whole test, so a dial is refused and no other test can be handed the port meanwhile.

#![forbid(unsafe_code)]

use std::future::Future;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::runtime::Runtime;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_chunkstore_grpc::GrpcChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, pending_key, EcScheme, InodeRecord, PendingEntry};
use wyrd_core::placement::Topology;
use wyrd_core::read::read_inode;
use wyrd_core::write::{encode_ec_fragment, write_new_object_placed};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::connect_fanout;
use wyrd_server::dserver::{DServer, DSERVER_GROUP};
use wyrd_testkit::{Clock, SystemClock};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, MetadataStore, WriteBatch,
};

const WYRD: &str = env!("CARGO_BIN_EXE_wyrd");

/// The role's line for a pass in which GC did not run because a configured server was missing.
const GC_DEFERRED: &str = "gc pass deferred";
/// The tally the multipart reaper emits once in every pass: how the passes are counted here.
const PASS_TALLY: &str = "monotonic_counter.reaper_passes";
/// The role's data-loss alarm.
const DATA_LOST: &str = "DATA IS LOST";
/// The gauge line for one chunk that is short only because of a server it cannot reach.
const ONE_UNREACHABLE: &str = "gauge.reconstruction_unreachable=1";
/// The role's line for a server its startup dial did not reach.
const DOWN_AT_STARTUP: &str = "unreachable at startup";

/// How many passes the role may take to act on a server that has come back. The pass that is
/// running may have dialed already, the next one dials the server and does the work, and a pass's
/// tally comes before its GC, so three are enough. Five leaves two to spare.
const PASSES_TO_ACT: usize = 5;

/// The longest any one wait may take. Past it the leg fails instead of hanging the suite.
const BOUND: Duration = Duration::from_secs(90);

/// The object's inode and its one chunk.
const INODE: u64 = 7;
const OBJECT: ChunkId = 0x0B1E_C700;
/// Chunks of writes that never committed: only an expired `pending:` lease names them.
const GARBAGE: ChunkId = 0x0DEA_D001;
const LATER_GARBAGE: ChunkId = 0x0DEA_D002;

// ───────────────────────────────── the D servers ─────────────────────────────────

/// One D server: its store, its address, and the runtime it serves in while it is up. A runtime
/// of its own is what lets it go down as a killed process does, with every connection it holds.
struct Server {
    id: DServerId,
    addr: SocketAddr,
    /// Bound to `addr` and never listening: it keeps the port while the server is down.
    _port: TcpSocket,
    dir: tempfile::TempDir,
    up: Option<Runtime>,
}

impl Server {
    fn new(id: DServerId) -> Self {
        let port = TcpSocket::new_v4().expect("socket");
        // Lets the D server, which sets the same option, listen beside this socket.
        port.set_reuseaddr(true).expect("SO_REUSEADDR");
        port.bind("127.0.0.1:0".parse().expect("loopback"))
            .expect("reserve a port");
        Self {
            id,
            addr: port.local_addr().expect("addr"),
            _port: port,
            dir: tempfile::tempdir().expect("temp dir"),
            up: None,
        }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Bring the server up on its address, over the store it had before.
    fn start(&mut self) {
        let runtime = runtime();
        let store = FsChunkStore::open(self.dir.path()).expect("open the D server's store");
        let server = runtime
            .block_on(DServer::bind(store, self.addr))
            .expect("bind the D server's address");
        runtime.spawn(async move {
            let coord = Arc::new(MemCoordination::new());
            let hour = Duration::from_secs(3600);
            let lease = server
                .register(&*coord, DSERVER_GROUP, hour)
                .await
                .expect("register");
            let forever = std::future::pending();
            server
                .serve(coord, lease, hour / 2, forever)
                .await
                .expect("serve");
        });
        self.up = Some(runtime);
    }

    /// Take the server down with its connections. A dial to it is refused from here on.
    ///
    /// Waits for that, since the port can go on taking connections for a moment after the server
    /// is gone: a process another leg is just starting has a copy of the listening socket until
    /// it runs its own program.
    fn stop(&mut self) {
        let runtime = self.up.take().expect("the server is up");
        runtime.shutdown_timeout(Duration::from_secs(10));
        let stopped = Instant::now();
        let limit = Duration::from_secs(1);
        while std::net::TcpStream::connect_timeout(&self.addr, limit).is_ok() {
            assert!(
                stopped.elapsed() < BOUND,
                "nothing answers at the address of a server that is down"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Whether the server's disk holds the fragment, whether or not the server is up
    /// (`FsChunkStore`'s layout: `<root>/<32-hex chunk>/<05-index>.frag`).
    fn holds(&self, chunk: ChunkId, index: u16) -> bool {
        self.dir
            .path()
            .join(format!("{chunk:032x}"))
            .join(format!("{index:05}.frag"))
            .exists()
    }
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
}

/// D servers `0..n`, each in a failure domain of its own, and the metadata store the role is
/// pointed at.
struct Cluster {
    servers: Vec<Server>,
    data: tempfile::TempDir,
    /// Runs the test's own calls to the store and to the D servers.
    runtime: Runtime,
}

impl Cluster {
    /// `n` D servers, all up, and an empty metadata store.
    fn new(n: u64) -> Self {
        let mut servers: Vec<Server> = (0..n).map(Server::new).collect();
        servers.iter_mut().for_each(Server::start);
        Self {
            servers,
            data: tempfile::tempdir().expect("temp dir"),
            runtime: runtime(),
        }
    }

    /// Run one of the test's own calls, dials and requests to the D servers included, for at most
    /// [`BOUND`]: a D server that stops answering fails the leg instead of hanging it.
    fn run<T>(&self, call: impl Future<Output = T>) -> T {
        self.runtime
            .block_on(async { tokio::time::timeout(BOUND, call).await })
            .expect("the test's own call ended in time")
    }

    /// Run `f` over the metadata store, open for this call only.
    fn with_meta<T>(&self, f: impl AsyncFnOnce(&RedbMetadataStore) -> T) -> T {
        self.run(async {
            let path = self.data.path().join("meta.redb");
            f(&RedbMetadataStore::open(path).expect("open redb")).await
        })
    }

    /// Record the lease of a write of `chunk` that never committed. It expired long ago.
    fn expired_lease(&self, chunk: ChunkId) {
        let entry = PendingEntry {
            lease_expiry_millis: 500,
            owner: None,
            staged: None,
        };
        let batch = WriteBatch::new().put(pending_key(chunk), metadata::encode(&entry));
        let outcome = self.with_meta(async |meta| meta.commit(batch).await);
        assert_eq!(outcome.expect("seed the lease"), CommitOutcome::Committed);
    }

    /// Whether the store still holds a lease entry for `chunk`.
    fn has_lease(&self, chunk: ChunkId) -> bool {
        self.with_meta(async |meta| meta.get(&pending_key(chunk)).await)
            .expect("read the lease")
            .is_some()
    }

    /// Put a fragment of an uncommitted write on `server`, over the wire.
    fn put(&self, server: usize, chunk: ChunkId, index: u16) {
        let endpoint = self.servers[server].endpoint();
        self.run(async {
            let client = GrpcChunkStore::connect(endpoint).await.expect("dial");
            let bytes = encode_ec_fragment(chunk, index, 2, 1, b"a write that never committed");
            client
                .put_fragment(FragmentId { chunk, index }, bytes, None)
                .await
                .expect("put the fragment");
        });
        assert!(self.servers[server].holds(chunk, index));
    }

    /// Lose a fragment `server` holds: the server stays up and answers that it has none.
    fn lose(&self, server: usize, chunk: ChunkId, index: u16) {
        assert!(self.servers[server].holds(chunk, index));
        let endpoint = self.servers[server].endpoint();
        self.run(async {
            let client = GrpcChunkStore::connect(endpoint).await.expect("dial");
            client
                .delete_fragment(FragmentId { chunk, index })
                .await
                .expect("lose the fragment");
        });
        assert!(!self.servers[server].holds(chunk, index));
    }

    /// Commit an object of one chunk through the write path, fragment `i` on D server `i`.
    fn write_object(&self, scheme: EcScheme) {
        let endpoints: Vec<String> = self.servers.iter().map(Server::endpoint).collect();
        let mut topology = Topology::default();
        for server in &self.servers {
            topology.register(server.id, domain(server.id));
        }
        let data = b"an object whose chunk loses fragments".to_vec();
        let outcome = self.with_meta(async |meta| {
            let fleet = connect_fanout(&endpoints).await.expect("dial the fleet");
            let (now, ttl) = (|| SystemClock.now_millis(), 60_000);
            write_new_object_placed(
                meta,
                &fleet,
                0,
                "object",
                INODE,
                &data,
                data.len(),
                scheme,
                &topology,
                now,
                ttl,
                || OBJECT,
            )
            .await
        });
        assert_eq!(outcome.expect("write"), CommitOutcome::Committed);
        assert_eq!(self.placement(), [0, 1, 2], "fragment i is on D server i");
    }

    /// Where the object's committed chunk map says its fragments are.
    fn placement(&self) -> Vec<DServerId> {
        let inode: InodeRecord = self
            .with_meta(async |meta| read_inode(meta, INODE).await)
            .expect("read the object")
            .expect("the object is committed");
        let chunks = inode.chunk_map.as_flat().expect("a flat map");
        chunks[0].placement.clone()
    }

    /// `wyrd custodian` over this cluster, every server configured, one pass a second.
    fn role(&self, extra: &[&str]) -> Role {
        let endpoints: Vec<String> = self.servers.iter().map(Server::endpoint).collect();
        let mut command = custodian(self.data.path(), &endpoints);
        command.args(extra);
        Role::start(command)
    }
}

fn domain(id: DServerId) -> String {
    format!("domain-{id}")
}

// ───────────────────────────────── the role ─────────────────────────────────

/// `wyrd custodian` over the D servers at `endpoints`, with ids `0..`, one pass a second.
fn custodian(data_dir: &std::path::Path, endpoints: &[String]) -> Command {
    let ids = 0..endpoints.len() as DServerId;
    let domains: Vec<String> = ids.clone().map(domain).collect();
    let ids: Vec<String> = ids.map(|id| id.to_string()).collect();
    let mut command = Command::new(WYRD);
    command
        .arg("custodian")
        .arg("--data-dir")
        .arg(data_dir)
        .args(["--metadata-backend", "redb"])
        .args(["--endpoints", &endpoints.join(",")])
        .args(["--ids", &ids.join(",")])
        .args(["--failure-domains", &domains.join(",")])
        .args(["--interval-secs", "1", "--connect-timeout-secs", "2"])
        .args(["--log-level", "info", "--log-format", "text"])
        // No caller's environment can point the run at another store.
        .env_remove("WYRD_METADATA_BACKEND");
    command
}

/// The running `wyrd custodian`, and every line it wrote to stderr with the instant it was read.
/// Killed when dropped, so a failed leg leaves nothing behind.
struct Role {
    child: Child,
    lines: Arc<Mutex<Vec<(Instant, String)>>>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Role {
    fn start(mut command: Command) -> Self {
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn wyrd");
        let stderr = BufReader::new(child.stderr.take().expect("piped"));
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let reader = std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                sink.lock().expect("lines").push((Instant::now(), line));
            }
        });
        Self {
            child,
            lines,
            reader: Some(reader),
        }
    }

    /// When each line that contains `text` was read, oldest first.
    fn times(&self, text: &str) -> Vec<Instant> {
        let lines = self.lines.lock().expect("lines");
        let found = lines.iter().filter(|(_, line)| line.contains(text));
        found.map(|(at, _)| *at).collect()
    }

    fn count(&self, text: &str) -> usize {
        self.times(text).len()
    }

    fn stderr(&self) -> String {
        let lines = self.lines.lock().expect("lines");
        let lines: Vec<&str> = lines.iter().map(|(_, line)| line.as_str()).collect();
        lines.join("\n")
    }

    /// Wait until `done`, for at most [`BOUND`] and only while the role is up.
    fn wait_for(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        self.wait_while(what, done, |_| true);
    }

    /// Wait until `done`, for at most [`PASSES_TO_ACT`] more passes of this same process.
    fn wait_for_within_passes(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let last = self.count(PASS_TALLY) + PASSES_TO_ACT;
        self.wait_while(what, done, |role| role.count(PASS_TALLY) <= last);
    }

    fn wait_while(
        &mut self,
        what: &str,
        done: impl Fn(&Self) -> bool,
        may_go_on: impl Fn(&Self) -> bool,
    ) {
        let started = Instant::now();
        loop {
            // Read before `done`, so that nothing the last pass did is missed.
            let go_on = may_go_on(self) && started.elapsed() < BOUND;
            if done(self) {
                return;
            }
            let exited = self.child.try_wait().expect("wait");
            assert!(
                exited.is_none(),
                "the role exited ({exited:?}) before {what}; stderr:\n{}",
                self.stderr()
            );
            assert!(
                go_on,
                "the role did not get to this in time: {what}; stderr:\n{}",
                self.stderr()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Send the role Ctrl-C and wait for it to exit cleanly. Returns everything it wrote.
    fn stop(self) -> String {
        let sent = Command::new("kill")
            .args(["-s", "INT", &self.child.id().to_string()])
            .status();
        assert!(sent.expect("run `kill`").success(), "Ctrl-C delivered");
        let (status, stderr) = self.exit();
        assert!(status.success(), "a clean exit, got {status}:\n{stderr}");
        stderr
    }

    /// Wait for the role to exit, for at most [`BOUND`]. Returns its status and all it wrote.
    fn exit(mut self) -> (ExitStatus, String) {
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("wait") {
                break status;
            }
            assert!(
                started.elapsed() < BOUND,
                "the role did not exit; stderr:\n{}",
                self.stderr()
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        let reader = self.reader.take().expect("joined once");
        reader.join().expect("the stderr reader");
        (status, self.stderr())
    }
}

impl Drop for Role {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// ───────────────────────────────── the legs ─────────────────────────────────

/// (a) A crashed write left a fragment on a server that is up and one on the server that is down.
/// GC must touch neither while the fleet is short, since the lease entry is the only record of
/// both, and must reclaim both once the late server answers. The base never dials it again.
#[test]
fn garbage_is_reclaimed_once_a_server_down_at_startup_answers() {
    let mut cluster = Cluster::new(3);
    cluster.expired_lease(GARBAGE);
    cluster.put(0, GARBAGE, 0);
    cluster.put(2, GARBAGE, 2);
    cluster.servers[2].stop();

    let mut role = cluster.role(&["--gc-expired-pending"]);
    role.wait_for("three passes over a short fleet", |role| {
        role.count(GC_DEFERRED) >= 3
    });
    assert!(
        cluster.servers[0].holds(GARBAGE, 0) && cluster.servers[2].holds(GARBAGE, 2),
        "nothing is reclaimed while a configured server is down"
    );

    cluster.servers[2].start();
    role.wait_for_within_passes("both servers' garbage reclaimed", |_| {
        !cluster.servers[0].holds(GARBAGE, 0) && !cluster.servers[2].holds(GARBAGE, 2)
    });
    role.stop();
    assert!(
        !cluster.has_lease(GARBAGE),
        "the lease entry goes with the last fragment it accounted for"
    );
}

/// (a) with two servers down at startup that return one after the other. The first is taken back in
/// while the second is still down, and that costs the second nothing: GC waits for it, and it is
/// dialed until it answers too.
#[test]
fn servers_down_at_startup_that_return_one_by_one_are_each_taken_back_in() {
    let mut cluster = Cluster::new(4);
    cluster.expired_lease(GARBAGE);
    for server in 0..4 {
        cluster.put(server, GARBAGE, server as u16);
    }
    // The first to return is listed before the second.
    cluster.servers[2].stop();
    cluster.servers[3].stop();

    let mut role = cluster.role(&["--gc-expired-pending"]);
    role.wait_for("a pass without either", |role| {
        role.count("gc pass deferred (2 of 4") >= 1
    });
    cluster.servers[2].start();
    role.wait_for_within_passes("the first taken back in", |role| {
        role.count("gc pass deferred (3 of 4") >= 2
    });
    assert!(
        (0..4).all(|server| cluster.servers[server].holds(GARBAGE, server as u16)),
        "nothing is reclaimed while the second is still down"
    );

    cluster.servers[3].start();
    role.wait_for_within_passes("every server's garbage reclaimed", |_| {
        (0..4).all(|server| !cluster.servers[server].holds(GARBAGE, server as u16))
    });
    role.stop();
    assert!(
        !cluster.has_lease(GARBAGE),
        "the lease entry goes with the last fragment it accounted for"
    );
}

/// (b) The chunk needs two of its three fragments. One is lost, one is on the server that is
/// down, so only one can be read. The one on the down server comes back with it: that is an
/// outage, not lost data. The base counts it as gone and raises the data-loss alarm.
#[test]
fn a_chunk_short_only_because_of_a_server_down_at_startup_is_not_reported_lost() {
    let mut cluster = Cluster::new(3);
    cluster.write_object(EcScheme::ReedSolomon { k: 2, m: 1 });
    cluster.lose(1, OBJECT, 1);
    cluster.servers[2].stop();

    let mut role = cluster.role(&[]);
    role.wait_for("two passes over a short fleet", |role| {
        role.count(GC_DEFERRED) >= 2
    });
    assert_eq!(
        role.count(DATA_LOST),
        0,
        "no data is lost; stderr:\n{}",
        role.stderr()
    );
    assert!(
        role.count(ONE_UNREACHABLE) >= 1,
        "the chunk is reported as unreachable; stderr:\n{}",
        role.stderr()
    );

    // With the server back there are two fragments to rebuild the third from.
    cluster.servers[2].start();
    role.wait_for_within_passes("the lost fragment rebuilt", |_| {
        cluster.servers[1].holds(OBJECT, 1)
    });
    let stderr = role.stop();
    assert!(!stderr.contains(DATA_LOST), "at no point:\n{stderr}");
}

/// (c) The late server is taken back in and then drops again. The chunk has a fragment on it and
/// loses another one meanwhile, so its repair has to read around the server and rebuild both on
/// the two servers that hold none.
#[test]
fn a_server_that_drops_again_after_it_reconnected_is_handled_as_any_other() {
    let mut cluster = Cluster::new(4);
    cluster.write_object(EcScheme::ReedSolomon { k: 1, m: 2 });
    // GC keeps a lease entry until it reclaims a fragment under it, so the second one waits for
    // the garbage this test puts down later, when the role holds the store.
    cluster.expired_lease(GARBAGE);
    cluster.expired_lease(LATER_GARBAGE);
    cluster.put(0, GARBAGE, 0);
    cluster.servers[2].stop();

    let mut role = cluster.role(&["--gc-expired-pending"]);
    role.wait_for("a pass over a short fleet", |role| {
        role.count(GC_DEFERRED) >= 1
    });
    cluster.servers[2].start();
    role.wait_for_within_passes("the server taken back in", |_| {
        !cluster.servers[0].holds(GARBAGE, 0)
    });

    // Being down at startup cost the chunk nothing: no repair has moved a fragment yet, so what the
    // next outage rebuilds is rebuilt then.
    for (id, server) in cluster.servers.iter().enumerate() {
        let held: Vec<usize> = (0..3).filter(|&i| server.holds(OBJECT, i as u16)).collect();
        let written: &[usize] = if id < 3 { &[id] } else { &[] };
        assert_eq!(held, written, "server {id} holds what the write put on it");
    }

    // It drops again: GC pauses.
    let deferred = role.count(GC_DEFERRED);
    cluster.servers[2].stop();
    role.wait_for_within_passes("GC paused again", |role| role.count(GC_DEFERRED) > deferred);
    cluster.put(0, LATER_GARBAGE, 0);

    // Repair reads around it.
    cluster.lose(1, OBJECT, 1);
    let rebuilt = |index| {
        [1, 3]
            .iter()
            .any(|&s| cluster.servers[s].holds(OBJECT, index))
    };
    role.wait_for_within_passes("both missing fragments rebuilt", |_| {
        rebuilt(1) && rebuilt(2)
    });
    let deferred = role.count(GC_DEFERRED);
    role.wait_for("two more passes over a short fleet", |role| {
        role.count(GC_DEFERRED) >= deferred + 2
    });
    assert!(
        cluster.servers[0].holds(LATER_GARBAGE, 0),
        "nothing is reclaimed while the server is down"
    );

    // It returns: GC resumes.
    cluster.servers[2].start();
    role.wait_for_within_passes("GC resumed", |_| {
        !cluster.servers[0].holds(LATER_GARBAGE, 0)
    });
    let stderr = role.stop();
    assert!(!stderr.contains(DATA_LOST), "at no point:\n{stderr}");
    let mut placement = cluster.placement();
    placement.sort_unstable();
    assert_eq!(placement, [0, 1, 3], "the repair is committed");
}

/// A listener whose accept queue is full, so that a further dial neither connects nor is refused
/// and runs out its whole timeout. Held with the connections that fill the queue.
struct Saturated {
    addr: SocketAddr,
    _listener: TcpListener,
    _queued: Vec<TcpStream>,
}

async fn saturated() -> Saturated {
    let socket = TcpSocket::new_v4().expect("socket");
    socket
        .bind("127.0.0.1:0".parse().expect("loopback"))
        .expect("bind");
    let listener = socket.listen(1).expect("listen");
    let addr = listener.local_addr().expect("addr");
    let mut queued = Vec::new();
    let limit = Duration::from_millis(500);
    while let Ok(connected) = tokio::time::timeout(limit, TcpStream::connect(addr)).await {
        queued.push(connected.expect("a queued connection"));
        assert!(queued.len() < 64, "the accept queue never filled");
    }
    Saturated {
        addr,
        _listener: listener,
        _queued: queued,
    }
}

/// (d) Three servers stay down and every dial to one takes the whole two seconds. One after the
/// other they would hold each pass up for six seconds, and with the interval put two passes at
/// least seven apart. Side by side it is about three.
#[test]
fn the_dials_of_several_down_servers_do_not_add_up() {
    let cluster = Cluster::new(1);
    let down: Vec<Saturated> = cluster
        .run(async { [saturated().await, saturated().await, saturated().await] })
        .into();
    let mut endpoints = vec![cluster.servers[0].endpoint()];
    endpoints.extend(down.iter().map(|server| format!("http://{}", server.addr)));

    let mut role = Role::start(custodian(cluster.data.path(), &endpoints));
    role.wait_for("four passes over a short fleet", |role| {
        role.count(GC_DEFERRED) >= 4
    });

    // The startup dials do run one after the other, so they show that each took its whole timeout.
    let gaps = |times: Vec<Instant>| -> Vec<Duration> {
        times.windows(2).map(|pair| pair[1] - pair[0]).collect()
    };
    let startup = gaps(role.times(DOWN_AT_STARTUP));
    assert_eq!(startup.len(), 2, "three servers were down at startup");
    assert!(
        startup
            .iter()
            .all(|gap| *gap >= Duration::from_millis(1_500)),
        "each dial runs out its timeout of two seconds: {startup:?}"
    );
    // The shortest gap: a loaded machine can stretch one, but dials that add up stretch them all.
    let passes = gaps(role.times(GC_DEFERRED));
    let shortest = passes.iter().min().expect("four passes");
    assert!(
        *shortest < Duration::from_secs(5),
        "the dials of three down servers added up: passes {passes:?} apart; stderr:\n{}",
        role.stderr()
    );
    role.stop();
}

/// The restore one-shot marks fragments for deletion on what it sees, so it still refuses a fleet
/// with a server down, and does not wait for that server either.
#[test]
fn the_restore_one_shot_still_refuses_a_fleet_with_a_server_down() {
    let mut cluster = Cluster::new(2);
    cluster.servers[1].stop();
    let (status, stderr) = cluster.role(&["--reconcile-after-restore"]).exit();
    assert!(!status.success(), "refused, got {status}:\n{stderr}");
    assert!(
        stderr.contains("only 1 of 2 configured D server(s) are reachable"),
        "the refusal says why:\n{stderr}"
    );
}

/// A server's address can be a name, and the lookup of a name can hang. A pass waits for it no longer
/// than the connect timeout, but nothing can cancel it: it goes on in a thread of the role's process.
///
/// glibc is what lets the test make a real lookup hang: before its first one it opens the file
/// `RESOLV_HOST_CONF` names, and opening a pipe that nobody writes to waits for a writer.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod a_name_lookup_that_hangs {
    use super::*;

    /// The role's report of a dial that its lookup held for the whole connect timeout.
    const TIMED_OUT: &str = "no connection within 2s";

    /// Where the lookups of the role `role` starts all wait.
    fn pipe(cluster: &Cluster) -> std::path::PathBuf {
        cluster.data.path().join("nobody-writes-to-this")
    }

    /// The role over `endpoints`, in a process where no name lookup ends before [`end_lookups`].
    fn role(cluster: &Cluster, endpoints: &[String]) -> Role {
        let pipe = pipe(cluster);
        let made = Command::new("mkfifo").arg(&pipe).status();
        assert!(made.expect("run `mkfifo`").success(), "a named pipe");
        let mut command = custodian(cluster.data.path(), endpoints);
        command
            .arg("--gc-expired-pending")
            .env("RESOLV_HOST_CONF", &pipe);
        Role::start(command)
    }

    /// Let every lookup go on: a writer opens the pipe, and is gone again having written nothing.
    fn end_lookups(cluster: &Cluster) {
        // Opened for reading too, which on Linux never waits for the other end.
        let mut open = std::fs::OpenOptions::new();
        let pipe = open.read(true).write(true).open(pipe(cluster));
        pipe.expect("open the pipe");
    }

    /// How many threads the role's process has.
    fn threads(role: &Role) -> usize {
        let threads = std::fs::read_dir(format!("/proc/{}/task", role.child.id()));
        threads.expect("the role is running").count()
    }

    fn named(host: &str) -> String {
        format!("http://{host}.invalid:50051")
    }

    /// Every pass goes on after one connect timeout, and Ctrl-C ends the role after the pass in
    /// hand, though the lookups it began never end.
    #[test]
    fn holds_up_neither_a_pass_nor_ctrl_c() {
        let cluster = Cluster::new(1);
        let mut role = role(&cluster, &[cluster.servers[0].endpoint(), named("late")]);
        role.wait_for("the startup dial and two passes' dials given up", |role| {
            role.count(TIMED_OUT) >= 3 && role.count(GC_DEFERRED) >= 2
        });
        role.stop();
    }

    /// Server 1 is up, but the lookup of its name outlasts pass after pass. It stays the one lookup
    /// the role has running, where one more each pass would take a thread each. Server 2, down at
    /// startup as well, is taken back in meanwhile. And once the lookup is over, long after the
    /// connect timeout, server 1 takes part too and GC resumes.
    #[test]
    fn stays_one_lookup_and_its_server_takes_part_once_it_is_over() {
        let mut cluster = Cluster::new(3);
        cluster.expired_lease(GARBAGE);
        for server in 0..3 {
            cluster.put(server, GARBAGE, server as u16);
        }
        cluster.servers[2].stop();
        let mut endpoints: Vec<String> = cluster.servers.iter().map(Server::endpoint).collect();
        endpoints[1] = format!("http://localhost:{}", cluster.servers[1].addr.port());

        let mut role = role(&cluster, &endpoints);
        let without_either = "gc pass deferred (1 of 3";
        role.wait_for("a pass", |role| role.count(without_either) >= 1);
        let after_one_pass = threads(&role);
        role.wait_for("four more passes", |role| role.count(without_either) >= 5);
        let after_five = threads(&role);
        assert!(
            after_five <= after_one_pass,
            "each pass began another lookup: {after_one_pass} threads became {after_five}"
        );

        cluster.servers[2].start();
        role.wait_for_within_passes("the other server taken back in", |role| {
            role.count("gc pass deferred (2 of 3") >= 2
        });
        assert!(
            (0..3).all(|server| cluster.servers[server].holds(GARBAGE, server as u16)),
            "nothing is reclaimed while a name is still being looked up"
        );

        end_lookups(&cluster);
        role.wait_for_within_passes("every server's garbage reclaimed", |_| {
            (0..3).all(|server| !cluster.servers[server].holds(GARBAGE, server as u16))
        });
        role.stop();
    }

    /// With no server reachable the role fails loudly, and it is over when it says so: a
    /// supervisor restarts a role that has exited, not one that still waits for a lookup.
    #[test]
    fn does_not_hold_up_the_failure_when_no_server_is_reachable() {
        let cluster = Cluster::new(0);
        let role = role(&cluster, &[named("one"), named("another")]);
        let (status, stderr) = role.exit();
        assert!(!status.success(), "a failure, got {status}:\n{stderr}");
        assert!(
            stderr.contains("NO configured D server was reachable at startup"),
            "the failure says why:\n{stderr}"
        );
        assert_eq!(stderr.matches(TIMED_OUT).count(), 2, "both hung:\n{stderr}");
    }
}
