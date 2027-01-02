//! DeleteBucket (#1224, ADR-0046 decisions 2, 4 and 5), served in-process through
//! `wyrd_server::cli::serve_s3` over a real `Gateway` on a redb store in memory, with signed raw
//! HTTP requests, buckets created over S3 by CreateBucket (#1221), and a wrapper over the store
//! that holds a chosen commit, or fails a chosen read or commit, on the test's word.
//!
//! The legs, each on a fresh store:
//!
//! * **(A)** an empty bucket is deleted (`204`), and is then gone for HEAD and for a PUT in it, and
//!   no key naming it is left; it can be created again, and the new record's bytes are exactly
//!   name and creation time;
//! * **(B)** a bucket holding an object, an `Open` upload or a `Completing` one is not empty
//!   (`409 BucketNotEmpty`), and the refusal changes nothing; a neighbour whose name starts with
//!   `photos` does not keep `photos`; a record with no per-creation key (written before #1224) is
//!   judged and deleted as any other;
//! * **(C)** an absent name, and a name S3 forbids, is `404 NoSuchBucket`; a `DELETE` with another
//!   query key is not DeleteBucket; a body that is not whole and as signed deletes nothing;
//! * **(D)** no write slips into a bucket being deleted, in both orders: (D1) with the delete held
//!   once its fence has landed, every writer is refused, and after a `409` every one succeeds;
//!   (D2) with a writer held after its reads and before its commit, then the delete's fence
//!   landed, the writer publishes nothing. The writers are the object PUT, DeleteObject,
//!   multipart Create, multipart Complete, the buffered `Gateway::put_object`, and `wyrd put` in
//!   both compositions — `cluster_store_put` and `write::write_new_object` with the arguments the
//!   local path passes (`crates/server/src/cli/put_get.rs:109`);
//! * **(E)** one delete at a time: racing deletes answer exactly one `204`; of two takes racing
//!   for one fence, fresh or expired, the later loses even though it read no live fence; a live
//!   fence is `409 OperationAborted` to a second delete; an expired fence is taken over, and a
//!   live delete whose fence is taken over loses every later step, while the new holder still
//!   holds the bucket and after it is gone alike; a fence ahead of the clock is kept, an
//!   undecodable one is `500` and kept; a client hang-up does not stop the delete; a delete that
//!   fails part-way leaves no fence, even when its fence's take lands only after it answered;
//! * **(F)** an `Aborting` or `Completed` upload does not keep its bucket, answers its replay
//!   `404 NoSuchBucket`, and is ended by the deployed reaper all the same;
//! * **(G)** a re-created bucket, even one whose record's bytes are the deleted one's, never takes
//!   a write pinned to the deleted bucket, nor the fence of a delete pinned to it.
//!
//! **The keys and the fence's encoding are spelled here, raw**: the record `bucket:{name}`, the
//! per-creation key `bucket-creation:{name}`, the deletion fence `bucket-deleting:{name}`,
//! whose value is `{"token":…,"taken_millis":…}` on the gateway's wall clock, and the fence
//! epoch `bucket-fence-epoch:{name}`. The test calls no
//! symbol #1224 adds. On the base (`ee3a011`) `DELETE /photos` answers `400 InvalidRequest`, so
//! every leg fails by assertion: (A)–(C), (E), (F) and (G) on the delete's answer, and (D) on a
//! delete that never lands a fence (each wait for a held commit names the answer the request
//! returned instead).
//!
//! Every gateway in the file is started through [`serve`], under one file-local lock held from
//! setting `WYRD_S3_MULTIPART_REAPER_DEPLOYED` until the gateway answers, as
//! `s3_multipart_complete.rs` starts its gateways.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{dirent_key, EcScheme};
use wyrd_core::multipart::{
    decode_admission_record, decode_session_record, mpu_key, SessionRecord, SessionState, UploadId,
    MPUCTL_KEY,
};
use wyrd_core::write;
use wyrd_custodian::{Custodian, ExpiredPendingPolicy, FencedZone};
use wyrd_gateway_s3::crypto::{hex, hmac_sha256, sha256};
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign, sign_with_payload_hash_and_headers, signing_key_for, Credentials,
    SignedHeaders,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::{alloc_inode, cluster_store_put, serve_s3};
use wyrd_server::custodian::{ConfiguredDServer, CustodianService};
use wyrd_server::Gateway;
use wyrd_telemetry::{DurabilityTelemetry, ExporterConfig};
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, FragmentId, Health,
    MetadataStore, Result, ScanPage, WriteBatch,
};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The variable a deployment declares its multipart reaper with (`crates/gateway-s3/src/lib.rs`).
const REAPER_DECLARATION: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// The bucket every leg deletes.
const BUCKET: &str = "photos";
/// A name that never has a bucket.
const NO_BUCKET: &str = "no-bucket";
/// A bucket whose name starts with [`BUCKET`]'s: its objects and uploads are not `photos`'.
const NEIGHBOUR: &str = "photos-archive";

/// `photos`' record (ADR-0046 decision 2: name and creation time).
const RECORD: &str = "bucket:photos";
/// `photos`' per-creation identity: a key of its own, written with the record and removed with it.
const CREATION: &str = "bucket-creation:photos";
/// `photos`' deletion fence: a key of its own (ADR-0046 decision 5).
const FENCE: &str = "bucket-deleting:photos";
/// `photos`' fence epoch: a key of its own that every take of the fence requires as read, and
/// that a delete whose take ended in doubt writes afresh, so that take can never land after it.
const EPOCH: &str = "bucket-fence-epoch:photos";

/// A refused write's lease intents, left for the sweep (`crates/core/src/write.rs:371-372`).
const PENDING_PREFIX: &[u8] = b"pending:";
/// The counter `wyrd put` advances before it writes (`alloc_inode`).
const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";
/// A Complete's released attempt's obligation (`crates/core/src/multipart/complete.rs`,
/// `release_batch`).
const RETIRE_RECORDS_PREFIX: &[u8] = b"retire:records:";

const ROOT: u64 = 0;

/// CreateBucket's body bound (`crates/gateway-s3/src/bucket.rs`), the bound this test holds
/// DeleteBucket's body to.
const BODY_CAP: usize = 4096;
const STREAMING: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// The bound on one HTTP exchange.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// The bound on any one wait for a held commit, a task or a store state.
const DEADLINE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(10);

const DAY: u64 = 24 * 60 * 60 * 1_000;

/// The chunk size `wyrd put` is driven at here.
const CLI_CHUNK_SIZE: usize = 1 << 20;
/// The CLI's fixed logical clock and lease TTL, as `put_get.rs:109` passes them
/// (`crates/server/src/cli.rs`, `NOW_MILLIS` and `LEASE_TTL_MILLIS`).
const CLI_NOW_MILLIS: u64 = 0;
const CLI_LEASE_TTL_MILLIS: u64 = 60_000;

/// How many short runs of the deployed custodian loop (F) allows for a session's end.
const REAP_RUNS: usize = 30;

/// The bytes every writer writes.
const BYTES: &[u8] = b"the bytes a writer means to publish in photos";

type Backend = Gateway<Gated, FsChunkStore, MemCoordination>;

// ---- the store the test keeps a handle on ---------------------------------------------------

/// Picks the commits a hold or a fault acts on.
type Pick = Box<dyn Fn(&WriteBatch) -> bool + Send + Sync>;

/// A commit putting `key`.
fn puts(key: impl Into<Vec<u8>>) -> Pick {
    let key = key.into();
    Box::new(move |batch| batch.puts.iter().any(|(put, _)| *put == key))
}

/// A commit deleting `key`.
fn deletes(key: impl Into<Vec<u8>>) -> Pick {
    let key = key.into();
    Box::new(move |batch| batch.deletes.contains(&key))
}

/// Where a hold stops its commit.
#[derive(Debug, Clone, Copy)]
enum When {
    /// Before the batch reaches the store: the caller has made its reads and committed nothing.
    Before,
    /// After the store applied the batch, before the caller hears its outcome.
    After,
}

struct Hold {
    pick: Pick,
    when: When,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// A failure the store injects, once.
enum Fault {
    /// The next scan whose prefix starts with this one fails.
    Scan(Vec<u8>),
    /// The next commit `pick` chooses answers that its outcome is unknown, saying
    /// `may_still_commit`, after applying it when `applied` says so.
    Doubt {
        pick: Pick,
        applied: bool,
        may_still_commit: bool,
    },
    /// The next commit `pick` chooses answers `CommitUnknownResult { may_still_commit: true }`
    /// without being applied, and stays in flight: [`Gated::land_late`] applies it later, as a
    /// distributed store may apply a batch after answering that (`crates/traits/src/lib.rs`,
    /// `CommitUnknownResult::may_still_commit`).
    Late(Pick),
}

#[derive(Default)]
struct Armed {
    holds: Vec<Hold>,
    faults: Vec<Fault>,
    /// The batches a [`Fault::Late`] left in flight, oldest first.
    in_flight: Vec<WriteBatch>,
}

/// The gateway's metadata store: the redb store in memory, which this wrapper forwards every call
/// to and which the test reads and plants records in directly. Each armed hold stops the first
/// commit its pick chooses; each armed fault fails the first call it names. Every other call is
/// forwarded unchanged. It counts the reads of `photos`' fence that have finished, so a test can
/// wait for them.
#[derive(Clone)]
struct Gated {
    inner: Arc<RedbMetadataStore>,
    armed: Arc<Mutex<Armed>>,
    /// How many reads of [`FENCE`] through this wrapper have finished. A gateway pinning `photos`
    /// reads its record and its per-creation key together, at one instant, and then its fence by a
    /// read of its own (`BucketPin::read_name`, `crates/core/src/metadata.rs`), so each one
    /// counted is a whole read of the bucket.
    fence_reads: Arc<watch::Sender<usize>>,
}

/// The test's side of a hold: told once the commit is held, and the commit's release.
struct Gate {
    reached: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Gate {
    /// Wait until the held commit is reached, failing if `task` ends first or the wait outlasts
    /// [`DEADLINE`].
    async fn reached<T: fmt::Debug>(&mut self, task: &mut JoinHandle<T>, what: &str) {
        tokio::select! {
            held = &mut self.reached => held.unwrap_or_else(|_| panic!("{what}: the hold went away")),
            done = &mut *task => panic!("{what}: answered before its commit was held: {done:?}"),
            () = tokio::time::sleep(DEADLINE) => panic!("{what}: no held commit within {DEADLINE:?}"),
        }
    }

    fn release(self) {
        let _ = self.release.send(());
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unknown(may_still_commit: bool) -> BoxError {
    Box::new(CommitUnknownResult {
        backend: "test",
        code: None,
        detail: "the test's store wrapper".to_string(),
        may_still_commit,
    })
}

impl Gated {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            armed: Arc::default(),
            fence_reads: Arc::new(watch::Sender::new(0)),
        }
    }

    /// How many reads of `photos`' fence have finished.
    fn fence_reads(&self) -> usize {
        *self.fence_reads.borrow()
    }

    /// Wait until `count` reads of `photos`' fence have finished since [`fence_reads`] answered
    /// `since`, failing if `task` ends first or the wait outlasts [`DEADLINE`].
    ///
    /// [`fence_reads`]: Self::fence_reads
    async fn until_fence_reads<T: fmt::Debug>(
        &self,
        since: usize,
        count: usize,
        task: &mut JoinHandle<T>,
        what: &str,
    ) {
        let mut reads = self.fence_reads.subscribe();
        let ended = tokio::select! {
            _ = reads.wait_for(|reads| *reads >= since + count) => return,
            done = &mut *task => format!("it ended first: {done:?}"),
            () = tokio::time::sleep(DEADLINE) => format!("no more within {DEADLINE:?}"),
        };
        panic!(
            "{what}: {} of {count} reads of {FENCE} finished, and {ended}",
            self.fence_reads() - since
        );
    }

    /// Hold the next commit `pick` chooses, `when` says where.
    fn hold(&self, when: When, pick: Pick) -> Gate {
        let (reached_tx, reached) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        lock(&self.armed).holds.push(Hold {
            pick,
            when,
            reached: reached_tx,
            release: release_rx,
        });
        Gate { reached, release }
    }

    /// Hold the next commit that lands a deletion fence on `photos`, once it has landed.
    fn hold_fence(&self) -> Gate {
        self.hold(When::After, puts(FENCE))
    }

    fn fault(&self, fault: Fault) {
        lock(&self.armed).faults.push(fault);
    }

    /// Apply the oldest batch a [`Fault::Late`] left in flight, as the store applies it late: its
    /// preconditions are checked against the store as it is now. Its outcome.
    async fn land_late(&self) -> CommitOutcome {
        let batch = {
            let mut armed = lock(&self.armed);
            assert!(
                !armed.in_flight.is_empty(),
                "no batch is in flight: the late fault never fired"
            );
            armed.in_flight.remove(0)
        };
        self.inner
            .commit(batch)
            .await
            .expect("apply the late batch")
    }

    fn scan_fault(&self, prefix: &[u8]) -> Option<BoxError> {
        let mut armed = lock(&self.armed);
        let at = armed.faults.iter().position(
            |fault| matches!(fault, Fault::Scan(failing) if prefix.starts_with(failing)),
        )?;
        armed.faults.remove(at);
        Some("the test's injected store error".into())
    }

    // ---- the test's own reads and writes, straight to the redb store ----

    async fn read(&self, key: &str) -> Option<Bytes> {
        self.inner.get(key.as_bytes()).await.expect("read a record")
    }

    async fn plant(&self, batch: WriteBatch, what: &str) {
        let outcome = self.inner.commit(batch).await.expect(what);
        assert_eq!(outcome, CommitOutcome::Committed, "{what}");
    }

    /// Every record but a refused write's allowed leftovers (lease intents and `wyrd put`'s inode
    /// counter) and the keys `allowed` starts, as text keys, to compare before and after a write.
    async fn snapshot(&self, allowed: &[&[u8]]) -> Vec<(String, Bytes)> {
        self.inner
            .scan(b"")
            .await
            .expect("scan the store")
            .into_iter()
            .filter(|(key, _)| {
                !key.starts_with(PENDING_PREFIX)
                    && key.as_slice() != NEXT_INODE_KEY
                    && !allowed.iter().any(|prefix| key.starts_with(prefix))
            })
            .map(|(key, value)| (String::from_utf8_lossy(&key).into_owned(), value))
            .collect()
    }

    /// Every key whose bytes name `text`, outside the lease intents.
    async fn keys_naming(&self, text: &str) -> Vec<String> {
        self.snapshot(&[])
            .await
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| key.contains(text))
            .collect()
    }

    /// `mpuctl.count`, `0` while no ledger exists.
    async fn count(&self) -> u64 {
        self.inner
            .get(MPUCTL_KEY)
            .await
            .expect("read mpuctl")
            .map_or(0, |bytes| {
                decode_admission_record(&bytes)
                    .expect("a canonical admission ledger")
                    .count()
            })
    }

    async fn session(&self, upload_id: &str) -> Option<Bytes> {
        let id = UploadId::new(upload_id.to_string()).expect("an upload id");
        self.inner.get(&mpu_key(&id)).await.expect("read a session")
    }

    async fn record_of(&self, upload_id: &str) -> SessionRecord {
        let bytes = self
            .session(upload_id)
            .await
            .unwrap_or_else(|| panic!("upload {upload_id} has no session record"));
        decode_session_record(&bytes).expect("a canonical session record")
    }
}

#[async_trait]
impl MetadataStore for Gated {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let value = self.inner.get(key).await;
        if key == FENCE.as_bytes() {
            self.fence_reads.send_modify(|reads| *reads += 1);
        }
        value
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        if let Some(fault) = self.scan_fault(prefix) {
            return Err(fault);
        }
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        if let Some(fault) = self.scan_fault(prefix) {
            return Err(fault);
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let (hold, doubt) = {
            let mut armed = lock(&self.armed);
            let hold = armed
                .holds
                .iter()
                .position(|hold| (hold.pick)(&batch))
                .map(|at| armed.holds.remove(at));
            let doubt = armed
                .faults
                .iter()
                .position(|fault| match fault {
                    Fault::Doubt { pick, .. } | Fault::Late(pick) => pick(&batch),
                    Fault::Scan(_) => false,
                })
                .map(|at| armed.faults.remove(at));
            if matches!(doubt, Some(Fault::Late(_))) {
                armed.in_flight.push(batch);
                return Err(unknown(true));
            }
            (hold, doubt)
        };
        if let Some(Fault::Doubt {
            applied,
            may_still_commit,
            ..
        }) = doubt
        {
            if applied {
                self.inner.commit(batch).await?;
            }
            return Err(unknown(may_still_commit));
        }
        let Some(hold) = hold else {
            return self.inner.commit(batch).await;
        };
        match hold.when {
            When::Before => {
                let _ = hold.reached.send(());
                let _ = hold.release.await;
                self.inner.commit(batch).await
            }
            When::After => {
                let outcome = self.inner.commit(batch).await;
                let _ = hold.reached.send(());
                let _ = hold.release.await;
                outcome
            }
        }
    }
}

// ---- the served gateway -----------------------------------------------------------------------

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway serving on loopback over a fresh store, and the test's handles on it.
struct Served {
    addr: SocketAddr,
    store: Gated,
    gateway: Arc<Backend>,
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway and every `wyrd put`.
    dir: Arc<tempfile::TempDir>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// **The one way this file starts a gateway**: over a fresh store, served through `serve_s3` in a
/// deployment that declares the multipart reaper, and answering by the time this returns.
/// `serve_s3` reads `WYRD_S3_MULTIPART_REAPER_DEPLOYED` once, before it serves, so this holds a
/// file-local lock from setting the variable until the gateway has answered a request.
async fn serve() -> Served {
    static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let starting = STARTING.lock().await;
    std::env::set_var(REAPER_DECLARATION, "true");
    let store = Gated::new();
    let dir = Arc::new(tempfile::tempdir().expect("temp dir"));
    let gateway = Arc::new(Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let serving = Arc::clone(&gateway);
    let server = tokio::spawn(async move {
        serve_s3(
            serving,
            vec![credentials()],
            REGION.to_string(),
            listener,
            None,
        )
        .await
        .expect("serve_s3");
    });
    let served = Served {
        addr,
        store,
        gateway,
        server,
        dir,
    };
    let probe = served.send("HEAD", "/probe", "", b"").await;
    assert_eq!(probe.status, 404, "the start-up probe: {}", probe.text());
    drop(starting);
    served
}

/// A fresh gateway with `photos` created over S3.
async fn serve_with_bucket() -> Served {
    let served = serve().await;
    served.create_bucket(BUCKET).await;
    served
}

impl Served {
    async fn send(&self, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
        send(self.addr, method, path, query, body).await
    }

    async fn create_bucket(&self, name: &str) {
        self.send("PUT", &format!("/{name}"), "", b"").await.expect(
            200,
            None,
            &format!("CreateBucket {name}"),
        );
    }

    async fn delete_bucket(&self, name: &str) -> Reply {
        self.send("DELETE", &format!("/{name}"), "", b"").await
    }

    /// `DELETE /photos` on a task of its own, to hold or race.
    fn spawn_delete(&self) -> JoinHandle<Reply> {
        let addr = self.addr;
        tokio::spawn(async move { send(addr, "DELETE", "/photos", "", b"").await })
    }

    /// `HEAD /{name}`: its status, with no body.
    async fn head_bucket(&self, name: &str) -> u16 {
        let reply = self.send("HEAD", &format!("/{name}"), "", b"").await;
        assert!(
            reply.body.is_empty(),
            "HEAD /{name} answered a body: {}",
            reply.text()
        );
        reply.status
    }

    async fn put(&self, path: &str, body: &[u8]) -> Reply {
        self.send("PUT", path, "", body).await
    }

    /// `CreateMultipartUpload` of `path`, which must succeed: its upload id.
    async fn create_upload(&self, path: &str) -> String {
        let reply = self.send("POST", path, "uploads", b"").await;
        reply.expect(200, None, &format!("CreateMultipartUpload {path}"));
        reply
            .element("UploadId")
            .unwrap_or_else(|| panic!("no <UploadId> in {}", reply.text()))
    }

    /// `UploadPart` of `bytes` as part 1 of `upload_id`, which must succeed: its ETag.
    async fn upload_part(&self, path: &str, upload_id: &str, bytes: &[u8]) -> String {
        let reply = self
            .send(
                "PUT",
                path,
                &format!("partNumber=1&uploadId={upload_id}"),
                bytes,
            )
            .await;
        reply.expect(200, None, &format!("UploadPart 1 of {upload_id}"));
        reply.header_etag()
    }

    async fn complete(&self, path: &str, upload_id: &str, etag: &str) -> Reply {
        self.send(
            "POST",
            path,
            &format!("uploadId={upload_id}"),
            &complete_xml(etag),
        )
        .await
    }

    async fn abort(&self, path: &str, upload_id: &str) -> Reply {
        self.send("DELETE", path, &format!("uploadId={upload_id}"), b"")
            .await
    }

    /// `photos`' record, per-creation key and fence, as the store holds them.
    async fn bucket_keys(&self) -> [Option<Bytes>; 3] {
        [
            self.store.read(RECORD).await,
            self.store.read(CREATION).await,
            self.store.read(FENCE).await,
        ]
    }

    async fn assert_no_fence(&self, context: &str) {
        assert_eq!(
            self.store.read(FENCE).await,
            None,
            "{context}: a deletion fence is left"
        );
    }

    /// `photos` exists and no delete holds it.
    async fn assert_kept(&self, context: &str) {
        assert!(
            self.store.read(RECORD).await.is_some(),
            "{context}: photos' record is gone"
        );
        self.assert_no_fence(context).await;
        assert_eq!(
            self.head_bucket(BUCKET).await,
            200,
            "{context}: HEAD /photos"
        );
    }

    /// `photos` is gone: no key names it, and HEAD answers `404`.
    async fn assert_deleted(&self, context: &str) {
        assert_eq!(
            self.store.keys_naming(BUCKET).await,
            Vec::<String>::new(),
            "{context}: keys naming photos are left"
        );
        assert_eq!(
            self.head_bucket(BUCKET).await,
            404,
            "{context}: HEAD /photos"
        );
    }

    /// Wait until `photos` has no fence, or fail after [`DEADLINE`].
    async fn until_unfenced(&self, context: &str) {
        let started = tokio::time::Instant::now();
        while self.store.read(FENCE).await.is_some() {
            assert!(
                started.elapsed() < DEADLINE,
                "{context}: the fence is still there after {DEADLINE:?}"
            );
            tokio::time::sleep(POLL).await;
        }
    }
}

/// `<CompleteMultipartUpload>` naming part 1 with `etag`.
fn complete_xml(etag: &str) -> Vec<u8> {
    format!(
        "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Part><ETag>{}</ETag><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>",
        etag.replace('"', "&quot;")
    )
    .into_bytes()
}

/// A fence in its own encoding, spelled here: a holder's token and the instant it was taken, on
/// the gateway's wall clock.
fn fence_bytes(token: &str, taken_millis: u64) -> Bytes {
    Bytes::from(format!(
        "{{\"token\":\"{token}\",\"taken_millis\":{taken_millis}}}"
    ))
}

/// The token of a fence in that encoding.
fn fence_token(fence: &[u8]) -> String {
    let text = std::str::from_utf8(fence).expect("a fence is JSON text");
    text.strip_prefix("{\"token\":\"")
        .and_then(|rest| rest.split_once("\",\"taken_millis\":"))
        .filter(|(_, stamp)| {
            stamp
                .strip_suffix('}')
                .is_some_and(|digits| digits.bytes().all(|b| b.is_ascii_digit()))
        })
        .map(|(token, _)| token.to_string())
        .unwrap_or_else(|| panic!("not a fence in its encoding: {text}"))
}

/// Fail unless `record` is exactly `{"name":"photos","created_millis":<digits>}`.
fn assert_record_shape(record: &[u8], context: &str) {
    let text = std::str::from_utf8(record).expect("a record is JSON text");
    let digits = text
        .strip_prefix("{\"name\":\"photos\",\"created_millis\":")
        .and_then(|rest| rest.strip_suffix('}'));
    assert!(
        digits
            .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())),
        "{context}: the record is name and creation time and nothing else: {text}"
    );
}

// ---- the writers ------------------------------------------------------------------------------

/// Every writer that names `photos/…`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    /// An S3 object PUT.
    Put,
    /// An S3 DeleteObject of an object that exists.
    DeleteObject,
    /// S3 CreateMultipartUpload.
    Create,
    /// S3 CompleteMultipartUpload of a session opened, with a part, before the delete.
    Complete,
    /// The buffered `Gateway::put_object`.
    Buffered,
    /// `wyrd put` with `--endpoints`: `cluster_store_put`.
    ClusterPut,
    /// `wyrd put` without `--endpoints`: `write::write_new_object` as `put_get.rs:109` calls it.
    LocalPut,
}

impl Writer {
    const ALL: [Writer; 7] = [
        Writer::Put,
        Writer::DeleteObject,
        Writer::Create,
        Writer::Complete,
        Writer::Buffered,
        Writer::ClusterPut,
        Writer::LocalPut,
    ];

    /// The writers that write a key as named whether or not its bucket exists.
    const BY_NAME: [Writer; 3] = [Writer::Buffered, Writer::ClusterPut, Writer::LocalPut];

    /// The object the writer names.
    fn name(self) -> &'static str {
        match self {
            Writer::Put => "photos/w-put",
            Writer::DeleteObject => "photos/w-delete",
            Writer::Create => "photos/w-create",
            Writer::Complete => "photos/w-complete",
            Writer::Buffered => "photos/w-buffered",
            Writer::ClusterPut => "photos/w-cluster",
            Writer::LocalPut => "photos/w-local",
        }
    }

    fn path(self) -> String {
        format!("/{}", self.name())
    }

    /// The commit that publishes or removes what the writer writes.
    fn pick(self) -> Pick {
        match self {
            Writer::DeleteObject => deletes(dirent_key(ROOT, self.name())),
            Writer::Create => puts(MPUCTL_KEY),
            _ => puts(dirent_key(ROOT, self.name())),
        }
    }
}

/// What a writer needs before it runs, set up while `photos` exists and nothing holds it.
#[derive(Debug, Clone)]
struct Prepared {
    writer: Writer,
    /// The Complete's upload id and part ETag.
    upload: Option<(String, String)>,
}

async fn prepare(served: &Served, writer: Writer) -> Prepared {
    let upload = match writer {
        Writer::DeleteObject => {
            served
                .put(&writer.path(), b"the object a DeleteObject removes")
                .await
                .expect(200, None, "PUT the object DeleteObject removes");
            None
        }
        Writer::Complete => {
            let id = served.create_upload(&writer.path()).await;
            let etag = served.upload_part(&writer.path(), &id, BYTES).await;
            Some((id, etag))
        }
        _ => None,
    };
    Prepared { writer, upload }
}

/// What a writer answered.
enum Answer {
    Http(Reply),
    /// A direct call: `Ok(true)` when its commit landed.
    Direct(std::result::Result<bool, String>),
}

impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Answer::Http(reply) => write!(f, "{reply:?}"),
            Answer::Direct(outcome) => write!(f, "{outcome:?}"),
        }
    }
}

impl Answer {
    /// Fail unless the write was refused: `404 NoSuchBucket` over S3, and an error or a commit
    /// that did not land for a direct call.
    fn expect_no_such_bucket(&self, context: &str) {
        match self {
            Answer::Http(reply) => reply.expect(404, Some("NoSuchBucket"), context),
            Answer::Direct(outcome) => {
                assert!(!matches!(outcome, Ok(true)), "{context}: the write landed")
            }
        }
    }

    /// Fail unless the write did not land, whatever the refusal.
    fn expect_not_landed(&self, context: &str) {
        match self {
            Answer::Http(reply) => assert!(
                !(200..300).contains(&reply.status),
                "{context}: answered {reply:?}"
            ),
            Answer::Direct(outcome) => {
                assert!(!matches!(outcome, Ok(true)), "{context}: the write landed")
            }
        }
    }

    fn expect_landed(&self, context: &str) {
        match self {
            Answer::Http(reply) => assert!(
                (200..300).contains(&reply.status) && reply.element("Code").is_none(),
                "{context}: answered {reply:?}"
            ),
            Answer::Direct(outcome) => {
                assert!(
                    matches!(outcome, Ok(true)),
                    "{context}: answered {outcome:?}"
                )
            }
        }
    }
}

/// Run `prepared`'s writer on a task of its own.
fn spawn_writer(served: &Served, prepared: &Prepared) -> JoinHandle<Answer> {
    let addr = served.addr;
    let gateway = Arc::clone(&served.gateway);
    let store = served.store.clone();
    let dir = Arc::clone(&served.dir);
    let prepared = prepared.clone();
    tokio::spawn(async move { run_writer(addr, gateway, store, dir, prepared).await })
}

async fn run_writer(
    addr: SocketAddr,
    gateway: Arc<Backend>,
    store: Gated,
    dir: Arc<tempfile::TempDir>,
    prepared: Prepared,
) -> Answer {
    let writer = prepared.writer;
    let (name, path) = (writer.name(), writer.path());
    let direct = |outcome: std::result::Result<CommitOutcome, BoxError>| {
        Answer::Direct(
            outcome
                .map(|outcome| outcome == CommitOutcome::Committed)
                .map_err(|e| e.to_string()),
        )
    };
    match writer {
        Writer::Put => Answer::Http(send(addr, "PUT", &path, "", BYTES).await),
        Writer::DeleteObject => Answer::Http(send(addr, "DELETE", &path, "", b"").await),
        Writer::Create => Answer::Http(send(addr, "POST", &path, "uploads", b"").await),
        Writer::Complete => {
            let (id, etag) = prepared.upload.expect("a prepared upload");
            let query = format!("uploadId={id}");
            Answer::Http(send(addr, "POST", &path, &query, &complete_xml(&etag)).await)
        }
        Writer::Buffered => Answer::Direct(
            gateway
                .put_object(name, BYTES)
                .await
                .map(|()| true)
                .map_err(|e| e.to_string()),
        ),
        Writer::ClusterPut => {
            let chunks = FsChunkStore::open(dir.path()).expect("fs store");
            direct(
                cluster_store_put(&store, &chunks, name, BYTES, CLI_CHUNK_SIZE, EcScheme::None)
                    .await,
            )
        }
        Writer::LocalPut => {
            let chunks = FsChunkStore::open(dir.path()).expect("fs store");
            // `local_store_put`'s composition (`put_get.rs:99-128`): the inode from the persisted
            // counter, random-epoch chunk ids as `ChunkIds` mints them, the CLI's clock and lease TTL.
            let inode_id = match alloc_inode(&store).await {
                Ok(inode_id) => inode_id,
                Err(e) => return Answer::Direct(Err(e.to_string())),
            };
            let epoch = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), name);
            let mut seq: u128 = 0;
            let next_id = move || -> ChunkId {
                let id = (u128::from(epoch | (1 << 63)) << 64) | seq;
                seq += 1;
                id
            };
            direct(
                write::write_new_object(
                    &store,
                    &chunks,
                    ROOT,
                    name,
                    inode_id,
                    BYTES,
                    CLI_CHUNK_SIZE,
                    EcScheme::None,
                    || CLI_NOW_MILLIS,
                    CLI_LEASE_TTL_MILLIS,
                    next_id,
                )
                .await,
            )
        }
    }
}

/// Await a task, bounded by [`DEADLINE`].
async fn joined<T>(task: JoinHandle<T>, what: &str) -> T {
    tokio::time::timeout(DEADLINE, task)
        .await
        .unwrap_or_else(|_| panic!("{what}: no answer within {DEADLINE:?}"))
        .unwrap_or_else(|e| panic!("{what}: the task failed: {e}"))
}

// ---- the deployed custodian loop (F) ------------------------------------------------------------

/// A D server in memory (as `multipart_reaper_tombstone.rs`'s).
#[derive(Default)]
struct MemDServer {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
}

#[async_trait]
impl ChunkStore for MemDServer {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> Result<()> {
        lock(&self.frags).insert(id, fragment);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        Ok(lock(&self.frags).get(&id).cloned())
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        Ok(lock(&self.frags).keys().copied().collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        lock(&self.frags).remove(&id);
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

/// The fleet the gateway's chunks are placed on: one D server per fragment of its default
/// RS(6,3) scheme, ids `0..9` (the identity placement of a single chunk store).
fn fleet() -> Vec<ConfiguredDServer> {
    (0..9u64)
        .map(|id| ConfiguredDServer {
            id,
            failure_domain: format!("domain-{id}"),
            store: Arc::new(MemDServer::default()) as Arc<dyn ChunkStore>,
        })
        .collect()
}

/// Run the deployed custodian loop (`run_reconstruction_until`, as leg L of
/// `multipart_reaper_tombstone.rs` drives it) over `served`'s store, its clock fixed at
/// `now_millis`, in short runs until `upload_id`'s session is gone.
async fn reap_until_ended(served: &Served, upload_id: &str, now_millis: u64) {
    let coordination = MemCoordination::new();
    let leader = Custodian::elect(&coordination, "zone-1224")
        .await
        .expect("leader election over the in-memory coordination seam");
    let mut zone = FencedZone::new();
    zone.install(leader.leadership());
    let service = CustodianService::new(
        DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry"),
    );
    let servers = fleet();
    for _ in 0..REAP_RUNS {
        if served.store.session(upload_id).await.is_none() {
            return;
        }
        service
            .run_reconstruction_until(
                &zone,
                &leader,
                served.store.inner.as_ref(),
                &servers,
                Vec::new(),
                servers.len(),
                ExpiredPendingPolicy::Defer,
                Duration::from_millis(10),
                move || now_millis,
                tokio::time::sleep(Duration::from_millis(60)),
            )
            .await
            .expect("the deployed run loop survives and exits cleanly at shutdown");
    }
    assert_eq!(
        served.store.session(upload_id).await,
        None,
        "the reaper ended upload {upload_id} within {REAP_RUNS} runs"
    );
}

// ---- the wire -----------------------------------------------------------------------------------

/// One HTTP response: its status, its ETag header if any, and its de-framed body.
struct Reply {
    status: u16,
    etag: Option<String>,
    body: Vec<u8>,
}

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.status, self.text())
    }
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn header_etag(&self) -> String {
        self.etag.clone().expect("an ETag header")
    }

    /// The text of the body's first `<name>` element, if any.
    fn element(&self, name: &str) -> Option<String> {
        let text = self.text();
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = text.find(&open)? + open.len();
        let end = start + text[start..].find(&close)?;
        Some(text[start..end].to_string())
    }

    /// Fail unless this is exactly `status` with S3 error code `code` (`None`: no error code).
    fn expect(&self, status: u16, code: Option<&str>, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, code),
            "{context}: {}",
            self.text()
        );
    }
}

fn amz_date() -> String {
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    format_amz_date(now)
}

fn wall_millis() -> u64 {
    // wall-clock exempt (test crate): the gateway stamps a fence and judges its age on its wall
    // clock (`now_millis`), so a fence the test plants as expired, live or ahead is stamped
    // relative to that same clock; and the deployed reaper (F) judges sessions the gateway
    // stamped on it.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    now.duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_millis() as u64
}

/// Send one SigV4-signed `method` on `path` with `query` and `body`, its digest signed, and read
/// and strictly parse the whole response.
async fn send(addr: SocketAddr, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
    let signed = sign(
        method,
        path,
        query,
        &addr.to_string(),
        &amz_date(),
        body,
        &credentials(),
        REGION,
        "s3",
    );
    let length = body.len().to_string();
    let head = head(
        addr,
        method,
        path,
        query,
        &signed,
        &[("content-length", &length)],
    );
    let raw = exchange(addr, &head, body, false).await;
    parsed(&raw, method, path, query)
}

/// Sign the seed of a request whose `x-amz-content-sha256` is `payload_hash`, signing the headers
/// `signed` beside it.
fn sign_seed(
    addr: SocketAddr,
    method: &str,
    path: &str,
    payload_hash: &str,
    signed: &[(&str, &str)],
    date: &str,
) -> SignedHeaders {
    sign_with_payload_hash_and_headers(
        method,
        path,
        "",
        &addr.to_string(),
        date,
        payload_hash,
        signed,
        &credentials(),
        REGION,
        "s3",
    )
}

/// The head of a request signed as `signed`, with the headers `headers` beside the signed ones,
/// ending in its blank line.
fn head(
    addr: SocketAddr,
    method: &str,
    path: &str,
    query: &str,
    signed: &SignedHeaders,
    headers: &[(&str, &str)],
) -> String {
    let target = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let mut head = format!(
        "{method} {target} HTTP/1.1\r\nhost: {addr}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
         x-amz-content-sha256: {}\r\nconnection: close\r\n",
        signed.authorization, signed.amz_date, signed.content_sha256,
    );
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    head
}

/// Write `head` and `body` to a fresh connection, shut its write half if `shut` says so, and read
/// every byte the server sends before it closes. Bounded: a server that never closes fails the
/// test instead of hanging it.
async fn exchange(addr: SocketAddr, head: &str, body: &[u8], shut: bool) -> Vec<u8> {
    let talk = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(head.as_bytes()).await.expect("write head");
        stream.write_all(body).await.expect("write body");
        if shut {
            stream.shutdown().await.expect("shut the write half");
        }
        let mut raw = Vec::new();
        // A server that refuses a torn body may reset the connection rather than close it: what
        // arrived before the reset is the answer.
        let _ = stream.read_to_end(&mut raw).await;
        raw
    };
    tokio::time::timeout(HTTP_TIMEOUT, talk)
        .await
        .unwrap_or_else(|_| panic!("no end of the response within {HTTP_TIMEOUT:?}: {head}"))
}

/// `raw` parsed as the answer to `method` on `path`, or the test fails naming the request.
fn parsed(raw: &[u8], method: &str, path: &str, query: &str) -> Reply {
    parse_response(raw, method == "HEAD").unwrap_or_else(|e| {
        panic!(
            "{method} {path}?{query}: {e}\nraw response: {}",
            String::from_utf8_lossy(raw)
        )
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A HEAD,
/// `204` or `304` has no body at all. The rules of `s3_bucket_create_head.rs`'s parser; a test
/// crate has no shared module to put it in.
fn parse_response(raw: &[u8], head_only: bool) -> std::result::Result<Reply, String> {
    let head_end = find(raw, b"\r\n\r\n").ok_or("no end of the header section")?;
    let head = std::str::from_utf8(&raw[..head_end]).map_err(|e| format!("head: {e}"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("empty response")?;
    let mut parts = status_line.splitn(3, ' ');
    if !matches!(parts.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
        return Err(format!("status line `{status_line}`: bad version"));
    }
    let status = parts
        .next()
        .filter(|code| code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("status line `{status_line}`: bad status code"))?;
    let mut content_length = None;
    let mut chunked = false;
    let mut etag = None;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| format!("header line `{line}` has no colon"))?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some()
                || value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(format!("bad or repeated content-length `{value}`"));
            }
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|e| format!("content-length `{value}`: {e}"))?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(format!(
                    "unsupported or repeated transfer-encoding `{value}`"
                ));
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case("etag") {
            etag = Some(value.to_string());
        }
    }
    let rest = &raw[head_end + 4..];
    let bodyless = head_only || status == 204 || status == 304;
    let body = if bodyless {
        if !rest.is_empty() {
            return Err(format!("{} bytes after a bodyless response", rest.len()));
        }
        Vec::new()
    } else {
        match (chunked, content_length) {
            (true, Some(_)) => return Err("both chunked and content-length".to_string()),
            (true, None) => decode_chunked(rest)?,
            (false, Some(declared)) => {
                if rest.len() != declared {
                    return Err(format!(
                        "content-length declared {declared} bytes, received {}",
                        rest.len()
                    ));
                }
                rest.to_vec()
            }
            (false, None) => {
                return Err("neither content-length nor chunked: body length unprovable".into())
            }
        }
    };
    Ok(Reply { status, etag, body })
}

/// Decode a chunked body that must end exactly at the final CRLF.
fn decode_chunked(mut rest: &[u8]) -> std::result::Result<Vec<u8>, String> {
    let mut body = Vec::new();
    loop {
        let line_end = find(rest, b"\r\n").ok_or("chunk-size line without CRLF (truncated)")?;
        let line =
            std::str::from_utf8(&rest[..line_end]).map_err(|e| format!("chunk size: {e}"))?;
        let size_hex = line.split(';').next().unwrap_or_default();
        if size_hex.is_empty() || !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("bad chunk-size line `{line}`"));
        }
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|e| format!("chunk-size line `{line}`: {e}"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        let framed = size
            .checked_add(2)
            .filter(|&framed| rest.len() >= framed)
            .ok_or_else(|| format!("chunk of {size} bytes truncated"))?;
        if &rest[size..framed] != b"\r\n" {
            return Err("chunk data not followed by CRLF".to_string());
        }
        body.extend_from_slice(&rest[..size]);
        rest = &rest[framed..];
    }
    loop {
        let line_end =
            find(rest, b"\r\n").ok_or("chunked body lacks its final CRLF (truncated)")?;
        if line_end == 0 {
            rest = &rest[2..];
            break;
        }
        rest = &rest[line_end + 2..];
    }
    if !rest.is_empty() {
        return Err(format!("{} bytes after the chunked body", rest.len()));
    }
    Ok(body)
}

/// The material a client's chunk signer holds (as `s3_bucket_create_head.rs`'s).
struct ChunkSigner {
    signing_key: [u8; 32],
    date_time: String,
    scope: String,
}

impl ChunkSigner {
    /// The SigV4 chunk signature for `data` chained from `previous`.
    fn sign(&self, previous: &str, data: &[u8]) -> String {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            self.date_time,
            self.scope,
            previous,
            EMPTY_SHA256,
            hex(&sha256(data))
        );
        hex(&hmac_sha256(&self.signing_key, string_to_sign.as_bytes()))
    }

    /// Frame `content` in `chunk`-byte signed chunks, then the terminating zero-length chunk.
    fn frame(&self, seed: &str, content: &[u8], chunk: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut prev = seed.to_string();
        for data in content.chunks(chunk) {
            prev = self.sign(&prev, data);
            out.extend_from_slice(
                format!("{:x};chunk-signature={prev}\r\n", data.len()).as_bytes(),
            );
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        }
        prev = self.sign(&prev, b"");
        out.extend_from_slice(format!("0;chunk-signature={prev}\r\n\r\n").as_bytes());
        out
    }
}

/// How one broken `DELETE /photos` frames its body (the cases CreateBucket's body is held to,
/// `s3_bucket_create_head.rs`'s `Broken`).
#[derive(Debug, Clone, Copy)]
enum Broken {
    /// Signed as the empty body, sent bytes.
    DigestMismatch,
    /// `UNSIGNED-PAYLOAD`, sent under a `Content-Length` ten bytes longer, then the write half shut.
    Truncated,
    /// `UNSIGNED-PAYLOAD`, `Transfer-Encoding: chunked` with a malformed chunk-size line.
    BadChunkSize,
    /// `UNSIGNED-PAYLOAD`, `Transfer-Encoding: chunked` with one chunk and no last chunk, then the
    /// write half shut.
    ChunkedCutShort,
    /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` and a body that is not `aws-chunked` framing.
    NotAwsChunked,
    /// `aws-chunked`, the seed signed correctly and every chunk signed with the wrong key.
    BadChunkSignature,
    /// A correctly signed body one byte over the bound.
    OverCap,
}

/// `DELETE /photos` broken as `broken` says, and the raw answer.
async fn delete_broken(addr: SocketAddr, broken: Broken) -> Vec<u8> {
    let path = "/photos";
    let content: &[u8] = b"a body no DeleteBucket is deleted by";
    match broken {
        Broken::DigestMismatch => {
            let signed = sign(
                "DELETE",
                path,
                "",
                &addr.to_string(),
                &amz_date(),
                b"",
                &credentials(),
                REGION,
                "s3",
            );
            let length = content.len().to_string();
            let head = head(
                addr,
                "DELETE",
                path,
                "",
                &signed,
                &[("content-length", &length)],
            );
            exchange(addr, &head, content, false).await
        }
        Broken::Truncated => {
            let signed = sign_seed(addr, "DELETE", path, "UNSIGNED-PAYLOAD", &[], &amz_date());
            let length = (content.len() + 10).to_string();
            let head = head(
                addr,
                "DELETE",
                path,
                "",
                &signed,
                &[("content-length", &length)],
            );
            exchange(addr, &head, content, true).await
        }
        Broken::BadChunkSize | Broken::ChunkedCutShort => {
            let signed = sign_seed(addr, "DELETE", path, "UNSIGNED-PAYLOAD", &[], &amz_date());
            let head = head(
                addr,
                "DELETE",
                path,
                "",
                &signed,
                &[("transfer-encoding", "chunked")],
            );
            let (size, shut) = match broken {
                Broken::BadChunkSize => ("zz".to_string(), false),
                _ => (format!("{:x}", content.len()), true),
            };
            let mut body = format!("{size}\r\n").into_bytes();
            body.extend_from_slice(content);
            body.extend_from_slice(b"\r\n");
            if !shut {
                body.extend_from_slice(b"0\r\n\r\n");
            }
            exchange(addr, &head, &body, shut).await
        }
        Broken::NotAwsChunked | Broken::BadChunkSignature => {
            let date = amz_date();
            let decoded = content.len().to_string();
            let signed_headers = [("x-amz-decoded-content-length", decoded.as_str())];
            let seed = sign_seed(addr, "DELETE", path, STREAMING, &signed_headers, &date);
            let body = match broken {
                Broken::NotAwsChunked => content.to_vec(),
                _ => {
                    let seed_signature = seed
                        .authorization
                        .rsplit("Signature=")
                        .next()
                        .expect("authorization carries a Signature=")
                        .to_string();
                    let signer = ChunkSigner {
                        signing_key: signing_key_for(
                            "not-the-secret-the-seed-was-signed-with",
                            &date[..8],
                            REGION,
                            "s3",
                        ),
                        date_time: date.clone(),
                        scope: format!("{}/{REGION}/s3/aws4_request", &date[..8]),
                    };
                    signer.frame(&seed_signature, content, 16)
                }
            };
            let length = body.len().to_string();
            let head = head(
                addr,
                "DELETE",
                path,
                "",
                &seed,
                &[
                    signed_headers[0],
                    ("content-encoding", "aws-chunked"),
                    ("content-length", &length),
                ],
            );
            exchange(addr, &head, &body, false).await
        }
        Broken::OverCap => {
            let mut body = content.to_vec();
            body.resize(BODY_CAP + 1, b' ');
            let signed = sign(
                "DELETE",
                path,
                "",
                &addr.to_string(),
                &amz_date(),
                &body,
                &credentials(),
                REGION,
                "s3",
            );
            let length = body.len().to_string();
            let head = head(
                addr,
                "DELETE",
                path,
                "",
                &signed,
                &[("content-length", &length)],
            );
            exchange(addr, &head, &body, false).await
        }
    }
}

// ---- (A) an empty bucket ------------------------------------------------------------------------

/// **(A)** `DELETE /photos` on an empty bucket answers `204`. Then HEAD is `404`, a PUT in it is
/// `404 NoSuchBucket`, and no key naming `photos` is left (no record, no fence, no per-creation
/// key). `PUT /photos` creates it again, and the new record's bytes are exactly name and creation
/// time. The new bucket is deleted again by a DELETE carrying the `x-id` an SDK adds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_an_empty_bucket_is_deleted_and_can_be_created_again() {
    let served = serve_with_bucket().await;
    let first = served.store.read(RECORD).await.expect("the record");
    assert_record_shape(&first, "CreateBucket");

    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos, empty");
    served.assert_deleted("after the delete").await;
    served.put("/photos/k", BYTES).await.expect(
        404,
        Some("NoSuchBucket"),
        "PUT /photos/k after the delete",
    );
    served.assert_deleted("after the refused PUT").await;

    served.create_bucket(BUCKET).await;
    let again = served.store.read(RECORD).await.expect("the new record");
    assert_record_shape(&again, "CreateBucket after the delete");
    assert_eq!(served.head_bucket(BUCKET).await, 200, "HEAD the new photos");

    served
        .send("DELETE", "/photos", "x-id=DeleteBucket", b"")
        .await
        .expect(204, None, "DELETE /photos?x-id=DeleteBucket");
    served.assert_deleted("after the second delete").await;
}

// ---- (B) not empty --------------------------------------------------------------------------------

/// **(B)** With one object in `photos`, `DELETE /photos` is `409 BucketNotEmpty`, and every record
/// is as it was: the record, the per-creation key, the object's, and no fence. A PUT then
/// succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_bucket_holding_an_object_is_not_empty() {
    let served = serve_with_bucket().await;
    served
        .put("/photos/k", BYTES)
        .await
        .expect(200, None, "PUT /photos/k");
    let before = served.store.snapshot(&[]).await;

    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("BucketNotEmpty"),
        "DELETE /photos holding an object",
    );
    assert_eq!(
        served.store.snapshot(&[]).await,
        before,
        "a refused delete changes nothing"
    );
    served.assert_kept("after BucketNotEmpty").await;
    served
        .put("/photos/k2", BYTES)
        .await
        .expect(200, None, "PUT /photos/k2 after BucketNotEmpty");
}

/// **(B)** An `Open` upload, with no object, keeps `photos`; so does a `Completing` one, whose
/// Complete is held just before its publishing commit. Each refusal changes nothing, and the held
/// Complete then publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_an_open_or_completing_upload_keeps_the_bucket() {
    let served = serve_with_bucket().await;
    let open = served.create_upload("/photos/open").await;
    let before = served.store.snapshot(&[]).await;
    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("BucketNotEmpty"),
        "DELETE /photos with an Open upload",
    );
    assert_eq!(served.store.snapshot(&[]).await, before, "Open: unchanged");
    served.assert_kept("Open").await;
    served
        .abort("/photos/open", &open)
        .await
        .expect(204, None, "Abort the Open upload");

    let prepared = prepare(&served, Writer::Complete).await;
    let (id, _) = prepared.upload.clone().expect("an upload");
    let mut gate = served.store.hold(When::Before, Writer::Complete.pick());
    let mut complete = spawn_writer(&served, &prepared);
    gate.reached(&mut complete, "the Complete's publishing commit")
        .await;
    let record = served.store.record_of(&id).await;
    assert!(
        matches!(record.state(), SessionState::Completing { .. }),
        "the held Complete's session is Completing: {:?}",
        record.state()
    );
    let before = served.store.snapshot(&[]).await;
    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("BucketNotEmpty"),
        "DELETE /photos with a Completing upload",
    );
    assert_eq!(
        served.store.snapshot(&[]).await,
        before,
        "Completing: unchanged"
    );
    served.assert_kept("Completing").await;
    gate.release();
    joined(complete, "the Complete")
        .await
        .expect_landed("the held Complete, released");
}

/// **(B)** `photos` is judged by its own objects and uploads only: an object and an `Open` upload
/// in `photos-archive` do not keep it, and `photos-archive` is left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_neighbour_bucket_does_not_keep_photos() {
    let served = serve_with_bucket().await;
    served.create_bucket(NEIGHBOUR).await;
    served
        .put("/photos-archive/k", BYTES)
        .await
        .expect(200, None, "PUT /photos-archive/k");
    served.create_upload("/photos-archive/upload").await;
    let neighbour = served.store.keys_naming(NEIGHBOUR).await;

    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos beside photos-archive");
    assert_eq!(served.store.read(RECORD).await, None, "photos is gone");
    assert_eq!(served.store.read(CREATION).await, None);
    served.assert_no_fence("photos deleted").await;
    assert_eq!(
        served.store.keys_naming(NEIGHBOUR).await,
        neighbour,
        "photos-archive is as it was"
    );
    assert_eq!(served.head_bucket(NEIGHBOUR).await, 200);
}

/// **(A) and (B) for a bucket recorded before creation identities existed.** A record with no
/// per-creation key — written before #1224, or planted bare as the core, custodian and DST tests
/// plant one — keeps working with no backfill: a PUT lands in it, a DELETE then finds it not
/// empty (`409 BucketNotEmpty`, nothing changed, no per-creation key written), and once the object
/// is deleted a DELETE removes it (`204`), leaving no key that names `photos`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_bucket_recorded_without_a_creation_identity_is_judged_and_deleted_as_any_other() {
    let served = serve().await;
    let record = Bytes::from(format!(
        "{{\"name\":\"photos\",\"created_millis\":{}}}",
        wall_millis()
    ));
    served
        .store
        .plant(
            WriteBatch::new().put(RECORD.as_bytes().to_vec(), record.clone()),
            "plant a bare photos record, with no per-creation key",
        )
        .await;
    served.put("/photos/k", BYTES).await.expect(
        200,
        None,
        "PUT /photos/k in a bare-recorded bucket",
    );
    let before = served.store.snapshot(&[]).await;

    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("BucketNotEmpty"),
        "DELETE /photos, bare-recorded, holding an object",
    );
    assert_eq!(
        served.store.snapshot(&[]).await,
        before,
        "a refused delete of a bare-recorded bucket changes nothing"
    );
    assert_eq!(
        served.bucket_keys().await,
        [Some(record), None, None],
        "the bare record is kept as it was, and no per-creation key or fence is written"
    );

    served.send("DELETE", "/photos/k", "", b"").await.expect(
        204,
        None,
        "DELETE /photos/k in a bare-recorded bucket",
    );
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos, bare-recorded, empty");
    served
        .assert_deleted("after the bare-recorded bucket's delete")
        .await;
}

// ---- (C) absent names, and requests that are not DeleteBucket -------------------------------------

/// **(C)** `DELETE /no-bucket` is `404 NoSuchBucket`, and so is a DELETE of a name S3 forbids that
/// has no record (no naming rule applies, as for HeadBucket).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_an_absent_or_forbidden_name_is_no_such_bucket() {
    let served = serve_with_bucket().await;
    for name in [NO_BUCKET, "ab", "Bad_Name", "photos..x"] {
        served.delete_bucket(name).await.expect(
            404,
            Some("NoSuchBucket"),
            &format!("DELETE /{name}"),
        );
    }
    served.assert_kept("after the absent deletes").await;
}

/// **(C)** A `DELETE /photos` carrying a query key other than `x-id` is not DeleteBucket: it keeps
/// its refusal (`501 NotImplemented` for a key the route denylists, `400 InvalidRequest` for one
/// it does not know), and `photos` is as it was. The same DELETE with no such key then deletes
/// the bucket, so the refusals are the query key's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_delete_with_another_query_key_is_not_delete_bucket() {
    let served = serve_with_bucket().await;
    let before = served.store.snapshot(&[]).await;
    for (query, status, code) in [
        ("policy", 501, "NotImplemented"),
        ("cors", 501, "NotImplemented"),
        ("tagging", 501, "NotImplemented"),
        ("no-such-subresource", 400, "InvalidRequest"),
        (
            "x-id=DeleteBucket&no-such-subresource",
            400,
            "InvalidRequest",
        ),
    ] {
        served.send("DELETE", "/photos", query, b"").await.expect(
            status,
            Some(code),
            &format!("DELETE /photos?{query}"),
        );
        assert_eq!(
            served.store.snapshot(&[]).await,
            before,
            "DELETE /photos?{query} changes nothing"
        );
    }
    served.assert_kept("after the other DELETE requests").await;
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos with no other query key");
}

/// **(C)** A `DELETE /photos` whose body did not arrive whole and as signed, or is past the bound,
/// is refused as CreateBucket refuses such a body, and deletes nothing and writes no fence. A
/// plain DELETE then deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_a_body_not_whole_and_as_signed_deletes_nothing() {
    let served = serve_with_bucket().await;
    let before = served.store.snapshot(&[]).await;
    let cases = [
        (
            Broken::DigestMismatch,
            Some((400, "XAmzContentSHA256Mismatch")),
        ),
        (Broken::Truncated, None),
        (Broken::BadChunkSize, None),
        (Broken::ChunkedCutShort, None),
        (Broken::NotAwsChunked, Some((400, "InvalidRequest"))),
        (
            Broken::BadChunkSignature,
            Some((403, "SignatureDoesNotMatch")),
        ),
        (Broken::OverCap, Some((400, "MaxMessageLengthExceeded"))),
    ];
    for (broken, answer) in cases {
        let context = format!("DELETE /photos, {broken:?}");
        let raw = delete_broken(served.addr, broken).await;
        match answer {
            Some((status, code)) => {
                parsed(&raw, "DELETE", "/photos", "").expect(status, Some(code), &context)
            }
            None => assert!(
                !raw.starts_with(b"HTTP/1.1 2") && !raw.starts_with(b"HTTP/1.0 2"),
                "{context}: no 2xx answer, got {}",
                String::from_utf8_lossy(&raw)
            ),
        }
        assert_eq!(
            served.store.snapshot(&[]).await,
            before,
            "{context}: changes nothing"
        );
        served.assert_kept(&context).await;
    }
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "a plain DELETE /photos");
}

// ---- (D) no write slips into a bucket being deleted ---------------------------------------------

/// **(D1) Delete first**, on an empty bucket. With the delete held once its fence has landed,
/// every writer that needs nothing set up before it is refused — `404 NoSuchBucket` over S3, an
/// error or a commit that did not land for a direct call — and publishes nothing. Resumed, the
/// delete finds `photos` empty and answers `204`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d1_every_writer_is_refused_while_a_delete_holds_the_bucket() {
    let served = serve_with_bucket().await;
    let mut gate = served.store.hold_fence();
    let mut delete = served.spawn_delete();
    gate.reached(&mut delete, "DELETE /photos").await;
    let fenced = served.store.snapshot(&[]).await;

    for writer in [
        Writer::Put,
        Writer::Create,
        Writer::Buffered,
        Writer::ClusterPut,
        Writer::LocalPut,
    ] {
        let prepared = Prepared {
            writer,
            upload: None,
        };
        let context = format!("{writer:?} while a delete holds photos");
        joined(spawn_writer(&served, &prepared), &context)
            .await
            .expect_no_such_bucket(&context);
        assert_eq!(
            served.store.snapshot(&[]).await,
            fenced,
            "{context}: publishes nothing"
        );
    }
    let context = "DeleteObject of an absent key while a delete holds photos";
    served
        .send("DELETE", "/photos/absent", "", b"")
        .await
        .expect(404, Some("NoSuchBucket"), context);
    assert_eq!(served.store.snapshot(&[]).await, fenced, "{context}");

    gate.release();
    joined(delete, "DELETE /photos").await.expect(
        204,
        None,
        "the held delete, resumed on an empty bucket",
    );
    served.assert_deleted("after the held delete").await;
}

/// **(D1) Delete first**, on a bucket holding an object (the one DeleteObject removes) and an
/// `Open` upload with a part (the one Complete publishes). With the delete held once its fence
/// has landed, every writer is refused and publishes or removes nothing. Resumed, the delete
/// answers `409 BucketNotEmpty`, and after it every writer succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d1_after_a_not_empty_answer_every_writer_succeeds() {
    let served = serve_with_bucket().await;
    let mut prepared = Vec::new();
    for writer in Writer::ALL {
        prepared.push(prepare(&served, writer).await);
    }
    let (complete_id, _) = prepared[3].upload.clone().expect("the Complete's upload");
    let mut gate = served.store.hold_fence();
    let mut delete = served.spawn_delete();
    gate.reached(&mut delete, "DELETE /photos").await;
    // A refused Complete may release its own fence (`complete.rs`, `release_batch`); the session
    // is checked by state below.
    let session = mpu_key(&UploadId::new(complete_id.clone()).expect("an upload id"));
    let allowed: [&[u8]; 2] = [&session, RETIRE_RECORDS_PREFIX];
    let fenced = served.store.snapshot(&allowed).await;

    for prepared in &prepared {
        let context = format!("{:?} while a delete holds photos", prepared.writer);
        joined(spawn_writer(&served, prepared), &context)
            .await
            .expect_no_such_bucket(&context);
        assert_eq!(
            served.store.snapshot(&allowed).await,
            fenced,
            "{context}: publishes or removes nothing"
        );
    }
    let record = served.store.record_of(&complete_id).await;
    assert!(
        matches!(record.state(), SessionState::Open {}),
        "the refused Complete's session is Open: {:?}",
        record.state()
    );

    gate.release();
    joined(delete, "DELETE /photos").await.expect(
        409,
        Some("BucketNotEmpty"),
        "the held delete, resumed on a bucket that is not empty",
    );
    served.assert_kept("after BucketNotEmpty").await;
    for prepared in &prepared {
        let context = format!("{:?} after BucketNotEmpty", prepared.writer);
        joined(spawn_writer(&served, prepared), &context)
            .await
            .expect_landed(&context);
    }
}

/// **(D2) Writer first.** Each writer, on a store of its own, is held after its reads and before
/// its publishing (or removing) commit; the delete then lands its fence and is held; the writer
/// is resumed. Its commit does not land: it is refused, and it publishes or removes nothing. A
/// Complete held before its flip loses the flip to the fence and answers `404 NoSuchBucket`,
/// releasing its session to `Open` at the epoch the release writes (and, had it written segments,
/// leaving its attempt's `retire:records:` obligation). Resumed, the delete answers as (A) or (B)
/// says for what `photos` then holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d2_a_writer_held_before_its_commit_publishes_nothing_once_the_fence_lands() {
    for writer in Writer::ALL {
        let served = serve_with_bucket().await;
        let prepared = prepare(&served, writer).await;
        let mut held = served.store.hold(When::Before, writer.pick());
        let mut write = spawn_writer(&served, &prepared);
        held.reached(&mut write, &format!("{writer:?}")).await;

        let mut fence = served.store.hold_fence();
        let mut delete = served.spawn_delete();
        fence.reached(&mut delete, "DELETE /photos").await;

        let session = prepared
            .upload
            .as_ref()
            .map(|(id, _)| mpu_key(&UploadId::new(id.clone()).expect("an upload id")))
            .unwrap_or_default();
        let segments = match &prepared.upload {
            Some((id, _)) => {
                let text = served.store.session(id).await.expect("the session");
                let text = String::from_utf8_lossy(&text).into_owned();
                let written = text
                    .split_once("\"segments_written\":")
                    .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
                    .and_then(|digits| digits.parse::<u64>().ok())
                    .unwrap_or_else(|| panic!("a Completing session: {text}"));
                Some(written)
            }
            None => None,
        };
        let allowed: Vec<&[u8]> = match segments {
            Some(_) => vec![&session, RETIRE_RECORDS_PREFIX],
            None => Vec::new(),
        };
        let fenced = served.store.snapshot(&allowed).await;

        held.release();
        let context = format!("{writer:?} resumed under the fence");
        joined(write, &context)
            .await
            .expect_no_such_bucket(&context);
        assert_eq!(
            served.store.snapshot(&allowed).await,
            fenced,
            "{context}: publishes or removes nothing"
        );
        if let (Some((id, _)), Some(written)) = (&prepared.upload, segments) {
            let record = served.store.record_of(id).await;
            assert!(
                matches!(record.state(), SessionState::Open {}) && record.epoch() == 2,
                "{context}: the lost flip released the session to Open@2: {:?}@{}",
                record.state(),
                record.epoch()
            );
            let obligations = served
                .store
                .inner
                .scan(RETIRE_RECORDS_PREFIX)
                .await
                .expect("scan retire:records:");
            if written > 0 {
                assert!(
                    obligations
                        .iter()
                        .any(|(key, _)| String::from_utf8_lossy(key).contains(id.as_str())),
                    "{context}: the attempt's retire:records: obligation: {obligations:?}"
                );
            }
        }

        fence.release();
        let answer = joined(delete, "DELETE /photos").await;
        match writer {
            Writer::DeleteObject | Writer::Complete => {
                answer.expect(
                    409,
                    Some("BucketNotEmpty"),
                    &format!("{writer:?}: the delete"),
                );
                served
                    .assert_kept(&format!("{writer:?}: after the delete"))
                    .await;
            }
            _ => {
                answer.expect(204, None, &format!("{writer:?}: the delete"));
                served
                    .assert_deleted(&format!("{writer:?}: after the delete"))
                    .await;
            }
        }
    }
}

/// **(D2)** A buffered PUT and both `wyrd put` compositions, held before the commit of a write
/// whose reads found no bucket named `photos`, never land under a `photos` created and then
/// fenced while they were held: resumed, each publishes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d2_a_write_to_a_name_with_no_bucket_never_lands_in_a_bucket_created_and_fenced_under_it() {
    for writer in Writer::BY_NAME {
        let served = serve().await;
        let prepared = Prepared {
            writer,
            upload: None,
        };
        let mut held = served.store.hold(When::Before, writer.pick());
        let mut write = spawn_writer(&served, &prepared);
        held.reached(&mut write, &format!("{writer:?}")).await;

        served.create_bucket(BUCKET).await;
        let mut fence = served.store.hold_fence();
        let mut delete = served.spawn_delete();
        fence.reached(&mut delete, "DELETE /photos").await;
        let fenced = served.store.snapshot(&[]).await;

        held.release();
        let context = format!("{writer:?}, read with no bucket, resumed under the fence");
        joined(write, &context).await.expect_not_landed(&context);
        assert_eq!(
            served.store.snapshot(&[]).await,
            fenced,
            "{context}: publishes nothing"
        );

        fence.release();
        joined(delete, "DELETE /photos").await.expect(
            204,
            None,
            &format!("{writer:?}: the delete"),
        );
        served
            .assert_deleted(&format!("{writer:?}: after the delete"))
            .await;
    }
}

/// **(D2)** A bulk delete reads `photos` once, before any removal, and removes every key under
/// that creation of it (Codex review of PR #1236): with its first removal held after it landed,
/// `photos` emptied, deleted and created again, and a key the request names still to go written
/// into the new `photos`, the request, resumed, answers that key `NoSuchContainer` and leaves it
/// in the new bucket. The keys between are absent and fill the fan-out's window with the held
/// removal, so it reaches the last key only once that removal has answered. An absent key's answer
/// rests on `photos` read again after the key was found absent: still the creation the request
/// read is `Ok(false)`, anything else is `NoSuchContainer`. So the test deletes `photos` only once
/// the store has finished that second read for every key between, and each answers `Ok(false)`. A
/// key absent from both, read only after `photos` was created again, answers `NoSuchContainer`:
/// absent from a bucket that is gone is not deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn d2_a_bulk_delete_never_removes_from_a_bucket_created_again_while_it_runs() {
    use wyrd_gateway_core::{GatewayError, ObjectGateway};
    const FANOUT: usize = 16;
    let served = serve_with_bucket().await;
    served
        .put("/photos/first", BYTES)
        .await
        .expect(200, None, "PUT /photos/first");
    let mut keys = vec!["photos/first".to_string()];
    keys.extend((0..FANOUT - 1).map(|n| format!("photos/absent-{n}")));
    keys.push("photos/last".to_string());
    keys.push("photos/never".to_string());

    let mut held = served
        .store
        .hold(When::After, deletes(dirent_key(ROOT, "photos/first")));
    let gateway = Arc::clone(&served.gateway);
    let request = keys.clone();
    let reads = served.store.fence_reads();
    let mut bulk = tokio::spawn(async move {
        gateway
            .delete_objects(&request, FANOUT)
            .await
            .map(|outcomes| {
                outcomes
                    .into_iter()
                    .map(|outcome| {
                        outcome.map_err(|err| {
                            err.downcast_ref::<GatewayError>()
                                .map_or_else(|| err.to_string(), |err| format!("{err:?}"))
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .map_err(|err| err.to_string())
    });
    held.reached(&mut bulk, "the bulk delete").await;
    // One read of `photos` up front, and one more for each absent key. The held removal makes no
    // other before its commit, and the last two keys have not started.
    served
        .store
        .until_fence_reads(
            reads,
            1 + (FANOUT - 1),
            &mut bulk,
            "the bulk delete's read up front and each absent key's second read",
        )
        .await;

    served.delete_bucket(BUCKET).await.expect(
        204,
        None,
        "DELETE /photos, emptied by the bulk delete",
    );
    served.create_bucket(BUCKET).await;
    served.put("/photos/last", BYTES).await.expect(
        200,
        None,
        "PUT /photos/last into the new photos",
    );

    held.release();
    let outcomes = joined(bulk, "the bulk delete")
        .await
        .expect("the bulk delete read photos");
    assert_eq!(outcomes.len(), keys.len(), "one answer per key");
    assert_eq!(outcomes[0], Ok(true), "photos/first was removed");
    for (key, outcome) in keys.iter().zip(&outcomes).skip(1).take(FANOUT - 1) {
        assert_eq!(*outcome, Ok(false), "{key} was absent");
    }
    assert_eq!(
        outcomes[FANOUT],
        Err(format!("{:?}", GatewayError::NoSuchContainer)),
        "photos/last, in a creation of photos the request never read"
    );
    assert_eq!(
        outcomes[FANOUT + 1],
        Err(format!("{:?}", GatewayError::NoSuchContainer)),
        "photos/never, absent in a creation of photos the request never read"
    );
    assert!(
        served
            .store
            .read(&String::from_utf8_lossy(&dirent_key(ROOT, "photos/last")))
            .await
            .is_some(),
        "photos/last is still in the new photos"
    );
}

// ---- (E) one delete at a time -------------------------------------------------------------------

/// **(E)** Racing deletes of an empty bucket answer exactly one `204`; every other answers
/// `409 OperationAborted` (it found the live fence) or `404 NoSuchBucket` (the first had
/// finished). Two, then eight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e_racing_deletes_answer_exactly_one_204() {
    for racers in [2, 8] {
        let served = serve_with_bucket().await;
        let deletes: Vec<_> = (0..racers).map(|_| served.spawn_delete()).collect();
        let mut deleted = 0;
        for delete in deletes {
            let reply = joined(delete, "a racing DELETE /photos").await;
            match (reply.status, reply.element("Code").as_deref()) {
                (204, None) => deleted += 1,
                (409, Some("OperationAborted")) | (404, Some("NoSuchBucket")) => {}
                _ => panic!("{racers} racing deletes: unexpected answer {reply:?}"),
            }
        }
        assert_eq!(deleted, 1, "{racers} racing deletes: exactly one 204");
        served
            .assert_deleted(&format!("{racers} racing deletes"))
            .await;
    }
}

/// **(E)** With a delete held once its fence has landed, a second `DELETE /photos` is
/// `409 OperationAborted`, and the fence's bytes and the record are unchanged. The first,
/// resumed, deletes the empty bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_second_delete_finds_a_live_fence_busy() {
    let served = serve_with_bucket().await;
    let mut gate = served.store.hold_fence();
    let mut first = served.spawn_delete();
    gate.reached(&mut first, "the first DELETE /photos").await;
    let held = served.bucket_keys().await;
    assert!(held[2].is_some(), "the first delete's fence landed");

    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("OperationAborted"),
        "a second DELETE /photos under a live fence",
    );
    assert_eq!(
        served.bucket_keys().await,
        held,
        "the record, the per-creation key and the fence are unchanged"
    );

    gate.release();
    joined(first, "the first DELETE /photos")
        .await
        .expect(204, None, "the first delete, resumed");
    served.assert_deleted("after the first delete").await;
}

/// **(E) The take is exclusive: two deletes racing for one fence land exactly one.** The later
/// delete makes its reads first — no fence stands — and its take is held before it reaches the
/// store. The first delete then reads no fence either, takes the fence and is held once it has
/// landed. The later take, released, must lose: it requires the fence absent, and the first's
/// fence stands. So the later delete answers `409 OperationAborted` and leaves the first's fence's
/// bytes, the record and the per-creation key as they were; the first, resumed, deletes the empty
/// bucket. A take that only *read* the fence's absence before its commit would overwrite the
/// first's live fence here and delete the bucket itself;
/// [`e_a_second_delete_finds_a_live_fence_busy`] sends its second delete only once the fence can
/// be read, so it does not tell the two apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_two_deletes_racing_for_a_fresh_fence_land_one_take() {
    let served = serve_with_bucket().await;
    two_takes_race(&served, "no fence").await;
}

/// **(E) A take-over is exclusive too.** As
/// [`e_two_deletes_racing_for_a_fresh_fence_land_one_take`], over a fence planted a day old: both
/// deletes read that expired fence and take it over. The first's take-over lands; the later one,
/// released, must lose, since it requires the expired fence's exact bytes and the first's fence
/// stands there now. A take-over that did not compare the bytes it read would overwrite the
/// first's live fence and delete the bucket itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_two_deletes_racing_for_an_expired_fence_land_one_take_over() {
    let served = serve_with_bucket().await;
    let stale = fence_bytes("a-holder-that-crashed", wall_millis() - DAY);
    served
        .store
        .plant(
            WriteBatch::new().put(FENCE.as_bytes().to_vec(), stale),
            "plant a day-old fence",
        )
        .await;
    two_takes_race(&served, "a day-old fence").await;
}

/// The race of the two tests above, on `photos` holding `found` (the fence, if any, already
/// planted): the later delete's take held before the store sees it, the first's landed and held,
/// then the later released, then the first.
async fn two_takes_race(served: &Served, found: &str) {
    let mut later_gate = served.store.hold(When::Before, puts(FENCE));
    let mut later = served.spawn_delete();
    later_gate
        .reached(
            &mut later,
            &format!("the later DELETE /photos over {found}"),
        )
        .await;
    let read = served.bucket_keys().await;

    let mut first_gate = served.store.hold_fence();
    let mut first = served.spawn_delete();
    first_gate
        .reached(
            &mut first,
            &format!("the first DELETE /photos over {found}"),
        )
        .await;
    let held = served.bucket_keys().await;
    assert!(
        held[2].is_some() && held[2] != read[2],
        "over {found}: the first delete's fence landed: {:?}",
        held[2]
    );

    later_gate.release();
    joined(later, &format!("the later DELETE /photos over {found}"))
        .await
        .expect(
            409,
            Some("OperationAborted"),
            &format!("over {found}: the later delete, its take landing after the first's"),
        );
    assert_eq!(
        served.bucket_keys().await,
        held,
        "over {found}: the record, the per-creation key and the first's fence are unchanged"
    );

    first_gate.release();
    joined(first, &format!("the first DELETE /photos over {found}"))
        .await
        .expect(
            204,
            None,
            &format!("over {found}: the first delete, resumed"),
        );
    served
        .assert_deleted(&format!("over {found}: after the first delete"))
        .await;
}

/// **(E)** A fence older than the take-over window — planted a day old, in the fence's own
/// encoding — is taken over by a later DELETE, which then answers as (A) or (B) says: `204` on
/// an empty bucket, `409 BucketNotEmpty` (the fence released) on one holding an object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_an_expired_fence_is_taken_over() {
    let served = serve_with_bucket().await;
    let stale = fence_bytes("a-holder-that-crashed", wall_millis() - DAY);
    served
        .store
        .plant(
            WriteBatch::new().put(FENCE.as_bytes().to_vec(), stale.clone()),
            "plant a day-old fence",
        )
        .await;
    served.delete_bucket(BUCKET).await.expect(
        204,
        None,
        "DELETE /photos over a day-old fence, empty",
    );
    served.assert_deleted("after the take-over").await;

    served.create_bucket(BUCKET).await;
    served
        .put("/photos/k", BYTES)
        .await
        .expect(200, None, "PUT /photos/k");
    served
        .store
        .plant(
            WriteBatch::new().put(FENCE.as_bytes().to_vec(), stale),
            "plant a day-old fence again",
        )
        .await;
    served.delete_bucket(BUCKET).await.expect(
        409,
        Some("BucketNotEmpty"),
        "DELETE /photos over a day-old fence, an object in it",
    );
    served
        .assert_kept("after the take-over of a bucket not empty")
        .await;
}

/// **(E) A live delete that crosses the window loses it.** A delete is held once its fence has
/// landed; the test ages that fence past the window (its stamp rewritten a day back, in the
/// fence's own encoding, so its bytes change as a take-over's would); a second DELETE takes it
/// over and deletes the empty bucket. `photos` is then created again. The first, resumed, finds
/// every later step refused: it answers `409 OperationAborted`, never `204`, and removes and
/// releases nothing — the new `photos` is as its CreateBucket left it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_live_delete_that_crosses_the_window_loses_its_fence() {
    let served = serve_with_bucket().await;
    let mut gate = served.store.hold_fence();
    let mut first = served.spawn_delete();
    gate.reached(&mut first, "the first DELETE /photos").await;

    let live = served.store.read(FENCE).await.expect("the first's fence");
    let aged = fence_bytes(&fence_token(&live), wall_millis() - DAY);
    served
        .store
        .plant(
            WriteBatch::new()
                .require(FENCE.as_bytes().to_vec(), live)
                .put(FENCE.as_bytes().to_vec(), aged),
            "age the live fence past the window",
        )
        .await;
    served.delete_bucket(BUCKET).await.expect(
        204,
        None,
        "a second DELETE /photos over the aged fence",
    );
    served.assert_deleted("after the take-over").await;

    served.create_bucket(BUCKET).await;
    let created = served.bucket_keys().await;

    gate.release();
    joined(first, "the first DELETE /photos").await.expect(
        409,
        Some("OperationAborted"),
        "the first delete, resumed after losing its fence",
    );
    assert_eq!(
        served.bucket_keys().await,
        created,
        "the first delete removed and released nothing"
    );
    served.assert_kept("after the first delete").await;
}

/// **(E) Only the fence's holder can remove the bucket or release the fence.** A delete is held
/// once its fence has landed; the test ages that fence past the window (as
/// [`e_a_live_delete_that_crosses_the_window_loses_its_fence`] does); a second DELETE takes it
/// over and is held once its own fence has landed. The first, resumed **while the second still
/// holds the bucket** — so the record and the creation are still the ones both read, and only
/// the fence tells them apart — must complete no step: on an empty bucket its removal, and on a
/// bucket holding an object its release, each requires the first's fence's bytes, which are
/// gone. It answers `409 OperationAborted`, never `204` or
/// `409 BucketNotEmpty`, and every record, the second's fence included, is as it was. The
/// second, resumed, answers as (A) or (B) says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_delete_that_lost_its_fence_completes_no_step_while_the_new_holder_holds_it() {
    for with_object in [false, true] {
        let case = if with_object {
            "an object in photos"
        } else {
            "photos empty"
        };
        let served = serve_with_bucket().await;
        if with_object {
            served
                .put("/photos/k", BYTES)
                .await
                .expect(200, None, "PUT /photos/k");
        }
        let mut first_gate = served.store.hold_fence();
        let mut first = served.spawn_delete();
        first_gate
            .reached(&mut first, &format!("{case}: the first DELETE /photos"))
            .await;
        let live = served.store.read(FENCE).await.expect("the first's fence");
        let aged = fence_bytes(&fence_token(&live), wall_millis() - DAY);
        served
            .store
            .plant(
                WriteBatch::new()
                    .require(FENCE.as_bytes().to_vec(), live)
                    .put(FENCE.as_bytes().to_vec(), aged.clone()),
                "age the live fence past the window",
            )
            .await;

        let mut second_gate = served.store.hold_fence();
        let mut second = served.spawn_delete();
        second_gate
            .reached(&mut second, &format!("{case}: the second DELETE /photos"))
            .await;
        let taken = served.store.read(FENCE).await;
        assert!(
            taken.is_some() && taken.as_ref() != Some(&aged),
            "{case}: the second delete took the aged fence over: {taken:?}"
        );
        let before = served.store.snapshot(&[]).await;

        first_gate.release();
        joined(first, &format!("{case}: the first DELETE /photos"))
            .await
            .expect(
                409,
                Some("OperationAborted"),
                &format!("{case}: the first delete, resumed while the second holds its fence"),
            );
        assert_eq!(
            served.store.snapshot(&[]).await,
            before,
            "{case}: the first delete removed and released nothing"
        );

        second_gate.release();
        let second = joined(second, &format!("{case}: the second DELETE /photos")).await;
        if with_object {
            second.expect(409, Some("BucketNotEmpty"), "the second delete, resumed");
            served.assert_kept(case).await;
        } else {
            second.expect(204, None, "the second delete, resumed");
            served.assert_deleted(case).await;
        }
    }
}

/// **(E)** A fence stamped ahead of the clock is not taken over (`409 OperationAborted`), and a
/// fence whose bytes do not decode is `500 InternalError` (ADR-0045); each is left as it was, and
/// so is the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_fence_ahead_of_the_clock_or_undecodable_is_kept() {
    let served = serve_with_bucket().await;
    let cases = [
        (
            fence_bytes("a-holder-ahead", wall_millis() + DAY),
            409,
            "OperationAborted",
        ),
        (Bytes::from_static(b"not a fence"), 500, "InternalError"),
        (
            Bytes::from_static(b"{\"token\":\"t\",\"taken_millis\":1,\"by\":\"x\"}"),
            500,
            "InternalError",
        ),
    ];
    for (fence, status, code) in cases {
        let context = format!("DELETE /photos over {:?}", String::from_utf8_lossy(&fence));
        served
            .store
            .plant(
                WriteBatch::new().put(FENCE.as_bytes().to_vec(), fence.clone()),
                "plant a fence",
            )
            .await;
        let record = served.store.read(RECORD).await;
        served
            .delete_bucket(BUCKET)
            .await
            .expect(status, Some(code), &context);
        assert_eq!(
            served.store.read(FENCE).await,
            Some(fence),
            "{context}: the fence is as it was"
        );
        assert_eq!(served.store.read(RECORD).await, record, "{context}");
    }
}

/// **(E)** A client that hangs up after the fence lands does not stop the delete: once released,
/// it deletes the empty bucket, and no fence is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_client_that_hangs_up_does_not_stop_the_delete() {
    let served = serve_with_bucket().await;
    let mut gate = served.store.hold_fence();
    let signed = sign(
        "DELETE",
        "/photos",
        "",
        &served.addr.to_string(),
        &amz_date(),
        b"",
        &credentials(),
        REGION,
        "s3",
    );
    let head = head(
        served.addr,
        "DELETE",
        "/photos",
        "",
        &signed,
        &[("content-length", "0")],
    );
    let mut stream = TcpStream::connect(served.addr).await.expect("connect");
    stream.write_all(head.as_bytes()).await.expect("write head");
    tokio::time::timeout(DEADLINE, &mut gate.reached)
        .await
        .expect("the delete's fence landed within the deadline")
        .expect("the hold");
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.release();

    served.until_unfenced("after the hang-up").await;
    served.assert_deleted("after the hang-up").await;
}

/// One part-way failure of (E): what it is, the faults that make it, and whether the bucket is
/// kept by it.
type Failing = (&'static str, fn() -> Vec<Fault>, bool);

/// A commit that releases `photos`' fence and keeps the bucket: it deletes the fence and not the
/// record.
fn releases() -> Pick {
    Box::new(|batch| {
        batch.deletes.contains(&FENCE.as_bytes().to_vec())
            && !batch.deletes.contains(&RECORD.as_bytes().to_vec())
    })
}

/// **(E)** A delete that fails part-way, after its fence may have landed, leaves no fence it
/// could still remove, and answers `500 InternalError`: the emptiness reads failing, the
/// removal's commit answering that its outcome is unknown (applied or not), the fence's own
/// commit answering so after it applied (whether or not the store says it may still commit), and
/// a release whose outcome is unknown and that did not land.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_delete_that_fails_part_way_leaves_no_fence() {
    let cases: [Failing; 7] = [
        (
            "the object read fails",
            || vec![Fault::Scan(dirent_key(ROOT, "photos/"))],
            true,
        ),
        (
            "the session read fails",
            || vec![Fault::Scan(b"mpu:".to_vec())],
            true,
        ),
        (
            "the removal's outcome is unknown, not applied",
            || {
                vec![Fault::Doubt {
                    pick: deletes(RECORD),
                    applied: false,
                    may_still_commit: false,
                }]
            },
            true,
        ),
        (
            "the removal's outcome is unknown, applied",
            || {
                vec![Fault::Doubt {
                    pick: deletes(RECORD),
                    applied: true,
                    may_still_commit: false,
                }]
            },
            false,
        ),
        (
            "the fence's outcome is unknown, applied",
            || {
                vec![Fault::Doubt {
                    pick: puts(FENCE),
                    applied: true,
                    may_still_commit: false,
                }]
            },
            true,
        ),
        (
            "the fence's outcome is unknown and it may still commit, applied",
            || {
                vec![Fault::Doubt {
                    pick: puts(FENCE),
                    applied: true,
                    may_still_commit: true,
                }]
            },
            true,
        ),
        (
            "the object read fails, then the release's outcome is unknown, not applied",
            || {
                vec![
                    Fault::Scan(dirent_key(ROOT, "photos/")),
                    Fault::Doubt {
                        pick: releases(),
                        applied: false,
                        may_still_commit: true,
                    },
                ]
            },
            true,
        ),
    ];
    for (context, faults, kept) in cases {
        let served = serve_with_bucket().await;
        for fault in faults() {
            served.store.fault(fault);
        }
        served
            .delete_bucket(BUCKET)
            .await
            .expect(500, Some("InternalError"), context);
        served.assert_no_fence(context).await;
        if kept {
            served.assert_kept(context).await;
        } else {
            served.assert_deleted(context).await;
        }
    }
}

/// One late fence take of (E): what it is, and the faults that make it.
type LateTake = (&'static str, fn() -> Vec<Fault>);

/// **(E)** A fence take whose outcome the store cannot report, and that the store applies only
/// **after** the delete has answered (`CommitUnknownResult { may_still_commit: true }`, as TiKV
/// and FoundationDB's 1031 may), never leaves a fence once the delete is done: the delete answers
/// `500 InternalError`, and the take, landing late, loses. `photos` is then as it was: `HEAD`
/// `200`, a PUT in it lands, and a later DELETE takes the fence and finds the bucket not empty
/// (`409 BucketNotEmpty`, not the `409 OperationAborted` a standing fence would give). The same
/// when the delete's first attempt to stop the take is itself in doubt and not applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_fence_take_that_lands_late_leaves_no_fence() {
    let cases: [LateTake; 2] = [
        ("the fence's take lands after the delete answered", || {
            vec![Fault::Late(puts(FENCE))]
        }),
        (
            "the fence's take lands after the delete answered, and the first attempt to stop it \
             is in doubt",
            || {
                vec![
                    Fault::Late(puts(FENCE)),
                    Fault::Doubt {
                        pick: puts(EPOCH),
                        applied: false,
                        may_still_commit: true,
                    },
                ]
            },
        ),
    ];
    for (context, faults) in cases {
        let served = serve_with_bucket().await;
        for fault in faults() {
            served.store.fault(fault);
        }
        served
            .delete_bucket(BUCKET)
            .await
            .expect(500, Some("InternalError"), context);
        // The delete has answered and its cleanup is over; only now does the store apply the take.
        let late = served.store.land_late().await;
        assert_eq!(
            late,
            CommitOutcome::Conflict,
            "{context}: the take landed after the delete had answered"
        );
        served.assert_kept(context).await;
        served.put("/photos/k", BYTES).await.expect(
            200,
            None,
            &format!("{context}: PUT /photos/k"),
        );
        served.delete_bucket(BUCKET).await.expect(
            409,
            Some("BucketNotEmpty"),
            &format!("{context}: a later DELETE /photos"),
        );
        served.assert_kept(context).await;
        // Emptied, `photos` is deleted, and no key naming it is left: the epoch the failed delete
        // wrote goes with the record.
        assert!(
            served.store.read(EPOCH).await.is_some(),
            "{context}: the failed delete wrote no fence epoch"
        );
        served.send("DELETE", "/photos/k", "", b"").await.expect(
            204,
            None,
            &format!("{context}: DELETE /photos/k"),
        );
        served.delete_bucket(BUCKET).await.expect(
            204,
            None,
            &format!("{context}: DELETE /photos, emptied"),
        );
        served.assert_deleted(context).await;
    }
}

/// **(E)** A session record the delete cannot decode fails it: `500 InternalError`, the record
/// kept and no fence left — never skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_an_undecodable_session_fails_the_delete() {
    let served = serve_with_bucket().await;
    let id = UploadId::new("ab".repeat(16)).expect("an upload id");
    served
        .store
        .plant(
            WriteBatch::new().put(mpu_key(&id), Bytes::from_static(b"not a session")),
            "plant an undecodable session",
        )
        .await;
    served.delete_bucket(BUCKET).await.expect(
        500,
        Some("InternalError"),
        "DELETE /photos over an undecodable session",
    );
    served.assert_kept("after the undecodable session").await;
}

// ---- (F) terminal uploads outlive the bucket --------------------------------------------------

/// **(F)** An aborted upload holding a staged part does not keep `photos` (`204`). Before the
/// reaper runs, an Abort replay is `404 NoSuchBucket`. The deployed reaper then ends it: its
/// retirement drains (no key names the upload), its session record goes and `mpuctl` drops by
/// exactly one, with no bucket record present. Once `photos` is created again, it lists no upload
/// and the old upload id is `404 NoSuchUpload`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn f_an_aborted_upload_outlives_the_bucket_and_the_reaper_ends_it() {
    let served = serve_with_bucket().await;
    let path = "/photos/aborted";
    let id = served.create_upload(path).await;
    served.upload_part(path, &id, BYTES).await;
    served
        .abort(path, &id)
        .await
        .expect(204, None, "Abort with a staged part");
    let record = served.store.record_of(&id).await;
    assert!(
        matches!(record.state(), SessionState::Aborting {}),
        "Aborting: {:?}",
        record.state()
    );
    let counted = served.store.count().await;

    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos with an Aborting upload");
    served.abort(path, &id).await.expect(
        404,
        Some("NoSuchBucket"),
        "an Abort replay after the delete",
    );

    reap_until_ended(&served, &id, wall_millis() + DAY).await;
    assert_eq!(
        served.store.keys_naming(&id).await,
        Vec::<String>::new(),
        "the upload's retirement drained"
    );
    assert_eq!(
        served.store.count().await,
        counted - 1,
        "mpuctl drops by one"
    );
    assert_eq!(served.store.read(RECORD).await, None, "no bucket record");

    served.create_bucket(BUCKET).await;
    let listed = served.send("GET", "/photos", "uploads", b"").await;
    listed.expect(200, None, "GET /photos?uploads");
    assert_eq!(
        listed.element("Upload"),
        None,
        "no upload: {}",
        listed.text()
    );
    served.abort(path, &id).await.expect(
        404,
        Some("NoSuchUpload"),
        "the old upload id in the new photos",
    );
}

/// **(F)** A completed upload whose object was then deleted does not keep `photos` (`204`).
/// Before the reaper runs, a Complete replay with the identical part list is `404 NoSuchBucket`.
/// After its tombstone window, the deployed reaper ends it: its session record goes and `mpuctl`
/// drops by exactly one. Once `photos` is created again, it lists no upload and the replay is
/// `404 NoSuchUpload`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn f_a_completed_upload_outlives_the_bucket_and_the_reaper_ends_it() {
    let served = serve_with_bucket().await;
    let path = "/photos/completed";
    let id = served.create_upload(path).await;
    let etag = served.upload_part(path, &id, BYTES).await;
    served
        .complete(path, &id, &etag)
        .await
        .expect(200, None, "Complete");
    served
        .send("DELETE", path, "", b"")
        .await
        .expect(204, None, "DELETE the completed object");
    let counted = served.store.count().await;

    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos with a Completed upload");
    served.complete(path, &id, &etag).await.expect(
        404,
        Some("NoSuchBucket"),
        "a Complete replay after the delete",
    );

    reap_until_ended(&served, &id, wall_millis() + DAY).await;
    assert_eq!(
        served.store.count().await,
        counted - 1,
        "mpuctl drops by one"
    );
    assert_eq!(served.store.read(RECORD).await, None, "no bucket record");

    served.create_bucket(BUCKET).await;
    let listed = served.send("GET", "/photos", "uploads", b"").await;
    listed.expect(200, None, "GET /photos?uploads");
    assert_eq!(
        listed.element("Upload"),
        None,
        "no upload: {}",
        listed.text()
    );
    served.complete(path, &id, &etag).await.expect(
        404,
        Some("NoSuchUpload"),
        "the replay in the new photos",
    );
}

// ---- (G) a re-created bucket never revives an old pin ------------------------------------------

/// **(G)** An object PUT, a multipart Create, a buffered PUT and both `wyrd put` compositions are
/// held after their reads and before their commits; `photos` is deleted and created again, and
/// the new record is overwritten with the deleted record's exact bytes (two creations in one
/// millisecond, or across a backward step of the clock). Resumed, none lands: the PUT is
/// `409 OperationAborted`, the Create `409 OperationAborted` or `404 NoSuchBucket`, the direct
/// calls an error or a commit that did not land, and nothing is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn g_a_re_created_bucket_never_revives_an_old_writers_pin() {
    let served = serve_with_bucket().await;
    let writers = [
        Writer::Put,
        Writer::Create,
        Writer::Buffered,
        Writer::ClusterPut,
        Writer::LocalPut,
    ];
    let mut held = Vec::new();
    for writer in writers {
        let mut gate = served.store.hold(When::Before, writer.pick());
        let prepared = Prepared {
            writer,
            upload: None,
        };
        let mut task = spawn_writer(&served, &prepared);
        gate.reached(&mut task, &format!("{writer:?}")).await;
        held.push((writer, gate, task));
    }

    let deleted = served.store.read(RECORD).await.expect("the record");
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos under the held writers");
    served.create_bucket(BUCKET).await;
    let created = served.store.read(RECORD).await.expect("the new record");
    served
        .store
        .plant(
            WriteBatch::new()
                .require(RECORD.as_bytes().to_vec(), created)
                .put(RECORD.as_bytes().to_vec(), deleted),
            "overwrite the new record with the deleted one's bytes",
        )
        .await;
    let before = served.store.snapshot(&[]).await;

    for (writer, gate, task) in held {
        gate.release();
        let context = format!("{writer:?}, pinned to the deleted photos, resumed");
        let answer = joined(task, &context).await;
        match (writer, &answer) {
            (Writer::Put, Answer::Http(reply)) => {
                reply.expect(409, Some("OperationAborted"), &context)
            }
            (Writer::Create, Answer::Http(reply)) => assert!(
                matches!(
                    (reply.status, reply.element("Code").as_deref()),
                    (409, Some("OperationAborted")) | (404, Some("NoSuchBucket"))
                ),
                "{context}: {reply:?}"
            ),
            _ => answer.expect_not_landed(&context),
        }
        assert_eq!(
            served.store.snapshot(&[]).await,
            before,
            "{context}: publishes nothing"
        );
    }
}

/// **(G)** A DeleteObject whose first attempt read `photos` and lost its commit never removes an
/// object of `photos` created again: the first attempt is held; the object is deleted by another
/// DELETE, `photos` deleted and created again, a replacement object put under the same key, and
/// the new record overwritten with the deleted one's bytes. Resumed, the DELETE answers
/// `404 NoSuchBucket` and the replacement survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn g_a_delete_object_pinned_to_the_deleted_bucket_never_removes_from_the_new_one() {
    let served = serve_with_bucket().await;
    let prepared = prepare(&served, Writer::DeleteObject).await;
    let mut gate = served.store.hold(When::Before, Writer::DeleteObject.pick());
    let mut task = spawn_writer(&served, &prepared);
    gate.reached(&mut task, "the first DeleteObject").await;

    let path = Writer::DeleteObject.path();
    served.send("DELETE", &path, "", b"").await.expect(
        204,
        None,
        "another DeleteObject of the same key",
    );
    let deleted = served.store.read(RECORD).await.expect("the record");
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "DELETE /photos");
    served.create_bucket(BUCKET).await;
    let replacement: &[u8] = b"the replacement object in the new photos";
    served
        .put(&path, replacement)
        .await
        .expect(200, None, "PUT the replacement");
    let created = served.store.read(RECORD).await.expect("the new record");
    served
        .store
        .plant(
            WriteBatch::new()
                .require(RECORD.as_bytes().to_vec(), created)
                .put(RECORD.as_bytes().to_vec(), deleted),
            "overwrite the new record with the deleted one's bytes",
        )
        .await;
    let before = served.store.snapshot(&[]).await;

    gate.release();
    let context = "the first DeleteObject, resumed";
    match joined(task, context).await {
        Answer::Http(reply) => reply.expect(404, Some("NoSuchBucket"), context),
        Answer::Direct(_) => unreachable!("DeleteObject is an S3 request"),
    }
    assert_eq!(
        served.store.snapshot(&[]).await,
        before,
        "{context}: removes nothing"
    );
    let read = served.send("GET", &path, "", b"").await;
    read.expect(200, None, "GET the replacement");
    assert_eq!(read.body, replacement, "the replacement survives");
}

/// **(G) A re-created bucket never takes an old delete's fence.** A delete makes its reads of
/// `photos` and its take is held before it reaches the store. Meanwhile another DELETE removes the
/// empty `photos`, `photos` is created again, and the new record is overwritten with the deleted
/// one's bytes. The held take, released, must lose: it requires the creation it read, and the new
/// bucket is another. So the delete answers `409 OperationAborted` and the new `photos` holds no
/// fence and takes a PUT. A take that required the record's bytes alone would fence the new
/// bucket, then lose its removal to the same creation check and leave that fence refusing every
/// write until it expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g_a_delete_pinned_to_the_deleted_bucket_never_fences_the_new_one() {
    let served = serve_with_bucket().await;
    let mut gate = served.store.hold(When::Before, puts(FENCE));
    let mut pinned = served.spawn_delete();
    gate.reached(&mut pinned, "the DELETE /photos pinned to the first photos")
        .await;

    let deleted = served.store.read(RECORD).await.expect("the record");
    served
        .delete_bucket(BUCKET)
        .await
        .expect(204, None, "another DELETE /photos, empty");
    served.create_bucket(BUCKET).await;
    let created = served.store.read(RECORD).await.expect("the new record");
    served
        .store
        .plant(
            WriteBatch::new()
                .require(RECORD.as_bytes().to_vec(), created)
                .put(RECORD.as_bytes().to_vec(), deleted),
            "overwrite the new record with the deleted one's bytes",
        )
        .await;
    let before = served.store.snapshot(&[]).await;

    gate.release();
    joined(pinned, "the DELETE /photos pinned to the first photos")
        .await
        .expect(
            409,
            Some("OperationAborted"),
            "the delete pinned to the deleted photos, resumed",
        );
    assert_eq!(
        served.store.snapshot(&[]).await,
        before,
        "the delete pinned to the deleted photos wrote nothing in the new one"
    );
    served
        .assert_kept("the new photos, after the pinned delete")
        .await;
    served
        .put("/photos/k", BYTES)
        .await
        .expect(200, None, "PUT /photos/k in the new photos");
}
