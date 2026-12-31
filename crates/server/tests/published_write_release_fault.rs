//! A write that has taken effect answers success, whatever happens to the removal of its pending
//! entries (issue #1288).
//!
//! A write publishes its object in one commit and deletes its `pending:` entries in a second one.
//! Before #1288 an error of the second commit was the write's answer, so a client was told that a
//! PUT or a CopyObject had failed although the object was there, and could send it again over a
//! later write. The store here is redb in memory behind a wrapper that answers that second commit,
//! any commit that only deletes `pending:` keys, as [`Removal`] says. The legs:
//!
//! * **(a), (b)** a buffered PUT, a streaming PUT and a CopyObject through [`Gateway`], each of a
//!   new key and over an object, a copy of an object onto itself, and the two whole-write
//!   functions in core, all answer success with the facts of the object they published, and the
//!   object reads back whole. The same assertions run over a healthy store. The removal fails, or
//!   its outcome is unknown, both when the store did not apply it and when it did;
//! * **(c)** each such write logs one warning that names the object, how many entries the commit
//!   was to remove, and the error with its causes, and that says the entries *may* have been
//!   left;
//! * **(d)** the entries that are left stop neither a read, an overwrite nor a delete;
//! * **(e)** a **publishing** commit that fails, loses or is unknown is still the write's answer. An
//!   unknown one is so both when the store did not apply it and when it did, so there a write whose
//!   object exists answers an error: success is owed only once the commit has answered `Committed`.
//!
//! The CopyObject legs go through the S3 front door, with a stock SDK: the copy is composed there.

#![forbid(unsafe_code)]

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::ThreadId;
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{Credentials as SdkCredentials, Region, StalledStreamProtectionConfig};
use aws_sdk_s3::types::MetadataDirective;
use aws_sdk_s3::Client;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::EcScheme;
use wyrd_core::placement::Topology;
use wyrd_core::{read, write};
use wyrd_gateway_core::{
    ContainerCreateAnswer, ContainerGateway, ContentHash, GatewayError, ObjectGateway, ObjectMeta,
};
use wyrd_gateway_s3::sigv4::Credentials;
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{
    BoxError, CommitOutcome, CommitUnknownResult, MetadataStore, Result, ScanPage, WriteBatch,
};

const ROOT: u64 = 0;
/// The bucket every object of the gateway legs is in.
const BUCKET: &str = "bucket";
const CHUNK: usize = 8;
const CONTENT_TYPE: &str = "text/plain";
/// What the wrapper answers for a commit it fails, and the detail of one it leaves unknown.
const FAULT: &str = "simulated store fault";
/// The causes under the error of a commit it fails, the direct one first. The error's own text
/// names neither.
const CAUSES: [&str; 2] = ["simulated transport fault", "simulated connection reset"];
/// Upper bound on one test: a gateway that never answers fails it instead of hanging it.
const DEADLINE: Duration = Duration::from_secs(120);

// ---- the store ----------------------------------------------------------------------------------

/// How the store answers a commit that only deletes `pending:` keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Removal {
    Healthy,
    /// Not applied, and answered with an ordinary error.
    Fails,
    /// Not applied, and answered [`CommitUnknownResult`].
    Unknown,
    /// Applied, and answered [`CommitUnknownResult`].
    UnknownButApplied,
}

const REMOVALS: [Removal; 4] = [
    Removal::Healthy,
    Removal::Fails,
    Removal::Unknown,
    Removal::UnknownButApplied,
];

/// How the store answers a commit that writes an object's record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Publishing {
    Healthy,
    Fails,
    /// Answered `Conflict`, as when a racing writer has moved a precondition.
    Loses,
    /// Not applied, and answered [`CommitUnknownResult`].
    Unknown,
    /// Applied, and answered [`CommitUnknownResult`].
    UnknownButApplied,
}

/// Every answer of the publishing commit but `Committed`.
const UNCONFIRMED: [Publishing; 4] = [
    Publishing::Fails,
    Publishing::Loses,
    Publishing::Unknown,
    Publishing::UnknownButApplied,
];

/// The metadata store under test: redb in memory, with the two commits of a write answered as told.
#[derive(Clone)]
struct Store {
    inner: Arc<RedbMetadataStore>,
    script: Arc<Mutex<Script>>,
}

struct Script {
    removal: Removal,
    publishing: Publishing,
    /// How many entries each commit that only deletes `pending:` keys was to remove, in order.
    removals: Vec<usize>,
}

/// An error that says why only in its `source()` chain, as a store's transport error does.
#[derive(Debug)]
struct Fault(&'static str, Option<Box<Fault>>);

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Fault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.1.as_deref().map(|cause| cause as _)
    }
}

fn fault() -> BoxError {
    let [direct, root] = CAUSES;
    let cause = Fault(direct, Some(Box::new(Fault(root, None))));
    Box::new(Fault(FAULT, Some(Box::new(cause))))
}

fn unknown() -> BoxError {
    Box::new(CommitUnknownResult {
        backend: "test",
        code: None,
        detail: FAULT.to_owned(),
        may_still_commit: false,
    })
}

impl Store {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            script: Arc::new(Mutex::new(Script {
                removal: Removal::Healthy,
                publishing: Publishing::Healthy,
                removals: Vec::new(),
            })),
        }
    }

    fn script(&self) -> MutexGuard<'_, Script> {
        self.script.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_removal(&self, removal: Removal) {
        self.script().removal = removal;
    }

    fn set_publishing(&self, publishing: Publishing) {
        self.script().publishing = publishing;
    }

    /// How many `pending:` entries the store holds.
    async fn entries(&self) -> usize {
        self.inner.scan(b"pending:").await.expect("scan").len()
    }
}

/// A commit that does nothing but remove pending entries. One that carries nothing at all counts:
/// it is the removal of no entries, so an empty object's.
fn only_removes_entries(batch: &WriteBatch) -> bool {
    batch.preconditions.is_empty()
        && batch.puts.is_empty()
        && batch.deletes.iter().all(|key| key.starts_with(b"pending:"))
}

fn publishes(batch: &WriteBatch) -> bool {
    batch.puts.iter().any(|(key, _)| key.starts_with(b"inode:"))
}

#[async_trait]
impl MetadataStore for Store {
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
        if only_removes_entries(&batch) {
            let removal = {
                let mut script = self.script();
                script.removals.push(batch.deletes.len());
                script.removal
            };
            return match removal {
                Removal::Healthy => self.inner.commit(batch).await,
                Removal::Fails => Err(fault()),
                Removal::Unknown => Err(unknown()),
                Removal::UnknownButApplied => {
                    let applied = self.inner.commit(batch).await?;
                    assert_eq!(applied, CommitOutcome::Committed);
                    Err(unknown())
                }
            };
        }
        if publishes(&batch) {
            let publishing = self.script().publishing;
            match publishing {
                Publishing::Healthy => {}
                Publishing::Fails => return Err(fault()),
                Publishing::Loses => return Ok(CommitOutcome::Conflict),
                Publishing::Unknown => return Err(unknown()),
                Publishing::UnknownButApplied => {
                    let applied = self.inner.commit(batch).await?;
                    assert_eq!(applied, CommitOutcome::Committed);
                    return Err(unknown());
                }
            }
        }
        self.inner.commit(batch).await
    }
}

// ---- the log ------------------------------------------------------------------------------------

/// One warning or error of this workspace's own code, as logged.
#[derive(Debug, Clone)]
struct Logged {
    thread: ThreadId,
    level: Level,
    /// `(name, value)`, the message under `message`.
    fields: Vec<(String, String)>,
}

impl Visit for Logged {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields
            .push((field.name().to_owned(), value.to_owned()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.fields
            .push((field.name().to_owned(), format!("{value:?}")));
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<Logged>>>);

impl<S: Subscriber> Layer<S> for Log {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let metadata = event.metadata();
        if *metadata.level() > Level::WARN || !metadata.target().starts_with("wyrd") {
            return;
        }
        let mut logged = Logged {
            thread: std::thread::current().id(),
            level: *metadata.level(),
            fields: Vec::new(),
        };
        event.record(&mut logged);
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(logged);
    }
}

/// The process's one log capture, installed as its global subscriber by the first call, which each
/// test makes before anything logs: `tracing` caches whether a callsite is on when it is first hit.
fn log() -> &'static Log {
    static LOG: OnceLock<Log> = OnceLock::new();
    LOG.get_or_init(|| {
        let log = Log::default();
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(log.clone()))
            .expect("this binary's only global subscriber");
        log
    })
}

impl Log {
    /// This thread's warnings and errors, taken out of the log. Each test runs on a thread of its
    /// own, and so does all it spawns, for its runtime has one thread.
    fn take(&self) -> Vec<Logged> {
        let here = std::thread::current().id();
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (mine, others) = all.drain(..).partition(|logged| logged.thread == here);
        *all = others;
        mine
    }
}

/// (c): `logged` is one warning that names `key`, the number of entries the removal was to remove,
/// and the error with its causes. It says that the entries may have been left; it does not say how
/// many were.
fn assert_one_warning(
    logged: &[Logged],
    removal: Removal,
    key: &str,
    entries: usize,
    context: &str,
) {
    let [warning] = logged else {
        panic!("{context}: one warning for the write, got {logged:#?}");
    };
    assert_eq!(warning.level, Level::WARN, "{context}: {warning:?}");
    let fields = &warning.fields;
    assert!(
        fields.iter().any(|(_, value)| value == key),
        "{context}: the warning names {key}: {warning:?}"
    );
    let attempted: Vec<_> = fields
        .iter()
        .filter(|(name, _)| name.contains("attempted"))
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(
        attempted,
        [entries.to_string()],
        "{context}: how many entries the commit was to remove: {warning:?}"
    );
    // An unknown outcome has its detail in its own text, and no cause under it.
    let causes: &[&str] = match removal {
        Removal::Fails => &CAUSES,
        _ => &[],
    };
    for says in [FAULT].iter().chain(causes) {
        assert!(
            fields.iter().any(|(_, value)| value.contains(says)),
            "{context}: the warning says {says:?}: {warning:?}"
        );
    }
    let said = fields.iter().find(|(name, _)| name == "message");
    let (_, message) = said.expect("a message");
    assert!(
        message.contains("may have been left behind") && !message.contains(char::is_numeric),
        "{context}: nobody knows whether an entry was left, nor how many: {message}"
    );
}

// ---- the gateway, and what every write through it must show -------------------------------------

struct World {
    gateway: Arc<Gateway<Store, FsChunkStore, MemCoordination>>,
    store: Store,
    /// A stock S3 client of the same gateway, without retries.
    s3: Client,
    /// The S3 front door `s3` talks to.
    server: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for World {
    /// Stop the front door on every way out of a test, a failed assertion included, before the
    /// directory it serves from is removed.
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// What a write answered: the ETag, unquoted, and the publication time. `None` where that write
/// answers none.
#[derive(Debug, Default)]
struct Answer {
    etag: Option<String>,
    modified: Option<u64>,
}

fn path(key: &str) -> String {
    format!("{BUCKET}/{key}")
}

fn etag_of(body: &[u8]) -> String {
    let digest = Sha256::digest(body);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `len` bytes that no other `seed` gives.
fn body(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_mul(31).wrapping_add(i as u8))
        .collect()
}

impl World {
    async fn start() -> Self {
        log();
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Store::new();
        let gateway = Arc::new(
            Gateway::new(
                store.clone(),
                FsChunkStore::open(dir.path()).expect("fs store"),
                MemCoordination::new(),
            )
            .with_chunk_size(CHUNK),
        );
        let created = gateway.create_container(BUCKET).await.expect("create");
        assert_eq!(created, ContainerCreateAnswer::Created);

        let (access, secret) = ("AKIAIOSFODNN7EXAMPLE", "a-secret-of-this-test");
        let config = S3Config::new(vec![Credentials {
            access_key_id: access.to_owned(),
            secret_access_key: secret.to_owned(),
        }]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let front_door = S3Gateway::new(Arc::clone(&gateway), config);
        let s3 = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .endpoint_url(format!("http://{addr}"))
            .credentials_provider(SdkCredentials::new(access, secret, None, None, "static"))
            .http_client(aws_smithy_http_client::Builder::new().build_http())
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
            .build();
        log().take();
        Self {
            gateway,
            store,
            s3: Client::from_conf(s3),
            server: tokio::spawn(async move { front_door.serve(listener).await.expect("serve") }),
            _dir: dir,
        }
    }

    async fn buffered_put(&self, key: &str, body: &[u8]) -> Result<Answer> {
        self.gateway.put_object(&path(key), body).await?;
        Ok(Answer::default())
    }

    async fn streaming_put(&self, key: &str, body: &[u8]) -> Result<Answer> {
        // Split where no chunk ends, so the pieces the write stores are its own.
        let pieces: Vec<Result<Bytes>> = body
            .chunks(CHUNK - 3)
            .map(|piece| Ok(Bytes::copy_from_slice(piece)))
            .collect();
        let published = self
            .gateway
            .publish_object_streaming(
                &path(key),
                futures_util::stream::iter(pieces),
                body.len() as u64,
                ContentHash::Expected(etag_of(body)),
                Some(CONTENT_TYPE.to_owned()),
            )
            .await?;
        Ok(Answer {
            etag: Some(published.etag),
            modified: published.modified,
        })
    }

    /// CopyObject of `from` to `to`. Onto itself, as S3 requires, with its metadata replaced.
    /// The answer's facts are checked against a HEAD of `to` here, where both are the wire's.
    async fn copy(&self, from: &str, to: &str) -> std::result::Result<Answer, u16> {
        let mut copy = self
            .s3
            .copy_object()
            .bucket(BUCKET)
            .key(to)
            .copy_source(path(from));
        if from == to {
            copy = copy
                .metadata_directive(MetadataDirective::Replace)
                .content_type(CONTENT_TYPE);
        }
        let copied = match copy.send().await {
            Ok(copied) => copied,
            Err(refused) => {
                let answer = refused.raw_response().expect("the gateway answered");
                return Err(answer.status().as_u16());
            }
        };
        let result = copied.copy_object_result().expect("a CopyObjectResult");
        let head = self.s3.head_object().bucket(BUCKET).key(to).send().await;
        let head = head.expect("HEAD of the copy");
        assert!(result.e_tag().is_some() && result.last_modified().is_some());
        assert_eq!(result.e_tag(), head.e_tag(), "{from} to {to}");
        assert_eq!(
            result.last_modified().map(|time| time.secs()),
            head.last_modified().map(|time| time.secs()),
            "{from} to {to}"
        );
        Ok(Answer {
            etag: result.e_tag().map(|tag| tag.trim_matches('"').to_owned()),
            modified: None,
        })
    }

    async fn read(&self, key: &str) -> Option<Vec<u8>> {
        self.gateway.get_object(&path(key)).await.expect("GET")
    }

    async fn head(&self, key: &str) -> Option<ObjectMeta> {
        self.gateway.head_object(&path(key)).await.expect("HEAD")
    }

    /// Run `write`, which stores `body` under `key`, with the removal of its entries answered as
    /// `removal` says, and hold it to (a), (b) and (c).
    async fn assert_publishes<E: std::fmt::Debug>(
        &self,
        what: &str,
        removal: Removal,
        key: &str,
        body: &[u8],
        write: impl Future<Output = std::result::Result<Answer, E>>,
    ) {
        let context = format!("{what} of {key}, {removal:?}");
        let entries = body.len().div_ceil(CHUNK);
        let left_before = self.store.entries().await;
        self.store.script().removals.clear();
        self.store.set_removal(removal);
        let answered = write.await;
        self.store.set_removal(Removal::Healthy);
        let logged = log().take();

        // What the store holds first: whatever the write answered, its publishing commit has
        // answered `Committed`.
        let head = self.head(key).await.expect("the object is there");
        assert_eq!(head.size, body.len() as u64, "{context}");
        assert_eq!(head.etag, Some(etag_of(body)), "{context}");
        assert!(
            self.read(key).await.as_deref() == Some(body),
            "{context}: the object reads back whole"
        );

        let answer = answered.unwrap_or_else(|error| {
            panic!("{context}: the object is published, and the write answered {error:?}")
        });
        if let Some(etag) = answer.etag {
            assert_eq!(etag, etag_of(body), "{context}");
        }
        if let Some(modified) = answer.modified {
            assert_eq!(Some(modified), head.modified, "{context}");
        }

        let left = self.store.entries().await - left_before;
        match removal {
            Removal::Healthy | Removal::UnknownButApplied => assert_eq!(left, 0, "{context}"),
            Removal::Fails | Removal::Unknown => assert_eq!(left, entries, "{context}"),
        }
        if entries > 0 {
            let removals = self.store.script().removals.clone();
            assert_eq!(
                removals,
                [entries],
                "{context}: one commit removes the entries"
            );
        }
        if removal == Removal::Healthy || entries == 0 {
            assert!(logged.is_empty(), "{context}: {logged:#?}");
        } else {
            assert_one_warning(&logged, removal, &path(key), entries, &context);
        }
    }
}

async fn within<T>(test: impl Future<Output = T>) -> T {
    let done = tokio::time::timeout(DEADLINE, test).await;
    done.expect("the test ends in time")
}

// ---- (a), (b), (c) ------------------------------------------------------------------------------

#[tokio::test]
async fn abc_a_published_put_answers_success_whatever_its_removal_answers() {
    within(async {
        let world = World::start().await;
        for (seed, removal) in (1..).zip(REMOVALS) {
            let (first, second) = (body(seed, 3 * CHUNK), body(seed + 100, 4 * CHUNK + 1));

            let key = format!("buffered-{seed}");
            for (what, body) in [("buffered PUT", &first), ("buffered overwrite", &second)] {
                let write = world.buffered_put(&key, body);
                world
                    .assert_publishes(what, removal, &key, body, write)
                    .await;
            }

            let key = format!("streaming-{seed}");
            for (what, body) in [("streaming PUT", &first), ("streaming overwrite", &second)] {
                let write = world.streaming_put(&key, body);
                world
                    .assert_publishes(what, removal, &key, body, write)
                    .await;
                let head = world.head(&key).await.expect("the object is there");
                assert_eq!(head.content_type.as_deref(), Some(CONTENT_TYPE));
            }
        }
    })
    .await;
}

#[tokio::test]
async fn abc_a_published_copy_answers_success_whatever_its_removal_answers() {
    within(async {
        let world = World::start().await;
        for (seed, removal) in (1..).zip(REMOVALS) {
            let (from, to) = (format!("from-{seed}"), format!("to-{seed}"));
            let (first, second) = (body(seed, 2 * CHUNK), body(seed + 100, 5 * CHUNK - 1));

            world.streaming_put(&from, &first).await.expect("PUT");
            let copy = world.copy(&from, &to);
            world
                .assert_publishes("copy", removal, &to, &first, copy)
                .await;

            world.streaming_put(&from, &second).await.expect("PUT");
            let copy = world.copy(&from, &to);
            world
                .assert_publishes("copy over an object", removal, &to, &second, copy)
                .await;

            let copy = world.copy(&to, &to);
            world
                .assert_publishes("copy onto itself", removal, &to, &second, copy)
                .await;
            assert!(world.read(&from).await == Some(second), "the source stays");
        }
    })
    .await;
}

/// An empty object leases no chunk, so there is no entry its write could leave behind, and nothing
/// to warn of.
#[tokio::test]
async fn abc_an_empty_object_leaves_nothing_to_report() {
    within(async {
        let world = World::start().await;
        for removal in REMOVALS {
            let write = world.buffered_put("empty", b"");
            world
                .assert_publishes("buffered PUT", removal, "empty", b"", write)
                .await;
            let write = world.streaming_put("empty", b"");
            world
                .assert_publishes("streaming PUT", removal, "empty", b"", write)
                .await;
        }
    })
    .await;
}

// ---- the two whole-write functions behind `wyrd put` --------------------------------------------

/// Core's whole-write functions.
#[derive(Debug, Clone, Copy)]
enum Whole {
    Plain,
    Placed,
}

impl Whole {
    /// Write `body` as the new object `name`, under the inode id and the chunk ids `inode` gives.
    async fn write(
        self,
        meta: &Store,
        chunks: &FsChunkStore,
        name: &str,
        inode: u64,
        body: &[u8],
    ) -> Result<CommitOutcome> {
        const NOW: u64 = 1_000;
        const TTL: u64 = 60_000;
        let scheme = EcScheme::None;
        let mut next = u128::from(inode) << 64;
        let ids = move || {
            next += 1;
            next
        };
        match self {
            Self::Plain => {
                write::write_new_object(
                    meta,
                    chunks,
                    ROOT,
                    name,
                    inode,
                    body,
                    CHUNK,
                    scheme,
                    || NOW,
                    TTL,
                    ids,
                )
                .await
            }
            Self::Placed => {
                let mut topology = Topology::default();
                topology.register(0, "A");
                write::write_new_object_placed(
                    meta,
                    chunks,
                    ROOT,
                    name,
                    inode,
                    body,
                    CHUNK,
                    scheme,
                    &topology,
                    || NOW,
                    TTL,
                    ids,
                )
                .await
            }
        }
    }
}

#[tokio::test]
async fn abc_a_published_whole_write_answers_committed_whatever_its_removal_answers() {
    within(async {
        log();
        let dir = tempfile::tempdir().expect("temp dir");
        let chunks = FsChunkStore::open(dir.path()).expect("fs store");
        let body = body(9, 3 * CHUNK + 2);
        // Each run has a store of its own and shares the chunk store, so each takes an inode id,
        // which its chunk ids are made from, that no other has.
        let mut inode = 0;
        for whole in [Whole::Plain, Whole::Placed] {
            for removal in REMOVALS {
                inode += 1;
                let context = format!("{whole:?}, {removal:?}");
                let store = Store::new();
                store.set_removal(removal);
                log().take();
                let outcome = whole.write(&store, &chunks, "file", inode, &body).await;
                let logged = log().take();

                let read = read::read_path(&store, &chunks, ROOT, "file").await;
                assert!(read.expect("read").as_ref() == Some(&body), "{context}");
                let outcome = outcome.unwrap_or_else(|error| {
                    panic!("{context}: the object is published, and the write answered {error:?}")
                });
                assert_eq!(outcome, CommitOutcome::Committed, "{context}");
                assert_eq!(store.script().removals, [4], "{context}");
                let left = match removal {
                    Removal::Healthy | Removal::UnknownButApplied => 0,
                    Removal::Fails | Removal::Unknown => 4,
                };
                assert_eq!(store.entries().await, left, "{context}");
                if removal == Removal::Healthy {
                    assert!(logged.is_empty(), "{context}: {logged:#?}");
                } else {
                    assert_one_warning(&logged, removal, "file", 4, &context);
                }
            }
        }
    })
    .await;
}

// ---- (d) ----------------------------------------------------------------------------------------

#[tokio::test]
async fn d_the_entries_left_behind_stop_neither_a_read_an_overwrite_nor_a_delete() {
    within(async {
        let world = World::start().await;
        for removal in [Removal::Fails, Removal::Unknown] {
            let left_before = world.store.entries().await;
            let (first, second) = (body(20, 3 * CHUNK), body(21, 2 * CHUNK));
            world.store.set_removal(removal);
            let put = world.streaming_put("kept", &first).await;
            put.expect("the object is published");
            world.store.set_removal(Removal::Healthy);
            assert_eq!(world.store.entries().await, left_before + 3, "{removal:?}");

            assert!(world.read("kept").await == Some(first), "{removal:?}");
            let overwrite = world.streaming_put("kept", &second).await;
            overwrite.expect("an overwrite of the object");
            assert!(world.read("kept").await == Some(second), "{removal:?}");
            let deleted = world.gateway.delete_object(&path("kept")).await;
            assert!(
                deleted.expect("a delete of the object"),
                "{removal:?}: it was there"
            );
            assert_eq!(world.read("kept").await, None, "{removal:?}");
            // The entries are the first write's, and none of the three touched them.
            assert_eq!(world.store.entries().await, left_before + 3, "{removal:?}");
        }
    })
    .await;
}

// ---- (e) ----------------------------------------------------------------------------------------

/// Whether `error` is what the store answered the publishing commit with or, for a lost one, the
/// gateway's conflict.
fn is_the_answer_of(publishing: Publishing, error: &BoxError) -> bool {
    match publishing {
        Publishing::Healthy => false,
        Publishing::Fails => error.to_string() == FAULT,
        Publishing::Loses => matches!(
            error.downcast_ref::<GatewayError>(),
            Some(GatewayError::Conflict)
        ),
        Publishing::Unknown | Publishing::UnknownButApplied => {
            error.downcast_ref::<CommitUnknownResult>().is_some()
        }
    }
}

/// Whether any of `logged` is the warning of (c), which is for a published write alone.
fn warns_of_a_removal(logged: &[Logged]) -> bool {
    let mut fields = logged.iter().flat_map(|event| &event.fields);
    fields.any(|(name, _)| name.contains("attempted"))
}

/// A write through the gateway.
#[derive(Debug, Clone, Copy)]
enum Through {
    BufferedPut,
    StreamingPut,
    Copy,
}

#[tokio::test]
async fn e_a_publishing_commit_that_does_not_answer_committed_is_still_the_answer() {
    within(async {
        let world = World::start().await;
        let (old, new) = (body(30, 3 * CHUNK), body(31, 2 * CHUNK));
        world.streaming_put("source", &new).await.expect("PUT");
        for publishing in UNCONFIRMED {
            for through in [Through::BufferedPut, Through::StreamingPut, Through::Copy] {
                for before in [None, Some(&old)] {
                    let what = if before.is_some() { "overwrite" } else { "new" };
                    let key = format!("{through:?}-{publishing:?}-{what}");
                    let context = key.as_str();
                    if let Some(old) = before {
                        world.streaming_put(&key, old).await.expect("PUT");
                    }
                    let entries_before = world.store.entries().await;
                    world.store.script().removals.clear();
                    log().take();

                    let refuses = |put: Result<Answer>| {
                        let error = put.expect_err(context);
                        assert!(is_the_answer_of(publishing, &error), "{context}: {error:?}");
                    };
                    world.store.set_publishing(publishing);
                    match through {
                        Through::BufferedPut => refuses(world.buffered_put(&key, &new).await),
                        Through::StreamingPut => refuses(world.streaming_put(&key, &new).await),
                        Through::Copy => {
                            // Over the wire, a refusal is its status.
                            let conflict = publishing == Publishing::Loses;
                            let status = world.copy("source", &key).await.expect_err(context);
                            assert_eq!(status, if conflict { 409 } else { 500 }, "{context}");
                        }
                    }
                    world.store.set_publishing(Publishing::Healthy);

                    let stored = match publishing {
                        Publishing::UnknownButApplied => Some(&new),
                        _ => before,
                    };
                    assert!(world.read(&key).await.as_ref() == stored, "{context}");
                    // It removes no entry, its own two included, and so has no removal to report.
                    assert!(world.store.script().removals.is_empty(), "{context}");
                    assert_eq!(world.store.entries().await, entries_before + 2, "{context}");
                    assert!(!warns_of_a_removal(&log().take()), "{context}");
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn e_a_whole_write_whose_publishing_commit_does_not_answer_committed_answers_that() {
    within(async {
        log();
        let dir = tempfile::tempdir().expect("temp dir");
        let chunks = FsChunkStore::open(dir.path()).expect("fs store");
        let body = body(40, 2 * CHUNK - 1);
        let mut inode = 0;
        for whole in [Whole::Plain, Whole::Placed] {
            for publishing in UNCONFIRMED {
                inode += 1;
                let context = format!("{whole:?}, {publishing:?}");
                let store = Store::new();
                store.set_publishing(publishing);
                log().take();
                match whole.write(&store, &chunks, "file", inode, &body).await {
                    Ok(outcome) => {
                        assert_eq!(publishing, Publishing::Loses, "{context}");
                        assert_eq!(outcome, CommitOutcome::Conflict, "{context}");
                    }
                    Err(error) => {
                        assert!(is_the_answer_of(publishing, &error), "{context}: {error:?}");
                    }
                }
                let read = read::read_path(&store, &chunks, ROOT, "file").await;
                let stored = (publishing == Publishing::UnknownButApplied).then_some(&body);
                assert!(read.expect("read").as_ref() == stored, "{context}");
                assert!(store.script().removals.is_empty(), "{context}");
                assert_eq!(store.entries().await, 2, "{context}: left for the sweep");
                assert!(!warns_of_a_removal(&log().take()), "{context}");
            }
        }
    })
    .await;
}
