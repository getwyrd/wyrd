//! **ListMultipartUploads** (issue #1193, the second child of #669): `GET /{bucket}?uploads` lists
//! exactly the sessions proposal 0016's verb × state table lists (`Open` and `Completing`,
//! `0016:979`) for the bucket it names and under the `prefix` it gives, and every page a client
//! receives either lets it resume without loss or repetition or is refused. The listing writes
//! nothing.
//!
//! Every gateway here is served in-process by the production entry point
//! `wyrd_server::cli::serve_s3`, over a real `Gateway` on a redb store in memory
//! (`RedbMetadataStore::in_memory`) and chunks on a temp dir, and every start goes through one
//! helper, [`serve`]. The test keeps a handle on the store ([`Shared`]), which forwards every call,
//! counts commits and answers every scan in descending key order, an order the trait allows. The
//! router, the SigV4 verifier, the reaper gate, the listing's paging and the composition root's
//! adapter all run as in production. Sessions are opened with #668's CreateMultipartUpload and
//! moved to `Aborting` with its AbortMultipartUpload; `Completing` and `Completed`, which no
//! served verb reaches yet, are planted as canonical session-record bytes.
//! Every answer is checked as an exact status and an exact S3 error code, every listing answer as
//! XML 1.0 text, and a listed upload's `<Initiated>` against its session's stored creation time,
//! which must be a wall-clock reading and is shown as stored, a time ahead of the gateway's own
//! clock included. The test keeps a handle on the served gateway too ([`Served`]), to read the
//! error behind a `500`, which the front door keeps from the client.
//!
//! * **(A) Which sessions**: [`the_listing_shows_open_and_completing_sessions_of_its_bucket_only`],
//!   [`a_session_record_the_listing_cannot_read_fails_it`],
//!   [`an_upload_stamped_by_another_clock_is_never_listed_with_a_made_up_time`],
//!   [`an_upload_stamped_ahead_of_the_clock_shows_its_stored_time_in_every_listing`].
//! * **(B) Computed pagination**: [`the_listing_is_paged_and_resumes_without_loss`],
//!   [`a_prefix_selects_before_the_page_is_cut`],
//!   [`a_page_echoes_the_markers_prefix_and_page_size_it_answers`],
//!   [`an_upload_on_the_empty_key_fails_the_listing_and_never_repeats_a_page`].
//! * **(C) Keys XML cannot carry**: [`a_key_xml_cannot_carry_is_listed_only_percent_encoded`].
//! * **(D) Unsupported and absent**: [`a_delimiter_and_an_absent_bucket_are_refused`].
//! * **(E) Behind the gate**: [`the_listing_serves_only_once_the_reaper_is_declared`].
//!
//! On a base without #1193 (with #668) every test fails by assertion, never by a build error:
//! this file uses only API that base has, and it answers every `?uploads` request `501
//! NotImplemented`.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::multipart::abort::{operator_abort, OperatorAbortOutcome};
use wyrd_core::multipart::{
    decode_session_record, mpu_key, SessionRecord, UploadId, WALL_CLOCK_SOURCE,
};
use wyrd_gateway_core::{MultipartCreateAnswer, MultipartGateway};
use wyrd_gateway_s3::sigv4::{format_amz_date, sign, Credentials};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The variable a deployment declares its multipart reaper with.
const REAPER_DECLARATION: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// The bucket every test lists, and the second bucket (A) opens sessions in too.
const BUCKET: &str = "b";
const OTHER_BUCKET: &str = "b2";

/// The name of a clock that is not the deployment wall clock, as core's own tests spell one: a
/// session stamped under it holds a logical time, not a date.
const FOREIGN_CLOCK: &str = "logical";

/// The last millisecond an ISO-8601 timestamp of a four-digit year can name,
/// 9999-12-31T23:59:59.999Z. A creation time past it has no `<Initiated>` to be shown as.
const LAST_ISO8601_MILLIS: u64 = 253_402_300_799_999;

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

type Backend = Gateway<Shared, FsChunkStore, MemCoordination>;

// ---- the store the test keeps a handle on ---------------------------------------------------

/// The gateway's redb store, shared with the test: every call is forwarded, and commits are
/// counted, so a listing that wrote would show. A `scan` answers in **descending** key order:
/// the trait leaves scan order to the store (`MetadataStore::scan`), and redb's ascending order
/// is the one a listing that sorted nothing would get right by chance.
#[derive(Clone)]
struct Shared {
    inner: Arc<RedbMetadataStore>,
    commits: Arc<AtomicUsize>,
}

#[async_trait]
impl MetadataStore for Shared {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let mut pairs = self.inner.scan(prefix).await?;
        pairs.sort_by(|(a, _), (b, _)| b.cmp(a));
        Ok(pairs)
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
        self.commits.fetch_add(1, Ordering::SeqCst);
        self.inner.commit(batch).await
    }
}

impl Shared {
    fn new() -> Self {
        Self {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            commits: Arc::default(),
        }
    }

    /// How many commits the store has been sent.
    fn commits(&self) -> usize {
        self.commits.load(Ordering::SeqCst)
    }

    /// Commit `batch` straight to the redb store, which must take it.
    async fn plant(&self, batch: WriteBatch, what: &str) {
        let outcome = self.inner.commit(batch).await.expect(what);
        assert_eq!(outcome, CommitOutcome::Committed, "{what}");
    }

    async fn seed_bucket(&self, name: &str) {
        let key = format!("bucket:{name}").into_bytes();
        let value = format!("{{\"name\":\"{name}\",\"created_millis\":0}}").into_bytes();
        self.plant(WriteBatch::new().put(key, value), "commit bucket marker")
            .await;
    }

    /// Upload `upload_id`'s session record as stored.
    async fn session(&self, upload_id: &str) -> Bytes {
        self.inner
            .get(&session_key(upload_id))
            .await
            .expect("read the session")
            .unwrap_or_else(|| panic!("upload {upload_id} has no session"))
    }

    /// Upload `upload_id`'s session record, decoded.
    async fn record(&self, upload_id: &str) -> SessionRecord {
        decode_session_record(&self.session(upload_id).await).expect("a canonical session record")
    }

    /// Replace upload `upload_id`'s session with the same session stamped created at `millis` by
    /// the clock `clock_source` names, as the canonical bytes core decodes.
    async fn restamp(&self, upload_id: &str, millis: u64, clock_source: &str) {
        let stored = self.session(upload_id).await;
        let record = self.record(upload_id).await;
        let text = std::str::from_utf8(&stored).expect("a session record is JSON text");
        let stamp = |at: u64, clock: &str| {
            let clock = serde_json::to_string(clock).expect("a clock name is a JSON string");
            format!("\"created_at_millis\":{at},\"clock_source\":{clock},")
        };
        let was = stamp(record.created_at_millis(), record.clock_source());
        assert_eq!(text.matches(&was).count(), 1, "one creation stamp: {text}");
        let planted = Bytes::from(text.replace(&was, &stamp(millis, clock_source)));
        let decoded = decode_session_record(&planted).expect("the restamped record is canonical");
        assert_eq!(
            (decoded.created_at_millis(), decoded.clock_source()),
            (millis, clock_source)
        );
        let batch = WriteBatch::new()
            .require(session_key(upload_id), stored)
            .put(session_key(upload_id), planted);
        self.plant(batch, &format!("restamp upload {upload_id}"))
            .await;
    }

    /// Replace upload `upload_id`'s session with the same session created at `millis` of the
    /// wall clock, the clock Create stamped it by.
    async fn backdate(&self, upload_id: &str, millis: u64) {
        self.restamp(upload_id, millis, WALL_CLOCK_SOURCE).await;
    }

    /// Replace upload `upload_id`'s session, `Open@0` as Create wrote it, with the same session at
    /// `epoch` with `attempts` in the state `state` spells, as the canonical bytes core decodes.
    async fn restate(
        &self,
        upload_id: &str,
        epoch: u64,
        attempts: u32,
        state: impl FnOnce(&SessionRecord) -> String,
    ) {
        let open = self.session(upload_id).await;
        let record = self.record(upload_id).await;
        let text = std::str::from_utf8(&open).expect("a session record is JSON text");
        let tail = "\"epoch\":0,\"attempts\":0,\"state\":{\"kind\":\"Open\"}}";
        let head = text
            .strip_suffix(tail)
            .unwrap_or_else(|| panic!("not the Open@0 record Create writes: {text}"));
        let planted = Bytes::from(format!(
            "{head}\"epoch\":{epoch},\"attempts\":{attempts},\"state\":{}}}",
            state(&record)
        ));
        let decoded = decode_session_record(&planted).expect("the planted record is canonical");
        assert_eq!(decoded.epoch(), epoch);
        let batch = WriteBatch::new()
            .require(session_key(upload_id), open)
            .put(session_key(upload_id), planted);
        self.plant(batch, &format!("plant upload {upload_id}"))
            .await;
    }
}

fn session_key(upload_id: &str) -> Vec<u8> {
    mpu_key(&UploadId::new(upload_id).expect("a well-formed upload id"))
}

/// The operator's abort of upload `upload_id` over `store`: the call `wyrd mpu abort --upload-id`
/// runs over a deployment's store (`crates/server/src/cli/mpu.rs`). It must fence the session,
/// which is then `Aborting`.
async fn operator_fences(store: &Shared, upload_id: &str) {
    let id = UploadId::new(upload_id).expect("a well-formed upload id");
    let outcome = operator_abort(store, &id)
        .await
        .unwrap_or_else(|failed| panic!("the operator's abort of upload {upload_id}: {failed}"));
    assert!(
        matches!(outcome, OperatorAbortOutcome::Fenced { .. }),
        "the operator's abort of upload {upload_id} fences it: {outcome:?}"
    );
}

/// The `Completing` state of a fence at `epoch`, publishing to the session's own target.
fn completing(record: &SessionRecord, epoch: u64) -> String {
    let name = serde_json::to_string(record.object()).expect("a name is a JSON string");
    format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":{},\"segments_written\":0,\
         \"publish_target\":{{\"parent\":{},\"name\":{name},\"epoch\":{epoch}}}}}",
        record.created_at_millis() + 1,
        record.parent()
    )
}

/// A `Completed` state, published as some generation of some inode.
fn completed(record: &SessionRecord) -> String {
    format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\"{}-1\",\
         \"completed_at_millis\":{},\"complete_fingerprint\":\"{}\"}}}}",
        "ab".repeat(32),
        record.created_at_millis() + 2,
        "cd".repeat(32)
    )
}

// ---- the served gateway -----------------------------------------------------------------------

/// Whether the deployment a gateway is served in declares the multipart reaper.
#[derive(Debug, Clone, Copy)]
enum Reaper {
    Declared,
    Undeclared,
}

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A gateway serving on loopback, and the test's handles on its store and on the gateway itself.
struct Served {
    addr: SocketAddr,
    store: Shared,
    /// The gateway `serve_s3` serves, the same one: what it answers the front door, an error's
    /// text included, can be read here.
    gateway: Arc<Backend>,
    /// The serving task, cancelled when this is dropped.
    server: JoinHandle<()>,
    /// The chunk store's directory, which must outlive the gateway over it.
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A fresh store with buckets `b` and `b2`, served as `reaper` says.
async fn start(reaper: Reaper) -> Served {
    let store = Shared::new();
    store.seed_bucket(BUCKET).await;
    store.seed_bucket(OTHER_BUCKET).await;
    serve(store, reaper).await
}

/// **The one way this file starts a gateway**: over `store`, served through `serve_s3` in a
/// deployment that declares the reaper or not, and answering by the time this returns.
///
/// `serve_s3` reads `WYRD_S3_MULTIPART_REAPER_DEPLOYED` once, first, before it serves anything
/// (`crates/server/src/cli/s3_role.rs`, `serve_s3`), and the tests of this file run at once. So
/// this holds a file-local lock from setting or removing the variable until the gateway has
/// answered a request, after that read: no start changes the variable while another start is
/// between its own setting and that read.
async fn serve(store: Shared, reaper: Reaper) -> Served {
    static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let starting = STARTING.lock().await;
    match reaper {
        Reaper::Declared => std::env::set_var(REAPER_DECLARATION, "true"),
        Reaper::Undeclared => std::env::remove_var(REAPER_DECLARATION),
    }
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway: Arc<Backend> = Arc::new(Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let served_gateway = Arc::clone(&gateway);
    let server = tokio::spawn(async move {
        serve_s3(
            served_gateway,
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
        _dir: dir,
    };
    // `serve_s3` reads the declaration before it serves, so once a request is answered the read
    // is done.
    let probe = send(addr, "GET", "/b/no-such-key", "").await;
    assert_eq!(probe.status, 404, "the probe GET: {}", probe.text());
    drop(starting);
    served
}

impl Served {
    /// `CreateMultipartUpload` of the object at `path`, which must succeed: its upload id.
    async fn create(&self, path: &str) -> String {
        let reply = send(self.addr, "POST", path, "uploads").await;
        reply.expect(200, None, &format!("CreateMultipartUpload {path}"));
        reply
            .element("UploadId")
            .unwrap_or_else(|| panic!("no <UploadId> in {}", reply.text()))
    }

    /// `CreateMultipartUpload` on the empty key of `bucket`, which must succeed: its upload id.
    /// It is asked of the gateway's own seam, the one `serve_s3` serves from, because no request
    /// on the front door names an empty key (`/{bucket}/` is the bucket's own path); the seam
    /// takes one, and writes the session a restore or a hand edit could leave as well, on the
    /// target `<bucket>/`.
    async fn create_on_empty_key(&self, bucket: &str) -> String {
        let upload_id = match self.gateway.create_multipart_upload(bucket, "", None).await {
            Ok(MultipartCreateAnswer::Created { upload_id }) => upload_id,
            other => panic!("CreateMultipartUpload on the empty key of {bucket}: {other:?}"),
        };
        assert_eq!(
            self.store.record(&upload_id).await.object(),
            format!("{bucket}/"),
            "upload {upload_id} is on the empty key of {bucket}"
        );
        upload_id
    }

    /// `ListMultipartUploads` of `bucket`, with the parameters `extra`. Whatever it answers is
    /// XML 1.0 text ([`Reply::expect_xml10`]).
    async fn uploads(&self, bucket: &str, extra: &str) -> Reply {
        let query = if extra.is_empty() {
            "uploads".to_string()
        } else {
            format!("uploads&{extra}")
        };
        let reply = send(self.addr, "GET", &format!("/{bucket}"), &query).await;
        reply.expect_xml10(&format!("GET /{bucket}?{query}"));
        reply
    }

    /// The whole listing of `bucket`, which must be one page, each upload shown created when its
    /// session was ([`Served::expect_initiated_as_created`]).
    async fn listed(&self, bucket: &str) -> Vec<(String, String)> {
        let reply = self.uploads(bucket, "").await;
        reply.expect(200, None, &format!("ListMultipartUploads of {bucket}"));
        assert_eq!(
            reply.element("IsTruncated").as_deref(),
            Some("false"),
            "the whole listing of {bucket} on one page: {}",
            reply.text()
        );
        self.expect_initiated_as_created(&reply).await;
        uploads_of(&reply)
    }

    /// Fail unless every `<Upload>` of `reply` shows as its `<Initiated>` the `created_at_millis`
    /// its session record holds, read back from the store by its upload id, cut to whole seconds
    /// in the ISO-8601 form S3 listings show ([`shown_created`]): never a time the listing made
    /// up, and never one it moved toward its own clock. A stored time that form cannot carry
    /// must show no `<Initiated>` at all. That stamp must be a wall-clock reading
    /// ([`WALL_CLOCK_SOURCE`]): a reading of any other clock is no date, so an upload stamped by
    /// one is never listed with it.
    async fn expect_initiated_as_created(&self, reply: &Reply) {
        for (upload_id, initiated) in initiated_of(reply) {
            let record = self.store.record(&upload_id).await;
            assert_eq!(
                record.clock_source(),
                WALL_CLOCK_SOURCE,
                "upload {upload_id} is listed with a time its clock does not give: {}",
                reply.text()
            );
            let created = record.created_at_millis();
            assert_eq!(
                initiated,
                shown_created(created),
                "upload {upload_id}, created at {created} ms: {}",
                reply.text()
            );
        }
    }
}

// ---- the wire -----------------------------------------------------------------------------------

/// One HTTP response: its status, its headers, and its de-framed body.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The value of the first header named `name`, if any.
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    }

    /// The text of the body's first `<name>` element, if any.
    fn element(&self, name: &str) -> Option<String> {
        element_in(&self.text(), name)
    }

    /// Fail unless this is `status` with S3 error code `code` (`None`: no error body).
    fn expect(&self, status: u16, code: Option<&str>, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, code),
            "{context}: {}",
            self.text()
        );
    }

    /// Fail unless this is the `<Message>` of an error that names `what`.
    fn expect_message_naming(&self, what: &str, context: &str) {
        let message = self
            .element("Message")
            .unwrap_or_else(|| panic!("{context}: no <Message> in {}", self.text()));
        assert!(
            message.contains(what),
            "{context}: the message names {what}: {message:?}"
        );
    }

    /// Fail unless the body is UTF-8 holding only characters XML 1.0 can carry: an answer that
    /// sent a key, a marker or a prefix raw where it must be percent-encoded or refused would be
    /// a document no XML parser reads.
    fn expect_xml10(&self, context: &str) {
        let text = std::str::from_utf8(&self.body)
            .unwrap_or_else(|e| panic!("{context}: the body is not UTF-8: {e}"));
        let carried = |c: char| {
            matches!(c, '\t' | '\n' | '\r') || (c >= ' ' && !matches!(c, '\u{FFFE}' | '\u{FFFF}'))
        };
        assert_eq!(
            text.chars().find(|c| !carried(*c)),
            None,
            "{context}: a character XML 1.0 cannot carry in {text:?}"
        );
    }

    /// The `IsTruncated` of a listing page, which must be `true` or `false`.
    fn is_truncated(&self) -> bool {
        match self.element("IsTruncated").as_deref() {
            Some("true") => true,
            Some("false") => false,
            other => panic!("IsTruncated {other:?}: {}", self.text()),
        }
    }
}

/// The text of the first `<name>` element of `text`, if any.
fn element_in(text: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let start = text.find(&open)? + open.len();
    let end = start + text[start..].find(&close)?;
    Some(text[start..end].to_string())
}

/// The text inside each `<Upload>` of a `ListMultipartUploadsResult`, in document order.
fn upload_entries(reply: &Reply) -> Vec<String> {
    let text = reply.text();
    text.split("<Upload>")
        .skip(1)
        .map(|entry| entry[..entry.find("</Upload>").expect("a closed <Upload>")].to_string())
        .collect()
}

/// The `<name>` of the `<Upload>` whose inner text is `entry`, which must have one.
fn upload_field(entry: &str, name: &str) -> String {
    element_in(entry, name).unwrap_or_else(|| panic!("an <Upload> with no <{name}>: {entry}"))
}

/// The `(Key, UploadId)` of each `<Upload>` of a `ListMultipartUploadsResult`, in document order;
/// every `<Upload>` must have both.
fn uploads_of(reply: &Reply) -> Vec<(String, String)> {
    upload_entries(reply)
        .iter()
        .map(|entry| (upload_field(entry, "Key"), upload_field(entry, "UploadId")))
        .collect()
}

/// The `UploadId` of each `<Upload>` of a `ListMultipartUploadsResult`, which must have one, with
/// its `<Initiated>`, `None` when it shows none, in document order.
fn initiated_of(reply: &Reply) -> Vec<(String, Option<String>)> {
    upload_entries(reply)
        .iter()
        .map(|entry| {
            (
                upload_field(entry, "UploadId"),
                element_in(entry, "Initiated"),
            )
        })
        .collect()
}

/// The `<Initiated>` a listing shows for an upload created at `millis` of the wall clock: that
/// time and no other, cut to whole seconds ([`iso8601_seconds`]); none for a time past year 9999,
/// which the format cannot carry ([`LAST_ISO8601_MILLIS`]).
fn shown_created(millis: u64) -> Option<String> {
    (millis <= LAST_ISO8601_MILLIS).then(|| iso8601_seconds(millis))
}

/// The test's own reading of the wall clock, in epoch milliseconds: what "ahead of now" is
/// measured against when a test plants a creation time in the future.
fn wall_millis_now() -> u64 {
    // wall-clock exempt (test crate): the gateway under test stamps sessions and signs nothing
    // by this reading; the test only checks that a time it plants is ahead of the real clock.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    let since_epoch = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("a clock after 1970");
    u64::try_from(since_epoch.as_millis()).expect("a time that fits epoch milliseconds")
}

/// `millis` since the Unix epoch, cut to whole seconds, in the ISO-8601 form S3 listings show
/// (`YYYY-MM-DDThh:mm:ss.000Z`): SigV4's `YYYYMMDDThhmmssZ` rendering of the same second, with
/// its separators put in.
fn iso8601_seconds(millis: u64) -> String {
    let basic = format_amz_date(SystemTime::UNIX_EPOCH + Duration::from_millis(millis));
    let at = |range: std::ops::Range<usize>| &basic[range];
    format!(
        "{}-{}-{}T{}:{}:{}.000Z",
        at(0..4),
        at(4..6),
        at(6..8),
        at(9..11),
        at(11..13),
        at(13..15)
    )
}

/// `(key, upload id)` pairs in the order the listing pages them: by key, then by upload id.
fn sorted(mut uploads: Vec<(String, String)>) -> Vec<(String, String)> {
    uploads.sort();
    uploads
}

/// Send one SigV4-signed request with an empty body, `path` and `query` on the wire exactly as
/// given and signed as given, and read the whole response.
async fn send(addr: SocketAddr, method: &str, path: &str, query: &str) -> Reply {
    let host = addr.to_string();
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let amz_date = format_amz_date(SystemTime::now());
    let signed = sign(
        method,
        path,
        query,
        &host,
        &amz_date,
        b"",
        &credentials(),
        REGION,
        "s3",
    );
    let target = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let request = format!(
        "{method} {target} HTTP/1.1\r\nhost: {host}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
         x-amz-content-sha256: {}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.content_sha256,
    );
    let exchange = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("write request");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read response");
        raw
    };
    let raw = tokio::time::timeout(HTTP_TIMEOUT, exchange)
        .await
        .unwrap_or_else(|_| panic!("{method} {target}: no response within {HTTP_TIMEOUT:?}"));
    parse_response(&raw).unwrap_or_else(|e| {
        panic!(
            "{method} {target}: {e}\nraw response: {}",
            String::from_utf8_lossy(&raw)
        )
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole: a `content-length`
/// equal to the bytes received, or a chunked body that ends exactly at its final CRLF. A `204`
/// has no body at all. The rules of `s3_multipart_sessions.rs`'s parser; a test crate has no
/// shared module to put it in.
fn parse_response(raw: &[u8]) -> std::result::Result<Reply, String> {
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
    let mut headers = Vec::new();
    let mut content_length = None;
    let mut chunked = false;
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
        }
        headers.push((name.to_string(), value.to_string()));
    }
    let rest = &raw[head_end + 4..];
    let body = if status == 204 {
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
    Ok(Reply {
        status,
        headers,
        body,
    })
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

/// Page through `bucket`'s listing with `params` (`max-uploads=<per_page>` among them, and no
/// marker), resuming each page from the previous page's `NextKeyMarker` / `NextUploadIdMarker`,
/// sent back as the client got them, until a page is not truncated. Every page must echo the
/// pair it resumed after as its `KeyMarker` / `UploadIdMarker` (empty on the first) and
/// `per_page` as its `MaxUploads`, show each upload created when its session was, hold between
/// one and `per_page` uploads, a truncated page exactly `per_page`, and a truncated page must
/// name its last upload as its resume point.
/// Every page's uploads, in order, and how many pages there were.
async fn page_through(
    served: &Served,
    bucket: &str,
    params: &str,
    per_page: usize,
) -> (Vec<(String, String)>, usize) {
    let mut listed = Vec::new();
    let mut marker: Option<(String, String)> = None;
    let mut pages = 0;
    loop {
        let extra = match &marker {
            None => params.to_string(),
            Some((key, id)) => format!("{params}&key-marker={key}&upload-id-marker={id}"),
        };
        let reply = served.uploads(bucket, &extra).await;
        reply.expect(200, None, &format!("ListMultipartUploads ({extra})"));
        served.expect_initiated_as_created(&reply).await;
        let (key_marker, id_marker) = marker.clone().unwrap_or_default();
        assert_eq!(
            [
                reply.element("KeyMarker"),
                reply.element("UploadIdMarker"),
                reply.element("MaxUploads"),
            ],
            [
                Some(key_marker),
                Some(id_marker),
                Some(per_page.to_string())
            ],
            "a page echoes the markers it resumed after and its page size: {}",
            reply.text()
        );
        pages += 1;
        let page = uploads_of(&reply);
        assert!(
            !page.is_empty() && page.len() <= per_page,
            "a page holds 1 to {per_page} uploads: {}",
            reply.text()
        );
        listed.extend(page.iter().cloned());
        assert!(
            pages <= 64,
            "more pages than any listing here needs: {listed:?}"
        );
        if !reply.is_truncated() {
            assert_eq!(
                (
                    reply.element("NextKeyMarker"),
                    reply.element("NextUploadIdMarker")
                ),
                (None, None),
                "a last page names no resume point: {}",
                reply.text()
            );
            return (listed, pages);
        }
        assert_eq!(
            page.len(),
            per_page,
            "a truncated page is full: {}",
            reply.text()
        );
        let next = (
            reply.element("NextKeyMarker").unwrap_or_else(|| {
                panic!("a truncated page with no NextKeyMarker: {}", reply.text())
            }),
            reply.element("NextUploadIdMarker").unwrap_or_else(|| {
                panic!(
                    "a truncated page with no NextUploadIdMarker: {}",
                    reply.text()
                )
            }),
        );
        assert_eq!(
            Some(&next),
            page.last(),
            "the next markers name the page's last upload: {}",
            reply.text()
        );
        marker = Some(next);
    }
}

// ---- (A) Which sessions -------------------------------------------------------------------------

/// **(A)** A listing names the `Open` and `Completing` sessions of the bucket it names, each by key
/// and upload id, and never a `Completed` or `Aborting` one. An upload aborted between two
/// listings is in the first and not the second. With sessions open in `b2` too, one of them on a
/// key `b` also has, each bucket's listing is exactly its own `(key, upload id)` set. Each upload
/// shows its session's creation time, as stored, cut to whole seconds; one created in 2001 shows
/// 2001's second. No listing sends a commit.
#[tokio::test]
async fn the_listing_shows_open_and_completing_sessions_of_its_bucket_only() {
    let served = start(Reaper::Declared).await;
    let open = served.create("/b/open").await;
    let completing_id = served.create("/b/completing").await;
    let completed_id = served.create("/b/completed").await;
    let aborted = served.create("/b/aborted").await;
    let b2_same_key = served.create("/b2/open").await;
    let b2_own = served.create("/b2/elsewhere").await;
    served
        .store
        .restate(&completing_id, 1, 1, |record| completing(record, 1))
        .await;
    served.store.restate(&completed_id, 1, 1, completed).await;
    // Backdate one upload to 2001-09-09T01:46:40.123Z: far from the listing's own clock, so a
    // listing that showed "now" cannot match, and 123 ms past a whole second, so the cut shows.
    served.store.backdate(&open, 1_000_000_000_123).await;

    let before = served.store.commits();
    let first = served.uploads(BUCKET, "").await;
    first.expect(200, None, "ListMultipartUploads of b");
    assert_eq!(
        uploads_of(&first),
        sorted(vec![
            ("aborted".to_string(), aborted.clone()),
            ("completing".to_string(), completing_id.clone()),
            ("open".to_string(), open.clone()),
        ]),
        "Open and Completing, by key, never Completed: {}",
        first.text()
    );
    assert!(!first.is_truncated());
    assert_eq!(first.element("Bucket").as_deref(), Some(BUCKET));
    // Each upload carries its session's creation time, as stored, cut to whole seconds.
    served.expect_initiated_as_created(&first).await;
    assert!(
        initiated_of(&first)
            .contains(&(open.clone(), Some("2001-09-09T01:46:40.000Z".to_string()))),
        "the backdated upload shows the second it was created in: {}",
        first.text()
    );
    assert_eq!(
        served.listed(OTHER_BUCKET).await,
        sorted(vec![
            ("elsewhere".to_string(), b2_own.clone()),
            ("open".to_string(), b2_same_key.clone()),
        ]),
        "b2's own uploads, the one on b's key `open` among them"
    );
    assert_eq!(served.store.commits(), before, "a listing writes nothing");

    let abort = send(
        served.addr,
        "DELETE",
        "/b/aborted",
        &format!("uploadId={aborted}"),
    )
    .await;
    abort.expect(204, None, "AbortMultipartUpload of /b/aborted");

    let before = served.store.commits();
    assert_eq!(
        served.listed(BUCKET).await,
        sorted(vec![
            ("completing".to_string(), completing_id),
            ("open".to_string(), open),
        ]),
        "the aborted upload, now Aborting, drops out"
    );
    assert_eq!(
        served.listed(OTHER_BUCKET).await,
        sorted(vec![
            ("elsewhere".to_string(), b2_own),
            ("open".to_string(), b2_same_key),
        ]),
        "b's abort leaves b2's listing as it was"
    );
    assert_eq!(served.store.commits(), before, "a listing writes nothing");
}

/// **(A)** The listing reads every session record whole, or fails. A record that does not decode,
/// garbage at a well-formed `mpu:` key or a canonical record at a key that names no upload id,
/// names no bucket the listing can trust, so it may be any bucket's: every bucket's listing is
/// `500 InternalError`, never a `200` that skips it. Once the record is removed, the listing
/// serves again. A session whose parent is not the root is no S3 bucket's, though its name starts
/// `b/`: `b`'s listing leaves it out and is otherwise whole. No listing sends a commit.
#[tokio::test]
async fn a_session_record_the_listing_cannot_read_fails_it() {
    let served = start(Reaper::Declared).await;
    let open = served.create("/b/open").await;
    let hidden = served.create("/b/hidden").await;
    let b2_open = served.create("/b2/open").await;
    let in_b = sorted(vec![
        ("hidden".to_string(), hidden.clone()),
        ("open".to_string(), open.clone()),
    ]);
    let in_b2 = vec![("open".to_string(), b2_open)];
    assert_eq!(served.listed(BUCKET).await, in_b, "b's two uploads");

    let before = served.store.commits();
    // An upload id no Create minted, spelled as every upload id is: 32 lowercase hex digits.
    let garbage_key = session_key(&"f".repeat(32));
    let unparsed_key = b"mpu:not-an-upload-id".to_vec();
    for (key, value, what) in [
        (
            garbage_key,
            Bytes::from_static(b"not a session record"),
            "garbage at a well-formed mpu: key",
        ),
        (
            unparsed_key,
            served.store.session(&open).await,
            "a canonical record at an mpu: key that names no upload id",
        ),
    ] {
        served
            .store
            .plant(
                WriteBatch::new()
                    .require_absent(key.clone())
                    .put(key.clone(), value),
                &format!("plant {what}"),
            )
            .await;
        for bucket in [BUCKET, OTHER_BUCKET] {
            served.uploads(bucket, "").await.expect(
                500,
                Some("InternalError"),
                &format!("ListMultipartUploads of {bucket} over {what}"),
            );
        }
        served
            .store
            .plant(WriteBatch::new().delete(key), &format!("remove {what}"))
            .await;
        assert_eq!(
            served.listed(BUCKET).await,
            in_b,
            "b's listing serves again once {what} is gone"
        );
    }
    assert_eq!(served.store.commits(), before, "a listing writes nothing");

    // Create's session for /b/hidden, moved under a parent other than the root: still named
    // `b/hidden`, still `Open`, and canonical.
    let record = served.store.session(&hidden).await;
    let text = std::str::from_utf8(&record).expect("a session record is JSON text");
    let moved = text
        .strip_prefix("{\"parent\":0,")
        .map(|rest| format!("{{\"parent\":42,{rest}"))
        .unwrap_or_else(|| panic!("not a session under the root: {text}"));
    let decoded = decode_session_record(moved.as_bytes()).expect("the moved record is canonical");
    assert_eq!((decoded.parent(), decoded.object()), (42, "b/hidden"));
    served
        .store
        .plant(
            WriteBatch::new()
                .require(session_key(&hidden), record)
                .put(session_key(&hidden), moved),
            "move upload hidden under parent 42",
        )
        .await;
    assert_eq!(
        served.listed(BUCKET).await,
        vec![("open".to_string(), open)],
        "a session under another parent is not b's"
    );
    assert_eq!(served.listed(OTHER_BUCKET).await, in_b2, "nor b2's");
}

/// **(A)** An upload's `<Initiated>` is a wall-clock time, or the upload is not listed with one. A
/// session the listing would name, `Open` or `Completing`, whose creation stamp is a reading of
/// another clock, here logical millisecond 1,000, which read as a date is one second into 1970,
/// fails its bucket's listing `500 InternalError`, whatever page or prefix the request asks for:
/// never a `200` that shows the stamp as a date, and never a `200` that leaves the upload out.
/// The error the gateway answers the front door, which the front door logs, names the upload,
/// its clock and the operator's abort. `b2`'s listing names no such upload, so it serves. A
/// foreign-clocked session no listing names fails nothing: a `Completed` one from the start, and
/// the `Open` one once it is aborted, after which `b` lists again with that session still in it.
/// No listing sends a commit.
#[tokio::test]
async fn an_upload_stamped_by_another_clock_is_never_listed_with_a_made_up_time() {
    let served = start(Reaper::Declared).await;
    let wall = served.create("/b/wall").await;
    let foreign = served.create("/b/foreign").await;
    let fenced = served.create("/b/fenced").await;
    let done = served.create("/b/done").await;
    let in_b2 = vec![("open".to_string(), served.create("/b2/open").await)];
    let all_listed = sorted(vec![
        ("fenced".to_string(), fenced.clone()),
        ("foreign".to_string(), foreign.clone()),
        ("wall".to_string(), wall.clone()),
    ]);

    // A Completed session stamped by the foreign clock: canonical, and one no listing names.
    served.store.restamp(&done, 1_000, FOREIGN_CLOCK).await;
    served.store.restate(&done, 1, 1, completed).await;
    assert_eq!(
        served.store.record(&done).await.clock_source(),
        FOREIGN_CLOCK
    );
    assert_eq!(
        served.listed(BUCKET).await,
        all_listed,
        "a foreign-clocked Completed session is not listed, and fails nothing"
    );

    // A Completing session is listed too, so one stamped by the foreign clock fails the listing
    // as an Open one does. Stamped by the wall clock again, it is listed with that time.
    served.store.restamp(&fenced, 1_000, FOREIGN_CLOCK).await;
    served
        .store
        .restate(&fenced, 1, 1, |record| completing(record, 1))
        .await;
    served.uploads(BUCKET, "").await.expect(
        500,
        Some("InternalError"),
        "ListMultipartUploads of b over a foreign-clocked Completing upload",
    );
    served.store.backdate(&fenced, 1_000_000_000_123).await;
    assert_eq!(
        served.listed(BUCKET).await,
        all_listed,
        "the Completing upload, stamped by the wall clock again, is listed"
    );

    // The Open session of /b/foreign, as a gateway reading a logical clock would have stamped it.
    served.store.restamp(&foreign, 1_000, FOREIGN_CLOCK).await;
    let before = served.store.commits();
    // The whole listing, its first page, and two requests whose page would not name the upload
    // (a prefix it is not under, a marker past it): the bucket's listing fails as one.
    for extra in [
        "",
        "max-uploads=1",
        "encoding-type=url",
        "prefix=wall",
        "key-marker=foreign",
    ] {
        let context = format!("ListMultipartUploads of b ({extra}) over a foreign-clocked upload");
        let reply = served.uploads(BUCKET, extra).await;
        reply.expect(500, Some("InternalError"), &context);
        assert_eq!(
            (uploads_of(&reply), reply.element("Initiated")),
            (Vec::new(), None),
            "{context}: no upload and no time is shown: {}",
            reply.text()
        );
        assert!(
            !reply.text().contains("1970"),
            "{context}: the logical stamp is never read as a date: {}",
            reply.text()
        );
    }
    // What the gateway answered the front door those five times, which the front door logs and
    // keeps from the client: an error an operator can act on.
    let refused = match served.gateway.list_multipart_uploads(BUCKET).await {
        Err(refused) => refused.to_string(),
        Ok(answer) => panic!("the gateway lists b over a foreign-clocked upload: {answer:?}"),
    };
    for named in [
        foreign.as_str(),
        "\"b/foreign\"",
        "\"logical\"",
        "wyrd mpu abort",
    ] {
        assert!(
            refused.contains(named),
            "the error names {named}: {refused}"
        );
    }
    assert_eq!(
        served.listed(OTHER_BUCKET).await,
        in_b2,
        "b2 names no foreign-clocked upload, so it lists"
    );
    assert_eq!(served.store.commits(), before, "a listing writes nothing");

    // The upload's exit is an abort. Aborted, it is `Aborting`, still stamped by the foreign
    // clock, and a session no listing names.
    let abort = send(
        served.addr,
        "DELETE",
        "/b/foreign",
        &format!("uploadId={foreign}"),
    )
    .await;
    abort.expect(204, None, "AbortMultipartUpload of /b/foreign");
    assert_eq!(
        served.store.record(&foreign).await.clock_source(),
        FOREIGN_CLOCK,
        "the abort leaves the session's clock as it was"
    );
    let before = served.store.commits();
    assert_eq!(
        served.listed(BUCKET).await,
        sorted(vec![
            ("fenced".to_string(), fenced),
            ("wall".to_string(), wall),
        ]),
        "b lists again once its foreign-clocked upload is Aborting"
    );
    assert_eq!(served.store.commits(), before, "a listing writes nothing");
}

/// **(A)** An upload's `<Initiated>` is the creation time its session stores, in every listing:
/// the answering gateway's clock does not bound it. Uploads whose stored wall-clock stamp is
/// ahead of the clock (an hour, as a gateway whose clock ran ahead would leave; the year 2100;
/// the last second the format can carry) each show that stored time, cut to whole seconds, and
/// show the same one in a second listing answered in a later second: never the gateway's "now",
/// which would make an unchanged upload look created later with each listing. An upload stamped
/// past year 9999, which ISO-8601 cannot carry, is still listed by key and upload id, with no
/// `<Initiated>` rather than a made-up one. Paging shows the same times. No listing sends a
/// commit.
#[tokio::test]
async fn an_upload_stamped_ahead_of_the_clock_shows_its_stored_time_in_every_listing() {
    // 2100-01-01T00:00:00.123Z.
    const YEAR_2100_MILLIS: u64 = 4_102_444_800_123;
    const HOUR_MILLIS: u64 = 3_600_000;

    let served = start(Reaper::Declared).await;
    let as_created = served.create("/b/as-created").await;
    let beyond = served.create("/b/beyond").await;
    let hour_ahead = served.create("/b/hour-ahead").await;
    let last = served.create("/b/last").await;
    let year_2100 = served.create("/b/year-2100").await;

    let planted_at = wall_millis_now();
    let hour_ahead_millis = planted_at + HOUR_MILLIS;
    assert!(
        YEAR_2100_MILLIS > hour_ahead_millis,
        "this test plants times ahead of the clock; the clock reads {planted_at} ms"
    );
    for (upload_id, millis) in [
        (&hour_ahead, hour_ahead_millis),
        (&year_2100, YEAR_2100_MILLIS),
        (&last, LAST_ISO8601_MILLIS),
        (&beyond, LAST_ISO8601_MILLIS + 1),
    ] {
        served
            .store
            .restamp(upload_id, millis, WALL_CLOCK_SOURCE)
            .await;
    }

    let before = served.store.commits();
    let first = served.uploads(BUCKET, "").await;
    first.expect(200, None, "ListMultipartUploads of b");
    assert_eq!(
        uploads_of(&first),
        vec![
            ("as-created".to_string(), as_created.clone()),
            ("beyond".to_string(), beyond.clone()),
            ("hour-ahead".to_string(), hour_ahead.clone()),
            ("last".to_string(), last.clone()),
            ("year-2100".to_string(), year_2100.clone()),
        ],
        "every upload is listed, whatever its creation time: {}",
        first.text()
    );
    // The hour-ahead time was still ahead of the clock when that listing was answered: it is
    // still ahead now, after the answer.
    let answered_by = wall_millis_now();
    assert!(
        answered_by < hour_ahead_millis,
        "the first listing was answered before the hour-ahead time"
    );
    // Each stored time, as stored.
    let shown = initiated_of(&first);
    let shown_for = |upload_id: &String| -> Option<String> {
        shown
            .iter()
            .find(|(listed, _)| listed == upload_id)
            .unwrap_or_else(|| panic!("upload {upload_id} is not listed: {}", first.text()))
            .1
            .clone()
    };
    assert_eq!(
        shown_for(&hour_ahead),
        Some(iso8601_seconds(hour_ahead_millis)),
        "an hour ahead of the clock, shown as stored: {}",
        first.text()
    );
    assert_eq!(
        shown_for(&year_2100).as_deref(),
        Some("2100-01-01T00:00:00.000Z"),
        "{}",
        first.text()
    );
    assert_eq!(
        shown_for(&last).as_deref(),
        Some("9999-12-31T23:59:59.000Z"),
        "the last second ISO-8601 carries: {}",
        first.text()
    );
    assert_eq!(
        shown_for(&beyond),
        None,
        "a time past year 9999 is left out, never made up: {}",
        first.text()
    );
    // The upload left as Create stamped it shows that stamp, like every other.
    let created = served.store.record(&as_created).await.created_at_millis();
    assert_eq!(shown_for(&as_created), Some(iso8601_seconds(created)));
    served.expect_initiated_as_created(&first).await;

    // A second listing, answered in a later second of the gateway's clock: every upload shows
    // the time it showed before.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let second = served.uploads(BUCKET, "").await;
    second.expect(200, None, "ListMultipartUploads of b, a second later");
    assert_eq!(
        initiated_of(&second),
        shown,
        "an unchanged upload's creation time is the same in every listing: {}",
        second.text()
    );
    // Page by page, the same uploads with the same times (`page_through` checks each page's).
    let (paged, pages) = page_through(&served, BUCKET, "max-uploads=2", 2).await;
    assert_eq!((paged, pages), (uploads_of(&first), 3));
    assert_eq!(served.store.commits(), before, "a listing writes nothing");
}

// ---- (B) Computed pagination --------------------------------------------------------------------

/// **(B)** Pages are computed over `(key, upload id)` order, not the store's scan order (here
/// descending, [`Shared`]). Eight uploads on four keys, several on most, listed three at a time:
/// the first page is truncated, every truncated page is full and names its last upload as the
/// `NextKeyMarker` / `NextUploadIdMarker` pair, and resuming from each pair lists every upload
/// exactly once, page boundaries falling inside a key's uploads included. A `key-marker` with no
/// `upload-id-marker` resumes after **every** upload of that key. With no `max-uploads` the whole
/// set is one page.
#[tokio::test]
async fn the_listing_is_paged_and_resumes_without_loss() {
    let served = start(Reaper::Declared).await;
    let mut created = Vec::new();
    for (key, count) in [("page-a", 2), ("page-b", 3), ("page-c", 1), ("page-d", 2)] {
        for _ in 0..count {
            let id = served.create(&format!("/b/{key}")).await;
            created.push((key.to_string(), id));
        }
    }
    let expected = sorted(created);

    let (listed, pages) = page_through(&served, BUCKET, "max-uploads=3", 3).await;
    assert_eq!(pages, 3, "8 uploads, 3 a page");
    assert_eq!(
        listed, expected,
        "every upload once, in (key, upload id) order"
    );
    let distinct: BTreeSet<_> = listed.iter().collect();
    assert_eq!(distinct.len(), listed.len(), "no upload twice: {listed:?}");

    let reply = served.uploads(BUCKET, "key-marker=page-b").await;
    reply.expect(200, None, "ListMultipartUploads after page-b");
    let after_b: Vec<_> = expected
        .iter()
        .filter(|(key, _)| key.as_str() > "page-b")
        .cloned()
        .collect();
    assert_eq!(
        uploads_of(&reply),
        after_b,
        "a key-marker alone resumes after every upload of its key"
    );
    assert!(!reply.is_truncated());

    let reply = served.uploads(BUCKET, "").await;
    reply.expect(200, None, "ListMultipartUploads unpaged");
    assert_eq!(uploads_of(&reply), expected);
    assert!(!reply.is_truncated());
}

/// **(B)** `prefix` selects before the page is cut, as ListObjects' does. Over uploads on `data/c`,
/// `logs/a`, `logs/b` (two) and `metrics/d`, `prefix=logs/` lists exactly the three `logs/`
/// uploads, on one page and one a page alike: every page holds one of them, no page names another
/// key, and the last `logs/` page is not truncated though uploads follow it. A prefix no key
/// starts with is `200` with no `<Upload>`, not truncated.
#[tokio::test]
async fn a_prefix_selects_before_the_page_is_cut() {
    let served = start(Reaper::Declared).await;
    let _data = served.create("/b/data/c").await;
    let logs = sorted(vec![
        ("logs/a".to_string(), served.create("/b/logs/a").await),
        ("logs/b".to_string(), served.create("/b/logs/b").await),
        ("logs/b".to_string(), served.create("/b/logs/b").await),
    ]);
    let _metrics = served.create("/b/metrics/d").await;

    let reply = served.uploads(BUCKET, "prefix=logs%2F").await;
    reply.expect(200, None, "ListMultipartUploads prefix=logs/");
    assert_eq!(uploads_of(&reply), logs, "exactly the logs/ uploads");
    assert!(!reply.is_truncated());
    assert_eq!(reply.element("Prefix").as_deref(), Some("logs/"));

    let (listed, pages) = page_through(&served, BUCKET, "max-uploads=1&prefix=logs%2F", 1).await;
    assert_eq!(listed, logs, "one logs/ upload a page, each once");
    assert_eq!(pages, 3);

    let reply = served.uploads(BUCKET, "prefix=nothing%2F").await;
    reply.expect(200, None, "ListMultipartUploads prefix=nothing/");
    assert_eq!(uploads_of(&reply), Vec::new(), "{}", reply.text());
    assert!(!reply.is_truncated());
}

/// **(B)** A page echoes the request it answers: the key and upload id it resumed after, each as
/// its own `KeyMarker` and `UploadIdMarker`, the `Prefix` it selected by, and the `MaxUploads` it
/// was cut at, a `max-uploads` past 1,000 clamped to 1,000 as S3 clamps it and one within it as
/// sent. A request that names none echoes empty markers and prefix and S3's default page of
/// 1,000.
#[tokio::test]
async fn a_page_echoes_the_markers_prefix_and_page_size_it_answers() {
    let served = start(Reaper::Declared).await;
    let _data = served.create("/b/data/c").await;
    let logs = sorted(vec![
        ("logs/a".to_string(), served.create("/b/logs/a").await),
        ("logs/a".to_string(), served.create("/b/logs/a").await),
        ("logs/b".to_string(), served.create("/b/logs/b").await),
    ]);
    let (marker_key, marker_id) = logs[0].clone();

    let query =
        format!("key-marker=logs%2Fa&max-uploads=5000&prefix=logs%2F&upload-id-marker={marker_id}");
    let resumed = served.uploads(BUCKET, &query).await;
    resumed.expect(200, None, &format!("ListMultipartUploads ({query})"));
    assert_eq!(
        [
            resumed.element("KeyMarker"),
            resumed.element("UploadIdMarker"),
            resumed.element("Prefix"),
            resumed.element("MaxUploads"),
        ],
        [
            Some(marker_key),
            Some(marker_id),
            Some("logs/".to_string()),
            Some("1000".to_string()),
        ],
        "the resumed page echoes its markers and prefix, and its page size clamped: {}",
        resumed.text()
    );
    assert_eq!(
        uploads_of(&resumed),
        logs[1..].to_vec(),
        "the logs/ uploads past the marker pair"
    );
    assert!(!resumed.is_truncated());
    assert_eq!(resumed.element("EncodingType"), None, "{}", resumed.text());

    let sized = served.uploads(BUCKET, "max-uploads=2").await;
    sized.expect(200, None, "ListMultipartUploads max-uploads=2");
    assert_eq!(
        sized.element("MaxUploads").as_deref(),
        Some("2"),
        "{}",
        sized.text()
    );
    assert_eq!(uploads_of(&sized).len(), 2, "{}", sized.text());
    assert!(sized.is_truncated());

    let plain = served.uploads(BUCKET, "").await;
    plain.expect(200, None, "ListMultipartUploads with no parameter");
    assert_eq!(
        [
            plain.element("KeyMarker"),
            plain.element("UploadIdMarker"),
            plain.element("Prefix"),
            plain.element("MaxUploads"),
        ]
        .map(|echoed| echoed.unwrap_or_else(|| panic!("an echo left out: {}", plain.text()))),
        ["", "", "", "1000"].map(str::to_string),
        "{}",
        plain.text()
    );
}

/// **(B)** No page ends where the next request cannot resume. A page that ended on an upload on
/// the bucket's empty key would name an empty `NextKeyMarker`, which a request reads as no marker
/// at all, so the request resuming from it would be answered that same page again, without end.
/// The gateway's seam opens an upload on the empty key when asked to, though no request on the
/// front door can ask. So an upload the listing would name on the empty key, `Open` or
/// `Completing`, with other keys after it, fails its bucket's listing `500 InternalError`,
/// whatever page, prefix or marker the request asks for, the request a client would resume such a
/// page with included: never a `200` that names the upload, and never a `200` that leaves it out.
/// The error the gateway answers the front door names the upload, its target and the operator's
/// abort, the upload's one exit: `/b/` is the bucket's own path, so `DELETE /b/?uploadId=` aborts
/// nothing. `b2`'s listing names no such upload, so it serves. An empty-key session no listing
/// names fails nothing: a `Completed` one from the start, and each listed one once the operator's
/// abort has fenced it, after which `b` pages again, one upload a page, each upload once. No
/// listing sends a commit.
#[tokio::test]
async fn an_upload_on_the_empty_key_fails_the_listing_and_never_repeats_a_page() {
    let served = start(Reaper::Declared).await;
    let after = sorted(vec![
        ("after-a".to_string(), served.create("/b/after-a").await),
        ("after-a".to_string(), served.create("/b/after-a").await),
        ("after-b".to_string(), served.create("/b/after-b").await),
    ]);
    let in_b2 = vec![("open".to_string(), served.create("/b2/open").await)];
    assert_eq!(served.listed(BUCKET).await, after, "b's three uploads");

    // A Completed session on the empty key: canonical, and one no listing names.
    let done = served.create_on_empty_key(BUCKET).await;
    served.store.restate(&done, 1, 1, completed).await;
    assert_eq!(
        served.listed(BUCKET).await,
        after,
        "a Completed session on the empty key is not listed, and fails nothing"
    );

    // An Open upload on the empty key: first in the listing's order, with three uploads on two
    // keys after it.
    let nameless = served.create_on_empty_key(BUCKET).await;
    let before = served.store.commits();
    // The whole listing; the one-upload page that would end on the empty key; the request a
    // client that was sent such a page would resume with, its empty key marker sent or left out;
    // and requests whose page would not name the upload (a prefix it is not under, a marker past
    // it). The bucket's listing fails as one.
    let resumes = [
        format!("max-uploads=1&key-marker=&upload-id-marker={nameless}"),
        format!("max-uploads=1&upload-id-marker={nameless}"),
    ];
    let mut asked = vec![
        "",
        "max-uploads=1",
        "max-uploads=1&encoding-type=url",
        "max-uploads=1&key-marker=",
        "prefix=after",
        "key-marker=after-a",
    ];
    asked.extend(resumes.iter().map(String::as_str));
    for extra in asked {
        let context =
            format!("ListMultipartUploads of b ({extra}) over an upload on the empty key");
        let reply = served.uploads(BUCKET, extra).await;
        reply.expect(500, Some("InternalError"), &context);
        assert_eq!(
            (
                uploads_of(&reply),
                reply.element("IsTruncated"),
                reply.element("NextKeyMarker"),
                reply.element("NextUploadIdMarker"),
            ),
            (Vec::new(), None, None, None),
            "{context}: no upload and no page is shown: {}",
            reply.text()
        );
    }
    // What the gateway answered the front door, which the front door logs and keeps from the
    // client: an error an operator can act on.
    let refused = match served.gateway.list_multipart_uploads(BUCKET).await {
        Err(refused) => refused.to_string(),
        Ok(answer) => panic!("the gateway lists b over an upload on the empty key: {answer:?}"),
    };
    for named in [nameless.as_str(), "\"b/\"", "wyrd mpu abort"] {
        assert!(
            refused.contains(named),
            "the error names {named}: {refused}"
        );
    }
    assert_eq!(
        served.listed(OTHER_BUCKET).await,
        in_b2,
        "b2 names no upload on an empty key, so it lists"
    );
    assert_eq!(served.store.commits(), before, "a listing writes nothing");

    // No request on the front door names the empty key: `/b/` is the bucket's own path, so an
    // abort sent there is no multipart request (#667's router), reaches no upload, and the
    // session stays as it was.
    let stored = served.store.session(&nameless).await;
    let abort = send(
        served.addr,
        "DELETE",
        "/b/",
        &format!("uploadId={nameless}"),
    )
    .await;
    abort.expect(
        400,
        Some("InvalidArgument"),
        "an abort on the bucket's path",
    );
    assert_eq!(
        served.store.session(&nameless).await,
        stored,
        "the upload on the empty key is as it was"
    );

    // The upload's exit is the operator's abort. Fenced, the session is `Aborting`, still on the
    // empty key, and one no listing names: `b` lists again, and pages one upload at a time
    // without repeating one.
    operator_fences(&served.store, &nameless).await;
    assert_eq!(
        served.store.record(&nameless).await.object(),
        format!("{BUCKET}/"),
        "the abort leaves the session's target as it was"
    );
    let before = served.store.commits();
    assert_eq!(
        served.listed(BUCKET).await,
        after,
        "b lists again once its upload on the empty key is Aborting"
    );
    let (paged, pages) = page_through(&served, BUCKET, "max-uploads=1", 1).await;
    assert_eq!(paged, after, "one upload a page, each once");
    assert_eq!(pages, after.len());
    assert_eq!(served.store.commits(), before, "a listing writes nothing");

    // A Completing session is listed too, so one on the empty key fails the listing as an Open
    // one does, until the operator's abort fences it.
    let fenced = served.create_on_empty_key(BUCKET).await;
    served
        .store
        .restate(&fenced, 1, 1, |record| completing(record, 1))
        .await;
    for extra in ["", "max-uploads=1"] {
        served.uploads(BUCKET, extra).await.expect(
            500,
            Some("InternalError"),
            &format!(
                "ListMultipartUploads of b ({extra}) over a Completing upload on the empty key"
            ),
        );
    }
    operator_fences(&served.store, &fenced).await;
    let (paged, pages) = page_through(&served, BUCKET, "max-uploads=1", 1).await;
    assert_eq!(paged, after, "one upload a page, each once");
    assert_eq!(pages, after.len());
}

// ---- (C) Keys XML cannot carry ------------------------------------------------------------------

/// **(C)** A page names every upload it returns by key. Under `encoding-type=url` a key holding
/// U+0001, which XML 1.0 cannot carry, is listed percent-encoded, and paging one upload at a time
/// lists it and its neighbours once each, resuming from each page's `NextKeyMarker` as sent and
/// echoing it percent-encoded as its `KeyMarker`. A `prefix` holding U+0001 is echoed
/// percent-encoded too. Without `encoding-type=url`, a page that would name the key is `400
/// InvalidArgument` asking for `encoding-type=url`, never a `200` that leaves the key, or the
/// marker past it, out, and so is a request whose `prefix` or `key-marker` holds U+0001 though
/// its page names no such key; a page that does not name it is served. Every answer is XML 1.0
/// text.
#[tokio::test]
async fn a_key_xml_cannot_carry_is_listed_only_percent_encoded() {
    let served = start(Reaper::Declared).await;
    let first = served.create("/b/a").await;
    let control = served.create("/b/k%01").await;
    let last = served.create("/b/z").await;

    let (listed, pages) = page_through(&served, BUCKET, "encoding-type=url&max-uploads=1", 1).await;
    assert_eq!(
        listed,
        vec![
            ("a".to_string(), first.clone()),
            ("k%01".to_string(), control.clone()),
            ("z".to_string(), last.clone()),
        ],
        "each upload once, the control character percent-encoded"
    );
    assert_eq!(pages, 3);
    let whole = served.uploads(BUCKET, "encoding-type=url").await;
    whole.expect(200, None, "ListMultipartUploads encoding-type=url");
    assert_eq!(whole.element("EncodingType").as_deref(), Some("url"));
    assert_eq!(uploads_of(&whole).len(), 3);

    // The prefix the answer echoes is held to the key's rule: percent-encoded under
    // `encoding-type=url`, and the request refused without it.
    let by_prefix = served
        .uploads(BUCKET, "encoding-type=url&prefix=k%01")
        .await;
    by_prefix.expect(
        200,
        None,
        "ListMultipartUploads encoding-type=url&prefix=k%01",
    );
    assert_eq!(
        by_prefix.element("Prefix").as_deref(),
        Some("k%01"),
        "the prefix echoed percent-encoded: {}",
        by_prefix.text()
    );
    assert_eq!(
        uploads_of(&by_prefix),
        vec![("k%01".to_string(), control.clone())]
    );
    assert!(!by_prefix.is_truncated());
    // Neither page would name key k\u{1} (no key starts with z\u{1}, and only z is past
    // k\u{1}), so each is refused for the value it would echo, and says which.
    for (name, extra) in [("prefix", "prefix=z%01"), ("key-marker", "key-marker=k%01")] {
        let refused = served.uploads(BUCKET, extra).await;
        refused.expect(400, Some("InvalidArgument"), &format!("?uploads&{extra}"));
        refused.expect_message_naming(&format!("`{name}`"), &format!("?uploads&{extra}"));
        refused.expect_message_naming("encoding-type=url", &format!("?uploads&{extra}"));
    }

    let refused = served.uploads(BUCKET, "").await;
    refused.expect(400, Some("InvalidArgument"), "a page naming key k\\u{1}");
    refused.expect_message_naming("encoding-type=url", "a page naming key k\\u{1}");

    let page = served.uploads(BUCKET, "max-uploads=1").await;
    page.expect(200, None, "the first page names only key a");
    assert_eq!(uploads_of(&page), vec![("a".to_string(), first.clone())]);
    assert!(page.is_truncated());
    let resumed = served
        .uploads(
            BUCKET,
            &format!("key-marker=a&max-uploads=1&upload-id-marker={first}"),
        )
        .await;
    resumed.expect(
        400,
        Some("InvalidArgument"),
        "the page that would name k\\u{1}",
    );
    resumed.expect_message_naming("encoding-type=url", "the page that would name k\\u{1}");
}

// ---- (D) Unsupported and absent -----------------------------------------------------------------

/// **(D)** A non-empty `delimiter` is `501 NotImplemented` naming it, in any spelling of its key,
/// never ignored; one sent twice is `400 InvalidArgument` naming it, empty values and an encoded
/// spelling of the key included, as every listing parameter sent twice is. An absent bucket is
/// `404 NoSuchBucket`, never an empty listing.
#[tokio::test]
async fn a_delimiter_and_an_absent_bucket_are_refused() {
    let served = start(Reaper::Declared).await;
    served.create("/b/logs/a").await;
    for extra in [
        "delimiter=%2F",
        "d%65limiter=%2F",
        "delimiter=x&max-uploads=1",
    ] {
        let reply = served.uploads(BUCKET, extra).await;
        reply.expect(501, Some("NotImplemented"), &format!("?uploads&{extra}"));
        reply.expect_message_naming("`delimiter`", &format!("?uploads&{extra}"));
    }
    for extra in [
        "delimiter=&delimiter=",
        "delimiter=&d%65limiter=",
        "delimiter&delimiter",
    ] {
        let reply = served.uploads(BUCKET, extra).await;
        reply.expect(400, Some("InvalidArgument"), &format!("?uploads&{extra}"));
        reply.expect_message_naming("`delimiter`", &format!("?uploads&{extra}"));
    }
    // One empty delimiter groups nothing, so it is no request for grouping.
    let reply = served.uploads(BUCKET, "delimiter=").await;
    reply.expect(200, None, "?uploads&delimiter=");
    assert_eq!(uploads_of(&reply).len(), 1, "{}", reply.text());
    served.uploads("no-such-bucket", "").await.expect(
        404,
        Some("NoSuchBucket"),
        "ListMultipartUploads of an absent bucket",
    );
}

// ---- (E) Behind the gate ------------------------------------------------------------------------

/// **(E)** ListMultipartUploads passes #668's reaper gate as Create and Abort do: on a gateway
/// served with `WYRD_S3_MULTIPART_REAPER_DEPLOYED` unset it is `503 ServiceUnavailable`, with no
/// `Retry-After`, naming the variable and the operation; with the variable `true` it serves.
#[tokio::test]
async fn the_listing_serves_only_once_the_reaper_is_declared() {
    let undeclared = start(Reaper::Undeclared).await;
    let refused = undeclared.uploads(BUCKET, "").await;
    refused.expect(
        503,
        Some("ServiceUnavailable"),
        "ListMultipartUploads, reaper undeclared",
    );
    refused.expect_message_naming(REAPER_DECLARATION, "the gate's refusal");
    refused.expect_message_naming("ListMultipartUploads", "the gate's refusal");
    assert_eq!(
        refused.header("retry-after"),
        None,
        "no wait ends the refusal"
    );
    drop(undeclared);

    let declared = start(Reaper::Declared).await;
    let id = declared.create("/b/k").await;
    let listed = declared.uploads(BUCKET, "").await;
    listed.expect(200, None, "ListMultipartUploads, reaper declared");
    assert!(
        listed.text().contains("<ListMultipartUploadsResult"),
        "{}",
        listed.text()
    );
    assert_eq!(uploads_of(&listed), vec![("k".to_string(), id)]);
}
