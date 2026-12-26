//! **Startup recovery reads `inode:` in bounded pages** (#1248). `Gateway::recover()` used to
//! walk `inode:` with one `scan`, which answers `ScanCapExceeded` past the store's cap, so a
//! gateway over a merely large store never started.
//!
//! Every leg runs over a real redb store past its `with_scan_cap(k)` ([`capped_store`]) and
//! checks the exact pages the walk was handed. The ids are 1 to 12, written by the production
//! PUT path, and `meta:next_inode` is deleted before recovery, so the seeded floor can come
//! only from the walk. Pages arrive in byte order: the last key read is `inode:9`, the highest
//! id 12 (89 in one leg).
//!
//! Only API public on `origin/main` is used: on the base every leg fails on an assertion,
//! because `recover` answers `ScanCapExceeded` before reading a row. The composition and the
//! audit capture mirror `gateway_recover_totality.rs` (#652).

#![forbid(unsafe_code)]

use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::inode_key;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::logging::{dispatch, LogConfig};
use wyrd_server::Gateway;
use wyrd_traits::{BoxError, CommitOutcome, MetadataStore, ScanCapExceeded, ScanPage, WriteBatch};

/// `wyrd_core::inode_alloc::NEXT_INODE_KEY`, which is not public on `origin/main`.
const NEXT_INODE_KEY: &[u8] = b"meta:next_inode";
const AUDIT_TARGET: &str = "wyrd.metadata.recovery.audit";
/// The ids every fixture holds are 1 to `HIGHEST`.
const HIGHEST: u64 = 12;
/// The cursor the page each [`Breach`] breaks follows: the end of the first page at cap 5.
const BREAK_AFTER: &[u8] = b"inode:2";
/// A walk that loops on a broken page never returns. A test deadline, not a lifecycle clock.
const RECOVER_BUDGET: Duration = Duration::from_secs(60);
/// The most log bytes, and pages, kept, so a walk looping until the deadline stays small.
const CAPTURE_LIMIT: usize = 1 << 20;
const RECORDED_PAGES: usize = 64;
/// A valid segmented root, as `gateway_recover_totality.rs` has it.
const SEGMENTED_ROOT_OK: &[u8] = br#"{"size":12,"chunk_map":{"group":{"nonce":"0123456789abcdef0123456789abcdef","epoch":1},"segment_count":2,"segments":[{"index":0,"byte_offset":0,"byte_len":5},{"index":1,"byte_offset":5,"byte_len":7}]},"state":"Committed","version":1}"#;
const UNDECODABLE: &[u8] = b"not a metadata record";

/// A `MakeWriter` appending every log line to a shared, bounded buffer.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut log = self.0.lock().unwrap();
        if log.len() < CAPTURE_LIMIT {
            log.extend_from_slice(buf);
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'w> tracing_subscriber::fmt::MakeWriter<'w> for Capture {
    type Writer = Self;
    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

/// Run `job` on its own thread with the log captured, failing rather than hanging past
/// [`RECOVER_BUDGET`]. Returns its result and the audit events as sorted `(action, key)`.
fn within<T: Send + 'static>(job: impl FnOnce() -> T + Send + 'static) -> (T, Vec<[String; 2]>) {
    let capture = Capture::default();
    let sink = capture.clone();
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let config = LogConfig::new(Some("warn"), Some("json")).expect("log config");
        let dispatch = dispatch(&config, sink, tracing_subscriber::layer::Identity::new());
        let _ = tx.send(tracing::dispatcher::with_default(&dispatch, job));
    });
    let outcome = match rx.recv_timeout(RECOVER_BUDGET) {
        Ok(outcome) => outcome,
        Err(RecvTimeoutError::Timeout) => panic!("recovery did not return within the budget"),
        Err(RecvTimeoutError::Disconnected) => panic!("the recovery worker thread panicked"),
    };
    worker.join().expect("join the recovery worker thread");
    let log = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    let mut audit: Vec<[String; 2]> = log
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("a JSON log line"))
        .filter(|line| line["target"] == AUDIT_TARGET)
        .map(|line| ["action", "key"].map(|f| line["fields"][f].as_str().unwrap().to_owned()))
        .collect();
    audit.sort();
    (outcome, audit)
}

fn gateway<M: MetadataStore>(meta: M, frags: &Path) -> Gateway<M, FsChunkStore, MemCoordination> {
    let chunks = FsChunkStore::open(frags).expect("open the fs chunk store");
    Gateway::new(meta, chunks, MemCoordination::new())
}

fn open(db: &Path) -> RedbMetadataStore {
    RedbMetadataStore::open(db).expect("open the redb metadata store")
}

/// Pages written as the suffixes of their `inode:` keys: `["1 10", ""]` is a page holding
/// `inode:1` and `inode:10`, then an empty page.
fn layout(pages: &[&str]) -> Vec<Vec<String>> {
    let page = |page: &str| {
        page.split_whitespace()
            .map(|id| format!("inode:{id}"))
            .collect()
    };
    pages.iter().map(|p| page(p)).collect()
}

/// A store holding the ids 1 to [`HIGHEST`] and no `meta:next_inode`. Returns the temp dir
/// (kept alive), the redb path and the chunk store path.
fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().expect("temp dir");
    let (db, frags) = (dir.path().join("meta.redb"), dir.path().join("frags"));
    let gw = gateway(open(&db), &frags);
    for id in 1..=HIGHEST {
        pollster::block_on(gw.put_object(&format!("bucket/object-{id}"), b"body"))
            .expect("PUT a fixture object");
    }
    drop(gw);
    let delete = WriteBatch::new().delete(NEXT_INODE_KEY.to_vec());
    pollster::block_on(open(&db).commit(delete)).expect("delete meta:next_inode");
    assert_eq!(counter(&db), None, "fixture: the counter is gone");
    (dir, db, frags)
}

/// Write a raw row, bypassing every production writer.
fn write_raw(db: &Path, key: &[u8], value: &'static [u8]) {
    let batch = WriteBatch::new().put(key.to_vec(), Bytes::from_static(value));
    pollster::block_on(open(db).commit(batch)).expect("write the damaged row");
}

/// The redb store at `db` capped at `cap`: one `scan(b"inode:")` answers `ScanCapExceeded`.
fn capped_store(db: &Path, cap: usize) -> RedbMetadataStore {
    let meta = open(db).with_scan_cap(cap);
    let refusal = pollster::block_on(meta.scan(b"inode:")).expect_err("scan must fail past cap");
    let past_cap = refusal.downcast_ref::<ScanCapExceeded>();
    assert!(past_cap.is_some(), "fixture: {refusal}");
    meta
}

fn counter(db: &Path) -> Option<String> {
    let bytes = pollster::block_on(open(db).get(NEXT_INODE_KEY)).expect("get meta:next_inode");
    bytes.map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
}

/// `meta:next_inode`, read right after recovery and before any allocation, is exactly the
/// highest id + 1, the floor an uncapped store seeds; then the next `alloc_inode` returns it.
fn assert_floor_above(db: &Path, highest: u64) {
    let floor = highest + 1;
    assert_eq!(
        counter(db),
        Some(floor.to_string()),
        "the floor, before any allocation"
    );
    let allocated = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime for alloc_inode")
        .block_on(wyrd_server::cli::alloc_inode(&open(db)))
        .expect("alloc_inode");
    assert_eq!(allocated, floor, "the next alloc_inode returns the floor");
}

/// How the wrapper answers the page after [`BREAK_AFTER`].
#[derive(Clone, Copy)]
enum Breach {
    /// (C) An error from the store.
    Fault,
    /// (D1) One row more than the walk asked for.
    Oversized,
    /// (D2) Rows ending at `inode:3`, past the cursor, with `next = inode:2`.
    StalledCursor,
    /// (D3) No rows, with `next = inode:2`.
    EmptyWithCursor,
}

#[derive(Debug)]
struct InjectedFault;

impl std::fmt::Display for InjectedFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("injected store fault")
    }
}

impl std::error::Error for InjectedFault {}

impl Breach {
    /// The broken page. Its rows do not decode, so a walk that read one would attribute it.
    fn page(self, limit: usize) -> wyrd_traits::Result<ScanPage> {
        let row = |key: String| (key.into_bytes(), Bytes::from_static(UNDECODABLE));
        match self {
            Self::Fault => Err(BoxError::from(InjectedFault)),
            Self::Oversized => {
                let rows: Vec<_> = (0..=limit).map(|n| row(format!("inode:3{n:08}"))).collect();
                let next = rows.last().map(|(key, _)| key.clone());
                Ok((rows, next))
            }
            Self::StalledCursor => Ok((vec![row("inode:3".into())], Some(BREAK_AFTER.to_vec()))),
            Self::EmptyWithCursor => Ok((Vec::new(), Some(BREAK_AFTER.to_vec()))),
        }
    }
}

/// Forwards to the real redb store and records the keys of every `inode:` page it hands out,
/// in that order. Given a [`Breach`], it answers the page after [`BREAK_AFTER`] with it.
struct Paged {
    inner: RedbMetadataStore,
    breach: Option<Breach>,
    pages: Arc<Mutex<Vec<Vec<String>>>>,
}

#[async_trait::async_trait]
impl MetadataStore for Paged {
    async fn get(&self, key: &[u8]) -> wyrd_traits::Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> wyrd_traits::Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }
    async fn scan(&self, prefix: &[u8]) -> wyrd_traits::Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> wyrd_traits::Result<ScanPage> {
        if prefix != b"inode:" {
            return self.inner.scan_page(prefix, after, limit).await;
        }
        let answer = match self.breach.filter(|_| after == Some(BREAK_AFTER)) {
            Some(breach) => breach.page(limit),
            None => self.inner.scan_page(prefix, after, limit).await,
        };
        let mut pages = self.pages.lock().unwrap();
        if pages.len() < RECORDED_PAGES {
            let rows = answer.iter().flat_map(|(rows, _)| rows);
            pages.push(rows.map(|(k, _)| k.escape_ascii().to_string()).collect());
        }
        answer
    }
    async fn commit(&self, batch: WriteBatch) -> wyrd_traits::Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// The outcome of a recovery, its audit events, and the keys of every `inode:` page it read.
type Recovered = (Result<(), BoxError>, Vec<[String; 2]>, Vec<Vec<String>>);

/// Recover over the store at `db`, capped at `cap`.
fn recover(db: &Path, frags: &Path, cap: usize, breach: Option<Breach>) -> Recovered {
    let pages = Arc::new(Mutex::new(Vec::new()));
    let meta = Paged {
        inner: capped_store(db, cap),
        breach,
        pages: Arc::clone(&pages),
    };
    let frags = frags.to_path_buf();
    let (outcome, audit) = within(move || pollster::block_on(gateway(meta, &frags).recover()));
    let pages = pages.lock().unwrap().clone();
    (outcome, audit, pages)
}

/// **(A)** Past the scan cap, recovery asks for each page once, is handed every key once, and
/// seeds the floor above the highest id, not above the last key read (`inode:9`). At cap 3
/// the highest id is on the second page, so a walk that folds only the first page seeds 12.
#[test]
fn recovery_past_the_scan_cap_seeds_the_floor_above_the_highest_id() {
    let (_dir, db, frags) = fixture();
    let (outcome, audit, pages) = recover(&db, &frags, 3, None);
    outcome.expect("recover() must succeed over a store too large for one scan of inode:");
    assert!(audit.is_empty(), "every record is healthy: {audit:?}");
    let expected = layout(&["1 10 11", "12 2 3", "4 5 6", "7 8 9", ""]);
    assert_eq!(
        pages, expected,
        "each key handed out once, in byte order, page by page"
    );
    assert_floor_above(&db, HIGHEST);
}

/// **(B)** Damaged rows on page boundaries are attributed and skipped, keys before values, and
/// the floor still holds. At cap 4 the highest id is on the first page, so a walk that skips
/// it seeds 12; `inode:12` does not decode, so the floor needs its key read before its value.
/// The last page, `[9]`, has no cursor; its damaged row's event shows it was read.
#[test]
fn damaged_rows_on_page_boundaries_are_attributed_and_the_floor_holds() {
    let (_dir, db, frags) = fixture();
    write_raw(&db, &inode_key(12), UNDECODABLE);
    write_raw(&db, b"inode:1x", UNDECODABLE);
    write_raw(&db, &inode_key(4), SEGMENTED_ROOT_OK);
    write_raw(&db, &inode_key(5), UNDECODABLE);
    write_raw(&db, &inode_key(9), UNDECODABLE);

    let (outcome, audit, pages) = recover(&db, &frags, 4, None);
    outcome.expect("recover() must succeed: damaged rows are attributed, never a reason to stop");
    let expected = layout(&["1 10 11 12", "1x 2 3 4", "5 6 7 8", "9"]);
    assert_eq!(
        pages, expected,
        "the damaged rows 12, 1x, 4, 5, 9 each sit on a page edge"
    );
    let expected = [
        ["undecodable-inode-record", "inode:12"],
        ["undecodable-inode-record", "inode:5"],
        ["undecodable-inode-record", "inode:9"],
        ["unparsable-inode-key", "inode:1x"],
        ["unresolved-segmented-inode-root", "inode:4"],
    ];
    assert_eq!(audit, expected, "each damaged row attributed once, by key");
    assert_floor_above(&db, HIGHEST);
}

/// **(A)** and **(B)** on every row: with every record damaged, each row is attributed exactly
/// once, so the walk read every page, and the floor still comes from the keys. Id 89 sorts
/// before `inode:9`, so at cap 5 the highest id is on the last page, which has no cursor.
#[test]
fn every_row_is_read_once_and_the_last_page_reaches_the_floor() {
    let (_dir, db, frags) = fixture();
    for id in (1..=HIGHEST).chain([89]) {
        write_raw(&db, &inode_key(id), UNDECODABLE);
    }
    let (outcome, audit, pages) = recover(&db, &frags, 5, None);
    outcome.expect("recover() must succeed: damaged rows are attributed, never a reason to stop");
    let expected = layout(&["1 10 11 12 2", "3 4 5 6 7", "8 89 9"]);
    assert_eq!(pages, expected, "the walk ends on the page holding 89");
    let each_row: Vec<_> = (expected.concat().into_iter())
        .map(|key| ["undecodable-inode-record".to_owned(), key])
        .collect();
    assert_eq!(audit, each_row, "every row attributed exactly once, by key");
    assert_floor_above(&db, 89);
}

/// Recover with the page after [`BREAK_AFTER`] broken as `breach` says: the walk reads the
/// first page, asks for the broken one once, reads none of its rows, and seeds nothing.
fn refused(breach: Breach) -> BoxError {
    let (_dir, db, frags) = fixture();
    let (outcome, audit, pages) = recover(&db, &frags, 5, Some(breach));
    let err = outcome.expect_err("recover() must fail on a page it cannot use");
    let one_scan = err.downcast_ref::<ScanCapExceeded>();
    assert!(one_scan.is_none(), "not one scan's error: {err}");
    let first = layout(&["1 10 11 12 2"]).concat();
    assert_eq!(pages.len(), 2, "the first page, then the broken one: {err}");
    assert_eq!(pages[0], first, "the first page ends at inode:2");
    assert!(audit.is_empty(), "no broken row read: {audit:?}");
    assert_eq!(counter(&db), None, "a walk that failed seeds no floor");
    err
}

/// `err` names the page after `inode:2` and says `why` it was refused.
fn assert_names_the_page(err: &BoxError, why: &str) {
    let message = err.to_string();
    assert!(
        message.contains("scan_page under inode: after inode:2") && message.contains(why),
        "the error must name the page and say `{why}`; got: {message}",
    );
}

/// **(C)** A store fault on a later page propagates from `recover` as that very error.
#[test]
fn a_store_fault_on_a_later_page_propagates_as_itself() {
    let err = refused(Breach::Fault);
    assert!(
        err.downcast_ref::<InjectedFault>().is_some(),
        "the fault itself: {err}"
    );
}

/// **(D1)** A page with more rows than the walk asked for is refused, naming the page.
#[test]
fn an_oversized_page_is_refused() {
    assert_names_the_page(&refused(Breach::Oversized), "rows for a limit of");
}

/// **(D2)** A page whose last row (`inode:3`) is past `after` but whose `next` stalls at
/// `inode:2` is refused: a check of the rows alone passes it, and the walk would loop.
#[test]
fn a_page_whose_cursor_stalls_is_refused() {
    let err = refused(Breach::StalledCursor);
    assert_names_the_page(&err, "rows ending at inode:3 with the cursor inode:2");
}

/// **(D3)** An empty page that carries a cursor is refused: an empty page is always terminal.
#[test]
fn an_empty_page_with_a_cursor_is_refused() {
    let err = refused(Breach::EmptyWithCursor);
    assert_names_the_page(&err, "an empty page with the cursor inode:2");
}
