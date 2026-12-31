//! **A listing page reads what the page needs, not the bucket** (issue #1328).
//!
//! ListObjects v1 and v2 over the production gateway and a metadata store that counts what it
//! returns: the directory entries it hands back and the object records it is asked for. Before
//! #1328 every request read all of both, whatever page it asked for. What is pinned, through HTTP:
//!
//! * a page reads its own keys and a small fixed number of others, wherever in the bucket it starts
//!   and however large the bucket is;
//! * entries outside `prefix` are not read, a group under `delimiter` is not read through, and
//!   small groups are read many to a call;
//! * a bucket of more keys than the store's scan cap lists completely, page by page;
//! * names with no published record are stepped over, a bounded window at a time, and count for
//!   nothing: not towards `max-keys`, not for `IsTruncated`, not as a common prefix;
//! * a damaged entry, record or name fails the request that needs it, and no other;
//! * a continuation token is past all its page returned, whatever `prefix` and `delimiter` the next
//!   request has;
//! * a page has a bounded time to be settled, however many quick reads it is made of, and one
//!   settled later is an error too;
//! * every answer is the one a listing gave when it read the whole bucket: some thousands of
//!   requests are held to that rule, written out as a model.
//!
//! Names and records are written straight to the store, so a bucket of thousands of keys, a name
//! with no record and a damaged value cost nothing to set up. The size of an object is its place
//! in the bucket, so a listed size says whose record was read.

#![forbid(unsafe_code)]
// wall-clock exempt (test crate): SigV4 request dates against a live in-process server use real
// wall time; nothing here mixes clock sources within one asserted lifecycle (#619).
// File scope (not per-site) is deliberate here: a test crate never ships, so no production
// lifecycle can acquire a mixed clock from it.
#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, DirentRecord, InodeRecord, InodeState};
use wyrd_gateway_core::ContainerGateway;
use wyrd_gateway_s3::sigv4::{format_amz_date, sign, Credentials};
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{
    CommitOutcome, MetadataStore, Result, ScanPage, ValueCeilingExceeded, WriteBatch,
    MAX_VALUE_BYTES,
};

const ROOT: u64 = 0;
const BUCKET: &str = "bkt";
const REGION: &str = "us-east-1";
/// How long one request may take before the test fails, so a listing that never ends does not hang
/// the suite.
const REQUEST_BOUND: Duration = Duration::from_secs(120);

/// The most entries, and the most records, a page may read beyond the keys it returns, in a
/// bucket where every name is a published object.
const BEYOND_THE_PAGE: usize = 4;
/// The most entries, and the most records, a page may read for each common prefix it returns.
const PER_PREFIX: usize = 32;
/// The most entries or records one call to the store may answer.
const WINDOW: usize = 1_000;
/// How long the gateway may take over one page before it answers an error.
const PAGE_BOUND: Duration = Duration::from_secs(60);
/// The most calls a page may make to step over some thousands of names, in one run or in many short
/// ones: far fewer than names.
const CALLS_FOR_THE_RUN: usize = 40;
/// The names that cannot be listed before each published key or group, where they come in short runs:
/// more than the windows of a `delimiter` page start with.
const STEPPED_OVER: usize = 64;
/// The most calls a page of 1,000 common prefixes may make over groups of fewer keys than
/// [`PER_PREFIX`]: far fewer than prefixes.
const CALLS_FOR_SMALL_GROUPS: usize = 120;
/// The calls that read one window: one for names, one for their records. Over larger groups each
/// prefix is a window of its own.
const CALLS_PER_WINDOW: usize = 2;

/// What the store returned since it was last asked.
#[derive(Debug, Default)]
struct Reads {
    /// Every directory entry returned, by its key, escaped so that no two keys look the same.
    entries: Vec<String>,
    /// How many object records were asked for.
    records: usize,
    /// The most entries one call returned, and the most records one call asked for.
    largest_call: usize,
    /// How many calls returned entries or were asked for records.
    calls: usize,
}

/// How long each read of the store takes, on a paused clock.
#[derive(Debug, Clone, Copy)]
enum Pace {
    /// It suspends its task meanwhile, as a read over a network does.
    Suspends(Duration),
    /// It holds its thread, as a read of a store in this process does.
    HoldsTheThread(Duration),
}

/// Redb, counting what it returns. A clone is a second handle on the same store and counts.
#[derive(Clone)]
struct Counting {
    inner: Arc<RedbMetadataStore>,
    reads: Arc<Mutex<Reads>>,
    /// Unset for a store as fast as it is.
    pace: Arc<OnceLock<Pace>>,
}

impl Counting {
    /// Let the time one read takes pass.
    async fn take_time(&self) {
        match self.pace.get() {
            None => {}
            Some(Pace::Suspends(time)) => tokio::time::sleep(*time).await,
            // The first poll moves the clock. Dropped there, it does not suspend.
            Some(Pace::HoldsTheThread(time)) => {
                let _ = tokio::time::advance(*time).now_or_never();
            }
        }
    }

    fn returned<'k>(&self, keys: impl IntoIterator<Item = &'k Vec<u8>>) {
        let entries: Vec<String> = keys
            .into_iter()
            .filter(|key| key.starts_with(b"dirent:"))
            .map(|key| key.escape_ascii().to_string())
            .collect();
        let mut reads = self.reads.lock().unwrap();
        reads.calls += 1;
        reads.largest_call = reads.largest_call.max(entries.len());
        reads.entries.extend(entries);
    }

    fn asked(&self, keys: &[&[u8]]) {
        let records = keys.iter().filter(|key| key.starts_with(b"inode:")).count();
        let mut reads = self.reads.lock().unwrap();
        reads.calls += usize::from(records > 0);
        reads.largest_call = reads.largest_call.max(records);
        reads.records += records;
    }
}

#[async_trait::async_trait]
impl MetadataStore for Counting {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.asked(&[key]);
        self.take_time().await;
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.asked(keys);
        self.take_time().await;
        self.inner.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.take_time().await;
        let rows = self.inner.scan(prefix).await?;
        self.returned(rows.iter().map(|(key, _)| key));
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.take_time().await;
        let page = self.inner.scan_page(prefix, after, limit).await;
        match &page {
            Ok((rows, _)) => self.returned(rows.iter().map(|(key, _)| key)),
            // A page with an oversized row on it is refused, and the refusal holds its rows.
            Err(fault) => {
                if let Some(refused) = fault.downcast_ref::<ValueCeilingExceeded>() {
                    let oversized = refused.oversized.iter().map(|row| &row.key);
                    self.returned(
                        refused
                            .admissible
                            .iter()
                            .map(|(key, _)| key)
                            .chain(oversized),
                    );
                }
            }
        }
        page
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

/// What the store holds for one name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Under {
    /// A published object.
    Object,
    /// An entry whose id has no record: what a torn write leaves.
    NoRecord,
    /// An entry whose record is not published yet.
    Unpublished,
    /// An entry that does not decode.
    DamagedEntry,
    /// An entry whose value is longer than the store returns.
    OversizedEntry,
    /// An entry whose record does not decode.
    DamagedRecord,
    /// An entry whose record is longer than the store returns.
    OversizedRecord,
}

fn credentials() -> Credentials {
    Credentials {
        access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
    }
}

/// The S3 front door over the production gateway and a counting store, on a loopback port. Dropping
/// it aborts the serving task, so no server, and no store behind it, outlives its test.
struct World {
    addr: SocketAddr,
    meta: Counting,
    server: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for World {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl World {
    /// A bucket holding `names`, over an in-memory redb. The size of an object is its index.
    async fn holding<N: AsRef<[u8]>>(names: impl IntoIterator<Item = (N, Under)>) -> Self {
        Self::over(RedbMetadataStore::in_memory().expect("redb"), names).await
    }

    async fn over<N: AsRef<[u8]>>(
        redb: RedbMetadataStore,
        names: impl IntoIterator<Item = (N, Under)>,
    ) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let meta = Counting {
            inner: Arc::new(redb),
            reads: Arc::default(),
            pace: Arc::default(),
        };
        let chunks = FsChunkStore::open(dir.path()).expect("fs store");
        let gateway = Gateway::new(meta.clone(), chunks, MemCoordination::new());
        gateway
            .create_container(BUCKET)
            .await
            .expect("create the bucket");
        let mut batch = WriteBatch::default();
        for (index, (name, under)) in names.into_iter().enumerate() {
            batch.puts.extend(rows_of(index, name.as_ref(), under));
        }
        let planted = meta.inner.commit(batch).await.expect("commit");
        assert_eq!(planted, CommitOutcome::Committed);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let s3 = S3Gateway::new(Arc::new(gateway), S3Config::new(vec![credentials()]));
        let server = tokio::spawn(async move { s3.serve(listener).await.expect("serve") });
        Self {
            addr,
            meta,
            server,
            _dir: dir,
        }
    }

    /// `GET /bkt?{query}`, signed: the status, the body, and what the store returned for it.
    async fn get(&self, query: &str) -> (u16, String, Reads) {
        *self.meta.reads.lock().unwrap() = Reads::default();
        let answered = tokio::time::timeout(REQUEST_BOUND, signed_get(self.addr, query)).await;
        let Ok((status, body)) = answered else {
            panic!("GET ?{query}: no answer within {REQUEST_BOUND:?}");
        };
        let reads = std::mem::take(&mut *self.meta.reads.lock().unwrap());
        let once: BTreeSet<_> = reads.entries.iter().collect();
        assert_eq!(
            once.len(),
            reads.entries.len(),
            "GET ?{query}: an entry was read twice"
        );
        assert!(
            reads.records <= reads.entries.len(),
            "GET ?{query}: asked for {} records under {} entries: one was read twice",
            reads.records,
            reads.entries.len()
        );
        (status, body, reads)
    }

    /// The page `query` asks for, and what the store returned for it.
    async fn page(&self, query: &str) -> (Page, Reads) {
        let (status, body, reads) = self.get(query).await;
        assert_eq!(status, 200, "GET ?{query}: {body}");
        (Page::parse(&body), reads)
    }

    /// Every page of the v2 listing `query` asks for, from its first to the last, each resumed from
    /// the token of the one before.
    async fn walk(&self, query: &str) -> Vec<(Page, Reads)> {
        let mut pages = vec![self.page(query).await];
        while let Some(token) = &pages[pages.len() - 1].0.token {
            assert!(pages.len() < 200, "the walk of ?{query} does not end");
            let next = format!("{query}&continuation-token={}", encoded(token));
            pages.push(self.page(&next).await);
        }
        pages
    }
}

/// The rows `name` has in the store: its entry, and its record where it has one. A name is bytes, as
/// a store holds it, so a damaged one can be planted too.
fn rows_of(index: usize, name: &[u8], under: Under) -> Vec<(Vec<u8>, Bytes)> {
    let id = 1_000_000 + index as u64;
    let entry = match under {
        Under::DamagedEntry => Bytes::from_static(b"not an entry"),
        Under::OversizedEntry => Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]),
        _ => metadata::encode(&DirentRecord { inode: id }),
    };
    let published = |state| {
        metadata::encode(&InodeRecord {
            size: index as u64,
            state,
            version: 1,
            ..Default::default()
        })
    };
    let record = match under {
        Under::Object => Some(published(InodeState::Committed)),
        Under::Unpublished => Some(published(InodeState::Pending)),
        Under::DamagedRecord => Some(Bytes::from_static(b"not a record")),
        Under::OversizedRecord => Some(Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1])),
        Under::NoRecord | Under::DamagedEntry | Under::OversizedEntry => None,
    };
    let mut entry_key = metadata::dirent_key(ROOT, &format!("{BUCKET}/"));
    entry_key.extend(name);
    let mut rows = vec![(entry_key, entry)];
    rows.extend(record.map(|record| (metadata::inode_key(id), record)));
    rows
}

/// A signed `GET /bkt?{query}` on a connection of its own: the status and the body.
async fn signed_get(addr: SocketAddr, query: &str) -> (u16, String) {
    let host = addr.to_string();
    let path = format!("/{BUCKET}");
    let date = format_amz_date(SystemTime::now());
    let creds = credentials();
    let signed = sign("GET", &path, query, &host, &date, b"", &creds, REGION, "s3");
    let request = format!(
        "GET {path}?{query} HTTP/1.1\r\nhost: {host}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
         x-amz-content-sha256: {}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        signed.authorization, signed.amz_date, signed.content_sha256,
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("send");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read");
    let raw = String::from_utf8(raw).expect("a UTF-8 answer");
    let (head, body) = raw.split_once("\r\n\r\n").expect("a header terminator");
    let status = head.split(' ').nth(1).expect("a status");
    // A document cut short on the wire must not be read as a short listing. A listing declares its
    // length; an error is sent in chunks, whose framing is left around the body.
    let header = |name: &str| {
        let mut fields = head.lines().filter_map(|line| line.split_once(':'));
        let field = fields.find(|(field, _)| field.eq_ignore_ascii_case(name));
        field.map(|(_, value)| value.trim())
    };
    match header("content-length") {
        Some(declared) => {
            let declared: usize = declared.parse().expect("a numeric content-length");
            assert_eq!(body.len(), declared, "a whole answer: {raw}");
        }
        None => {
            assert_eq!(header("transfer-encoding"), Some("chunked"), "{raw}");
            assert!(body.ends_with("\r\n0\r\n\r\n"), "a whole answer: {raw}");
        }
    }
    (status.parse().expect("a numeric status"), body.to_string())
}

/// `value` percent-encoded for a query.
fn encoded(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// One listing document. The keys of these tests hold nothing XML escapes.
#[derive(Debug, PartialEq, Eq)]
struct Page {
    /// The key and size of each `<Contents>`.
    contents: Vec<(String, u64)>,
    prefixes: Vec<String>,
    truncated: bool,
    token: Option<String>,
    next_marker: Option<String>,
}

impl Page {
    fn parse(body: &str) -> Self {
        let one = |text: &str, tag: &str| all(text, tag).into_iter().next();
        let page = Self {
            contents: all(body, "Contents")
                .iter()
                .map(|row| {
                    let size = one(row, "Size").expect("a size");
                    (one(row, "Key").expect("a key"), size.parse().expect("size"))
                })
                .collect(),
            prefixes: all(body, "CommonPrefixes")
                .iter()
                .map(|row| one(row, "Prefix").expect("a prefix"))
                .collect(),
            truncated: one(body, "IsTruncated").expect("IsTruncated") == "true",
            token: one(body, "NextContinuationToken"),
            next_marker: one(body, "NextMarker"),
        };
        if let Some(count) = one(body, "KeyCount") {
            assert_eq!(count, page.returned().to_string(), "KeyCount: {body}");
            assert_eq!(page.token.is_some(), page.truncated, "a way on: {body}");
        }
        page
    }

    fn returned(&self) -> usize {
        self.contents.len() + self.prefixes.len()
    }

    fn keys(&self) -> Vec<&str> {
        self.contents.iter().map(|(key, _)| key.as_str()).collect()
    }
}

/// The text of every `<{tag}>` element of `text`.
fn all(text: &str, tag: &str) -> Vec<String> {
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    text.split(open.as_str())
        .skip(1)
        .map(|rest| rest.split(close.as_str()).next().unwrap().to_string())
        .collect()
}

fn objects(names: impl IntoIterator<Item = String>) -> impl Iterator<Item = (String, Under)> {
    names.into_iter().map(|name| (name, Under::Object))
}

/// `count` names that cannot be listed: every other one has no record, the rest an unpublished one.
fn unlistable(
    count: usize,
    name: impl Fn(usize) -> String,
) -> impl Iterator<Item = (String, Under)> {
    (0..count).map(move |index| {
        let under = [Under::NoRecord, Under::Unpublished][index % 2];
        (name(index), under)
    })
}

fn assert_at_most(reads: &Reads, bound: usize, what: &str) {
    assert!(
        reads.entries.len() <= bound && reads.records <= bound,
        "{what}: read {} entries and {} records, over {bound}",
        reads.entries.len(),
        reads.records,
    );
}

/// The names stepped over were read in windows: none too large, and not a name at a time.
fn assert_in_windows(reads: &Reads, what: &str) {
    let Reads {
        largest_call,
        calls,
        ..
    } = reads;
    assert!(*largest_call <= WINDOW, "{what}: {largest_call} in a call");
    assert!(*calls <= CALLS_FOR_THE_RUN, "{what}: {calls} calls");
}

/// **(a)** A page of ten and one of 1,000, from the start, the middle and the end, by every way to
/// resume, in a bucket of 3,000 keys and in one four times the size: the same bound holds in both.
#[tokio::test]
async fn a_page_reads_its_own_names_and_a_few_more_in_any_bucket() {
    let name = |index: usize| format!("k{index:05}");
    for count in [3_000, 12_000] {
        let world = World::holding(objects((0..count).map(name))).await;
        let middle = count / 2;
        // The token a page that ends just before the middle hands out.
        let before = format!(
            "list-type=2&max-keys=1&start-after={}",
            name(middle.checked_sub(2).unwrap())
        );
        let (page, _) = world.page(&before).await;
        assert_eq!(page.keys(), [name(middle - 1)]);
        let token = encoded(&page.token.expect("a token"));

        for (resume, first) in [
            ("list-type=2".to_string(), 0),
            (format!("list-type=2&continuation-token={token}"), middle),
            (
                format!("list-type=2&start-after={}", name(middle - 1)),
                middle,
            ),
            (format!("marker={}", name(middle - 1)), middle),
            (
                format!("list-type=2&start-after={}", name(count - 11)),
                count - 10,
            ),
            (format!("marker={}", name(count - 5)), count - 4),
            (format!("marker={}", name(count - 1)), count),
        ] {
            // Ten keys, and S3's largest page, which takes more than one window.
            for size in [10, 1_000] {
                let query = format!("{resume}&max-keys={size}");
                let (page, reads) = world.page(&query).await;
                let last = count.min(first + size);
                let expected: Vec<_> = (first..last).map(|i| (name(i), i as u64)).collect();
                assert_eq!(page.contents, expected, "{count} keys, ?{query}");
                assert_eq!(page.truncated, last < count, "{count} keys, ?{query}");
                let what = format!("{count} keys, ?{query}");
                assert_at_most(&reads, size + BEYOND_THE_PAGE, &what);
                // The name that says whether more follows is read with the page, not after it.
                let most = CALLS_PER_WINDOW * (size + 1).div_ceil(WINDOW);
                assert!(reads.calls <= most, "{what}: {} calls", reads.calls);
            }
        }
    }
}

/// `max-keys=0` asks for nothing, so no name is read for it.
#[tokio::test]
async fn a_page_of_no_keys_reads_none() {
    let world = World::holding(objects((0..50).map(|i| format!("k{i}")))).await;

    let (page, reads) = world.page("list-type=2&max-keys=0").await;

    assert_eq!((page.returned(), page.truncated), (0, false));
    assert_at_most(&reads, 0, "max-keys=0");
}

/// **(b)** Only entries under the prefix are read, whatever sorts before and after it.
#[tokio::test]
async fn entries_outside_the_prefix_are_not_read() {
    let under = |group: &'static str, count| (0..count).map(move |i| format!("{group}{i:04}"));
    let names = under("a/", 2_000)
        .chain(under("m/", 20))
        .chain(under("z/", 2_000));
    let world = World::holding(objects(names)).await;

    for (query, returned) in [
        ("list-type=2&prefix=m/", 20),
        ("prefix=m/", 20),
        ("list-type=2&prefix=m/&max-keys=10", 10),
        ("list-type=2&prefix=m/&start-after=a/0100", 20),
        ("list-type=2&prefix=m/&start-after=m/0014", 5),
        ("list-type=2&prefix=m/&start-after=z/0100", 0),
        ("list-type=2&prefix=n/", 0),
    ] {
        let (page, reads) = world.page(query).await;
        assert_eq!(page.returned(), returned, "?{query}");
        assert_eq!(page.truncated, query.contains("max-keys"), "?{query}");
        let stray = reads
            .entries
            .iter()
            .find(|entry| !entry.starts_with("dirent:0/bkt/m/"));
        assert_eq!(stray, None, "?{query} read an entry outside its prefix");
        assert_at_most(&reads, returned + BEYOND_THE_PAGE, query);
    }
}

/// **(c)** A page of common prefixes over groups of 1,000 keys reads a few names of each group.
/// Each prefix is returned once over the whole walk, resumed by the v2 token, by the v1
/// `NextMarker` (the prefix itself), and by a token issued before #1328, which holds the last key
/// of the group.
#[tokio::test]
async fn a_page_of_common_prefixes_does_not_read_the_groups_through() {
    let group = |g: usize| format!("g{g:02}/");
    let keys = (0..30).flat_map(|g| (0..1_000).map(move |k| format!("g{g:02}/{k:03}")));
    let world = World::holding(objects(keys)).await;
    let every: Vec<String> = (0..30).map(group).collect();

    for size in [1, 10, 1_000] {
        let pages = world
            .walk(&format!("list-type=2&delimiter=/&max-keys={size}"))
            .await;
        let mut walked = Vec::new();
        for (page, reads) in pages {
            assert!(page.contents.is_empty(), "{page:?}");
            // One more prefix than the page returns is looked for, to know whether there is one.
            let bound = (page.returned() + 1) * PER_PREFIX;
            assert_at_most(&reads, bound, &format!("a page of {size} prefixes"));
            walked.extend(page.prefixes);
        }
        assert_eq!(walked, every, "in pages of {size}");
    }

    let mut walked = Vec::new();
    let mut marker = String::new();
    loop {
        let query = format!("delimiter=/&max-keys=7&marker={}", encoded(&marker));
        let (page, reads) = world.page(&query).await;
        assert_at_most(&reads, (page.returned() + 1) * PER_PREFIX, &query);
        walked.extend(page.prefixes.clone());
        assert_eq!(page.next_marker.is_some(), page.truncated, "?{query}");
        let Some(next) = page.next_marker else { break };
        assert_eq!(Some(&next), page.prefixes.last(), "the prefix itself");
        marker = next;
    }
    assert_eq!(walked, every, "by NextMarker");

    // `g04/999`, as the token of a page ending with `g04/` held it.
    let (page, _) = world
        .page("list-type=2&delimiter=/&max-keys=2&continuation-token=ZzA0Lzk5OQ%3D%3D")
        .await;
    assert_eq!(page.prefixes, ["g05/", "g06/"], "a token of the old kind");
}

/// **(c)** The calls are bounded too, as they are made one after the other. Over groups smaller
/// than the bound on names per prefix, a page of 1,000 common prefixes reads many groups in one
/// call, up to the last size below it. Over larger ones it makes one pair of calls a group.
#[tokio::test]
async fn a_page_of_common_prefixes_takes_few_calls() {
    for size in [1, 2, 7, 8, 20, PER_PREFIX - 1, PER_PREFIX, 100] {
        let keys = (0..1_010).flat_map(|g| (0..size).map(move |k| format!("g{g:04}/{k:03}")));
        let world = World::holding(objects(keys)).await;

        let (page, reads) = world.page("list-type=2&delimiter=/").await;

        assert_eq!((page.prefixes.len(), page.truncated), (1_000, true));
        let what = format!("groups of {size}");
        assert_at_most(&reads, (1_000 + 1) * PER_PREFIX, &what);
        let most = if size < PER_PREFIX {
            CALLS_FOR_SMALL_GROUPS
        } else {
            (1_000 + 1) * CALLS_PER_WINDOW
        };
        let calls = reads.calls;
        assert!(calls <= most, "{what}: {calls} calls, over {most}");
    }
}

/// **(c)** and **(e)** With a `delimiter`, names that cannot be listed do not hold the windows down,
/// between two keys or inside a group whose only published key is its last: a page over a bucket
/// where one name in 65 is published takes as few calls as one over a single run of them.
#[tokio::test]
async fn names_stepped_over_do_not_keep_a_delimited_page_in_small_windows() {
    let stride = STEPPED_OVER + 1;
    for joint in ["", "/"] {
        let name = |index: usize| format!("k{:03}{joint}{:02}", index / stride, index % stride);
        let names = (0..200 * stride).map(|index| {
            let under = if index % stride == STEPPED_OVER {
                Under::Object
            } else {
                Under::NoRecord
            };
            (name(index), under)
        });
        let world = World::holding(names).await;

        let query = "list-type=2&delimiter=/&max-keys=100";
        let (page, reads) = world.page(query).await;

        let what = format!("{:?}, ?{query}", name(0));
        assert_eq!((page.returned(), page.truncated), (100, true), "{what}");
        assert_at_most(&reads, (100 + 1) * stride + WINDOW, &what);
        assert_in_windows(&reads, &what);
    }
}

/// **(c)** and **(e)** What a page steps over does not let it read the next group through either:
/// beyond the names stepped over, it reads [`PER_PREFIX`] names for each prefix and two for each
/// of those.
#[tokio::test]
async fn names_stepped_over_do_not_let_a_page_read_the_groups_through() {
    let names = (0..20).flat_map(|g| {
        let group = objects((0..1_000).map(move |k| format!("g{g:02}/{k:03}")));
        unlistable(STEPPED_OVER, move |k| format!("g{g:02}-{k:02}")).chain(group)
    });
    let world = World::holding(names).await;

    let (page, reads) = world.page("list-type=2&delimiter=/&max-keys=10").await;

    assert_eq!((page.prefixes.len(), page.truncated), (10, true));
    let bound = (10 + 1) * (PER_PREFIX + 3 * STEPPED_OVER);
    assert_at_most(&reads, bound, "groups behind names stepped over");
}

/// With a `delimiter` that no key holds, a page still reads its own keys and a few more: that a
/// name could open a group is no reason to read as if each one did.
#[tokio::test]
async fn a_delimiter_costs_nothing_where_no_key_holds_it() {
    let world = World::holding(objects((0..3_000).map(|i| format!("k{i:04}")))).await;

    for size in [1, 10, 1_000] {
        let query = format!("list-type=2&delimiter=/&max-keys={size}&start-after=k0100");
        let (page, reads) = world.page(&query).await;
        assert_eq!((page.returned(), page.truncated), (size, true), "?{query}");
        assert_at_most(&reads, size + BEYOND_THE_PAGE, &query);
    }
}

/// Keys and groups of every size in one listing: the bound holds for the entries of both kinds
/// together, and nothing is lost where a window ends inside a group.
#[tokio::test]
async fn keys_among_groups_of_any_size_are_listed_once_within_the_bound() {
    let mut names = Vec::new();
    let mut every = Vec::new();
    for (place, size) in [0, 1, 40, 0, 0, 2, 3, 0, 1_500, 0, 7, 8, 9]
        .into_iter()
        .cycle()
        .take(130)
        .enumerate()
    {
        let name = format!("{place:03}");
        if size == 0 {
            names.push(name.clone());
            every.push(name);
        } else {
            names.extend((0..size).map(|key| format!("{name}/{key:04}")));
            every.push(format!("{name}/"));
        }
    }
    let world = World::holding(objects(names)).await;

    for size in [1, 9, 50, 1_000] {
        let pages = world
            .walk(&format!("list-type=2&delimiter=/&max-keys={size}"))
            .await;
        let mut walked = Vec::new();
        for (page, reads) in pages {
            let bound = (page.returned() + 1) * PER_PREFIX;
            assert_at_most(&reads, bound, &format!("a page of {size}"));
            let mut entries: Vec<String> = page.keys().into_iter().map(String::from).collect();
            entries.extend(page.prefixes);
            entries.sort();
            walked.extend(entries);
        }
        assert_eq!(walked, every, "in pages of {size}");
    }
}

/// **(d)** A bucket of more keys than the store's scan cap, which a whole-bucket scan refuses, is
/// listed page by page: every key once, in order. The cap also cuts the store's own pages short,
/// below the page asked for.
#[tokio::test]
async fn a_bucket_past_the_scan_cap_lists_completely() {
    let name = |index: usize| format!("k{index:03}");
    let redb = RedbMetadataStore::in_memory().expect("redb");
    let world = World::over(redb.with_scan_cap(100), objects((0..750).map(name))).await;
    let every: Vec<_> = (0..750).map(|i| (name(i), i as u64)).collect();

    let past_the_cap = world.meta.inner.scan(b"dirent:").await;
    assert!(past_the_cap.is_err(), "the bucket is past the cap");

    for size in [30, 250, 1_000] {
        let pages = world.walk(&format!("list-type=2&max-keys={size}")).await;
        assert_eq!(pages.len(), 750_usize.div_ceil(size), "pages of {size}");
        let walked: Vec<_> = pages
            .into_iter()
            .flat_map(|(page, _)| page.contents)
            .collect();
        assert_eq!(walked, every, "in pages of {size}");
    }
}

/// **(e)** Ten published keys and then 2,500 names that cannot be listed. The page of ten says it
/// is the last when nothing follows them, and that there is more when one published key does; the
/// next page is that key. The run is read a window at a time, and nothing is read past the window
/// that key is in.
#[tokio::test]
async fn a_run_of_unlistable_names_counts_for_nothing() {
    let run = || {
        objects((0..10).map(|i| format!("a{i}"))).chain(unlistable(2_500, |i| format!("m{i:04}")))
    };
    let ten: Vec<_> = (0..10).map(|i| (format!("a{i}"), i)).collect();

    let world = World::holding(run()).await;
    for query in [
        "list-type=2&max-keys=10",
        "max-keys=10",
        "list-type=2&max-keys=11",
        "list-type=2",
    ] {
        let (page, reads) = world.page(query).await;
        assert_eq!(page.contents, ten, "?{query}");
        assert!(!page.truncated, "?{query}: nothing follows");
        assert_in_windows(&reads, query);
    }

    let more = objects((0..5_000).map(|i| format!("z{i:04}")));
    let world = World::holding(run().chain(more)).await;
    let (page, reads) = world.page("list-type=2&max-keys=10").await;
    assert_eq!(page.contents, ten);
    assert!(page.truncated, "a published key follows");
    assert_in_windows(&reads, "a key past the run");
    assert_at_most(&reads, 10 + 2_500 + WINDOW, "up to the window of z0000");
    let next = encoded(&page.token.expect("a token"));
    let (page, _) = world
        .page(&format!("list-type=2&max-keys=1&continuation-token={next}"))
        .await;
    assert_eq!(page.contents, [("z0000".to_string(), 2_510)]);
}

/// **(e)** A group of names that cannot be listed is no common prefix, and does not make a page
/// before it truncated. One whose only published key is its last is, once.
#[tokio::test]
async fn a_group_is_listed_only_for_a_published_key() {
    let world = World::holding(
        objects(["a".to_string()])
            .chain(unlistable(2_500, |i| format!("b/{i:04}")))
            .chain(unlistable(2_500, |i| format!("c/{i:04}")))
            .chain(objects(["c/last".to_string(), "d".to_string()]))
            .chain(unlistable(1_200, |i| format!("e/{i:04}"))),
    )
    .await;

    let (page, reads) = world.page("list-type=2&delimiter=/").await;
    assert_eq!(page.keys(), ["a", "d"]);
    assert_eq!(page.prefixes, ["c/"]);
    assert!(!page.truncated, "e/ holds nothing to list");
    assert!(reads.largest_call <= WINDOW, "{}", reads.largest_call);

    let pages = world.walk("list-type=2&delimiter=/&max-keys=1").await;
    let shown: Vec<_> = pages
        .iter()
        .map(|(page, _)| (page.keys(), page.prefixes.join(","), page.truncated))
        .collect();
    assert_eq!(
        shown,
        [
            (vec!["a"], String::new(), true),
            (vec![], "c/".to_string(), true),
            (vec!["d"], String::new(), false),
        ]
    );
}

/// **(f)** A damaged entry or record, undecodable or past the length the store returns, fails the
/// request whose page needs it and no other. It is needed when it is on the page, or when only it
/// can say whether anything follows the page. It is not when it is outside the prefix, past the
/// key that settles the page, or in a group already known to have a published key.
#[tokio::test]
async fn damage_fails_the_request_that_needs_it_and_no_other() {
    for damage in [
        Under::DamagedEntry,
        Under::OversizedEntry,
        Under::DamagedRecord,
        Under::OversizedRecord,
    ] {
        // The names without a record make the walk read a window past `f`, over the damage at `g`.
        let world = World::holding(
            objects(["a/1", "a/2", "b"].map(String::from))
                .chain(unlistable(4, |i| format!("c{i}")))
                .chain(objects(["f".to_string()]))
                .chain([("g".to_string(), damage)])
                .chain(objects(["h", "z/1"].map(String::from)))
                .chain([("z/2".to_string(), damage)])
                .chain(objects(["z/3", "zz"].map(String::from))),
        )
        .await;

        for (query, keys) in [
            ("list-type=2&prefix=a/", vec!["a/1", "a/2"]),
            ("list-type=2&max-keys=2", vec!["a/1", "a/2"]),
            ("list-type=2&max-keys=3", vec!["a/1", "a/2", "b"]),
            ("max-keys=3", vec!["a/1", "a/2", "b"]),
            ("list-type=2&prefix=h", vec!["h"]),
            ("list-type=2&start-after=g&max-keys=1", vec!["h"]),
            // `zz` follows damage that is passed over: it is not lost with it.
            ("list-type=2&start-after=g&delimiter=/", vec!["h", "zz"]),
            ("list-type=2&start-after=z/2", vec!["z/3", "zz"]),
        ] {
            let (page, _) = world.page(query).await;
            assert_eq!(page.keys(), keys, "{damage:?}: ?{query}");
        }
        let (page, _) = world.page("list-type=2&start-after=g&delimiter=/").await;
        assert_eq!(page.prefixes, ["z/"], "{damage:?}: z/1 settles the group");

        for query in [
            "list-type=2",
            "",
            "list-type=2&prefix=g",
            "list-type=2&prefix=z/",
            "list-type=2&start-after=b",
            // `f` is the page, and what follows it is damaged: whether the page is the last
            // cannot be told.
            "list-type=2&max-keys=1&start-after=b",
            "list-type=2&max-keys=4",
            "list-type=2&start-after=z/1",
            "list-type=2&start-after=h&max-keys=1",
        ] {
            let (status, body, _) = world.get(query).await;
            assert_eq!(status, 500, "{damage:?}: ?{query}: {body}");
            assert_eq!(all(&body, "Code"), ["InternalError"], "{damage:?}: {body}");
        }
    }
}

/// **(f)** Nothing in a group fails a page once the group is listed, or resumed past. That holds
/// wherever in the group it sorts: a name that goes on after the byte 0xFF, which no text holds,
/// sorts past any cursor made of the group and more text. The key right after the group is still
/// listed.
#[tokio::test]
async fn damage_in_a_group_that_is_dealt_with_fails_no_page() {
    let in_group = |rest: &[u8]| [b"b/", rest].concat();
    for damage in [
        Under::Object,
        Under::NoRecord,
        Under::DamagedEntry,
        Under::OversizedEntry,
        Under::DamagedRecord,
        Under::OversizedRecord,
    ] {
        let raw = [&b"\x80"[..], b"\xFF", b"\xFFx", b"\xFF\xFF"].map(in_group);
        // More of them than the window that meets `b/1` can hold, and than the next one.
        let run = (0..200).map(|last| in_group(&[0xFF, b'y', last]));
        let text = ["a", "b/1", "b0", "c"].map(|name| (name.as_bytes().to_vec(), Under::Object));
        let names = raw.into_iter().chain(run).map(|name| (name, damage));
        let world = World::holding(names.chain(text)).await;

        for (query, entries) in [
            ("list-type=2&delimiter=/", &["a", "b/", "b0", "c"][..]),
            ("delimiter=/", &["a", "b/", "b0", "c"]),
            ("list-type=2&delimiter=/&start-after=b/", &["b0", "c"]),
            ("list-type=2&delimiter=/&start-after=b/1", &["b0", "c"]),
            ("delimiter=/&marker=b/", &["b0", "c"]),
        ] {
            let (page, _) = world.page(query).await;
            assert_eq!(in_order(&page), entries, "{damage:?}: ?{query}");
            assert!(!page.truncated, "{damage:?}: ?{query}");
        }

        let pages = world.walk("list-type=2&delimiter=/&max-keys=1").await;
        let walked: Vec<_> = pages.iter().map(|(page, _)| in_order(page)).collect();
        assert_eq!(walked, [["a"], ["b/"], ["b0"], ["c"]], "{damage:?}");
        let token = encoded(pages[1].0.token.as_ref().expect("a token"));
        for (rest, entries) in [
            ("", &["b0", "c"][..]),
            ("&delimiter=/", &["b0", "c"]),
            // `b0` is in the group `b` too, and the token is past a name of it.
            ("&delimiter=b", &["c"]),
            ("&prefix=b", &["b0"]),
            ("&prefix=b/", &[]),
        ] {
            let query = format!("list-type=2&continuation-token={token}{rest}");
            let (page, _) = world.page(&query).await;
            assert_eq!(in_order(&page), entries, "{damage:?}: ?{query}");
        }

        // Asked for by name, the group's names are needed.
        let (status, body, _) = world.get("list-type=2&prefix=b/").await;
        let expected = if damage == Under::NoRecord { 200 } else { 500 };
        assert_eq!(status, expected, "{damage:?}: {body}");
    }
}

/// **(f)** A published object whose name is not text is damage too, on the page that would list it
/// by that name. No request can name it or resume after it, so a page that listed it under a
/// made-up name could be followed by itself for ever. Where only its group is listed, or nothing is
/// published under it, its name is not needed.
#[tokio::test]
async fn an_object_whose_name_is_not_text_fails_only_the_page_it_would_be_on() {
    let world = World::holding([
        (&b"a/1"[..], Under::Object),
        (b"b\xFF", Under::Object),
        (b"c\xFF", Under::Unpublished),
        (b"d/\xFFx", Under::Object),
        (b"z", Under::Object),
    ])
    .await;

    let (page, _) = world.page("list-type=2&prefix=a/").await;
    assert_eq!(page.keys(), ["a/1"]);
    let (page, _) = world.page("list-type=2&prefix=c").await;
    assert_eq!(page.keys(), [""; 0]);
    let (page, _) = world.page("list-type=2&delimiter=/&start-after=c").await;
    assert_eq!(
        (page.keys(), &page.prefixes[..]),
        (vec!["z"], &["d/".to_string()][..])
    );

    // It is a key past the page, and then the next page's.
    let (page, _) = world.page("list-type=2&max-keys=1").await;
    assert_eq!((page.keys(), page.truncated), (vec!["a/1"], true));
    let next = encoded(&page.token.expect("a token"));
    for query in [
        &format!("list-type=2&max-keys=1&continuation-token={next}"),
        "list-type=2",
        "list-type=2&start-after=c",
        "list-type=2&prefix=d/",
    ] {
        let (status, body, _) = world.get(query).await;
        assert_eq!(status, 500, "?{query}: {body}");
        assert_eq!(all(&body, "Code"), ["InternalError"], "?{query}: {body}");
    }
}

/// **The whole page is bounded in time, not each of its reads.** Every read of a run of 2,500 names
/// that cannot be listed is quick beside the bound. Where they are settled within it together, the
/// page is exact. Where they are not, the request fails at the bound, and never answers a page
/// that guesses what follows it. One read that never ends is bounded too.
///
/// The clock is paused and only the store's reads move it, so no request here has a time bound of
/// the test's own.
#[tokio::test(start_paused = true)]
async fn a_page_of_many_quick_reads_ends_at_its_time_bound() {
    let second = Duration::from_secs(1);
    for (pace, settled) in [
        (Pace::Suspends(second), true),
        (Pace::HoldsTheThread(second), true),
        (Pace::Suspends(5 * second), false),
        (Pace::HoldsTheThread(5 * second), false),
        (Pace::Suspends(10_000 * second), false),
    ] {
        let run = unlistable(2_500, |i| format!("m{i:04}"));
        let world = World::holding(objects(["a".to_string()]).chain(run)).await;
        world.meta.pace.set(pace).expect("one pace a world");

        let started = tokio::time::Instant::now();
        let (status, body) = signed_get(world.addr, "list-type=2&max-keys=1").await;
        let took = started.elapsed();

        if settled {
            assert_eq!(status, 200, "{pace:?}: {body}");
            let page = Page::parse(&body);
            assert_eq!(
                (page.keys(), page.truncated),
                (vec!["a"], false),
                "{pace:?}"
            );
            assert!(took < PAGE_BOUND, "{pace:?}: {took:?}");
        } else {
            assert_eq!(status, 500, "{pace:?}, after {took:?}: {body}");
            assert_eq!(all(&body, "Code"), ["InternalError"], "{pace:?}: {body}");
            // A read that holds the thread is not cut short: the window it is in ends first, and
            // the timer is looked at only between two windows, so one more may start.
            let late = match pace {
                Pace::Suspends(_) => second,
                Pace::HoldsTheThread(time) => 4 * time,
            };
            assert!(
                (PAGE_BOUND..=PAGE_BOUND + late).contains(&took),
                "{pace:?}: ended after {took:?}"
            );
        }
    }
}

/// **A page settled too late is no answer.** Three reads settle a page of one key: the bucket,
/// the name and its record. Where the last of them ends at the time bound or past it, the request
/// fails like one that is still reading then, though nothing is left to read. A read that holds the
/// thread is the case that needs a rule of its own: no timer runs until it is over, and by then the
/// page is there.
#[tokio::test(start_paused = true)]
async fn a_page_settled_at_its_time_bound_or_later_is_an_error() {
    for (seconds, settled) in [(19, true), (20, false), (21, false), (3_600, false)] {
        let read = Duration::from_secs(seconds);
        for pace in [Pace::Suspends(read), Pace::HoldsTheThread(read)] {
            let world = World::holding(objects(["a".to_string()])).await;
            world.meta.pace.set(pace).expect("one pace a world");

            let started = tokio::time::Instant::now();
            let (status, body) = signed_get(world.addr, "list-type=2").await;
            let took = started.elapsed();

            if settled {
                assert_eq!(status, 200, "{pace:?}: {body}");
                assert_eq!(Page::parse(&body).keys(), ["a"], "{pace:?}");
                assert_eq!(took, 3 * read, "{pace:?}: three reads and no more");
            } else {
                assert_eq!(status, 500, "{pace:?}, after {took:?}: {body}");
                assert_eq!(all(&body, "Code"), ["InternalError"], "{pace:?}: {body}");
            }
        }
    }
}

/// What a listing answers, by the rule it followed while it read the whole bucket: the listable
/// names under `prefix` in order, each rolled up to the first `delimiter` past the prefix; one
/// entry for each roll-up; and only the entries after the resume point. A page is the first of
/// these, and is truncated when they are more than it holds.
fn every_entry(
    names: &[(&str, Under)],
    prefix: &str,
    delimiter: &str,
    resume: &str,
) -> Vec<String> {
    let mut sorted: Vec<&str> = names
        .iter()
        .filter(|(_, under)| *under == Under::Object)
        .map(|(name, _)| *name)
        .collect();
    sorted.sort_unstable();
    let mut entries: Vec<String> = sorted
        .iter()
        .filter_map(|name| Some((name, name.strip_prefix(prefix)?)))
        .map(|(name, rest)| match rest.split_once(delimiter) {
            Some((group, _)) if !delimiter.is_empty() => format!("{prefix}{group}{delimiter}"),
            _ => (*name).to_string(),
        })
        .filter(|entry| resume.is_empty() || entry.as_str() > resume)
        .collect();
    entries.dedup();
    entries
}

/// A small bucket of awkward names.
const AWKWARD: [(&str, Under); 19] = [
    ("a", Under::Object),
    ("a.b", Under::Object),
    ("a/", Under::Object),
    ("a/1", Under::Object),
    ("a/1/x", Under::NoRecord),
    ("a/1/y", Under::Object),
    ("a/2", Under::Unpublished),
    // The first byte past every key of `a/`: a resume past the group must not pass it too.
    ("a0", Under::Object),
    ("a01", Under::Object),
    ("b/1", Under::NoRecord),
    ("b/2", Under::Unpublished),
    ("c//1", Under::Object),
    ("c/1", Under::Object),
    // The last character there is, and more: past any one character added to `c/`.
    ("c/\u{10FFFF}z", Under::Object),
    ("d", Under::Unpublished),
    ("é/1", Under::Object),
    ("é/2", Under::Object),
    ("ê", Under::Object),
    ("\u{10FFFF}", Under::Object),
];

/// The prefixes and delimiters the awkward names are listed by, every one with every other.
const PREFIXES: [&str; 8] = ["", "a", "a/", "a/1", "b", "c/", "é/", "zz"];
const DELIMITERS: [&str; 5] = ["", "/", "1", "a/", "é"];

/// **Every answer is the one it was.** The awkward names, asked every combination of prefix,
/// delimiter, resume point and page size, in v1 and v2, and walked to their end by token and by
/// marker. Each answer is held to [`every_entry`].
#[tokio::test]
async fn every_listing_answers_what_it_did_when_it_read_the_whole_bucket() {
    let names = AWKWARD;
    let world = World::holding(names).await;
    let resumes = names.iter().map(|(name, _)| *name).chain([
        "",
        "0",
        "a/1/",
        "a/~",
        "b/",
        "c/",
        "é",
        "é/",
        "\u{10FFFF}~",
    ]);

    let mut asked = 0;
    for resume in resumes {
        for prefix in PREFIXES {
            for delimiter in DELIMITERS {
                let entries = every_entry(&names, prefix, delimiter, resume);
                let base = format!(
                    "prefix={}&delimiter={}",
                    encoded(prefix),
                    encoded(delimiter)
                );
                for size in [1, 2, 3, 1_000] {
                    let shown = &entries[..size.min(entries.len())];
                    let last = shown.last().filter(|_| entries.len() > size);
                    let query = format!("{base}&max-keys={size}&marker={}", encoded(resume));
                    let (page, _) = world.page(&query).await;
                    assert_eq!(in_order(&page), shown, "?{query}");
                    assert_eq!(page.truncated, last.is_some(), "?{query}");
                    let marker = last.filter(|_| !delimiter.is_empty());
                    assert_eq!(page.next_marker.as_ref(), marker, "?{query}");
                    asked += 1;
                }
                let query = format!("list-type=2&{base}&max-keys=2");
                let walked = match resume {
                    "" => world.walk(&query).await,
                    after => {
                        world
                            .walk(&format!("{query}&start-after={}", encoded(after)))
                            .await
                    }
                };
                let pages = walked.iter().map(|(page, _)| in_order(page));
                let expected: Vec<_> = entries.chunks(2).map(<[String]>::to_vec).collect();
                if expected.is_empty() {
                    assert_eq!(pages.collect::<Vec<_>>(), [Vec::<String>::new()]);
                } else {
                    assert_eq!(pages.collect::<Vec<_>>(), expected, "?{query} {resume:?}");
                }
                asked += walked.len();
            }
        }
    }
    assert!(asked > 5_000, "{asked} requests");
}

/// **A token is past what its page returned, whatever the next request asks for.** A client that
/// drops `delimiter` or changes `prefix` between two pages is listed no key of a common prefix it
/// already has, and every name after it. Every token the awkward names give is followed under
/// every prefix and delimiter, and held to the token of before #1328: the last key its page
/// consumed.
#[tokio::test]
async fn a_token_never_lists_its_page_again_under_another_prefix_or_delimiter() {
    let world = World::holding(AWKWARD).await;

    // `c/` holds a key past `c/` and any one character.
    let first = "list-type=2&delimiter=/&max-keys=1&start-after=b";
    let (page, _) = world.page(first).await;
    assert_eq!(page.prefixes, ["c/"]);
    let token = encoded(&page.token.expect("a token"));
    let next = format!("list-type=2&prefix=c/&continuation-token={token}");
    let (page, _) = world.page(&next).await;
    assert_eq!(page.keys(), [""; 0], "keys of `c/` listed again");

    let mut tokens = BTreeMap::new();
    for prefix in PREFIXES {
        for delimiter in DELIMITERS {
            let base = format!(
                "list-type=2&max-keys=1&prefix={}&delimiter={}",
                encoded(prefix),
                encoded(delimiter)
            );
            for (page, _) in world.walk(&base).await {
                let Some(token) = page.token.clone() else {
                    continue;
                };
                let last_key = match (&page.keys()[..], &page.prefixes[..]) {
                    ([key], []) => (*key).to_string(),
                    ([], [group]) => every_entry(&AWKWARD, group, "", "").pop().unwrap(),
                    _ => panic!("one entry a page: {:?}", page.contents),
                };
                tokens.insert(token, last_key);
            }
        }
    }

    for (token, last_key) in tokens {
        for prefix in PREFIXES {
            for delimiter in DELIMITERS {
                let query = format!(
                    "list-type=2&prefix={}&delimiter={}&continuation-token={}",
                    encoded(prefix),
                    encoded(delimiter),
                    encoded(&token)
                );
                let (page, _) = world.page(&query).await;
                let entries = every_entry(&AWKWARD, prefix, delimiter, &last_key);
                assert_eq!(in_order(&page), entries, "past {last_key:?}: ?{query}");
            }
        }
    }
}

/// A token no page gave out is refused, never read as a listing's start or its end.
#[tokio::test]
async fn a_token_that_names_no_resume_point_is_refused() {
    let world = World::holding(objects(["a".to_string()])).await;

    // Base64 of the byte 0xFF alone, of `a`, 0xFF and `b`, and of 0x80 and 0xFF.
    for token in ["/w==", "Yf9i", "gP8="] {
        let query = format!("list-type=2&continuation-token={}", encoded(token));
        let (status, body, _) = world.get(&query).await;
        assert_eq!(status, 400, "?{query}: {body}");
        assert_eq!(all(&body, "Code"), ["InvalidArgument"], "{body}");
    }
}

/// The entries of a page, keys and prefixes together, in the order the listing met them.
fn in_order(page: &Page) -> Vec<String> {
    let mut entries: Vec<String> = page.keys().into_iter().map(String::from).collect();
    entries.extend(page.prefixes.iter().cloned());
    entries.sort();
    entries
}
