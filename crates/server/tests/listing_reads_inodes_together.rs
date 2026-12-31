//! **A listing reads its objects' records together** (issue #1328, ADR-0051).
//!
//! `Gateway::list_container` reads a window of a bucket's names and then needs each object's
//! record for its size, ETag and modified time. It reads them with one `MetadataStore::get_many`
//! for each window (`read::read_inodes`), where it made one `get` per object. These tests pin,
//! through the production gateway:
//!
//! * the calls: one page of names, one multi-key read, no `get` per object, and no multi-key read
//!   for an empty bucket; a page of more names than one read may ask for is read a window at a
//!   time, and the bucket is never scanned whole;
//! * each key is listed with its own object's metadata, including when a name in the middle has
//!   no record under it or one that is not published: that name is left out, as before, and
//!   the names after it do not move up into its place;
//! * a store answer that cannot be paired with the names fails the listing.
//!
//! How much of a bucket a page reads is `listing_page_reads_are_bounded.rs`.

#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, DirentRecord, InodeRecord, InodeState};
use wyrd_gateway_core::{ContainerGateway, ListedObject, ListingEntry, ListingRequest};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch, GET_MANY_CAP};

const ROOT: u64 = 0;
const BUCKET: &str = "bkt";
/// The objects, in key order. Each has a length of its own, so a size says whose record it is.
const OBJECTS: [(&str, &[u8]); 5] = [
    ("a", b"1"),
    ("b", b"22"),
    ("c", b"333"),
    ("d", b"4444"),
    ("e", b"55555"),
];

#[derive(Default)]
struct Calls {
    gets: Vec<Vec<u8>>,
    /// Whole-namespace scans.
    scans: usize,
    /// How many names each `scan_page` returned, in call order.
    pages: Vec<usize>,
    /// How many keys each `get_many` asked for, in call order.
    get_manys: Vec<usize>,
}

/// Redb, counting the calls it is sent. A clone is a second handle on the same store and counts.
#[derive(Clone)]
struct Counting {
    inner: Arc<RedbMetadataStore>,
    calls: Arc<Mutex<Calls>>,
    /// Answer a `get_many` with the values of the keys that are present only: the positional
    /// contract, broken.
    leaves_absent_keys_out: bool,
}

#[async_trait::async_trait]
impl MetadataStore for Counting {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.calls.lock().unwrap().gets.push(key.to_vec());
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.calls.lock().unwrap().get_manys.push(keys.len());
        let mut answer = self.inner.get_many(keys).await?;
        if self.leaves_absent_keys_out {
            answer.retain(Option::is_some);
        }
        Ok(answer)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.calls.lock().unwrap().scans += 1;
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await?;
        self.calls.lock().unwrap().pages.push(page.0.len());
        Ok(page)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.inner.commit(batch).await
    }
}

struct World {
    gateway: Gateway<Counting, FsChunkStore, MemCoordination>,
    meta: Counting,
    _dir: tempfile::TempDir,
}

impl World {
    /// A gateway over a bucket holding `objects`, its store's call counts at zero.
    async fn holding(objects: &[(&str, &[u8])], leaves_absent_keys_out: bool) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let meta = Counting {
            inner: Arc::new(RedbMetadataStore::in_memory().expect("redb")),
            calls: Arc::default(),
            leaves_absent_keys_out,
        };
        let chunks = FsChunkStore::open(dir.path()).expect("fs store");
        let gateway = Gateway::new(meta.clone(), chunks, MemCoordination::new());
        gateway
            .create_container(BUCKET)
            .await
            .expect("create the bucket");
        for (key, bytes) in objects {
            gateway
                .put_object(&format!("{BUCKET}/{key}"), bytes)
                .await
                .unwrap_or_else(|err| panic!("put {key}: {err}"));
        }
        *meta.calls.lock().unwrap() = Calls::default();
        Self {
            gateway,
            meta,
            _dir: dir,
        }
    }

    /// The whole bucket, as one page with room for all of it.
    async fn list(&self) -> Result<Vec<ListedObject>> {
        let request = ListingRequest {
            limit: usize::MAX,
            ..Default::default()
        };
        let page = self.gateway.list_container(BUCKET, request).await?;
        let page = page.expect("the bucket exists");
        assert!(!page.more, "nothing follows a page of the whole bucket");
        let objects = page.entries.into_iter().map(|entry| match entry {
            ListingEntry::Object(object) => object,
            ListingEntry::Group(name) => panic!("nothing was rolled up, and yet {name}"),
        });
        Ok(objects.collect())
    }

    /// The key of the record `key`'s name binds.
    async fn record_key(&self, key: &str) -> Vec<u8> {
        let name = metadata::dirent_key(ROOT, &format!("{BUCKET}/{key}"));
        let dirent = self
            .meta
            .inner
            .get(&name)
            .await
            .expect("read the name")
            .unwrap_or_else(|| panic!("{key} is bound"));
        let dirent: DirentRecord = metadata::decode(&dirent).expect("a dirent");
        metadata::inode_key(dirent.inode)
    }

    /// Remove the record under `key`'s name, leaving the name: what a torn write leaves.
    async fn remove_record(&self, key: &str) {
        let batch = WriteBatch {
            deletes: vec![self.record_key(key).await],
            ..Default::default()
        };
        let removed = self.meta.inner.commit(batch).await.expect("commit");
        assert_eq!(removed, CommitOutcome::Committed);
    }

    /// Put the record under `key`'s name back to `Pending`: a write not yet published.
    async fn unpublish(&self, key: &str) {
        let record_key = self.record_key(key).await;
        let stored = self
            .meta
            .inner
            .get(&record_key)
            .await
            .expect("read the record")
            .expect("a record");
        let mut record: InodeRecord = metadata::decode(&stored).expect("an inode record");
        record.state = InodeState::Pending;
        let batch = WriteBatch {
            puts: vec![(record_key, metadata::encode(&record))],
            ..Default::default()
        };
        let put = self.meta.inner.commit(batch).await.expect("commit");
        assert_eq!(put, CommitOutcome::Committed);
    }
}

/// The key and size of each listed object.
fn sizes(listed: &[ListedObject]) -> Vec<(&str, u64)> {
    listed
        .iter()
        .map(|object| (object.key.as_str(), object.size))
        .collect()
}

/// **The calls.** One page of the names, one read of all five records, and no `get` of any
/// record: the only `get` left is the bucket's own row.
#[tokio::test]
async fn a_listing_reads_every_record_in_one_call() {
    let world = World::holding(&OBJECTS, false).await;

    let listed = world.list().await.expect("the listing succeeds");

    assert_eq!(
        sizes(&listed),
        [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)],
        "every key with its own object's size"
    );
    assert!(
        listed.iter().all(|object| object.etag.is_some()),
        "and its ETag: {listed:?}"
    );
    let calls = world.meta.calls.lock().unwrap();
    assert_eq!((calls.scans, &calls.pages[..]), (0, &[5][..]), "one page");
    assert_eq!(calls.get_manys, [5], "one read of the five records");
    assert_eq!(
        calls.gets,
        [metadata::bucket_key(BUCKET)],
        "and no get but the bucket's own row"
    );
}

/// **More names than one read may ask for.** Names and records are read a window at a time, in key
/// order, and every key is listed with its own object's size. The names and records are written
/// straight to the store: two full windows and three more.
#[tokio::test]
async fn a_listing_of_more_names_than_the_cap_reads_a_window_at_a_time() {
    let world = World::holding(&[], false).await;
    let count = 2 * GET_MANY_CAP as u64 + 3;
    let mut batch = WriteBatch::default();
    for object in 0..count {
        let id = 1_000_000 + object;
        let name = metadata::dirent_key(ROOT, &format!("{BUCKET}/{object:05}"));
        batch
            .puts
            .push((name, metadata::encode(&DirentRecord { inode: id })));
        let record = InodeRecord {
            size: object,
            state: InodeState::Committed,
            version: 1,
            ..Default::default()
        };
        batch
            .puts
            .push((metadata::inode_key(id), metadata::encode(&record)));
    }
    let written = world.meta.inner.commit(batch).await.expect("commit");
    assert_eq!(written, CommitOutcome::Committed);

    let listed = world.list().await.expect("the listing succeeds");

    assert_eq!(listed.len() as u64, count, "every object is listed");
    for (object, entry) in listed.iter().enumerate() {
        assert_eq!(
            (entry.key.clone(), entry.size),
            (format!("{object:05}"), object as u64),
            "each key with its own object's size"
        );
    }
    let calls = world.meta.calls.lock().unwrap();
    assert_eq!(calls.scans, 0, "no scan of the whole bucket");
    assert_eq!(
        calls.pages,
        [GET_MANY_CAP, GET_MANY_CAP, 3],
        "one page of names for each window of the cap"
    );
    assert_eq!(calls.get_manys, calls.pages, "and one read of its records");
}

/// An empty bucket has no records to read, so the store is not asked for any.
#[tokio::test]
async fn a_listing_of_an_empty_bucket_reads_no_records() {
    let world = World::holding(&[], false).await;

    let listed = world.list().await.expect("the listing succeeds");

    assert!(listed.is_empty());
    let calls = world.meta.calls.lock().unwrap();
    assert_eq!((calls.scans, &calls.pages[..]), (0, &[0][..]), "one page");
    assert!(calls.get_manys.is_empty(), "no read of records");
}

/// **By position.** `b`'s name has no record under it and `d`'s is not published. Both are left
/// out, as before, and `c` and `e` keep their own metadata: an answer paired from the front
/// would list `b` with `c`'s size.
#[tokio::test]
async fn a_name_with_no_published_record_is_left_out_and_the_others_keep_their_own() {
    let world = World::holding(&OBJECTS, false).await;
    world.remove_record("b").await;
    world.unpublish("d").await;

    let listed = world.list().await.expect("the listing succeeds");

    assert_eq!(sizes(&listed), [("a", 1), ("c", 3), ("e", 5)]);
    assert_eq!(
        world.meta.calls.lock().unwrap().get_manys,
        [5],
        "all five were asked for in one read"
    );
}

/// **An answer that cannot be paired fails the listing.** A store that leaves `b`'s absent
/// record out answers four entries for five names. The listing is refused. It never lists `b`
/// with `c`'s metadata.
#[tokio::test]
async fn a_store_answer_that_cannot_be_paired_fails_the_listing() {
    let world = World::holding(&OBJECTS, true).await;
    world.remove_record("b").await;

    let refused = world
        .list()
        .await
        .expect_err("a short answer fails the listing");

    let said = refused.to_string();
    assert!(
        said.contains("answered 4 entries for 5 inode keys"),
        "the error says what came back and what was asked: {said}"
    );
}
