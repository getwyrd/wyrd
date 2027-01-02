//! A bucket pin names one creation (#1242, ADR-0046 decisions 4 and 5): the record and the creation
//! identity it requires stood together in the store, so no commit under it lands in a bucket of the
//! same name that its reader never read.
//!
//! The store is in-memory redb. Behind [`Recreating`], the bucket is deleted and created again at the
//! first moment after the store has returned its record, whichever call returned it. The new record's
//! bytes are those of the old one, as two creations in one millisecond write them, so only the
//! creation identity tells the two apart. The guards on a value the store refuses run on redb itself,
//! whose `get_many` is one snapshot and refuses as a whole.

#![forbid(unsafe_code)]

use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::{
    bucket_creation_key, bucket_fence, bucket_fence_key, bucket_key, dirent_key, encode, BucketPin,
    BucketRecord, BUCKET_ROOT,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    CommitOutcome, MetadataStore, Result, ScanPage, ValueCeilingExceeded, WriteBatch,
    MAX_VALUE_BYTES,
};

const BUCKET: &str = "photos";
const FIRST: &[u8] = b"creation-a";
const SECOND: &[u8] = b"creation-b";
const FENCE: &[u8] = b"this delete's fence";

/// The record both creations write.
fn record() -> Bytes {
    encode(&BucketRecord {
        name: BUCKET.to_owned(),
        created_millis: 1_700_000_000_000,
    })
}

fn oversized() -> Bytes {
    Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1])
}

/// The commit that creates the bucket as `identity`.
fn creating(identity: &'static [u8]) -> WriteBatch {
    WriteBatch::new()
        .require_absent(bucket_key(BUCKET))
        .require_absent(bucket_creation_key(BUCKET))
        .put(bucket_key(BUCKET), record())
        .put(bucket_creation_key(BUCKET), Bytes::from_static(identity))
}

/// The commit that removes the bucket created as `identity`.
fn removing(identity: &'static [u8]) -> WriteBatch {
    WriteBatch::new()
        .require(bucket_key(BUCKET), record())
        .require(bucket_creation_key(BUCKET), Bytes::from_static(identity))
        .delete(bucket_key(BUCKET))
        .delete(bucket_creation_key(BUCKET))
}

fn land(redb: &RedbMetadataStore, batch: WriteBatch) {
    assert_eq!(
        block_on(redb.commit(batch)).unwrap(),
        CommitOutcome::Committed
    );
}

/// In-memory redb holding `rows`.
fn holding(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> RedbMetadataStore {
    let redb = RedbMetadataStore::in_memory().unwrap();
    let puts = rows
        .into_iter()
        .fold(WriteBatch::new(), |batch, (key, value)| {
            batch.put(key, value)
        });
    land(&redb, puts);
    redb
}

/// Redb, and the commits that land once, right after the first read that returned the record.
struct Recreating {
    redb: RedbMetadataStore,
    then: Mutex<Vec<WriteBatch>>,
}

impl Recreating {
    /// The bucket as its first creation. With `again`, it is deleted and created again behind the
    /// first read of its record.
    fn new(again: bool) -> Self {
        let redb = RedbMetadataStore::in_memory().unwrap();
        land(&redb, creating(FIRST));
        let then = if again {
            vec![removing(FIRST), creating(SECOND)]
        } else {
            Vec::new()
        };
        Self {
            redb,
            then: Mutex::new(then),
        }
    }

    fn record_returned(&self) {
        for batch in self.then.lock().unwrap().drain(..) {
            land(&self.redb, batch);
        }
    }

    /// Every row of the store, in key order.
    fn rows(&self) -> Vec<(Vec<u8>, Bytes)> {
        let mut rows = block_on(self.redb.scan(b"")).unwrap();
        rows.sort();
        rows
    }
}

#[async_trait]
impl MetadataStore for Recreating {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let found = self.redb.get(key).await?;
        if key == bucket_key(BUCKET) && found.is_some() {
            self.record_returned();
        }
        Ok(found)
    }

    /// Redb's own read, one snapshot of all the keys: nothing lands between two of them.
    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let found = self.redb.get_many(keys).await?;
        let record = bucket_key(BUCKET);
        if keys
            .iter()
            .zip(&found)
            .any(|(key, value)| *key == record && value.is_some())
        {
            self.record_returned();
        }
        Ok(found)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.redb.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.redb.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.redb.commit(batch).await
    }
}

/// The reads that take a pin.
#[derive(Debug, Clone, Copy)]
enum Taking {
    Read,
    ReadName,
    ReadHeld,
}

const READS: [Taking; 3] = [Taking::Read, Taking::ReadName, Taking::ReadHeld];

impl Taking {
    fn pin(self, store: &impl MetadataStore) -> Result<Option<BucketPin>> {
        block_on(async {
            match self {
                Self::Read => BucketPin::read(store, BUCKET).await,
                Self::ReadName => BucketPin::read_name(store, BUCKET).await,
                Self::ReadHeld => BucketPin::read_held(store, BUCKET).await,
            }
        })
    }
}

/// The commits made under a pin.
#[derive(Debug, Clone, Copy)]
enum Under {
    /// An object's dirent, as a write in the bucket carries the pin.
    Write,
    /// The delete taking its fence.
    Take,
    /// The delete removing the bucket under its fence.
    Remove,
}

impl Under {
    fn batch(self, pin: &BucketPin) -> WriteBatch {
        let fence = Bytes::from_static(FENCE);
        match self {
            Self::Write => pin.require(WriteBatch::new().put(
                dirent_key(BUCKET_ROOT, &format!("{BUCKET}/cat.jpg")),
                Bytes::from_static(b"an object"),
            )),
            Self::Take => bucket_fence::take(pin, None, None, &fence),
            Self::Remove => bucket_fence::remove_bucket(pin, &fence),
        }
    }
}

/// Every commit under the pin `read` takes lands while the bucket it read stands, and answers
/// `Conflict` and changes nothing once the bucket is another creation of the same bytes.
fn lands_only_in_the_creation_read(read: Taking) {
    // Judged at the end, so a failure names every commit that reached the other creation.
    let mut reached = Vec::new();
    for under in [Under::Write, Under::Take, Under::Remove] {
        for again in [false, true] {
            let case = format!("{read:?}, {under:?}, created again: {again}");
            let store = Recreating::new(again);
            let pin = read.pin(&store).unwrap().expect("the bucket has a record");
            assert!(store.then.lock().unwrap().is_empty(), "{case}: re-created");
            assert_eq!(pin.marker(), Some(&record()), "{case}");

            let standing = if again { SECOND } else { FIRST };
            if let Under::Remove = under {
                // The fence the removal requires stands, so only the creation can refuse it.
                let fence = Bytes::from_static(FENCE);
                land(
                    &store.redb,
                    WriteBatch::new().put(bucket_fence_key(BUCKET), fence),
                );
            }
            let before = store.rows();
            assert!(
                before.contains(&(bucket_creation_key(BUCKET), Bytes::from_static(standing))),
                "{case}: the bucket standing"
            );

            let outcome = block_on(store.commit(under.batch(&pin))).unwrap();
            if again {
                if outcome != CommitOutcome::Conflict || store.rows() != before {
                    reached.push((under, outcome));
                }
            } else {
                assert_eq!(outcome, CommitOutcome::Committed, "{case}");
                assert_ne!(store.rows(), before, "{case}: the commit landed");
            }
        }
    }
    assert!(
        reached.is_empty(),
        "{read:?}: accepted in, or changed, a creation the pin was not read from: {reached:?}"
    );
}

#[test]
fn a_pin_from_read_names_one_creation() {
    lands_only_in_the_creation_read(Taking::Read);
}

#[test]
fn a_pin_from_read_name_names_one_creation() {
    lands_only_in_the_creation_read(Taking::ReadName);
}

#[test]
fn a_pin_from_read_held_names_one_creation() {
    lands_only_in_the_creation_read(Taking::ReadHeld);
}

/// The refusal that `read` of `redb` fails with.
fn refusal(read: Taking, redb: &RedbMetadataStore) -> ValueCeilingExceeded {
    let fault = read.pin(redb).expect_err("the store refuses a value");
    *fault
        .downcast::<ValueCeilingExceeded>()
        .expect("the store's own refusal")
}

/// With both values past the ceiling, each read fails with the store's refusal, which names the
/// record.
#[test]
fn a_bucket_refused_whole_is_the_stores_error() {
    let redb = holding([
        (bucket_key(BUCKET), oversized()),
        (bucket_creation_key(BUCKET), oversized()),
    ]);
    for read in READS {
        let refused = refusal(read, &redb).oversized;
        assert!(
            refused.iter().any(|row| row.key == bucket_key(BUCKET)),
            "{read:?}: {refused:?}"
        );
    }
}

/// With only the identity past the ceiling, the record is there, so the delete's read does not
/// take the bucket for a missing one: each read fails with the store's refusal of the identity.
#[test]
fn a_recorded_bucket_with_a_refused_identity_is_the_stores_error() {
    let redb = holding([
        (bucket_key(BUCKET), record()),
        (bucket_creation_key(BUCKET), oversized()),
    ]);
    for read in READS {
        let refused = refusal(read, &redb).oversized;
        let keys: Vec<_> = refused.into_iter().map(|row| row.key).collect();
        assert_eq!(keys, [bucket_creation_key(BUCKET)], "{read:?}");
    }
}

/// A name with no record has no bucket to delete, whatever its identity key holds.
#[test]
fn a_held_read_of_no_record_is_none_whatever_the_identity() {
    for identity in [Bytes::from_static(FIRST), oversized()] {
        let redb = holding([(bucket_creation_key(BUCKET), identity)]);
        assert_eq!(Taking::ReadHeld.pin(&redb).unwrap(), None);
    }
}
