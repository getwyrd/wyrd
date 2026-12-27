//! Files written by the previous redb major stay readable (#1130; ADR-0050 decision 5,
//! proposed in #1135).
//!
//! The embedded store is one redb file. When the redb major changes, an existing file must
//! still open and every key and value in it must read back byte for byte, and the change
//! must say whether the previous major can still open the file afterwards. These tests write
//! a store with redb 4.6 (the `redb-v4` dev-dependency), then:
//!
//! - open it through [`RedbMetadataStore`] on the current redb and read every record back
//!   through `get`, `scan` and a full `scan_page` walk. Some values are past the store's value
//!   ceiling (#674): it refuses to return those and names each by key and length, so their bytes
//!   are read back on the current redb itself, with every other record's;
//! - write to it on the current redb, then open it with redb 4.6 again and read the final
//!   state. This pins that a rollback to a redb-4 build can still read the store. If a later
//!   redb release breaks it, this test fails and the bump has to state the one-way step.
//!
//! The dataset is shaped like Wyrd's metadata (the key prefixes `core::metadata` writes) but
//! filled with deterministic bytes: redb stores opaque byte strings, so what matters is the
//! spread of key and value sizes, including values larger than a page, several commits, and
//! deleted keys that leave freed pages behind.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::Path;

use bytes::Bytes;
use pollster::block_on;
use redb::{ReadableDatabase as _, ReadableTable as _};
use redb_v4::{ReadableDatabase as _, ReadableTable as _};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    BoxError, MetadataStore, OversizedValue, ValueCeilingExceeded, WriteBatch, MAX_VALUE_BYTES,
};

/// The table `metadata-redb` keeps everything in. Spelled out here on purpose: if the crate
/// ever renames it, `open_existing` reports the redb-4 file as uninitialized and the test
/// fails, instead of both sides silently agreeing on a new name.
const TABLE_V4: redb_v4::TableDefinition<&[u8], &[u8]> =
    redb_v4::TableDefinition::new("wyrd.metadata.v0");

/// The same table on the current redb.
const TABLE: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("wyrd.metadata.v0");

type Dataset = BTreeMap<Vec<u8>, Vec<u8>>;

/// A small deterministic generator, so the dataset is identical on every run.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
}

/// Value sizes from empty to several pages, so redb's overflow-page path is covered. The largest
/// is past [`MAX_VALUE_BYTES`].
const VALUE_SIZES: [usize; 8] = [0, 1, 17, 255, 4_095, 4_097, 65_536, 300_000];

/// The records, split into the batches redb 4 commits one after another.
fn batches() -> Vec<Dataset> {
    let mut rng = XorShift(0x5759_5244_0000_0001);
    let prefixes: [&[u8]; 7] = [
        b"inode:",
        b"dirent:1/",
        b"pending:",
        b"orphan:3:",
        b"bucket:",
        b"desired:dserver:",
        b"meta:",
    ];
    let mut batches = vec![Dataset::new(); 3];
    for i in 0..3_000u32 {
        let prefix = prefixes[i as usize % prefixes.len()];
        let mut key = prefix.to_vec();
        key.extend_from_slice(format!("{i:06}").as_bytes());
        // Most values are small, like real records; every 97th one is large.
        let len = if i % 97 == 0 {
            VALUE_SIZES[(i as usize / 97) % VALUE_SIZES.len()]
        } else {
            (rng.next() % 600) as usize
        };
        batches[i as usize % 3].insert(key, rng.bytes(len));
    }
    // One key whose value is every byte value, and one with an empty value.
    batches[0].insert(b"meta:all-bytes".to_vec(), (0..=255u8).collect());
    batches[1].insert(b"meta:empty".to_vec(), Vec::new());
    batches
}

/// Keys redb 4 deletes after the batches land, leaving freed pages in the file.
fn deleted_keys(data: &Dataset) -> Vec<Vec<u8>> {
    data.keys().step_by(11).cloned().collect()
}

/// Write the dataset with redb 4.6 and return what the store holds afterwards.
fn write_with_redb_v4(path: &Path) -> Dataset {
    let db = redb_v4::Database::create(path).expect("redb 4 creates the file");
    let mut expected = Dataset::new();
    for batch in batches() {
        let txn = db.begin_write().expect("redb 4 write transaction");
        {
            let mut table = txn.open_table(TABLE_V4).expect("redb 4 table");
            for (k, v) in &batch {
                table
                    .insert(k.as_slice(), v.as_slice())
                    .expect("redb 4 insert");
            }
        }
        txn.commit().expect("redb 4 commit");
        expected.extend(batch);
    }
    let txn = db.begin_write().expect("redb 4 write transaction");
    {
        let mut table = txn.open_table(TABLE_V4).expect("redb 4 table");
        for key in deleted_keys(&expected) {
            table.remove(key.as_slice()).expect("redb 4 remove");
            expected.remove(&key);
        }
    }
    txn.commit().expect("redb 4 commit");
    expected
}

/// Every record redb 4 holds, read with redb 4.
fn read_with_redb_v4(path: &Path) -> Dataset {
    let db = redb_v4::Database::open(path).expect("redb 4 opens the file");
    let txn = db.begin_read().expect("redb 4 read transaction");
    let table = txn.open_table(TABLE_V4).expect("redb 4 table");
    table
        .iter()
        .expect("redb 4 iter")
        .map(|entry| {
            let (k, v) = entry.expect("redb 4 entry");
            (k.value().to_vec(), v.value().to_vec())
        })
        .collect()
}

/// Every record the current redb holds, read with redb itself and not through the store.
fn read_with_current_redb(path: &Path) -> Dataset {
    let db = redb::Database::open(path).expect("the current redb opens the file");
    let txn = db.begin_read().expect("read transaction");
    let table = txn.open_table(TABLE).expect("table");
    table
        .iter()
        .expect("iter")
        .map(|entry| {
            let (k, v) = entry.expect("entry");
            (k.value().to_vec(), v.value().to_vec())
        })
        .collect()
}

fn as_dataset(rows: Vec<(Vec<u8>, Bytes)>) -> Dataset {
    rows.into_iter().map(|(k, v)| (k, v.to_vec())).collect()
}

/// What the store refuses to return of `records`: each one past the ceiling, by key and length.
fn past_the_ceiling(records: &Dataset) -> Vec<OversizedValue> {
    records
        .iter()
        .filter(|(_, value)| value.len() > MAX_VALUE_BYTES)
        .map(|(key, value)| OversizedValue {
            key: key.clone(),
            bytes: value.len(),
        })
        .collect()
}

/// The records the store does return.
fn within_the_ceiling(records: &Dataset) -> Dataset {
    let mut records = records.clone();
    records.retain(|_, value| value.len() <= MAX_VALUE_BYTES);
    records
}

/// The store's refusal of the oversized values a read met.
fn refusal(fault: BoxError) -> ValueCeilingExceeded {
    *fault
        .downcast()
        .unwrap_or_else(|fault| panic!("the store failed: {fault}"))
}

#[test]
fn current_redb_reads_every_record_redb_v4_wrote() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("metadata.redb");
    let expected = write_with_redb_v4(&path);
    assert!(expected.len() > 2_000, "the dataset is the size it claims");

    let store = RedbMetadataStore::open_existing(&path).expect("the redb 4 file opens");

    let oversized = past_the_ceiling(&expected);
    assert!(!oversized.is_empty(), "some values are past the ceiling");
    for value in &oversized {
        let answer = block_on(store.get(&value.key)).map(drop);
        let fault = answer.expect_err("get returned it");
        assert_eq!(refusal(fault).oversized, std::slice::from_ref(value));
    }
    for (key, value) in &within_the_ceiling(&expected) {
        let got = block_on(store.get(key)).expect("get");
        assert_eq!(
            got.as_deref(),
            Some(value.as_slice()),
            "key {:?} reads back byte for byte",
            String::from_utf8_lossy(key)
        );
    }
    for key in deleted_keys(&batches().into_iter().flatten().collect()) {
        assert_eq!(
            block_on(store.get(&key)).expect("get"),
            None,
            "a key redb 4 deleted stays deleted"
        );
    }

    let answer = block_on(store.scan(b"")).map(drop);
    let scanned = refusal(answer.expect_err("a full scan returned them"));
    assert_eq!(
        as_dataset(scanned.admissible),
        within_the_ceiling(&expected),
        "a full scan carries exactly what redb 4 wrote within the ceiling"
    );
    assert_eq!(scanned.oversized, oversized, "and names the rest");

    // Walk one prefix page by page, the way drains read it.
    let prefix: &[u8] = b"inode:";
    let mut walked = Dataset::new();
    let mut named = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = block_on(store.scan_page(prefix, after.as_deref(), 64));
        let (rows, cursor) = page.unwrap_or_else(|fault| {
            let refused = refusal(fault);
            named.extend(refused.oversized);
            (refused.admissible, refused.next)
        });
        walked.extend(as_dataset(rows));
        match cursor {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    let want: Dataset = expected
        .iter()
        .filter(|(k, _)| k.starts_with(prefix))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(
        walked,
        within_the_ceiling(&want),
        "a paged walk returns exactly the prefix redb 4 wrote within the ceiling"
    );
    assert!(
        !past_the_ceiling(&want).is_empty(),
        "one of them is past it"
    );
    assert_eq!(named, past_the_ceiling(&want), "and names the rest");

    // Closes the file and releases redb's lock.
    drop(store);
    assert_eq!(
        read_with_current_redb(&path),
        expected,
        "the current redb reads every record back byte for byte, the oversized ones included"
    );
}

#[test]
fn redb_v4_still_reads_the_file_after_the_current_redb_wrote_to_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("metadata.redb");
    let mut expected = write_with_redb_v4(&path);

    {
        let store = RedbMetadataStore::open_existing(&path).expect("the redb 4 file opens");
        let overwritten = expected.keys().nth(5).cloned().expect("a key to overwrite");
        let removed = expected.keys().nth(6).cloned().expect("a key to delete");
        let batch = WriteBatch::new()
            .put(b"meta:written-by-redb-5".to_vec(), vec![5u8; 70_000])
            .put(overwritten.clone(), b"overwritten".to_vec())
            .delete(removed.clone());
        block_on(store.commit(batch)).expect("the current redb commits");
        expected.insert(b"meta:written-by-redb-5".to_vec(), vec![5u8; 70_000]);
        expected.insert(overwritten, b"overwritten".to_vec());
        expected.remove(&removed);
        // Dropping the store closes the file and releases redb's lock.
    }

    assert_eq!(
        read_with_redb_v4(&path),
        expected,
        "redb 4 reads the store as the current redb left it, so rolling back stays possible"
    );
}
