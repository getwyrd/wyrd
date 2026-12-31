//! **Reading many records by id is a few multi-key reads** (issue #1328, ADR-0051).
//!
//! `read::read_inodes` reads the record at each of a list of ids with one
//! `MetadataStore::get_many` for each `GET_MANY_CAP` ids, through `metadata::values_at`, where
//! a caller made one `get` per id. These tests pin what a caller relies on:
//!
//! * the calls: one for each window of the cap, none for no ids, and no `get`;
//! * the answer is by position, for ids in any order, with `None` where an id holds nothing;
//! * a record that does not decode, or that the store refuses as too large, is its own id's error,
//!   and the others are answered from the same call;
//! * an answer of the wrong length is refused, never paired with the wrong ids.
//!
//! The store is a test double: an in-memory map that counts its calls and can be told to leave
//! the absent keys out of a `get_many` answer.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::{self, InodeId, InodeRecord, InodeState};
use wyrd_core::read;
use wyrd_traits::{
    CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch, GET_MANY_CAP, MAX_VALUE_BYTES,
};

#[derive(Default)]
struct Counting {
    rows: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    gets: Mutex<usize>,
    /// How many keys each `get_many` asked for, in call order.
    get_manys: Mutex<Vec<usize>>,
    /// Answer a `get_many` with the values of the keys that are present only: the positional
    /// contract, broken.
    leaves_absent_keys_out: bool,
}

#[async_trait]
impl MetadataStore for Counting {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        *self.gets.lock().unwrap() += 1;
        Ok(self.rows.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_traits::get_many_admits(keys.len())?;
        self.get_manys.lock().unwrap().push(keys.len());
        let rows = self.rows.lock().unwrap();
        let found = keys.iter().map(|key| rows.get(*key).cloned());
        let answer = wyrd_traits::admit_many(keys, found, |value| value)?;
        Ok(if self.leaves_absent_keys_out {
            answer.into_iter().filter(Option::is_some).collect()
        } else {
            answer
        })
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut rows = self.rows.lock().unwrap();
        for key in &batch.deletes {
            rows.remove(key);
        }
        for (key, value) in &batch.puts {
            rows.insert(key.clone(), value.clone());
        }
        Ok(CommitOutcome::Committed)
    }
}

/// The record these tests keep under `id`: its size is the id, so a record handed to the wrong
/// id shows.
fn record_of(id: InodeId) -> InodeRecord {
    InodeRecord {
        size: id,
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    }
}

/// A store holding [`record_of`] under every id of `ids`.
fn holding(ids: impl IntoIterator<Item = InodeId>) -> Counting {
    let store = Counting::default();
    {
        let mut rows = store.rows.lock().unwrap();
        for id in ids {
            rows.insert(metadata::inode_key(id), metadata::encode(&record_of(id)));
        }
    }
    store
}

/// What `read_inodes` answers for `ids`, every record of which decodes.
fn read_all(store: &Counting, ids: &[InodeId]) -> Vec<Option<InodeRecord>> {
    block_on(read::read_inodes(store, ids))
        .expect("the read succeeds")
        .into_iter()
        .collect::<Result<_>>()
        .expect("every record decodes")
}

/// More ids than two windows hold, every seventh with no record: three calls (two full
/// windows and the rest), no `get`, and each id answered with its own record or `None`.
#[test]
fn many_ids_are_read_in_one_call_per_window_and_answered_by_position() {
    let asked = 2 * GET_MANY_CAP as InodeId + 3;
    let ids: Vec<InodeId> = (1..=asked).collect();
    let absent = |id: InodeId| id.is_multiple_of(7);
    let store = holding(ids.iter().copied().filter(|&id| !absent(id)));

    let read = read_all(&store, &ids);

    assert_eq!(
        *store.get_manys.lock().unwrap(),
        [GET_MANY_CAP, GET_MANY_CAP, 3],
        "one get_many for each window of the cap"
    );
    assert_eq!(*store.gets.lock().unwrap(), 0, "and no get");
    assert_eq!(read.len(), ids.len(), "one answer for each id");
    for (id, found) in ids.iter().zip(&read) {
        let expected = (!absent(*id)).then(|| record_of(*id));
        assert_eq!(found, &expected, "id {id}");
    }
}

/// The answer follows the order asked, not the key order, and an id asked twice is answered
/// twice.
#[test]
fn ids_in_any_order_are_answered_in_the_order_asked() {
    let store = holding([3, 5, 9]);
    let ids = [9, 4, 3, 9, 5];

    let read = read_all(&store, &ids);

    let sizes: Vec<Option<u64>> = read
        .iter()
        .map(|found| found.as_ref().map(|record| record.size))
        .collect();
    assert_eq!(sizes, [Some(9), None, Some(3), Some(9), Some(5)]);
    assert_eq!(*store.get_manys.lock().unwrap(), [5], "one call");
}

/// No ids, no call: a caller with nothing to read does not pay a round trip for it.
#[test]
fn no_ids_send_the_store_nothing() {
    let store = holding([1]);

    let read = read_all(&store, &[]);

    assert!(read.is_empty());
    assert!(store.get_manys.lock().unwrap().is_empty(), "no get_many");
    assert_eq!(*store.gets.lock().unwrap(), 0, "no get");
}

/// A record that does not decode is an error for its own id, as it is for a read of that one id: it
/// is never answered as an absent record, which a caller would take for a name with nothing under
/// it. The records beside it are answered.
#[test]
fn a_record_that_does_not_decode_is_its_own_ids_error() {
    let store = holding([1, 2, 3]);
    store.rows.lock().unwrap().insert(
        metadata::inode_key(2),
        Bytes::from_static(b"not an inode record"),
    );

    let read = block_on(read::read_inodes(&store, &[1, 2, 3])).expect("the read succeeds");

    let [first, damaged, third] = &read[..] else {
        panic!("one answer for each id: {read:?}");
    };
    assert_eq!(first.as_ref().unwrap(), &Some(record_of(1)));
    assert!(damaged.is_err(), "id 2 is an error: {damaged:?}");
    assert_eq!(third.as_ref().unwrap(), &Some(record_of(3)));
    assert!(
        block_on(read::read_inode(&store, 2)).is_err(),
        "as a read of that id alone does"
    );
}

/// A record the store refuses as too large is an error for its own id too. The refusal carries the
/// records read beside it, so they are answered by position from it, an absent one as absent, and
/// the store is asked for nothing twice.
#[test]
fn a_record_the_store_refuses_is_its_own_ids_error_and_no_other_is_read_again() {
    let (refused, absent) = ([2, 1_002], 4);
    let ids: Vec<InodeId> = (1..=1_005).chain([3]).collect();
    let store = holding((1..=1_005).filter(|&id| id != absent));
    for id in refused {
        let oversized = Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]);
        let mut rows = store.rows.lock().unwrap();
        rows.insert(metadata::inode_key(id), oversized);
    }

    let read = block_on(read::read_inodes(&store, &ids)).expect("the read succeeds");

    assert_eq!(read.len(), ids.len());
    for (&id, record) in ids.iter().zip(&read) {
        if refused.contains(&id) {
            let why = record.as_ref().expect_err("a refused record").to_string();
            assert!(why.contains("over the 100000-byte value ceiling"), "{why}");
        } else {
            let expected = (id != absent).then(|| record_of(id));
            assert_eq!(record.as_ref().unwrap(), &expected, "id {id}");
        }
    }
    assert_eq!(*store.get_manys.lock().unwrap(), [1_000, 6]);
    assert_eq!(*store.gets.lock().unwrap(), 0, "no get");
}

/// A store that leaves absent keys out answers fewer entries than it was asked for. Paired from
/// the front, id 3 would get id 4's record. The read is refused.
#[test]
fn an_answer_of_the_wrong_length_is_refused_and_never_paired() {
    let mut store = holding([1, 2, 4]);
    store.leaves_absent_keys_out = true;

    let refused = block_on(read::read_inodes(&store, &[1, 2, 3, 4]))
        .expect_err("an answer one entry short is refused");

    let said = refused.to_string();
    assert!(
        said.contains("answered 3 entries for 4 inode keys"),
        "the error says what came back and what was asked: {said}"
    );
}
