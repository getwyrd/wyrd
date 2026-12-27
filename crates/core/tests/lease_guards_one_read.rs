//! **The lease-conditional paths read their leases with `get_many`** (issue #1345, ADR-0051).
//!
//! A commit that publishes an object over leased chunks (`metadata::create_leased`) and the
//! renewal that extends those leases (`metadata::renew_pending`) each read every chunk's
//! `pending:` entry to build the preconditions of their batch. They read them with one
//! `MetadataStore::get_many` for each `GET_MANY_CAP` chunks, where they used one `get` per
//! chunk. These tests pin what that move must not change, and what it must:
//!
//! * the read is one call, and no `get`;
//! * every lease is still required at the exact bytes read, so a lease swept after the read is
//!   a `Conflict` (`get_many` is a read, not a guard);
//! * the entries are judged in chunk order: an absent or lapsed lease before a malformed one
//!   refuses with `Conflict`, the malformed one first is an error;
//! * more chunks than the cap are read in several calls and none is left out;
//! * an answer of the wrong length is refused, never paired with the wrong chunks.
//!
//! The store is a test double: an in-memory map that counts its calls and can be told to
//! change itself right after it answers a `get_many`, or to answer one entry short.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::{
    self, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState, PendingEntry,
};
use wyrd_traits::{ChunkId, CommitOutcome, MetadataStore, Result, WriteBatch, GET_MANY_CAP};

const ROOT: InodeId = 0;
const INODE: InodeId = 7;
const NAME: &str = "leased";
/// Every lease's expiry, the clock the paths read (before it), and what a renewal moves it to.
const EXPIRY: u64 = 2_000;
const NOW: u64 = 1_000;
const RENEWED: u64 = 5_000;

#[derive(Default)]
struct Calls {
    gets: usize,
    /// How many keys each `get_many` asked for, in call order.
    get_manys: Vec<usize>,
    /// Every batch committed, in call order, with its outcome.
    commits: Vec<(WriteBatch, CommitOutcome)>,
}

/// An in-memory store that counts its calls.
#[derive(Default)]
struct Counting {
    rows: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    calls: Mutex<Calls>,
    /// Deleted from the store right after the next `get_many` has taken its answer: a sweep
    /// landing between the read and the commit.
    swept_after_read: Mutex<Option<Vec<u8>>>,
    /// Answer every `get_many` one entry short: the positional contract, broken.
    answers_short: bool,
}

#[async_trait]
impl MetadataStore for Counting {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.calls.lock().unwrap().gets += 1;
        Ok(self.rows.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_traits::get_many_admits(keys.len())?;
        self.calls.lock().unwrap().get_manys.push(keys.len());
        let mut rows = self.rows.lock().unwrap();
        let mut answer: Vec<Option<Bytes>> =
            keys.iter().map(|key| rows.get(*key).cloned()).collect();
        if let Some(swept) = self.swept_after_read.lock().unwrap().take() {
            rows.remove(&swept);
        }
        if self.answers_short {
            answer.pop();
        }
        Ok(answer)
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
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut rows = self.rows.lock().unwrap();
        let holds = batch
            .preconditions
            .iter()
            .all(|pre| rows.get(&pre.key).cloned() == pre.expected);
        let outcome = if holds {
            for key in &batch.deletes {
                rows.remove(key);
            }
            for (key, value) in &batch.puts {
                rows.insert(key.clone(), value.clone());
            }
            CommitOutcome::Committed
        } else {
            CommitOutcome::Conflict
        };
        self.calls.lock().unwrap().commits.push((batch, outcome));
        Ok(outcome)
    }
}

fn lease(expiry: u64) -> PendingEntry {
    PendingEntry {
        lease_expiry_millis: expiry,
        owner: None,
        staged: None,
    }
}

/// A store holding a live lease on every chunk of `chunks`, with its call counts at zero.
fn leased(chunks: &[ChunkId]) -> Counting {
    let store = Counting::default();
    for &chunk in chunks {
        let put = block_on(metadata::put_pending(&store, chunk, &lease(EXPIRY))).unwrap();
        assert_eq!(
            put,
            CommitOutcome::Committed,
            "fixture: lease {chunk} is put"
        );
    }
    *store.calls.lock().unwrap() = Calls::default();
    store
}

/// A committed record whose chunk map is `chunks`, two bytes each.
fn record(chunks: &[ChunkId]) -> InodeRecord {
    InodeRecord {
        size: 2 * chunks.len() as u64,
        chunk_map: chunks
            .iter()
            .map(|&id| ChunkRef {
                id,
                scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
                len: 2,
                placement: vec![0, 1, 2],
            })
            .collect::<Vec<_>>()
            .into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    }
}

fn create(store: &Counting, chunks: &[ChunkId]) -> Result<CommitOutcome> {
    block_on(metadata::create_leased(
        store,
        None,
        ROOT,
        NAME,
        INODE,
        &record(chunks),
        chunks,
        NOW,
    ))
}

fn renew(store: &Counting, chunks: &[ChunkId]) -> Result<CommitOutcome> {
    block_on(metadata::renew_pending(store, chunks, NOW, &lease(RENEWED)))
}

/// The bytes `batch` requires under the `pending:` key of `chunk`, if it requires any.
fn required(batch: &WriteBatch, chunk: ChunkId) -> Option<Option<Bytes>> {
    let key = metadata::pending_key(chunk);
    batch
        .preconditions
        .iter()
        .find(|pre| pre.key == key)
        .map(|pre| pre.expected.clone())
}

fn stored(store: &Counting, key: &[u8]) -> Option<Bytes> {
    store.rows.lock().unwrap().get(key).cloned()
}

const FIVE: [ChunkId; 5] = [11, 12, 13, 14, 15];

/// A leased create over five chunks reads its five leases in one `get_many` and no `get`, and
/// still requires each at the exact bytes it read.
#[test]
fn a_leased_create_reads_its_leases_in_one_call() {
    let store = leased(&FIVE);
    let as_stored: Vec<Option<Bytes>> = FIVE
        .iter()
        .map(|&chunk| stored(&store, &metadata::pending_key(chunk)))
        .collect();

    assert_eq!(create(&store, &FIVE).unwrap(), CommitOutcome::Committed);

    let calls = store.calls.lock().unwrap();
    assert_eq!(calls.get_manys, vec![5], "one read for the five leases");
    assert_eq!(calls.gets, 0, "and no single-key read beside it");
    assert_eq!(calls.commits.len(), 1, "then the one commit");
    let (batch, _) = &calls.commits[0];
    for (&chunk, read) in FIVE.iter().zip(&as_stored) {
        assert!(read.is_some(), "fixture: lease {chunk} was stored");
        assert_eq!(
            required(batch, chunk).as_ref(),
            Some(read),
            "the create's batch requires lease {chunk} at the exact bytes read"
        );
    }
}

/// A renewal of five leases reads them in one `get_many` and no `get`, requires each at the
/// bytes it read, and extends every one.
#[test]
fn a_renewal_reads_its_leases_in_one_call() {
    let store = leased(&FIVE);
    let as_stored: Vec<Option<Bytes>> = FIVE
        .iter()
        .map(|&chunk| stored(&store, &metadata::pending_key(chunk)))
        .collect();

    assert_eq!(renew(&store, &FIVE).unwrap(), CommitOutcome::Committed);

    {
        let calls = store.calls.lock().unwrap();
        assert_eq!(calls.get_manys, vec![5], "one read for the five leases");
        assert_eq!(calls.gets, 0, "and no single-key read beside it");
        let (batch, _) = &calls.commits[0];
        for (&chunk, read) in FIVE.iter().zip(&as_stored) {
            assert_eq!(required(batch, chunk).as_ref(), Some(read));
        }
    }
    for chunk in FIVE {
        let renewed = stored(&store, &metadata::pending_key(chunk)).unwrap();
        assert_eq!(
            metadata::decode_pending_entry(&renewed).unwrap(),
            lease(RENEWED),
            "lease {chunk} is extended"
        );
    }
}

/// No leases, no read: the unconditional callers delegate through the same path with an empty
/// slice and must not pay a store call for it.
#[test]
fn no_leases_means_no_read() {
    let store = Counting::default();
    assert_eq!(create(&store, &[]).unwrap(), CommitOutcome::Committed);
    assert_eq!(renew(&store, &[]).unwrap(), CommitOutcome::Committed);
    let calls = store.calls.lock().unwrap();
    assert!(calls.get_manys.is_empty() && calls.gets == 0);
}

/// `get_many` is a read, not a guard. A lease swept right after the read was answered is not
/// seen by the read, and the batch is still refused, by its precondition on that lease.
#[test]
fn a_lease_swept_after_the_read_is_a_conflict() {
    for path in [create, renew] {
        let store = leased(&FIVE);
        let swept = metadata::pending_key(FIVE[3]);
        *store.swept_after_read.lock().unwrap() = Some(swept.clone());

        assert_eq!(path(&store, &FIVE).unwrap(), CommitOutcome::Conflict);

        assert_eq!(stored(&store, &swept), None, "fixture: the sweep landed");
        assert_eq!(
            stored(&store, &metadata::inode_key(INODE)),
            None,
            "nothing is published over a swept lease"
        );
        for chunk in [FIVE[0], FIVE[4]] {
            let kept = stored(&store, &metadata::pending_key(chunk)).unwrap();
            assert_eq!(
                metadata::decode_pending_entry(&kept).unwrap(),
                lease(EXPIRY),
                "and no other lease is extended by the refused batch"
            );
        }
    }
}

/// The entries are judged in the order of the chunks, as when each was read in turn: a missing
/// or lapsed lease refuses with `Conflict` before a later entry is decoded, and an entry that
/// will not decode is an error when it comes first.
#[test]
fn the_leases_are_judged_in_chunk_order() {
    for path in [create, renew] {
        for dead in [None, Some(lease(NOW))] {
            let store = leased(&FIVE);
            let mut rows = store.rows.lock().unwrap();
            match &dead {
                None => rows.remove(&metadata::pending_key(FIVE[1])),
                Some(lapsed) => rows.insert(
                    metadata::pending_key(FIVE[1]),
                    stored_form(&store_of(lapsed)),
                ),
            };
            rows.insert(
                metadata::pending_key(FIVE[3]),
                Bytes::from_static(b"not a lease"),
            );
            drop(rows);

            assert_eq!(
                path(&store, &FIVE).unwrap(),
                CommitOutcome::Conflict,
                "a dead lease ({dead:?}) before the malformed one refuses, as a `Conflict`"
            );
            let reversed: Vec<ChunkId> = FIVE.iter().rev().copied().collect();
            assert!(
                path(&store, &reversed).is_err(),
                "the malformed entry first is an error, not a `Conflict`"
            );
        }
    }
}

/// The bytes `put_pending` stores for `entry`, read back from a scratch store, so the fixture
/// above spells a lapsed lease exactly as the writer would.
fn store_of(entry: &PendingEntry) -> Counting {
    let scratch = Counting::default();
    block_on(metadata::put_pending(&scratch, FIVE[1], entry)).unwrap();
    scratch
}

fn stored_form(scratch: &Counting) -> Bytes {
    stored(scratch, &metadata::pending_key(FIVE[1])).unwrap()
}

/// More leases than one `get_many` may ask for are read in windows of the cap, every one of
/// them required and extended: none is left out at a window's edge.
#[test]
fn more_leases_than_the_cap_are_read_in_windows() {
    let chunks: Vec<ChunkId> = (0..GET_MANY_CAP as ChunkId + 3).map(|i| 100 + i).collect();
    let store = leased(&chunks);

    assert_eq!(renew(&store, &chunks).unwrap(), CommitOutcome::Committed);

    {
        let calls = store.calls.lock().unwrap();
        assert_eq!(calls.get_manys, vec![GET_MANY_CAP, 3]);
        assert_eq!(calls.gets, 0);
        let (batch, _) = &calls.commits[0];
        assert_eq!(
            batch.preconditions.len(),
            chunks.len(),
            "one precondition per lease, across both windows"
        );
    }
    for chunk in [
        chunks[0],
        chunks[GET_MANY_CAP - 1],
        chunks[GET_MANY_CAP],
        chunks[chunks.len() - 1],
    ] {
        let renewed = stored(&store, &metadata::pending_key(chunk)).unwrap();
        assert_eq!(
            metadata::decode_pending_entry(&renewed).unwrap(),
            lease(RENEWED),
            "lease {chunk}, at a window's edge, is extended"
        );
    }
}

/// A store that answers fewer entries than it was asked for has broken `get_many`'s positional
/// contract. The answer cannot be paired with its chunks, so the path errors and commits
/// nothing: pairing what came back would publish with one lease unguarded.
#[test]
fn an_answer_of_the_wrong_length_is_refused() {
    for path in [create, renew] {
        let mut store = leased(&FIVE);
        store.answers_short = true;

        let refused = path(&store, &FIVE).expect_err("a short answer is an error");

        assert!(
            refused
                .to_string()
                .contains("get_many answered 4 entries for 5"),
            "the error names what was asked and what came back: {refused}"
        );
        assert!(
            store.calls.lock().unwrap().commits.is_empty(),
            "and nothing is committed on it"
        );
    }
}
