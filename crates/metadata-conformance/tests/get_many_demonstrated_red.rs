//! Demonstrated-red for the `get_many` clauses (ADR-0051, getwyrd/wyrd#1343).
//!
//! The four clauses run against redb, where two of them pass on grounds that say little
//! about a networked store: redb answers a `get_many` inside one read transaction with no
//! `await`, so nothing can interleave with it. So, as `demonstrated_red.rs` does for the
//! read-consistency clauses, each clause is shown here to **catch** a store that breaks it,
//! and each such store is shown to pass the other three, so no clause is a restatement of
//! another.
//!
//! The stores are test doubles: `tests/` only, never compiled into the library, never a
//! backend. They are one in-memory store with one deliberate defect each ([`Defect`]), which
//! keeps what differs between them to the one `match` in `get_many`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_metadata_conformance as conformance;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, WriteBatch, GET_MANY_CAP};

/// The one thing a [`Flawed`] store gets wrong in `get_many`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    /// Nothing: the reference the others are compared against.
    None,
    /// Answers only the keys it found, as a native batch read does (TiKV's `batch_get`
    /// leaves absent keys out), without mapping them back to positions.
    LeavesAbsentKeysOut,
    /// Answers in key order with one entry for each distinct key: the store's order, not
    /// the caller's.
    AnswersInKeyOrder,
    /// Reads each key at its own instant and lets other work run in between: the loop over
    /// `get` a default body would be.
    ReadsEachKeyAtItsOwnInstant,
    /// Answers the first [`GET_MANY_CAP`] keys of a longer request instead of refusing it.
    ClampsToTheCap,
    /// Serves a key from the first answer `get_many` ever gave for it: a batch-read cache
    /// that nothing invalidates. `get` is unaffected.
    ServesItsFirstAnswer,
}

/// An in-memory store that is correct except for one [`Defect`] in `get_many`.
struct Flawed {
    defect: Defect,
    truth: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    /// [`Defect::ServesItsFirstAnswer`]'s cache: what `get_many` first answered for a key.
    first_answer: Mutex<BTreeMap<Vec<u8>, Option<Bytes>>>,
}

impl Flawed {
    fn with(defect: Defect) -> Self {
        Self {
            defect,
            truth: Mutex::new(BTreeMap::new()),
            first_answer: Mutex::new(BTreeMap::new()),
        }
    }

    fn read(&self, key: &[u8]) -> Option<Bytes> {
        self.truth.lock().unwrap().get(key).cloned()
    }
}

/// One turn of the executor: `Pending` once, with the waker already called. What a network
/// round-trip between two reads is, as far as an interleaving is concerned.
fn yield_once() -> impl core::future::Future<Output = ()> {
    let mut yielded = false;
    core::future::poll_fn(move |cx| {
        if yielded {
            return core::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        core::task::Poll::Pending
    })
}

#[async_trait]
impl MetadataStore for Flawed {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.read(key))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        match self.defect {
            Defect::None => {
                wyrd_traits::get_many_admits(keys.len())?;
                let truth = self.truth.lock().unwrap();
                Ok(keys.iter().map(|key| truth.get(*key).cloned()).collect())
            }
            Defect::LeavesAbsentKeysOut => {
                wyrd_traits::get_many_admits(keys.len())?;
                Ok(keys
                    .iter()
                    .filter_map(|key| self.read(key))
                    .map(Some)
                    .collect())
            }
            Defect::AnswersInKeyOrder => {
                wyrd_traits::get_many_admits(keys.len())?;
                let distinct: std::collections::BTreeSet<&[u8]> = keys.iter().copied().collect();
                Ok(distinct.into_iter().map(|key| self.read(key)).collect())
            }
            Defect::ReadsEachKeyAtItsOwnInstant => {
                wyrd_traits::get_many_admits(keys.len())?;
                let mut values = Vec::with_capacity(keys.len());
                for key in keys {
                    values.push(self.read(key));
                    yield_once().await;
                }
                Ok(values)
            }
            Defect::ClampsToTheCap => {
                let truth = self.truth.lock().unwrap();
                Ok(keys
                    .iter()
                    .take(GET_MANY_CAP)
                    .map(|key| truth.get(*key).cloned())
                    .collect())
            }
            Defect::ServesItsFirstAnswer => {
                wyrd_traits::get_many_admits(keys.len())?;
                let mut first = self.first_answer.lock().unwrap();
                Ok(keys
                    .iter()
                    .map(|key| {
                        first
                            .entry(key.to_vec())
                            .or_insert_with(|| self.read(key))
                            .clone()
                    })
                    .collect())
            }
        }
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        Ok(truth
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
        let mut truth = self.truth.lock().unwrap();
        let holds = batch
            .preconditions
            .iter()
            .all(|pre| truth.get(&pre.key).cloned() == pre.expected);
        if !holds {
            return Ok(CommitOutcome::Conflict);
        }
        for key in &batch.deletes {
            truth.remove(key);
        }
        for (key, value) in batch.puts {
            truth.insert(key, value);
        }
        Ok(CommitOutcome::Committed)
    }
}

/// The four `get_many` clauses, by name, so a test can run "every clause but one".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
    Positional,
    Current,
    OneCut,
    Cap,
}

const CLAUSES: [Clause; 4] = [
    Clause::Positional,
    Clause::Current,
    Clause::OneCut,
    Clause::Cap,
];

fn run(clause: Clause, defect: Defect) {
    let store = Flawed::with(defect);
    block_on(async {
        match clause {
            Clause::Positional => conformance::contract_get_many_is_positional(&store).await,
            Clause::Current => conformance::contract_get_many_reads_after_commit(&store).await,
            Clause::OneCut => conformance::contract_get_many_is_one_cut(&store).await,
            Clause::Cap => conformance::contract_get_many_refuses_past_the_cap(&store).await,
        }
    });
}

/// Every clause except `broken` passes on a store with `defect`: the defect is caught by
/// the clause that names it and by no other, so that clause is not redundant.
fn passes_every_clause_but(broken: &[Clause], defect: Defect) {
    for clause in CLAUSES {
        if !broken.contains(&clause) {
            run(clause, defect);
        }
    }
}

/// The reference store passes all four, so a red below is the defect's and not the
/// harness's. It is also the only test here that runs the one-cut clause's interleaving to
/// its end, which shows the writer and the reader really do finish taking turns.
#[test]
fn the_reference_store_passes_every_get_many_clause() {
    passes_every_clause_but(&[], Defect::None);
}

// ---- clause 1: positional ----

#[test]
#[should_panic(expected = "one entry per key asked, in the order asked")]
fn leaving_absent_keys_out_fails_positional() {
    run(Clause::Positional, Defect::LeavesAbsentKeysOut);
}

/// It also fails the two clauses that ask for an absent key beside a present one, which is
/// the same defect seen from elsewhere; the one-cut clause's keys are never both absent
/// and never both present, so a store that drops `None`s still answers one holder there.
#[test]
fn leaving_absent_keys_out_passes_one_cut() {
    passes_every_clause_but(
        &[Clause::Positional, Clause::Current, Clause::Cap],
        Defect::LeavesAbsentKeysOut,
    );
}

#[test]
#[should_panic(expected = "one entry per key asked, in the order asked")]
fn answering_in_key_order_fails_positional() {
    run(Clause::Positional, Defect::AnswersInKeyOrder);
}

/// The other three clauses ask for their keys in key order with no key twice, so only the
/// positional clause's shuffled, repeating request can tell.
#[test]
fn answering_in_key_order_passes_the_other_clauses() {
    passes_every_clause_but(&[Clause::Positional], Defect::AnswersInKeyOrder);
}

// ---- clause 2: one cut ----

#[test]
#[should_panic(expected = "must see the moving token at exactly one key")]
fn reading_each_key_at_its_own_instant_fails_one_cut() {
    run(Clause::OneCut, Defect::ReadsEachKeyAtItsOwnInstant);
}

/// A loop over `get` is positional, current and bounded: with no writer running beside it,
/// nothing distinguishes it from one cut. This is why the method has no default body.
#[test]
fn reading_each_key_at_its_own_instant_passes_the_other_clauses() {
    passes_every_clause_but(&[Clause::OneCut], Defect::ReadsEachKeyAtItsOwnInstant);
}

// ---- clause 3: current ----

#[test]
#[should_panic(expected = "must observe THAT commit's writes on both keys")]
fn serving_the_first_answer_fails_reads_after_commit() {
    run(Clause::Current, Defect::ServesItsFirstAnswer);
}

/// It fails the one-cut clause too, since a cached token never moves, and passes the two
/// clauses that read each key once. `get` on this store is correct throughout, so
/// `contract_read_after_commit` cannot see it either: the multi-key clause is its own.
#[test]
fn serving_the_first_answer_passes_positional_and_cap_and_the_single_key_clause() {
    passes_every_clause_but(
        &[Clause::Current, Clause::OneCut],
        Defect::ServesItsFirstAnswer,
    );
    block_on(conformance::contract_read_after_commit(&Flawed::with(
        Defect::ServesItsFirstAnswer,
    )));
}

// ---- clause 4: bounded, never truncated ----

#[test]
#[should_panic(expected = "must be refused, never clamped")]
fn clamping_to_the_cap_fails_the_cap_clause() {
    run(Clause::Cap, Defect::ClampsToTheCap);
}

#[test]
fn clamping_to_the_cap_passes_the_other_clauses() {
    passes_every_clause_but(&[Clause::Cap], Defect::ClampsToTheCap);
}
