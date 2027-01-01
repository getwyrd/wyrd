//! Demonstrated-red for the three read-consistency properties (#419).
//!
//! #419's forcing function (brief "Verification posture"): because
//! `contract_read_after_commit` / `contract_rename_race_yields_conflict` /
//! `contract_scan_is_consistent_cut` run against redb's atomic backend where
//! they may pass trivially, each must be shown to CATCH a deliberately-violating
//! `MetadataStore` — proof the property is load-bearing (non-vacuous) and that
//! it catches something the four pre-existing `contract_*` clauses
//! (`crates/metadata-conformance/src/lib.rs:24-111`) do not (non-redundant).
//!
//! Each violating store below is dev/test-scope only (`tests/`, never compiled
//! into the library, never shipped, never a real backend — the #419 brief's
//! "Violating-store test double" NEEDS-HUMAN note on placement). Each
//! `#[should_panic]` test asserts the new property's `assert_eq!` panics
//! (goes red) against its targeted violating store; the sibling
//! `*_passes_existing_sequential_contracts` test asserts the SAME violating
//! store still passes the four pre-existing sequential clauses unmodified —
//! together they demonstrate the new property adds discriminating power the
//! old suite lacked, not just a differently-shaped restatement of it.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_metadata_conformance as conformance;
use wyrd_traits::{
    page_is_full, page_limit, page_start, BoxError, CommitOutcome, CommitUnknownResult,
    MetadataStore, OversizedValue, PageStart, Result, ScanCapExceeded, ScanPage, TransientFault,
    ValueCeilingExceeded, WriteBatch, MAX_VALUE_BYTES, SCAN_PAGE_BYTES,
};

// ---- Violating store 1: a read cache that pins after the SECOND write -----
//
// Models ADR-0015's rejected Option B (nearest-replica, bounded staleness): a
// `get` is correct for a key's first and second successful write (so it is
// invisible to `contract_require_value_gates`, `:83-111`, which writes any one
// key at most twice — once to seed it, once through its `require`-gated
// commit — and re-reads it exactly twice), but from the key's THIRD write
// onward `get` keeps serving the second write's value forever — a fresh-TSO /
// read-your-writes violation that only a REPEATED-overwrite property can see.
// `contract_read_after_commit` writes the same key four times running and
// re-reads after every one, so it does.

#[derive(Default)]
struct StaleCacheStore {
    truth: Mutex<HashMap<Vec<u8>, Bytes>>,
    write_counts: Mutex<HashMap<Vec<u8>, u32>>,
    // Populated the instant a key's SECOND successful write lands, and never
    // touched again — the "warms up once, then pins" staleness bug.
    pinned_after_second_write: Mutex<HashMap<Vec<u8>, Bytes>>,
}

#[async_trait]
impl MetadataStore for StaleCacheStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if let Some(v) = self.pinned_after_second_write.lock().unwrap().get(key) {
            return Ok(Some(v.clone()));
        }
        Ok(self.truth.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        Ok(truth
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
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
        let ok = batch
            .preconditions
            .iter()
            .all(|pre| truth.get(&pre.key).cloned() == pre.expected);
        if !ok {
            return Ok(CommitOutcome::Conflict);
        }
        for k in &batch.deletes {
            truth.remove(k);
        }
        for (k, v) in batch.puts {
            truth.insert(k.clone(), v.clone());
            let mut counts = self.write_counts.lock().unwrap();
            let count = counts.entry(k.clone()).or_insert(0);
            *count += 1;
            if *count == 2 {
                self.pinned_after_second_write.lock().unwrap().insert(k, v);
            }
        }
        Ok(CommitOutcome::Committed)
    }
}

#[test]
#[should_panic(expected = "read-your-writes")]
fn stale_cache_store_fails_read_after_commit() {
    block_on(conformance::contract_read_after_commit(
        &StaleCacheStore::default(),
    ));
}

#[test]
fn stale_cache_store_passes_existing_sequential_contracts() {
    // Same violating store; the four PRE-EXISTING clauses never re-read a key
    // after a second overwrite of it, so they cannot observe the staleness.
    block_on(async {
        conformance::contract_commit_and_get(&StaleCacheStore::default()).await;
        conformance::contract_scan_by_prefix(&StaleCacheStore::default()).await;
        conformance::contract_require_absent_gates(&StaleCacheStore::default()).await;
        conformance::contract_require_value_gates(&StaleCacheStore::default()).await;
    });
}

// ---- Violating store 2: `require` bypassed for a key also being deleted ----
//
// A plausible real-world shortcut bug: "the key is being deleted this batch
// anyway, so skip re-checking its prior value." That is exactly wrong for the
// `rename` pattern (`require(old_key, current)` + `delete(old_key)`,
// `crates/core/src/metadata.rs:288,291`): it lets a stale racer's commit
// through, producing a DUPLICATED binding. Neither
// `contract_require_value_gates` nor `contract_require_absent_gates` ever
// combines a `require` precondition with a `delete` of that same key, so
// neither exercises this bug; `contract_rename_race_yields_conflict` does.

#[derive(Default)]
struct IgnoresRequireOnDeleteStore {
    truth: Mutex<HashMap<Vec<u8>, Bytes>>,
}

#[async_trait]
impl MetadataStore for IgnoresRequireOnDeleteStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.truth.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        Ok(truth
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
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
        let delete_set: HashSet<&Vec<u8>> = batch.deletes.iter().collect();
        // BUG: a `require` precondition on a key that this same batch also
        // `delete`s is treated as trivially satisfied instead of checked.
        let ok = batch.preconditions.iter().all(|pre| {
            delete_set.contains(&pre.key) || truth.get(&pre.key).cloned() == pre.expected
        });
        if !ok {
            return Ok(CommitOutcome::Conflict);
        }
        for k in &batch.deletes {
            truth.remove(k);
        }
        for (k, v) in batch.puts {
            truth.insert(k, v);
        }
        Ok(CommitOutcome::Committed)
    }
}

#[test]
#[should_panic(expected = "a stale read-then-commit must lose")]
fn ignores_require_on_delete_store_fails_rename_race() {
    block_on(conformance::contract_rename_race_yields_conflict(
        &IgnoresRequireOnDeleteStore::default(),
    ));
}

#[test]
fn ignores_require_on_delete_store_passes_existing_sequential_contracts() {
    // The bug only fires when a `require`d key is ALSO `delete`d in the same
    // batch — a shape none of the four pre-existing clauses construct.
    block_on(async {
        conformance::contract_commit_and_get(&IgnoresRequireOnDeleteStore::default()).await;
        conformance::contract_scan_by_prefix(&IgnoresRequireOnDeleteStore::default()).await;
        conformance::contract_require_absent_gates(&IgnoresRequireOnDeleteStore::default()).await;
        conformance::contract_require_value_gates(&IgnoresRequireOnDeleteStore::default()).await;
    });
}

// ---- Violating store 3: a scan index that leaks deleted keys --------------
//
// `scan` here is backed by a listing index updated on `put` but never purged
// on `delete` — literally "a `scan` that returns a torn view" (#419 brief's
// own suggested double). A rename (delete old key, put new key under the same
// prefix) then makes BOTH positions appear in one `scan()` call.
// `contract_scan_by_prefix` never deletes anything before scanning, so it
// cannot observe the leak; `contract_scan_is_consistent_cut` re-scans after a
// delete+put and does.

#[derive(Default)]
struct LeakyScanIndexStore {
    truth: Mutex<HashMap<Vec<u8>, Bytes>>,
    ever_seen: Mutex<HashSet<Vec<u8>>>,
}

#[async_trait]
impl MetadataStore for LeakyScanIndexStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.truth.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        let ever_seen = self.ever_seen.lock().unwrap();
        Ok(ever_seen
            .iter()
            .filter(|k| k.starts_with(prefix))
            .map(|k| {
                let v = truth
                    .get(k)
                    .cloned()
                    .unwrap_or_else(|| Bytes::from_static(b"<deleted-but-still-listed>"));
                (k.clone(), v)
            })
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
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
        let ok = batch
            .preconditions
            .iter()
            .all(|pre| truth.get(&pre.key).cloned() == pre.expected);
        if !ok {
            return Ok(CommitOutcome::Conflict);
        }
        // BUG: deletes purge `truth` but never `ever_seen` — the scan index
        // leaks a deleted key forever.
        for k in &batch.deletes {
            truth.remove(k);
        }
        let mut ever_seen = self.ever_seen.lock().unwrap();
        for (k, v) in batch.puts {
            ever_seen.insert(k.clone());
            truth.insert(k, v);
        }
        Ok(CommitOutcome::Committed)
    }
}

#[test]
#[should_panic(expected = "exactly one scan position")]
fn leaky_scan_index_store_fails_scan_is_consistent_cut() {
    block_on(conformance::contract_scan_is_consistent_cut(
        &LeakyScanIndexStore::default(),
    ));
}

#[test]
fn leaky_scan_index_store_passes_existing_sequential_contracts() {
    // `contract_scan_by_prefix` never deletes a key before scanning, so the
    // leaked-index bug has no delete to leak and stays invisible to it.
    block_on(async {
        conformance::contract_commit_and_get(&LeakyScanIndexStore::default()).await;
        conformance::contract_scan_by_prefix(&LeakyScanIndexStore::default()).await;
        conformance::contract_require_absent_gates(&LeakyScanIndexStore::default()).await;
        conformance::contract_require_value_gates(&LeakyScanIndexStore::default()).await;
    });
}

// ---- Violating store 4: a lost race reported as `Conflict` on a BLIND batch --
//
// Models the mistake an optimistic backend is structurally invited to make
// (#437): its substrate reports ONE lost-race error for both batch shapes
// (FoundationDB's `1020 not_committed`), so the lazy routing — "lost race ⇒
// CommitOutcome::Conflict" — is right for a conditional batch and WRONG for a
// blind one, which asserted nothing about prior state and therefore cannot lose
// a precondition. Blind writers that `?` the commit and ignore the outcome
// (`core::repair::enqueue_repair`, the custodian's desired-state writes) then
// read a dropped write as success.
//
// The bug is race-only, which is the point: sequentially this store is a
// perfectly correct `MetadataStore` and passes every OTHER clause in the suite,
// including `contract_read_after_commit` (whose repeated blind overwrites would
// catch any cruder violator that conflicted blind writes unconditionally). Only a
// clause that drives two commits CONCURRENTLY can see it — which is why
// `contract_blind_batch_is_never_conflict` has a concurrent half.

/// A future that returns `Pending` exactly once, waking itself — a yield point,
/// so two commits driven by `futures_util::future::join` on a single-threaded
/// executor genuinely overlap (both enter `commit` before either finishes).
struct YieldOnce(bool);

impl std::future::Future for YieldOnce {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

#[derive(Default)]
struct RaceConflatingStore {
    truth: Mutex<HashMap<Vec<u8>, Bytes>>,
    /// Commits currently between entry and apply — the stand-in for "another
    /// writer touched my keys before my commit landed".
    in_flight: Mutex<usize>,
}

#[async_trait]
impl MetadataStore for RaceConflatingStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.truth.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        Ok(truth
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        *self.in_flight.lock().unwrap() += 1;
        // Give a concurrent sibling the chance to enter `commit` too — without this
        // the executor would run each commit to completion and no race could form.
        YieldOnce(false).await;
        let raced = *self.in_flight.lock().unwrap() > 1;

        let mut truth = self.truth.lock().unwrap();
        let holds = batch
            .preconditions
            .iter()
            .all(|pre| truth.get(&pre.key).cloned() == pre.expected);
        if !holds {
            *self.in_flight.lock().unwrap() -= 1;
            return Ok(CommitOutcome::Conflict);
        }
        // THE BUG: the lost race is reported as `Conflict` whatever the batch's
        // shape. Correct for the conditional batch above; a swallowed write here.
        if raced {
            *self.in_flight.lock().unwrap() -= 1;
            return Ok(CommitOutcome::Conflict);
        }
        for k in &batch.deletes {
            truth.remove(k);
        }
        for (k, v) in batch.puts {
            truth.insert(k, v);
        }
        *self.in_flight.lock().unwrap() -= 1;
        Ok(CommitOutcome::Committed)
    }
}

#[test]
#[should_panic(expected = "must never conflict")]
fn race_conflating_store_fails_blind_batch_is_never_conflict() {
    block_on(conformance::contract_blind_batch_is_never_conflict(
        &RaceConflatingStore::default(),
    ));
}

#[test]
fn race_conflating_store_passes_every_other_contract() {
    // The whole rest of the suite — not just the four sequential clauses — because
    // this store's bug is invisible without concurrency, and no other clause drives
    // two commits at once. That is precisely the discriminating power
    // `contract_blind_batch_is_never_conflict` adds: without it, a backend could
    // swallow every raced blind write and stay green across every other clause here.
    block_on(async {
        conformance::contract_commit_and_get(&RaceConflatingStore::default()).await;
        conformance::contract_scan_by_prefix(&RaceConflatingStore::default()).await;
        conformance::contract_require_absent_gates(&RaceConflatingStore::default()).await;
        conformance::contract_require_value_gates(&RaceConflatingStore::default()).await;
        conformance::contract_read_after_commit(&RaceConflatingStore::default()).await;
        conformance::contract_rename_race_yields_conflict(&RaceConflatingStore::default()).await;
        conformance::contract_scan_is_consistent_cut(&RaceConflatingStore::default()).await;
    });
}

// ---- Violating store 5: a raced blind write reported as `Committed` and DROPPED ----
//
// The other half of "swallowing a blind write" (#437, and the review of the clause that
// caught it): `Conflict` is the loud way to swallow one, and this is the quiet way — the
// backend gives up on the raced batch, reports `Ok(Committed)`, and writes nothing. Every
// caller believes the write landed; none of them re-reads, because `Committed` is a claim
// that it already did.
//
// Like `RaceConflatingStore`, the bug is race-only: sequentially this is a perfectly
// correct store, so it passes every other clause in the suite. And it slips past the FIRST
// draft of `contract_blind_batch_is_never_conflict`, whose closing assertion was
// presence-conditional (`if let Some(value) = …`) — key absent ⇒ assertion skipped ⇒ green.
// The clause now requires the key to EXIST whenever either racer claimed `Committed`, which
// is what makes this store go red.

#[derive(Default)]
struct LyingCommitStore {
    truth: Mutex<HashMap<Vec<u8>, Bytes>>,
    in_flight: Mutex<usize>,
    /// Sticky: set the moment two commits are in flight at once. `in_flight` alone is not
    /// enough — the first racer decrements on its way out, so by the time the second
    /// resumes the counter reads 1 and it would not see the collision it was part of.
    collided: Mutex<bool>,
}

#[async_trait]
impl MetadataStore for LyingCommitStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.truth.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let truth = self.truth.lock().unwrap();
        Ok(truth
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a
    // backend's — the dev-only testkit helper pages over this store's own `scan`
    // (and therefore inherits `SCAN_CAP`, which a backend may not).
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        *self.in_flight.lock().unwrap() += 1;
        YieldOnce(false).await;
        if *self.in_flight.lock().unwrap() > 1 {
            *self.collided.lock().unwrap() = true;
        }
        let raced = *self.collided.lock().unwrap();

        let mut truth = self.truth.lock().unwrap();
        let holds = batch
            .preconditions
            .iter()
            .all(|pre| truth.get(&pre.key).cloned() == pre.expected);
        if !holds {
            *self.in_flight.lock().unwrap() -= 1;
            return Ok(CommitOutcome::Conflict);
        }
        // THE BUG: the raced blind batch is abandoned — and reported as if it had landed.
        if raced && batch.preconditions.is_empty() {
            *self.in_flight.lock().unwrap() -= 1;
            return Ok(CommitOutcome::Committed);
        }
        for k in &batch.deletes {
            truth.remove(k);
        }
        for (k, v) in batch.puts {
            truth.insert(k, v);
        }
        *self.in_flight.lock().unwrap() -= 1;
        Ok(CommitOutcome::Committed)
    }
}

#[test]
#[should_panic(expected = "the key is absent")]
fn lying_commit_store_fails_blind_batch_is_never_conflict() {
    block_on(conformance::contract_blind_batch_is_never_conflict(
        &LyingCommitStore::default(),
    ));
}

#[test]
fn lying_commit_store_passes_every_other_contract() {
    // Race-only, so the whole rest of the suite is green against it — including
    // `contract_commit_and_get`, whose blind puts all land because nothing races them.
    block_on(async {
        conformance::contract_commit_and_get(&LyingCommitStore::default()).await;
        conformance::contract_scan_by_prefix(&LyingCommitStore::default()).await;
        conformance::contract_require_absent_gates(&LyingCommitStore::default()).await;
        conformance::contract_require_value_gates(&LyingCommitStore::default()).await;
        conformance::contract_read_after_commit(&LyingCommitStore::default()).await;
        conformance::contract_rename_race_yields_conflict(&LyingCommitStore::default()).await;
        conformance::contract_scan_is_consistent_cut(&LyingCommitStore::default()).await;
    });
}

// ---- Violating stores 6: the value ceiling (contract clause 6; #674) ----------------
//
// One store, right but for the one [`Fault`] it is built with, so each test shows what one mistake
// costs. It splits its rows by hand instead of through `wyrd_traits::ReadRows`, which makes most of
// these mistakes impossible to write. The first four settings are no mistakes: the contract leaves
// each of them open, so the whole suite must pass them. A clause that rejects one tells a backend
// author that the contract says something it does not.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// None: an oversized value is stored, and refused on read.
    None,
    /// None: an oversized value is refused on write, for good.
    RefusedOnWrite,
    /// None: a page stops after this many rows, whatever `limit` allows, and its cursor says so.
    ShortPages(usize),
    /// None: a scan that returns its rows returns them in reverse key order. A refusal carries them
    /// in key order all the same.
    UnorderedScans,
    /// Every read returns the value, as redb's did.
    Returned,
    /// Every read leaves the row out and says nothing.
    LeftOut,
    /// `get` and pages refuse the value, but a scan returns it.
    ScanReturnsIt,
    /// `get` and scans refuse the value, but a page returns it.
    PageReturnsIt,
    /// `get` refuses the value, but a `get_many` returns it.
    ManyReturnsIt,
    /// `get` and scans refuse the value, but a page leaves the row out and says nothing.
    PageLeavesItOut,
    /// An oversized commit is answered with an unknown result, and never seen to land.
    UnknownOnWrite,
    /// An oversized commit is answered with an error that invites a retry.
    TransientOnWrite,
    /// An oversized commit is refused the first time and taken the second.
    RefusedOnce,
    /// A value of exactly the ceiling is refused too.
    OneByteEarly,
    /// The refusal names the oversized row and drops the healthy ones.
    NothingCarried,
    /// The refusal carries the healthy rows in reverse key order.
    CarriedOutOfOrder,
    /// A page stops at the oversized row and says the prefix ends there.
    EndsAtIt,
    /// A refused page's cursor is its last healthy row, though the oversized one came after.
    CursorBeforeIt,
    /// A page counts its healthy rows alone towards `limit`.
    PageCountsHealthyRows,
    /// The scan cap counts the healthy rows alone.
    CapCountsHealthyRows,
    /// The oversized value is reported before the cap is checked.
    ReportedBeforeTheCap,
}

/// What a store may not do.
const MISTAKES: [Fault; 17] = [
    Fault::Returned,
    Fault::LeftOut,
    Fault::ScanReturnsIt,
    Fault::PageReturnsIt,
    Fault::ManyReturnsIt,
    Fault::PageLeavesItOut,
    Fault::UnknownOnWrite,
    Fault::TransientOnWrite,
    Fault::RefusedOnce,
    Fault::OneByteEarly,
    Fault::NothingCarried,
    Fault::CarriedOutOfOrder,
    Fault::EndsAtIt,
    Fault::CursorBeforeIt,
    Fault::PageCountsHealthyRows,
    Fault::CapCountsHealthyRows,
    Fault::ReportedBeforeTheCap,
];

struct CeilingStore {
    truth: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    cap: usize,
    fault: Fault,
    refused: Mutex<bool>,
}

type Row = (Vec<u8>, Bytes);

impl CeilingStore {
    fn new(fault: Fault, cap: usize) -> Self {
        Self {
            truth: Mutex::default(),
            cap,
            fault,
            refused: Mutex::new(false),
        }
    }

    fn is_oversized(&self, value: &Bytes) -> bool {
        match self.fault {
            Fault::Returned => false,
            Fault::OneByteEarly => value.len() >= MAX_VALUE_BYTES,
            _ => value.len() > MAX_VALUE_BYTES,
        }
    }

    /// What a read that met `rows` answers.
    fn answer(&self, rows: Vec<Row>, next: Option<Vec<u8>>) -> Result<ScanPage> {
        let (oversized, mut healthy): (Vec<Row>, Vec<Row>) = rows
            .into_iter()
            .partition(|(_, value)| self.is_oversized(value));
        if oversized.is_empty() || self.fault == Fault::LeftOut {
            return Ok((healthy, next));
        }
        let next = match self.fault {
            Fault::CursorBeforeIt => next.and(healthy.last().map(|(key, _)| key.clone())),
            _ => next,
        };
        if self.fault == Fault::CarriedOutOfOrder {
            healthy.reverse();
        }
        Err(BoxError::from(ValueCeilingExceeded {
            ceiling: MAX_VALUE_BYTES,
            oversized: oversized
                .into_iter()
                .map(|(key, value)| OversizedValue {
                    key,
                    bytes: value.len(),
                })
                .collect(),
            admissible: match self.fault {
                Fault::NothingCarried => Vec::new(),
                _ => healthy,
            },
            next,
        }))
    }

    /// What a page that met `rows` answers.
    fn page(&self, mut rows: Vec<Row>, next: Option<Vec<u8>>) -> Result<ScanPage> {
        match self.fault {
            Fault::PageReturnsIt => Ok((rows, next)),
            Fault::PageLeavesItOut => {
                rows.retain(|(_, value)| !self.is_oversized(value));
                let last = rows.last().map(|(key, _)| key.clone());
                Ok((rows, next.and(last)))
            }
            _ => self.answer(rows, next),
        }
    }

    fn healthy_rows(&self, rows: &[Row]) -> usize {
        rows.iter()
            .filter(|(_, value)| !self.is_oversized(value))
            .count()
    }
}

#[async_trait]
impl MetadataStore for CeilingStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let found = self.truth.lock().unwrap().get(key).cloned();
        let row = found.map(|value| (key.to_vec(), value));
        let (rows, _) = self.answer(row.into_iter().collect(), None)?;
        Ok(rows.into_iter().next().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_traits::get_many_admits(keys.len())?;
        // One lock for every key, so the answer is one cut.
        let found: BTreeMap<Vec<u8>, Bytes> = {
            let truth = self.truth.lock().unwrap();
            keys.iter()
                .filter_map(|key| truth.get_key_value(*key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        };
        if self.fault != Fault::ManyReturnsIt {
            self.answer(found.clone().into_iter().collect(), None)?;
        }
        Ok(keys.iter().map(|key| found.get(*key).cloned()).collect())
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<Row>> {
        let rows: Vec<Row> = {
            let truth = self.truth.lock().unwrap();
            let under = truth.iter().filter(|(key, _)| key.starts_with(prefix));
            under.map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        let counted = match self.fault {
            Fault::CapCountsHealthyRows => self.healthy_rows(&rows),
            _ => rows.len(),
        };
        let reported_first =
            self.fault == Fault::ReportedBeforeTheCap && self.healthy_rows(&rows) < rows.len();
        if counted > self.cap && !reported_first {
            return Err(BoxError::from(ScanCapExceeded {
                cap: self.cap,
                prefix: prefix.to_vec(),
            }));
        }
        if self.fault == Fault::ScanReturnsIt {
            return Ok(rows);
        }
        let (mut rows, _) = self.answer(rows, None)?;
        if self.fault == Fault::UnorderedScans {
            rows.reverse();
        }
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let mut limit = page_limit(limit, self.cap, prefix)?;
        if let Fault::ShortPages(rows) = self.fault {
            limit = limit.min(rows);
        }
        let start = page_start(prefix, after);
        let mut rows: Vec<Row> = Vec::new();
        let mut bytes = 0;
        for (key, value) in self.truth.lock().unwrap().iter() {
            let ahead = match start {
                PageStart::Prefix => true,
                PageStart::After(cursor) => key.as_slice() > cursor,
                PageStart::PastPrefix => false,
            };
            if !key.starts_with(prefix) || !ahead {
                continue;
            }
            // Clause 7: the page ends before the row that would pass its byte budget. A
            // refused value is not kept, so its row weighs its key alone.
            let kept = if self.is_oversized(value) {
                0
            } else {
                value.len()
            };
            bytes += key.len() + kept;
            if let Some((last, _)) = rows.last().filter(|_| bytes > SCAN_PAGE_BYTES) {
                let next = Some(last.clone());
                return self.page(rows, next);
            }
            rows.push((key.clone(), value.clone()));
            if self.fault == Fault::EndsAtIt && self.is_oversized(value) {
                return self.page(rows, None);
            }
            let counted = match self.fault {
                Fault::PageCountsHealthyRows => self.healthy_rows(&rows),
                _ => rows.len(),
            };
            if page_is_full(counted, limit) {
                let next = Some(key.clone());
                return self.page(rows, next);
            }
        }
        self.page(rows, None)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        if batch
            .puts
            .iter()
            .any(|(_, value)| value.len() > MAX_VALUE_BYTES)
        {
            let refused_before = std::mem::replace(&mut *self.refused.lock().unwrap(), true);
            let definite = || Err(BoxError::from("the value is too large"));
            match self.fault {
                Fault::RefusedOnWrite => return definite(),
                Fault::RefusedOnce if !refused_before => return definite(),
                Fault::UnknownOnWrite => {
                    return Err(BoxError::from(CommitUnknownResult {
                        backend: "violating",
                        code: None,
                        detail: "the oversized batch".into(),
                        may_still_commit: true,
                    }))
                }
                Fault::TransientOnWrite => {
                    return Err(BoxError::from(TransientFault::new("the oversized batch")))
                }
                _ => {}
            }
        }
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
        truth.extend(batch.puts);
        Ok(CommitOutcome::Committed)
    }
}

fn run_the_ceiling_clause(fault: Fault) {
    let store = CeilingStore::new(fault, wyrd_traits::SCAN_CAP);
    block_on(conformance::contract_reads_refuse_an_oversized_value(
        &store,
    ));
}

fn run_the_cap_clause(fault: Fault) {
    let cap = conformance::LOWERED_SCAN_CAP;
    let store = CeilingStore::new(fault, cap);
    block_on(conformance::contract_scan_cap_counts_an_oversized_row(
        &store, cap,
    ));
}

/// Drive `fault`'s store as a backend's driver drives its own: through both runners.
fn run_the_whole_suite(fault: Fault) {
    block_on(async {
        let store = |cap| async move { CeilingStore::new(fault, cap) };
        conformance::run_all(|_| store(wyrd_traits::SCAN_CAP)).await;
        conformance::run_all_cap_scoped(|_, cap| store(cap)).await;
    });
}

#[test]
fn a_store_that_refuses_on_read_or_on_write_passes_the_whole_suite() {
    run_the_whole_suite(Fault::None);
    run_the_whole_suite(Fault::RefusedOnWrite);
}

/// A page bound is a bound, not a size to fill: a page may hold the row before the oversized one,
/// that row alone or the two of them, and leave the rest to its cursor.
#[test]
fn a_store_whose_pages_stop_short_passes_the_whole_suite() {
    run_the_whole_suite(Fault::ShortPages(1));
    run_the_whole_suite(Fault::ShortPages(2));
}

/// The order of the rows a scan returns is its own. Only a refusal carries them in key order.
#[test]
fn a_store_whose_scans_come_in_any_order_passes_the_whole_suite() {
    run_the_whole_suite(Fault::UnorderedScans);
}

/// Each runner drives its clause, so a backend's driver has nothing to add.
#[test]
#[should_panic(expected = "get met a value past the ceiling")]
fn run_all_drives_the_ceiling_clause() {
    run_the_whole_suite(Fault::Returned);
}

#[test]
#[should_panic(expected = "an oversized row counts as a row")]
fn run_all_cap_scoped_drives_the_cap_clause() {
    run_the_whole_suite(Fault::CapCountsHealthyRows);
}

/// Every mistake is invisible to the clauses that commit only small values.
#[test]
fn the_ceiling_faults_pass_the_rest_of_the_suite() {
    for fault in MISTAKES {
        let store = || CeilingStore::new(fault, wyrd_traits::SCAN_CAP);
        let cap = conformance::LOWERED_SCAN_CAP;
        block_on(async {
            conformance::contract_commit_and_get(&store()).await;
            conformance::contract_scan_by_prefix(&store()).await;
            conformance::contract_require_absent_gates(&store()).await;
            conformance::contract_require_value_gates(&store()).await;
            conformance::contract_read_after_commit(&store()).await;
            conformance::contract_scan_is_consistent_cut(&store()).await;
            conformance::contract_scan_page_orders_by_raw_bytes(&store()).await;
            conformance::contract_scan_page_cursor_is_exclusive(&store()).await;
            conformance::contract_scan_page_limit_bounds_the_page(&store()).await;
            conformance::contract_scan_page_escapes_the_scan_cap(
                &CeilingStore::new(fault, cap),
                cap,
            )
            .await;
        });
    }
}

#[test]
#[should_panic(expected = "get met a value past the ceiling")]
fn a_store_that_returns_an_oversized_value_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::Returned);
}

#[test]
#[should_panic(expected = "get met a value past the ceiling")]
fn a_store_that_leaves_an_oversized_row_out_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::LeftOut);
}

#[test]
#[should_panic(expected = "a scan met a value past the ceiling")]
fn a_store_whose_scan_alone_returns_an_oversized_value_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::ScanReturnsIt);
}

#[test]
#[should_panic(expected = "get_many met a value past the ceiling")]
fn a_store_whose_get_many_alone_returns_an_oversized_value_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::ManyReturnsIt);
}

#[test]
#[should_panic(expected = "scan_page returned a value past the ceiling")]
fn a_store_whose_page_alone_returns_an_oversized_value_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::PageReturnsIt);
}

#[test]
#[should_panic(expected = "the walk must name the oversized row exactly once")]
fn a_store_whose_page_leaves_an_oversized_row_out_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::PageLeavesItOut);
}

#[test]
#[should_panic(expected = "an unknown result is not a refusal")]
fn a_store_that_answers_an_oversized_commit_with_unknown_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::UnknownOnWrite);
}

#[test]
#[should_panic(expected = "an unknown result is not a refusal")]
fn a_store_that_answers_an_oversized_commit_with_unknown_fails_the_cap_clause() {
    run_the_cap_clause(Fault::UnknownOnWrite);
}

#[test]
#[should_panic(expected = "whose class is not terminal")]
fn a_store_that_invites_a_retry_of_an_oversized_commit_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::TransientOnWrite);
}

#[test]
#[should_panic(expected = "must be the same every time")]
fn a_store_that_takes_an_oversized_value_on_the_retry_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::RefusedOnce);
}

#[test]
#[should_panic(expected = "get must return a value of exactly")]
fn a_store_whose_ceiling_is_one_byte_low_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::OneByteEarly);
}

#[test]
#[should_panic(expected = "must carry every other row")]
fn a_store_whose_refusal_drops_the_healthy_rows_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::NothingCarried);
}

#[test]
#[should_panic(expected = "must carry its rows in key order")]
fn a_store_whose_refusal_is_out_of_order_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::CarriedOutOfOrder);
}

#[test]
#[should_panic(expected = "must carry its rows in key order")]
fn a_store_whose_refusal_is_out_of_order_fails_the_cap_clause() {
    run_the_cap_clause(Fault::CarriedOutOfOrder);
}

#[test]
#[should_panic(expected = "must still deliver every healthy row once")]
fn a_store_whose_walk_ends_at_the_oversized_row_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::EndsAtIt);
}

#[test]
#[should_panic(expected = "`next` must be the last key returned")]
fn a_store_whose_cursor_stops_before_the_oversized_row_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::CursorBeforeIt);
}

#[test]
#[should_panic(expected = "a page must not exceed the caller's limit")]
fn a_store_whose_page_does_not_count_the_oversized_row_fails_the_ceiling_clause() {
    run_the_ceiling_clause(Fault::PageCountsHealthyRows);
}

#[test]
#[should_panic(expected = "an oversized row counts as a row")]
fn a_store_whose_cap_does_not_count_the_oversized_row_fails_the_cap_clause() {
    run_the_cap_clause(Fault::CapCountsHealthyRows);
}

#[test]
#[should_panic(expected = "an oversized row counts as a row")]
fn a_store_that_reports_the_oversized_value_before_the_cap_fails_the_cap_clause() {
    run_the_cap_clause(Fault::ReportedBeforeTheCap);
}
