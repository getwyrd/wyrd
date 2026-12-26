//! Commit-protocol concurrency tests on madsim's deterministic, single-threaded
//! scheduler (ADR-0009), driven through **both** `MetadataStore` implementations —
//! the deterministic redb backend and the deterministic **simulated-TiKV model**
//! (`support::SimTikvMetadataStore`) — so the identical exactly-one-winner property
//! pins the trait by two implementations (ADR-0006; proposal 0015 §"Pinning the
//! trait with the second implementation", accepted
//! `docs/design/proposals/accepted/0015-milestone-4-production-metadata-backend-revised.md:546-555`).
//!
//! madsim interleaves the spawned writer tasks at their `.await` boundaries from the
//! run seed. **What decides "which writer wins" — and how large the schedule space
//! is — differs by backend, and pinning the trait with a second implementation is
//! exactly what surfaces that:**
//!
//! * on **redb**, each `commit()` is one synchronous write transaction — indivisible,
//!   so the scheduler only chooses the *order* of whole commits and the version
//!   compare-and-set trivially admits exactly one;
//! * on **TiKV**, a `commit()` is a 2PC that **awaits on network I/O mid-flight**, so
//!   the scheduler can interleave a second writer *inside* a commit — a strictly
//!   larger schedule space than redb's. The simulated-TiKV model renders that await
//!   boundary explicitly; the version compare-and-set *still* yields exactly one
//!   winner because the decision is taken at an atomic prewrite lock-grab, not spread
//!   across the await (proposal 0015 lines 549-555).
//!
//! So determinism here rests on madsim's seed-reproducible scheduler, **not** on the
//! old redb-shaped claim that "each `commit()` is internally synchronous, no await
//! inside, so the only question is which writer commits first" — which is untrue of a
//! TiKV commit that awaits on network I/O mid-flight. The two seed-pinned tests below
//! (`sim_tikv_reaches_mid_commit_interleaving_and_one_wins` and its demonstrated-red
//! twin) prove the corrected reasoning: the mid-commit interleaving is genuinely
//! reached, and exactly one writer still wins across it.
//!
//! **Name binding across id reuse (#1246).** The second half of this file races
//! name-addressed reads and name-pinned overwrites of one name against a churner that deletes
//! the name and issues its id to another object (sometimes an empty one), then back. The
//! property: a read of the name answers only an object the name bound, and an overwrite of
//! the name never lands on the other object. It has two demonstrated-red twins, which the same
//! seeds drive onto the other object. One is the composition the gateway used before #1246 (the
//! name turned into an id once, then read and overwritten by that id). The other is the named
//! lookup itself over a store whose `get_many` reads its keys one after the other: the lookup
//! shows what a name binds by reading the name and its record at one instant (#1346,
//! ADR-0051), so a multi-key read that is not one cut breaks it.
//!
//! **The inode allocator under a damaged counter (#1247).** The third part races writers that
//! allocate an id with core's allocator and then create an object under it, on the
//! simulated-FoundationDB store with commit ambiguity armed, while the counter is damaged at a
//! seed-chosen point with a writer in flight between its allocation and its create. The
//! property: no id is handed out while durable state is keyed by it, no allocation returns 0
//! or wraps, every allocation keeps the retry budget, and every acknowledged object reads back
//! while a writer that lost left no dirent. A run of deleted objects whose bytes await the
//! custodian sits where the race begins, longer than any walk can pass in half a budget, so
//! every seed's walks stop on time and race their progress writes under the nemesis, and a
//! reset after the damage walks the run again. It mints chunk ids with its own minter, so it
//! claims the allocator property only, not the chunk-id one (#1245).
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`); without it this file
//! compiles to nothing, so a normal `cargo test` neither builds nor runs it.

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_core::inode_alloc::{
    self, AllocBudgetSpent, AllocRuntime, ALLOC_BUDGET_MILLIS, NEXT_INODE_KEY,
};
use wyrd_core::metadata::{self, EcScheme, NameBindingUnstable, NamePin, NamedPrior, Unlinked};
use wyrd_core::{read, write};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    CommitOutcome, CommitUnknownResult, MetadataStore, Result, ScanPage, WriteBatch,
};

#[path = "support/mod.rs"]
mod support;
use support::{FdbFidelity, Fidelity, Observations, SimFdbMetadataStore, SimTikvMetadataStore};

const CHUNK: usize = 4;
const LEASE_EXPIRY: u64 = 6_000;
// Exercise the concurrent commit over the default erasure-coded data path (n = 9
// fragments per chunk), not just M0 single-fragment replication (M1.6).
const RS: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };

/// A committed, reproduces-forever seed (ADR-0009; proposal 0015 lines 539, 660):
/// the two seed-pinned tests below build the runtime with this fixed seed, so they
/// replay the *same* interleaving on every run, on every machine. Value spells
/// "M4.7" (`b"M4.7"` big-endian) — a mnemonic, not a magic constant.
const PINNED_INTERLEAVING_SEED: u64 = 0x4D34_2E37;

/// A unique, deterministic chunk-id generator starting just above `base`.
fn ids_from(base: u128) -> impl FnMut() -> u128 {
    let mut n = base;
    move || {
        n += 1;
        n
    }
}

/// The shared exactly-one-winner property, written against the `MetadataStore`
/// **trait** so redb and the simulated-TiKV model run the byte-identical race
/// ("shared, not forked" — proposal 0015 lines 548, 656). Four writers read the same
/// prior version, stage independently, then race to commit the version-conditional
/// CAS; exactly one must win and the version must bump exactly once, under whatever
/// interleaving the seed picks.
async fn exactly_one_writer_wins_over<M>(meta: Arc<M>)
where
    M: MetadataStore + 'static,
{
    let dir = tempfile::tempdir().expect("temp dir");
    let chunks = Arc::new(FsChunkStore::open(dir.path()).expect("fs store"));

    // An existing object at version 1.
    let v0 = write::plan_write(b"v0", CHUNK, RS, ids_from(1)).unwrap();
    write::intent(&*meta, &v0, LEASE_EXPIRY).await.unwrap();
    write::write_fragments(&*chunks, &v0).await.unwrap();
    write::commit_create(&*meta, None, 0, "obj", 1, &v0, 0)
        .await
        .unwrap();
    write::release(&*meta, &v0).await.unwrap();
    let prior = read::read_inode(&*meta, 1).await.unwrap().unwrap();

    // Four writers read the same prior, stage independently, then race to commit.
    // madsim schedules their interleaving from the seed.
    let mut handles = Vec::new();
    for i in 0..4u128 {
        let meta = Arc::clone(&meta);
        let chunks = Arc::clone(&chunks);
        let prior = prior.clone();
        handles.push(madsim::task::spawn(async move {
            let plan =
                write::plan_write(b"contended", CHUNK, RS, ids_from(0x1000 * (i + 1))).unwrap();
            write::intent(&*meta, &plan, LEASE_EXPIRY).await.unwrap();
            write::write_fragments(&*chunks, &plan).await.unwrap();
            let outcome = write::commit_overwrite(&*meta, None, 1, &prior, &plan, 0)
                .await
                .unwrap();
            if outcome == CommitOutcome::Committed {
                write::release(&*meta, &plan).await.unwrap();
            }
            outcome
        }));
    }

    let mut winners = 0;
    for handle in handles {
        if handle.await.unwrap() == CommitOutcome::Committed {
            winners += 1;
        }
    }

    assert_eq!(
        winners, 1,
        "exactly one concurrent writer must win the commit"
    );
    let after = read::read_inode(&*meta, 1).await.unwrap().unwrap();
    assert_eq!(
        after.version,
        prior.version + 1,
        "version bumped exactly once"
    );

    // The committed object is whole and readable (the winner's content).
    let bytes = read::read_path(&*meta, &*chunks, 0, "obj").await.unwrap();
    assert_eq!(bytes.as_deref(), Some(&b"contended"[..]));
}

/// Exactly-one-winner over the **deterministic redb backend** (the Tier-0 spine,
/// unchanged — proposal 0015 lines 489-499).
#[madsim::test]
async fn exactly_one_concurrent_writer_wins_redb() {
    let meta = Arc::new(RedbMetadataStore::in_memory().expect("redb"));
    exactly_one_writer_wins_over(meta).await;
}

/// Exactly-one-winner over the **second implementation** — the simulated-TiKV model,
/// whose commit awaits on (simulated) network I/O mid-flight. The identical property
/// body drives it, pinning the trait by two implementations (ADR-0006).
#[madsim::test]
async fn exactly_one_concurrent_writer_wins_sim_tikv() {
    let meta = Arc::new(SimTikvMetadataStore::new());
    exactly_one_writer_wins_over(meta).await;
}

/// Run the four-writer race over the simulated-TiKV model at the fixed
/// [`PINNED_INTERLEAVING_SEED`] and return what the store observed. The inner
/// assertions (exactly one winner, version bumped once) hold for **both**
/// fidelities — only the *reachability of the mid-commit interleaving* differs.
fn run_pinned_race(fidelity: Fidelity) -> Observations {
    let rt = madsim::runtime::Runtime::with_seed_and_config(
        PINNED_INTERLEAVING_SEED,
        madsim::Config::default(),
    );
    rt.block_on(async move {
        let meta = Arc::new(SimTikvMetadataStore::with_fidelity(fidelity));
        exactly_one_writer_wins_over(Arc::clone(&meta)).await;
        meta.observations()
    })
}

/// The corrected interleaving coverage (proposal 0015 lines 549-555): a
/// **committed, reproduces-forever seed** proving the two things the old redb-shaped
/// rationale conflated — (1) the mid-commit `.await` boundary is genuinely reached (a
/// writer's prewrite observes another writer *mid-commit*, a schedule redb's
/// indivisible commit cannot produce) and (2) the version CAS still yields exactly
/// one winner under that interleaving (asserted inside `run_pinned_race`).
#[test]
fn sim_tikv_reaches_mid_commit_interleaving_and_one_wins() {
    let obs = run_pinned_race(Fidelity::AwaitInsideCommit);
    assert!(
        obs.mid_commit_lock_conflicts >= 1,
        "the await-inside-commit model must reach a schedule where a writer's \
         prewrite observes another writer mid-commit (else the exactly-one-winner \
         coverage is vacuous); saw {} mid-commit observations",
        obs.mid_commit_lock_conflicts,
    );
}

/// The demonstrated-red twin (cf. `crates/metadata-conformance/tests/demonstrated_red.rs`):
/// the **synchronous, redb-shaped** commit — "no await inside" — is a correct store
/// (exactly one winner, so `run_pinned_race`'s inner assertions still pass) but, being
/// indivisible, can NEVER reach the mid-commit interleaving. Same seed, same race: the
/// observation count stays 0, so the `>= 1` assertion the await model satisfies panics
/// here. That is what makes the interleaving coverage load-bearing rather than a
/// tautology — and it is exactly the redb-shaped assumption the module header used to
/// state as the ground of determinism.
#[test]
#[should_panic(expected = "observes another writer mid-commit")]
fn synchronous_redb_shaped_commit_never_reaches_the_interleaving() {
    let obs = run_pinned_race(Fidelity::SynchronousRedbShaped);
    assert!(
        obs.mid_commit_lock_conflicts >= 1,
        "the await-inside-commit model must reach a schedule where a writer's \
         prewrite observes another writer mid-commit (else the exactly-one-winner \
         coverage is vacuous); saw {} mid-commit observations",
        obs.mid_commit_lock_conflicts,
    );
}

/// Regression (Codex P2 on #447): a **blind** (precondition-free) batch that loses a
/// mid-commit lock race must surface as `Err`, never `Ok(Conflict)`. The real adapter
/// keeps blind write-write races as `Err` (`crates/metadata-tikv/src/lib.rs:382-414`)
/// precisely so the many blind writers that `await?` and ignore the `CommitOutcome`
/// (`core::write::intent` -> `metadata::put_pending` / `sweep_pending`) cannot read a
/// masked `Conflict` as success and silently drop the write. Two concurrent blind puts
/// to the same key are swept across seeds so the mid-commit interleaving is genuinely
/// reached; whenever it is, the loser is `Err` and exactly one writer commits — and no
/// seed ever yields `Ok(Conflict)` from a blind batch. `Conflict` stays reserved for a
/// failed precondition, matching the trait contract.
#[test]
fn blind_batch_lost_lock_race_is_err_never_conflict() {
    let mut reached_interleaving = false;
    for seed in 0..256u64 {
        let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        let (outcomes, obs) = rt.block_on(async {
            let meta = Arc::new(SimTikvMetadataStore::with_fidelity(
                Fidelity::AwaitInsideCommit,
            ));
            let mut handles = Vec::new();
            for i in 0..2u8 {
                let meta = Arc::clone(&meta);
                handles.push(madsim::task::spawn(async move {
                    meta.commit(WriteBatch::new().put(b"blind-key".to_vec(), vec![i]))
                        .await
                }));
            }
            let mut outcomes = Vec::new();
            for handle in handles {
                outcomes.push(handle.await.unwrap());
            }
            (outcomes, meta.observations())
        });

        // Invariant under EVERY schedule: a blind batch never reports Ok(Conflict) — that
        // would be a lost write masquerading as a benign "someone else won" outcome.
        for outcome in &outcomes {
            assert!(
                !matches!(outcome, Ok(CommitOutcome::Conflict)),
                "blind batch returned Ok(Conflict) (a masked lost write) at seed {seed}: \
                 {outcomes:?}",
            );
        }

        // When the interleaving is actually reached, the loser is Err and exactly one
        // writer commits — the second implementation now surfaces the production error.
        if obs.mid_commit_lock_conflicts >= 1 {
            reached_interleaving = true;
            let errs = outcomes.iter().filter(|o| o.is_err()).count();
            let committed = outcomes
                .iter()
                .filter(|o| matches!(o, Ok(CommitOutcome::Committed)))
                .count();
            assert_eq!(
                errs, 1,
                "interleaved blind race must yield exactly one Err (seed {seed}): {outcomes:?}",
            );
            assert_eq!(
                committed, 1,
                "interleaved blind race must yield exactly one Committed (seed {seed}): \
                 {outcomes:?}",
            );
        }
    }
    assert!(
        reached_interleaving,
        "no seed in 0..256 reached the mid-commit interleaving for two blind writers; \
         the regression assertion would be vacuous",
    );
}

// ─────────────────────── name binding across id reuse (#1246) ───────────────────────

/// The parent both names live under, and the one id the churner keeps issuing again.
const NB_PARENT: u64 = 0;
const NB_ID: u64 = 1;
/// The name under test, and the other object its id is issued to.
const NB_A: &str = "a";
const NB_X: &str = "x";
/// Delete-and-reissue rounds per run: each frees the id from `a`, issues it to `x`, frees it
/// from `x` and issues it to a new generation of `a`.
const NB_ROUNDS: u64 = 8;
const NB_READERS: u64 = 3;
/// The most reads one reader makes, and the most PUTs the overwriter makes: each keeps going
/// while the churner runs, up to this many.
const NB_READS_EACH: u64 = 96;
const NB_OVERWRITES: u64 = 96;
/// One chunk holds any object here, so a PUT's commit reads one lease guard: a commit that
/// lands soon after its record read, as a small object's does.
const NB_CHUNK: usize = 64;
/// The most simulated ms one call of a jittered store waits before it runs.
const NB_JITTER_MS: u64 = 12;
/// The most simulated ms the churner keeps each object bound before it frees the id again: a
/// live object, long enough for a whole jittered overwrite to land on it.
const NB_HOLD_MS: u64 = 60;
/// The most times the churner retries a commit that lost a race (to a reader's confirmation
/// or to the overwriter) before it calls the run wedged.
const NB_RETRIES: usize = 256;
/// Seeds the twin sweep runs at; [`named_reads_and_overwrites_never_reach_the_other_object`]
/// runs at the seeds `cargo xtask dst` sweeps.
const NB_SWEEP: u64 = 32;

/// How the readers and the overwriter reach the object `a` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// The name-addressed lookups and the name-pinned overwrite (#1246).
    Named,
    /// The demonstrated-red twin: the name turned into an id once, then read and overwritten
    /// by that id — the composition the gateway used before #1246.
    ById,
    /// The second demonstrated-red twin: the named lookups and overwrite of [`Reach::Named`],
    /// over a store whose `get_many` reads each key at its own instant ([`Jittered::torn`]).
    NamedOverTornReads,
}

/// What one run of the race observed.
#[derive(Debug, Default, Clone, Copy)]
struct BindingTally {
    /// Answers for `a` that were not a generation `a` bound: the defect.
    foreign_answers: u64,
    /// `x` generations an overwrite of `a` replaced: the defect.
    foreign_overwrites: u64,
    served: u64,
    not_found: u64,
    unstable: u64,
    overwrites_committed: u64,
    overwrites_lost: u64,
    /// Commits carrying preconditions and nothing else: the confirmation a named read spent on
    /// an empty root before `get_many` (#1246). No named read or overwrite sends one now.
    commit_confirms: u64,
    /// Reads of `a`'s name and record together that found the name unbound. The lookup had read
    /// the name bound just before, so the churner's delete landed between its two reads: the
    /// window the read at one instant closes.
    unbound_at_the_cut: u64,
}

impl BindingTally {
    fn add(&mut self, other: Self) {
        self.foreign_answers += other.foreign_answers;
        self.foreign_overwrites += other.foreign_overwrites;
        self.served += other.served;
        self.not_found += other.not_found;
        self.unstable += other.unstable;
        self.overwrites_committed += other.overwrites_committed;
        self.overwrites_lost += other.overwrites_lost;
        self.commit_confirms += other.commit_confirms;
        self.unbound_at_the_cut += other.unbound_at_the_cut;
    }
}

/// Every generation `a` was ever written with, by ETag: registered before its commit, so a
/// reader that sees it can judge it. A `BTreeMap`, so nothing here iterates in a seed-free
/// order.
type Ours = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
type Tally = Arc<Mutex<BindingTally>>;
/// Set by the churner once its last round is done: the readers and the overwriter run until it.
type Done = Arc<AtomicBool>;

/// A store whose every call first waits a seed-chosen 0..=[`NB_JITTER_MS`] simulated ms:
/// latency that varies per call, as a real cluster's does. It is what lets one lookup's
/// dirent read and record read straddle the churner's whole delete-and-reissue, which a store
/// answering every call in one fixed hop never schedules.
struct Jittered<M> {
    inner: Arc<M>,
    rng: Mutex<rand_chacha::ChaCha8Rng>,
    tally: Tally,
    /// Answer a `get_many` one key at a time, each after its own wait: the loop over `get` that
    /// the seam forbids a store (ADR-0051, the one-cut clause). The demonstrated-red twin only.
    torn: bool,
}

impl<M> Jittered<M> {
    /// Its jitter drawn from the run seed and `salt`, so each task's jitter differs and the
    /// whole run still replays from the seed (ADR-0009). What it observes of the lookups is
    /// counted in `tally`.
    fn new(inner: Arc<M>, salt: u64, tally: Tally) -> Self {
        use rand::SeedableRng;
        let seed = madsim::runtime::Handle::current().seed() ^ salt;
        Self {
            inner,
            rng: Mutex::new(rand_chacha::ChaCha8Rng::seed_from_u64(seed)),
            tally,
            torn: false,
        }
    }

    /// This store, its `get_many` no longer one cut when `reach` is the twin that needs it so.
    fn torn_for(mut self, reach: Reach) -> Self {
        self.torn = reach == Reach::NamedOverTornReads;
        self
    }

    async fn jitter(&self) {
        let ms = {
            use rand::Rng;
            self.rng.lock().unwrap().next_u64() % (NB_JITTER_MS + 1)
        };
        madsim::time::sleep(Duration::from_millis(ms)).await;
    }
}

#[async_trait::async_trait]
impl<M: MetadataStore> MetadataStore for Jittered<M> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.jitter().await;
        self.inner.get(key).await
    }

    /// One wait, then the model's own `get_many`: one cut, as on every store. Never the
    /// testkit's loop over `get`, which would put a wait between two keys of one read. Only the
    /// torn twin does that, on purpose.
    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        if self.torn {
            return wyrd_testkit::test_double_get_many(self, keys).await;
        }
        self.jitter().await;
        let answer = self.inner.get_many(keys).await?;
        let name = metadata::dirent_key(NB_PARENT, NB_A);
        if keys.first() == Some(&name.as_slice()) && answer.first() == Some(&None) {
            self.tally.lock().unwrap().unbound_at_the_cut += 1;
        }
        Ok(answer)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.jitter().await;
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.jitter().await;
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        if batch.puts.is_empty() && batch.deletes.is_empty() && !batch.preconditions.is_empty() {
            self.tally.lock().unwrap().commit_confirms += 1;
        }
        self.jitter().await;
        self.inner.commit(batch).await
    }
}

/// Generation `round` of `x`: every even one **empty**, with one ETag for all of them, so
/// their records are byte-identical and no number of separate reads tells them apart from each
/// other: only a read of the name and the record at one instant does
/// (`resolve_named_chunk_map`'s doc).
fn x_generation(round: u64) -> (Vec<u8>, String) {
    if round.is_multiple_of(2) {
        (Vec::new(), "x-empty".to_owned())
    } else {
        (
            format!("x:{round}:another object").into_bytes(),
            format!("x-{round}"),
        )
    }
}

/// `data` planned under `etag`, its leases taken and fragments written; nothing committed.
async fn nb_planned<M: MetadataStore>(
    meta: &M,
    chunks: &FsChunkStore,
    data: &[u8],
    etag: &str,
    next_id: &mut impl FnMut() -> u128,
) -> write::WritePlan {
    let mut plan = write::plan_write(data, NB_CHUNK, EcScheme::None, next_id).unwrap();
    plan.object_meta.etag = Some(etag.to_owned());
    write::intent(meta, &plan, LEASE_EXPIRY).await.unwrap();
    write::write_fragments(chunks, &plan).await.unwrap();
    plan
}

/// Create `name` at [`NB_ID`] from `plan`, retrying a commit that lost a race.
async fn nb_create<M: MetadataStore>(meta: &M, name: &str, plan: &write::WritePlan) {
    for _ in 0..NB_RETRIES {
        let outcome = write::commit_create(meta, None, NB_PARENT, name, NB_ID, plan, 0)
            .await
            .unwrap();
        if outcome == CommitOutcome::Committed {
            write::release(meta, plan).await.unwrap();
            return;
        }
    }
    panic!("the churner's create of {name} lost {NB_RETRIES} races in a row");
}

/// Unlink `name`, retrying a removal that lost a race; the record it removed.
async fn nb_unlink<M: MetadataStore>(meta: &M, name: &str) -> metadata::InodeRecord {
    for _ in 0..NB_RETRIES {
        match metadata::unlink(meta, None, NB_PARENT, name, 0)
            .await
            .unwrap()
        {
            Some(Unlinked {
                outcome: CommitOutcome::Committed,
                inode,
            }) => return inode.expect("the churner's names never dangle"),
            Some(Unlinked { .. }) => {}
            None => panic!("{name} is unbound under the churner, its only remover"),
        }
    }
    panic!("the churner's unlink of {name} lost {NB_RETRIES} races in a row");
}

/// The churner: the one writer of `x` and the one remover of both names. It frees the id from
/// `a`, issues it to `x`, keeps `x` a while, frees it, and issues it to a new generation of `a`.
/// The `x` record it removes must be the one it wrote: anything else is an overwrite of `a`
/// that landed on `x`.
async fn nb_churn<M: MetadataStore>(
    meta: Arc<M>,
    chunks: Arc<FsChunkStore>,
    ours: Ours,
    tally: Tally,
    done: Done,
) {
    use rand::SeedableRng;
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(madsim::runtime::Handle::current().seed());
    let mut pause = move || {
        use rand::Rng;
        Duration::from_millis(rng.next_u64() % (NB_HOLD_MS + 1))
    };
    let mut next_id = ids_from(0x10_0000);
    for round in 0..NB_ROUNDS {
        nb_unlink(&*meta, NB_A).await;
        let (data, etag) = x_generation(round);
        let plan = nb_planned(&*meta, &chunks, &data, &etag, &mut next_id).await;
        nb_create(&*meta, NB_X, &plan).await;
        madsim::time::sleep(pause()).await;
        let removed = nb_unlink(&*meta, NB_X).await;
        if removed.etag.as_deref() != Some(etag.as_str()) {
            tally.lock().unwrap().foreign_overwrites += 1;
        }

        let data = format!("a:{}:the named object", round + 1).into_bytes();
        let etag = format!("a-{}", round + 1);
        ours.lock().unwrap().insert(etag.clone(), data.clone());
        let plan = nb_planned(&*meta, &chunks, &data, &etag, &mut next_id).await;
        nb_create(&*meta, NB_A, &plan).await;
        madsim::time::sleep(pause()).await;
    }
    done.store(true, Ordering::SeqCst);
}

/// What a read of `a` answered, as far as it can be judged.
enum Seen {
    /// A size and ETag (HEAD, or a resolved chunk map's framing).
    Framed { size: u64, etag: Option<String> },
    /// A whole body (`read_path`).
    Body(Vec<u8>),
}

impl Seen {
    /// Whether this is a generation `a` was written with: its ETag is one of `a`'s and its size
    /// that generation's, or its body is one of `a`'s bodies (none of which is empty).
    fn is_ours(&self, ours: &BTreeMap<String, Vec<u8>>) -> bool {
        match self {
            Self::Framed { size, etag } => etag
                .as_ref()
                .and_then(|etag| ours.get(etag))
                .is_some_and(|data| data.len() as u64 == *size),
            Self::Body(body) => ours.values().any(|data| data == body),
        }
    }
}

/// One read of `a`, by `reach`: a record (HEAD), a chunk map (a GET's framing), or a body.
async fn nb_read<M: MetadataStore>(
    meta: &M,
    chunks: &FsChunkStore,
    reach: Reach,
    verb: u64,
) -> Result<Option<Seen>> {
    let framed = |record: metadata::InodeRecord| Seen::Framed {
        size: record.size,
        etag: record.etag,
    };
    match reach {
        Reach::Named | Reach::NamedOverTornReads => match verb % 3 {
            0 => Ok(metadata::resolve_named_record(meta, NB_PARENT, NB_A)
                .await?
                .map(framed)),
            1 => Ok(metadata::resolve_named_chunk_map(meta, NB_PARENT, NB_A)
                .await?
                .map(|resolved| Seen::Framed {
                    size: resolved.size,
                    etag: resolved.etag,
                })),
            _ => Ok(read::read_path(meta, chunks, NB_PARENT, NB_A)
                .await?
                .map(Seen::Body)),
        },
        Reach::ById => {
            let Some(id) = read::resolve(meta, NB_PARENT, NB_A).await? else {
                return Ok(None);
            };
            Ok(read::read_inode(meta, id)
                .await?
                .filter(|record| record.state == metadata::InodeState::Committed)
                .map(framed))
        }
    }
}

/// A reader: reads of `a` while the churner runs, each judged against every generation `a`
/// had. A lookup that gives up ([`NameBindingUnstable`]) fails closed and is counted; any other
/// error fails the run.
async fn nb_reader<M: MetadataStore>(
    meta: Jittered<M>,
    chunks: Arc<FsChunkStore>,
    reach: Reach,
    ours: Ours,
    tally: Tally,
    done: Done,
) {
    for verb in (0..NB_READS_EACH).take_while(|_| !done.load(Ordering::SeqCst)) {
        let answer = nb_read(&meta, &chunks, reach, verb).await;
        let mut tally = tally.lock().unwrap();
        match answer {
            Ok(Some(seen)) if seen.is_ours(&ours.lock().unwrap()) => tally.served += 1,
            Ok(Some(_)) => tally.foreign_answers += 1,
            Ok(None) => tally.not_found += 1,
            Err(err) if err.is::<NameBindingUnstable>() => tally.unstable += 1,
            Err(err) => panic!("a read of {NB_A} failed with an unexpected error: {err}"),
        }
    }
}

/// The overwriter: PUTs of `a` while the churner runs, each shaped as the gateway's — the data
/// phase first, then the name read, the record read and the commit.
async fn nb_overwriter<M: MetadataStore>(
    meta: Jittered<M>,
    chunks: Arc<FsChunkStore>,
    reach: Reach,
    ours: Ours,
    tally: Tally,
    done: Done,
) {
    let mut next_id = ids_from(0x20_0000);
    for put in (0..NB_OVERWRITES).take_while(|_| !done.load(Ordering::SeqCst)) {
        let data = format!("a:put {put}:the named object, overwritten").into_bytes();
        let etag = format!("a-put-{put}");
        ours.lock().unwrap().insert(etag.clone(), data.clone());
        let plan = nb_planned(&meta, &chunks, &data, &etag, &mut next_id).await;
        let outcome = match reach {
            Reach::Named | Reach::NamedOverTornReads => {
                let Some(name) = NamePin::read(&meta, NB_PARENT, NB_A).await.unwrap() else {
                    continue;
                };
                let prior = match name.prior(&meta).await.unwrap() {
                    NamedPrior::Record(prior) => prior,
                    // `a` moved between its two reads: the gateway's PUT answers `Conflict`.
                    NamedPrior::Moved => {
                        tally.lock().unwrap().overwrites_lost += 1;
                        continue;
                    }
                    // `unlink` and `commit_create` write the name and its record together, so
                    // one cut never shows the name over nothing. Torn reads can.
                    NamedPrior::Dangling if reach == Reach::NamedOverTornReads => {
                        tally.lock().unwrap().overwrites_lost += 1;
                        continue;
                    }
                    NamedPrior::Dangling => panic!("`a` bound an id holding no record"),
                };
                write::commit_named_overwrite(&meta, None, &name, &prior, &plan, 0).await
            }
            Reach::ById => {
                let Some(id) = read::resolve(&meta, NB_PARENT, NB_A).await.unwrap() else {
                    continue;
                };
                let Some(prior) = read::read_inode(&meta, id).await.unwrap() else {
                    continue;
                };
                write::commit_overwrite(&meta, None, id, &prior, &plan, 0).await
            }
        };
        match outcome.unwrap() {
            CommitOutcome::Committed => {
                write::release(&meta, &plan).await.unwrap();
                tally.lock().unwrap().overwrites_committed += 1;
            }
            CommitOutcome::Conflict => tally.lock().unwrap().overwrites_lost += 1,
        }
    }
}

/// One run of the race over `meta` at the current seed: `a` written, then the churner, the
/// readers and the overwriter run together. The readers and the overwriter see the store
/// through [`Jittered`]; the churner sees it as it is.
async fn binding_race<M: MetadataStore + 'static>(meta: Arc<M>, reach: Reach) -> BindingTally {
    let dir = tempfile::tempdir().expect("temp dir");
    let chunks = Arc::new(FsChunkStore::open(dir.path()).expect("fs store"));
    let ours: Ours = Arc::default();
    let tally: Tally = Arc::default();
    let done: Done = Arc::default();

    let data = b"a:0:the named object".to_vec();
    ours.lock().unwrap().insert("a-0".to_owned(), data.clone());
    let plan = nb_planned(&*meta, &chunks, &data, "a-0", &mut ids_from(0x1_0000)).await;
    nb_create(&*meta, NB_A, &plan).await;

    let mut handles = vec![madsim::task::spawn(nb_churn(
        Arc::clone(&meta),
        Arc::clone(&chunks),
        Arc::clone(&ours),
        Arc::clone(&tally),
        Arc::clone(&done),
    ))];
    for reader in 0..NB_READERS {
        handles.push(madsim::task::spawn(nb_reader(
            Jittered::new(Arc::clone(&meta), 0x5EED_0000 + reader, Arc::clone(&tally))
                .torn_for(reach),
            Arc::clone(&chunks),
            reach,
            Arc::clone(&ours),
            Arc::clone(&tally),
            Arc::clone(&done),
        )));
    }
    handles.push(madsim::task::spawn(nb_overwriter(
        // What its store observes goes to the run's tally with the readers': no lookup, a
        // read's or an overwrite's, may spend a commit on showing what the name binds.
        Jittered::new(Arc::clone(&meta), 0x0BAD_C0DE, Arc::clone(&tally)).torn_for(reach),
        Arc::clone(&chunks),
        reach,
        Arc::clone(&ours),
        Arc::clone(&tally),
        Arc::clone(&done),
    )));
    for handle in handles {
        handle.await.unwrap();
    }
    let tally = *tally.lock().unwrap();
    tally
}

fn assert_never_another_object(tally: BindingTally, store: &str) {
    assert_eq!(
        tally.foreign_answers, 0,
        "a named read answered for {NB_A} with an object {NB_A} never bound ({store}): {tally:?}"
    );
    assert_eq!(
        tally.foreign_overwrites, 0,
        "a named overwrite of {NB_A} landed on {NB_X} ({store}): {tally:?}"
    );
}

/// **The property, seeded** (`cargo xtask dst` sweeps the seeds): named reads and name-pinned
/// overwrites of `a`, racing a churner that issues `a`'s id to `x` and back, never answer or
/// overwrite `x`, over the simulated-TiKV model (a lock taken at prewrite).
#[madsim::test]
async fn named_reads_and_overwrites_never_reach_the_other_object_sim_tikv() {
    let tally = binding_race(Arc::new(SimTikvMetadataStore::new()), Reach::Named).await;
    assert_never_another_object(tally, "simulated TiKV");
}

/// The same property over the simulated-FoundationDB model (no lock: a resolver decides at
/// commit), so it is pinned by two commit mechanisms.
#[madsim::test]
async fn named_reads_and_overwrites_never_reach_the_other_object_sim_fdb() {
    let tally = binding_race(Arc::new(SimFdbMetadataStore::new()), Reach::Named).await;
    assert_never_another_object(tally, "simulated FDB");
}

/// Run the race at `seed` over the simulated-TiKV model.
fn binding_race_at(seed: u64, reach: Reach) -> BindingTally {
    let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
    rt.block_on(binding_race(Arc::new(SimTikvMetadataStore::new()), reach))
}

/// **Not vacuous.** Over the same seeds, the by-id twin answers for `a` with `x` and
/// overwrites `x`, so the schedules this race reaches do carry the hazard; the named reach
/// never does, on any seed. The named side also has to have served `a`, answered not-found,
/// both committed and lost overwrites, and read `a`'s name and record together after the
/// churner had unbound the name it had just read, so its zero is not a run that never got
/// going. It spends no commit on any of it.
///
/// The named lookups over **torn** reads reach the other object too: with a `get_many` that
/// reads the name and the record one after the other, the churner's delete-and-reissue lands
/// between them. That is the `get_many` one-cut clause (ADR-0051) shown load-bearing here, not
/// only in the store conformance suite.
#[test]
fn the_by_id_twin_reaches_the_other_object_where_the_named_reach_never_does() {
    let mut named = BindingTally::default();
    let mut by_id = BindingTally::default();
    let mut torn = BindingTally::default();
    for seed in 0..NB_SWEEP {
        let run = binding_race_at(seed, Reach::Named);
        assert_never_another_object(run, &format!("simulated TiKV, seed {seed}"));
        named.add(run);
        by_id.add(binding_race_at(seed, Reach::ById));
        torn.add(binding_race_at(seed, Reach::NamedOverTornReads));
    }
    assert!(
        torn.foreign_answers > 0,
        "the named lookups over torn reads never answered for {NB_A} with {NB_X} in {NB_SWEEP} \
         seeds: the race does not reach the window one cut closes ({torn:?})"
    );
    assert!(
        by_id.foreign_answers > 0,
        "the by-id twin never answered for {NB_A} with {NB_X} in {NB_SWEEP} seeds: the race does \
         not reach the hazard, so the named zero proves nothing ({by_id:?})"
    );
    assert!(
        by_id.foreign_overwrites > 0,
        "the by-id twin never overwrote {NB_X} in {NB_SWEEP} seeds: the race does not reach the \
         hazard, so the named zero proves nothing ({by_id:?})"
    );
    assert!(
        named.served > 0 && named.not_found > 0,
        "the named readers must both serve {NB_A} and find it gone ({named:?})"
    );
    assert!(
        named.overwrites_committed > 0 && named.overwrites_lost > 0,
        "the named overwrites must both land and lose ({named:?})"
    );
    assert!(
        named.unbound_at_the_cut > 0,
        "no named lookup ever read {NB_A}'s name and record together after the churner had \
         unbound it, so the window the read at one instant closes was never reached ({named:?})"
    );
    assert_eq!(
        named.commit_confirms, 0,
        "a named lookup spent a commit on showing what {NB_A} binds ({named:?})"
    );
}

// ─────────────────── the inode allocator under a damaged counter (#1247) ───────────────────

/// Writers racing allocate-then-create. Each creates at least [`IA_ROUNDS`] objects, and keeps
/// going until it has created [`IA_ROUNDS_AFTER`] after the damage landed, so every seed has
/// allocations after it.
const IA_WRITERS: u64 = 3;
const IA_ROUNDS: u64 = 6;
const IA_ROUNDS_AFTER: u64 = 2;
/// The most rounds one writer makes before the run calls itself wedged.
const IA_MAX_ROUNDS: u64 = 256;
/// Objects created through the allocator before the race, so the lowest ids are taken.
const IA_FIXTURE: u64 = 2;
/// Ids that start with an outstanding `retire:bytes:g:<id>:1` and no record.
const IA_OBLIGATED: [u64; 2] = [2, 4];
/// The first id of the run: from here, [`IA_RUN_MIN`] ids or more (seed-chosen, up to
/// [`IA_RUN_SPREAD`] more) each hold an outstanding `retire:bytes:g:<id>:1` and no record, as
/// after a bulk delete the custodian has not drained. The fixture leaves the counter at the id
/// before it, so every writer's first walk crosses the run.
const IA_RUN_FROM: u64 = 5;
/// A walk gets at most half of a budget, under 1000 ms, and each id in the run costs it two
/// reads (the `inode:` read and the obligation scan) of at least the store's 1 ms hop. So a
/// walk that starts at or below the run never passes more than 500 of its ids before it stops
/// on time: every such walk ends inside the run and, unless a stall spent its budget, starts a
/// progress write (`inode_alloc::allocate`) with about half the budget left. The first commit
/// of the race is one, and the nemesis strikes it.
const IA_RUN_MIN: u64 = 512;
const IA_RUN_SPREAD: u64 = 64;
/// The most simulated ms a writer's view of the store waits before each call.
const IA_JITTER_MS: u64 = 8;
/// The most simulated ms the in-flight writer stays between its allocation and its create once
/// the damage has landed.
const IA_HOLD_MS: u64 = 30;
/// How long each of the two stalled allocator calls takes, one commit and one read: longer than
/// a whole budget, so each starts before its allocation's budget ends and finishes after it.
const IA_STALL_MS: u64 = ALLOC_BUDGET_MILLIS + 500;
/// Allocator commits that pass after the damage before the stalled one.
const IA_STALL_AFTER: u32 = 2;
/// The most allocator reads that pass after the damage before the stalled one (seed-chosen, so
/// the stall lands on a counter read, an `inode:` read or an obligation scan).
const IA_READ_STALL_SPREAD: u64 = 4;
/// The simulated store's own bound on one call, fixed here: the stall, the jitter, and the
/// model's two 1 ms hops (`support::network_hop`). An allocation returns no later than its
/// budget plus this (the retry-budget rule, maintainer decision on #687). That bound is wide;
/// the sharp check is that no call, read or commit, starts after the budget.
const IA_CALL_BOUND_MS: u64 = IA_STALL_MS + IA_JITTER_MS + 2;
/// Commits the mixed ambiguity nemesis strikes from the start of the race: they land on the
/// first allocations, the first of them on a progress write ([`IA_RUN_MIN`]). A writer also
/// arms one strike just before a seed-chosen half of its create commits, so creates meet the
/// ambiguity too (the nemesis is not batch-shape aware: a scenario arms it where it wants the
/// ambiguity, `crates/dst/tests/support/mod.rs`).
const IA_AMBIGUOUS: u64 = 6;
/// Allocations one object may take before the run calls itself wedged.
const IA_RETRIES: usize = 64;
/// Seeds the non-vacuity sweep runs at.
const IA_SWEEP: u64 = 24;

/// How the counter is damaged.
#[derive(Debug, Clone, Copy)]
enum Damage {
    Delete,
    /// Lowered to an id already handed out: the in-flight writer's.
    Lower(u64),
    Unparsable,
}

/// How a create ended, as its writer saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreateEnd {
    Committed,
    Conflict,
    /// `CommitUnknownResult`: the store state says whether it landed.
    Unknown,
}

/// What one run observed.
#[derive(Debug, Default)]
struct AllocLedger {
    /// Every id an allocation returned.
    handed_out: BTreeSet<u64>,
    /// Each object's create, by name: the id, the end, and the body.
    creates: BTreeMap<String, (u64, CreateEnd, Vec<u8>)>,
    /// The in-flight writer's id, which the damage waits for; then the damage, once it landed.
    in_flight: Option<u64>,
    damage: Option<Damage>,
    /// After the damage landed, an allocation's read of the `inode:` record of an id already
    /// handed out, or its claim of one: the damaged counter offering a used id. (A claim counts
    /// too: lowered to `n`, the counter holds again the bytes an allocator read before `n` was
    /// handed out, and that allocator's compare-and-set now matches.)
    stale_offers: u64,
    /// Allocations that returned an id already handed out (re-issued after the damage).
    reissued: u64,
    /// Allocator commits that started before their allocation's budget ended and finished after.
    straddles: u64,
    /// Allocator reads that did the same.
    read_straddles: u64,
    /// Creates that answered `CommitUnknownResult` and landed, counted from store state.
    landed_unknown: u64,
    /// Progress writes (an allocator commit that claims no id and moves the counter past the
    /// ids its walk passed) by how they ended.
    progress: Progress,
}

/// How the progress writes of one run ended.
#[derive(Debug, Default, Clone, Copy)]
struct Progress {
    /// Committed after the damage landed.
    committed_after_damage: u64,
    /// Lost the compare-and-set to a concurrent counter writer.
    lost: u64,
    /// Struck by the ambiguity nemesis (`CommitUnknownResult`).
    struck: u64,
    /// Committed over counter bytes that do not parse: the walk's progress replaced the damage.
    replaced_unparsable: u64,
}

impl AllocLedger {
    fn summary(&self) -> String {
        format!(
            "damage {:?}, {} ids handed out, {} creates, {} stale offers, {} re-issued, {} \
             straddling commits, {} straddling reads, {} unknown creates landed, progress {:?}",
            self.damage,
            self.handed_out.len(),
            self.creates.len(),
            self.stale_offers,
            self.reissued,
            self.straddles,
            self.read_straddles,
            self.landed_unknown,
            self.progress
        )
    }
}

type IaLedger = Arc<Mutex<AllocLedger>>;

/// The allocator's runtime on madsim's virtual clock.
struct SimClock {
    origin: madsim::time::Instant,
}

impl AllocRuntime for SimClock {
    fn now_millis(&mut self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    fn wait(&mut self, millis: u64) -> impl Future<Output = ()> + Send {
        madsim::time::sleep(Duration::from_millis(millis))
    }
}

/// Which kind of store call an allocation made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Read,
    Commit,
}

/// Each store call one allocation made, as its [`AllocView`] saw it: its kind, start and end.
type AllocRecord = Vec<(Call, madsim::time::Instant, madsim::time::Instant)>;

/// The stalls the damage arms: once armed, how many allocator commits, and how many allocator
/// reads, still pass before the stalled one.
#[derive(Default)]
struct Stalls {
    commit: Option<u32>,
    read: Option<u32>,
}

type Stall = Arc<Mutex<Stalls>>;

/// A writer's view of the store for its allocations: seed-chosen latency per call, the two
/// stalls the damage arms, a record of its calls, and the stale offers it sees.
struct AllocView {
    inner: Arc<SimFdbMetadataStore>,
    rng: Mutex<rand_chacha::ChaCha8Rng>,
    stall: Stall,
    ledger: IaLedger,
    record: Mutex<AllocRecord>,
}

impl AllocView {
    fn new(inner: Arc<SimFdbMetadataStore>, salt: u64, stall: Stall, ledger: IaLedger) -> Self {
        use rand::SeedableRng;
        let seed = madsim::runtime::Handle::current().seed() ^ salt;
        Self {
            inner,
            rng: Mutex::new(rand_chacha::ChaCha8Rng::seed_from_u64(seed)),
            stall,
            ledger,
            record: Mutex::default(),
        }
    }

    fn draw(&self, most: u64) -> u64 {
        use rand::Rng;
        self.rng.lock().unwrap().next_u64() % (most + 1)
    }

    async fn jitter(&self) {
        madsim::time::sleep(Duration::from_millis(self.draw(IA_JITTER_MS))).await;
    }

    /// Count an allocation's read or claim of `inode:<id>` as a stale offer when the damage has
    /// landed and the id is already handed out.
    fn offered(&self, id: &[u8]) {
        let id: u64 = std::str::from_utf8(id).unwrap().parse().unwrap();
        let mut ledger = self.ledger.lock().unwrap();
        if ledger.damage.is_some() && ledger.handed_out.contains(&id) {
            ledger.stale_offers += 1;
        }
    }

    /// Whether this call is the stalled one of its kind.
    fn stalls(&self, call: Call) -> bool {
        let mut stalls = self.stall.lock().unwrap();
        let slot = match call {
            Call::Read => &mut stalls.read,
            Call::Commit => &mut stalls.commit,
        };
        match *slot {
            Some(0) => {
                *slot = None;
                true
            }
            Some(passing) => {
                *slot = Some(passing - 1);
                false
            }
            None => false,
        }
    }

    /// Wait out this call's latency, the stall when it is the stalled one, and return when it
    /// started.
    async fn latency(&self, call: Call) -> madsim::time::Instant {
        let start = madsim::time::Instant::now();
        if self.stalls(call) {
            madsim::time::sleep(Duration::from_millis(IA_STALL_MS)).await;
        } else {
            self.jitter().await;
        }
        start
    }

    fn recorded(&self, call: Call, start: madsim::time::Instant) {
        let end = madsim::time::Instant::now();
        self.record.lock().unwrap().push((call, start, end));
    }

    /// Whether durable state is keyed by `id` in the store as it is **now**: an `inode:` record
    /// or an outstanding `retire:bytes:g:<id>:` obligation.
    fn occupied(&self, id: u64) -> bool {
        self.inner.peek(&metadata::inode_key(id)).is_some()
            || !self
                .inner
                .peek_prefix(format!("retire:bytes:g:{id}:").as_bytes())
                .is_empty()
    }

    /// Tally a progress write that pinned the counter at `pinned` (`None`: absent) and wrote
    /// `wrote`, judged in the poll its commit returns in. A committed one moved the counter
    /// forward from where its walk started (its compare-and-set held, so the start is where
    /// `pinned` points) and past occupied ids only. Nothing in this leg frees an id, so an id
    /// the walk passed is still occupied here.
    fn progressed(&self, pinned: Option<&Bytes>, wrote: u64, outcome: &Result<CommitOutcome>) {
        let pinned = pinned.map(|bytes| ia_counter(bytes));
        let committed = matches!(outcome, Ok(CommitOutcome::Committed));
        if committed {
            // `inode_alloc`'s resets: absent, unparsable, 0 and `u64::MAX` start from 1.
            let from = match pinned {
                Some(Some(next)) if next != u64::MAX => next.max(1),
                _ => 1,
            };
            assert!(
                wrote > from,
                "a progress write moved the counter from {from} to {wrote}: not forward"
            );
            if let Some(id) = (from..wrote).find(|id| !self.occupied(*id)) {
                panic!(
                    "a progress write moved the counter from {from} to {wrote}, past id {id}, \
                     which no durable state is keyed by"
                );
            }
        }
        let mut ledger = self.ledger.lock().unwrap();
        let progress = &mut ledger.progress;
        match outcome {
            Ok(CommitOutcome::Committed) => {
                if pinned == Some(None) {
                    progress.replaced_unparsable += 1;
                }
            }
            Ok(CommitOutcome::Conflict) => progress.lost += 1,
            Err(err) if err.is::<CommitUnknownResult>() => progress.struck += 1,
            // Any other error fails the allocation, and `ia_allocate` panics on it.
            Err(_) => {}
        }
        if committed && ledger.damage.is_some() {
            ledger.progress.committed_after_damage += 1;
        }
    }
}

/// The counter's bytes as a number, or `None` when they do not parse.
fn ia_counter(bytes: &[u8]) -> Option<u64> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

/// A batch that claims no id is a progress write: the counter bytes its compare-and-set pins
/// (`None`: absent) and the value it writes. One without a compare-and-set could carry the
/// counter back under a writer that moved it since the walk's read.
fn ia_progress_write(batch: &WriteBatch) -> (Option<Bytes>, u64) {
    let pinned = batch
        .preconditions
        .iter()
        .find(|pre| pre.key == NEXT_INODE_KEY)
        .expect("a progress write pins the counter bytes its walk started from")
        .expected
        .clone();
    let wrote = batch
        .puts
        .iter()
        .find(|(key, _)| key == NEXT_INODE_KEY)
        .and_then(|(_, value)| ia_counter(value))
        .expect("a progress write puts a number in the counter");
    (pinned, wrote)
}

#[async_trait::async_trait]
impl MetadataStore for AllocView {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let start = self.latency(Call::Read).await;
        let read = self.inner.get(key).await;
        // Judged when the read has happened, in the poll it returns in.
        if let Some(id) = key.strip_prefix(b"inode:") {
            self.offered(id);
        }
        self.recorded(Call::Read, start);
        read
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let start = self.latency(Call::Read).await;
        let read = self.inner.scan(prefix).await;
        self.recorded(Call::Read, start);
        read
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let start = self.latency(Call::Read).await;
        let read = self.inner.scan_page(prefix, after, limit).await;
        self.recorded(Call::Read, start);
        read
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let claimed: Vec<Vec<u8>> = batch
            .preconditions
            .iter()
            .filter(|pre| pre.expected.is_none())
            .filter_map(|pre| pre.key.strip_prefix(b"inode:").map(<[u8]>::to_vec))
            .collect();
        let progress = claimed.is_empty().then(|| ia_progress_write(&batch));
        let start = self.latency(Call::Commit).await;
        let outcome = self.inner.commit(batch).await;
        // A claim the resolver accepted (committed, or struck after acceptance), judged in the
        // poll it returns in: its compare-and-set matched the counter as it then was.
        if !matches!(outcome, Ok(CommitOutcome::Conflict)) {
            for id in &claimed {
                self.offered(id);
            }
        }
        if let Some((pinned, wrote)) = progress {
            self.progressed(pinned.as_ref(), wrote, &outcome);
        }
        self.recorded(Call::Commit, start);
        outcome
    }
}

/// Run a blind write-path step until it is not in doubt: a struck blind batch replays as the
/// same puts or deletes.
async fn ia_blind<F, Fut>(what: &str, mut step: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    for _ in 0..IA_RETRIES {
        match step().await {
            Ok(()) => return,
            Err(err) if err.is::<CommitUnknownResult>() => {}
            Err(err) => panic!("{what}: {err}"),
        }
    }
    panic!("{what} stayed in doubt {IA_RETRIES} times");
}

/// Allocate until an id is handed out, checking every allocation's budget and every hand-out.
async fn ia_allocate(view: &AllocView) -> u64 {
    for _ in 0..IA_RETRIES {
        view.record.lock().unwrap().clear();
        let began = madsim::time::Instant::now();
        let allocated = inode_alloc::allocate(view, &mut SimClock { origin: began }).await;
        // Same poll as the claim commit's apply: the store exactly as that commit left it.
        let free = allocated.as_ref().ok().map(|id| !view.occupied(*id));
        let ended = madsim::time::Instant::now();
        let record = std::mem::take(&mut *view.record.lock().unwrap());

        let deadline = began + Duration::from_millis(ALLOC_BUDGET_MILLIS);
        let mut seen = view.ledger.lock().unwrap();
        for (call, start, end) in &record {
            assert!(
                *start < deadline,
                "a {call:?} started {:?} after its allocation began, past the \
                 {ALLOC_BUDGET_MILLIS} ms budget: no store call starts once it is spent",
                *start - began
            );
            if *end > deadline {
                match call {
                    Call::Commit => seen.straddles += 1,
                    Call::Read => seen.read_straddles += 1,
                }
            }
        }
        assert!(
            ended <= deadline + Duration::from_millis(IA_CALL_BOUND_MS),
            "an allocation returned {:?} after it began: past its budget plus the store's own \
             {IA_CALL_BOUND_MS} ms bound on one call",
            ended - began
        );
        match allocated {
            Ok(id) => {
                assert!(id != 0 && id < u64::MAX, "the allocator returned {id}");
                assert_eq!(
                    free,
                    Some(true),
                    "id {id} was handed out while durable state keyed by it existed"
                );
                if !seen.handed_out.insert(id) {
                    seen.reissued += 1;
                }
                return id;
            }
            Err(err) if err.is::<CommitUnknownResult>() || err.is::<AllocBudgetSpent>() => {}
            Err(err) => panic!("an allocation failed with an unexpected error: {err}"),
        }
    }
    panic!("no id was handed out in {IA_RETRIES} allocations");
}

/// Create `name` under `id` through the write path, with chunk ids from this writer's own
/// minter, and record how the create ended. With `strike`, one nemesis strike is armed just
/// before the create commit, so that commit (or a racing writer's) meets the ambiguity.
async fn ia_create(
    meta: &SimFdbMetadataStore,
    chunks: &FsChunkStore,
    ledger: &IaLedger,
    (name, id, strike): (String, u64, bool),
    next_id: &mut impl FnMut() -> u128,
) {
    let data = format!("{name}:its own object").into_bytes();
    let plan = write::plan_write(&data, NB_CHUNK, EcScheme::None, next_id).unwrap();
    ia_blind("intent", || write::intent(meta, &plan, LEASE_EXPIRY)).await;
    write::write_fragments(chunks, &plan).await.unwrap();
    if strike {
        meta.arm_mixed_commit_ambiguity(1);
    }
    let end = match write::commit_create(meta, None, NB_PARENT, &name, id, &plan, 0).await {
        Ok(CommitOutcome::Committed) => {
            ia_blind("release", || write::release(meta, &plan)).await;
            CreateEnd::Committed
        }
        Ok(CommitOutcome::Conflict) => CreateEnd::Conflict,
        Err(err) if err.is::<CommitUnknownResult>() => CreateEnd::Unknown,
        Err(err) => panic!("{name}: the create failed with an unexpected error: {err}"),
    };
    ledger.lock().unwrap().creates.insert(name, (id, end, data));
}

/// One writer: each round allocates an id, then creates its own object under it. The target
/// round holds between the two until the damage has landed, and a seed-chosen while after.
async fn ia_writer(
    meta: Arc<SimFdbMetadataStore>,
    chunks: Arc<FsChunkStore>,
    writer: u64,
    target: (u64, u64),
    stall: Stall,
    ledger: IaLedger,
) {
    let view = AllocView::new(
        Arc::clone(&meta),
        0x1247_0000 + writer,
        stall,
        Arc::clone(&ledger),
    );
    let mut next_id = ids_from(0x30_0000 + 0x1_0000 * u128::from(writer));
    let mut after_damage = 0;
    for round in 0.. {
        if ledger.lock().unwrap().damage.is_some() {
            if round >= IA_ROUNDS && after_damage >= IA_ROUNDS_AFTER {
                break;
            }
            after_damage += 1;
        }
        assert!(
            round < IA_MAX_ROUNDS,
            "writer {writer} made {round} rounds: wedged"
        );
        let id = ia_allocate(&view).await;
        if (writer, round) == target {
            ledger.lock().unwrap().in_flight = Some(id);
            while ledger.lock().unwrap().damage.is_none() {
                madsim::time::sleep(Duration::from_millis(1)).await;
            }
            madsim::time::sleep(Duration::from_millis(view.draw(IA_HOLD_MS))).await;
        }
        let create = (format!("w{writer}-r{round}"), id, view.draw(1) == 1);
        ia_create(&meta, &chunks, &ledger, create, &mut next_id).await;
    }
}

/// The damage: once the target writer is in flight, the counter is deleted, lowered to the
/// in-flight id, or made unparsable (seed-chosen). Then the stalls are armed for a later
/// allocator commit and a later allocator read.
async fn ia_damage(meta: Arc<SimFdbMetadataStore>, stall: Stall, ledger: IaLedger) {
    let in_flight = loop {
        if let Some(id) = ledger.lock().unwrap().in_flight {
            break id;
        }
        madsim::time::sleep(Duration::from_millis(1)).await;
    };
    let seed = madsim::runtime::Handle::current().seed();
    let damage = match seed % 3 {
        0 => Damage::Delete,
        1 => Damage::Lower(in_flight),
        _ => Damage::Unparsable,
    };
    let batch = match damage {
        Damage::Delete => WriteBatch::new().delete(NEXT_INODE_KEY.to_vec()),
        Damage::Lower(id) => WriteBatch::new().put(NEXT_INODE_KEY.to_vec(), id.to_string()),
        Damage::Unparsable => WriteBatch::new().put(NEXT_INODE_KEY.to_vec(), "torn\u{0}counter"),
    };
    ia_blind("the damage", || {
        let batch = batch.clone();
        let meta = Arc::clone(&meta);
        async move { meta.commit(batch).await.map(|_| ()) }
    })
    .await;
    *stall.lock().unwrap() = Stalls {
        commit: Some(IA_STALL_AFTER),
        read: Some(u32::try_from((seed >> 4) % IA_READ_STALL_SPREAD).unwrap()),
    };
    ledger.lock().unwrap().damage = Some(damage);
}

/// One run at the current seed, with every per-seed property asserted. Returns the ledger.
async fn ia_race() -> AllocLedger {
    let seed = madsim::runtime::Handle::current().seed();
    let meta = Arc::new(SimFdbMetadataStore::with_fidelity(
        FdbFidelity::CommitUnknownResult,
    ));
    // A batch a `1031` leaves in flight lands at `quiesce`, the latest instant FoundationDB
    // allows. Landing earlier, an allocator's stale compare-and-set on the counter's old value
    // can match again once the counter is lowered to it and quietly undo the damage before any
    // allocation reads it, and the seed then never reaches the state it must.
    meta.defer_in_flight_landings();
    let dir = tempfile::tempdir().expect("temp dir");
    let chunks = Arc::new(FsChunkStore::open(dir.path()).expect("fs store"));
    let stall: Stall = Arc::default();
    let ledger: IaLedger = Arc::default();
    for id in IA_OBLIGATED {
        meta.commit(WriteBatch::new().put(
            format!("retire:bytes:g:{id}:1").into_bytes(),
            "a deleted object's bytes",
        ))
        .await
        .unwrap();
    }
    let run_end = IA_RUN_FROM + IA_RUN_MIN + (seed >> 8) % (IA_RUN_SPREAD + 1);
    let run = (IA_RUN_FROM..run_end).fold(WriteBatch::new(), |batch, id| {
        batch.put(
            format!("retire:bytes:g:{id}:1").into_bytes(),
            "a deleted object's bytes",
        )
    });
    meta.commit(run).await.unwrap();
    let view = AllocView::new(
        Arc::clone(&meta),
        0x1247_FFFF,
        Arc::clone(&stall),
        Arc::clone(&ledger),
    );
    let mut next_id = ids_from(0x2F_0000);
    for object in 0..IA_FIXTURE {
        let id = ia_allocate(&view).await;
        let create = (format!("fixture-{object}"), id, false);
        ia_create(&meta, &chunks, &ledger, create, &mut next_id).await;
    }
    meta.arm_mixed_commit_ambiguity(IA_AMBIGUOUS);

    let target = (seed % IA_WRITERS, 1 + (seed / IA_WRITERS) % (IA_ROUNDS - 2));
    let mut handles = vec![madsim::task::spawn(ia_damage(
        Arc::clone(&meta),
        Arc::clone(&stall),
        Arc::clone(&ledger),
    ))];
    for writer in 0..IA_WRITERS {
        handles.push(madsim::task::spawn(ia_writer(
            Arc::clone(&meta),
            Arc::clone(&chunks),
            writer,
            target,
            Arc::clone(&stall),
            Arc::clone(&ledger),
        )));
    }
    for handle in handles {
        handle.await.unwrap();
    }
    meta.quiesce();

    let mut ledger = std::mem::take(&mut *ledger.lock().unwrap());
    let mut bound: BTreeMap<u64, &str> = BTreeMap::new();
    let mut landed_unknown = 0;
    for (name, (id, end, data)) in &ledger.creates {
        let resolved = read::resolve(&*meta, NB_PARENT, name).await.unwrap();
        match (end, resolved) {
            (CreateEnd::Conflict, Some(_)) => panic!("{name} lost its create and left a dirent"),
            (CreateEnd::Committed, None) => panic!("{name} was acknowledged and is gone"),
            (_, None) => {}
            (end, Some(resolved)) => {
                assert_eq!(
                    resolved, *id,
                    "{name} is bound to an id it was not created under"
                );
                let body = read::read_path(&*meta, &*chunks, NB_PARENT, name)
                    .await
                    .unwrap();
                assert_eq!(
                    body.as_deref(),
                    Some(&data[..]),
                    "{name} does not read back intact"
                );
                if let Some(other) = bound.insert(*id, name) {
                    panic!("{other} and {name} were both created under id {id}");
                }
                if *end == CreateEnd::Unknown {
                    landed_unknown += 1;
                }
            }
        }
    }
    ledger.landed_unknown = landed_unknown;
    assert!(
        ledger.damage.is_some(),
        "seed {seed}: the counter was never damaged"
    );
    assert!(
        ledger.stale_offers > 0,
        "seed {seed}: no allocation after the damage examined an id already handed out, so the \
         damage was never in play ({})",
        ledger.summary()
    );
    assert!(
        ledger.straddles > 0,
        "seed {seed}: no allocator commit started inside its budget and finished after it, so \
         the retry-budget rule was not told apart from a strict deadline ({})",
        ledger.summary()
    );
    assert!(
        ledger.read_straddles > 0,
        "seed {seed}: no allocator read was in flight when its budget ran out, so no call after \
         one was ever refused ({})",
        ledger.summary()
    );
    // The run makes the race's first commit a progress write (`IA_RUN_MIN`), and the nemesis
    // armed for the first commits strikes it.
    assert!(
        ledger.progress.struck > 0,
        "seed {seed}: no progress write met the ambiguity nemesis, so no walk over the run \
         stopped on time and wrote its progress before the first claim ({})",
        ledger.summary()
    );
    ledger
}

/// **The property, seeded** (`cargo xtask dst` sweeps the seeds): concurrent allocate-then-create
/// writers over core's allocator, commit ambiguity armed and the counter damaged with a writer
/// in flight, never get an id durable state is keyed by, never 0, and keep the retry budget;
/// every acknowledged object reads back and no lost create left a dirent.
#[madsim::test]
async fn the_allocator_hands_out_only_free_ids_under_a_damaged_counter() {
    ia_race().await;
}

/// **Not vacuous.** Across seeds, the race hands out again an id it already handed out (after
/// the damage, or after a create under it did not land), so the create's own guard is what
/// keeps two objects off one id; and a create that answered `CommitUnknownResult` landed and
/// was counted from store state. The progress writes race too: one loses its
/// compare-and-set to a concurrent writer, one commits on the damaged counter, and one
/// replaces unparsable bytes.
#[test]
fn the_allocator_race_reissues_ids_and_counts_unknown_creates() {
    let (mut reissued, mut landed_unknown) = (0, 0);
    let mut progress = Progress::default();
    for seed in 0..IA_SWEEP {
        let rt = madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
        let ledger = rt.block_on(ia_race());
        reissued += ledger.reissued;
        landed_unknown += ledger.landed_unknown;
        progress.lost += ledger.progress.lost;
        progress.committed_after_damage += ledger.progress.committed_after_damage;
        progress.replaced_unparsable += ledger.progress.replaced_unparsable;
    }
    assert!(
        reissued > 0,
        "no seed in 0..{IA_SWEEP} re-issued an id already handed out"
    );
    assert!(
        landed_unknown > 0,
        "no seed in 0..{IA_SWEEP} had a create answer CommitUnknownResult and land"
    );
    assert!(
        progress.lost > 0,
        "no progress write in 0..{IA_SWEEP} lost its compare-and-set to a concurrent writer"
    );
    assert!(
        progress.committed_after_damage > 0,
        "no progress write in 0..{IA_SWEEP} committed after the counter was damaged"
    );
    assert!(
        progress.replaced_unparsable > 0,
        "no progress write in 0..{IA_SWEEP} replaced unparsable counter bytes"
    );
}
