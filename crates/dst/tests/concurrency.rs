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
//! the name never lands on the other object. Its demonstrated-red twin is the composition the
//! gateway used before #1246 (the name turned into an id once, then read and overwritten by
//! that id), which the same seeds drive onto the other object.
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`); without it this file
//! compiles to nothing, so a normal `cargo test` neither builds nor runs it.

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_core::metadata::{self, EcScheme, NameBindingUnstable, NamePin, NamedPrior, Unlinked};
use wyrd_core::{read, write};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

#[path = "support/mod.rs"]
mod support;
use support::{Fidelity, Observations, SimFdbMetadataStore, SimTikvMetadataStore};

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
    /// Commits carrying preconditions and nothing else: the atomic confirmation a named read
    /// spends on an empty root ([`NamePin::binds`]).
    atomic_confirms: u64,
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
        self.atomic_confirms += other.atomic_confirms;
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
}

impl<M> Jittered<M> {
    /// Its jitter drawn from the run seed and `salt`, so each task's jitter differs and the
    /// whole run still replays from the seed (ADR-0009). Its atomic confirmations are counted
    /// in `tally`.
    fn new(inner: Arc<M>, salt: u64, tally: Tally) -> Self {
        use rand::SeedableRng;
        let seed = madsim::runtime::Handle::current().seed() ^ salt;
        Self {
            inner,
            rng: Mutex::new(rand_chacha::ChaCha8Rng::seed_from_u64(seed)),
            tally,
        }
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
            self.tally.lock().unwrap().atomic_confirms += 1;
        }
        self.jitter().await;
        self.inner.commit(batch).await
    }
}

/// Generation `round` of `x`: every even one **empty**, with one ETag for all of them, so
/// their records are byte-identical and only an atomic check of the binding tells them apart
/// from each other (`resolve_named_chunk_map`'s doc).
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
        Reach::Named => match verb % 3 {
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
            Reach::Named => {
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
                    // `unlink` and `commit_create` write the name and its record together.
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
            Jittered::new(Arc::clone(&meta), 0x5EED_0000 + reader, Arc::clone(&tally)),
            Arc::clone(&chunks),
            reach,
            Arc::clone(&ours),
            Arc::clone(&tally),
            Arc::clone(&done),
        )));
    }
    handles.push(madsim::task::spawn(nb_overwriter(
        // Its own confirmations (a PUT's check of a record it could not use) are not counted:
        // `atomic_confirms` is the readers' evidence that they met an empty `x`.
        Jittered::new(Arc::clone(&meta), 0x0BAD_C0DE, Tally::default()),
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
/// both committed and lost overwrites, and met an empty `x` under `a` (its atomic
/// confirmation ran), so its zero is not a run that never got going.
#[test]
fn the_by_id_twin_reaches_the_other_object_where_the_named_reach_never_does() {
    let mut named = BindingTally::default();
    let mut by_id = BindingTally::default();
    for seed in 0..NB_SWEEP {
        let run = binding_race_at(seed, Reach::Named);
        assert_never_another_object(run, &format!("simulated TiKV, seed {seed}"));
        named.add(run);
        by_id.add(binding_race_at(seed, Reach::ById));
    }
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
        named.atomic_confirms > 0,
        "no named read ever met an empty {NB_X} under {NB_A}, so the atomic confirmation never \
         ran ({named:?})"
    );
}
