//! **A name serves or overwrites only the object it binds** (issue #1246, parent #687).
//!
//! The gateway turns a key into an inode id with one read and uses that id in later reads.
//! If the name is deleted and its id handed to another object between those reads, the old
//! key must never serve, or overwrite, the other object. Every test here sets that up with
//! a [`MetadataStore`] wrapper ([`Hooked`]) around the real redb store: the wrapper's hook
//! changes the inner store **before answering** the one read it is armed on, then lets that
//! read answer from the changed store. The other object is written at the freed id directly
//! with `wyrd_core::write::write_new_object` (it takes the id), never through the allocator,
//! so these tests mean the same whatever the allocator does.
//!
//! Every test checks its fixture first (the container exists, `bkt/a` reads back its own
//! bytes, every fixture commit answers `Committed`); a fixture step that fails panics with a
//! message starting `fixture:`, so a setup failure is never read as the behaviour under test.
//! Every test asserts its hook fired, so a hook that is never reached fails the test.
//!
//! * **(A)** the buffered PUT of `bkt/a` over an id re-issued to `bkt/x` mid-lookup;
//! * **(B)** the whole-object GET (`Gateway::get_object`) and `cli::cluster_store_get`;
//! * **(C)** the streamed GET, the ranged GET and HEAD;
//! * **(D)** a **segmented** `bkt/a` whose resolver restarts after its group was retired —
//!   with `bkt/a` deleted and its id re-issued to a segmented `bkt/x` in between;
//! * **(D′)** the control: the same restart for a name that still binds its id (an
//!   overwrite), which must serve the new generation;
//! * **(E)** the id re-issued twice inside one lookup, so the dirent reads back byte-equal;
//!   **(E′)** the same, the second re-issue right after the **second** read of the id's
//!   record, which fails a confirmation that re-reads the root before the dirent;
//! * **(F)** a binding that never settles: the lookup ends in bounded time;
//! * **(G)** an **empty** `bkt/x` written at the id twice, byte for byte the same record, with a
//!   new `bkt/a` bound in between: a check by separate reads sees the root it first read come
//!   back. **(G′)** is its control: an empty `bkt/a` nothing touches is served;
//! * **(H)** an error about the other object: a GET whose id now holds a damaged segmented
//!   `bkt/x`, and a PUT whose id now holds a segmented `bkt/x` it refuses to retire, must answer
//!   for `bkt/a` (not-found; a `Conflict`), never with that error, including when `bkt/x` is
//!   removed and `bkt/a` bound to the id again after the error is met and before it is weighed,
//!   so `bkt/a`'s dirent reads back byte-equal; its controls, a `bkt/a` nothing touches whose
//!   own fault is met, report it typed: a damaged segmented `bkt/a` (GET), a root that will not
//!   decode (HEAD, GET), a segmented `bkt/a` the PUT refuses to retire (the refusal, never a
//!   `Conflict`). **(H′)**: a PUT that finds no record, or one that will
//!   not decode, at an id `bkt/a` did not bind when it was read loses as a `Conflict`,
//!   including when `bkt/a` is bound to the id again before the PUT can check, so its dirent
//!   reads back byte-equal; its control, a finding `bkt/a` does bind, is reported;
//! * **(I)** a binding check that fails: the GET and the PUT report the failed check, never
//!   the finding (an error about `bkt/x`, a refusal to retire it, a missing record) it could
//!   not confirm. The wrapper fails every commit that carries preconditions and nothing else.
//!
//! Every flat generation carries an ETag of its own (`etag-a`, `etag-x`, `etag-a2`), so an
//! answer's ETag alone names the generation it came from.
//!
//! RED on the base (`41ef9cf`): the PUT commits over `bkt/x` (A); the reads serve the record
//! they read, which is `bkt/x`'s (B, C, E, E′, F, G); the segmented restart re-reads the root
//! by id and serves `bkt/x` (D); the GETs and the PUT report `bkt/x`'s error (H, I), and the
//! PUT a dangling entry or a decode error under `bkt/a` (H′, I). The controls (D′, G′, and
//! those of H and H′) are green on the base, but for the root that will not decode: the base
//! lets the decoder's raw error out of HEAD and the GETs, untyped.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::StreamExt;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self, decode, dirent_key, encode, inode_key, seg_key, seg_range_prefix, ChunkMap,
    ChunkMapError, DirentRecord, EcScheme, InodeRecord, InodeState, SegmentGroup, SegmentRecord,
    SegmentRef, SegmentedMap,
};
use wyrd_core::{read, write};
use wyrd_gateway_core::{
    ByteRange, ContainerCreateAnswer, ContainerGateway, ObjectGateway, ObjectStream, RangeOutcome,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::cluster_store_get;
use wyrd_server::{Gateway, GatewayError};
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ROOT: u64 = 0;
/// The id `bkt/a` is written at, and that each test re-issues.
const N: u64 = 7;
const CHUNK: usize = 4;
/// The fixture's one clock: every lease a fixture write stamps and checks reads it.
const NOW: u64 = 1_000;
const TTL: u64 = 5_000;
const BUCKET: &str = "bkt";
const A_KEY: &str = "bkt/a";
const X_KEY: &str = "bkt/x";
/// `bkt/a`'s bytes, and `bkt/x`'s, the PUT's and a new `bkt/a`'s: four distinct lengths, so a
/// size alone tells the objects apart.
const A: &[u8] = b"the a object";
const X: &[u8] = b"XXXX the x object XX";
const C: &[u8] = b"put of a";
const A2: &[u8] = b"a new a, again!!";
/// Each generation's ETag: distinct and non-empty, so an answer's ETag alone names the
/// generation it came from, and a size from one object can never pass beside another's ETag.
const ETAG_A: &str = "etag-a";
const ETAG_X: &str = "etag-x";
const ETAG_A2: &str = "etag-a2";
const NONCE_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NONCE_X: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const NONCE_A2: &str = "cccccccccccccccccccccccccccccccc";
/// How long a lookup may take before (F) calls it unbounded.
const BOUNDED: Duration = Duration::from_secs(20);

type Step = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// The read a hook is armed on.
#[derive(Clone)]
enum Arm {
    /// A `get` of `record` that follows a `get` of `name`.
    RecordAfterName { name: Vec<u8>, record: Vec<u8> },
    /// The `scan_page` of exactly this `seg:` range prefix.
    SegRange { prefix: Vec<u8> },
}

/// One firing of a hook: `.0` runs against the inner store before the armed read answers;
/// `.1`, if any, after the armed read has read the inner store, before its answer is returned.
type Firing = (Step, Option<Step>);

struct Hook {
    arm: Arm,
    /// Fire on every matching read with the one firing in `fires` (F), or once per firing, in
    /// order, on as many matching reads.
    every: bool,
    fires: VecDeque<Firing>,
}

/// One read the wrapper answered, in order.
#[derive(Debug, Clone)]
enum Event {
    Get { key: Vec<u8>, answer: Option<Bytes> },
    ScanPage { prefix: Vec<u8> },
}

#[derive(Default)]
struct State {
    hook: Option<Hook>,
    name_seen: bool,
    fired: usize,
    log: Vec<Event>,
    /// Every binding check the store was sent (a commit carrying preconditions and nothing
    /// else), run or failed.
    checks: usize,
    /// Answer every binding check with [`CheckFailed`] instead of running it.
    fail_checks: bool,
    checks_failed: usize,
}

/// What the wrapper answers a binding check with when told to fail them: a store that could not
/// run the check (a lost connection, an unknown result). It names no object.
#[derive(Debug)]
struct CheckFailed;

impl std::fmt::Display for CheckFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the store could not run the binding check")
    }
}

impl std::error::Error for CheckFailed {}

/// The real redb store, with one hook that acts on it before answering the read it is armed
/// on. The test keeps the inner store to build and check fixtures; the gateway sees this.
#[derive(Clone)]
struct Hooked {
    inner: Arc<RedbMetadataStore>,
    state: Arc<Mutex<State>>,
}

impl Hooked {
    fn arm(&self, hook: Hook) {
        let mut state = self.state.lock().unwrap();
        state.hook = Some(hook);
        state.name_seen = false;
        state.fired = 0;
        state.log.clear();
        state.checks = 0;
        state.fail_checks = false;
        state.checks_failed = 0;
    }

    fn fired(&self) -> usize {
        self.state.lock().unwrap().fired
    }

    /// From now until the next [`Self::arm`], answer every binding check with [`CheckFailed`].
    fn fail_checks(&self) {
        self.state.lock().unwrap().fail_checks = true;
    }

    fn checks(&self) -> usize {
        self.state.lock().unwrap().checks
    }

    fn checks_failed(&self) -> usize {
        self.state.lock().unwrap().checks_failed
    }

    fn log(&self) -> Vec<Event> {
        self.state.lock().unwrap().log.clone()
    }

    /// The steps to run for a read matching `matches`, disarming a hook whose firings are spent.
    fn take_steps(&self, matches: impl Fn(&Arm, &mut bool) -> bool) -> Option<Firing> {
        let mut state = self.state.lock().unwrap();
        let State {
            hook, name_seen, ..
        } = &mut *state;
        let hit = match hook {
            Some(hook) => matches(&hook.arm, name_seen),
            None => false,
        };
        if !hit {
            return None;
        }
        let hook_ref = hook.as_mut().expect("a hit has a hook");
        let steps = if hook_ref.every {
            hook_ref.fires.front().cloned()
        } else {
            hook_ref.fires.pop_front()
        }
        .expect("an armed hook has a firing");
        if hook_ref.fires.is_empty() {
            *hook = None;
        }
        state.fired += 1;
        Some(steps)
    }
}

#[async_trait::async_trait]
impl MetadataStore for Hooked {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let steps = self.take_steps(|arm, name_seen| match arm {
            Arm::RecordAfterName { name, record } => {
                if key == name.as_slice() {
                    *name_seen = true;
                    false
                } else {
                    key == record.as_slice() && *name_seen
                }
            }
            Arm::SegRange { .. } => false,
        });
        if let Some((before, _)) = &steps {
            before().await;
        }
        let answer = self.inner.get(key).await;
        if let Some((_, Some(after))) = &steps {
            after().await;
        }
        if let Ok(value) = &answer {
            self.state.lock().unwrap().log.push(Event::Get {
                key: key.to_vec(),
                answer: value.clone(),
            });
        }
        answer
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let steps = self.take_steps(|arm, _| match arm {
            Arm::SegRange { prefix: armed } => prefix == armed.as_slice(),
            Arm::RecordAfterName { .. } => false,
        });
        if let Some((before, _)) = &steps {
            before().await;
        }
        let page = self.inner.scan_page(prefix, after, limit).await;
        self.state.lock().unwrap().log.push(Event::ScanPage {
            prefix: prefix.to_vec(),
        });
        page
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let check =
            batch.puts.is_empty() && batch.deletes.is_empty() && !batch.preconditions.is_empty();
        if check {
            let mut state = self.state.lock().unwrap();
            state.checks += 1;
            if state.fail_checks {
                state.checks_failed += 1;
                return Err(Box::new(CheckFailed));
            }
        }
        self.inner.commit(batch).await
    }
}

type Gw = Gateway<Hooked, FsChunkStore, MemCoordination>;

/// One test's store, gateway and fixture handles. `bkt` exists and `bkt/a` is at [`N`].
struct World {
    meta: Arc<RedbMetadataStore>,
    /// A second handle on the gateway's fragment directory, for fixture writes and checks.
    chunks: Arc<FsChunkStore>,
    hooked: Hooked,
    gateway: Arc<Gw>,
    ids: Arc<AtomicU64>,
    /// The record bytes each fixture write left at [`N`], by the name it bound, in order.
    written: Arc<Mutex<Vec<(&'static str, Bytes)>>>,
    /// `bkt/a`'s dirent bytes as the fixture wrote them.
    a_dirent: Bytes,
    /// The bytes the fixture wrote at `bkt/a`.
    a_data: &'static [u8],
    _dir: tempfile::TempDir,
}

impl World {
    /// `bkt` created through the gateway; `bkt/a` written flat at [`N`] with [`A`], ETag
    /// [`ETAG_A`].
    async fn flat() -> Self {
        Self::flat_of(A).await
    }

    /// [`Self::flat`] with `bkt/a` holding `data`.
    async fn flat_of(data: &'static [u8]) -> Self {
        let mut world = Self::empty().await;
        world.a_data = data;
        let outcome = write::write_new_object(
            &*world.meta,
            &*world.chunks,
            ROOT,
            A_KEY,
            N,
            data,
            CHUNK,
            EcScheme::None,
            || NOW,
            TTL,
            world.minter(),
        )
        .await
        .expect("fixture: write bkt/a");
        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "fixture: bkt/a must commit"
        );
        stamp_etag(&world.meta, ETAG_A).await;
        world.checked().await
    }

    /// `bkt` created through the gateway; `bkt/a` at [`N`] **segmented** into two segments
    /// under group `NONCE_A`, written flat and then re-spelled by a raw batch (the
    /// `segmented_object_read.rs:63-136` construction).
    async fn segmented() -> Self {
        let world = Self::empty().await;
        let plan = world.planned(A).await;
        let commit = write::commit_create(&*world.meta, None, ROOT, A_KEY, N, &plan, NOW)
            .await
            .expect("fixture: commit bkt/a flat");
        assert_eq!(
            commit,
            CommitOutcome::Committed,
            "fixture: bkt/a must commit"
        );
        write::release(&*world.meta, &plan)
            .await
            .expect("fixture: release bkt/a's leases");
        let (root, rows) = segmented_generation(&plan, &group(NONCE_A), ETAG_A);
        let mut batch = WriteBatch::new().put(inode_key(N), encode(&root));
        for (key, value) in rows {
            batch = batch.put(key, value);
        }
        commit_fixture(&world.meta, batch, "re-spell bkt/a as segmented").await;
        world.checked().await
    }

    async fn empty() -> Self {
        let dir = tempfile::tempdir().expect("fixture: temp dir");
        let meta = Arc::new(RedbMetadataStore::in_memory().expect("fixture: in-memory redb"));
        // Both handles are opened before anything is written: an open reaps write scratch.
        let gateway_chunks = FsChunkStore::open(dir.path()).expect("fixture: fs chunk store");
        let chunks = Arc::new(FsChunkStore::open(dir.path()).expect("fixture: fs chunk store"));
        let hooked = Hooked {
            inner: Arc::clone(&meta),
            state: Arc::default(),
        };
        let gateway = Arc::new(
            Gateway::new(hooked.clone(), gateway_chunks, MemCoordination::new())
                .with_chunk_size(CHUNK),
        );
        assert_eq!(
            gateway
                .create_container(BUCKET)
                .await
                .expect("fixture: create bkt"),
            ContainerCreateAnswer::Created,
            "fixture: bkt must be created"
        );
        Self {
            meta,
            chunks,
            hooked,
            gateway,
            ids: Arc::new(AtomicU64::new(0x1000)),
            written: Arc::default(),
            a_dirent: Bytes::new(),
            a_data: A,
            _dir: dir,
        }
    }

    /// The fixture checked before any hook is armed: `bkt/a` binds [`N`], reads back the bytes
    /// written, and its record carries [`ETAG_A`].
    async fn checked(mut self) -> Self {
        let dirent = self
            .meta
            .get(&dirent_key(ROOT, A_KEY))
            .await
            .expect("fixture: read bkt/a's dirent")
            .expect("fixture: bkt/a is bound");
        let bound: DirentRecord = decode(&dirent).expect("fixture: bkt/a's dirent decodes");
        assert_eq!(bound.inode, N, "fixture: bkt/a binds N");
        assert_eq!(
            read::read_path(&*self.meta, &*self.chunks, ROOT, A_KEY)
                .await
                .expect("fixture: read bkt/a"),
            Some(self.a_data.to_vec()),
            "fixture: bkt/a reads back its own bytes"
        );
        let record: InodeRecord = decode(
            &self
                .meta
                .get(&inode_key(N))
                .await
                .expect("fixture: read N")
                .expect("fixture: N holds bkt/a"),
        )
        .expect("fixture: bkt/a's record decodes");
        assert_eq!(
            record.etag.as_deref(),
            Some(ETAG_A),
            "fixture: bkt/a carries its ETag"
        );
        self.a_dirent = dirent;
        self
    }

    fn minter(&self) -> impl FnMut() -> u128 + Send + 'static {
        let ids = Arc::clone(&self.ids);
        move || u128::from(ids.fetch_add(1, Ordering::SeqCst))
    }

    /// `data` planned and its fragments written, its leases taken; nothing committed.
    async fn planned(&self, data: &[u8]) -> write::WritePlan {
        planned(&self.meta, &self.chunks, data, self.minter()).await
    }

    /// The step that frees [`N`] and re-issues it: unlink `unbind`, then write `bind` at
    /// [`N`] with `data` through `write::write_new_object`, its record stamped with `etag`.
    fn reissue(
        &self,
        unbind: &'static str,
        bind: &'static str,
        data: &'static [u8],
        etag: &'static str,
    ) -> Step {
        let meta = Arc::clone(&self.meta);
        seq([
            Arc::new(move || {
                let meta = Arc::clone(&meta);
                Box::pin(async move {
                    let unlinked = metadata::unlink(&*meta, None, ROOT, unbind, NOW)
                        .await
                        .expect("fixture: unlink");
                    assert!(
                        matches!(
                            unlinked,
                            Some(metadata::Unlinked {
                                outcome: CommitOutcome::Committed,
                                ..
                            })
                        ),
                        "fixture: unlinking {unbind} must commit"
                    );
                }) as BoxFuture<'static, ()>
            }),
            self.bind_at_n(bind, data, etag),
        ])
    }

    /// The step that writes `bind` at the free id [`N`] with `data` through
    /// `write::write_new_object`, its record stamped with `etag`.
    fn bind_at_n(&self, bind: &'static str, data: &'static [u8], etag: &'static str) -> Step {
        let meta = Arc::clone(&self.meta);
        let chunks = Arc::clone(&self.chunks);
        let ids = Arc::clone(&self.ids);
        let written = Arc::clone(&self.written);
        Arc::new(move || {
            let (meta, chunks, ids, written) = (
                Arc::clone(&meta),
                Arc::clone(&chunks),
                Arc::clone(&ids),
                Arc::clone(&written),
            );
            Box::pin(async move {
                let outcome = write::write_new_object(
                    &*meta,
                    &*chunks,
                    ROOT,
                    bind,
                    N,
                    data,
                    CHUNK,
                    EcScheme::None,
                    || NOW,
                    TTL,
                    move || u128::from(ids.fetch_add(1, Ordering::SeqCst)),
                )
                .await
                .expect("fixture: write at the freed id");
                assert_eq!(
                    outcome,
                    CommitOutcome::Committed,
                    "fixture: writing {bind} at the freed id must commit"
                );
                stamp_etag(&meta, etag).await;
                let record = meta
                    .get(&inode_key(N))
                    .await
                    .expect("fixture: read N")
                    .expect("fixture: N holds the new record");
                written.lock().unwrap().push((bind, record));
            })
        })
    }

    /// The step that commits `batch` raw against the inner store.
    fn raw(&self, batch: WriteBatch, what: &'static str) -> Step {
        let meta = Arc::clone(&self.meta);
        Arc::new(move || {
            let (meta, batch) = (Arc::clone(&meta), batch.clone());
            Box::pin(async move { commit_fixture(&meta, batch, what).await })
        })
    }

    /// Arm the hook on the first read of [`N`]'s record after a read of `bkt/a`'s dirent.
    fn arm_on_record(&self, every: bool, before: Step, after: Option<Step>) {
        self.arm_on_records(every, [(before, after)]);
    }

    /// Arm the hook on the reads of [`N`]'s record after a read of `bkt/a`'s dirent: one
    /// firing per read, in order (or the one firing on every read, `every`).
    fn arm_on_records(&self, every: bool, fires: impl IntoIterator<Item = Firing>) {
        self.hooked.arm(Hook {
            arm: Arm::RecordAfterName {
                name: dirent_key(ROOT, A_KEY),
                record: inode_key(N),
            },
            every,
            fires: fires.into_iter().collect(),
        });
    }

    /// (A)/(B)/(C): free `bkt/a`'s id and write `bkt/x` there, before `bkt/a`'s record read
    /// answers.
    fn arm_reissue_to_x(&self) {
        self.arm_on_record(false, self.reissue(A_KEY, X_KEY, X, ETAG_X), None);
    }

    /// (E)/(F): before the record read, re-issue [`N`] to `bkt/x`; after it, re-issue it back
    /// to a new `bkt/a` ([`A2`]). The read answers `bkt/x`'s record, and the dirent of
    /// `bkt/a` reads back byte-equal to the first.
    fn arm_reissue_twice(&self, every: bool) {
        self.arm_on_record(
            every,
            self.reissue(A_KEY, X_KEY, X, ETAG_X),
            Some(self.reissue(X_KEY, A_KEY, A2, ETAG_A2)),
        );
    }

    fn assert_fired(&self) {
        assert!(
            self.hooked.fired() >= 1,
            "the hook was never reached: the leg did not run the interleaving it tests"
        );
    }

    /// The record bytes every fixture write of `name` left at [`N`], in order.
    fn written_all(&self, name: &str) -> Vec<Bytes> {
        self.written
            .lock()
            .unwrap()
            .iter()
            .filter(|(bound, _)| *bound == name)
            .map(|(_, record)| record.clone())
            .collect()
    }

    /// The record bytes the last fixture write of `name` left at [`N`].
    fn written(&self, name: &str) -> Bytes {
        self.written
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(bound, _)| *bound == name)
            .map(|(_, record)| record.clone())
            .expect("fixture: the hook wrote this name")
    }

    /// (E): after the hook, `bkt/a` binds [`N`] again with the very dirent bytes it had.
    async fn assert_dirent_reads_back_byte_equal(&self) {
        assert_eq!(
            self.meta
                .get(&dirent_key(ROOT, A_KEY))
                .await
                .expect("fixture: read bkt/a's dirent"),
            Some(self.a_dirent.clone()),
            "fixture: the twice re-issued bkt/a's dirent must read back byte-equal"
        );
    }
}

/// One step running `steps` in order.
fn seq(steps: impl IntoIterator<Item = Step>) -> Step {
    let steps: Vec<Step> = steps.into_iter().collect();
    Arc::new(move || {
        let steps = steps.clone();
        Box::pin(async move {
            for step in steps {
                step().await;
            }
        })
    })
}

fn group(nonce: &str) -> SegmentGroup {
    SegmentGroup::new(nonce, 1).expect("fixture: segment group")
}

async fn planned(
    meta: &RedbMetadataStore,
    chunks: &FsChunkStore,
    data: &[u8],
    next_id: impl FnMut() -> u128,
) -> write::WritePlan {
    let plan =
        write::plan_write(data, CHUNK, EcScheme::None, next_id).expect("fixture: plan a write");
    write::intent(meta, &plan, NOW + TTL)
        .await
        .expect("fixture: intent");
    write::write_fragments(chunks, &plan)
        .await
        .expect("fixture: write fragments");
    plan
}

/// Stamp `etag` on the record at [`N`] with a raw compare-and-set: `write::write_new_object`
/// takes no object metadata, and every generation here must carry an ETag of its own.
async fn stamp_etag(meta: &RedbMetadataStore, etag: &str) {
    let written = meta
        .get(&inode_key(N))
        .await
        .expect("fixture: read N")
        .expect("fixture: N holds the record just written");
    let mut record: InodeRecord = decode(&written).expect("fixture: the record decodes");
    record.etag = Some(etag.to_owned());
    commit_fixture(
        meta,
        WriteBatch::new()
            .require(inode_key(N), written)
            .put(inode_key(N), encode(&record)),
        "stamp the ETag",
    )
    .await;
}

async fn commit_fixture(meta: &RedbMetadataStore, batch: WriteBatch, what: &str) {
    assert_eq!(
        meta.commit(batch).await.expect("fixture: raw commit"),
        CommitOutcome::Committed,
        "fixture: raw commit ({what}) must answer Committed"
    );
}

/// `plan`'s chunks spelled as a segmented generation under `group`: two segments, and the
/// root naming them, framed with `etag`.
fn segmented_generation(
    plan: &write::WritePlan,
    group: &SegmentGroup,
    etag: &str,
) -> (InodeRecord, Vec<(Vec<u8>, Bytes)>) {
    let chunks = plan.chunk_refs();
    assert!(chunks.len() >= 2, "fixture: a real split needs two chunks");
    let mut refs = Vec::new();
    let mut rows = Vec::new();
    let mut offset = 0u64;
    for (index, part) in chunks.chunks(chunks.len().div_ceil(2)).enumerate() {
        let record = SegmentRecord::new(part.to_vec(), offset).expect("fixture: segment record");
        refs.push(SegmentRef {
            index: index as u32,
            byte_offset: offset,
            byte_len: record.byte_len(),
        });
        offset += record.byte_len();
        let key = seg_key(group, index as u32).expect("fixture: addressable index");
        rows.push((key, encode(&record)));
    }
    let table = SegmentedMap::new(group.clone(), refs).expect("fixture: segment table");
    let root = InodeRecord {
        size: table.span(),
        chunk_map: ChunkMap::Segmented(table),
        state: InodeState::Committed,
        version: 1,
        etag: Some(etag.to_owned()),
        content_type: None,
        modified: None,
    };
    (root, rows)
}

async fn drain(mut stream: ObjectStream) -> std::result::Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(piece) = stream.next().await {
        out.extend_from_slice(&piece.map_err(|err| err.to_string())?);
    }
    Ok(out)
}

/// The bytes of `bkt/x` as the inner store serves them, and its record exactly as written.
async fn assert_x_untouched(world: &World) {
    assert_eq!(
        world
            .meta
            .get(&inode_key(N))
            .await
            .expect("read N's record"),
        Some(world.written(X_KEY)),
        "bkt/x's record must be exactly the one written at the re-issued id"
    );
    assert_eq!(
        read::read_path(&*world.meta, &*world.chunks, ROOT, X_KEY)
            .await
            .expect("read bkt/x"),
        Some(X.to_vec()),
        "bkt/x must read back its own bytes"
    );
}

// ---------------------------------------------------------------------------------------------
// (A) the flat overwrite
// ---------------------------------------------------------------------------------------------

/// **(A)** The PUT of `bkt/a` resolves `a → N`; before its read of `N`'s record answers,
/// `bkt/a` is deleted and `bkt/x` written at `N`. The PUT then holds `bkt/x`'s record as its
/// prior. It must not commit over `bkt/x`: it fails, or it commits and `bkt/a` reads back the
/// PUT's bytes.
#[tokio::test]
async fn a_put_never_commits_over_the_object_its_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    assert_x_untouched(&world).await;
    if put.is_ok() {
        assert_eq!(
            read::read_path(&*world.meta, &*world.chunks, ROOT, A_KEY)
                .await
                .expect("read bkt/a"),
            Some(C.to_vec()),
            "a PUT of bkt/a that committed must leave bkt/a reading back its bytes"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// (B) the whole-object GET
// ---------------------------------------------------------------------------------------------

fn assert_never_x(answer: &Result<Option<Vec<u8>>>) {
    if let Ok(Some(bytes)) = answer {
        assert_ne!(bytes.as_slice(), X, "bkt/x's bytes served under bkt/a");
        assert_eq!(
            bytes.as_slice(),
            A,
            "a whole answer for bkt/a must be an object bkt/a bound"
        );
    }
}

/// **(B)** `Gateway::get_object` (the whole-object read, `read::read_path`).
#[tokio::test]
async fn whole_object_get_never_serves_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    assert_never_x(&answer);
}

/// **(B)** `cli::cluster_store_get`, the CLI's `--endpoints` read over the same lookup.
#[tokio::test]
async fn cluster_store_get_never_serves_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let answer = cluster_store_get(&world.hooked, &*world.chunks, A_KEY).await;

    world.assert_fired();
    assert_never_x(&answer);
}

// ---------------------------------------------------------------------------------------------
// (C) the streamed GET, the ranged GET and HEAD
// ---------------------------------------------------------------------------------------------

/// **(C)** The streamed GET.
#[tokio::test]
async fn streamed_get_never_serves_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(read)) = answer {
        assert_ne!(read.size, X.len() as u64, "bkt/x's size framed for bkt/a");
        assert_ne!(read.etag.as_deref(), Some(ETAG_X), "bkt/x's ETag for bkt/a");
        assert_eq!(
            (read.size, read.etag.as_deref()),
            (A.len() as u64, Some(ETAG_A)),
            "an answer must be bkt/a's own size and ETag together"
        );
        let bytes = drain(read.stream).await.expect("the body streams");
        assert_eq!(bytes, A, "an answer must be bkt/a's own bytes");
    }
}

/// **(C)** The ranged GET.
#[tokio::test]
async fn ranged_get_never_serves_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let answer = Arc::clone(&world.gateway)
        .get_object_range(A_KEY, ByteRange::FromTo(1, 6))
        .await;

    world.assert_fired();
    if let Ok(Some(read)) = answer {
        assert_ne!(
            read.meta.size,
            X.len() as u64,
            "bkt/x's size framed for bkt/a"
        );
        assert_ne!(
            read.meta.etag.as_deref(),
            Some(ETAG_X),
            "bkt/x's ETag for bkt/a"
        );
        assert_eq!(
            (read.meta.size, read.meta.etag.as_deref()),
            (A.len() as u64, Some(ETAG_A)),
            "an answer must be bkt/a's own size and ETag together"
        );
        let RangeOutcome::Satisfiable { stream, .. } = read.outcome else {
            panic!("bytes 1-6 of bkt/a are satisfiable");
        };
        let bytes = drain(stream).await.expect("the body streams");
        assert_eq!(bytes, &A[1..7], "an answer must be bkt/a's own bytes");
    }
}

/// **(C)** HEAD.
#[tokio::test]
async fn head_never_answers_for_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_reissue_to_x();

    let answer = world.gateway.head_object(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(meta)) = answer {
        assert_ne!(meta.size, X.len() as u64, "bkt/x's size answered for bkt/a");
        assert_ne!(
            meta.etag.as_deref(),
            Some(ETAG_X),
            "bkt/x's ETag answered for bkt/a"
        );
        assert_eq!(
            (meta.size, meta.etag.as_deref()),
            (A.len() as u64, Some(ETAG_A)),
            "an answer must be bkt/a's own size and ETag together"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// (D) the segmented resolver restart, and (D′) its control
// ---------------------------------------------------------------------------------------------

/// A segmented `bkt/a` with the hook armed on its group's `seg:` range read — after the name
/// was resolved and the root read. Before that read answers, one raw batch applies `change`.
async fn segmented_with_restart(change: impl FnOnce(&World) -> Step) -> World {
    let world = World::segmented().await;
    let before = change(&world);
    world.hooked.arm(Hook {
        arm: Arm::SegRange {
            prefix: seg_range_prefix(&group(NONCE_A)),
        },
        every: false,
        fires: VecDeque::from([(before, None)]),
    });
    world
}

/// (D): one raw batch deletes `bkt/a`'s dirent, puts a segmented `bkt/x` root at [`N`] under
/// `NONCE_X` with its `seg:` rows (fragments written first), and binds `bkt/x → N`.
fn delete_a_and_reissue_to_segmented_x(world: &World) -> Step {
    reissue_to_segmented_x(world, true)
}

/// (H): [`delete_a_and_reissue_to_segmented_x`], but `bkt/x`'s `seg:` rows are never written:
/// its root names group `NONCE_X` and the group's range is empty, so any resolve of `bkt/x`
/// fails with a typed error about `bkt/x`'s own group.
fn delete_a_and_reissue_to_damaged_segmented_x(world: &World) -> Step {
    reissue_to_segmented_x(world, false)
}

fn reissue_to_segmented_x(world: &World, with_rows: bool) -> Step {
    let meta = Arc::clone(&world.meta);
    let chunks = Arc::clone(&world.chunks);
    let ids = Arc::clone(&world.ids);
    Arc::new(move || {
        let (meta, chunks, ids) = (Arc::clone(&meta), Arc::clone(&chunks), Arc::clone(&ids));
        Box::pin(async move {
            let plan = planned(&meta, &chunks, X, move || {
                u128::from(ids.fetch_add(1, Ordering::SeqCst))
            })
            .await;
            let (root, rows) = segmented_generation(&plan, &group(NONCE_X), ETAG_X);
            let mut batch = WriteBatch::new()
                .delete(dirent_key(ROOT, A_KEY))
                .put(inode_key(N), encode(&root))
                .put(dirent_key(ROOT, X_KEY), encode(&DirentRecord { inode: N }));
            for (key, value) in rows.into_iter().filter(|_| with_rows) {
                batch = batch.put(key, value);
            }
            commit_fixture(&meta, batch, "delete bkt/a, re-issue N to bkt/x").await;
        })
    })
}

/// (D′): one raw batch replaces `bkt/a`'s root at [`N`] with a new segmented generation of
/// `bkt/a` itself ([`A2`], group `NONCE_A2`) and its `seg:` rows; the dirent is untouched.
fn overwrite_a_with_a_new_generation(world: &World) -> Step {
    let meta = Arc::clone(&world.meta);
    let chunks = Arc::clone(&world.chunks);
    let ids = Arc::clone(&world.ids);
    Arc::new(move || {
        let (meta, chunks, ids) = (Arc::clone(&meta), Arc::clone(&chunks), Arc::clone(&ids));
        Box::pin(async move {
            let plan = planned(&meta, &chunks, A2, move || {
                u128::from(ids.fetch_add(1, Ordering::SeqCst))
            })
            .await;
            let (mut root, rows) = segmented_generation(&plan, &group(NONCE_A2), ETAG_A2);
            root.version = 2;
            let mut batch = WriteBatch::new().put(inode_key(N), encode(&root));
            for (key, value) in rows {
                batch = batch.put(key, value);
            }
            commit_fixture(&meta, batch, "overwrite bkt/a with a new generation").await;
        })
    })
}

/// Whether, after the first read of group `range`'s `seg:` range, the wrapper answered a read
/// of [`N`]'s record with a segmented root naming group `root`: the re-read through which the
/// resolver judges an anomaly in, or the completeness of, the range it read.
fn root_read_after_range(world: &World, range: &str, root: &str) -> bool {
    let log = world.hooked.log();
    let range = seg_range_prefix(&group(range));
    let Some(after_range) = log
        .iter()
        .position(|event| matches!(event, Event::ScanPage { prefix } if *prefix == range))
    else {
        return false;
    };
    let root = group(root);
    log[after_range..].iter().any(|event| match event {
        Event::Get {
            key,
            answer: Some(value),
        } if *key == inode_key(N) => decode::<InodeRecord>(value)
            .ok()
            .and_then(|seen| seen.chunk_map.segmented().map(|map| map.group().clone()))
            .is_some_and(|seen| seen == root),
        _ => false,
    })
}

/// (D) evidence (1): after the read of `NONCE_A`'s range, the wrapper answered a read of
/// [`N`]'s record with `bkt/x`'s root (`NONCE_X`) — the read that decides "superseded", where
/// the base restarts.
fn assert_superseded_decision_seen(world: &World) {
    assert!(
        root_read_after_range(world, NONCE_A, NONCE_X),
        "the resolver never read bkt/x's root after bkt/a's range: the superseded decision \
         was not reached, so this leg did not exercise the restart"
    );
}

/// (D′) evidence: a read of `NONCE_A2`'s range, which happens only inside the restart.
fn assert_restart_read_new_generation(world: &World) {
    let range = seg_range_prefix(&group(NONCE_A2));
    assert!(
        world
            .hooked
            .log()
            .iter()
            .any(|event| matches!(event, Event::ScanPage { prefix } if *prefix == range)),
        "the restart never read the new generation's seg: range"
    );
}

/// The only answer (D) accepts: not found. A served answer, or any error, fails it.
fn assert_not_found<T>(answer: Result<Option<T>>, verb: &str) {
    match answer {
        Ok(None) => {}
        Ok(Some(_)) => panic!("{verb} of bkt/a answered an object after bkt/a was deleted"),
        Err(err) => panic!("{verb} of bkt/a must answer not-found, not an error: {err}"),
    }
}

/// **(D)** The streamed GET of a segmented `bkt/a` whose generation is retired mid-resolve
/// because `bkt/a` was deleted and its id re-issued to a segmented `bkt/x`.
#[tokio::test]
async fn segmented_restart_streamed_get_never_serves_the_object_the_id_now_holds() {
    let world = segmented_with_restart(delete_a_and_reissue_to_segmented_x).await;

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    assert_superseded_decision_seen(&world);
    let answer = match answer {
        Ok(Some(read)) => {
            assert_ne!(read.etag.as_deref(), Some(ETAG_X), "bkt/x's ETag for bkt/a");
            assert_ne!(read.size, X.len() as u64, "bkt/x's size for bkt/a");
            let bytes = drain(read.stream).await;
            assert_ne!(bytes.as_deref().ok(), Some(X), "bkt/x's bytes under bkt/a");
            Ok(Some(()))
        }
        Ok(None) => Ok(None),
        Err(err) => Err(err),
    };
    assert_not_found(answer, "the streamed GET");
}

/// **(D)** The ranged GET, same interleaving.
#[tokio::test]
async fn segmented_restart_ranged_get_never_serves_the_object_the_id_now_holds() {
    let world = segmented_with_restart(delete_a_and_reissue_to_segmented_x).await;

    let answer = Arc::clone(&world.gateway)
        .get_object_range(A_KEY, ByteRange::FromTo(2, 9))
        .await;

    world.assert_fired();
    assert_superseded_decision_seen(&world);
    let answer = match answer {
        Ok(Some(read)) => {
            assert_ne!(
                read.meta.etag.as_deref(),
                Some(ETAG_X),
                "bkt/x's ETag for bkt/a"
            );
            assert_ne!(read.meta.size, X.len() as u64, "bkt/x's size for bkt/a");
            if let RangeOutcome::Satisfiable { stream, .. } = read.outcome {
                let bytes = drain(stream).await;
                assert_ne!(
                    bytes.as_deref().ok(),
                    Some(&X[2..10]),
                    "bkt/x's bytes under bkt/a"
                );
            }
            Ok(Some(()))
        }
        Ok(None) => Ok(None),
        Err(err) => Err(err),
    };
    assert_not_found(answer, "the ranged GET");
}

/// **(D′)** Control: the same restart for a name that still binds its id — an overwrite met
/// mid-resolve is served (decision 7(h)), from the new generation, with its framing.
#[tokio::test]
async fn segmented_restart_for_a_name_still_bound_serves_the_new_generation_streamed() {
    let world = segmented_with_restart(overwrite_a_with_a_new_generation).await;

    let read = Arc::clone(&world.gateway)
        .get_object_streaming(A_KEY)
        .await
        .expect("the streamed GET of an overwritten bkt/a succeeds")
        .expect("bkt/a still exists");

    world.assert_fired();
    assert_eq!(read.size, A2.len() as u64);
    assert_eq!(read.etag.as_deref(), Some(ETAG_A2));
    assert_eq!(drain(read.stream).await.expect("the body streams"), A2);
    assert_restart_read_new_generation(&world);
}

/// **(D′)** Control, ranged.
#[tokio::test]
async fn segmented_restart_for_a_name_still_bound_serves_the_new_generation_ranged() {
    let world = segmented_with_restart(overwrite_a_with_a_new_generation).await;

    let read = Arc::clone(&world.gateway)
        .get_object_range(A_KEY, ByteRange::FromTo(2, 9))
        .await
        .expect("the ranged GET of an overwritten bkt/a succeeds")
        .expect("bkt/a still exists");

    world.assert_fired();
    assert_eq!(read.meta.size, A2.len() as u64);
    assert_eq!(read.meta.etag.as_deref(), Some(ETAG_A2));
    let RangeOutcome::Satisfiable {
        offset,
        len,
        stream,
    } = read.outcome
    else {
        panic!("bytes 2-9 of the new generation are satisfiable");
    };
    assert_eq!((offset, len), (2, 8));
    assert_eq!(drain(stream).await.expect("the body streams"), &A2[2..10]);
    assert_restart_read_new_generation(&world);
}

// ---------------------------------------------------------------------------------------------
// (E) the id re-issued twice inside one lookup
// ---------------------------------------------------------------------------------------------

/// What (E) accepts of an answer's framing: never `bkt/x`'s; a served answer is the new
/// `bkt/a`'s size and ETag together.
fn assert_new_a_framing(world: &World, size: u64, etag: Option<&str>) {
    assert_ne!(size, X.len() as u64, "bkt/x's size answered for bkt/a");
    assert_ne!(etag, Some(ETAG_X), "bkt/x's ETag answered for bkt/a");
    let new_a: InodeRecord = decode(&world.written(A_KEY)).expect("the new bkt/a's record decodes");
    assert_eq!(
        new_a.etag.as_deref(),
        Some(ETAG_A2),
        "fixture: the new bkt/a carries its own ETag"
    );
    assert_eq!(
        (size, etag),
        (new_a.size, new_a.etag.as_deref()),
        "an answer for bkt/a must be the new bkt/a's size and ETag together"
    );
}

/// **(E)** HEAD: the record read answers `bkt/x`'s record, and by the time any re-read of
/// the dirent runs, `bkt/a` binds `N` again with byte-equal dirent bytes.
#[tokio::test]
async fn head_with_the_id_reissued_twice_never_answers_for_the_other_object() {
    let world = World::flat().await;
    world.arm_reissue_twice(false);

    let answer = world.gateway.head_object(A_KEY).await;

    world.assert_fired();
    world.assert_dirent_reads_back_byte_equal().await;
    if let Ok(Some(meta)) = answer {
        assert_new_a_framing(&world, meta.size, meta.etag.as_deref());
    }
}

/// **(E)** The streamed GET.
#[tokio::test]
async fn streamed_get_with_the_id_reissued_twice_never_serves_the_other_object() {
    let world = World::flat().await;
    world.arm_reissue_twice(false);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    world.assert_dirent_reads_back_byte_equal().await;
    if let Ok(Some(read)) = answer {
        assert_new_a_framing(&world, read.size, read.etag.as_deref());
        assert_eq!(drain(read.stream).await.expect("the body streams"), A2);
    }
}

/// **(E)** The whole-object GET.
#[tokio::test]
async fn whole_object_get_with_the_id_reissued_twice_never_serves_the_other_object() {
    let world = World::flat().await;
    world.arm_reissue_twice(false);

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    world.assert_dirent_reads_back_byte_equal().await;
    if let Ok(Some(bytes)) = answer {
        assert_ne!(bytes.as_slice(), X, "bkt/x's bytes served under bkt/a");
        assert_eq!(
            bytes.as_slice(),
            A2,
            "an answer must be the new bkt/a's bytes"
        );
    }
}

/// (E′): before the first record read, re-issue [`N`] to `bkt/x`; right after the **second**
/// record read, re-issue it back to a new `bkt/a` ([`A2`]). A non-empty flat root is confirmed
/// by re-reading the dirent, then the root. In that order the dirent re-read finds `bkt/a`
/// unbound and the second record read never comes. In the other order, the root re-read sees
/// `bkt/x`'s root unchanged, the new `bkt/a` is bound right after it, and the dirent re-read
/// that follows reads back byte-equal: both reads agree, and `bkt/x` is served under `bkt/a`.
fn arm_reissue_back_after_the_second_record_read(world: &World) {
    world.arm_on_records(
        false,
        [
            (world.reissue(A_KEY, X_KEY, X, ETAG_X), None),
            (noop(), Some(world.reissue(X_KEY, A_KEY, A2, ETAG_A2))),
        ],
    );
}

/// **(E′)** HEAD: what the confirmation's two re-reads prove depends on their order (the
/// dirent first), so this leg fails a confirmation that re-reads the root first.
#[tokio::test]
async fn head_never_answers_for_the_other_object_when_the_name_comes_back_after_the_root_reread() {
    let world = World::flat().await;
    arm_reissue_back_after_the_second_record_read(&world);

    let answer = world.gateway.head_object(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(meta)) = answer {
        assert_new_a_framing(&world, meta.size, meta.etag.as_deref());
    }
}

/// **(E′)** The streamed GET.
#[tokio::test]
async fn streamed_get_never_serves_the_other_object_when_the_name_comes_back_after_the_root_reread()
{
    let world = World::flat().await;
    arm_reissue_back_after_the_second_record_read(&world);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(read)) = answer {
        assert_new_a_framing(&world, read.size, read.etag.as_deref());
        assert_eq!(drain(read.stream).await.expect("the body streams"), A2);
    }
}

// ---------------------------------------------------------------------------------------------
// (F) a binding that never settles
// ---------------------------------------------------------------------------------------------

/// **(F)** HEAD while every record read re-issues `N`: it ends in bounded time with
/// not-found or an error, never with `bkt/x`'s answer.
#[tokio::test]
async fn head_over_a_binding_that_never_settles_ends_without_the_other_objects_answer() {
    let world = World::flat().await;
    world.arm_reissue_twice(true);

    let answer = tokio::time::timeout(BOUNDED, world.gateway.head_object(A_KEY))
        .await
        .expect("the lookup must end in bounded time");

    world.assert_fired();
    if let Ok(Some(meta)) = answer {
        panic!(
            "HEAD of bkt/a answered size {} over a binding that never held still",
            meta.size
        );
    }
}

/// **(F)** The streamed GET, same hook.
#[tokio::test]
async fn streamed_get_over_a_binding_that_never_settles_ends_without_the_other_objects_bytes() {
    let world = World::flat().await;
    world.arm_reissue_twice(true);

    let answer = tokio::time::timeout(
        BOUNDED,
        Arc::clone(&world.gateway).get_object_streaming(A_KEY),
    )
    .await
    .expect("the lookup must end in bounded time");

    world.assert_fired();
    if let Ok(Some(read)) = answer {
        panic!(
            "the streamed GET of bkt/a answered size {} over a binding that never held still",
            read.size
        );
    }
}

// ---------------------------------------------------------------------------------------------
// (G) an empty object's record written back byte for byte, and (G′) its control
// ---------------------------------------------------------------------------------------------

/// An empty `bkt/x`: no chunk, so its record names nothing a later write could not repeat.
const EMPTY: &[u8] = b"";

/// (G): on the first read of [`N`]'s record, re-issue it to an **empty** `bkt/x` before the
/// read answers and back to a new `bkt/a` ([`A2`]) after it; on the second, re-issue it to an
/// empty `bkt/x` once more. The two `bkt/x` records are byte-identical (same size, no chunk,
/// version 1, ETag [`ETAG_X`]), so a confirmation by separate reads sees the root it first read
/// come back although the name bound [`A2`] in between.
fn arm_empty_x_written_back(world: &World) {
    world.arm_on_records(
        false,
        [
            (
                world.reissue(A_KEY, X_KEY, EMPTY, ETAG_X),
                Some(world.reissue(X_KEY, A_KEY, A2, ETAG_A2)),
            ),
            (world.reissue(A_KEY, X_KEY, EMPTY, ETAG_X), None),
        ],
    );
}

/// (G) fixture premise, checked after the behaviour: every empty `bkt/x` the hook wrote left the
/// very same record bytes at [`N`].
fn assert_empty_x_records_repeat(world: &World) {
    let records = world.written_all(X_KEY);
    let first = records.first().expect("fixture: the hook wrote bkt/x");
    assert!(
        records.iter().all(|record| record == first),
        "fixture: every empty bkt/x record must be byte-identical"
    );
}

/// **(G)** HEAD: never answers with the empty `bkt/x`'s size or ETag for `bkt/a`.
#[tokio::test]
async fn head_never_answers_for_an_empty_object_whose_record_came_back() {
    let world = World::flat().await;
    arm_empty_x_written_back(&world);

    let answer = world.gateway.head_object(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(meta)) = answer {
        assert_new_a_framing(&world, meta.size, meta.etag.as_deref());
    }
    assert_empty_x_records_repeat(&world);
}

/// **(G)** The streamed GET.
#[tokio::test]
async fn streamed_get_never_serves_an_empty_object_whose_record_came_back() {
    let world = World::flat().await;
    arm_empty_x_written_back(&world);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(read)) = answer {
        assert_new_a_framing(&world, read.size, read.etag.as_deref());
        assert_eq!(drain(read.stream).await.expect("the body streams"), A2);
    }
    assert_empty_x_records_repeat(&world);
}

/// **(G)** The whole-object GET: an empty body is `bkt/x`'s, never `bkt/a`'s.
#[tokio::test]
async fn whole_object_get_never_serves_an_empty_object_whose_record_came_back() {
    let world = World::flat().await;
    arm_empty_x_written_back(&world);

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    if let Ok(Some(bytes)) = answer {
        assert_eq!(
            bytes.as_slice(),
            A2,
            "an answer for bkt/a must be the new bkt/a's bytes, never the empty bkt/x"
        );
    }
    assert_empty_x_records_repeat(&world);
}

/// (G′): a hook that changes nothing, so the control still shows its read went through the
/// wrapper.
fn noop() -> Step {
    Arc::new(|| Box::pin(async {}))
}

/// **(G′)** Control: an empty `bkt/a` that nothing touches is served, size 0 and its own ETag —
/// so a fix that refuses every empty object fails here.
#[tokio::test]
async fn an_empty_object_its_name_still_binds_is_served() {
    let world = World::flat_of(EMPTY).await;

    world.arm_on_record(false, noop(), None);
    let head = world
        .gateway
        .head_object(A_KEY)
        .await
        .expect("HEAD of the empty bkt/a succeeds")
        .expect("the empty bkt/a exists");
    world.assert_fired();
    assert_eq!((head.size, head.etag.as_deref()), (0, Some(ETAG_A)));

    world.arm_on_record(false, noop(), None);
    let read = Arc::clone(&world.gateway)
        .get_object_streaming(A_KEY)
        .await
        .expect("the streamed GET of the empty bkt/a succeeds")
        .expect("the empty bkt/a exists");
    world.assert_fired();
    assert_eq!((read.size, read.etag.as_deref()), (0, Some(ETAG_A)));
    assert_eq!(drain(read.stream).await.expect("the body streams"), EMPTY);

    world.arm_on_record(false, noop(), None);
    let whole = world
        .gateway
        .get_object(A_KEY)
        .await
        .expect("the GET of the empty bkt/a succeeds");
    world.assert_fired();
    assert_eq!(whole.as_deref(), Some(EMPTY));
}

// ---------------------------------------------------------------------------------------------
// (H) an error about the object a re-issued id now holds
// ---------------------------------------------------------------------------------------------

/// **(H)** The streamed GET: before `bkt/a`'s record read answers, `bkt/a` is deleted and its id
/// re-issued to a segmented `bkt/x` whose `seg:` range is empty. Resolving `bkt/x` fails with a
/// typed error naming `bkt/x`'s group; a GET of `bkt/a` must answer not-found, never that error.
#[tokio::test]
async fn streamed_get_never_reports_an_error_about_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_on_record(
        false,
        delete_a_and_reissue_to_damaged_segmented_x(&world),
        None,
    );

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    assert_not_found(answer.map(|read| read.map(|_| ())), "the streamed GET");
}

/// **(H)** The whole-object GET, same interleaving.
#[tokio::test]
async fn whole_object_get_never_reports_an_error_about_the_object_a_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_on_record(
        false,
        delete_a_and_reissue_to_damaged_segmented_x(&world),
        None,
    );

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    assert_not_found(answer, "the whole-object GET");
}

/// (H) recreated, the hook's two firings for a GET of `bkt/a`. On `bkt/a`'s record read, before
/// it answers, `bkt/a` is deleted and [`N`] re-issued to a damaged segmented `bkt/x`
/// ([`delete_a_and_reissue_to_damaged_segmented_x`]), so the read answers `bkt/x`'s root.
/// Resolving that root finds `NONCE_X`'s range empty, and the resolver re-reads [`N`]'s root to
/// judge the anomaly: that read still answers `bkt/x`'s root, so the resolve fails with
/// `bkt/x`'s own `SegmentAbsent`. Right after that read, `bkt/x` is removed and `bkt/a` written
/// at [`N`] again ([`A2`]). By the time the GET weighs whose error that is, `bkt/a`'s dirent
/// reads back byte-equal: a check of the dirent alone takes `bkt/x`'s error for `bkt/a`'s.
fn arm_error_about_x_then_a_comes_back(world: &World) {
    world.arm_on_records(
        false,
        [
            (delete_a_and_reissue_to_damaged_segmented_x(world), None),
            (noop(), Some(remove_x_and_bind_a_again(world))),
        ],
    );
}

/// (H) recreated, evidence that the GET ran the path the leg tests: both firings ran; the
/// resolver judged `NONCE_X`'s range on `bkt/x`'s root, so the resolve raised `bkt/x`'s own
/// fault (not "superseded"); a binding check was sent to weigh it; and `bkt/a` binds [`N`] with
/// the dirent bytes it was first read with.
async fn assert_error_about_x_weighed_with_a_bound_again(world: &World, verb: &str) {
    assert!(
        world.hooked.fired() >= 2,
        "{verb}: the hook's second firing never ran, so bkt/a never came back before the check"
    );
    assert!(
        root_read_after_range(world, NONCE_X, NONCE_X),
        "{verb}: the resolver never judged bkt/x's empty range on bkt/x's root, so no error about \
         bkt/x was raised and this leg did not reach the path it tests"
    );
    assert!(
        world.hooked.checks() >= 1,
        "{verb}: no binding check was sent, so the error about bkt/x was never weighed"
    );
    world.assert_dirent_reads_back_byte_equal().await;
}

/// **(H)** recreated, the streamed GET ([`arm_error_about_x_then_a_comes_back`]): `bkt/a` never
/// bound `bkt/x`'s damaged root, and binds a readable object again before the GET checks. The
/// GET answers for `bkt/a` (the new `bkt/a`, or not-found), never with the error about `bkt/x`.
#[tokio::test]
async fn streamed_get_never_reports_an_error_about_the_other_object_when_the_name_comes_back() {
    let world = World::flat().await;
    arm_error_about_x_then_a_comes_back(&world);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    match answer {
        Err(err) => panic!(
            "the streamed GET of bkt/a must answer for bkt/a, never fail with the error about \
             bkt/x's damaged root: {err}"
        ),
        Ok(None) => {}
        Ok(Some(read)) => {
            assert_new_a_framing(&world, read.size, read.etag.as_deref());
            assert_eq!(
                drain(read.stream).await.expect("the body streams"),
                A2,
                "an answer must be the new bkt/a's bytes"
            );
        }
    }
    assert_error_about_x_weighed_with_a_bound_again(&world, "the streamed GET").await;
}

/// **(H)** recreated, the whole-object GET: same interleaving, same answer.
#[tokio::test]
async fn whole_object_get_never_reports_an_error_about_the_other_object_when_the_name_comes_back() {
    let world = World::flat().await;
    arm_error_about_x_then_a_comes_back(&world);

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    match answer {
        Err(err) => panic!(
            "the whole-object GET of bkt/a must answer for bkt/a, never fail with the error \
             about bkt/x's damaged root: {err}"
        ),
        Ok(None) => {}
        Ok(Some(bytes)) => assert_eq!(
            bytes.as_slice(),
            A2,
            "an answer must be the new bkt/a's bytes"
        ),
    }
    assert_error_about_x_weighed_with_a_bound_again(&world, "the whole-object GET").await;
}

/// **(H)** The PUT: before its read of `bkt/a`'s record answers, `bkt/a` is deleted and its id
/// re-issued to a segmented `bkt/x` with no routing marker, which an overwrite refuses to
/// retire with a typed, terminal error. That refusal is about `bkt/x`: the PUT of `bkt/a` must
/// lose as the retryable `Conflict` its dirent pin makes it, and leave `bkt/x` untouched.
#[tokio::test]
async fn a_put_never_reports_a_refusal_about_the_object_its_reissued_id_now_holds() {
    let world = World::flat().await;
    world.arm_on_record(false, delete_a_and_reissue_to_segmented_x(&world), None);

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    match put {
        Ok(()) => panic!("the PUT of bkt/a committed over the id bkt/x now holds"),
        Err(err) => assert_eq!(
            err.downcast_ref::<GatewayError>(),
            Some(&GatewayError::Conflict),
            "the PUT of bkt/a must lose as a Conflict, not with an error about bkt/x: {err}"
        ),
    }
    let root: InodeRecord = decode(
        &world
            .meta
            .get(&inode_key(N))
            .await
            .expect("read N's record")
            .expect("N still holds bkt/x"),
    )
    .expect("bkt/x's root decodes");
    assert_eq!(
        root.chunk_map.segmented().map(|map| map.group().clone()),
        Some(group(NONCE_X)),
        "bkt/x's root must be the one written at the re-issued id"
    );
}

/// (H′): unlink `bkt/a` and issue its id to nothing: [`N`] holds no record by the time the read
/// answers.
fn unlink_a(world: &World) -> Step {
    let meta = Arc::clone(&world.meta);
    Arc::new(move || {
        let meta = Arc::clone(&meta);
        Box::pin(async move {
            let unlinked = metadata::unlink(&*meta, None, ROOT, A_KEY, NOW)
                .await
                .expect("fixture: unlink bkt/a");
            assert!(
                matches!(
                    unlinked,
                    Some(metadata::Unlinked {
                        outcome: CommitOutcome::Committed,
                        ..
                    })
                ),
                "fixture: unlinking bkt/a must commit"
            );
        })
    })
}

/// The step that removes `bkt/x` (its dirent and the record at [`N`]) and writes `bkt/a` at
/// [`N`] again ([`A2`], [`ETAG_A2`]): `bkt/a`'s dirent then reads back byte-equal to the one
/// the fixture wrote first.
fn remove_x_and_bind_a_again(world: &World) -> Step {
    seq([
        world.raw(
            WriteBatch::new()
                .delete(dirent_key(ROOT, X_KEY))
                .delete(inode_key(N)),
            "remove bkt/x",
        ),
        world.bind_at_n(A_KEY, A2, ETAG_A2),
    ])
}

/// **(H′)** The PUT: before its read of `bkt/a`'s record answers, `bkt/a` is deleted, so the id
/// it read holds no record. That is not a dangling entry under `bkt/a` (the entry is gone too):
/// the PUT loses as the `Conflict` its dirent pin makes it, and its retry reads the name again.
#[tokio::test]
async fn a_put_whose_name_is_deleted_under_it_loses_as_a_conflict_not_a_dangling_entry() {
    let world = World::flat().await;
    world.arm_on_record(false, unlink_a(&world), None);

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    match put {
        Ok(()) => panic!("the PUT of bkt/a committed over an id that holds no record"),
        Err(err) => assert_eq!(
            err.downcast_ref::<GatewayError>(),
            Some(&GatewayError::Conflict),
            "the PUT of bkt/a must lose as a Conflict: {err}"
        ),
    }
}

/// (H′) recreated: `change` builds the hook's two steps. Before the PUT's read of [`N`]
/// answers, the first leaves something at [`N`] that `bkt/a` does not bind; after the read,
/// the second binds `bkt/a` to [`N`] again with a new record ([`A2`]). `bkt/a`'s dirent then
/// reads back byte-equal to the one the PUT read, so a check of the dirent alone takes what the
/// PUT found to be `bkt/a`'s.
async fn put_over_a_finding_the_name_never_bound(
    change: impl FnOnce(&World) -> (Step, Step),
    found: &str,
) {
    let world = World::flat().await;
    let (before, after) = change(&world);
    world.arm_on_record(false, before, Some(after));

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    world.assert_dirent_reads_back_byte_equal().await;
    match put {
        Ok(()) => panic!("the PUT of bkt/a committed although it read {found} at its id"),
        Err(err) => assert_eq!(
            err.downcast_ref::<GatewayError>(),
            Some(&GatewayError::Conflict),
            "{found} was read while bkt/a was unbound: the PUT must lose as a Conflict, not \
             report it under bkt/a: {err}"
        ),
    }
    assert_eq!(
        world.meta.get(&inode_key(N)).await.expect("read N"),
        Some(world.written(A_KEY)),
        "the lost PUT must leave the new bkt/a's record as written"
    );
    assert!(
        world.hooked.checks() >= 1,
        "the PUT sent no binding check: it never weighed whose finding {found} was, so this leg \
         did not reach the path it tests"
    );
}

/// **(H′)** recreated over **no record**: `bkt/a` is deleted before the PUT's record read, so the
/// read finds nothing, and `bkt/a` is written at [`N`] again before the read answers. At no
/// instant did `bkt/a` bind an id holding no record: the PUT loses as a `Conflict`, never as a
/// dangling entry.
#[tokio::test]
async fn a_put_never_reports_a_missing_record_its_name_did_not_bind_when_the_name_comes_back() {
    put_over_a_finding_the_name_never_bound(
        |world| (unlink_a(world), world.bind_at_n(A_KEY, A2, ETAG_A2)),
        "no record",
    )
    .await;
}

/// Bytes no build decodes as an inode record.
const UNDECODABLE: &[u8] = b"not an inode record";

/// **(H′)** recreated over a record that **will not decode**: before the PUT's record read, one
/// raw batch deletes `bkt/a` and binds `bkt/x` to [`N`] holding bytes that will not decode; after
/// it, `bkt/x` is removed and `bkt/a` written at [`N`] again. The decode error was about
/// `bkt/x`'s record: the PUT loses as a `Conflict`, never with that error.
#[tokio::test]
async fn a_put_never_reports_an_undecodable_record_its_name_did_not_bind_when_the_name_comes_back()
{
    put_over_a_finding_the_name_never_bound(
        |world| {
            let swap = world.raw(
                WriteBatch::new()
                    .delete(dirent_key(ROOT, A_KEY))
                    .put(inode_key(N), Bytes::from_static(UNDECODABLE))
                    .put(dirent_key(ROOT, X_KEY), encode(&DirentRecord { inode: N })),
                "delete bkt/a, bind bkt/x to an undecodable record at N",
            );
            (swap, remove_x_and_bind_a_again(world))
        },
        "an undecodable record",
    )
    .await;
}

/// **(H)** recreated, the PUT: before its read of `bkt/a`'s record answers, `bkt/a` is deleted
/// and [`N`] re-issued to a segmented `bkt/x` the overwrite refuses to retire (the fixture of
/// [`a_put_never_reports_a_refusal_about_the_object_its_reissued_id_now_holds`]); after it,
/// `bkt/x` is removed and `bkt/a` written at [`N`] again. The refusal is judged on the record
/// read, which is `bkt/x`'s, so it is about `bkt/x`: the PUT loses as a `Conflict`, never with
/// that refusal, although `bkt/a`'s dirent reads back byte-equal by the time the PUT checks.
#[tokio::test]
async fn a_put_never_reports_a_refusal_about_the_other_object_when_the_name_comes_back() {
    put_over_a_finding_the_name_never_bound(
        |world| {
            (
                delete_a_and_reissue_to_segmented_x(world),
                remove_x_and_bind_a_again(world),
            )
        },
        "a segmented bkt/x it refuses to retire",
    )
    .await;
}

/// **(H′)** Control: a finding `bkt/a` really binds is reported under `bkt/a`. With `bkt/a`'s
/// record removed, the PUT answers a dangling entry; with undecodable bytes in its place, it
/// answers an error that is not a `Conflict`. A fix that turns every finding into a `Conflict`
/// fails here.
#[tokio::test]
async fn a_put_reports_a_missing_or_undecodable_record_its_name_binds() {
    let world = World::flat().await;
    commit_fixture(
        &world.meta,
        WriteBatch::new().delete(inode_key(N)),
        "remove bkt/a's record",
    )
    .await;
    world.arm_on_record(false, noop(), None);
    let missing = world.gateway.put_object(A_KEY, C).await;
    world.assert_fired();
    match missing {
        Ok(()) => panic!("the PUT of bkt/a committed over an id holding no record"),
        Err(err) => assert_eq!(
            err.downcast_ref::<GatewayError>(),
            Some(&GatewayError::DanglingDirent),
            "bkt/a binds an id holding no record: {err}"
        ),
    }

    commit_fixture(
        &world.meta,
        WriteBatch::new().put(inode_key(N), Bytes::from_static(UNDECODABLE)),
        "put undecodable bytes at bkt/a's id",
    )
    .await;
    world.arm_on_record(false, noop(), None);
    let undecodable = world.gateway.put_object(A_KEY, C).await;
    world.assert_fired();
    match undecodable {
        Ok(()) => panic!("the PUT of bkt/a committed over a record that will not decode"),
        Err(err) => assert!(
            err.downcast_ref::<GatewayError>().is_none(),
            "bkt/a binds a record that will not decode: the PUT must report it, not {err}"
        ),
    }
}

// ---------------------------------------------------------------------------------------------
// (H) control: an error about the object the name binds
// ---------------------------------------------------------------------------------------------

/// **(H)** Control: a segmented `bkt/a` whose own `seg:` rows are gone is unreadable, and its
/// GET says so. Nothing re-issues its id, so the error is `bkt/a`'s: a fix that answers every
/// resolve error as not-found fails here.
#[tokio::test]
async fn a_get_reports_an_error_about_the_object_its_name_binds() {
    let world = World::segmented().await;
    let mut batch = WriteBatch::new();
    for (key, _) in world
        .meta
        .scan(&seg_range_prefix(&group(NONCE_A)))
        .await
        .expect("fixture: scan bkt/a's seg: rows")
    {
        batch = batch.delete(key);
    }
    commit_fixture(&world.meta, batch, "remove bkt/a's seg: rows").await;
    world.arm_on_record(false, noop(), None);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    match answer {
        Err(err) => assert!(
            err.to_string().contains(NONCE_A),
            "the error must be about bkt/a's own group: {err}"
        ),
        Ok(None) => panic!("bkt/a is bound and damaged: the GET must report it, not not-found"),
        Ok(Some(_)) => panic!("bkt/a's seg: rows are gone: the GET cannot serve it"),
    }
}

/// (H) control over a root that will not decode: `bkt/a` is bound, and its id holds bytes that
/// no build decodes as a record. The hook changes nothing; it only shows the read went through
/// the wrapper.
async fn a_bound_root_that_will_not_decode() -> World {
    let world = World::flat().await;
    commit_fixture(
        &world.meta,
        WriteBatch::new().put(inode_key(N), Bytes::from_static(UNDECODABLE)),
        "put undecodable bytes at bkt/a's id",
    )
    .await;
    world.arm_on_record(false, noop(), None);
    world
}

/// (H) control over a root that will not decode: the read of `bkt/a` reports the fault as the
/// root's own, typed ([`ChunkMapError::RootRecordUndecodable`]): never not-found, never served,
/// and never the decoder's raw error, which a maintenance pass would read as a store outage.
/// The fault was weighed before it was reported: a binding check was sent.
fn assert_undecodable_root_reported<T>(world: &World, answer: Result<Option<T>>, verb: &str) {
    world.assert_fired();
    match answer {
        Ok(None) => panic!(
            "{verb}: bkt/a is bound and its record will not decode: report it, never not-found"
        ),
        Ok(Some(_)) => panic!("{verb}: bkt/a's record will not decode: nothing can be served"),
        Err(err) => assert!(
            matches!(
                err.downcast_ref::<ChunkMapError>(),
                Some(ChunkMapError::RootRecordUndecodable { .. })
            ),
            "{verb}: bkt/a's own record will not decode: the error must be typed as that root's \
             fault, not {err}"
        ),
    }
    assert!(
        world.hooked.checks() >= 1,
        "{verb}: no binding check was sent: the fault was reported without being weighed"
    );
}

/// **(H)** Control, HEAD: a root `bkt/a` binds that will not decode is reported as its own typed
/// fault. A fix that answers such a root as a missing object, or lets the raw decode error out,
/// fails here.
#[tokio::test]
async fn head_reports_a_root_its_name_binds_that_will_not_decode() {
    let world = a_bound_root_that_will_not_decode().await;

    let answer = world.gateway.head_object(A_KEY).await;

    assert_undecodable_root_reported(&world, answer, "HEAD");
}

/// **(H)** Control, the streamed GET: same root, same answer.
#[tokio::test]
async fn streamed_get_reports_a_root_its_name_binds_that_will_not_decode() {
    let world = a_bound_root_that_will_not_decode().await;

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    assert_undecodable_root_reported(
        &world,
        answer.map(|read| read.map(|_| ())),
        "the streamed GET",
    );
}

/// **(H)** Control, the whole-object GET: same root, same answer.
#[tokio::test]
async fn whole_object_get_reports_a_root_its_name_binds_that_will_not_decode() {
    let world = a_bound_root_that_will_not_decode().await;

    let answer = world.gateway.get_object(A_KEY).await;

    assert_undecodable_root_reported(&world, answer, "the whole-object GET");
}

/// **(H)** Control, the PUT: `bkt/a` is a segmented generation with no routing marker, which an
/// overwrite refuses to retire. Nothing re-issues its id, so the refusal is `bkt/a`'s own: the
/// PUT reports it, typed ([`ChunkMapError::SegmentedMapUnsupported`]), and writes nothing. A fix
/// that answers every refusal as a `Conflict` fails here: a client would retry a terminal
/// refusal without end.
#[tokio::test]
async fn a_put_reports_a_refusal_to_retire_the_object_its_name_binds() {
    let world = World::segmented().await;
    let before = world
        .meta
        .get(&inode_key(N))
        .await
        .expect("fixture: read N")
        .expect("fixture: N holds bkt/a");
    world.arm_on_record(false, noop(), None);

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    match put {
        Ok(()) => panic!("the PUT of bkt/a committed over a generation it cannot retire"),
        Err(err) => assert!(
            matches!(
                err.downcast_ref::<ChunkMapError>(),
                Some(ChunkMapError::SegmentedMapUnsupported { .. })
            ),
            "bkt/a binds a segmented generation an overwrite cannot retire: the PUT must report \
             that refusal, not {err}"
        ),
    }
    assert_eq!(
        world.meta.get(&inode_key(N)).await.expect("read N"),
        Some(before),
        "the refused PUT must leave bkt/a's record as it was"
    );
}

// ---------------------------------------------------------------------------------------------
// (I) a binding check that fails
// ---------------------------------------------------------------------------------------------

/// (I): the answer must be the failed check itself ([`CheckFailed`]), never the finding the
/// check was asked to confirm nor anything naming `bkt/x`, and the check must have been reached.
fn assert_check_failure_reported<T>(world: &World, answer: Result<T>, verb: &str) {
    let Err(err) = answer else {
        panic!("{verb} of bkt/a answered although its binding check failed");
    };
    assert!(
        !err.to_string().contains(NONCE_X),
        "{verb} of bkt/a reported an error about bkt/x: {err}"
    );
    assert!(
        err.downcast_ref::<CheckFailed>().is_some(),
        "{verb} of bkt/a must report the check that failed, not what it could not confirm: {err}"
    );
    assert!(
        world.hooked.checks_failed() >= 1,
        "{verb} never ran a binding check: this leg did not reach the path it tests"
    );
}

/// **(I)** The streamed GET: as in (H), the id now holds a damaged segmented `bkt/x`, whose
/// resolve fails with an error naming `bkt/x`'s group, and the check that would show whether
/// `bkt/a` binds it fails. That error is not known to be `bkt/a`'s: the GET reports the failed
/// check, never the error about `bkt/x`.
#[tokio::test]
async fn streamed_get_whose_binding_check_fails_never_reports_the_other_objects_error() {
    let world = World::flat().await;
    world.arm_on_record(
        false,
        delete_a_and_reissue_to_damaged_segmented_x(&world),
        None,
    );
    world.hooked.fail_checks();

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    assert_check_failure_reported(&world, answer, "the streamed GET");
}

/// **(I)** The PUT: as in (H), the id now holds a segmented `bkt/x` the overwrite refuses to
/// retire, and the check that would show whether `bkt/a` binds it fails. The refusal is not
/// known to be `bkt/a`'s: the PUT reports the failed check, and `bkt/x` is untouched.
#[tokio::test]
async fn a_put_whose_binding_check_fails_never_reports_a_refusal_about_the_other_object() {
    let world = World::flat().await;
    world.arm_on_record(false, delete_a_and_reissue_to_segmented_x(&world), None);
    world.hooked.fail_checks();

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    assert_check_failure_reported(&world, put, "the PUT");
    let root: InodeRecord = decode(
        &world
            .meta
            .get(&inode_key(N))
            .await
            .expect("read N's record")
            .expect("N still holds bkt/x"),
    )
    .expect("bkt/x's root decodes");
    assert_eq!(
        root.chunk_map.segmented().map(|map| map.group().clone()),
        Some(group(NONCE_X)),
        "bkt/x's root must be the one written at the re-issued id"
    );
}

/// **(I)** The PUT: as in (H′), `bkt/a` is deleted before the PUT's record read, so the read finds
/// no record, and the check that would show whether `bkt/a` binds an id holding nothing fails.
/// The PUT reports the failed check, never a dangling entry.
#[tokio::test]
async fn a_put_whose_binding_check_fails_never_reports_a_missing_record_as_a_dangling_entry() {
    let world = World::flat().await;
    world.arm_on_record(false, unlink_a(&world), None);
    world.hooked.fail_checks();

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    assert_check_failure_reported(&world, put, "the PUT");
}
