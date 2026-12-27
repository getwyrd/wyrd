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
//!   for `bkt/a` (not-found; a `Conflict`), never with that error. Recreated for an error met
//!   after the binding was read: a damaged segmented `bkt/a` is removed and a new `bkt/a` bound
//!   to the id after the error is raised and before it is weighed, so `bkt/a`'s dirent reads
//!   back byte-equal. Its controls, a `bkt/a` nothing touches whose own fault is met, report it
//!   typed: a damaged segmented `bkt/a` (GET), a root that will not decode (HEAD, GET), a
//!   segmented `bkt/a` the PUT refuses to retire (the refusal, never a `Conflict`). **(H′)**: a
//!   PUT that finds no record, or one that will not decode, at an id `bkt/a` did not bind when
//!   it was read loses as a `Conflict`, including when `bkt/a` is bound to the id again right
//!   after, so its dirent reads back byte-equal; its control, a finding `bkt/a` does bind, is
//!   reported;
//! * **(I)** a binding read that fails: the GET and the PUT report the failed read, never the
//!   finding (an error about a damaged generation, a refusal to retire one, a missing record) it
//!   could not confirm; and a PUT whose name moves before its refusal is weighed loses as a
//!   `Conflict`. The wrapper fails the read of `bkt/a`'s dirent and record together;
//! * **(J)** the store calls one lookup makes, counted.
//!
//! **Since #1346** a lookup shows what the name binds by reading the dirent and the record
//! together, in one `get_many` (ADR-0051), where it used to read them one after the other and
//! confirm with more reads or a precondition-only commit. The wrapper answers a `get_many` as
//! one read: a hook's steps run before and after it, never between two of its keys, because no
//! store lets a commit land there. So several of the interleavings above are closed by the read
//! itself, and their legs now show that: the hook fires, and the lookup sees the name unbound in
//! the same read that finds the other object's record. They still fail a lookup that goes back
//! to separate reads, since the wrapper hooks a `get` of the record as before.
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
    /// A read of `record` that follows a `get` of `name`: a `get` of `record`, or a `get_many`
    /// that names it. The lookup's reads of the record are of both kinds: the read of the name
    /// and its record together (`NamePin::bound_root`, one `get_many`) and the segmented
    /// resolver's re-read of the root by id (a `get`).
    RecordAfterName { name: Vec<u8>, record: Vec<u8> },
    /// The `scan_page` of exactly this `seg:` range prefix.
    SegRange { prefix: Vec<u8> },
}

/// One firing of a hook: `.0` runs against the inner store before the armed read answers;
/// `.1`, if any, after the armed read has read the inner store, before its answer is returned.
///
/// A `get_many` is **one** read here, as it is on every store (ADR-0051): `.0` runs before it,
/// the inner store answers all its keys from one read transaction, and `.1` runs after. No step
/// can run between two keys of one `get_many`, because no store lets a commit land there.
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
    /// Every binding read the store was sent, answered or failed: a `get_many` of `bkt/a`'s
    /// dirent and [`N`]'s record together, which is how a lookup shows what the name binds.
    binding_reads: usize,
    /// Answer the binding read of this number (the first is 1) and every later one with
    /// [`CheckFailed`] instead of reading.
    fail_binding_reads_from: Option<usize>,
    binding_reads_failed: usize,
    /// Every commit the store was sent that carried preconditions and nothing else: the
    /// binding check of the lookup before `get_many` (#1246). No lookup sends one now.
    precondition_only_commits: usize,
    /// Every call the store was sent, by method, in order.
    calls: Vec<&'static str>,
}

/// What the wrapper answers a binding read with when told to fail it: a store that could not
/// read (a lost connection, a timeout). It names no object.
#[derive(Debug)]
struct CheckFailed;

impl std::fmt::Display for CheckFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the store could not read the binding")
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
        state.binding_reads = 0;
        state.fail_binding_reads_from = None;
        state.binding_reads_failed = 0;
        state.precondition_only_commits = 0;
        state.calls.clear();
    }

    fn fired(&self) -> usize {
        self.state.lock().unwrap().fired
    }

    /// From now until the next [`Self::arm`], answer the binding read numbered `first` (from 1)
    /// and every later one with [`CheckFailed`].
    fn fail_binding_reads_from(&self, first: usize) {
        self.state.lock().unwrap().fail_binding_reads_from = Some(first);
    }

    fn binding_reads(&self) -> usize {
        self.state.lock().unwrap().binding_reads
    }

    fn binding_reads_failed(&self) -> usize {
        self.state.lock().unwrap().binding_reads_failed
    }

    fn precondition_only_commits(&self) -> usize {
        self.state.lock().unwrap().precondition_only_commits
    }

    /// The calls sent since the last [`Self::arm`], by method, in order.
    fn calls(&self) -> Vec<&'static str> {
        self.state.lock().unwrap().calls.clone()
    }

    fn called(&self, method: &'static str) {
        self.state.lock().unwrap().calls.push(method);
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
        self.called("get");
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

    /// One read, as on every store: the hook's first step, the inner store's own `get_many`
    /// (one redb read transaction), the hook's second step. Never the testkit's loop over
    /// `get`, which would let a step run between two keys of one read.
    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.called("get_many");
        let binding = keys == [dirent_key(ROOT, A_KEY), inode_key(N)];
        let steps = self.take_steps(|arm, name_seen| match arm {
            Arm::RecordAfterName { record, .. } => keys.contains(&record.as_slice()) && *name_seen,
            Arm::SegRange { .. } => false,
        });
        if let Some((before, _)) = &steps {
            before().await;
        }
        if binding {
            let mut state = self.state.lock().unwrap();
            state.binding_reads += 1;
            if state
                .fail_binding_reads_from
                .is_some_and(|first| state.binding_reads >= first)
            {
                state.binding_reads_failed += 1;
                return Err(Box::new(CheckFailed));
            }
        }
        let answer = self.inner.get_many(keys).await;
        if let Some((_, Some(after))) = &steps {
            after().await;
        }
        if let Ok(values) = &answer {
            let mut state = self.state.lock().unwrap();
            for (key, value) in keys.iter().zip(values) {
                state.log.push(Event::Get {
                    key: key.to_vec(),
                    answer: value.clone(),
                });
            }
        }
        answer
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.called("scan");
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.called("scan_page");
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
        self.called("commit");
        if batch.puts.is_empty() && batch.deletes.is_empty() && !batch.preconditions.is_empty() {
            self.state.lock().unwrap().precondition_only_commits += 1;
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
    /// to a new `bkt/a` ([`A2`]). The read finds `bkt/x`'s record at the id, and the dirent of
    /// `bkt/a` reads back byte-equal to the first on any later read.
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

/// **(E)** HEAD: the record read finds `bkt/x`'s record at the id, and by the time any later
/// read of the dirent runs, `bkt/a` binds `N` again with byte-equal dirent bytes. A lookup that
/// read the record alone, and the dirent before and after it, would serve `bkt/x`.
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
/// record read, re-issue it back to a new `bkt/a` ([`A2`]). A lookup that confirms by reading
/// the record again and the dirent after it sees `bkt/x`'s root unchanged, then the new
/// `bkt/a`'s dirent byte-equal: both reads agree, and `bkt/x` is served under `bkt/a`. A lookup
/// that reads the dirent and the record together never reaches a second record read here: the
/// first finds `bkt/a` unbound.
fn arm_reissue_back_after_the_second_record_read(world: &World) {
    world.arm_on_records(
        false,
        [
            (world.reissue(A_KEY, X_KEY, X, ETAG_X), None),
            (noop(), Some(world.reissue(X_KEY, A_KEY, A2, ETAG_A2))),
        ],
    );
}

/// **(E′)** HEAD: fails a confirmation made of separate reads that re-reads the root before
/// the dirent.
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
    assert_eq!(
        world.hooked.precondition_only_commits(),
        0,
        "an empty object is confirmed by the read of its name and record together, never by a \
         commit"
    );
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

/// (H) recreated: a segmented `bkt/a` whose own `seg:` rows are gone, and the hook's two firings
/// for a GET of it. The first record read (the name and its record together) is left alone, so
/// the GET holds `bkt/a`'s damaged root. Resolving it finds `NONCE_A`'s range empty, and the
/// resolver re-reads [`N`]'s root to judge the anomaly: that read still answers the damaged
/// root, so the resolve fails with that generation's own `SegmentAbsent`. Right after that read,
/// the damaged `bkt/a` is removed and a new `bkt/a` written at [`N`] ([`A2`]). By the time the
/// GET weighs whose error that is, `bkt/a`'s dirent reads back byte-equal: a check of the dirent
/// alone takes the removed object's error for the new `bkt/a`'s.
async fn damaged_a_replaced_before_its_error_is_weighed() -> World {
    let world = World::segmented().await;
    remove_a_seg_rows(&world).await;
    world.arm_on_records(
        false,
        [
            (noop(), None),
            (noop(), Some(remove_a_and_bind_a_again(&world))),
        ],
    );
    world
}

/// Remove every `seg:` row of `bkt/a`'s group: its root then names segments that are not there.
async fn remove_a_seg_rows(world: &World) {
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
}

/// (H) recreated, evidence that the GET ran the path the leg tests: both firings ran; the
/// resolver judged `NONCE_A`'s range on the damaged root, so the resolve raised that
/// generation's own fault (not "superseded"); a second read of the name and its record was sent
/// to weigh it; and `bkt/a` binds [`N`] with the dirent bytes it was first read with.
async fn assert_error_weighed_with_a_bound_again(world: &World, verb: &str) {
    assert!(
        world.hooked.fired() >= 2,
        "{verb}: the hook's second firing never ran, so bkt/a was never replaced before the check"
    );
    assert!(
        root_read_after_range(world, NONCE_A, NONCE_A),
        "{verb}: the resolver never judged the empty range on the damaged root, so no error was \
         raised and this leg did not reach the path it tests"
    );
    assert!(
        world.hooked.binding_reads() >= 2,
        "{verb}: the name and its record were not read again, so the error was never weighed"
    );
    world.assert_dirent_reads_back_byte_equal().await;
}

/// **(H)** recreated, the streamed GET ([`damaged_a_replaced_before_its_error_is_weighed`]):
/// the error is about an object `bkt/a` no longer binds, and `bkt/a` binds a readable object by
/// the time the GET checks. The GET answers for `bkt/a` (the new `bkt/a`, or not-found), never
/// with the error about the removed one.
#[tokio::test]
async fn streamed_get_never_reports_an_error_about_the_other_object_when_the_name_comes_back() {
    let world = damaged_a_replaced_before_its_error_is_weighed().await;

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    match answer {
        Err(err) => panic!(
            "the streamed GET of bkt/a must answer for bkt/a, never fail with the error about \
             the damaged object it no longer binds: {err}"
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
    assert_error_weighed_with_a_bound_again(&world, "the streamed GET").await;
}

/// **(H)** recreated, the whole-object GET: same interleaving, same answer.
#[tokio::test]
async fn whole_object_get_never_reports_an_error_about_the_other_object_when_the_name_comes_back() {
    let world = damaged_a_replaced_before_its_error_is_weighed().await;

    let answer = world.gateway.get_object(A_KEY).await;

    world.assert_fired();
    match answer {
        Err(err) => panic!(
            "the whole-object GET of bkt/a must answer for bkt/a, never fail with the error \
             about the damaged object it no longer binds: {err}"
        ),
        Ok(None) => {}
        Ok(Some(bytes)) => assert_eq!(
            bytes.as_slice(),
            A2,
            "an answer must be the new bkt/a's bytes"
        ),
    }
    assert_error_weighed_with_a_bound_again(&world, "the whole-object GET").await;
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

/// The step that removes `bkt/a` (its dirent and the record at [`N`]) and writes a new `bkt/a`
/// at [`N`] ([`A2`], [`ETAG_A2`]): its dirent reads back byte-equal to the one the fixture wrote
/// first, although the object behind it is another.
fn remove_a_and_bind_a_again(world: &World) -> Step {
    seq([
        world.raw(
            WriteBatch::new()
                .delete(dirent_key(ROOT, A_KEY))
                .delete(inode_key(N)),
            "remove bkt/a",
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
/// reads back byte-equal to the one the PUT read, so a check of the dirent alone, made after
/// the read, takes what the PUT found to be `bkt/a`'s. The PUT reads the dirent and the record
/// together, so it sees `bkt/a` unbound in the same read that makes the finding.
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
        world.hooked.binding_reads() >= 1,
        "the PUT never read bkt/a's name and record together: it never weighed whose finding \
         {found} was, so this leg did not reach the path it tests"
    );
    assert_eq!(
        world.hooked.precondition_only_commits(),
        0,
        "the finding is weighed by the read that made it, never by a commit"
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
    remove_a_seg_rows(&world).await;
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
/// The fault was read together with the name that binds it, and no commit was spent on it.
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
        world.hooked.binding_reads() >= 1,
        "{verb}: the name and its record were never read together: the fault was reported \
         without being weighed"
    );
    assert_eq!(
        world.hooked.precondition_only_commits(),
        0,
        "{verb}: the fault is weighed by the read that found it, never by a commit"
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
// (I) a binding read that fails
// ---------------------------------------------------------------------------------------------

/// (I): the answer must be the failed read itself ([`CheckFailed`]), never the finding it was
/// asked to confirm (an error naming a segment group), and the failing read must have been
/// reached.
fn assert_check_failure_reported<T>(world: &World, answer: Result<T>, verb: &str) {
    let Err(err) = answer else {
        panic!("{verb} of bkt/a answered although its binding read failed");
    };
    for nonce in [NONCE_A, NONCE_X] {
        assert!(
            !err.to_string().contains(nonce),
            "{verb} of bkt/a reported the finding it could not confirm: {err}"
        );
    }
    assert!(
        err.downcast_ref::<CheckFailed>().is_some(),
        "{verb} of bkt/a must report the read that failed, not what it could not confirm: {err}"
    );
    assert!(
        world.hooked.binding_reads_failed() >= 1,
        "{verb} never reached the failing binding read: this leg did not reach the path it tests"
    );
}

/// **(I)** The streamed GET: `bkt/a` is a segmented generation whose `seg:` rows are gone, so
/// resolving it fails with an error naming its group, and the read that would show whether
/// `bkt/a` still binds that generation fails. The error is then not known to be `bkt/a`'s: the
/// GET reports the failed read, never the error it could not confirm. With the read answered,
/// the same GET reports the error
/// ([`a_get_reports_an_error_about_the_object_its_name_binds`]).
#[tokio::test]
async fn streamed_get_whose_binding_check_fails_never_reports_the_error_it_could_not_confirm() {
    let world = World::segmented().await;
    remove_a_seg_rows(&world).await;
    world.arm_on_record(false, noop(), None);
    world.hooked.fail_binding_reads_from(2);

    let answer = Arc::clone(&world.gateway).get_object_streaming(A_KEY).await;

    world.assert_fired();
    assert!(
        root_read_after_range(&world, NONCE_A, NONCE_A),
        "the resolver never judged the empty range on bkt/a's root, so no error was raised"
    );
    assert_check_failure_reported(&world, answer, "the streamed GET");
}

/// **(I)** The PUT: `bkt/a` is a segmented generation the overwrite refuses to retire, and the
/// read that would show whether `bkt/a` still binds it fails. The refusal is then not known to
/// be `bkt/a`'s: the PUT reports the failed read, and the record is untouched. With the read
/// answered, the same PUT reports the refusal
/// ([`a_put_reports_a_refusal_to_retire_the_object_its_name_binds`]).
#[tokio::test]
async fn a_put_whose_binding_check_fails_never_reports_the_refusal_it_could_not_confirm() {
    let world = World::segmented().await;
    let before = world
        .meta
        .get(&inode_key(N))
        .await
        .expect("fixture: read N")
        .expect("fixture: N holds bkt/a");
    world.arm_on_record(false, noop(), None);
    world.hooked.fail_binding_reads_from(2);

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    assert_check_failure_reported(&world, put, "the PUT");
    assert_eq!(
        world.meta.get(&inode_key(N)).await.expect("read N"),
        Some(before),
        "the PUT must leave bkt/a's record as it was"
    );
}

/// **(I)** The PUT, moved: `bkt/a` is a segmented generation the overwrite refuses to retire.
/// After the PUT has read it, and before the PUT weighs the refusal, `bkt/a` is deleted and
/// [`N`] re-issued to a segmented `bkt/x`. The refusal was about a generation `bkt/a` no longer
/// binds: the PUT loses as the `Conflict` its pins would have made it, never with that refusal,
/// and `bkt/x` is untouched.
#[tokio::test]
async fn a_put_never_reports_a_refusal_about_a_generation_its_name_stopped_binding() {
    let world = World::segmented().await;
    world.arm_on_records(
        false,
        [
            (noop(), None),
            (delete_a_and_reissue_to_segmented_x(&world), None),
        ],
    );

    let put = world.gateway.put_object(A_KEY, C).await;

    assert!(
        world.hooked.fired() >= 2,
        "the PUT never read the name and its record a second time: the refusal was not weighed"
    );
    match put {
        Ok(()) => panic!("the PUT of bkt/a committed over the id bkt/x now holds"),
        Err(err) => assert_eq!(
            err.downcast_ref::<GatewayError>(),
            Some(&GatewayError::Conflict),
            "the refusal was about a generation bkt/a no longer binds: the PUT must lose as a \
             Conflict, not report it: {err}"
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

/// **(I)** The PUT: `bkt/a` is deleted before the PUT's read of its name and record, and that
/// read fails. The PUT reports the failed read, never a dangling entry it did not see.
#[tokio::test]
async fn a_put_whose_binding_check_fails_never_reports_a_missing_record_as_a_dangling_entry() {
    let world = World::flat().await;
    world.arm_on_record(false, unlink_a(&world), None);
    world.hooked.fail_binding_reads_from(1);

    let put = world.gateway.put_object(A_KEY, C).await;

    world.assert_fired();
    assert_check_failure_reported(&world, put, "the PUT");
}

// ---------------------------------------------------------------------------------------------
// (J) the store calls one lookup makes
// ---------------------------------------------------------------------------------------------

/// The calls one lookup of `bkt/a` sends the store, with nothing racing it.
async fn calls_of_a_lookup(world: &World, record_only: bool) -> Vec<&'static str> {
    world.arm_on_record(false, noop(), None);
    if record_only {
        metadata::resolve_named_record(&world.hooked, ROOT, A_KEY)
            .await
            .expect("the lookup succeeds")
            .expect("bkt/a is bound");
    } else {
        metadata::resolve_named_chunk_map(&world.hooked, ROOT, A_KEY)
            .await
            .expect("the lookup succeeds")
            .expect("bkt/a is bound");
    }
    world.assert_fired();
    world.hooked.calls()
}

/// **(J)** What a lookup by name costs (#1346). The name's entry is read, then the entry and
/// the record together; that second read is the confirmation for every answer taken from the
/// record alone, an empty object's included, which used to cost a commit. A segmented map is
/// read after it (its range, and the resolver's own re-read of the root), so the entry and the
/// record are read together once more. No lookup commits.
#[tokio::test]
async fn a_lookup_by_name_reads_the_name_then_the_name_and_its_record_together() {
    const TOGETHER: [&str; 2] = ["get", "get_many"];
    for (world, shape) in [
        (World::flat().await, "a flat object"),
        (World::flat_of(EMPTY).await, "an empty object"),
    ] {
        for record_only in [true, false] {
            assert_eq!(
                calls_of_a_lookup(&world, record_only).await,
                TOGETHER,
                "{shape} (record only: {record_only})"
            );
        }
    }

    let world = World::segmented().await;
    assert_eq!(
        calls_of_a_lookup(&world, true).await,
        TOGETHER,
        "a segmented object's record is its root: HEAD reads nothing past it"
    );
    assert_eq!(
        calls_of_a_lookup(&world, false).await,
        ["get", "get_many", "scan_page", "get", "get_many"],
        "a segmented map: the range, the resolver's re-read of the root, then the name and the \
         record together again"
    );
}
