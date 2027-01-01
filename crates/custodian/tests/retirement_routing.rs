//! Issue #1085 — a delete or overwrite whose removed map does not fit one batch, and every one over
//! a segmented map, installs one `retire:bytes:g:<inode>:<version>` obligation instead of its
//! inline marks, and the custodian's drain marks before anything is deleted (proposal 0016
//! decision 4 rule 1, `0016:1079-1106`; rule 2; X111, `0016:2650`).
//!
//! Driven through the production writers (`metadata::unlink`, `metadata::commit_chunk_map_
//! superseding`, `write::commit_overwrite`, multipart Complete) and **only** through
//! `reconcile_step` with the contexts the deployed loop passes (`crates/server/src/custodian.rs`:
//! a reconstruction pass carrying the reaper, every other input `None`; GC a pass of its own),
//! over a real metadata backend (`RedbMetadataStore::in_memory()`) behind a recording wrapper and
//! a placement-aware chunk-store double. The orphan-identity marker is never planted: it is made
//! valid by running the production cleanup to completion through those passes.
//!
//! * **(Gt)** With no marker, and with a marker a restore invalidated, a delete does what it did
//!   before: one inline batch of 904 operations for a 100-chunk RS(6,3) object; a segmented map is
//!   refused `SegmentedMapUnsupported`. A restore's new fence generation landing between the gate
//!   read and the commit makes the routed commit lose, and nothing is removed.
//! * **(A1–A3)** A small delete stays inline and its fragments go past the grace; its marks are
//!   legacy ones, so GC leaves its own observed mark at each key and deletes that a late-write
//!   deadline later (#1100). A delete past
//!   one batch (100-chunk RS(6,3); the 83-chunk RS(4,2) boundary), an overwrite of one (both
//!   superseding commits), and a delete and an overwrite of a segmented object a production
//!   Complete published, each install exactly one obligation and no mark; the drain marks every
//!   position before it deletes the obligation; GC reclaims nothing before the drain's marks, nor
//!   inside their grace; then every fragment goes and no `retire:` or `orphan:` record is left.
//!   A removal whose segmented object another caller deletes or overwrites between its read of
//!   the root and its read of the segments answers `Conflict` and sends nothing: the winner's
//!   obligation is the only one, and its drain reclaims the generation.
//! * **(B)** Every batch the store sees is within 500 operations and 5,000,000 bytes, counting
//!   preconditions, puts and deletes, and keys, values and expected values. The boundaries: an
//!   82-chunk RS(4,2) delete is inline at 496, an 83-chunk one routes; an unleased overwrite of a
//!   55-chunk RS(6,3) prior is inline at 497, a 56-chunk one routes; a leased overwrite of the
//!   55-chunk prior is inline at 500 with three new chunks and routes at 501 with four. A routed
//!   batch is held to the same budget: a leased overwrite of a prior that routes (flat, and
//!   segmented) is routed at exactly 500 with 494 new chunks, and with 495 — 501 — refused,
//!   naming its size, sending nothing and changing nothing.
//! * **(S)** A segmented object missing a `seg:` row (a middle one; the last one): delete and both
//!   overwrites refuse naming the missing segment and send nothing; a production Complete over it
//!   refuses the same way, publishes nothing, installs no obligation, and releases its fence to
//!   `Open@E+2`; GC still reports the hole.
//! * **(L)** A chunk whose placement is not its scheme's fragment count, in a flat object large
//!   enough to route and in a segmented object with every row present: delete and both overwrites
//!   refuse naming the placement and send nothing; Complete over it refuses as in (S).
//! * **(E)** GC under `ExpiredPendingPolicy::Reclaim`, with an object whose leases were never
//!   released and an unrelated expired fragment. With no obligation present the unrelated one is
//!   reclaimed on the first pass (E1). After a routed delete, and after a Complete supersede, no
//!   owed fragment is reclaimed before the drain's marks and grace, and the unrelated one **waits**
//!   while a `retire:bytes:` obligation is present (E2). Once the drain has finished and none is
//!   left, the next pass reclaims it (E3). Under a reaper whose profile check refuses, the
//!   obligation is held and passes far past the leases' expiry reclaim nothing owed and hold the
//!   unrelated one; once the refusal ends, E3 holds (E4). The wait is on any `retire:bytes:`
//!   obligation, not only a generation's: an aborted upload's session obligation alone holds
//!   the unrelated fragment until the drain has finished it. The hold rests on the order of a
//!   pass's reads — its reference set, then for an obligation, then its window of the `orphan:`
//!   ledger — and the wrapper parks a pass between two of them to pin it: a routed delete
//!   landing straight after the pass read "no obligation" costs no owed fragment, and neither
//!   does a drain that finishes straight after the pass read its window.
//!
//! Every bound is stated here as a literal. Refusals are read through the error's text and its
//! source chain (`ChunkMapError`), never through a type this change adds.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Notify;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self as md, decode_orphan_mark, orphan_key, seg_key, ChunkMap, ChunkMapError, ChunkRef,
    EcScheme, InodeId, InodeRecord, ObjectMeta, PendingEntry, SegmentGroup, SegmentNonce,
    SegmentRecord, Unlinked,
};
use wyrd_core::multipart::abort::abort_session;
use wyrd_core::multipart::complete::{
    complete_upload, CompleteError, CompleteRequest, FenceState, NamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::{
    self as mp, decode_fence_generation, decode_part_record, decode_part_summary,
    decode_retire_obligation, mpu_key, part_key, psum_key, retire_key, AbortOutcome, Budget,
    CompleteOutcome, CreateOutcome, Digest, FenceGeneration, PartNumber, PartSummary, RetireMode,
    RetireToken, RetiredMap, SessionRecord, SessionState, UploadId, MPUFENCE_KEY,
    WALL_CLOCK_SOURCE,
};
use wyrd_core::placement::Topology;
use wyrd_core::write::{commit_create, commit_overwrite, intent, plan_write, release, WritePlan};
use wyrd_custodian::gc::{LATE_WRITE_DEADLINE_MILLIS, W_WRITE_MILLIS};
use wyrd_custodian::orphan_identity::MARKER_KEY;
use wyrd_custodian::{
    reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone, GcContext, ReaperContext,
    ReaperPolicy, Reconciled, ReconstructionContext,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    PlacementChunkStore, Result as StoreResult, WriteBatch,
};

// ─────────────────────────────── fixtures ───────────────────────────────

/// Where every rig's clock starts.
const T0: u64 = 10_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// How long a write's `pending:` lease runs from its intent.
const LEASE: u64 = 30_000;
/// The most operations one batch may carry (`MAX_BATCH_OPS`), stated here.
const STATED_MAX_BATCH_OPS: usize = 500;
/// The most bytes one batch may carry (`MAX_BATCH_BYTES`), stated here.
const STATED_MAX_BATCH_BYTES: usize = 5_000_000;
/// Bytes per chunk the write path cuts an object into: whole shards under every scheme here.
const CHUNK_BYTES: usize = 12;
const BUCKET: &str = "photos";
const ROOT: InodeId = 0;
const BUCKET_MARKER: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;
const COMMITTED_AT: u64 = 1_500;
/// Bytes per chunk of a planted part.
const PART_CHUNK_LEN: u64 = 64;
/// Two data fragments and one parity: three positions a chunk.
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
/// Four data fragments and two parity: six positions a chunk.
const RS42: EcScheme = EcScheme::ReedSolomon { k: 4, m: 2 };
/// Six data fragments and three parity: nine positions a chunk.
const RS63: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };

fn object(name: &str) -> String {
    format!("{BUCKET}/{name}")
}

fn upload(n: u64) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).unwrap()
}

fn name(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}

fn digest_of(n: u32) -> Digest {
    let mut bytes = [0x5d; 32];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    Digest::from_bytes(bytes)
}

/// `count` RS(2,1) chunks from id `first`, each on servers `0, 1, 2`.
fn part_chunks(first: ChunkId, count: u64) -> Vec<ChunkRef> {
    (0..count)
        .map(|i| ChunkRef {
            id: first + ChunkId::from(i),
            scheme: RS21,
            len: PART_CHUNK_LEN,
            placement: vec![0, 1, 2],
        })
        .collect()
}

/// Every fragment position `chunks` names, in order.
fn positions(chunks: &[ChunkRef]) -> Vec<(DServerId, FragmentId)> {
    chunks
        .iter()
        .flat_map(|c| {
            c.fragments()
                .map(|(index, dserver)| (dserver, FragmentId { chunk: c.id, index }))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The puts planting part `n` of `id` over `chunks`: its `part:` record and `psum:` summary, in the
/// codecs' own spelling.
fn plant_part(id: &UploadId, n: u32, chunks: &[ChunkRef]) -> Vec<(Vec<u8>, Bytes)> {
    let digest = digest_of(n);
    let len: u64 = chunks.iter().map(|c| c.len).sum();
    let record = format!(
        "{{\"chunks\":{},\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{COMMITTED_AT},\"session_epoch\":0}}",
        String::from_utf8(md::encode(&chunks).to_vec()).unwrap()
    );
    let decoded = decode_part_record(record.as_bytes()).expect("a canonical part");
    assert_eq!(md::encode(&decoded), record.as_bytes());
    let summary = PartSummary {
        chunks: chunks.len() as u32,
        len,
        digest,
        committed_at_millis: COMMITTED_AT,
    };
    let psum = md::encode(&summary);
    assert_eq!(decode_part_summary(&psum).unwrap(), summary);
    vec![
        (part_key(id, part(n)), Bytes::from(record)),
        (psum_key(id, part(n)), psum),
    ]
}

/// The key of the `{generation}` obligation retiring `inode` at `version`.
fn generation_key(inode: InodeId, version: u64) -> Vec<u8> {
    retire_key(
        RetireMode::Bytes,
        &RetireToken::Generation { inode, version },
    )
}

// ─────────────────────────── batches, as the budget counts them ───────────────────────────

/// Operations of a batch: every precondition, put and delete.
fn ops(batch: &WriteBatch) -> usize {
    batch.preconditions.len() + batch.puts.len() + batch.deletes.len()
}

/// Bytes of a batch: every key, value and expected value.
fn bytes(batch: &WriteBatch) -> usize {
    let preconditions: usize = batch
        .preconditions
        .iter()
        .map(|p| p.key.len() + p.expected.as_ref().map_or(0, Bytes::len))
        .sum();
    let puts: usize = batch.puts.iter().map(|(k, v)| k.len() + v.len()).sum();
    let deletes: usize = batch.deletes.iter().map(Vec::len).sum();
    preconditions + puts + deletes
}

/// The `retire:bytes:g:` keys a batch puts.
fn routed_keys(batch: &WriteBatch) -> Vec<Vec<u8>> {
    batch
        .puts
        .iter()
        .filter(|(k, _)| k.starts_with(b"retire:bytes:g:"))
        .map(|(k, _)| k.clone())
        .collect()
}

/// The `orphan:` marks a batch puts.
fn mark_puts(batch: &WriteBatch) -> usize {
    batch
        .puts
        .iter()
        .filter(|(k, _)| k.starts_with(b"orphan:"))
        .count()
}

/// Every batch of `sent` is within both budgets.
fn assert_within_budget(sent: &[WriteBatch]) {
    for (i, batch) in sent.iter().enumerate() {
        assert!(
            ops(batch) <= STATED_MAX_BATCH_OPS,
            "batch {i} carries {} operations: {} preconditions {:?}.., {} puts {:?}.., {} deletes {:?}..",
            ops(batch),
            batch.preconditions.len(),
            batch.preconditions.iter().take(3).map(|p| name(&p.key)).collect::<Vec<_>>(),
            batch.puts.len(),
            batch.puts.iter().take(3).map(|(k, _)| name(k)).collect::<Vec<_>>(),
            batch.deletes.len(),
            batch.deletes.iter().take(3).map(|k| name(k)).collect::<Vec<_>>(),
        );
        assert!(
            bytes(batch) <= STATED_MAX_BATCH_BYTES,
            "batch {i} carries {} bytes",
            bytes(batch)
        );
    }
}

/// Every position of `positions` was marked by a batch no later than the one deleting `record`:
/// before it, or in the same atomic commit — no state in which `record` is gone and a position
/// it named is unmarked.
fn assert_marked_no_later_than_deleted(
    sent: &[WriteBatch],
    positions: &[(DServerId, FragmentId)],
    record: &[u8],
) {
    let deleted = sent
        .iter()
        .position(|b| b.deletes.iter().any(|k| k == record))
        .unwrap_or_else(|| panic!("{} deleted", name(record)));
    for &(dserver, frag) in positions {
        let key = orphan_key(dserver, frag);
        let marked = sent
            .iter()
            .position(|b| b.puts.iter().any(|(k, _)| *k == key))
            .unwrap_or_else(|| panic!("{} marked", name(&key)));
        assert!(
            marked <= deleted,
            "{} marked in batch {marked}, {} deleted in batch {deleted}",
            name(&key),
            name(record)
        );
    }
}

/// The batches of `sent` preconditioned on the obligation at `key`: the drain's steps on it.
fn steps_on(sent: &[WriteBatch], key: &[u8]) -> Vec<WriteBatch> {
    sent.iter()
        .filter(|batch| batch.preconditions.iter().any(|p| p.key == key))
        .cloned()
        .collect()
}

// ─────────────────────────── refusals, as an operator reads them ───────────────────────────

/// Every error in `err`'s source chain, outermost first.
fn chain<'e>(
    err: &'e (dyn std::error::Error + 'static),
) -> Vec<&'e (dyn std::error::Error + 'static)> {
    let mut chain = vec![err];
    while let Some(next) = chain.last().unwrap().source() {
        chain.push(next);
    }
    chain
}

/// The first `ChunkMapError` in `err`'s source chain.
fn chunk_map_error<'e>(err: &'e (dyn std::error::Error + 'static)) -> Option<&'e ChunkMapError> {
    chain(err)
        .into_iter()
        .find_map(|e| e.downcast_ref::<ChunkMapError>())
}

/// The refusal names segment `index` of the map as absent, through its source chain.
fn assert_refused_absent(err: &(dyn std::error::Error + 'static), index: u32) {
    match chunk_map_error(err) {
        Some(ChunkMapError::SegmentAbsent { index: missing, .. }) => assert_eq!(*missing, index),
        other => panic!("expected the absent segment {index} in the chain, got {other:?}: {err}"),
    }
}

/// The refusal's text names the chunk's placement length against its fragment count.
fn assert_refused_placement(err: &(dyn std::error::Error + 'static), actual: usize, expected: u16) {
    let text = err.to_string();
    let named = format!("placement of {actual} entries where its scheme has {expected} fragments");
    assert!(text.contains(&named), "{text}");
    assert!(
        !matches!(
            chunk_map_error(err),
            Some(ChunkMapError::SegmentedMapUnsupported { .. })
        ),
        "{text}"
    );
}

fn boxed(err: &BoxError) -> &(dyn std::error::Error + 'static) {
    &**err
}

// ─────────────────────────── the recording store ───────────────────────────

/// A read a test parks its reader straight after ([`Rig::parked_after`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ParkedRead {
    /// A GC pass's read for a `retire:bytes:` obligation: one page of at most one row from the
    /// head.
    Obligation,
    /// A page of a GC pass's window of the `orphan:` ledger.
    LedgerWindow,
    /// A page of a generation's `seg:` range: a removal's read of the segments its root names.
    Segments,
}

impl ParkedRead {
    /// Which of the three a `scan_page` call with these arguments is, if any.
    fn of(prefix: &[u8], after: Option<&[u8]>, limit: usize) -> Option<Self> {
        match (prefix, after, limit) {
            (b"retire:bytes:", None, 1) => Some(Self::Obligation),
            (b"orphan:", _, _) => Some(Self::LedgerWindow),
            (prefix, _, _) if prefix.starts_with(b"seg:") => Some(Self::Segments),
            _ => None,
        }
    }
}

/// `RedbMetadataStore` behind a wrapper that records every batch sent, in order, and forces two
/// interleavings when armed:
///
/// - `restore_before_routed` commits a restore's next fence generation (its first write,
///   `crate::restore`'s `open_generation`) straight before the first batch that installs a
///   `{generation}` obligation: after the writer's gate read, before its commit;
/// - `park_after` parks the reader the moment the named read returns its page, before the reader
///   sees it, until the test has run what it wants to land there: a GC pass between two of its
///   reads, or a removal between its read of a root and its read of that root's segments.
struct Store {
    inner: RedbMetadataStore,
    sent: Mutex<Vec<WriteBatch>>,
    restore_before_routed: AtomicBool,
    park_after: Mutex<Option<ParkedRead>>,
    parked: Notify,
    resumed: Notify,
}

impl Store {
    fn new() -> Self {
        Self {
            inner: RedbMetadataStore::in_memory().unwrap(),
            sent: Mutex::new(Vec::new()),
            restore_before_routed: AtomicBool::new(false),
            park_after: Mutex::new(None),
            parked: Notify::new(),
            resumed: Notify::new(),
        }
    }

    /// Park the caller if `read` is the one armed — once: the read disarms it — and wait there
    /// until the test resumes it.
    async fn park_if_armed(&self, read: ParkedRead) {
        let armed = {
            let mut park_after = self.park_after.lock().unwrap();
            let armed = *park_after == Some(read);
            if armed {
                *park_after = None;
            }
            armed
        };
        if armed {
            self.parked.notify_one();
            self.resumed.notified().await;
        }
    }

    /// Fixture writes, straight to the inner store.
    async fn plant(&self, puts: Vec<(Vec<u8>, Bytes)>) {
        for chunk in puts.chunks(400) {
            let mut batch = WriteBatch::new();
            batch.puts.extend(chunk.iter().cloned());
            assert_eq!(
                self.inner.commit(batch).await.unwrap(),
                CommitOutcome::Committed
            );
        }
    }

    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.unwrap()
    }

    async fn under(&self, prefix: &[u8]) -> BTreeMap<Vec<u8>, Bytes> {
        let mut records = BTreeMap::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (page, next) = self
                .inner
                .scan_page(prefix, after.as_deref(), 10_000)
                .await
                .unwrap();
            records.extend(page);
            match next {
                None => return records,
                Some(next) => after = Some(next),
            }
        }
    }

    /// Every batch sent since the last call.
    fn take_sent(&self) -> Vec<WriteBatch> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }
}

/// Commit the restore-fence generation after the one `store` holds, as a post-restore pass's
/// first write does: it invalidates every marker certified under the one before.
async fn open_fence_generation(store: &RedbMetadataStore) {
    let current = store.get(MPUFENCE_KEY).await.unwrap();
    let prior = current
        .as_deref()
        .map(|value| decode_fence_generation(value).expect("a fence record"));
    let next = FenceGeneration::next(prior.as_ref()).expect("a next generation");
    let batch = match current {
        Some(current) => WriteBatch::new().require(MPUFENCE_KEY.to_vec(), current),
        None => WriteBatch::new().require_absent(MPUFENCE_KEY.to_vec()),
    }
    .put(MPUFENCE_KEY.to_vec(), md::encode(&next));
    assert_eq!(store.commit(batch).await.unwrap(), CommitOutcome::Committed);
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<wyrd_traits::ScanPage> {
        let page = self.inner.scan_page(prefix, after, limit).await;
        if let Some(read) = ParkedRead::of(prefix, after, limit) {
            self.park_if_armed(read).await;
        }
        page
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        if !routed_keys(&batch).is_empty()
            && self.restore_before_routed.swap(false, Ordering::SeqCst)
        {
            open_fence_generation(&self.inner).await;
        }
        self.sent.lock().unwrap().push(batch.clone());
        self.inner.commit(batch).await
    }
}

// ─────────────────────────────── the D servers ───────────────────────────────

/// In-process D servers addressed by id: the write path puts each fragment at the server its
/// placement names, and each server's own view ([`Server`]) is what GC and reconstruction list and
/// delete through.
#[derive(Clone, Default)]
struct Fleet(Arc<Mutex<BTreeMap<DServerId, HashMap<FragmentId, Bytes>>>>);

impl Fleet {
    fn serving(ids: impl IntoIterator<Item = DServerId>) -> Self {
        let servers = ids.into_iter().map(|id| (id, HashMap::new())).collect();
        Self(Arc::new(Mutex::new(servers)))
    }

    fn put(&self, dserver: DServerId, frag: FragmentId, bytes: Bytes) {
        let mut servers = self.0.lock().unwrap();
        servers
            .get_mut(&dserver)
            .expect("a server")
            .insert(frag, bytes);
    }

    fn holds(&self, dserver: DServerId, frag: FragmentId) -> bool {
        let servers = self.0.lock().unwrap();
        servers
            .get(&dserver)
            .is_some_and(|held| held.contains_key(&frag))
    }

    /// Put a fragment at every position of `chunks`.
    fn store_all(&self, chunks: &[ChunkRef]) {
        for (dserver, frag) in positions(chunks) {
            self.put(dserver, frag, Bytes::from(format!("{frag:?}")));
        }
    }

    fn ids(&self) -> Vec<DServerId> {
        self.0.lock().unwrap().keys().copied().collect()
    }
}

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> StoreResult<()> {
        Err("Fleet: a write must address a D server".into())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        let servers = self.0.lock().unwrap();
        Ok(servers.values().find_map(|held| held.get(&id).cloned()))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let servers = self.0.lock().unwrap();
        Ok(servers
            .values()
            .flat_map(|held| held.keys().copied())
            .collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        for held in self.0.lock().unwrap().values_mut() {
            held.remove(&id);
        }
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

#[async_trait]
impl PlacementChunkStore for Fleet {
    async fn get_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
    ) -> StoreResult<Option<Bytes>> {
        let servers = self.0.lock().unwrap();
        Ok(servers
            .get(&dserver)
            .and_then(|held| held.get(&id).cloned()))
    }

    async fn put_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
        fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> StoreResult<()> {
        self.put(dserver, id, fragment);
        Ok(())
    }
}

/// One D server of a [`Fleet`], as a pass's fleet lists it.
struct Server {
    id: DServerId,
    fleet: Fleet,
}

#[async_trait]
impl ChunkStore for Server {
    async fn put_fragment(&self, id: FragmentId, bytes: Bytes, _: Option<u64>) -> StoreResult<()> {
        self.fleet.put(self.id, id, bytes);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        let servers = self.fleet.0.lock().unwrap();
        Ok(servers
            .get(&self.id)
            .and_then(|held| held.get(&id).cloned()))
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        let servers = self.fleet.0.lock().unwrap();
        let held = servers.get(&self.id);
        Ok(held
            .map(|h| h.keys().copied().collect())
            .unwrap_or_default())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        let mut servers = self.fleet.0.lock().unwrap();
        if let Some(held) = servers.get_mut(&self.id) {
            held.remove(&id);
        }
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the rig ───────────────────────────────

/// Create's runtime: one fixed identity, no jitter, no wait.
struct Fixed(Option<(UploadId, SegmentNonce)>);

impl CreateRuntime for Fixed {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        self.0.take().expect("one identity per create")
    }

    fn jitter(&mut self) -> u64 {
        0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// The profile every Create here installs; the rig's reaper is sized for it unless a leg says
/// otherwise.
fn profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    md::decode(json.as_bytes()).expect("a legal profile")
}

/// A segmented object a production Complete published.
struct Segmented {
    inode: InodeId,
    chunks: Vec<ChunkRef>,
    group: SegmentGroup,
    /// Its `seg:` keys, by index.
    rows: Vec<Vec<u8>>,
}

/// One store, one fleet, one clock — the deployed loop's one time source — and the profile the
/// reaper is sized for.
struct Rig {
    store: Store,
    fleet: Fleet,
    clock: ManualClock,
    reaper_profile: Mutex<Budget>,
}

impl Rig {
    /// A rig over D servers `0..servers`, the bucket in place, no marker.
    async fn new(servers: u64) -> Self {
        let rig = Self {
            store: Store::new(),
            fleet: Fleet::serving(0..servers),
            clock: ManualClock::new(T0),
            reaper_profile: Mutex::new(profile()),
        };
        let bucket = vec![(md::bucket_key(BUCKET), Bytes::from_static(BUCKET_MARKER))];
        rig.store.plant(bucket).await;
        rig
    }

    fn now(&self) -> u64 {
        self.clock.now_millis()
    }

    fn servers(&self) -> Vec<Server> {
        self.fleet
            .ids()
            .into_iter()
            .map(|id| Server {
                id,
                fleet: self.fleet.clone(),
            })
            .collect()
    }

    /// One fenced reconstruction pass as the deployed loop runs it — with the reaper, its
    /// tombstone input from the reaper's policy, `now_millis` and every clock the one clock.
    async fn pass(&self) -> Reconciled {
        let (zone, custodian) = elect().await;
        let servers = self.servers();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let topology = Topology::default();
        let mut policy = ReaperPolicy::default();
        policy.profile = *self.reaper_profile.lock().unwrap();
        let ctx = ReconstructionContext {
            meta: &self.store,
            fleet: &fleet,
            topology: &topology,
            unreachable: &[],
            clock: &self.clock,
            staged_write_window_millis: W_WRITE_MILLIS,
            operator_fleet_size: fleet.len(),
            tombstone: policy.tombstone(),
        };
        let reaper = ReaperContext {
            meta: &self.store,
            clock: &self.clock,
            clock_source: WALL_CLOCK_SOURCE,
            policy: &policy,
        };
        let now = self.now();
        reconcile_step(
            &zone,
            &custodian,
            None,
            None,
            Some(&ctx),
            None,
            Some(&reaper),
            now,
        )
        .await
        .expect("the pass never fails")
    }

    /// One fenced GC pass over the whole fleet at the clock's reading.
    async fn gc(&self, expired_pending: ExpiredPendingPolicy) -> Reconciled {
        let (zone, custodian) = elect().await;
        let servers = self.servers();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta: &self.store,
            fleet: &fleet,
            grace_window_millis: GRACE,
            expired_pending,
            observation_clock: None,
            profile: profile(),
        };
        let now = self.now();
        reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
            .await
            .expect("the GC pass never fails")
    }

    /// `op` with `between` landed inside it: `op` is parked the moment its `read` returns,
    /// `between` runs to its end — after that read, before `op`'s next step — and `op` then runs
    /// on to its answer. An `op` that ends without making that read fails the test.
    async fn parked_after<T: std::fmt::Debug>(
        &self,
        read: ParkedRead,
        op: impl Future<Output = T>,
        between: impl Future<Output = ()>,
    ) -> T {
        *self.store.park_after.lock().unwrap() = Some(read);
        tokio::pin!(op);
        tokio::select! {
            biased;
            answer = &mut op => panic!("ended {answer:?} without its {read:?} read"),
            () = self.store.parked.notified() => {}
        }
        between.await;
        self.store.resumed.notify_one();
        op.await
    }

    /// One fenced GC pass under `Reclaim` with `between` landed inside it, straight after its
    /// `read` ([`Self::parked_after`]).
    async fn gc_parked_after(
        &self,
        read: ParkedRead,
        between: impl Future<Output = ()>,
    ) -> Reconciled {
        self.parked_after(read, self.gc(ExpiredPendingPolicy::Reclaim), between)
            .await
    }

    /// Passes until the production orphan-identity cleanup has written its marker; the marker
    /// names the fence generation the store holds.
    async fn certify(&self) {
        for _ in 0..4 {
            self.pass().await;
            if let Some(marker) = self.store.value(MARKER_KEY).await {
                let text = String::from_utf8(marker.to_vec()).unwrap();
                let fence = match self.store.value(MPUFENCE_KEY).await {
                    None => "none".to_owned(),
                    Some(value) => decode_fence_generation(&value)
                        .unwrap()
                        .generation()
                        .to_string(),
                };
                assert!(text.starts_with(&format!("fence={fence} ")), "{text}");
                return;
            }
        }
        panic!("the cleanup certifies within four passes");
    }

    /// Passes until the obligation at `key` is gone, at most `max` of them.
    async fn drain_until_gone(&self, key: &[u8], max: usize) {
        let mut passes = 0;
        while self.store.value(key).await.is_some() {
            assert!(passes < max, "{} drains within {max} passes", name(key));
            self.pass().await;
            passes += 1;
        }
    }

    /// GC passes until one reclaims nothing more.
    async fn reclaim(&self, policy: ExpiredPendingPolicy) {
        for _ in 0..6 {
            if self.gc(policy).await != Reconciled::Changed {
                return;
            }
        }
    }

    /// A plan of `count` chunks of `scheme`, ids from `first`, stamped at the clock's reading, its
    /// fragments on the fleet and — when `leased` — a live `pending:` lease on each, as the write
    /// path's intent and data phases leave them.
    async fn plan(&self, first: ChunkId, count: u64, scheme: EcScheme, leased: bool) -> WritePlan {
        let data: Vec<u8> = (0..count as usize * CHUNK_BYTES)
            .map(|i| (i % 251) as u8)
            .collect();
        let mut next = first;
        let mut plan = plan_write(&data, CHUNK_BYTES, scheme, || {
            let id = next;
            next += 1;
            id
        })
        .unwrap();
        assert_eq!(plan.chunks.len() as u64, count);
        // Stamped, as both gateway PUT paths stamp a publication (#768).
        plan.object_meta.modified = Some(self.now());
        if leased {
            intent(&self.store.inner, &plan, self.now() + LEASE)
                .await
                .unwrap();
        }
        wyrd_core::write::write_fragments(&self.fleet, &plan)
            .await
            .unwrap();
        plan
    }

    /// A flat object `name` under `inode`, written by the production write path: `count` chunks of
    /// `scheme` from id `first`. Its leases are released when `released`, else left to expire.
    async fn write_object(
        &self,
        name: &str,
        inode: InodeId,
        first: ChunkId,
        count: u64,
        scheme: EcScheme,
        released: bool,
    ) -> Vec<ChunkRef> {
        let plan = self.plan(first, count, scheme, true).await;
        let landed = commit_create(
            &self.store.inner,
            None,
            ROOT,
            name,
            inode,
            &plan,
            self.now(),
        )
        .await
        .unwrap();
        assert_eq!(landed, CommitOutcome::Committed, "{name}");
        if released {
            release(&self.store.inner, &plan).await.unwrap();
        }
        plan.chunk_refs()
    }

    async fn inode(&self, id: InodeId) -> InodeRecord {
        md::decode(
            &self
                .store
                .value(&md::inode_key(id))
                .await
                .expect("an inode"),
        )
        .unwrap()
    }

    /// The production unlink of `name`, through the recording store.
    async fn unlink(&self, name: &str) -> Result<Option<Unlinked>, BoxError> {
        md::unlink(&self.store, None, ROOT, name, self.now()).await
    }

    /// The production unleased supersede of `inode`'s `prior` with `chunks`.
    async fn overwrite_unleased(
        &self,
        inode: InodeId,
        prior: &InodeRecord,
        chunks: Vec<ChunkRef>,
    ) -> Result<CommitOutcome, BoxError> {
        let size = chunks.iter().map(|c| c.len).sum();
        let meta = ObjectMeta {
            modified: Some(self.now()),
            ..ObjectMeta::default()
        };
        md::commit_chunk_map_superseding(&self.store, inode, prior, chunks, size, self.now(), &meta)
            .await
    }

    /// The production leased overwrite (`write::commit_overwrite`) of `inode`'s `prior` with
    /// `plan`.
    async fn overwrite_leased(
        &self,
        inode: InodeId,
        prior: &InodeRecord,
        plan: &WritePlan,
    ) -> Result<CommitOutcome, BoxError> {
        commit_overwrite(&self.store, None, inode, prior, plan, self.now()).await
    }

    /// A session made by Create, numbered `n`, targeting `object`.
    async fn session(&self, n: u64, object: &str) -> UploadId {
        let request = CreateRequest {
            bucket: BUCKET,
            parent: ROOT,
            object,
            content_type: None,
            created_at_millis: 1_000,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let nonce = SegmentNonce::new(format!("{:032x}", 0x5e60_0000 + n)).unwrap();
        let created = create_session(
            &self.store.inner,
            &profile(),
            &request,
            &mut Fixed(Some((upload(n), nonce))),
        )
        .await
        .unwrap();
        let CreateOutcome::Created { upload_id } = created else {
            panic!("expected Created, got {created:?}");
        };
        upload_id
    }

    /// Plant `parts` of `id` (each a part number and its chunks), their fragments on the fleet.
    async fn plant_parts(&self, id: &UploadId, parts: &[(u32, Vec<ChunkRef>)]) {
        let mut puts = Vec::new();
        for (n, chunks) in parts {
            puts.extend(plant_part(id, *n, chunks));
            self.fleet.store_all(chunks);
        }
        self.store.plant(puts).await;
    }

    /// A production Complete of `id` at `object` naming `named`, through the recording store,
    /// publishing under `inode` when the name is free.
    async fn complete(
        &self,
        id: &UploadId,
        object: &str,
        named: &[u32],
        inode: InodeId,
    ) -> Result<CompleteOutcome, CompleteError> {
        let list = NamedParts::new(named.iter().map(|&n| (part(n), digest_of(n))).collect());
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: ROOT,
            object,
            parts: &list.unwrap(),
            fenced_at_millis: 2_000,
            clock_source: WALL_CLOCK_SOURCE,
        };
        let publish = PublishRequest { fresh_inode: inode };
        complete_upload(&self.store, id, &request, &publish, || 3_000).await
    }

    /// A segmented object `name` under `inode`: session `n`, `parts` parts of 100 RS(2,1) chunks
    /// each (ids from `first`), published by a production Complete.
    async fn segmented(
        &self,
        n: u64,
        name: &str,
        inode: InodeId,
        first: ChunkId,
        parts: u32,
    ) -> Segmented {
        let id = self.session(n, name).await;
        let planted: Vec<(u32, Vec<ChunkRef>)> = (1..=parts)
            .map(|p| (p, part_chunks(first + ChunkId::from(p) * 1_000, 100)))
            .collect();
        self.plant_parts(&id, &planted).await;
        let named: Vec<u32> = (1..=parts).collect();
        let outcome = self.complete(&id, name, &named, inode).await;
        assert!(
            matches!(outcome, Ok(CompleteOutcome::Published(_))),
            "{outcome:?}"
        );
        let root = self.inode(inode).await;
        let ChunkMap::Segmented(map) = &root.chunk_map else {
            panic!("a segmented root");
        };
        let group = map.group().clone();
        let stored = self.store.under(&md::seg_range_prefix(&group)).await;
        let rows: Vec<Vec<u8>> = (0..stored.len() as u32)
            .map(|index| seg_key(&group, index).unwrap())
            .collect();
        assert!(rows.iter().all(|row| stored.contains_key(row)));
        Segmented {
            inode,
            chunks: planted.into_iter().flat_map(|(_, c)| c).collect(),
            group,
            rows,
        }
    }

    /// A chunk with id `chunk` nothing references and no mark names, its RS(2,1) fragments on
    /// servers 0–2, whose `pending:` lease (a write that never committed) expires `LEASE` from
    /// now.
    async fn unrelated(&self, chunk: ChunkId) -> Vec<(DServerId, FragmentId)> {
        let entry = PendingEntry {
            lease_expiry_millis: self.now() + LEASE,
            owner: None,
            staged: None,
        };
        let landed = md::put_pending(&self.store.inner, chunk, &entry)
            .await
            .unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
        let fragments = part_chunks(chunk, 1);
        self.fleet.store_all(&fragments);
        positions(&fragments)
    }

    /// Every mark at `positions` names `event`, stamped `at`.
    async fn assert_marked(&self, positions: &[(DServerId, FragmentId)], event: &str, at: u64) {
        for &(dserver, frag) in positions {
            let stored = self
                .store
                .value(&orphan_key(dserver, frag))
                .await
                .unwrap_or_else(|| panic!("{frag:?} on {dserver} is unmarked"));
            let mark = decode_orphan_mark(&stored).expect("a mark");
            assert_eq!(mark.event(), Some(event), "{frag:?} on {dserver}");
            assert_eq!(mark.orphaned_at_millis(), at, "{frag:?} on {dserver}");
        }
    }

    fn assert_gone(&self, positions: &[(DServerId, FragmentId)]) {
        for &(dserver, frag) in positions {
            assert!(
                !self.fleet.holds(dserver, frag),
                "{frag:?} on {dserver} survived"
            );
        }
    }

    fn assert_kept(&self, positions: &[(DServerId, FragmentId)]) {
        for &(dserver, frag) in positions {
            assert!(
                self.fleet.holds(dserver, frag),
                "{frag:?} on {dserver} was reclaimed"
            );
        }
    }

    /// No `retire:bytes:` obligation and no `orphan:` mark is left.
    async fn assert_ledgers_empty(&self) {
        let owed = self.store.under(b"retire:bytes:").await;
        assert!(
            owed.is_empty(),
            "{:?}",
            owed.keys().map(|k| name(k)).collect::<Vec<_>>()
        );
        let marks = self.store.under(b"orphan:").await;
        assert!(marks.is_empty(), "{} marks left", marks.len());
    }
}

async fn elect() -> (FencedZone, Custodian) {
    let coord = MemCoordination::new();
    let custodian = Custodian::elect(&coord, "zone-retirement-routing")
        .await
        .expect("leader election over the in-memory coordination seam");
    let mut zone = FencedZone::new();
    zone.install(custodian.leadership());
    (zone, custodian)
}

/// The one batch `sent` holds — the operation under test sent exactly one.
fn only(sent: &[WriteBatch]) -> &WriteBatch {
    assert_eq!(sent.len(), 1, "one batch");
    &sent[0]
}

/// A `seg:` record's key and the fragment positions it names.
type Row = (Vec<u8>, Vec<(DServerId, FragmentId)>);

/// After the routed removal that installed the obligation at `key` for `owed`: GC-only passes (its
/// late-write deadline and grace both past) reclaim nothing; the drain marks every owed position,
/// stamped at the drain, no later than it deletes the obligation, and each of `rows` (a `seg:`
/// record and the positions it names) no later than it deletes that record; every drain step is
/// within both budgets; GC inside that grace reclaims nothing; past it every owed position is
/// gone, `kept` stays, and no ledger record is left.
async fn drain_and_reclaim(
    rig: &Rig,
    key: &[u8],
    owed: &[(DServerId, FragmentId)],
    rows: &[Row],
    kept: &[(DServerId, FragmentId)],
) {
    rig.clock.advance(GRACE + 1);
    for _ in 0..2 {
        rig.gc(ExpiredPendingPolicy::Defer).await;
    }
    rig.assert_kept(owed);
    assert!(rig.store.value(key).await.is_some(), "GC drains nothing");

    let (_, token, _) =
        decode_retire_obligation(key, &rig.store.value(key).await.unwrap()).unwrap();
    let drained_at = rig.now();
    rig.drain_until_gone(key, 12).await;
    let sent = rig.store.take_sent();
    assert_marked_no_later_than_deleted(&sent, owed, key);
    for (row, named) in rows {
        assert_marked_no_later_than_deleted(&sent, named, row);
    }
    let steps = steps_on(&sent, key);
    assert!(steps.len() > 1, "{} steps", steps.len());
    assert_within_budget(&steps);
    rig.assert_marked(owed, &token.to_string(), drained_at)
        .await;

    rig.gc(ExpiredPendingPolicy::Defer).await;
    rig.clock.advance(GRACE / 2);
    rig.gc(ExpiredPendingPolicy::Defer).await;
    rig.assert_kept(owed);

    rig.clock.advance(GRACE / 2 + 1);
    for _ in 0..2 {
        rig.pass().await;
    }
    rig.reclaim(ExpiredPendingPolicy::Defer).await;
    rig.assert_gone(owed);
    rig.assert_kept(kept);
    rig.assert_ledgers_empty().await;
}

// ─────────────────────────────── (Gt) ───────────────────────────────

/// **(Gt)** No marker: a 100-chunk RS(6,3) delete sends what it always sent — one batch of 904
/// operations, a mark for each of its 900 positions — and a segmented object's delete and
/// unleased overwrite are refused `SegmentedMapUnsupported`, sending nothing.
#[tokio::test]
async fn gt_with_no_marker_a_delete_is_inline_and_a_segmented_map_is_refused() {
    let rig = Rig::new(9).await;
    let name = object("gt-flat");
    let chunks = rig.write_object(&name, 11, 11_000, 100, RS63, true).await;
    let seg = rig.segmented(1, &object("gt-seg"), 12, 12_000, 2).await;
    rig.store.take_sent();

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    let batch = only(&sent);
    assert_eq!(ops(batch), 904);
    assert_eq!(mark_puts(batch), positions(&chunks).len());
    assert!(routed_keys(batch).is_empty());

    let refused = rig.unlink(&object("gt-seg")).await.expect_err("refused");
    assert!(
        matches!(
            chunk_map_error(boxed(&refused)),
            Some(ChunkMapError::SegmentedMapUnsupported {
                operation: "unlink"
            })
        ),
        "{refused}"
    );
    let prior = rig.inode(seg.inode).await;
    let refused = rig
        .overwrite_unleased(seg.inode, &prior, part_chunks(12_900, 1))
        .await
        .expect_err("refused");
    assert!(
        matches!(
            chunk_map_error(boxed(&refused)),
            Some(ChunkMapError::SegmentedMapUnsupported { .. })
        ),
        "{refused}"
    );
    assert!(rig.store.take_sent().is_empty());
    assert!(rig.store.under(b"retire:bytes:g:").await.is_empty());
}

/// **(Gt)** A marker the cleanup certified, then a restore's new fence generation: the marker no
/// longer names the current generation, so the delete is inline as with no marker.
#[tokio::test]
async fn gt_a_marker_a_restore_invalidated_routes_nothing() {
    let rig = Rig::new(9).await;
    let name = object("gt-stale");
    let chunks = rig.write_object(&name, 13, 13_000, 100, RS63, true).await;
    rig.certify().await;
    open_fence_generation(&rig.store.inner).await;
    rig.store.take_sent();

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    let batch = only(&sent);
    assert_eq!(ops(batch), 904);
    assert_eq!(mark_puts(batch), positions(&chunks).len());
    assert!(routed_keys(batch).is_empty());
}

/// **(Gt)** A restore's new fence generation lands after the writer read the marker valid and
/// before its routed commit: the commit answers `Conflict` and removes nothing — the dirent, the
/// inode and every fragment stay, and no obligation and no mark is written. The same for an
/// overwrite. Retried, the marker is invalid and the delete is inline.
#[tokio::test]
async fn gt_a_restore_between_the_gate_read_and_the_commit_makes_the_routed_commit_lose() {
    let rig = Rig::new(9).await;
    let name = object("gt-race");
    let chunks = rig.write_object(&name, 14, 14_000, 100, RS63, true).await;
    let other = object("gt-race-overwrite");
    rig.write_object(&other, 15, 15_000, 100, RS63, true).await;
    let plan = rig.plan(15_500, 1, RS63, true).await;
    rig.certify().await;
    let dirent = md::dirent_key(ROOT, &name);
    let before = (
        rig.store.value(&dirent).await,
        rig.store.value(&md::inode_key(14)).await,
    );
    rig.store.take_sent();

    rig.store
        .restore_before_routed
        .store(true, Ordering::SeqCst);
    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Conflict);
    let sent = rig.store.take_sent();
    assert_eq!(routed_keys(only(&sent)), vec![generation_key(14, 1)]);
    assert_eq!(
        (
            rig.store.value(&dirent).await,
            rig.store.value(&md::inode_key(14)).await
        ),
        before
    );
    assert!(rig.store.under(b"retire:").await.is_empty());
    assert!(rig.store.under(b"orphan:").await.is_empty());
    rig.assert_kept(&positions(&chunks));

    // The overwrite, under a marker certified afresh over the new generation.
    rig.certify_again().await;
    let prior = rig.inode(15).await;
    rig.store.take_sent();
    rig.store
        .restore_before_routed
        .store(true, Ordering::SeqCst);
    let outcome = rig.overwrite_leased(15, &prior, &plan).await.unwrap();
    assert_eq!(outcome, CommitOutcome::Conflict);
    assert_eq!(rig.inode(15).await, prior);
    assert!(rig.store.under(b"retire:").await.is_empty());
    assert!(rig.store.under(b"orphan:").await.is_empty());

    rig.store.take_sent();
    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    assert_eq!(mark_puts(only(&sent)), positions(&chunks).len());
}

impl Rig {
    /// The cleanup certifies again after a restore invalidated its marker: passes until the stored
    /// marker names the current fence generation.
    async fn certify_again(&self) {
        let current = decode_fence_generation(&self.store.value(MPUFENCE_KEY).await.unwrap())
            .unwrap()
            .generation();
        for _ in 0..6 {
            self.pass().await;
            let text = self
                .store
                .value(MARKER_KEY)
                .await
                .map(|m| String::from_utf8(m.to_vec()).unwrap());
            if text.is_some_and(|t| t.starts_with(&format!("fence={current} "))) {
                return;
            }
        }
        panic!("the cleanup certifies the new generation within six passes");
    }
}

// ─────────────────────────────── (A) ───────────────────────────────

/// **(A1)** A 30-chunk RS(6,3) delete fits one batch (274 operations): its 270 marks are inline,
/// and past the grace every fragment is gone. The inline marks are legacy ones, whose stamp the
/// delete read before its commit applied, so the pass that reclaims the fragments does not delete
/// their keys (#1100): it leaves GC's observed mark at each, stamped at its own clock, and the
/// ledger is empty only after a pass a late-write deadline later, the positions still empty.
#[tokio::test]
async fn a1_a_delete_that_fits_one_batch_stays_inline_and_is_reclaimed() {
    let rig = Rig::new(9).await;
    let name = object("a1");
    let chunks = rig.write_object(&name, 21, 21_000, 30, RS63, true).await;
    let all = positions(&chunks);
    rig.certify().await;
    rig.store.take_sent();

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    let batch = only(&sent);
    assert_eq!(ops(batch), 274);
    assert_eq!(mark_puts(batch), 270);
    assert!(routed_keys(batch).is_empty());

    rig.clock.advance(GRACE + 1);
    let reclaimed_at = rig.now();
    rig.reclaim(ExpiredPendingPolicy::Defer).await;
    rig.assert_gone(&all);
    rig.assert_marked(&all, "gc-observed", reclaimed_at).await;

    rig.clock.advance(LATE_WRITE_DEADLINE_MILLIS - 1);
    rig.reclaim(ExpiredPendingPolicy::Defer).await;
    rig.assert_marked(&all, "gc-observed", reclaimed_at).await;

    rig.clock.advance(1);
    rig.reclaim(ExpiredPendingPolicy::Defer).await;
    rig.assert_ledgers_empty().await;
}

/// A flat delete past one batch: the batch installs exactly one `retire:bytes:g:<inode>:1` naming
/// the removed chunk list, and no mark; then [`drain_and_reclaim`].
async fn routed_flat_delete(inode: InodeId, count: u64, scheme: EcScheme, inline_ops: usize) {
    let rig = Rig::new(9).await;
    let name = object(&format!("a2-{inode}"));
    let chunks = rig
        .write_object(
            &name,
            inode,
            ChunkId::from(inode) * 1_000,
            count,
            scheme,
            true,
        )
        .await;
    let all = positions(&chunks);
    assert_eq!(
        all.len() + 4,
        inline_ops,
        "the inline batch would carry {inline_ops}"
    );
    rig.certify().await;
    rig.store.take_sent();

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    let batch = only(&sent);
    let key = generation_key(inode, 1);
    assert_eq!(routed_keys(batch), vec![key.clone()]);
    assert_eq!(mark_puts(batch), 0);
    // The dirent's and inode's CAS, the marker and fence pins, the obligation's absence; the two
    // deletes; the obligation.
    assert_eq!(ops(batch), 8);
    assert_within_budget(&sent);
    assert!(rig.store.under(b"orphan:").await.is_empty());
    assert!(rig
        .store
        .value(&md::dirent_key(ROOT, &name))
        .await
        .is_none());
    assert!(rig.store.value(&md::inode_key(inode)).await.is_none());
    let (_, _, payload) =
        decode_retire_obligation(&key, &rig.store.value(&key).await.unwrap()).unwrap();
    assert!(matches!(
        payload.generation().map(|g| g.map()),
        Some(RetiredMap::Flat(owed)) if *owed == chunks
    ));

    drain_and_reclaim(&rig, &key, &all, &[], &[]).await;
}

/// **(A2)** A flat 100-chunk RS(6,3) delete (904 operations inline) routes.
#[tokio::test]
async fn a2_a_flat_delete_past_one_batch_installs_one_obligation_drained_before_reclaim() {
    routed_flat_delete(22, 100, RS63, 904).await;
}

/// **(A2, B1)** The boundary: an 83-chunk RS(4,2) delete would carry 498 marks, its two CAS and its
/// two deletes — 502 — and routes.
#[tokio::test]
async fn a2_the_83_chunk_rs42_boundary_routes() {
    routed_flat_delete(23, 83, RS42, 502).await;
}

/// **(A3)** Overwrites of a 100-chunk RS(6,3) prior through both superseding commits: each installs
/// one obligation for the prior and no mark, and only the prior's fragments are reclaimed.
#[tokio::test]
async fn a3_an_overwrite_past_one_batch_installs_one_obligation_drained_before_reclaim() {
    for leased in [true, false] {
        let rig = Rig::new(9).await;
        let inode = if leased { 31 } else { 32 };
        let name = object(&format!("a3-{inode}"));
        let first = ChunkId::from(inode) * 1_000;
        let chunks = rig.write_object(&name, inode, first, 100, RS63, true).await;
        let plan = rig.plan(first + 500, 2, RS63, leased).await;
        rig.certify().await;
        let prior = rig.inode(inode).await;
        rig.store.take_sent();

        let outcome = if leased {
            rig.overwrite_leased(inode, &prior, &plan).await
        } else {
            rig.overwrite_unleased(inode, &prior, plan.chunk_refs())
                .await
        };
        assert_eq!(outcome.unwrap(), CommitOutcome::Committed);
        let sent = rig.store.take_sent();
        let batch = only(&sent);
        let key = generation_key(inode, 1);
        assert_eq!(routed_keys(batch), vec![key.clone()]);
        assert_eq!(mark_puts(batch), 0);
        // The inode's CAS and put, a lease guard per new chunk when leased, the marker and fence
        // pins, the obligation's absence and the obligation.
        assert_eq!(ops(batch), if leased { 8 } else { 6 }, "leased {leased}");
        let root = rig.inode(inode).await;
        assert_eq!(root.version, 2);
        if leased {
            release(&rig.store.inner, &plan).await.unwrap();
        }

        drain_and_reclaim(
            &rig,
            &key,
            &positions(&chunks),
            &[],
            &positions(&plan.chunk_refs()),
        )
        .await;
        assert_eq!(rig.inode(inode).await, root);
    }
}

/// **(A3)** A segmented object a production Complete published: its delete, and separately its
/// leased overwrite, install one obligation naming its segment group; the drain marks every
/// position of every segment before deleting the obligation, the `seg:` records go, and past the
/// grace every fragment of the generation is gone.
#[tokio::test]
async fn a3_a_segmented_delete_and_overwrite_route_through_one_obligation() {
    for overwrite in [false, true] {
        let rig = Rig::new(4).await;
        let inode = if overwrite { 34 } else { 33 };
        let name = object(&format!("a3-seg-{inode}"));
        let seg = rig
            .segmented(inode, &name, inode, ChunkId::from(inode) * 100_000, 2)
            .await;
        let plan = rig
            .plan(ChunkId::from(inode) * 100_000 + 90_000, 1, RS21, true)
            .await;
        rig.certify().await;
        let mut rows = Vec::new();
        for row in &seg.rows {
            let record: SegmentRecord = md::decode(&rig.store.value(row).await.unwrap()).unwrap();
            rows.push((row.clone(), positions(record.chunks())));
        }
        rig.store.take_sent();

        let prior = rig.inode(inode).await;
        if overwrite {
            let outcome = rig.overwrite_leased(inode, &prior, &plan).await.unwrap();
            assert_eq!(outcome, CommitOutcome::Committed);
        } else {
            let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
            assert_eq!(unlinked.outcome, CommitOutcome::Committed);
        }
        let sent = rig.store.take_sent();
        let batch = only(&sent);
        let key = generation_key(inode, prior.version);
        assert_eq!(routed_keys(batch), vec![key.clone()]);
        assert_eq!(mark_puts(batch), 0);
        assert_within_budget(&sent);
        let (_, _, payload) =
            decode_retire_obligation(&key, &rig.store.value(&key).await.unwrap()).unwrap();
        assert!(matches!(
            payload.generation().map(|g| g.map()),
            Some(RetiredMap::Segmented(owed)) if *owed == seg.group
        ));
        release(&rig.store.inner, &plan).await.unwrap();

        let kept = if overwrite {
            positions(&plan.chunk_refs())
        } else {
            Vec::new()
        };
        drain_and_reclaim(&rig, &key, &positions(&seg.chunks), &rows, &kept).await;
        assert!(rig
            .store
            .under(&md::seg_range_prefix(&seg.group))
            .await
            .is_empty());
    }
}

/// **(A3)** A segmented object taken from under a removal: another caller's delete (or overwrite)
/// of it commits after the removal read the root and before it read the segments. The removal
/// that lost answers `Conflict` — the retry answer, never the typed refusal of a damaged object —
/// and sends nothing. The winner's obligation is the only one installed, and its drain reclaims
/// every fragment of the generation. The loser is each of the three removals.
#[tokio::test]
async fn a3_a_removal_that_loses_a_segmented_object_mid_read_answers_conflict() {
    #[derive(Clone, Copy, Debug)]
    enum Removal {
        Unlink,
        Unleased,
        Leased,
    }
    use Removal::{Leased, Unleased, Unlink};
    // (the removal that loses, the removal that wins): the root is gone under the loser when the
    // winner is a delete, and names another map when the winner is an overwrite.
    for (inode, loser, winner) in [
        (35, Unlink, Unlink),
        (36, Unleased, Unlink),
        (37, Leased, Unlink),
        (38, Unlink, Unleased),
    ] {
        let rig = Rig::new(4).await;
        let name = object(&format!("a3-race-{inode}"));
        let first = ChunkId::from(inode) * 100_000;
        let seg = rig.segmented(inode, &name, inode, first, 2).await;
        let losing = rig.plan(first + 90_000, 1, RS21, true).await;
        let winning = rig.plan(first + 91_000, 1, RS21, false).await;
        rig.certify().await;
        let mut rows = Vec::new();
        for row in &seg.rows {
            let record: SegmentRecord = md::decode(&rig.store.value(row).await.unwrap()).unwrap();
            rows.push((row.clone(), positions(record.chunks())));
        }
        let prior = rig.inode(inode).await;
        rig.store.take_sent();

        let remove = |removal: Removal, plan: WritePlan| {
            let (rig, name, prior) = (&rig, &name, &prior);
            async move {
                match removal {
                    Unlink => rig.unlink(name).await.unwrap().expect("bound").outcome,
                    Unleased => rig
                        .overwrite_unleased(inode, prior, plan.chunk_refs())
                        .await
                        .unwrap(),
                    Leased => rig.overwrite_leased(inode, prior, &plan).await.unwrap(),
                }
            }
        };
        let won = async {
            let outcome = remove(winner, winning.clone()).await;
            assert_eq!(outcome, CommitOutcome::Committed, "{winner:?} wins");
        };
        let lost = rig
            .parked_after(ParkedRead::Segments, remove(loser, losing.clone()), won)
            .await;
        assert_eq!(
            lost,
            CommitOutcome::Conflict,
            "{loser:?} under a {winner:?}"
        );

        // The winner's batch is the only one sent, and its obligation the only one installed.
        let sent = rig.store.take_sent();
        let key = generation_key(inode, prior.version);
        assert_eq!(routed_keys(only(&sent)), vec![key.clone()], "{loser:?}");
        let installed = rig.store.under(b"retire:bytes:g:").await;
        assert_eq!(
            installed.keys().collect::<Vec<_>>(),
            vec![&key],
            "{loser:?}"
        );
        assert!(rig.store.under(b"orphan:").await.is_empty());

        // The fragments a plan placed stay: the winner's are the object now, when it overwrote;
        // the loser's were never published, and their leases are live.
        let mut kept = positions(&losing.chunk_refs());
        kept.extend(positions(&winning.chunk_refs()));
        drain_and_reclaim(&rig, &key, &positions(&seg.chunks), &rows, &kept).await;
    }
}

// ─────────────────────────────── (B) ───────────────────────────────

/// **(B1)** An 82-chunk RS(4,2) delete — 492 marks, two CAS, two deletes: 496 — stays inline.
#[tokio::test]
async fn b1_an_82_chunk_rs42_delete_at_496_stays_inline() {
    let rig = Rig::new(9).await;
    let name = object("b1");
    let chunks = rig.write_object(&name, 41, 41_000, 82, RS42, true).await;
    rig.certify().await;
    rig.store.take_sent();
    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let sent = rig.store.take_sent();
    let batch = only(&sent);
    assert_eq!(ops(batch), 496);
    assert_eq!(mark_puts(batch), positions(&chunks).len());
    assert!(routed_keys(batch).is_empty());
    assert_within_budget(&sent);
}

/// **(B2)** Unleased overwrites: of a 55-chunk RS(6,3) prior — 495 marks, the CAS and the put: 497
/// — inline; of a 56-chunk one — 506 — routed, within budget, and drained.
#[tokio::test]
async fn b2_an_unleased_overwrite_is_inline_at_497_and_routes_at_506() {
    for (count, inline) in [(55, true), (56, false)] {
        let rig = Rig::new(9).await;
        let inode = 42 + count;
        let name = object(&format!("b2-{count}"));
        let first = ChunkId::from(inode) * 1_000;
        let chunks = rig
            .write_object(&name, inode, first, count, RS63, true)
            .await;
        let replacement = rig.plan(first + 500, 1, RS63, false).await.chunk_refs();
        rig.certify().await;
        let prior = rig.inode(inode).await;
        rig.store.take_sent();

        let outcome = rig
            .overwrite_unleased(inode, &prior, replacement.clone())
            .await
            .unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        let sent = rig.store.take_sent();
        let batch = only(&sent);
        assert_within_budget(&sent);
        if inline {
            assert_eq!(ops(batch), 497);
            assert_eq!(mark_puts(batch), positions(&chunks).len());
            assert!(routed_keys(batch).is_empty());
        } else {
            let key = generation_key(inode, 1);
            assert_eq!(routed_keys(batch), vec![key.clone()]);
            assert_eq!(mark_puts(batch), 0);
            drain_and_reclaim(
                &rig,
                &key,
                &positions(&chunks),
                &[],
                &positions(&replacement),
            )
            .await;
        }
    }
}

/// **(B3)** Leased overwrites of the 55-chunk prior through `write::commit_overwrite`, each new
/// chunk adding one lease guard: three new chunks — 500 — inline; four — 501 — routed.
#[tokio::test]
async fn b3_a_leased_overwrite_counts_its_lease_guards() {
    for (new, inline) in [(3, true), (4, false)] {
        let rig = Rig::new(9).await;
        let inode = 50 + new;
        let name = object(&format!("b3-{new}"));
        let first = ChunkId::from(inode) * 1_000;
        let chunks = rig.write_object(&name, inode, first, 55, RS63, true).await;
        let plan = rig.plan(first + 500, new, RS63, true).await;
        rig.certify().await;
        let prior = rig.inode(inode).await;
        rig.store.take_sent();

        let outcome = rig.overwrite_leased(inode, &prior, &plan).await.unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        let sent = rig.store.take_sent();
        let batch = only(&sent);
        assert_within_budget(&sent);
        release(&rig.store.inner, &plan).await.unwrap();
        if inline {
            assert_eq!(ops(batch), 500);
            assert_eq!(mark_puts(batch), positions(&chunks).len());
            assert!(routed_keys(batch).is_empty());
        } else {
            let key = generation_key(inode, 1);
            assert_eq!(routed_keys(batch), vec![key.clone()]);
            assert_eq!(mark_puts(batch), 0);
            assert_eq!(ops(batch), 2 + 4 + 4);
            drain_and_reclaim(
                &rig,
                &key,
                &positions(&chunks),
                &[],
                &positions(&plan.chunk_refs()),
            )
            .await;
        }
    }
}

/// **(B4)** The routed batch is counted whole too. A leased overwrite through
/// `write::commit_overwrite` of a prior that routes — a flat 56-chunk RS(6,3) prior (504 marks
/// inline), or a segmented prior a production Complete published — sends the CAS, the put and
/// one lease guard per new chunk, plus the marker pin, the fence pin, the obligation's
/// `require_absent` and its put. With 494 new chunks that is exactly 500: routed, within budget,
/// and drained. With 495 it would be 501: the overwrite is refused with an error naming the size,
/// sends nothing and changes nothing.
async fn a_routed_overwrite_at_the_budget(segmented: bool) {
    let shape = if segmented { "segmented" } else { "flat" };
    for (new, fits) in [(494, true), (495, false)] {
        let rig = Rig::new(9).await;
        let inode = 61 + 2 * u64::from(segmented) + u64::from(!fits);
        let name = object(&format!("b4-{inode}"));
        let first = ChunkId::from(inode) * 100_000;
        let (owed, rows) = if segmented {
            let seg = rig.segmented(inode, &name, inode, first, 2).await;
            let mut rows = Vec::new();
            for row in &seg.rows {
                let record: SegmentRecord =
                    md::decode(&rig.store.value(row).await.unwrap()).unwrap();
                rows.push((row.clone(), positions(record.chunks())));
            }
            (positions(&seg.chunks), rows)
        } else {
            let chunks = rig.write_object(&name, inode, first, 56, RS63, true).await;
            (positions(&chunks), Vec::new())
        };
        let plan = rig.plan(first + 50_000, new, RS21, true).await;
        rig.certify().await;
        let prior = rig.inode(inode).await;
        let before = rig.store.under(b"").await;
        rig.store.take_sent();

        let outcome = rig.overwrite_leased(inode, &prior, &plan).await;
        if !fits {
            let err = outcome.expect_err("a routed batch past the budget is refused");
            let text = err.to_string();
            assert!(text.contains("501 operations"), "{shape}: {text}");
            assert!(
                chunk_map_error(boxed(&err)).is_none(),
                "{shape}: a budget refusal, not a shape refusal: {text}"
            );
            assert_nothing_written(&rig, &before).await;
            continue;
        }
        assert_eq!(outcome.unwrap(), CommitOutcome::Committed, "{shape}");
        let sent = rig.store.take_sent();
        let batch = only(&sent);
        let key = generation_key(inode, prior.version);
        assert_eq!(routed_keys(batch), vec![key.clone()], "{shape}");
        assert_eq!(mark_puts(batch), 0, "{shape}");
        assert_eq!(ops(batch), STATED_MAX_BATCH_OPS, "{shape}");
        assert_within_budget(&sent);
        release(&rig.store.inner, &plan).await.unwrap();
        drain_and_reclaim(&rig, &key, &owed, &rows, &positions(&plan.chunk_refs())).await;
    }
}

#[tokio::test]
async fn b4_a_routed_overwrite_of_a_flat_prior_counts_its_lease_guards_too() {
    a_routed_overwrite_at_the_budget(false).await;
}

#[tokio::test]
async fn b4_a_routed_overwrite_of_a_segmented_prior_counts_its_lease_guards_too() {
    a_routed_overwrite_at_the_budget(true).await;
}

// ─────────────────────────────── (S) and (L) ───────────────────────────────

/// What a refused removal must leave: the whole store byte-identical, and nothing sent.
async fn assert_nothing_written(rig: &Rig, before: &BTreeMap<Vec<u8>, Bytes>) {
    assert!(rig.store.take_sent().is_empty(), "a refusal sends nothing");
    assert_eq!(
        &rig.store.under(b"").await,
        before,
        "a refusal changes nothing"
    );
}

/// A delete and both overwrites of the damaged object `name` under `inode` refuse, each checked by
/// `refused`, and write nothing.
async fn assert_removals_refused(
    rig: &Rig,
    name: &str,
    inode: InodeId,
    plan: &WritePlan,
    refused: impl Fn(&(dyn std::error::Error + 'static)),
) {
    let before = rig.store.under(b"").await;
    rig.store.take_sent();
    let prior = rig.inode(inode).await;

    let err = rig.unlink(name).await.expect_err("the delete is refused");
    refused(boxed(&err));
    assert_nothing_written(rig, &before).await;

    let err = rig
        .overwrite_unleased(inode, &prior, plan.chunk_refs())
        .await
        .expect_err("the unleased overwrite is refused");
    refused(boxed(&err));
    assert_nothing_written(rig, &before).await;

    let err = rig
        .overwrite_leased(inode, &prior, plan)
        .await
        .expect_err("the leased overwrite is refused");
    refused(boxed(&err));
    assert_nothing_written(rig, &before).await;
}

/// A production Complete of session `id` (part 1 planted) over the damaged object `name` refuses,
/// checked by `refused`: the prior's inode, its dirent and every `seg:` record are byte-identical,
/// nothing is published, no `{generation}` obligation is installed, and no `retire:` record at all
/// is added — the attempt wrote no segment batch. Its fence is released: the session is
/// `Open@E+2`.
async fn assert_complete_refused(
    rig: &Rig,
    id: &UploadId,
    name: &str,
    inode: InodeId,
    refused: impl Fn(&(dyn std::error::Error + 'static)),
) {
    let before = pinned(rig, name).await;
    let retire_before = rig.store.under(b"retire:").await;
    let session: SessionRecord =
        mp::decode_session_record(&rig.store.value(&mpu_key(id)).await.unwrap()).unwrap();
    let epoch = session.epoch();

    let outcome = rig.complete(id, name, &[1], 900 + inode).await;
    let Err(err) = outcome else {
        panic!("the Complete is refused, got {outcome:?}");
    };
    refused(&err);
    let CompleteError::Stopped(stopped) = &err else {
        panic!("stopped, nothing in doubt: {err}");
    };
    assert!(
        matches!(stopped.fence, FenceState::Released { .. }),
        "{err}"
    );

    assert_eq!(pinned(rig, name).await, before, "nothing published");
    assert!(rig.store.value(&md::inode_key(900 + inode)).await.is_none());
    assert_eq!(rig.store.under(b"retire:").await, retire_before);
    let session: SessionRecord =
        mp::decode_session_record(&rig.store.value(&mpu_key(id)).await.unwrap()).unwrap();
    assert!(
        matches!(session.state(), SessionState::Open { .. }),
        "{:?}",
        session.state()
    );
    assert_eq!(session.epoch(), epoch + 2);
}

/// The records a refused Complete must leave byte-identical: every `seg:` and `inode:` record,
/// and the dirent of `name`.
async fn pinned(rig: &Rig, name: &str) -> BTreeMap<Vec<u8>, Bytes> {
    let dirent = md::dirent_key(ROOT, name);
    let mut kept = rig.store.under(b"seg:").await;
    kept.extend(rig.store.under(b"inode:").await);
    let bound = rig.store.value(&dirent).await.expect("the dirent");
    kept.insert(dirent, bound);
    kept
}

#[derive(Clone, Copy, Debug)]
enum Missing {
    Middle,
    Last,
}

/// **(S)** A segmented object one of whose `seg:` rows is gone while its root still names it.
async fn a_missing_row(missing: Missing, inode: InodeId) {
    let rig = Rig::new(4).await;
    let name = object(&format!("s-{inode}"));
    let seg = rig
        .segmented(inode, &name, inode, ChunkId::from(inode) * 100_000, 4)
        .await;
    assert!(seg.rows.len() >= 3, "{} rows", seg.rows.len());
    let plan = rig
        .plan(ChunkId::from(inode) * 100_000 + 90_000, 1, RS21, true)
        .await;
    let completing = rig.session(inode + 1, &name).await;
    rig.plant_parts(
        &completing,
        &[(1, part_chunks(ChunkId::from(inode) * 100_000 + 95_000, 1))],
    )
    .await;
    rig.certify().await;
    let index = match missing {
        Missing::Middle => 1,
        Missing::Last => seg.rows.len() as u32 - 1,
    };
    let row = &seg.rows[index as usize];
    let gone = rig
        .store
        .inner
        .commit(WriteBatch::new().delete(row.clone()))
        .await
        .unwrap();
    assert_eq!(gone, CommitOutcome::Committed);

    let refused = |err: &(dyn std::error::Error + 'static)| assert_refused_absent(err, index);
    assert_removals_refused(&rig, &name, inode, &plan, refused).await;
    assert_complete_refused(&rig, &completing, &name, inode, refused).await;
    assert!(rig.store.under(b"retire:bytes:g:").await.is_empty());

    assert_eq!(
        rig.gc(ExpiredPendingPolicy::Defer).await,
        Reconciled::Blocked,
        "GC still reports the hole"
    );
    rig.assert_kept(&positions(&seg.chunks));
}

#[tokio::test]
async fn s_a_missing_middle_row_refuses_every_removal_and_writes_nothing() {
    a_missing_row(Missing::Middle, 61).await;
}

#[tokio::test]
async fn s_a_missing_last_row_refuses_every_removal_and_writes_nothing() {
    a_missing_row(Missing::Last, 63).await;
}

/// **(L)** A flat 100-chunk RS(6,3) object — past one batch — whose chunk 50 carries ten placement
/// entries where its scheme has nine fragments: every removal and a Complete over it refuse.
#[tokio::test]
async fn l_a_wrong_length_placement_in_a_routed_flat_object_is_refused() {
    let rig = Rig::new(10).await;
    let inode = 71;
    let name = object("l-flat");
    let first = ChunkId::from(inode) * 1_000;
    let mut chunks = rig.write_object(&name, inode, first, 100, RS63, true).await;
    let plan = rig.plan(first + 500, 1, RS63, true).await;
    let completing = rig.session(72, &name).await;
    rig.plant_parts(&completing, &[(1, part_chunks(first + 700, 1))])
        .await;
    rig.certify().await;
    let mut record = rig.inode(inode).await;
    chunks[50].placement.push(9);
    record.chunk_map = chunks.clone().into();
    rig.store
        .plant(vec![(md::inode_key(inode), md::encode(&record))])
        .await;

    let refused = |err: &(dyn std::error::Error + 'static)| assert_refused_placement(err, 10, 9);
    assert_removals_refused(&rig, &name, inode, &plan, refused).await;
    assert_complete_refused(&rig, &completing, &name, inode, refused).await;
    assert!(rig.store.under(b"retire:bytes:g:").await.is_empty());
}

/// **(L)** A segmented object with every row present, one chunk of segment 0 carrying four
/// placement entries where its scheme has three fragments: every removal and a Complete over it
/// refuse.
#[tokio::test]
async fn l_a_wrong_length_placement_in_a_segment_row_is_refused() {
    let rig = Rig::new(4).await;
    let inode = 73;
    let name = object("l-seg");
    let first = ChunkId::from(inode) * 100_000;
    let seg = rig.segmented(inode, &name, inode, first, 2).await;
    let plan = rig.plan(first + 90_000, 1, RS21, true).await;
    let completing = rig.session(74, &name).await;
    rig.plant_parts(&completing, &[(1, part_chunks(first + 95_000, 1))])
        .await;
    rig.certify().await;
    let row = &seg.rows[0];
    let record: SegmentRecord = md::decode(&rig.store.value(row).await.unwrap()).unwrap();
    let offset = record.byte_offset();
    let mut bad = record.into_chunks();
    bad[1].placement.push(3);
    let rewritten = SegmentRecord::new(bad, offset).unwrap();
    rig.store
        .plant(vec![(row.clone(), md::encode(&rewritten))])
        .await;

    let refused = |err: &(dyn std::error::Error + 'static)| {
        assert_refused_placement(err, 4, 3);
        assert!(err.to_string().contains("(segment 0)"), "{err}");
    };
    assert_removals_refused(&rig, &name, inode, &plan, refused).await;
    assert_complete_refused(&rig, &completing, &name, inode, refused).await;
    assert!(rig.store.under(b"retire:bytes:g:").await.is_empty());
}

// ─────────────────────────────── (E) ───────────────────────────────

/// **(E1)** With no obligation present, GC under `Reclaim` reclaims the unrelated expired fragment
/// on its first pass past the lease; the owed object, still referenced, keeps every fragment.
#[tokio::test]
async fn e1_with_no_retirement_owed_expired_lease_garbage_is_reclaimed_at_once() {
    let rig = Rig::new(9).await;
    let owed = rig
        .write_object(&object("e1"), 81, 81_000, 100, RS63, false)
        .await;
    let unrelated = rig.unrelated(89_000).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);
    assert!(rig.store.under(b"retire:bytes:").await.is_empty());

    assert_eq!(
        rig.gc(ExpiredPendingPolicy::Reclaim).await,
        Reconciled::Changed
    );
    rig.assert_gone(&unrelated);
    rig.assert_kept(&positions(&owed));
}

/// After the removal that installed the obligation at `key` over `owed` (whose leases have
/// expired): GC under `Reclaim` reclaims no owed fragment and holds `unrelated` while the
/// obligation is present, before the drain and far past the leases; once the drain has finished
/// and no `retire:bytes:` is left, the next pass reclaims `unrelated` (E3) and no owed fragment;
/// past the drain's grace every owed fragment goes.
async fn expired_leases_wait_on_the_retirement(
    rig: &Rig,
    key: &[u8],
    owed: &[(DServerId, FragmentId)],
    unrelated: &[(DServerId, FragmentId)],
) {
    for _ in 0..2 {
        let outcome = rig.gc(ExpiredPendingPolicy::Reclaim).await;
        rig.assert_kept(owed);
        rig.assert_kept(unrelated);
        assert_ne!(outcome, Reconciled::Satisfied, "held is not certified");
    }
    rig.clock.advance(GRACE + 1);
    for _ in 0..2 {
        rig.gc(ExpiredPendingPolicy::Reclaim).await;
        rig.assert_kept(owed);
        rig.assert_kept(unrelated);
    }

    rig.drain_until_gone(key, 12).await;
    for _ in 0..2 {
        rig.pass().await;
    }
    reclamation_resumes_once_drained(rig, owed, unrelated).await;
}

/// **(E3)** The drain has just marked `owed` and no `retire:bytes:` obligation is left: the next
/// GC pass under `Reclaim` reclaims `unrelated` and no owed fragment; a pass inside the drain's
/// grace reclaims none; past it every owed fragment goes.
async fn reclamation_resumes_once_drained(
    rig: &Rig,
    owed: &[(DServerId, FragmentId)],
    unrelated: &[(DServerId, FragmentId)],
) {
    assert!(rig.store.under(b"retire:bytes:").await.is_empty());
    rig.gc(ExpiredPendingPolicy::Reclaim).await;
    rig.assert_gone(unrelated);
    rig.assert_kept(owed);

    rig.clock.advance(GRACE / 2);
    rig.gc(ExpiredPendingPolicy::Reclaim).await;
    rig.assert_kept(owed);
    rig.clock.advance(GRACE / 2 + 1);
    rig.reclaim(ExpiredPendingPolicy::Reclaim).await;
    rig.assert_gone(owed);
}

/// **(E2, E3)** A routed delete of an object whose leases were never released.
#[tokio::test]
async fn e2_after_a_routed_delete_expired_lease_garbage_waits_for_the_drain() {
    let rig = Rig::new(9).await;
    let name = object("e2");
    let owed = positions(&rig.write_object(&name, 82, 82_000, 100, RS63, false).await);
    let unrelated = rig.unrelated(89_100).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let key = generation_key(82, 1);
    assert!(rig.store.value(&key).await.is_some(), "the delete routed");
    expired_leases_wait_on_the_retirement(&rig, &key, &owed, &unrelated).await;
}

/// **(E2, E3)** A Complete superseding an object whose leases were never released.
#[tokio::test]
async fn e2_after_a_complete_supersede_expired_lease_garbage_waits_for_the_drain() {
    let rig = Rig::new(9).await;
    let name = object("e2-complete");
    let owed = positions(&rig.write_object(&name, 83, 83_000, 10, RS63, false).await);
    let unrelated = rig.unrelated(89_200).await;
    let id = rig.session(83, &name).await;
    let published = part_chunks(83_500, 1);
    rig.plant_parts(&id, &[(1, published.clone())]).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);

    let outcome = rig.complete(&id, &name, &[1], 983).await;
    assert!(
        matches!(outcome, Ok(CompleteOutcome::Published(_))),
        "{outcome:?}"
    );
    let key = generation_key(83, 1);
    assert!(rig.store.value(&key).await.is_some(), "the supersede owes");
    expired_leases_wait_on_the_retirement(&rig, &key, &owed, &unrelated).await;
    rig.assert_kept(&positions(&published));
}

/// **(E4)** The reaper's profile check refuses (the store's `mpuctl` names another profile than
/// the reaper is sized for): the obligation is held; GC passes far past the leases' expiry reclaim
/// no owed fragment and hold the unrelated one. Once the refusal ends, E3 holds.
#[tokio::test]
async fn e4_a_refusing_reaper_holds_the_obligation_and_the_expired_lease_garbage() {
    let rig = Rig::new(9).await;
    let name = object("e4");
    let owed = positions(&rig.write_object(&name, 84, 84_000, 100, RS63, false).await);
    let unrelated = rig.unrelated(89_300).await;
    rig.session(84, &object("e4-other")).await;
    rig.certify().await;
    *rig.reaper_profile.lock().unwrap() = Budget::shipped();
    assert_ne!(Budget::shipped(), profile());
    rig.clock.advance(LEASE + 1);

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let key = generation_key(84, 1);
    let installed = rig.store.value(&key).await.expect("the delete routed");
    for _ in 0..3 {
        assert_eq!(rig.pass().await, Reconciled::Blocked);
    }
    assert_eq!(rig.store.value(&key).await, Some(installed.clone()));

    for _ in 0..3 {
        rig.clock.advance(10 * GRACE);
        rig.gc(ExpiredPendingPolicy::Reclaim).await;
        assert_eq!(rig.pass().await, Reconciled::Blocked);
    }
    assert_eq!(rig.store.value(&key).await, Some(installed));
    rig.assert_kept(&owed);
    rig.assert_kept(&unrelated);

    *rig.reaper_profile.lock().unwrap() = profile();
    expired_leases_wait_on_the_retirement(&rig, &key, &owed, &unrelated).await;
}

/// **(E2, E3) for a session obligation.** The wait is on any `retire:bytes:` obligation, as GC's
/// module doc says, not only on a generation's: with the only one present an aborted upload's
/// `retire:bytes:s:<id>:<E>` (a production `abort_session`), GC passes far past the unrelated
/// fragment's lease hold it; once the drain has finished the session and none is left, the next
/// pass reclaims it.
#[tokio::test]
async fn e2_a_session_obligation_alone_holds_expired_lease_garbage_until_drained() {
    let rig = Rig::new(9).await;
    let unrelated = rig.unrelated(89_400).await;
    let id = rig.session(85, &object("e2-session")).await;
    rig.plant_parts(&id, &[(1, part_chunks(85_500, 1))]).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);

    let aborted = abort_session(&rig.store.inner, &id).await;
    assert!(matches!(aborted, Ok(AbortOutcome::Fenced)), "{aborted:?}");
    let owed = rig.store.under(b"retire:bytes:").await;
    let keys: Vec<String> = owed.keys().map(|key| name(key)).collect();
    assert_eq!(owed.len(), 1, "{keys:?}");
    let key = owed.into_keys().next().unwrap();
    assert!(key.starts_with(b"retire:bytes:s:"), "{}", name(&key));

    for _ in 0..3 {
        let outcome = rig.gc(ExpiredPendingPolicy::Reclaim).await;
        rig.assert_kept(&unrelated);
        assert_ne!(outcome, Reconciled::Satisfied, "held is not certified");
        rig.clock.advance(GRACE + 1);
    }

    rig.drain_until_gone(&key, 12).await;
    assert!(rig.store.under(b"retire:bytes:").await.is_empty());
    rig.gc(ExpiredPendingPolicy::Reclaim).await;
    rig.assert_gone(&unrelated);
}

/// **(E) GC reads its reference set before it reads for an obligation.** A routed delete of an
/// object whose leases were never released commits straight after a GC pass under `Reclaim` read
/// "no obligation". For the rest of that pass the object is unreferenced and unmarked in the
/// store, its leases expired, and the pass's expired-lease arm is live: it reclaims the unrelated
/// fragment. No owed fragment goes, because the pass had read its reference set first and the
/// object is still in it. Read the other way round, the pass would miss both the object and its
/// obligation and reclaim every owed fragment at once, with no mark and no grace. From the next
/// pass on the obligation holds them, as after any routed delete.
#[tokio::test]
async fn e_gc_reads_its_reference_set_before_it_reads_for_an_obligation() {
    let rig = Rig::new(9).await;
    let name = object("e-order-delete");
    let owed = positions(&rig.write_object(&name, 86, 86_000, 100, RS63, false).await);
    let unrelated = rig.unrelated(89_500).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);
    assert!(rig.store.under(b"retire:bytes:").await.is_empty());

    let key = generation_key(86, 1);
    let routed_delete = async {
        let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
        assert_eq!(unlinked.outcome, CommitOutcome::Committed);
        assert!(rig.store.value(&key).await.is_some(), "the delete routed");
        assert!(rig.store.under(b"orphan:").await.is_empty());
    };
    let outcome = rig
        .gc_parked_after(ParkedRead::Obligation, routed_delete)
        .await;
    rig.assert_kept(&owed);
    rig.assert_gone(&unrelated);
    assert_eq!(outcome, Reconciled::Changed);

    expired_leases_wait_on_the_retirement(&rig, &key, &owed, &[]).await;
}

/// **(E) GC reads for an obligation before it reads its ledger window.** After a routed delete of
/// an object whose leases were never released, the drain runs to its end — every mark written,
/// the obligation deleted — straight after a GC pass under `Reclaim` read its window of the
/// `orphan:` ledger, which therefore holds none of those marks. No owed fragment goes and the
/// unrelated fragment waits, because the pass had already read the obligation present. Read the
/// other way round, the pass would find neither a mark nor an obligation and reclaim every owed
/// fragment at once, inside the grace the drain's marks had just started. The next pass reads
/// the marks and no obligation (E3).
#[tokio::test]
async fn e_gc_reads_for_an_obligation_before_it_reads_its_ledger_window() {
    let rig = Rig::new(9).await;
    let name = object("e-order-drain");
    let owed = positions(&rig.write_object(&name, 87, 87_000, 100, RS63, false).await);
    let unrelated = rig.unrelated(89_600).await;
    rig.certify().await;
    rig.clock.advance(LEASE + 1);

    let unlinked = rig.unlink(&name).await.unwrap().expect("bound");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    let key = generation_key(87, 1);
    let installed = rig.store.value(&key).await.expect("the delete routed");
    let (_, token, _) = decode_retire_obligation(&key, &installed).unwrap();

    let drained_at = rig.now();
    let drain = async {
        rig.drain_until_gone(&key, 12).await;
        assert!(rig.store.under(b"retire:bytes:").await.is_empty());
        rig.assert_marked(&owed, &token.to_string(), drained_at)
            .await;
    };
    let outcome = rig.gc_parked_after(ParkedRead::LedgerWindow, drain).await;
    rig.assert_kept(&owed);
    rig.assert_kept(&unrelated);
    assert_eq!(outcome, Reconciled::Partial, "held, nothing reclaimed");

    reclamation_resumes_once_drained(&rig, &owed, &unrelated).await;
}
