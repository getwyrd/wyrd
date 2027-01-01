//! Issue #1083 — GC stops trusting an `orphan:` mark to name the event that last unreferenced its
//! fragment until a one-time **orphan-identity cleanup** has proved that every mark does, and
//! recorded that proof durably (proposal 0016 decision 4, its keyed protection and migration gate,
//! `0016:1228-1282`; X111, `0016:2650`).
//!
//! Every pass goes through `reconcile_step` with the contexts the deployed loop passes
//! (`crates/server/src/custodian.rs`, `reaper_pass` and the GC pass, both through
//! `reconcile_pass`): a **step** is the reconstruction context with the reaper's (reconstruction,
//! reaper, the retirement leg — or, when the reaper refuses, the records drain alone — then the
//! cleanup), a **GC pass** the GC context alone, one clock behind both. Objects are written,
//! overwritten, unlinked, published and superseded by the production functions — the write path's
//! metadata phases and fan-out, `metadata::unlink`, `commit_overwrite`, `create_session`,
//! `stage_part`, `commit_part`, `complete_upload` and `abort_session` — and restores go through
//! `reconcile_after_restore`, over a real metadata backend (`RedbMetadataStore::in_memory()`)
//! behind a wrapper that can interleave another writer with a step's reads and commits, and a
//! placement-aware chunk-store double.
//!
//! **What holds which drain.** A refusing reaper ([`Rig::hold_drain`]) holds the session leg and
//! the marking (`retire:bytes:`) drain, and nothing else: a refused step still drains
//! `retire:records:` obligations. A leg that needs a published part's `part:`/`psum:` records left
//! in place holds the records drain by its own commit fault ([`Rig::hold_records`]).
//!
//! **This file compiles against the base's public API.** It names no type this change adds: the
//! cleanup's records are reached by their key bytes ([`MARKER_KEY`], [`LAP_KEY`]) and its verdicts
//! through the audit seam ([`CLEANUP_AUDIT`]). The legs that need the cleanup's own types, or a
//! window smaller than GC's 65,536 marks, are inline unit tests (`src/orphan_identity/tests.rs`):
//! the record codecs and lap restarts (W1), K2, K3, K4, P2, W2's window-ending key, a lap that
//! met a block or an unreadable record windows before its end, and the damage-only rules.
//!
//! * **(G)** the gate: no valid marker, no marked reclaim (G1); the base's live gap, a Complete over
//!   a flat and a segmented object carrying a stale mark (G2); a valid marker one grace old leaves
//!   GC's keyed lookup as it was (G3); a marker certified while the clock ran ahead does not hold
//!   the gate shut once the clock is set back (G4).
//! * **(V)** the proof after certification, which nothing re-walks: a staged in-place rebuild whose
//!   adoption is lost after the marker — to a store fault, twice, or to a Complete publishing the
//!   part first — leaves no mark on the part's placement, so once the object is published and
//!   superseded, GC before the drain reclaims nothing inside the supersede's grace (V1); and one
//!   lost before the marker, under an `Open` upload the refusal keeps open, holds no lap (V2).
//! * **(D)** dispatch: a reaper refusal does not stop the cleanup (D1); the no-fleet step runs
//!   none, and refused it leaves the store byte-identical with a records obligation present (D2);
//!   a cleanup fault costs the step nothing else, and a store fault inside a committed map's read
//!   is the step's error, never a root read as naming nothing (D3); a refusal does not hold the
//!   marker through a published upload's leftover records, the object unlinked or overwritten —
//!   the records drain runs alone, within its own bounds and from its own position, and the
//!   session record is untouched (D4) — nor through an ended upload's, under a planted stale mark,
//!   the session ended by an Abort or by a Complete that left the part unnamed (D4b).
//! * **(J)** the per-mark rules, J1–J8, J3a–d (J3d: an ended upload's part record is its teardown
//!   obligation's namer, with four controls that still block), J5a with its step 7 (the supersede
//!   inside the certifying step), J6a (a staged record the mark's own
//!   obligation does not owe: of its own upload, and of another); J4's whole-chunk namer on the
//!   staged side (a record that decodes with a placement no rule trusts, and one that does not
//!   decode),
//!   on the committed side under a mark's own obligation (J6), and with J5 on the obligation side
//!   through a production Complete over a damaged map.
//! * **(R)** races: a drop never lands over a namer that moved — the inode, or the `seg:` record
//!   that named the position for a committed root or for a pending generation (R1, R3); a leave
//!   never rests on a torn reading (R2) — a publish, a supersede and a part commit each land at
//!   every boundary of the reading they move a namer across.
//! * **(K)** unreadable records block the marker until repaired, the restore-fence record and a
//!   session key that spells no upload included (K1); one pass names sixteen records on the audit
//!   seam and counts the rest, and the exported counters count every record, named or not (K4).
//! * **(P)** the lap completes past the scan cap (P1); one reading per class per pass (P3).
//! * **(T)** restore invalidates the marker (T1), and lands between a certifying pass's reads and
//!   its commit without a marker for the old generation (T2) — a second restore of the same
//!   backup, which writes the same fence bytes, included, and with it a lap begun again over the
//!   restored store at the same clock reading.
//! * **(W)** a lap record the walk could not have written, and malformed ledger keys, through steps.
//!
//! deferred: #660 — seeded Tier-0 DST of the cleanup's drops and certification. This file drives
//! each race deterministically instead: the real racing writer runs at the exact read or commit
//! boundary of the cleanup's pass, through the store wrapper (R1–R3, T2, D3).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{
    self as md, decode_orphan_mark, encode_orphan_mark, orphan_key, seg_key, ChunkMap, ChunkRef,
    EcScheme, InodeId, InodeRecord, InodeState, OrphanMark, SegmentGroup, SegmentNonce,
    SegmentRecord,
};
use wyrd_core::multipart::abort::abort_session;
use wyrd_core::multipart::commit::commit_part;
use wyrd_core::multipart::complete::{
    complete_upload, CompleteRequest, NamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{
    stage_part, StageClock, StageOutcome, StageRequest, StageRuntime,
};
use wyrd_core::multipart::{
    decode_fence_generation, decode_part_record, decode_part_summary, decode_retire_obligation,
    mpu_key, part_key, psum_key, retire_key, sidx_key, AbortOutcome, AttemptId, Budget,
    CompleteOutcome, CreateOutcome, Digest, OwnedEntry, PartNumber, PartSummary, RetireMode,
    RetireToken, RetiredMap, StagedPlacement, UploadId, UploadPartOutcome, MAX_INFLIGHT_PARTS,
    MAX_PART_CHUNKS,
};
use wyrd_core::placement::Topology;
use wyrd_core::repair::enqueue_repair;
use wyrd_core::write::{
    commit_create, commit_overwrite, intent, plan_write, release, write_fragments,
};
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::{
    reconcile_after_restore, reconcile_step, Custodian, DurabilityTelemetry, ExpiredPendingPolicy,
    ExporterConfig, FencedZone, GcContext, ReaperContext, ReaperPolicy, ReconcileError, Reconciled,
    ReconstructionContext,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::{Clock, ManualClock};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    PlacementChunkStore, Result as StoreResult, ScanPage, WriteBatch,
};

// ─────────────────────────────── fixtures ───────────────────────────────

/// The cleanup's completion marker, by its key bytes.
const MARKER_KEY: &[u8] = b"custodian:orphan-identity-marker";
/// The cleanup's lap record, by its key bytes.
const LAP_KEY: &[u8] = b"custodian:orphan-identity-lap";
/// The restore fence's record (`MPUFENCE_KEY`).
const FENCE_KEY: &[u8] = b"mpufence";
/// The admission ledger (`MPUCTL_KEY`): the reaper's profile check is a step's first read of it.
const MPUCTL_KEY: &[u8] = b"mpuctl";
/// The audit target the cleanup names its blocks and drops on.
const CLEANUP_AUDIT: &str = "wyrd.custodian.orphan_identity.audit";
/// GC's audit target, where a held fragment's skip reason is named.
const GC_AUDIT: &str = "wyrd.custodian.gc.audit";
/// The skip reason GC names a fragment the closed gate holds under.
const UNPROVEN: &str = "orphan-identity-unproven";

/// Where every rig's clock starts.
const T0: u64 = 10_000_000;
/// The orphan grace every GC pass here honours.
const GRACE: u64 = 60_000;
/// A stale mark's stamp: long before the clock, as a restored image or an older custodian leaves
/// it.
const STALE: u64 = 1_000;
const BUCKET: &str = "photos";
const ROOT: InodeId = 0;
const BUCKET_RECORD: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;
const COMMITTED_AT: u64 = 1_500;
const CHUNK_LEN: u64 = 64;
/// Two data fragments and one parity: three positions a chunk, on servers `0, 1, 2`.
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };

type Position = (DServerId, FragmentId);

fn upload(n: u64) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

fn attempt(n: u64) -> AttemptId {
    AttemptId::new(format!("{:032x}", 0xa77e_0000_u64 + n)).unwrap()
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).unwrap()
}

/// A record's name as the audit spells it: printable ASCII as is, `\` doubled, any other byte
/// `\xNN` (`gc.rs`, `object_name`).
fn name(key: &[u8]) -> String {
    let mut name = String::new();
    for &byte in key {
        match byte {
            b'\\' => name.push_str(r"\\"),
            0x20..=0x7e => name.push(byte as char),
            _ => name.push_str(&format!("\\x{byte:02x}")),
        }
    }
    name
}

fn digest_of(n: u32) -> Digest {
    let mut bytes = [0x3c; 32];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    Digest::from_bytes(bytes)
}

fn chunk(id: ChunkId, placement: Vec<DServerId>) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: CHUNK_LEN,
        placement,
    }
}

/// `count` RS(2,1) chunks from id `first`, each on servers `0, 1, 2`.
fn chunks_from(first: ChunkId, count: u64) -> Vec<ChunkRef> {
    (0..count)
        .map(|i| chunk(first + ChunkId::from(i), vec![0, 1, 2]))
        .collect()
}

/// Every fragment position `chunks` names, in order.
fn positions(chunks: &[ChunkRef]) -> Vec<Position> {
    chunks
        .iter()
        .flat_map(|c| {
            c.fragments()
                .map(|(index, dserver)| (dserver, FragmentId { chunk: c.id, index }))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn mark_key((dserver, frag): Position) -> Vec<u8> {
    orphan_key(dserver, frag)
}

fn legacy(at: u64) -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(at))
}

fn structured(at: u64, event: &str) -> Bytes {
    encode_orphan_mark(&OrphanMark::structured(at, event).unwrap())
}

fn reclaiming(at: u64) -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(at).into_reclaiming())
}

/// The `part:` value of a part over `chunks` with `digest`, in the codec's own spelling.
fn part_value(chunks: &[ChunkRef], digest: Digest) -> Bytes {
    let len: u64 = chunks.iter().map(|c| c.len).sum();
    let record = format!(
        "{{\"chunks\":{},\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{COMMITTED_AT},\"session_epoch\":0}}",
        String::from_utf8(md::encode(&chunks).to_vec()).unwrap()
    );
    let decoded = decode_part_record(record.as_bytes()).expect("a canonical part");
    assert_eq!(md::encode(&decoded), record.as_bytes());
    Bytes::from(record)
}

/// The puts planting part `n` of `id` over `chunks`: its `part:` record and `psum:` summary.
fn plant_part(id: &UploadId, n: u32, chunks: &[ChunkRef]) -> Vec<(Vec<u8>, Bytes)> {
    let digest = digest_of(n);
    let summary = PartSummary {
        chunks: chunks.len() as u32,
        len: chunks.iter().map(|c| c.len).sum(),
        digest,
        committed_at_millis: COMMITTED_AT,
    };
    let psum = md::encode(&summary);
    assert_eq!(decode_part_summary(&psum).unwrap(), summary);
    vec![
        (part_key(id, part(n)), part_value(chunks, digest)),
        (psum_key(id, part(n)), psum),
    ]
}

/// A per-part `{chunks}` obligation's key for upload `n`, and its token's event.
fn chunks_obligation(n: u64, chunks: &[ChunkRef]) -> (Vec<u8>, Bytes, String) {
    let token = RetireToken::Session {
        upload_id: upload(n),
        epoch: 0,
        part: Some((part(1), attempt(n))),
    };
    let key = retire_key(RetireMode::Bytes, &token);
    let value = format!("{{\"chunks\":{}}}", name(&md::encode(&chunks)));
    let (_, _, payload) = decode_retire_obligation(&key, value.as_bytes()).expect("valid");
    assert_eq!(md::encode(&payload), value.as_bytes(), "canonical");
    (key, Bytes::from(value), token.to_string())
}

/// A publication's records obligation for upload `id`, owing part 1's `part:`/`psum:` records —
/// the `retire:records:` row a Complete installs for the part it published, under the epoch its
/// fence opened: its key and value.
fn records_obligation(id: &UploadId) -> (Vec<u8>, Bytes) {
    let token = RetireToken::Session {
        upload_id: id.clone(),
        epoch: 1,
        part: None,
    };
    let key = retire_key(RetireMode::Records, &token);
    let value = r#"{"parts":[[1,1]]}"#;
    let (mode, _, payload) = decode_retire_obligation(&key, value.as_bytes()).expect("valid");
    assert!(matches!(mode, RetireMode::Records));
    assert_eq!(md::encode(&payload), value.as_bytes(), "canonical");
    (key, Bytes::from(value))
}

/// A profile admitting eight sessions; Complete and the part commit read no other cap of it.
fn profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    md::decode(json.as_bytes()).expect("a legal profile")
}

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

/// A production Complete of `id` at `object`, naming `named`, publishing under `inode` when the
/// name is free and superseding the object there when it is not.
async fn complete_on(
    meta: &RedbMetadataStore,
    id: &UploadId,
    object: &str,
    named: &[u32],
    inode: InodeId,
) {
    let named: Vec<(u32, Digest)> = named.iter().map(|&n| (n, digest_of(n))).collect();
    complete_with(meta, id, object, &named, inode).await;
}

/// [`complete_on`], naming each part by the digest given: a planted part's is [`digest_of`], a
/// part the production `commit_part` wrote carries its content's.
async fn complete_with(
    meta: &RedbMetadataStore,
    id: &UploadId,
    object: &str,
    named: &[(u32, Digest)],
    inode: InodeId,
) {
    let list =
        NamedParts::new(named.iter().map(|&(n, digest)| (part(n), digest)).collect()).unwrap();
    let request = CompleteRequest {
        bucket: BUCKET,
        parent: ROOT,
        object,
        parts: &list,
        fenced_at_millis: 2_000,
        clock_source: "wall",
    };
    let publish = PublishRequest { fresh_inode: inode };
    let outcome = complete_upload(meta, id, &request, &publish, || 3_000).await;
    assert!(
        matches!(outcome, Ok(CompleteOutcome::Published(_))),
        "{outcome:?}"
    );
}

// ─────────────────────────────── the store ───────────────────────────────

/// Another writer's work, run on the inner store at a chosen instant of the cleanup's pass.
type Action = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// When an armed [`Action`] runs: before the cleanup's `nth` page (from 1) of a range under
/// `prefix`, before its first drop's commit, or before its marker commit.
#[derive(Clone, Debug, PartialEq, Eq)]
enum When {
    Page { prefix: Vec<u8>, nth: usize },
    Drop,
    Certify,
}

/// What one counted cleanup pass read: every key a read handed out, in order, and the keyed reads
/// that found nothing.
#[derive(Default, Debug)]
struct Counted {
    handed: Vec<Vec<u8>>,
    misses: usize,
}

/// `RedbMetadataStore` behind a wrapper that tells the cleanup's reads from the other legs' — the
/// cleanup is a step's last leg, and its first read of a record of its own is the lap record —
/// and can run another writer at an instant of the cleanup's pass, fault one keyed read or one of
/// the cleanup's page reads, and count the cleanup's reads.
struct Store {
    inner: Arc<RedbMetadataStore>,
    armed: Mutex<Option<(When, Action)>>,
    fired: AtomicBool,
    /// Set at the step's read of the lap record: every read after it is the cleanup's.
    in_cleanup: AtomicBool,
    pages: Mutex<HashMap<Vec<u8>, usize>>,
    /// Fail the next keyed read of this key, once.
    faulting: Mutex<Option<Vec<u8>>>,
    /// Fail the cleanup's next page read under this prefix, once.
    faulting_page: Mutex<Option<Vec<u8>>>,
    /// Count the cleanup's reads from its read of the marker on, when armed.
    counting: Mutex<Option<Counted>>,
    count_next: AtomicBool,
    /// Refuse every records step's commit ([`Rig::hold_records`]).
    holding_records: AtomicBool,
    /// The `retire:records:` obligations whose records step's commit is refused, by key
    /// ([`Rig::hold_records_of`]).
    held_obligations: Mutex<BTreeSet<Vec<u8>>>,
    /// Run this once, at the step's first read of `mpuctl` ([`Rig::at_the_reapers_check`]).
    at_mpuctl: Mutex<Option<Action>>,
    /// Run this once, at the next staged repair's adoption commit ([`Rig::before_the_adoption`]).
    before_adoption: Mutex<Option<Action>>,
    /// Whether the next staged repair's adoption commit fails with a store fault
    /// ([`Rig::fail_the_adoption`]).
    failing_adoption: AtomicBool,
}

impl Store {
    fn over(inner: RedbMetadataStore) -> Self {
        Self {
            inner: Arc::new(inner),
            armed: Mutex::new(None),
            fired: AtomicBool::new(false),
            in_cleanup: AtomicBool::new(false),
            pages: Mutex::new(HashMap::new()),
            faulting: Mutex::new(None),
            faulting_page: Mutex::new(None),
            counting: Mutex::new(None),
            count_next: AtomicBool::new(false),
            holding_records: AtomicBool::new(false),
            held_obligations: Mutex::new(BTreeSet::new()),
            at_mpuctl: Mutex::new(None),
            before_adoption: Mutex::new(None),
            failing_adoption: AtomicBool::new(false),
        }
    }

    /// A new step: nothing of the cleanup read yet.
    fn begin_step(&self) {
        self.in_cleanup.store(false, Ordering::SeqCst);
        self.pages.lock().unwrap().clear();
    }

    fn arm(&self, when: When, action: Action) {
        self.fired.store(false, Ordering::SeqCst);
        *self.armed.lock().unwrap() = Some((when, action));
    }

    fn fired(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }

    async fn fire(&self, now: &When) {
        let action = {
            let mut armed = self.armed.lock().unwrap();
            match armed.take() {
                Some((when, action)) if when == *now => Some(action),
                other => {
                    *armed = other;
                    None
                }
            }
        };
        if let Some(action) = action {
            action().await;
            self.fired.store(true, Ordering::SeqCst);
        }
    }

    fn hand_out(&self, key: &[u8]) {
        if let Some(counted) = self.counting.lock().unwrap().as_mut() {
            counted.handed.push(key.to_vec());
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

    async fn remove(&self, keys: Vec<Vec<u8>>) {
        let mut batch = WriteBatch::new();
        batch.deletes.extend(keys);
        assert_eq!(
            self.inner.commit(batch).await.unwrap(),
            CommitOutcome::Committed
        );
    }

    async fn value(&self, key: &[u8]) -> Option<Bytes> {
        self.inner.get(key).await.unwrap()
    }

    async fn under(&self, prefix: &[u8]) -> BTreeMap<Vec<u8>, Bytes> {
        under_on(&self.inner, prefix).await
    }
}

/// Every record of `meta` under `prefix`, straight from the backend.
async fn under_on(meta: &RedbMetadataStore, prefix: &[u8]) -> BTreeMap<Vec<u8>, Bytes> {
    let mut records = BTreeMap::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let (page, next) = meta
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

/// The records drain's exact deletes on `meta` for session `id`'s published parts: its `part:` and
/// `psum:` records (`retirement.rs`, `parts_step`) and the records obligation that owed them.
async fn retire_records_on(meta: &RedbMetadataStore, id: &UploadId) {
    let mut batch = WriteBatch::new();
    for prefix in [
        format!("part:{id}:"),
        format!("psum:{id}:"),
        format!("retire:records:s:{id}:"),
    ] {
        batch
            .deletes
            .extend(under_on(meta, prefix.as_bytes()).await.into_keys());
    }
    assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        if key == MARKER_KEY && self.count_next.swap(false, Ordering::SeqCst) {
            *self.counting.lock().unwrap() = Some(Counted::default());
        }
        if key == MPUCTL_KEY {
            // The reaper's profile check: after the step's reconstruction, before its cleanup.
            let action = self.at_mpuctl.lock().unwrap().take();
            if let Some(action) = action {
                action().await;
            }
        }
        if key == LAP_KEY {
            self.in_cleanup.store(true, Ordering::SeqCst);
        }
        let faulting = {
            let mut faulting = self.faulting.lock().unwrap();
            match faulting.as_deref() == Some(key) {
                true => faulting.take(),
                false => None,
            }
        };
        if faulting.is_some() {
            return Err("injected: the read of the cleanup's own record failed".into());
        }
        let value = self.inner.get(key).await?;
        match &value {
            Some(_) => self.hand_out(key),
            None => {
                if let Some(counted) = self.counting.lock().unwrap().as_mut() {
                    counted.misses += 1;
                }
            }
        }
        Ok(value)
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        let rows = self.inner.scan(prefix).await?;
        for (key, _) in &rows {
            self.hand_out(key);
        }
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        if self.in_cleanup.load(Ordering::SeqCst) {
            let armed = self
                .armed
                .lock()
                .unwrap()
                .as_ref()
                .map(|(when, _)| when.clone());
            if let Some(When::Page {
                prefix: watched,
                nth,
            }) = armed
            {
                if prefix.starts_with(&watched) {
                    let seen = {
                        let mut pages = self.pages.lock().unwrap();
                        let seen = pages.entry(watched.clone()).or_default();
                        *seen += 1;
                        *seen
                    };
                    if seen == nth {
                        self.fire(&When::Page {
                            prefix: watched,
                            nth,
                        })
                        .await;
                    }
                }
            }
            let faulting = {
                let mut faulting = self.faulting_page.lock().unwrap();
                match faulting
                    .as_deref()
                    .is_some_and(|under| prefix.starts_with(under))
                {
                    true => faulting.take(),
                    false => None,
                }
            };
            if faulting.is_some() {
                return Err("injected: a page read of the cleanup's failed".into());
            }
        }
        let (rows, next) = self.inner.scan_page(prefix, after, limit).await?;
        for (key, _) in &rows {
            self.hand_out(key);
        }
        Ok((rows, next))
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        // A records step's batch is the one that requires its `retire:records:` obligation's
        // exact bytes (`retirement.rs`, `visit`): refused, the drain holds that obligation as
        // `commit-failed` and its `part:`/`psum:` records stay.
        let records_step = batch
            .preconditions
            .iter()
            .any(|p| p.key.starts_with(b"retire:records:") && p.expected.is_some());
        if records_step && self.holding_records.load(Ordering::SeqCst) {
            return Err("injected: the records step's commit was refused".into());
        }
        let held = {
            let held = self.held_obligations.lock().unwrap();
            batch
                .preconditions
                .iter()
                .any(|p| p.expected.is_some() && held.contains(&p.key))
        };
        if held {
            return Err("injected: this obligation's records step was refused".into());
        }
        // A staged repair's adoption is the batch that rewrites a `part:` record and drains the
        // chunk's repair obligation or consumes a pre-mark it requires (`reconstruction/staged.rs`,
        // `repair`). One that rebuilt every fragment in place consumes no pre-mark — it wrote none
        // — so the drained obligation is what tells it apart from a part commit.
        let adoption = batch.puts.iter().any(|(key, _)| key.starts_with(b"part:"))
            && batch
                .deletes
                .iter()
                .any(|key| key.starts_with(b"orphan:") || key.starts_with(b"repair:"));
        if adoption {
            let action = self.before_adoption.lock().unwrap().take();
            if let Some(action) = action {
                action().await;
            }
            if self.failing_adoption.swap(false, Ordering::SeqCst) {
                return Err("injected: the adoption's commit failed".into());
            }
        }
        let cleanup_drop = batch.preconditions.iter().any(|p| p.key == LAP_KEY)
            && batch.deletes.iter().any(|key| key.starts_with(b"orphan:"));
        if cleanup_drop {
            self.fire(&When::Drop).await;
        }
        if batch.puts.iter().any(|(key, _)| key == MARKER_KEY) {
            self.fire(&When::Certify).await;
        }
        self.inner.commit(batch).await
    }
}

// ─────────────────────────────── the D servers ───────────────────────────────

/// In-process D servers addressed by id; each server's own view ([`Server`]) is what GC and
/// reconstruction list and delete through.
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

    fn holds(&self, (dserver, frag): Position) -> bool {
        let servers = self.0.lock().unwrap();
        servers
            .get(&dserver)
            .is_some_and(|held| held.contains_key(&frag))
    }

    fn take(&self, dserver: DServerId, frag: FragmentId) -> Option<Bytes> {
        let mut servers = self.0.lock().unwrap();
        servers
            .get_mut(&dserver)
            .and_then(|held| held.remove(&frag))
    }

    fn store_all(&self, chunks: &[ChunkRef]) {
        for (dserver, frag) in positions(chunks) {
            self.put(dserver, frag, Bytes::from(format!("{frag:?}")));
        }
    }

    fn ids(&self) -> Vec<DServerId> {
        self.0.lock().unwrap().keys().copied().collect()
    }

    fn servers(&self) -> Vec<Server> {
        self.ids()
            .into_iter()
            .map(|id| Server {
                id,
                fleet: self.clone(),
            })
            .collect()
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
        self.fleet.take(self.id, id);
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the audit seam ───────────────────────────────

/// The cleanup's audit events and GC's skip reasons, captured by a subscriber attached to each
/// pass's future.
#[derive(Clone, Default)]
struct Audit {
    cleanup: Arc<Mutex<Vec<HashMap<String, String>>>>,
    skips: Arc<Mutex<Vec<String>>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Audit {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = FieldText(HashMap::new());
        event.record(&mut fields);
        match event.metadata().target() {
            CLEANUP_AUDIT => self.cleanup.lock().unwrap().push(fields.0),
            GC_AUDIT if fields.0.get("action").map(String::as_str) == Some("skip") => {
                if let Some(reason) = fields.0.get("reason") {
                    self.skips.lock().unwrap().push(reason.clone());
                }
            }
            _ => {}
        }
    }
}

struct FieldText(HashMap<String, String>);

impl Visit for FieldText {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Audit {
    fn dispatch(&self) -> Dispatch {
        Dispatch::new(tracing_subscriber::registry().with(self.clone()))
    }

    /// The cleanup's events since the last call, and empties the capture.
    fn take(&self) -> Vec<HashMap<String, String>> {
        std::mem::take(&mut *self.cleanup.lock().unwrap())
    }

    /// GC's skip reasons since the last call, and empties the capture.
    fn take_skips(&self) -> Vec<String> {
        std::mem::take(&mut *self.skips.lock().unwrap())
    }
}

/// The cleanup's events whose action is `action`, naming `record`.
fn named<'e>(
    events: &'e [HashMap<String, String>],
    action: &str,
    record: &[u8],
) -> Vec<&'e HashMap<String, String>> {
    let record = name(record);
    events
        .iter()
        .filter(|event| {
            event.get("action").map(String::as_str) == Some(action)
                && event.get("record") == Some(&record)
        })
        .collect()
}

/// Whether any of `events` is the cleanup's block or unreadable record naming `record`.
fn blocked_on(events: &[HashMap<String, String>], record: &[u8]) -> bool {
    let record = name(record);
    events.iter().any(|event| {
        event.get("record") == Some(&record)
            && event
                .get("action")
                .is_some_and(|action| action != "drop-mark" && action != "malformed-orphan-key")
    })
}

/// Whether any of `events` is the cleanup dropping the mark at `position`.
fn dropped((dserver, frag): Position, events: &[HashMap<String, String>]) -> bool {
    events.iter().any(|event| {
        event.get("action").map(String::as_str) == Some("drop-mark")
            && event.get("dserver") == Some(&dserver.to_string())
            && event.get("chunk") == Some(&wyrd_traits::chunk_hex(frag.chunk))
            && event.get("index") == Some(&frag.index.to_string())
    })
}

// ─────────────────────────────── the rig ───────────────────────────────

/// One store, one fleet, one clock — the deployed loop's one time source — and the audit seam.
struct Rig {
    store: Store,
    fleet: Fleet,
    clock: ManualClock,
    audit: Audit,
    /// Whether the reaper's profile is other than the stored one: every step's reaper then
    /// refuses, and the session leg and the marking (`retire:bytes:`) drain do not run
    /// (`reconciliation.rs`, `reap`). The records drain still does.
    refusing: AtomicBool,
    /// Whether each step's reconstruction context places every D server in a failure domain of its
    /// own, which a staged repair needs to choose a destination ([`Rig::with_domains`]).
    domains: AtomicBool,
}

impl Rig {
    async fn new() -> Self {
        Self::over(RedbMetadataStore::in_memory().unwrap()).await
    }

    /// A rig whose backend pages hold at most `cap` rows.
    async fn capped(cap: usize) -> Self {
        Self::over(RedbMetadataStore::in_memory().unwrap().with_scan_cap(cap)).await
    }

    async fn over(backend: RedbMetadataStore) -> Self {
        let rig = Self {
            store: Store::over(backend),
            fleet: Fleet::serving(0..3),
            clock: ManualClock::new(T0),
            audit: Audit::default(),
            refusing: AtomicBool::new(false),
            domains: AtomicBool::new(false),
        };
        rig.store
            .plant(vec![(
                md::bucket_key(BUCKET),
                Bytes::from_static(BUCKET_RECORD),
            )])
            .await;
        rig
    }

    fn now(&self) -> u64 {
        self.clock.now_millis()
    }

    /// Hold the **marking** drain and the session leg off: the reaper refuses every step from
    /// here on. Its refusal is a profile other than the stored one, and none is stored before a
    /// first Create, so a caller makes a session before its step. A refusal does **not** hold the
    /// records drain — a refused step still retires a published upload's `part:`/`psum:` records
    /// — so a leg that needs those left in place holds it too ([`Rig::hold_records`]).
    fn hold_drain(&self, held: bool) {
        self.refusing.store(held, Ordering::SeqCst);
    }

    /// Hold the **records** drain off, whatever the reaper answers: the store refuses every
    /// records step's commit, so the drain holds each `retire:records:` obligation as
    /// `commit-failed` and leaves its `part:`/`psum:` records where they are — the hold
    /// `h_a_refused_commit_holds_its_obligation_only` pins (`tests/multipart_retirement_drain.rs`).
    fn hold_records(&self, held: bool) {
        self.store.holding_records.store(held, Ordering::SeqCst);
    }

    /// Hold the records drain off for the obligations at `keys` alone, the same way: each one's
    /// records step loses its commit, and every other obligation drains.
    fn hold_records_of(&self, keys: impl IntoIterator<Item = Vec<u8>>) {
        *self.store.held_obligations.lock().unwrap() = keys.into_iter().collect();
    }

    /// Register every D server in a failure domain of its own (`d<id>`) for every step from here
    /// on, as a deployed fleet is: the topology a staged repair chooses its destination from.
    fn with_domains(&self) {
        self.domains.store(true, Ordering::SeqCst);
    }

    /// The topology each step's reconstruction context carries.
    fn topology(&self) -> Topology {
        let mut topology = Topology::default();
        if self.domains.load(Ordering::SeqCst) {
            for server in self.fleet.ids() {
                topology.register(server, format!("d{server}"));
            }
        }
        topology
    }

    /// Run `action` once, inside the next step, at its first read of `mpuctl` — the reaper's
    /// profile check, which comes after the step's reconstruction and before its cleanup.
    fn at_the_reapers_check(&self, action: Action) {
        *self.store.at_mpuctl.lock().unwrap() = Some(action);
    }

    /// Run `action` once, inside a step's reconstruction, after a staged repair has committed its
    /// pre-mark batch and written the fragment and before its adoption commits.
    fn before_the_adoption(&self, action: Action) {
        *self.store.before_adoption.lock().unwrap() = Some(action);
    }

    /// Fail the next staged repair's adoption commit with a store fault, once: the fragment it
    /// wrote stays, and the session and the part record are as they were. A fragment rebuilt in
    /// place was written under no pre-mark (`reconstruction/staged.rs`, `repair`), so none stays.
    fn fail_the_adoption(&self) {
        self.store.failing_adoption.store(true, Ordering::SeqCst);
    }

    /// One step as the deployed loop runs it (`reaper_pass` with the reconstruction context): a
    /// fresh leadership term and contexts, `now_millis` and the contexts' clock one source.
    async fn step(&self) -> Result<Reconciled, ReconcileError> {
        self.store.begin_step();
        let refusing = self.refusing.load(Ordering::SeqCst);
        step_in(
            &self.store,
            &self.fleet,
            &self.clock,
            refusing,
            &self.topology(),
        )
        .with_subscriber(self.audit.dispatch())
        .await
    }

    /// One step as [`Rig::step`] runs it, under the audit capture **and** the real metrics bridge
    /// (`DurabilityTelemetry`, the one `wyrd custodian` installs): its outcome, and the Prometheus
    /// surface once it has ended — what an operator's scrape reads after that step.
    async fn step_exported(&self) -> (Result<Reconciled, ReconcileError>, String) {
        let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).unwrap();
        let bridge = Dispatch::new(
            tracing_subscriber::registry()
                .with(self.audit.clone())
                .with(telemetry.metrics_layer()),
        );
        // A second dispatcher stays registered while the step runs. With one alone, `tracing`
        // settles a callsite's interest by the default of whichever thread reaches it first, so
        // the counters' callsites would depend on what the other legs' threads were doing.
        let _second = Dispatch::new(tracing_subscriber::registry());
        self.store.begin_step();
        let refusing = self.refusing.load(Ordering::SeqCst);
        let topology = self.topology();
        let outcome = step_in(&self.store, &self.fleet, &self.clock, refusing, &topology)
            .with_subscriber(bridge)
            .await;
        telemetry.flush().unwrap();
        (outcome, telemetry.gather_prometheus().unwrap())
    }

    /// One GC pass over the whole fleet at the clock's reading.
    async fn gc(&self) -> Reconciled {
        self.store.begin_step();
        let (zone, custodian) = elect().await;
        let servers = self.fleet.servers();
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
            .iter()
            .map(|s| (s.id, s as &dyn ChunkStore))
            .collect();
        let ctx = GcContext {
            meta: &self.store,
            fleet: &fleet,
            grace_window_millis: GRACE,
            expired_pending: ExpiredPendingPolicy::Defer,
            observation_clock: None,
            profile: profile(),
        };
        let now = self.now();
        reconcile_step(&zone, &custodian, Some(&ctx), None, None, None, None, now)
            .with_subscriber(self.audit.dispatch())
            .await
            .expect("the GC pass never fails")
    }

    /// GC-only passes "before the drain": the clock past every stale stamp's grace, and twice.
    async fn gc_before_the_drain(&self) {
        for _ in 0..2 {
            self.gc().await;
        }
    }

    /// The stored marker as `(fence, certified_at)`, read through its key and spelling.
    async fn marker(&self) -> Option<(String, u64)> {
        let stored = self.store.value(MARKER_KEY).await?;
        let text = String::from_utf8(stored.to_vec()).expect("an ASCII marker");
        let (fence, certified) = text
            .strip_prefix("fence=")
            .and_then(|rest| rest.split_once(" certified_at="))
            .unwrap_or_else(|| panic!("a marker spelled as the gate reads it: {text:?}"));
        Some((
            fence.to_owned(),
            certified.parse().expect("a decimal instant"),
        ))
    }

    /// Steps until the marker is written, at most `max`; the number taken.
    async fn certify(&self, max: usize) -> usize {
        for steps in 1..=max {
            self.step().await.expect("the step never fails");
            if self.marker().await.is_some() {
                return steps;
            }
        }
        panic!("no marker within {max} steps: {:?}", self.audit.take())
    }

    /// Write a flat RS(2,1) object `object` under `inode` through the write path, its fragments on
    /// the fleet: `count` chunks from id `first`.
    async fn object(
        &self,
        object: &str,
        inode: InodeId,
        first: ChunkId,
        count: u64,
    ) -> Vec<ChunkRef> {
        let mut next = first;
        let data = vec![7_u8; 4 * count as usize];
        let plan = plan_write(&data, 4, RS21, || {
            let id = next;
            next += 1;
            id
        })
        .unwrap();
        intent(&*self.store.inner, &plan, self.now() + GRACE)
            .await
            .unwrap();
        write_fragments(&self.fleet, &plan).await.unwrap();
        let landed = commit_create(
            &*self.store.inner,
            None,
            ROOT,
            object,
            inode,
            &plan,
            self.now(),
        )
        .await
        .unwrap();
        assert_eq!(landed, CommitOutcome::Committed, "{object}");
        release(&*self.store.inner, &plan).await.unwrap();
        plan.chunk_refs()
    }

    /// The production inline unlink of `object`, its fragments marked at `at`.
    async fn unlink(&self, object: &str, at: u64) {
        let unlinked = md::unlink(&*self.store.inner, None, ROOT, object, at)
            .await
            .unwrap()
            .expect("the object existed");
        assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    }

    /// A session made by Create, numbered `n`, targeting `object`.
    async fn session(&self, n: u64, object: &str) -> UploadId {
        let request = CreateRequest {
            bucket: BUCKET,
            parent: ROOT,
            object,
            content_type: None,
            created_at_millis: 1_000,
            clock_source: "wall",
        };
        let nonce = SegmentNonce::new(format!("{:032x}", 0x5e60_0000 + n)).unwrap();
        let created = create_session(
            &*self.store.inner,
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

    /// Plant `parts` of `id`, their fragments on the fleet.
    async fn plant_parts(&self, id: &UploadId, parts: &[(u32, Vec<ChunkRef>)]) {
        let mut puts = Vec::new();
        for (n, chunks) in parts {
            puts.extend(plant_part(id, *n, chunks));
            self.fleet.store_all(chunks);
        }
        self.store.plant(puts).await;
    }

    async fn complete(&self, id: &UploadId, object: &str, named: &[u32], inode: InodeId) {
        complete_on(&self.store.inner, id, object, named, inode).await;
    }

    /// Part `n` of `id`, one RS(2,1) chunk with id `chunk`, staged and committed by the production
    /// `stage_part` and `commit_part`: its fragments are real erasure-coded shards on the fleet,
    /// one D server each. The chunk as its `part:` record names it, and the part's digest.
    async fn commit_staged_part(
        &self,
        id: &UploadId,
        n: u32,
        chunk: ChunkId,
    ) -> (ChunkRef, Digest) {
        let mut topology = Topology::default();
        for server in self.fleet.ids() {
            topology.register(server, format!("d{server}"));
        }
        let attempt_id = attempt(u64::from(n));
        let request = StageRequest {
            upload_id: id,
            part_number: part(n),
            attempt_id: &attempt_id,
            max_inflight_parts: MAX_INFLIGHT_PARTS,
            lease_ttl_millis: 10_000,
            chunk_size: 32,
            scheme: RS21,
            topology: &topology,
            write_window_millis: 3_000,
            max_part_chunks: MAX_PART_CHUNKS,
            body_idle_millis: 1_000_000,
        };
        let mut runtime = Staging {
            clock: self.clock.clone(),
            next_chunk: chunk - 1,
        };
        let body: StoreResult<Bytes> = Ok(Bytes::from(vec![n as u8; 24]));
        let staged = stage_part(
            &*self.store.inner,
            &self.fleet,
            &mut runtime,
            &request,
            stream::iter(vec![body]),
        )
        .await;
        let Ok(StageOutcome::Staged(staged)) = staged else {
            panic!("part {n} stages: {staged:?}")
        };
        let chunks = staged.chunks().to_vec();
        assert_eq!(chunks.len(), 1, "one chunk a part");
        assert_eq!(chunks[0].id, chunk);
        let committed = commit_part(&*self.store.inner, &runtime, *staged).await;
        let Ok(UploadPartOutcome::Committed { digest, .. }) = committed else {
            panic!("part {n} commits: {committed:?}")
        };
        (chunks[0].clone(), digest)
    }

    /// The records drain's exact deletes for session `id`'s published parts: its `part:` and
    /// `psum:` records (`retirement.rs`, `parts_step`) and the records obligation that owed them.
    async fn retire_records(&self, id: &UploadId) {
        retire_records_on(&self.store.inner, id).await;
    }

    /// Session `n`'s Complete over two parts of 100 chunks each from `first`: a **segmented** root
    /// at `object`, its records drain done by its exact deletes. The chunks, and the root's group.
    async fn publish_segmented(
        &self,
        n: u64,
        object: &str,
        inode: InodeId,
        first: ChunkId,
    ) -> (Vec<ChunkRef>, SegmentGroup) {
        let id = self.session(n, object).await;
        let parts = vec![
            (1, chunks_from(first, 100)),
            (2, chunks_from(first + 100, 100)),
        ];
        self.plant_parts(&id, &parts).await;
        self.complete(&id, object, &[1, 2], inode).await;
        self.retire_records(&id).await;
        let root = self.root(inode).await;
        let ChunkMap::Segmented(map) = &root.chunk_map else {
            panic!("a segmented root");
        };
        let chunks = parts.into_iter().flat_map(|(_, chunks)| chunks).collect();
        (chunks, map.group().clone())
    }

    /// Supersede the object at `object` with session `n`'s one-chunk part, by the production
    /// Complete: the generation obligation's key.
    async fn supersede(&self, n: u64, object: &str, inode: InodeId, id: ChunkId) -> Vec<u8> {
        let before = self.store.under(b"retire:bytes:g:").await;
        let session = self.session(n, object).await;
        self.plant_parts(&session, &[(1, chunks_from(id, 1))]).await;
        self.complete(&session, object, &[1], inode).await;
        let after = self.store.under(b"retire:bytes:g:").await;
        let installed: Vec<_> = after
            .keys()
            .filter(|key| !before.contains_key(*key))
            .collect();
        assert_eq!(installed.len(), 1, "the superseded generation's obligation");
        installed[0].clone()
    }

    /// Damage the flat `{generation}` obligation at `key` as an older build's Complete left it
    /// over a damaged prior: its first chunk's copied placement one D server short (`[0, 1, 2]`
    /// to `[0, 1]`). A Complete now refuses such a prior before installing anything (#1085), so
    /// the state is planted over a sound supersede, in the codec's own spelling.
    async fn damage_copied_placement(&self, key: &[u8]) {
        let installed = self.store.value(key).await.expect("the obligation");
        let text = String::from_utf8(installed.to_vec()).unwrap();
        let damaged = text.replacen("\"placement\":[0,1,2]}", "\"placement\":[0,1]}", 1);
        assert_ne!(damaged, text, "a full placement to shorten: {text}");
        let (_, _, payload) =
            decode_retire_obligation(key, damaged.as_bytes()).expect("a valid obligation");
        assert_eq!(md::encode(&payload), damaged.as_bytes(), "canonical");
        self.store
            .plant(vec![(key.to_vec(), Bytes::from(damaged))])
            .await;
    }

    async fn root(&self, inode: InodeId) -> InodeRecord {
        md::decode(&self.store.value(&md::inode_key(inode)).await.unwrap()).unwrap()
    }

    async fn mark(&self, position: Position) -> Option<Bytes> {
        self.store.value(&mark_key(position)).await
    }

    async fn plant_mark(&self, position: Position, value: Bytes) {
        self.store.plant(vec![(mark_key(position), value)]).await;
    }

    fn assert_kept(&self, positions: &[Position]) {
        for &position in positions {
            assert!(self.fleet.holds(position), "{position:?} was reclaimed");
        }
    }

    fn assert_gone(&self, positions: &[Position]) {
        for &position in positions {
            assert!(!self.fleet.holds(position), "{position:?} survived");
        }
    }

    /// Full passes — a step, then a GC pass — the clock advancing `advance` after each, until every
    /// position of `watched` is gone, at most `max` of them. No watched fragment is ever gone
    /// before the grace of the last mark seen on it, nor before `floor`, nor without a marker one
    /// grace old. The passes taken.
    async fn full_passes_until_gone(
        &self,
        watched: &[Position],
        advance: u64,
        max: usize,
        floor: u64,
    ) -> usize {
        let mut stamps: HashMap<Position, u64> = HashMap::new();
        for passes in 1..=max {
            self.step().await.expect("the step never fails");
            for &position in watched {
                if let Some(stored) = self.mark(position).await {
                    if let Ok(mark) = decode_orphan_mark(&stored) {
                        stamps.insert(position, mark.orphaned_at_millis());
                    }
                }
            }
            let held: Vec<Position> = watched
                .iter()
                .copied()
                .filter(|&p| self.fleet.holds(p))
                .collect();
            self.gc().await;
            let now = self.now();
            for position in held.iter().copied().filter(|&p| !self.fleet.holds(p)) {
                let stamp = stamps
                    .get(&position)
                    .unwrap_or_else(|| panic!("{position:?} reclaimed with no mark ever seen"));
                assert!(
                    now >= stamp + GRACE,
                    "{position:?} reclaimed at {now}, marked {stamp}"
                );
                assert!(
                    now >= floor,
                    "{position:?} reclaimed at {now}, before {floor}"
                );
                let (_, certified) = self.marker().await.expect("reclaimed only under a marker");
                assert!(
                    now >= certified + GRACE,
                    "{position:?} reclaimed at {now}, certified {certified}"
                );
            }
            if watched.iter().all(|&p| !self.fleet.holds(p)) {
                return passes;
            }
            self.clock.advance(advance);
        }
        panic!("{watched:?} not all gone within {max} full passes")
    }
}

/// One step as the deployed loop runs it over `meta` (`reaper_pass` with the reconstruction
/// context): a fresh leadership term and contexts, `now_millis` and the contexts' clock one
/// source. `refusing` sizes the reaper for a profile other than the stored one.
async fn step_over(
    meta: &dyn MetadataStore,
    fleet: &Fleet,
    clock: &ManualClock,
    refusing: bool,
) -> Result<Reconciled, ReconcileError> {
    step_in(meta, fleet, clock, refusing, &Topology::default()).await
}

/// [`step_over`], its reconstruction context carrying `topology`.
async fn step_in(
    meta: &dyn MetadataStore,
    fleet: &Fleet,
    clock: &ManualClock,
    refusing: bool,
    topology: &Topology,
) -> Result<Reconciled, ReconcileError> {
    let (zone, custodian) = elect().await;
    let servers = fleet.servers();
    let fleet: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .map(|s| (s.id, s as &dyn ChunkStore))
        .collect();
    let mut policy = ReaperPolicy::default();
    if !refusing {
        policy.profile = profile();
    }
    let ctx = ReconstructionContext {
        meta,
        fleet: &fleet,
        topology,
        unreachable: &[],
        clock,
        staged_write_window_millis: W_WRITE_MILLIS,
        operator_fleet_size: fleet.len(),
        tombstone: policy.tombstone(),
    };
    let reaper = ReaperContext {
        meta,
        clock,
        clock_source: "wall",
        policy: &policy,
    };
    let now = clock.now_millis();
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
}

/// The production overwrite of `inode` on `meta` with one chunk `id`, written to `fleet` and
/// stamped `at` as both gateway PUT paths stamp theirs: an overwrite with no time over a version
/// that has one — a Complete's — is refused (`metadata::overwrite_modified`).
async fn overwrite_on(
    meta: &RedbMetadataStore,
    fleet: &Fleet,
    inode: InodeId,
    id: ChunkId,
    at: u64,
) {
    let prior: InodeRecord =
        md::decode(&meta.get(&md::inode_key(inode)).await.unwrap().unwrap()).unwrap();
    let mut plan = plan_write(b"abcd", 4, RS21, || id).unwrap();
    plan.object_meta.modified = Some(at);
    intent(meta, &plan, at + GRACE).await.unwrap();
    write_fragments(fleet, &plan).await.unwrap();
    let landed = commit_overwrite(meta, None, inode, &prior, &plan, at)
        .await
        .unwrap();
    assert_eq!(landed, CommitOutcome::Committed);
    release(meta, &plan).await.unwrap();
}

async fn elect() -> (FencedZone, Custodian) {
    let coord = MemCoordination::new();
    let custodian = Custodian::elect(&coord, "zone-orphan-identity")
        .await
        .expect("leader election over the in-memory coordination seam");
    let mut zone = FencedZone::new();
    zone.install(custodian.leadership());
    (zone, custodian)
}

/// The production post-restore pass over `meta` and `fleet`, at `now`.
async fn restore_on(meta: &RedbMetadataStore, fleet: &Fleet, now: u64) {
    let servers = fleet.servers();
    let listed: Vec<(DServerId, &dyn ChunkStore)> = servers
        .iter()
        .map(|s| (s.id, s as &dyn ChunkStore))
        .collect();
    let ctx = GcContext {
        meta,
        fleet: &listed,
        grace_window_millis: GRACE,
        expired_pending: ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: profile(),
    };
    reconcile_after_restore(&ctx, now)
        .await
        .expect("the post-restore pass runs");
}

// ─────────────────────────────── (G) the gate ───────────────────────────────

/// **(G1)** With no valid marker, GC reclaims no marked fragment, whatever the mark's age or shape:
/// a stale legacy mark, a structured mark whose obligation is gone, a `reclaiming` mark and a
/// production unlink's mark past its grace all hold their fragments, each skipped as unproven.
#[tokio::test]
async fn g1_with_no_valid_marker_gc_reclaims_no_marked_fragment() {
    let rig = Rig::new().await;
    let stale = chunks_from(1_000, 1);
    rig.fleet.store_all(&stale);
    let at = positions(&stale);
    rig.plant_mark(at[0], legacy(STALE)).await;
    rig.plant_mark(at[1], structured(STALE, "g:99:1")).await;
    rig.plant_mark(at[2], reclaiming(STALE)).await;
    let unlinked = rig.object("photos/g1", 11, 1_100, 1).await;
    rig.unlink("photos/g1", T0).await;
    rig.clock.advance(GRACE);

    for _ in 0..2 {
        let answered = rig.gc().await;
        rig.assert_kept(&at);
        rig.assert_kept(&positions(&unlinked));
        assert_eq!(
            answered,
            Reconciled::Partial,
            "held marks are due, not converged"
        );
    }
    let skips = rig.audit.take_skips();
    assert_eq!(
        skips.iter().filter(|reason| *reason == UNPROVEN).count(),
        2 * 6,
        "every marked fragment held as unproven, every pass: {skips:?}"
    );
    assert_eq!(rig.marker().await, None, "GC writes no marker");
}

/// (G2) Session `n`'s supersede of a committed object at `object`, one of whose fragments carries a
/// stale mark: GC-only passes before the drain reclaim none of the prior's fragments; full passes
/// then write the marker and drain the obligation, and GC reclaims each prior fragment only after
/// the grace its drain mark starts — all gone at the end — while the new generation stays.
async fn g2_supersede_over_a_stale_mark(
    rig: &Rig,
    prior: &[Position],
    object: &str,
    inode: InodeId,
    n: u64,
) {
    rig.plant_mark(prior[0], legacy(STALE)).await;
    let key = rig
        .supersede(n, object, inode, 9_000_000 + ChunkId::from(n))
        .await;
    let superseded_at = rig.now();
    rig.gc_before_the_drain().await;
    rig.assert_kept(prior);
    assert!(
        rig.store.value(&key).await.is_some(),
        "the drain has not run"
    );

    let passes = rig
        .full_passes_until_gone(prior, GRACE / 2, 12, superseded_at + GRACE)
        .await;
    assert!(passes <= 6, "{passes} full passes");
    assert!(rig.marker().await.is_some(), "the cleanup wrote the marker");
    assert!(rig.store.value(&key).await.is_none(), "the drain completed");
    rig.assert_kept(&positions(&chunks_from(9_000_000 + ChunkId::from(n), 1)));
}

/// **(G2)** The base's live gap, flat: a committed flat object, one of whose fragments carries a
/// stale mark, superseded by the production Complete.
#[tokio::test]
async fn g2_a_complete_over_a_flat_object_with_a_stale_mark_reclaims_only_after_its_drain() {
    let rig = Rig::new().await;
    let prior = rig.object("photos/g2", 20, 2_000, 2).await;
    g2_supersede_over_a_stale_mark(&rig, &positions(&prior), "photos/g2", 20, 1).await;
}

/// **(G2)** The same over a segmented prior published by the production Complete.
#[tokio::test]
async fn g2_a_complete_over_a_segmented_object_with_a_stale_mark_reclaims_only_after_its_drain() {
    let rig = Rig::new().await;
    let (prior, _) = rig.publish_segmented(1, "photos/g2s", 30, 3_000).await;
    g2_supersede_over_a_stale_mark(&rig, &positions(&prior), "photos/g2s", 30, 2).await;
}

/// **(G3)** With a valid marker present and the clock one grace window past its certification,
/// GC's keyed lookup works as on the base: a production unlink's marks are reclaimed past their
/// grace, and a structured mark whose obligation is still present holds as `draining-retirement`.
#[tokio::test]
async fn g3_a_valid_marker_one_grace_old_leaves_the_keyed_lookup_as_it_was() {
    let rig = Rig::new().await;
    assert_eq!(
        rig.certify(2).await,
        1,
        "an empty ledger certifies in one step"
    );
    let (fence, certified) = rig.marker().await.unwrap();
    assert_eq!((fence.as_str(), certified), ("none", T0));

    let unlinked = positions(&rig.object("photos/g3", 40, 4_000, 1).await);
    rig.unlink("photos/g3", rig.now()).await;
    let owed = chunks_from(4_100, 1);
    rig.fleet.store_all(&owed);
    let (key, value, event) = chunks_obligation(5, &owed);
    rig.store.plant(vec![(key, value)]).await;
    for &position in &positions(&owed) {
        rig.plant_mark(position, structured(STALE, &event)).await;
    }

    rig.clock.advance(GRACE - 1);
    rig.gc().await;
    rig.assert_kept(&unlinked);
    rig.audit.take_skips();
    rig.clock.advance(1);
    assert_eq!(rig.gc().await, Reconciled::Changed);
    rig.assert_gone(&unlinked);
    rig.assert_kept(&positions(&owed));
    let skips = rig.audit.take_skips();
    assert!(!skips.iter().any(|reason| reason == UNPROVEN), "{skips:?}");
    assert_eq!(
        skips
            .iter()
            .filter(|reason| *reason == "draining-retirement")
            .count(),
        3
    );
}

/// **(G4)** A marker certified while the loop clock ran ahead does not hold the gate shut once
/// the clock is set back. A lap certifies at a jumped clock, so its marker names an instant the
/// corrected clock will not reach for a thousand grace windows; an object is then unlinked. The
/// cleanup sees the marker's instant ahead of its clock by more than the skew budget, names it,
/// and walks again; the new marker names the corrected clock, and GC reclaims the unlinked
/// fragments one grace window from then, never earlier.
#[tokio::test]
async fn g4_a_marker_certified_ahead_of_the_clock_is_walked_again() {
    let rig = Rig::new().await;
    let doomed = positions(&rig.object("photos/g4", 530, 53_000, 1).await);
    rig.clock.set(T0 + 1_000 * GRACE);
    rig.certify(2).await;
    let (_, ahead) = rig.marker().await.unwrap();
    assert!(ahead >= T0 + 1_000 * GRACE, "certified at the jumped clock");

    rig.clock.set(T0);
    rig.audit.take();
    rig.unlink("photos/g4", rig.now()).await;
    rig.full_passes_until_gone(&doomed, GRACE / 2, 6, T0 + GRACE)
        .await;
    let (_, certified) = rig.marker().await.unwrap();
    assert!(
        certified < T0 + GRACE,
        "walked again on the corrected clock: {certified}"
    );
    let events = rig.audit.take();
    assert!(
        events
            .iter()
            .any(|e| e.get("action").map(String::as_str) == Some("marker-ahead-of-clock")),
        "the marker ahead of the clock is named: {events:?}"
    );
}

// ─────────────────────────────── (V) the proof after certification ───────────────────────────────

/// Full passes — a step, then a GC pass — until the marker is written, at most `max`: the marker's
/// stored bytes.
async fn full_passes_until_certified(rig: &Rig, max: usize) -> Bytes {
    for _ in 0..max {
        rig.step().await.expect("the step never fails");
        rig.gc().await;
        if let Some(marker) = rig.store.value(MARKER_KEY).await {
            return marker;
        }
    }
    panic!("no marker within {max} full passes: {:?}", rig.audit.take())
}

/// How a (V1) run loses its in-place adoption.
#[derive(Clone, Copy, Debug)]
enum LostBy {
    /// The test store's fault on the adoption commit, for two fragments of the chunk, one after
    /// the other — the iteration-9 probe (#1083).
    Fault,
    /// A production Complete publishing the part between the write and the adoption, for one
    /// fragment.
    Publication,
}

/// (V1) One run, on production paths only and with no mark planted. Nothing re-walks the ledger
/// once the marker is valid, so the marker stays true only while no writer leaves a mark on a
/// position a placement still names. This run drives the writer that once did: the staged
/// re-place rebuilding a fragment in place (`reconstruction/staged.rs`, `repair`).
///
/// 1. Full passes until the marker is written; then one grace window.
/// 2. An `Open` upload's part, staged and committed by the production `stage_part` and
///    `commit_part`, loses a fragment of its RS(2,1) chunk from a server that is still up, and
///    scrub's repair obligation is queued. The reaper refuses from here on: it ends no upload, and
///    later it holds the marking drain.
/// 3. A step's reconstruction rebuilds the fragment in place, and its adoption is lost — by the
///    store's fault, or by a Complete that publishes the part first.
/// 4. The next step finds the chunk whole and drains the repair: **no `orphan:` key at any
///    position of the part's placement**, and the marker and the fence record as they were.
/// 5. The part is published (where step 3 did not), and steps run until the records drain has
///    retired its `part:`/`psum:` records.
/// 6. Twice the grace window later, a production Complete supersedes the object.
/// 7. GC-only passes before the marking drain, at the supersede's instant and one millisecond
///    before its grace ends, reclaim **no fragment** of the superseded generation. Then the
///    refusal ends: the drain marks every position under the obligation's token, and GC reclaims
///    each fragment no earlier than that mark's grace.
async fn v1_run(lost_by: LostBy) {
    let label = format!("{lost_by:?}");
    let (object, inode) = ("photos/v1", 110);
    let rig = Rig::new().await;
    rig.with_domains();

    // 1. Certified, then one grace window: the gate is open from here on.
    let marker = full_passes_until_certified(&rig, 2).await;
    let fence = rig.store.value(FENCE_KEY).await;
    rig.clock.advance(GRACE);

    // 2. A committed part of an `Open` upload; the reaper refuses from here on.
    let id = rig.session(1, object).await;
    let (chunk, digest) = rig.commit_staged_part(&id, 1, 11_000).await;
    let at = positions(std::slice::from_ref(&chunk));
    rig.hold_drain(true);

    let lost: &[Position] = match lost_by {
        LostBy::Fault => &[at[2], at[1]],
        LostBy::Publication => &[at[2]],
    };
    let queued = wyrd_core::repair::repair_key(chunk.id);
    for &gone in lost {
        assert!(
            rig.fleet.take(gone.0, gone.1).is_some(),
            "{label}: the fragment was there to lose"
        );
        enqueue_repair(&*rig.store.inner, chunk.id, "scrub")
            .await
            .expect("scrub's obligation is queued");

        // 3. The in-place rebuild's adoption is lost.
        match lost_by {
            LostBy::Fault => {
                rig.fail_the_adoption();
                let fault = rig.step().await.expect_err("the adoption's fault");
                assert!(fault.to_string().contains("injected"), "{label}: {fault}");
            }
            LostBy::Publication => {
                let (meta, fleet, session) =
                    (rig.store.inner.clone(), rig.fleet.clone(), id.clone());
                rig.before_the_adoption(Box::new(move || {
                    Box::pin(async move {
                        assert!(
                            fleet.holds(gone),
                            "the fragment is written before the adoption"
                        );
                        complete_with(&meta, &session, object, &[(1, digest)], inode).await;
                    })
                }));
                assert_eq!(
                    rig.step().await.unwrap(),
                    Reconciled::Blocked,
                    "{label}: the reaper refuses"
                );
                assert!(
                    rig.store.value(&md::inode_key(inode)).await.is_some(),
                    "{label}: the Complete published the part"
                );
            }
        }
        assert!(
            rig.fleet.holds(gone),
            "{label}: the fragment was rebuilt in place"
        );
        assert!(
            rig.store.value(&queued).await.is_some(),
            "{label}: the adoption was lost, so the obligation stays queued"
        );

        // 4. Whole again: the repair drains, and no mark is left anywhere on the placement.
        assert_eq!(
            rig.step().await.unwrap(),
            Reconciled::Blocked,
            "{label}: the reaper refuses"
        );
        assert_eq!(
            rig.store.value(&queued).await,
            None,
            "{label}: at full redundancy, the obligation drained"
        );
        for &position in &at {
            let left = rig.mark(position).await;
            assert_eq!(
                left,
                None,
                "{label}: the lost in-place adoption left a mark at {position:?}: {:?}",
                left.as_deref().map(decode_orphan_mark)
            );
        }
        assert_eq!(
            rig.store.value(MARKER_KEY).await,
            Some(marker.clone()),
            "{label}: the marker is as it was written"
        );
        assert_eq!(
            rig.store.value(FENCE_KEY).await,
            fence,
            "{label}: under the fence generation it names"
        );
        rig.clock.advance(GRACE);
    }

    // 5. Published, and its records retired by the records drain under the refusal.
    if matches!(lost_by, LostBy::Fault) {
        complete_with(&rig.store.inner, &id, object, &[(1, digest)], inode).await;
    }
    let records = [part_key(&id, part(1)), psum_key(&id, part(1))];
    let mut steps = 0;
    while rig.store.value(&records[0]).await.is_some()
        || rig.store.value(&records[1]).await.is_some()
    {
        steps += 1;
        assert!(
            steps <= 3,
            "{label}: the records drain retires the part's records"
        );
        rig.step().await.expect("the step never fails");
    }
    assert!(
        rig.store.under(b"retire:bytes:").await.is_empty(),
        "{label}: nothing owes the part's bytes before the supersede"
    );

    // 6. Twice the grace window on, a production Complete supersedes the object.
    rig.clock.advance(2 * GRACE);
    let superseding = rig.session(2, object).await;
    let (_, by) = rig.commit_staged_part(&superseding, 1, 11_100).await;
    let superseded_at = rig.now();
    complete_with(&rig.store.inner, &superseding, object, &[(1, by)], inode).await;
    let owing = rig.store.under(b"retire:bytes:").await;
    assert_eq!(
        owing.len(),
        1,
        "{label}: the superseded generation's obligation"
    );
    let token = name(&owing.keys().next().expect("the obligation")["retire:bytes:".len()..]);
    assert!(token.starts_with("g:"), "{label}: {token}");

    // 7. GC before the marking drain, inside the supersede's grace: nothing reclaimed.
    for at_ms in [superseded_at, superseded_at + GRACE - 1] {
        rig.clock.advance(at_ms - rig.now());
        rig.gc_before_the_drain().await;
        let reclaimed: Vec<Position> = at
            .iter()
            .copied()
            .filter(|&position| !rig.fleet.holds(position))
            .collect();
        assert!(
            reclaimed.is_empty(),
            "{label}: reclaimed {reclaimed:?} at {at_ms}, inside the grace of the supersede at \
             {superseded_at}; {} of 3 fragments left of a k=2 chunk",
            3 - reclaimed.len()
        );
    }

    // The refusal ends: the drain marks every position, and GC waits out that mark's grace.
    rig.hold_drain(false);
    let drained_at = rig.now();
    rig.step().await.expect("the step never fails");
    for &position in &at {
        let mark = rig.mark(position).await;
        let mark = mark.unwrap_or_else(|| panic!("{label}: the drain marks {position:?}"));
        let mark = decode_orphan_mark(&mark).expect("the drain's mark");
        assert_eq!(mark.event(), Some(token.as_str()), "{label}: {position:?}");
        assert!(
            mark.orphaned_at_millis() >= drained_at,
            "{label}: a fresh mark at {position:?}: {mark:?}"
        );
    }
    rig.gc().await;
    rig.assert_kept(&at);
    rig.full_passes_until_gone(&at, GRACE / 2, 12, drained_at + GRACE)
        .await;
}

/// **(V1)** A lost in-place adoption after certification leaves nothing GC can misjudge: the
/// adoption faulted, for two fragments of the chunk one after the other (the iteration-9 probe).
#[tokio::test]
async fn v1_a_lost_in_place_adoption_after_certification_leaves_no_mark_by_a_fault() {
    v1_run(LostBy::Fault).await;
}

/// **(V1)** The same, the adoption lost to a production Complete that published the part between
/// the write and the adoption.
#[tokio::test]
async fn v1_a_lost_in_place_adoption_after_certification_leaves_no_mark_by_a_publication() {
    v1_run(LostBy::Publication).await;
}

/// The steps within which (V2) writes the marker, the step whose adoption is lost included.
const V2_STEPS: usize = 3;

/// **(V2)** A lost in-place adoption holds no lap. This replaces #1083 iteration 9's leg for an
/// `Open` upload's residual mark, which a staged in-place rebuild no longer leaves.
///
/// 1. Before certification, with the reaper refusing — so nothing ends the upload — an `Open`
///    upload's fragment lost from a live server is rebuilt in place, and the adoption commit
///    fails with a store fault. The upload stays `Open`.
/// 2. A plain object is committed and unlinked.
/// 3. Full passes, the clock advancing one grace window after each: the marker is written within
///    [`V2_STEPS`] steps; the plain object's fragments are reclaimed no earlier than their marks'
///    grace nor the marker's certification plus one grace window; and the part's fragments, and
///    its session record, are kept.
#[tokio::test]
async fn v2_a_lost_in_place_adoption_holds_no_lap() {
    let rig = Rig::new().await;
    rig.with_domains();
    let id = rig.session(1, "photos/v2").await;
    let (chunk, _) = rig.commit_staged_part(&id, 1, 12_000).await;
    let at = positions(std::slice::from_ref(&chunk));
    let record = part_key(&id, part(1));
    let session = rig.store.value(&mpu_key(&id)).await;
    let lost = at[2];
    assert!(rig.fleet.take(lost.0, lost.1).is_some());
    enqueue_repair(&*rig.store.inner, chunk.id, "scrub")
        .await
        .expect("scrub's obligation is queued");
    rig.hold_drain(true);
    assert_eq!(rig.marker().await, None, "nothing certified yet");

    // 1. The in-place rebuild's adoption is lost.
    rig.fail_the_adoption();
    let fault = rig.step().await.expect_err("the adoption's fault");
    assert!(fault.to_string().contains("injected"), "{fault}");
    assert!(rig.fleet.holds(lost), "the fragment was rebuilt in place");
    let mut laps = vec![blocked_on(&rig.audit.take(), &record)];

    // 2. A plain object, committed and unlinked.
    let plain = positions(&rig.object("photos/v2-plain", 121, 12_100, 1).await);
    let unlinked_at = rig.now();
    rig.unlink("photos/v2-plain", unlinked_at).await;

    // 3. Full passes: the marker within `V2_STEPS` steps.
    let mut steps = 1;
    while rig.marker().await.is_none() {
        assert!(
            steps < V2_STEPS,
            "no marker within {V2_STEPS} steps; whether each lap blocked naming {}: {laps:?}",
            name(&record)
        );
        rig.gc().await;
        rig.clock.advance(GRACE);
        assert_eq!(
            rig.step().await.unwrap(),
            Reconciled::Blocked,
            "the reaper refuses"
        );
        steps += 1;
        laps.push(blocked_on(&rig.audit.take(), &record));
    }
    assert!(
        laps.iter().all(|blocked| !blocked),
        "no lap blocked on {}: {laps:?}",
        name(&record)
    );
    rig.full_passes_until_gone(&plain, GRACE, 6, unlinked_at + GRACE)
        .await;
    rig.assert_kept(&at);
    for &position in &at {
        assert_eq!(rig.mark(position).await, None, "{position:?}");
    }
    assert_eq!(
        rig.store.value(&mpu_key(&id)).await,
        session,
        "the upload is still Open: nothing aborted it"
    );
}

// ─────────────────────────────── (D) dispatch ───────────────────────────────

/// **(D1)** A reaper refusal does not stop the cleanup. The stored `mpuctl` ledger names the rig's
/// profile and the reaper is sized for the shipped one, so every step's reaper refuses and the
/// retirement leg does not run — and full passes still drop a stale mark and write the marker.
/// Then a production unlink marks an object's fragments, and GC reclaims them once both their
/// grace and the marker's have passed.
#[tokio::test]
async fn d1_a_reaper_refusal_does_not_stop_the_cleanup() {
    let rig = Rig::new().await;
    rig.session(1, "photos/d1-session").await;
    rig.hold_drain(true);
    let object = positions(&rig.object("photos/d1", 50, 5_000, 1).await);
    rig.plant_mark(object[0], legacy(STALE)).await;

    assert_eq!(
        rig.step().await.unwrap(),
        Reconciled::Blocked,
        "the reaper refuses"
    );
    let events = rig.audit.take();
    assert!(
        dropped(object[0], &events),
        "the lap judged the ledger: {events:?}"
    );
    assert_eq!(rig.mark(object[0]).await, None);
    let (fence, certified) = rig
        .marker()
        .await
        .expect("the refusal did not stop the cleanup");
    assert_eq!((fence.as_str(), certified), ("none", T0));

    let unlinked_at = rig.now();
    rig.unlink("photos/d1", unlinked_at).await;
    rig.gc().await;
    rig.assert_kept(&object);
    rig.clock.advance(GRACE - 1);
    rig.gc().await;
    rig.assert_kept(&object);
    rig.clock.advance(1);
    rig.gc().await;
    rig.assert_gone(&object);
}

/// **(D2)** The no-fleet step — the reaper with no reconstruction context, the arm the operator
/// one-shot and the no-fleet loop run — writes no record of the cleanup and runs none of it, and
/// answers exactly what it answers with no ledger to clean.
#[tokio::test]
async fn d2_the_no_fleet_step_runs_no_cleanup() {
    let rig = Rig::new().await;
    rig.session(1, "photos/d2-session").await;
    let baseline = no_fleet_step(&rig).await;
    rig.fleet.store_all(&chunks_from(6_000, 1));
    rig.plant_mark(positions(&chunks_from(6_000, 1))[0], legacy(STALE))
        .await;
    rig.audit.take();

    for _ in 0..2 {
        assert_eq!(
            no_fleet_step(&rig).await,
            baseline,
            "answers as without a ledger to clean"
        );
    }
    assert_eq!(rig.marker().await, None);
    assert_eq!(rig.store.value(LAP_KEY).await, None);
    assert!(rig.audit.take().is_empty(), "no cleanup pass ran");
}

/// **(D2)** A **refused** no-fleet step leaves the store byte-identical, a `retire:records:`
/// obligation present: the production Complete's, owing its published part's `part:`/`psum:`
/// records. No records drain, no cleanup, no record of either — as the operator one-shot's refusal
/// leaves the store on the base (`crates/server/tests/multipart_reaper.rs`,
/// `profile_mismatch_signals_and_mutates_nothing`). The obligation was drainable all along: the
/// same step with the reaper admitted retires those records.
#[tokio::test]
async fn d2_a_refused_no_fleet_step_leaves_the_store_byte_identical() {
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/d2r").await;
    let chunks = chunks_from(6_050, 1);
    rig.plant_parts(&id, &[(1, chunks.clone())]).await;
    rig.complete(&id, "photos/d2r", &[1], 55).await;
    let owed = rig.store.under(b"retire:records:").await;
    assert_eq!(owed.len(), 1, "the Complete's records obligation");
    rig.plant_mark(positions(&chunks)[0], legacy(STALE)).await;
    let before = image_of(&rig.store.inner).await;
    rig.audit.take();

    for _ in 0..2 {
        assert_eq!(
            no_fleet_step_as(&rig, true).await,
            Reconciled::Blocked,
            "the reaper refuses"
        );
        assert_eq!(
            image_of(&rig.store.inner).await,
            before,
            "a refused no-fleet step writes nothing"
        );
    }
    assert!(rig.audit.take().is_empty(), "no cleanup pass ran");

    for _ in 0..3 {
        no_fleet_step_as(&rig, false).await;
    }
    assert_eq!(
        rig.store.value(&part_key(&id, part(1))).await,
        None,
        "admitted, the same step drains the records"
    );
    assert!(rig.store.under(b"retire:records:").await.is_empty());
    assert_eq!(rig.marker().await, None);
    assert_eq!(rig.store.value(LAP_KEY).await, None);
}

async fn no_fleet_step(rig: &Rig) -> Reconciled {
    no_fleet_step_as(rig, false).await
}

/// The no-fleet step, its reaper sized for the stored profile or — `refusing` — for another.
async fn no_fleet_step_as(rig: &Rig, refusing: bool) -> Reconciled {
    let (zone, custodian) = elect().await;
    let mut policy = ReaperPolicy::default();
    if !refusing {
        policy.profile = profile();
    }
    let reaper = ReaperContext {
        meta: &rig.store,
        clock: &rig.clock,
        clock_source: "wall",
        policy: &policy,
    };
    let now = rig.now();
    reconcile_step(
        &zone,
        &custodian,
        None,
        None,
        None,
        None,
        Some(&reaper),
        now,
    )
    .with_subscriber(rig.audit.dispatch())
    .await
    .expect("the no-fleet step runs")
}

/// **(D3)** A store fault on the cleanup's own record read costs the step nothing else: the step's
/// reaper and drain still do their work — here the drain marks a superseded generation — and the
/// step returns the fault. The next step's cleanup resumes from what was last stored.
#[tokio::test]
async fn d3_a_cleanup_fault_costs_the_step_nothing_else() {
    let rig = Rig::new().await;
    let prior = positions(&rig.object("photos/d3", 60, 6_100, 1).await);
    let key = rig.supersede(1, "photos/d3", 60, 6_200).await;
    let event = name(&key["retire:bytes:".len()..]);
    *rig.store.faulting.lock().unwrap() = Some(LAP_KEY.to_vec());

    let fault = rig
        .step()
        .await
        .expect_err("the cleanup's fault is the step's error");
    assert!(fault.to_string().contains("injected"), "{fault}");
    for &position in &prior {
        let mark = rig
            .mark(position)
            .await
            .expect("the drain marked the prior");
        let mark = decode_orphan_mark(&mark).unwrap();
        assert_eq!(mark.event(), Some(event.as_str()), "{position:?}");
    }
    assert_eq!(rig.marker().await, None);
    assert_eq!(rig.store.value(LAP_KEY).await, None);

    rig.step().await.expect("the next step runs");
    assert!(
        rig.marker().await.is_some(),
        "the next step's cleanup certified"
    );
}

/// **(D3)** A store fault **inside a committed map's read** — the page read of a segmented root's
/// `seg:` records fails — is the step's error, never a root read as naming nothing. A stale mark
/// sits on one of that object's fragments: were the fault taken for "no such generation", nothing
/// would name the position, the mark would be left as unnamed, and the lap would certify over a
/// live fragment's mark. The pass instead ends there: no drop, no marker, the mark as it was. The
/// next step reads the map whole, drops the mark and certifies, and GC never reclaims the
/// fragment.
#[tokio::test]
async fn d3_a_store_fault_inside_a_committed_maps_read_is_the_steps_error() {
    let rig = Rig::new().await;
    let (chunks, _) = rig.publish_segmented(1, "photos/d3s", 61, 6_300).await;
    let at = positions(&chunks);
    rig.plant_mark(at[5], legacy(STALE)).await;
    *rig.store.faulting_page.lock().unwrap() = Some(b"seg:".to_vec());

    let fault = rig
        .step()
        .await
        .expect_err("the cleanup's fault is the step's error");
    assert!(fault.to_string().contains("injected"), "{fault}");
    assert_eq!(
        *rig.store.faulting_page.lock().unwrap(),
        None,
        "the fault was the cleanup's own read of the map"
    );
    let events = rig.audit.take();
    assert!(!dropped(at[5], &events), "{events:?}");
    assert_eq!(rig.mark(at[5]).await, Some(legacy(STALE)));
    assert_eq!(rig.marker().await, None);

    rig.step().await.expect("the next step runs");
    let events = rig.audit.take();
    assert!(dropped(at[5], &events), "{events:?}");
    assert_eq!(rig.mark(at[5]).await, None);
    assert!(
        rig.marker().await.is_some(),
        "the next step's cleanup certified"
    );
    rig.clock.advance(3 * GRACE);
    rig.gc().await;
    rig.assert_kept(&at);
}

/// (D4) One run. A plain object from `commit_create`, and a one-part upload staged, committed and
/// published under a new key by the production `stage_part`, `commit_part` and `complete_upload`:
/// that Complete installs only its `retire:records:` obligation, owing the part's `part:`/`psum:`
/// records. No mark is planted. From there every step's reaper refuses. The plain object is
/// unlinked, and the published one unlinked too or — `overwrite` — overwritten in place, each by
/// its production path, which marks the fragments. Then full passes, the clock advancing one grace
/// window after each.
///
/// - The first step's records drain retires the upload's `part:`/`psum:` records and their
///   obligation, under the refusal, and its lap writes the marker.
/// - Both objects' fragments are reclaimed in the second full pass: no earlier than their own
///   marks' grace, nor than the marker's certification plus one grace window.
/// - Every step answers `Blocked`, and the upload's `mpu:` session record is byte-identical after
///   every one: the refusal still holds the session leg.
async fn d4_run(overwrite: bool) {
    let label = if overwrite { "overwrite" } else { "unlink" };
    let rig = Rig::new().await;
    let plain = positions(&rig.object("photos/d4-plain", 51, 5_100, 1).await);
    let id = rig.session(1, "photos/d4").await;
    let (chunk, digest) = rig.commit_staged_part(&id, 1, 5_200).await;
    complete_with(&rig.store.inner, &id, "photos/d4", &[(1, digest)], 52).await;
    let published = positions(&[chunk]);
    let owed = rig.store.under(b"retire:").await;
    assert!(
        owed.len() == 1 && owed.keys().all(|key| key.starts_with(b"retire:records:s:")),
        "{label}: the Complete installs its records obligation alone: {:?}",
        owed.keys().map(|key| name(key)).collect::<Vec<_>>()
    );
    assert!(
        rig.store.under(b"orphan:").await.is_empty(),
        "{label}: no mark is planted"
    );
    let session_key = mpu_key(&id);
    let session = rig
        .store
        .value(&session_key)
        .await
        .expect("the session record");

    rig.hold_drain(true);
    let moved_at = rig.now();
    rig.unlink("photos/d4-plain", moved_at).await;
    if overwrite {
        overwrite_on(&rig.store.inner, &rig.fleet, 52, 5_300, moved_at).await;
    } else {
        rig.unlink("photos/d4", moved_at).await;
    }
    let watched: Vec<Position> = plain.iter().chain(&published).copied().collect();

    let mut certified = None;
    for pass in 1..=4 {
        assert_eq!(
            rig.step().await.unwrap(),
            Reconciled::Blocked,
            "{label}: the reaper refuses"
        );
        assert_eq!(
            rig.store.value(&session_key).await,
            Some(session.clone()),
            "{label}: the refusal holds the session leg"
        );
        if pass == 1 {
            for key in [part_key(&id, part(1)), psum_key(&id, part(1))] {
                assert_eq!(
                    rig.store.value(&key).await,
                    None,
                    "{label}: {} retired under the refusal",
                    name(&key)
                );
            }
            assert!(rig.store.under(b"retire:records:").await.is_empty());
            let marker = rig.marker().await;
            let Some((_, at)) = marker else {
                panic!("{label}: no marker after one step: {:?}", rig.audit.take())
            };
            certified = Some(at);
        }
        let certified = certified.expect("certified in the first step");
        let mut stamps = HashMap::new();
        for &position in &watched {
            if let Some(stored) = rig.mark(position).await {
                let mark = decode_orphan_mark(&stored).expect("a production mark");
                stamps.insert(position, mark.orphaned_at_millis());
            }
        }
        let held: Vec<Position> = watched
            .iter()
            .copied()
            .filter(|&position| rig.fleet.holds(position))
            .collect();
        rig.gc().await;
        let now = rig.now();
        for position in held.into_iter().filter(|&p| !rig.fleet.holds(p)) {
            let stamp = stamps
                .get(&position)
                .unwrap_or_else(|| panic!("{label}: {position:?} reclaimed with no mark"));
            assert!(
                now >= stamp + GRACE,
                "{label}: {position:?} reclaimed at {now}, marked {stamp}"
            );
            assert!(
                now >= certified + GRACE,
                "{label}: {position:?} reclaimed at {now}, certified {certified}"
            );
        }
        if watched.iter().all(|&position| !rig.fleet.holds(position)) {
            assert_eq!(pass, 2, "{label}: one grace window after the marker");
            return;
        }
        rig.clock.advance(GRACE);
    }
    panic!(
        "{label}: {watched:?} not all reclaimed: {:?}",
        rig.audit.take()
    );
}

/// **(D4)** A reaper refusal does not hold the marker through a published upload's leftover
/// records: both objects unlinked.
#[tokio::test]
async fn d4_a_refusal_does_not_hold_the_marker_through_a_published_uploads_records() {
    d4_run(false).await;
}

/// **(D4)** The same, the published object overwritten in place instead of unlinked.
#[tokio::test]
async fn d4_a_refusal_does_not_hold_the_marker_through_an_overwritten_uploads_records() {
    d4_run(true).await;
}

/// **(D4, the drain's bounds)** A refused step's records drain walks the `retire:records:` range
/// alone, from a position of its own, within the ledger walk's per-pass budgets (16 steps a pass,
/// `retirement.rs`, `STEPS_PER_PASS`).
///
/// 41 publications' records obligations — one a production Complete's, which the other forty are
/// spelled after — and 20 marking (`retire:bytes:`) obligations. The first 20 records obligations
/// in key order lose their step's commit: more than one pass's steps, at the head of the range.
///
/// - One lap of refused steps — `⌈41 / 16⌉ = 3` of them — retires every obligation behind the
///   held ones, with its `part:`/`psum:` records: the walk resumes after the last obligation it
///   visited, so the held head cannot starve the rest. The first step stops at the sixteenth.
/// - No refused step moves the whole walk's position (`custodian:retire-cursor`), steps a marking
///   obligation, or writes a mark.
/// - Released, the held obligations drain in `⌈20 / 16⌉ = 2` more refused steps.
/// - Then the reaper is admitted: the whole walk runs from its own position — the head — and
///   never moves the records drain's.
#[tokio::test]
async fn d4_the_refused_records_drain_keeps_its_own_position_and_steps_no_marking_obligation() {
    const PLANTED: u64 = 40;
    const HELD: usize = 20;
    const MARKING: u64 = 20;
    const WALK: &[u8] = b"custodian:retire-cursor";
    const RECORDS_WALK: &[u8] = b"custodian:retire-records-cursor";
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/d4-bounds").await;
    rig.plant_parts(&id, &[(1, chunks_from(59_000, 1))]).await;
    rig.complete(&id, "photos/d4-bounds", &[1], 56).await;
    let (key, value) = records_obligation(&id);
    assert_eq!(
        rig.store.under(b"retire:records:").await,
        BTreeMap::from([(key, value)]),
        "the planted obligations are spelled as a Complete's"
    );
    // Each records obligation's key, with the `part:` and `psum:` records it owes.
    let owes = |id: &UploadId| {
        (
            records_obligation(id).0,
            [part_key(id, part(1)), psum_key(id, part(1))],
        )
    };
    let mut records = BTreeMap::from([owes(&id)]);
    for n in 0..PLANTED {
        let id = upload(0xd4_0000 + n);
        rig.plant_parts(&id, &[(1, chunks_from(60_000 + ChunkId::from(n), 1))])
            .await;
        let (key, value) = records_obligation(&id);
        rig.store.plant(vec![(key, value)]).await;
        records.extend([owes(&id)]);
    }
    for n in 0..MARKING {
        let chunks = chunks_from(61_000 + ChunkId::from(n), 1);
        rig.fleet.store_all(&chunks);
        let (key, value, _) = chunks_obligation(0xd4_1000 + n, &chunks);
        rig.store.plant(vec![(key, value)]).await;
    }
    let owed: Vec<Vec<u8>> = rig
        .store
        .under(b"retire:records:")
        .await
        .into_keys()
        .collect();
    assert_eq!(owed.len(), PLANTED as usize + 1);
    let marking = rig.store.under(b"retire:bytes:").await;
    assert_eq!(marking.len(), MARKING as usize);
    rig.hold_drain(true);
    rig.hold_records_of(owed[..HELD].iter().cloned());

    for step in 1..=owed.len().div_ceil(16) {
        assert_eq!(
            rig.step().await.unwrap(),
            Reconciled::Blocked,
            "step {step}"
        );
        if step == 1 {
            assert_eq!(
                rig.store.value(RECORDS_WALK).await.as_deref(),
                Some(owed[15].as_slice()),
                "sixteen steps spent on the held head: the next pass resumes after it"
            );
        }
        assert_eq!(
            rig.store.under(b"retire:bytes:").await,
            marking,
            "step {step}: no marking obligation is stepped"
        );
        assert_eq!(
            rig.store.value(WALK).await,
            None,
            "step {step}: the whole walk's position is not the records drain's to move"
        );
    }
    let left: Vec<Vec<u8>> = rig
        .store
        .under(b"retire:records:")
        .await
        .into_keys()
        .collect();
    assert_eq!(left, owed[..HELD], "one lap retires all but the held ones");
    let held: BTreeSet<Vec<u8>> = owed[..HELD]
        .iter()
        .flat_map(|key| records[key].iter().cloned())
        .collect();
    let mut kept = BTreeSet::new();
    for prefix in [b"part:", b"psum:"] {
        kept.extend(rig.store.under(prefix).await.into_keys());
    }
    assert_eq!(
        kept, held,
        "the records each held obligation owes, and no other"
    );
    assert!(
        rig.store.under(b"orphan:").await.is_empty(),
        "the records drain writes no mark"
    );

    rig.hold_records_of([]);
    for _ in 0..HELD.div_ceil(16) {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    }
    for prefix in [&b"retire:records:"[..], b"part:", b"psum:"] {
        assert!(
            rig.store.under(prefix).await.is_empty(),
            "{}: drained under the refusal",
            name(prefix)
        );
    }
    assert_eq!(rig.store.under(b"retire:bytes:").await, marking);
    assert_eq!(rig.store.value(WALK).await, None);

    let records_walk = rig.store.value(RECORDS_WALK).await;
    rig.hold_drain(false);
    rig.step().await.expect("the admitted step runs");
    let resumes = rig.store.value(WALK).await;
    assert!(
        resumes.is_some_and(|at| marking.contains_key(at.as_ref())),
        "the whole walk began at the head and stopped inside the marking range"
    );
    assert_eq!(
        rig.store.value(RECORDS_WALK).await,
        records_walk,
        "the whole walk never moves the records drain's position"
    );
}

/// (D4b) One run. An `Open` upload's part is staged and committed by the production `stage_part`
/// and `commit_part`, and a stale legacy mark is planted on one of its fragments, as a restored
/// image or an older custodian leaves one — no in-tree writer leaves a mark under an `Open`
/// upload's part record (`reconstruction/staged.rs` rebuilds in place under none, V1, V2). Every
/// step's reaper refuses from there. The session ends by a production path: Abort, or — `unnamed`
/// — a Complete that names another part and leaves this one unnamed. The part record stays, and
/// the one obligation owing it is the teardown's `retire:bytes:` one, whose drain the refusal
/// pauses. A plain object is committed and unlinked; then full passes, the clock advancing one
/// grace window after each.
///
/// - The first step's lap drops the planted mark — the part record is the teardown's namer,
///   through a trusted placement — and writes the marker.
/// - The plain object's fragments are reclaimed in the second full pass: no earlier than their
///   own marks' grace, nor than the marker's certification plus one grace window.
/// - The part's fragments, which the part record still names, are never reclaimed while the
///   reaper refuses.
/// - Once the refusal ends the teardown marks the position afresh under its own token before it
///   deletes the record, and GC reclaims the part's fragments no earlier than that mark's grace.
async fn d4b_run(unnamed: bool) {
    let label = if unnamed {
        "left unnamed by Complete"
    } else {
        "Abort"
    };
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/d4b").await;
    let mut named = Vec::new();
    let n = if unnamed {
        let (_, digest) = rig.commit_staged_part(&id, 1, 5_500).await;
        named.push((1, digest));
        2
    } else {
        1
    };
    let (chunk, _) = rig.commit_staged_part(&id, n, 5_600).await;
    let at = positions(std::slice::from_ref(&chunk));
    let planted = at[2];
    assert!(
        rig.store.under(b"orphan:").await.is_empty(),
        "{label}: no mark before the planted one"
    );
    rig.plant_mark(planted, legacy(STALE)).await;
    let record = part_key(&id, part(n));
    let part_record = rig.store.value(&record).await.expect("the part record");

    rig.hold_drain(true);
    if unnamed {
        complete_with(&rig.store.inner, &id, "photos/d4b", &named, 54).await;
    } else {
        let ended = abort_session(&*rig.store.inner, &id).await;
        let ended = ended.expect("the Abort runs");
        assert!(matches!(ended, AbortOutcome::Fenced), "{ended:?}");
    }
    assert_eq!(
        rig.store.value(&record).await,
        Some(part_record.clone()),
        "{label}: the session's end leaves the part record"
    );
    let owing = rig.store.under(b"retire:bytes:").await;
    assert_eq!(owing.len(), 1, "{label}: the teardown's obligation alone");
    let plain = positions(&rig.object("photos/d4b-plain", 53, 5_400, 1).await);
    let unlinked_at = rig.now();
    rig.unlink("photos/d4b-plain", unlinked_at).await;

    let mut certified = None;
    for pass in 1..=3 {
        assert_eq!(
            rig.step().await.unwrap(),
            Reconciled::Blocked,
            "{label}: the reaper refuses"
        );
        if pass == 1 {
            let events = rig.audit.take();
            assert!(
                rig.store.under(b"retire:records:").await.is_empty(),
                "{label}: nothing is left for the records drain"
            );
            assert_eq!(
                rig.store.under(b"retire:bytes:").await,
                owing,
                "{label}: the refusal holds the teardown's drain"
            );
            assert!(dropped(planted, &events), "{label}: {events:?}");
            assert!(!blocked_on(&events, &record), "{label}: {events:?}");
            assert_eq!(
                rig.mark(planted).await,
                None,
                "{label}: the planted mark is dropped"
            );
            let marker = rig.marker().await;
            let Some((_, at)) = marker else {
                panic!("{label}: no marker after one step: {events:?}")
            };
            certified = Some(at);
        }
        let certified = certified.expect("certified in the first step");
        let held: Vec<Position> = plain
            .iter()
            .copied()
            .filter(|&position| rig.fleet.holds(position))
            .collect();
        rig.gc().await;
        let now = rig.now();
        for position in held.into_iter().filter(|&p| !rig.fleet.holds(p)) {
            assert!(
                now >= unlinked_at + GRACE,
                "{label}: {position:?} reclaimed at {now}, unlinked {unlinked_at}"
            );
            assert!(
                now >= certified + GRACE,
                "{label}: {position:?} reclaimed at {now}, certified {certified}"
            );
        }
        assert_eq!(
            plain.iter().all(|&position| !rig.fleet.holds(position)),
            pass >= 2,
            "{label}: the plain object goes one grace window after the marker (pass {pass})"
        );
        rig.assert_kept(&at);
        rig.clock.advance(GRACE);
    }
    assert_eq!(
        rig.store.value(&record).await,
        Some(part_record),
        "{label}: the refusal held the teardown"
    );

    // The refusal ends: the teardown marks before it deletes.
    rig.hold_drain(false);
    let ended_at = rig.now();
    let token =
        name(&owing.keys().next().expect("the teardown's obligation")["retire:bytes:".len()..]);
    rig.step().await.expect("the step never fails");
    let fresh = rig.mark(planted).await;
    let fresh = fresh.unwrap_or_else(|| panic!("{label}: the teardown marks the position"));
    let fresh = decode_orphan_mark(&fresh).expect("the teardown's mark");
    assert_eq!(fresh.event(), Some(token.as_str()), "{label}");
    assert!(
        fresh.orphaned_at_millis() >= ended_at,
        "{label}: a fresh mark: {fresh:?}"
    );
    rig.gc().await;
    rig.assert_kept(&at);
    rig.full_passes_until_gone(&at, GRACE / 2, 12, ended_at + GRACE)
        .await;
    assert_eq!(
        rig.store.value(&record).await,
        None,
        "{label}: the teardown retired the record"
    );
}

/// **(D4b)** Nor does a refusal hold the marker through an ended upload's leftover records: the
/// session ended by Abort, whose `{session, all}` obligation owes every part record.
#[tokio::test]
async fn d4b_a_refusal_does_not_hold_the_marker_through_an_aborted_uploads_records() {
    d4b_run(false).await;
}

/// **(D4b)** The same, the session ended by a Complete that left the part unnamed, whose `{parts}`
/// obligation owes that part's record.
#[tokio::test]
async fn d4b_a_refusal_does_not_hold_the_marker_through_an_unnamed_parts_record() {
    d4b_run(true).await;
}

// ─────────────────────────────── (J) the per-mark rules ───────────────────────────────

/// **(J1)** A committed reference with a trusted placement: the stale mark is dropped, on a flat
/// and on a segmented committed object; the lap certifies; GC never reclaims either fragment.
#[tokio::test]
async fn j1_a_committed_reference_drops_the_stale_mark() {
    let rig = Rig::new().await;
    let flat = positions(&rig.object("photos/j1", 70, 7_000, 1).await);
    let (segmented, _) = rig.publish_segmented(1, "photos/j1s", 71, 7_100).await;
    let segmented = positions(&segmented);
    rig.plant_mark(flat[0], legacy(STALE)).await;
    rig.plant_mark(segmented[5], legacy(STALE)).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    for position in [flat[0], segmented[5]] {
        assert!(dropped(position, &events), "{position:?}: {events:?}");
        assert_eq!(rig.mark(position).await, None);
    }
    assert!(rig.marker().await.is_some());
    rig.clock.advance(3 * GRACE);
    rig.gc().await;
    rig.assert_kept(&flat);
    rig.assert_kept(&segmented);
}

/// (J2) A stale mark on a fragment of the prior at `object`, which a production Complete then
/// supersedes with the drain held off: the pending generation obligation names it through a
/// trusted placement, so the cleanup drops it and certifies. Then the drain marks the position,
/// and GC reclaims nothing before those marks' grace.
async fn j2_drop_under_a_pending_generation(
    rig: &Rig,
    prior: &[Position],
    object: &str,
    inode: InodeId,
) {
    rig.plant_mark(prior[0], legacy(STALE)).await;
    rig.hold_drain(true);
    let key = rig.supersede(2, object, inode, 8_900).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(dropped(prior[0], &events), "{events:?}");
    assert_eq!(rig.mark(prior[0]).await, None);
    assert!(rig.marker().await.is_some());
    assert!(rig.store.value(&key).await.is_some(), "the drain held off");

    rig.hold_drain(false);
    let floor = rig.now() + GRACE;
    rig.full_passes_until_gone(prior, GRACE / 2, 12, floor)
        .await;
    assert!(rig.store.value(&key).await.is_none(), "the drain completed");
}

/// **(J2)** A flat generation from the production Complete.
#[tokio::test]
async fn j2_a_pending_flat_generation_drops_the_stale_mark() {
    let rig = Rig::new().await;
    let prior = positions(&rig.object("photos/j2", 80, 8_000, 2).await);
    j2_drop_under_a_pending_generation(&rig, &prior, "photos/j2", 80).await;
}

/// **(J2)** A segmented generation from the production Complete.
#[tokio::test]
async fn j2_a_pending_segmented_generation_drops_the_stale_mark() {
    let rig = Rig::new().await;
    let (prior, _) = rig.publish_segmented(1, "photos/j2s", 81, 8_100).await;
    j2_drop_under_a_pending_generation(&rig, &positions(&prior), "photos/j2s", 81).await;
}

/// **(J3a)** Only the staged class names the position — an owned `sidx:` entry, or an unpublished
/// part's `part:` record — each under a stale legacy mark planted as a restored image or an older
/// custodian leaves one: no in-tree writer leaves a mark there (the staged re-place rebuilds in
/// place under none, V1, V2). The mark is left and the lap reports blocked, naming the record; no
/// marker, and GC keeps the fragments.
#[tokio::test]
async fn j3a_a_staged_namer_blocks_and_is_named() {
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/j3a").await;
    let in_part = chunks_from(9_000, 1);
    rig.plant_parts(&id, &[(1, in_part.clone())]).await;
    let residue = chunks_from(9_100, 1);
    rig.fleet.store_all(&residue);
    let placement = StagedPlacement::new(RS21, vec![0, 1, 2]).unwrap();
    let entry = OwnedEntry::new(id.clone(), T0 + 10 * GRACE, placement).to_pending();
    let sidx = sidx_key(&id, part(2), 9_100);
    rig.store
        .plant(vec![(sidx.clone(), md::encode(&entry))])
        .await;
    let marked = [positions(&in_part)[0], positions(&residue)[1]];
    for position in marked {
        rig.plant_mark(position, legacy(STALE)).await;
    }

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(blocked_on(&events, &part_key(&id, part(1))), "{events:?}");
    assert!(blocked_on(&events, &sidx), "{events:?}");
    for position in marked {
        assert_eq!(rig.mark(position).await, Some(legacy(STALE)), "left");
    }
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&marked);
}

/// **(J3b, J3c)** The part is published by the production Complete and its `part:`/`psum:` records
/// await the records drain: the committed map and the staged class both name the position, and
/// staged outranks — blocked, naming the part record, never a drop. The records drain is held by a
/// store that refuses its step's commit, not by the reaper: a refusing reaper does not hold it.
/// Once the records drain retires those records — here on a refused step — the published inode
/// alone names the position through a trusted placement, so the stale mark is dropped and the lap
/// writes the marker. GC never reclaims the fragment.
#[tokio::test]
async fn j3b_j3c_a_published_part_blocks_until_its_records_drain() {
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/j3").await;
    let chunks = chunks_from(9_200, 1);
    rig.plant_parts(&id, &[(1, chunks.clone())]).await;
    rig.complete(&id, "photos/j3", &[1], 92).await;
    let at = positions(&chunks);
    rig.plant_mark(at[0], legacy(STALE)).await;

    // The records drain held by its own commit fault, never by the reaper: a refusal does not
    // hold it. With the reaper running and with it refusing, the lap blocks the same way.
    rig.hold_records(true);
    for refusing in [false, true] {
        rig.hold_drain(refusing);
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
        let events = rig.audit.take();
        assert!(blocked_on(&events, &part_key(&id, part(1))), "{events:?}");
        assert!(!dropped(at[0], &events));
        assert_eq!(rig.mark(at[0]).await, Some(legacy(STALE)));
        assert_eq!(rig.marker().await, None);
        rig.gc_before_the_drain().await;
        rig.assert_kept(&at);
    }

    // (J3c) The records drain runs — under the refusal still standing.
    rig.hold_records(false);
    rig.certify(3).await;
    assert_eq!(
        rig.store.value(&part_key(&id, part(1))).await,
        None,
        "the records drained"
    );
    let events = rig.audit.take();
    assert!(dropped(at[0], &events), "{events:?}");
    rig.clock.advance(3 * GRACE);
    rig.gc().await;
    rig.assert_kept(&at);
}

/// (J3d) One run. Upload 1's part record is left owed by a present `retire:bytes:` obligation: the
/// production Abort's `{session, all}`, or — `unnamed` — a production Complete's `{parts}` for the
/// part it left unnamed. The drain is held by a refusing reaper. A stale legacy mark sits on a
/// fragment of that part.
///
/// - The mark is **dropped**: the record is its teardown obligation's namer, a pending namer
///   through a trusted placement, not the staged class. The lap writes the marker.
/// - GC reclaims nothing under the part record, however far past grace.
/// - Once the drain runs it marks the position afresh, and GC reclaims the fragments no earlier
///   than that mark's grace.
async fn j3d_run(unnamed: bool) {
    let label = if unnamed {
        "left unnamed by Complete"
    } else {
        "Abort"
    };
    let rig = Rig::new().await;
    let id = rig.session(1, "photos/j3d").await;
    let chunks = chunks_from(9_300, 1);
    let n = if unnamed {
        let parts = [(1, chunks_from(9_350, 1)), (2, chunks.clone())];
        rig.plant_parts(&id, &parts).await;
        rig.complete(&id, "photos/j3d", &[1], 93).await;
        2
    } else {
        rig.plant_parts(&id, &[(1, chunks.clone())]).await;
        let ended = abort_session(&*rig.store.inner, &id).await;
        let ended = ended.expect("the Abort runs");
        assert!(matches!(ended, AbortOutcome::Fenced), "{ended:?}");
        1
    };
    let record = part_key(&id, part(n));
    let owing = rig.store.under(b"retire:bytes:").await;
    assert_eq!(
        owing.len(),
        1,
        "{label}: the one obligation owing the record"
    );
    rig.hold_drain(true);
    let at = positions(&chunks);
    rig.plant_mark(at[0], legacy(STALE)).await;

    assert_eq!(
        rig.step().await.unwrap(),
        Reconciled::Blocked,
        "{label}: the reaper refuses"
    );
    let events = rig.audit.take();
    assert!(dropped(at[0], &events), "{label}: {events:?}");
    assert!(!blocked_on(&events, &record), "{label}: {events:?}");
    assert_eq!(rig.mark(at[0]).await, None, "{label}");
    assert!(rig.marker().await.is_some(), "{label}: the lap certifies");
    assert!(
        rig.store.value(&record).await.is_some(),
        "{label}: the drain held off"
    );
    assert_eq!(rig.store.under(b"retire:bytes:").await, owing, "{label}");

    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);

    rig.hold_drain(false);
    let floor = rig.now() + GRACE;
    rig.full_passes_until_gone(&at, GRACE / 2, 12, floor).await;
    assert_eq!(
        rig.store.value(&record).await,
        None,
        "{label}: the teardown retired the record"
    );
}

/// **(J3d)** An ended upload's part record is its teardown obligation's namer: Abort's
/// `{session, all}`.
#[tokio::test]
async fn j3d_an_aborted_uploads_part_record_is_its_teardowns_namer() {
    j3d_run(false).await;
}

/// **(J3d)** The same for a part a Complete left unnamed: its `{parts}` obligation.
#[tokio::test]
async fn j3d_an_unnamed_parts_record_is_its_teardowns_namer() {
    j3d_run(true).await;
}

/// (J3d, a control) Two steps over `rig`, its reaper refusing: `mark` at `position` is left as it
/// was and the lap blocks, naming `record`; no drop, no marker, and GC — however far past grace —
/// keeps the fragment.
async fn j3d_still_blocked(rig: &Rig, label: &str, position: Position, mark: Bytes, record: &[u8]) {
    rig.plant_mark(position, mark.clone()).await;
    rig.hold_drain(true);
    for _ in 0..2 {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked, "{label}");
    }
    let events = rig.audit.take();
    assert!(blocked_on(&events, record), "{label}: {events:?}");
    assert!(!dropped(position, &events), "{label}: {events:?}");
    assert_eq!(rig.mark(position).await, Some(mark), "{label}: left");
    assert_eq!(rig.marker().await, None, "{label}");
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    assert!(rig.fleet.holds(position), "{label}: reclaimed");
}

/// **(J3d, the controls)** The rule reaches an ended upload's teardown-owed record, a legacy mark
/// and a trusted placement — and nothing beside. Each of these is still **blocked**, on a rig of
/// its own:
///
/// - the same mark under an **`Open`** upload's part record, which no obligation owes (J3a);
/// - under a **published** part's record, which a `retire:records:` obligation owes — the records
///   drain held by its commit fault (J3b);
/// - a **`reclaiming`** mark under the aborted upload's part record (J5);
/// - the aborted upload's part record with a placement the walk **cannot trust**, one D server
///   short: it names the chunk whole, on a position it lists and on one it does not (J4).
#[tokio::test]
async fn j3d_the_rule_reaches_no_other_staged_record() {
    {
        let rig = Rig::new().await;
        let id = rig.session(1, "photos/j3d-open").await;
        let chunks = chunks_from(9_400, 1);
        rig.plant_parts(&id, &[(1, chunks.clone())]).await;
        let record = part_key(&id, part(1));
        let at = positions(&chunks)[0];
        j3d_still_blocked(&rig, "an Open upload", at, legacy(STALE), &record).await;
    }
    {
        let rig = Rig::new().await;
        let id = rig.session(1, "photos/j3d-published").await;
        let chunks = chunks_from(9_500, 1);
        rig.plant_parts(&id, &[(1, chunks.clone())]).await;
        rig.complete(&id, "photos/j3d-published", &[1], 95).await;
        assert!(rig.store.under(b"retire:bytes:").await.is_empty());
        assert_eq!(rig.store.under(b"retire:records:").await.len(), 1);
        rig.hold_records(true);
        let record = part_key(&id, part(1));
        let at = positions(&chunks)[0];
        j3d_still_blocked(&rig, "a published part", at, legacy(STALE), &record).await;
    }
    {
        let rig = Rig::new().await;
        let id = rig.session(1, "photos/j3d-reclaiming").await;
        let chunks = chunks_from(9_600, 1);
        rig.plant_parts(&id, &[(1, chunks.clone())]).await;
        abort_session(&*rig.store.inner, &id).await.unwrap();
        assert_eq!(rig.store.under(b"retire:bytes:").await.len(), 1);
        let record = part_key(&id, part(1));
        let at = positions(&chunks)[0];
        j3d_still_blocked(&rig, "a reclaiming mark", at, reclaiming(STALE), &record).await;
    }
    for listed in [true, false] {
        let rig = Rig::new().await;
        let id = rig.session(1, "photos/j3d-untrusted").await;
        let chunks = chunks_from(9_700, 1);
        rig.fleet.store_all(&chunks);
        rig.store
            .plant(plant_part(&id, 1, &[chunk(9_700, vec![0, 1])]))
            .await;
        abort_session(&*rig.store.inner, &id).await.unwrap();
        assert_eq!(rig.store.under(b"retire:bytes:").await.len(), 1);
        let record = part_key(&id, part(1));
        let at = positions(&chunks)[if listed { 0 } else { 2 }];
        let label = format!("an untrusted placement, listed {listed}");
        j3d_still_blocked(&rig, &label, at, legacy(STALE), &record).await;
    }
}

/// **(J4)** A placement the walk cannot trust names the chunk whole — a committed map with a
/// wrong-length placement, or an undecodable `sidx:` entry — and blocks, even where a trusted
/// committed placement also names the position: never a drop. Each is a **namer** of its own
/// chunk, not a record the reading could not read: the `sidx:` entry's key still spells the chunk
/// it holds, so the pass blocks that chunk's marks alone and goes on dropping what it can — a
/// stale mark on another committed object goes in the same pass.
#[tokio::test]
async fn j4_a_whole_chunk_namer_blocks_never_drops() {
    let rig = Rig::new().await;
    let trusted = rig.object("photos/j4", 100, 10_000, 2).await;
    let at = positions(&trusted);
    let beside = positions(&rig.object("photos/j4-beside", 102, 10_050, 1).await)[0];
    rig.plant_mark(beside, legacy(STALE)).await;
    let damaged = InodeRecord {
        size: CHUNK_LEN,
        version: 1,
        state: InodeState::Committed,
        chunk_map: vec![chunk(10_000, vec![0, 1])].into(),
        ..Default::default()
    };
    rig.store
        .plant(vec![(md::inode_key(101), md::encode(&damaged))])
        .await;
    let id = rig.session(1, "photos/j4-session").await;
    let undecodable = sidx_key(&id, part(1), 10_001);
    rig.store
        .plant(vec![(
            undecodable.clone(),
            Bytes::from_static(b"not an owned entry"),
        )])
        .await;
    rig.plant_mark(at[0], legacy(STALE)).await;
    rig.plant_mark(at[4], legacy(STALE)).await;

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(blocked_on(&events, &md::inode_key(101)), "{events:?}");
    assert!(
        !named(&events, "staged-named", &undecodable).is_empty(),
        "a staged namer of its chunk: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|e| e.get("action").map(String::as_str) == Some("unreadable-record")),
        "nothing the reading could not read: {events:?}"
    );
    for position in [at[0], at[4]] {
        assert!(!dropped(position, &events));
        assert_eq!(rig.mark(position).await, Some(legacy(STALE)));
    }
    assert!(dropped(beside, &events), "{events:?}");
    assert_eq!(rig.mark(beside).await, None);
    assert_eq!(rig.marker().await, None);
}

/// **(J4, J5)** The whole-chunk namer is a pending obligation. A production Complete supersedes a
/// committed flat object with the drain held off, and the generation obligation it installs
/// carries a wrong-length placement on one chunk — damage, as an older build's Complete left it by
/// copying a damaged map (one now refuses such a prior, #1085) — so from then on nothing names
/// that chunk's positions but an obligation whose placement cannot be trusted. A stale mark on one of them and a `reclaiming`
/// mark on another are **blocked**, each naming the obligation — never left as "named by nothing",
/// which would certify the lap with the prior's unreference still pending. No marker is written;
/// GC, far past the stale stamp's grace, reclaims nothing; and the drain, let run, marks nothing
/// from that obligation and keeps it, so the block stands until a human repairs the record. With
/// the placement repaired the obligation names the positions through a trusted placement: the
/// stale mark is dropped, the lap certifies, and the prior goes only after the drain's own marks'
/// grace and the marker's.
#[tokio::test]
async fn j4_j5_an_obligation_naming_a_chunk_whole_blocks() {
    let rig = Rig::new().await;
    let prior = rig.object("photos/j4o", 105, 10_500, 2).await;
    let at = positions(&prior);
    // On the damaged chunk: one position the short list still names, and the one it leaves out.
    let (stale, resumed) = (at[0], at[2]);
    rig.plant_mark(stale, legacy(STALE)).await;
    rig.plant_mark(resumed, reclaiming(STALE)).await;

    rig.hold_drain(true);
    let superseded_at = rig.now();
    let key = rig.supersede(2, "photos/j4o", 105, 10_900).await;
    rig.damage_copied_placement(&key).await;
    let installed = rig.store.value(&key).await.expect("the obligation");
    let (_, _, payload) = decode_retire_obligation(&key, &installed).expect("it decodes");
    let Some(RetiredMap::Flat(owed)) = payload.generation().map(|generation| generation.map())
    else {
        panic!("a flat generation: {payload:?}");
    };
    assert_eq!(
        owed[0].placement,
        vec![0, 1],
        "the copied placement, one D server short"
    );

    for _ in 0..2 {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    }
    let events = rig.audit.take();
    assert!(
        !named(&events, "untrusted-placement", &key).is_empty(),
        "the stale mark, under the obligation: {events:?}"
    );
    assert!(
        !named(&events, "reclaiming-mark-named", &key).is_empty(),
        "the reclaiming mark, under the obligation: {events:?}"
    );
    assert!(!dropped(stale, &events), "{events:?}");
    assert_eq!(rig.marker().await, None);
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);

    // The drain, let run, does not exit this state: it holds an obligation it cannot trust.
    rig.hold_drain(false);
    for _ in 0..3 {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
        rig.gc().await;
        rig.clock.advance(GRACE);
    }
    assert!(
        rig.store.value(&key).await.is_some(),
        "the drain keeps the obligation"
    );
    assert_eq!(rig.marker().await, None);
    rig.assert_kept(&at);
    assert_eq!(rig.mark(stale).await, Some(legacy(STALE)));
    assert_eq!(rig.mark(resumed).await, Some(reclaiming(STALE)));

    // A human repairs the record: the placement Complete copied, whole again. The drain is held
    // off for the step after, so the verdict on the repaired record is the cleanup's own.
    rig.hold_drain(true);
    let held = rig.store.value(&key).await.unwrap();
    let text = String::from_utf8(held.to_vec()).unwrap();
    assert_eq!(text.matches("\"placement\":[0,1]}").count(), 1, "{text}");
    let repaired = text.replace("\"placement\":[0,1]}", "\"placement\":[0,1,2]}");
    decode_retire_obligation(&key, repaired.as_bytes()).expect("a valid obligation");
    rig.store
        .plant(vec![(key.clone(), Bytes::from(repaired))])
        .await;
    rig.audit.take();
    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        dropped(stale, &events),
        "named through a trusted placement now: {events:?}"
    );
    assert_eq!(
        rig.mark(resumed).await,
        Some(reclaiming(STALE)),
        "left: only a pending obligation names it"
    );
    assert!(rig.marker().await.is_some(), "{events:?}");
    rig.hold_drain(false);
    rig.full_passes_until_gone(&at, GRACE / 2, 12, superseded_at + GRACE)
        .await;
    assert!(rig.store.value(&key).await.is_none(), "the drain completed");
}

/// **(J4)** The staged side of a placement the walk cannot trust. A `part:` record or an owned
/// `sidx:` entry that **decodes**, but lists the wrong number of D servers for its chunk, names
/// that chunk whole: placement length is liberal on read (ADR-0045), so damage of this shape
/// reads as a valid record, and only the reading's own rule refuses it. A stale mark on such a
/// chunk is **blocked**, naming the record — on a D server the short list still names and on the
/// one it leaves out — and where a trusted committed placement names the position too, staged
/// outranks: never a drop, and never "named by nothing", which would certify the lap over a
/// fragment a staged record still holds. No marker is written, and GC, far past the stale
/// stamp's grace, reclaims nothing.
#[tokio::test]
async fn j4_a_staged_record_with_an_untrusted_placement_blocks_never_drops() {
    let rig = Rig::new().await;
    let committed = rig.object("photos/j4s", 106, 10_600, 1).await;
    let id = rig.session(1, "photos/j4s-session").await;
    // Part 1 names the committed object's chunk and one of its own, each one D server short.
    let in_part = chunks_from(10_700, 1);
    rig.fleet.store_all(&in_part);
    let short = |id: ChunkId| chunk(id, vec![0, 1]);
    rig.store
        .plant(plant_part(&id, 1, &[short(10_600), short(10_700)]))
        .await;
    let part_record = part_key(&id, part(1));
    // An owned entry of part 2, one D server short too.
    let residue = chunks_from(10_800, 1);
    rig.fleet.store_all(&residue);
    let placement = StagedPlacement::new(RS21, vec![0, 1]).expect("length is not judged here");
    let entry = OwnedEntry::new(id.clone(), T0 + 10 * GRACE, placement).to_pending();
    let owned_entry = sidx_key(&id, part(2), 10_800);
    rig.store
        .plant(vec![(owned_entry.clone(), md::encode(&entry))])
        .await;

    let blocked = [
        (positions(&committed)[0], &part_record),
        (positions(&in_part)[0], &part_record),
        (positions(&in_part)[2], &part_record),
        (positions(&residue)[2], &owned_entry),
    ];
    for (position, _) in blocked {
        rig.plant_mark(position, legacy(STALE)).await;
    }

    for _ in 0..2 {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    }
    let events = rig.audit.take();
    for (position, record) in blocked {
        let mark = name(&mark_key(position));
        assert!(
            named(&events, "staged-named", record)
                .iter()
                .any(|event| event.get("detail").is_some_and(|d| d.contains(&mark))),
            "{mark} under {}: {events:?}",
            name(record)
        );
        assert!(!dropped(position, &events), "{mark}: {events:?}");
        assert_eq!(rig.mark(position).await, Some(legacy(STALE)), "{mark}");
    }
    assert_eq!(rig.marker().await, None);
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    let marked: Vec<Position> = blocked.iter().map(|&(position, _)| position).collect();
    rig.assert_kept(&marked);
}

/// **(J5)** A `reclaiming` mark under a committed reference, a staged one, or a whole-chunk namer
/// is blocked and named for a human; the marker is not written while it stands, and GC — however
/// far past grace — finishes none of them.
#[tokio::test]
async fn j5_a_reclaiming_mark_under_a_live_reference_blocks() {
    let rig = Rig::new().await;
    let committed = positions(&rig.object("photos/j5c", 110, 11_000, 1).await);
    let id = rig.session(1, "photos/j5s").await;
    let staged = chunks_from(11_100, 1);
    rig.plant_parts(&id, &[(1, staged.clone())]).await;
    let staged = positions(&staged);
    let whole = chunks_from(11_200, 1);
    rig.fleet.store_all(&whole);
    let damaged = InodeRecord {
        size: CHUNK_LEN,
        version: 1,
        state: InodeState::Committed,
        chunk_map: vec![chunk(11_200, vec![0])].into(),
        ..Default::default()
    };
    rig.store
        .plant(vec![(md::inode_key(112), md::encode(&damaged))])
        .await;
    let whole = positions(&whole);
    let marked = [committed[0], staged[1], whole[2]];
    for position in marked {
        rig.plant_mark(position, reclaiming(STALE)).await;
    }

    for _ in 0..2 {
        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    }
    let events = rig.audit.take();
    for record in [
        md::inode_key(110),
        part_key(&id, part(1)),
        md::inode_key(112),
    ] {
        assert!(
            blocked_on(&events, &record),
            "{}: {events:?}",
            name(&record)
        );
    }
    assert_eq!(rig.marker().await, None);
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&marked);
    for position in marked {
        assert_eq!(rig.mark(position).await, Some(reclaiming(STALE)));
    }
}

/// **(J5)** A `reclaiming` mark under pending obligations only, or under nothing, is left and does
/// not block: the lap certifies at `C`, and GC finishes both marks once the gate opens — never with
/// the clock before `C + grace`.
#[tokio::test]
async fn j5_a_reclaiming_mark_under_pending_obligations_or_nothing_is_left() {
    let rig = Rig::new().await;
    rig.session(1, "photos/j5p-session").await;
    rig.hold_drain(true);
    let owed = chunks_from(11_300, 1);
    rig.fleet.store_all(&owed);
    let (key, value, _) = chunks_obligation(3, &owed);
    rig.store.plant(vec![(key.clone(), value)]).await;
    let nothing = chunks_from(11_400, 1);
    rig.fleet.store_all(&nothing);
    let marked = [positions(&owed)[0], positions(&nothing)[0]];
    for position in marked {
        rig.plant_mark(position, reclaiming(STALE)).await;
    }

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        !events
            .iter()
            .any(|e| e.get("action").map(String::as_str) == Some("reclaiming-mark-named")),
        "{events:?}"
    );
    let (_, certified) = rig.marker().await.expect("not blocked");
    for position in marked {
        assert_eq!(rig.mark(position).await, Some(reclaiming(STALE)), "left");
    }
    rig.clock.set(certified + GRACE - 1);
    rig.gc().await;
    rig.assert_kept(&marked);
    rig.clock.set(certified + GRACE);
    rig.gc().await;
    rig.assert_gone(&marked);
}

/// (J5a) A committed object at `object` carries a `reclaiming` mark on one of its fragments, as a
/// restored image leaves one: a lap blocks, naming it. A production Complete then supersedes the
/// object; the mark is named only by the generation obligation. Full passes write the marker at
/// `C`, after the supersede; every GC pass before `C + grace` leaves the fragment, one at or after
/// it finishes it, and the drain then completes. The fragment is never reclaimed before the
/// supersede's own grace.
async fn j5a_reclaiming_then_superseded(
    rig: &Rig,
    prior: &[Position],
    object: &str,
    inode: InodeId,
) {
    rig.plant_mark(prior[0], reclaiming(STALE)).await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(blocked_on(&events, &md::inode_key(inode)), "{events:?}");
    assert_eq!(rig.marker().await, None);

    rig.clock.advance(GRACE / 4);
    let superseded_at = rig.now();
    let key = rig.supersede(3, object, inode, 12_900).await;
    let mut certified = None;
    for _ in 0..12 {
        rig.step().await.unwrap();
        if certified.is_none() {
            certified = rig.marker().await.map(|(_, at)| at);
        }
        let held = rig.fleet.holds(prior[0]);
        rig.gc().await;
        if held && !rig.fleet.holds(prior[0]) {
            let c = certified.expect("finished only under a marker");
            assert!(
                c >= superseded_at,
                "certified at {c}, before the supersede at {superseded_at}"
            );
            assert!(
                rig.now() >= c + GRACE,
                "finished at {}, certified {c}",
                rig.now()
            );
            assert!(rig.now() >= superseded_at + GRACE);
        }
        if rig.store.value(&key).await.is_none() && prior.iter().all(|&p| !rig.fleet.holds(p)) {
            return;
        }
        rig.clock.advance(GRACE / 4);
    }
    panic!("the drain did not complete: {:?}", rig.audit.take());
}

/// **(J5a)** A flat object.
#[tokio::test]
async fn j5a_a_reclaiming_mark_committed_then_superseded_flat() {
    let rig = Rig::new().await;
    let prior = positions(&rig.object("photos/j5a", 120, 12_000, 1).await);
    j5a_reclaiming_then_superseded(&rig, &prior, "photos/j5a", 120).await;
}

/// **(J5a)** A segmented object.
#[tokio::test]
async fn j5a_a_reclaiming_mark_committed_then_superseded_segmented() {
    let rig = Rig::new().await;
    let (prior, _) = rig.publish_segmented(1, "photos/j5as", 121, 12_100).await;
    j5a_reclaiming_then_superseded(&rig, &positions(&prior), "photos/j5as", 121).await;
}

/// (J5a, step 7) **The supersede lands inside the certifying step.** A committed object at
/// `object` carries a `reclaiming` mark on one of its fragments and a lap blocks, naming it. The
/// next step starts with `now_millis = t0`. Inside it — at the reaper's profile check, after the
/// step's reconstruction and before its cleanup reads a class — the loop's clock moves to
/// `t1 > t0` and a production Complete supersedes the object. That step's lap sees the mark under
/// the generation obligation alone, and certifies.
///
/// The certification instant is read from the loop's clock after the lap's last class reading, so
/// it is `t1`, never the step's `now_millis`: a GC pass at `t0 + grace` and one at
/// `t1 + grace − 1` leave the fragment, and a pass at `t1 + grace` finishes it. Certified at `t0`,
/// the first of those passes would finish a reclaim of a fragment whose supersede is younger than
/// one grace window.
async fn j5a_superseded_inside_the_certifying_step(
    rig: &Rig,
    prior: &[Position],
    object: &'static str,
    inode: InodeId,
) {
    rig.plant_mark(prior[0], reclaiming(STALE)).await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(blocked_on(&events, &md::inode_key(inode)), "{events:?}");
    assert_eq!(rig.marker().await, None);

    // The superseding upload stands ready, so that its Complete alone runs inside the step.
    let session = rig.session(3, object).await;
    rig.plant_parts(&session, &[(1, chunks_from(12_900, 1))])
        .await;
    let t0 = rig.now();
    let t1 = t0 + GRACE / 2;
    let (meta, clock) = (rig.store.inner.clone(), rig.clock.clone());
    rig.at_the_reapers_check(Box::new(move || {
        Box::pin(async move {
            clock.set(t1);
            complete_on(&meta, &session, object, &[1], inode).await;
        })
    }));
    rig.step().await.unwrap();
    assert!(
        rig.store.at_mpuctl.lock().unwrap().is_none(),
        "the supersede ran inside the step"
    );
    assert_eq!(rig.now(), t1, "the clock moved once, inside the step");
    assert_eq!(
        rig.store.under(b"retire:bytes:g:").await.len(),
        1,
        "the superseded generation's obligation"
    );
    assert_eq!(rig.mark(prior[0]).await, Some(reclaiming(STALE)), "left");
    assert!(
        rig.marker().await.is_some(),
        "that step's lap certifies: {:?}",
        rig.audit.take()
    );

    for at in [t0 + GRACE, t1 + GRACE - 1] {
        rig.clock.set(at);
        rig.gc().await;
        assert!(
            rig.fleet.holds(prior[0]),
            "finished at {at}: superseded at {t1}, the step began at {t0}"
        );
    }
    rig.clock.set(t1 + GRACE);
    rig.gc().await;
    assert!(!rig.fleet.holds(prior[0]), "finished at t1 + grace");
    let (_, certified) = rig.marker().await.expect("the marker stands");
    assert_eq!(certified, t1, "read after the lap's last class reading");
}

/// **(J5a, step 7)** A flat object.
#[tokio::test]
async fn j5a_a_supersede_inside_the_certifying_step_flat() {
    let rig = Rig::new().await;
    let prior = positions(&rig.object("photos/j5a7", 122, 12_200, 1).await);
    j5a_superseded_inside_the_certifying_step(&rig, &prior, "photos/j5a7", 122).await;
}

/// **(J5a, step 7)** A segmented object.
#[tokio::test]
async fn j5a_a_supersede_inside_the_certifying_step_segmented() {
    let rig = Rig::new().await;
    let (prior, _) = rig.publish_segmented(1, "photos/j5a7s", 123, 12_300).await;
    j5a_superseded_inside_the_certifying_step(&rig, &positions(&prior), "photos/j5a7s", 123).await;
}

/// **(J5)** The iteration-2 cycle (#1014) completes within six alternating passes, counting the
/// clock's advance past the marker's grace: a production Complete's generation obligation; a
/// `reclaiming`, legacy-origin mark on one of its fragments; the production post-restore pass;
/// then alternating steps and GC passes until GC has finished the reclaim, the drain has
/// completed, and the obligation is gone.
#[tokio::test]
async fn j5_the_iteration_2_cycle_completes_in_bounded_passes() {
    let rig = Rig::new().await;
    let prior = positions(&rig.object("photos/cycle", 130, 13_000, 1).await);
    let key = rig.supersede(4, "photos/cycle", 130, 13_900).await;
    rig.plant_mark(prior[0], reclaiming(STALE)).await;
    restore_on(&rig.store.inner, &rig.fleet, rig.now()).await;

    for passes in 1..=6 {
        rig.step().await.unwrap();
        rig.gc().await;
        if rig.store.value(&key).await.is_none() && prior.iter().all(|&p| !rig.fleet.holds(p)) {
            let (fence, _) = rig.marker().await.expect("certified");
            assert_eq!(fence, "1", "under the generation the restore opened");
            assert!(passes >= 3, "the gate's grace: {passes}");
            return;
        }
        rig.clock.advance(GRACE / 2);
    }
    panic!(
        "the cycle did not complete in six passes: {:?}",
        rig.audit.take()
    );
}

/// **(J6)** A structured mark whose own obligation is present is left byte-identical and does not
/// block on its own obligation's position: the lap certifies.
#[tokio::test]
async fn j6_a_structured_mark_under_its_own_obligation_is_left() {
    let rig = Rig::new().await;
    rig.session(1, "photos/j6-session").await;
    rig.hold_drain(true);
    let owed = chunks_from(14_000, 1);
    rig.fleet.store_all(&owed);
    let (key, value, event) = chunks_obligation(6, &owed);
    rig.store.plant(vec![(key, value)]).await;
    let at = positions(&owed);
    for &position in &at {
        rig.plant_mark(position, structured(STALE, &event)).await;
    }
    rig.step().await.unwrap();
    assert!(rig.marker().await.is_some(), "{:?}", rig.audit.take());
    for &position in &at {
        assert_eq!(rig.mark(position).await, Some(structured(STALE, &event)));
    }
}

/// **(J6)** A structured mark whose own obligation is present is **blocked** when the committed
/// class names the position too, then — once a production Complete supersedes that object — when
/// another obligation (the generation's) names it; GC before the drain reclaims nothing.
#[tokio::test]
async fn j6_own_obligation_and_the_committed_class_then_another_obligation_block() {
    let rig = Rig::new().await;
    rig.session(1, "photos/j6c-session").await;
    rig.hold_drain(true);
    let object = rig.object("photos/j6c", 140, 14_100, 1).await;
    let (own, own_value, event) = chunks_obligation(7, &object);
    rig.store.plant(vec![(own.clone(), own_value)]).await;
    let at = positions(&object);
    rig.plant_mark(at[0], structured(STALE, &event)).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        blocked_on(&events, &md::inode_key(140)),
        "the committed class: {events:?}"
    );
    assert_eq!(rig.marker().await, None);

    let generation = rig.supersede(8, "photos/j6c", 140, 14_900).await;
    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        blocked_on(&events, &generation),
        "another obligation: {events:?}"
    );
    assert!(!blocked_on(&events, &own), "never its own");
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);
    assert_eq!(rig.mark(at[0]).await, Some(structured(STALE, &event)));
}

/// **(J6)** A structured mark whose own obligation is present is **blocked** when the staged class
/// names the position: an unpublished part of another upload. The part is then published by the
/// production Complete and superseded by another; GC before the drain reclaims nothing.
#[tokio::test]
async fn j6_own_obligation_and_the_staged_class_block() {
    let rig = Rig::new().await;
    rig.hold_drain(true);
    let id = rig.session(1, "photos/j6s").await;
    let chunks = chunks_from(14_200, 1);
    rig.plant_parts(&id, &[(1, chunks.clone())]).await;
    let (own, own_value, event) = chunks_obligation(9, &chunks);
    rig.store.plant(vec![(own, own_value)]).await;
    let at = positions(&chunks);
    rig.plant_mark(at[0], structured(STALE, &event)).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(blocked_on(&events, &part_key(&id, part(1))), "{events:?}");
    assert_eq!(rig.marker().await, None);

    rig.complete(&id, "photos/j6s", &[1], 142).await;
    rig.supersede(10, "photos/j6s", 142, 14_950).await;
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);
}

/// **(J6)** A structured mark whose own obligation is present is **blocked** when another
/// obligation names the position **through a staged record it owes**. Upload `U`'s part 1 names
/// the position. The mark's own obligation, `U`'s `{parts: {1}}` at epoch 0, owes that record, so
/// the record is exempt and the mark alone would be left. A second obligation of `U` that owes the
/// same record — the teardown `{session, parts: all}` at epoch 2 — is another event that will
/// unreference the position, and blocks: it is the record named, never the mark's own obligation,
/// never the exempt part record, and never a third obligation of `U` that owes only part 2, which
/// no record naming the position is. GC before the drain reclaims nothing. With the teardown
/// obligation gone the same store certifies, the mark left byte-identical: it was the only block.
#[tokio::test]
async fn j6_own_obligation_and_another_obligation_through_a_staged_record_block() {
    let rig = Rig::new().await;
    rig.hold_drain(true);
    let id = rig.session(1, "photos/j6o").await;
    let chunks = chunks_from(14_500, 1);
    rig.plant_parts(&id, &[(1, chunks.clone())]).await;
    let session_obligation = |epoch: u64, value: &'static str| {
        let token = RetireToken::Session {
            upload_id: id.clone(),
            epoch,
            part: None,
        };
        let key = retire_key(RetireMode::Bytes, &token);
        decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
        (key, Bytes::from_static(value.as_bytes()), token.to_string())
    };
    let (own, own_value, event) = session_obligation(0, "{\"parts\":[[1,1]]}");
    let (owes_part_two, part_two_value, _) = session_obligation(1, "{\"parts\":[[2,2]]}");
    let (other, other_value, _) = session_obligation(2, "{\"session\":true,\"parts\":\"all\"}");
    rig.store
        .plant(vec![
            (own.clone(), own_value),
            (owes_part_two.clone(), part_two_value),
            (other.clone(), other_value),
        ])
        .await;
    let at = positions(&chunks);
    rig.plant_mark(at[0], structured(STALE, &event)).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        blocked_on(&events, &other),
        "another obligation, through the part record it owes: {events:?}"
    );
    assert!(!blocked_on(&events, &own), "never its own: {events:?}");
    assert!(
        !blocked_on(&events, &owes_part_two),
        "nor an obligation that owes no record naming the position: {events:?}"
    );
    assert!(
        !blocked_on(&events, &part_key(&id, part(1))),
        "the part record its own obligation owes is exempt: {events:?}"
    );
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);
    assert_eq!(rig.mark(at[0]).await, Some(structured(STALE, &event)));

    rig.store.remove(vec![other]).await;
    rig.step().await.unwrap();
    assert!(
        rig.marker().await.is_some(),
        "the other obligation was the only block: {:?}",
        rig.audit.take()
    );
    assert_eq!(
        rig.mark(at[0]).await,
        Some(structured(STALE, &event)),
        "left byte-identical under its own obligation"
    );
    rig.assert_kept(&at);
}

/// **(J6)** A structured mark whose own obligation is present is **blocked** when the committed
/// class names its chunk **whole**: a committed map with a wrong-length placement — damage; no
/// writer makes one — names every position of that chunk, the mark's included, on a D server the
/// short list still names and on the one it leaves out. The lap names the inode and writes no
/// marker. A production Complete then supersedes the object, and the generation obligation it
/// installs carries the placement as it stood — as an older build's Complete copied it; one now
/// refuses such a prior (#1085), so the root is made whole for the Complete and the copy damaged
/// after: now **another obligation** names the chunk whole, and the marks stay blocked, under
/// that obligation. GC before the drain reclaims nothing, and
/// the marks are left byte-identical throughout.
#[tokio::test]
async fn j6_own_obligation_and_a_committed_whole_chunk_namer_block() {
    let rig = Rig::new().await;
    rig.session(1, "photos/j6w-session").await;
    rig.hold_drain(true);
    let object = rig.object("photos/j6w", 144, 14_600, 1).await;
    let whole = rig.root(144).await;
    let mut damaged = whole.clone();
    let ChunkMap::Flat(map) = &mut damaged.chunk_map else {
        panic!("a flat root");
    };
    assert_eq!(map[0].placement.pop(), Some(2), "one D server too few");
    rig.store
        .plant(vec![(md::inode_key(144), md::encode(&damaged))])
        .await;
    // The marks' own obligation owes the chunk through a full placement: alone, it blocks nothing.
    let (own, own_value, event) = chunks_obligation(11, &object);
    rig.store.plant(vec![(own.clone(), own_value)]).await;
    let at = positions(&object);
    let marked = [at[0], at[2]];
    for position in marked {
        rig.plant_mark(position, structured(STALE, &event)).await;
    }
    let names_both = |events: &[HashMap<String, String>], record: &[u8]| {
        let under = named(events, "own-obligation-shared", record);
        marked.iter().all(|&position| {
            let mark = name(&mark_key(position));
            under
                .iter()
                .any(|event| event.get("detail").is_some_and(|d| d.contains(&mark)))
        })
    };

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(
        names_both(&events, &md::inode_key(144)),
        "the committed class, naming the chunk whole: {events:?}"
    );
    assert!(!blocked_on(&events, &own), "never its own: {events:?}");
    assert_eq!(rig.marker().await, None);

    rig.store
        .plant(vec![(md::inode_key(144), md::encode(&whole))])
        .await;
    let generation = rig.supersede(12, "photos/j6w", 144, 14_990).await;
    rig.damage_copied_placement(&generation).await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(
        names_both(&events, &generation),
        "another obligation, naming the chunk whole: {events:?}"
    );
    assert!(!blocked_on(&events, &own), "never its own: {events:?}");
    assert_eq!(rig.marker().await, None);
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);
    for position in marked {
        assert_eq!(
            rig.mark(position).await,
            Some(structured(STALE, &event)),
            "left byte-identical"
        );
    }
}

/// **(J6a)** The own-obligation exemption is exact. A session-scoped `{parts: {1}}` obligation's own
/// mark sits on a position part 1's record and part 2's record — the same upload's — both name.
/// Part 1 is owed and exempt; part 2 is not, and blocks: the lap writes no marker, the mark on a
/// position only part 1 names is not what blocks it, and GC before the drain reclaims nothing.
#[tokio::test]
async fn j6a_the_own_obligation_exemption_is_exact() {
    let rig = Rig::new().await;
    rig.hold_drain(true);
    let id = rig.session(1, "photos/j6a").await;
    let shared = chunks_from(14_300, 1);
    let only_one = chunks_from(14_400, 1);
    let first: Vec<ChunkRef> = shared.iter().chain(&only_one).cloned().collect();
    rig.plant_parts(&id, &[(1, first), (2, shared.clone())])
        .await;
    let token = RetireToken::Session {
        upload_id: id.clone(),
        epoch: 0,
        part: None,
    };
    let key = retire_key(RetireMode::Bytes, &token);
    let value = "{\"parts\":[[1,1]]}";
    decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
    rig.store
        .plant(vec![(key, Bytes::from_static(value.as_bytes()))])
        .await;
    let event = token.to_string();
    let blocked_at = positions(&shared)[0];
    let exempt_at = positions(&only_one)[0];
    rig.plant_mark(blocked_at, structured(STALE, &event)).await;
    rig.plant_mark(exempt_at, structured(STALE, &event)).await;

    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(blocked_on(&events, &part_key(&id, part(2))), "{events:?}");
    let names_mark = |position: Position| {
        let key = name(&mark_key(position));
        events
            .iter()
            .any(|event| event.get("detail").is_some_and(|d| d.contains(&key)))
    };
    assert!(
        names_mark(blocked_at),
        "the shared position is the one named: {events:?}"
    );
    let exempt_key = name(&mark_key(exempt_at));
    assert!(
        !events
            .iter()
            .any(|event| event.get("detail").is_some_and(|d| d.contains(&exempt_key))),
        "the owed part's position does not block: {events:?}"
    );
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&[blocked_at, exempt_at]);
}

/// What [`j6a_another_uploads_record`] leaves: the rig, the other upload and its record naming the
/// shared position, the two marked positions and the mark both carry.
struct AnotherUpload {
    rig: Rig,
    other: UploadId,
    their_record: Vec<u8>,
    shared_at: Position,
    own_at: Position,
    mark: Bytes,
}

/// Whether any of `events` is `record` named under `own-obligation-shared` for the mark at
/// `position`.
fn shared_with_own(events: &[HashMap<String, String>], record: &[u8], position: Position) -> bool {
    let mark = name(&mark_key(position));
    named(events, "own-obligation-shared", record)
        .iter()
        .any(|event| event.get("detail").is_some_and(|d| d.contains(&mark)))
}

/// (J6a) The exemption stops at the mark's **own upload**: "every other staged record, of the same
/// upload or not, still blocks". Two sessions made by Create, `other` and `own`, each hold a
/// staged record naming one chunk — damage; no writer stages one chunk under two sessions — of
/// the same kind and, for a part, the same number, so the upload alone tells the two records
/// apart: part 1 of each, or with `residue` an owned `sidx:` entry of each. `own`'s record (for
/// the residue, a second entry) names a second chunk alone. One position of each chunk is marked
/// under `own`'s session-scoped obligation `owed`, which owes `own`'s record and nothing of
/// `other`.
///
/// The staged class is read session by session in key order, so `own_first` numbers `own`'s
/// session below `other`'s: the exempt record is then the first the position keeps, and the
/// blocking one the second.
///
/// One step: the lap blocks, naming `other`'s record under `own-obligation-shared` for the shared
/// position — never `own`'s exempt record, never the mark's own obligation, never the position
/// `own` alone names — and writes no marker. GC before the drain then reclaims nothing, and both
/// marks are left byte-identical.
async fn j6a_another_uploads_record(
    owed: &'static str,
    residue: bool,
    own_first: bool,
) -> AnotherUpload {
    let case = format!("{owed}, residue {residue}, own first {own_first}");
    let rig = Rig::new().await;
    rig.hold_drain(true);
    let (theirs, ours) = if own_first { (2, 1) } else { (1, 2) };
    let other = rig.session(theirs, "photos/j6a-other").await;
    let own = rig.session(ours, "photos/j6a-own").await;
    let shared = chunks_from(14_700, 1);
    let alone = chunks_from(14_800, 1);
    let (own_records, their_record) = if residue {
        let entry = |id: &UploadId, chunk: &ChunkRef| {
            let placement = StagedPlacement::new(RS21, chunk.placement.clone()).unwrap();
            let entry = OwnedEntry::new(id.clone(), T0 + 10 * GRACE, placement).to_pending();
            (sidx_key(id, part(2), chunk.id), md::encode(&entry))
        };
        let puts = vec![
            entry(&own, &shared[0]),
            entry(&own, &alone[0]),
            entry(&other, &shared[0]),
        ];
        let keys: Vec<Vec<u8>> = puts.iter().map(|(key, _)| key.clone()).collect();
        rig.fleet.store_all(&shared);
        rig.fleet.store_all(&alone);
        rig.store.plant(puts).await;
        (keys[..2].to_vec(), keys[2].clone())
    } else {
        let both: Vec<ChunkRef> = shared.iter().chain(&alone).cloned().collect();
        rig.plant_parts(&own, &[(1, both)]).await;
        rig.plant_parts(&other, &[(1, shared.clone())]).await;
        (vec![part_key(&own, part(1))], part_key(&other, part(1)))
    };
    let token = RetireToken::Session {
        upload_id: own.clone(),
        epoch: 0,
        part: None,
    };
    let obligation = retire_key(RetireMode::Bytes, &token);
    decode_retire_obligation(&obligation, owed.as_bytes()).expect("a valid obligation");
    rig.store
        .plant(vec![(
            obligation.clone(),
            Bytes::from_static(owed.as_bytes()),
        )])
        .await;
    let mark = structured(STALE, &token.to_string());
    let (shared_at, own_at) = (positions(&shared)[0], positions(&alone)[0]);
    for position in [shared_at, own_at] {
        rig.plant_mark(position, mark.clone()).await;
    }

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked, "{case}");
    let events = rig.audit.take();
    assert!(
        shared_with_own(&events, &their_record, shared_at),
        "{case}: the other upload's record, for the shared position: {events:?}"
    );
    for record in own_records.iter().chain([&obligation]) {
        assert!(
            !blocked_on(&events, record),
            "{case}: never its own: {events:?}"
        );
    }
    let own_mark = name(&mark_key(own_at));
    assert!(
        !events
            .iter()
            .any(|event| event.get("detail").is_some_and(|d| d.contains(&own_mark))),
        "{case}: the position its own upload alone names does not block: {events:?}"
    );
    assert_eq!(rig.marker().await, None, "{case}");
    rig.clock.advance(3 * GRACE);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&[shared_at, own_at]);
    for position in [shared_at, own_at] {
        assert_eq!(
            rig.mark(position).await,
            Some(mark.clone()),
            "{case}: left byte-identical"
        );
    }
    AnotherUpload {
        rig,
        other,
        their_record,
        shared_at,
        own_at,
        mark,
    }
}

/// **(J6a)** Another upload's part of the very number the mark's own `{parts: {1}}` obligation
/// holds is not owed by it, and blocks ([`j6a_another_uploads_record`]). That part is then
/// published by the production Complete and superseded by another: its `part:` record awaits the
/// records drain, so the lap still blocks on it and writes no marker, and GC before the drain
/// reclaims nothing.
#[tokio::test]
async fn j6a_another_uploads_part_of_the_owed_number_blocks() {
    let AnotherUpload {
        rig,
        other,
        their_record,
        shared_at,
        own_at,
        mark,
    } = j6a_another_uploads_record("{\"parts\":[[1,1]]}", false, false).await;

    rig.complete(&other, "photos/j6a-other", &[1], 146).await;
    rig.supersede(3, "photos/j6a-other", 146, 14_990).await;
    // The refusal no longer holds the records drain, so it is held by its own commit fault.
    rig.hold_records(true);
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(
        shared_with_own(&events, &their_record, shared_at),
        "the published part's record, until its records drain: {events:?}"
    );
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&[shared_at, own_at]);
    for position in [shared_at, own_at] {
        assert_eq!(
            rig.mark(position).await,
            Some(mark.clone()),
            "left byte-identical"
        );
    }
}

/// **(J6a)** Whatever the mark's own obligation owes of its own upload — part 1 through
/// `{parts: {1}}`, every part through `all`, the residue through `{session}` — it owes nothing of
/// another upload: that upload's part 1, or its owned `sidx:` entry, blocks
/// ([`j6a_another_uploads_record`]), whichever of the two sessions the staged class reads first.
/// With the other upload's record gone the same store certifies, both marks left byte-identical
/// and their fragments kept: it was the only block.
#[tokio::test]
async fn j6a_another_uploads_record_is_the_only_block_whatever_the_payload_owes() {
    for (owed, residue) in [
        ("{\"parts\":[[1,1]]}", false),
        ("{\"session\":true,\"parts\":\"all\"}", false),
        ("{\"session\":true,\"parts\":\"all\"}", true),
        ("{\"session\":true}", true),
    ] {
        for own_first in [false, true] {
            let AnotherUpload {
                rig,
                other,
                their_record,
                shared_at,
                own_at,
                mark,
            } = j6a_another_uploads_record(owed, residue, own_first).await;
            let mut gone = vec![their_record];
            if !residue {
                gone.push(psum_key(&other, part(1)));
            }
            rig.store.remove(gone).await;
            rig.step().await.unwrap();
            assert!(
                rig.marker().await.is_some(),
                "{owed}, own first {own_first}: the other upload's record was the only block: {:?}",
                rig.audit.take()
            );
            for position in [shared_at, own_at] {
                assert_eq!(
                    rig.mark(position).await,
                    Some(mark.clone()),
                    "{owed}, own first {own_first}: left byte-identical under its own obligation"
                );
            }
            rig.assert_kept(&[shared_at, own_at]);
        }
    }
}

/// **(J7)** An undecodable mark is left and never acted on: the lap certifies past it, and GC never
/// touches it or its fragment.
#[tokio::test]
async fn j7_an_undecodable_mark_is_left() {
    let rig = Rig::new().await;
    let chunks = chunks_from(15_000, 1);
    rig.fleet.store_all(&chunks);
    let at = positions(&chunks)[0];
    rig.plant_mark(at, Bytes::from_static(b"not a mark")).await;
    rig.certify(2).await;
    rig.clock.advance(3 * GRACE);
    rig.gc().await;
    rig.assert_kept(&[at]);
    assert_eq!(rig.mark(at).await, Some(Bytes::from_static(b"not a mark")));
}

/// **(J8)** An unnamed mark is left: GC's ordinary input, reclaimed once the gate opens one grace
/// after certification.
#[tokio::test]
async fn j8_an_unnamed_mark_is_left_for_gc() {
    let rig = Rig::new().await;
    let chunks = chunks_from(15_100, 1);
    rig.fleet.store_all(&chunks);
    let at = positions(&chunks)[0];
    rig.plant_mark(at, legacy(STALE)).await;
    rig.step().await.unwrap();
    let (_, certified) = rig.marker().await.expect("not blocked");
    assert_eq!(rig.mark(at).await, Some(legacy(STALE)));
    rig.clock.set(certified + GRACE - 1);
    rig.gc().await;
    rig.assert_kept(&[at]);
    rig.clock.set(certified + GRACE);
    rig.gc().await;
    rig.assert_gone(&[at]);
}

// ─────────────────────────────── (R) races ───────────────────────────────

/// (R1, R3) A committed object at `photos/r1`, one of whose fragments carries a stale mark the
/// cleanup judges a drop by. `moved` runs between the cleanup's reading and its drop's commit;
/// the drop must not land over it.
async fn r1_rig() -> (Rig, Vec<Position>) {
    let rig = Rig::new().await;
    let at = positions(&rig.object("photos/r1", 160, 16_000, 1).await);
    rig.plant_mark(at[0], legacy(STALE)).await;
    (rig, at)
}

/// **(R1)** A production inline unlink of the object lands between the cleanup's reading and its
/// drop's commit: the drop fails, the unlink's mark survives, and the fragments go only after its
/// grace.
#[tokio::test]
async fn r1_an_unlink_before_the_drop_commits_wins() {
    let (rig, at) = r1_rig().await;
    let unlinked_at = rig.now();
    let meta = rig.store.inner.clone();
    rig.store.arm(
        When::Drop,
        Box::new(move || {
            Box::pin(async move {
                let unlinked = md::unlink(&*meta, None, ROOT, "photos/r1", unlinked_at)
                    .await
                    .unwrap()
                    .expect("the object existed");
                assert_eq!(unlinked.outcome, CommitOutcome::Committed);
            })
        }),
    );

    rig.step().await.unwrap();
    assert!(rig.store.fired(), "the unlink ran before the drop's commit");
    r1_the_mover_won(&rig, &at, unlinked_at).await;
}

/// **(R1, R3)** A production overwrite replaces the inode the drop judged by, naming other chunks,
/// between the cleanup's reading and its drop's commit: the drop fails, the overwrite's mark
/// survives, and the fragment is reclaimed only after that mark's grace.
#[tokio::test]
async fn r1_r3_an_overwrite_before_the_drop_commits_wins() {
    let (rig, at) = r1_rig().await;
    let overwritten_at = rig.now();
    let meta = rig.store.inner.clone();
    let fleet = rig.fleet.clone();
    rig.store.arm(
        When::Drop,
        Box::new(move || {
            Box::pin(async move { overwrite_on(&meta, &fleet, 160, 16_900, overwritten_at).await })
        }),
    );

    rig.step().await.unwrap();
    assert!(
        rig.store.fired(),
        "the overwrite ran before the drop's commit"
    );
    r1_the_mover_won(&rig, &at, overwritten_at).await;
}

/// The mover's mark stands on every prior position, the cleanup dropped none, and full passes
/// reclaim the prior no sooner than that mark's grace.
async fn r1_the_mover_won(rig: &Rig, at: &[Position], moved_at: u64) {
    let events = rig.audit.take();
    assert!(!dropped(at[0], &events), "{events:?}");
    for &position in at {
        let stored = rig.mark(position).await.expect("the mover's mark");
        let mark = decode_orphan_mark(&stored).unwrap();
        assert_eq!(mark.orphaned_at_millis(), moved_at, "{position:?}");
    }
    let pass = events
        .iter()
        .find(|event| event.get("action").map(String::as_str) == Some("pass"))
        .expect("the pass's own event");
    assert_eq!(pass.get("moot").map(String::as_str), Some("1"), "{pass:?}");
    rig.full_passes_until_gone(at, GRACE / 4, 12, moved_at + GRACE)
        .await;
}

/// **(R1)** A production Complete supersedes the object between the cleanup's reading and its
/// drop's commit: the drop fails, and the mark — which the Complete did not touch — is unsettled,
/// so the lap blocks and writes no marker. The next lap judges the generation obligation's namer
/// and certifies; the prior is reclaimed only after the drain's marks' grace.
#[tokio::test]
async fn r1_a_complete_before_the_drop_commits_wins() {
    let (rig, at) = r1_rig().await;
    let id = rig.session(1, "photos/r1").await;
    rig.plant_parts(&id, &[(1, chunks_from(16_950, 1))]).await;
    rig.hold_drain(true);
    let meta = rig.store.inner.clone();
    let session = id.clone();
    rig.store.arm(
        When::Drop,
        Box::new(move || {
            Box::pin(async move { complete_on(&meta, &session, "photos/r1", &[1], 160).await })
        }),
    );

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    assert!(
        rig.store.fired(),
        "the Complete ran before the drop's commit"
    );
    let superseded_at = rig.now();
    let events = rig.audit.take();
    assert!(!dropped(at[0], &events), "{events:?}");
    assert!(
        blocked_on(&events, &mark_key(at[0])),
        "unsettled: {events:?}"
    );
    assert_eq!(rig.mark(at[0]).await, Some(legacy(STALE)));
    assert_eq!(rig.marker().await, None);
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);

    rig.retire_records(&id).await;
    rig.step().await.unwrap();
    let events = rig.audit.take();
    assert!(
        dropped(at[0], &events),
        "under the generation obligation: {events:?}"
    );
    assert!(rig.marker().await.is_some());
    rig.hold_drain(false);
    rig.full_passes_until_gone(&at, GRACE / 4, 12, superseded_at + GRACE)
        .await;
}

/// The `seg:` record of `group` that holds chunk `id`, and the bytes a repoint of that chunk would
/// leave under it: the same record with the chunk's fragments on other D servers.
async fn repointed_segment(rig: &Rig, group: &SegmentGroup, id: ChunkId) -> (Vec<u8>, Bytes) {
    for index in 0.. {
        let key = seg_key(group, index).unwrap();
        let stored = rig.store.value(&key).await.expect("a segment holds it");
        let record: SegmentRecord = md::decode(&stored).unwrap();
        if record.chunks().iter().all(|chunk| chunk.id != id) {
            continue;
        }
        let offset = record.byte_offset();
        let mut chunks = record.into_chunks();
        for chunk in chunks.iter_mut().filter(|chunk| chunk.id == id) {
            chunk.placement.reverse();
        }
        let rewritten = md::encode(&SegmentRecord::new(chunks, offset).unwrap());
        assert_ne!(rewritten, stored);
        return (key, rewritten);
    }
    unreachable!("the group's segments hold every chunk of the object")
}

/// (R3) A segmented object at `object` under `inode`, one of whose fragments carries a stale mark
/// the cleanup judges a drop by through a `seg:` record — the committed root's, or, when
/// `superseded`, the group of the generation obligation a production Complete installed with the
/// drain held off. Between the cleanup's reading and its drop's commit that `seg:` record is
/// rewritten to place the chunk elsewhere, and nothing else changes: not the root, not the
/// obligation, not the mark. The drop must lose on the `seg:` record's bytes alone: the mark stays
/// as read, unsettled, the lap blocks, and no marker is written.
async fn r3_a_segment_record_moves(n: u64, object: &str, inode: InodeId, superseded: bool) {
    let rig = Rig::new().await;
    let (chunks, group) = rig
        .publish_segmented(n, object, inode, 16_000 + 500 * n as ChunkId)
        .await;
    let at = positions(&chunks[5..6]);
    rig.plant_mark(at[0], legacy(STALE)).await;
    let namer = if superseded {
        rig.hold_drain(true);
        rig.supersede(n + 1, object, inode, 16_990 + n as ChunkId)
            .await
    } else {
        md::inode_key(inode)
    };
    let namer_bytes = rig.store.value(&namer).await.expect("the namer");
    let (seg, rewritten) = repointed_segment(&rig, &group, chunks[5].id).await;
    let meta = rig.store.inner.clone();
    let put = (seg.clone(), rewritten.clone());
    rig.store.arm(
        When::Drop,
        Box::new(move || {
            Box::pin(async move {
                let landed = meta.commit(WriteBatch::new().put(put.0, put.1)).await;
                assert_eq!(landed.unwrap(), CommitOutcome::Committed);
            })
        }),
    );

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked, "{object}");
    assert!(
        rig.store.fired(),
        "{object}: the record moved before the drop's commit"
    );
    let events = rig.audit.take();
    assert!(!dropped(at[0], &events), "{object}: {events:?}");
    assert!(
        blocked_on(&events, &mark_key(at[0])),
        "{object}: unsettled: {events:?}"
    );
    assert_eq!(
        rig.mark(at[0]).await,
        Some(legacy(STALE)),
        "{object}: the drop did not land"
    );
    assert_eq!(rig.marker().await, None, "{object}");
    assert_eq!(
        rig.store.value(&namer).await,
        Some(namer_bytes),
        "{object}: the namer's own record never changed"
    );
    assert_eq!(rig.store.value(&seg).await, Some(rewritten), "{object}");
}

/// **(R3)** The `seg:` record of a committed segmented root moves under a drop.
#[tokio::test]
async fn r3_a_committed_segment_record_rewritten_before_the_drop_commits_wins() {
    r3_a_segment_record_moves(1, "photos/r3s", 165, false).await;
}

/// **(R3)** The `seg:` record of a pending segmented generation's group moves under a drop.
#[tokio::test]
async fn r3_an_obligations_segment_record_rewritten_before_the_drop_commits_wins() {
    r3_a_segment_record_moves(3, "photos/r3g", 166, true).await;
}

/// (R2) One run: a stale legacy mark on a fragment of an unpublished part of session 1; before
/// the cleanup's `nth` page under `prefix`, the production Complete publishes the part and the
/// records drain's exact deletes retire its `part:`/`psum:` records. The mark ends dropped (seen
/// as committed) or the lap blocks (seen as staged) — never a marker with the mark in place. Then a
/// production Complete supersedes the object, and GC before the drain reclaims nothing — on the
/// uncapped backend only: GC reads `inode:` with one whole-prefix scan, which fails past the scan
/// cap on this base (`gc.rs`, `referenced_fragments`). Whether the mark was dropped.
async fn r2_run(prefix: &[u8], nth: usize, cap: Option<usize>) -> bool {
    let rig = match cap {
        Some(cap) => Rig::capped(cap).await,
        None => Rig::new().await,
    };
    let id = rig.session(1, "photos/r2").await;
    let marked = chunks_from(17_000, 1);
    rig.plant_parts(&id, &[(1, marked.clone())]).await;
    let other = rig.session(2, "photos/r2-other").await;
    rig.plant_parts(
        &other,
        &[
            (1, chunks_from(17_100, 1)),
            (2, chunks_from(17_101, 1)),
            (3, chunks_from(17_102, 1)),
        ],
    )
    .await;
    rig.session(3, "photos/r2-third").await;
    for (i, object) in ["photos/r2-a", "photos/r2-b", "photos/r2-c"]
        .into_iter()
        .enumerate()
    {
        rig.object(object, 171 + i as InodeId, 17_200 + 10 * i as ChunkId, 1)
            .await;
    }
    for n in 20..23 {
        let chunks = chunks_from(17_300 + ChunkId::from(n), 1);
        rig.fleet.store_all(&chunks);
        let (key, value, _) = chunks_obligation(n, &chunks);
        rig.store.plant(vec![(key, value)]).await;
    }
    rig.hold_drain(true);
    let at = positions(&marked)[0];
    rig.plant_mark(at, legacy(STALE)).await;
    let meta = rig.store.inner.clone();
    let session = id.clone();
    rig.store.arm(
        When::Page {
            prefix: prefix.to_vec(),
            nth,
        },
        Box::new(move || {
            Box::pin(async move {
                complete_on(&meta, &session, "photos/r2", &[1], 170).await;
                retire_records_on(&meta, &session).await;
            })
        }),
    );

    let outcome = rig.step().await.unwrap();
    let label = format!("{} page {nth}, cap {cap:?}", name(prefix));
    assert!(rig.store.fired(), "{label}: the interleaving ran");
    let events = rig.audit.take();
    let was_dropped = dropped(at, &events);
    let mark = rig.mark(at).await;
    if was_dropped {
        assert_eq!(mark, None, "{label}");
    } else {
        assert_eq!(
            outcome,
            Reconciled::Blocked,
            "{label}: seen as staged: {events:?}"
        );
        assert!(
            blocked_on(&events, &part_key(&id, part(1))),
            "{label}: {events:?}"
        );
        assert_eq!(mark, Some(legacy(STALE)), "{label}");
    }
    assert!(
        rig.marker().await.is_none() || mark.is_none(),
        "{label}: a marker with the mark in place: {events:?}"
    );

    if cap.is_none() {
        rig.clock.advance(GRACE);
        rig.supersede(9, "photos/r2", 170, 17_900).await;
        rig.gc_before_the_drain().await;
        rig.assert_kept(&positions(&marked));
    }
    was_dropped
}

/// **(R2)** A leave verdict never rests on a torn reading: the publish lands at the first page read
/// of each class's prefix in turn — the session listing, the `sidx:` and `part:` ranges, `inode:`,
/// `retire:bytes:` — and every run ends dropped or blocked. Both endings occur.
#[tokio::test]
async fn r2_a_publish_during_the_reading_is_seen_by_one_class_or_the_next() {
    let mut endings = BTreeSet::new();
    for prefix in [
        &b"mpu:"[..],
        b"sidx:",
        b"part:",
        b"inode:",
        b"retire:bytes:",
    ] {
        endings.insert(r2_run(prefix, 1, None).await);
    }
    assert_eq!(endings.len(), 2, "both a drop and a block occurred");
}

/// **(R2)** The same at a page boundary **inside** each class, the backend's pages two rows long.
#[tokio::test]
async fn r2_a_publish_at_a_page_boundary_inside_a_class() {
    for prefix in [
        &b"mpu:"[..],
        b"sidx:",
        b"part:",
        b"inode:",
        b"retire:bytes:",
    ] {
        r2_run(prefix, 2, Some(2)).await;
    }
}

/// (R2) One run of a **supersede** during the reading: a committed flat object at `photos/r2v`
/// with a stale legacy mark on one of its fragments, and a session whose one part is staged to
/// replace it. Before the cleanup's `nth` page under `prefix`, the production Complete supersedes
/// the object with the drain held off: the root now names other chunks, and a generation
/// obligation names the prior. The committed maps are read **before** the pending obligations, so
/// the position is never seen by neither. The mark ends dropped — the reading saw the supersede
/// whole, and the obligation names the position through a trusted placement — or the lap blocks:
/// the reading saw the prior root, and the drop it judged by that root lost to the root's move.
/// Never a marker with the mark in place. The next step settles it — the mark dropped, the marker
/// written — and GC before the drain reclaims nothing, on the uncapped backend only (`r2_run`).
/// Whether the first step dropped the mark.
async fn r2_supersede_run(prefix: &[u8], nth: usize, cap: Option<usize>) -> bool {
    let rig = match cap {
        Some(cap) => Rig::capped(cap).await,
        None => Rig::new().await,
    };
    let prior = rig.object("photos/r2v", 180, 18_000, 1).await;
    let id = rig.session(1, "photos/r2v").await;
    rig.plant_parts(&id, &[(1, chunks_from(18_050, 1))]).await;
    rig.session(2, "photos/r2v-second").await;
    rig.session(3, "photos/r2v-third").await;
    for (i, object) in ["photos/r2v-a", "photos/r2v-b", "photos/r2v-c"]
        .into_iter()
        .enumerate()
    {
        rig.object(object, 181 + i as InodeId, 18_200 + 10 * i as ChunkId, 1)
            .await;
    }
    for n in 30..33 {
        let chunks = chunks_from(18_300 + ChunkId::from(n), 1);
        rig.fleet.store_all(&chunks);
        let (key, value, _) = chunks_obligation(n, &chunks);
        rig.store.plant(vec![(key, value)]).await;
    }
    rig.hold_drain(true);
    let at = positions(&prior)[0];
    rig.plant_mark(at, legacy(STALE)).await;
    let meta = rig.store.inner.clone();
    let session = id.clone();
    rig.store.arm(
        When::Page {
            prefix: prefix.to_vec(),
            nth,
        },
        Box::new(move || {
            Box::pin(async move { complete_on(&meta, &session, "photos/r2v", &[1], 180).await })
        }),
    );

    let outcome = rig.step().await.unwrap();
    let label = format!("supersede at {} page {nth}, cap {cap:?}", name(prefix));
    assert!(rig.store.fired(), "{label}: the interleaving ran");
    let events = rig.audit.take();
    let was_dropped = dropped(at, &events);
    let mark = rig.mark(at).await;
    if was_dropped {
        assert_eq!(mark, None, "{label}");
    } else {
        assert_eq!(
            outcome,
            Reconciled::Blocked,
            "{label}: judged by the prior root: {events:?}"
        );
        assert!(
            blocked_on(&events, &mark_key(at)),
            "{label}: unsettled: {events:?}"
        );
        assert_eq!(mark, Some(legacy(STALE)), "{label}");
    }
    assert!(
        rig.marker().await.is_none() || mark.is_none(),
        "{label}: a marker with the mark in place: {events:?}"
    );

    rig.retire_records(&id).await;
    rig.certify(2).await;
    assert_eq!(
        rig.mark(at).await,
        None,
        "{label}: under the generation obligation"
    );
    if cap.is_none() {
        rig.clock.advance(3 * GRACE);
        rig.gc_before_the_drain().await;
        rig.assert_kept(&positions(&prior));
    }
    was_dropped
}

/// **(R2)** The reading order between the committed maps and the pending obligations: a supersede
/// moves a position's namer from the first to the second, so reading them in that order never
/// misses it. The supersede lands at the first page read of the session listing, of `inode:` and
/// of `retire:bytes:` in turn; every run ends dropped or blocked, and both endings occur.
#[tokio::test]
async fn r2_a_supersede_during_the_reading_is_seen_by_one_class_or_the_next() {
    let mut endings = BTreeSet::new();
    for prefix in [&b"mpu:"[..], b"inode:", b"retire:bytes:"] {
        endings.insert(r2_supersede_run(prefix, 1, None).await);
    }
    assert_eq!(endings.len(), 2, "both a drop and a block occurred");
}

/// **(R2)** The same at a page boundary **inside** each class, the backend's pages two rows long.
#[tokio::test]
async fn r2_a_supersede_at_a_page_boundary_inside_a_class() {
    for prefix in [&b"mpu:"[..], b"inode:", b"retire:bytes:"] {
        r2_supersede_run(prefix, 2, Some(2)).await;
    }
}

/// The clock a part is staged and committed on — the rig's — its chunk ids, and a timer that
/// never fires.
struct Staging {
    clock: ManualClock,
    next_chunk: ChunkId,
}

impl StageClock for Staging {
    fn now_millis(&self) -> u64 {
        self.clock.now_millis()
    }
}

impl StageRuntime for Staging {
    fn next_chunk_id(&mut self) -> ChunkId {
        self.next_chunk += 1;
        self.next_chunk
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// (R2) One run of a **part commit** during the reading. Session 1's part 1, four chunks, is
/// staged by the production `stage_part`: owned `sidx:` entries hold its chunks, and a stale
/// legacy mark sits on a fragment of the first chunk and of the last. Before the cleanup's `nth`
/// page of that session's `range` (`sidx` or `part`), the production `commit_part` lands: one
/// commit deletes the owned entries and writes the `part:` record. A session's owned entries are
/// read **before** its part records, so a chunk that moves from the first to the second during
/// the reading is never seen by neither: the lap blocks naming a staged record of the session for
/// each mark, both marks stay, and no marker is written. GC then keeps the fragments (on the
/// uncapped backend only, `r2_run`).
async fn r2_part_commit_run(range: &str, nth: usize, cap: Option<usize>) {
    let rig = match cap {
        Some(cap) => Rig::capped(cap).await,
        None => Rig::new().await,
    };
    let label = format!("part commit at {range} page {nth}, cap {cap:?}");
    let id = rig.session(1, "photos/r2p").await;
    rig.hold_drain(true);
    let mut topology = Topology::default();
    for server in rig.fleet.ids() {
        topology.register(server, format!("d{server}"));
    }
    let attempt_id = attempt(1);
    let request = StageRequest {
        upload_id: &id,
        part_number: part(1),
        attempt_id: &attempt_id,
        max_inflight_parts: MAX_INFLIGHT_PARTS,
        lease_ttl_millis: 10_000,
        chunk_size: 32,
        scheme: RS21,
        topology: &topology,
        write_window_millis: 3_000,
        max_part_chunks: MAX_PART_CHUNKS,
        body_idle_millis: 1_000_000,
    };
    let mut runtime = Staging {
        clock: rig.clock.clone(),
        next_chunk: 19_000,
    };
    let body: StoreResult<Bytes> = Ok(Bytes::from(vec![7_u8; 100]));
    let staged = stage_part(
        &*rig.store.inner,
        &rig.fleet,
        &mut runtime,
        &request,
        stream::iter(vec![body]),
    )
    .await;
    let Ok(StageOutcome::Staged(staged)) = staged else {
        panic!("{label}: the part stages: {staged:?}")
    };
    let chunks = staged.chunks().to_vec();
    assert_eq!(chunks.len(), 4, "{label}");
    let owned = rig.store.under(format!("sidx:{id}:").as_bytes()).await;
    assert_eq!(owned.len(), 4, "{label}: an owned entry per chunk");
    assert_eq!(rig.store.value(&part_key(&id, part(1))).await, None);
    let at = positions(&chunks);
    let marked = [at[0], at[at.len() - 1]];
    for position in marked {
        rig.plant_mark(position, legacy(STALE)).await;
    }
    let meta = rig.store.inner.clone();
    rig.store.arm(
        When::Page {
            prefix: format!("{range}:{id}:").into_bytes(),
            nth,
        },
        Box::new(move || {
            Box::pin(async move {
                let committed = commit_part(&*meta, &runtime, *staged).await;
                assert!(
                    matches!(committed, Ok(UploadPartOutcome::Committed { .. })),
                    "{committed:?}"
                );
            })
        }),
    );

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked, "{label}");
    assert!(rig.store.fired(), "{label}: the part commit ran");
    assert_eq!(
        rig.store
            .under(format!("sidx:{id}:").as_bytes())
            .await
            .len(),
        0,
        "{label}: the commit moved every owned entry"
    );
    let record = part_key(&id, part(1));
    assert!(rig.store.value(&record).await.is_some(), "{label}");
    let events = rig.audit.take();
    for position in marked {
        let mark = format!("the mark {} ", name(&mark_key(position)));
        let blocks: Vec<_> = events
            .iter()
            .filter(|event| {
                event.get("action").map(String::as_str) == Some("staged-named")
                    && event
                        .get("detail")
                        .is_some_and(|detail| detail.starts_with(&mark))
            })
            .collect();
        assert_eq!(blocks.len(), 1, "{label}: {position:?}: {events:?}");
        let namer = blocks[0].get("record").expect("the staged record");
        assert!(
            *namer == name(&record) || owned.keys().any(|key| *namer == name(key)),
            "{label}: {position:?} named by a staged record of the session: {namer}"
        );
        assert!(!dropped(position, &events), "{label}: {events:?}");
        assert_eq!(
            rig.mark(position).await,
            Some(legacy(STALE)),
            "{label}: {position:?}"
        );
    }
    assert_eq!(rig.marker().await, None, "{label}");
    if cap.is_none() {
        rig.clock.advance(3 * GRACE);
        rig.gc_before_the_drain().await;
        rig.assert_kept(&marked);
    }
}

/// **(R2)** The reading order **inside** the staged class: a part commit moves a chunk from the
/// session's owned `sidx:` entries to its `part:` record in one commit, so the entries are read
/// first. The production `commit_part` lands at the first page read of the session's `sidx:`
/// range and of its `part:` range in turn, and — the backend's pages two rows long — between the
/// two pages of its `sidx:` range, which leaves the last chunks to the `part:` reading alone.
#[tokio::test]
async fn r2_a_part_commit_during_the_reading_is_seen_by_one_staged_range_or_the_next() {
    r2_part_commit_run("sidx", 1, None).await;
    r2_part_commit_run("part", 1, None).await;
    r2_part_commit_run("sidx", 2, Some(2)).await;
}

// ─────────────────────────────── (K) completion ───────────────────────────────

/// (K1) One step over a store holding one unreadable `record`: the lap reaches the end of the
/// ledger, reports blocked naming the record, drops nothing, and writes no marker.
async fn k1_blocked_on(rig: &Rig, record: &[u8]) {
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(
        !named(&events, "unreadable-record", record).is_empty(),
        "{}: {events:?}",
        name(record)
    );
    assert!(
        !events
            .iter()
            .any(|e| e.get("action").map(String::as_str) == Some("drop-mark")),
        "a reading that met an unreadable record drops nothing: {events:?}"
    );
    let pass = events
        .iter()
        .find(|event| event.get("action").map(String::as_str) == Some("pass"))
        .expect("the pass's own event");
    assert_eq!(
        pass.get("at_end").map(String::as_str),
        Some("true"),
        "{pass:?}"
    );
    assert_eq!(rig.marker().await, None);
}

/// A committed object carrying a stale mark the cleanup would drop, beside the unreadable record.
async fn k1_with_a_droppable_mark(rig: &Rig) -> Position {
    let at = positions(&rig.object("photos/k1-beside", 299, 29_900, 1).await)[0];
    rig.plant_mark(at, legacy(STALE)).await;
    at
}

/// **(K1)** An inode that does not decode.
#[tokio::test]
async fn k1_an_undecodable_inode_blocks_until_repaired() {
    let rig = Rig::new().await;
    let beside = k1_with_a_droppable_mark(&rig).await;
    let key = md::inode_key(200);
    rig.store
        .plant(vec![(key.clone(), Bytes::from_static(b"not an inode"))])
        .await;
    k1_blocked_on(&rig, &key).await;
    assert_eq!(rig.mark(beside).await, Some(legacy(STALE)));
    rig.store.remove(vec![key]).await;
    rig.certify(2).await;
    assert_eq!(
        rig.mark(beside).await,
        None,
        "dropped once the reading is whole"
    );
}

/// The segmented object `photos/k1s` under inode 201, and its group's `seg:` key `index`.
async fn k1_segmented(rig: &Rig) -> (Vec<ChunkRef>, SegmentGroup) {
    rig.publish_segmented(1, "photos/k1s", 201, 20_100).await
}

/// **(K1)** A `seg:` record that does not decode: the root it belongs to is named.
#[tokio::test]
async fn k1_an_undecodable_segment_record_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    let (_, group) = k1_segmented(&rig).await;
    let seg = seg_key(&group, 1).unwrap();
    let kept = rig.store.value(&seg).await.unwrap();
    rig.store
        .plant(vec![(seg.clone(), Bytes::from_static(b"not a segment"))])
        .await;
    k1_blocked_on(&rig, &md::inode_key(201)).await;
    rig.store.plant(vec![(seg, kept)]).await;
    rig.certify(2).await;
}

/// **(K1)** A segmented map whose `seg:` records all decode but whose extents disagree with the
/// root's table (the resolver's `SegmentBoundsMismatch`): blocked naming the root. After the map
/// is repaired the lap drops the stale mark on it and certifies; a production Complete then
/// supersedes the object, and GC before the drain reclaims nothing.
#[tokio::test]
async fn k1_a_segment_extents_mismatch_blocks_until_repaired() {
    let rig = Rig::new().await;
    let (chunks, group) = k1_segmented(&rig).await;
    let at = positions(&chunks);
    rig.plant_mark(at[7], legacy(STALE)).await;
    let (zero, one) = (seg_key(&group, 0).unwrap(), seg_key(&group, 1).unwrap());
    let (first, second) = (
        rig.store.value(&zero).await.unwrap(),
        rig.store.value(&one).await.unwrap(),
    );
    assert!(
        md::decode::<SegmentRecord>(&second).is_ok(),
        "each record decodes"
    );
    rig.store
        .plant(vec![
            (zero.clone(), second.clone()),
            (one.clone(), first.clone()),
        ])
        .await;
    k1_blocked_on(&rig, &md::inode_key(201)).await;
    assert_eq!(rig.mark(at[7]).await, Some(legacy(STALE)));

    rig.store.plant(vec![(zero, first), (one, second)]).await;
    rig.certify(2).await;
    assert_eq!(rig.mark(at[7]).await, None);
    rig.clock.advance(GRACE);
    rig.supersede(2, "photos/k1s", 201, 20_900).await;
    rig.gc_before_the_drain().await;
    rig.assert_kept(&at);
}

/// **(K1)** A segmented map with a `seg:` index gap (the resolver's `SegmentAbsent`).
#[tokio::test]
async fn k1_a_segment_gap_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    let (_, group) = k1_segmented(&rig).await;
    let seg = seg_key(&group, 1).unwrap();
    let kept = rig.store.value(&seg).await.unwrap();
    rig.store.remove(vec![seg.clone()]).await;
    k1_blocked_on(&rig, &md::inode_key(201)).await;
    rig.store.plant(vec![(seg, kept)]).await;
    rig.certify(2).await;
}

/// **(K1)** A `part:` record that does not decode.
#[tokio::test]
async fn k1_an_undecodable_part_record_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    let id = rig.session(1, "photos/k1p").await;
    let key = part_key(&id, part(1));
    rig.store
        .plant(vec![(key.clone(), Bytes::from_static(b"not a part"))])
        .await;
    k1_blocked_on(&rig, &key).await;
    rig.plant_parts(&id, &[(1, chunks_from(20_200, 1))]).await;
    rig.certify(2).await;
}

/// **(K1)** An `sidx:` entry whose key names no chunk: its positions are unknown.
#[tokio::test]
async fn k1_an_unparsable_staged_index_entry_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    let id = rig.session(1, "photos/k1x").await;
    let key = format!("sidx:{id}:garbage").into_bytes();
    rig.store
        .plant(vec![(key.clone(), Bytes::from_static(b"{}"))])
        .await;
    k1_blocked_on(&rig, &key).await;
    rig.store.remove(vec![key]).await;
    rig.certify(2).await;
}

/// **(K1)** A key under `mpu:` that spells no upload: which `sidx:` and `part:` ranges it stands
/// for is unknown, so it is never skipped as if no session were there.
#[tokio::test]
async fn k1_a_session_key_that_does_not_parse_blocks_until_repaired() {
    let rig = Rig::new().await;
    let beside = k1_with_a_droppable_mark(&rig).await;
    rig.session(1, "photos/k1m").await;
    rig.hold_drain(true);
    let key = b"mpu:not an upload id".to_vec();
    rig.store
        .plant(vec![(key.clone(), Bytes::from_static(b"{}"))])
        .await;
    k1_blocked_on(&rig, &key).await;
    assert_eq!(rig.mark(beside).await, Some(legacy(STALE)));
    rig.store.remove(vec![key]).await;
    rig.certify(2).await;
    assert_eq!(
        rig.mark(beside).await,
        None,
        "dropped once the reading is whole"
    );
}

/// **(K1)** A `retire:bytes:` obligation that does not decode.
#[tokio::test]
async fn k1_an_undecodable_obligation_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    rig.session(1, "photos/k1o-session").await;
    rig.hold_drain(true);
    let key = b"retire:bytes:g:999:1".to_vec();
    rig.store
        .plant(vec![(
            key.clone(),
            Bytes::from_static(b"not an obligation"),
        )])
        .await;
    k1_blocked_on(&rig, &key).await;
    rig.store.remove(vec![key]).await;
    rig.certify(2).await;
}

/// **(K1)** An obligation whose named positions the pass cannot establish: a production Complete's
/// generation obligation over a segmented prior whose `seg:` group does not read.
#[tokio::test]
async fn k1_an_obligation_whose_group_does_not_read_blocks_until_repaired() {
    let rig = Rig::new().await;
    k1_with_a_droppable_mark(&rig).await;
    let (_, group) = k1_segmented(&rig).await;
    rig.hold_drain(true);
    rig.supersede(2, "photos/k1s", 201, 20_950).await;
    let seg = seg_key(&group, 0).unwrap();
    let kept = rig.store.value(&seg).await.unwrap();
    rig.store
        .plant(vec![(seg.clone(), Bytes::from_static(b"not a segment"))])
        .await;
    k1_blocked_on(&rig, &seg).await;
    rig.store.plant(vec![(seg, kept)]).await;
    rig.certify(2).await;
}

/// **(K1)** The restore-fence record does not decode, so the lap has no generation to run under:
/// the step reports blocked naming it and writes no marker and no lap record. It is never read as
/// "no fence record" — a marker for that is not valid under it, and GC holds a stale-marked
/// fragment far past its grace. After repair a lap certifies, and GC reclaims the unnamed mark's
/// fragment one grace later.
#[tokio::test]
async fn k1_a_fence_record_that_does_not_decode_blocks_and_keeps_the_gate_closed() {
    let rig = Rig::new().await;
    let unnamed = chunks_from(20_300, 1);
    rig.fleet.store_all(&unnamed);
    let at = positions(&unnamed)[0];
    rig.plant_mark(at, legacy(STALE)).await;
    rig.store
        .plant(vec![(
            FENCE_KEY.to_vec(),
            Bytes::from_static(b"not a fence"),
        )])
        .await;

    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert!(
        !named(&events, "unreadable-record", FENCE_KEY).is_empty(),
        "{events:?}"
    );
    assert_eq!(rig.marker().await, None);
    assert_eq!(rig.store.value(LAP_KEY).await, None, "no lap begun");

    // A marker for "no fence record", as a store that never restored holds one.
    rig.store
        .plant(vec![(
            MARKER_KEY.to_vec(),
            Bytes::from_static(b"fence=none certified_at=0"),
        )])
        .await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    rig.clock.advance(3 * GRACE);
    rig.gc().await;
    rig.assert_kept(&[at]);
    assert!(
        rig.audit
            .take_skips()
            .iter()
            .any(|reason| reason == UNPROVEN),
        "held as unproven"
    );

    rig.store
        .remove(vec![FENCE_KEY.to_vec(), MARKER_KEY.to_vec()])
        .await;
    rig.certify(2).await;
    let (fence, certified) = rig.marker().await.unwrap();
    assert_eq!(fence, "none");
    rig.clock.set(certified + GRACE);
    rig.gc().await;
    rig.assert_gone(&[at]);
}

/// The cleanup's events whose action is `action`.
fn with_action<'e>(
    events: &'e [HashMap<String, String>],
    action: &str,
) -> Vec<&'e HashMap<String, String>> {
    events
        .iter()
        .filter(|event| event.get("action").map(String::as_str) == Some(action))
        .collect()
}

/// **(K4)** One pass names at most sixteen records on the audit seam and counts the rest in one
/// `unnamed` event: sixteen unreadable records are sixteen names and no `unnamed` event, nineteen
/// are sixteen names and one `unnamed` event counting three. And the pass that certifies says so
/// once, carrying the fence generation and the instant the marker holds.
#[tokio::test]
async fn k4_a_pass_names_a_bounded_number_of_records_and_counts_the_rest() {
    const NAMED: usize = 16;
    let rig = Rig::new().await;
    let keys: Vec<Vec<u8>> = (0..NAMED as u64 + 3)
        .map(|n| md::inode_key(700 + n))
        .collect();
    let unreadable = |keys: &[Vec<u8>]| -> Vec<(Vec<u8>, Bytes)> {
        keys.iter()
            .map(|key| (key.clone(), Bytes::from_static(b"not an inode")))
            .collect()
    };

    rig.store.plant(unreadable(&keys[..NAMED])).await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert_eq!(
        with_action(&events, "unreadable-record").len(),
        NAMED,
        "{events:?}"
    );
    assert!(
        with_action(&events, "unnamed").is_empty(),
        "sixteen records are all named: {events:?}"
    );

    rig.store.plant(unreadable(&keys[NAMED..])).await;
    assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    assert_eq!(
        with_action(&events, "unreadable-record").len(),
        NAMED,
        "never more than the bound: {events:?}"
    );
    let unnamed = with_action(&events, "unnamed");
    assert_eq!(unnamed.len(), 1, "the rest in one event: {events:?}");
    assert_eq!(
        unnamed[0].get("count").map(String::as_str),
        Some("3"),
        "{unnamed:?}"
    );
    assert!(with_action(&events, "certified").is_empty(), "{events:?}");
    assert_eq!(rig.marker().await, None);

    rig.store.remove(keys).await;
    rig.certify(2).await;
    let events = rig.audit.take();
    let (fence, certified_at) = rig.marker().await.expect("certified");
    let certified = with_action(&events, "certified");
    assert_eq!(certified.len(), 1, "{events:?}");
    assert_eq!(certified[0].get("fence"), Some(&fence), "{certified:?}");
    assert_eq!(
        certified[0].get("certified_at_millis"),
        Some(&certified_at.to_string()),
        "{certified:?}"
    );
}

/// Counter `name` as read off the Prometheus surface `exposed`: the sum of its samples, or of
/// those labelled `cause="…"` when a cause is given. The exporter suffixes a counter `_total`; one
/// never emitted has no sample and reads 0.
fn exported_counter(exposed: &str, name: &str, cause: Option<&str>) -> u64 {
    let label = cause.map(|cause| format!("cause=\"{cause}\""));
    exposed
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let (key, value) = line.rsplit_once(' ')?;
            let metric = key.split('{').next()?;
            let ours = metric.strip_suffix("_total").unwrap_or(metric) == name
                && label.as_ref().is_none_or(|label| key.contains(label));
            ours.then(|| value.parse::<f64>().expect("a sample's value") as u64)
        })
        .sum()
}

/// **(K4)** The counters count every record, whatever the pass names. One step meets a ledger key
/// no writer spells, nineteen unreadable inodes and — judged last, once every class is read — a
/// stale mark a staged record names: twenty-one diagnostics, sixteen of them named. Read back off
/// the Prometheus surface, `orphan_identity_blocks` holds all nineteen under `unreadable-record`,
/// not the fifteen that were named, and one under `staged-named`, a cause first met after the
/// names ran out. Iteration 6 counted a record only when it named it. The malformed key blocks
/// nothing and is counted apart, on `orphan_identity_malformed_keys`. Repaired, the step that
/// certifies counts no block at all.
#[tokio::test]
async fn k4_the_counters_count_every_record_whatever_the_pass_names() {
    const NAMED: usize = 16;
    const UNREADABLE: u64 = 19;
    let rig = Rig::new().await;
    let inodes: Vec<Vec<u8>> = (0..UNREADABLE).map(|n| md::inode_key(720 + n)).collect();
    rig.store
        .plant(
            inodes
                .iter()
                .map(|key| (key.clone(), Bytes::from_static(b"not an inode")))
                .collect(),
        )
        .await;
    let malformed = b"orphan:0:5:0~".to_vec();
    rig.store
        .plant(vec![(malformed.clone(), legacy(STALE))])
        .await;
    let id = rig.session(1, "photos/k4-session").await;
    let staged = chunks_from(7_900, 1);
    rig.plant_parts(&id, &[(1, staged.clone())]).await;
    rig.plant_mark(positions(&staged)[0], legacy(STALE)).await;

    let (outcome, exposed) = rig.step_exported().await;
    assert_eq!(outcome.unwrap(), Reconciled::Blocked);
    let events = rig.audit.take();
    let names = |action: &str| with_action(&events, action).len();
    assert_eq!(
        (
            names("malformed-orphan-key"),
            names("unreadable-record"),
            names("staged-named")
        ),
        (1, NAMED - 1, 0),
        "sixteen names, in the order met: {events:?}"
    );
    let unnamed = with_action(&events, "unnamed");
    assert_eq!(unnamed.len(), 1, "{events:?}");
    assert_eq!(
        unnamed[0].get("count").map(String::as_str),
        Some("5"),
        "four unreadable inodes and the staged block: {unnamed:?}"
    );

    let blocks = |cause| exported_counter(&exposed, "orphan_identity_blocks", cause);
    assert_eq!(
        blocks(Some("unreadable-record")),
        UNREADABLE,
        "every unreadable record, named or not: {exposed}"
    );
    assert_eq!(
        blocks(Some("staged-named")),
        1,
        "a cause first met after the names ran out: {exposed}"
    );
    assert_eq!(
        blocks(None),
        UNREADABLE + 1,
        "blocks, and nothing else: {exposed}"
    );
    assert_eq!(
        exported_counter(&exposed, "orphan_identity_malformed_keys", None),
        1,
        "{exposed}"
    );
    assert_eq!(rig.marker().await, None);

    // Repaired: the inodes and the part's records gone, the lap certifies past the malformed key,
    // which is still counted, and no block is.
    rig.store.remove(inodes).await;
    rig.retire_records(&id).await;
    let mut certified = String::new();
    for _ in 0..2 {
        let (outcome, exposed) = rig.step_exported().await;
        outcome.unwrap();
        if rig.marker().await.is_some() {
            certified = exposed;
            break;
        }
    }
    assert!(rig.marker().await.is_some(), "{:?}", rig.audit.take());
    assert_eq!(
        exported_counter(&certified, "orphan_identity_blocks", None),
        0,
        "{certified}"
    );
    assert_eq!(
        exported_counter(&certified, "orphan_identity_malformed_keys", None),
        1,
        "{certified}"
    );
}

// ─────────────────────────────── (P) bounded reads ───────────────────────────────

/// **(P1)** The lap completes on a store whose `inode:` count, staged-record count and `retire:`
/// count each exceed the backend's scan cap: the cleanup pages every class. (GC reads `inode:`
/// with one whole-prefix scan and fails past the cap on this base, so no GC pass runs here.)
#[tokio::test]
async fn p1_the_lap_completes_past_the_scan_cap() {
    const CAP: usize = 4;
    let rig = Rig::capped(CAP).await;
    let mut committed = Vec::new();
    for i in 0..6 {
        let object = format!("photos/p1-{i}");
        committed.extend(
            rig.object(&object, 300 + i, 30_000 + 10 * ChunkId::from(i), 1)
                .await,
        );
    }
    for n in 1..=2 {
        let id = rig.session(n, &format!("photos/p1-session-{n}")).await;
        let first = 31_000 + 100 * ChunkId::from(n);
        let parts: Vec<_> = (1..=3)
            .map(|p| (p, chunks_from(first + ChunkId::from(p), 1)))
            .collect();
        rig.plant_parts(&id, &parts).await;
    }
    rig.hold_drain(true);
    let mut owed = Vec::new();
    for n in 20..26 {
        let chunks = chunks_from(32_000 + ChunkId::from(n), 1);
        rig.fleet.store_all(&chunks);
        let (key, value, _) = chunks_obligation(n, &chunks);
        rig.store.plant(vec![(key, value)]).await;
        owed.extend(chunks);
    }
    assert!(rig.store.under(b"inode:").await.len() > CAP);
    let staged = rig.store.under(b"part:").await.len() + rig.store.under(b"mpu:").await.len();
    assert!(staged > CAP);
    assert!(rig.store.under(b"retire:").await.len() > CAP);
    let marked = [positions(&committed)[4], positions(&owed)[10]];
    for position in marked {
        rig.plant_mark(position, legacy(STALE)).await;
    }

    rig.certify(3).await;
    let events = rig.audit.take();
    for position in marked {
        assert!(dropped(position, &events), "{position:?}: {events:?}");
    }
}

/// **(P3)** One reading per class per pass, counted in a step: the store tells the cleanup's reads
/// from the other legs' (the cleanup is the step's last leg, and its first read after the fence
/// record is the marker's), and counts every key handed out and every keyed read that found
/// nothing. Two drops lose their commit — another writer rewrites both marks first — and each is
/// settled by one more read.
///
/// - No key under a reference-class prefix is handed out twice, but a segmented root's `inode:`
///   key, which the shared resolver re-reads once (`metadata.rs`, `read_segments`).
/// - At most one window of `orphan:` entries — here the whole ledger — is handed out.
/// - The total stays within the bound `build-notes.md` states: the marker and lap reads, the
///   ledger's entries, every reference record once, one re-read per segmented root, and one read
///   per lost drop.
#[tokio::test]
async fn p3_one_reading_per_class_per_pass() {
    let rig = Rig::new().await;
    let flat = positions(&rig.object("photos/p3-a", 400, 40_000, 2).await);
    let other = positions(&rig.object("photos/p3-b", 401, 40_100, 1).await);
    let (segmented, _) = rig.publish_segmented(1, "photos/p3-s", 402, 40_200).await;
    let segmented = positions(&segmented);
    let (prior, _) = rig.publish_segmented(2, "photos/p3-g", 403, 40_600).await;
    rig.supersede(3, "photos/p3-g", 403, 40_990).await;
    let id = rig.session(4, "photos/p3-staged").await;
    let staged = chunks_from(41_000, 2);
    rig.plant_parts(&id, &[(1, staged[..1].to_vec()), (2, staged[1..].to_vec())])
        .await;
    let placement = StagedPlacement::new(RS21, vec![0, 1, 2]).unwrap();
    let entry = OwnedEntry::new(id.clone(), T0 + 10 * GRACE, placement).to_pending();
    rig.store
        .plant(vec![(sidx_key(&id, part(3), 41_100), md::encode(&entry))])
        .await;
    let owed = chunks_from(41_200, 1);
    rig.fleet.store_all(&owed);
    let (key, value, _) = chunks_obligation(9, &owed);
    rig.store.plant(vec![(key, value)]).await;
    rig.hold_drain(true);
    // Session 3's published part awaits the records drain, which a refusal does not hold: held
    // here too, so that the records counted below are the ones the cleanup reads.
    rig.hold_records(true);

    let losing = [flat[0], other[1]];
    let marked = [
        losing[0],
        losing[1],
        segmented[40],
        positions(&prior)[3],
        positions(&staged)[0],
        positions(&owed)[2],
    ];
    for position in marked {
        rig.plant_mark(position, legacy(STALE)).await;
    }
    let meta = rig.store.inner.clone();
    rig.store.arm(
        When::Drop,
        Box::new(move || {
            Box::pin(async move {
                let mut batch = WriteBatch::new();
                for position in losing {
                    batch.puts.push((mark_key(position), legacy(STALE + 1)));
                }
                assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
            })
        }),
    );

    let prefixes: [&[u8]; 6] = [
        b"mpu:",
        b"sidx:",
        b"part:",
        b"inode:",
        b"seg:",
        b"retire:bytes:",
    ];
    let mut references = 0;
    for prefix in prefixes {
        references += rig.store.under(prefix).await.len();
    }
    let ledger = rig.store.under(b"orphan:").await.len();
    let segmented_roots = 1;
    *rig.store.counting.lock().unwrap() = None;
    rig.store.count_next.store(true, Ordering::SeqCst);
    rig.step().await.unwrap();
    let counted = rig
        .store
        .counting
        .lock()
        .unwrap()
        .take()
        .expect("the cleanup's reads were counted");
    assert!(rig.store.fired(), "two drops lost their commit");
    let events = rig.audit.take();
    let pass = events
        .iter()
        .find(|event| event.get("action").map(String::as_str) == Some("pass"))
        .expect("the pass's own event");
    assert_eq!(pass.get("moot").map(String::as_str), Some("2"), "{pass:?}");

    let mut times: BTreeMap<&[u8], usize> = BTreeMap::new();
    for key in &counted.handed {
        *times.entry(key.as_slice()).or_default() += 1;
    }
    let root = md::inode_key(402);
    for (key, n) in &times {
        if prefixes.iter().any(|prefix| key.starts_with(prefix)) {
            let allowed = if *key == root.as_slice() { 2 } else { 1 };
            assert!(*n <= allowed, "{} handed out {n} times", name(key));
        }
    }
    let window = counted
        .handed
        .iter()
        .filter(|key| key.starts_with(b"orphan:"))
        .count();
    assert!(
        window <= ledger + losing.len(),
        "{window} ledger entries handed out, {ledger} stored"
    );
    let total = counted.handed.len() + counted.misses;
    let bound = 2 + ledger + references + segmented_roots + losing.len();
    assert!(total <= bound, "{total} reads, bound {bound}: {counted:?}");
}

// ─────────────────────────────── (T) restore ───────────────────────────────

/// The stored fence record's generation, or `None` before any restore.
async fn fence_generation(rig: &Rig) -> Option<u64> {
    let stored = rig.store.value(FENCE_KEY).await?;
    Some(
        decode_fence_generation(&stored)
            .expect("the restore's own fence")
            .generation(),
    )
}

/// **(T1)** A marker certified before a restore is not valid after it: the production post-restore
/// pass opens a new fence generation and leaves the old marker's bytes, which now name another;
/// GC holds every mark, the restored stale ones included. The cleanup walks again and writes a
/// marker valid for the new generation.
#[tokio::test]
async fn t1_a_restore_invalidates_the_marker() {
    let rig = Rig::new().await;
    let object = positions(&rig.object("photos/t1", 500, 50_000, 1).await);
    rig.certify(2).await;
    let before = rig.store.value(MARKER_KEY).await.unwrap();
    assert_eq!(rig.marker().await.unwrap().0, "none");

    let free = chunks_from(50_100, 1);
    rig.fleet.store_all(&free);
    let free = positions(&free);
    rig.plant_mark(object[0], legacy(STALE)).await;
    rig.plant_mark(free[0], legacy(STALE)).await;
    restore_on(&rig.store.inner, &rig.fleet, rig.now()).await;
    assert_eq!(fence_generation(&rig).await, Some(1));
    assert_eq!(
        rig.store.value(MARKER_KEY).await,
        Some(before),
        "the old marker's bytes"
    );

    rig.clock.advance(3 * GRACE);
    rig.audit.take_skips();
    assert_eq!(rig.gc().await, Reconciled::Partial);
    rig.assert_kept(&object);
    rig.assert_kept(&free);
    let skips = rig.audit.take_skips();
    assert!(
        skips.iter().filter(|reason| *reason == UNPROVEN).count() >= 2,
        "the restored marks held as unproven: {skips:?}"
    );

    rig.certify(2).await;
    let (fence, certified) = rig.marker().await.unwrap();
    assert_eq!(fence, "1", "valid for the new generation");
    assert_eq!(
        rig.mark(object[0]).await,
        None,
        "the committed object's stale mark dropped"
    );
    rig.clock.set(certified + GRACE);
    rig.gc().await;
    rig.assert_kept(&object);
    assert!(
        !rig.fleet.holds(free[0]),
        "the unnamed mark is GC's ordinary input again"
    );
}

/// **(T2)** A restore's new fence generation landing between the certifying pass's reads and its
/// marker commit makes the commit lose: no marker for the old generation. The next step certifies
/// under the new one.
#[tokio::test]
async fn t2_a_restore_before_the_marker_commit_wins() {
    let rig = Rig::new().await;
    rig.object("photos/t2", 510, 51_000, 1).await;
    let meta = rig.store.inner.clone();
    let fleet = rig.fleet.clone();
    let now = rig.now();
    rig.store.arm(
        When::Certify,
        Box::new(move || Box::pin(async move { restore_on(&meta, &fleet, now).await })),
    );

    rig.step().await.unwrap();
    assert!(
        rig.store.fired(),
        "the restore ran before the marker's commit"
    );
    assert_eq!(rig.marker().await, None, "no marker for the old generation");
    assert_eq!(fence_generation(&rig).await, Some(1));

    rig.certify(2).await;
    assert_eq!(rig.marker().await.unwrap().0, "1");
}

/// Every record of `meta`: a metadata backup's image.
async fn image_of(meta: &RedbMetadataStore) -> BTreeMap<Vec<u8>, Bytes> {
    under_on(meta, b"").await
}

/// Restore `image` onto `meta` — every record replaced by the image's — and then run the
/// production post-restore pass, as the runbook requires (`cli.rs`, `--reconcile-after-restore`).
async fn restore_image_on(
    meta: &RedbMetadataStore,
    fleet: &Fleet,
    image: &BTreeMap<Vec<u8>, Bytes>,
    now: u64,
) {
    let held: Vec<Vec<u8>> = under_on(meta, b"").await.into_keys().collect();
    for keys in held.chunks(400) {
        let mut batch = WriteBatch::new();
        batch.deletes.extend(keys.iter().cloned());
        assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
    }
    let records: Vec<(Vec<u8>, Bytes)> = image.clone().into_iter().collect();
    for records in records.chunks(400) {
        let mut batch = WriteBatch::new();
        batch.puts.extend(records.iter().cloned());
        assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);
    }
    restore_on(meta, fleet, now).await;
}

/// **(T2)** Restoring the **same** backup twice writes byte-identical fence records — the
/// post-restore pass derives its generation from the image's own record — so the fence alone
/// cannot tell the second restore from no restore. The backup holds a committed object with a
/// stale mark, and no marker or lap record. After the first restore the cleanup's pass begins a
/// lap, drops the stale mark, and is about to certify when the second restore of the same backup
/// lands: the stale mark is back, and the fence, marker and lap record read as they did before the
/// lap began — but the lap's own record is gone, and the marker commit requires it, so nothing
/// is written. The next steps walk the restored ledger, drop the mark again and certify; then a
/// production Complete supersedes the object, and GC before the drain reclaims nothing.
#[tokio::test]
async fn t2_restoring_the_same_backup_twice_lands_no_marker_in_flight() {
    let rig = Rig::new().await;
    let object = positions(&rig.object("photos/t2b", 515, 51_500, 1).await);
    rig.plant_mark(object[0], legacy(STALE)).await;
    let image = Arc::new(image_of(&rig.store.inner).await);
    restore_image_on(&rig.store.inner, &rig.fleet, &image, rig.now()).await;
    assert_eq!(fence_generation(&rig).await, Some(1));
    let fence = rig.store.value(FENCE_KEY).await;

    let meta = rig.store.inner.clone();
    let fleet = rig.fleet.clone();
    let now = rig.now();
    let again = image.clone();
    rig.store.arm(
        When::Certify,
        Box::new(move || {
            Box::pin(async move { restore_image_on(&meta, &fleet, &again, now).await })
        }),
    );
    rig.step().await.unwrap();
    assert!(
        rig.store.fired(),
        "the second restore ran before the marker's commit"
    );
    assert_eq!(
        rig.store.value(FENCE_KEY).await,
        fence,
        "the same fence bytes as after the first restore"
    );
    assert_eq!(rig.mark(object[0]).await, Some(legacy(STALE)), "restored");
    assert_eq!(
        rig.marker().await,
        None,
        "no marker over the backup's stale mark"
    );

    rig.certify(2).await;
    assert_eq!(rig.marker().await.unwrap().0, "1");
    assert_eq!(rig.mark(object[0]).await, None, "dropped by the new lap");
    let (_, certified) = rig.marker().await.unwrap();
    rig.clock.set(certified + GRACE);
    rig.supersede(2, "photos/t2b", 515, 51_590).await;
    rig.gc_before_the_drain().await;
    rig.assert_kept(&object);
}

/// A second pass's store: the backend, until a commit through it has written the lap record — the
/// cleanup's begin — and from then on every read of the ledger fails. A step over it begins a lap
/// and is stopped before it reads its window.
struct StoppedAfterBegin {
    inner: Arc<RedbMetadataStore>,
    begun: AtomicBool,
}

#[async_trait]
impl MetadataStore for StoppedAfterBegin {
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
    ) -> StoreResult<ScanPage> {
        if self.begun.load(Ordering::SeqCst) && prefix.starts_with(b"orphan:") {
            return Err("injected: the pass is stopped before it reads its window".into());
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        let begins = batch.puts.iter().any(|(key, _)| key == LAP_KEY);
        let outcome = self.inner.commit(batch).await?;
        if begins && outcome == CommitOutcome::Committed {
            self.begun.store(true, Ordering::SeqCst);
        }
        Ok(outcome)
    }
}

/// **(T2)** A lap begun again after the same backup is restored a second time, **at the same clock
/// reading**, takes no certification from the pass still in flight. The schedule, on one clock
/// that never moves:
///
/// 1. the backup — a committed object with a stale mark, no marker, no lap record — is restored;
/// 2. pass A begins a lap, drops the stale mark, and is about to commit the marker;
/// 3. the same backup is restored again: the stale mark is back, and the fence record, the absent
///    marker and the absent lap record read as they did when A began;
/// 4. pass B begins a lap over the restored store and is stopped before it reads its window: a
///    lap record is present again, begun under the same fence bytes in the same millisecond;
/// 5. A's marker commit runs.
///
/// A's commit must write nothing: the lap record it requires is its own lap's, and B's is another
/// lap's whatever the clock reads. So no marker stands over the restored stale mark, and one grace
/// window later — when a marker written at step 5 would have opened the gate — a production
/// Complete supersedes the object and GC before the drain reclaims none of its fragments. Full
/// passes then finish B's lap, certify and drain; each fragment goes only after the grace of the
/// mark the drain gave it.
#[tokio::test]
async fn t2_a_lap_begun_again_at_the_same_instant_takes_no_marker_in_flight() {
    let rig = Rig::new().await;
    let object = positions(&rig.object("photos/t2c", 516, 51_600, 1).await);
    rig.plant_mark(object[0], legacy(STALE)).await;
    let image = Arc::new(image_of(&rig.store.inner).await);
    restore_image_on(&rig.store.inner, &rig.fleet, &image, rig.now()).await;
    assert_eq!(fence_generation(&rig).await, Some(1));
    let fence = rig.store.value(FENCE_KEY).await;

    let meta = rig.store.inner.clone();
    let fleet = rig.fleet.clone();
    let clock = rig.clock.clone();
    let again = image.clone();
    // The lap record as A left it, as the second restore left it, and as B began it.
    let laps: Arc<Mutex<Vec<Option<Bytes>>>> = Arc::default();
    let seen = laps.clone();
    rig.store.arm(
        When::Certify,
        Box::new(move || {
            Box::pin(async move {
                let first = meta.get(LAP_KEY).await.unwrap();
                restore_image_on(&meta, &fleet, &again, clock.now_millis()).await;
                let restored = meta.get(LAP_KEY).await.unwrap();
                let second = StoppedAfterBegin {
                    inner: meta.clone(),
                    begun: AtomicBool::new(false),
                };
                let stopped = step_over(&second, &fleet, &clock, false).await;
                assert!(
                    stopped.is_err(),
                    "pass B is stopped before its window: {stopped:?}"
                );
                let begun = meta.get(LAP_KEY).await.unwrap();
                seen.lock().unwrap().extend([first, restored, begun]);
            })
        }),
    );
    let began_at = rig.now();
    rig.step().await.unwrap();
    assert!(
        rig.store.fired(),
        "the second restore and pass B's begin ran before A's marker commit"
    );
    assert_eq!(rig.now(), began_at, "one clock reading for both laps");
    let laps = laps.lock().unwrap().clone();
    assert!(laps[0].is_some(), "pass A began a lap");
    assert_eq!(laps[1], None, "the backup holds no lap record");
    assert!(
        laps[2].is_some(),
        "pass B began one over the restored store"
    );
    assert_eq!(
        rig.store.value(FENCE_KEY).await,
        fence,
        "the same fence bytes as when pass A began"
    );
    assert_eq!(
        rig.mark(object[0]).await,
        Some(legacy(STALE)),
        "restored, and judged by no lap since"
    );

    // One grace window on: a marker certified at step 5 would open the gate here.
    rig.clock.advance(GRACE);
    let key = rig.supersede(2, "photos/t2c", 516, 51_690).await;
    let superseded_at = rig.now();
    rig.gc_before_the_drain().await;
    rig.assert_kept(&object);
    assert_eq!(
        rig.marker().await,
        None,
        "pass A certified nothing over the restored stale mark"
    );
    assert_eq!(
        rig.store.value(LAP_KEY).await,
        laps[2],
        "pass B's lap, as B left it"
    );

    rig.full_passes_until_gone(&object, GRACE / 2, 12, superseded_at + GRACE)
        .await;
    assert_eq!(rig.marker().await.unwrap().0, "1");
    assert!(rig.store.value(&key).await.is_none(), "the drain completed");
}

// ─────────────────────────────── (W) the walk's position ───────────────────────────────

/// **(W1)** A stored lap record the walk could not have written — a position that is not a
/// canonical `orphan_key` the walk could have judged, a record that does not decode exactly, or
/// one naming a state the walk cannot be in — restarts the lap from the head, never panics, and
/// never writes the marker past a mark that blocks. Each case then goes through a production
/// publish and supersede and GC before the drain: nothing is reclaimed.
#[tokio::test]
async fn w1_a_lap_record_the_walk_could_not_have_written_restarts_the_lap() {
    // Each value but the first two is the lap record's own spelling with one fault, so it is
    // refused for that fault: `fence=none lap=0000000000000001 clean=yes after=0:51200:0` would
    // decode.
    let cases: [&[u8]; 16] = [
        b"{\"after\":\"ff\"}",
        b"fence=none clean=yes after=0:51200:0",
        b"fence=none lap=0000000000000001 clean=yes after=orphan:~",
        b"fence=none lap=0000000000000001 clean=yes after=6f727068616e3a7e",
        b"fence=none lap=0000000000000001 clean=yes after=orphan:\xff",
        b"fence=none lap=0000000000000001 clean=yes after=0:51200",
        b"fence=none lap=0000000000000001 clean=yes after=0:51200:0:0",
        b"fence=none lap=0000000000000001 clean=yes after=0:051200:0",
        b"fence=none lap=0000000000000001 clean=yes",
        b"fence=none lap=0000000000000001 clean=maybe after=0:51200:0",
        b"fence=none lap=0000000000000001 clean=yes after=0:51200:0 more",
        b"fence=0 lap=0000000000000001 clean=yes after=9:99999:9",
        b"fence=none lap=1 clean=yes after=0:51200:0",
        b"fence=none lap=000000000000000A clean=yes after=0:51200:0",
        b"fence=none started=1 clean=yes after=0:51200:0",
        b"fence=none lap=0000000000000001 clean=no after=head",
    ];
    for (i, case) in cases.into_iter().enumerate() {
        let rig = Rig::new().await;
        let id = rig.session(1, "photos/w1").await;
        let chunks = chunks_from(51_200, 1);
        rig.plant_parts(&id, &[(1, chunks.clone())]).await;
        let at = positions(&chunks);
        rig.plant_mark(at[0], legacy(STALE)).await;
        rig.store
            .plant(vec![(LAP_KEY.to_vec(), Bytes::copy_from_slice(case))])
            .await;

        assert_eq!(rig.step().await.unwrap(), Reconciled::Blocked, "case {i}");
        let events = rig.audit.take();
        assert!(
            events
                .iter()
                .any(|e| e.get("action").map(String::as_str) == Some("lap-restarted")),
            "case {i}: {events:?}"
        );
        assert!(
            blocked_on(&events, &part_key(&id, part(1))),
            "case {i}: {events:?}"
        );
        assert_eq!(rig.marker().await, None, "case {i}");

        rig.complete(&id, "photos/w1", &[1], 512).await;
        rig.clock.advance(GRACE);
        rig.supersede(2, "photos/w1", 512, 51_900).await;
        rig.clock.advance(2 * GRACE);
        rig.gc_before_the_drain().await;
        rig.assert_kept(&at);
    }
}

/// **(W2)** Malformed ledger keys — under `orphan:`, not spelled by `orphan_key` — never pin the
/// walk: the lap reads past them to a stale mark after them in key order, drops it, and certifies;
/// each is named, and none is touched.
#[tokio::test]
async fn w2_malformed_ledger_keys_never_pin_the_walk() {
    let rig = Rig::new().await;
    let at = positions(&rig.object("photos/w2", 520, 52_000, 1).await);
    let malformed: [&[u8]; 4] = [
        b"orphan:0:01:0",
        b"orphan:0:1:0~",
        b"orphan:0:x",
        b"orphan:0:\xff",
    ];
    for key in malformed {
        rig.store.plant(vec![(key.to_vec(), legacy(STALE))]).await;
    }
    let last = *at.last().unwrap();
    assert!(
        malformed.iter().all(|key| key.to_vec() < mark_key(last)),
        "the mark sorts after them"
    );
    rig.plant_mark(last, legacy(STALE)).await;

    rig.certify(2).await;
    let events = rig.audit.take();
    assert!(dropped(last, &events), "{events:?}");
    for key in malformed {
        assert!(
            !named(&events, "malformed-orphan-key", key).is_empty(),
            "{}: {events:?}",
            name(key)
        );
        assert_eq!(rig.store.value(key).await, Some(legacy(STALE)), "untouched");
    }
}
