//! What each `wyrd-core` reader does with a value a store refuses as past the value ceiling
//! (#1280): a [`ValueCeilingExceeded`], raised by `get`, `scan` and `scan_page`, that names the
//! oversized rows and carries the others.
//!
//! The rule under test: an oversized row takes the branch an **undecodable** value under the same
//! key takes, and every other row is handled as if the oversized one had not been there. So each
//! case runs on two stores holding the same rows, among them a value of 100,001 bytes that does
//! not decode either, and states one outcome for both:
//!
//! * [`Refusing`], redb behind a wrapper that raises the typed error for such a value, whatever
//!   redb itself answers;
//! * plain in-memory redb, which raises it itself (#1282): the shipped path to it. Of a store that
//!   hands the value over, the same outcome holds: the reader meets bytes it cannot decode.
//!
//! Where the two outcomes differ, a case asks the store it runs on which it is
//! ([`Leg::refuses`]), so nothing here depends on which redb does.
//!
//! Where a reader stops on both, the first may report the store's own error and the second the
//! damaged record. Two cases meet that: a read **by name** whose root is oversized, and a part
//! commit in doubt whose session stays oversized.
//!
//! A multipart verb whose commit is **in doubt**, or lost, reads its records again to settle what
//! became of it. A damaged record settles that as far as one can, so a refused one has to as well:
//! those cases check what the error says of the doubt or the fence, and not only its cause.
//!
//! The one row the rule cannot cover is the inode counter. Bytes there that are not a number are
//! replaced under a compare-and-set on those bytes, and a refused value gives none to require. So
//! on [`Refusing`] the startup seed names it and lets the gateway start, and an allocation fails
//! closed.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, Once};

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::inode_alloc::{self, AllocRuntime, NEXT_INODE_KEY};
use wyrd_core::metadata::{
    self, bucket_fence_key, bucket_key, decode, desired_dserver_key, dirent_key, encode, inode_key,
    pending_key, repoint_chunk, resolve_chunk_map, resolve_current_chunk_map,
    resolve_named_chunk_map, resolve_named_record, seg_key, seggrp_key, BucketPin, ChunkMap,
    ChunkMapError, ChunkRef, DirentRecord, EcScheme, InodeRecord, InodeState, Marker, NamePin,
    NamedPrior, PendingEntry, Repoint, SegmentGroup, SegmentNonce, SegmentRecord, SegmentRef,
    SegmentedMap, MARKER_KEY,
};
use wyrd_core::multipart::abort::{self, abort_session, lost, AbortError, Lost};
use wyrd_core::multipart::commit::{
    upload_part, CommitError, DoubtfulBatch, Stop, UploadPartError,
};
use wyrd_core::multipart::complete::{
    self, fence_complete, CompleteError, CompleteRequest, FenceState, NamedParts,
};
use wyrd_core::multipart::create::{create_session, CreateError, CreateRequest, CreateRuntime};
use wyrd_core::multipart::expire::{operator_expire, ExpireError, ExpireStop};
use wyrd_core::multipart::stage::{StageClock, StageRequest, StageRuntime};
use wyrd_core::multipart::{
    decode_session_record, mpu_key, part_key, psum_key, retire_key, slot_key, AttemptId, Budget,
    CreateOutcome, PartNumber, RecordError, RetireMode, RetireToken, SlotIndex, UploadId,
    UploadPartOutcome, MPUCTL_KEY, MPUFENCE_KEY,
};
use wyrd_core::placement::Topology;
use wyrd_core::repair::{queued_repairs, repair_key};
use wyrd_core::write::{sweep_expired_leases, WriteError};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, FragmentId, Health,
    MetadataStore, OversizedValue, PlacementChunkStore, Result, ScanPage, ValueCeilingExceeded,
    WriteBatch,
};

/// The ceiling, spelled out so that a change to the shipped constant fails here.
const CEILING: usize = 100_000;
const _: () = assert!(CEILING == wyrd_traits::MAX_VALUE_BYTES);
const _: () = assert!(CEILING == wyrd_core::metadata::MAX_VALUE_BYTES);

/// One byte past the ceiling, and no record of any namespace.
fn oversized() -> Bytes {
    Bytes::from(vec![b'x'; CEILING + 1])
}

// ─────────────────────────────── the two stores ───────────────────────────────

/// A store one leg of a case runs on. The rows are seeded and inspected on the redb store itself,
/// so neither depends on what the leg's reads refuse.
trait Leg: MetadataStore + Sized {
    fn over(redb: RedbMetadataStore) -> Self;
    fn redb(&self) -> &RedbMetadataStore;

    /// Whether this store refuses an oversized value, found out by reading one from it.
    fn refuses() -> bool {
        const PROBE: &[u8] = b"probe";
        let leg: Self = holding([(PROBE.to_vec(), oversized())]);
        match block_on(leg.get(PROBE)) {
            Ok(found) => {
                assert_eq!(found, Some(oversized()));
                false
            }
            Err(fault) => {
                assert_the_stores_own_refusal(&fault, PROBE);
                true
            }
        }
    }
}

impl Leg for RedbMetadataStore {
    fn over(redb: RedbMetadataStore) -> Self {
        redb
    }

    fn redb(&self) -> &RedbMetadataStore {
        self
    }
}

/// redb, returning no value past the ceiling: a read that meets one is refused with the typed
/// error, carrying the rows it would have returned beside it.
struct Refusing(RedbMetadataStore);

impl Leg for Refusing {
    fn over(redb: RedbMetadataStore) -> Self {
        Self(redb)
    }

    fn redb(&self) -> &RedbMetadataStore {
        &self.0
    }
}

/// `rows` and their cursor, or the refusal of the read that met them.
fn refuse_oversized(rows: Vec<(Vec<u8>, Bytes)>, next: Option<Vec<u8>>) -> Result<ScanPage> {
    let (oversized, admissible): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|(_, value)| value.len() > CEILING);
    if oversized.is_empty() {
        return Ok((admissible, next));
    }
    Err(Box::new(ValueCeilingExceeded {
        ceiling: CEILING,
        oversized: oversized
            .into_iter()
            .map(|(key, value)| OversizedValue {
                key,
                bytes: value.len(),
            })
            .collect(),
        admissible,
        next,
    }))
}

#[async_trait]
impl MetadataStore for Refusing {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let Some(value) = self.0.get(key).await? else {
            return Ok(None);
        };
        let (mut row, _) = refuse_oversized(vec![(key.to_vec(), value)], None)?;
        Ok(row.pop().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        refuse_oversized(self.0.scan(prefix).await?, None).map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let (rows, next) = self.0.scan_page(prefix, after, limit).await?;
        refuse_oversized(rows, next)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.commit(batch).await
    }
}

/// A leg whose rows change under a call: after the answer to each read of `key`, whether bytes or
/// a refusal, the next queued batch lands. Once none is left, the next read of it fails with
/// `fault`, if there is one, and the batch beside it lands. A scripted commit comes first: nothing
/// else happens until it was made.
///
/// A read of `key` is a `get` of it or a `get_many` that names it. A `get_many` is one read: the
/// leg answers all its keys, then the batch lands. Nothing lands between two of its keys, as
/// nothing can on a store.
struct Changing<'a, S> {
    leg: &'a S,
    key: Vec<u8>,
    changes: Mutex<VecDeque<WriteBatch>>,
    fault: Mutex<Option<(BoxError, WriteBatch)>>,
    scripted: Mutex<Option<Scripted>>,
}

/// The first commit putting `key` is answered with `answer`, once `lands` has turned its batch
/// into what lands instead: at once, or `late`, as the queued changes do.
struct Scripted {
    key: Vec<u8>,
    lands: fn(WriteBatch) -> Vec<WriteBatch>,
    late: bool,
    answer: Result<CommitOutcome>,
}

/// A commit's unknown outcome.
fn unknown(may_still_commit: bool) -> Result<CommitOutcome> {
    Err(Box::new(CommitUnknownResult {
        backend: "scripted",
        code: None,
        detail: "scripted unknown outcome".into(),
        may_still_commit,
    }))
}

impl<'a, S: Leg> Changing<'a, S> {
    fn after_each_get(
        leg: &'a S,
        key: Vec<u8>,
        changes: impl IntoIterator<Item = WriteBatch>,
    ) -> Self {
        Self {
            leg,
            key,
            changes: Mutex::new(changes.into_iter().collect()),
            fault: Mutex::new(None),
            scripted: Mutex::new(None),
        }
    }

    /// The outcome is unknown, and the batch out of flight.
    fn at_an_unknown_commit(
        leg: &'a S,
        key: Vec<u8>,
        lands: fn(WriteBatch) -> Vec<WriteBatch>,
    ) -> Self {
        Self::at_commit(leg, key, lands, unknown(false))
    }

    fn at_commit(
        leg: &'a S,
        key: Vec<u8>,
        lands: fn(WriteBatch) -> Vec<WriteBatch>,
        answer: Result<CommitOutcome>,
    ) -> Self {
        let scripted = Scripted {
            key,
            lands,
            late: false,
            answer,
        };
        Self {
            scripted: Mutex::new(Some(scripted)),
            ..Self::after_each_get(leg, Vec::new(), [])
        }
    }

    /// What the scripted commit lands, it lands only right after the first `get` of `key` that
    /// follows it.
    fn late_after_a_get(self, key: Vec<u8>) -> Self {
        let scripted = self.scripted.into_inner().unwrap();
        Self {
            key,
            scripted: Mutex::new(scripted.map(|scripted| Scripted {
                late: true,
                ..scripted
            })),
            ..self
        }
    }

    /// `change` lands right after the first `get` of `key` that follows the scripted commit.
    fn then_after_a_get(self, key: Vec<u8>, change: WriteBatch) -> Self {
        Self {
            key,
            changes: Mutex::new([change].into()),
            ..self
        }
    }

    /// The `get` of the key after the last change fails with `fault`, and `change` lands by then.
    fn then_failing(self, fault: BoxError, change: WriteBatch) -> Self {
        Self {
            fault: Mutex::new(Some((fault, change))),
            ..self
        }
    }

    /// Everything scripted happened, so the call went through the window the case is about.
    fn assert_spent(&self) {
        assert!(self.scripted.lock().unwrap().is_none());
        assert!(self.changes.lock().unwrap().is_empty());
        assert!(self.fault.lock().unwrap().is_none());
    }
}

#[async_trait]
impl<S: Leg> MetadataStore for Changing<'_, S> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if key != self.key || self.scripted.lock().unwrap().is_some() {
            return self.leg.get(key).await;
        }
        let change = self.changes.lock().unwrap().pop_front();
        let Some(change) = change else {
            let fault = self.fault.lock().unwrap().take();
            return match fault {
                Some((fault, change)) => {
                    land(self.leg, change);
                    Err(fault)
                }
                None => self.leg.get(key).await,
            };
        };
        let answer = self.leg.get(key).await;
        land(self.leg, change);
        answer
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        if !keys.contains(&self.key.as_slice()) || self.scripted.lock().unwrap().is_some() {
            return self.leg.get_many(keys).await;
        }
        let change = self.changes.lock().unwrap().pop_front();
        let Some(change) = change else {
            let fault = self.fault.lock().unwrap().take();
            return match fault {
                Some((fault, change)) => {
                    land(self.leg, change);
                    Err(fault)
                }
                None => self.leg.get_many(keys).await,
            };
        };
        let answer = self.leg.get_many(keys).await;
        land(self.leg, change);
        answer
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.leg.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.leg.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let scripted = self
            .scripted
            .lock()
            .unwrap()
            .take_if(|scripted| batch.puts.iter().any(|(key, _)| *key == scripted.key));
        let Some(scripted) = scripted else {
            return self.leg.commit(batch).await;
        };
        let landing = (scripted.lands)(batch);
        if scripted.late {
            self.changes.lock().unwrap().extend(landing);
        } else {
            for batch in landing {
                land(self.leg, batch);
            }
        }
        scripted.answer
    }
}

fn land(leg: &impl Leg, batch: WriteBatch) {
    assert_eq!(
        block_on(leg.redb().commit(batch)).unwrap(),
        CommitOutcome::Committed
    );
}

/// A batch putting `rows`.
fn puts(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> WriteBatch {
    rows.into_iter()
        .fold(WriteBatch::new(), |batch, (key, value)| {
            batch.put(key, value)
        })
}

/// A store holding exactly `rows`.
fn holding<S: Leg>(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> S {
    let leg = S::over(RedbMetadataStore::in_memory().unwrap());
    land(&leg, puts(rows));
    leg
}

/// Every row the store holds under `prefix`, in key order. redb may refuse to return an oversized
/// value too. Then a commit that requires [`oversized`] under its key, and lands, shows that the
/// store still holds exactly those bytes there.
fn rows(leg: &impl Leg, prefix: &[u8]) -> Vec<(Vec<u8>, Bytes)> {
    let fault = match block_on(leg.redb().scan(prefix)) {
        Ok(rows) => return rows,
        Err(fault) => fault,
    };
    let refusal = match fault.downcast::<ValueCeilingExceeded>() {
        Ok(refusal) => *refusal,
        Err(fault) => panic!("the store cannot be inspected: {fault}"),
    };
    let mut rows = refusal.admissible;
    for OversizedValue { key, .. } in refusal.oversized {
        land(leg, WriteBatch::new().require(key.clone(), oversized()));
        rows.push((key, oversized()));
    }
    rows.sort();
    rows
}

/// Every key the store holds under `prefix`.
fn keys(leg: &impl Leg, prefix: &[u8]) -> Vec<Vec<u8>> {
    rows(leg, prefix).into_iter().map(|(key, _)| key).collect()
}

/// Each case as two tests, one per store.
macro_rules! on_both_stores {
    ($($case:ident)*) => {$(
        mod $case {
            #[test]
            fn on_a_store_that_refuses_the_value() {
                assert!(<super::Refusing as super::Leg>::refuses());
                super::cases::$case::<super::Refusing>();
            }

            #[test]
            fn on_plain_redb() {
                super::cases::$case::<super::RedbMetadataStore>();
            }
        }
    )*};
}

on_both_stores! {
    an_oversized_inode_sets_the_floor_and_is_named
    a_startup_walk_resumes_past_an_oversized_row_at_a_page_boundary
    the_lease_sweep_skips_an_oversized_entry_and_reclaims_the_rest
    an_oversized_segment_is_over_the_ceiling
    an_oversized_segment_of_a_retired_generation_restarts_the_resolve
    an_oversized_root_on_a_re_read_by_id_is_undecodable
    an_oversized_root_under_a_name_that_holds_is_reported
    an_oversized_root_under_a_name_that_moved_is_judged_as_read
    a_value_oversized_only_at_a_later_read_restarts_the_read
    a_root_read_that_fails_is_never_taken_for_a_name_that_moved
    the_allocator_passes_an_id_an_oversized_row_occupies
    an_oversized_inode_counter_lets_the_gateway_start
    a_seed_that_loses_to_an_oversized_inode_counter_lets_the_gateway_start
    an_allocation_over_an_oversized_inode_counter_writes_nothing
    a_counter_read_that_fails_leaves_a_torn_values_fate_unknown
    an_oversized_queued_repair_is_still_queued
    an_unlink_under_an_oversized_gate_record_marks_inline
    an_oversized_bucket_fence_still_stands
    a_create_mints_again_past_an_oversized_record
    a_create_settles_its_doubt_on_an_oversized_record
    an_abort_finds_an_oversized_obligation_in_its_way
    an_upload_goes_around_oversized_presence_records
    an_upload_stops_on_another_parts_oversized_summary
    a_part_commit_is_proved_by_its_slot_past_an_oversized_part_record
    a_first_part_commit_is_not_proved_by_an_oversized_part_record
    a_part_commit_is_proved_past_a_session_oversized_at_the_first_read_of_it
    a_part_commit_that_landed_late_is_settled_under_an_oversized_session
    a_re_upload_in_doubt_names_the_oversized_part_it_would_replace
    a_batch_in_doubt_is_kept_in_doubt_by_an_oversized_slot
    a_batch_in_doubt_finds_an_oversized_slot_without_its_session
    a_lost_part_commit_finds_an_oversized_slot_without_its_session
    a_re_upload_finds_an_oversized_obligation_in_its_way
    an_abort_settles_its_doubt_on_an_oversized_session
    an_abort_whose_next_fence_loses_to_an_oversized_session_settles_its_doubt
    an_expiry_settles_its_doubt_on_an_oversized_session
    a_release_that_finds_an_oversized_session_says_its_fence_is_gone
}

// ─────────────────────────────── fixtures ───────────────────────────────

const NONCE: &str = "0123456789abcdef0123456789abcdef";
const INODE: u64 = 5;
const PARENT: u64 = 0;
const NAME: &str = "photos/object";
const T0: u64 = 1_000_000;

fn chunk(id: ChunkId) -> ChunkRef {
    ChunkRef {
        id,
        scheme: EcScheme::None,
        len: 4,
        placement: vec![0],
    }
}

fn root(chunk_map: ChunkMap, size: u64, version: u64) -> InodeRecord {
    InodeRecord {
        size,
        chunk_map,
        state: InodeState::Committed,
        version,
        ..Default::default()
    }
}

/// A committed root of one chunk.
fn flat(id: ChunkId, version: u64) -> InodeRecord {
    root(vec![chunk(id)].into(), 4, version)
}

/// A committed root over two one-chunk segments, chunks 1 and 2, and their rows.
fn segmented() -> (InodeRecord, [(Vec<u8>, Bytes); 2]) {
    let group = SegmentGroup::new(NONCE, 7).unwrap();
    let rows = [0u32, 1].map(|index| {
        let offset = u64::from(index) * 4;
        let record = SegmentRecord::new(vec![chunk(u128::from(index) + 1)], offset).unwrap();
        (seg_key(&group, index).unwrap(), encode(&record))
    });
    let refs = [0u32, 1].map(|index| SegmentRef {
        index,
        byte_offset: u64::from(index) * 4,
        byte_len: 4,
    });
    let map = SegmentedMap::new(group, refs.to_vec()).unwrap();
    (root(ChunkMap::Segmented(map), 8, 7), rows)
}

fn dirent(inode: u64) -> (Vec<u8>, Bytes) {
    (dirent_key(PARENT, NAME), encode(&DirentRecord { inode }))
}

/// The chunk-map fault `answer` failed with.
fn chunk_map_fault<T: std::fmt::Debug>(answer: Result<T>) -> ChunkMapError {
    let fault = answer.expect_err("the read must fail");
    match fault.downcast::<ChunkMapError>() {
        Ok(fault) => *fault,
        Err(other) => panic!("not a chunk-map fault of the object: {other}"),
    }
}

/// `fault` is the refusal of `key`'s value exactly as the store raised it.
fn assert_the_stores_own_refusal(fault: &BoxError, key: &[u8]) {
    assert_eq!(
        fault.downcast_ref::<ValueCeilingExceeded>(),
        Some(&ValueCeilingExceeded {
            ceiling: CEILING,
            oversized: vec![OversizedValue {
                key: key.to_vec(),
                bytes: CEILING + 1,
            }],
            admissible: Vec::new(),
            next: None,
        }),
        "{fault}"
    );
}

/// A store fault that says nothing of any value.
fn store_down() -> BoxError {
    "the store is down".into()
}

/// The refusal of a row no case here reads: `inode:1`.
fn another_rows_refusal() -> BoxError {
    BoxError::from(ValueCeilingExceeded {
        ceiling: CEILING,
        oversized: vec![OversizedValue {
            key: inode_key(1),
            bytes: CEILING + 1,
        }],
        admissible: Vec::new(),
        next: None,
    })
}

/// The errors a read of a key can fail with, other than by the refusal of the value there.
const OTHER_FAULTS: [fn() -> BoxError; 2] = [store_down, another_rows_refusal];

/// What `tracing` emitted while `run` ran, one JSON event a line.
fn audited<T>(run: impl FnOnce() -> T) -> (T, String) {
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // An enabled default for the whole process, so no callsite is first met with none and
    // disabled for every later test.
    static ENABLED: Once = Once::new();
    ENABLED.call_once(|| {
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
    });
    let sink = Sink::default();
    let writer = sink.clone();
    let layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(move || writer.clone());
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    let answer = tracing::dispatcher::with_default(&dispatch, run);
    let logged = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
    (answer, logged)
}

/// Each event on the recovery audit seam, in the order they were emitted: the key it names and its
/// string field `field`. Every one is an `action`.
fn audited_rows(logged: &str, action: &str, field: &str) -> Vec<(String, String)> {
    let text = |line: &str, field: &str| {
        let (_, rest) = line
            .split_once(&format!(r#""{field}":""#))
            .unwrap_or_else(|| panic!("the event has no `{field}`: {line}"));
        rest.split('"').next().unwrap().to_owned()
    };
    logged
        .lines()
        .filter(|line| line.contains("wyrd.metadata.recovery.audit"))
        .map(|line| {
            assert_eq!(text(line, "action"), action, "{line}");
            (text(line, "key"), text(line, field))
        })
        .collect()
}

/// The keys the startup walk's audit events name.
fn audited_inode_rows(logged: &str) -> Vec<String> {
    let rows = audited_rows(logged, "undecodable-inode-record", "action");
    rows.into_iter().map(|(key, _)| key).collect()
}

/// The `outcome` of each audit event about the inode counter.
fn audited_counter_outcomes(logged: &str) -> Vec<String> {
    audited_rows(logged, "unreadable-next-inode-counter", "outcome")
        .into_iter()
        .map(|(key, outcome)| {
            assert_eq!(key.as_bytes(), NEXT_INODE_KEY);
            outcome
        })
        .collect()
}

// ─────────────────────────────── multipart fixtures ───────────────────────────────

const BUCKET: &str = "photos";
const BUCKET_RECORD: &[u8] = br#"{"name":"photos","created_at_millis":1}"#;

fn upload_id(n: u128) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

fn nonce(n: u128) -> SegmentNonce {
    SegmentNonce::new(format!("{:032x}", n ^ 0x5a5a_5a5a)).unwrap()
}

/// Mints identity 1, then 2, and so on; waits for nothing.
struct Minting(u128);

impl CreateRuntime for Minting {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        self.0 += 1;
        (upload_id(self.0), nonce(self.0))
    }

    fn jitter(&mut self) -> u64 {
        0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// Create a session in [`BUCKET`].
fn create(store: &impl MetadataStore) -> std::result::Result<CreateOutcome, CreateError> {
    let profile: Budget = decode(
        br#"{"w_ref":16,"max_part_chunks":1,"max_parts_per_session":1,"max_inflight_parts":1,"max_staged_chunks":1}"#,
    )
    .unwrap();
    let request = CreateRequest {
        bucket: BUCKET,
        parent: PARENT,
        object: NAME,
        content_type: None,
        created_at_millis: T0,
        clock_source: "wall",
    };
    block_on(create_session(store, &profile, &request, &mut Minting(0)))
}

/// The id of a session created in [`BUCKET`].
fn created(leg: &impl Leg) -> UploadId {
    match create(leg) {
        Ok(CreateOutcome::Created { upload_id }) => upload_id,
        other => panic!("expected Created, got {other:?}"),
    }
}

/// A clock that stands still, and a timer that never fires.
struct Staging(ChunkId);

impl StageClock for Staging {
    fn now_millis(&self) -> u64 {
        T0
    }
}

impl StageRuntime for Staging {
    fn next_chunk_id(&mut self) -> ChunkId {
        self.0 += 1;
        self.0
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// D servers that accept every fragment and record where each one went.
#[derive(Default)]
struct Fleet(Mutex<Vec<u64>>);

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
        Err("a staged write must address a D server".into())
    }

    async fn get_fragment(&self, _: FragmentId) -> Result<Option<Bytes>> {
        Ok(None)
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        Ok(Vec::new())
    }

    async fn delete_fragment(&self, _: FragmentId) -> Result<()> {
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

#[async_trait]
impl PlacementChunkStore for Fleet {
    async fn put_fragment_at(
        &self,
        dserver: u64,
        _: FragmentId,
        _: Bytes,
        _: Option<u64>,
    ) -> Result<()> {
        self.0.lock().unwrap().push(dserver);
        Ok(())
    }
}

/// Upload one chunk as part 1 of `upload`, on a fleet of D servers 0 and 1: the session's
/// `attempt`th attempt at it.
async fn upload_part_1(
    store: &impl MetadataStore,
    fleet: &Fleet,
    upload: &UploadId,
    attempt: u128,
) -> std::result::Result<UploadPartOutcome, UploadPartError> {
    upload_body(store, fleet, upload, attempt, b"part one").await
}

/// Upload `body` as [`upload_part_1`] does, as a part of at most one chunk of 64 bytes.
async fn upload_body(
    store: &impl MetadataStore,
    fleet: &Fleet,
    upload: &UploadId,
    attempt: u128,
    body: &'static [u8],
) -> std::result::Result<UploadPartOutcome, UploadPartError> {
    let mut topology = Topology::default();
    topology.register(0, "d0".to_owned());
    topology.register(1, "d1".to_owned());
    let mut staging = Staging(attempt * 100);
    let attempt = attempt_id(attempt);
    let request = StageRequest {
        upload_id: upload,
        part_number: PartNumber::new(1).unwrap(),
        attempt_id: &attempt,
        max_inflight_parts: 2,
        lease_ttl_millis: 10_000,
        chunk_size: 64,
        scheme: EcScheme::None,
        topology: &topology,
        write_window_millis: 3_000,
        max_part_chunks: 1,
        body_idle_millis: 1_000_000,
    };
    let body = futures_util::stream::iter([Ok::<_, BoxError>(Bytes::from_static(body))]);
    upload_part(store, fleet, &mut staging, &request, body).await
}

fn attempt_id(n: u128) -> AttemptId {
    AttemptId::new(format!("{n:032x}")).unwrap()
}

/// A store with [`BUCKET`] in it and one upload into it, which is always `upload_id(1)`.
fn uploading<S: Leg>() -> (S, UploadId) {
    let leg: S = holding([(bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD))]);
    let upload = created(&leg);
    assert_eq!(upload, upload_id(1));
    (leg, upload)
}

/// `upload_id(1)`'s session.
fn session() -> Vec<u8> {
    mpu_key(&upload_id(1))
}

/// The slot its first attempt at a part takes.
fn slot() -> Vec<u8> {
    slot_key(&upload_id(1), SlotIndex::new(0).unwrap())
}

/// Its part 1.
fn part_1() -> Vec<u8> {
    part_key(&upload_id(1), PartNumber::new(1).unwrap())
}

/// The obligation the `attempt`th attempt at its part 1 installs: for the chunks of the part it
/// replaces, or, compensating, for its own.
fn owed_by(attempt: u128) -> Vec<u8> {
    let token = RetireToken::Session {
        upload_id: upload_id(1),
        epoch: 0,
        part: Some((PartNumber::new(1).unwrap(), attempt_id(attempt))),
    };
    retire_key(RetireMode::Bytes, &token)
}

type KeyOf = fn() -> Vec<u8>;

/// The two batches of a first attempt at part 1 that can be left in doubt, each with a key only it
/// puts and a body that has it sent: the part commit; and the compensation, sent at once for a body
/// past the part's one chunk.
const DOUBTFUL: [(DoubtfulBatch, KeyOf, &[u8]); 2] = [
    (DoubtfulBatch::Commit, part_1, b"part one"),
    (DoubtfulBatch::Compensation, first_owed, &[b'x'; 65]),
];

fn first_owed() -> Vec<u8> {
    owed_by(1)
}

/// The doubt `batch` was kept in. The store said it may still commit, and no damaged record says
/// otherwise.
fn kept_in_doubt(
    outcome: std::result::Result<UploadPartOutcome, UploadPartError>,
    batch: DoubtfulBatch,
) -> Stop {
    let Err(UploadPartError::Commit(CommitError::InDoubt(doubt))) = outcome else {
        panic!("expected {batch:?} to be kept in doubt, got {outcome:?}");
    };
    assert_eq!((doubt.batch, doubt.may_still_commit), (batch, true));
    doubt.cause
}

/// Whether `err` is a record of `of` whose value cannot be read.
fn is_malformed(err: &RecordError, of: &str) -> bool {
    matches!(err, RecordError::MalformedRecordValue { namespace, .. } if *namespace == of)
}

/// The allocator's clock, standing still.
struct Allocating;

impl AllocRuntime for Allocating {
    fn now_millis(&mut self) -> u64 {
        T0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

// ─────────────────────────────── the cases ───────────────────────────────

mod cases {
    use super::*;

    /// (a) The mark comes from the key, so an oversized row raises it like any other, and it is
    /// named. Each arrangement puts a healthy row on both sides of it in the store's key order
    /// (`inode:1` < `inode:10` < `inode:2`), and in the last two the mark is one of those.
    pub fn an_oversized_inode_sets_the_floor_and_is_named<S: Leg>() {
        for (before, large, after, floor) in [(1, 10, 2, 10), (1, 5, 9, 9), (10, 5, 6, 10)] {
            let leg: S = holding([
                (inode_key(before), encode(&flat(1, 1))),
                (inode_key(large), oversized()),
                (inode_key(after), encode(&flat(2, 1))),
            ]);
            let (mark, logged) = audited(|| block_on(metadata::high_water_marks(&leg)));
            assert_eq!(mark.expect("one damaged row never fails the walk"), floor);
            assert_eq!(audited_inode_rows(&logged), [format!("inode:{large}")]);
        }
    }

    /// An oversized row uses a slot of its page and may be the page's cursor: with one on each
    /// side of the first page's end, the walk neither stops, nor skips a row, nor sees one twice.
    pub fn a_startup_walk_resumes_past_an_oversized_row_at_a_page_boundary<S: Leg>() {
        // The walk's page size, spelled here: if it moves, the rows below no longer sit on the
        // boundary.
        const PAGE: usize = 1024;
        let mut ids: Vec<u64> = (1..=PAGE as u64 + 10).collect();
        ids.sort_by_key(|&id| inode_key(id));
        let large = [ids[PAGE - 2], ids[PAGE - 1], ids[PAGE]];
        let healthy = encode(&flat(1, 1));
        let leg: S = holding(ids.iter().map(|&id| {
            let value = if large.contains(&id) {
                oversized()
            } else {
                healthy.clone()
            };
            (inode_key(id), value)
        }));
        let (mark, logged) = audited(|| block_on(metadata::high_water_marks(&leg)));
        assert_eq!(mark.unwrap(), PAGE as u64 + 10);
        assert_eq!(
            audited_inode_rows(&logged),
            large.map(|id| format!("inode:{id}"))
        );
    }

    /// (b) An oversized entry is listed as skipped and left in place, and the expired leases on
    /// both sides of it are reclaimed. A live one stays.
    pub fn the_lease_sweep_skips_an_oversized_entry_and_reclaims_the_rest<S: Leg>() {
        let lease = |expiry| {
            encode(&PendingEntry {
                lease_expiry_millis: expiry,
                owner: None,
                staged: None,
            })
        };
        let leg: S = holding([
            (pending_key(1), lease(T0 - 1)),
            (pending_key(2), oversized()),
            (pending_key(3), lease(T0 - 1)),
            (pending_key(4), lease(T0 + 1)),
        ]);
        let fault = block_on(sweep_expired_leases(&leg, T0)).expect_err("a skip is reported");
        let Some(WriteError::UnreadablePendingEntries { reclaimed, skipped }) =
            fault.downcast_ref::<WriteError>()
        else {
            panic!("the sweep stopped instead of skipping one entry: {fault}");
        };
        assert_eq!(reclaimed, &[1, 3]);
        let skipped: Vec<_> = skipped.iter().map(|(key, _)| key.clone()).collect();
        assert_eq!(skipped, [pending_key(2)]);
        assert_eq!(keys(&leg, b"pending:"), [pending_key(2), pending_key(4)]);
    }

    /// (c) Under the root that names it, an oversized segment is that segment's fault, with its
    /// index and length, from a resolve and from a placement move.
    pub fn an_oversized_segment_is_over_the_ceiling<S: Leg>() {
        for index in [0, 1] {
            let (record, mut rows) = segmented();
            rows[index].1 = oversized();
            let root_row = (inode_key(INODE), encode(&record));
            let leg: S = holding(rows.into_iter().chain([root_row]));
            let expected = ChunkMapError::SegmentValueOverCeiling {
                index: index as u32,
                bytes: CEILING + 1,
                ceiling: CEILING,
            };
            assert_eq!(
                chunk_map_fault(block_on(resolve_chunk_map(
                    &leg,
                    &inode_key(INODE),
                    &record
                ))),
                expected
            );
            assert_eq!(
                chunk_map_fault(move_chunk(&leg, &record, index as u64)),
                expected
            );
        }
    }

    /// Move the one chunk of `record`'s segment `index` to D server 9.
    fn move_chunk(store: &dyn MetadataStore, record: &InodeRecord, index: u64) -> Result<Repoint> {
        let prior = chunk(u128::from(index) + 1);
        block_on(repoint_chunk(
            store,
            INODE,
            record,
            index * 4,
            &prior,
            vec![9],
        ))
    }

    /// (c) Under a root that has moved on, the same row is a generation being retired: the resolve
    /// restarts onto the live root, or finds the object gone, and a placement move has lost.
    pub fn an_oversized_segment_of_a_retired_generation_restarts_the_resolve<S: Leg>() {
        let (record, mut rows) = segmented();
        rows[1].1 = oversized();
        let live = flat(3, 8);
        for successor in [Some(&live), None] {
            let root_row = successor.map(|root| (inode_key(INODE), encode(root)));
            let leg: S = holding(rows.clone().into_iter().chain(root_row));
            let resolved = block_on(resolve_chunk_map(&leg, &inode_key(INODE), &record)).unwrap();
            assert_eq!(
                resolved.map(|found| found.record.into_owned()).as_ref(),
                successor
            );
            assert!(matches!(
                move_chunk(&leg, &record, 1).unwrap(),
                Repoint::Conflict
            ));
        }
    }

    /// (d) A root met oversized on a read the resolver makes for itself is that object's damaged
    /// record: on the read a restart begins with, and on the one that settles whether a segment
    /// that is there, missing or itself oversized belongs to a live generation.
    pub fn an_oversized_root_on_a_re_read_by_id_is_undecodable<S: Leg>() {
        let undecodable = |fault| matches!(fault, ChunkMapError::RootRecordUndecodable { .. });
        let key = inode_key(INODE);
        let (record, rows) = segmented();
        let mut damaged = rows.clone();
        damaged[1].1 = oversized();
        for segments in [&rows[..], &rows[..1], &damaged[..]] {
            let root_row = (key.clone(), oversized());
            let leg: S = holding(segments.iter().cloned().chain([root_row]));
            let settled = block_on(resolve_chunk_map(&leg, &key, &record));
            assert!(undecodable(chunk_map_fault(settled)));
            let restarted = block_on(resolve_current_chunk_map(&leg, &key));
            assert!(undecodable(chunk_map_fault(restarted)));
        }
        let leg: S = holding(damaged.into_iter().chain([(key, oversized())]));
        assert!(undecodable(chunk_map_fault(move_chunk(&leg, &record, 1))));
    }

    /// A read or a commit by a name that still binds the oversized root reports it. A store that
    /// refuses it returned no bytes to confirm the name binds, so its own error comes back
    /// unchanged and never as a finding about the record.
    pub fn an_oversized_root_under_a_name_that_holds_is_reported<S: Leg>() {
        let key = inode_key(INODE);
        let leg: S = holding([dirent(INODE), (key.clone(), oversized())]);
        let record = block_on(resolve_named_record(&leg, PARENT, NAME));
        let map = block_on(resolve_named_chunk_map(&leg, PARENT, NAME));
        let pin = block_on(NamePin::read(&leg, PARENT, NAME))
            .unwrap()
            .unwrap();
        let prior = block_on(pin.prior(&leg)).expect_err("the record cannot be read");
        if S::refuses() {
            // All three failed on the one read of the name's entry and its root together, so the
            // store's own error is the one it gives that pair: it names the root, and a store that
            // reads the pair natively carries the entry beside it.
            let entry = dirent_key(PARENT, NAME);
            let own = block_on(leg.get_many(&[&entry, &key])).expect_err("the root is refused");
            let own = own
                .downcast_ref::<ValueCeilingExceeded>()
                .expect("the store's typed refusal");
            assert_eq!(own.oversized.len(), 1);
            assert_eq!(own.oversized[0].key, key);
            for fault in [
                record.unwrap_err(),
                map.expect_err("the read must fail"),
                prior,
            ] {
                assert_eq!(fault.downcast_ref(), Some(own), "{fault}");
            }
        } else {
            for fault in [chunk_map_fault(record), chunk_map_fault(map.map(|_| ()))] {
                assert!(matches!(fault, ChunkMapError::RootRecordUndecodable { .. }));
            }
        }
    }

    /// A name that moves right after the oversized root was read. The root is read together with
    /// the name's entry, at one instant, and the name bound it then.
    ///
    /// A store that refuses the root returned no bytes, so nothing shows what the name bound: the
    /// read starts again from the name once the entry has changed and serves what it binds now,
    /// and a commit's finding is that it moved. A store that returns the root showed the name
    /// binding a record that will not decode, at that instant: that is the name's own fault to
    /// report, whatever the name does afterwards.
    pub fn an_oversized_root_under_a_name_that_moved_is_judged_as_read<S: Leg>() {
        let live = flat(3, 1);
        // The name binds the oversized root until the first read of that root returns.
        let moving = |leg: &S| {
            land(leg, puts([dirent(INODE)]));
            let moved = puts([dirent(6), (inode_key(6), encode(&live))]);
            [moved]
        };
        let leg: S = holding([(inode_key(INODE), oversized())]);
        let undecodable = |fault| matches!(fault, ChunkMapError::RootRecordUndecodable { .. });

        let store = Changing::after_each_get(&leg, inode_key(INODE), moving(&leg));
        let record = block_on(resolve_named_record(&store, PARENT, NAME));
        if S::refuses() {
            assert_eq!(record.unwrap().as_ref(), Some(&live));
        } else {
            assert!(undecodable(chunk_map_fault(record)));
        }
        store.assert_spent();

        let store = Changing::after_each_get(&leg, inode_key(INODE), moving(&leg));
        let map = block_on(resolve_named_chunk_map(&store, PARENT, NAME));
        if S::refuses() {
            let map = map.unwrap().expect("the name binds the live object");
            assert_eq!(map.chunks, [chunk(3)]);
        } else {
            assert!(undecodable(chunk_map_fault(map.map(|_| ()))));
        }
        store.assert_spent();

        let store = Changing::after_each_get(&leg, inode_key(INODE), moving(&leg));
        let pin = block_on(NamePin::read(&store, PARENT, NAME)).unwrap();
        let prior = block_on(pin.expect("the name is bound").prior(&store));
        if S::refuses() {
            assert_eq!(prior.unwrap(), NamedPrior::Moved);
        } else {
            prior.expect_err("the name bound a record that will not decode");
        }
        store.assert_spent();
    }

    /// The name's entry, or the root it bound, is oversized when a lookup reads it again: it is no
    /// longer the value the answer rests on, so the read starts again from the name. The entry and
    /// the root are readable by then, and they are the answer.
    ///
    /// The entry is read again with the root, right after it was read alone. The root is read
    /// again only by a lookup that reads past it, so that case is a segmented map: its resolver
    /// re-reads the root to settle the range it read, and the lookup then reads the name and the
    /// root together once more.
    pub fn a_value_oversized_only_at_a_later_read_restarts_the_read<S: Leg>() {
        let live = flat(3, 3);

        let (key, value) = dirent(INODE);
        let leg: S = holding([dirent(INODE), (inode_key(INODE), encode(&flat(1, 1)))]);
        let store = Changing::after_each_get(
            &leg,
            key.clone(),
            [
                puts([(key.clone(), oversized())]),
                puts([(inode_key(INODE), encode(&live)), (key, value)]),
            ],
        );
        let record = block_on(resolve_named_record(&store, PARENT, NAME)).unwrap();
        assert_eq!(record, Some(live.clone()));
        store.assert_spent();

        let (segmented, rows) = segmented();
        let key = inode_key(INODE);
        let bound = [dirent(INODE), (key.clone(), encode(&segmented))];
        let leg: S = holding(rows.into_iter().chain(bound));
        let store = Changing::after_each_get(
            &leg,
            key.clone(),
            [
                puts([(key.clone(), oversized())]),
                puts([(key, encode(&live))]),
            ],
        );
        let map = block_on(resolve_named_chunk_map(&store, PARENT, NAME)).unwrap();
        assert_eq!(
            map.expect("the name binds the live object").chunks,
            [chunk(3)]
        );
        store.assert_spent();
    }

    /// A root read that fails, other than by the refusal of that root, says nothing of the record,
    /// even though the name moves as it fails: a read and a commit by the name return the store's
    /// error, and neither serves what the name binds now nor reports that it moved.
    pub fn a_root_read_that_fails_is_never_taken_for_a_name_that_moved<S: Leg>() {
        type ByName = fn(&dyn MetadataStore) -> Result<()>;
        let by_name: [ByName; 3] = [
            |store| block_on(resolve_named_record(store, PARENT, NAME)).map(drop),
            |store| block_on(resolve_named_chunk_map(store, PARENT, NAME)).map(drop),
            |store| {
                let pin = block_on(NamePin::read(store, PARENT, NAME))?;
                block_on(pin.expect("the name is bound").prior(store)).map(drop)
            },
        ];
        for ask in by_name {
            for fault in OTHER_FAULTS {
                let leg: S = holding([dirent(INODE), (inode_key(INODE), encode(&flat(1, 1)))]);
                let moved = puts([dirent(6), (inode_key(6), encode(&flat(3, 1)))]);
                let store = Changing::after_each_get(&leg, inode_key(INODE), [])
                    .then_failing(fault(), moved);
                let raised = ask(&store).expect_err("the store's error is not the record's");
                store.assert_spent();
                assert_eq!(raised.to_string(), fault().to_string());
            }
        }
    }

    /// The allocator asks only whether a row is there: an oversized inode record occupies its id,
    /// and an oversized retirement obligation owes the one it names.
    pub fn the_allocator_passes_an_id_an_oversized_row_occupies<S: Leg>() {
        let owed = RetireToken::Generation {
            inode: 2,
            version: 1,
        };
        let leg: S = holding([
            (inode_key(1), oversized()),
            (retire_key(RetireMode::Bytes, &owed), oversized()),
        ]);
        let id = block_on(inode_alloc::allocate(&leg, &mut Allocating)).unwrap();
        assert_eq!(id, 3);
    }

    /// What the audit seam says of a counter the store refuses.
    const REFUSED: &str = "left-in-place-refused-by-the-store";

    /// The startup seed never keeps the gateway from starting over the counter's value. Bytes it
    /// reads and cannot parse are replaced with the floor. A value the store refuses is named and
    /// left exactly as it was, and an operator is told that allocations will fail.
    pub fn an_oversized_inode_counter_lets_the_gateway_start<S: Leg>() {
        let leg: S = holding([(NEXT_INODE_KEY.to_vec(), oversized())]);
        let (seeded, logged) = audited(|| block_on(inode_alloc::seed_floor(&leg, 7)));
        seeded.expect("one damaged row never stops the gateway from starting");
        let refuses = S::refuses();
        let (counter, outcome) = if refuses {
            (oversized(), REFUSED)
        } else {
            (Bytes::from_static(b"7"), "replaced-by-this-recovery")
        };
        assert_eq!(rows(&leg, b""), [(NEXT_INODE_KEY.to_vec(), counter)]);
        assert_eq!(audited_counter_outcomes(&logged), [outcome]);
        assert_eq!(logged.contains("next-inode-seed-gave-up"), refuses);
    }

    /// How many compare-and-sets the seed makes, spelled here: if it moves, a case that loses them
    /// all fails.
    const SEED_ATTEMPTS: usize = 8;

    /// The `n`th value of a counter each writer leaves damaged.
    fn torn(n: usize) -> Bytes {
        Bytes::from(format!("torn-{n}"))
    }

    /// A batch putting `value` at the counter.
    fn counter(value: Bytes) -> WriteBatch {
        puts([(NEXT_INODE_KEY.to_vec(), value)])
    }

    /// The counter turns oversized while the seed is losing its compare-and-sets over it: after the
    /// first one, so the seed's next attempt reads it, or under the last, so only the re-read on
    /// giving up does. Neither read stops the gateway from starting. Every torn value the seed
    /// tried to replace is reported as replaced by someone else, since a value the store refuses is
    /// not the one it returned before.
    pub fn a_seed_that_loses_to_an_oversized_inode_counter_lets_the_gateway_start<S: Leg>() {
        for lost in [1, SEED_ATTEMPTS] {
            let leg: S = holding([(NEXT_INODE_KEY.to_vec(), torn(0))]);
            let changes = (1..lost).map(torn).chain([oversized()]).map(counter);
            let store = Changing::after_each_get(&leg, NEXT_INODE_KEY.to_vec(), changes);
            let (seeded, logged) = audited(|| block_on(inode_alloc::seed_floor(&store, 7)));
            seeded.expect("one damaged row never stops the gateway from starting");
            store.assert_spent();

            let mut outcomes = vec!["superseded-by-a-concurrent-writer"; lost];
            let mut left = oversized();
            if S::refuses() {
                outcomes.push(REFUSED);
            } else if lost < SEED_ATTEMPTS {
                outcomes.push("replaced-by-this-recovery");
                left = Bytes::from_static(b"7");
            }
            assert_eq!(audited_counter_outcomes(&logged), outcomes, "lost {lost}");
            assert_eq!(rows(&leg, b""), [(NEXT_INODE_KEY.to_vec(), left)]);
        }
    }

    /// Bytes that are not a number start the allocator's walk again. A counter the store refuses
    /// fails the allocation with the store's own error and is not written over: without the bytes
    /// there is no compare-and-set, and two writers could be handed one id. That holds on the first
    /// read, and on the read after a lost compare-and-set.
    pub fn an_allocation_over_an_oversized_inode_counter_writes_nothing<S: Leg>() {
        for first in [oversized(), Bytes::from_static(b"torn")] {
            let turns =
                (first != oversized()).then(|| puts([(NEXT_INODE_KEY.to_vec(), oversized())]));
            let leg: S = holding([(NEXT_INODE_KEY.to_vec(), first)]);
            let store = Changing::after_each_get(&leg, NEXT_INODE_KEY.to_vec(), turns);
            let allocated = block_on(inode_alloc::allocate(&store, &mut Allocating));
            store.assert_spent();
            let counter = if S::refuses() {
                let fault = allocated.expect_err("the allocation fails closed");
                assert_the_stores_own_refusal(&fault, NEXT_INODE_KEY);
                oversized()
            } else {
                assert_eq!(allocated.unwrap(), 1);
                Bytes::from_static(b"2")
            };
            assert_eq!(rows(&leg, b""), [(NEXT_INODE_KEY.to_vec(), counter)]);
        }
    }

    /// A read of the counter that fails, other than by the refusal of the counter's own value, says
    /// nothing of a torn value a writer lost a compare-and-set over. The error comes back as the
    /// store raised it, the counter is not written again, and that value is reported once, its
    /// outcome unknown: a repair by someone else would be a guess. That holds for the read of the
    /// seed's next attempt, for its re-read on giving up, and for an allocation's next attempt.
    pub fn a_counter_read_that_fails_leaves_a_torn_values_fate_unknown<S: Leg>() {
        let seed = |store: &Changing<'_, S>| block_on(inode_alloc::seed_floor(store, 7));
        let allocate = |store: &Changing<'_, S>| {
            block_on(inode_alloc::allocate(store, &mut Allocating)).map(drop)
        };
        type Writer<'w, S> = &'w dyn Fn(&Changing<'_, S>) -> Result<()>;
        let writers: [(usize, Writer<'_, S>); 3] =
            [(1, &seed), (SEED_ATTEMPTS, &seed), (1, &allocate)];
        for (lost, write) in writers {
            for fault in OTHER_FAULTS {
                let leg: S = holding([(NEXT_INODE_KEY.to_vec(), torn(0))]);
                let changes = (1..=lost).map(torn).map(counter);
                let store = Changing::after_each_get(&leg, NEXT_INODE_KEY.to_vec(), changes)
                    .then_failing(fault(), WriteBatch::new());
                let (written, logged) = audited(|| write(&store));
                store.assert_spent();
                let raised = written.expect_err("the store's error is not the counter's");
                assert_eq!(raised.to_string(), fault().to_string());

                let mut outcomes = vec!["superseded-by-a-concurrent-writer"; lost - 1];
                outcomes.push("outcome-unknown");
                assert_eq!(audited_counter_outcomes(&logged), outcomes, "lost {lost}");
                let named = audited_rows(&logged, "unreadable-next-inode-counter", "unreadable");
                let named: Vec<_> = named.into_iter().map(|(_, bytes)| bytes).collect();
                let held: Vec<_> = (0..lost).map(|n| format!("torn-{n}")).collect();
                assert_eq!(named, held, "each torn value is reported once");
                assert_eq!(rows(&leg, b""), [(NEXT_INODE_KEY.to_vec(), torn(lost))]);
            }
        }
    }

    /// The key of a queued repair is the whole obligation.
    pub fn an_oversized_queued_repair_is_still_queued<S: Leg>() {
        let empty = Bytes::new();
        let leg: S = holding([
            (repair_key(1), empty.clone()),
            (repair_key(2), oversized()),
            (repair_key(3), empty),
        ]);
        assert_eq!(block_on(queued_repairs(&leg)).unwrap(), [1, 2, 3]);
    }

    /// The gate that lets a removal of a large map go through one retirement obligation is shut
    /// while either of its records cannot be read, so the removal marks every fragment in its own
    /// commit, as it does with no marker at all.
    pub fn an_unlink_under_an_oversized_gate_record_marks_inline<S: Leg>() {
        // 900 marks, past what one batch holds beside an obligation: only then is the gate read.
        let scheme = EcScheme::ReedSolomon { k: 6, m: 3 };
        let chunks: Vec<_> = (1..=100)
            .map(|id| ChunkRef {
                scheme,
                // Not the fragment indexes, so a mark cannot swap the two and still match.
                placement: (10..19).collect(),
                ..chunk(id)
            })
            .collect();
        // `orphan:<dserver>:<chunk>:<index>`, stamped with the removal's time.
        let marks: BTreeMap<_, _> = (1..=100)
            .flat_map(|chunk| (0..9).map(move |index| (chunk, index)))
            .map(|(chunk, index)| {
                let key = format!("orphan:{}:{chunk}:{index}", 10 + index);
                (key.into_bytes(), Bytes::from(T0.to_string()))
            })
            .collect();
        assert_eq!(marks.len(), 900);
        let record = root(chunks.into(), 400, 1);
        let marker = Bytes::from(Marker::new(None, 7).unwrap().encode());
        for gate in [
            vec![(MARKER_KEY.to_vec(), oversized())],
            vec![
                (MARKER_KEY.to_vec(), marker),
                (MPUFENCE_KEY.to_vec(), oversized()),
            ],
        ] {
            let object = [dirent(INODE), (inode_key(INODE), encode(&record))];
            let leg: S = holding(gate.into_iter().chain(object));
            let removed = block_on(metadata::unlink(&leg, None, PARENT, NAME, T0)).unwrap();
            assert_eq!(
                removed.expect("the name was bound").outcome,
                CommitOutcome::Committed
            );
            assert_eq!(BTreeMap::from_iter(rows(&leg, b"orphan:")), marks);
            assert_eq!(keys(&leg, b"retire:"), Vec::<Vec<u8>>::new());
            assert_eq!(keys(&leg, b"dirent:"), Vec::<Vec<u8>>::new());
        }
    }

    /// A fence a delete holds is read by its presence.
    pub fn an_oversized_bucket_fence_still_stands<S: Leg>() {
        let leg: S = holding([
            (bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD)),
            (bucket_fence_key(BUCKET), oversized()),
        ]);
        assert_eq!(block_on(BucketPin::read_name(&leg, BUCKET)).unwrap(), None);
    }

    /// A record at a minted identity that is not this create's own is a collision, readable or
    /// not: the create mints again.
    pub fn a_create_mints_again_past_an_oversized_record<S: Leg>() {
        for taken in [mpu_key(&upload_id(1)), seggrp_key(&nonce(1))] {
            let leg: S = holding([
                (bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD)),
                (taken, oversized()),
            ]);
            assert_eq!(created(&leg), upload_id(2));
        }
    }

    /// A record at the create's own identity that is not its session shows that a commit of
    /// unknown outcome did not land, readable or not: whatever then stops the create, here an
    /// admission ledger that cannot be read either, it is not left in doubt.
    pub fn a_create_settles_its_doubt_on_an_oversized_record<S: Leg>() {
        let leg: S = holding([(bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD))]);
        let store = Changing::at_an_unknown_commit(&leg, mpu_key(&upload_id(1)), |_| {
            vec![puts([
                (mpu_key(&upload_id(1)), oversized()),
                (MPUCTL_KEY.to_vec(), oversized()),
            ])]
        });
        let stopped = create(&store).expect_err("the ledger cannot be read");
        store.assert_spent();
        assert!(matches!(stopped, CreateError::Ledger(_)), "{stopped:?}");
    }

    /// A fence that lost to an obligation already at its key is told so by the key's presence.
    pub fn an_abort_finds_an_oversized_obligation_in_its_way<S: Leg>() {
        let session = Bytes::from_static(b"the session as read");
        let obligation = RetireToken::Session {
            upload_id: upload_id(1),
            epoch: 2,
            part: None,
        };
        let obligation = retire_key(RetireMode::Bytes, &obligation);
        let key = mpu_key(&upload_id(1));
        let leg: S = holding([
            (key.clone(), session.clone()),
            (obligation.clone(), oversized()),
        ]);
        let found = block_on(lost(&leg, &key, &session, &obligation)).unwrap();
        assert_eq!(found, Lost::Taken);
    }

    /// A drain record keeps its D server out of a placement, a slot record keeps its index taken,
    /// and the summary of the part being replaced is not counted: none of the three values is
    /// read, so none of them being oversized stops the upload.
    pub fn an_upload_goes_around_oversized_presence_records<S: Leg>() {
        let leg: S = holding([(bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD))]);
        let upload = created(&leg);
        let slot = |index| slot_key(&upload, SlotIndex::new(index).unwrap());
        land(
            &leg,
            puts([
                (desired_dserver_key(0), oversized()),
                (slot(0), oversized()),
                (psum_key(&upload, PartNumber::new(1).unwrap()), oversized()),
            ]),
        );
        let fleet = Fleet::default();
        let outcome = block_on(upload_part_1(&leg, &fleet, &upload, 1)).unwrap();
        assert!(matches!(outcome, UploadPartOutcome::Committed { .. }));
        assert_eq!(*fleet.0.lock().unwrap(), [1], "D server 0 is draining");
        // The attempt's own slot, index 1, went with its commit.
        assert_eq!(rows(&leg, b"slot:"), [(slot(0), oversized())]);
    }

    /// Another part's summary is counted, so one that cannot be read stops the commit as that
    /// record's fault, never as the store's.
    pub fn an_upload_stops_on_another_parts_oversized_summary<S: Leg>() {
        let leg: S = holding([(bucket_key(BUCKET), Bytes::from_static(BUCKET_RECORD))]);
        let upload = created(&leg);
        let other = psum_key(&upload, PartNumber::new(2).unwrap());
        land(&leg, puts([(other, oversized())]));
        let outcome = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 1));
        let Err(UploadPartError::Commit(CommitError::Stopped { cause, .. })) = outcome else {
            panic!("expected the commit to stop, got {outcome:?}");
        };
        assert!(
            matches!(
                cause,
                Stop::Record(RecordError::MalformedRecordValue {
                    namespace: "psum:",
                    ..
                })
            ),
            "{cause:?}"
        );
    }

    /// A part commit of unknown outcome is proved by its own slot, gone under an unchanged
    /// session. A replacing commit does not read the part record for that proof, so the record
    /// being oversized by then does not keep the part from being reported committed.
    pub fn a_part_commit_is_proved_by_its_slot_past_an_oversized_part_record<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let first = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 1)).unwrap();
        assert!(matches!(first, UploadPartOutcome::Committed { .. }));
        let store = Changing::at_an_unknown_commit(&leg, part_1(), |landed| {
            vec![landed, puts([(part_1(), oversized())])]
        });
        let again = block_on(upload_part_1(&store, &Fleet::default(), &upload, 2)).unwrap();
        store.assert_spent();
        assert_eq!(again, first);
    }

    /// A first upload's commit requires the part key absent, so its proof reads that key again once
    /// the slot is found gone, and only a record there proves it. One that cannot be read proves
    /// nothing, though the commit landed: the doubt is kept, and its cause is the damaged record,
    /// never the store.
    pub fn a_first_part_commit_is_not_proved_by_an_oversized_part_record<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let store = Changing::at_an_unknown_commit(&leg, part_1(), |landed| {
            vec![landed, puts([(part_1(), oversized())])]
        });
        let outcome = block_on(upload_part_1(&store, &Fleet::default(), &upload, 1));
        store.assert_spent();
        assert_eq!(keys(&leg, b"slot:"), Vec::<Vec<u8>>::new(), "it landed");
        let Err(UploadPartError::Commit(CommitError::InDoubt(doubt))) = outcome else {
            panic!("expected the doubt to be kept, got {outcome:?}");
        };
        assert!(
            matches!(
                doubt.cause,
                Stop::Record(RecordError::MalformedRecordValue {
                    namespace: "part:",
                    ..
                })
            ),
            "{:?}",
            doubt.cause
        );
    }

    /// The session is oversized when a settling lap first reads it, and repaired before the lap
    /// reads it again. That first read decides nothing, so the lap goes on to the reads that prove
    /// the commit landed.
    pub fn a_part_commit_is_proved_past_a_session_oversized_at_the_first_read_of_it<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let open = rows(&leg, &session());
        let store = Changing::at_an_unknown_commit(&leg, part_1(), |landed| {
            vec![landed, puts([(session(), oversized())])]
        })
        .then_after_a_get(session(), puts(open));
        let outcome = block_on(upload_part_1(&store, &Fleet::default(), &upload, 1)).unwrap();
        store.assert_spent();
        assert!(
            matches!(outcome, UploadPartOutcome::Committed { .. }),
            "{outcome:?}"
        );
    }

    /// A first upload's commit lands after the lap's first read of the part key, and the session
    /// turns oversized with it and stays so. No read can prove the commit any more, but the lap
    /// goes on past the session to find a part record where the commit required none, so the commit
    /// cannot land from now on, though the store said it might.
    pub fn a_part_commit_that_landed_late_is_settled_under_an_oversized_session<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let with_damage = |landed: WriteBatch| vec![landed.put(session(), oversized())];
        let store = Changing::at_commit(&leg, part_1(), with_damage, unknown(true))
            .late_after_a_get(part_1());
        let outcome = block_on(upload_part_1(&store, &Fleet::default(), &upload, 1));
        store.assert_spent();
        assert_eq!(keys(&leg, b"part:"), [part_1()], "it landed");
        let Err(UploadPartError::Commit(CommitError::InDoubt(doubt))) = outcome else {
            panic!("expected the doubt to be kept, got {outcome:?}");
        };
        assert_eq!(
            (doubt.batch, doubt.may_still_commit),
            (DoubtfulBatch::Commit, false)
        );
        match &doubt.cause {
            Stop::Record(torn) => assert!(is_malformed(torn, "mpu:"), "{torn:?}"),
            Stop::Store(fault) => assert_the_stores_own_refusal(fault, &session()),
            other => panic!("expected the session to be named, got {other:?}"),
        }
    }

    /// A re-upload's commit is in doubt, and the part it would replace is oversized by then. That
    /// is not the part it required, so the doubt's cause is the damaged record, and not only that
    /// the outcome is unknown.
    pub fn a_re_upload_in_doubt_names_the_oversized_part_it_would_replace<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let first = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 1)).unwrap();
        assert!(matches!(first, UploadPartOutcome::Committed { .. }));
        let damaged = |_| vec![puts([(part_1(), oversized())])];
        let store = Changing::at_commit(&leg, part_1(), damaged, unknown(true));
        let outcome = block_on(upload_part_1(&store, &Fleet::default(), &upload, 2));
        store.assert_spent();
        let cause = kept_in_doubt(outcome, DoubtfulBatch::Commit);
        assert!(
            matches!(&cause, Stop::Record(torn) if is_malformed(torn, "part:")),
            "{cause:?}"
        );
    }

    /// A settling lap finds the attempt's slot damaged: that is the doubt's cause, never a store
    /// fault, and it settles nothing.
    pub fn a_batch_in_doubt_is_kept_in_doubt_by_an_oversized_slot<S: Leg>() {
        for (batch, puts_key, body) in DOUBTFUL {
            let (leg, upload) = uploading::<S>();
            let damaged = |_| vec![puts([(slot(), oversized())])];
            let store = Changing::at_commit(&leg, puts_key(), damaged, unknown(true));
            let outcome = block_on(upload_body(&store, &Fleet::default(), &upload, 1, body));
            store.assert_spent();
            let cause = kept_in_doubt(outcome, batch);
            assert!(
                matches!(&cause, Stop::Record(torn) if is_malformed(torn, "slot:")),
                "{batch:?}: {cause:?}"
            );
        }
    }

    /// The session is gone when a settling lap looks for it, and any record at the attempt's slot
    /// by then is damage, since a terminal delete takes both together. An oversized one is a record
    /// there.
    pub fn a_batch_in_doubt_finds_an_oversized_slot_without_its_session<S: Leg>() {
        for (batch, puts_key, body) in DOUBTFUL {
            let (leg, upload) = uploading::<S>();
            let gone = |_| vec![WriteBatch::new().delete(session())];
            let store = Changing::at_commit(&leg, puts_key(), gone, unknown(true))
                .then_after_a_get(slot(), puts([(slot(), oversized())]));
            let outcome = block_on(upload_body(&store, &Fleet::default(), &upload, 1, body));
            store.assert_spent();
            let cause = kept_in_doubt(outcome, batch);
            assert!(
                matches!(
                    cause,
                    Stop::Record(RecordError::SessionRecordMissing { required: 0 })
                ),
                "{batch:?}: {cause:?}"
            );
        }
    }

    /// The same, for a commit that lost with nothing in doubt: never the answer that the upload is
    /// unknown, which only an absent slot gives.
    pub fn a_lost_part_commit_finds_an_oversized_slot_without_its_session<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let gone = |_| vec![WriteBatch::new().delete(session())];
        let store = Changing::at_commit(&leg, part_1(), gone, Ok(CommitOutcome::Conflict))
            .then_after_a_get(slot(), puts([(slot(), oversized())]));
        let outcome = block_on(upload_part_1(&store, &Fleet::default(), &upload, 1));
        store.assert_spent();
        let Err(UploadPartError::Commit(CommitError::Stopped { cause, .. })) = outcome else {
            panic!("expected the commit to stop, got {outcome:?}");
        };
        assert!(
            matches!(
                cause,
                Stop::Record(RecordError::SessionRecordMissing { required: 0 })
            ),
            "{cause:?}"
        );
    }

    /// A re-upload requires the key of the obligation it installs absent. A record there makes it
    /// lose every round, and is named as what is in its way, whatever its value.
    pub fn a_re_upload_finds_an_oversized_obligation_in_its_way<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let first = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 1)).unwrap();
        assert!(matches!(first, UploadPartOutcome::Committed { .. }));
        land(&leg, puts([(owed_by(2), oversized())]));
        let outcome = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 2));
        let Err(UploadPartError::Commit(CommitError::Stopped {
            cause: Stop::ObligationKeyTaken { key },
            slot_released: false,
            ..
        })) = outcome
        else {
            panic!("expected the obligation key to be named, got {outcome:?}");
        };
        assert_eq!(key.as_bytes(), owed_by(2));
        assert_eq!(rows(&leg, b"retire:"), [(owed_by(2), oversized())]);
    }

    /// The session read after a fence of unknown outcome is neither the record the fence put nor
    /// the one it required. So the fence did not land, and cannot any more, even where the store
    /// said it still might: the Abort stops on the damaged record with nothing in doubt.
    pub fn an_abort_settles_its_doubt_on_an_oversized_session<S: Leg>() {
        for may_still_commit in [false, true] {
            let (leg, upload) = uploading::<S>();
            let damaged = |_| vec![puts([(session(), oversized())])];
            let store = Changing::at_commit(&leg, session(), damaged, unknown(may_still_commit));
            let outcome = block_on(abort_session(&store, &upload));
            store.assert_spent();
            let Err(AbortError::Stopped { cause, .. }) = outcome else {
                panic!("expected nothing in doubt, got {outcome:?}");
            };
            assert!(
                matches!(&cause, abort::Stop::Record(torn) if is_malformed(torn, "mpu:")),
                "{cause:?}"
            );
        }
    }

    /// The session is still the one the first fence required at the read after it, and turns
    /// oversized right after that read. So the next fence loses, and the read that says to what
    /// finds that the first one cannot land any more either: nothing is in doubt.
    pub fn an_abort_whose_next_fence_loses_to_an_oversized_session_settles_its_doubt<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let store = Changing::at_commit(&leg, session(), |_| Vec::new(), unknown(true))
            .then_after_a_get(session(), puts([(session(), oversized())]));
        let outcome = block_on(abort_session(&store, &upload));
        store.assert_spent();
        let Err(AbortError::Stopped { cause, .. }) = outcome else {
            panic!("expected nothing in doubt, got {outcome:?}");
        };
        assert!(
            matches!(&cause, abort::Stop::Record(torn) if is_malformed(torn, "mpu:")),
            "{cause:?}"
        );
        assert_eq!(rows(&leg, b"mpu:"), [(session(), oversized())]);
        assert_eq!(keys(&leg, b"retire:"), Vec::<Vec<u8>>::new());
    }

    /// The same, for the operator's expiry of a published upload whose clock no reaper owns.
    pub fn an_expiry_settles_its_doubt_on_an_oversized_session<S: Leg>() {
        for may_still_commit in [false, true] {
            let (leg, upload) = uploading::<S>();
            land(&leg, puts([(session(), published(&leg))]));
            let damaged = |_| vec![puts([(session(), oversized())])];
            let store = Changing::at_commit(&leg, session(), damaged, unknown(may_still_commit));
            let outcome = block_on(operator_expire(&store, &upload));
            store.assert_spent();
            let Err(ExpireError::Stopped { cause, .. }) = outcome else {
                panic!("expected nothing in doubt, got {outcome:?}");
            };
            assert!(
                matches!(&cause, ExpireStop::Record(torn) if is_malformed(torn, "mpu:")),
                "{cause:?}"
            );
        }
    }

    /// `upload_id(1)`'s session as a publication leaves it, stamped under a clock no reaper owns.
    fn published(leg: &impl Leg) -> Bytes {
        let open = block_on(leg.redb().get(&session())).unwrap().unwrap();
        let mut text = String::from_utf8(open.to_vec()).unwrap();
        let completed = format!(
            r#"{{"kind":"Completed","completion":{{"inode":7,"version":1,"etag":"{}-1","completed_at_millis":3000,"complete_fingerprint":"{}"}}}}"#,
            "ab".repeat(32),
            "cd".repeat(32)
        );
        for (from, to) in [
            (r#""clock_source":"wall""#, r#""clock_source":"logical""#),
            (r#""epoch":0,"attempts":0"#, r#""epoch":2,"attempts":1"#),
            (r#"{"kind":"Open"}"#, &completed),
        ] {
            assert!(text.contains(from), "{text}");
            text = text.replace(from, to);
        }
        decode_session_record(text.as_bytes()).expect("a canonical session");
        Bytes::from(text)
    }

    /// The bucket goes once a Complete has fenced the session, so the Complete takes its fence
    /// down, and that release loses to a session that turned oversized. The value there is not this
    /// Complete's fence, which the store would have returned: the fence is gone, which is known, and
    /// not of unknown state, as after a read that failed.
    pub fn a_release_that_finds_an_oversized_session_says_its_fence_is_gone<S: Leg>() {
        let (leg, upload) = uploading::<S>();
        let part = block_on(upload_part_1(&leg, &Fleet::default(), &upload, 1)).unwrap();
        let UploadPartOutcome::Committed {
            part_number,
            digest,
        } = part
        else {
            panic!("expected the part, got {part:?}");
        };
        let bucket_gone = |fence| vec![fence, WriteBatch::new().delete(bucket_key(BUCKET))];
        let landed = Ok(CommitOutcome::Committed);
        let store = Changing::at_commit(&leg, session(), bucket_gone, landed)
            .then_after_a_get(bucket_key(BUCKET), puts([(session(), oversized())]));
        let parts = NamedParts::new(vec![(part_number, digest)]).unwrap();
        let request = CompleteRequest {
            bucket: BUCKET,
            parent: PARENT,
            object: NAME,
            parts: &parts,
            fenced_at_millis: T0,
            clock_source: "wall",
        };
        let outcome = block_on(fence_complete(&store, &upload, &request));
        store.assert_spent();
        let Err(CompleteError::Stopped(stopped)) = outcome else {
            panic!("expected the Complete to stop, got {outcome:?}");
        };
        assert_eq!(stopped.fence, FenceState::Gone { epoch: 1 });
        assert!(
            matches!(&stopped.cause, complete::Stop::Record(torn) if is_malformed(torn, "mpu:")),
            "{:?}",
            stopped.cause
        );
    }
}
