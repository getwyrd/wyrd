//! Staging keeps a batch in doubt when the attempt's slot is found damaged (#1322).
//!
//! The store answers a chunk's intent, or a renewal, `CommitUnknownResult { may_still_commit:
//! true }` and holds the batch back. The slot then stops holding the attempt's bytes, under an
//! unchanged session. A repair can put those bytes back and the batch can then land, so the answer
//! is `InDoubt`. Each case proves that the doubt was real: it makes that repair, lets the held
//! batch through, and sees it commit. A session that left `Open` is different: its epoch only
//! rises, so the same batch can never land, and the answer is the refusal.
//!
//! In-memory redb behind a wrapper that scripts the attempt's commits. redb itself refuses to
//! return a value over the ceiling.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::{bucket_key, decode, EcScheme, SegmentNonce};
use wyrd_core::multipart::abort::abort_session;
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{
    stage_part, InDoubt, RenewOutcome, StageClock, StageError, StageOutcome, StageRequest,
    StageRuntime, Stop,
};
use wyrd_core::multipart::{
    decode_slot_record, mpu_key, sidx_key, slot_key, AbortOutcome, AttemptId, Budget,
    CreateOutcome, PartNumber, Refusal, SlotIndex, UploadId,
};
use wyrd_core::placement::Topology;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, FragmentId, Health, MetadataStore,
    PlacementChunkStore, Result, ScanPage, ValueCeilingExceeded, WriteBatch, MAX_VALUE_BYTES,
};

// ─────────────────────────────── the store ───────────────────────────────

/// What a scripted commit does instead of landing its batch, and what it answers.
type Script = Box<dyn FnOnce(&Store, WriteBatch) -> Result<CommitOutcome> + Send>;

/// In-memory redb whose commits can be scripted.
struct Store {
    redb: RedbMetadataStore,
    /// The coming commits that put this key are scripted, in this order.
    scripts: Mutex<(Vec<u8>, VecDeque<Script>)>,
    /// The batch held back, and the slot bytes the store had when it was sent.
    held: Mutex<Option<(WriteBatch, Bytes)>>,
}

impl Store {
    fn land(&self, batch: WriteBatch) {
        let outcome = block_on(self.redb.commit(batch)).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
    }

    fn read(&self, key: &[u8]) -> Option<Bytes> {
        block_on(self.redb.get(key)).unwrap()
    }

    fn at_commits_of(&self, key: Vec<u8>, scripts: impl IntoIterator<Item = Script>) {
        *self.scripts.lock().unwrap() = (key, scripts.into_iter().collect());
    }

    /// Hold `batch` back.
    fn hold(&self, batch: WriteBatch) {
        let slot = self.read(&slot()).expect("the attempt has its slot");
        let earlier = self.held.lock().unwrap().replace((batch, slot));
        assert!(earlier.is_none(), "one batch is held");
    }

    /// Put back the slot bytes the held batch was sent over, and let it through.
    fn repair_and_release(&self) -> CommitOutcome {
        let (batch, bytes) = self.held.lock().unwrap().take().expect("a batch is held");
        self.land(WriteBatch::new().put(slot(), bytes));
        block_on(self.redb.commit(batch)).unwrap()
    }
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.redb.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.redb.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.redb.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.redb.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let script = {
            let mut scripts = self.scripts.lock().unwrap();
            let (at, queue) = &mut *scripts;
            if batch.puts.iter().any(|(key, _)| key == at) {
                queue.pop_front()
            } else {
                None
            }
        };
        match script {
            Some(script) => script(self, batch),
            None => self.redb.commit(batch).await,
        }
    }
}

/// The report of the batch held back.
const HELD: &str = "held back";

/// A commit's unknown outcome.
fn unknown(detail: &str, may_still_commit: bool) -> Result<CommitOutcome> {
    Err(Box::new(CommitUnknownResult {
        backend: "scripted",
        code: None,
        detail: detail.to_owned(),
        may_still_commit,
    }))
}

// ─────────────────────────────── one upload ───────────────────────────────

const BUCKET: &str = "photos";
const T0: u64 = 1_000_000;
const CHUNK: ChunkId = 1;

fn upload_id() -> UploadId {
    UploadId::new(format!("{:032x}", 1)).unwrap()
}

fn part_number() -> PartNumber {
    PartNumber::new(1).unwrap()
}

fn attempt_id() -> AttemptId {
    AttemptId::new(format!("{:032x}", 3)).unwrap()
}

/// The upload's session.
fn session() -> Vec<u8> {
    mpu_key(&upload_id())
}

/// The slot its attempt takes.
fn slot() -> Vec<u8> {
    slot_key(&upload_id(), SlotIndex::new(0).unwrap())
}

/// The owned entry of the attempt's one chunk.
fn entry() -> Vec<u8> {
    sidx_key(&upload_id(), part_number(), CHUNK)
}

/// The caller's runtime: its clock stands still, and its timer never fires.
struct Runtime;

impl CreateRuntime for Runtime {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        let nonce = SegmentNonce::new(format!("{:032x}", 2)).unwrap();
        (upload_id(), nonce)
    }

    fn jitter(&mut self) -> u64 {
        0
    }

    fn wait(&mut self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

impl StageClock for Runtime {
    fn now_millis(&self) -> u64 {
        T0
    }
}

impl StageRuntime for Runtime {
    fn next_chunk_id(&mut self) -> ChunkId {
        CHUNK
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// D servers that accept every fragment.
struct Fleet;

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
    async fn put_fragment_at(&self, _: u64, _: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
        Ok(())
    }
}

/// A store with an `Open` upload in it.
fn uploading() -> Store {
    let store = Store {
        redb: RedbMetadataStore::in_memory().unwrap(),
        scripts: Mutex::default(),
        held: Mutex::default(),
    };
    let bucket = br#"{"name":"photos","created_at_millis":1}"#;
    store.land(WriteBatch::new().put(bucket_key(BUCKET), Bytes::from_static(bucket)));
    let profile: Budget = decode(
        br#"{"w_ref":16,"max_part_chunks":1,"max_parts_per_session":1,"max_inflight_parts":1,"max_staged_chunks":1}"#,
    )
    .unwrap();
    let request = CreateRequest {
        bucket: BUCKET,
        parent: 0,
        object: "photos/object",
        content_type: None,
        created_at_millis: T0,
        clock_source: "wall",
    };
    let created = block_on(create_session(&store, &profile, &request, &mut Runtime)).unwrap();
    assert!(matches!(created, CreateOutcome::Created { upload_id: id } if id == upload_id()));
    store
}

/// How staging ended without a staged part, or without its lease.
type Ended = std::result::Result<Refusal, Box<StageError>>;

/// Sends one of staging's batches, its commits as the scripts have them, and returns how staging
/// then ended.
type Sender = fn(&Store, Vec<Script>) -> Ended;

/// Stage part 1, a body of one chunk.
fn stage(store: &Store) -> std::result::Result<StageOutcome, Box<StageError>> {
    let (upload_id, attempt_id) = (upload_id(), attempt_id());
    let mut topology = Topology::default();
    topology.register(0, "d0".to_owned());
    let request = StageRequest {
        upload_id: &upload_id,
        part_number: part_number(),
        attempt_id: &attempt_id,
        max_inflight_parts: 1,
        lease_ttl_millis: 10_000,
        chunk_size: 64,
        scheme: EcScheme::None,
        topology: &topology,
        write_window_millis: 3_000,
        max_part_chunks: 1,
        body_idle_millis: 1_000_000,
    };
    let body = futures_util::stream::iter([Ok(Bytes::from_static(b"part one"))]);
    block_on(stage_part(store, &Fleet, &mut Runtime, &request, body)).map_err(Box::new)
}

/// The intent of the attempt's chunk.
fn intent(store: &Store, scripts: Vec<Script>) -> Ended {
    store.at_commits_of(entry(), scripts);
    match stage(store)? {
        StageOutcome::Refused(refusal) => Ok(refusal),
        staged @ StageOutcome::Staged(_) => panic!("expected no staged part, got {staged:?}"),
    }
}

/// A renewal of the staged attempt.
fn renewal(store: &Store, scripts: Vec<Script>) -> Ended {
    let StageOutcome::Staged(mut attempt) = stage(store)? else {
        panic!("the part is staged");
    };
    store.at_commits_of(slot(), scripts);
    match block_on(attempt.renew(store, &Runtime, 1_000)).map_err(Box::new)? {
        RenewOutcome::Refused(refusal) => Ok(refusal),
        covered @ RenewOutcome::Covered { .. } => panic!("expected no lease, got {covered:?}"),
    }
}

// ─────────────────────────────── the damage ───────────────────────────────

/// How the slot stops holding the attempt's bytes.
#[derive(Debug, Clone, Copy)]
enum Damage {
    /// A value that does not decode.
    Undecodable,
    /// A value the store refuses to return.
    TooLarge,
    /// A well-formed slot record, of another attempt.
    OtherRecord,
    /// No value.
    Absent,
}

const DAMAGES: [Damage; 4] = [
    Damage::Undecodable,
    Damage::TooLarge,
    Damage::OtherRecord,
    Damage::Absent,
];

impl Damage {
    /// Do it to the slot, and check that it is what it says.
    fn land(self, store: &Store) {
        let before = store.read(&slot()).expect("the attempt has its slot");
        let put = |value: Bytes| store.land(WriteBatch::new().put(slot(), value));
        match self {
            Self::Undecodable => {
                let torn = before.slice(..before.len() / 2);
                assert!(decode_slot_record(&torn).is_err());
                put(torn);
            }
            Self::TooLarge => {
                put(Bytes::from(vec![b'x'; MAX_VALUE_BYTES + 1]));
                let refused = block_on(store.redb.get(&slot())).unwrap_err();
                assert!(refused.is::<ValueCeilingExceeded>(), "{refused:?}");
            }
            Self::OtherRecord => {
                let other = AttemptId::new(format!("{:032x}", 4)).unwrap();
                let text = String::from_utf8(before.to_vec()).unwrap();
                let text = text.replace(attempt_id().as_str(), other.as_str());
                let record = decode_slot_record(text.as_bytes()).unwrap();
                assert_eq!(record.attempt_id(), &other);
                put(Bytes::from(text));
            }
            Self::Absent => store.land(WriteBatch::new().delete(slot())),
        }
    }
}

// ─────────────────────────────── the cases ───────────────────────────────

/// `ended` is the held batch's doubt over a lost slot, under the session `open`. Then the slot is
/// repaired, and the held batch lands: the doubt was real.
fn assert_doubt_was_real(store: &Store, open: Option<Bytes>, ended: Ended) {
    let doubt = match ended.map_err(|err| *err) {
        Err(StageError::InDoubt(doubt)) => doubt,
        other => panic!("expected a batch in doubt, got {other:?}"),
    };
    let InDoubt {
        upload_id: named,
        may_still_commit,
        outcome,
        cause,
    } = *doubt;
    assert_eq!(named, upload_id());
    assert!(may_still_commit);
    assert_eq!(outcome.detail, HELD, "the report that keeps the doubt");
    assert!(
        matches!(&cause, Stop::SlotLost { key } if key.as_bytes() == slot()),
        "{cause:?}"
    );
    assert!(store.scripts.lock().unwrap().1.is_empty(), "all were sent");
    assert_eq!(store.read(&session()), open, "the session is unchanged");
    assert_eq!(store.repair_and_release(), CommitOutcome::Committed);
}

/// The batch is held back, and the slot is damaged before the next read.
fn doubt_is_kept(send: Sender, damage: Damage) {
    let store = uploading();
    let open = store.read(&session());
    let held: Script = Box::new(move |store, batch| {
        store.hold(batch);
        damage.land(store);
        unknown(HELD, true)
    });
    let ended = send(&store, vec![held]);
    assert_doubt_was_real(&store, open, ended);
}

/// The batch is held back, with the slot intact. The next round's batch is out of flight, and the
/// slot is damaged only then. The first round's doubt is the one kept.
fn an_earlier_rounds_doubt_is_kept(send: Sender) {
    for damage in DAMAGES {
        let store = uploading();
        let open = store.read(&session());
        let held: Script = Box::new(|store, batch| {
            store.hold(batch);
            unknown(HELD, true)
        });
        let dropped: Script = Box::new(move |store, _| {
            damage.land(store);
            unknown("out of flight", false)
        });
        let ended = send(&store, vec![held, dropped]);
        assert_doubt_was_real(&store, open, ended);
    }
}

/// The batch is held back, an Abort fences the session, and the slot is damaged. The fence rules
/// the batch out for good, so the answer is the refusal, and the same repair lets nothing land.
fn a_session_that_left_open_is_refused(send: Sender) {
    for damage in DAMAGES {
        let store = uploading();
        let held: Script = Box::new(move |store, batch| {
            store.hold(batch);
            let fenced = block_on(abort_session(store, &upload_id())).unwrap();
            assert!(matches!(fenced, AbortOutcome::Fenced), "{fenced:?}");
            damage.land(store);
            unknown(HELD, true)
        });
        let ended = send(&store, vec![held]);
        assert!(
            matches!(ended, Ok(Refusal::NoSuchUpload)),
            "{damage:?}: {ended:?}"
        );
        assert_eq!(store.repair_and_release(), CommitOutcome::Conflict);
    }
}

/// Every case for each batch staging sends over its slot.
macro_rules! for_each_batch {
    ($($send:ident)*) => {$(
        mod $send {
            use super::Damage;

            #[test]
            fn in_doubt_over_a_slot_that_does_not_decode() {
                super::doubt_is_kept(super::$send, Damage::Undecodable);
            }

            #[test]
            fn in_doubt_over_a_slot_too_large_to_read() {
                super::doubt_is_kept(super::$send, Damage::TooLarge);
            }

            #[test]
            fn in_doubt_over_another_attempts_record_in_the_slot() {
                super::doubt_is_kept(super::$send, Damage::OtherRecord);
            }

            #[test]
            fn in_doubt_over_an_absent_slot() {
                super::doubt_is_kept(super::$send, Damage::Absent);
            }

            #[test]
            fn in_doubt_when_an_earlier_round_was_held_back() {
                super::an_earlier_rounds_doubt_is_kept(super::$send);
            }

            #[test]
            fn refused_once_the_session_left_open() {
                super::a_session_that_left_open_is_refused(super::$send);
            }
        }
    )*};
}

for_each_batch! {
    intent
    renewal
}
