//! A value a store refuses as too large, and a value that does not decode, have one outcome in the
//! multipart readers that do more than stop on damage (#1312): the part commit's first session read
//! after a lost commit, staging's reads after a batch that did not land, a create's read of the
//! admission ledger, and the reads that ask what became of the bucket once a create's or a
//! Complete's commit lost.
//!
//! Each case plants 100,001 bytes that are no record of any namespace, and runs twice: on in-memory
//! redb behind a wrapper that refuses values over the ceiling, and on plain in-memory redb, which
//! refuses them itself (#1282). It states one outcome for both. What lands between two reads of a
//! call is scripted ([`Store`]), and each case checks that its script ran and that its reads met the
//! value.
//!
//! The bucket delete, and the gateway's own second reads of a bucket, are private to `wyrd-server`;
//! their cases sit beside them (`container_delete.rs`, `lib.rs`).

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pollster::block_on;
use wyrd_core::metadata::{
    bucket_creation_key, bucket_fence_key, bucket_key, decode, dirent_key, inode_key, EcScheme,
    SegmentNonce,
};
use wyrd_core::multipart::commit::{self, upload_part, CommitError, UploadPartError};
use wyrd_core::multipart::complete::{
    self, complete_upload, CompleteError, CompleteRequest, FenceState, NamedParts, PublishRequest,
};
use wyrd_core::multipart::create::{
    create_session, CreateError, CreateRequest, CreateRuntime, Unsettled,
};
use wyrd_core::multipart::stage::{
    stage_part, RenewOutcome, StageClock, StageError, StageOutcome, StageRequest, StageRuntime,
    Stop,
};
use wyrd_core::multipart::{
    decode_session_record, mpu_key, part_key, sidx_key, slot_key, AttemptId, Budget,
    CompleteOutcome, CreateOutcome, Digest, PartNumber, RecordError, Refusal, SessionState,
    SlotIndex, UploadId, UploadPartOutcome, MPUCTL_KEY,
};
use wyrd_core::placement::Topology;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    BoxError, ChunkId, ChunkStore, CommitOutcome, CommitUnknownResult, FragmentId, Health,
    MetadataStore, OversizedValue, PlacementChunkStore, Result, ScanPage, ValueCeilingExceeded,
    WriteBatch,
};

/// The ceiling, spelled out so that a change to the shipped constant fails here.
const CEILING: usize = 100_000;
const _: () = assert!(CEILING == wyrd_traits::MAX_VALUE_BYTES);

/// One byte past the ceiling, and no record of any namespace.
fn oversized() -> Bytes {
    Bytes::from(vec![b'x'; CEILING + 1])
}

// ─────────────────────────────── the store ───────────────────────────────

/// What a scripted commit does instead of landing its batch, and what it answers.
type Script = Box<dyn FnOnce(&Store, WriteBatch) -> Result<CommitOutcome> + Send>;

/// What happens at one `get`.
enum AtGet {
    /// It answers, and then this lands.
    Lands(WriteBatch),
    /// It fails.
    Fails(BoxError),
}

/// In-memory redb. With `refuses`, it returns no value past the ceiling: a read that meets one is
/// refused with the typed error, carrying the rows it would have returned beside it.
struct Store {
    redb: RedbMetadataStore,
    refuses: bool,
    /// The first commit that puts this key is scripted.
    script: Mutex<Option<(Vec<u8>, Script)>>,
    /// What happens at the coming `get`s of these keys, in this order.
    at_gets: Mutex<VecDeque<(Vec<u8>, AtGet)>>,
    /// How many oversized values reads have met, refused or not.
    met: AtomicUsize,
}

impl Store {
    /// A store holding exactly `rows`.
    fn holding(refuses: bool, rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> Self {
        let store = Self {
            redb: RedbMetadataStore::in_memory().unwrap(),
            refuses,
            script: Mutex::default(),
            at_gets: Mutex::default(),
            met: AtomicUsize::new(0),
        };
        store.land(puts(rows));
        store
    }

    fn land(&self, batch: WriteBatch) {
        let outcome = block_on(self.redb.commit(batch)).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
    }

    fn at_commit_of(&self, key: Vec<u8>, script: Script) {
        *self.script.lock().unwrap() = Some((key, script));
    }

    fn at_get(&self, key: Vec<u8>, step: AtGet) {
        self.at_gets.lock().unwrap().push_back((key, step));
    }

    /// Everything scripted happened, so the call went through the window its case is about.
    fn assert_spent(&self) {
        assert!(self.script.lock().unwrap().is_none(), "the commit was sent");
        assert!(self.at_gets.lock().unwrap().is_empty(), "the reads came");
    }

    /// [`Self::assert_spent`], and the call read an oversized value.
    fn assert_met_the_value(&self) {
        self.assert_spent();
        assert!(self.met.load(Ordering::SeqCst) > 0, "a read met the value");
    }

    /// What redb answered, or the refusal of the read that met an oversized value. Where redb refuses
    /// one itself, that refusal is the answer on either store.
    fn answer(&self, found: Result<ScanPage>) -> Result<ScanPage> {
        let (rows, next) = found.inspect_err(|fault| {
            let refused = usize::from(fault.is::<ValueCeilingExceeded>());
            self.met.fetch_add(refused, Ordering::SeqCst);
        })?;
        let past = |value: &Bytes| value.len() > CEILING;
        let met = rows.iter().filter(|(_, value)| past(value)).count();
        self.met.fetch_add(met, Ordering::SeqCst);
        if !self.refuses || met == 0 {
            return Ok((rows, next));
        }
        let (large, admissible): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|(_, value)| past(value));
        Err(refusal(
            large.into_iter().map(|(key, _)| key),
            admissible,
            next,
        ))
    }
}

/// The refusal of the oversized value under each of `keys`.
fn refusal(
    keys: impl IntoIterator<Item = Vec<u8>>,
    admissible: Vec<(Vec<u8>, Bytes)>,
    next: Option<Vec<u8>>,
) -> BoxError {
    let bytes = CEILING + 1;
    let oversized = keys.into_iter().map(|key| OversizedValue { key, bytes });
    Box::new(ValueCeilingExceeded {
        ceiling: CEILING,
        oversized: oversized.collect(),
        admissible,
        next,
    })
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let step = {
            let mut steps = self.at_gets.lock().unwrap();
            match steps.front() {
                Some((at, _)) if at == key => steps.pop_front(),
                _ => None,
            }
        };
        let change = match step {
            Some((_, AtGet::Fails(fault))) => return Err(fault),
            Some((_, AtGet::Lands(change))) => Some(change),
            None => None,
        };
        let found = self.redb.get(key).await;
        let row = found.map(|value| value.map(|value| (key.to_vec(), value)));
        let answer = self.answer(row.map(|row| (row.into_iter().collect(), None)));
        if let Some(change) = change {
            self.land(change);
        }
        Ok(answer?.0.pop().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let found = self.redb.scan(prefix).await;
        let answer = self.answer(found.map(|rows| (rows, None)));
        answer.map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.answer(self.redb.scan_page(prefix, after, limit).await)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let script = self
            .script
            .lock()
            .unwrap()
            .take_if(|(at, _)| batch.puts.iter().any(|(key, _)| key == at));
        match script {
            Some((_, script)) => script(self, batch),
            None => self.redb.commit(batch).await,
        }
    }
}

/// A batch putting `rows`.
fn puts(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> WriteBatch {
    rows.into_iter()
        .fold(WriteBatch::new(), |batch, (key, value)| {
            batch.put(key, value)
        })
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

// ─────────────────────────────── one upload ───────────────────────────────

const BUCKET: &str = "photos";
/// The name the upload publishes, under the root inode.
const OBJECT: &str = "photos/object";
const T0: u64 = 1_000_000;
/// The chunk staged first.
const CHUNK: ChunkId = 1;

fn upload_id() -> UploadId {
    UploadId::new(format!("{:032x}", 1)).unwrap()
}

fn part_number() -> PartNumber {
    PartNumber::new(1).unwrap()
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

/// The part it commits.
fn part() -> Vec<u8> {
    part_key(&upload_id(), part_number())
}

/// The caller's runtime: it mints [`upload_id`] and [`CHUNK`], its clock stands still, and its
/// timer never fires.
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

/// The record of [`BUCKET`].
fn bucket() -> (Vec<u8>, Bytes) {
    let record = br#"{"name":"photos","created_at_millis":1}"#;
    (bucket_key(BUCKET), Bytes::from_static(record))
}

/// Create the upload.
fn create(store: &Store) -> std::result::Result<CreateOutcome, CreateError> {
    let profile: Budget = decode(
        br#"{"w_ref":16,"max_part_chunks":1,"max_parts_per_session":1,"max_inflight_parts":1,"max_staged_chunks":1}"#,
    )
    .unwrap();
    let request = CreateRequest {
        bucket: BUCKET,
        parent: 0,
        object: OBJECT,
        content_type: None,
        created_at_millis: T0,
        clock_source: "wall",
    };
    block_on(create_session(store, &profile, &request, &mut Runtime))
}

/// A store with the upload in it.
fn uploading(refuses: bool) -> Store {
    let store = Store::holding(refuses, [bucket()]);
    let created = create(&store).unwrap();
    assert!(matches!(created, CreateOutcome::Created { upload_id: id } if id == upload_id()));
    store
}

type Body = futures_util::stream::Iter<std::array::IntoIter<Result<Bytes>, 1>>;

/// `run`, with the request for the upload's part 1 and a body of one chunk.
fn with_part<T>(run: impl FnOnce(&StageRequest<'_>, Body) -> T) -> T {
    let upload_id = upload_id();
    let attempt_id = AttemptId::new(format!("{:032x}", 3)).unwrap();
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
    let body = [Ok(Bytes::from_static(b"part one"))];
    run(&request, futures_util::stream::iter(body))
}

/// Stage part 1 and commit it.
fn upload(store: &Store) -> std::result::Result<UploadPartOutcome, Box<UploadPartError>> {
    with_part(|request, body| {
        block_on(upload_part(store, &Fleet, &mut Runtime, request, body)).map_err(Box::new)
    })
}

fn stage(store: &Store) -> std::result::Result<StageOutcome, Box<StageError>> {
    with_part(|request, body| {
        block_on(stage_part(store, &Fleet, &mut Runtime, request, body)).map_err(Box::new)
    })
}

/// Publish the upload as one object of its part 1.
fn complete(
    store: &Store,
    digest: Digest,
) -> std::result::Result<CompleteOutcome, Box<CompleteError>> {
    let request = CompleteRequest {
        bucket: BUCKET,
        parent: 0,
        object: OBJECT,
        parts: &NamedParts::new(vec![(part_number(), digest)]).unwrap(),
        fenced_at_millis: T0,
        clock_source: "wall",
    };
    let publish = PublishRequest { fresh_inode: 7 };
    let id = upload_id();
    block_on(complete_upload(store, &id, &request, &publish, || T0)).map_err(Box::new)
}

/// A store with the upload in it and its part 1 committed, and that part's digest.
fn uploaded(refuses: bool) -> (Store, Digest) {
    let store = uploading(refuses);
    match upload(&store).unwrap() {
        UploadPartOutcome::Committed { digest, .. } => (store, digest),
        refused @ UploadPartOutcome::Refused(_) => panic!("the part commits, got {refused:?}"),
    }
}

/// The session's state and epoch.
fn session_state(store: &Store) -> (SessionState, u64) {
    let record = block_on(store.redb.get(&session())).unwrap().unwrap();
    let record = decode_session_record(&record).unwrap();
    (record.state().clone(), record.epoch())
}

/// The creation identity of [`BUCKET`].
fn identity() -> (Vec<u8>, Bytes) {
    let token = Bytes::from_static(b"this creation");
    (bucket_creation_key(BUCKET), token)
}

/// One damage to a bucket a call has read once: the bucket's creation identity at that first read,
/// if it had one, and the key an oversized value then lands under.
struct Damage {
    identity: Option<(Vec<u8>, Bytes)>,
    under: Vec<u8>,
}

/// The bucket's record; its creation identity, where it had one and where it had none; and its
/// deletion fence, which holds the bucket whatever its value.
fn damages() -> [Damage; 4] {
    [
        (Some(identity()), bucket_key(BUCKET)),
        (Some(identity()), bucket_creation_key(BUCKET)),
        (None, bucket_creation_key(BUCKET)),
        (Some(identity()), bucket_fence_key(BUCKET)),
    ]
    .map(|(identity, under)| Damage { identity, under })
}

/// What a commit answers once `under` was damaged just before it and it lost for that: `Conflict`,
/// or an outcome the store does not know, saying whether the batch may still commit.
fn losing(under: Vec<u8>, unknown_and_may_still_commit: Option<bool>) -> Script {
    Box::new(move |store, batch| {
        store.land(puts([(under, oversized())]));
        let outcome = block_on(store.redb.commit(batch))?;
        assert_eq!(outcome, CommitOutcome::Conflict, "it requires that value");
        unknown_and_may_still_commit.map_or(Ok(outcome), unknown)
    })
}

/// How staging ended without a staged part, or without its lease.
type Ended = std::result::Result<Refusal, Box<StageError>>;

/// Sends one of staging's batches, as the script has it, and returns how staging then ended.
type Staging = fn(&Store, Script) -> Ended;

/// The intent of the attempt's chunk.
fn intent(store: &Store, script: Script) -> Ended {
    store.at_commit_of(entry(), script);
    match stage(store)? {
        StageOutcome::Refused(refusal) => Ok(refusal),
        staged @ StageOutcome::Staged(_) => panic!("expected no staged part, got {staged:?}"),
    }
}

/// A renewal of the staged attempt.
fn renewal(store: &Store, script: Script) -> Ended {
    let StageOutcome::Staged(mut attempt) = stage(store)? else {
        panic!("the part is staged");
    };
    store.at_commit_of(slot(), script);
    match block_on(attempt.renew(store, &Runtime, 1_000)).map_err(Box::new)? {
        RenewOutcome::Refused(refusal) => Ok(refusal),
        covered @ RenewOutcome::Covered { .. } => panic!("expected no lease, got {covered:?}"),
    }
}

/// Staging stopped with nothing in doubt, and why.
fn stopped(ended: Ended) -> Stop {
    match ended.map_err(|err| *err) {
        Err(StageError::Stopped { cause, .. }) => cause,
        other => panic!("expected a stop with nothing in doubt, got {other:?}"),
    }
}

/// Staging stopped with a batch that may still commit, and why.
fn in_doubt(ended: Ended) -> Stop {
    match ended.map_err(|err| *err) {
        Err(StageError::InDoubt(doubt)) if doubt.may_still_commit => doubt.cause,
        other => panic!("expected a batch that may still commit, got {other:?}"),
    }
}

/// Each case as two tests, one per store.
macro_rules! on_both_stores {
    ($($case:ident)*) => {$(
        mod $case {
            #[test]
            fn on_a_store_that_refuses_the_value() {
                super::cases::$case(true);
            }

            #[test]
            fn on_plain_redb() {
                super::cases::$case(false);
            }
        }
    )*};
}

on_both_stores! {
    a_part_commits_past_a_session_oversized_at_the_first_read_of_it
    an_oversized_slot_under_a_deleted_session_is_no_such_upload
    an_oversized_slot_under_an_unchanged_session_is_lost
    an_oversized_entry_whose_intent_landed_is_lost
    an_oversized_entry_under_a_deleted_session_is_no_such_upload
    a_missing_bucket_is_named_before_an_oversized_ledger
    an_oversized_ledger_stops_a_create_that_writes_nothing
    a_create_that_lost_its_bucket_to_damage_is_no_such_bucket
    a_complete_that_lost_its_bucket_to_damage_is_no_such_bucket
}

mod cases {
    use super::*;

    /// A part commit loses, and the session is oversized when it is first read, and repaired right
    /// after. That read decides nothing, so the attempt goes on to find a conflict no read explains
    /// and commits.
    pub fn a_part_commits_past_a_session_oversized_at_the_first_read_of_it(refuses: bool) {
        let store = uploading(refuses);
        let open = block_on(store.redb.get(&session())).unwrap().unwrap();
        let lost: Script = Box::new(|store, _| {
            store.land(puts([(session(), oversized())]));
            store.at_get(session(), AtGet::Lands(puts([(session(), open)])));
            Ok(CommitOutcome::Conflict)
        });
        store.at_commit_of(part(), lost);
        let outcome = upload(&store).unwrap();
        store.assert_met_the_value();
        assert!(
            matches!(outcome, UploadPartOutcome::Committed { .. }),
            "{outcome:?}"
        );
    }

    /// A batch of unknown outcome did not land. The slot it required is oversized, so it never
    /// will, and the session is gone: that is the answer.
    pub fn an_oversized_slot_under_a_deleted_session_is_no_such_upload(refuses: bool) {
        for send in [intent as Staging, renewal] {
            for may_still_commit in [true, false] {
                let store = uploading(refuses);
                let script: Script = Box::new(move |store, _| {
                    store.land(puts([(slot(), oversized())]).delete(session()));
                    unknown(may_still_commit)
                });
                let ended = send(&store, script);
                store.assert_met_the_value();
                assert!(matches!(ended, Ok(Refusal::NoSuchUpload)), "{ended:?}");
            }
        }
    }

    /// The same under the session the batch required: the slot is lost. A batch that may still
    /// commit stays in doubt over that, since a repair of the slot can let it land.
    pub fn an_oversized_slot_under_an_unchanged_session_is_lost(refuses: bool) {
        for send in [intent as Staging, renewal] {
            for may_still_commit in [true, false] {
                let store = uploading(refuses);
                let script: Script = Box::new(move |store, _| {
                    store.land(puts([(slot(), oversized())]));
                    unknown(may_still_commit)
                });
                let ended = send(&store, script);
                let cause = if may_still_commit {
                    in_doubt(ended)
                } else {
                    stopped(ended)
                };
                store.assert_met_the_value();
                assert!(
                    matches!(&cause, Stop::SlotLost { key } if key.as_bytes() == slot()),
                    "{cause:?}"
                );
            }
        }
    }

    /// An intent of unknown outcome lands after the first read of its entry, and the entry is
    /// oversized by the next. The slot shows that the batch landed, so the entry is lost, with
    /// nothing in doubt.
    pub fn an_oversized_entry_whose_intent_landed_is_lost(refuses: bool) {
        let store = uploading(refuses);
        let script: Script = Box::new(|store, mut batch| {
            let put = batch.puts.iter_mut().find(|(key, _)| *key == entry());
            put.unwrap().1 = oversized();
            store.at_get(entry(), AtGet::Lands(batch));
            unknown(true)
        });
        let cause = stopped(intent(&store, script));
        store.assert_met_the_value();
        assert!(
            matches!(&cause, Stop::EntryLost { key } if key.as_bytes() == entry()),
            "{cause:?}"
        );
    }

    /// An intent of unknown outcome did not land, and the session is gone. The entry, oversized
    /// when it is read again, is none the attempt put: the session's answer stands.
    pub fn an_oversized_entry_under_a_deleted_session_is_no_such_upload(refuses: bool) {
        let store = uploading(refuses);
        let script: Script = Box::new(|store, _| {
            let change = puts([(entry(), oversized())]).delete(session());
            store.at_get(entry(), AtGet::Lands(change));
            unknown(true)
        });
        let ended = intent(&store, script);
        store.assert_met_the_value();
        assert!(matches!(ended, Ok(Refusal::NoSuchUpload)), "{ended:?}");
    }

    /// A create reads the ledger before the bucket and judges it after.
    pub fn a_missing_bucket_is_named_before_an_oversized_ledger(refuses: bool) {
        let store = Store::holding(refuses, [(MPUCTL_KEY.to_vec(), oversized())]);
        let outcome = create(&store);
        store.assert_met_the_value();
        assert!(
            matches!(outcome, Ok(CreateOutcome::Refused(Refusal::NoSuchBucket))),
            "{outcome:?}"
        );
        assert_nothing_created(&store);
    }

    /// With its bucket there, a create stops on the ledger as on a torn one.
    pub fn an_oversized_ledger_stops_a_create_that_writes_nothing(refuses: bool) {
        let ledger = (MPUCTL_KEY.to_vec(), oversized());
        let store = Store::holding(refuses, [bucket(), ledger]);
        let stopped = create(&store);
        store.assert_met_the_value();
        let Err(CreateError::Ledger(torn)) = stopped else {
            panic!("expected the ledger to stop the create, got {stopped:?}");
        };
        assert!(
            matches!(
                torn,
                RecordError::MalformedRecordValue {
                    namespace: "mpuctl",
                    ..
                }
            ),
            "{torn:?}"
        );
        assert_nothing_created(&store);
    }

    /// A create's batch loses because the bucket it read is damaged, and the create reads the
    /// bucket again. A damaged bucket is not the one it read, so it is refused as a bucket created
    /// again is, and nothing is written. A batch that may still commit stays in doubt over the same
    /// refusal.
    pub fn a_create_that_lost_its_bucket_to_damage_is_no_such_bucket(refuses: bool) {
        for answer in [None, Some(false), Some(true)] {
            for Damage { identity, under } in damages() {
                let store = Store::holding(refuses, [bucket()]);
                store.land(puts(identity));
                store.at_commit_of(session(), losing(under, answer));
                let refusal = match create(&store) {
                    Ok(CreateOutcome::Refused(refusal)) if answer != Some(true) => refusal,
                    Err(CreateError::InDoubt(doubt)) if answer == Some(true) => {
                        assert!(doubt.may_still_commit);
                        match doubt.cause {
                            Unsettled::Refused(refusal) => refusal,
                            other => panic!("expected the refusal in doubt, got {other:?}"),
                        }
                    }
                    other => panic!("{answer:?}: expected a refusal, got {other:?}"),
                };
                store.assert_met_the_value();
                assert_eq!(refusal, Refusal::NoSuchBucket);
                assert_nothing_admitted(&store);
            }
        }
    }

    /// The same for a Complete whose flip loses: the bucket is not the one its fence validated, so
    /// it is refused and the fence released. While the flip may still land, the fence stands and
    /// the Complete is in doubt.
    pub fn a_complete_that_lost_its_bucket_to_damage_is_no_such_bucket(refuses: bool) {
        for answer in [None, Some(false), Some(true)] {
            for Damage { identity, under } in damages() {
                let (store, digest) = uploaded(refuses);
                store.land(puts(identity));
                store.at_commit_of(dirent_key(0, OBJECT), losing(under, answer));
                let outcome = complete(&store, digest).map_err(|err| *err);
                store.assert_met_the_value();
                let (state, epoch) = session_state(&store);
                if answer == Some(true) {
                    assert!(
                        matches!(&outcome, Err(CompleteError::InDoubt(doubt)) if doubt.may_still_commit),
                        "{outcome:?}"
                    );
                    assert!(
                        matches!(state, SessionState::Completing { .. }),
                        "{state:?}"
                    );
                } else {
                    assert!(
                        matches!(outcome, Ok(CompleteOutcome::Refused(Refusal::NoSuchBucket))),
                        "{answer:?}: {outcome:?}"
                    );
                    assert_eq!((state, epoch), (SessionState::Open {}, 2), "released");
                }
                let object = block_on(store.redb.get(&dirent_key(0, OBJECT)));
                assert_eq!(object.unwrap(), None, "nothing is published");
            }
        }
    }

    /// No session, no marker, and the oversized ledger as it was: a commit that requires those
    /// bytes lands.
    fn assert_nothing_created(store: &Store) {
        for prefix in [&b"mpu:"[..], b"seggrp:"] {
            assert_eq!(block_on(store.redb.scan(prefix)).unwrap(), []);
        }
        store.land(WriteBatch::new().require(MPUCTL_KEY, oversized()));
    }
}

/// Every one of those reads still stops the call on any other failure, the refusal of another row
/// included, as the store's own error. In staging the batch stays in doubt.
#[test]
fn a_read_that_fails_otherwise_is_a_store_fault() {
    let store_down = || BoxError::from("the store is down");
    let another_row = || refusal([inode_key(1)], Vec::new(), None);
    let faults: [fn() -> BoxError; 2] = [store_down, another_row];
    /// What precedes the read that fails with the fault.
    type Before = fn(&Store, WriteBatch, AtGet);
    let staging: [(&str, Staging, Before); 5] = [
        ("a renewal's slot", renewal, |store, _, fails| {
            store.at_get(slot(), fails);
        }),
        (
            "a renewal's slot, once the session moved",
            renewal,
            |store, _, fails| {
                store.at_get(slot(), AtGet::Lands(WriteBatch::new().delete(session())));
                store.at_get(slot(), fails);
            },
        ),
        ("an intent's slot", intent, |store, _, fails| {
            store.at_get(slot(), fails);
        }),
        (
            "an intent's entry, once the slot showed it landed",
            intent,
            |store, batch, fails| {
                store.at_get(entry(), AtGet::Lands(batch));
                store.at_get(entry(), fails);
            },
        ),
        (
            "an intent's entry, once the session moved",
            intent,
            |store, _, fails| {
                store.land(WriteBatch::new().delete(session()));
                store.at_get(entry(), AtGet::Lands(WriteBatch::new()));
                store.at_get(entry(), fails);
            },
        ),
    ];
    for fault in faults {
        let same = |found: &BoxError| assert_eq!(found.to_string(), fault().to_string());

        for (read, send, before) in staging {
            let store = uploading(true);
            let script: Script = Box::new(move |store, batch| {
                before(store, batch, AtGet::Fails(fault()));
                unknown(true)
            });
            let ended = send(&store, script).map_err(|err| *err);
            store.assert_spent();
            let Err(StageError::InDoubt(doubt)) = ended else {
                panic!("{read}: expected the batch to stay in doubt, got {ended:?}");
            };
            match &doubt.cause {
                Stop::Store(found) => same(found),
                other => panic!("{read}: expected the store's error, got {other:?}"),
            }
        }

        let store = uploading(true);
        let lost: Script = Box::new(move |store, _| {
            store.at_get(session(), AtGet::Fails(fault()));
            Ok(CommitOutcome::Conflict)
        });
        store.at_commit_of(part(), lost);
        let outcome = upload(&store).map_err(|err| *err);
        store.assert_spent();
        match &outcome {
            Err(UploadPartError::Commit(CommitError::Stopped {
                cause: commit::Stop::Store(found),
                ..
            })) => same(found),
            other => panic!("expected the store's error, got {other:?}"),
        }

        let store = Store::holding(true, [bucket()]);
        store.at_get(MPUCTL_KEY.to_vec(), AtGet::Fails(fault()));
        let outcome = create(&store);
        store.assert_spent();
        match &outcome {
            Err(CreateError::Store(found)) => same(found),
            other => panic!("expected the store's error, got {other:?}"),
        }
    }
}

/// No session, no marker and no ledger: nothing a create writes is there.
fn assert_nothing_admitted(store: &Store) {
    for prefix in [&b"mpu"[..], b"seggrp:"] {
        assert_eq!(block_on(store.redb.scan(prefix)).unwrap(), []);
    }
}

/// A call that has not read the bucket yet has no bytes of it to require in a commit. So a record
/// or a creation identity the store refuses stops it with the store's error, and it writes nothing.
#[test]
fn a_first_read_of_a_refused_bucket_is_a_store_fault() {
    for under in [bucket_key(BUCKET), bucket_creation_key(BUCKET)] {
        let refused = refusal([under.clone()], Vec::new(), None).to_string();
        let damage = || puts([(under.clone(), oversized())]);

        let store = Store::holding(true, [bucket()]);
        store.land(damage());
        match create(&store) {
            Err(CreateError::Store(found)) => assert_eq!(found.to_string(), refused),
            other => panic!("expected the store's error, got {other:?}"),
        }
        assert_nothing_admitted(&store);

        let (store, digest) = uploaded(true);
        store.land(damage());
        match complete(&store, digest).map_err(|err| *err) {
            Err(CompleteError::Stopped(stopped)) => match stopped.cause {
                complete::Stop::Store(found) => assert_eq!(found.to_string(), refused),
                other => panic!("expected the store's error, got {other:?}"),
            },
            other => panic!("expected the store's error, got {other:?}"),
        }
        assert_eq!(session_state(&store), (SessionState::Open {}, 0));
    }
}

/// Nor has a call that let go of what it read: a create whose identity collided, and a Complete that
/// reads the bucket behind its fence as it did before it. Each takes the bytes its commit requires
/// from that later read, so a value refused there stops it with the store's error too.
#[test]
fn a_read_that_takes_the_pin_of_a_refused_bucket_is_a_store_fault() {
    for under in [bucket_key(BUCKET), bucket_creation_key(BUCKET)] {
        let refused = refusal([under.clone()], Vec::new(), None).to_string();
        let damage = || puts([(under.clone(), oversized())]);

        // The identity is taken at the first read and free at the next, the bucket damaged between
        // the two: a read of the bucket ends at its fence.
        let taken = (session(), Bytes::from_static(b"another session"));
        let store = Store::holding(true, [bucket(), identity(), taken]);
        let between = damage().delete(session());
        store.at_get(bucket_fence_key(BUCKET), AtGet::Lands(between));
        match create(&store) {
            Err(CreateError::Store(found)) => assert_eq!(found.to_string(), refused),
            other => panic!("expected the store's error, got {other:?}"),
        }
        store.assert_met_the_value();
        assert_nothing_admitted(&store);

        let (store, digest) = uploaded(true);
        store.land(puts([identity()]));
        let change = damage();
        let fenced: Script = Box::new(move |store, batch| {
            store.land(batch);
            store.land(change);
            Ok(CommitOutcome::Committed)
        });
        store.at_commit_of(session(), fenced);
        match complete(&store, digest).map_err(|err| *err) {
            Err(CompleteError::Stopped(stopped)) => {
                assert_eq!(stopped.fence, FenceState::Released { epoch: 1 });
                match &stopped.cause {
                    complete::Stop::Store(found) => assert_eq!(found.to_string(), refused),
                    other => panic!("expected the store's error, got {other:?}"),
                }
            }
            other => panic!("expected the store's error, got {other:?}"),
        }
        store.assert_met_the_value();
        assert_eq!(session_state(&store), (SessionState::Open {}, 2));
    }
}

/// A later read of the bucket that fails otherwise says nothing of the bucket. Neither does the
/// refusal of another row, though that row is the bucket's too. Each is the store's own error.
#[test]
fn a_later_read_of_the_bucket_that_fails_otherwise_is_a_store_fault() {
    let store_down: fn(&[u8]) -> BoxError = |_| "the store is down".into();
    let another_row: fn(&[u8]) -> BoxError = |read| {
        let other = [bucket_key(BUCKET), bucket_creation_key(BUCKET)]
            .into_iter()
            .find(|key| key != read);
        refusal(other, Vec::new(), None)
    };
    for fault in [store_down, another_row] {
        for read in [
            bucket_key(BUCKET),
            bucket_creation_key(BUCKET),
            bucket_fence_key(BUCKET),
        ] {
            let same = |found: &BoxError| assert_eq!(found.to_string(), fault(&read).to_string());
            let lost = || -> Script {
                let fails = AtGet::Fails(fault(&read));
                let read = read.clone();
                Box::new(move |store, _| {
                    store.at_get(read, fails);
                    Ok(CommitOutcome::Conflict)
                })
            };

            let store = Store::holding(true, [bucket()]);
            store.at_commit_of(session(), lost());
            match create(&store) {
                Err(CreateError::Store(found)) => same(&found),
                other => panic!("expected the store's error, got {other:?}"),
            }
            store.assert_spent();

            let (store, digest) = uploaded(true);
            store.at_commit_of(dirent_key(0, OBJECT), lost());
            match complete(&store, digest).map_err(|err| *err) {
                Err(CompleteError::Stopped(stopped)) => {
                    assert_eq!(stopped.fence, FenceState::Released { epoch: 1 });
                    match &stopped.cause {
                        complete::Stop::Store(found) => same(found),
                        other => panic!("expected the store's error, got {other:?}"),
                    }
                }
                other => panic!("expected the store's error, got {other:?}"),
            }
            store.assert_spent();
        }
    }
}
