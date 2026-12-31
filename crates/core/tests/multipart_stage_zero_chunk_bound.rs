//! Issue #974: a part request with `max_part_chunks = 0` can never stage a chunk, so both entry
//! points of multipart staging, `stage_part` and `reserve_slot`, refuse it before anything is read
//! or written. Before the fix, each reserved a slot, and `stage_part` answered a staged part of no
//! chunks.
//!
//! The session is a real one, made by Create over in-memory redb, so a request that passes the
//! check goes on to reserve and stage. Every store call, fragment write and body read is counted.

#![forbid(unsafe_code)]

use std::cell::Cell;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, Stream};
use pollster::block_on;
use wyrd_core::metadata::{bucket_key, decode, EcScheme, SegmentNonce};
use wyrd_core::multipart::create::{create_session, CreateRequest, CreateRuntime};
use wyrd_core::multipart::stage::{
    reserve_slot, stage_part, StageClock, StageError, StageOutcome, StageRequest, StageRuntime,
    Stop,
};
use wyrd_core::multipart::{
    AttemptId, Budget, CreateOutcome, PartNumber, ReserveOutcome, UploadId,
};
use wyrd_core::placement::Topology;
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, FragmentId, Health, MetadataStore, PlacementChunkStore,
    Result, ScanPage, WriteBatch,
};

const T0: u64 = 1_000_000;
/// Bytes per chunk, and the length of every body here: one full chunk.
const CHUNK: usize = 64;

/// How often something happened.
#[derive(Default)]
struct Count(AtomicUsize);

impl Count {
    fn add(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// In-memory redb that counts what is asked of it.
struct Store {
    redb: RedbMetadataStore,
    reads: Count,
    commits: Count,
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.reads.add();
        self.redb.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.reads.add();
        self.redb.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.reads.add();
        self.redb.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.reads.add();
        self.redb.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.commits.add();
        self.redb.commit(batch).await
    }
}

/// One D server that accepts every fragment, and counts them.
#[derive(Default)]
struct Fleet {
    writes: Count,
}

#[async_trait]
impl ChunkStore for Fleet {
    async fn put_fragment(&self, _: FragmentId, _: Bytes, _: Option<u64>) -> Result<()> {
        self.writes.add();
        Ok(())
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

/// Every write reaches [`Fleet::put_fragment`], by the trait's default.
#[async_trait]
impl PlacementChunkStore for Fleet {}

/// The caller's runtime: a clock that stands still, and a timer that never fires.
struct Runtime;

impl CreateRuntime for Runtime {
    fn mint(&mut self) -> (UploadId, SegmentNonce) {
        (
            UploadId::new(format!("{:032x}", 1)).unwrap(),
            SegmentNonce::new(format!("{:032x}", 2)).unwrap(),
        )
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
        1
    }

    fn wait(&self, _millis: u64) -> impl Future<Output = ()> + Send {
        std::future::pending()
    }
}

/// A store holding one `Open` upload, with nothing counted yet.
fn uploading() -> (Store, UploadId) {
    let redb = RedbMetadataStore::in_memory().unwrap();
    let bucket = br#"{"name":"photos","created_at_millis":1}"#;
    let marker = WriteBatch::new().put(bucket_key("photos"), bucket.as_slice());
    assert_eq!(
        block_on(redb.commit(marker)).unwrap(),
        CommitOutcome::Committed
    );
    let profile: Budget = decode(
        br#"{"w_ref":16,"max_part_chunks":1,"max_parts_per_session":1,"max_inflight_parts":1,"max_staged_chunks":1}"#,
    )
    .unwrap();
    let request = CreateRequest {
        bucket: "photos",
        parent: 0,
        object: "photos/object",
        content_type: None,
        created_at_millis: T0,
        clock_source: "wall",
    };
    let created = block_on(create_session(&redb, &profile, &request, &mut Runtime)).unwrap();
    let CreateOutcome::Created { upload_id } = created else {
        panic!("expected Created, got {created:?}");
    };
    let store = Store {
        redb,
        reads: Count::default(),
        commits: Count::default(),
    };
    (store, upload_id)
}

/// `run`, with a request valid in every field but, perhaps, its `max_part_chunks`.
fn with_request<T>(
    upload_id: &UploadId,
    max_part_chunks: u32,
    run: impl FnOnce(&StageRequest<'_>) -> T,
) -> T {
    let attempt_id = AttemptId::new(format!("{:032x}", 3)).unwrap();
    let mut topology = Topology::default();
    topology.register(0, "d0".to_owned());
    run(&StageRequest {
        upload_id,
        part_number: PartNumber::new(1).unwrap(),
        attempt_id: &attempt_id,
        max_inflight_parts: 1,
        lease_ttl_millis: 10_000,
        chunk_size: CHUNK,
        scheme: EcScheme::None,
        topology: &topology,
        write_window_millis: 3_000,
        max_part_chunks,
        body_idle_millis: 1_000_000,
    })
}

/// A body of one full chunk, which adds to `read` each time it is asked for a piece.
fn body(read: &Cell<usize>) -> impl Stream<Item = Result<Bytes>> + Unpin + '_ {
    let mut pieces = vec![Ok(Bytes::from(vec![7u8; CHUNK]))].into_iter();
    stream::iter(std::iter::from_fn(move || {
        read.set(read.get() + 1);
        pieces.next()
    }))
}

/// `stage_part` of a one-chunk [`body`], with the request's `max_part_chunks` at `bound`.
fn stage(
    (store, upload_id): &(Store, UploadId),
    fleet: &Fleet,
    read: &Cell<usize>,
    bound: u32,
) -> std::result::Result<StageOutcome, Box<StageError>> {
    with_request(upload_id, bound, |request| {
        let mut runtime = Runtime;
        let staging = stage_part(store, fleet, &mut runtime, request, body(read));
        block_on(staging).map_err(Box::new)
    })
}

/// `reserve_slot`, with the request's `max_part_chunks` at `bound`.
fn reserve(
    (store, upload_id): &(Store, UploadId),
    bound: u32,
) -> std::result::Result<ReserveOutcome, Box<StageError>> {
    with_request(upload_id, bound, |request| {
        block_on(reserve_slot(store, request, T0)).map_err(Box::new)
    })
}

/// Everything the store holds.
fn rows(store: &Store) -> Vec<(Vec<u8>, Bytes)> {
    let mut rows = block_on(store.redb.scan(b"")).unwrap();
    rows.sort();
    rows
}

/// The call was refused as an invalid request, and the reason names the field.
fn assert_names_the_field<T: std::fmt::Debug>(outcome: std::result::Result<T, Box<StageError>>) {
    match outcome.map_err(|err| *err) {
        Err(StageError::Stopped {
            cause: Stop::InvalidRequest { reason },
            ..
        }) => assert!(reason.contains("max_part_chunks is 0"), "{reason}"),
        other => panic!("expected InvalidRequest, got {other:?}"),
    }
}

/// Nothing was asked of the store, and it holds what it held `before`.
fn assert_store_untouched(store: &Store, before: &[(Vec<u8>, Bytes)]) {
    assert_eq!(store.reads.get(), 0, "no store read");
    assert_eq!(store.commits.get(), 0, "no commit");
    assert_eq!(rows(store), before, "the store holds what it held");
}

#[test]
fn stage_part_refuses_a_zero_chunk_bound_before_any_effect() {
    let upload = uploading();
    let before = rows(&upload.0);
    let (fleet, read) = (Fleet::default(), Cell::new(0));
    assert_names_the_field(stage(&upload, &fleet, &read, 0));
    assert_store_untouched(&upload.0, &before);
    assert_eq!(fleet.writes.get(), 0, "no fragment write");
    assert_eq!(read.get(), 0, "no body read");
}

#[test]
fn reserve_slot_refuses_a_zero_chunk_bound_before_any_effect() {
    let upload = uploading();
    let before = rows(&upload.0);
    assert_names_the_field(reserve(&upload, 0));
    assert_store_untouched(&upload.0, &before);
}

/// The smallest bound that can be honoured. It also shows that the counters above count: the same
/// request, but for the bound, reads the store and the body, commits, and writes its fragment.
#[test]
fn a_chunk_bound_of_one_still_stages_and_reserves() {
    let upload = uploading();
    let (fleet, read) = (Fleet::default(), Cell::new(0));
    match stage(&upload, &fleet, &read, 1) {
        Ok(StageOutcome::Staged(attempt)) => {
            assert_eq!(attempt.chunks().len(), 1);
            assert_eq!(attempt.len(), CHUNK as u64);
            assert!(!attempt.chunk_bound_exceeded(), "one chunk is within it");
        }
        other => panic!("expected Staged, got {other:?}"),
    }
    assert!(upload.0.reads.get() > 0, "the store was read");
    assert_eq!(upload.0.commits.get(), 2, "the reserve and one intent");
    assert_eq!(fleet.writes.get(), 1, "one fragment, unencoded");
    assert_eq!(read.get(), 2, "the piece, then the end of the body");

    let upload = uploading();
    let reserved = reserve(&upload, 1);
    assert!(
        matches!(reserved, Ok(ReserveOutcome::Reserved { .. })),
        "{reserved:?}"
    );
    assert_eq!(upload.0.commits.get(), 1, "the reserve");
}
