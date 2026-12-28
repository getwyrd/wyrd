//! Issue #1276: a streaming PUT must count a lease renewal only if it **landed** while every lease
//! it extends was still live, as the buffered PUTs have since #560.
//!
//! `write::stream_write_data` renews the leases of the chunks it has written as each next chunk
//! arrives. The renewal is judged at the chunk's arrival, but its reads and its batch take time, so
//! the batch can land after the earliest lease lapsed, and extend a lease that was already dead
//! (#490). The streaming path used to check the landing against the arrival instant it had already
//! judged the leases at, so it never noticed.
//!
//! The metadata store here is slow: the commit of the write's first renewal advances the one logical
//! clock the write reads. The first chunk arrives at 0, so its lease lapses at `TTL`, and the
//! second at `TTL / 2`, when the renewal comes due.
//!
//! The upload writes a whole chunk as soon as it fills, and a partial last chunk only once the body
//! has ended. Those are two places in the code, and a renewal can come due at either, so every
//! assertion runs over a body for each ([`WHOLE_CHUNKS`], [`PARTIAL_LAST_CHUNK`]).
//!
//! BINDING assertions:
//!  * **a renewal that lands at the deadline stops the upload** — the call returns
//!    `WriteError::LeaseLapsed`, no later chunk is leased or written, and nothing is published;
//!  * **one that lands a millisecond earlier counts** — the upload completes, commits, and reads
//!    back byte-identical.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use pollster::block_on;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_core::metadata::{self, EcScheme};
use wyrd_core::read;
use wyrd_core::write::{self, WriteError, WritePlan};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch,
};

const ROOT: u64 = 0;
/// The pending-lease lifetime the streaming write stamps.
const TTL: u64 = 30_000;
const CHUNK: usize = 4;
const KEY: &str = "late";

/// An object to upload, and when its chunks arrive.
struct Body {
    bytes: &'static [u8],
    /// How long after the write asks for it each chunk of `bytes` arrives.
    arrives_after: &'static [u64],
}

/// Three whole chunks: one leased before the renewal, one whose arrival triggers it, one after.
/// The third arrives soon enough that every lease a late renewal extended is still live when it
/// does, so nothing but the check on that renewal stops the upload.
const WHOLE_CHUNKS: Body = Body {
    bytes: b"AAAABBBBCCCC",
    arrives_after: &[0, TTL / 2, TTL / 4],
};
/// One whole chunk and a partial one. The partial chunk triggers the renewal, after the body has
/// ended.
const PARTIAL_LAST_CHUNK: Body = Body {
    bytes: b"AAAABB",
    arrives_after: &[0, TTL / 2],
};

/// The id of an object's first chunk; the others follow it.
const FIRST_CHUNK: ChunkId = 101;

/// A redb store over which the write's first lease renewal takes `delay` of the shared logical
/// clock to land: its batch is applied only once the clock has advanced.
struct LateRenewal {
    inner: RedbMetadataStore,
    clock: Arc<AtomicU64>,
    delay: u64,
    delayed: AtomicBool,
}

/// Whether `batch` is a lease renewal: it puts only `pending:` entries, each required as read
/// (`metadata::renew_pending`). A lease is a blind put and the create puts the inode.
fn is_renewal(batch: &WriteBatch) -> bool {
    !batch.puts.is_empty()
        && batch.deletes.is_empty()
        && batch.puts.iter().all(|(key, _)| {
            key.starts_with(b"pending:")
                && batch
                    .preconditions
                    .iter()
                    .any(|pre| &pre.key == key && pre.expected.is_some())
        })
}

#[async_trait]
impl MetadataStore for LateRenewal {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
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
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        if is_renewal(&batch) && !self.delayed.swap(true, Ordering::SeqCst) {
            self.clock.fetch_add(self.delay, Ordering::SeqCst);
        }
        self.inner.commit(batch).await
    }
}

/// What one streaming PUT whose first renewal took `delay` to land left behind.
struct Upload {
    result: Result<WritePlan>,
    /// The commit's answer, if the upload produced a plan to commit.
    committed: Option<CommitOutcome>,
    meta: LateRenewal,
    chunks: FsChunkStore,
    clock: Arc<AtomicU64>,
    _dir: tempfile::TempDir,
}

/// Stream `body` one chunk per buffer over a store whose first renewal takes `delay` to land. If
/// the upload yields a plan, commit it at the clock's own reading, as the gateway does, so that
/// "publishes nothing" can fail.
async fn upload(body: &Body, delay: u64) -> Upload {
    assert_eq!(
        body.bytes.chunks(CHUNK).count(),
        body.arrives_after.len(),
        "an arrival for each chunk"
    );
    let dir = tempfile::tempdir().unwrap();
    let chunks = FsChunkStore::open(dir.path().join("frags")).unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let meta = LateRenewal {
        inner: RedbMetadataStore::in_memory().unwrap(),
        clock: Arc::clone(&clock),
        delay,
        delayed: AtomicBool::new(false),
    };

    let arrivals = Arc::clone(&clock);
    let source = stream::iter(body.bytes.chunks(CHUNK).zip(body.arrives_after).map(
        move |(piece, after)| {
            arrivals.fetch_add(*after, Ordering::SeqCst);
            Ok(Bytes::from_static(piece))
        },
    ));
    let reader = Arc::clone(&clock);
    let mut next = FIRST_CHUNK;
    let result = write::stream_write_data(
        &meta,
        &chunks,
        source,
        CHUNK,
        EcScheme::None,
        move || reader.load(Ordering::SeqCst),
        TTL,
        move || {
            let id = next;
            next += 1;
            id
        },
    )
    .await;
    assert!(
        meta.delayed.load(Ordering::SeqCst),
        "the upload renewed its leases, so the slow renewal happened"
    );

    let committed = match &result {
        Ok(plan) => {
            let now = clock.load(Ordering::SeqCst);
            let outcome = write::commit_create(&meta, None, ROOT, KEY, 1, plan, now)
                .await
                .unwrap();
            Some(outcome)
        }
        Err(_) => None,
    };
    Upload {
        result,
        committed,
        meta,
        chunks,
        clock,
        _dir: dir,
    }
}

/// The renewal is judged at `TTL / 2`, with the first lease live, and lands at `TTL`, that lease's
/// expiry. It may have extended a lease that was already dead, so it does not count: the upload
/// ends with `WriteError::LeaseLapsed` before the chunk that triggered it is leased or written.
fn lands_at_the_deadline(body: &Body) {
    block_on(async {
        let run = upload(body, TTL / 2).await;

        assert_eq!(
            read::resolve(&run.meta, ROOT, KEY).await.unwrap(),
            None,
            "an upload whose renewal landed at the deadline publishes nothing (commit: {:?})",
            run.committed
        );
        let err = run
            .result
            .expect_err("a renewal that landed at the earliest lease's expiry fails the upload");
        match err.downcast_ref::<WriteError>() {
            Some(WriteError::LeaseLapsed { chunks }) => assert_eq!(
                *chunks,
                vec![FIRST_CHUNK],
                "the error names the leases the renewal covered"
            ),
            _ => panic!("expected WriteError::LeaseLapsed, got {err:?}"),
        }
        assert_eq!(
            run.clock.load(Ordering::SeqCst),
            TTL,
            "the renewal landed at exactly the first lease's expiry, and no chunk was asked for \
             after it"
        );

        let written: Vec<ChunkId> = run
            .chunks
            .list_fragments()
            .await
            .unwrap()
            .into_iter()
            .map(|frag| frag.chunk)
            .collect();
        assert_eq!(
            written,
            vec![FIRST_CHUNK],
            "no chunk is written after the late renewal"
        );
        let leased: Vec<Vec<u8>> = run
            .meta
            .scan(b"pending:")
            .await
            .unwrap()
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(
            leased,
            vec![metadata::pending_key(FIRST_CHUNK)],
            "no chunk is leased after the late renewal, and the lease it covered is left for the \
             sweep"
        );
    });
}

/// The same upload whose renewal lands at `TTL - 1`: every lease was still live, so it counts, the
/// upload runs on to its last chunk, and the object commits.
fn lands_a_millisecond_before_the_deadline(body: &Body) {
    block_on(async {
        let run = upload(body, TTL / 2 - 1).await;

        let plan = run
            .result
            .expect("a renewal that landed while every lease was live keeps the upload going");
        assert_eq!(
            plan.chunks.len(),
            body.arrives_after.len(),
            "every chunk was written"
        );
        assert_eq!(
            run.clock.load(Ordering::SeqCst),
            TTL - 1 + body.arrives_after[2..].iter().sum::<u64>(),
            "the first renewal landed a millisecond before the first lease's expiry, and any \
             chunks after it arrived in their own time"
        );
        assert_eq!(
            run.committed,
            Some(CommitOutcome::Committed),
            "every lease is live at the commit"
        );
        write::release(&run.meta, &plan).await.unwrap();
        assert_eq!(
            read::read_path(&run.meta, &run.chunks, ROOT, KEY)
                .await
                .unwrap()
                .as_deref(),
            Some(body.bytes),
            "the committed object reads back byte-identical"
        );
    });
}

#[test]
fn a_renewal_that_lands_at_the_deadline_stops_the_upload_and_publishes_nothing() {
    lands_at_the_deadline(&WHOLE_CHUNKS);
}

#[test]
fn a_renewal_at_a_partial_last_chunk_that_lands_at_the_deadline_publishes_nothing() {
    lands_at_the_deadline(&PARTIAL_LAST_CHUNK);
}

#[test]
fn a_renewal_that_lands_a_millisecond_before_the_deadline_counts() {
    lands_a_millisecond_before_the_deadline(&WHOLE_CHUNKS);
}

#[test]
fn a_renewal_at_a_partial_last_chunk_that_lands_a_millisecond_before_the_deadline_counts() {
    lands_a_millisecond_before_the_deadline(&PARTIAL_LAST_CHUNK);
}
