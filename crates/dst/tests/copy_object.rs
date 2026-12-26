//! Seeded Tier-0 coverage of CopyObject (#766) under madsim (ADR-0009): the production
//! `PUT` + `x-amz-copy-source` handler, reached through the S3 router, over the production
//! `Gateway`. A copy reads one object and overwrites another, so both halves are raced.
//!
//! Each run seeds a source and an existing destination, starts a copy, and lets the seed pick
//! one disturbance and when it lands: nothing, a PUT over the source, a delete of the source, a
//! delete followed by removal of its chunks, a PUT to the destination, or the copy's future
//! dropped, or, for a copy of the source onto itself, a PUT or a delete of it. Every metadata call sleeps a seeded interval, so the disturbance lands between the
//! handler's steps.
//!
//! The property: the destination always reads back as one whole published object. A copy that
//! answers `200` published the whole source generation it read; a copy that fails or is dropped
//! before its commit leaves the destination alone.
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`).

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::body::{to_bytes, Body};
use axum::http::Request;
use bytes::Bytes;
use futures_util::StreamExt;
use rand::{Rng, SeedableRng};
use tower::ServiceExt;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_core::{ContainerGateway, ContentHash, ObjectGateway};
use wyrd_gateway_s3::sigv4::{format_amz_date, sign_with_payload_hash_and_headers, Credentials};
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const CHUNK: usize = 4;
const BUCKET: &str = "bucket";
const SRC: &str = "bucket/src";
const DST: &str = "bucket/dst";
const HOST: &str = "gateway.test";
const REGION: &str = "us-east-1";

/// The source's first and second generations, and the destination's old and racing bytes. All
/// span several chunks, and differ in length, so a mix of any two is none of them.
const SRC_A: &[u8] = b"source-generation-a-0123456789";
const SRC_B: &[u8] = b"SOURCE-GENERATION-B";
const DST_OLD: &[u8] = b"the-destination-as-it-was";
const DST_PUT: &[u8] = b"put-by-another-writer";

/// The most one metadata call sleeps, and the latest a disturbance starts, in milliseconds.
const JITTER_MS: u64 = 5;
const START_MS: u64 = 150;
const SEEDS: u64 = 200;

/// Redb, with a seeded sleep before every call.
struct Jittered {
    inner: RedbMetadataStore,
    rng: Mutex<rand_chacha::ChaCha8Rng>,
}

impl Jittered {
    async fn jitter(&self) {
        let ms = self.rng.lock().unwrap().next_u64() % (JITTER_MS + 1);
        madsim::time::sleep(Duration::from_millis(ms)).await;
    }
}

#[async_trait::async_trait]
impl MetadataStore for Jittered {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.jitter().await;
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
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
        self.jitter().await;
        self.inner.commit(batch).await
    }
}

type Served = Gateway<Jittered, FsChunkStore, MemCoordination>;

fn credentials() -> Credentials {
    Credentials {
        access_key_id: "AKIDEXAMPLE".to_string(),
        secret_access_key: "secret".to_string(),
    }
}

async fn put(gateway: &Served, key: &str, bytes: &'static [u8]) -> Result<String> {
    let body = futures_util::stream::iter([Ok(Bytes::from_static(bytes))]);
    gateway
        .put_object_streaming(key, body, bytes.len() as u64, ContentHash::Unverified, None)
        .await
}

/// The whole of `key`, checked against the size its metadata declares.
async fn read(gateway: &Arc<Served>, key: &str) -> (Vec<u8>, String) {
    let object = Arc::clone(gateway)
        .get_object_streaming(key)
        .await
        .expect("resolve")
        .unwrap_or_else(|| panic!("{key} is gone"));
    let mut stream = object.stream;
    let mut bytes = Vec::new();
    while let Some(piece) = stream.next().await {
        bytes.extend_from_slice(&piece.unwrap_or_else(|err| panic!("{key}: {err}")));
    }
    assert_eq!(bytes.len() as u64, object.size, "{key}: size and bytes");
    (bytes, object.etag.expect("an ETag"))
}

/// `PUT /bucket/dst` with `x-amz-copy-source: /bucket/src`, signed, through the router.
/// With `onto_itself`, the source onto itself with `x-amz-metadata-directive: REPLACE`.
async fn copy(gateway: Arc<Served>, onto_itself: bool) -> (u16, String) {
    let router = S3Gateway::new(gateway, S3Config::new(vec![credentials()])).router();
    let source = format!("/{SRC}");
    let path = format!("/{}", if onto_itself { SRC } else { DST });
    let directive = if onto_itself { "REPLACE" } else { "COPY" };
    // The SHA-256 of the empty body.
    let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    // madsim virtualises `SystemTime`, so this is the simulator's clock: the one the gateway
    // checks the signature against.
    #[allow(clippy::disallowed_methods)]
    let now = SystemTime::now();
    let signed = sign_with_payload_hash_and_headers(
        "PUT",
        &path,
        "",
        HOST,
        &format_amz_date(now),
        empty,
        &[
            ("x-amz-copy-source", &source),
            ("x-amz-metadata-directive", directive),
        ],
        &credentials(),
        REGION,
        "s3",
    );
    let request = Request::builder()
        .method("PUT")
        .uri(path)
        .header("host", HOST)
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256)
        .header("x-amz-copy-source", source)
        .header("x-amz-metadata-directive", directive)
        .body(Body::empty())
        .expect("request");
    let response = router.oneshot(request).await.expect("infallible");
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn chunk_dirs(root: &Path) -> BTreeSet<PathBuf> {
    std::fs::read_dir(root)
        .expect("chunk store")
        .map(|entry| entry.expect("entry").path())
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Disturbance {
    None,
    OverwriteSource,
    DeleteSource,
    ReclaimSource,
    PutDestination,
    Cancel,
    SelfCopyOverwritten,
    SelfCopyDeleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Outcome {
    CopiedA,
    CopiedB,
    Refused,
    Cancelled,
}

async fn run() -> (Disturbance, Outcome) {
    use Disturbance as D;

    let seed = madsim::runtime::Handle::current().seed();
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(seed ^ 0x766);
    let disturbance = [
        D::None,
        D::OverwriteSource,
        D::DeleteSource,
        D::ReclaimSource,
        D::PutDestination,
        D::Cancel,
        D::SelfCopyOverwritten,
        D::SelfCopyDeleted,
    ][(rng.next_u64() % 8) as usize];
    // A copy of the source onto itself, replacing its metadata.
    let onto_itself = matches!(disturbance, D::SelfCopyOverwritten | D::SelfCopyDeleted);
    let start = Duration::from_millis(rng.next_u64() % START_MS);

    let dir = tempfile::tempdir().expect("temp dir");
    let meta = Jittered {
        inner: RedbMetadataStore::in_memory().expect("redb"),
        rng: Mutex::new(rand_chacha::ChaCha8Rng::seed_from_u64(seed)),
    };
    let chunks = FsChunkStore::open(dir.path()).expect("fs store");
    let gateway =
        Arc::new(Gateway::new(meta, chunks, MemCoordination::new()).with_chunk_size(CHUNK));
    gateway
        .create_container(BUCKET)
        .await
        .expect("create the bucket");
    let etag_a = put(&gateway, SRC, SRC_A).await.expect("source");
    let source_chunks = chunk_dirs(dir.path());
    assert!(
        !source_chunks.is_empty(),
        "the source has chunks to reclaim"
    );
    put(&gateway, DST, DST_OLD).await.expect("destination");

    // The copy starts at its own time, so a disturbance can also be there before it.
    let copy_start = Duration::from_millis(rng.next_u64() % START_MS);
    let copier = Arc::clone(&gateway);
    let copying = madsim::task::spawn(async move {
        madsim::time::sleep(copy_start).await;
        copy(copier, onto_itself).await
    });
    madsim::time::sleep(start).await;
    let mut put_won = false;
    match disturbance {
        D::None => {}
        D::OverwriteSource => {
            put(&gateway, SRC, SRC_B).await.expect("overwrite source");
        }
        D::DeleteSource => {
            gateway.delete_object(SRC).await.expect("delete source");
        }
        D::ReclaimSource => {
            gateway.delete_object(SRC).await.expect("delete source");
            // What the custodian does later, done at once: the worst case for a reader.
            for chunk in &source_chunks {
                std::fs::remove_dir_all(chunk).expect("reclaim");
            }
        }
        // A PUT that loses the race to the copy's commit answers an error, and changes nothing.
        D::PutDestination => put_won = put(&gateway, DST, DST_PUT).await.is_ok(),
        D::Cancel => copying.abort(),
        D::SelfCopyOverwritten => put_won = put(&gateway, SRC, SRC_B).await.is_ok(),
        D::SelfCopyDeleted => {
            gateway.delete_object(SRC).await.expect("delete");
        }
    }
    let answer = copying.await.ok();
    // Let anything a dropped copy left in flight finish before judging the destination.
    madsim::time::sleep(Duration::from_secs(1)).await;
    if onto_itself {
        // Whichever landed first, the other writer's change stands.
        let at = format!("seed {seed}, {disturbance:?} at {start:?}, copy at {copy_start:?}");
        let status = answer.as_ref().expect("the copy panicked").0;
        if disturbance == D::SelfCopyOverwritten {
            // A PUT that lost its commit to the copy was answered an error, and wrote nothing.
            let kept = if put_won { SRC_B } else { SRC_A };
            assert_eq!(read(&gateway, SRC).await.0, kept, "{at}: {answer:?}");
        } else {
            let left = Arc::clone(&gateway).get_object_streaming(SRC).await;
            assert!(left.expect("resolve").is_none(), "{at}: {answer:?}");
        }
        let outcome = match status {
            200 => Outcome::CopiedA,
            _ => Outcome::Refused,
        };
        return (disturbance, outcome);
    }
    let (bytes, etag) = read(&gateway, DST).await;
    let at =
        format!("seed {seed}, {disturbance:?} at {start:?}, copy at {copy_start:?}: {answer:?}");

    let outcome = match &answer {
        Some((200, body)) => {
            let copied: &[u8] = if body.contains(&etag_a) {
                SRC_A
            } else {
                assert_eq!(disturbance, D::OverwriteSource, "{at}: an unknown ETag");
                SRC_B
            };
            if put_won {
                assert!(bytes == copied || bytes == DST_PUT, "{at}: {bytes:?}");
            } else {
                assert_eq!(bytes, copied, "{at}");
                assert!(body.contains(&etag), "{at}: the answered ETag");
            }
            if copied == SRC_A {
                Outcome::CopiedA
            } else {
                Outcome::CopiedB
            }
        }
        Some((status, _)) => {
            assert!(
                matches!(
                    disturbance,
                    D::DeleteSource | D::ReclaimSource | D::PutDestination
                ),
                "{at}: refused with {status} though nothing was in its way"
            );
            let kept = if put_won { DST_PUT } else { DST_OLD };
            assert_eq!(bytes, kept, "{at}: a failed copy changed the destination");
            Outcome::Refused
        }
        None => {
            assert_eq!(disturbance, D::Cancel, "{at}: the copy panicked");
            assert!(bytes == DST_OLD || bytes == SRC_A, "{at}: {bytes:?}");
            Outcome::Cancelled
        }
    };
    (disturbance, outcome)
}

/// The seed `cargo xtask dst` picks.
#[madsim::test]
async fn a_raced_copy_publishes_whole_bytes_or_nothing() {
    run().await;
}

/// A fixed sweep, which also has to have reached every outcome, so the property is not vacuous.
#[test]
fn the_copy_race_reaches_every_outcome_and_holds_on_each_seed() {
    use Disturbance as D;
    let reached: BTreeSet<_> = (0..SEEDS)
        .map(|seed| {
            madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default())
                .block_on(run())
        })
        .collect();
    for expected in [
        (D::None, Outcome::CopiedA),
        (D::OverwriteSource, Outcome::CopiedA),
        (D::OverwriteSource, Outcome::CopiedB),
        (D::DeleteSource, Outcome::Refused),
        (D::ReclaimSource, Outcome::Refused),
        (D::PutDestination, Outcome::CopiedA),
        (D::Cancel, Outcome::Cancelled),
        (D::SelfCopyOverwritten, Outcome::CopiedA),
        (D::SelfCopyOverwritten, Outcome::Refused),
        (D::SelfCopyDeleted, Outcome::Refused),
    ] {
        assert!(
            reached.contains(&expected),
            "{expected:?} never reached: {reached:?}"
        );
    }
}
