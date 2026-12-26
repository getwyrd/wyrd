//! #1245: the inode id a CLI `put` is handed plays no part in the chunk ids it mints. Redb on
//! disk and an `FsChunkStore`; (A)–(D) via `cluster_store_put`, (L) via the local `wyrd put`.

#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot::{channel, Receiver, Sender};
use tokio::time::timeout;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_core::metadata::{decode, dirent_key, inode_key, unlink};
use wyrd_core::metadata::{DirentRecord, EcScheme, InodeRecord};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::{cluster_store_get, cluster_store_put, open_cluster_meta, run};
use wyrd_traits::CommitOutcome::{Committed, Conflict};
use wyrd_traits::{ChunkId, CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ROOT: u64 = 0;
const RS: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
const WAIT: Duration = Duration::from_secs(30);

/// 3000 bytes (three 1 KiB chunks) that differ from every other seed's at every position.
fn payload(seed: u8) -> Vec<u8> {
    (0..3000).map(|i| (i % 251) as u8 ^ (seed * 37)).collect()
}

fn stores() -> (tempfile::TempDir, RedbMetadataStore, FsChunkStore) {
    let dir = tempfile::tempdir().unwrap();
    let meta = open_cluster_meta(dir.path().to_str().unwrap()).unwrap();
    let chunks = FsChunkStore::open(dir.path().join("chunks")).unwrap();
    (dir, meta, chunks)
}

async fn put<M: MetadataStore>(m: &M, c: &FsChunkStore, key: &str, data: &[u8]) -> CommitOutcome {
    cluster_store_put(m, c, key, data, 1024, RS).await.unwrap()
}

async fn inode_of<M: MetadataStore>(m: &M, key: &str) -> Option<u64> {
    let dirent = m.get(&dirent_key(ROOT, key)).await.unwrap()?;
    Some(decode::<DirentRecord>(&dirent).unwrap().inode)
}

async fn chunk_ids_of<M: MetadataStore>(m: &M, id: u64) -> BTreeSet<ChunkId> {
    let record: InodeRecord = decode(&m.get(&inode_key(id)).await.unwrap().unwrap()).unwrap();
    let chunks = record.chunk_map.as_flat().unwrap();
    chunks.iter().map(|chunk| chunk.id).collect()
}

/// Set `meta:next_inode` to `next`, or delete it.
async fn set_counter<M: MetadataStore>(m: &M, next: Option<u64>) {
    let key = b"meta:next_inode".to_vec();
    let batch = match next {
        Some(id) => WriteBatch::new().put(key, id.to_string().into_bytes()),
        None => WriteBatch::new().delete(key),
    };
    assert_eq!(m.commit(batch).await.unwrap(), Committed);
}

async fn reads_back<M: MetadataStore>(m: &M, c: &FsChunkStore, key: &str, own: &[u8]) {
    let got = cluster_store_get(m, c, key).await;
    let ok = matches!(&got, Ok(Some(bytes)) if bytes == own);
    let got = got.map(|read| read.map(|bytes| bytes.len()));
    assert!(ok, "`{key}` read {got:?} (length), not its own bytes");
}

/// Put `a`, delete the counter (A) or set it to `a`'s id (B), put `b`: `a` reads back `a`.
async fn reused_live_id_leaves_a_intact(stale: bool) {
    let (_dir, meta, chunks) = stores();
    let a = payload(1);
    assert_eq!(put(&meta, &chunks, "a", &a).await, Committed);
    let a_id = inode_of(&meta, "a").await.unwrap();
    set_counter(&meta, stale.then_some(a_id)).await;
    put(&meta, &chunks, "b", &payload(2)).await; // `Conflict` here; #1247 makes it commit.
    reads_back(&meta, &chunks, "a", &a).await;
}

#[tokio::test]
async fn leg_a_absent_counter_leaves_the_committed_object_intact() {
    reused_live_id_leaves_a_intact(false).await;
}

#[tokio::test]
async fn leg_b_stale_counter_leaves_the_committed_object_intact() {
    reused_live_id_leaves_a_intact(true).await;
}

#[tokio::test]
async fn leg_c_deleted_id_handed_out_again_mints_none_of_its_chunk_ids() {
    let (_dir, meta, chunks) = stores();
    let a = payload(1);
    assert_eq!(put(&meta, &chunks, "a", &a).await, Committed);
    let a_id = inode_of(&meta, "a").await.unwrap();
    let a_chunks = chunk_ids_of(&meta, a_id).await;
    let unlinked = unlink(&meta, None, ROOT, "a", 0).await.unwrap().unwrap();
    assert_eq!(unlinked.outcome, Committed);

    // `c` is `a` again: same id, key and bytes, so a minter derived from those re-mints.
    set_counter(&meta, Some(a_id)).await;
    assert_eq!(put(&meta, &chunks, "a", &a).await, Committed);
    assert_eq!(inode_of(&meta, "a").await, Some(a_id), "c got a's id");
    let c_chunks = chunk_ids_of(&meta, a_id).await;
    let shared: Vec<_> = c_chunks.intersection(&a_chunks).collect();
    assert!(shared.is_empty(), "c re-minted a's chunk ids {shared:x?}");
    reads_back(&meta, &chunks, "a", &a).await;
}

/// Holds a writer's create commit, found by content (it puts the dirent), not position: the
/// allocator commits here too. A hold reports the create's inode id, then waits for release.
struct Gated {
    inner: RedbMetadataStore,
    holds: Mutex<HashMap<Vec<u8>, Hold>>,
}

/// A hold's "reached, with this inode id" signal and its release.
type Hold = (Sender<u64>, Receiver<()>);

impl Gated {
    fn hold(&self, key: &str) -> (Receiver<u64>, Sender<()>) {
        let ((reached, reached_rx), (release_tx, release)) = (channel(), channel());
        let mut holds = self.holds.lock().unwrap();
        holds.insert(dirent_key(ROOT, key), (reached, release));
        (reached_rx, release_tx)
    }
}

#[async_trait]
impl MetadataStore for Gated {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.inner.scan(prefix).await
    }

    async fn scan_page(&self, p: &[u8], after: Option<&[u8]>, n: usize) -> Result<ScanPage> {
        self.inner.scan_page(p, after, n).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let puts = || batch.puts.iter().map(|(key, _)| key);
        let held = puts().find_map(|key| self.holds.lock().unwrap().remove(key));
        if let Some((reached, release)) = held {
            let inode = puts()
                .find_map(|key| std::str::from_utf8(key.strip_prefix(b"inode:")?).ok())
                .and_then(|id| id.parse().ok())
                .ok_or("the held create puts no `inode:` key")?;
            let _ = reached.send(inode);
            timeout(WAIT, release).await.map_err(|_| "unreleased")??;
        }
        self.inner.commit(batch).await
    }
}

async fn held(rx: Receiver<u64>, writer: &str) -> u64 {
    timeout(WAIT, rx).await.expect(writer).unwrap()
}

/// W1 and then W2, handed W1's id, are each held after their fragment writes; W1 commits, then
/// W2. With chunk ids from the inode, W2's fragments had replaced W1's by then.
#[tokio::test]
async fn leg_d_two_writers_sharing_an_id_keep_the_first_writers_bytes() {
    let (_dir, inner, chunks) = stores();
    let holds = Mutex::default();
    let (meta, chunks) = (Arc::new(Gated { inner, holds }), Arc::new(chunks));
    let (p, q) = (payload(4), payload(5));
    let ((w1_reached, w1_release), (w2_reached, w2_release)) = (meta.hold("w1"), meta.hold("w2"));
    let writer = |key: &'static str, data: Vec<u8>| {
        let (meta, chunks) = (Arc::clone(&meta), Arc::clone(&chunks));
        tokio::spawn(async move { put(&*meta, &chunks, key, &data).await })
    };

    let w1 = writer("w1", p.clone());
    let id = held(w1_reached, "W1 held").await;
    set_counter(&meta.inner, Some(id)).await;
    let w2 = writer("w2", q);
    assert_eq!(held(w2_reached, "W2 held").await, id, "W2 got W1's id");

    w1_release.send(()).unwrap();
    assert_eq!(timeout(WAIT, w1).await.unwrap().unwrap(), Committed, "W1");
    w2_release.send(()).unwrap();
    assert_eq!(timeout(WAIT, w2).await.unwrap().unwrap(), Conflict, "W2");

    reads_back(&*meta, &chunks, "w1", &p).await;
    assert_eq!(inode_of(&*meta, "w2").await, None, "W2 left no dirent");
    let dirents = meta.scan(&dirent_key(ROOT, "")).await.unwrap().into_iter();
    let bound = dirents.filter(|(_, v)| decode::<DirentRecord>(v).unwrap().inode == id);
    let bound: Vec<_> = bound.map(|(key, _)| key).collect();
    assert_eq!(bound, [dirent_key(ROOT, "w1")], "only `w1` has id {id}");
}

/// (A) through argv's local-disk `wyrd put`, which runs its own runtime and opens the store.
#[test]
fn leg_l_local_put_with_an_absent_counter_leaves_the_committed_object_intact() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_str().unwrap();
    let wyrd_put = |key: &str, data: &[u8]| {
        let file = dir.path().join(key);
        std::fs::write(&file, data).unwrap();
        let flags = "wyrd put --chunk-size 1024 --durability rs(2,1) --metadata-backend redb";
        let argv = [file.to_str().unwrap(), "--key", key, "--data-dir", data_dir];
        run(flags.split(' ').chain(argv).map(String::from))
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let meta = || open_cluster_meta(data_dir).unwrap();

    let a = payload(1);
    assert_eq!(wyrd_put("a", &a), ExitCode::SUCCESS, "a commits");
    runtime.block_on(set_counter(&meta(), None));
    wyrd_put("b", &payload(2));
    let chunks = FsChunkStore::open(dir.path().join("chunks")).unwrap();
    runtime.block_on(reads_back(&meta(), &chunks, "a", &a));
}
