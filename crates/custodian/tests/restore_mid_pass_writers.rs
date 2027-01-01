//! Issue #805 — the post-restore pass never marks the fragment of a write or a multipart upload
//! that **starts while the pass runs** (`docs/principles.md` §5 C-1: every durable byte is
//! protected by a record that names it).
//!
//! The pass reads the intent records (the `pending:` ledger, the upload records under `mpu:` /
//! `sidx:` / `part:`) and the committed namespace before it lists the fleet. A writer that lands
//! between those readings and the listing is listed with no record of that reading naming it. On
//! the base its fragment is marked `orphan:`, and GC deletes it after the grace window.
//!
//! Each leg lands one writer at the last instant before the listing — from inside the first D
//! server's `list_fragments`, after every reading the pass makes ahead of it — and asserts its
//! fragment is left unmarked, beside a stray that is marked all the same:
//!
//! - **W** an ordinary write in flight: its `pending:` lease, then its fragment.
//! - **U** a multipart upload: its session, its owned `sidx:` entry, then its fragment.
//! - **C** a write that began and committed: its fragment, its committed inode, no lease left.
//!
//! Every leg drives the production `reconcile_after_restore` over in-memory doubles in this file.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use wyrd_core::metadata::{
    self, inode_key, orphan_key, pending_key, ChunkRef, EcScheme, InodeRecord, InodeState,
    PendingEntry,
};
use wyrd_core::multipart::{
    decode_owned_entry, mpu_key, sidx_key, Budget, OwnedEntry, PartNumber, StagedPlacement,
    UploadId,
};
use wyrd_custodian::{reconcile_after_restore, ExpiredPendingPolicy, GcContext, RestoreReport};
use wyrd_traits::{
    page_cursor, page_limit, page_start, BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId,
    FragmentId, Health, MetadataStore, PageStart, Result, ScanCapExceeded, ScanPage, WriteBatch,
    SCAN_CAP,
};

const GRACE: u64 = 50;
const NOW: u64 = 10_000;
/// The chunk of the writer that lands mid-pass; its fragment goes to D server 0.
const LATE: ChunkId = 0x805;
/// A chunk nothing ever names, on D server 1 from the start: the pass must still mark it.
const STRAY: ChunkId = 0x5712;

// ---- the metadata double ------------------------------------------------------------------------

/// An in-memory `MetadataStore` over an ordered map, with the seam's own paging rules.
#[derive(Default)]
struct Meta {
    kv: Mutex<BTreeMap<Vec<u8>, Bytes>>,
}

impl Meta {
    /// Put a record in place — a fixture's, or the mid-pass writer's.
    fn seed(&self, key: impl Into<Vec<u8>>, value: impl Into<Bytes>) {
        self.kv.lock().unwrap().insert(key.into(), value.into());
    }

    fn holds(&self, key: &[u8]) -> bool {
        self.kv.lock().unwrap().contains_key(key)
    }
}

#[async_trait]
impl MetadataStore for Meta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.kv.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let hits: Vec<(Vec<u8>, Bytes)> = self
            .kv
            .lock()
            .unwrap()
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if hits.len() > SCAN_CAP {
            return Err(BoxError::from(ScanCapExceeded {
                cap: SCAN_CAP,
                prefix: prefix.to_vec(),
            }));
        }
        Ok(hits)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        let limit = page_limit(limit, SCAN_CAP, prefix)?;
        let lower = match page_start(prefix, after) {
            PageStart::After(cursor) => Bound::Excluded(cursor),
            PageStart::Prefix => Bound::Included(prefix),
            PageStart::PastPrefix => return Ok((Vec::new(), None)),
        };
        let items: Vec<(Vec<u8>, Bytes)> = self
            .kv
            .lock()
            .unwrap()
            .range::<[u8], _>((lower, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .take(limit)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let next = page_cursor(&items, limit);
        Ok((items, next))
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut kv = self.kv.lock().unwrap();
        for pre in &batch.preconditions {
            if kv.get(&pre.key) != pre.expected.as_ref() {
                return Ok(CommitOutcome::Conflict);
            }
        }
        for key in batch.deletes {
            kv.remove(&key);
        }
        for (key, value) in batch.puts {
            kv.insert(key, value);
        }
        Ok(CommitOutcome::Committed)
    }
}

// ---- the D-server double ------------------------------------------------------------------------

/// The metadata half of a writer that lands mid-pass: it runs once, the first time the pass asks
/// this D server for its listing and before that listing is taken, and the writer's fragment is on
/// the server by then too. So the writer's records are durable after every reading the pass makes
/// ahead of the listing, and its fragment is in the listing.
type Landing = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Disk {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
    landing: Mutex<Option<(Landing, FragmentId)>>,
}

impl Disk {
    fn place(&self, frag: FragmentId) {
        self.frags
            .lock()
            .unwrap()
            .insert(frag, Bytes::from_static(b"bytes"));
    }
}

#[async_trait]
impl ChunkStore for Disk {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.frags.lock().unwrap().insert(id, fragment);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        Ok(self.frags.lock().unwrap().get(&id).cloned())
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        if let Some((records, frag)) = self.landing.lock().unwrap().take() {
            // Intent first, bytes after: the order every writer keeps.
            records();
            self.place(frag);
        }
        Ok(self.frags.lock().unwrap().keys().copied().collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.frags.lock().unwrap().remove(&id);
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

fn frag(chunk: ChunkId) -> FragmentId {
    FragmentId { chunk, index: 0 }
}

// ---- the pass -----------------------------------------------------------------------------------

/// One post-restore pass over a store holding only the stray, with `records` landing — and the
/// late writer's fragment with them — between the pass's readings and its listing of D server 0.
async fn pass_with_a_writer_landing_mid_pass(
    records: impl FnOnce(&Meta) + Send + 'static,
) -> (Arc<Meta>, RestoreReport) {
    let meta = Arc::new(Meta::default());
    let disks: [Disk; 2] = Default::default();
    disks[1].place(frag(STRAY));
    let writer = Arc::clone(&meta);
    *disks[0].landing.lock().unwrap() = Some((Box::new(move || records(&writer)), frag(LATE)));

    let fleet: [(DServerId, &dyn ChunkStore); 2] = [(0, &disks[0]), (1, &disks[1])];
    let ctx = GcContext {
        meta: &*meta,
        fleet: &fleet,
        grace_window_millis: GRACE,
        expired_pending: ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: Budget::shipped(),
    };
    let report = reconcile_after_restore(&ctx, NOW)
        .await
        .expect("the post-restore pass runs");
    assert!(
        disks[0].landing.lock().unwrap().is_none(),
        "the writer landed"
    );
    (meta, report)
}

/// The late writer's fragment is unmarked, and the pass still did its job on the stray.
fn assert_the_late_fragment_is_kept(meta: &Meta, report: &RestoreReport) {
    assert!(
        report.unresolvable.is_empty(),
        "a seeded record did not read: {report:?}"
    );
    assert!(
        !meta.holds(&orphan_key(0, frag(LATE))),
        "the fragment of a writer that started mid-pass was marked for GC: {report:?}"
    );
    assert!(
        meta.holds(&orphan_key(1, frag(STRAY))),
        "the stray is marked: {report:?}"
    );
    assert_eq!(report.stranded_marked, 1, "{report:?}");
}

// ---- the legs -----------------------------------------------------------------------------------

/// **(W)** An ordinary write whose lease lands after the pass read the `pending:` ledger and
/// whose fragment lands before the listing.
#[tokio::test]
async fn a_write_that_starts_mid_pass_keeps_its_fragment() {
    let (meta, report) = pass_with_a_writer_landing_mid_pass(|meta| {
        let lease = PendingEntry {
            lease_expiry_millis: NOW + 60_000,
            owner: None,
            staged: None,
        };
        meta.seed(pending_key(LATE), metadata::encode(&lease));
    })
    .await;

    assert_the_late_fragment_is_kept(&meta, &report);
    assert_eq!(report.pending_skipped, 1, "kept by its lease: {report:?}");
}

/// **(U)** A multipart upload whose session and owned staging entry land after the pass read the
/// upload records and whose fragment lands before the listing.
#[tokio::test]
async fn an_upload_that_starts_mid_pass_keeps_its_fragment() {
    let (meta, report) = pass_with_a_writer_landing_mid_pass(|meta| {
        let id = UploadId::new("a5".repeat(16)).expect("32 lowercase-hex characters");
        meta.seed(
            mpu_key(&id),
            Bytes::from_static(
                b"{\"parent\":42,\"object\":\"late/upload\",\"created_at_millis\":100,\
                  \"clock_source\":\"wall\",\
                  \"segment_nonce\":\"0123456789abcdef0123456789abcdef\",\
                  \"epoch\":3,\"attempts\":1,\"state\":{\"kind\":\"Open\"}}",
            ),
        );
        let key = sidx_key(&id, PartNumber::new(1).expect("in range"), LATE);
        let placed = StagedPlacement::new(EcScheme::None, vec![0]).expect("a supported scheme");
        let value = metadata::encode(&OwnedEntry::new(id, NOW + 60_000, placed).to_pending());
        decode_owned_entry(&key, &value).expect("the owned entry decodes");
        meta.seed(key, value);
    })
    .await;

    assert_the_late_fragment_is_kept(&meta, &report);
    assert_eq!(report.staged_skipped, 1, "kept by its upload: {report:?}");
}

/// **(C)** A write that began and committed while the pass ran: its lease is already released, and
/// only the committed namespace names its fragment — after both of the pass's earlier readings of
/// it.
#[tokio::test]
async fn a_write_that_commits_mid_pass_keeps_its_fragment() {
    let (meta, report) = pass_with_a_writer_landing_mid_pass(|meta| {
        let chunk = ChunkRef {
            id: LATE,
            scheme: EcScheme::None,
            len: 5,
            placement: vec![0],
        };
        let record = InodeRecord {
            size: chunk.len,
            chunk_map: vec![chunk].into(),
            state: InodeState::Committed,
            version: 1,
            ..Default::default()
        };
        meta.seed(inode_key(7), metadata::encode(&record));
    })
    .await;

    assert_the_late_fragment_is_kept(&meta, &report);
}
