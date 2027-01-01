//! Issue #690 — the post-restore pass **reports** a committed chunk reference whose placement is
//! malformed (non-empty, wrong length: ADR-0040 decision 4). On `main` it skips the reference,
//! draws no verdict from it, and still certifies the store clean, naming nothing.
//!
//! Every leg drives the production `reconcile_after_restore` over in-memory doubles in this file.
//! What the fix adds is read through `is_clean()`, `needs_human()`, the report's `Debug` text and
//! the captured audit events, so the file builds on the base and fails there by assertion.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::{Mutex, OnceLock};
use std::thread::ThreadId;

use async_trait::async_trait;
use bytes::Bytes;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_core::metadata::{
    self, inode_key, orphan_key, ChunkRef, EcScheme, InodeId, InodeRecord, InodeState,
};
use wyrd_custodian::{reconcile_after_restore, ExpiredPendingPolicy, GcContext, RestoreReport};
use wyrd_traits::{
    chunk_hex, ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    Result, ScanPage, WriteBatch,
};

const NOW: u64 = 10_000;
/// The injected store fault's exact text, so a leg proves THIS fault ended the pass.
const STORE_FAULT: &str = "simulated store fault";
/// How an answer names a finding whose object only the first reading could have known.
const NO_OBJECT: &str = "object not established";

// ---- the doubles --------------------------------------------------------------------------------

/// An in-memory metadata store that can fail one ledger's scan, or replace a record between the
/// pass's two readings of the committed namespace.
#[derive(Default)]
struct Meta {
    kv: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    /// Records put in place the moment the first `inode:` scan has been served.
    late: Mutex<Vec<(Vec<u8>, Bytes)>>,
    /// A prefix whose scan fails with [`STORE_FAULT`].
    failing: Option<&'static [u8]>,
}

impl Meta {
    fn commit_object(&self, key: Vec<u8>, chunks: Vec<ChunkRef>) {
        self.kv.lock().unwrap().insert(key, object(chunks));
    }

    fn replace_after_first_read(&self, key: Vec<u8>, chunks: Vec<ChunkRef>) {
        self.late.lock().unwrap().push((key, object(chunks)));
    }

    /// The fragments carrying an `orphan:` mark, by key.
    fn marks(&self) -> Vec<Vec<u8>> {
        let kv = self.kv.lock().unwrap();
        kv.keys()
            .filter(|key| key.starts_with(b"orphan:"))
            .cloned()
            .collect()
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
        if self.failing.is_some_and(|f| prefix.starts_with(f)) {
            return Err(STORE_FAULT.into());
        }
        let mut kv = self.kv.lock().unwrap();
        let rows = kv
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if prefix.starts_with(b"inode:") {
            kv.extend(self.late.lock().unwrap().drain(..));
        }
        Ok(rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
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
        kv.extend(batch.puts);
        Ok(CommitOutcome::Committed)
    }
}

/// One D server, whose listing can be made to fail.
#[derive(Default)]
struct Disk {
    frags: Mutex<BTreeSet<(ChunkId, u16)>>,
    unlistable: bool,
}

impl Disk {
    fn holding(chunks: &[ChunkId]) -> Self {
        Self {
            frags: Mutex::new(chunks.iter().map(|&chunk| (chunk, 0)).collect()),
            unlistable: false,
        }
    }
}

#[async_trait]
impl ChunkStore for Disk {
    async fn put_fragment(
        &self,
        id: FragmentId,
        _fragment: Bytes,
        _deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.frags.lock().unwrap().insert((id.chunk, id.index));
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        let held = self.frags.lock().unwrap().contains(&(id.chunk, id.index));
        Ok(held.then(|| Bytes::from_static(b"bytes")))
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        if self.unlistable {
            return Err(STORE_FAULT.into());
        }
        let frags = self.frags.lock().unwrap();
        Ok(frags
            .iter()
            .map(|&(chunk, index)| FragmentId { chunk, index })
            .collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.frags.lock().unwrap().remove(&(id.chunk, id.index));
        Ok(())
    }

    async fn health(&self) -> Result<Health> {
        Ok(Health::Healthy)
    }
}

// ---- the fixture --------------------------------------------------------------------------------

/// A committed object's record over `chunks`.
fn object(chunks: Vec<ChunkRef>) -> Bytes {
    metadata::encode(&InodeRecord {
        size: chunks.iter().map(|chunk| chunk.len).sum(),
        chunk_map: chunks.into(),
        state: InodeState::Committed,
        version: 1,
        ..Default::default()
    })
}

/// A single-fragment chunk placed on D server 0.
fn valid(id: ChunkId) -> ChunkRef {
    ChunkRef {
        id,
        scheme: EcScheme::None,
        len: 5,
        placement: vec![0],
    }
}

/// The same chunk under a placement of two entries where its scheme has one fragment.
fn malformed(id: ChunkId) -> ChunkRef {
    ChunkRef {
        placement: vec![0, 0],
        ..valid(id)
    }
}

fn name(inode: InodeId) -> String {
    String::from_utf8(inode_key(inode)).unwrap()
}

/// One post-restore pass over a fleet of the one server `disk`.
async fn run(meta: &Meta, disk: &Disk) -> Result<RestoreReport> {
    capture_audit();
    let fleet: [(DServerId, &dyn ChunkStore); 1] = [(0, disk)];
    let ctx = GcContext {
        meta,
        fleet: &fleet,
        grace_window_millis: 50,
        expired_pending: ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    reconcile_after_restore(&ctx, NOW).await
}

// ---- the audit seam -----------------------------------------------------------------------------

/// One event on the restore audit seam: its fields by name, and the thread that emitted it (each
/// `#[tokio::test]` runs its pass on its own thread).
type Fields = BTreeMap<String, String>;

fn audit_log() -> &'static Mutex<Vec<(ThreadId, Fields)>> {
    static LOG: Mutex<Vec<(ThreadId, Fields)>> = Mutex::new(Vec::new());
    &LOG
}

/// Install the capture once for the whole binary, before any pass on any thread runs.
fn capture_audit() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        tracing_subscriber::registry()
            .with(AuditCapture)
            .try_init()
            .expect("this test binary installs the only global subscriber");
    });
}

struct AuditCapture;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AuditCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != "wyrd.custodian.restore.audit" {
            return;
        }
        let mut fields = FieldText(Fields::new());
        event.record(&mut fields);
        let thread = std::thread::current().id();
        audit_log().lock().unwrap().push((thread, fields.0));
    }
}

struct FieldText(Fields);

impl Visit for FieldText {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

/// This thread's `action` events, in the order they were emitted.
fn events(action: &str) -> Vec<Fields> {
    let thread = std::thread::current().id();
    let log = audit_log().lock().unwrap();
    log.iter()
        .filter(|(on, fields)| *on == thread && fields.get("action").is_some_and(|a| a == action))
        .map(|(_, fields)| fields.clone())
        .collect()
}

/// The `(object, chunk)` each `malformed-placement` event names.
fn findings_audited() -> Vec<(String, String)> {
    events("malformed-placement")
        .iter()
        .map(|event| (event["inode"].clone(), event["chunk"].clone()))
        .collect()
}

/// The report and the audit seam both carry exactly `expected`, in that order, and the run is
/// neither clean nor without need of a human.
#[track_caller]
fn assert_findings(report: &RestoreReport, expected: &[(&str, ChunkId)]) {
    assert!(!report.is_clean(), "certified clean: {report:?}");
    assert!(report.needs_human(), "needs no human: {report:?}");
    let expected: Vec<(String, String)> = expected
        .iter()
        .map(|&(object, chunk)| (object.to_owned(), chunk_hex(chunk)))
        .collect();
    assert_eq!(findings_audited(), expected, "{report:?}");
    // The report's own names, in its own order: each entry's object, then its chunk.
    let text = format!("{report:?}");
    let mut rest = text.as_str();
    for (object, chunk) in &expected {
        for name in [object, chunk] {
            let at = rest
                .find(name.as_str())
                .unwrap_or_else(|| panic!("the report does not name {name} in order: {text}"));
            rest = &rest[at + name.len()..];
        }
    }
    // ...and no entry beyond them: every one renders its chunk as 32 hex digits, as nothing else
    // in these reports does.
    let ids = text
        .split(|c: char| !c.is_ascii_hexdigit())
        .filter(|word| word.len() == 32)
        .count();
    assert_eq!(ids, expected.len(), "{text}");
}

// ---- the legs -----------------------------------------------------------------------------------

/// Criteria (1)-(4): one healthy object, one whose placement is malformed with its fragment on
/// disk, and a stray. The finding is named by object and chunk, once, in the report and on the
/// seam; nothing of the chunk is marked; the stray still is.
#[tokio::test]
async fn a_malformed_committed_placement_is_named_and_withholds_the_clean_verdict() {
    let meta = Meta::default();
    meta.commit_object(inode_key(1), vec![valid(0xA1)]);
    // Two references to the one chunk: still one finding.
    meta.commit_object(inode_key(2), vec![malformed(0xBAD), malformed(0xBAD)]);
    let disk = Disk::holding(&[0xA1, 0xBAD, 0x57A]);

    let report = run(&meta, &disk).await.expect("the pass runs");

    assert_findings(&report, &[(&name(2), 0xBAD)]);
    assert_eq!(report.stranded_marked, 1, "{report:?}");
    let stray = FragmentId {
        chunk: 0x57A,
        index: 0,
    };
    assert_eq!(meta.marks(), [orphan_key(0, stray)], "{report:?}");
    // A committed placement says nothing about upload sessions, and the record WAS read.
    assert!(report.sessions_settled(), "{report:?}");
    assert!(
        report.fence_generation.is_some_and(|at| at.is_complete()),
        "{report:?}"
    );
    assert!(report.unresolvable.is_empty(), "{report:?}");

    let finding = &events("malformed-placement")[0];
    assert_eq!(
        (&*finding["expected"], &*finding["actual"]),
        ("1", "2"),
        "{finding:?}"
    );
    // The first reading's notice: by chunk alone, saying the object is still to come.
    let seen = events("malformed-placement-seen");
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0]["chunk"], chunk_hex(0xBAD));
    assert_eq!((&*seen[0]["expected"], &*seen[0]["actual"]), ("1", "2"));
    assert!(
        seen[0]["message"].contains("not established yet"),
        "{seen:?}"
    );
    let summary = &events("summary")[0];
    assert_eq!(summary["malformed_placements"], "1", "{summary:?}");
    assert_eq!(
        (&*summary["clean"], &*summary["needs_human"]),
        ("false", "true")
    );
    assert!(summary["message"].contains("complete"), "{summary:?}");
}

/// One entry per (object, chunk), in key order — two objects sharing a chunk are two repairs — and
/// two damaged keys that differ in one unprintable byte keep two names.
#[tokio::test]
async fn every_object_holding_a_malformed_placement_is_named_apart() {
    let meta = Meta::default();
    meta.commit_object(b"inode:\xff".to_vec(), vec![malformed(0xBAD)]);
    meta.commit_object(b"inode:\xfe".to_vec(), vec![malformed(0xBAD)]);
    meta.commit_object(inode_key(3), vec![malformed(0xBB), malformed(0xAA)]);

    let report = run(&meta, &Disk::default()).await.expect("the pass runs");

    let third = name(3);
    assert_findings(
        &report,
        &[
            (&third, 0xAA),
            (&third, 0xBB),
            (r"inode:\xfe", 0xBAD),
            (r"inode:\xff", 0xBAD),
        ],
    );
    assert!(report.dangling.is_empty(), "never judged: {report:?}");
}

/// Criterion (6), first shape: two objects share a chunk with no fragment anywhere, one through a
/// malformed placement and one through a valid one. The finding is named, and the valid
/// reference's verdict stands.
#[tokio::test]
async fn a_valid_reference_to_the_same_chunk_keeps_its_own_verdict() {
    let meta = Meta::default();
    meta.commit_object(inode_key(1), vec![malformed(0xBAD)]);
    meta.commit_object(inode_key(2), vec![valid(0xBAD)]);

    let report = run(&meta, &Disk::default()).await.expect("the pass runs");

    assert_findings(&report, &[(&name(1), 0xBAD)]);
    assert_eq!(report.dangling, [0xBAD], "{report:?}");
}

/// Criteria (3) and (6), second shape: a record malformed at the first reading and valid at the
/// second, with no fragment on disk. The chunk is reported without an object rather than dropped,
/// beside the verdict its valid placement now gives — and after the finding that has an object.
#[tokio::test]
async fn a_chunk_only_the_first_reading_found_malformed_is_reported_without_an_object() {
    let meta = Meta::default();
    meta.commit_object(inode_key(1), vec![malformed(0xAB)]);
    meta.commit_object(inode_key(2), vec![malformed(0xCD)]);
    meta.replace_after_first_read(inode_key(1), vec![valid(0xAB)]);

    let report = run(&meta, &Disk::default()).await.expect("the pass runs");

    assert_findings(&report, &[(&name(2), 0xCD), (NO_OBJECT, 0xAB)]);
    assert_eq!(report.dangling, [0xAB], "{report:?}");
}

/// The mirror: a record malformed at the second reading alone is named with its object, and its
/// fragment is not marked.
#[tokio::test]
async fn a_placement_only_the_second_reading_found_malformed_is_named_with_its_object() {
    let meta = Meta::default();
    meta.replace_after_first_read(inode_key(1), vec![malformed(0xBAD)]);

    let report = run(&meta, &Disk::holding(&[0xBAD]))
        .await
        .expect("the pass runs");

    assert_findings(&report, &[(&name(1), 0xBAD)]);
    assert!(events("malformed-placement-seen").is_empty());
    assert!(meta.marks().is_empty(), "{report:?}");
}

/// Criterion (5), between the readings: the `pending:` scan fails, the pass ends with that `Err`,
/// and the chunk the first reading found is already named — as a notice, not as a finding.
#[tokio::test]
async fn a_fault_between_the_readings_does_not_lose_the_chunk() {
    let meta = Meta {
        failing: Some(b"pending:"),
        ..Default::default()
    };
    meta.commit_object(inode_key(1), vec![malformed(0xBAD)]);

    let fault = run(&meta, &Disk::holding(&[0xBAD]))
        .await
        .expect_err("the pending scan fails");

    assert!(fault.to_string().contains(STORE_FAULT), "{fault}");
    let seen = events("malformed-placement-seen");
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0]["chunk"], chunk_hex(0xBAD));
    assert_eq!(findings_audited(), [], "a finding needs both readings");
}

/// Criterion (5), after both: the fleet listing fails, and the finding is already out with both
/// names.
#[tokio::test]
async fn a_fault_after_the_readings_does_not_lose_the_finding() {
    let meta = Meta::default();
    meta.commit_object(inode_key(1), vec![malformed(0xBAD)]);
    let disk = Disk {
        unlistable: true,
        ..Default::default()
    };

    let fault = run(&meta, &disk).await.expect_err("the listing fails");

    assert!(fault.to_string().contains(STORE_FAULT), "{fault}");
    assert_eq!(findings_audited(), [(name(1), chunk_hex(0xBAD))]);
}

/// Criterion (7), a control that holds on the base too: with no malformed placement the report is
/// exactly today's — a clean one here, an empty (identity) placement included — and neither event
/// is emitted.
#[tokio::test]
async fn a_store_without_malformed_placements_reports_what_it_did() {
    let meta = Meta::default();
    meta.commit_object(inode_key(1), vec![valid(0xA1)]);
    let identity = ChunkRef {
        placement: Vec::new(),
        ..valid(0xA2)
    };
    meta.commit_object(inode_key(2), vec![identity]);

    let report = run(&meta, &Disk::holding(&[0xA1, 0xA2]))
        .await
        .expect("the pass runs");

    let expected = RestoreReport {
        fence_generation: report.fence_generation,
        ..Default::default()
    };
    assert_eq!(report, expected);
    assert!(report.is_clean() && !report.needs_human(), "{report:?}");
    assert!(events("malformed-placement").is_empty());
    assert!(events("malformed-placement-seen").is_empty());
}
