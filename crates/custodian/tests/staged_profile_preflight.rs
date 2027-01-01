//! Issue #806 — GC and the post-restore pass compare the stored `mpuctl` budget profile with the
//! custodian's own **before** they build the staged reference set
//! (`docs/design/proposals/draft/0016-multipart-commit-protocol.md`, decision 6 and X99).
//!
//! - **Mismatch**: both passes refuse before any other read — no `mpu:` / `sidx:` / `part:` read,
//!   no write — reclaim and mark nothing, and name `mpuctl`: GC answers `Blocked` with
//!   `gc-profile-mismatch` on its audit seam, the restore pass names `mpuctl` in
//!   `RestoreReport::unresolvable`.
//! - **Control**: under a matching ledger, and under none, the same store is reclaimed and marked
//!   as it always was.
//!
//! Every leg drives the production passes over in-memory doubles in this file.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::ops::Bound;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, orphan_key, pending_key, PendingEntry};
use wyrd_core::multipart::{decode_admission_record, Budget, MPUCTL_KEY};
use wyrd_custodian::orphan_identity::{Marker, MARKER_KEY};
use wyrd_custodian::{
    reconcile_after_restore, reconcile_step, Custodian, ExpiredPendingPolicy, FencedZone,
    GcContext, Reconciled, RestoreReport,
};
use wyrd_traits::{
    page_cursor, page_limit, page_start, BoxError, ChunkId, ChunkStore, CommitOutcome, DServerId,
    FragmentId, Health, MetadataStore, PageStart, Result, ScanCapExceeded, ScanPage, WriteBatch,
    SCAN_CAP,
};

const GRACE: u64 = 50;
/// Past the expired lease (100) and the grace window.
const NOW: u64 = 10_000;
/// The chunk behind an expired `pending:` lease: GC's to reclaim.
const EXPIRED: ChunkId = 0xA1;
/// A chunk no record names: the post-restore pass's to mark.
const STRAY: ChunkId = 0xB2;

// ---- the metadata double ------------------------------------------------------------------------

/// An in-memory `MetadataStore` that records every key or prefix a pass reads and counts its
/// commits.
#[derive(Default)]
struct Meta {
    kv: Mutex<BTreeMap<Vec<u8>, Bytes>>,
    reads: Mutex<Vec<Vec<u8>>>,
    commits: Mutex<usize>,
}

impl Meta {
    fn seed(&self, key: impl Into<Vec<u8>>, value: impl Into<Bytes>) {
        self.kv.lock().unwrap().insert(key.into(), value.into());
    }

    fn holds(&self, key: &[u8]) -> bool {
        self.kv.lock().unwrap().contains_key(key)
    }

    fn read(&self, key: &[u8]) {
        self.reads.lock().unwrap().push(key.to_vec());
    }

    fn reads(&self) -> Vec<String> {
        let reads = self.reads.lock().unwrap();
        reads
            .iter()
            .map(|key| String::from_utf8_lossy(key).into_owned())
            .collect()
    }
}

#[async_trait]
impl MetadataStore for Meta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.read(key);
        Ok(self.kv.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.read(prefix);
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
        self.read(prefix);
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
        *self.commits.lock().unwrap() += 1;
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

#[derive(Default)]
struct Disk {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
}

impl Disk {
    fn place(&self, frag: FragmentId) {
        self.frags
            .lock()
            .unwrap()
            .insert(frag, Bytes::from_static(b"bytes"));
    }

    fn holds(&self, frag: FragmentId) -> bool {
        self.frags.lock().unwrap().contains_key(&frag)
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

// ---- the fixture --------------------------------------------------------------------------------

/// A legal profile that is not the shipped one.
fn other_profile() -> Budget {
    let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
    let profile: Budget = metadata::decode(json.as_bytes()).expect("a legal profile");
    assert_ne!(profile, Budget::shipped());
    profile
}

/// The `mpuctl` ledger a first Create under `profile` leaves, in the decoder's canonical spelling.
fn ledger(profile: &Budget) -> Bytes {
    let value = Bytes::from(format!(
        "{{\"count\":1,\"max_sessions\":{},\"profile\":{}}}",
        profile.max_sessions(),
        String::from_utf8(metadata::encode(profile).to_vec()).unwrap(),
    ));
    let decoded = decode_admission_record(&value).expect("a ledger the custodian can decode");
    assert_eq!(decoded.profile(), profile);
    value
}

/// A store with work for both passes: a fragment under an expired `pending:` lease on D server 0
/// (GC reclaims it under `Reclaim`) and a stray no record names on D server 1 (the post-restore
/// pass marks it). The orphan-identity gate is certified open, as on a store whose cleanup ran.
fn store(mpuctl: Option<&Budget>) -> (Meta, [Disk; 2]) {
    let meta = Meta::default();
    let marker = Marker::new(None, 0).expect("generation none is a marker's");
    meta.seed(MARKER_KEY.to_vec(), Bytes::from(marker.encode()));
    meta.seed(
        pending_key(EXPIRED),
        metadata::encode(&PendingEntry {
            lease_expiry_millis: 100,
            owner: None,
            staged: None,
        }),
    );
    if let Some(profile) = mpuctl {
        meta.seed(MPUCTL_KEY.to_vec(), ledger(profile));
    }
    let disks: [Disk; 2] = Default::default();
    disks[0].place(frag(EXPIRED));
    disks[1].place(frag(STRAY));
    (meta, disks)
}

fn ctx<'a>(meta: &'a Meta, fleet: &'a [(DServerId, &'a dyn ChunkStore)]) -> GcContext<'a> {
    GcContext {
        meta,
        fleet,
        grace_window_millis: GRACE,
        expired_pending: ExpiredPendingPolicy::Reclaim,
        observation_clock: None,
        profile: Budget::shipped(),
    }
}

/// One GC pass through the production control point, with its audit events.
async fn gc_pass(meta: &Meta, disks: &[Disk; 2]) -> (Reconciled, Vec<Vec<String>>) {
    let fleet: [(DServerId, &dyn ChunkStore); 2] = [(0, &disks[0]), (1, &disks[1])];
    let coord = MemCoordination::new();
    let leader = Custodian::elect(&coord, "zone-806").await.unwrap();
    let mut zone = FencedZone::new();
    zone.install(leader.leadership());
    let captured = Captured::default();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(Capture(captured.clone())),
    );
    let gc = ctx(meta, &fleet);
    let outcome = reconcile_step(&zone, &leader, Some(&gc), None, None, None, None, NOW)
        .await
        .expect("the GC pass runs");
    drop(guard);
    let events = captured.0.lock().unwrap().clone();
    (outcome, events)
}

async fn restore_pass(meta: &Meta, disks: &[Disk; 2]) -> RestoreReport {
    let fleet: [(DServerId, &dyn ChunkStore); 2] = [(0, &disks[0]), (1, &disks[1])];
    reconcile_after_restore(&ctx(meta, &fleet), NOW)
        .await
        .expect("the post-restore pass returns a report")
}

// ---- the audit seam -----------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Captured(std::sync::Arc<Mutex<Vec<Vec<String>>>>);

struct Capture(Captured);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != "wyrd.custodian.gc.audit" {
            return;
        }
        let mut fields = FieldText(Vec::new());
        event.record(&mut fields);
        (self.0).0.lock().unwrap().push(fields.0);
    }
}

struct FieldText(Vec<String>);

impl Visit for FieldText {
    fn record_str(&mut self, _field: &Field, value: &str) {
        self.0.push(value.to_owned());
    }

    fn record_debug(&mut self, _field: &Field, value: &dyn Debug) {
        self.0.push(format!("{value:?}"));
    }
}

// ---- the legs -----------------------------------------------------------------------------------

/// The refusal read `mpuctl` and nothing else, and wrote nothing.
fn assert_refused_before_any_staged_read(meta: &Meta) {
    assert_eq!(meta.reads(), ["mpuctl"], "the preflight is the only read");
    assert_eq!(
        *meta.commits.lock().unwrap(),
        0,
        "a refused pass writes nothing"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn gc_refuses_a_mismatching_profile_before_any_staged_read() {
    let (meta, disks) = store(Some(&other_profile()));

    let (outcome, events) = gc_pass(&meta, &disks).await;

    assert_eq!(outcome, Reconciled::Blocked);
    assert_refused_before_any_staged_read(&meta);
    assert!(disks[0].holds(frag(EXPIRED)), "nothing is reclaimed");
    assert!(
        meta.holds(&pending_key(EXPIRED)),
        "no lease is revoked or retired"
    );
    let named = events.iter().any(|fields| {
        fields.iter().any(|field| field == "gc-profile-mismatch")
            && fields.iter().any(|field| field == "mpuctl")
            && fields.iter().any(|field| field.contains("w_ref: 16"))
    });
    assert!(
        named,
        "the refusal names mpuctl and the stored profile: {events:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn gc_refuses_an_unreadable_ledger() {
    let (meta, disks) = store(None);
    meta.seed(MPUCTL_KEY.to_vec(), Bytes::from_static(b"{torn"));

    let (outcome, _) = gc_pass(&meta, &disks).await;

    assert_eq!(outcome, Reconciled::Blocked);
    assert_refused_before_any_staged_read(&meta);
    assert!(disks[0].holds(frag(EXPIRED)));
}

#[tokio::test(flavor = "current_thread")]
async fn restore_refuses_a_mismatching_profile_before_any_staged_read() {
    let (meta, disks) = store(Some(&other_profile()));

    let report = restore_pass(&meta, &disks).await;

    assert_eq!(report.unresolvable, ["mpuctl"]);
    assert!(report.needs_human() && !report.is_clean());
    assert!(!report.sessions_settled(), "no session was inspected");
    let refusal = report.profile_refusal.as_deref().unwrap_or_default();
    assert!(
        refusal.contains("w_ref: 16"),
        "the stored profile: {refusal}"
    );
    assert_eq!(report.stranded_marked, 0);
    assert_eq!(report.sessions_fenced, 0);
    assert_eq!(report.fence_generation, None, "no generation is opened");
    assert_refused_before_any_staged_read(&meta);
    assert!(
        !meta.holds(&orphan_key(1, frag(STRAY))),
        "nothing is marked"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_matching_or_absent_ledger_runs_both_passes() {
    for mpuctl in [Some(Budget::shipped()), None] {
        let (meta, disks) = store(mpuctl.as_ref());
        let (outcome, events) = gc_pass(&meta, &disks).await;
        assert_eq!(outcome, Reconciled::Changed, "{mpuctl:?}");
        assert!(
            !disks[0].holds(frag(EXPIRED)),
            "the expired lease's byte is reclaimed"
        );
        assert!(events
            .iter()
            .flatten()
            .all(|field| field != "gc-profile-mismatch"));
        let reads = meta.reads();
        assert_eq!(reads[0], "mpuctl", "the preflight reads first");
        assert!(
            reads.iter().any(|read| read == "mpu:"),
            "the staged set is built"
        );

        let (meta, disks) = store(mpuctl.as_ref());
        let report = restore_pass(&meta, &disks).await;
        assert!(report.unresolvable.is_empty(), "{mpuctl:?}: {report:?}");
        assert_eq!(report.profile_refusal, None);
        assert!(report.fence_generation.is_some());
        assert!(
            meta.holds(&orphan_key(1, frag(STRAY))),
            "the stray is marked"
        );
        assert_eq!(meta.reads()[0], "mpuctl", "the preflight reads first");
    }
}
