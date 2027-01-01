//! Unit tests of the orphan-identity cleanup (#1083): the legs that need this module's own types or
//! a window smaller than [`ORPHAN_WINDOW`] — the record codecs (W1), the gate, the bound on passes
//! to the marker at two namespace sizes (K3), bounded names and unbounded counts, read off the
//! real metrics exporter (K4) — on a pass a store fault ends too — the evidence one position
//! keeps (P2), a pass whose lap moved under it and one a fault interrupted (K2), a marker that
//! changed under a certifying pass, malformed ledger keys around a window's end (W2), a block or
//! an unreadable record met in an early window of a lap that ends windows later, and the
//! damage-only rules no production writer reaches: a
//! staged record, a committed map or an obligation naming a chunk whole (J4, J5, J6), a staged
//! namer past the per-position bound and one of another upload than the mark's own obligation's
//! (J6a), a stray key in an obligation's `seg:` range, a
//! session key that spells no upload, an own obligation that does not decode, and a fence record
//! that does not decode; then the pages inside one reading (a window's budget, a session's
//! `sidx:` and `part:` ranges, an obligation's `seg:` range), the rules for a mark whose own
//! obligation is absent or shared, and the drop batches' two budgets. Each drives the production
//! pass function ([`run`]) or the production reading ([`Reading`]) over a real metadata backend,
//! the in-memory redb store. The legs that need `reconcile_step` and the production multipart
//! writers are in `tests/orphan_identity_cleanup.rs`.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::prelude::*;
use wyrd_core::metadata::{encode_orphan_mark, InodeId, OrphanMark};
use wyrd_core::multipart::{
    retire_key, sidx_key, AttemptId, Digest, FenceGeneration, OwnedEntry, PartNumber, RetireMode,
    StagedPlacement,
};
use wyrd_core::write::{commit_create, commit_overwrite, intent, plan_write, release, WritePlan};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::ManualClock;

use super::*;

/// The instant every pass here reads.
const NOW: u64 = 50_000_000;
/// Two data fragments and one parity, on servers `0, 1, 2`.
const RS21: metadata::EcScheme = metadata::EcScheme::ReedSolomon { k: 2, m: 1 };

fn backend() -> RedbMetadataStore {
    RedbMetadataStore::in_memory().unwrap()
}

/// A backend whose pages hold at most `cap` rows, whatever a caller asks for.
fn capped(cap: usize) -> RedbMetadataStore {
    RedbMetadataStore::in_memory().unwrap().with_scan_cap(cap)
}

async fn put(meta: &dyn MetadataStore, key: Vec<u8>, value: impl Into<Bytes>) {
    let landed = meta
        .commit(WriteBatch::new().put(key, value.into()))
        .await
        .unwrap();
    assert_eq!(landed, CommitOutcome::Committed);
}

async fn delete(meta: &dyn MetadataStore, key: Vec<u8>) {
    let landed = meta.commit(WriteBatch::new().delete(key)).await.unwrap();
    assert_eq!(landed, CommitOutcome::Committed);
}

fn legacy(at: u64) -> Bytes {
    encode_orphan_mark(&OrphanMark::legacy(at))
}

fn at(dserver: DServerId, chunk: ChunkId, index: u16) -> Position {
    (dserver, FragmentId { chunk, index })
}

fn mark_key((dserver, frag): Position) -> Vec<u8> {
    orphan_key(dserver, frag)
}

/// One RS(2,1) chunk with id `id`, on servers `0, 1, 2`.
fn plan(id: ChunkId) -> WritePlan {
    plan_write(b"abcd", 4, RS21, || id).unwrap()
}

/// Create `name` under the root as `inode`, through the production write path's metadata phases.
async fn create(meta: &RedbMetadataStore, name: &str, inode: InodeId, chunk: ChunkId) {
    create_on(meta, name, inode, chunk, [0, 1, 2]).await;
}

/// [`create`], with the chunk's fragments on `servers`, in index order.
async fn create_on(
    meta: &RedbMetadataStore,
    name: &str,
    inode: InodeId,
    chunk: ChunkId,
    servers: [DServerId; 3],
) {
    let mut plan = plan(chunk);
    plan.chunks[0].placement = servers.to_vec();
    intent(meta, &plan, NOW + 60_000).await.unwrap();
    let landed = commit_create(meta, None, 0, name, inode, &plan, NOW)
        .await
        .unwrap();
    assert_eq!(landed, CommitOutcome::Committed, "{name}");
    release(meta, &plan).await.unwrap();
}

/// Overwrite `inode` in place with one chunk `chunk`: the production overwrite, which marks every
/// fragment of the prior map in the batch that replaces it.
async fn overwrite(meta: &RedbMetadataStore, inode: InodeId, chunk: ChunkId) {
    let prior: InodeRecord = metadata::decode(
        &meta
            .get(&metadata::inode_key(inode))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let plan = plan(chunk);
    intent(meta, &plan, NOW + 60_000).await.unwrap();
    let landed = commit_overwrite(meta, None, inode, &prior, &plan, NOW)
        .await
        .unwrap();
    assert_eq!(landed, CommitOutcome::Committed);
    release(meta, &plan).await.unwrap();
}

/// One cleanup pass with a window of `window`, at [`NOW`] on a clock reading [`NOW`].
async fn pass(meta: &dyn MetadataStore, window: usize) -> Pass {
    run(meta, &ManualClock::new(NOW), NOW, window)
        .await
        .unwrap()
}

async fn marker(meta: &dyn MetadataStore) -> Option<Marker> {
    let stored = meta.get(MARKER_KEY).await.unwrap()?;
    Some(Marker::decode(&stored).expect("a marker the gate reads"))
}

async fn lap(meta: &dyn MetadataStore) -> Option<Lap> {
    let stored = meta.get(LAP_KEY).await.unwrap()?;
    Some(Lap::decode(&stored).expect("a lap record a pass reads"))
}

// ───────────────────────────── the records (W1) ─────────────────────────────

/// The marker decodes exactly what it encodes, and nothing else: no other spelling of a valid
/// marker, no generation 0, no field missing, added or reordered.
#[test]
fn a_marker_decodes_exactly_what_it_encodes() {
    for (fence, certified) in [(None, 0), (Some(1), 7), (Some(u64::MAX), u64::MAX)] {
        let marker = Marker::new(fence, certified).unwrap();
        assert_eq!(Marker::decode(&marker.encode()), Some(marker));
        assert_eq!(marker.fence_generation(), fence);
        assert_eq!(marker.certified_at_millis(), certified);
    }
    assert_eq!(
        Marker::new(Some(0), 1),
        None,
        "no fence record holds generation 0"
    );
    for refused in [
        "",
        "fence=none",
        "certified_at=1",
        "fence=0 certified_at=1",
        "fence=01 certified_at=1",
        "fence=+1 certified_at=1",
        "fence=none certified_at=01",
        "fence=none certified_at=+1",
        "fence=none certified_at=-1",
        "fence=none  certified_at=1",
        "fence=none certified_at=1 ",
        " fence=none certified_at=1",
        "certified_at=1 fence=none",
        "fence=none certified_at=1 fence=none",
        "fence=None certified_at=1",
        "fence=none certified_at=18446744073709551616",
        r#"{"fence":null,"certified_at":1}"#,
    ] {
        assert_eq!(Marker::decode(refused.as_bytes()), None, "{refused:?}");
    }
    assert_eq!(Marker::decode(b"fence=none certified_at=1\xff"), None);
}

/// (W1) The lap record decodes exactly what it encodes, and its position only as a canonical
/// `orphan_key` position: every other spelling — iteration 2's JSON, the hex of `orphan:~`, a raw
/// `orphan:` key, a truncated or over-long position, a leading zero, an out-of-range field — and
/// every state the walk cannot be in (an unclean lap at the head) is no lap record at all. So is
/// an incarnation spelled any way but its 16 lowercase hex digits — iteration 4's `started=`
/// instant included. Each refused spelling carries every other field well-formed, so it is refused
/// for its own fault.
#[test]
fn a_lap_record_decodes_exactly_and_only_a_canonical_position() {
    for lap in [
        Lap::begin(None, 0),
        Lap::begin(Some(9), u64::MAX),
        Lap::begin(Some(1), incarnation()),
        Lap {
            fence_generation: None,
            incarnation: 7,
            clean: true,
            after: Some(at(0, 0, 0)),
        },
        Lap {
            fence_generation: Some(3),
            incarnation: 0x00ab_cdef_0123_4567,
            clean: false,
            after: Some(at(u64::MAX, u128::MAX, u16::MAX)),
        },
    ] {
        let bytes = lap.encode();
        assert_eq!(Lap::decode(&bytes), Some(lap));
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            text.contains(&format!(" lap={:016x} ", lap.incarnation)),
            "the incarnation as 16 lowercase hex digits: {text}"
        );
        let after = text.rsplit_once("after=").unwrap().1;
        match lap.after {
            // The position re-spelled as a key is the key `orphan_key` spells.
            Some((dserver, frag)) => assert_eq!(
                orphan_key(dserver, frag),
                format!("orphan:{after}").into_bytes()
            ),
            None => assert_eq!(after, "head"),
        }
    }
    assert_eq!(
        Lap::decode(b"fence=none lap=0000000000000001 clean=yes after=1:2:3"),
        Some(Lap {
            fence_generation: None,
            incarnation: 1,
            clean: true,
            after: Some(at(1, 2, 3)),
        }),
        "the well-formed spelling every refused one below departs from"
    );
    for refused in [
        r#"{"after":"ff"}"#,
        r#"{"after":"6f727068616e3a7e"}"#,
        "fence=none lap=0000000000000001 clean=yes after=6f727068616e3a7e",
        "fence=none lap=0000000000000001 clean=yes after=orphan:~",
        "fence=none lap=0000000000000001 clean=yes after=orphan:1:2:3",
        "fence=none lap=0000000000000001 clean=yes after=~",
        "fence=none lap=0000000000000001 clean=yes after=",
        "fence=none lap=0000000000000001 clean=yes after=1",
        "fence=none lap=0000000000000001 clean=yes after=1:2",
        "fence=none lap=0000000000000001 clean=yes after=1:2:3:4",
        "fence=none lap=0000000000000001 clean=yes after=01:2:3",
        "fence=none lap=0000000000000001 clean=yes after=1:02:3",
        "fence=none lap=0000000000000001 clean=yes after=1:2:03",
        "fence=none lap=0000000000000001 clean=yes after=+1:2:3",
        "fence=none lap=0000000000000001 clean=yes after=1:2:65536",
        "fence=none lap=0000000000000001 clean=yes after=18446744073709551616:2:3",
        "fence=none lap=0000000000000001 clean=yes after=1:340282366920938463463374607431768211456:3",
        "fence=none lap=0000000000000001 clean=yes after=Head",
        "fence=none lap=0000000000000001 clean=yes after=head:1:2:3",
        "fence=none lap=0000000000000001 clean=no after=head",
        "fence=0 lap=0000000000000001 clean=yes after=1:2:3",
        "fence=none lap= clean=yes after=1:2:3",
        "fence=none lap=1 clean=yes after=1:2:3",
        "fence=none lap=000000000000001 clean=yes after=1:2:3",
        "fence=none lap=00000000000000001 clean=yes after=1:2:3",
        "fence=none lap=+000000000000001 clean=yes after=1:2:3",
        "fence=none lap=-000000000000001 clean=yes after=1:2:3",
        "fence=none lap=0x00000000000001 clean=yes after=1:2:3",
        "fence=none lap=000000000000000A clean=yes after=1:2:3",
        "fence=none lap=000000000000000g clean=yes after=1:2:3",
        "fence=none lap=00000000 00000001 clean=yes after=1:2:3",
        "fence=none started=1 clean=yes after=1:2:3",
        "fence=none started=1 lap=0000000000000001 clean=yes after=1:2:3",
        "fence=none lap=0000000000000001 clean=maybe after=1:2:3",
        "fence=none lap=0000000000000001 clean=yes",
        "fence=none lap=0000000000000001 after=1:2:3",
        "fence=none clean=yes after=1:2:3",
        "lap=0000000000000001 fence=none clean=yes after=1:2:3",
        "fence=none lap=0000000000000001 clean=yes after=1:2:3 after=1:2:4",
        "fence=none lap=0000000000000001 clean=yes after=1:2:3 ",
    ] {
        assert_eq!(Lap::decode(refused.as_bytes()), None, "{refused:?}");
    }
    for refused in [
        &b"fence=none lap=0000000000000001 clean=yes after=orphan:\xff"[..],
        b"fence=none lap=0000000000000001 clean=yes after=\xff",
        b"\xff",
    ] {
        assert_eq!(Lap::decode(refused), None, "{refused:?}");
    }
}

/// The field parsers refuse every non-canonical spelling **themselves**: a sign, a leading zero,
/// another width, a value out of range. Each record decoder also closes with
/// `encode(decode(x)) == x`, so through a decoder these spellings are refused twice; this pins the
/// first refusal on its own, so that neither rests on the other and no sign ever reaches a
/// `from_str` or a radix parse, both of which accept `+`.
#[test]
fn the_field_parsers_refuse_every_non_canonical_spelling_themselves() {
    for (text, value) in [
        ("0", 0),
        ("7", 7),
        ("10", 10),
        ("18446744073709551615", u64::MAX),
    ] {
        assert_eq!(canonical::<u64>(text), Some(value), "{text:?}");
    }
    for refused in [
        "",
        "+1",
        "-1",
        "+0",
        "01",
        "00",
        " 1",
        "1 ",
        "1_0",
        "0x1",
        "one",
        "18446744073709551616",
    ] {
        assert_eq!(canonical::<u64>(refused), None, "{refused:?}");
    }
    assert_eq!(canonical::<u16>("65535"), Some(u16::MAX));
    assert_eq!(canonical::<u16>("65536"), None, "out of the field's range");

    assert_eq!(parse_fence("none"), Some(None));
    assert_eq!(parse_fence("1"), Some(Some(1)));
    for refused in ["", "0", "+1", "01", "None", "none ", "-1"] {
        assert_eq!(parse_fence(refused), None, "{refused:?}");
    }

    assert_eq!(parse_incarnation("0000000000000000"), Some(0));
    assert_eq!(parse_incarnation("00000000000000ff"), Some(0xff));
    assert_eq!(parse_incarnation("ffffffffffffffff"), Some(u64::MAX));
    for refused in [
        "",
        "1",
        "ff",
        "000000000000000",
        "00000000000000000",
        "+000000000000001",
        "-000000000000001",
        "0x00000000000001",
        "000000000000000A",
        "000000000000000g",
        "00000000 0000001",
    ] {
        assert_eq!(parse_incarnation(refused), None, "{refused:?}");
    }
}

/// (W1) A stored lap record the walk could not have written restarts the lap from the head, so a
/// position spelled to sort past the ledger's marks cannot carry a lap past them: a stale mark at
/// the head, on a chunk a malformed committed placement names whole (a block), is reached and
/// judged on every such value, and no marker is written while it stands.
#[tokio::test]
async fn w1_a_lap_record_the_walk_could_not_have_written_restarts_the_lap() {
    for stored in [
        &br#"{"after":"ff"}"#[..],
        b"fence=none lap=0000000000000001 clean=yes after=6f727068616e3a7e",
        b"fence=none lap=0000000000000001 clean=yes after=orphan:~",
        b"fence=none lap=0000000000000001 clean=yes after=orphan:\xff",
        b"fence=none lap=0000000000000001 clean=yes after=99999999",
        b"fence=none lap=0000000000000001 clean=yes after=99999999:0:0:0",
        b"fence=none lap=0000000000000001 clean=yes after=099999999:0:0",
        b"fence=7 lap=0000000000000001 clean=yes after=99999999:0:0",
        b"fence=none lap=0000000000000001 clean=sure after=99999999:0:0",
        b"fence=none lap=0000000000000001 clean=no after=head",
        b"fence=none clean=yes after=99999999:0:0",
        b"fence=none lap=1 clean=yes after=99999999:0:0",
        b"fence=none started=1 clean=yes after=99999999:0:0",
    ] {
        let meta = backend();
        // A committed object, one of whose fragments carries a stale mark; and a malformed
        // committed placement naming that chunk whole — a block, whatever the lap's position.
        create(&meta, "held", 10, 7_000).await;
        let wrong = InodeRecord {
            size: 4,
            version: 1,
            state: InodeState::Committed,
            chunk_map: vec![ChunkRef {
                id: 7_000,
                scheme: RS21,
                len: 4,
                placement: vec![0, 1],
            }]
            .into(),
            ..Default::default()
        };
        put(&meta, metadata::inode_key(11), metadata::encode(&wrong)).await;
        put(&meta, mark_key(at(0, 7_000, 0)), legacy(1_000)).await;
        put(&meta, LAP_KEY.to_vec(), stored.to_vec()).await;

        let done = pass(&meta, 8).await;
        assert!(done.restarted, "{:?} restarts the lap", object_name(stored));
        assert_eq!(
            done.outcome,
            Reconciled::Blocked,
            "{:?}",
            object_name(stored)
        );
        assert!(!done.certified);
        assert_eq!(marker(&meta).await, None, "{:?}", object_name(stored));
        assert_eq!(
            meta.get(&mark_key(at(0, 7_000, 0))).await.unwrap(),
            Some(legacy(1_000)),
            "the stale mark is left in place"
        );
    }
}

// ─────────────────────────────── the gate ───────────────────────────────

/// The gate opens only on a marker that decodes exactly and names the fence generation current
/// now, and only from one grace window after it certified; a restore's new generation closes it
/// until a marker for that generation is written.
#[tokio::test]
async fn the_gate_opens_only_on_a_current_marker_one_grace_after_it_certified() {
    let meta = backend();
    let grace = 10;
    assert!(
        !gate_open(&meta, u64::MAX, grace).await.unwrap(),
        "no marker"
    );

    let none = Marker::new(None, NOW).unwrap();
    put(&meta, MARKER_KEY.to_vec(), none.encode()).await;
    assert!(!gate_open(&meta, NOW, grace).await.unwrap());
    assert!(!gate_open(&meta, NOW + grace - 1, grace).await.unwrap());
    assert!(gate_open(&meta, NOW + grace, grace).await.unwrap());

    let first = FenceGeneration::next(None).unwrap();
    put(&meta, MPUFENCE_KEY.to_vec(), metadata::encode(&first)).await;
    assert!(
        !gate_open(&meta, u64::MAX, grace).await.unwrap(),
        "a marker of the generation before the restore"
    );
    let current = Marker::new(Some(first.generation()), NOW).unwrap();
    put(&meta, MARKER_KEY.to_vec(), current.encode()).await;
    assert!(gate_open(&meta, NOW + grace, grace).await.unwrap());

    put(&meta, MPUFENCE_KEY.to_vec(), b"not a fence".to_vec()).await;
    assert!(
        !gate_open(&meta, u64::MAX, grace).await.unwrap(),
        "a fence record that does not decode"
    );
    let second = FenceGeneration::next(Some(&first)).unwrap();
    put(&meta, MPUFENCE_KEY.to_vec(), metadata::encode(&second)).await;
    assert!(!gate_open(&meta, u64::MAX, grace).await.unwrap());

    put(
        &meta,
        MARKER_KEY.to_vec(),
        format!("fence={} certified_at=0{NOW}", second.generation()).into_bytes(),
    )
    .await;
    assert!(
        !gate_open(&meta, u64::MAX, grace).await.unwrap(),
        "a marker that does not decode exactly"
    );
}

// ─────────────────────────────── (K2) ───────────────────────────────

/// A store whose next lap-state or marker commit first lets another whole pass run over the inner
/// store — a second pass between this pass's read of the lap record and its commit — and which can
/// fault one read range.
struct Interleaved {
    inner: RedbMetadataStore,
    second_pass: AtomicBool,
    window: usize,
    faulting: Mutex<Option<Vec<u8>>>,
}

#[async_trait]
impl MetadataStore for Interleaved {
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
        if self.faulting.lock().unwrap().as_deref() == Some(prefix) {
            return Err(BoxError::from("injected: the range read failed"));
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let moves_the_lap = batch
            .puts
            .iter()
            .map(|(key, _)| key)
            .chain(&batch.deletes)
            .any(|key| key.as_slice() == LAP_KEY || key.as_slice() == MARKER_KEY);
        if moves_the_lap && self.second_pass.swap(false, Ordering::SeqCst) {
            let second = pass(&self.inner, self.window).await;
            assert!(!second.lap_lost, "the second pass's own write lands");
        }
        self.inner.commit(batch).await
    }
}

/// (K2) A pass whose lap state moved under it — a second pass ran between its read of the lap
/// record and its commit — writes nothing: not the lap state, and not the marker. And a pass a
/// store fault interrupts mid-way writes no marker and leaves the lap where it was.
#[tokio::test]
async fn k2_an_interrupted_pass_and_one_whose_lap_moved_write_nothing() {
    let store = Interleaved {
        inner: backend(),
        second_pass: AtomicBool::new(false),
        window: 2,
        faulting: Mutex::new(None),
    };
    for chunk in 0..5 {
        put(&store.inner, mark_key(at(0, 100 + chunk, 0)), legacy(1)).await;
    }
    let first = pass(&store, 2).await;
    assert_eq!(first.outcome, Reconciled::Partial);
    let before = lap(&store).await.expect("the lap is under way");
    assert_eq!(before.after, Some(at(0, 101, 0)));

    // Interrupted: the committed reading faults after the window was read.
    *store.faulting.lock().unwrap() = Some(b"inode:".to_vec());
    let lap_bytes = store.get(LAP_KEY).await.unwrap();
    let fault = run(&store, &ManualClock::new(NOW), NOW, 2).await;
    assert!(fault.is_err(), "the fault ends the pass with its error");
    assert_eq!(
        store.get(LAP_KEY).await.unwrap(),
        lap_bytes,
        "the lap did not move"
    );
    assert_eq!(marker(&store).await, None);
    *store.faulting.lock().unwrap() = None;

    // Raced: a second pass moves the lap between this pass's reads and its commit.
    store.second_pass.store(true, Ordering::SeqCst);
    let raced = pass(&store, 2).await;
    assert!(
        raced.lap_lost,
        "the raced pass's write lost its precondition"
    );
    let after = lap(&store).await.expect("the second pass's lap");
    assert_eq!(
        after.after,
        Some(at(0, 103, 0)),
        "the lap is where the second pass left it, not one window further"
    );
    assert_eq!(marker(&store).await, None);

    // The same race on the certifying pass: the second pass certifies, and the first writes
    // nothing over it.
    store.second_pass.store(true, Ordering::SeqCst);
    let raced = pass(&store, 2).await;
    assert!(raced.lap_lost && !raced.certified);
    assert!(marker(&store).await.is_some(), "the second pass's marker");

    // The same race at a lap's beginning: a second pass begins a lap and walks its first window
    // between this pass's read of the absent lap record and its own begin commit. This pass
    // writes nothing — no lap record, no drop — and the lap is where the second pass left it.
    let store = Interleaved {
        inner: backend(),
        second_pass: AtomicBool::new(true),
        window: 2,
        faulting: Mutex::new(None),
    };
    for chunk in 0..3 {
        put(&store.inner, mark_key(at(0, 200 + chunk, 0)), legacy(1)).await;
    }
    let raced = pass(&store, 2).await;
    assert!(
        raced.lap_lost,
        "the raced pass's begin lost its precondition"
    );
    assert_eq!((raced.dropped, raced.certified), (0, false));
    assert_eq!(
        lap(&store).await.expect("the second pass's lap").after,
        Some(at(0, 201, 0)),
        "the lap is where the second pass left it"
    );
}

// ─────────────────────────────── (K3) ───────────────────────────────

/// The window K3 drives, lowered from [`ORPHAN_WINDOW`] so a lap spans several windows on a
/// fixture a unit test can build: the production pass function is the same at any window.
const K3_WINDOW: usize = 16;
/// The backend's page cap in K3: every class reading is several pages.
const K3_CAP: usize = 8;
/// The stale ledger K3 starts from.
const K3_LEDGER: usize = 40;
/// Marks one pass's writers add: an inline delete and an overwrite, three positions each.
const K3_ADDED: usize = 6;
/// The documented bound on passes to the marker, `⌈L / (W − a)⌉ + 1`.
const K3_BOUND: usize = K3_LEDGER.div_ceil(K3_WINDOW - K3_ADDED) + 1;
/// The bound if the marks added during the lap cost nothing, `⌈L / W⌉ + 1`: too few passes for a
/// lap whose writers keep marking ahead of it.
const K3_BOUND_WITHOUT_ADDED: usize = K3_LEDGER.div_ceil(K3_WINDOW) + 1;

/// The servers of the two chunks whose marks round `round` adds. A ledger key sorts as text by its
/// server first, so each round's three servers sort after the stale marks' (`0` to `2`) and after
/// every earlier round's: `30, 31, 32`, then `40, 41, 42`, up to `70, 71, 72`. The walk cannot have
/// passed any of them before the round's marks land. An object no round touches stays on
/// `0, 1, 2`.
fn k3_servers(round: u64) -> [DServerId; 3] {
    if (1..=K3_BOUND as u64).contains(&round) {
        let first = 10 * (round + 2);
        [first, first + 1, first + 2]
    } else {
        [0, 1, 2]
    }
}

/// Every key of the orphan ledger, in the walk's order.
async fn ledger_keys(meta: &dyn MetadataStore) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    let mut after = None;
    loop {
        let (page, next) = meta
            .scan_page(ORPHAN_PREFIX, after.as_deref(), K3_CAP)
            .await
            .unwrap();
        keys.extend(page.into_iter().map(|(key, _)| key));
        if next.is_none() {
            return keys;
        }
        after = next;
    }
}

/// Passes to the marker over a namespace of `objects` committed objects and a ledger of
/// [`K3_LEDGER`] stale marks, an inline delete and an overwrite landing before every pass — all
/// [`K3_ADDED`] of their marks ahead of the lap's stored position, checked on every pass.
async fn passes_to_the_marker(objects: u64) -> usize {
    let meta = capped(K3_CAP);
    for n in 0..objects {
        create_on(
            &meta,
            &format!("kept-{n}"),
            1_000 + n,
            1_000_000 + u128::from(n),
            k3_servers(n),
        )
        .await;
    }
    for n in 0..20 {
        create_on(
            &meta,
            &format!("doomed-{n}"),
            5_000 + n,
            5_000_000 + u128::from(n),
            k3_servers(n),
        )
        .await;
    }
    for n in 0..K3_LEDGER as u64 {
        let chunk = 9_000_000 + u128::from(n);
        put(&meta, mark_key(at(n % 3, chunk, (n % 3) as u16)), legacy(1)).await;
    }
    for passes in 1..=K3_BOUND {
        let n = passes as u64;
        let before = ledger_keys(&meta).await;
        let unlinked = metadata::unlink(&meta, None, 0, &format!("doomed-{n}"), NOW)
            .await
            .unwrap()
            .expect("the object existed");
        assert_eq!(unlinked.outcome, CommitOutcome::Committed);
        overwrite(&meta, 1_000 + n, 2_000_000 + u128::from(n)).await;
        // Where this pass's window starts: after the stored position, or at the ledger's head.
        let position = lap(&meta)
            .await
            .and_then(|lap| lap.after)
            .map_or_else(|| ORPHAN_PREFIX.to_vec(), mark_key);
        let ahead = ledger_keys(&meta)
            .await
            .into_iter()
            .filter(|key| !before.contains(key) && *key > position)
            .count();
        assert_eq!(
            ahead, K3_ADDED,
            "marks added ahead of the lap before pass {passes} over {objects} objects"
        );
        let done = pass(&meta, K3_WINDOW).await;
        assert_ne!(done.outcome, Reconciled::Blocked, "{:?}", done.diagnostics);
        if done.certified {
            return passes;
        }
    }
    panic!("no marker within {K3_BOUND} passes over {objects} objects")
}

/// (K3) The lap finishes in at most `⌈L / (W − a)⌉ + 1` passes — here `⌈40 / 10⌉ + 1 = 5` — with
/// committed inodes past the backend's page cap, a ledger longer than one window, and an inline
/// delete and an overwrite adding all their marks ahead of the lap before every pass; and in the
/// **same** number of passes over a namespace with four times the committed objects. Those marks
/// cost the lap a pass: it does not finish within `⌈L / W⌉ + 1 = 4`, the bound that ignores them.
#[tokio::test]
async fn k3_the_lap_ends_in_bounded_passes_whatever_the_namespace() {
    let small = passes_to_the_marker(12).await;
    let large = passes_to_the_marker(48).await;
    for passes in [small, large] {
        assert!(passes <= K3_BOUND, "{passes} passes");
        assert!(
            passes > K3_BOUND_WITHOUT_ADDED,
            "the marks added ahead of the lap cost it no pass: {passes} passes"
        );
    }
    assert_eq!(small, large, "the namespace's size costs no pass");
}

// ─────────────────────────────── (K4) ───────────────────────────────

/// What `work` left on the Prometheus surface: it runs under a subscriber carrying the real metrics
/// bridge (`DurabilityTelemetry`, the one `wyrd custodian` installs), and the surface is gathered
/// once it has ended — what an operator's scrape reads after that pass.
async fn exported<T>(work: impl Future<Output = T>) -> (T, String) {
    let telemetry = crate::DurabilityTelemetry::new(crate::ExporterConfig::Prometheus).unwrap();
    let bridge = Dispatch::new(tracing_subscriber::registry().with(telemetry.metrics_layer()));
    // A second dispatcher stays registered while the work runs. With one alone, `tracing` settles
    // a callsite's interest by the default of whichever thread reaches it first, and a parallel
    // test's thread — which has none — would switch the counters' callsites off for this one too.
    let _second = Dispatch::new(tracing_subscriber::registry());
    let done = work.with_subscriber(bridge).await;
    telemetry.flush().unwrap();
    (done, telemetry.gather_prometheus().unwrap())
}

/// Counter `name` as read off the Prometheus surface `exposed`: the sum of its samples, or of
/// those labelled with `cause` when one is given. The exporter suffixes a counter `_total`; one
/// never emitted has no sample and reads 0.
fn counter(exposed: &str, name: &str, cause: Option<Cause>) -> u64 {
    let label = cause.map(|cause| format!("cause=\"{}\"", cause.name()));
    exposed
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let (key, value) = line.rsplit_once(' ')?;
            let metric = key.split('{').next()?;
            let ours = metric.strip_suffix("_total").unwrap_or(metric) == name
                && label.as_ref().is_none_or(|label| key.contains(label));
            ours.then(|| value.parse::<f64>().expect("a sample's value") as u64)
        })
        .sum()
}

/// (K4) Forty unreadable records cost one pass forty counts and [`NAMED_PER_PASS`] names, never
/// forty audit lines; and the pass is blocked, writing no marker.
///
/// **The counters are not bounded by the names.** Read back off the Prometheus surface, the block
/// counter holds all forty unreadable records, not the fifteen of them that were named, and a
/// cause first met after the names ran out — a stale mark a staged record names, judged once
/// every class is read — holds its one. Iteration 6 counted a record only when it named it:
/// sixteen for this pass, and no sample at all for the later cause. A ledger key no writer spells
/// blocks nothing: it is named and counted, on a counter of its own. The surface is read while
/// the pass's result is still held, so the counts are there once the pass has ended, not only
/// once its result is dropped.
#[tokio::test]
async fn k4_diagnostics_are_counted_and_a_bounded_number_named() {
    let meta = backend();
    for n in 0..40 {
        put(
            &meta,
            metadata::inode_key(100 + n),
            b"not an inode".to_vec(),
        )
        .await;
    }
    // Met first, in the window: a ledger key no writer spells. Met last, when the window's marks
    // are judged: a stale mark an unpublished part's record names.
    let malformed = b"orphan:0:5:0~".to_vec();
    put(&meta, malformed.clone(), legacy(1)).await;
    staged_namer(&meta, 1, 1, 77).await;
    put(&meta, mark_key(at(0, 77, 0)), legacy(1)).await;

    let (done, exposed) = exported(pass(&meta, 8)).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.counted,
        BTreeMap::from([
            (Cause::StagedNamed, 1),
            (Cause::UnreadableRecord, 40),
            (Cause::MalformedKey, 1),
        ])
    );
    let named = &done.diagnostics.named;
    assert_eq!(named.len(), NAMED_PER_PASS);
    assert_eq!(NAMED_PER_PASS, 16, "the stated bound");
    assert_eq!(named[0], (Cause::MalformedKey, malformed));
    assert!(
        named[1..]
            .iter()
            .all(|(cause, _)| *cause == Cause::UnreadableRecord),
        "the staged block was met after the names ran out: {named:?}"
    );

    let blocks = |cause| counter(&exposed, "orphan_identity_blocks", cause);
    assert_eq!(
        blocks(Some(Cause::UnreadableRecord)),
        40,
        "every unreadable record, named or not: {exposed}"
    );
    assert_eq!(
        blocks(Some(Cause::StagedNamed)),
        1,
        "a cause first met after the names ran out: {exposed}"
    );
    assert_eq!(blocks(None), 41, "blocks, and nothing else: {exposed}");
    assert_eq!(
        counter(&exposed, "orphan_identity_malformed_keys", None),
        1,
        "{exposed}"
    );
    assert_eq!(marker(&meta).await, None);
}

/// A pass that a store fault ends exports what it had counted. Twenty unreadable inodes are met
/// in the committed reading; the obligation reading after it faults, and the pass returns that
/// error from the middle of its reads, never reaching the end where a pass that completes
/// exports its counts. The block counter holds all twenty all the same — more than one pass
/// names — so the counters do not read zero for exactly the passes that met damage and failed.
/// The same store without the fault exports the same twenty **once**: the pass's result is
/// dropped before the surface is read, and the drop exports nothing a second time.
#[tokio::test]
async fn a_pass_a_store_fault_ends_still_exports_what_it_counted() {
    let store = Interleaved {
        inner: backend(),
        second_pass: AtomicBool::new(false),
        window: 8,
        faulting: Mutex::new(Some(RETIRE_BYTES_PREFIX.to_vec())),
    };
    for n in 0..20 {
        put(
            &store.inner,
            metadata::inode_key(100 + n),
            b"not an inode".to_vec(),
        )
        .await;
    }
    let unreadable = |exposed: &str| {
        counter(
            exposed,
            "orphan_identity_blocks",
            Some(Cause::UnreadableRecord),
        )
    };

    let (fault, exposed) = exported(async {
        run(&store, &ManualClock::new(NOW), NOW, 8)
            .await
            .map(|pass| pass.outcome)
    })
    .await;
    assert!(
        fault.is_err(),
        "the fault ends the pass with its error: {fault:?}"
    );
    assert_eq!(unreadable(&exposed), 20, "{exposed}");

    *store.faulting.lock().unwrap() = None;
    let (outcome, exposed) = exported(async { pass(&store, 8).await.outcome }).await;
    assert_eq!(outcome, Reconciled::Blocked);
    assert_eq!(unreadable(&exposed), 20, "once, not twice: {exposed}");
}

// ─────────────────────────────── (P2) ───────────────────────────────

/// One pass's whole reading over `meta` with a window of [`P2_WINDOW`] marks: the window, then
/// every class, through the production readers [`run`] calls.
async fn read_all(meta: &dyn MetadataStore) -> Reading {
    let mut diagnostics = Diagnostics::default();
    let mut reading = Reading::default();
    reading
        .read_window(meta, None, P2_WINDOW, &mut diagnostics)
        .await
        .unwrap();
    reading.read_staged(meta, &mut diagnostics).await.unwrap();
    reading
        .read_committed(meta, &mut diagnostics)
        .await
        .unwrap();
    reading
        .read_obligations(meta, &mut diagnostics)
        .await
        .unwrap();
    reading
}

/// The window P2's readings take: a fixed, tiny window, so whatever grows with a class's size
/// shows against it.
const P2_WINDOW: usize = 8;

fn upload(n: u64) -> UploadId {
    UploadId::new(format!("{n:032x}")).unwrap()
}

/// A record's encoded bytes as the JSON text they are.
fn json(encoded: Bytes) -> String {
    String::from_utf8(encoded.to_vec()).unwrap()
}

/// A per-part `{chunks}` obligation of upload `n` over `chunks`, as the part commit installs one:
/// its key, its value and the token its own marks name.
fn chunks_obligation(n: u64, chunks: &[ChunkRef]) -> (Vec<u8>, Vec<u8>, RetireToken) {
    let token = RetireToken::Session {
        upload_id: upload(n),
        epoch: 0,
        part: Some((
            PartNumber::new(1).unwrap(),
            AttemptId::new(format!("{:032x}", 0xa77e_0000_u64 + n)).unwrap(),
        )),
    };
    let key = retire_key(RetireMode::Bytes, &token);
    let value = format!(
        "{{\"chunks\":{}}}",
        json(metadata::encode(&chunks.to_vec()))
    );
    decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
    (key, value.into_bytes(), token)
}

/// A session-scoped obligation of upload `n` at `epoch` owing `value`: its key, its value and
/// the token its own marks name.
fn session_obligation(n: u64, epoch: u64, value: &str) -> (Vec<u8>, Vec<u8>, RetireToken) {
    let token = RetireToken::Session {
        upload_id: upload(n),
        epoch,
        part: None,
    };
    let key = retire_key(RetireMode::Bytes, &token);
    decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
    (key, value.as_bytes().to_vec(), token)
}

/// A superseded **flat** generation's obligation for `(inode, 1)` over `chunks`, as a supersede
/// of a flat root installs one: its key and value.
fn flat_generation_obligation(inode: InodeId, chunks: &[ChunkRef]) -> (Vec<u8>, Vec<u8>) {
    let token = RetireToken::Generation { inode, version: 1 };
    let key = retire_key(RetireMode::Bytes, &token);
    let value = format!(
        "{{\"generation\":{{\"inode\":{inode},\"version\":1,\"chunks\":{}}}}}",
        json(metadata::encode(&chunks.to_vec()))
    );
    decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
    (key, value.into_bytes())
}

/// A superseded **segmented** generation's obligation for `(inode, 1)` over `group`: its key and
/// value.
fn segmented_generation_obligation(inode: InodeId, group: &SegmentGroup) -> (Vec<u8>, Vec<u8>) {
    let token = RetireToken::Generation { inode, version: 1 };
    let key = retire_key(RetireMode::Bytes, &token);
    let value = format!(
        "{{\"generation\":{{\"inode\":{inode},\"version\":1,\"segments\":{}}}}}",
        json(metadata::encode(group))
    );
    let (_, _, payload) =
        decode_retire_obligation(&key, value.as_bytes()).expect("a valid obligation");
    assert!(
        matches!(
            payload.generation().map(|generation| generation.map()),
            Some(RetiredMap::Segmented(_))
        ),
        "a segmented generation"
    );
    (key, value.into_bytes())
}

/// The segment group of the `n`th generation of [`segmented_backlog`].
fn backlog_group(n: u64) -> SegmentGroup {
    SegmentGroup::new(format!("{:032x}", 0x5e6_0000_u64 + n), 1).unwrap()
}

/// The cause and the record a blocking verdict names.
fn blocked_by(verdict: &Verdict) -> Option<(Cause, &[u8])> {
    match verdict {
        Verdict::Block(cause, record) => Some((*cause, record.as_slice())),
        Verdict::Leave | Verdict::Drop(_) => None,
    }
}

/// What one pass keeps for the position `at(0, 77, 0)`, named by a committed object and by
/// `obligations` `{chunks}` obligations, each another upload's: that position's evidence, the
/// whole reading's retained state, and the verdict.
async fn evidence_under(obligations: u64) -> (usize, usize, Verdict) {
    let meta = backend();
    create(&meta, "named", 10, 77).await;
    let position = at(0, 77, 0);
    put(&meta, mark_key(position), legacy(1)).await;
    let chunks = plan(77).chunk_refs();
    for n in 0..obligations {
        let (key, value, _) = chunks_obligation(n, &chunks);
        put(&meta, key, value).await;
    }
    let mut reading = read_all(&meta).await;
    let retained = reading.retained();
    let judged = reading.marks.remove(&position).unwrap();
    (judged.evidence.retained(), retained, judged.verdict())
}

/// (P2) Many obligations naming one marked position: the evidence the pass keeps for it, and
/// everything else the reading keeps, is the same at 2 obligations and at 200 — a constant,
/// whatever names the position — and its verdict is the same drop.
#[tokio::test]
async fn p2_the_evidence_one_position_keeps_does_not_grow_with_its_namers() {
    let (few, few_total, few_verdict) = evidence_under(2).await;
    let (many, many_total, many_verdict) = evidence_under(200).await;
    assert_eq!(few, many, "the evidence kept does not grow with the namers");
    assert_eq!(few_total, many_total, "nor does the reading's whole state");
    assert!(
        many <= 4,
        "a committed guard, an obligation guard and one other-obligation key: {many}"
    );
    for verdict in [few_verdict, many_verdict] {
        let Verdict::Drop(guard) = verdict else {
            panic!("a stale legacy mark a committed map names is dropped: {verdict:?}");
        };
        assert_eq!(
            guard.records.first().map(|(key, _)| key.as_slice()),
            Some(metadata::inode_key(10).as_slice()),
            "under the inode's bytes"
        );
    }
}

/// A store holding `marks` stale marks (none, or one at `at(0, 77, 0)` on a committed object) and
/// `backlog` pending generation obligations over **segmented** priors, each its own group of one
/// `seg:` record naming a chunk no mark is on: a retirement backlog unrelated to the window.
async fn segmented_backlog(marks: bool, backlog: u64) -> RedbMetadataStore {
    let meta = backend();
    if marks {
        create(&meta, "named", 10, 77).await;
        put(&meta, mark_key(at(0, 77, 0)), legacy(1)).await;
    }
    for n in 0..backlog {
        let group = backlog_group(n);
        let segment = SegmentRecord::new(plan(3_000_000 + u128::from(n)).chunk_refs(), 0).unwrap();
        put(
            &meta,
            seg_key(&group, 0).unwrap(),
            metadata::encode(&segment),
        )
        .await;
        let (key, value) = segmented_generation_obligation(20_000 + n, &group);
        put(&meta, key, value).await;
    }
    meta
}

/// (P2) A retirement backlog of segmented generations unrelated to the window costs the reading
/// nothing it keeps: with an empty window, and with a window of one mark, the reading's whole
/// retained state is the same at 2 pending segmented obligations and at 64, and each obligation's
/// group is still read. Iteration 3 kept every group it read until the pass ended, so its state
/// grew with the backlog however small the window.
#[tokio::test]
async fn p2_an_unrelated_segmented_backlog_costs_the_reading_nothing_it_keeps() {
    for marks in [false, true] {
        let few = read_all(&segmented_backlog(marks, 2).await).await;
        let many = read_all(&segmented_backlog(marks, 64).await).await;
        assert_eq!(
            few.retained(),
            many.retained(),
            "with {} marks in the window",
            usize::from(marks)
        );
        assert!(!many.incomplete, "every group read");
        if marks {
            assert!(
                many.retained() <= 12,
                "one mark, its committed guard, three index entries: {}",
                many.retained()
            );
            assert!(matches!(
                many.marks[&at(0, 77, 0)].verdict(),
                Verdict::Drop(_)
            ));
        } else {
            assert_eq!(many.retained(), 0, "an empty window keeps nothing");
        }
    }
}

/// What a session's teardown obligation owes: its residue and every part (`0016:2187`).
const TEARDOWN: &str = r#"{"session":true,"parts":"all"}"#;

/// A part record of upload `upload` numbered `n`, naming `chunk` — the `part:` record a part
/// commit writes — with its session's `mpu:` key, which the staged reading walks from.
async fn staged_namer(meta: &dyn MetadataStore, upload: u64, n: u32, chunk: ChunkId) {
    staged_part(meta, upload, n, &plan(chunk).chunk_refs()).await;
}

/// A part record of upload `upload` numbered `n` over `chunks`, each as given — placement and
/// all — with its session's `mpu:` key.
async fn staged_part(meta: &dyn MetadataStore, upload: u64, n: u32, chunks: &[ChunkRef]) {
    let id = self::upload(upload);
    put(meta, wyrd_core::multipart::mpu_key(&id), b"{}".to_vec()).await;
    let mut digest = [0x3c; 32];
    digest[..4].copy_from_slice(&n.to_be_bytes());
    let record = format!(
        "{{\"chunks\":{},\"len\":{},\"digest\":\"{}\",\"committed_at_millis\":1500,\
         \"session_epoch\":0}}",
        json(metadata::encode(&chunks.to_vec())),
        chunks.iter().map(|c| c.len).sum::<u64>(),
        Digest::from_bytes(digest),
    );
    decode_part_record(record.as_bytes()).expect("a canonical part record");
    put(meta, staged_part_key(upload, n), record.into_bytes()).await;
}

/// The key of the `part:` record [`staged_namer`] writes for part `n` of upload `upload`.
fn staged_part_key(upload: u64, n: u32) -> Vec<u8> {
    wyrd_core::multipart::part_key(&self::upload(upload), PartNumber::new(n).unwrap())
}

/// (P2) Many staged records naming one marked position — across uploads, and within one upload —
/// cost the reading what two of them cost: the index a session-scoped obligation reaches the
/// position through holds the namers the position kept, once per upload, not one entry per
/// occurrence. Iteration 3 listed every occurrence, so damaged or restored staged records naming
/// one position grew the pass's state without bound. Each upload also holds a `{session, parts:
/// all}` teardown obligation, so the index is walked as it is in production, and each of the two
/// namers the position keeps also keeps the one obligation that owes it — two more records,
/// whatever the count. The verdict is the same staged block at every count: every fixture has a
/// namer past the bound, and one of those is never taken for its teardown's namer.
#[tokio::test]
async fn p2_many_staged_namers_of_one_position_cost_the_reading_a_constant() {
    async fn under(uploads: u64, parts: u32) -> (usize, Verdict) {
        let meta = backend();
        put(&meta, mark_key(at(0, 77, 0)), legacy(1)).await;
        for upload in 0..uploads {
            for n in 1..=parts {
                staged_namer(&meta, upload, n, 77).await;
            }
            let (key, value, _) = session_obligation(upload, 1, TEARDOWN);
            put(&meta, key, value).await;
        }
        let mut reading = read_all(&meta).await;
        let retained = reading.retained();
        let judged = reading.marks.remove(&at(0, 77, 0)).unwrap();
        (retained, judged.verdict())
    }
    // Across uploads (one part each), within one upload, and both: a few namers and many.
    for (few, many) in [((3, 1), (60, 1)), ((1, 3), (1, 60)), ((2, 2), (20, 5))] {
        let mut kept = Vec::new();
        for (uploads, parts) in [few, many] {
            let (retained, verdict) = under(uploads, parts).await;
            assert!(
                matches!(verdict, Verdict::Block(Cause::StagedNamed, _)),
                "{uploads} uploads of {parts} parts: {verdict:?}"
            );
            assert!(
                retained <= 14,
                "one mark, two namers and the obligation owing each, an overflow key, another \
                 obligation's key and at most two index entries of two lists each: {retained} at \
                 {uploads} uploads of {parts} parts"
            );
            kept.push(retained);
        }
        assert_eq!(
            kept[0], kept[1],
            "the reading keeps the same state at {few:?} and {many:?} (uploads, parts)"
        );
    }
}

/// (J3d) A `part:` record that a present `retire:bytes:` obligation of **its own upload** owes is
/// that obligation's namer, not the staged class: a stale legacy mark under it is dropped through
/// the record's trusted placement, and the drop requires the record and the obligation exactly as
/// read. The payload decides, as it does for the own-obligation exemption: `{session, parts: all}`
/// (Abort's, the reaper's, the restore fence's) and `{parts}` holding the part's number (a
/// Complete's unnamed parts) owe it; `{parts}` holding another number, the residue alone, another
/// upload's teardown, and no obligation at all — an `Open` upload — do not, and the mark is then
/// blocked as staged. The record itself is never touched: it is the drain's to delete.
#[tokio::test]
async fn j3d_a_part_record_its_own_uploads_teardown_owes_is_that_obligations_namer() {
    let position = at(0, 77, 0);
    let record = staged_part_key(1, 1);
    for (owing, owes) in [
        (Some((1, TEARDOWN)), true),
        (Some((1, r#"{"parts":[[1,1]]}"#)), true),
        (Some((1, r#"{"parts":[[2,2]]}"#)), false),
        (Some((1, r#"{"session":true}"#)), false),
        (Some((2, TEARDOWN)), false),
        (None, false),
    ] {
        let meta = backend();
        staged_namer(&meta, 1, 1, 77).await;
        put(&meta, mark_key(position), legacy(1)).await;
        let obligation = match owing {
            Some((upload, payload)) => {
                let (key, value, _) = session_obligation(upload, 1, payload);
                put(&meta, key.clone(), value.clone()).await;
                Some((key, Bytes::from(value)))
            }
            None => None,
        };
        let part = meta.get(&record).await.unwrap().expect("the part record");

        let reading = read_all(&meta).await;
        let verdict = reading.marks[&position].verdict();
        if owes {
            let Verdict::Drop(guard) = &verdict else {
                panic!("{owing:?}: {verdict:?}");
            };
            assert_eq!(
                guard.records,
                vec![(record.clone(), part.clone()), obligation.clone().unwrap()],
                "{owing:?}: the drop requires the record and the obligation that owes it"
            );
        } else {
            assert_eq!(
                blocked_by(&verdict),
                Some((Cause::StagedNamed, record.as_slice())),
                "{owing:?}: {verdict:?}"
            );
        }

        let done = pass(&meta, P2_WINDOW).await;
        assert_eq!(done.dropped, usize::from(owes), "{owing:?}");
        assert_eq!(done.certified, owes, "{owing:?}: {:?}", done.diagnostics);
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap().is_none(),
            owes,
            "{owing:?}"
        );
        assert_eq!(
            meta.get(&record).await.unwrap(),
            Some(part),
            "{owing:?}: the record is the drain's to delete"
        );
        if let Some((key, value)) = obligation {
            assert_eq!(meta.get(&key).await.unwrap(), Some(value), "{owing:?}");
        }
    }
}

/// (J3d) The drop of a mark under an ended upload's part record loses to a writer that moved
/// either record it was judged by. Between the pass's reading and its drop commit the obligation
/// is rewritten — as its drain rewrites it, here to owe part 1 alone — or the part record is, here
/// to name another chunk. The drop requires both exactly as read, so it writes nothing: the mark
/// is unsettled, named and left in place, and the lap does not certify. The next lap judges the
/// mark by the records as they now stand: still owed, it is dropped; named by nothing, it is left.
#[tokio::test]
async fn j3d_the_drop_requires_the_part_record_and_the_obligation_as_read() {
    let position = at(0, 77, 0);
    let record = staged_part_key(1, 1);
    for moved in ["obligation", "record"] {
        let store = Measured::over(backend());
        staged_namer(&store.inner, 1, 1, 77).await;
        put(&store.inner, mark_key(position), legacy(1)).await;
        let (key, value, _) = session_obligation(1, 1, TEARDOWN);
        put(&store.inner, key.clone(), value).await;
        let rewritten = if moved == "obligation" {
            let (_, value, _) = session_obligation(1, 1, r#"{"parts":[[1,1]]}"#);
            (key, value)
        } else {
            let elsewhere = backend();
            staged_namer(&elsewhere, 1, 1, 78).await;
            let value = elsewhere.get(&record).await.unwrap().unwrap();
            (record.clone(), value.to_vec())
        };
        *store.moved.lock().unwrap() = Some(rewritten);

        let done = pass(&store, P2_WINDOW).await;
        assert_eq!(
            (done.dropped, done.moot, done.unsettled),
            (0, 0, 1),
            "{moved}: {:?}",
            done.diagnostics
        );
        assert_eq!(
            done.diagnostics.named,
            vec![(Cause::UnsettledDrop, mark_key(position))],
            "{moved}"
        );
        assert!(!done.certified, "{moved}");
        assert_eq!(
            store.get(&mark_key(position)).await.unwrap(),
            Some(legacy(1)),
            "{moved}: the mark stands"
        );

        let again = pass(&store, P2_WINDOW).await;
        assert!(again.certified, "{moved}: {:?}", again.diagnostics);
        let still_owed = moved == "obligation";
        assert_eq!(again.dropped, usize::from(still_owed), "{moved}");
        assert_eq!(
            store.get(&mark_key(position)).await.unwrap().is_none(),
            still_owed,
            "{moved}"
        );
    }
}

/// (J3d) The rule reaches a legacy or other-event mark under a trusted, teardown-owed part record
/// and nothing beside it. Each of these still blocks, and no marker is written:
///
/// - a **`reclaiming`** mark under the owed record: no writer replaces such a mark, so the
///   teardown could not re-stamp it;
/// - the owed record with a placement the reading **cannot trust**: it names its chunk whole, on a
///   D server it lists and on the one it leaves out;
/// - a namer **past the bound** of what one position keeps: three parts of the one ended upload
///   name the position, and the third is only the overflow key, never taken for a teardown's;
/// - a **second** namer no obligation owes — another, `Open`, upload's part record.
#[tokio::test]
async fn j3d_the_rule_reaches_nothing_but_a_trusted_owed_record_and_a_mark_a_writer_replaces() {
    let position = at(0, 77, 0);
    let record = staged_part_key(1, 1);
    let teardown = || session_obligation(1, 1, TEARDOWN);

    let meta = backend();
    staged_namer(&meta, 1, 1, 77).await;
    let (key, value, _) = teardown();
    put(&meta, key, value).await;
    let reclaiming = encode_orphan_mark(&OrphanMark::legacy(1).into_reclaiming());
    put(&meta, mark_key(position), reclaiming).await;
    let verdict = read_all(&meta).await.marks[&position].verdict();
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::ReclaimingNamed, record.as_slice())),
        "{verdict:?}"
    );
    assert!(!pass(&meta, P2_WINDOW).await.certified);

    let meta = backend();
    let mut short = plan(77).chunk_refs()[0].clone();
    assert_eq!(short.placement.pop(), Some(2), "one D server too few");
    staged_part(&meta, 1, 1, &[short]).await;
    let (key, value, _) = teardown();
    put(&meta, key, value).await;
    for listed in [position, at(2, 77, 2)] {
        put(&meta, mark_key(listed), legacy(1)).await;
    }
    let reading = read_all(&meta).await;
    for listed in [position, at(2, 77, 2)] {
        let verdict = reading.marks[&listed].verdict();
        assert_eq!(
            blocked_by(&verdict),
            Some((Cause::UntrustedNamer, record.as_slice())),
            "{listed:?}: {verdict:?}"
        );
    }
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!((done.dropped, done.certified), (0, false));

    let meta = backend();
    for n in 1..=3 {
        staged_namer(&meta, 1, n, 77).await;
    }
    let (key, value, _) = teardown();
    put(&meta, key, value).await;
    put(&meta, mark_key(position), legacy(1)).await;
    let verdict = read_all(&meta).await.marks[&position].verdict();
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::StagedNamed, staged_part_key(1, 3).as_slice())),
        "{verdict:?}"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!((done.dropped, done.certified), (0, false));

    let meta = backend();
    staged_namer(&meta, 1, 1, 77).await;
    staged_namer(&meta, 2, 1, 77).await;
    let (key, value, _) = teardown();
    put(&meta, key, value).await;
    put(&meta, mark_key(position), legacy(1)).await;
    let verdict = read_all(&meta).await.marks[&position].verdict();
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::StagedNamed, staged_part_key(2, 1).as_slice())),
        "{verdict:?}"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!((done.dropped, done.certified), (0, false));
}

// ─────────────────────────────── (T2) ───────────────────────────────

/// A metadata backup's image: every record, in key order.
type Image = Vec<(Vec<u8>, Bytes)>;

/// Every record of `meta`: a metadata backup's image.
async fn every_record(meta: &dyn MetadataStore) -> Image {
    let mut records = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let (page, next) = meta.scan_page(b"", after.as_deref(), 1_000).await.unwrap();
        records.extend(page);
        match next {
            None => return records,
            Some(next) => after = Some(next),
        }
    }
}

/// Restore `image` onto `meta` — every record replaced by the image's — and run the production
/// post-restore pass over it, as the runbook requires (`crate::restore`).
async fn restore_image(meta: &dyn MetadataStore, image: &[(Vec<u8>, Bytes)]) {
    let mut wipe = WriteBatch::new();
    wipe.deletes
        .extend(every_record(meta).await.into_iter().map(|(key, _)| key));
    assert_eq!(meta.commit(wipe).await.unwrap(), CommitOutcome::Committed);
    let mut load = WriteBatch::new();
    load.puts.extend(image.iter().cloned());
    assert_eq!(meta.commit(load).await.unwrap(), CommitOutcome::Committed);
    let ctx = crate::gc::GcContext {
        meta,
        fleet: &[],
        grace_window_millis: 60_000,
        expired_pending: crate::gc::ExpiredPendingPolicy::Defer,
        observation_clock: None,
        profile: wyrd_core::multipart::Budget::shipped(),
    };
    crate::restore::reconcile_after_restore(&ctx, NOW)
        .await
        .expect("the post-restore pass runs");
}

/// A store whose every read of the ledger fails: a pass over it begins its lap — the begin commit
/// lands — and is stopped before it reads its window.
struct StoppedBeforeTheWindow<'a>(&'a RedbMetadataStore);

#[async_trait]
impl MetadataStore for StoppedBeforeTheWindow<'_> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.0.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.0.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        if prefix == ORPHAN_PREFIX {
            return Err(BoxError::from("injected: the window read failed"));
        }
        self.0.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.commit(batch).await
    }
}

/// A store that restores `image` again — the same backup, a second time — just before the first
/// commit that moves a lap past its head or writes the marker. With `begins_again`, a second pass
/// then begins a lap over the restored store, at the same clock reading as the pass in flight,
/// and is stopped before it reads its window.
struct RestoredTwice {
    inner: RedbMetadataStore,
    image: Mutex<Option<Image>>,
    begins_again: bool,
}

#[async_trait]
impl MetadataStore for RestoredTwice {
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
        let moves = batch.puts.iter().any(|(key, value)| {
            key.as_slice() == MARKER_KEY
                || (key.as_slice() == LAP_KEY && !value.ends_with(b"after=head"))
        });
        let image = if moves {
            self.image.lock().unwrap().take()
        } else {
            None
        };
        if let Some(image) = image {
            restore_image(&self.inner, &image).await;
            if self.begins_again {
                let stopped = run(
                    &StoppedBeforeTheWindow(&self.inner),
                    &ManualClock::new(NOW),
                    NOW,
                    2,
                )
                .await;
                assert!(
                    stopped.is_err(),
                    "the second lap's pass is stopped before its window"
                );
                assert_eq!(
                    lap(&self.inner).await.map(|begun| begun.after),
                    Some(None),
                    "and has begun its lap: the record is written, at the head"
                );
            }
        }
        self.inner.commit(batch).await
    }
}

/// A backup of five committed objects, each with a stale mark on one fragment, and no lap record;
/// restored once, with the second restore of the same image armed. The store, and the fence
/// record's bytes after the first restore.
async fn restored_once(begins_again: bool) -> (RestoredTwice, Option<Bytes>) {
    let store = RestoredTwice {
        inner: backend(),
        image: Mutex::new(None),
        begins_again,
    };
    for n in 0..5 {
        create(
            &store.inner,
            &format!("kept-{n}"),
            10 + n,
            100 + u128::from(n),
        )
        .await;
        put(
            &store.inner,
            mark_key(at(0, 100 + u128::from(n), 0)),
            legacy(1),
        )
        .await;
    }
    let image = every_record(&store.inner).await;
    restore_image(&store.inner, &image).await;
    let fence = store.get(MPUFENCE_KEY).await.unwrap();
    *store.image.lock().unwrap() = Some(image);
    (store, fence)
}

/// (T2) Restoring the same backup twice writes the same fence bytes both times, so a pass in
/// flight across the second restore cannot tell it by the fence. The backup holds five committed
/// objects, each with a stale mark, and no lap record. After the first restore a pass begins a
/// lap, drops its window's two stale marks, and is about to record its position when the second
/// restore lands: the marks are back, the lap record is gone, and the position commit — which
/// requires the lap record the pass began — writes nothing. The lap then walks the restored ledger
/// from its head, so every restored stale mark is judged, and dropped, before the marker.
/// Iteration 3 began a lap with no record, conditioned the position on that absence, and so
/// carried the lap past the restored marks it never judged.
#[tokio::test]
async fn t2_a_second_restore_of_the_same_image_lands_no_lap_position_in_flight() {
    let (store, fence) = restored_once(false).await;

    let first = pass(&store, 2).await;
    assert!(
        store.image.lock().unwrap().is_none(),
        "the second restore ran"
    );
    assert_eq!(first.dropped, 2, "dropped before the second restore");
    assert!(first.lap_lost, "its position commit lost");
    assert_eq!(
        store.get(MPUFENCE_KEY).await.unwrap(),
        fence,
        "the same fence bytes"
    );
    assert_eq!(lap(&store).await, None, "no position in the restored store");
    for n in 0..5 {
        assert_eq!(
            store.get(&mark_key(at(0, 100 + n, 0))).await.unwrap(),
            Some(legacy(1)),
            "restored"
        );
    }

    let mut certified = false;
    for _ in 0..4 {
        certified = pass(&store, 2).await.certified;
        if certified {
            break;
        }
    }
    assert!(certified, "the lap over the restored ledger certifies");
    for n in 0..5 {
        assert_eq!(
            store.get(&mark_key(at(0, 100 + n, 0))).await.unwrap(),
            None,
            "every restored stale mark was judged and dropped before the marker"
        );
    }
    assert_eq!(marker(&store).await.unwrap().fence_generation(), Some(1));
}

/// (T2) A lap begun again after the second restore, at the same clock reading, takes nothing from
/// the pass still in flight. The schedule: a pass begins a lap over the once-restored store and
/// drops its window's stale marks; before its next commit the same backup is restored again, and
/// a second pass begins a lap over the restored store — same fence bytes, same clock reading — and
/// is stopped before it reads its window. The lap record is present again, begun by another lap.
/// The first pass's commit requires its own lap's record, and writes nothing: not its position
/// (a window of two: the lap would resume past two restored marks it never judged), and not the
/// marker (a window holding the whole ledger: the gate would open over five). The second lap then
/// walks the restored ledger from its head, and every restored stale mark is judged, and dropped,
/// before the marker. Iteration 4 told two laps apart by the instant they began, so at one clock
/// reading the second lap's record was the first's, byte for byte, and the first pass's commit
/// landed in it.
#[tokio::test]
async fn t2_a_lap_begun_again_at_the_same_instant_takes_nothing_from_a_pass_in_flight() {
    for (window, dropped) in [(2, 2), (8, 5)] {
        let (store, fence) = restored_once(true).await;

        let first = pass(&store, window).await;
        assert!(
            store.image.lock().unwrap().is_none(),
            "window {window}: the second restore ran, and the second lap began"
        );
        assert_eq!(first.dropped, dropped, "window {window}");
        assert!(
            !first.certified,
            "window {window}: no marker over the restored stale marks"
        );
        assert!(
            first.lap_lost,
            "window {window}: its commit lost to the lap begun after the restore"
        );
        assert_eq!(marker(&store).await, None, "window {window}");
        assert_eq!(
            store.get(MPUFENCE_KEY).await.unwrap(),
            fence,
            "the same fence bytes"
        );
        assert_eq!(
            lap(&store).await.map(|begun| (begun.clean, begun.after)),
            Some((true, None)),
            "window {window}: the second lap's record, still at its head"
        );
        for n in 0..5 {
            assert_eq!(
                store.get(&mark_key(at(0, 100 + n, 0))).await.unwrap(),
                Some(legacy(1)),
                "restored"
            );
        }

        let mut certified = false;
        for _ in 0..4 {
            certified = pass(&store, window).await.certified;
            if certified {
                break;
            }
        }
        assert!(
            certified,
            "window {window}: the lap over the restored ledger certifies"
        );
        for n in 0..5 {
            assert_eq!(
                store.get(&mark_key(at(0, 100 + n, 0))).await.unwrap(),
                None,
                "window {window}: every restored stale mark was judged and dropped before the \
                 marker"
            );
        }
    }
}

/// Two laps are told apart by their records whatever else they share: begun on stores holding
/// the same records, under the same fence generation, at the same clock reading and stopped at
/// the same position, no two of 64 laps write the same bytes — and each differs from the others
/// in its incarnation alone.
#[tokio::test]
async fn laps_begun_at_one_instant_under_one_generation_write_different_records() {
    let mut incarnations = HashSet::new();
    let mut records = HashSet::new();
    for _ in 0..64 {
        let meta = backend();
        for chunk in 0..2 {
            put(&meta, mark_key(at(0, 400 + chunk, 0)), legacy(1)).await;
        }
        // A window of one: the pass ends inside the ledger, and the lap's record stays.
        assert_eq!(pass(&meta, 1).await.outcome, Reconciled::Partial);
        let stored = meta.get(LAP_KEY).await.unwrap().expect("a lap under way");
        let begun = Lap::decode(&stored).expect("a lap record a pass reads");
        assert_eq!(
            Lap {
                incarnation: 0,
                ..begun
            },
            Lap {
                fence_generation: None,
                incarnation: 0,
                clean: true,
                after: Some(at(0, 400, 0)),
            },
            "the same lap state every time"
        );
        incarnations.insert(begun.incarnation);
        records.insert(stored);
    }
    assert_eq!(incarnations.len(), 64, "no incarnation drawn twice");
    assert_eq!(records.len(), 64, "no two laps' records are the same bytes");
}

// ─────────────────────────────── the clock ───────────────────────────────

/// A marker whose certification instant is ahead of the loop clock by more than the clock-skew
/// budget is walked again, and replaced by a marker certified on the clock as it reads now: the
/// gate then opens one grace window from now, not from the jumped instant. Within the budget it
/// is a valid marker, and the pass reads two records and does nothing else.
#[tokio::test]
async fn a_marker_ahead_of_the_clock_past_the_skew_budget_is_walked_again() {
    let grace = 60_000;
    let meta = backend();
    put(&meta, mark_key(at(0, 300, 0)), legacy(1)).await;

    let within = Marker::new(None, NOW + DELTA_CLOCK_MILLIS).unwrap();
    put(&meta, MARKER_KEY.to_vec(), within.encode()).await;
    let done = pass(&meta, 8).await;
    assert_eq!(done.outcome, Reconciled::Satisfied);
    assert_eq!(marker(&meta).await, Some(within));
    assert_eq!(lap(&meta).await, None, "no lap begun");

    let ahead = Marker::new(None, NOW + DELTA_CLOCK_MILLIS + 1).unwrap();
    put(&meta, MARKER_KEY.to_vec(), ahead.encode()).await;
    assert!(!gate_open(&meta, NOW + grace, grace).await.unwrap());
    let done = pass(&meta, 8).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    assert_eq!(marker(&meta).await, Some(Marker::new(None, NOW).unwrap()));
    assert!(gate_open(&meta, NOW + grace, grace).await.unwrap());
    assert_eq!(
        meta.get(&mark_key(at(0, 300, 0))).await.unwrap(),
        Some(legacy(1)),
        "an unnamed mark is left, as on any lap"
    );
}

// ─────────────────────────────── (W2) ───────────────────────────────

/// (W2) Malformed ledger keys never pin the walk, including one that ends a window: the next pass
/// starts after the last position before it, reads it again, names it, and moves on — the lap
/// certifies past it. A window holding no position at all is reported blocked, naming its keys,
/// and certifies once a human removes them.
#[tokio::test]
async fn w2_malformed_ledger_keys_never_pin_the_walk() {
    let meta = backend();
    let ends_a_window = b"orphan:0:2:0~".to_vec();
    let ledger: BTreeMap<Vec<u8>, Bytes> = [
        (mark_key(at(0, 1, 0)), legacy(1)),
        (mark_key(at(0, 2, 0)), legacy(1)),
        (ends_a_window.clone(), legacy(1)),
        (mark_key(at(0, 3, 0)), legacy(1)),
        (mark_key(at(0, 4, 0)), legacy(1)),
    ]
    .into();
    assert_eq!(
        ledger.keys().nth(2),
        Some(&ends_a_window),
        "the malformed key is the third, ending a window of three"
    );
    for (key, value) in &ledger {
        put(&meta, key.clone(), value.clone()).await;
    }
    let first = pass(&meta, 3).await;
    assert_eq!(first.outcome, Reconciled::Partial);
    assert_eq!(lap(&meta).await.unwrap().after, Some(at(0, 2, 0)));
    assert!(first
        .diagnostics
        .named
        .contains(&(Cause::MalformedKey, ends_a_window.clone())));
    let second = pass(&meta, 3).await;
    assert_eq!(second.outcome, Reconciled::Partial);
    assert_eq!(
        lap(&meta).await.unwrap().after,
        Some(at(0, 4, 0)),
        "the lap moved past the malformed key"
    );
    assert!(second
        .diagnostics
        .named
        .contains(&(Cause::MalformedKey, ends_a_window.clone())));
    // A full page carries a cursor, so the end is found by the pass after: the bound's `+ 1`.
    let third = pass(&meta, 3).await;
    assert!(third.certified, "{:?}", third.diagnostics);

    // A whole window of keys no writer spells, after the head's one position.
    let meta = backend();
    let run_of: Vec<Vec<u8>> = vec![b"orphan:0:5:0~".to_vec(), b"orphan:0:5:0~~".to_vec()];
    put(&meta, mark_key(at(0, 5, 0)), legacy(1)).await;
    for key in &run_of {
        put(&meta, key.clone(), legacy(1)).await;
    }
    put(&meta, mark_key(at(0, 6, 0)), legacy(1)).await;
    let first = pass(&meta, 2).await;
    assert_eq!(first.outcome, Reconciled::Partial);
    let stuck = pass(&meta, 2).await;
    assert_eq!(stuck.outcome, Reconciled::Blocked, "reported, not silent");
    assert!(stuck
        .diagnostics
        .named
        .iter()
        .any(|(cause, key)| *cause == Cause::NoPosition && run_of.contains(key)));
    assert_eq!(lap(&meta).await, None, "the lap restarts at the head");
    assert_eq!(marker(&meta).await, None);
    for key in run_of {
        delete(&meta, key).await;
    }
    let first = pass(&meta, 2).await;
    let second = pass(&meta, 2).await;
    assert!(
        first.certified || second.certified,
        "repaired, the lap certifies"
    );
}

// ─────────────────────── completion across windows ───────────────────────

/// The outcome of each of `passes` passes with a window of two, and whether it wrote the marker.
async fn windows_of_two(meta: &dyn MetadataStore, passes: usize) -> Vec<(Reconciled, bool)> {
    let mut outcomes = Vec::new();
    for _ in 0..passes {
        let done = pass(meta, 2).await;
        outcomes.push((done.outcome, done.certified));
    }
    outcomes
}

/// (Completion) A lap remembers a block: one met in an early window keeps the marker unwritten at
/// the ledger's end, however clean the windows after it. The head mark is stale and named by an
/// unpublished part — a staged block — and six unnamed marks follow it, so a window of two takes
/// four passes and only the first meets anything. Every one of them answers blocked, the last
/// writes no marker and ends the lap, and the stale mark is still in place: published and then
/// superseded, that part's fragment would be reclaimed on the stale stamp (G2). With the part
/// record gone the same ledger certifies in the same four passes, so the block was all that stood
/// in the way. The integration legs run the production window, which holds each of their ledgers
/// whole, so none of them crosses a window after a block.
#[tokio::test]
async fn a_block_in_an_early_window_keeps_the_marker_unwritten_at_the_laps_end() {
    let meta = backend();
    let head = at(0, 77, 0);
    staged_namer(&meta, 1, 1, 77).await;
    put(&meta, mark_key(head), legacy(1)).await;
    for chunk in 0..6 {
        put(&meta, mark_key(at(1, 500 + chunk, 0)), legacy(1)).await;
    }

    let first = pass(&meta, 2).await;
    assert_eq!(first.outcome, Reconciled::Blocked);
    assert!(
        !first.restarted,
        "a lap begun on no record is not restarted"
    );
    assert_eq!(
        first.diagnostics.named,
        vec![(Cause::StagedNamed, staged_part_key(1, 1))]
    );
    assert_eq!(
        lap(&meta).await.map(|lap| (lap.clean, lap.after)),
        Some((false, Some(at(1, 500, 0)))),
        "the lap goes on from its first window, no longer clean"
    );
    for window in 2..=4 {
        let later = pass(&meta, 2).await;
        assert!(
            later.diagnostics.named.is_empty(),
            "window {window} meets nothing: {:?}",
            later.diagnostics
        );
        assert_eq!(
            later.outcome,
            Reconciled::Blocked,
            "window {window}: the lap is not clean"
        );
        assert!(!later.certified, "window {window}");
        assert!(!later.restarted, "window {window}: the lap goes on");
        assert_eq!(marker(&meta).await, None, "window {window}");
    }
    assert_eq!(
        lap(&meta).await,
        None,
        "the lap ended at the ledger's end, and the next starts at the head"
    );
    assert_eq!(
        meta.get(&mark_key(head)).await.unwrap(),
        Some(legacy(1)),
        "the staged-named stale mark is left in place"
    );

    delete(&meta, staged_part_key(1, 1)).await;
    assert_eq!(
        windows_of_two(&meta, 4).await,
        [
            (Reconciled::Partial, false),
            (Reconciled::Partial, false),
            (Reconciled::Partial, false),
            (Reconciled::Changed, true),
        ],
        "with the part record gone the same ledger certifies"
    );
}

/// (K1) A lap is judged against a complete reference set in **every** window: an unreadable
/// record met while an early window was judged keeps the marker unwritten at the ledger's end,
/// though the record is repaired before the next pass and no later window meets anything. What
/// that record named while the first window was judged is not known, so the marks of that window
/// were not judged, and the lap that certifies is the next one — which then drops the stale mark
/// the first window held.
#[tokio::test]
async fn an_unreadable_record_met_in_an_early_window_keeps_the_marker_unwritten_at_the_laps_end() {
    let meta = backend();
    create(&meta, "named", 10, 77).await;
    let head = at(0, 77, 0);
    put(&meta, mark_key(head), legacy(1)).await;
    for chunk in 0..4 {
        put(&meta, mark_key(at(1, 500 + chunk, 0)), legacy(1)).await;
    }
    let damaged = metadata::inode_key(200);
    put(&meta, damaged.clone(), b"not an inode".to_vec()).await;

    let first = pass(&meta, 2).await;
    assert_eq!(first.outcome, Reconciled::Blocked);
    assert_eq!(
        first.diagnostics.named,
        vec![(Cause::UnreadableRecord, damaged.clone())]
    );
    assert_eq!(
        first.dropped, 0,
        "a reading that met an unreadable record drops nothing"
    );

    // Repaired before the lap's next pass: the two windows left meet nothing.
    delete(&meta, damaged).await;
    assert_eq!(
        windows_of_two(&meta, 2).await,
        [(Reconciled::Blocked, false), (Reconciled::Blocked, false)],
        "the lap stays unclean to its end"
    );
    assert_eq!(marker(&meta).await, None);
    assert_eq!(lap(&meta).await, None, "the next lap starts at the head");
    assert_eq!(
        meta.get(&mark_key(head)).await.unwrap(),
        Some(legacy(1)),
        "never judged against a whole reading, so never dropped"
    );

    let next = pass(&meta, 2).await;
    assert_eq!((next.outcome, next.dropped), (Reconciled::Changed, 1));
    assert_eq!(meta.get(&mark_key(head)).await.unwrap(), None);
    assert_eq!(
        windows_of_two(&meta, 2).await,
        [(Reconciled::Partial, false), (Reconciled::Changed, true)],
        "the lap over the repaired store certifies"
    );
}

// ─────────────────────── whole-chunk namers: the obligation class ───────────────────────

/// (J4, J5) The whole-chunk rule holds for the obligation class as for the committed and staged
/// ones: an obligation whose placement for a chunk cannot be trusted names that chunk whole, on
/// whichever D server a mark sits. A stale mark there is **blocked**, never left to pass as "named
/// by nothing" — the drain holds such an obligation for a human (`crate::retirement`,
/// `Hold::UntrustedPlacement`), so GC would judge the stale stamp with the fragment's real
/// unreference still pending, which is G2. A `reclaiming` mark there is blocked too. Three
/// obligations: a `{chunks}` list one D server short on chunk 77; a `{chunks}` list with no
/// placement at all on chunk 79, which the staged rule refuses (no identity fallback); and a flat
/// generation one D server short on chunk 78. A structured mark whose **own** obligation is the
/// untrusted one is left, as under any own obligation. The pass reports each block naming the
/// obligation and writes no marker; with the obligations gone the same marks are unnamed, left,
/// and the lap certifies.
#[tokio::test]
async fn j4_j5_an_obligation_with_an_untrusted_placement_names_its_chunk_whole() {
    let meta = backend();
    let short = |id: ChunkId| {
        let mut chunk = plan(id).chunk_refs()[0].clone();
        assert_eq!(chunk.placement.pop(), Some(2), "one D server too few");
        chunk
    };
    let mut unplaced = plan(79).chunk_refs()[0].clone();
    unplaced.placement.clear();
    let (listed, listed_value, token) = chunks_obligation(9, &[short(77)]);
    let (empty, empty_value, _) = chunks_obligation(8, &[unplaced]);
    let (generation, generation_value) = flat_generation_obligation(30, &[short(78)]);
    put(&meta, listed.clone(), listed_value).await;
    put(&meta, empty.clone(), empty_value).await;
    put(&meta, generation.clone(), generation_value).await;

    let reclaiming = encode_orphan_mark(&OrphanMark::legacy(1).into_reclaiming());
    let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
    // On chunk 77, the D server the short list leaves out included.
    let marks = [
        (at(0, 77, 0), legacy(1)),
        (at(1, 77, 1), own.clone()),
        (at(2, 77, 2), reclaiming.clone()),
        (at(0, 78, 0), legacy(1)),
        (at(2, 78, 2), reclaiming.clone()),
        (at(0, 79, 0), legacy(1)),
    ];
    for (position, value) in &marks {
        put(&meta, mark_key(*position), value.clone()).await;
    }

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete, "every obligation decodes");
    let verdict = |position: Position| reading.marks[&position].verdict();
    for (position, cause, record) in [
        (at(0, 77, 0), Cause::UntrustedNamer, &listed),
        (at(2, 77, 2), Cause::ReclaimingNamed, &listed),
        (at(0, 78, 0), Cause::UntrustedNamer, &generation),
        (at(2, 78, 2), Cause::ReclaimingNamed, &generation),
        (at(0, 79, 0), Cause::UntrustedNamer, &empty),
    ] {
        let verdict = verdict(position);
        assert_eq!(
            blocked_by(&verdict),
            Some((cause, record.as_slice())),
            "{position:?}: {verdict:?}"
        );
    }
    assert!(
        matches!(verdict(at(1, 77, 1)), Verdict::Leave),
        "a mark is never blocked by its own obligation: {:?}",
        verdict(at(1, 77, 1))
    );

    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(done.dropped, 0);
    for named in [
        (Cause::UntrustedNamer, listed.clone()),
        (Cause::ReclaimingNamed, listed.clone()),
        (Cause::UntrustedNamer, generation.clone()),
        (Cause::ReclaimingNamed, generation.clone()),
        (Cause::UntrustedNamer, empty.clone()),
    ] {
        assert!(
            done.diagnostics.named.contains(&named),
            "{named:?} in {:?}",
            done.diagnostics.named
        );
    }
    assert_eq!(done.diagnostics.named.len(), 5, "and nothing else");
    assert_eq!(marker(&meta).await, None);

    for key in [listed, empty, generation] {
        delete(&meta, key).await;
    }
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    for (position, value) in marks {
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(value),
            "{position:?} is left byte-identical throughout"
        );
    }
}

// ─────────────── a staged or committed namer whose placement cannot be trusted ───────────────

/// (J4) A staged record that **decodes**, but whose placement the staged rule refuses, names its
/// chunk whole: on whichever D server a mark sits, the ones a short list still names and the one
/// it leaves out alike. Placement length is not a decode-time invariant of a `part:` record or an
/// owned `sidx:` entry (ADR-0045, liberal on read), so damage of this shape reads as a valid
/// record, and it is this reading that must not trust it. Upload 1's part record lists two D
/// servers for chunk 77's three fragments; upload 2's owned entry does the same for chunk 78. A
/// stale mark on either chunk is **blocked**, naming the record, and so is a `reclaiming` one —
/// never left as "named by nothing", which would certify the lap over a fragment a staged
/// record still holds. No marker is written. With the records gone the same marks are unnamed,
/// left byte-identical, and the lap certifies: the records were the only block.
#[tokio::test]
async fn j4_a_staged_record_with_an_untrusted_placement_names_its_chunk_whole() {
    let meta = backend();
    let mut short = plan(77).chunk_refs()[0].clone();
    assert_eq!(short.placement.pop(), Some(2), "one D server too few");
    staged_part(&meta, 1, 1, &[short]).await;
    let part_record = staged_part_key(1, 1);
    let decoded = decode_part_record(&meta.get(&part_record).await.unwrap().unwrap())
        .expect("the damaged record decodes");
    assert_eq!(decoded.chunks()[0].placement, vec![0, 1]);

    let owner = upload(2);
    put(&meta, wyrd_core::multipart::mpu_key(&owner), b"{}".to_vec()).await;
    let placement = StagedPlacement::new(RS21, vec![0, 1]).expect("length is not judged here");
    let entry =
        metadata::encode(&OwnedEntry::new(owner.clone(), NOW + 60_000, placement).to_pending());
    let owned_entry = sidx_key(&owner, PartNumber::new(1).unwrap(), 78);
    decode_owned_entry(&owned_entry, &entry).expect("the damaged entry decodes");
    put(&meta, owned_entry.clone(), entry).await;

    let reclaiming = encode_orphan_mark(&OrphanMark::legacy(1).into_reclaiming());
    let marks = [
        (at(0, 77, 0), legacy(1)),
        (at(1, 77, 1), reclaiming.clone()),
        (at(2, 77, 2), legacy(1)),
        (at(0, 78, 0), reclaiming.clone()),
        (at(2, 78, 2), legacy(1)),
    ];
    for (position, value) in &marks {
        put(&meta, mark_key(*position), value.clone()).await;
    }

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete, "both records decode");
    // In the order a pass judges them: by D server, then chunk.
    let expected = [
        (at(0, 77, 0), Cause::StagedNamed, &part_record),
        (at(0, 78, 0), Cause::ReclaimingNamed, &owned_entry),
        (at(1, 77, 1), Cause::ReclaimingNamed, &part_record),
        (at(2, 77, 2), Cause::StagedNamed, &part_record),
        (at(2, 78, 2), Cause::StagedNamed, &owned_entry),
    ];
    for (position, cause, record) in expected {
        let verdict = reading.marks[&position].verdict();
        assert_eq!(
            blocked_by(&verdict),
            Some((cause, record.as_slice())),
            "{position:?}: {verdict:?}"
        );
    }

    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(done.dropped, 0);
    assert_eq!(
        done.diagnostics.named,
        expected.map(|(_, cause, record)| (cause, record.clone())),
        "each mark under the record that holds its chunk"
    );
    assert_eq!(marker(&meta).await, None);

    for key in [part_record, owned_entry] {
        delete(&meta, key).await;
    }
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    for (position, value) in marks {
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(value),
            "{position:?} is left byte-identical throughout"
        );
    }
}

/// (J6) A committed map whose placement cannot be trusted is the committed class all the same. It
/// names its chunk whole, so a structured mark under its own obligation on that chunk is
/// **blocked**, naming the inode — on a D server the short placement still lists and on the one
/// it leaves out. Left, such a mark would let the lap certify with a committed object still
/// holding the fragment: once the mark's own obligation drained, GC would judge the mark by its
/// own event and reclaim a fragment of a live object. No marker is written. With the object gone
/// the marks are under their own obligation alone, left byte-identical, and the lap certifies.
#[tokio::test]
async fn j6_a_committed_map_with_an_untrusted_placement_blocks_a_mark_under_its_own_obligation() {
    let meta = backend();
    create(&meta, "j6-whole", 30, 77).await;
    let root = metadata::inode_key(30);
    let mut damaged: InodeRecord =
        metadata::decode(&meta.get(&root).await.unwrap().unwrap()).unwrap();
    let metadata::ChunkMap::Flat(map) = &mut damaged.chunk_map else {
        panic!("a flat root");
    };
    assert_eq!(map[0].placement.pop(), Some(2), "one D server too few");
    put(&meta, root.clone(), metadata::encode(&damaged)).await;

    // The marks' own obligation owes chunk 77 through a full placement: it alone blocks nothing.
    let (own, own_value, token) = chunks_obligation(9, &plan(77).chunk_refs());
    put(&meta, own, own_value).await;
    let structured = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
    let positions = [at(0, 77, 0), at(2, 77, 2)];
    for position in positions {
        put(&meta, mark_key(position), structured.clone()).await;
    }

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete, "the damaged root decodes");
    for position in positions {
        let judged = &reading.marks[&position];
        assert!(judged.evidence.own_present, "{position:?}");
        let verdict = judged.verdict();
        assert_eq!(
            blocked_by(&verdict),
            Some((Cause::SharedWithOwnObligation, root.as_slice())),
            "{position:?}: {verdict:?}"
        );
    }
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::SharedWithOwnObligation, root.clone()); 2]
    );
    assert_eq!(marker(&meta).await, None);

    delete(&meta, root).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    for position in positions {
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(structured.clone()),
            "{position:?} is left byte-identical under its own obligation"
        );
    }
}

/// (J5) A `reclaiming` mark has no obligation of its own. GC moves a structured mark to
/// `reclaiming` with its event kept, so such a mark can still spell a retirement's token; it is
/// judged as any `reclaiming` mark all the same, and an obligation that names its chunk whole
/// **blocks** it — the very retirement its event names included. The same obligation's
/// not-`reclaiming` mark beside it is left, as under any own obligation. With the obligation's
/// placement repaired only a pending obligation names the position through a trusted placement:
/// the `reclaiming` mark is left for GC to finish, and the lap certifies.
#[tokio::test]
async fn j5_a_reclaiming_mark_is_not_exempt_under_the_obligation_its_event_names() {
    let meta = backend();
    let mut short = plan(77).chunk_refs()[0].clone();
    assert_eq!(short.placement.pop(), Some(2), "one D server too few");
    let (obligation, untrusted, token) = chunks_obligation(9, &[short]);
    put(&meta, obligation.clone(), untrusted).await;
    let own = OrphanMark::structured(1, token.to_string()).unwrap();
    let (resumed, left) = (at(0, 77, 0), at(1, 77, 1));
    let marks = [
        (resumed, encode_orphan_mark(&own.clone().into_reclaiming())),
        (left, encode_orphan_mark(&own)),
    ];
    for (position, value) in &marks {
        put(&meta, mark_key(*position), value.clone()).await;
    }
    let decoded = decode_orphan_mark(&marks[0].1).unwrap();
    assert!(
        decoded.is_reclaiming() && decoded.retire_token() == Some(token),
        "a reclaiming mark that still spells the retirement's token"
    );

    let reading = read_all(&meta).await;
    let verdict = reading.marks[&resumed].verdict();
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::ReclaimingNamed, obligation.as_slice())),
        "{verdict:?}"
    );
    assert!(
        matches!(reading.marks[&left].verdict(), Verdict::Leave),
        "its own obligation never blocks a mark that is not reclaiming"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::ReclaimingNamed, obligation.clone())]
    );
    assert_eq!(marker(&meta).await, None);

    let (_, trusted, _) = chunks_obligation(9, &plan(77).chunk_refs());
    put(&meta, obligation, trusted).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    for (position, value) in marks {
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(value),
            "{position:?} is left byte-identical throughout"
        );
    }
}

/// An inode that is not committed names nothing. GC's committed reference set leaves such a
/// record out (`crate::gc`, `referenced_fragments`), and so does this reading: a stale mark on a
/// chunk that only a `Pending` inode lists is unnamed — left as GC's ordinary input — and the
/// lap certifies past it. It is never dropped under a record that may never commit, which would
/// leave the fragment with neither a name nor a mark. The same record committed does name the
/// position, and the same mark is dropped under it: it is the state alone that was judged.
#[tokio::test]
async fn an_inode_that_is_not_committed_names_nothing() {
    let meta = backend();
    create(&meta, "uncommitted", 30, 77).await;
    let root = metadata::inode_key(30);
    let committed = meta.get(&root).await.unwrap().unwrap();
    let mut pending: InodeRecord = metadata::decode(&committed).unwrap();
    pending.state = InodeState::Pending;
    put(&meta, root.clone(), metadata::encode(&pending)).await;
    let position = at(0, 77, 0);
    put(&meta, mark_key(position), legacy(1)).await;

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete);
    let verdict = reading.marks[&position].verdict();
    assert!(matches!(verdict, Verdict::Leave), "{verdict:?}");
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    assert_eq!(done.dropped, 0);
    assert_eq!(
        meta.get(&mark_key(position)).await.unwrap(),
        Some(legacy(1)),
        "left byte-identical"
    );

    let meta = backend();
    put(&meta, root, committed).await;
    put(&meta, mark_key(position), legacy(1)).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.dropped, 1, "{:?}", done.diagnostics);
    assert_eq!(meta.get(&mark_key(position)).await.unwrap(), None);
}

/// The certification instant is the later of the step's instant and the loop clock's reading
/// taken after every class is read, so the marker's instant — where the gate's grace window
/// starts — is never earlier than a record the lap judged by. A clock that has moved on while
/// the pass read gives its own reading; one behind the step's instant gives the step's. The
/// commit that writes the marker ends the lap: its record goes with it, so no later walk resumes
/// from where this one stopped.
#[tokio::test]
async fn the_marker_records_the_later_of_the_steps_instant_and_the_clocks_reading() {
    for (clock, certified_at) in [(NOW + 7, NOW + 7), (NOW - 7, NOW)] {
        let meta = backend();
        put(&meta, mark_key(at(0, 77, 0)), legacy(1)).await;
        let done = run(&meta, &ManualClock::new(clock), NOW, P2_WINDOW)
            .await
            .unwrap();
        assert!(done.certified, "{:?}", done.diagnostics);
        assert_eq!(
            marker(&meta)
                .await
                .map(|marker| marker.certified_at_millis()),
            Some(certified_at),
            "the clock read {clock}, the step's instant was {NOW}"
        );
        assert_eq!(
            lap(&meta).await,
            None,
            "the commit that writes the marker deletes the lap's record"
        );
    }
}

/// A store under which the marker changes just before the next commit that writes it: `moved` is
/// put under [`MARKER_KEY`] on the store beneath — and nothing else is touched, not the fence and
/// not the lap record — between a certifying pass's reads and its marker commit.
struct MarkerMoved {
    inner: RedbMetadataStore,
    moved: Mutex<Option<Vec<u8>>>,
}

#[async_trait]
impl MetadataStore for MarkerMoved {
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
        if batch
            .puts
            .iter()
            .any(|(key, _)| key.as_slice() == MARKER_KEY)
        {
            let moved = self.moved.lock().unwrap().take();
            if let Some(value) = moved {
                put(&self.inner, MARKER_KEY.to_vec(), value).await;
            }
        }
        self.inner.commit(batch).await
    }
}

/// The marker commit requires the **marker as the pass read it**, beside the fence record and the
/// lap record: a marker that changed between a certifying pass's reads and its commit is not
/// written over, whoever changed it and with the lap record untouched. The pass reports its write
/// lost and certifies nothing. Both shapes of "as read": no marker at all, and a valid marker
/// whose instant was ahead of the clock, which the pass walked again to replace.
#[tokio::test]
async fn a_marker_that_changed_under_a_certifying_pass_is_not_written_over() {
    let ahead = NOW + DELTA_CLOCK_MILLIS + 1;
    for as_read in [None, Marker::new(None, ahead)] {
        let store = MarkerMoved {
            inner: backend(),
            moved: Mutex::new(None),
        };
        put(&store.inner, mark_key(at(0, 77, 0)), legacy(1)).await;
        if let Some(marker) = &as_read {
            put(&store.inner, MARKER_KEY.to_vec(), marker.encode()).await;
        }
        let other = Marker::new(None, ahead + 1).unwrap();
        *store.moved.lock().unwrap() = Some(other.encode());

        let done = pass(&store, P2_WINDOW).await;
        assert_eq!(*store.moved.lock().unwrap(), None, "the marker moved");
        assert!(!done.certified, "{as_read:?}");
        assert!(
            done.lap_lost,
            "{as_read:?}: the commit lost its precondition"
        );
        assert_eq!(
            marker(&store).await,
            Some(other),
            "{as_read:?}: the marker as the other writer left it"
        );
        assert!(
            lap(&store).await.is_some(),
            "{as_read:?}: nothing of the commit landed, the lap's delete included"
        );
    }
}

/// A structured mark whose own obligation is present but **does not decode** is still a mark
/// under its own obligation: the key names the retirement, whatever its value holds. The reading
/// is incomplete, naming the obligation, and the mark is judged as under an own obligation that
/// owes nothing the pass can read — **blocked** where a committed map names its position, never
/// a drop verdict that only the incomplete reading keeps from committing. No marker is written,
/// and the mark is left byte-identical. With the obligation readable again the committed map
/// still blocks; with the object gone too the lap certifies over the mark.
#[tokio::test]
async fn a_mark_whose_own_obligation_does_not_decode_is_still_under_its_own_obligation() {
    let meta = backend();
    create(&meta, "own-undecodable", 30, 77).await;
    let root = metadata::inode_key(30);
    let (obligation, readable, token) = chunks_obligation(9, &plan(77).chunk_refs());
    put(&meta, obligation.clone(), b"not an obligation".to_vec()).await;
    let position = at(0, 77, 0);
    let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
    put(&meta, mark_key(position), own.clone()).await;

    let reading = read_all(&meta).await;
    assert!(reading.incomplete, "the obligation does not decode");
    let judged = &reading.marks[&position];
    assert!(judged.evidence.own_present, "its key is there all the same");
    let verdict = judged.verdict();
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::SharedWithOwnObligation, root.as_slice())),
        "{verdict:?}"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(done.dropped, 0);
    assert_eq!(
        done.diagnostics.named,
        vec![
            (Cause::UnreadableRecord, obligation.clone()),
            (Cause::SharedWithOwnObligation, root.clone()),
        ]
    );
    assert_eq!(marker(&meta).await, None);

    put(&meta, obligation, readable).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::SharedWithOwnObligation, root.clone())],
        "the committed map still names the position"
    );
    delete(&meta, root).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    assert_eq!(
        meta.get(&mark_key(position)).await.unwrap(),
        Some(own),
        "left byte-identical throughout"
    );
}

/// A key under `mpu:` that spells no upload is **unreadable**: the reading cannot tell which
/// `sidx:` and `part:` ranges it stands for, so whatever those hold names positions this pass
/// does not know. The pass is blocked naming the key, drops nothing — not even a stale mark a
/// committed map names — and writes no marker; it is never skipped as if no session were there.
/// With the key gone the same store certifies, and the stale mark is dropped.
#[tokio::test]
async fn a_session_key_that_does_not_parse_is_unreadable() {
    let meta = backend();
    create(&meta, "beside", 30, 77).await;
    let position = at(0, 77, 0);
    put(&meta, mark_key(position), legacy(1)).await;
    let damaged = [MPU_PREFIX, b"not an upload id"].concat();
    assert!(parse_mpu_key(&damaged).is_err());
    put(&meta, damaged.clone(), b"{}".to_vec()).await;

    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::UnreadableRecord, damaged.clone())]
    );
    assert_eq!(done.dropped, 0, "an incomplete reading drops nothing");
    assert_eq!(marker(&meta).await, None);
    assert_eq!(
        meta.get(&mark_key(position)).await.unwrap(),
        Some(legacy(1))
    );

    delete(&meta, damaged).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    assert_eq!(done.dropped, 1);
    assert_eq!(meta.get(&mark_key(position)).await.unwrap(), None);
}

// ─────────────────────── the bound on staged namers (J6a) ───────────────────────

/// (J6a) The own-obligation exemption stops at the evidence a position keeps. A structured mark
/// under its own teardown obligation, which owes every part of its upload, is left while two of
/// that upload's part records name its position — both are kept, and both are owed. A third is
/// past [`STAGED_NAMERS`]: the position keeps only its key, which no payload is ever checked
/// against, so it blocks, naming that record. Only a damaged store holds three staged records
/// of one chunk, and the lap does not certify over one it cannot judge exactly.
#[tokio::test]
async fn j6a_a_staged_namer_past_the_bound_blocks_under_the_marks_own_obligation() {
    for (parts, blocked) in [
        (STAGED_NAMERS as u32, false),
        (STAGED_NAMERS as u32 + 1, true),
    ] {
        let meta = backend();
        for n in 1..=parts {
            staged_namer(&meta, 1, n, 77).await;
        }
        let (key, value, token) = session_obligation(1, 1, TEARDOWN);
        put(&meta, key, value).await;
        let position = at(0, 77, 0);
        let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
        put(&meta, mark_key(position), own.clone()).await;

        let reading = read_all(&meta).await;
        let judged = &reading.marks[&position];
        assert!(judged.evidence.own_present, "{parts} parts");
        assert_eq!(judged.evidence.staged.len(), STAGED_NAMERS, "{parts} parts");
        let verdict = judged.verdict();
        let done = pass(&meta, P2_WINDOW).await;
        if blocked {
            let past = staged_part_key(1, parts);
            assert_eq!(
                blocked_by(&verdict),
                Some((Cause::SharedWithOwnObligation, past.as_slice())),
                "{parts} parts: {verdict:?}"
            );
            assert_eq!(done.outcome, Reconciled::Blocked);
            assert_eq!(
                done.diagnostics.named,
                vec![(Cause::SharedWithOwnObligation, past)]
            );
            assert_eq!(marker(&meta).await, None);
        } else {
            assert!(
                matches!(verdict, Verdict::Leave),
                "{parts} parts, each owed: {verdict:?}"
            );
            assert!(done.certified, "{:?}", done.diagnostics);
        }
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(own),
            "{parts} parts: left byte-identical"
        );
    }
}

// ─────────────────────── an obligation's segment range ───────────────────────

/// A record in a segmented generation obligation's `seg:` range under a key the group does not
/// spell is **unreadable**, never a namer: no writer put it there, so what it holds says nothing
/// about what the obligation owes. The stray record names chunk 77 through a full placement, and
/// a stale mark sits on that chunk. The reading is incomplete, the pass reports the stray key and
/// drops nothing, and no marker is written. The same record under the group's next canonical key
/// does name the position — the mark is dropped under it and the lap certifies — so it is the
/// key alone that was refused.
#[tokio::test]
async fn a_stray_key_in_an_obligations_segment_range_is_unreadable_and_names_nothing() {
    let meta = segmented_backlog(false, 1).await;
    let group = backlog_group(0);
    let position = at(0, 77, 0);
    put(&meta, mark_key(position), legacy(1)).await;
    let record = metadata::encode(&SegmentRecord::new(plan(77).chunk_refs(), 4).unwrap());
    let mut stray = seg_range_prefix(&group);
    stray.extend_from_slice(b"1");
    assert!(
        metadata::parse_seg_key(&stray).is_err(),
        "not a segment key: its index is not the fixed width"
    );
    put(&meta, stray.clone(), record.clone()).await;

    let reading = read_all(&meta).await;
    assert!(reading.incomplete, "the range holds a record no key names");
    assert_eq!(
        reading.marks[&position].evidence.retained(),
        0,
        "and it names nothing"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::UnreadableRecord, stray.clone())]
    );
    assert_eq!((done.dropped, done.certified), (0, false));
    assert_eq!(marker(&meta).await, None);
    assert_eq!(
        meta.get(&mark_key(position)).await.unwrap(),
        Some(legacy(1))
    );

    // The same record under the group's own next key: a namer through a trusted placement.
    delete(&meta, stray).await;
    put(&meta, seg_key(&group, 1).unwrap(), record).await;
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(
        (done.dropped, done.certified),
        (1, true),
        "{:?}",
        done.diagnostics
    );
    assert_eq!(meta.get(&mark_key(position)).await.unwrap(), None);
}

// ─────────────────────── the fence record ───────────────────────

/// A fence record that does not decode names no generation: the pass is blocked naming it, begins
/// no lap and writes no marker — it is never read as "no fence record", which would let a lap
/// certify as `fence=none` over a store a restore fenced. Nor is a `fence=none` marker valid
/// under it, to the gate or to the cleanup. The block is counted like any other, by the time
/// the pass has ended. Once the record is repaired the lap certifies under the generation it
/// holds.
#[tokio::test]
async fn a_fence_record_that_does_not_decode_blocks_the_pass_and_keeps_the_gate_closed() {
    let meta = backend();
    put(&meta, mark_key(at(0, 300, 0)), legacy(1)).await;
    put(&meta, MPUFENCE_KEY.to_vec(), b"not a fence".to_vec()).await;

    let (done, exposed) = exported(pass(&meta, 8)).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert!(!done.certified);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::UnreadableRecord, MPUFENCE_KEY.to_vec())]
    );
    assert_eq!(
        counter(
            &exposed,
            "orphan_identity_blocks",
            Some(Cause::UnreadableRecord)
        ),
        1,
        "counted by the time the pass has ended, as on any other pass: {exposed}"
    );
    assert_eq!(marker(&meta).await, None);
    assert_eq!(lap(&meta).await, None, "no lap under a generation unread");

    let none = Marker::new(None, 0).unwrap();
    put(&meta, MARKER_KEY.to_vec(), none.encode()).await;
    assert!(
        !gate_open(&meta, u64::MAX, 10).await.unwrap(),
        "a marker for no fence record is not one for a fence record that does not decode"
    );
    let done = pass(&meta, 8).await;
    assert_eq!(
        done.outcome,
        Reconciled::Blocked,
        "nor does the cleanup read that marker as valid"
    );
    assert_eq!(marker(&meta).await, Some(none), "and it replaces nothing");

    let repaired = FenceGeneration::next(None).unwrap();
    put(&meta, MPUFENCE_KEY.to_vec(), metadata::encode(&repaired)).await;
    let done = pass(&meta, 8).await;
    assert!(done.certified, "{:?}", done.diagnostics);
    assert_eq!(
        marker(&meta).await,
        Marker::new(Some(repaired.generation()), NOW)
    );
}

// ─────────────────────────── pages inside one reading ───────────────────────────

/// A window reads at most its budget, however the backend pages it: over a backend whose pages
/// hold two rows, a window of three reads three marks of five and stops there — the lap resumes
/// after the third — and the next window reads the other two and reaches the ledger's end.
#[tokio::test]
async fn a_window_reads_no_more_than_its_budget_across_pages() {
    let meta = capped(2);
    for chunk in 0..5 {
        put(&meta, mark_key(at(0, 100 + chunk, 0)), legacy(1)).await;
    }
    let mut diagnostics = Diagnostics::default();
    let mut reading = Reading::default();
    let walked = reading
        .read_window(&meta, None, 3, &mut diagnostics)
        .await
        .unwrap();
    assert_eq!(reading.marks.len(), 3, "the budget, not the ledger");
    assert_eq!((walked.last, walked.at_end), (Some(at(0, 102, 0)), false));

    let mut reading = Reading::default();
    let walked = reading
        .read_window(&meta, walked.last, 3, &mut diagnostics)
        .await
        .unwrap();
    assert_eq!(reading.marks.len(), 2, "the rest of the ledger");
    assert_eq!((walked.last, walked.at_end), (Some(at(0, 104, 0)), true));
}

/// A staged record past the first page of its session's range still names its position: over a
/// backend whose pages hold two rows, the third `part:` record of one session and the third
/// `sidx:` entry of another each name a marked chunk, and each mark blocks on that record. A
/// reading that stopped at a range's first page would leave both marks unnamed, and certify.
#[tokio::test]
async fn a_staged_record_past_its_ranges_first_page_still_names_its_position() {
    let meta = capped(2);
    let (in_part, in_residue) = (at(0, 77, 0), at(1, 78, 1));
    for position in [in_part, in_residue] {
        put(&meta, mark_key(position), legacy(1)).await;
    }
    // Upload 1: three part records, the third naming chunk 77.
    for (n, chunk) in [(1, 501), (2, 502), (3, 77)] {
        staged_namer(&meta, 1, n, chunk).await;
    }
    // Upload 2: three owned entries of part 1, the last in key order naming chunk 78.
    let owner = upload(2);
    put(&meta, wyrd_core::multipart::mpu_key(&owner), b"{}".to_vec()).await;
    let placement = StagedPlacement::new(RS21, vec![0, 1, 2]).unwrap();
    let entry =
        metadata::encode(&OwnedEntry::new(owner.clone(), NOW + 60_000, placement).to_pending());
    let part = PartNumber::new(1).unwrap();
    for chunk in [601, 602, 78] {
        put(&meta, sidx_key(&owner, part, chunk), entry.clone()).await;
    }
    let (third_part, third_entry) = (staged_part_key(1, 3), sidx_key(&owner, part, 78));
    assert!(
        sidx_key(&owner, part, 602) < third_entry,
        "the third key of its range"
    );

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete, "every staged record read");
    for (position, record) in [(in_part, &third_part), (in_residue, &third_entry)] {
        let verdict = reading.marks[&position].verdict();
        assert_eq!(
            blocked_by(&verdict),
            Some((Cause::StagedNamed, record.as_slice())),
            "{position:?}: {verdict:?}"
        );
    }
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![
            (Cause::StagedNamed, third_part),
            (Cause::StagedNamed, third_entry)
        ]
    );
    assert_eq!(marker(&meta).await, None);
}

/// A `seg:` record past the first page of an obligation's group still names its chunks: over a
/// backend whose pages hold two rows, the third segment of a superseded generation names a marked
/// chunk through a full placement, and the mark is dropped under the obligation and that segment
/// record. A reading that stopped at the group's first page would leave the mark unnamed — GC's
/// input, on a position the generation still holds.
#[tokio::test]
async fn a_segment_past_the_first_page_of_an_obligations_group_still_names_its_chunks() {
    let meta = capped(2);
    let group = backlog_group(0);
    let position = at(0, 77, 0);
    put(&meta, mark_key(position), legacy(1)).await;
    for (index, chunk) in [(0_u32, 3_000_000), (1, 3_000_001), (2, 77)] {
        let segment = SegmentRecord::new(plan(chunk).chunk_refs(), 4 * u64::from(index)).unwrap();
        put(
            &meta,
            seg_key(&group, index).unwrap(),
            metadata::encode(&segment),
        )
        .await;
    }
    let (obligation, value) = segmented_generation_obligation(20_000, &group);
    put(&meta, obligation.clone(), value).await;

    let reading = read_all(&meta).await;
    assert!(!reading.incomplete, "every segment read");
    let verdict = reading.marks[&position].verdict();
    let Verdict::Drop(guard) = verdict else {
        panic!("a stale mark the generation names through a full placement: {verdict:?}");
    };
    let third = seg_key(&group, 2).unwrap();
    assert_eq!(
        guard
            .records
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect::<Vec<_>>(),
        [obligation.as_slice(), third.as_slice()],
        "under the obligation and the segment record that names the chunk"
    );
    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!(
        (done.dropped, done.certified),
        (1, true),
        "{:?}",
        done.diagnostics
    );
    assert_eq!(meta.get(&mark_key(position)).await.unwrap(), None);
}

// ─────────────────────── a mark's own obligation, absent or shared ───────────────────────

/// A structured mark whose own obligation is gone is judged as any other stale mark is: dropped
/// where a committed map names its position, blocked where a staged record does, left where
/// nothing does. The "its own obligation holds it" rule needs that obligation present — a mark
/// that merely names one is not left on a position a staged record holds, nor kept on one a
/// committed map names.
#[tokio::test]
async fn a_structured_mark_whose_own_obligation_is_absent_is_judged_as_any_stale_mark() {
    let meta = backend();
    // The token of an obligation that is not in the store.
    let (_, _, token) = session_obligation(9, 1, TEARDOWN);
    let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
    create(&meta, "named", 10, 77).await;
    staged_namer(&meta, 1, 1, 78).await;
    let (committed, staged, unnamed) = (at(0, 77, 0), at(0, 78, 0), at(0, 79, 0));
    for position in [committed, staged, unnamed] {
        put(&meta, mark_key(position), own.clone()).await;
    }

    let reading = read_all(&meta).await;
    for position in [committed, staged, unnamed] {
        let judged = &reading.marks[&position];
        assert_eq!(judged.own.as_ref(), Some(&token), "{position:?}");
        assert!(!judged.evidence.own_present, "{position:?}");
    }
    let verdict = reading.marks[&committed].verdict();
    let Verdict::Drop(guard) = verdict else {
        panic!("a stale mark a committed map names: {verdict:?}");
    };
    assert_eq!(
        guard.records.first().map(|(key, _)| key.as_slice()),
        Some(metadata::inode_key(10).as_slice())
    );
    let verdict = reading.marks[&staged].verdict();
    let record = staged_part_key(1, 1);
    assert_eq!(
        blocked_by(&verdict),
        Some((Cause::StagedNamed, record.as_slice())),
        "{verdict:?}"
    );
    let verdict = reading.marks[&unnamed].verdict();
    assert!(matches!(verdict, Verdict::Leave), "{verdict:?}");

    let done = pass(&meta, P2_WINDOW).await;
    assert_eq!((done.dropped, done.outcome), (1, Reconciled::Blocked));
    assert_eq!(done.diagnostics.named, vec![(Cause::StagedNamed, record)]);
    assert_eq!(meta.get(&mark_key(committed)).await.unwrap(), None);
    for position in [staged, unnamed] {
        assert_eq!(
            meta.get(&mark_key(position)).await.unwrap(),
            Some(own.clone()),
            "{position:?}: left byte-identical"
        );
    }
}

/// A second session-scoped obligation of a mark's upload names the staged records it owes
/// whichever of the two kinds it owes: parts only, or the residue only. One upload holds a part
/// record naming chunk 77 and an owned entry naming chunk 78, each position marked under the
/// session's teardown obligation, which owes both — so both marks are left. A second obligation
/// owing only part 1 blocks the first mark and not the second; one owing only the residue blocks
/// the second and not the first.
#[tokio::test]
async fn j6_another_obligation_owing_only_parts_or_only_the_residue_names_what_it_owes() {
    let (in_part, in_residue) = (at(0, 77, 0), at(0, 78, 0));
    for (owed, blocks) in [
        (None, None),
        (Some(r#"{"parts":[[1,1]]}"#), Some(in_part)),
        (Some(r#"{"session":true}"#), Some(in_residue)),
    ] {
        let meta = backend();
        staged_namer(&meta, 1, 1, 77).await;
        let owner = upload(1);
        let placement = StagedPlacement::new(RS21, vec![0, 1, 2]).unwrap();
        let entry =
            metadata::encode(&OwnedEntry::new(owner.clone(), NOW + 60_000, placement).to_pending());
        put(
            &meta,
            sidx_key(&owner, PartNumber::new(2).unwrap(), 78),
            entry,
        )
        .await;
        let (key, value, token) = session_obligation(1, 2, TEARDOWN);
        put(&meta, key, value).await;
        let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
        for position in [in_part, in_residue] {
            put(&meta, mark_key(position), own.clone()).await;
        }
        let other = match owed {
            Some(owed) => {
                let (key, value, _) = session_obligation(1, 1, owed);
                put(&meta, key.clone(), value).await;
                Some(key)
            }
            None => None,
        };

        let reading = read_all(&meta).await;
        for position in [in_part, in_residue] {
            let judged = &reading.marks[&position];
            assert!(judged.evidence.own_present, "{owed:?} {position:?}");
            let verdict = judged.verdict();
            if blocks == Some(position) {
                assert_eq!(
                    blocked_by(&verdict),
                    Some((Cause::SharedWithOwnObligation, other.as_deref().unwrap())),
                    "{owed:?} {position:?}: {verdict:?}"
                );
            } else {
                assert!(
                    matches!(verdict, Verdict::Leave),
                    "{owed:?} {position:?}: {verdict:?}"
                );
            }
        }
        let done = pass(&meta, P2_WINDOW).await;
        assert_eq!(done.certified, blocks.is_none(), "{owed:?}");
    }
}

/// An owned `sidx:` entry of upload `upload` naming `chunk` — a staged chunk no part record has
/// taken over, the session's residue — with its session's `mpu:` key: the entry's key.
async fn staged_residue(meta: &dyn MetadataStore, upload: u64, chunk: ChunkId) -> Vec<u8> {
    let id = self::upload(upload);
    put(meta, wyrd_core::multipart::mpu_key(&id), b"{}".to_vec()).await;
    let placement = StagedPlacement::new(RS21, vec![0, 1, 2]).unwrap();
    let entry = OwnedEntry::new(id.clone(), NOW + 60_000, placement).to_pending();
    let key = sidx_key(&id, PartNumber::new(2).unwrap(), chunk);
    put(meta, key.clone(), metadata::encode(&entry)).await;
    key
}

/// (J6a) The own-obligation exemption stops at the mark's **own upload**. A session-scoped
/// obligation owes staged records of its own session and of no other, so another upload's record
/// naming the position is never one the mark's own obligation owes — not a part of the very number
/// its `{parts}` holds, not a part under `all`, not a residue entry under `{session}`.
///
/// Two uploads each hold a staged record naming chunk 77, of the same kind and — for a part — the
/// same number, so the upload alone tells them apart; the mark's own upload's record names chunk
/// 78 too. Both positions are marked under the own upload's obligation. The position only the own
/// record names is left. The shared one is **blocked**, naming the other upload's record — never
/// the own, exempt one — whichever of the two sessions the staged reading meets first. The pass
/// writes no marker and leaves both marks byte-identical. With the other upload's record gone the
/// same store certifies: that record was the only block.
#[tokio::test]
async fn j6a_a_staged_record_of_another_upload_is_never_owed_by_the_marks_own_obligation() {
    #[derive(Debug, Clone, Copy)]
    enum Kind {
        Part,
        Residue,
    }
    let (shared, alone) = (at(0, 77, 0), at(0, 78, 0));
    for (owed, kind) in [
        (r#"{"parts":[[1,1]]}"#, Kind::Part),
        (TEARDOWN, Kind::Part),
        (TEARDOWN, Kind::Residue),
        (r#"{"session":true}"#, Kind::Residue),
    ] {
        // Sessions are read in key order: the mark's own upload first, then the other one first.
        for (mine, theirs) in [(1, 2), (2, 1)] {
            let case = format!("{owed} against another upload's {kind:?}, own upload {mine}");
            let meta = backend();
            let (own_record, their_record) = match kind {
                Kind::Part => {
                    let both = [plan(77).chunk_refs(), plan(78).chunk_refs()].concat();
                    staged_part(&meta, mine, 1, &both).await;
                    staged_namer(&meta, theirs, 1, 77).await;
                    (staged_part_key(mine, 1), staged_part_key(theirs, 1))
                }
                Kind::Residue => {
                    staged_residue(&meta, mine, 78).await;
                    (
                        staged_residue(&meta, mine, 77).await,
                        staged_residue(&meta, theirs, 77).await,
                    )
                }
            };
            let (key, value, token) = session_obligation(mine, 1, owed);
            put(&meta, key.clone(), value).await;
            let own = encode_orphan_mark(&OrphanMark::structured(1, token.to_string()).unwrap());
            for position in [shared, alone] {
                put(&meta, mark_key(position), own.clone()).await;
            }

            let reading = read_all(&meta).await;
            assert!(!reading.incomplete, "{case}");
            let judged = &reading.marks[&shared];
            assert!(judged.evidence.own_present, "{case}");
            let mut namers: Vec<&[u8]> = judged
                .evidence
                .staged
                .iter()
                .map(|namer| namer.key.as_slice())
                .collect();
            namers.sort_unstable();
            let mut both_records = [own_record.as_slice(), their_record.as_slice()];
            both_records.sort_unstable();
            assert_eq!(namers, both_records, "{case}: both records name it");
            assert_eq!(
                judged.evidence.staged_overflow, None,
                "{case}: neither is past the bound"
            );
            let verdict = judged.verdict();
            assert_eq!(
                blocked_by(&verdict),
                Some((Cause::SharedWithOwnObligation, their_record.as_slice())),
                "{case}: {verdict:?}"
            );
            let verdict = reading.marks[&alone].verdict();
            assert!(
                matches!(verdict, Verdict::Leave),
                "{case}: the own upload's record is owed: {verdict:?}"
            );

            let done = pass(&meta, P2_WINDOW).await;
            assert_eq!(done.outcome, Reconciled::Blocked, "{case}");
            assert_eq!(
                done.diagnostics.named,
                vec![(Cause::SharedWithOwnObligation, their_record.clone())],
                "{case}"
            );
            assert_eq!(marker(&meta).await, None, "{case}");

            delete(&meta, their_record).await;
            let done = pass(&meta, P2_WINDOW).await;
            assert!(
                done.certified,
                "{case}: the other upload's record was the only block: {:?}",
                done.diagnostics
            );
            for position in [shared, alone] {
                assert_eq!(
                    meta.get(&mark_key(position)).await.unwrap(),
                    Some(own.clone()),
                    "{case}: {position:?} left byte-identical"
                );
            }
        }
    }
}

/// (P2) The index a session-scoped obligation reaches positions through lists a position once
/// under each upload that names it: under both of two uploads naming one position, and once —
/// not once per record — under an upload naming a position twice.
#[tokio::test]
async fn p2_a_position_is_listed_once_under_each_upload_that_names_it() {
    let meta = backend();
    let (shared, twice) = (at(0, 77, 0), at(0, 78, 0));
    for position in [shared, twice] {
        put(&meta, mark_key(position), legacy(1)).await;
    }
    staged_namer(&meta, 1, 1, 77).await;
    staged_namer(&meta, 2, 1, 77).await;
    staged_namer(&meta, 3, 1, 78).await;
    staged_namer(&meta, 3, 2, 78).await;

    let reading = read_all(&meta).await;
    assert_eq!(reading.by_upload.len(), 3);
    for (n, listed) in [(1, shared), (2, shared), (3, twice)] {
        assert_eq!(
            reading.by_upload.get(&upload(n)),
            Some(&vec![listed]),
            "upload {n}"
        );
    }
}

// ─────────────────────────────── the drop batches ───────────────────────────────

/// What `batch` carries beyond its one lap-record precondition — its operations and its bytes,
/// counted as the two budgets count them (`crate::reaper`, `fence_cost`): every precondition, put
/// and delete is one operation, and every key and value is counted.
fn carried(batch: &WriteBatch) -> (usize, usize) {
    let required = batch
        .preconditions
        .iter()
        .filter(|pre| pre.key.as_slice() != LAP_KEY);
    let ops = required.clone().count() + batch.puts.len() + batch.deletes.len();
    let bytes = required
        .map(|pre| pre.key.len() + pre.expected.as_ref().map_or(0, Bytes::len))
        .chain(
            batch
                .puts
                .iter()
                .map(|(key, value)| key.len() + value.len()),
        )
        .chain(batch.deletes.iter().map(Vec::len))
        .sum();
    (ops, bytes)
}

/// A drop counts against a batch's budgets exactly what it adds to the batch: for a guard of one
/// record and for a guard of two, the operations and the bytes [`Drop::ops`] and [`Drop::bytes`]
/// answer are those of the batch dropping it alone, its lap-record precondition aside.
#[test]
fn a_drop_counts_exactly_what_it_adds_to_its_batch() {
    let lap = Bytes::from_static(b"the lap record as the pass read it");
    for records in [1_usize, 2] {
        let position = at(0, 77, 0);
        let drop = Drop {
            position,
            key: mark_key(position),
            value: legacy(1),
            guard: Guard {
                records: (0..records)
                    .map(|n| {
                        (
                            format!("guard:{n}").into_bytes(),
                            Bytes::from(vec![b'x'; 100 + 31 * n]),
                        )
                    })
                    .collect(),
            },
        };
        let batch = drop_batch(&[&drop], &lap);
        assert_eq!(
            batch.preconditions.len(),
            2 + records,
            "the lap record, the mark and its guard"
        );
        assert_eq!(batch.deletes, vec![mark_key(position)]);
        assert_eq!(
            (drop.ops(), drop.bytes()),
            carried(&batch),
            "{records} guard records"
        );
    }
}

/// One drop batch as [`Measured`] saw it: the marks it deletes, and what it carries
/// ([`carried`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sent {
    drops: usize,
    ops: usize,
    bytes: usize,
}

/// A store that measures every drop batch it is sent, and that can let a writer in just before
/// one: `moved` is written to the store under it before the next drop batch commits — a record
/// that changed between the pass's reading and its commit.
struct Measured {
    inner: RedbMetadataStore,
    moved: Mutex<Option<(Vec<u8>, Vec<u8>)>>,
    sent: Mutex<Vec<Sent>>,
}

impl Measured {
    fn over(inner: RedbMetadataStore) -> Self {
        Self {
            inner,
            moved: Mutex::new(None),
            sent: Mutex::new(Vec::new()),
        }
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl MetadataStore for Measured {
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
        let drops = batch
            .deletes
            .iter()
            .filter(|key| key.starts_with(ORPHAN_PREFIX))
            .count();
        if drops > 0 {
            let moved = self.moved.lock().unwrap().take();
            if let Some((key, value)) = moved {
                put(&self.inner, key, value).await;
            }
            let (ops, bytes) = carried(&batch);
            self.sent.lock().unwrap().push(Sent { drops, ops, bytes });
        }
        self.inner.commit(batch).await
    }
}

/// A window's drops are committed in batches inside the operation budget: 130 marks, each dropped
/// under two records — four operations a drop — go in two batches, the first holding every drop
/// that fits beside the batch's lap-record precondition ([`MAX_BATCH_OPS`] less one, so 124 of
/// them), and no batch is sent past the budget.
#[tokio::test]
async fn a_windows_drops_are_batched_inside_the_operation_budget() {
    const DROPS: usize = 130;
    let store = Measured::over(segmented_backlog(false, DROPS as u64).await);
    for n in 0..DROPS as u128 {
        put(&store.inner, mark_key(at(0, 3_000_000 + n, 0)), legacy(1)).await;
    }
    let done = pass(&store, 2 * DROPS).await;
    assert_eq!(
        (done.dropped, done.certified),
        (DROPS, true),
        "{:?}",
        done.diagnostics
    );

    let sent = store.sent();
    let fits = (MAX_BATCH_OPS as usize - 1) / 4;
    assert_eq!(
        sent.iter().map(|batch| batch.drops).collect::<Vec<_>>(),
        [fits, DROPS - fits],
        "every drop that fits, and the rest"
    );
    for batch in sent {
        assert_eq!(
            batch.ops,
            4 * batch.drops,
            "a drop: its mark required, its two guard records, its delete"
        );
        assert!(
            batch.ops < MAX_BATCH_OPS as usize,
            "with the lap-record precondition: {batch:?}"
        );
        assert!(batch.bytes as u64 <= MAX_BATCH_BYTES, "{batch:?}");
    }
}

/// … and inside the byte budget: 130 marks, each dropped under its own obligation of some 44 KB —
/// three operations a drop, so the operation budget would take them all in one batch — go in two
/// batches, the first holding every drop whose bytes fit [`MAX_BATCH_BYTES`] and no more.
#[tokio::test]
async fn a_windows_drops_are_batched_inside_the_byte_budget() {
    const DROPS: usize = 130;
    let store = Measured::over(backend());
    // 157 chunk refs no mark is on, each near its widest: a `{chunks}` list near its largest.
    let wide: Vec<ChunkRef> = (0..157)
        .map(|n| ChunkRef {
            id: u128::MAX - n,
            scheme: metadata::EcScheme::ReedSolomon { k: 5, m: 3 },
            len: 4,
            placement: (0..8).map(|d| u64::MAX - d).collect(),
        })
        .collect();
    for n in 0..DROPS as u64 {
        let chunk = 1_000 + u128::from(n);
        let mut chunks = plan(chunk).chunk_refs();
        chunks.extend(wide.iter().cloned());
        let (key, value, _) = chunks_obligation(n, &chunks);
        put(&store.inner, key, value).await;
        put(&store.inner, mark_key(at(0, chunk, 0)), legacy(1)).await;
    }
    let done = pass(&store, 2 * DROPS).await;
    assert_eq!(
        (done.dropped, done.certified),
        (DROPS, true),
        "{:?}",
        done.diagnostics
    );

    let sent = store.sent();
    let budget = usize::try_from(MAX_BATCH_BYTES).unwrap();
    let each = sent[0].bytes / sent[0].drops;
    assert_eq!(sent[0].bytes, each * sent[0].drops, "every drop one size");
    let fits = budget / each;
    assert!(
        fits < DROPS && DROPS * 3 < MAX_BATCH_OPS as usize,
        "the bytes bind, not the operations: {each} bytes a drop"
    );
    assert_eq!(
        sent.iter().map(|batch| batch.drops).collect::<Vec<_>>(),
        [fits, DROPS - fits],
        "every drop that fits, and the rest"
    );
    for batch in sent {
        assert_eq!(batch.bytes, each * batch.drops, "{batch:?}");
        assert!(batch.bytes <= budget, "{batch:?}");
        assert!(batch.ops < MAX_BATCH_OPS as usize, "{batch:?}");
    }
}

/// A batch that loses a precondition is retried drop by drop. One guard record of five is
/// rewritten between the pass's reading and its commit, so the batch of five loses; four drops
/// then land alone and are counted, and the fifth — its mark still as read, its guard moved — is
/// unsettled: named, left in place, and the lap does not certify. The next lap judges that mark
/// by the record as it now stands, which no longer names it.
#[tokio::test]
async fn a_batch_that_loses_a_precondition_is_retried_drop_by_drop() {
    let store = Measured::over(backend());
    let position = |n: u64| at(0, 1_000 + u128::from(n), 0);
    for n in 0..5 {
        let (key, value, _) = chunks_obligation(n, &plan(position(n).1.chunk).chunk_refs());
        put(&store.inner, key, value).await;
        put(&store.inner, mark_key(position(n)), legacy(1)).await;
    }
    // Obligation 2 rewritten to name another chunk, before the batch commits.
    let (key, value, _) = chunks_obligation(2, &plan(2_000).chunk_refs());
    *store.moved.lock().unwrap() = Some((key, value));

    let done = pass(&store, P2_WINDOW).await;
    assert_eq!((done.dropped, done.moot, done.unsettled), (4, 0, 1));
    assert_eq!(done.outcome, Reconciled::Blocked);
    assert_eq!(
        done.diagnostics.named,
        vec![(Cause::UnsettledDrop, mark_key(position(2)))]
    );
    assert_eq!(
        store
            .sent()
            .iter()
            .map(|batch| batch.drops)
            .collect::<Vec<_>>(),
        [5, 1, 1, 1, 1, 1],
        "the batch, then each drop alone"
    );
    assert_eq!(marker(&store).await, None);
    for n in 0..5 {
        assert_eq!(
            store.get(&mark_key(position(n))).await.unwrap(),
            (n == 2).then(|| legacy(1)),
            "mark {n}"
        );
    }

    let again = pass(&store, P2_WINDOW).await;
    assert!(again.certified, "{:?}", again.diagnostics);
    assert_eq!(again.dropped, 0);
    assert_eq!(
        store.get(&mark_key(position(2))).await.unwrap(),
        Some(legacy(1)),
        "named by nothing now: left, GC's ordinary input"
    );
}

// ─────────────────────────────── the read-through ───────────────────────────────

/// The read-through store hands on what the store under it holds and remembers every value it
/// hands out, whichever read returned it — a point read, a page, or a whole-prefix scan — in the
/// order read; an absent key is remembered as nothing, and it commits nothing.
#[tokio::test]
async fn the_read_through_remembers_every_value_it_hands_out() {
    let meta = backend();
    let rows: Vec<(Vec<u8>, Bytes)> = [("k:1", "one"), ("k:2", "two"), ("k:3", "three")]
        .into_iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), Bytes::from(value)))
        .collect();
    for (key, value) in &rows {
        put(&meta, key.clone(), value.clone()).await;
    }

    let observed = Observed::new(&meta);
    assert_eq!(observed.scan(b"k:").await.unwrap(), rows);
    assert_eq!(observed.into_seen(), rows, "a scan's rows, each remembered");

    let observed = Observed::new(&meta);
    assert_eq!(observed.get(b"k:2").await.unwrap(), Some(rows[1].1.clone()));
    assert_eq!(observed.get(b"k:9").await.unwrap(), None);
    let (page, _) = observed.scan_page(b"k:", None, 2).await.unwrap();
    assert_eq!(page, rows[..2]);
    assert!(
        observed
            .commit(WriteBatch::new().put(b"k:4".to_vec(), Bytes::from("four")))
            .await
            .is_err(),
        "read-only"
    );
    assert_eq!(
        observed.into_seen(),
        [rows[1].clone(), rows[0].clone(), rows[1].clone()],
        "the point read, then the page"
    );
    assert_eq!(meta.get(b"k:4").await.unwrap(), None);
}

/// A store that refuses every read for the value under `k:2`, with the rows beside it.
struct Refusing(Vec<(Vec<u8>, Bytes)>);

impl Refusing {
    fn refusal<T>(&self) -> Result<T> {
        Err(Box::new(ValueCeilingExceeded {
            ceiling: 10,
            oversized: vec![wyrd_traits::OversizedValue {
                key: b"k:2".to_vec(),
                bytes: 11,
            }],
            admissible: self.0.clone(),
            next: None,
        }))
    }
}

#[async_trait]
impl MetadataStore for Refusing {
    async fn get(&self, _: &[u8]) -> Result<Option<Bytes>> {
        self.refusal()
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, _: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.refusal()
    }

    async fn scan_page(&self, _: &[u8], _: Option<&[u8]>, _: usize) -> Result<ScanPage> {
        self.refusal()
    }

    async fn commit(&self, _: WriteBatch) -> Result<CommitOutcome> {
        unreachable!("the read-through commits nothing")
    }
}

/// The rows a refusal carries are handed out with it, so they are remembered; the refused one has
/// no value to remember, and the refusal reaches the caller as it was.
#[tokio::test]
async fn the_read_through_remembers_the_rows_beside_a_refused_one() {
    let rows = [("k:1", "one"), ("k:3", "three")]
        .map(|(key, value)| (key.as_bytes().to_vec(), Bytes::from(value)));
    let meta = Refusing(rows.to_vec());

    let observed = Observed::new(&meta);
    let scanned = observed.scan(b"k:").await.unwrap_err();
    let paged = observed.scan_page(b"k:", None, 3).await.unwrap_err();
    for fault in [scanned, paged] {
        let refusal = fault.downcast_ref::<ValueCeilingExceeded>().unwrap();
        assert_eq!(refusal.oversized[0].key, b"k:2");
        assert_eq!(refusal.admissible, rows);
    }
    assert_eq!(observed.into_seen(), [rows.clone(), rows].concat());
}
