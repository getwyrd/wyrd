//! Unit tests of the retirement routing (#1085), in two parts.
//!
//! First this module's own helpers: the budget is counted as the batch is built, at its exact
//! edges, for the inline batch and the routed one; the obligation's value ceiling at its exact
//! edge, and the segment records a longer chunk list becomes, for the longest roots the store
//! holds; and each refusal's fields, text and source.
//!
//! Then the routing through the public operations — [`unlink`] and both superseding commits —
//! over a real (in-memory redb) store that records every batch sent: which states of the
//! orphan-identity marker and the fence record open the gate, the exact batch each route sends,
//! the typed refusal of a generation an obligation could not name whole, a segmented generation
//! retired under the removal's own read, and a store fault under the proof. The marker is
//! written with its own codec, as the cleanup that certifies it writes it: this crate cannot run
//! the custodian's cleanup (ADR-0010). The cleanup certifying, the drain and GC are driven end
//! to end in `crates/custodian/tests/retirement_routing.rs`.

use super::*;
use crate::multipart::{
    decode_retire_obligation, retire_key, FenceGeneration, RetireMode, RetireToken,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use wyrd_metadata_redb::RedbMetadataStore;

// ─────────────────────────── the module's own helpers ───────────────────────────

fn flat(count: u64) -> InodeRecord {
    let chunks = (0..count)
        .map(|i| ChunkRef {
            id: ChunkId::from(i) + 1,
            scheme: EcScheme::ReedSolomon { k: 6, m: 3 },
            len: 4 << 20,
            placement: (0..9).collect(),
        })
        .collect::<Vec<_>>();
    InodeRecord {
        size: count * (4 << 20),
        chunk_map: chunks.into(),
        state: InodeState::Committed,
        version: 7,
        etag: None,
        content_type: None,
        modified: None,
    }
}

/// `count` references to chunk 1, one byte each: the shortest reference there is, and as a record
/// written before placement was recorded spells it, the one that grows most when encoded again.
fn shortest(count: usize) -> Vec<ChunkRef> {
    let chunk = ChunkRef {
        id: 1,
        scheme: EcScheme::None,
        len: 1,
        placement: Vec::new(),
    };
    vec![chunk; count]
}

/// `chunks` as the committed root of version `version`, `modified` set as every writer sets it.
fn root_of(chunks: Vec<ChunkRef>, version: u64) -> InodeRecord {
    InodeRecord {
        size: checked_chunk_bytes(&chunks).unwrap(),
        version,
        ..committed(ChunkMap::Flat(chunks), 0)
    }
}

/// The segment group the obligation of `owed` names.
fn group_of(owed: &OwedGeneration) -> SegmentGroup {
    match named(owed) {
        RetiredMap::Segmented(group) => group,
        RetiredMap::Flat(chunks) => panic!("a list of {} chunks, not a group", chunks.len()),
    }
}

/// The chunks the records of `owed` name, in order, each record checked on the way: its key is the
/// next of the group its obligation names, and its value decodes, and is one the drain can read.
fn spilled(owed: &OwedGeneration) -> Vec<ChunkRef> {
    let group = group_of(owed);
    let whole = |(index, row): (usize, &Row)| {
        assert_eq!(row.key, seg_key(&group, index as u32).unwrap());
        assert!(row.value.len() <= MAX_VALUE_BYTES);
        decode::<SegmentRecord>(&row.value).unwrap().into_chunks()
    };
    owed.rows.iter().enumerate().flat_map(whole).collect()
}

/// The map the obligation of `owed` names, read back through the decoder the drain uses.
fn named(owed: &OwedGeneration) -> RetiredMap {
    let value = owed.obligation.value();
    assert!(value.len() <= RETIRE_VALUE_CEILING, "{} bytes", value.len());
    let (_, _, payload) = decode_retire_obligation(&owed.obligation.key(), &value).unwrap();
    payload.generation().expect("a generation").map().clone()
}

/// The ceiling is exact: a chunk list whose obligation is [`RETIRE_VALUE_CEILING`] bytes is named by
/// the obligation itself, and one byte longer it is written out as `seg:` records, every chunk once
/// and in order, under a group of its own, which the obligation names instead.
#[test]
fn the_cursor_ceiling_edge_is_exact() {
    let chunk = |id: ChunkId| ChunkRef {
        id,
        scheme: EcScheme::ReedSolomon { k: 6, m: 3 },
        len: 4 << 20,
        placement: (0..9).collect(),
    };
    let bytes = |chunks: &[ChunkRef]| {
        RetireObligation::superseded_generation(3, 7, RetiredMap::Flat(chunks.to_vec()))
            .unwrap()
            .value()
            .len()
    };
    // As many one-digit ids as fit under the ceiling, then the shortfall made up a digit at
    // a time: `10^n` spells `n` bytes more than `1`.
    let each = bytes(&[chunk(1), chunk(1)]) - bytes(&[chunk(1)]);
    let count = (RETIRE_VALUE_CEILING - (bytes(&[chunk(1)]) - each)) / each;
    let mut chunks = vec![chunk(1); count];
    let mut short = RETIRE_VALUE_CEILING - bytes(&chunks);
    assert!(short < each, "{short} bytes short of the ceiling");
    for chunk in &mut chunks {
        let digits = short.min(38);
        chunk.id = 10_u128.pow(digits as u32);
        short -= digits;
    }
    assert_eq!(bytes(&chunks), RETIRE_VALUE_CEILING);

    let at = owed_generation("unlink", 3, &root_of(chunks.clone(), 7)).unwrap();
    assert_eq!(at.obligation.value().len(), RETIRE_VALUE_CEILING);
    assert_eq!(named(&at), RetiredMap::Flat(chunks.clone()));
    assert!(at.rows.is_empty(), "named by the obligation alone");

    let last = chunks.last_mut().unwrap();
    assert_eq!(last.id, 1, "an id with a digit to spare");
    last.id = 10;
    let past = owed_generation("unlink", 3, &root_of(chunks.clone(), 7)).unwrap();
    assert!(!past.rows.is_empty());
    assert_eq!(spilled(&past), chunks, "every chunk, in order");
}

/// The group a removal writes a chunk list under is one object's alone. Two objects retired under
/// one inode and version, as an inode id handed out again allows, have the same obligation key, so
/// it is the obligation's value that must tell them apart: a drain still in flight for the first
/// deletes the obligation only if the value is the one it read. One chunk id, or one placement, is
/// enough to tell. The same removal tried again names the same group, and no upload's segments
/// carry its epoch.
#[test]
fn a_retired_groups_name_is_one_objects_alone() {
    let owed = |inode, version, chunks: &[ChunkRef]| {
        owed_generation("unlink", inode, &root_of(chunks.to_vec(), version)).unwrap()
    };
    let list = flat(1_100).chunk_map.as_flat().unwrap().to_vec();
    let first = owed(3, 7, &list);
    assert_eq!(group_of(&first).epoch(), 0);
    assert_eq!(owed(3, 7, &list), first, "the same removal again");

    let (mut other, mut moved) = (list.clone(), list.clone());
    other[1_099].id = 2_000;
    moved[1_099].placement.swap(0, 1);
    for (case, chunks) in [("another chunk", other), ("another placement", moved)] {
        let next = owed(3, 7, &chunks);
        assert_eq!(next.obligation.key(), first.obligation.key(), "{case}");
        assert_ne!(next.obligation.value(), first.obligation.value(), "{case}");
        assert_ne!(group_of(&next), group_of(&first), "{case}");
    }
    // One list retired under other generations: no record of the one is a record of the other.
    for (inode, version) in [(3, 8), (4, 7), (37, 7)] {
        let next = group_of(&owed(inode, version, &list));
        assert_ne!(next, group_of(&first), "inode {inode} version {version}");
    }
}

/// The cost of the longest chunk lists the store can hold stays a small part of the batch budget,
/// whatever their scheme and age: at most twenty records, two operations each. The most records
/// come of the most references, which is the shortest one stored as a record written before
/// placement was recorded spells it; encoded again, that list alone is half as long again as the
/// store's ceiling. Measured as stored, not as encoded again.
#[test]
fn the_longest_storable_roots_cost_at_most_twenty_records() {
    // Stored without the field, as `#[serde(default)]` reads it.
    let legacy = |chunks: Vec<ChunkRef>| {
        let text = String::from_utf8(encode(&root_of(chunks, 1)).to_vec()).unwrap();
        text.replace(",\"placement\":[]", "")
    };
    let as_stored = |chunks: Vec<ChunkRef>| {
        let encoded = encode(&root_of(chunks, 1)).to_vec();
        String::from_utf8(encoded).unwrap()
    };
    let of = |scheme: EcScheme, placed: bool, count: usize| -> Vec<ChunkRef> {
        let mut chunk = shortest(1).remove(0);
        chunk.scheme = scheme;
        if placed {
            chunk.placement = (0..u64::from(chunk.fragment_count())).collect();
        }
        vec![chunk; count]
    };
    let wide = EcScheme::ReedSolomon { k: 255, m: 255 };
    type Spelling<'a> = &'a dyn Fn(Vec<ChunkRef>) -> String;
    let cases: [(&str, EcScheme, bool, Spelling<'_>, usize); 4] = [
        ("legacy, one fragment", EcScheme::None, false, &legacy, 20),
        ("legacy, RS(6,3)", RS63, false, &legacy, 12),
        ("placed, RS(6,3)", RS63, true, &as_stored, 8),
        ("placed, RS(255,255)", wide, true, &as_stored, 3),
    ];
    for (case, scheme, placed, spell, records) in cases {
        let (one, two) = (
            spell(of(scheme, placed, 1)).len(),
            spell(of(scheme, placed, 2)).len(),
        );
        let count = 1 + (MAX_VALUE_BYTES - one) / (two - one);
        // No reference more fits; the bytes left over are spent on longer ids, a digit each.
        let mut chunks = of(scheme, placed, count);
        let mut spare = MAX_VALUE_BYTES - spell(chunks.clone()).len();
        for chunk in &mut chunks {
            let digits = spare.min(38);
            chunk.id = 10_u128.pow(digits as u32);
            spare -= digits;
        }
        let stored = spell(chunks);
        assert_eq!(stored.len(), MAX_VALUE_BYTES, "{case}: as long as can be");

        // The longest names of a generation, so its obligation is at its longest too.
        let mut prior: InodeRecord = decode(stored.as_bytes()).unwrap();
        prior.version = u64::MAX;
        let owed = owed_generation("unlink", u64::MAX, &prior).unwrap();
        let chunks = prior.chunk_map.as_flat().unwrap();
        assert_eq!(spilled(&owed), chunks, "{case}");
        assert_eq!(owed.rows.len(), records, "{case}: {count} chunks");

        let batch = owed.installed(WriteBatch::new());
        assert_eq!(batch_ops(&batch), 2 + 2 * records as u64, "{case}");
        assert!(batch_bytes(&batch) < 200_000, "{case}");
        let mutated: BTreeSet<_> = batch.puts.iter().map(|(key, _)| key.clone()).collect();
        let pinned: BTreeSet<_> = batch.preconditions.iter().map(|p| p.key.clone()).collect();
        assert_eq!(mutated.len(), batch.puts.len(), "{case}: no key put twice");
        assert_eq!(mutated, pinned, "{case}");
        assert!(batch.preconditions.iter().all(|p| p.expected.is_none()));
    }
}

/// A list too long for its obligation that no segment record can hold — a run of chunks of no
/// bytes, which no writer makes — is refused as damage, the fault kept as the refusal's source.
#[test]
fn a_long_list_of_chunks_of_no_bytes_is_refused_as_damage() {
    let mut chunks = shortest(3_000);
    for chunk in &mut chunks {
        chunk.len = 0;
    }
    let refused = owed_generation("unlink", 3, &root_of(chunks.clone(), 7))
        .expect_err("a record that would hold no byte");
    let Unretirable::ChunkList(fault) = &refused.reason else {
        panic!("expected ChunkList, got {:?}", refused.reason);
    };
    assert_eq!(
        std::error::Error::source(&refused).and_then(|s| s.downcast_ref::<PublicationError>()),
        Some(fault)
    );
    let text = refused.to_string();
    assert!(
        text.contains("too long for one retirement obligation"),
        "{text}"
    );
    // A short list of them needs no record, and is retired as it always was.
    chunks.truncate(100);
    assert!(owed_generation("unlink", 3, &root_of(chunks, 7)).is_ok());
}

/// An obligation its own codec refuses to build is refused as [`Unretirable::Obligation`],
/// the codec's fault kept as the refusal's source.
#[test]
fn an_obligation_its_codec_refuses_keeps_the_fault_as_its_source() {
    let refused =
        owed_generation("unlink", 3, &flat(0)).expect_err("an obligation that owes nothing");
    let fault = RecordError::RetireObligationOwesNothing {
        component: "generation.chunks",
    };
    assert_eq!(refused.reason, Unretirable::Obligation(fault.clone()));
    assert_eq!(
        std::error::Error::source(&refused).and_then(|s| s.downcast_ref::<RecordError>()),
        Some(&fault)
    );
    assert_eq!(
        refused.to_string(),
        format!(
            "unlink refused to retire inode 3 version 7: its retirement obligation is not a \
             record the drain can read: {fault}; nothing was written, and the object needs \
             repair before it can be removed"
        )
    );
}

/// The budget check counts exactly what [`inline_marks`] would add — operations and bytes —
/// across the digit widths a key and a stamp can take, and both a placed and an
/// identity-fallback (empty) placement. A drift between the counted and the built batch
/// would move the routing boundary.
#[test]
fn the_counted_inline_marks_are_the_built_ones() {
    let base = WriteBatch::new()
        .require(b"dirent".to_vec(), Bytes::from_static(b"expected"))
        .require_absent(b"absent".to_vec())
        .put(b"inode".to_vec(), Bytes::from_static(b"value"))
        .delete(b"gone".to_vec());
    let chunks = [
        (0, EcScheme::None, vec![]),
        (9, EcScheme::ReedSolomon { k: 6, m: 3 }, vec![]),
        (10, EcScheme::ReedSolomon { k: 4, m: 2 }, (5..11).collect()),
        (
            u128::MAX,
            EcScheme::ReedSolomon { k: 2, m: 1 },
            vec![0, 9, u64::MAX],
        ),
    ]
    .into_iter()
    .map(|(id, scheme, placement)| ChunkRef {
        id,
        scheme,
        len: 1,
        placement,
    })
    .collect::<Vec<_>>();
    for at in [0, 9, 10, 1_234_567_890_123, u64::MAX] {
        let built = inline_marks(base.clone(), &chunks, at);
        assert_eq!(
            batch_ops(&built),
            batch_ops(&base) + marks_ops(&chunks),
            "ops at {at}"
        );
        assert_eq!(
            batch_bytes(&built),
            batch_bytes(&base) + marks_bytes(&chunks, at),
            "bytes at {at}"
        );
    }
}

/// The operation budget is judged on the counted batch at its exact edge: a batch that would
/// carry [`MAX_BATCH_OPS`] operations with its marks fits, one more does not.
#[test]
fn the_inline_budget_edge_is_exact() {
    let chunks = flat(55);
    let ChunkMap::Flat(chunks) = &chunks.chunk_map else {
        unreachable!("a flat map");
    };
    let marks = marks_ops(chunks);
    assert_eq!(marks, 495);
    let with = |ops: u64| {
        (0..ops).fold(WriteBatch::new(), |batch, i| {
            batch.require_absent(format!("guard:{i}").into_bytes())
        })
    };
    let room = u64::from(MAX_BATCH_OPS) - marks;
    assert!(inline_fits(&with(room), chunks, 7));
    assert!(!inline_fits(&with(room + 1), chunks, 7));
}

/// The routed batch is measured whole — the operation's entries, the gate's two pins, the
/// obligation's `require_absent` and its put — and refused past either budget at its exact
/// edge, naming its size; at the edge it is sent as built.
#[test]
fn a_routed_batch_is_refused_past_either_budget() {
    let prior = flat(1);
    let owed = owed_generation("unlink", 3, &prior).unwrap();
    let gate = RoutingGate {
        marker: Bytes::from_static(b"marker"),
        fence: None,
    };
    let guards = |ops: u64| {
        (0..ops).fold(WriteBatch::new(), |batch, i| {
            batch.require(
                format!("pending:{i}").into_bytes(),
                Bytes::from_static(b"lease"),
            )
        })
    };
    let routed = |batch| install("op", 3, &prior, batch, &gate, &owed);

    let room = u64::from(MAX_BATCH_OPS) - 4;
    let sent = routed(guards(room)).expect("exactly at the operation budget");
    assert_eq!(batch_ops(&sent), u64::from(MAX_BATCH_OPS));
    let refused = routed(guards(room + 1)).expect_err("one operation past it");
    assert_eq!(
        (refused.operation, refused.inode, refused.version),
        ("op", 3, 7)
    );
    let Unretirable::OverBudget { ops, bytes } = refused.reason else {
        panic!("expected OverBudget, got {:?}", refused.reason);
    };
    assert_eq!(ops, u64::from(MAX_BATCH_OPS) + 1);
    assert_eq!(
        bytes,
        batch_bytes(&guards(room + 1)) + batch_bytes(&routed(WriteBatch::new()).unwrap())
    );
    let text = refused.to_string();
    assert!(
        text.contains(&format!("{ops} operations and {bytes} bytes")),
        "{text}"
    );
    assert!(!text.contains("needs repair"), "{text}");

    let entries = batch_bytes(&routed(WriteBatch::new()).unwrap());
    let filler =
        |value: u64| WriteBatch::new().put(b"k".to_vec(), Bytes::from(vec![0; value as usize]));
    let edge = MAX_BATCH_BYTES - entries - 1;
    let sent = routed(filler(edge)).expect("exactly at the byte budget");
    assert_eq!(batch_bytes(&sent), MAX_BATCH_BYTES);
    let refused = routed(filler(edge + 1)).expect_err("one byte past it");
    assert_eq!(
        refused.reason,
        Unretirable::OverBudget {
            ops: 5,
            bytes: MAX_BATCH_BYTES + 1
        }
    );
}

/// A chunk whose placement is not its scheme's fragment count is named, with its segment.
#[test]
fn a_wrong_length_placement_is_named_with_its_segment() {
    let mut prior = flat(3);
    let ChunkMap::Flat(chunks) = &mut prior.chunk_map else {
        unreachable!("a flat map");
    };
    chunks[1].placement.pop();
    let chunks = chunks.clone();
    let refused = proven_placements("unlink", 3, &prior, Some(4), &chunks)
        .expect_err("a wrong-length placement");
    assert_eq!(
        refused.reason,
        Unretirable::Placement {
            chunk: 2,
            segment: Some(4),
            expected: 9,
            actual: 8,
        }
    );
    let text = refused.to_string();
    assert!(
        text.contains("placement of 8 entries where its scheme has 9 fragments (segment 4)"),
        "{text}"
    );
    assert!(proven_placements("unlink", 3, &flat(3), None, &chunks[..1]).is_ok());
}

// ─────────────────────────── through the public operations ───────────────────────────

const ROOT: InodeId = 0;
const NONCE: &str = "0123456789abcdef0123456789abcdef";
/// The instant every removal here stamps.
const AT: u64 = 1_700_000_000_000;
/// The version of every object here before its removal.
const VERSION: u64 = 4;
const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };
const RS63: EcScheme = EcScheme::ReedSolomon { k: 6, m: 3 };

/// What a test lands between a removal's read of its root and its read of that root's segments.
type Between = fn(&RedbMetadataStore);

/// A **real** metadata backend (redb, in-memory mode) that records every batch a removal sends,
/// runs `between` once, straight before the first read of a `seg:` range, and fails every read
/// of a `seg:` range while `segments_away` is set.
struct Recording {
    inner: RedbMetadataStore,
    sent: Mutex<Vec<WriteBatch>>,
    between: Mutex<Option<Between>>,
    segments_away: AtomicBool,
}

/// The fault a `seg:` read fails with while [`Recording::segments_away`] is set.
const AWAY: &str = "the store did not answer";

#[async_trait::async_trait]
impl MetadataStore for Recording {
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
    ) -> Result<wyrd_traits::ScanPage> {
        if prefix.starts_with(b"seg:") {
            if self.segments_away.load(Ordering::SeqCst) {
                return Err(AWAY.into());
            }
            let between = self.between.lock().unwrap().take();
            if let Some(between) = between {
                between(&self.inner);
            }
        }
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.sent.lock().unwrap().push(batch.clone());
        self.inner.commit(batch).await
    }
}

fn store() -> Recording {
    Recording {
        inner: RedbMetadataStore::in_memory().expect("in-memory redb store"),
        sent: Mutex::new(Vec::new()),
        between: Mutex::new(None),
        segments_away: AtomicBool::new(false),
    }
}

/// A fixture write, straight to the backend.
fn put(store: &RedbMetadataStore, key: Vec<u8>, value: impl Into<Bytes>) {
    let outcome = pollster::block_on(store.commit(WriteBatch::new().put(key, value)));
    assert_eq!(outcome.unwrap(), CommitOutcome::Committed);
}

/// A fixture delete, straight to the backend.
fn delete(store: &RedbMetadataStore, keys: &[Vec<u8>]) {
    let batch = keys
        .iter()
        .fold(WriteBatch::new(), |batch, key| batch.delete(key.clone()));
    let outcome = pollster::block_on(store.commit(batch));
    assert_eq!(outcome.unwrap(), CommitOutcome::Committed);
}

fn get(store: &Recording, key: &[u8]) -> Option<Bytes> {
    pollster::block_on(store.inner.get(key)).unwrap()
}

/// Every key and value in the store — "nothing was written" is this, unchanged.
fn snapshot(store: &Recording) -> Vec<(Vec<u8>, Bytes)> {
    pollster::block_on(store.inner.scan(b"")).unwrap()
}

/// Every batch sent since the last call.
fn sent(store: &Recording) -> Vec<WriteBatch> {
    std::mem::take(&mut *store.sent.lock().unwrap())
}

/// The one batch a removal sent.
fn only(store: &Recording) -> WriteBatch {
    let mut sent = sent(store);
    assert_eq!(sent.len(), 1, "one batch");
    sent.remove(0)
}

fn ops(batch: &WriteBatch) -> usize {
    batch.preconditions.len() + batch.puts.len() + batch.deletes.len()
}

/// A batch's preconditions, as a set: each key with the value it requires (`None`: absent).
fn required(batch: &WriteBatch) -> BTreeSet<(Vec<u8>, Option<Bytes>)> {
    batch
        .preconditions
        .iter()
        .map(|p| (p.key.clone(), p.expected.clone()))
        .collect()
}

/// The `orphan:` marks a batch puts.
fn marks(batch: &WriteBatch) -> Vec<&(Vec<u8>, Bytes)> {
    batch
        .puts
        .iter()
        .filter(|(key, _)| key.starts_with(ORPHAN_PREFIX))
        .collect()
}

/// `count` RS(6,3) chunks from id `first`, each on servers 0–8.
fn rs63(first: ChunkId, count: u64) -> Vec<ChunkRef> {
    (0..count)
        .map(|i| ChunkRef {
            id: first + ChunkId::from(i),
            scheme: RS63,
            len: 6,
            placement: (0..9).collect(),
        })
        .collect()
}

/// An RS(2,1) chunk on servers 0–2.
fn rs21(id: ChunkId) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: 2,
        placement: vec![0, 1, 2],
    }
}

fn committed(chunk_map: ChunkMap, size: u64) -> InodeRecord {
    InodeRecord {
        size,
        chunk_map,
        state: InodeState::Committed,
        version: VERSION,
        etag: None,
        content_type: None,
        modified: Some(AT - 1),
    }
}

/// Bind `name` to inode `id` holding `record`.
fn bind(store: &Recording, name: &str, id: InodeId, record: &InodeRecord) {
    put(
        &store.inner,
        dirent_key(ROOT, name),
        encode(&DirentRecord { inode: id }),
    );
    put(&store.inner, inode_key(id), encode(record));
}

/// A committed flat object `name` under inode `id` over `chunks`.
fn flat_object(store: &Recording, name: &str, id: InodeId, chunks: Vec<ChunkRef>) -> InodeRecord {
    let size = checked_chunk_bytes(&chunks).unwrap();
    let record = committed(ChunkMap::Flat(chunks), size);
    bind(store, name, id, &record);
    record
}

fn group() -> SegmentGroup {
    SegmentGroup::new(NONCE, 1).unwrap()
}

/// The two segments every segmented object here has: chunk 1; chunks 2 and 3.
fn two_segments() -> Vec<Vec<ChunkRef>> {
    vec![vec![rs21(1)], vec![rs21(2), rs21(3)]]
}

/// A committed segmented object `name` under inode `id` over `segments`, every `seg:` record
/// stored.
fn segmented_object(
    store: &Recording,
    name: &str,
    id: InodeId,
    segments: Vec<Vec<ChunkRef>>,
) -> InodeRecord {
    let mut table = Vec::new();
    let mut byte_offset = 0;
    for (index, chunks) in segments.into_iter().enumerate() {
        let index = index as u32;
        let segment = SegmentRecord::new(chunks, byte_offset).unwrap();
        table.push(SegmentRef {
            index,
            byte_offset,
            byte_len: segment.byte_len(),
        });
        byte_offset += segment.byte_len();
        put(
            &store.inner,
            seg_key(&group(), index).unwrap(),
            encode(&segment),
        );
    }
    let map = SegmentedMap::new(group(), table).unwrap();
    let record = committed(ChunkMap::Segmented(map), byte_offset);
    bind(store, name, id, &record);
    record
}

/// Open the restore-fence generation after the one stored, as a post-restore pass's first write
/// does. Returns the record's stored bytes.
fn open_generation(store: &Recording) -> Bytes {
    let prior = get(store, MPUFENCE_KEY).map(|value| decode_fence_generation(&value).unwrap());
    let next = encode(&FenceGeneration::next(prior.as_ref()).unwrap());
    put(&store.inner, MPUFENCE_KEY.to_vec(), next.clone());
    next
}

/// Write the marker a cleanup lap under fence generation `fence` writes when it certifies.
/// Returns its stored bytes.
fn certify(store: &Recording, fence: Option<u64>) -> Bytes {
    let marker = Bytes::from(Marker::new(fence, 7).unwrap().encode());
    put(&store.inner, MARKER_KEY.to_vec(), marker.clone());
    marker
}

fn generation_key(inode: InodeId) -> Vec<u8> {
    let token = RetireToken::Generation {
        inode,
        version: VERSION,
    };
    retire_key(RetireMode::Bytes, &token)
}

/// The map the `{generation}` obligation `store` holds for `inode` names.
fn owed(store: &Recording, inode: InodeId) -> RetiredMap {
    let key = generation_key(inode);
    let value = get(store, &key).expect("an obligation");
    let (mode, token, payload) = decode_retire_obligation(&key, &value).unwrap();
    assert_eq!(mode, RetireMode::Bytes);
    assert_eq!(
        token,
        RetireToken::Generation {
            inode,
            version: VERSION
        }
    );
    payload.generation().expect("a generation").map().clone()
}

/// The three removals, by the name each refuses under.
const REMOVALS: [&str; 3] = [
    "unlink",
    "commit_chunk_map_superseding",
    "commit_chunk_map_superseding_leased",
];

/// The id of the one chunk every overwrite here publishes.
const NEXT_CHUNK: ChunkId = 9_000;

/// Run removal `operation` on `name` (inode `id`, read as `prior`). An overwrite publishes one
/// chunk; the leased one holds a live lease on it. `Ok(outcome)` is the commit's answer.
fn remove(
    store: &Recording,
    operation: &str,
    name: &str,
    id: InodeId,
    prior: &InodeRecord,
) -> Result<CommitOutcome> {
    let next = rs63(NEXT_CHUNK, 1);
    let size = checked_chunk_bytes(&next).unwrap();
    let meta = ObjectMeta {
        modified: Some(AT),
        ..ObjectMeta::default()
    };
    match operation {
        "unlink" => {
            let unlinked = pollster::block_on(unlink(store, None, ROOT, name, AT))?.expect("bound");
            assert_eq!(unlinked.inode.as_ref(), Some(prior));
            Ok(unlinked.outcome)
        }
        "commit_chunk_map_superseding" => pollster::block_on(commit_chunk_map_superseding(
            store, id, prior, next, size, AT, &meta,
        )),
        "commit_chunk_map_superseding_leased" => {
            let lease = PendingEntry {
                lease_expiry_millis: AT + 1,
                owner: None,
                staged: None,
            };
            let leased = pollster::block_on(put_pending(&store.inner, NEXT_CHUNK, &lease));
            assert_eq!(leased.unwrap(), CommitOutcome::Committed);
            pollster::block_on(commit_chunk_map_superseding_leased(
                store,
                None,
                id,
                prior,
                next,
                size,
                AT,
                &[NEXT_CHUNK],
                AT,
                &meta,
            ))
        }
        other => unreachable!("no removal {other}"),
    }
}

/// The typed refusal behind a removal's boxed error.
fn typed_refusal(result: Result<CommitOutcome>) -> UnretirableGeneration {
    let err = result.expect_err("the removal is refused");
    *err.downcast::<UnretirableGeneration>()
        .expect("the refusal is the typed UnretirableGeneration")
}

/// A fixture step that leaves the marker and the fence record in one state.
type Arrange = fn(&Recording);

/// Every state of the marker and the fence record under which the marker is **not** valid.
fn invalid_gates() -> Vec<(&'static str, Arrange)> {
    vec![
        ("no marker", |_| {}),
        ("a marker that does not decode", |store| {
            put(
                &store.inner,
                MARKER_KEY.to_vec(),
                Bytes::from_static(b"fence=none certified_at=01"),
            );
        }),
        (
            "a marker for no fence record, under generation 1",
            |store| {
                certify(store, None);
                open_generation(store);
            },
        ),
        ("a marker for generation 1, and no fence record", |store| {
            certify(store, Some(1));
        }),
        ("a marker for generation 1, under generation 2", |store| {
            open_generation(store);
            open_generation(store);
            certify(store, Some(1));
        }),
        ("a marker for generation 2, under generation 1", |store| {
            open_generation(store);
            certify(store, Some(2));
        }),
        ("a fence record that does not decode", |store| {
            certify(store, Some(1));
            put(
                &store.inner,
                MPUFENCE_KEY.to_vec(),
                Bytes::from_static(b"not a fence record"),
            );
        }),
    ]
}

/// With no valid marker — absent, undecodable, or naming another fence generation than the
/// fence record holds — a removal does what it did before the routing existed: a flat map's
/// marks go inline, however many (904 operations for 100 RS(6,3) chunks), and a segmented map
/// is refused `SegmentedMapUnsupported` by all three removals, with nothing sent.
#[test]
fn with_no_valid_marker_a_removal_does_what_it_always_did() {
    for (state, arrange) in invalid_gates() {
        let store = store();
        let chunks = rs63(1_000, 100);
        flat_object(&store, "big", 11, chunks.clone());
        let segmented = segmented_object(&store, "seg", 12, two_segments());
        arrange(&store);

        let unlinked = pollster::block_on(unlink(&store, None, ROOT, "big", AT))
            .unwrap()
            .expect("bound");
        assert_eq!(unlinked.outcome, CommitOutcome::Committed, "{state}");
        let batch = only(&store);
        assert_eq!(ops(&batch), 904, "{state}");
        let written: BTreeSet<_> = marks(&batch).into_iter().cloned().collect();
        let expected: BTreeSet<_> = chunks
            .iter()
            .flat_map(|chunk| {
                chunk.fragments().map(|(index, dserver)| {
                    let frag = FragmentId {
                        chunk: chunk.id,
                        index,
                    };
                    (orphan_key(dserver, frag), Bytes::from(AT.to_string()))
                })
            })
            .collect();
        assert_eq!(written.len(), 900, "{state}");
        assert_eq!(written, expected, "{state}");
        // One mark's spelling, stated: `orphan:<dserver>:<chunk>:<index>`, stamped in decimal.
        let last = (b"orphan:8:1099:8".to_vec(), Bytes::from("1700000000000"));
        assert!(written.contains(&last), "{state}");
        assert!(
            required(&batch)
                .iter()
                .all(|(key, _)| key != MARKER_KEY && key != MPUFENCE_KEY),
            "{state}: an inline batch pins no gate record"
        );
        assert!(get(&store, &generation_key(11)).is_none(), "{state}");

        let before = snapshot(&store);
        for operation in REMOVALS {
            let err = remove(&store, operation, "seg", 12, &segmented)
                .expect_err("a segmented map is refused");
            assert_eq!(
                err.downcast_ref::<ChunkMapError>(),
                Some(&ChunkMapError::SegmentedMapUnsupported { operation }),
                "{state}"
            );
        }
        assert!(sent(&store).is_empty(), "{state}");
        // The leased overwrite's fixture lease is the one record the refusals left behind.
        let after: Vec<_> = snapshot(&store)
            .into_iter()
            .filter(|(key, _)| *key != pending_key(NEXT_CHUNK))
            .collect();
        assert_eq!(after, before, "{state}");
    }
}

/// Under a valid marker — with no fence record, and under a fence generation — a flat removal
/// past one batch sends ONE batch that removes the references and installs one
/// `retire:bytes:g:<inode>:<version>` naming the removed chunk list, under `require_absent` on
/// it and pins on the marker and the fence record exactly as stored (an absent fence record is
/// pinned absent), and writes no mark. A segmented removal names its group and leaves the `seg:`
/// records for the drain. A flat removal that fits one batch stays inline and pins nothing.
#[test]
fn under_a_valid_marker_a_removal_past_one_batch_installs_one_pinned_obligation() {
    for fenced in [false, true] {
        let store = store();
        let fence = fenced.then(|| open_generation(&store));
        let marker = certify(&store, fenced.then_some(1));
        let pins = [
            (MARKER_KEY.to_vec(), Some(marker)),
            (MPUFENCE_KEY.to_vec(), fence),
        ];

        // unlink, flat.
        let chunks = rs63(1_000, 100);
        let prior = flat_object(&store, "big", 11, chunks.clone());
        let dirent = dirent_key(ROOT, "big");
        let dirent_bytes = get(&store, &dirent).unwrap();
        let outcome = remove(&store, "unlink", "big", 11, &prior).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        let batch = only(&store);
        let key = generation_key(11);
        let mut expected: BTreeSet<_> = pins.iter().cloned().collect();
        expected.insert((dirent.clone(), Some(dirent_bytes)));
        expected.insert((inode_key(11), Some(encode(&prior))));
        expected.insert((key.clone(), None));
        assert_eq!(required(&batch), expected, "fenced {fenced}");
        assert_eq!(batch.puts.len(), 1, "the obligation alone");
        assert_eq!(batch.puts[0].0, key);
        let deleted: BTreeSet<_> = batch.deletes.iter().cloned().collect();
        assert_eq!(deleted, BTreeSet::from([dirent.clone(), inode_key(11)]));
        assert_eq!(ops(&batch), 8);
        assert_eq!(owed(&store, 11), RetiredMap::Flat(chunks));
        assert!(get(&store, &dirent).is_none());
        assert!(get(&store, &inode_key(11)).is_none());

        // Both overwrites, flat.
        for (id, operation) in [(13, REMOVALS[1]), (14, REMOVALS[2])] {
            let chunks = rs63(ChunkId::from(id) * 1_000, 100);
            let prior = flat_object(&store, operation, id, chunks.clone());
            let outcome = remove(&store, operation, operation, id, &prior).unwrap();
            assert_eq!(outcome, CommitOutcome::Committed, "{operation}");
            let batch = only(&store);
            let key = generation_key(id);
            let mut expected: BTreeSet<_> = pins.iter().cloned().collect();
            expected.insert((inode_key(id), Some(encode(&prior))));
            expected.insert((key.clone(), None));
            if operation == REMOVALS[2] {
                let lease = get(&store, &pending_key(NEXT_CHUNK)).unwrap();
                expected.insert((pending_key(NEXT_CHUNK), Some(lease)));
            }
            assert_eq!(required(&batch), expected, "{operation}, fenced {fenced}");
            let put: BTreeSet<_> = batch.puts.iter().map(|(key, _)| key.clone()).collect();
            assert_eq!(put, BTreeSet::from([inode_key(id), key]), "{operation}");
            assert!(batch.deletes.is_empty(), "{operation}");
            assert_eq!(owed(&store, id), RetiredMap::Flat(chunks), "{operation}");
            let root: InodeRecord = decode(&get(&store, &inode_key(id)).unwrap()).unwrap();
            assert_eq!(root.version, VERSION + 1, "{operation}");
        }

        // unlink, segmented.
        let prior = segmented_object(&store, "seg", 12, two_segments());
        let outcome = remove(&store, "unlink", "seg", 12, &prior).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        let batch = only(&store);
        assert_eq!(ops(&batch), 8);
        assert!(pins.iter().all(|pin| required(&batch).contains(pin)));
        assert_eq!(owed(&store, 12), RetiredMap::Segmented(group()));
        let rows = pollster::block_on(store.inner.scan(&seg_range_prefix(&group()))).unwrap();
        assert_eq!(rows.len(), 2, "the drain deletes the segment records");

        // No removal above wrote a mark.
        assert!(pollster::block_on(store.inner.scan(ORPHAN_PREFIX))
            .unwrap()
            .is_empty());

        // unlink, flat, within one batch: inline, and no gate record pinned.
        let chunks = rs63(15_000, 2);
        let prior = flat_object(&store, "small", 15, chunks);
        let outcome = remove(&store, "unlink", "small", 15, &prior).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        let batch = only(&store);
        assert_eq!(marks(&batch).len(), 18);
        assert_eq!(ops(&batch), 22);
        assert!(required(&batch)
            .iter()
            .all(|(key, _)| key != MARKER_KEY && key != MPUFENCE_KEY));
        assert!(get(&store, &generation_key(15)).is_none());
    }
}

/// A generation an obligation could not name whole is refused by all three removals with the
/// typed [`UnretirableGeneration`], naming the removal, the generation and the damage, and
/// nothing is sent: a segmented map missing a `seg:` record (the resolver's own
/// [`ChunkMapError`], kept as the refusal's source), a segmented map whose record holds a chunk
/// with a wrong-length placement, and a flat map past one batch that holds one.
#[test]
fn a_generation_an_obligation_could_not_name_whole_is_refused_and_nothing_is_sent() {
    let absent = Unretirable::Segments(ChunkMapError::SegmentAbsent {
        nonce: NONCE.to_owned(),
        epoch: 1,
        index: 1,
    });
    let in_a_row = Unretirable::Placement {
        chunk: 3,
        segment: Some(1),
        expected: 3,
        actual: 2,
    };
    let in_a_flat_map = Unretirable::Placement {
        chunk: 1_057,
        segment: None,
        expected: 9,
        actual: 8,
    };
    type Damage = fn(&Recording) -> InodeRecord;
    let cases: [(Unretirable, &str, Damage); 3] = [
        (absent, "its segments do not resolve", |store| {
            let prior = segmented_object(store, "damaged", 12, two_segments());
            delete(&store.inner, &[seg_key(&group(), 1).unwrap()]);
            prior
        }),
        (
            in_a_row,
            "chunk 3 has a placement of 2 entries where its scheme has 3 fragments (segment 1)",
            |store| {
                let mut segments = two_segments();
                segments[1][1].placement.pop();
                segmented_object(store, "damaged", 12, segments)
            },
        ),
        (
            in_a_flat_map,
            "chunk 1057 has a placement of 8 entries where its scheme has 9 fragments,",
            |store| {
                let mut chunks = rs63(1_000, 100);
                chunks[57].placement.pop();
                flat_object(store, "damaged", 12, chunks)
            },
        ),
    ];
    for (reason, named, damage) in cases {
        let store = store();
        certify(&store, None);
        let prior = damage(&store);
        let before = snapshot(&store);
        for operation in REMOVALS {
            let refused = typed_refusal(remove(&store, operation, "damaged", 12, &prior));
            assert_eq!(
                refused,
                UnretirableGeneration {
                    operation,
                    inode: 12,
                    version: VERSION,
                    reason: reason.clone(),
                }
            );
            let text = refused.to_string();
            assert!(
                text.starts_with(&format!(
                    "{operation} refused to retire inode 12 version {VERSION}: "
                )),
                "{text}"
            );
            assert!(text.contains(named), "{text}");
            assert!(text.ends_with("needs repair before it can be removed"));
            let source = std::error::Error::source(&refused)
                .and_then(|source| source.downcast_ref::<ChunkMapError>());
            match &reason {
                Unretirable::Segments(fault) => assert_eq!(source, Some(fault)),
                _ => assert!(std::error::Error::source(&refused).is_none()),
            }
        }
        assert!(sent(&store).is_empty(), "{named}");
        let after: Vec<_> = snapshot(&store)
            .into_iter()
            .filter(|(key, _)| *key != pending_key(NEXT_CHUNK))
            .collect();
        assert_eq!(after, before, "{named}");
    }
}

/// The root and its segment records deleted: what a delete of the object and its drain leave.
fn deleted(store: &RedbMetadataStore) {
    let mut keys = vec![dirent_key(ROOT, "seg"), inode_key(12)];
    keys.extend((0..2).map(|index| seg_key(&group(), index).unwrap()));
    delete(store, &keys);
}

/// The root superseded by a flat map, the segment records still in place: what an overwrite
/// leaves until its drain reaches them.
fn superseded(store: &RedbMetadataStore) {
    let chunks = rs63(7_000, 1);
    let size = checked_chunk_bytes(&chunks).unwrap();
    let mut next = committed(ChunkMap::Flat(chunks), size);
    next.version = VERSION + 1;
    put(store, inode_key(12), encode(&next));
}

/// A segmented generation retired under the removal's own read — its root deleted, or
/// superseded, after the removal read it and before it read the segments — is not damage: the
/// removal answers [`CommitOutcome::Conflict`], the retry answer, and sends nothing. Refusing it
/// as [`UnretirableGeneration`] would report a racing delete's leftovers as an object in need of
/// repair.
#[test]
fn a_generation_retired_under_the_removals_own_read_is_a_conflict_and_sends_nothing() {
    let moves: [(&str, Between); 2] = [("deleted", deleted), ("superseded", superseded)];
    for (moved, land) in moves {
        for operation in REMOVALS {
            let store = store();
            certify(&store, None);
            let prior = segmented_object(&store, "seg", 12, two_segments());
            *store.between.lock().unwrap() = Some(land);

            let outcome = remove(&store, operation, "seg", 12, &prior).unwrap();
            assert_eq!(outcome, CommitOutcome::Conflict, "{operation}, {moved}");
            assert!(
                store.between.lock().unwrap().is_none(),
                "{operation}, {moved}: the move landed inside the removal"
            );
            assert!(sent(&store).is_empty(), "{operation}, {moved}");
            assert!(get(&store, &generation_key(12)).is_none());
        }
    }
}

/// A store fault while the proof reads the segments is the store's fault, passed on as it came:
/// the removal fails with it — not with [`UnretirableGeneration`], which would send an operator
/// to repair a sound object — and sends nothing. Once the store answers, the same removal goes
/// through.
#[test]
fn a_store_fault_under_the_proof_is_passed_on_and_is_not_a_refusal() {
    for operation in REMOVALS {
        let store = store();
        certify(&store, None);
        let prior = segmented_object(&store, "seg", 12, two_segments());
        store.segments_away.store(true, Ordering::SeqCst);

        let err = remove(&store, operation, "seg", 12, &prior).expect_err("the read failed");
        assert_eq!(err.to_string(), AWAY, "{operation}");
        assert!(err.downcast_ref::<UnretirableGeneration>().is_none());
        assert!(err.downcast_ref::<ChunkMapError>().is_none());
        assert!(sent(&store).is_empty(), "{operation}");
        assert!(get(&store, &generation_key(12)).is_none());

        store.segments_away.store(false, Ordering::SeqCst);
        let outcome = remove(&store, operation, "seg", 12, &prior).unwrap();
        assert_eq!(outcome, CommitOutcome::Committed, "{operation}");
        assert_eq!(owed(&store, 12), RetiredMap::Segmented(group()));
    }
}
