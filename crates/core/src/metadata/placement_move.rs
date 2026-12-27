use super::*;
use wyrd_testkit::Sim;
use wyrd_traits::{OversizedValue, ValueCeilingExceeded};

const NONCE: &str = "0123456789abcdef0123456789abcdef";
const INODE: InodeId = 7;

fn store() -> wyrd_metadata_redb::RedbMetadataStore {
    wyrd_metadata_redb::RedbMetadataStore::in_memory().expect("in-memory redb store")
}

fn chunk(id: ChunkId, len: u64, placement: Vec<DServerId>) -> ChunkRef {
    ChunkRef {
        id,
        scheme: EcScheme::None,
        len,
        placement,
    }
}

fn put(store: &dyn MetadataStore, key: Vec<u8>, value: impl Into<Bytes>) {
    let outcome = pollster::block_on(store.commit(WriteBatch::new().put(key, value)));
    assert_eq!(outcome.unwrap(), CommitOutcome::Committed);
}

fn get(store: &dyn MetadataStore, key: &[u8]) -> Option<Bytes> {
    pollster::block_on(store.get(key)).unwrap()
}

/// Every key and value in the store — "nothing was written" is this, unchanged. A value past the
/// ceiling comes as its key and length, which is all the store returns of it; [`holds`] compares
/// its bytes.
fn snapshot(store: &dyn MetadataStore) -> (Vec<(Vec<u8>, Bytes)>, Vec<OversizedValue>) {
    match pollster::block_on(store.scan(b"")) {
        Ok(rows) => (rows, Vec::new()),
        Err(fault) => {
            let refusal = fault.downcast::<ValueCeilingExceeded>().unwrap();
            (refusal.admissible, refusal.oversized)
        }
    }
}

/// Whether `key` holds exactly `value`, found out by a commit that requires it and writes nothing:
/// a precondition compares a value the store will not return.
fn holds(store: &dyn MetadataStore, key: &[u8], value: &Bytes) -> bool {
    let required = WriteBatch::new().require(key.to_vec(), value.clone());
    pollster::block_on(store.commit(required)).unwrap() == CommitOutcome::Committed
}

fn repoint(
    store: &dyn MetadataStore,
    generation: &InodeRecord,
    byte_offset: u64,
    prior: &ChunkRef,
    placement: Vec<DServerId>,
) -> Result<Repoint> {
    pollster::block_on(repoint_chunk(
        store,
        INODE,
        generation,
        byte_offset,
        prior,
        placement,
    ))
}

fn prepared(repoint: Result<Repoint>) -> WriteBatch {
    match repoint.expect("the move is prepared") {
        Repoint::Prepared(batch) => batch,
        other => panic!("expected a prepared batch, got {other:?}"),
    }
}

fn commit(store: &dyn MetadataStore, batch: WriteBatch) -> CommitOutcome {
    pollster::block_on(store.commit(batch)).unwrap()
}

fn chunk_map_error(result: Result<Repoint>) -> ChunkMapError {
    let err = result.expect_err("the move must fail closed");
    *err.downcast::<ChunkMapError>()
        .expect("a structural fault surfaces as a typed ChunkMapError")
}

fn flat_root(chunks: Vec<ChunkRef>, version: u64) -> InodeRecord {
    InodeRecord {
        size: checked_chunk_bytes(&chunks).unwrap(),
        chunk_map: ChunkMap::Flat(chunks),
        state: InodeState::Committed,
        version,
        etag: Some("\"e\"".into()),
        content_type: Some("text/plain".into()),
        modified: Some(1_700_000_000_000),
    }
}

fn group() -> SegmentGroup {
    SegmentGroup::new(NONCE, 1).unwrap()
}

/// A segmented root over `segments`, each `(byte_offset, chunks)`, with every segment
/// record stored. Returns the root as stored.
fn seed_segmented(store: &dyn MetadataStore, segments: &[(u64, Vec<ChunkRef>)]) -> InodeRecord {
    let mut table = Vec::new();
    for (index, (byte_offset, chunks)) in segments.iter().enumerate() {
        let record = SegmentRecord::new(chunks.clone(), *byte_offset).unwrap();
        table.push(SegmentRef {
            index: index as u32,
            byte_offset: *byte_offset,
            byte_len: record.byte_len(),
        });
        put(
            store,
            seg_key(&group(), index as u32).unwrap(),
            encode(&record),
        );
    }
    let map = SegmentedMap::new(group(), table).unwrap();
    let root = InodeRecord {
        size: map.span(),
        chunk_map: ChunkMap::Segmented(map),
        ..flat_root(Vec::new(), 3)
    };
    put(store, inode_key(INODE), encode(&root));
    root
}

fn segment(store: &dyn MetadataStore, index: u32) -> SegmentRecord {
    decode(&get(store, &seg_key(&group(), index).unwrap()).unwrap()).unwrap()
}

/// seg 0 = [A] over 0..5; seg 1 = [B, C] over 5..12 (C begins at 8).
fn a() -> ChunkRef {
    chunk(1, 5, vec![10])
}
fn b() -> ChunkRef {
    chunk(2, 3, vec![20])
}
fn c() -> ChunkRef {
    chunk(3, 4, vec![30])
}
fn two_segments(store: &dyn MetadataStore) -> InodeRecord {
    seed_segmented(store, &[(0, vec![a()]), (5, vec![b(), c()])])
}

#[test]
fn flat_arm_moves_the_placement_and_advances_the_version_preserving_metadata() {
    let store = store();
    // `Pending`, and it stays so: a move is not a publication.
    let root = InodeRecord {
        state: InodeState::Pending,
        ..flat_root(vec![a(), b()], 3)
    };
    put(&store, inode_key(INODE), encode(&root));

    let batch = prepared(repoint(&store, &root, 5, &b(), vec![99]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);

    let stored: InodeRecord = decode(&get(&store, &inode_key(INODE)).unwrap()).unwrap();
    assert_eq!(
        stored,
        InodeRecord {
            chunk_map: ChunkMap::Flat(vec![a(), chunk(2, 3, vec![99])]),
            version: 4,
            ..root
        },
        "only B's placement and the version move; size, state and ADR-0047 metadata stay"
    );
}

#[test]
fn flat_arm_refuses_a_version_it_cannot_advance() {
    let store = store();
    let root = flat_root(vec![a()], u64::MAX);
    put(&store, inode_key(INODE), encode(&root));
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 0, &a(), vec![99]),
        Ok(Repoint::VersionExhausted { version: u64::MAX })
    ));
    assert_eq!(snapshot(&store), before);
}

#[test]
fn flat_arm_conflicts_on_a_changed_chunk_and_on_a_superseded_root() {
    let store = store();
    let root = flat_root(vec![a(), b()], 3);
    put(&store, inode_key(INODE), encode(&root));
    // The planned chunk is not the one at that offset (placement differs, or wrong offset).
    let edited = chunk(2, 3, vec![21]);
    assert!(matches!(
        repoint(&store, &root, 5, &edited, vec![99]),
        Ok(Repoint::Conflict)
    ));
    assert!(matches!(
        repoint(&store, &root, 0, &b(), vec![99]),
        Ok(Repoint::Conflict)
    ));
    // Planned against `root`, which is then superseded: the root pin fails the batch.
    let batch = prepared(repoint(&store, &root, 5, &b(), vec![99]));
    put(&store, inode_key(INODE), encode(&flat_root(vec![a()], 4)));
    let before = snapshot(&store);
    assert_eq!(commit(&store, batch), CommitOutcome::Conflict);
    assert_eq!(snapshot(&store), before);
}

#[test]
fn segmented_arm_rewrites_only_the_covering_segment_and_never_the_root() {
    let store = store();
    let root = two_segments(&store);
    let root_bytes = get(&store, &inode_key(INODE)).unwrap();
    // Segment 0 is garbage: were it read or decoded, the move would fail.
    put(
        &store,
        seg_key(&group(), 0).unwrap(),
        b"not a segment".to_vec(),
    );

    // C inside segment 1; then B at object byte 5 — segment 1's first byte, and exactly
    // where segment 0 ends: a chunk with bytes is looked for in segment 1 alone.
    for (offset, prior) in [(8, c()), (5, b())] {
        let batch = prepared(repoint(&store, &root, offset, &prior, vec![99]));
        assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    }

    assert_eq!(
        segment(&store, 1).chunks(),
        &[chunk(2, 3, vec![99]), chunk(3, 4, vec![99])][..]
    );
    assert_eq!(get(&store, &inode_key(INODE)).unwrap(), root_bytes);
    assert_eq!(
        get(&store, &seg_key(&group(), 0).unwrap())
            .unwrap()
            .as_ref(),
        b"not a segment"
    );
}

#[test]
fn a_sibling_edit_is_merged_and_an_edit_to_the_planned_chunk_conflicts() {
    let store = store();
    let root = two_segments(&store);
    let key = seg_key(&group(), 1).unwrap();
    let sibling = chunk(2, 3, vec![21]);
    // After the plan, a concurrent writer moved sibling B: the move reads the record
    // fresh, so it lands on top of that edit.
    put(
        &store,
        key.clone(),
        encode(&SegmentRecord::new(vec![sibling.clone(), c()], 5).unwrap()),
    );
    let batch = prepared(repoint(&store, &root, 8, &c(), vec![99]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    assert_eq!(
        segment(&store, 1).chunks(),
        &[sibling.clone(), chunk(3, 4, vec![99])][..]
    );

    // The planned chunk itself was edited: conflict, nothing written.
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 8, &c(), vec![98]),
        Ok(Repoint::Conflict)
    ));
    assert_eq!(snapshot(&store), before);

    // An edit landing between the read and the commit fails the segment pin.
    let planned = chunk(3, 4, vec![99]);
    let batch = prepared(repoint(&store, &root, 8, &planned, vec![97]));
    put(
        &store,
        key,
        encode(&SegmentRecord::new(vec![b(), planned], 5).unwrap()),
    );
    let before = snapshot(&store);
    assert_eq!(commit(&store, batch), CommitOutcome::Conflict);
    assert_eq!(snapshot(&store), before);
}

#[test]
fn a_superseded_root_fails_the_batch_or_the_move() {
    let store = store();
    let root = two_segments(&store);
    let batch = prepared(repoint(&store, &root, 8, &c(), vec![99]));
    // The root flips to another generation; the old records are still there.
    put(&store, inode_key(INODE), encode(&flat_root(vec![a()], 4)));
    let before = snapshot(&store);
    assert_eq!(commit(&store, batch), CommitOutcome::Conflict);
    assert_eq!(snapshot(&store), before);

    // Its segment record already reclaimed: a retirement, answered as a conflict.
    let gone = WriteBatch::new().delete(seg_key(&group(), 1).unwrap());
    assert_eq!(commit(&store, gone), CommitOutcome::Committed);
    assert!(matches!(
        repoint(&store, &root, 8, &c(), vec![99]),
        Ok(Repoint::Conflict)
    ));
    // The object deleted outright: likewise.
    let deleted = WriteBatch::new().delete(inode_key(INODE));
    assert_eq!(commit(&store, deleted), CommitOutcome::Committed);
    assert!(matches!(
        repoint(&store, &root, 8, &c(), vec![99]),
        Ok(Repoint::Conflict)
    ));
}

#[test]
fn a_damaged_segment_of_the_live_generation_is_structural_corruption() {
    let store = store();
    let root = two_segments(&store);
    let key = seg_key(&group(), 1).unwrap();

    put(&store, key.clone(), b"{\"chunks\":".to_vec());
    assert!(matches!(
        chunk_map_error(repoint(&store, &root, 8, &c(), vec![99])),
        ChunkMapError::SegmentRecordUndecodable { index: 1, .. }
    ));

    // Same length, shifted start.
    put(
        &store,
        key.clone(),
        encode(&SegmentRecord::new(vec![b(), c()], 6).unwrap()),
    );
    assert_eq!(
        chunk_map_error(repoint(&store, &root, 8, &c(), vec![99])),
        ChunkMapError::SegmentBoundsMismatch {
            index: 1,
            root: (5, 7),
            segment: (6, 7),
        }
    );

    // Same start, different length.
    put(
        &store,
        key.clone(),
        encode(&SegmentRecord::new(vec![b(), chunk(3, 5, vec![30])], 5).unwrap()),
    );
    assert_eq!(
        chunk_map_error(repoint(&store, &root, 8, &c(), vec![99])),
        ChunkMapError::SegmentBoundsMismatch {
            index: 1,
            root: (5, 7),
            segment: (5, 8),
        }
    );

    let absent = WriteBatch::new().delete(key);
    assert_eq!(commit(&store, absent), CommitOutcome::Committed);
    let before = snapshot(&store);
    assert_eq!(
        chunk_map_error(repoint(&store, &root, 8, &c(), vec![99])),
        ChunkMapError::SegmentAbsent {
            nonce: NONCE.into(),
            epoch: 1,
            index: 1,
        }
    );
    assert_eq!(snapshot(&store), before);
}

#[test]
fn a_zero_length_chunk_on_a_segment_boundary_is_found_by_equality() {
    // seg 0 = [A, Z] over 0..5 — Z is empty and begins at 5, exactly where seg 1's
    // B also begins. seg 1 = [Y, B] over 5..8 — Y is empty and begins at 5 too.
    let z = chunk(8, 0, vec![80]);
    let y = chunk(9, 0, vec![90]);
    let store = store();
    let root = seed_segmented(
        &store,
        &[(0, vec![a(), z.clone()]), (5, vec![y.clone(), b()])],
    );

    // Z lives in seg 0 even though seg 1 is the one covering byte 5.
    let batch = prepared(repoint(&store, &root, 5, &z, vec![81]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    assert_eq!(
        segment(&store, 0).chunks(),
        &[a(), chunk(8, 0, vec![81])][..]
    );
    assert_eq!(segment(&store, 1).chunks(), &[y.clone(), b()][..]);

    // Y lives in seg 1: seg 0 is a candidate too, but equality rules it out.
    let batch = prepared(repoint(&store, &root, 5, &y, vec![91]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    assert_eq!(
        segment(&store, 1).chunks(),
        &[chunk(9, 0, vec![91]), b()][..]
    );

    // A planned empty chunk no candidate holds: conflict in both, nothing written.
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 5, &z, vec![82]),
        Ok(Repoint::Conflict)
    ));
    assert_eq!(snapshot(&store), before);
}

/// `lead` then zero-length fillers, sized so `measure` of the list is exactly `target`.
/// Built programmatically: tuned by a last filler's placement width and id digits.
fn padded(lead: ChunkRef, target: usize, measure: impl Fn(&[ChunkRef]) -> usize) -> Vec<ChunkRef> {
    let filler = |id: ChunkId, placement: Vec<DServerId>| chunk(id, 0, placement);
    let base = measure(&[lead.clone(), filler(0, vec![])]);
    let per = measure(&[lead.clone(), filler(0, vec![0]), filler(0, vec![])]) - base;
    let mut chunks = vec![lead];
    chunks.extend((0..(target - base - 200) / per).map(|_| filler(0, vec![0])));
    chunks.push(filler(0, vec![]));
    // `p` zeros of placement add `2p - 1` bytes; an id of `d` digits adds `d - 1`.
    let gap = target - measure(&chunks);
    let p = if gap <= 19 { 0 } else { (gap - 17) / 2 };
    let digits = gap - if p == 0 { 0 } else { 2 * p - 1 };
    *chunks.last_mut().unwrap() = filler(ChunkId::pow(10, digits as u32), vec![0; p]);
    assert_eq!(measure(&chunks), target);
    chunks
}

/// Moving the lead from `[0]` to `[u64::MAX]` grows its record by 19 bytes.
const GROWTH: usize = 19;

#[test]
fn flat_arm_refuses_a_record_the_move_would_push_past_the_value_ceiling() {
    let lead = chunk(1, 5, vec![0]);
    let root_of = |chunks: &[ChunkRef]| flat_root(chunks.to_vec(), 3);
    let chunks = padded(lead.clone(), MAX_VALUE_BYTES - GROWTH + 1, |c| {
        encode(&root_of(c)).len()
    });
    let store = store();
    let root = root_of(&chunks);
    put(&store, inode_key(INODE), encode(&root));
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 0, &lead, vec![u64::MAX]),
        Ok(Repoint::Refused { bytes, ceiling: MAX_VALUE_BYTES }) if bytes == MAX_VALUE_BYTES + 1
    ));
    assert_eq!(snapshot(&store), before);
}

#[test]
fn segmented_arm_weighs_its_record_against_the_full_value_ceiling() {
    let lead = chunk(1, 5, vec![0]);
    let measure = |c: &[ChunkRef]| encode(&SegmentRecord::new(c.to_vec(), 0).unwrap()).len();

    // One byte under the reach of the ceiling: refused, and the record byte-identical.
    let store = store();
    let over = padded(lead.clone(), MAX_VALUE_BYTES - GROWTH + 1, measure);
    let root = seed_segmented(&store, &[(0, over)]);
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 0, &lead, vec![u64::MAX]),
        Ok(Repoint::Refused { bytes, ceiling: MAX_VALUE_BYTES }) if bytes == MAX_VALUE_BYTES + 1
    ));
    assert_eq!(snapshot(&store), before);

    // Landing exactly on the full ceiling — well past V/2 — is admitted and applies.
    let store = self::store();
    let exact = padded(lead.clone(), MAX_VALUE_BYTES - GROWTH, measure);
    let root = seed_segmented(&store, &[(0, exact)]);
    let batch = prepared(repoint(&store, &root, 0, &lead, vec![u64::MAX]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    let stored = get(&store, &seg_key(&group(), 0).unwrap()).unwrap();
    assert_eq!(stored.len(), MAX_VALUE_BYTES);

    // A stored row exactly at the ceiling is read, not refused: move it again, same width.
    let moved = chunk(1, 5, vec![u64::MAX]);
    let batch = prepared(repoint(&store, &root, 0, &moved, vec![u64::MAX - 1]));
    assert_eq!(commit(&store, batch), CommitOutcome::Committed);
    let stored = get(&store, &seg_key(&group(), 0).unwrap()).unwrap();
    assert_eq!(stored.len(), MAX_VALUE_BYTES);
}

#[test]
fn a_segment_row_over_the_ceiling_is_never_decoded_nor_rewritten() {
    // One byte over V, and the move would SHRINK it under V: were the row decoded, the
    // move would "repair" a record the resolver refuses as corrupt.
    let lead = chunk(1, 5, vec![u64::MAX]);
    let measure = |c: &[ChunkRef]| encode(&SegmentRecord::new(c.to_vec(), 0).unwrap()).len();
    let store = store();
    let chunks = padded(lead.clone(), MAX_VALUE_BYTES + 1, measure);
    let row = seg_key(&group(), 0).unwrap();
    let stored = encode(&SegmentRecord::new(chunks.clone(), 0).unwrap());
    let root = seed_segmented(&store, &[(0, chunks)]);
    assert!(holds(&store, &row, &stored));
    let before = snapshot(&store);
    assert_eq!(before.1.len(), 1, "the store refuses the row");
    assert_eq!(
        chunk_map_error(repoint(&store, &root, 0, &lead, vec![0])),
        ChunkMapError::SegmentValueOverCeiling {
            index: 0,
            bytes: MAX_VALUE_BYTES + 1,
            ceiling: MAX_VALUE_BYTES,
        }
    );
    assert_eq!(snapshot(&store), before);
    assert!(holds(&store, &row, &stored), "the row was rewritten");

    // The same row in a generation the root has left: a retirement, not corruption.
    put(&store, inode_key(INODE), encode(&flat_root(vec![a()], 4)));
    let before = snapshot(&store);
    assert!(matches!(
        repoint(&store, &root, 0, &lead, vec![0]),
        Ok(Repoint::Conflict)
    ));
    assert_eq!(snapshot(&store), before);
    assert!(holds(&store, &row, &stored), "the row was rewritten");
}

#[test]
fn a_replacement_placement_must_name_every_fragment() {
    // RS(2,1): three fragments, so exactly three servers — empty is refused too, since a
    // read would identity-fill it to servers 0, 1 and 2.
    let rs = ChunkRef {
        scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
        ..chunk(4, 6, vec![10, 11, 12])
    };
    let flat = self::store();
    let flat_gen = flat_root(vec![a(), rs.clone()], 3);
    put(&flat, inode_key(INODE), encode(&flat_gen));
    let segmented = self::store();
    let seg_gen = seed_segmented(&segmented, &[(0, vec![a()]), (5, vec![rs.clone()])]);
    for (store, generation) in [(&flat, &flat_gen), (&segmented, &seg_gen)] {
        let before = snapshot(store);
        for wrong in [vec![], vec![20], vec![20, 21], vec![20, 21, 22, 23]] {
            let actual = wrong.len();
            let err = repoint(store, generation, 5, &rs, wrong).unwrap_err();
            // The call's fault, typed apart from the object's `ChunkMapError`.
            let malformed = MalformedReplacement {
                expected: 3,
                actual,
            };
            assert_eq!(err.downcast_ref(), Some(&malformed));
            let shown = format!("replacement needs 3 D servers, got {actual}");
            assert_eq!(err.to_string(), shown);
            assert_eq!(snapshot(store), before);
        }
        let batch = prepared(repoint(store, generation, 5, &rs, vec![20, 21, 22]));
        assert_eq!(commit(store, batch), CommitOutcome::Committed);
    }
}

#[test]
fn segment_may_hold_is_the_half_open_span_plus_an_empty_chunks_end() {
    let segment = SegmentRef {
        index: 1,
        byte_offset: 5,
        byte_len: 7,
    };
    for (offset, len, holds) in [
        (4, 1, false),
        (4, 0, false),
        (5, 1, true),
        (5, 0, true),
        (11, 1, true),
        (12, 1, false),
        (12, 0, true),
        (13, 0, false),
    ] {
        assert_eq!(
            segment_may_hold(&segment, offset, len),
            holds,
            "offset {offset}, len {len}"
        );
    }
}

#[test]
fn chunk_at_needs_both_the_offset_and_the_reference() {
    let z = chunk(8, 0, vec![80]);
    let chunks = [a(), z.clone(), b(), c()];
    assert_eq!(chunk_at(&chunks, 0, &a()), Some(0));
    assert_eq!(chunk_at(&chunks, 5, &z), Some(1));
    assert_eq!(chunk_at(&chunks, 5, &b()), Some(2));
    assert_eq!(chunk_at(&chunks, 8, &c()), Some(3));
    // Right reference, wrong offset — before, inside, and past it.
    assert_eq!(chunk_at(&chunks, 0, &c()), None);
    assert_eq!(chunk_at(&chunks, 9, &c()), None);
    assert_eq!(chunk_at(&chunks, 12, &c()), None);
    // Right offset, different reference (same id, moved placement).
    assert_eq!(chunk_at(&chunks, 8, &chunk(3, 4, vec![31])), None);
    // Lengths that cannot be summed are no address at all: chunk 2 begins at `u64::MAX`,
    // and `c()` would begin one byte past it — a sum that overflows, not a match.
    let huge = [chunk(1, u64::MAX, vec![]), chunk(2, 1, vec![]), c()];
    assert_eq!(chunk_at(&huge, u64::MAX, &chunk(2, 1, vec![])), Some(1));
    assert_eq!(chunk_at(&huge, u64::MAX, &c()), None);
}

/// The object as a campaign believes it is: blind to a batch's pins, it knows only
/// which records were written since a mover last looked.
struct World {
    segmented: bool,
    /// Each record's chunks: the flat map's one list, or one list per segment.
    records: Vec<Vec<ChunkRef>>,
    /// Moves landed per record (a flat map's one record is the root itself).
    writes: Vec<u64>,
    /// The root as last written; `None` once deleted.
    root: Option<InodeRecord>,
    root_writes: u64,
    /// The root still names the drawn generation.
    live: bool,
    reclaimed: bool,
}

/// What a mover planned from, and the writes it had seen when it did.
struct Plan {
    generation: InodeRecord,
    offset: u64,
    prior: ChunkRef,
    record: usize,
    root_seen: u64,
    record_seen: u64,
}

enum Mover {
    Unplanned,
    Planned(Plan),
    /// The batch, the placement it lands, and the record's writes at the prepare.
    Prepared(Plan, WriteBatch, Vec<DServerId>, u64),
}

/// Every server id a campaign draws is new, so no record's bytes ever recur and no CAS
/// can pass on an A-B-A.
fn fresh(server: &mut DServerId, fragments: u16) -> Vec<DServerId> {
    (0..fragments)
        .map(|_| {
            *server += 1;
            *server
        })
        .collect()
}

/// The store holds exactly the model: the root as last written and every segment's
/// chunks — each landed move, and nothing a losing batch carried.
fn assert_matches(store: &dyn MetadataStore, world: &World, seed: u64) {
    let root = get(store, &inode_key(INODE)).map(|b| decode::<InodeRecord>(&b).unwrap());
    assert_eq!(root, world.root, "seed {seed}: the root");
    if world.segmented {
        for (index, chunks) in world.records.iter().enumerate() {
            let stored = get(store, &seg_key(&group(), index as u32).unwrap());
            let stored = stored.map(|b| decode::<SegmentRecord>(&b).unwrap().into_chunks());
            let expected = (!world.reclaimed).then(|| chunks.clone());
            assert_eq!(stored, expected, "seed {seed}: segment {index}");
        }
    }
}

/// One seed: an object — flat or segmented, empty chunks included — two to five movers,
/// and a root that stays, is overwritten, or is deleted (a segmented one's records then
/// reclaimed), every actor's steps interleaved by the seed. A move writes nothing until
/// its batch commits, so a race lands between its steps: plan (the production resolver),
/// prepare ([`repoint_chunk`]), commit. `tally` counts the races that ran: merged,
/// stale, lost to a move, lost to the retirement.
fn campaign(seed: u64, tally: &mut [usize; 4]) {
    let mut sim = Sim::new(seed);
    let store = store();
    let root_key = inode_key(INODE);
    let mut server: DServerId = 100;
    let segmented = sim.gen::<bool>();
    let (mut records, mut id) = (Vec::new(), 0);
    for _ in 0..1 + sim.gen::<u32>() % 3 {
        let mut chunks = Vec::new();
        for _ in 0..1 + sim.gen::<u32>() % 3 {
            id += 1;
            let mut made = chunk(id, sim.gen::<u64>() % 4, Vec::new());
            if sim.gen::<bool>() {
                made.scheme = EcScheme::ReedSolomon { k: 2, m: 1 };
            }
            made.placement = fresh(&mut server, made.fragment_count());
            chunks.push(made);
        }
        if chunks.iter().all(|chunk| chunk.len == 0) {
            chunks[0].len = 1;
        }
        records.push(chunks);
    }
    let root = if segmented {
        let mut offset = 0;
        let mut segments = Vec::new();
        for chunks in &records {
            segments.push((offset, chunks.clone()));
            offset += chunks.iter().map(|chunk| chunk.len).sum::<u64>();
        }
        seed_segmented(&store, &segments)
    } else {
        records = vec![records.concat()];
        let root = flat_root(records[0].clone(), 3);
        put(&store, root_key.clone(), encode(&root));
        root
    };
    let mut world = World {
        segmented,
        writes: vec![0; records.len()],
        records,
        root: Some(root),
        root_writes: 0,
        live: true,
        reclaimed: false,
    };
    let mut movers: Vec<Option<Mover>> = (0..2 + sim.gen::<u32>() % 4)
        .map(|_| Some(Mover::Unplanned))
        .collect();
    // 0: the root stays; 1: it is overwritten; 2: it is deleted.
    let retire = sim.gen::<u32>() % 3;
    let mut retirement = u32::from(retire > 0) * (1 + u32::from(segmented));
    loop {
        let mut ready: Vec<usize> = (0..movers.len()).filter(|&m| movers[m].is_some()).collect();
        if retirement > 0 {
            ready.push(movers.len());
        }
        if ready.is_empty() {
            break;
        }
        let actor = ready[sim.gen::<u32>() as usize % ready.len()];
        if actor == movers.len() {
            retirement -= 1;
            let batch = if world.live {
                world.live = false;
                world.root_writes += 1;
                world.root = (retire == 1).then(|| flat_root(vec![chunk(999, 1, vec![1])], 9));
                match &world.root {
                    Some(next) => WriteBatch::new().put(root_key.clone(), encode(next)),
                    None => WriteBatch::new().delete(root_key.clone()),
                }
            } else {
                world.reclaimed = true;
                (0..world.records.len() as u32).fold(WriteBatch::new(), |batch, index| {
                    batch.delete(seg_key(&group(), index).unwrap())
                })
            };
            assert_eq!(commit(&store, batch), CommitOutcome::Committed);
            assert_matches(&store, &world, seed);
            continue;
        }
        movers[actor] = match movers[actor].take().unwrap() {
            // Planning after the retirement would plan the successor: another campaign.
            Mover::Unplanned if !world.live => None,
            Mover::Unplanned => {
                let resolved = resolve_current_chunk_map(&store, &root_key);
                let resolved = pollster::block_on(resolved).unwrap().unwrap();
                let flat = world.records.concat();
                assert_eq!(*resolved.chunks, flat[..], "seed {seed}: every landed move");
                let pick = sim.gen::<u32>() as usize % flat.len();
                let prior = flat[pick].clone();
                let record = world.records.iter().position(|r| r.contains(&prior));
                let record = record.unwrap();
                Some(Mover::Planned(Plan {
                    generation: resolved.record.into_owned(),
                    offset: flat[..pick].iter().map(|chunk| chunk.len).sum(),
                    prior,
                    record,
                    root_seen: world.root_writes,
                    record_seen: world.writes[record],
                }))
            }
            Mover::Planned(plan) => {
                let placement = fresh(&mut server, plan.prior.fragment_count());
                let before = snapshot(&store);
                let (generation, prior) = (&plan.generation, &plan.prior);
                let prepared = repoint(&store, generation, plan.offset, prior, placement.clone());
                assert_eq!(snapshot(&store), before, "seed {seed}: a prepare wrote");
                // The flat arm reads nothing past the plan; the segmented arm reads its
                // record fresh, so it sees an edit to the planned chunk, or a reclaim.
                let current = world.records[plan.record].contains(&plan.prior);
                let stale = segmented && (!current || world.reclaimed);
                match prepared {
                    Ok(Repoint::Prepared(batch)) if !stale => {
                        let seen = world.writes[plan.record];
                        Some(Mover::Prepared(plan, batch, placement, seen))
                    }
                    Ok(Repoint::Conflict) if stale => {
                        tally[1] += 1;
                        None
                    }
                    other => panic!("seed {seed}: the prepare answered {other:?}"),
                }
            }
            Mover::Prepared(plan, batch, placement, seen) => {
                let before = snapshot(&store);
                let outcome = commit(&store, batch);
                let at = plan.record;
                if world.root_writes == plan.root_seen && world.writes[at] == seen {
                    assert_eq!(outcome, CommitOutcome::Committed, "seed {seed}");
                    tally[0] += usize::from(seen != plan.record_seen);
                    let moved = world.records[at].iter_mut().find(|c| **c == plan.prior);
                    moved.unwrap().placement = placement;
                    world.writes[at] += 1;
                    if !segmented {
                        world.root_writes += 1;
                        world.root = Some(InodeRecord {
                            chunk_map: ChunkMap::Flat(world.records[0].clone()),
                            version: plan.generation.version + 1,
                            ..plan.generation
                        });
                    }
                } else {
                    assert_eq!(outcome, CommitOutcome::Conflict, "seed {seed}");
                    assert_eq!(snapshot(&store), before, "seed {seed}: a lost batch wrote");
                    tally[2 + usize::from(!world.live)] += 1;
                }
                None
            }
        };
        assert_matches(&store, &world, seed);
    }
}

/// Seeded Tier 0 (ADR-0009), `wyrd_testkit::Sim` drawing every campaign, with the seed
/// in each failure. Each step is judged against [`World`], a model blind to the pins: a
/// prepare writes nothing and conflicts exactly when its planned chunk has moved or been
/// reclaimed; a batch commits exactly when its root is untouched since the plan and its
/// record since the prepare — so a sibling's move before the read is merged — and a
/// losing batch leaves the store byte-identical; the store always holds the model.
#[test]
fn seeded_moves_race_each_other_and_the_roots_retirement() {
    let mut tally = [0; 4];
    for seed in 0..256 {
        campaign(seed, &mut tally);
    }
    // Every race ran, so no seed range can pass vacuously.
    assert!(tally.iter().all(|&count| count > 0), "{tally:?}");
}
