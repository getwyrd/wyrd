//! The name-addressed lookup ([`resolve_named_chunk_map`]) hands a flat chunk list over by
//! **move**, not copy (#686 on the path the gateway's streamed GET now takes, #1246).
//!
//! The record is decoded inside the lookup, so no test outside this crate can see its
//! allocation. This one runs [`resolve_named_chunk_map_noting`], the function
//! [`resolve_named_chunk_map`] is (it only passes a no-op observer), and notes the decoded
//! record's buffers where the lookup decodes them, before anything serves from them. A copy
//! made anywhere after that point (in the loop, in the step it serves with, in
//! [`resolve_snapshot_owned`]) gives the answer buffers of its own, and the test fails. The
//! integration tests in `crates/core/tests/streamed_read_chunk_map_ownership.rs` pin the same
//! step behind [`resolve_chunk_map_owned`].

use std::sync::Mutex;

use super::*;

const INODE: InodeId = 7;
const NAME: &str = "bkt/a";

/// A chunk with a real, non-empty placement: a copied empty `Vec` keeps the original's
/// dangling pointer, so an empty fixture could not tell a move from a copy.
fn chunk(id: ChunkId) -> ChunkRef {
    ChunkRef {
        id,
        scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
        len: 4,
        placement: vec![10, 20, 30],
    }
}

#[test]
fn the_named_lookup_moves_a_flat_chunk_list_out_of_the_record_it_decoded() {
    let store = wyrd_metadata_redb::RedbMetadataStore::in_memory().expect("in-memory redb");
    let record = InodeRecord {
        size: 12,
        chunk_map: ChunkMap::Flat(vec![chunk(1), chunk(2), chunk(3)]),
        state: InodeState::Committed,
        version: 1,
        etag: Some("etag-a".to_owned()),
        content_type: None,
        modified: None,
    };
    let seeded = pollster::block_on(
        store.commit(
            WriteBatch::new()
                .put(dirent_key(0, NAME), encode(&DirentRecord { inode: INODE }))
                .put(inode_key(INODE), encode(&record)),
        ),
    );
    assert_eq!(seeded.expect("seed"), CommitOutcome::Committed);

    // The decoded record's own buffers, noted where the lookup decodes the record.
    let decoded = Mutex::new(None);
    let resolved = pollster::block_on(resolve_named_chunk_map_noting(&store, 0, NAME, |record| {
        let list = record.chunk_map.as_flat().expect("a flat fixture");
        *decoded.lock().unwrap() = Some((list.as_ptr(), list[0].placement.as_ptr()));
    }))
    .expect("resolve")
    .expect("a committed object");

    let (outer, first_placement) = decoded
        .into_inner()
        .unwrap()
        .expect("the lookup served the record");
    assert_eq!(
        resolved.chunks.as_ptr(),
        outer,
        "the chunk list is the decoded record's own allocation (moved), not a copy"
    );
    assert_eq!(
        resolved.chunks[0].placement.as_ptr(),
        first_placement,
        "the first placement vector is the decoded record's own allocation (moved), not a copy"
    );
    assert_eq!(Some(&resolved.chunks[..]), record.chunk_map.as_flat());
    assert_eq!(
        (resolved.size, resolved.etag.as_deref()),
        (12, Some("etag-a"))
    );
}
