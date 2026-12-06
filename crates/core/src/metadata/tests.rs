use super::*;

fn rs_chunk(placement: Vec<DServerId>) -> ChunkRef {
    // ReedSolomon { k: 4, m: 2 } → fragment_count() == 6.
    ChunkRef {
        id: 0xC0,
        scheme: EcScheme::ReedSolomon { k: 4, m: 2 },
        len: 5,
        placement,
    }
}

#[test]
fn empty_placement_is_valid_pre_m3_identity() {
    // A pre-M3 / mixed-era record decodes with an empty vector (`#[serde(default)]`):
    // valid, resolved by the identity fallback (ADR-0040 decision 3).
    let chunk = rs_chunk(vec![]);
    assert!(chunk.placement_is_valid());
    assert!(chunk.checked_fragments().is_ok());
}

#[test]
fn full_length_placement_is_valid() {
    // len == fragment_count() (6): an explicit full-length record is valid.
    let chunk = rs_chunk(vec![10, 11, 12, 13, 14, 15]);
    assert!(chunk.placement_is_valid());
    let resolved: Vec<_> = chunk.checked_fragments().unwrap().collect();
    assert_eq!(
        resolved,
        vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)]
    );
}

#[test]
fn non_empty_wrong_length_placement_is_malformed() {
    // fragment_count() == 6 but a length-2 vector: malformed (truncation/corruption),
    // rejected BEFORE expansion — never identity-filled (ADR-0040 decisions 3–4).
    let chunk = rs_chunk(vec![10, 11]);
    assert!(!chunk.placement_is_valid());
    assert_eq!(
        chunk.checked_fragments().err(),
        Some(MalformedPlacement {
            expected: 6,
            actual: 2,
        })
    );
}

#[test]
fn the_value_ceiling_admits_the_boundary_and_refuses_only_past_it() {
    // BOTH sides pinned here, in the crate that owns the constant — the maintenance
    // loops that call this live in another crate, so a boundary drifting by one byte
    // would be invisible to this crate's own tests, and either direction of that drift
    // is a durability fault. Refusing AT the ceiling makes a legal record unwritable (an
    // object whose placement can never be repaired, `:333-341`); admitting one byte past
    // it commits a value the tightest backend refuses, the same fault by the other road.
    assert_eq!(
        flat_value_ceiling_crossed(&vec![b'x'; MAX_VALUE_BYTES]),
        None
    );
    assert_eq!(
        flat_value_ceiling_crossed(&vec![b'x'; MAX_VALUE_BYTES + 1]),
        Some(MAX_VALUE_BYTES)
    );
}

#[test]
fn read_path_fragments_stays_liberal_for_malformed_placement() {
    // The read path is UNCHANGED (ADR-0040 decision 4, availability first): the
    // liberal `fragments()` still resolves the same malformed-placement chunk via the
    // per-index identity fallback — indices 0..2 from the vector, 2..6 identity-filled.
    let chunk = rs_chunk(vec![10, 11]);
    let resolved: Vec<_> = chunk.fragments().collect();
    assert_eq!(
        resolved,
        vec![(0, 10), (1, 11), (2, 2), (3, 3), (4, 4), (5, 5)]
    );
}
