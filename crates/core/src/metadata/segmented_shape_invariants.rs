use super::*;

const NONCE: &str = "0123456789abcdef0123456789abcdef";

/// A well-formed segmented root: two segments tiling `size` (0..5, 5..12) under one
/// group. The same byte string the acceptance target uses.
const SEGMENTED_ROOT_OK: &[u8] = br#"{"size":12,"chunk_map":{"group":{"nonce":"0123456789abcdef0123456789abcdef","epoch":1},"segment_count":2,"segments":[{"index":0,"byte_offset":0,"byte_len":5},{"index":1,"byte_offset":5,"byte_len":7}]},"state":"Committed","version":1}"#;

/// A pre-0016 flat record, exactly as it is already stored.
const FLAT_ROOT: &[u8] = br#"{"size":3,"chunk_map":[{"id":8,"scheme":"None","len":3,"placement":[]}],"state":"Committed","version":3}"#;

/// The typed reason behind a `WriteBatch`-path failure. The trait surface boxes its
/// errors (`wyrd_traits::BoxError`), so a caller that must *act* on the shape —
/// #653's publisher, a maintenance pass — recovers the variant by downcast; asserting
/// on it here is what pins WHICH rule refused, not merely that something did.
fn chunk_map_error<T: std::fmt::Debug>(result: Result<T>) -> ChunkMapError {
    let err = result.expect_err("the call must fail closed");
    *err.downcast::<ChunkMapError>()
        .expect("a refused chunk-map shape surfaces as a typed ChunkMapError")
}

/// A **real** metadata backend (redb, in-memory mode), not a fake: these tests assert
/// that a refused record never reaches a store, which only means something against an
/// implementation that would otherwise have kept it.
fn store() -> wyrd_metadata_redb::RedbMetadataStore {
    wyrd_metadata_redb::RedbMetadataStore::in_memory().expect("in-memory redb store")
}

#[test]
fn wrong_width_segment_index_key_is_malformed() {
    let group = SegmentGroup::new(NONCE, 1).unwrap();
    // A well-formed key zero-pads the index to SEG_INDEX_WIDTH (6) digits.
    assert!(parse_seg_key(&seg_key(&group, 7).unwrap()).is_ok());
    // One digit short: "seg:<nonce>:1:00007" (5 digits) instead of "000007".
    let wrong_width = format!("seg:{NONCE}:1:00007");
    assert_eq!(
        parse_seg_key(wrong_width.as_bytes()),
        Err(ChunkMapError::SegmentKeyMalformed {
            key: wrong_width.clone()
        })
    );
}

#[test]
fn segment_record_chunk_lengths_not_summing_to_byte_len_is_err() {
    // Two chunks totalling 8 bytes, but the record declares byte_len 9 — checked,
    // not summed, so this can never be masked by a wrapped total.
    let bytes = br#"{"chunks":[{"id":1,"scheme":"None","len":5,"placement":[]},{"id":1,"scheme":"None","len":3,"placement":[]}],"byte_offset":0,"byte_len":9}"#;
    let record: std::result::Result<SegmentRecord, _> = decode(bytes);
    assert!(
        record.is_err(),
        "a segment record whose chunk lengths do not sum to byte_len must be Err"
    );
    // The same rule, typed: the decode routes through `from_wire`, which reports
    // WHICH totals disagreed rather than a bare parse failure.
    let chunks = vec![
        ChunkRef {
            id: 1,
            scheme: EcScheme::None,
            len: 5,
            placement: vec![],
        },
        ChunkRef {
            id: 1,
            scheme: EcScheme::None,
            len: 3,
            placement: vec![],
        },
    ];
    assert_eq!(
        SegmentRecord::from_wire(chunks, 0, 9),
        Err(ChunkMapError::SegmentLengthMismatch {
            declared: 9,
            chunks: 8
        })
    );
}

#[test]
fn segment_key_round_trips_over_the_whole_addressable_index_space() {
    // A multi-digit epoch on purpose: the epoch is parsed as CANONICAL decimal, and a
    // rule that rejected every multi-digit spelling would still pass a `1`-epoch test.
    let group = SegmentGroup::new(NONCE, 42).unwrap();
    let nonce = SegmentNonce::new(NONCE).unwrap();
    assert_eq!(group.nonce(), &nonce);
    assert_eq!(group.nonce().as_str(), NONCE);
    assert_eq!(group.epoch(), 42);
    for index in [0, 7, MAX_SEGMENT_INDEX] {
        let key = seg_key(&group, index).expect("an addressable index has a key");
        assert_eq!(
            parse_seg_key(&key),
            Ok((nonce.clone(), 42, index)),
            "seg_key -> parse_seg_key must be the identity on every addressable index"
        );
        assert!(
            key.starts_with(&seg_range_prefix(&group)),
            "every segment key lies inside its group+epoch range prefix"
        );
    }
    // Byte-lexicographic order equals index order — the reason the index is padded.
    assert!(seg_key(&group, 9).unwrap() < seg_key(&group, 10).unwrap());
    assert_eq!(
        seg_range_prefix(&group),
        format!("seg:{NONCE}:42:").into_bytes()
    );
    assert_eq!(
        seg_group_prefix(&nonce),
        format!("seg:{NONCE}:").into_bytes()
    );
    assert_eq!(seggrp_key(&nonce), format!("seggrp:{NONCE}").into_bytes());
}

#[test]
fn a_group_prefix_can_never_alias_another_generations_epoch_range() {
    // The failure this closes: a `seg:` range is what a cleanup pass DELETES, so a
    // prefix minted from an unvalidated string is a delete aimed at someone else's
    // records. `seg_group_prefix("<nonce>:<epoch>")` would render
    // `seg:<nonce>:<epoch>:` — byte-for-byte the live epoch range of that group —
    // and a sweep of "every epoch of this group" would take a live generation's
    // segments, and every fragment they name, with it (C-1).
    let nonce = SegmentNonce::new(NONCE).unwrap();
    // 1. The aliasing spelling is not a nonce at all, so it cannot reach a helper.
    let aliasing = format!("{NONCE}:7");
    assert_eq!(
        SegmentNonce::new(aliasing.clone()),
        Err(ChunkMapError::NonceNotHex {
            nonce: aliasing.clone()
        }),
        "a nonce carrying the key grammar's separator must be refused, not rendered \
         into someone else's range"
    );
    assert_eq!(
        SegmentGroup::new(aliasing.clone(), 1),
        Err(ChunkMapError::NonceNotHex { nonce: aliasing }),
        "the group constructor enforces the same single rule"
    );
    // Every other spelling that could widen or shift a range: short, long, uppercase
    // (a second spelling of the same 128 bits), non-hex, empty, and a truncation that
    // is a strict PREFIX of a live nonce.
    for bad in [
        "",
        "0123456789abcdef0123456789abcde",   // 31 — one short
        "0123456789abcdef0123456789abcdef0", // 33 — one long
        "0123456789ABCDEF0123456789abcdef",  // uppercase
        "0123456789abcdef0123456789abcdeg",  // non-hex digit
        "0123456789abcdef0123456789abcd:f",  // separator smuggled mid-nonce
    ] {
        assert!(
            SegmentNonce::new(bad).is_err(),
            "{bad:?} must not be usable as a nonce"
        );
    }
    // 2. A prefix built from a VALIDATED nonce addresses that group and nothing else.
    // Fixed width plus a hex-only alphabet is what makes this true: no valid nonce is
    // a prefix of another, so no group prefix can reach another group's keys.
    let other = SegmentNonce::new("fedcba9876543210fedcba9876543210").unwrap();
    let group_prefix = seg_group_prefix(&nonce);
    assert_eq!(
        group_prefix.iter().filter(|b| **b == b':').count(),
        2,
        "a group prefix names a group, never a generation: `seg:<nonce>:`"
    );
    for epoch in [0, 7, u64::MAX] {
        let mine = SegmentGroup::new(NONCE, epoch).unwrap();
        let theirs = SegmentGroup::new(other.as_str(), epoch).unwrap();
        assert_eq!(
            seg_range_prefix(&mine)
                .iter()
                .filter(|b| **b == b':')
                .count(),
            3,
            "an epoch range names one generation: `seg:<nonce>:<epoch>:`"
        );
        assert_ne!(
            group_prefix,
            seg_range_prefix(&mine),
            "a group prefix must never equal an epoch range prefix"
        );
        assert!(
            seg_key(&mine, 0).unwrap().starts_with(&group_prefix),
            "every epoch of MY group lies under my group prefix"
        );
        assert!(
            !seg_key(&theirs, 0).unwrap().starts_with(&group_prefix),
            "no other group's segment key may lie under my group prefix"
        );
        assert!(
            !seg_key(&mine, 0)
                .unwrap()
                .starts_with(&seg_group_prefix(&other)),
            "and mine must not lie under theirs"
        );
    }
    assert_ne!(seggrp_key(&nonce), seggrp_key(&other));
}

#[test]
fn a_segment_index_past_the_key_space_is_neither_a_key_nor_a_value() {
    let group = SegmentGroup::new(NONCE, 1).unwrap();
    let past = MAX_SEGMENT_INDEX + 1;
    // It has no key: rendering it would produce SEG_INDEX_WIDTH + 1 digits, which
    // `parse_seg_key` rejects — a key that writes but never reads back.
    assert_eq!(
        seg_key(&group, past),
        Err(ChunkMapError::SegmentIndexUnaddressable {
            index: past,
            max: MAX_SEGMENT_INDEX
        })
    );
    // And it is no value either: a root naming it is refused at decode rather than
    // becoming a map whose tail nothing could ever resolve. This is equally the
    // format's segment-COUNT maximum — indices are exactly `0..segment_count`.
    assert_eq!(
        SegmentedMap::new(
            SegmentGroup::new(NONCE, 1).unwrap(),
            vec![SegmentRef {
                index: past,
                byte_offset: 0,
                byte_len: 5,
            }],
        ),
        Err(ChunkMapError::SegmentIndexUnaddressable {
            index: past,
            max: MAX_SEGMENT_INDEX
        })
    );
    let root = format!(
        r#"{{"size":5,"chunk_map":{{"group":{{"nonce":"{NONCE}","epoch":1}},"segment_count":1,"segments":[{{"index":{past},"byte_offset":0,"byte_len":5}}]}},"state":"Committed","version":1}}"#
    );
    assert!(
        decode::<InodeRecord>(root.as_bytes()).is_err(),
        "a root whose segment index has no `seg:` key must not decode"
    );
    // The last addressable index is NOT rejected — the bound is the key space, not
    // one short of it.
    assert!(seg_key(&group, MAX_SEGMENT_INDEX).is_ok());
}

#[test]
fn only_canonical_epoch_spellings_address_a_segment() {
    // `u64::from_str` would accept `+7` and `007`; either would give one segment two
    // keys that differ in bytes but agree in value.
    for epoch in ["007", "+7", "", "7 ", "0x7"] {
        let key = format!("seg:{NONCE}:{epoch}:000007");
        assert_eq!(
            parse_seg_key(key.as_bytes()),
            Err(ChunkMapError::SegmentKeyMalformed { key: key.clone() }),
            "a non-canonical epoch spelling must not resolve to a segment"
        );
    }
    // `0` itself is canonical, and so is any multi-digit epoch.
    for (epoch, value) in [("0", 0u64), ("42", 42), ("18446744073709551615", u64::MAX)] {
        let key = format!("seg:{NONCE}:{epoch}:000007");
        assert_eq!(
            parse_seg_key(key.as_bytes()),
            Ok((SegmentNonce::new(NONCE).unwrap(), value, 7))
        );
    }
}

#[test]
fn a_decoded_segment_record_reports_the_span_its_chunks_cover() {
    let bytes = br#"{"chunks":[{"id":1,"scheme":"None","len":5,"placement":[]},{"id":2,"scheme":"None","len":3,"placement":[]}],"byte_offset":11,"byte_len":8}"#;
    let record: SegmentRecord = decode(bytes).expect("a well-formed segment record decodes");
    assert_eq!(record.byte_offset(), 11);
    assert_eq!(record.byte_len(), 8);
    assert_eq!(record.chunks().len(), 2);
    assert_eq!(record.chunks()[1].id, 2);
    // Re-encoding is the identity, so a `require(key, encode(prior))` CAS over a
    // segment record matches the bytes the store holds.
    assert_eq!(encode(&record).as_ref(), &bytes[..]);
    // The same list, consumed — what a resolver splices into the object's map.
    assert_eq!(record.clone().into_chunks(), record.chunks().to_vec());
    // `new` derives byte_len from the chunks themselves, agreeing with the decode.
    assert_eq!(SegmentRecord::new(record.chunks().to_vec(), 11), Ok(record));
}

#[test]
fn a_segment_record_covering_no_bytes_is_err() {
    // Chunks present, but they cover nothing: a segment that can hold no byte of the
    // object is corruption, not an empty-but-valid record.
    let bytes = br#"{"chunks":[{"id":1,"scheme":"None","len":0,"placement":[]}],"byte_offset":0,"byte_len":0}"#;
    assert!(
        decode::<SegmentRecord>(bytes).is_err(),
        "a segment record covering no bytes must be Err"
    );
    assert_eq!(
        SegmentRecord::new(
            vec![ChunkRef {
                id: 1,
                scheme: EcScheme::None,
                len: 0,
                placement: vec![],
            }],
            0,
        ),
        Err(ChunkMapError::EmptySegmentRecord {
            byte_offset: 0,
            chunks: 1
        })
    );
    // And so is one carrying no chunks at all.
    assert_eq!(
        SegmentRecord::new(vec![], 4),
        Err(ChunkMapError::EmptySegmentRecord {
            byte_offset: 4,
            chunks: 0
        })
    );
}

/// A `ChunkRef` of `len` bytes — the shape the overflow arithmetic below reads.
fn chunk_of_len(id: ChunkId, len: u64) -> ChunkRef {
    ChunkRef {
        id,
        scheme: EcScheme::None,
        len,
        placement: vec![],
    }
}

#[test]
fn every_span_arithmetic_that_leaves_u64_is_refused_not_wrapped() {
    // WHY these three cases exist at all: each of the sums below is `checked_add`,
    // and the alternative is not a panic — an unchecked sum WRAPS in a release build
    // to a small total that the very next equality check would then confirm. A record
    // whose chunk lengths wrap to its declared `byte_len`, or a table whose tiling
    // wraps back to `size`, would decode as a VALUE: a map that under-reports the
    // bytes its object owns, which is how a live object's fragments go unreferenced
    // (C-1). Each path is exercised at the boundary it guards.

    // 1. The ROOT's tiling: segment 0 covers the whole u64 space, so segment 1 —
    //    contiguous, non-empty, correctly indexed, i.e. past every earlier check —
    //    pushes the running offset over the end.
    assert_eq!(
        SegmentedMap::new(
            SegmentGroup::new(NONCE, 1).unwrap(),
            vec![
                SegmentRef {
                    index: 0,
                    byte_offset: 0,
                    byte_len: u64::MAX,
                },
                SegmentRef {
                    index: 1,
                    byte_offset: u64::MAX,
                    byte_len: 1,
                },
            ],
        ),
        Err(ChunkMapError::SegmentSpanOverflow { index: 1 })
    );
    // The same table as stored bytes, under the FORGED `size` a wrapping (or
    // saturating) implementation would confirm: an inode carrying it does not decode
    // either.
    let root = format!(
        r#"{{"size":{max},"chunk_map":{{"group":{{"nonce":"{NONCE}","epoch":1}},"segment_count":2,"segments":[{{"index":0,"byte_offset":0,"byte_len":{max}}},{{"index":1,"byte_offset":{max},"byte_len":1}}]}},"state":"Committed","version":1}}"#,
        max = u64::MAX,
    );
    assert!(
        decode::<InodeRecord>(root.as_bytes()).is_err(),
        "a root whose tiling leaves u64 must not decode — a wrapped span would agree \
         with a forged `size`"
    );
    // The last table that DOES fit is admitted: the bound is the end of the space,
    // not one short of it.
    assert!(SegmentedMap::new(
        SegmentGroup::new(NONCE, 1).unwrap(),
        vec![
            SegmentRef {
                index: 0,
                byte_offset: 0,
                byte_len: u64::MAX - 1,
            },
            SegmentRef {
                index: 1,
                byte_offset: u64::MAX - 1,
                byte_len: 1,
            },
        ],
    )
    .is_ok());

    // 2. The RECORD's own extent: its chunks total 2 bytes and it starts one byte
    //    below the end, so the last byte it claims has no offset.
    let offset = u64::MAX - 1;
    assert_eq!(
        SegmentRecord::new(vec![chunk_of_len(1, 2)], offset),
        Err(ChunkMapError::SegmentSpanUnrepresentable {
            byte_offset: offset,
            byte_len: 2
        })
    );
    let bytes = format!(
        r#"{{"chunks":[{{"id":1,"scheme":"None","len":2,"placement":[]}}],"byte_offset":{offset},"byte_len":2}}"#
    );
    assert!(
        decode::<SegmentRecord>(bytes.as_bytes()).is_err(),
        "a stored segment record whose extent ends past u64 must not decode"
    );
    // One byte earlier the extent is representable, so this is the boundary and not a
    // blanket refusal of large offsets.
    assert!(SegmentRecord::new(vec![chunk_of_len(1, 2)], offset - 1).is_ok());

    // 3. The RECORD's chunk lengths: two chunks that leave u64 when summed. Wrapped,
    //    they would total 0 — which `byte_len: 0` would then "confirm".
    let overflowing = vec![chunk_of_len(1, u64::MAX), chunk_of_len(2, 1)];
    assert_eq!(
        SegmentRecord::new(overflowing.clone(), 0),
        Err(ChunkMapError::SegmentLengthOverflow { chunks: 2 })
    );
    assert_eq!(
        SegmentRecord::from_wire(overflowing, 0, 0),
        Err(ChunkMapError::SegmentLengthOverflow { chunks: 2 }),
        "the decode path must reject the sum BEFORE comparing it with the declared \
         byte_len — a wrapped total of 0 would match this record's own claim"
    );
    let bytes = format!(
        r#"{{"chunks":[{{"id":1,"scheme":"None","len":{max},"placement":[]}},{{"id":2,"scheme":"None","len":1,"placement":[]}}],"byte_offset":0,"byte_len":0}}"#,
        max = u64::MAX,
    );
    assert!(
        decode::<SegmentRecord>(bytes.as_bytes()).is_err(),
        "a stored segment record whose chunk lengths leave u64 must not decode"
    );
    // And the largest total that fits is still a record.
    assert!(SegmentRecord::new(vec![chunk_of_len(1, u64::MAX)], 0).is_ok());
}

#[test]
fn a_decoded_root_exposes_which_shape_it_is() {
    let segmented: InodeRecord =
        decode(SEGMENTED_ROOT_OK).expect("a well-formed segmented root decodes");
    assert!(segmented.chunk_map.is_segmented());
    assert!(
        segmented.chunk_map.as_flat().is_none(),
        "a segmented map must never answer `as_flat` — that answer is \
         indistinguishable from an object owning no chunks"
    );
    let map = segmented
        .chunk_map
        .segmented()
        .expect("the segmented map is reachable");
    assert_eq!(map.group().nonce().as_str(), NONCE);
    assert_eq!(map.group().epoch(), 1);
    assert_eq!(map.segment_count(), 2);
    assert_eq!(map.segments().len(), 2);
    assert_eq!(map.segments()[1].byte_offset, 5);
    assert_eq!(map.span(), segmented.size);

    let flat: InodeRecord = decode(FLAT_ROOT).expect("a legacy flat root decodes");
    assert!(!flat.chunk_map.is_segmented());
    assert!(flat.chunk_map.segmented().is_none());
    assert_eq!(flat.chunk_map.as_flat().map(<[ChunkRef]>::len), Some(1));
}

#[test]
fn create_refuses_a_record_it_could_not_read_back() {
    // The failure this closes: `size` and `chunk_map` are independent public fields,
    // so a caller CAN present a segmented record whose table disagrees with `size` —
    // and `encode` would write bytes that this very type then refuses to decode. An
    // object nothing can read is the permanent, data-losing failure mode C-1 forbids,
    // so the record is refused BEFORE it reaches the store.
    let store = store();
    let mut record: InodeRecord = decode(SEGMENTED_ROOT_OK).unwrap();
    record.size = 99;
    assert_eq!(
        chunk_map_error(pollster::block_on(create(&store, 1, "obj", 2, &record))),
        ChunkMapError::SizeSpanMismatch { size: 99, span: 12 }
    );
    assert!(
        pollster::block_on(store.get(&inode_key(2)))
            .unwrap()
            .is_none(),
        "the refused record must not have reached the store"
    );
}

#[test]
fn create_refuses_a_segmented_record_this_build_cannot_publish() {
    // Well-formed, and still refused: the segments live in `seg:` records only #653's
    // staged-publication committer writes. Publishing the root alone would name
    // segments that do not exist — a map every reader must fail closed on.
    let store = store();
    let record: InodeRecord = decode(SEGMENTED_ROOT_OK).unwrap();
    assert_eq!(
        chunk_map_error(pollster::block_on(create(&store, 1, "obj", 2, &record))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "create"
        }
    );
    assert_eq!(
        chunk_map_error(pollster::block_on(create_leased(
            &store,
            None,
            1,
            "obj",
            2,
            &record,
            &[],
            0
        ))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "create_leased"
        }
    );
    assert!(
        pollster::block_on(store.get(&inode_key(2)))
            .unwrap()
            .is_none(),
        "the refused record must not have reached the store"
    );
    // A flat record travels the same path unchanged.
    let flat: InodeRecord = decode(FLAT_ROOT).unwrap();
    assert_eq!(
        pollster::block_on(create(&store, 1, "flat", 3, &flat)).unwrap(),
        CommitOutcome::Committed
    );
}

#[test]
fn every_chunk_map_commit_refuses_a_segmented_prior_instead_of_stranding_its_segments() {
    // Replacing a segmented root with a flat map would leave that generation's `seg:`
    // records — and every fragment they name — referenced by nothing, with no
    // resolver (#649) to enumerate them and no committer (#653) to retire them.
    // `commit_chunk_map_superseding` is the same refusal one step worse: it also
    // *orphans* the prior map's fragments in the same commit, so proceeding would
    // publish the overwrite while deadlining nothing — the prior generation's bytes
    // would survive with no chunk map naming them and no grace record to reclaim
    // them, leaked for good.
    let store = store();
    let prior: InodeRecord = decode(SEGMENTED_ROOT_OK).unwrap();
    let key = inode_key(2);
    pollster::block_on(store.commit(WriteBatch::new().put(key.clone(), SEGMENTED_ROOT_OK)))
        .unwrap();
    let next_map = || {
        vec![ChunkRef {
            id: 9,
            scheme: EcScheme::None,
            len: 12,
            placement: vec![],
        }]
    };
    assert_eq!(
        chunk_map_error(pollster::block_on(commit_chunk_map(
            &store,
            2,
            &prior,
            next_map(),
            12
        ))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "commit_chunk_map"
        }
    );
    assert_eq!(
        chunk_map_error(pollster::block_on(commit_chunk_map_superseding(
            &store,
            2,
            &prior,
            next_map(),
            12,
            7,
            &ObjectMeta::default(),
        ))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "commit_chunk_map_superseding"
        }
    );
    assert_eq!(
        pollster::block_on(store.get(&key)).unwrap().as_deref(),
        Some(SEGMENTED_ROOT_OK),
        "the stored root must be exactly as it was"
    );
    assert!(
        pollster::block_on(store.scan(ORPHAN_PREFIX))
            .unwrap()
            .is_empty(),
        "an overwrite that did not commit may not deadline a fragment for reclamation"
    );
}

#[test]
fn a_segmented_prior_outranks_the_lease_state_it_is_committed_under() {
    // ORDER, not merely outcome. `commit_chunk_map_superseding_leased` reads the
    // pending leases and answers `Ok(Conflict)` when one is absent or lapsed. Were
    // that read to happen BEFORE the prior's shape is judged, a segmented prior
    // committed under a swept lease would come back as `Conflict` — the RETRY answer
    // ("a racing writer won; re-read and try again") — for a shape no retry can
    // resolve. The caller would spin, and the shape it must fail closed on would
    // never surface. So the shape is judged first and the typed error is the answer
    // at EVERY lease state.
    let store = store();
    let prior: InodeRecord = decode(SEGMENTED_ROOT_OK).unwrap();
    let key = inode_key(2);
    pollster::block_on(store.commit(WriteBatch::new().put(key.clone(), SEGMENTED_ROOT_OK)))
        .unwrap();
    let chunk: ChunkId = 9;
    let now = 10;
    // `None` — no `pending:` entry at all (a sweep already reaped it); `Some(10)` —
    // present but lapsed at exactly the sweep's reap boundary (`expiry <= now`);
    // `Some(11)` — live. The first two are the states that short-circuit to
    // `Conflict`.
    for lease_expiry_millis in [None, Some(now), Some(now + 1)] {
        match lease_expiry_millis {
            Some(lease_expiry_millis) => pollster::block_on(put_pending(
                &store,
                chunk,
                &PendingEntry {
                    lease_expiry_millis,
                    owner: None,
                    staged: None,
                },
            )),
            None => pollster::block_on(sweep_pending(&store, &[chunk])),
        }
        .unwrap();
        let next_map = vec![ChunkRef {
            id: chunk,
            scheme: EcScheme::None,
            len: 12,
            placement: vec![],
        }];
        assert_eq!(
            chunk_map_error(pollster::block_on(commit_chunk_map_superseding_leased(
                &store,
                None,
                2,
                &prior,
                next_map,
                12,
                0,
                &[chunk],
                now,
                &ObjectMeta::default(),
            ))),
            ChunkMapError::SegmentedMapUnsupported {
                operation: "commit_chunk_map_superseding_leased"
            },
            "a segmented prior must be a typed refusal, never the retriable `Conflict` \
             an absent or lapsed lease answers with (lease expiry {lease_expiry_millis:?})"
        );
    }
    assert_eq!(
        pollster::block_on(store.get(&key)).unwrap().as_deref(),
        Some(SEGMENTED_ROOT_OK),
        "the stored root must be exactly as it was"
    );
}

#[test]
fn unlink_refuses_a_segmented_inode_rather_than_unbind_fragments_it_cannot_orphan() {
    // The DESTRUCTIVE metadata path, and the one where "read a shape you cannot
    // resolve as an empty chunk list" is unrecoverable. `unlink` deletes the dirent
    // AND the inode, and in the SAME commit writes one orphan grace record per
    // fragment the removed map placed (`unlink`, above) — the deadline the custodian
    // GC reclaims from. A map's chunks live in `seg:` records nothing in this build can
    // enumerate (#649), so an unlink that proceeded would unbind the object while
    // orphaning NOTHING: every fragment it owns would end up referenced by no chunk map
    // and deadlined by no grace record, which is exactly the
    // unreferenced-but-undeadlined state GC keeps forever. Permanently leaked bytes
    // that no record names — the failure mode C-1 forbids. So the shape is judged
    // BEFORE the commit and the binding survives.
    let store = store();
    let key = inode_key(2);
    let name = dirent_key(1, "obj");
    let dirent = encode(&DirentRecord { inode: 2 });
    pollster::block_on(
        store.commit(
            WriteBatch::new()
                .put(key.clone(), SEGMENTED_ROOT_OK)
                .put(name.clone(), dirent.clone()),
        ),
    )
    .unwrap();

    assert_eq!(
        chunk_map_error(pollster::block_on(unlink(&store, None, 1, "obj", 7))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "unlink"
        }
    );
    assert_eq!(
        pollster::block_on(store.get(&key)).unwrap().as_deref(),
        Some(SEGMENTED_ROOT_OK),
        "the inode must survive a delete that could not orphan the fragments it owns"
    );
    assert_eq!(
        pollster::block_on(store.get(&name)).unwrap(),
        Some(dirent),
        "the name must still bind: the delete is atomic, so it did not happen at all"
    );
    assert!(
        pollster::block_on(store.scan(ORPHAN_PREFIX))
            .unwrap()
            .is_empty(),
        "no fragment may be deadlined for reclamation by a delete that did not commit"
    );

    // A flat sibling travels the identical path unchanged — unbound, removed, and its
    // one placed fragment deadlined at the caller's logical instant. Without this leg
    // the assertions above would hold just as well for a guard that refused EVERY
    // unlink, which would be its own permanent failure (no object could be deleted).
    let flat: InodeRecord = decode(FLAT_ROOT).unwrap();
    assert_eq!(
        pollster::block_on(create(&store, 1, "flat", 3, &flat)).unwrap(),
        CommitOutcome::Committed
    );
    let unlinked = pollster::block_on(unlink(&store, None, 1, "flat", 7))
        .unwrap()
        .expect("the bound name resolves to a record");
    assert_eq!(unlinked.outcome, CommitOutcome::Committed);
    assert!(
        pollster::block_on(store.get(&inode_key(3)))
            .unwrap()
            .is_none(),
        "the flat inode is removed"
    );
    assert!(
        pollster::block_on(store.get(&dirent_key(1, "flat")))
            .unwrap()
            .is_none(),
        "and its name is unbound — the pair the refused unlink above left intact"
    );
    assert_eq!(
        pollster::block_on(store.get(&orphan_key(0, FragmentId { chunk: 8, index: 0 })))
            .unwrap()
            .as_deref(),
        Some(b"7".as_slice()),
        "the flat map's fragment is deadlined at the unlink's logical instant"
    );
}

/// The unit-level statement of [`high_water_marks`]'s totality — the acceptance target
/// `crates/server/tests/gateway_recover_totality.rs` binds the same property end to end
/// through `Gateway::recover()`, including the attribution this test does not read.
///
/// This **replaces** `high_water_marks_refuses_a_segmented_root_rather_than_re_mint_its_
/// chunk_ids`, and the replacement is deliberate rather than a dropped guard. That test
/// reasoned that a segmented root read as "owns no chunks" would contribute nothing to
/// `max_chunk`, letting the next PUT mint an id the root's fragments already occupy. The
/// premise expired with #487 (`fdd34f1`, 2026-07-08, merged): the hazard needs a minter
/// allocating in the `< 2^64` space that scan recovered, and #487 removed the last one —
/// `mint_chunk_id` now mints ≥ 2^127 (`crates/server/src/lib.rs:246-258`) and the cluster
/// path's minter ≥ 2^64 (from the inode, until `ChunkIds` replaced it in #1245), while the same
/// commit rewrote `recover` to discard the floor. The chunk mark itself is now gone
/// (issue #652) — a number nobody reads is not a safety property. Its live half is kept
/// here, inverted to what totality requires: the segmented root must be **contained**,
/// contributing its key-derived id rather than ending the walk.
#[test]
fn high_water_marks_is_total_over_records_it_cannot_read() {
    // An empty store still yields 0, so the mark below is the records' own and not a
    // constant this walk invents.
    assert_eq!(pollster::block_on(high_water_marks(&store())).unwrap(), 0);

    // A healthy flat record, a structurally valid SEGMENTED root this function has no
    // resolver for, raw bytes that are not a record at all, and a row under the prefix
    // whose key names no id — the segmented root and the undecodable value both at ids
    // ABOVE the healthy one, so the mark can only be right if each contributed its own
    // key-derived id, and the unparsable key last, so a walk that stopped there would
    // still be caught.
    let damaged = store();
    for (key, value) in [
        (inode_key(2), FLAT_ROOT),
        (inode_key(17), SEGMENTED_ROOT_OK),
        (inode_key(41), b"not a metadata record".as_slice()),
        (b"inode:not-an-id".to_vec(), FLAT_ROOT),
    ] {
        pollster::block_on(damaged.commit(WriteBatch::new().put(key, value))).unwrap();
    }
    assert_eq!(
        pollster::block_on(high_water_marks(&damaged)).unwrap(),
        41,
        "every stored record contributes its key-derived id and none ends the walk — a \
         record this build cannot read must raise the floor, never silently lower it",
    );
}
