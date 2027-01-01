use super::*;
use crate::multipart::{RecordError, RetireToken, UploadId};

fn round_trips(mark: &OrphanMark, stored: &[u8]) {
    assert_eq!(
        encode_orphan_mark(mark).as_ref(),
        stored,
        "{mark:?} encodes"
    );
    assert_eq!(
        decode_orphan_mark(stored).as_ref(),
        Ok(mark),
        "{:?} decodes",
        String::from_utf8_lossy(stored)
    );
}

#[test]
fn the_legacy_shape_is_every_existing_writers_bare_decimal() {
    for at in [0, 1, 60_000, 1_700_000_000_000, u64::MAX] {
        // `unlink`, the superseding commits, `mark_orphaned`, restore and the repair loops
        // all write `orphaned_at_millis.to_string()`.
        round_trips(&OrphanMark::legacy(at), at.to_string().as_bytes());
    }
    let mark = decode_orphan_mark(b"42").unwrap();
    assert_eq!(
        (
            mark.orphaned_at_millis(),
            mark.event(),
            mark.is_reclaiming()
        ),
        (42, None, false)
    );
}

#[test]
fn the_structured_and_reclaiming_shapes_round_trip_byte_for_byte() {
    let structured = OrphanMark::structured(7, "g:1:2").unwrap();
    round_trips(&structured, br#"{"orphaned_at_millis":7,"event":"g:1:2"}"#);
    round_trips(
        &structured.clone().into_reclaiming(),
        br#"{"orphaned_at_millis":7,"event":"g:1:2","reclaiming":true}"#,
    );
    // A legacy mark GC replaces keeps its stamp and has no event to carry.
    round_trips(
        &OrphanMark::legacy(7).into_reclaiming(),
        br#"{"orphaned_at_millis":7,"reclaiming":true}"#,
    );
    let reclaiming = structured.into_reclaiming();
    assert_eq!(
        (
            reclaiming.orphaned_at_millis(),
            reclaiming.event(),
            reclaiming.is_reclaiming()
        ),
        (7, Some("g:1:2"), true),
        "the reclaiming state disturbs neither the stamp nor the event"
    );
}

#[test]
fn a_value_outside_the_encoders_image_is_refused() {
    let over_long = format!(
        r#"{{"orphaned_at_millis":7,"event":"{}"}}"#,
        "e".repeat(MAX_ORPHAN_EVENT_LEN + 1)
    );
    // The event `g:1:2` with its first letter written as a JSON unicode escape (a backslash,
    // `u`, then `0067`): JSON reads the same string, the codec does not write it.
    let escaped = format!(
        r#"{{"orphaned_at_millis":7,"event":"{}u0067:1:2"}}"#,
        char::from(92)
    );
    for value in [
        // Not a mark of any shape.
        b"".as_slice(),
        b"not an instant",
        b"-1",
        b"+7",
        b"1.5",
        b" 7",
        b"18446744073709551616",
        br#"{"orphaned_at_millis":"7","event":"g:1:2"}"#,
        br#"{"orphaned_at_millis":7,"event":"g:1:2","extra":1}"#,
        br#"{"event":"g:1:2"}"#,
        br#"[7,"g:1:2"]"#,
        br#"{"orphaned_at_millis":7,"event":""}"#,
        br#"{"orphaned_at_millis":7,"event":"g 1"}"#,
        br#"{"orphaned_at_millis":7,"event":"g\"1"}"#,
        over_long.as_bytes(),
        // A mark, but not in this codec's spelling.
        b"007",
        br#"{"orphaned_at_millis":7}"#,
        br#"{"orphaned_at_millis":7,"event":null}"#,
        br#"{"orphaned_at_millis":7,"event":"g:1:2","reclaiming":false}"#,
        br#"{"event":"g:1:2","orphaned_at_millis":7}"#,
        br#"{"orphaned_at_millis": 7,"event":"g:1:2"}"#,
        escaped.as_bytes(),
        br#"{"orphaned_at_millis":7,"reclaiming":true,"event":"g:1:2"}"#,
    ] {
        assert!(
            matches!(
                decode_orphan_mark(value),
                Err(RecordError::MalformedRecordValue {
                    namespace: "orphan:",
                    ..
                } | RecordError::NoncanonicalRecordValue {
                    namespace: "orphan:"
                })
            ),
            "{:?} decoded as a mark: {:?}",
            String::from_utf8_lossy(value),
            decode_orphan_mark(value)
        );
    }
    assert_eq!(
        decode_orphan_mark(b"007"),
        Err(RecordError::NoncanonicalRecordValue {
            namespace: "orphan:"
        }),
        "a leading zero reads as 7 and is refused as a second spelling of it"
    );
}

#[test]
fn a_writer_cannot_encode_what_the_decoder_refuses() {
    for event in [
        String::new(),
        "g 1".to_string(),
        "g\"1".to_string(),
        "g\\1".to_string(),
        "é".to_string(),
        "e".repeat(MAX_ORPHAN_EVENT_LEN + 1),
    ] {
        assert!(
            OrphanMark::structured(7, event.clone()).is_err(),
            "event {event:?} must be refused at construction"
        );
    }
    // The largest mark any writer can produce: the bound `MAX_ORPHAN_EVENT_LEN` states.
    let largest = OrphanMark::structured(u64::MAX, "e".repeat(MAX_ORPHAN_EVENT_LEN))
        .unwrap()
        .into_reclaiming();
    let bytes = encode_orphan_mark(&largest);
    assert_eq!(bytes.len(), 328);
    assert_eq!(decode_orphan_mark(&bytes), Ok(largest));
}

#[test]
fn an_event_names_a_retirement_only_in_the_retire_key_grammars_spelling() {
    let token = |event: &str| OrphanMark::structured(0, event).unwrap().retire_token();
    assert_eq!(
        token("g:9:2"),
        Some(RetireToken::Generation {
            inode: 9,
            version: 2
        })
    );
    let upload = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        token(&format!("s:{upload}:3")),
        Some(RetireToken::Session {
            upload_id: UploadId::new(upload).unwrap(),
            epoch: 3,
            part: None,
        })
    );
    // A per-move nonce, an owned-staging walk's identity, a second spelling of a token.
    for event in ["move-8045", &format!("{upload}:3"), "g:09:2", "g:9:2:1"] {
        assert_eq!(token(event), None, "{event:?} names no retirement");
    }
    assert_eq!(OrphanMark::legacy(0).retire_token(), None);
    assert_eq!(
        OrphanMark::structured(0, "g:9:2")
            .unwrap()
            .into_reclaiming()
            .retire_token(),
        Some(RetireToken::Generation {
            inode: 9,
            version: 2
        })
    );
}

/// GC's observed mark (#1100) is a structured mark under one reserved event: it round-trips byte
/// for byte in both states, names no retirement, and no writer can spell it by another route.
#[test]
fn the_observed_mark_round_trips_and_names_no_writers_event() {
    let observed = OrphanMark::observed(7);
    round_trips(
        &observed,
        br#"{"orphaned_at_millis":7,"event":"gc-observed"}"#,
    );
    round_trips(
        &observed.clone().into_reclaiming(),
        br#"{"orphaned_at_millis":7,"event":"gc-observed","reclaiming":true}"#,
    );
    assert!(observed.is_observed() && observed.clone().into_reclaiming().is_observed());
    assert!(!observed.is_writer_stamped_legacy());
    assert_eq!(
        (observed.orphaned_at_millis(), observed.event()),
        (7, Some(OBSERVED_EVENT))
    );
    // The reserved event spells no `retire:` key, so the keyed protection never reads an
    // obligation for it, and no unreference can write it.
    assert_eq!(observed.retire_token(), None);
    assert_eq!(observed.into_reclaiming().retire_token(), None);
    for mode in [
        crate::multipart::RETIRE_BYTES_PREFIX,
        crate::multipart::RETIRE_RECORDS_PREFIX,
    ] {
        let mut key = mode.to_vec();
        key.extend_from_slice(OBSERVED_EVENT.as_bytes());
        assert!(crate::multipart::parse_retire_key(&key).is_err());
    }
    assert!(!OBSERVED_EVENT.contains(':'));
    assert!(OrphanMark::structured(7, OBSERVED_EVENT).is_err());

    // Neither a legacy mark nor any writer's structured mark is an observed one.
    assert!(OrphanMark::legacy(7).is_writer_stamped_legacy());
    assert!(OrphanMark::legacy(7)
        .into_reclaiming()
        .is_writer_stamped_legacy());
    let written = OrphanMark::structured(7, "g:1:2").unwrap();
    assert!(!written.is_observed() && !written.is_writer_stamped_legacy());
}

/// A custodian older than the observed mark reads it as a structured mark whose event it does not
/// know: the shape it already decodes, so it keeps the mark and whatever lies under it (its
/// `event-may-await-write` arm) and never fails the pass on it. The bytes are pinned here as that
/// reader's codec accepts them: no field it does not know, in its field order.
#[test]
fn the_observed_mark_is_a_plain_structured_mark_to_a_reader_that_predates_it() {
    let stored = encode_orphan_mark(&OrphanMark::observed(1_700_000_000_000));
    let fields: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    let object = fields.as_object().unwrap();
    assert_eq!(
        object.keys().map(String::as_str).collect::<Vec<_>>(),
        ["event", "orphaned_at_millis"],
        "only the two fields every structured mark carries"
    );
    assert!(
        stored.starts_with(br#"{"orphaned_at_millis":"#),
        "the stored field order"
    );
    let event = object["event"].as_str().unwrap();
    assert!(
        (1..=MAX_ORPHAN_EVENT_LEN).contains(&event.len())
            && event
                .bytes()
                .all(|b| matches!(b, 0x21..=0x7e) && b != b'"' && b != b'\\'),
        "inside the event grammar that reader holds a structured mark to"
    );
}
