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
