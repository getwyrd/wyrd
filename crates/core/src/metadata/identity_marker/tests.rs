//! Unit tests of the completion marker's codec and the field parsers it shares with the
//! custodian's other `custodian:` records. The cleanup that writes the marker, and the gate GC
//! reads it through, are tested where they live (`crates/custodian/src/orphan_identity/tests.rs`).

use super::*;

/// The marker decodes exactly what it encodes — the spelling
/// `fence=<generation|none> certified_at=<millis>` — and its accessors return what it was
/// built from. Generation 0 is no marker: no fence record holds it.
#[test]
fn a_marker_round_trips_through_its_one_spelling() {
    for (fence, certified, text) in [
        (None, 0, "fence=none certified_at=0"),
        (Some(1), 7, "fence=1 certified_at=7"),
        (
            Some(u64::MAX),
            u64::MAX,
            "fence=18446744073709551615 certified_at=18446744073709551615",
        ),
    ] {
        let marker = Marker::new(fence, certified).expect("a marker");
        assert_eq!(marker.fence_generation(), fence);
        assert_eq!(marker.certified_at_millis(), certified);
        assert_eq!(marker.encode(), text.as_bytes());
        assert_eq!(Marker::decode(text.as_bytes()), Some(marker));
    }
    assert_eq!(Marker::new(Some(0), 1), None);
}

/// Every other spelling is no marker at all: a field missing, added, reordered or renamed, a
/// sign, a leading zero, a second space, a value out of range, bytes that are not UTF-8.
#[test]
fn a_marker_in_any_other_spelling_is_no_marker() {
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
        "fence:none certified_at=1",
        "fence=none certified_at=18446744073709551616",
    ] {
        assert_eq!(Marker::decode(refused.as_bytes()), None, "{refused:?}");
    }
    assert_eq!(Marker::decode(b"fence=none certified_at=1\xff"), None);
}

/// The field parsers refuse a non-canonical spelling themselves, before any `from_str` could
/// accept a sign: digits only, no leading zero but in `0`, in the field's range.
#[test]
fn the_field_parsers_accept_only_canonical_decimals() {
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
        "01",
        "00",
        " 1",
        "1 ",
        "0x1",
        "18446744073709551616",
    ] {
        assert_eq!(canonical::<u64>(refused), None, "{refused:?}");
    }
    assert_eq!(canonical::<u16>("65536"), None, "out of the field's range");

    assert_eq!(parse_fence("none"), Some(None));
    assert_eq!(parse_fence("1"), Some(Some(1)));
    assert_eq!(parse_fence("42"), Some(Some(42)));
    for refused in ["", "0", "+1", "01", "None", "none "] {
        assert_eq!(parse_fence(refused), None, "{refused:?}");
    }
    assert_eq!(fence_text(None), "none");
    assert_eq!(fence_text(Some(42)), "42");
}

/// `fields` returns the values of exactly the named fields, in order, single-spaced — and
/// nothing for any other text.
#[test]
fn fields_reads_exactly_the_named_fields_in_order() {
    assert_eq!(fields(b"a=1 b=two", ["a", "b"]), Some(["1", "two"]));
    assert_eq!(fields(b"a= b=", ["a", "b"]), Some(["", ""]));
    for refused in [
        &b"a=1"[..],
        b"a=1 b=2 c=3",
        b"b=2 a=1",
        b"a=1  b=2",
        b"a=1 b=2 ",
        b"a1 b=2",
        b"x=1 b=2",
        b"a=1 b=2\xff",
    ] {
        assert_eq!(fields(refused, ["a", "b"]), None, "{refused:?}");
    }
}
