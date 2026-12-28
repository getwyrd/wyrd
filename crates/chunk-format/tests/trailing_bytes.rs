//! A fragment ends where its payload checksum ends
//! (`docs/design/specs/chunk-format/v1.md`, *Field rules*): neither checksum
//! covers a byte after that point, so a reader must reject the fragment.

#![forbid(unsafe_code)]

use wyrd_chunk_format::{decode, encode, FragmentHeader, CORE_HEADER_LEN};

const CHUNK_ID: u128 = 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10;

fn fragment(payload: &[u8]) -> Vec<u8> {
    encode(
        &FragmentHeader::new_v1(CHUNK_ID, payload.len() as u64),
        payload,
    )
}

/// A fragment with a header extension. `encode` only writes `header_length = 44`,
/// so splice the extension in and stamp `header_length` (offset 6) and
/// `header_checksum` (offset 40) by hand.
fn fragment_with_extension(extension: &[u8], payload: &[u8]) -> Vec<u8> {
    let core = CORE_HEADER_LEN as usize;
    let mut buf = fragment(payload);
    buf.splice(core..core, extension.iter().copied());

    let header_length = core + extension.len();
    buf[6..8].copy_from_slice(&(header_length as u16).to_le_bytes());
    buf[40..44].fill(0);
    let header_checksum = crc32c::crc32c(&buf[..header_length]);
    buf[40..44].copy_from_slice(&header_checksum.to_le_bytes());
    buf
}

/// `fragment` decodes to `payload` as it is, and is rejected once anything follows it.
fn assert_ends_at_its_payload_checksum(fragment: &[u8], payload: &[u8]) {
    let decoded = decode(fragment).expect("the fragment without extra bytes decodes");
    assert_eq!(decoded.payload, payload);

    // One byte, a checksum's worth, a whole second fragment.
    for extra in [&[0u8][..], &[0xff; 4], fragment] {
        let mut longer = fragment.to_vec();
        longer.extend_from_slice(extra);
        let err = decode(&longer).expect_err("a fragment with extra bytes must be rejected");
        assert_eq!(err.variant_name(), "TrailingBytes");
        assert!(err.to_string().contains("after the payload checksum"));
    }
}

#[test]
fn rejects_bytes_after_an_empty_payload() {
    assert_ends_at_its_payload_checksum(&fragment(b""), b"");
}

#[test]
fn rejects_bytes_after_a_payload() {
    assert_ends_at_its_payload_checksum(&fragment(b"hello wyrd"), b"hello wyrd");
}

#[test]
fn rejects_bytes_after_a_fragment_with_a_header_extension() {
    let fragment = fragment_with_extension(b"extension", b"hello wyrd");
    assert_ends_at_its_payload_checksum(&fragment, b"hello wyrd");
}

/// Truncation and corruption keep their own errors, with or without an extension.
#[test]
fn a_short_or_corrupt_fragment_is_not_reported_as_trailing_bytes() {
    for whole in [
        fragment(b"hello wyrd"),
        fragment_with_extension(b"extension", b"hello wyrd"),
    ] {
        let short = decode(&whole[..whole.len() - 1]).unwrap_err();
        assert_eq!(short.variant_name(), "TruncatedPayload");

        let mut corrupt = whole.clone();
        *corrupt.last_mut().unwrap() ^= 0xff;
        let corrupt = decode(&corrupt).unwrap_err();
        assert_eq!(corrupt.variant_name(), "PayloadChecksumMismatch");
    }
}
