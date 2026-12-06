use super::*;
use crate::sigv4::signing_key_for;

/// Build the streaming context for AWS's published streaming example.
/// <https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html>
fn aws_example_ctx() -> StreamingContext {
    StreamingContext {
        seed_signature: "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
            .to_string(),
        signing_key: signing_key_for(
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "20130524",
            "us-east-1",
            "s3",
        ),
        date_time: "20130524T000000Z".to_string(),
        scope: "20130524/us-east-1/s3/aws4_request".to_string(),
        signed: true,
        trailer: None,
        decoded_content_length: None,
    }
}

/// Known-answer test against AWS's **published** chunked-upload worked example — the
/// independent oracle proving the chunk-signing algorithm is AWS-correct, not merely
/// self-consistent with the decoder. AWS documents these exact chunk signatures for a
/// 66560-byte object of `a`s split as 64 KiB + 1 KiB + a 0-byte terminator, seeded from
/// signature `4f232c43…`.
#[test]
fn aws_published_streaming_example() {
    let ctx = aws_example_ctx();

    let chunk1 = vec![b'a'; 65536];
    let sig1 = sign_chunk(&ctx, &ctx.seed_signature, &chunk1);
    assert_eq!(
        sig1,
        "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"
    );

    let chunk2 = vec![b'a'; 1024];
    let sig2 = sign_chunk(&ctx, &sig1, &chunk2);
    assert_eq!(
        sig2,
        "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"
    );

    // The terminating zero-length chunk, chained off chunk 2.
    let sig3 = sign_chunk(&ctx, &sig2, b"");
    assert_eq!(
        sig3,
        "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"
    );
}

/// Frame `chunks` as a signed `aws-chunked` body (what a real SDK puts on the wire),
/// chaining each chunk's signature off the seed exactly as [`sign_chunk`] / the decoder do.
fn frame_signed(ctx: &StreamingContext, chunks: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev = ctx.seed_signature.clone();
    // The data chunks followed by the terminating zero-length chunk.
    let mut all: Vec<&[u8]> = chunks.to_vec();
    all.push(&[]);
    for data in all {
        let sig = sign_chunk(ctx, &prev, data);
        out.extend_from_slice(format!("{:x};chunk-signature={sig}\r\n", data.len()).as_bytes());
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
        prev = sig;
    }
    out
}

/// Drive the async decoder over an in-memory framed body split into arbitrary transport
/// pieces, and collect the decoded object bytes.
async fn decode_to_vec(framed: Vec<u8>, piece: usize, ctx: StreamingContext) -> Result<Vec<u8>> {
    let pieces: Vec<Result<Bytes>> = framed
        .chunks(piece.max(1))
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    let source = futures_util::stream::iter(pieces);
    let mut out = Vec::new();
    let mut decoded = decode(Box::pin(source), ctx);
    while let Some(item) = decoded.next().await {
        out.extend_from_slice(&item?);
    }
    Ok(out)
}

#[tokio::test]
async fn decodes_a_signed_chunked_body_byte_identically() {
    let ctx = aws_example_ctx();
    let object: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
    // Frame it in three data chunks of uneven size + the terminator.
    let framed = frame_signed(
        &ctx,
        &[&object[..2048], &object[2048..4096], &object[4096..]],
    );

    // Feed it through the decoder at several transport-piece granularities (a chunk may
    // span pieces, or several may share one) — all must recover the object exactly.
    for piece in [1usize, 7, 64, 512, framed.len()] {
        let decoded = decode_to_vec(framed.clone(), piece, ctx.clone())
            .await
            .expect("a well-signed body decodes");
        assert_eq!(decoded, object, "piece size {piece}");
    }
}

/// #671: the plain `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` form is held to its declared
/// `x-amz-decoded-content-length` too. The exact length decodes; a body that runs past it
/// is refused at the chunk that would pass it, with no byte of that chunk forwarded; a
/// body that ends short is refused at the terminating chunk.
#[tokio::test]
async fn the_plain_form_is_held_to_its_declared_length_while_it_streams() {
    let object = vec![b'd'; 300];
    let chunks: [&[u8]; 3] = [&object[..100], &object[100..200], &object[200..]];

    let mut exact = aws_example_ctx();
    exact.decoded_content_length = Some(300);
    let framed = frame_signed(&exact, &chunks);
    let decoded = decode_to_vec(framed, 64, exact)
        .await
        .expect("a body of exactly its declared length decodes");
    assert_eq!(decoded, object);

    // Declared 150, streamed 300: the second chunk (100 + 100 > 150) is refused on its
    // header, so only the first chunk's 100 bytes ever reach the write path.
    let mut long = aws_example_ctx();
    long.decoded_content_length = Some(150);
    let framed = frame_signed(&long, &chunks);
    let pieces: Vec<Result<Bytes>> = framed
        .chunks(64)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    let mut decoded = decode(Box::pin(futures_util::stream::iter(pieces)), long);
    let mut forwarded = 0usize;
    let err = loop {
        match decoded.next().await {
            Some(Ok(bytes)) => forwarded += bytes.len(),
            Some(Err(err)) => break err,
            None => panic!("a body longer than its declared length must be refused"),
        }
    };
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
    assert_eq!(
        forwarded, 100,
        "no byte of the chunk that passes the declared length may be forwarded"
    );

    let mut short = aws_example_ctx();
    short.decoded_content_length = Some(301);
    let framed = frame_signed(&short, &chunks);
    let err = decode_to_vec(framed, 64, short)
        .await
        .expect_err("a body shorter than its declared length must be refused");
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
}

#[tokio::test]
async fn a_tampered_chunk_is_refused_fail_closed() {
    let ctx = aws_example_ctx();
    let object = vec![b'z'; 1000];
    let mut framed = frame_signed(&ctx, &[&object]);
    // Flip a byte of the FIRST chunk's data: its signature no longer verifies.
    let tamper_at = framed
        .windows(2)
        .position(|w| w == b"\r\n")
        .expect("first header")
        + 2;
    framed[tamper_at] ^= 0xff;

    let err = decode_to_vec(framed, 512, ctx)
        .await
        .expect_err("a tampered chunk must be refused");
    let streaming = err
        .downcast_ref::<StreamingError>()
        .expect("a streaming error");
    assert_eq!(
        *streaming,
        StreamingError::ChunkSignature,
        "a body the credential holder did not sign is refused fail-closed"
    );
}

/// Issue #364 carry-forward, iter-6 item 2 (fail-open in streaming): a chunk header that
/// declares a size beyond [`MAX_CHUNK_SIZE`] must be refused **on the declared size**,
/// before its body is buffered — a framing error (→ 400), not a read-to-EOF nor a huge
/// allocation. The header alone (no body) is enough to reject: RED before the bound
/// existed (the decoder would try to `fill()` toward the declared size and fail late with
/// "body ended mid-chunk"); GREEN once the declared size is bounded up front.
#[tokio::test]
async fn an_oversized_chunk_header_is_refused_on_the_declared_size() {
    let ctx = aws_example_ctx();
    // Declare one byte over the cap; send no body at all.
    let framed = format!(
        "{:x};chunk-signature={}\r\n",
        MAX_CHUNK_SIZE + 1,
        "0".repeat(64)
    )
    .into_bytes();
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("an over-cap chunk must be refused");
    match err.downcast_ref::<StreamingError>() {
        Some(StreamingError::Framing(what)) => assert!(
            what.contains("exceeds"),
            "must be refused on the declared size bound, not read to EOF: {what}"
        ),
        other => panic!("expected a framing error citing the size bound, got {other:?}"),
    }
}

/// A malformed chunk header (a non-hexadecimal size) is refused with a framing error
/// (→ 400), never hung on or silently accepted (issue #364 carry-forward, iter-6 item 2:
/// "malformed … chunk header must return 400").
#[tokio::test]
async fn a_malformed_chunk_header_is_refused() {
    let ctx = aws_example_ctx();
    let framed = b"zzzz;chunk-signature=deadbeef\r\nignored".to_vec();
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("a non-hex size line must be refused");
    assert!(
        matches!(
            err.downcast_ref::<StreamingError>(),
            Some(StreamingError::Framing(_))
        ),
        "a malformed chunk header is a framing error (400), not a panic or a silent accept"
    );
}

// ---- issue #505: `-TRAILER` framing (checksum-trailer) tests ----

/// AWS's published trailing-header (checksum-trailer) chunked-signing worked example —
/// from AWS's OWN open-source SigV4 streaming conformance suite (`aws-c-auth`,
/// `tests/test_chunked_signing.c`, `sigv4_trailing_headers_signing_test`), which chains
/// off exactly the SAME credentials/date/scope AND the SAME seed + chunk signatures
/// [`aws_published_streaming_example`] pins above: three trailer headers `first:1st`,
/// `second:2nd`, `third:3rd`, the trailer signature chained off the terminating
/// zero-length chunk's own signature (`b6c6ea8a…`, `sig3` above). The independent oracle
/// proving [`sign_trailer`] is AWS-correct, not merely self-consistent with the decoder
/// that also calls it.
#[test]
fn aws_published_trailing_headers_example() {
    let ctx = aws_example_ctx();
    let final_chunk_signature = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9";
    let canonical_trailer_headers = "first:1st\nsecond:2nd\nthird:3rd\n";
    let trailer_signature = sign_trailer(&ctx, final_chunk_signature, canonical_trailer_headers);
    assert_eq!(
        trailer_signature,
        "df5735bd9f3295cd9386572292562fefc93ba94e80a0a1ddcbd652c4e0a75e6c"
    );
}

/// [`aws_example_ctx`], but declaring a `-TRAILER` framing's trailer — `signed` picks
/// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` (`true`) vs
/// `STREAMING-UNSIGNED-PAYLOAD-TRAILER` (`false`).
fn aws_example_ctx_with_trailer(
    signed: bool,
    name: &str,
    algorithm: checksum::ChecksumAlgorithm,
) -> StreamingContext {
    StreamingContext {
        signed,
        trailer: Some(TrailerDeclaration {
            name: name.to_string(),
            algorithm,
        }),
        ..aws_example_ctx()
    }
}

/// Standard base64 (RFC 4648, `+`/`/`, `=`-padded) — independent of
/// [`checksum::base64_decode`] (this is an ENCODER, the production module has no
/// encoder), used only to build test wire bytes.
fn test_base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Frame `chunks` + a ONE-header checksum trailer as a real SDK checksum-trailer PUT
/// would: data chunks (signed per `ctx.signed`), the terminating zero-length chunk
/// (`0[;chunk-signature=…]\r\n`) directly followed by `<trailer_name>:<trailer_value>\r\n`
/// and, for a signed `ctx`, a computed `x-amz-trailer-signature:…\r\n`, closed by the
/// blank-line terminator.
fn frame_trailer_body(
    ctx: &StreamingContext,
    chunks: &[&[u8]],
    trailer_name: &str,
    trailer_value: &str,
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev = ctx.seed_signature.clone();
    for data in chunks {
        if ctx.signed {
            let sig = sign_chunk(ctx, &prev, data);
            out.extend_from_slice(format!("{:x};chunk-signature={sig}\r\n", data.len()).as_bytes());
            prev = sig;
        } else {
            out.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
        }
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
    }
    if ctx.signed {
        prev = sign_chunk(ctx, &prev, b"");
        out.extend_from_slice(format!("0;chunk-signature={prev}\r\n").as_bytes());
    } else {
        out.extend_from_slice(b"0\r\n");
    }
    out.extend_from_slice(format!("{trailer_name}:{trailer_value}\r\n").as_bytes());
    if ctx.signed {
        let canonical = format!("{trailer_name}:{trailer_value}\n");
        let trailer_sig = sign_trailer(ctx, &prev, &canonical);
        out.extend_from_slice(format!("x-amz-trailer-signature:{trailer_sig}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out
}

#[tokio::test]
async fn decodes_an_unsigned_trailer_body_and_validates_the_checksum() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let framed = frame_trailer_body(
        &ctx,
        &[&object[..1500], &object[1500..]],
        "x-amz-checksum-crc32",
        &checksum_b64,
    );
    for piece in [1usize, 97, 512, framed.len()] {
        let decoded = decode_to_vec(framed.clone(), piece, ctx.clone())
            .await
            .expect("a well-formed unsigned trailer body decodes");
        assert_eq!(decoded, object, "piece size {piece}");
    }
}

#[tokio::test]
async fn decodes_a_signed_trailer_body_with_a_valid_trailer_signature() {
    let ctx = aws_example_ctx_with_trailer(
        true,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'q'; 2000];
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let framed = frame_trailer_body(
        &ctx,
        &[&object[..1000], &object[1000..]],
        "x-amz-checksum-crc32",
        &checksum_b64,
    );
    let decoded = decode_to_vec(framed, 333, ctx)
        .await
        .expect("a well-signed trailer body with a valid trailer signature decodes");
    assert_eq!(decoded, object);
}

/// The signed trailer signature itself is fail-closed: tampering the checksum VALUE
/// (part of what the trailer signature covers) without re-signing must be refused as an
/// auth failure, not a checksum mismatch.
#[tokio::test]
async fn a_signed_trailer_whose_signature_does_not_verify_is_refused_fail_closed() {
    let ctx = aws_example_ctx_with_trailer(
        true,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'q'; 500];
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let mut framed = frame_trailer_body(&ctx, &[&object], "x-amz-checksum-crc32", &checksum_b64);
    // Flip a byte of the trailer signature's own hex digits: it no longer verifies.
    let needle = b"x-amz-trailer-signature:";
    let sig_at = framed
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("trailer signature line")
        + needle.len();
    framed[sig_at] = if framed[sig_at] == b'0' { b'1' } else { b'0' };

    let err = decode_to_vec(framed, 128, ctx)
        .await
        .expect_err("a forged trailer signature must be refused");
    assert_eq!(
        err.downcast_ref::<StreamingError>(),
        Some(&StreamingError::ChunkSignature),
        "a trailer that was not signed by the credential holder is refused fail-closed"
    );
}

/// Issue #505's invariant: a declared checksum trailer that does not match what was
/// ACTUALLY streamed is refused (never consumed-and-trusted). The unsigned variant has
/// no trailer signature to catch this first, so it isolates the checksum-comparison
/// path specifically.
#[tokio::test]
async fn a_tampered_trailer_checksum_is_refused_fail_closed() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 500];
    // A checksum for bytes OTHER than what is actually streamed.
    let wrong_checksum_b64 = test_base64_encode(&[0u8; 4]);
    let framed = frame_trailer_body(
        &ctx,
        &[&object],
        "x-amz-checksum-crc32",
        &wrong_checksum_b64,
    );
    let err = decode_to_vec(framed, 128, ctx)
        .await
        .expect_err("a declared checksum that does not match the streamed body must be refused");
    assert_eq!(
        err.downcast_ref::<StreamingError>(),
        Some(&StreamingError::ChecksumMismatch)
    );
}

/// A trailer name on the wire other than the one declared in `x-amz-trailer` is refused
/// (400) — never silently consumed under the declared name, never silently ignored.
#[tokio::test]
async fn an_undeclared_trailer_name_is_refused() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 100];
    let mut framed = format!("{:x}\r\n", object.len()).into_bytes();
    framed.extend_from_slice(&object);
    framed.extend_from_slice(b"\r\n0\r\nx-amz-checksum-crc32c:AAAAAA==\r\n\r\n");
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("an undeclared trailer name must be refused");
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
}

/// A declared checksum value that is not valid base64 is refused (400), never
/// half-parsed.
#[tokio::test]
async fn a_non_base64_trailer_checksum_is_refused() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 100];
    let framed = frame_trailer_body(
        &ctx,
        &[&object],
        "x-amz-checksum-crc32",
        "not valid base64!!",
    );
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("a malformed base64 checksum must be refused");
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
}

/// Bytes left over after the trailer block's closing blank line are refused (400), not
/// silently dropped — the "garbage after the trailer block" edge (brief #505).
#[tokio::test]
async fn garbage_after_the_trailer_block_is_refused() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 100];
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let mut framed = frame_trailer_body(&ctx, &[&object], "x-amz-checksum-crc32", &checksum_b64);
    framed.extend_from_slice(b"GARBAGE-AFTER-THE-TRAILER-BLOCK");
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("bytes after the trailer block must be refused");
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
}

/// A single trailer line larger than [`MAX_TRAILER_SIZE`] whose CRLF arrives in the
/// SAME transport frame is refused BEFORE the line is buffered out: the bound must
/// bind on the line's own size, not only on a still-CRLF-less buffer — delivering
/// the whole body in one frame used to bypass the check entirely (PR #595 review).
#[tokio::test]
async fn an_oversized_trailer_line_with_its_crlf_already_buffered_is_refused() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 100];
    let mut framed = format!("{:x}\r\n", object.len()).into_bytes();
    framed.extend_from_slice(&object);
    framed.extend_from_slice(b"\r\n0\r\nx-amz-checksum-crc32:");
    framed.extend_from_slice(&vec![b'A'; MAX_TRAILER_SIZE]);
    framed.extend_from_slice(b"\r\n\r\n");
    let whole = framed.len();
    let err = decode_to_vec(framed, whole, ctx)
        .await
        .expect_err("an oversized trailer line in one frame must be refused");
    match err.downcast_ref::<StreamingError>() {
        Some(StreamingError::Framing(what)) => {
            assert!(
                what.contains("bound"),
                "expected the size bound, got: {what}"
            )
        }
        other => panic!("expected a Framing error, got {other:?}"),
    }
}

/// Trailer lines that each fit under [`MAX_TRAILER_SIZE`] but exceed it in AGGREGATE
/// are refused — the bound is cumulative over the whole section, not per line, so a
/// client cannot stream an unbounded section as a sequence of under-bound lines
/// (PR #595 review). The bound trips in the reader, before the junk line could fail
/// any later semantic check.
#[tokio::test]
async fn trailer_lines_exceeding_the_bound_in_aggregate_are_refused() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object = vec![b'z'; 100];
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let mut framed = format!("{:x}\r\n", object.len()).into_bytes();
    framed.extend_from_slice(&object);
    framed.extend_from_slice(b"\r\n0\r\n");
    framed.extend_from_slice(format!("x-amz-checksum-crc32:{checksum_b64}\r\n").as_bytes());
    // Under the bound on its own; over it together with the line above.
    framed.extend_from_slice(&vec![b'A'; MAX_TRAILER_SIZE - 20]);
    framed.extend_from_slice(b"\r\n\r\n");
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("an over-bound trailer section must be refused in aggregate");
    match err.downcast_ref::<StreamingError>() {
        Some(StreamingError::Framing(what)) => {
            assert!(
                what.contains("bound"),
                "expected the size bound, got: {what}"
            )
        }
        other => panic!("expected a Framing error, got {other:?}"),
    }
}

/// Transport framing is independent of `aws-chunked` framing: a client/proxy may
/// coalesce a legitimate multi-chunk upload — larger than the parser buffer's own
/// bound — into ONE transport frame. The decoder must parse it incrementally from
/// the retained tail ([`Decoder::pending`]) rather than refuse it (PR #595 review).
#[tokio::test]
async fn a_coalesced_frame_larger_than_the_buffer_bound_still_decodes() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    let object: Vec<u8> = (0..MAX_BUF_SIZE + MAX_CHUNK_SIZE)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let chunks: Vec<&[u8]> = object.chunks(MAX_CHUNK_SIZE).collect();
    let framed = frame_trailer_body(&ctx, &chunks, "x-amz-checksum-crc32", &checksum_b64);
    assert!(framed.len() > MAX_BUF_SIZE, "the frame must exceed the cap");
    let whole = framed.len();
    let decoded = decode_to_vec(framed, whole, ctx)
        .await
        .expect("a coalesced multi-chunk frame larger than the buffer bound decodes");
    assert_eq!(decoded, object);
}

/// The whole-buffer backstop ([`MAX_BUF_SIZE`]): a chunk-header line that never sends
/// its CRLF is refused when the rolling buffer would exceed the cap — it must not grow
/// in whatever amount the transport keeps delivering (PR #595 review; issue #364
/// carry-forward, iter-6 item 2).
#[tokio::test]
async fn an_endless_header_line_is_refused_at_the_buffer_bound() {
    let ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    // No CRLF anywhere: the header-line loop keeps filling until the cap trips.
    let framed = vec![b'f'; MAX_BUF_SIZE + 1024];
    let err = decode_to_vec(framed, 1024 * 1024, ctx)
        .await
        .expect_err("an endless header line must be refused at the buffer bound");
    match err.downcast_ref::<StreamingError>() {
        Some(StreamingError::Framing(what)) => {
            assert!(
                what.contains("bound"),
                "expected the buffer bound, got: {what}"
            )
        }
        other => panic!("expected a Framing error, got {other:?}"),
    }
}

/// A declared `x-amz-decoded-content-length` that does not match the actually-decoded
/// byte count is refused (400).
#[tokio::test]
async fn a_decoded_content_length_mismatch_is_refused() {
    let mut ctx = aws_example_ctx_with_trailer(
        false,
        "x-amz-checksum-crc32",
        checksum::ChecksumAlgorithm::Crc32,
    );
    ctx.decoded_content_length = Some(9999);
    let object = vec![b'z'; 100];
    let mut running = checksum::RunningChecksum::new(checksum::ChecksumAlgorithm::Crc32);
    running.update(&object);
    let checksum_b64 = test_base64_encode(&running.finalize());
    let framed = frame_trailer_body(&ctx, &[&object], "x-amz-checksum-crc32", &checksum_b64);
    let err = decode_to_vec(framed, 64, ctx)
        .await
        .expect_err("a decoded-content-length mismatch must be refused");
    assert!(matches!(
        err.downcast_ref::<StreamingError>(),
        Some(StreamingError::Framing(_))
    ));
}
