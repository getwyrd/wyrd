use super::*;

/// AWS SigV4 test suite, `get-vanilla`: a fixed request signs to a **published**
/// signature. Pins the whole chain to AWS's reference answer.
/// <https://docs.aws.amazon.com/general/latest/gr/signature-v4-test-suite.html>
#[test]
fn sigv4_get_vanilla_known_answer() {
    let empty_payload = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let headers = [
        ("host".to_string(), "example.amazonaws.com".to_string()),
        ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
    ];
    let canonical = canonical_request("GET", "/", "", &headers, "host;x-amz-date", empty_payload);
    let signature = derive_signature(
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        "20150830",
        "us-east-1",
        "service",
        "20150830T123600Z",
        &canonical,
    );
    assert_eq!(
        signature,
        "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
    );
}

/// AWS docs worked example (GET with a **query string**), the canonical independent
/// oracle for canonicalization + sorting. The query is fed **out of order**
/// (`Version=…&Action=…`); [`canonical_query`] must sort it to
/// `Action=ListUsers&Version=2010-05-08` for the signature to match AWS's published
/// value `5d672d79…`. This is what proves the verifier is AWS-correct — not merely
/// self-consistent with `sign` — for real SDK requests that carry query parameters.
/// <https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html>
#[test]
fn sigv4_aws_docs_example_sorts_query() {
    let sorted = canonical_query("Version=2010-05-08&Action=ListUsers");
    assert_eq!(sorted, "Action=ListUsers&Version=2010-05-08");

    let empty_payload = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let headers = [
        (
            "content-type".to_string(),
            "application/x-www-form-urlencoded; charset=utf-8".to_string(),
        ),
        ("host".to_string(), "iam.amazonaws.com".to_string()),
        ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
    ];
    let canonical = canonical_request(
        "GET",
        "/",
        &sorted,
        &headers,
        "content-type;host;x-amz-date",
        empty_payload,
    );
    let signature = derive_signature(
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        "20150830",
        "us-east-1",
        "iam",
        "20150830T123600Z",
        &canonical,
    );
    assert_eq!(
        signature,
        "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
    );
}

#[test]
fn trim_all_folds_internal_whitespace_but_keeps_quoted() {
    // Leading/trailing stripped; internal runs collapse to one space.
    assert_eq!(trim_all("  a   b\tc  "), "a b c");
    assert_eq!(trim_all("plain"), "plain");
    // Whitespace inside a quoted section is preserved verbatim (SigV4 rule).
    assert_eq!(trim_all(r#"a "x   y" b"#), r#"a "x   y" b"#);
}

#[test]
fn uri_encode_follows_rfc3986() {
    assert_eq!(uri_encode("azAZ09-_.~", false), "azAZ09-_.~");
    assert_eq!(uri_encode("a b", false), "a%20b");
    assert_eq!(uri_encode("a/b", false), "a/b");
    assert_eq!(uri_encode("a/b", true), "a%2Fb");
    assert_eq!(uri_encode("k=v&x", true), "k%3Dv%26x");
}

#[test]
fn canonical_query_encodes_and_sorts() {
    // Values needing encoding, fed out of order: normalized + sorted.
    assert_eq!(
        canonical_query("b=hello world&a=x/y"),
        "a=x%2Fy&b=hello%20world"
    );
    // A value-less parameter becomes `name=`.
    assert_eq!(canonical_query("prefix"), "prefix=");
    assert_eq!(canonical_query(""), "");
}

#[test]
fn amz_date_round_trips_through_unix_seconds() {
    // 2015-08-30T12:36:00Z is 1440938160 seconds since the epoch.
    assert_eq!(parse_amz_date("20150830T123600Z"), Some(1_440_938_160));
    let t = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
    assert_eq!(format_amz_date(t), "20150830T123600Z");
    assert_eq!(parse_amz_date("not-a-date"), None);
}

#[test]
fn verify_rejects_a_stale_signature() {
    let creds = Credentials {
        access_key_id: "AKIDEXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
    };
    let amz_date = "20150830T123600Z";
    let host = "example.amazonaws.com";
    let signed = sign(
        "GET",
        "/",
        "",
        host,
        amz_date,
        b"",
        &creds,
        "us-east-1",
        "s3",
    );
    let mut headers = HeaderMap::new();
    headers.insert("host", host.parse().unwrap());
    headers.insert("authorization", signed.authorization.parse().unwrap());
    headers.insert("x-amz-date", signed.amz_date.parse().unwrap());
    headers.insert(
        "x-amz-content-sha256",
        signed.content_sha256.parse().unwrap(),
    );

    // Fresh (clock == signing time): accepted.
    let fresh = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
    assert!(verify(
        "GET",
        "/",
        "",
        &headers,
        std::slice::from_ref(&creds),
        "us-east-1",
        "s3",
        fresh,
    )
    .is_ok());

    // An hour later: outside the 15-minute window → refused as skew/replay.
    let stale = fresh + Duration::from_secs(3600);
    assert_eq!(
        verify("GET", "/", "", &headers, &[creds], "us-east-1", "s3", stale,),
        Err(AuthError::Skewed)
    );
}

#[test]
fn parse_authorization_rejects_wrong_scheme() {
    assert!(matches!(
        parse_authorization("Basic abc"),
        Err(AuthError::Malformed(_))
    ));
}

/// An `aws-chunked` streaming upload authenticates on its seed signature (the canonical
/// request uses the `STREAMING-…-PAYLOAD` literal as the payload hash) and must be
/// classified as a **signed** [`PayloadHash::Streaming`] carrying the seed signature and
/// scope the chunk decoder chains from, so the handler can decode + verify the chunked
/// body a stock SDK sends rather than 501-ing (issue #364 carry-forward, real-SDK
/// break 2 / streaming interop).
#[test]
fn verify_classifies_aws_chunked_streaming_payload() {
    let creds = Credentials {
        access_key_id: "AKIDEXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
    };
    let streaming = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
    let amz_date = "20150830T123600Z";
    let host = "example.amazonaws.com";
    // Sign a canonical request whose payload hash is the streaming sentinel (the seed
    // signature AWS's SDK computes for a chunked upload).
    let headers_sig = [
        ("host".to_string(), host.to_string()),
        ("x-amz-content-sha256".to_string(), streaming.to_string()),
        ("x-amz-date".to_string(), amz_date.to_string()),
    ];
    let canonical = canonical_request(
        "PUT",
        "/bucket/key",
        "",
        &headers_sig,
        "host;x-amz-content-sha256;x-amz-date",
        streaming,
    );
    let signature = derive_signature(
        &creds.secret_access_key,
        "20150830",
        "us-east-1",
        "s3",
        amz_date,
        &canonical,
    );
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/20150830/us-east-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}",
        creds.access_key_id
    );
    let mut headers = HeaderMap::new();
    headers.insert("host", host.parse().unwrap());
    headers.insert("authorization", authorization.parse().unwrap());
    headers.insert("x-amz-date", amz_date.parse().unwrap());
    headers.insert("x-amz-content-sha256", streaming.parse().unwrap());

    let fresh = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
    let payload = verify(
        "PUT",
        "/bucket/key",
        "",
        &headers,
        std::slice::from_ref(&creds),
        "us-east-1",
        "s3",
        fresh,
    )
    .expect("a well-formed streaming seed authenticates");
    let PayloadHash::Streaming(ctx) = payload else {
        panic!("streaming sentinel must classify as PayloadHash::Streaming");
    };
    // Signed variant, and the seed signature carried forward is the verified
    // Authorization signature (the head of the per-chunk chain).
    assert!(ctx.signed, "…-PAYLOAD (not -UNSIGNED-) chunks are signed");
    assert_eq!(ctx.seed_signature, signature);
    assert_eq!(ctx.scope, "20150830/us-east-1/s3/aws4_request");
    assert_eq!(ctx.date_time, amz_date);
    // The plain, no-trailer sentinel carries no trailer declaration.
    assert_eq!(ctx.trailer, None);
    // The signing key matches the SigV4 ladder for these credentials/scope.
    assert_eq!(
        ctx.signing_key,
        signing_key(&creds.secret_access_key, "20150830", "us-east-1", "s3")
    );
}

/// Sign a request over an arbitrary `x-amz-content-sha256` claim and run it through
/// [`verify`] with a fresh clock, returning the classification (or the refusal).
fn verify_with_claim(claim: &str) -> Result<PayloadHash, AuthError> {
    verify_with_claim_and_headers(claim, &[])
}

/// As [`verify_with_claim`], but with additional (unsigned — the trailer-declaration
/// headers, like `x-amz-content-sha256` itself, need not be in `SignedHeaders` to be
/// read here) headers on the request — what a `-TRAILER` sentinel needs
/// (`x-amz-trailer`, optionally `x-amz-decoded-content-length`).
fn verify_with_claim_and_headers(
    claim: &str,
    extra_headers: &[(&str, &str)],
) -> Result<PayloadHash, AuthError> {
    let creds = Credentials {
        access_key_id: "AKIDEXAMPLE".to_string(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
    };
    let amz_date = "20150830T123600Z";
    let host = "example.amazonaws.com";
    let signed = sign_with_payload_hash(
        "PUT",
        "/bucket/key",
        "",
        host,
        amz_date,
        claim,
        &creds,
        "us-east-1",
        "s3",
    );
    let mut headers = HeaderMap::new();
    headers.insert("host", host.parse().unwrap());
    headers.insert("authorization", signed.authorization.parse().unwrap());
    headers.insert("x-amz-date", signed.amz_date.parse().unwrap());
    headers.insert("x-amz-content-sha256", claim.parse().unwrap());
    for (name, value) in extra_headers {
        headers.insert(
            axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    let fresh = UNIX_EPOCH + Duration::from_secs(1_440_938_160);
    verify(
        "PUT",
        "/bucket/key",
        "",
        &headers,
        std::slice::from_ref(&creds),
        "us-east-1",
        "s3",
        fresh,
    )
}

/// Issue #364 carry-forward, iter-6 item 3 ("no half-accept"): the classification is a
/// CLOSED set. A well-signed request whose `x-amz-content-sha256` is a streaming-looking
/// sentinel the decoder does not support — or a bogus non-hex claim — is refused
/// **cleanly** (`Malformed`), not half-accepted as a framing the pipeline cannot verify.
/// The three real `aws-chunked` sentinels and a literal hex digest still classify.
#[test]
fn verify_rejects_unsupported_content_sha256_sentinels() {
    // Unknown STREAMING-* framings: refused cleanly (were half-accepted before).
    assert!(matches!(
        verify_with_claim("STREAMING-AWS4-HMAC-SHA256-FUTURE"),
        Err(AuthError::Malformed(_))
    ));
    assert!(matches!(
        verify_with_claim("STREAMING-SOMETHING-ELSE"),
        Err(AuthError::Malformed(_))
    ));
    // A non-hex, non-sentinel claim is not silently treated as a signed hash.
    assert!(matches!(
        verify_with_claim("not-a-real-hash"),
        Err(AuthError::Malformed(_))
    ));

    // The supported set still classifies correctly.
    assert!(matches!(
        verify_with_claim("UNSIGNED-PAYLOAD"),
        Ok(PayloadHash::Unsigned)
    ));
    assert!(matches!(
        verify_with_claim("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        Ok(PayloadHash::Streaming(StreamingContext {
            signed: true,
            ..
        }))
    ));
    // A literal 64-char hex digest is a signed single-shot payload.
    let hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert!(matches!(
        verify_with_claim(hex),
        Ok(PayloadHash::Signed(h)) if h == hex
    ));
}

/// Issue #505: the decoder now fully consumes and validates the `-TRAILER` framings'
/// trailer section, so `verify` no longer half-accepts-by-refusing them — a
/// well-formed `-TRAILER` sentinel that ALSO declares its trailer (`x-amz-trailer`) now
/// classifies as `PayloadHash::Streaming` carrying the parsed [`TrailerDeclaration`],
/// flipping the former iter-6 blanket refusal (`sigv4.rs` pre-#505) into acceptance for
/// a request the decoder can now fully de-frame and verify.
#[test]
fn verify_admits_the_trailer_sentinels_with_a_declared_trailer() {
    let payload = verify_with_claim_and_headers(
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        &[("x-amz-trailer", "x-amz-checksum-crc32")],
    )
    .expect("a signed -TRAILER sentinel with a declared, supported trailer authenticates");
    let PayloadHash::Streaming(ctx) = payload else {
        panic!("a -TRAILER sentinel must still classify as PayloadHash::Streaming");
    };
    assert!(ctx.signed, "…-PAYLOAD-TRAILER chunks are signed");
    assert_eq!(
        ctx.trailer,
        Some(TrailerDeclaration {
            name: "x-amz-checksum-crc32".to_string(),
            algorithm: ChecksumAlgorithm::Crc32,
        })
    );
    assert_eq!(ctx.decoded_content_length, None);

    let payload = verify_with_claim_and_headers(
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        &[
            ("x-amz-trailer", "x-amz-checksum-crc32c"),
            ("x-amz-decoded-content-length", "42"),
        ],
    )
    .expect("an unsigned -TRAILER sentinel with a declared, supported trailer authenticates");
    let PayloadHash::Streaming(ctx) = payload else {
        panic!("a -TRAILER sentinel must still classify as PayloadHash::Streaming");
    };
    assert!(!ctx.signed, "…-UNSIGNED-… chunks are not per-chunk signed");
    assert_eq!(
        ctx.trailer,
        Some(TrailerDeclaration {
            name: "x-amz-checksum-crc32c".to_string(),
            algorithm: ChecksumAlgorithm::Crc32c,
        })
    );
    assert_eq!(ctx.decoded_content_length, Some(42));

    // #1458: the trailer stock aws-cli v2 declares, in both framings.
    for sentinel in [
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
    ] {
        let payload = verify_with_claim_and_headers(
            sentinel,
            &[("x-amz-trailer", "x-amz-checksum-crc64nvme")],
        )
        .expect("a declared crc64nvme trailer authenticates");
        let PayloadHash::Streaming(ctx) = payload else {
            panic!("a -TRAILER sentinel must classify as PayloadHash::Streaming");
        };
        assert_eq!(
            ctx.trailer,
            Some(TrailerDeclaration {
                name: "x-amz-checksum-crc64nvme".to_string(),
                algorithm: ChecksumAlgorithm::Crc64Nvme,
            })
        );
    }
}

/// #671: `x-amz-decoded-content-length` is read for the plain
/// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` form too (it was read only for `-TRAILER`), and a
/// value that is not a plain run of digits — a `+` sign `u64::from_str` would take,
/// whitespace, a value past `u64` — is refused before any body is read.
#[test]
fn verify_reads_the_decoded_length_for_every_streaming_variant() {
    let payload = verify_with_claim_and_headers(
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        &[("x-amz-decoded-content-length", "1265")],
    )
    .expect("a plain streaming upload with a decoded length authenticates");
    let PayloadHash::Streaming(ctx) = payload else {
        panic!("the plain streaming sentinel must classify as PayloadHash::Streaming");
    };
    assert_eq!(ctx.decoded_content_length, Some(1265));

    for bad in ["+5", "-5", " 5", "5a", "", "18446744073709551616"] {
        assert!(
            matches!(
                verify_with_claim_and_headers(
                    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                    &[("x-amz-decoded-content-length", bad)],
                ),
                Err(AuthError::Malformed(_))
            ),
            "decoded length {bad:?} must be refused"
        );
    }
}

/// The `-TRAILER` admission stays fail-closed on its OWN declaration (issue #505: "the
/// trailer-mode DECLARATION headers are part of the contract, not decoration") — a
/// `-TRAILER` sentinel with no `x-amz-trailer` at all, or one naming a checksum this
/// gateway cannot verify (`x-amz-checksum-sha1`), is refused
/// **before any body is read**, never half-accepted.
#[test]
fn verify_rejects_an_unverifiable_trailer_declaration() {
    assert!(matches!(
        verify_with_claim("STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"),
        Err(AuthError::Malformed(_))
    ));
    assert!(matches!(
        verify_with_claim_and_headers(
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            &[("x-amz-trailer", "x-amz-checksum-sha1")],
        ),
        Err(AuthError::Malformed(_))
    ));
    assert!(matches!(
        verify_with_claim_and_headers(
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            &[(
                "x-amz-trailer",
                "x-amz-checksum-crc32,x-amz-checksum-sha256"
            )],
        ),
        Err(AuthError::Malformed(_))
    ));
}
