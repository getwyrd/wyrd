use super::*;

#[test]
fn split_bucket_key_parses_object_paths() {
    assert_eq!(split_bucket_key("/bucket/key"), Some(("bucket", "key")));
    assert_eq!(
        split_bucket_key("/bucket/nested/key"),
        Some(("bucket", "nested/key"))
    );
    assert_eq!(split_bucket_key("/bucket/"), None);
    assert_eq!(split_bucket_key("/bucket"), None);
    assert_eq!(split_bucket_key("/"), None);
}

/// Bulk `DeleteObjects` must land in the `delete` RED series, not `other`. It is a POST on the
/// wire, so a method-only label pooled it with unsupported methods and left delete dashboards
/// and alerts blind to the one path that removes up to 1000 objects per request (PR #612
/// review). The label must track the route's own interception predicate — bucket-scoped path
/// AND a bare `?delete` — so it never claims a request the bulk handler did not take.
#[test]
fn op_label_attributes_bulk_delete_to_the_delete_series() {
    // The bulk-delete route: a bucket-scoped POST carrying a bare `?delete`.
    assert_eq!(op_label(&Method::POST, "/bucket", "delete"), "delete");
    assert_eq!(op_label(&Method::POST, "/bucket/", "delete"), "delete");
    // The marker in any spelling that signs as `delete` takes the same route (issue #667).
    assert_eq!(op_label(&Method::POST, "/bucket", "d%65lete"), "delete");
    // Ordinary methods keep their method-derived label.
    assert_eq!(op_label(&Method::GET, "/bucket/key", ""), "get");
    assert_eq!(op_label(&Method::DELETE, "/bucket/key", ""), "delete");
    assert_eq!(op_label(&Method::PUT, "/bucket/key", ""), "put");
    assert_eq!(op_label(&Method::HEAD, "/bucket/key", ""), "head");
    // A POST the bulk handler does NOT take stays `other`, so the delete series is never
    // credited with a request that deleted nothing: an OBJECT path (the route only fires on
    // a bucket-scoped path), and a bucket POST with no `?delete` marker.
    assert_eq!(op_label(&Method::POST, "/bucket/key", "delete"), "other");
    assert_eq!(op_label(&Method::POST, "/bucket", ""), "other");
    assert_eq!(op_label(&Method::POST, "/bucket", "uploads"), "other");
    // Decoded once, as SigV4 does: `d%2565lete` signs as the literal key `d%65lete`.
    assert_eq!(op_label(&Method::POST, "/bucket", "d%2565lete"), "other");
    assert_eq!(op_label(&Method::POST, "/bucket/key", "d%65lete"), "other");
}

// --- S3's 1,024-byte object-key limit (issue #620) ------------------------------------------
// The wire-level red→green discriminator is `crates/server/tests/s3_key_length_limit.rs`.
// This pins the same PUT boundary inside this crate, where the refusal lives, and adds the
// one fact the wire cannot show: a refused PUT never reaches the write seam.

/// Records every key the router asks the backend to store, so a test can prove a refused
/// PUT reached no write. Deletes always succeed, so the same double shows that a bulk
/// delete naming an over-limit key is NOT refused for its length.
#[derive(Default)]
struct RecordingGateway {
    puts: std::sync::Mutex<Vec<String>>,
    deletes: std::sync::Mutex<Vec<String>>,
}

/// Every bucket exists for this double, so a bulk delete passes its bucket check (#1223) and
/// reaches the per-key deletes it records.
impl ContainerGateway for RecordingGateway {
    async fn head_container(&self, _container: &str) -> wyrd_traits::Result<bool> {
        Ok(true)
    }
}

impl MultipartGateway for RecordingGateway {}

impl ObjectGateway for RecordingGateway {
    async fn put_object_streaming<S>(
        &self,
        key: &str,
        _source: S,
        _declared_len: u64,
        _expected: ContentHash,
        _content_type: Option<String>,
    ) -> wyrd_traits::Result<String>
    where
        S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>> + Send + Unpin + 'static,
    {
        self.puts.lock().unwrap().push(key.to_string());
        Ok("0badc0de0badc0de".to_string())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        _key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        Ok(None)
    }

    async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        Ok(None)
    }

    async fn delete_object(&self, key: &str) -> wyrd_traits::Result<bool> {
        self.deletes.lock().unwrap().push(key.to_string());
        Ok(true)
    }
}

const KEY_LIMIT_HOST: &str = "example.com";
const KEY_LIMIT_SECRET: &str = "secret";

fn key_limit_credentials() -> crate::sigv4::Credentials {
    crate::sigv4::Credentials {
        access_key_id: "AKIA".to_string(),
        secret_access_key: KEY_LIMIT_SECRET.to_string(),
    }
}

/// Drive one request through the REAL router against `gateway`, returning its status and
/// body. In-process (`oneshot`), but still bounded so a stalled handler fails the test
/// instead of hanging it.
async fn drive_key_limit_request(
    gateway: &Arc<RecordingGateway>,
    request: axum::http::Request<Body>,
) -> (StatusCode, String) {
    use tower::ServiceExt;

    let router = S3Gateway::new(
        Arc::clone(gateway),
        S3Config::new(vec![key_limit_credentials()]),
    )
    .router();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let response = router.oneshot(request).await.expect("the router answers");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("drain the body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
    .expect("the request completes within 30s")
}

/// One signed single-shot request (`x-amz-content-sha256` = the body's hash) through the
/// real router.
async fn signed_key_limit_request(
    gateway: &Arc<RecordingGateway>,
    method: &str,
    path: &str,
    query: &str,
    body: Vec<u8>,
) -> (StatusCode, String) {
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign(
        method,
        path,
        query,
        KEY_LIMIT_HOST,
        &amz_date,
        &body,
        &key_limit_credentials(),
        "us-east-1",
        "s3",
    );
    let uri = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("host", KEY_LIMIT_HOST)
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256)
        .header("content-length", body.len())
        .body(Body::from(body))
        .expect("request");
    drive_key_limit_request(gateway, request).await
}

/// The payload forms of an object PUT other than the single-shot signed body.
#[derive(Clone, Copy, Debug)]
enum PutPayloadForm {
    /// `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` with `content-encoding: aws-chunked` — the form
    /// a stock SDK sends.
    AwsChunked,
    /// `UNSIGNED-PAYLOAD`: the body rides outside the signature.
    Unsigned,
}

/// Frame `object` as one signed `aws-chunked` chunk plus the terminator, chained off the
/// seed with the decoder's own [`streaming::sign_chunk`].
fn frame_signed_chunks(ctx: &sigv4::StreamingContext, object: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut previous = ctx.seed_signature.clone();
    for data in [object, &[][..]] {
        let sig = streaming::sign_chunk(ctx, &previous, data);
        out.extend_from_slice(format!("{:x};chunk-signature={sig}\r\n", data.len()).as_bytes());
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
        previous = sig;
    }
    out
}

/// PUT a small body to `path` in `form` through the real router.
async fn put_key_limit_request(
    gateway: &Arc<RecordingGateway>,
    path: &str,
    form: PutPayloadForm,
) -> (StatusCode, String) {
    let object = b"body";
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let date = &amz_date[..8];
    let builder = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header("host", KEY_LIMIT_HOST);
    let (signed, body, builder) = match form {
        PutPayloadForm::Unsigned => {
            let signed = crate::sigv4::sign_with_payload_hash(
                "PUT",
                path,
                "",
                KEY_LIMIT_HOST,
                &amz_date,
                "UNSIGNED-PAYLOAD",
                &key_limit_credentials(),
                "us-east-1",
                "s3",
            );
            (signed, object.to_vec(), builder)
        }
        PutPayloadForm::AwsChunked => {
            let decoded_len = object.len().to_string();
            let extra = [
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", decoded_len.as_str()),
            ];
            let signed = crate::sigv4::sign_with_payload_hash_and_headers(
                "PUT",
                path,
                "",
                KEY_LIMIT_HOST,
                &amz_date,
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
                &extra,
                &key_limit_credentials(),
                "us-east-1",
                "s3",
            );
            let (_, seed) = signed
                .authorization
                .rsplit_once("Signature=")
                .expect("the Authorization header ends in its signature");
            let ctx = sigv4::StreamingContext {
                seed_signature: seed.to_string(),
                signing_key: sigv4::signing_key_for(KEY_LIMIT_SECRET, date, "us-east-1", "s3"),
                date_time: amz_date.clone(),
                scope: format!("{date}/us-east-1/s3/aws4_request"),
                signed: true,
                trailer: None,
                decoded_content_length: Some(object.len() as u64),
            };
            let framed = frame_signed_chunks(&ctx, object);
            let builder = builder
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", decoded_len);
            (signed, framed, builder)
        }
    };
    let request = builder
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256)
        .header("content-length", body.len())
        .body(Body::from(body))
        .expect("request");
    drive_key_limit_request(gateway, request).await
}

/// An object PUT refuses, before the write seam is called: a decoded key over 1,024 UTF-8
/// bytes (`KeyTooLongError`), and a decoded bucket segment containing `/`
/// (`InvalidBucketName`). A key of exactly 1,024 bytes, in one- or two-byte characters, is
/// stored.
#[tokio::test]
async fn an_object_put_refuses_an_over_limit_key_before_the_write_seam() {
    let gateway = Arc::new(RecordingGateway::default());

    let at_limit = "k".repeat(MAX_KEY_BYTES);
    let two_byte = "é".repeat(512); // 512 characters, 1,024 bytes
    assert_eq!(two_byte.len(), MAX_KEY_BYTES);

    // Keys go on the wire as a client spells them: every byte outside SigV4's unreserved set
    // percent-encoded (a raw `é` is not a legal URI byte).
    for key in [&at_limit, &two_byte] {
        let path = format!("/b/{}", crate::sigv4::uri_encode(key, true));
        let (status, body) =
            signed_key_limit_request(&gateway, "PUT", &path, "", b"body".to_vec()).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "a 1,024-byte key must be stored: {body}"
        );
    }

    for (what, key) in [
        ("a 1,025-byte key", "k".repeat(MAX_KEY_BYTES + 1)),
        ("342 × `€` (1,026 bytes)", "€".repeat(342)),
    ] {
        let path = format!("/b/{}", crate::sigv4::uri_encode(&key, true));
        let (status, body) =
            signed_key_limit_request(&gateway, "PUT", &path, "", b"body".to_vec()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {body}");
        assert!(
            body.contains("<Code>KeyTooLongError</Code>"),
            "{what}: expected KeyTooLongError, got {body}",
        );
    }

    // `/b%2Fa/<1,023 bytes>` would store `b/a/<1,023 bytes>`: a 1,025-byte key under `b`.
    let path = format!("/b%2Fa/{}", "x".repeat(1023));
    let (status, body) =
        signed_key_limit_request(&gateway, "PUT", &path, "", b"body".to_vec()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.contains("<Code>InvalidBucketName</Code>"),
        "a `/` in the decoded bucket must be refused, got {body}",
    );

    assert_eq!(
        *gateway.puts.lock().unwrap(),
        vec![format!("b/{at_limit}"), format!("b/{two_byte}")],
        "only the in-limit PUTs may reach the write seam",
    );
}

/// The same two refusals in the payload forms the test above does not send — an
/// `aws-chunked` upload with signed chunks (the stock-SDK form) and an `UNSIGNED-PAYLOAD`
/// body — and the same seam fact: a refused PUT reaches no write. The PUT arm dispatches on
/// the payload form AFTER the key checks; a check that had slipped inside the signed-payload
/// arm passes the test above while a stock SDK stores a 1,025-byte key (the #620
/// iteration-6 sign-off). Per form, a 1,024-byte key reaches the seam, so the form itself is
/// accepted and a `400` is the key refusal, not a framing or signature failure.
#[tokio::test]
async fn an_object_put_refuses_an_over_limit_key_in_every_payload_form() {
    let gateway = Arc::new(RecordingGateway::default());
    let mut expected_puts = Vec::new();

    for form in [PutPayloadForm::AwsChunked, PutPayloadForm::Unsigned] {
        let at_limit = format!("{form:?}-{}", "s".repeat(MAX_KEY_BYTES));
        let at_limit = &at_limit[..MAX_KEY_BYTES];
        let (status, body) = put_key_limit_request(&gateway, &format!("/b/{at_limit}"), form).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{form:?}: a 1,024-byte key must be stored: {body}"
        );
        expected_puts.push(format!("b/{at_limit}"));

        let over_limit = format!("{form:?}-{}", "t".repeat(MAX_KEY_BYTES + 1));
        let over_limit = &over_limit[..MAX_KEY_BYTES + 1];
        let (status, body) =
            put_key_limit_request(&gateway, &format!("/b/{over_limit}"), form).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{form:?}: {body}");
        assert!(
            body.contains("<Code>KeyTooLongError</Code>"),
            "{form:?}: a 1,025-byte key must be KeyTooLongError, got {body}",
        );

        let aliased = format!("/b%2Fa/{}", "x".repeat(1023));
        let (status, body) = put_key_limit_request(&gateway, &aliased, form).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{form:?}: {body}");
        assert!(
            body.contains("<Code>InvalidBucketName</Code>"),
            "{form:?}: a `/` in the decoded bucket must be refused, got {body}",
        );
    }

    assert_eq!(
        *gateway.puts.lock().unwrap(),
        expected_puts,
        "only the in-limit PUTs may reach the write seam, in either payload form",
    );
}

/// Bulk DeleteObjects has NO key-length bound: a `<Key>` longer than [`MAX_KEY_BYTES`] — far
/// longer, past hyper's request-target ceiling where single-object DELETE cannot reach it —
/// is deleted like any other, reported `<Deleted>`, and the request answers `200` with no
/// `<Error>` row. The body cap alone bounds an entry (the #620 iteration-4 sign-off).
#[tokio::test]
async fn a_bulk_delete_deletes_an_over_limit_key_rather_than_refusing_it() {
    let gateway = Arc::new(RecordingGateway::default());

    let over_limit = "a".repeat(MAX_KEY_BYTES + 1);
    let euro = "€".repeat(342); // 342 characters, 1,026 bytes
    let past_414 = "c".repeat(70_000);
    let request = format!(
        "<Delete><Object><Key>ok</Key></Object><Object><Key>{over_limit}</Key></Object>\
         <Object><Key>{euro}</Key></Object><Object><Key>{past_414}</Key></Object></Delete>"
    )
    .into_bytes();
    let (status, body) = signed_key_limit_request(&gateway, "POST", "/b", "delete", request).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for key in ["ok", &over_limit, &euro, &past_414] {
        assert!(
            body.contains(&format!("<Deleted><Key>{key}</Key></Deleted>")),
            "every key must be reported deleted, missing a {}-byte one: {}",
            key.len(),
            &body[..body.len().min(400)],
        );
    }
    assert!(
        !body.contains("<Error>"),
        "no key may be refused for its length: {body}"
    );
    assert_eq!(
        *gateway.deletes.lock().unwrap(),
        vec![
            "b/ok".to_string(),
            format!("b/{over_limit}"),
            format!("b/{euro}"),
            format!("b/{past_414}"),
        ],
        "every key must reach the delete seam, in request order",
    );
}

/// The LONGEST `<Key>` bulk delete can carry — one that fills [`MAX_DELETE_BODY_BYTES`]
/// exactly as the sole entry of a `<Delete>` document — reaches the delete seam and is
/// reported `<Deleted>`. The body cap is the only bound on an entry's length, so a length
/// check anywhere below it goes red here (a `key.len() > 100_000` check passed the
/// 70,000-byte key above at the #620 iteration-5 sign-off).
#[tokio::test]
async fn a_bulk_delete_deletes_the_longest_key_the_body_cap_can_carry() {
    let gateway = Arc::new(RecordingGateway::default());

    let envelope = "<Delete><Object><Key></Key></Object></Delete>";
    let at_cap = "d".repeat(MAX_DELETE_BODY_BYTES - envelope.len());
    let request = format!("<Delete><Object><Key>{at_cap}</Key></Object></Delete>").into_bytes();
    assert_eq!(
        request.len(),
        MAX_DELETE_BODY_BYTES,
        "the one-key body must fill the cap exactly"
    );
    let (status, body) = signed_key_limit_request(&gateway, "POST", "/b", "delete", request).await;
    assert_eq!(status, StatusCode::OK, "{}", &body[..body.len().min(400)]);
    assert!(
        body.contains(&format!("<Deleted><Key>{at_cap}</Key></Deleted>")),
        "the {}-byte key must be reported deleted: {}",
        at_cap.len(),
        &body[..body.len().min(400)],
    );
    assert!(
        !body.contains("<Error>"),
        "no key may be refused for its length: {}",
        &body[..body.len().min(400)],
    );
    let deletes = gateway.deletes.lock().unwrap();
    assert!(
        deletes.as_slice() == [format!("b/{at_cap}")],
        "the at-cap key must reach the delete seam as `b/<key>`; recorded {} delete(s) of \
         {:?} bytes",
        deletes.len(),
        deletes.iter().map(String::len).collect::<Vec<_>>(),
    );
}

#[test]
fn bucket_scoped_path_names_buckets_and_rejects_empty_segments() {
    // Bucket-scoped forms: `/{bucket}` and `/{bucket}/` name a bucket.
    assert_eq!(bucket_scoped_path("/bucket"), Some("bucket"));
    assert_eq!(bucket_scoped_path("/bucket/"), Some("bucket"));
    // Object paths are NOT bucket-scoped (they belong to `split_bucket_key`).
    assert_eq!(bucket_scoped_path("/bucket/key"), None);
    assert_eq!(bucket_scoped_path("/bucket/nested/key"), None);
    // The root path names no bucket.
    assert_eq!(bucket_scoped_path("/"), None);
    // Empty-bucket-segment forms must NOT be answered as a listing (sign-off #507
    // adversary): `trim_start_matches('/')` folded `//bucket` down to `bucket` and
    // returned a bogus 200; a single `strip_prefix('/')` keeps the empty first segment.
    assert_eq!(bucket_scoped_path("//bucket"), None);
    assert_eq!(bucket_scoped_path("//"), None);
    assert_eq!(bucket_scoped_path("///"), None);
}

// --- the query classifier (issue #667) -------------------------------------------------
// The wire-level red→green discriminator is `crates/server/tests/s3_multipart_routing.rs`.
// These pin the classification itself, shape by shape.

/// What [`classify_query`] makes of `query` for `method` on `target`.
fn route(method: Method, target: QueryTarget, query: &str) -> Option<QueryRoute> {
    classify_query(&method, target, &DecodedQuery::decode(query))
}

fn unsupported(key: &str) -> Option<QueryRoute> {
    Some(QueryRoute::Unsupported(key.to_string()))
}

fn multipart(op: MultipartOp) -> Option<QueryRoute> {
    Some(QueryRoute::Multipart(op))
}

#[test]
fn classify_query_refuses_denylisted_subresources_in_any_spelling() {
    use QueryTarget::{Bucket, Object};
    // Destructive if mishandled: a `DELETE ?tagging` would delete the object itself.
    assert_eq!(
        route(Method::DELETE, Object, "tagging"),
        unsupported("tagging")
    );
    assert_eq!(route(Method::GET, Object, "acl"), unsupported("acl"));
    assert_eq!(
        route(Method::GET, Object, "versionId=3"),
        unsupported("versionId")
    );
    // Matched decoded, on the object route as on the bucket route.
    assert_eq!(
        route(Method::PUT, Object, "t%61gging=1"),
        unsupported("tagging")
    );
    assert_eq!(route(Method::GET, Bucket, "%61cl"), unsupported("acl"));
    // A denylisted key wins over a multipart shape beside it.
    assert_eq!(
        route(Method::PUT, Object, "partNumber=1&uploadId=U&t%61gging=1"),
        unsupported("tagging")
    );
    assert_eq!(
        route(Method::GET, Bucket, "uploads&%61cl"),
        unsupported("acl")
    );
    // Ordinary requests take the plain verb: no query, the benign `x-id` a real SDK adds,
    // a listing.
    assert_eq!(route(Method::PUT, Object, ""), None);
    assert_eq!(route(Method::PUT, Object, "x-id=PutObject"), None);
    assert_eq!(route(Method::GET, Object, "x-id=GetObject"), None);
    assert_eq!(route(Method::GET, Bucket, "list-type=2&prefix=a"), None);
}

#[test]
fn classify_query_routes_each_well_formed_multipart_shape_to_its_operation() {
    use QueryTarget::{Bucket, Object};
    let id = |s: &str| s.to_string();
    assert_eq!(
        route(Method::POST, Object, "uploads"),
        multipart(MultipartOp::Create)
    );
    assert_eq!(
        route(Method::PUT, Object, "partNumber=1&uploadId=U"),
        multipart(MultipartOp::UploadPart {
            upload_id: id("U"),
            part_number: 1
        })
    );
    assert_eq!(
        route(Method::POST, Object, "uploadId=U"),
        multipart(MultipartOp::Complete { upload_id: id("U") })
    );
    assert_eq!(
        route(Method::DELETE, Object, "uploadId=U"),
        multipart(MultipartOp::Abort { upload_id: id("U") })
    );
    assert_eq!(
        route(Method::GET, Object, "uploadId=U"),
        multipart(MultipartOp::ListParts { upload_id: id("U") })
    );
    assert_eq!(
        route(Method::GET, Bucket, "uploads"),
        multipart(MultipartOp::ListUploads)
    );
    // A benign parameter beside the shape (ListParts' own `max-parts`) leaves it as it is.
    assert_eq!(
        route(Method::GET, Object, "max-parts=10&uploadId=U"),
        multipart(MultipartOp::ListParts { upload_id: id("U") })
    );
    // Decoded once, keys and values alike, as SigV4 canonicalises them ...
    assert_eq!(
        route(Method::POST, Object, "upload%73"),
        multipart(MultipartOp::Create)
    );
    assert_eq!(
        route(Method::DELETE, Object, "upload%49d=a%2Fb"),
        multipart(MultipartOp::Abort {
            upload_id: id("a/b")
        })
    );
    assert_eq!(
        route(Method::PUT, Object, "part%4Eumber=7&uploadId=U"),
        multipart(MultipartOp::UploadPart {
            upload_id: id("U"),
            part_number: 7
        })
    );
    // ... and only once: `%254E` decodes to the literal `%4E`, which names no multipart key.
    assert_eq!(route(Method::PUT, Object, "part%254Eumber=1"), None);
    // The upload id is the verb's to check: an unknown or malformed one still routes.
    assert_eq!(
        route(Method::DELETE, Object, "uploadId=zz"),
        multipart(MultipartOp::Abort {
            upload_id: id("zz")
        })
    );
    // The part-number RANGE is the seam's: canonical `0` and `10001` route.
    for (query, part_number) in [
        ("partNumber=0&uploadId=U", 0),
        ("partNumber=10001&uploadId=U", 10_001),
    ] {
        assert_eq!(
            route(Method::PUT, Object, query),
            multipart(MultipartOp::UploadPart {
                upload_id: id("U"),
                part_number
            }),
            "{query}"
        );
    }
}

#[test]
fn classify_query_keeps_part_ranged_reads_off_the_multipart_routes() {
    // GetObject / HeadObject by part number: valid S3, not multipart, not implemented.
    assert_eq!(
        route(Method::GET, QueryTarget::Object, "partNumber=1"),
        Some(QueryRoute::PartRead)
    );
    assert_eq!(
        route(Method::HEAD, QueryTarget::Object, "part%4Eumber=1"),
        Some(QueryRoute::PartRead)
    );
}

#[test]
fn classify_query_refuses_every_ill_formed_multipart_shape() {
    use QueryTarget::{Bucket, Object};
    for (method, target, query) in [
        // A key missing, or one too many, for the method.
        (&Method::PUT, Object, "partNumber=1"),
        (&Method::PUT, Object, "uploadId=U"),
        (&Method::PUT, Object, "uploads"),
        (&Method::PUT, Object, "uploads&partNumber=1&uploadId=U"),
        (&Method::POST, Object, "uploads&uploadId=U"),
        (&Method::POST, Object, "partNumber=1&uploadId=U"),
        (&Method::DELETE, Object, "partNumber=1"),
        (&Method::DELETE, Object, "uploads"),
        (&Method::DELETE, Object, "uploadId=U&partNumber=1"),
        (&Method::GET, Object, "uploads"),
        (&Method::GET, Object, "partNumber=1&uploadId=U"),
        (&Method::HEAD, Object, "uploadId=U"),
        (&Method::PATCH, Object, "uploadId=U"),
        // Bucket-scoped: only `GET ?uploads` is a multipart operation.
        (&Method::GET, Bucket, "uploadId=U"),
        (&Method::GET, Bucket, "partNumber=1"),
        (&Method::GET, Bucket, "uploads&uploadId=U"),
        (&Method::POST, Bucket, "uploads"),
        (&Method::PUT, Bucket, "uploadId=U"),
        (&Method::DELETE, Bucket, "uploadId=U"),
        // A key repeated is refused, never first-wins — whatever its spelling.
        (&Method::DELETE, Object, "uploadId=U&uploadId=V"),
        (&Method::DELETE, Object, "uploadId=U&upload%49d=U"),
        (&Method::PUT, Object, "partNumber=1&partNumber=2&uploadId=U"),
        (&Method::POST, Object, "uploads&uploads"),
        // A part number that is not canonical decimal digits, on any method.
        (&Method::PUT, Object, "partNumber=abc&uploadId=U"),
        (&Method::PUT, Object, "partNumber=+1&uploadId=U"),
        (&Method::PUT, Object, "partNumber=%2B1&uploadId=U"),
        (&Method::PUT, Object, "partNumber=01&uploadId=U"),
        (&Method::PUT, Object, "partNumber=&uploadId=U"),
        (&Method::PUT, Object, "partNumber&uploadId=U"),
        (&Method::PUT, Object, "partNumber=1.0&uploadId=U"),
        (&Method::PUT, Object, "partNumber=%201&uploadId=U"),
        (&Method::PUT, Object, "partNumber=4294967296&uploadId=U"),
        (&Method::GET, Object, "partNumber=abc"),
    ] {
        let got = classify_query(method, target, &DecodedQuery::decode(query));
        assert!(
            matches!(got, Some(QueryRoute::IllFormed(_))),
            "{method} {target:?} ?{query}: expected IllFormed, got {got:?}"
        );
    }
}

#[test]
fn parse_part_number_takes_canonical_digits_only() {
    assert_eq!(parse_part_number("1"), Some(1));
    assert_eq!(parse_part_number("10000"), Some(10_000));
    assert_eq!(parse_part_number("0"), Some(0));
    assert_eq!(parse_part_number("4294967295"), Some(u32::MAX));
    for bad in [
        "",
        "+1",
        "-1",
        "01",
        "00",
        " 1",
        "1 ",
        "1.0",
        "abc",
        "1e3",
        "4294967296",
    ] {
        assert_eq!(parse_part_number(bad), None, "{bad:?}");
    }
}

#[test]
fn bulk_delete_refuses_multipart_and_denylisted_keys_but_not_its_marker() {
    let foreign = |query: &str| {
        foreign_subresource_on_delete(&DecodedQuery::decode(query)).map(str::to_string)
    };
    assert_eq!(foreign("delete"), None);
    assert_eq!(foreign("delete="), None);
    assert_eq!(foreign("delete&x-id=DeleteObjects"), None);
    assert_eq!(foreign("delete&versionId=v").as_deref(), Some("versionId"));
    assert_eq!(foreign("delete&uploads").as_deref(), Some("uploads"));
    assert_eq!(foreign("delete&uploadId=U").as_deref(), Some("uploadId"));
    assert_eq!(
        foreign("delete&part%4Eumber=1").as_deref(),
        Some("partNumber")
    );
    assert_eq!(foreign("delete&l%6Fcation").as_deref(), Some("location"));
}

#[test]
fn classify_query_routes_location_only_when_no_other_selector_is_present() {
    use QueryTarget::{Bucket, Object, Service};
    let location = Some(QueryRoute::Location);
    // GetBucketLocation: `GET /{bucket}?location` in any spelling, benign keys beside it.
    assert_eq!(route(Method::GET, Bucket, "location"), location);
    assert_eq!(route(Method::GET, Bucket, "location="), location);
    assert_eq!(route(Method::GET, Bucket, "%6Cocation"), location);
    assert_eq!(
        route(Method::GET, Bucket, "location&x-id=GetBucketLocation"),
        location
    );
    // A denylisted key beside it wins, whichever comes first and however it is spelled.
    for query in [
        "location&acl",
        "acl&location",
        "location&%61cl",
        "%6Cocation&policy",
    ] {
        let refused = route(Method::GET, Bucket, query);
        assert!(
            matches!(refused, Some(QueryRoute::Unsupported(ref key)) if key != "location"),
            "{query}: {refused:?}"
        );
    }
    // A multipart key beside it, or ListObjectsV2's `list-type`, is two operations at once:
    // ill-formed, neither, whichever comes first and however either is spelled.
    for query in [
        "location&uploads",
        "uploads&location",
        "%6Cocation&upload%73",
        "location&list-type=2",
        "list-type=2&location",
        "location&%6Cist-type=2",
        "%6Cocation&list%2Dtype=2",
        "location&list-type",
    ] {
        let refused = route(Method::GET, Bucket, query);
        assert!(
            matches!(refused, Some(QueryRoute::IllFormed(_))),
            "{query}: {refused:?}"
        );
    }
    // Any other key beside it, one no list names, is refused naming that key, whichever comes
    // first and however it is spelled: GetBucketLocation takes no parameter of its own, and S3
    // adds bucket configurations no list here names yet. `list-type` beside it stays two
    // operations at once, wherever it comes.
    for (query, key) in [
        ("location&abac", "abac"),
        ("abac&location", "abac"),
        ("location&%73ession", "session"),
        ("%6Cocation&metadataConfiguration", "metadataConfiguration"),
        ("location&x-id=GetBucketLocation&abac", "abac"),
        ("location&prefix=a", "prefix"),
        ("location&a%01b", "a\u{1}b"),
    ] {
        assert_eq!(
            route(Method::GET, Bucket, query),
            unsupported(key),
            "{query}"
        );
    }
    for query in ["location&abac&list-type=2", "location&list-type=2&abac"] {
        let refused = route(Method::GET, Bucket, query);
        assert!(
            matches!(refused, Some(QueryRoute::IllFormed(_))),
            "{query}: {refused:?}"
        );
    }
    // Any other method, an object path, or the service path: refused as before.
    for method in [Method::PUT, Method::DELETE, Method::HEAD, Method::POST] {
        assert_eq!(
            route(method.clone(), Bucket, "location"),
            unsupported("location"),
            "{method}"
        );
    }
    assert_eq!(
        route(Method::GET, Object, "location"),
        unsupported("location")
    );
    assert_eq!(
        route(Method::GET, Object, "location&list-type=2"),
        unsupported("location")
    );
    // `list-type` alone is the listing's own key: the classifier leaves it to the listing.
    assert_eq!(route(Method::GET, Bucket, "list-type=2"), None);
    assert_eq!(
        route(Method::GET, Service, "location"),
        unsupported("location")
    );
    // The service path classifies like the others: a denylisted key is refused, a multipart one
    // is ill-formed, and no query is ListBuckets.
    assert_eq!(route(Method::GET, Service, "acl"), unsupported("acl"));
    assert!(matches!(
        route(Method::GET, Service, "uploads"),
        Some(QueryRoute::IllFormed(_))
    ));
    assert_eq!(route(Method::GET, Service, ""), None);
    assert_eq!(route(Method::GET, Service, "max-buckets=1"), None);
}

/// The query routes through the REAL router, SigV4 included, against a backend that records
/// writes (the full table runs over the wire in `s3_multipart_routing.rs`). A row is `(method,
/// path, query, status, S3 code, text its message carries)`; none reaches a PUT or a DELETE.
#[tokio::test]
async fn the_router_answers_each_query_route_and_reaches_no_write() {
    const NOT_IMPL: &str = "NotImplemented";
    const BAD_ARG: &str = "InvalidArgument";
    const BAD_BUCKET: &str = "InvalidBucketName";
    const UNAVAILABLE: &str = "ServiceUnavailable";
    #[rustfmt::skip]
    const TABLE: &[(&str, &str, &str, u16, &str, &str)] = &[
        // A `501` names its selector. No multipart verb answers one any more (#670), so a
        // denylisted subresource carries the check.
        ("PUT", "/b/k", "tagging", 501, NOT_IMPL, "`tagging`"),
        // Create and Abort (#668), ListMultipartUploads (#1193) and Complete (#670) are served
        // only where the deployment declares the multipart reaper. This front door declares
        // none, so the gate refuses each `503` before the seam, naming the operation and the
        // variable that declares it.
        ("POST", "/b/k", "uploadId=U", 503, UNAVAILABLE, "CompleteMultipartUpload"),
        ("POST", "/b/k", "uploads", 503, UNAVAILABLE, "CreateMultipartUpload"),
        ("POST", "/b/k", "uploads", 503, UNAVAILABLE, "WYRD_S3_MULTIPART_REAPER_DEPLOYED"),
        ("DELETE", "/b/k", "upload%49d=U", 503, UNAVAILABLE, "AbortMultipartUpload"),
        ("GET", "/b", "uploads", 503, UNAVAILABLE, "ListMultipartUploads"),
        ("GET", "/b", "upload%73", 503, UNAVAILABLE, "WYRD_S3_MULTIPART_REAPER_DEPLOYED"),
        // A part-ranged read, a denylisted key beside a multipart shape, an ill-formed shape.
        ("GET", "/b/k", "partNumber=1", 501, NOT_IMPL, "by part number"),
        ("PUT", "/b/k", "partNumber=1&uploadId=U&t%61gging=1", 501, NOT_IMPL, "`tagging`"),
        ("PUT", "/b/k", "part%4Eumber=1", 400, BAD_ARG, "`partNumber`"),
        ("GET", "/b", "uploadId=U&partNumber=1", 400, BAD_ARG, "`uploadId`, `partNumber`"),
        ("DELETE", "/b/k", "uploadId=U&upload%49d=V", 400, BAD_ARG, "more than once"),
        ("PUT", "/b/k", "partNumber=%2B1&uploadId=U", 400, BAD_ARG, "decimal digits"),
        // The alias is refused ahead of a well-formed and an ill-formed shape, on both routes.
        // A part-ranged read and a denylisted key are not multipart routes.
        ("POST", "/b%2Fa/k", "uploads", 400, BAD_BUCKET, "cannot contain"),
        ("PUT", "/b%2Fa/k", "partNumber=1", 400, BAD_BUCKET, "cannot contain"),
        ("GET", "/b%2Fa", "uploads", 400, BAD_BUCKET, "cannot contain"),
        ("GET", "/b%2Fa/k", "partNumber=1", 501, NOT_IMPL, "by part number"),
        ("PUT", "/b%2Fa/k", "tagging", 501, NOT_IMPL, "`tagging`"),
        // Bulk delete fires only on a POST carrying the marker: a GET with it meets the
        // denylist, a POST without it keeps the bucket route's `400`, and with it a multipart
        // key beside it is refused.
        ("GET", "/b", "delete", 501, NOT_IMPL, "`delete`"),
        ("POST", "/b", "", 400, "InvalidRequest", "bucket-scoped"),
        ("POST", "/b", "delete&part%4Eumber=1", 501, NOT_IMPL, "`partNumber`"),
        // The same with the marker encoded, and a double-encoded marker that signs as another
        // key. On an object path the marker stays a denylisted key.
        ("GET", "/b", "d%65lete", 501, NOT_IMPL, "`delete`"),
        ("POST", "/b", "d%65lete&part%4Eumber=1", 501, NOT_IMPL, "`partNumber`"),
        ("POST", "/b", "d%2565lete", 400, "InvalidRequest", "bucket-scoped"),
        ("POST", "/b/k", "d%65lete", 501, NOT_IMPL, "`delete`"),
        // GetBucketLocation takes only `location` and `x-id` (#1222): another key beside it is
        // refused naming that key, and one that is not printable ASCII is refused unnamed, so
        // the error document stays well-formed XML.
        ("GET", "/b", "location&abac", 501, NOT_IMPL, "`abac`"),
        ("GET", "/b", "location&a%01b", 501, NOT_IMPL, "a query parameter names"),
    ];
    let gateway = Arc::new(RecordingGateway::default());
    for (method, path, query, status, code, text) in TABLE {
        let (got, body) = signed_key_limit_request(&gateway, method, path, query, Vec::new()).await;
        assert_eq!(got.as_u16(), *status, "{method} {path}?{query}: {body}");
        assert!(
            body.contains(&format!("<Code>{code}</Code>")) && body.contains(text),
            "{method} {path}?{query}: expected {code} with {text:?}, got {body}"
        );
        assert!(
            gateway.puts.lock().unwrap().is_empty() && gateway.deletes.lock().unwrap().is_empty(),
            "{method} {path}?{query} reached a write"
        );
    }
}

/// The other side of that table: forms that are not multipart still reach the plain verb, a
/// key that decodes to a multipart key only on a SECOND decode among them.
#[tokio::test]
async fn the_router_keeps_the_plain_verbs_for_every_non_multipart_query() {
    let gateway = Arc::new(RecordingGateway::default());
    for query in ["", "x-id=PutObject", "part%254Eumber=1"] {
        let (status, body) =
            signed_key_limit_request(&gateway, "PUT", "/b/k", query, b"x".to_vec()).await;
        assert_eq!(status, StatusCode::OK, "PUT ?{query}: {body}");
    }
    assert_eq!(gateway.puts.lock().unwrap().len(), 3);
    let (status, body) =
        signed_key_limit_request(&gateway, "DELETE", "/b/k", "x-id=DeleteObject", Vec::new()).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(gateway.deletes.lock().unwrap().as_slice(), ["b/k"]);
    // The bulk-delete route itself: a POST with the marker and a `<Delete>` body.
    let (status, body) = signed_key_limit_request(
        &gateway,
        "POST",
        "/b",
        "delete",
        b"<Delete><Object><Key>k2</Key></Object></Delete>".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(gateway.deletes.lock().unwrap().as_slice(), ["b/k", "b/k2"]);
    // And with the marker encoded: it signs as `delete`, so it takes the same route.
    let (status, body) = signed_key_limit_request(
        &gateway,
        "POST",
        "/b",
        "d%65lete",
        b"<Delete><Object><Key>k3</Key></Object></Delete>".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        gateway.deletes.lock().unwrap().as_slice(),
        ["b/k", "b/k2", "b/k3"]
    );
}

/// A decoded bucket containing `/` is refused `400 InvalidBucketName` by every plain object verb
/// and by bulk delete, as the PUT arm and the multipart routes refuse it, and reaches no write
/// (#1223): `/b%2Fa/k` would otherwise read or delete `b/a/k` in bucket `b`, while bulk delete on
/// `/b%2Fa` names bucket `b/a`. HEAD carries no body, so only its status is checked.
#[tokio::test]
async fn the_router_refuses_a_slash_in_the_decoded_bucket_on_every_object_verb() {
    let gateway = Arc::new(RecordingGateway::default());
    for (method, path, query, body) in [
        ("GET", "/b%2Fa/k", "", Vec::new()),
        ("DELETE", "/b%2Fa/k", "", Vec::new()),
        ("PUT", "/b%2Fa/k", "", b"x".to_vec()),
        (
            "POST",
            "/b%2Fa",
            "delete",
            b"<Delete><Object><Key>k</Key></Object></Delete>".to_vec(),
        ),
    ] {
        let (status, text) = signed_key_limit_request(&gateway, method, path, query, body).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{method} {path}?{query}: {text}"
        );
        assert!(
            text.contains("<Code>InvalidBucketName</Code>") && text.contains("cannot contain"),
            "{method} {path}?{query}: {text}"
        );
    }
    let (status, text) =
        signed_key_limit_request(&gateway, "HEAD", "/b%2Fa/k", "", Vec::new()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "HEAD /b%2Fa/k: {text}");
    assert!(
        gateway.puts.lock().unwrap().is_empty() && gateway.deletes.lock().unwrap().is_empty(),
        "a request with a `/` in its decoded bucket reached a write"
    );
}

// --- UploadPart and ListParts at the front door (issue #1194) --------------------------------
// The wire-level red→green discriminator is `crates/server/tests/s3_multipart_parts.rs`, over
// the real composition root. These pin, inside this crate, what the front door itself decides
// before and after the seam: the copy-source refusal, the key limit beside it, and the answers
// it renders from the seam's.

/// A multipart backend for the part verbs: it records each UploadPart it is handed, with the
/// bytes its body carried, and answers it committed as [`PARTS_ETAG`]; it answers ListParts
/// with one part, and records every Create and object PUT that reaches it.
#[derive(Default)]
struct PartsGateway {
    parts: std::sync::Mutex<Vec<HandedPart>>,
    creates: std::sync::Mutex<Vec<String>>,
    puts: std::sync::Mutex<u32>,
}

/// An UploadPart as the seam was handed it: bucket, key, upload id, part number, and the bytes
/// its body carried.
type HandedPart = (String, String, String, u32, Vec<u8>);

/// The ETag [`PartsGateway`] answers each part with, unquoted.
const PARTS_ETAG: &str = "5f1d0c7a";

impl ContainerGateway for PartsGateway {}

impl MultipartGateway for PartsGateway {
    async fn create_multipart_upload(
        &self,
        _container: &str,
        key: &str,
        _content_type: Option<String>,
    ) -> wyrd_traits::Result<wyrd_gateway_core::MultipartCreateAnswer> {
        self.creates.lock().unwrap().push(key.to_string());
        Ok(wyrd_gateway_core::MultipartCreateAnswer::Refused(
            wyrd_gateway_core::MultipartRefusal::NotImplemented,
        ))
    }

    async fn upload_part<S>(
        &self,
        container: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: S,
        _expected: ContentHash,
    ) -> wyrd_traits::Result<wyrd_gateway_core::MultipartUploadPartAnswer>
    where
        S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>> + Send + Unpin + 'static,
    {
        use futures_util::TryStreamExt;

        let pieces: Vec<bytes::Bytes> = body.try_collect().await?;
        self.parts.lock().unwrap().push((
            container.to_string(),
            key.to_string(),
            upload_id.to_string(),
            part_number,
            pieces.concat(),
        ));
        Ok(wyrd_gateway_core::MultipartUploadPartAnswer::Committed {
            part_number,
            etag: PARTS_ETAG.to_string(),
        })
    }

    async fn list_parts(
        &self,
        _container: &str,
        _key: &str,
        _upload_id: &str,
    ) -> wyrd_traits::Result<wyrd_gateway_core::MultipartListPartsAnswer> {
        Ok(wyrd_gateway_core::MultipartListPartsAnswer::Listed(vec![
            wyrd_gateway_core::ListedPart {
                part_number: 7,
                etag: PARTS_ETAG.to_string(),
                size: 11,
                modified: 1_700_000_000_000,
            },
        ]))
    }
}

impl ObjectGateway for PartsGateway {
    async fn put_object_streaming<S>(
        &self,
        _key: &str,
        _source: S,
        _declared_len: u64,
        _expected: ContentHash,
        _content_type: Option<String>,
    ) -> wyrd_traits::Result<String>
    where
        S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>> + Send + Unpin + 'static,
    {
        *self.puts.lock().unwrap() += 1;
        Ok(PARTS_ETAG.to_string())
    }

    /// One object, [`PARTS_SOURCE`], holding [`PARTS_SOURCE_BYTES`] in two pieces.
    async fn get_object_streaming(
        self: Arc<Self>,
        key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        let pieces = [&PARTS_SOURCE_BYTES[..4], &PARTS_SOURCE_BYTES[4..]]
            .map(|piece| Ok(bytes::Bytes::from_static(piece)));
        Ok((key == PARTS_SOURCE).then(|| ObjectRead {
            size: PARTS_SOURCE_BYTES.len() as u64,
            stream: Box::pin(futures_util::stream::iter(pieces)),
            etag: Some("50f7ce".to_string()),
            content_type: None,
            modified: Some(1_600_000_000_000),
        }))
    }

    async fn head_object(&self, key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        Ok((key == PARTS_SOURCE).then(|| ObjectMeta {
            size: PARTS_SOURCE_BYTES.len() as u64,
            etag: Some("50f7ce".to_string()),
            content_type: None,
            modified: Some(1_600_000_000_000),
        }))
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        Ok(false)
    }
}

/// The one object [`PartsGateway`] holds, as the flat `{bucket}/{key}` name, and its bytes.
const PARTS_SOURCE: &str = "b/source";
const PARTS_SOURCE_BYTES: &[u8] = b"0123456789";

/// One signed single-shot request through the real router over `gateway`, in a deployment that
/// declares the multipart reaper, with `extra` signed beside the usual headers: its status,
/// its `ETag` header, and its body. Bounded, as [`drive_key_limit_request`] is.
async fn signed_part_request(
    gateway: &Arc<PartsGateway>,
    method: &str,
    path: &str,
    query: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) -> (StatusCode, Option<String>, String) {
    part_request(gateway, method, path, query, extra, &[], body).await
}

/// [`signed_part_request`], with `unsigned` sent beside the signed headers and outside the
/// signature.
async fn part_request(
    gateway: &Arc<PartsGateway>,
    method: &str,
    path: &str,
    query: &str,
    extra: &[(&str, &str)],
    unsigned: &[(&str, &str)],
    body: &[u8],
) -> (StatusCode, Option<String>, String) {
    use tower::ServiceExt;

    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign_with_payload_hash_and_headers(
        method,
        path,
        query,
        KEY_LIMIT_HOST,
        &amz_date,
        &crate::crypto::hex(&crate::crypto::sha256(body)),
        extra,
        &key_limit_credentials(),
        "us-east-1",
        "s3",
    );
    let mut request = axum::http::Request::builder()
        .method(method)
        .uri(format!("{path}?{query}"))
        .header("host", KEY_LIMIT_HOST)
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256)
        .header("content-length", body.len());
    for (name, value) in extra.iter().chain(unsigned) {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body.to_vec())).expect("request");
    let config = S3Config {
        multipart_reaper_deployed: true,
        ..S3Config::new(vec![key_limit_credentials()])
    };
    let router = S3Gateway::new(Arc::clone(gateway), config).router();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let response = router.oneshot(request).await.expect("the router answers");
        let status = response.status();
        let etag = response
            .headers()
            .get("etag")
            .map(|value| value.to_str().expect("a visible ETag").to_string());
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("drain the body");
        (status, etag, String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
    .expect("the request completes within 30s")
}

/// An UploadPart that carries `x-amz-copy-source` is an UploadPartCopy (#1284): the part the seam
/// is handed is the source's bytes, whole or the range asked for, and it answers `200` with a
/// `CopyPartResult` naming the part's ETag, and its commit time where the upload records one for
/// that part. The same request without the header is an UploadPart, whose body reaches the seam.
#[tokio::test]
async fn upload_part_copy_hands_the_seam_the_sources_bytes() {
    let gateway = Arc::new(PartsGateway::default());
    let copy = [("x-amz-copy-source", "/b/source")];
    let (status, etag, body) = signed_part_request(
        &gateway,
        "PUT",
        "/b/k",
        "partNumber=3&uploadId=U",
        &copy,
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(etag, None, "the ETag is in the document");
    assert!(
        body.contains("<CopyPartResult xmlns=")
            && body.contains("<ETag>&quot;5f1d0c7a&quot;</ETag></CopyPartResult>"),
        "{body}"
    );
    // The upload lists no part 3, so there is no time to show and none is made up.
    assert!(!body.contains("LastModified"), "{body}");

    // Part 7 is the one the upload lists, under the ETag the copy committed.
    let ranged = [
        ("x-amz-copy-source", "/b/source"),
        ("x-amz-copy-source-range", "bytes=2-5"),
        ("x-amz-copy-source-if-match", "\"50f7ce\""),
    ];
    let (status, _, body) = signed_part_request(
        &gateway,
        "PUT",
        "/b/k",
        "partNumber=7&uploadId=U",
        &ranged,
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body.contains("<LastModified>2023-11-14T22:13:20.000Z</LastModified>"),
        "{body}"
    );

    let (status, etag, body) = signed_part_request(
        &gateway,
        "PUT",
        "/b/k",
        "partNumber=4&uploadId=U",
        &[],
        b"part bytes",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(etag.as_deref(), Some("\"5f1d0c7a\""));

    let handed = |number: u32, bytes: &[u8]| {
        (
            "b".to_string(),
            "k".to_string(),
            "U".to_string(),
            number,
            bytes.to_vec(),
        )
    };
    assert_eq!(
        gateway.parts.lock().unwrap().as_slice(),
        [
            handed(3, PARTS_SOURCE_BYTES),
            handed(7, b"2345"),
            handed(4, b"part bytes")
        ]
    );
    assert_eq!(*gateway.puts.lock().unwrap(), 0, "no object PUT");
}

/// A refused UploadPartCopy: what it is, its signed headers, its body, and the status and S3
/// error code it answers.
type RefusedCopy<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [u8], u16, &'a str);

/// Every UploadPartCopy the front door refuses is refused before the seam is handed a part: a
/// copy header outside the signature, a source that is missing or malformed, a range the source
/// does not hold whole (never a shorter part), a condition that fails, a header not served, and
/// a body.
#[tokio::test]
async fn a_refused_upload_part_copy_never_reaches_the_seam() {
    let gateway = Arc::new(PartsGateway::default());
    let query = "partNumber=3&uploadId=U";
    let source = ("x-amz-copy-source", "/b/source");
    let cases: &[RefusedCopy] = &[
        (
            "a missing source",
            &[("x-amz-copy-source", "/b/absent")],
            b"",
            404,
            "NoSuchKey",
        ),
        (
            "a source naming no key",
            &[("x-amz-copy-source", "/b")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "a version of the source",
            &[("x-amz-copy-source", "/b/source?versionId=3")],
            b"",
            501,
            "NotImplemented",
        ),
        (
            "a range ending past the source",
            &[source, ("x-amz-copy-source-range", "bytes=5-10")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "a range starting past the source",
            &[source, ("x-amz-copy-source-range", "bytes=10-12")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "an open range",
            &[source, ("x-amz-copy-source-range", "bytes=5-")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "a suffix range",
            &[source, ("x-amz-copy-source-range", "bytes=-5")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "an ETag condition that fails",
            &[source, ("x-amz-copy-source-if-match", "\"other\"")],
            b"",
            412,
            "PreconditionFailed",
        ),
        (
            "a failing condition beside a range the source cannot satisfy",
            &[
                source,
                ("x-amz-copy-source-if-none-match", "\"50f7ce\""),
                ("x-amz-copy-source-range", "bytes=5-10"),
            ],
            b"",
            412,
            "PreconditionFailed",
        ),
        (
            "a date condition that is no date",
            &[source, ("x-amz-copy-source-if-modified-since", "yesterday")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "a list of entity tags",
            &[source, ("x-amz-copy-source-if-match", "\"a\", \"50f7ce\"")],
            b"",
            400,
            "InvalidArgument",
        ),
        (
            "a source header that is not served",
            &[
                source,
                (
                    "x-amz-copy-source-server-side-encryption-customer-algorithm",
                    "AES256",
                ),
            ],
            b"",
            501,
            "NotImplemented",
        ),
        ("a body", &[source], b"not a copy", 400, "InvalidRequest"),
    ];
    for (what, headers, body, status, code) in cases {
        let (answered, _, text) =
            signed_part_request(&gateway, "PUT", "/b/k", query, headers, body).await;
        assert_eq!(answered.as_u16(), *status, "{what}: {text}");
        assert!(
            text.contains(&format!("<Code>{code}</Code>")),
            "{what}: {text}"
        );
    }
    // Outside the signature, the header that makes the request a copy and each that changes
    // the copy: `403`, whether or not the request is otherwise a valid one.
    for (signed, unsigned) in [
        (&[][..], &[source][..]),
        (
            &[source][..],
            &[("x-amz-copy-source-range", "bytes=0-3")][..],
        ),
        (
            &[source][..],
            &[("x-amz-copy-source-if-match", "\"50f7ce\"")][..],
        ),
    ] {
        let (answered, _, text) =
            part_request(&gateway, "PUT", "/b/k", query, signed, unsigned, b"").await;
        assert_eq!(answered, StatusCode::FORBIDDEN, "{unsigned:?}: {text}");
        assert!(text.contains("<Code>AccessDenied</Code>"), "{text}");
    }
    assert!(
        gateway.parts.lock().unwrap().is_empty(),
        "a refused copy reached the seam"
    );
}

/// GetObjectTagging is served read-only (#1284): an object that exists has the empty tag set, a
/// key with no object is `404 NoSuchKey`, and every other tagging request keeps its `501`.
#[tokio::test]
async fn get_object_tagging_answers_the_empty_tag_set_and_nothing_else_of_tagging_is_served() {
    let gateway = Arc::new(PartsGateway::default());
    for query in [
        "tagging",
        "tagging=",
        "t%61gging",
        "tagging&x-id=GetObjectTagging",
    ] {
        let (status, _, body) =
            signed_part_request(&gateway, "GET", "/b/source", query, &[], b"").await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert!(
            body.ends_with(
                "<Tagging xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><TagSet/></Tagging>"
            ),
            "{query}: {body}"
        );
    }
    let (status, _, body) =
        signed_part_request(&gateway, "GET", "/b/absent", "tagging", &[], b"").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains("<Code>NoSuchKey</Code>"), "{body}");
    let (status, _, body) =
        signed_part_request(&gateway, "GET", "/b%2Fa/source", "tagging", &[], b"").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("<Code>InvalidBucketName</Code>"), "{body}");

    for (method, path, query) in [
        ("PUT", "/b/source", "tagging"),
        ("DELETE", "/b/source", "tagging"),
        ("HEAD", "/b/source", "tagging"),
        ("POST", "/b/source", "tagging"),
        ("GET", "/b", "tagging"),
        ("PUT", "/b", "tagging"),
        ("DELETE", "/b", "tagging"),
        ("GET", "/b/source", "tagging&versionId=3"),
        ("GET", "/b/source", "versionId=3&tagging"),
        ("GET", "/b/source", "tagging&acl"),
        ("GET", "/b/source", "tagging&uploadId=U"),
        ("GET", "/b/source", "tagging&unknown=1"),
    ] {
        let (status, _, body) = signed_part_request(&gateway, method, path, query, &[], b"").await;
        assert_eq!(
            status,
            StatusCode::NOT_IMPLEMENTED,
            "{method} {path}?{query}: {body}"
        );
    }
    assert!(gateway.parts.lock().unwrap().is_empty());
    assert_eq!(*gateway.puts.lock().unwrap(), 0, "no object PUT");
}

/// ListParts renders the seam's part set as a `ListPartsResult`: the part's number, its ETag
/// quoted, and its size.
#[tokio::test]
async fn list_parts_renders_the_seams_part_set() {
    let gateway = Arc::new(PartsGateway::default());
    let (status, _, body) =
        signed_part_request(&gateway, "GET", "/b/k", "uploadId=U", &[], b"").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for wanted in [
        "<ListPartsResult",
        "<UploadId>U</UploadId>",
        "<IsTruncated>false</IsTruncated>",
        "<Part><PartNumber>7</PartNumber>",
        "<ETag>&quot;5f1d0c7a&quot;</ETag><Size>11</Size></Part>",
    ] {
        assert!(body.contains(wanted), "{wanted} in {body}");
    }
}

/// Create is held to the object key limit beside the part verbs' checks: a key of 1,025 bytes is
/// refused `400 KeyTooLongError` before the seam, and one of 1,024 reaches it.
#[tokio::test]
async fn create_is_held_to_the_key_limit_before_the_seam() {
    let gateway = Arc::new(PartsGateway::default());
    let over = format!("/b/{}", "k".repeat(MAX_KEY_BYTES + 1));
    let (status, _, body) = signed_part_request(&gateway, "POST", &over, "uploads", &[], b"").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("<Code>KeyTooLongError</Code>"), "{body}");
    assert!(gateway.creates.lock().unwrap().is_empty());

    let at = format!("/b/{}", "k".repeat(MAX_KEY_BYTES));
    signed_part_request(&gateway, "POST", &at, "uploads", &[], b"").await;
    assert_eq!(
        gateway.creates.lock().unwrap().as_slice(),
        ["k".repeat(MAX_KEY_BYTES)],
        "a key at the limit reaches the seam"
    );
}

// --- Writes that ask for server-side encryption (issue #1295) --------------------------------
// The wire-level red→green discriminator is
// `crates/server/tests/s3_server_side_encryption_headers.rs`, over the real composition root.
// These two pin inside this crate which operations the rule covers, and which it leaves alone.

/// One write: its method, its query, the headers that make it the operation it is, and its body.
type DataWrite<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)], &'a [u8]);

/// Every write that stores object data is refused `501`, naming the header and not its value,
/// with nothing handed to the seam: PutObject, CopyObject, CreateMultipartUpload, UploadPart,
/// UploadPartCopy and CompleteMultipartUpload.
#[tokio::test]
async fn a_write_that_asks_for_encryption_never_reaches_the_seam() {
    let gateway = Arc::new(PartsGateway::default());
    let copy = ("x-amz-copy-source", "/b/source");
    let part = "partNumber=1&uploadId=u";
    let list = b"<CompleteMultipartUpload/>";
    let writes: [DataWrite<'_>; 6] = [
        ("PUT", "", &[], b"body"),
        ("PUT", "", &[copy], b""),
        ("POST", "uploads", &[], b""),
        ("PUT", part, &[], b"body"),
        ("PUT", part, &[copy], b""),
        ("POST", "uploadId=u", &[], list),
    ];
    for (method, query, headers, body) in writes {
        for name in [
            "x-amz-server-side-encryption",
            "x-amz-server-side-encryption-customer-key",
            "x-amz-server-side-encryption-some-later-name",
        ] {
            let what = format!("{method} /b/k?{query} {headers:?} with {name}");
            let headers = [headers, &[(name, "the-value-sent")]].concat();
            let (status, _, text) =
                signed_part_request(&gateway, method, "/b/k", query, &headers, body).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{what}: {text}");
            assert!(
                text.contains("<Code>NotImplemented</Code>")
                    && text.contains(&format!("`{name}`"))
                    && !text.contains("the-value-sent"),
                "{what}: {text}"
            );
        }
    }
    assert_eq!(*gateway.puts.lock().unwrap(), 0);
    assert!(gateway.creates.lock().unwrap().is_empty());
    assert!(gateway.parts.lock().unwrap().is_empty());
}

/// A multipart verb that stores no data is answered as it is without the header.
#[tokio::test]
async fn a_multipart_verb_that_stores_no_data_ignores_the_encryption_headers() {
    let gateway = Arc::new(PartsGateway::default());
    for (method, path, query) in [
        ("GET", "/b/k", "uploadId=u"),
        ("DELETE", "/b/k", "uploadId=u"),
        ("GET", "/b", "uploads"),
    ] {
        let plain = signed_part_request(&gateway, method, path, query, &[], b"").await;
        let asked = [("x-amz-server-side-encryption", "AES256")];
        let asked = signed_part_request(&gateway, method, path, query, &asked, b"").await;
        assert_eq!(asked.0, plain.0, "{method} {path}?{query}: {}", asked.2);
        assert!(
            !asked.2.contains("x-amz-server-side-encryption"),
            "{method} {path}?{query}: {}",
            asked.2
        );
    }
}
