//! CopyObject inside this crate (#766): what the wire test
//! (`crates/server/tests/s3_copy_object.rs`) cannot show. The double below fails the test when
//! it is asked for a HEAD, so every answer here comes from the one resolve the bytes came from;
//! and its write answers a time of its choosing, so the answer is shown to be the write's.

use super::*;

use wyrd_gateway_core::PublishedObject;

use crate::copy::{parse_copy_source, unreadable_date_condition, SourceRefusal};

const HOST: &str = "example.com";
const SECRET: &str = "secret";
/// 2023-11-14T22:13:20Z, and the source's own ETag, content type and bytes.
const SOURCE_MODIFIED: u64 = 1_700_000_000_000;
const SOURCE_ETAG: &str = "50f7ce";
const SOURCE_TYPE: &str = "text/x-source";
const SOURCE_BYTES: &[u8] = b"source bytes";

/// One write the seam was handed: key, bytes, declared length and content type.
type Written = (String, Vec<u8>, u64, Option<String>);

/// A backend holding one object, `/b/source`, stamped `source_modified`, whose write answers
/// `answer`.
struct CopyGateway {
    source_modified: Option<u64>,
    answer: std::sync::Mutex<Option<wyrd_traits::Result<PublishedObject>>>,
    resolves: std::sync::Mutex<Vec<String>>,
    written: std::sync::Mutex<Vec<Written>>,
}

impl CopyGateway {
    fn new(
        source_modified: Option<u64>,
        answer: wyrd_traits::Result<PublishedObject>,
    ) -> Arc<Self> {
        Arc::new(Self {
            source_modified,
            answer: std::sync::Mutex::new(Some(answer)),
            resolves: Default::default(),
            written: Default::default(),
        })
    }

    fn answering(answer: wyrd_traits::Result<PublishedObject>) -> Arc<Self> {
        Self::new(Some(SOURCE_MODIFIED), answer)
    }

    fn published(modified: Option<u64>) -> Arc<Self> {
        Self::answering(Ok(PublishedObject {
            etag: "c0b1ed".to_string(),
            modified,
        }))
    }

    fn of_a_source_stamped(source_modified: Option<u64>) -> Arc<Self> {
        Self::new(
            source_modified,
            Ok(PublishedObject {
                etag: "c0b1ed".to_string(),
                modified: None,
            }),
        )
    }

    /// Fail unless a copy of its source under `conditions` is served (`holds`), or is refused
    /// `412` with nothing written.
    async fn judges(self: Arc<Self>, conditions: &[(&str, &str)], holds: bool) {
        let (head, body) = copy(Arc::clone(&self), conditions).await;
        let written = self.written.lock().unwrap().len();
        if holds {
            assert_eq!(head.status, StatusCode::OK, "{conditions:?}: {body}");
            assert_eq!(written, 1, "{conditions:?}");
        } else {
            assert_eq!(
                head.status,
                StatusCode::PRECONDITION_FAILED,
                "{conditions:?}: {body}"
            );
            assert!(body.contains("<Code>PreconditionFailed</Code>"), "{body}");
            assert_eq!(written, 0, "{conditions:?}");
        }
    }
}

impl ContainerGateway for CopyGateway {}
impl MultipartGateway for CopyGateway {}

impl ObjectGateway for CopyGateway {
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
        panic!("a copy asks for what its write committed, not for the ETag alone")
    }

    async fn publish_object_streaming<S>(
        &self,
        key: &str,
        source: S,
        declared_len: u64,
        _expected: ContentHash,
        content_type: Option<String>,
    ) -> wyrd_traits::Result<PublishedObject>
    where
        S: futures_util::Stream<Item = wyrd_traits::Result<bytes::Bytes>> + Send + Unpin + 'static,
    {
        use futures_util::TryStreamExt;

        let pieces: Vec<bytes::Bytes> = source.try_collect().await?;
        self.written.lock().unwrap().push((
            key.to_string(),
            pieces.concat(),
            declared_len,
            content_type,
        ));
        self.answer.lock().unwrap().take().expect("one write")
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        self.resolves.lock().unwrap().push(key.to_string());
        if key != "b/source" {
            return Ok(None);
        }
        Ok(Some(ObjectRead {
            size: SOURCE_BYTES.len() as u64,
            stream: Box::pin(futures_util::stream::once(async {
                Ok(bytes::Bytes::from_static(SOURCE_BYTES))
            })),
            etag: Some(SOURCE_ETAG.to_string()),
            content_type: Some(SOURCE_TYPE.to_string()),
            modified: self.source_modified,
        }))
    }

    async fn head_object(&self, key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        panic!("a copy judges the generation it reads, never a separate HEAD (of {key})")
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        panic!("a copy deletes nothing")
    }
}

/// A signed `PUT` of `path` through the real router with `extra` headers signed too, and the body
/// that `body` makes from the seed signature and date (an `aws-chunked` body is signed from
/// them); answers the response's head and its body.
async fn signed_put<G>(
    gateway: Arc<G>,
    path: &str,
    extra: &[(&str, &str)],
    payload_hash: &str,
    body: impl FnOnce(&str, &str) -> Vec<u8>,
) -> (axum::http::response::Parts, String)
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    use tower::ServiceExt;

    let credentials = crate::sigv4::Credentials {
        access_key_id: "AKIA".to_string(),
        secret_access_key: SECRET.to_string(),
    };
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign_with_payload_hash_and_headers(
        "PUT",
        path,
        "",
        HOST,
        &amz_date,
        payload_hash,
        extra,
        &credentials,
        "us-east-1",
        "s3",
    );
    let (_, seed) = signed
        .authorization
        .rsplit_once("Signature=")
        .expect("the Authorization header ends in its signature");
    let body = body(seed, &amz_date);
    let mut request = axum::http::Request::builder()
        .method("PUT")
        .uri(path)
        .header("host", HOST)
        .header("authorization", &signed.authorization)
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.content_sha256)
        .header("content-length", body.len());
    for (name, value) in extra {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body)).expect("request");
    let router = S3Gateway::new(gateway, S3Config::new(vec![credentials])).router();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let (head, body) = router.oneshot(request).await.expect("answers").into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.expect("body");
        (head, String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
    .expect("the request completes within 30s")
}

/// A signed copy of `/b/source` to `/b/to` with an empty body.
async fn copy<G>(gateway: Arc<G>, extra: &[(&str, &str)]) -> (axum::http::response::Parts, String)
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    let mut headers = vec![("x-amz-copy-source", "/b/source")];
    headers.extend_from_slice(extra);
    let empty = crate::crypto::hex(&crate::crypto::sha256(b""));
    signed_put(gateway, "/b/to", &headers, &empty, |_, _| Vec::new()).await
}

/// §2 and §3: the bytes, length, content type and the conditionals' ETag and time all come from
/// the one resolve, and the answer's ETag and time are the write's, not the source's.
#[tokio::test]
async fn a_copy_uses_one_resolve_of_the_source_and_answers_what_the_write_committed() {
    // 2023-11-14T22:13:21Z: a second after the source's.
    let gateway = CopyGateway::published(Some(SOURCE_MODIFIED + 1_250));
    let (head, body) = copy(
        Arc::clone(&gateway),
        &[
            ("x-amz-copy-source-if-match", "\"50f7ce\""),
            (
                "x-amz-copy-source-if-modified-since",
                "Tue, 14 Nov 2023 22:13:19 GMT",
            ),
        ],
    )
    .await;
    assert_eq!(head.status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <CopyObjectResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <LastModified>2023-11-14T22:13:21.000Z</LastModified>\
         <ETag>&quot;c0b1ed&quot;</ETag></CopyObjectResult>"
    );
    assert_eq!(*gateway.resolves.lock().unwrap(), ["b/source"]);
    assert_eq!(
        *gateway.written.lock().unwrap(),
        [(
            "b/to".to_string(),
            SOURCE_BYTES.to_vec(),
            SOURCE_BYTES.len() as u64,
            Some(SOURCE_TYPE.to_string())
        )]
    );
}

/// §7: each condition fails on what the resolve said, as `412`, and nothing is written.
#[tokio::test]
async fn a_failed_condition_is_412_from_the_resolve_and_writes_nothing() {
    for (name, value) in [
        ("x-amz-copy-source-if-match", "\"other\""),
        ("x-amz-copy-source-if-none-match", "\"50f7ce\""),
        (
            "x-amz-copy-source-if-modified-since",
            "Tue, 14 Nov 2023 22:13:20 GMT",
        ),
        (
            "x-amz-copy-source-if-unmodified-since",
            "Tue, 14 Nov 2023 22:13:19 GMT",
        ),
    ] {
        CopyGateway::published(None)
            .judges(&[(name, value)], false)
            .await;
    }
}

/// The dates judge the time a HEAD of the source shows, which is never later than the present
/// (#768): over a source stamped two days ahead, a date one day ahead is not before that time.
/// Judged by the raw stamp, each condition here would answer the other way.
#[tokio::test]
async fn the_date_conditions_judge_the_time_a_head_of_the_source_shows() {
    const DAY: u64 = 86_400;
    let now_secs = crate::dates::epoch_secs_now().expect("a clock after 1970");
    let stamped = (now_secs + 2 * DAY) * 1_000;
    let tomorrow = http_date((now_secs + DAY) * 1_000).expect("a date before year 9999");
    for (name, holds) in [
        ("x-amz-copy-source-if-modified-since", false),
        ("x-amz-copy-source-if-unmodified-since", true),
    ] {
        CopyGateway::of_a_source_stamped(Some(stamped))
            .judges(&[(name, &tomorrow)], holds)
            .await;
    }
}

/// A source that stores no time (written before ADR-0047) cannot meet a date condition, so one
/// that has to be judged refuses the copy. An ETag condition that holds outranks the date it is
/// paired with, and only that one, as over a source that has a time.
#[tokio::test]
async fn a_date_condition_on_a_source_without_a_time_is_412_unless_an_etag_outranks_it() {
    // Each date is one the source's own time would meet, had it one.
    let since = (
        "x-amz-copy-source-if-modified-since",
        "Sun, 06 Nov 1994 08:49:37 GMT",
    );
    let unmodified = (
        "x-amz-copy-source-if-unmodified-since",
        "Fri, 31 Dec 9999 23:59:59 GMT",
    );
    let matches = ("x-amz-copy-source-if-match", "\"50f7ce\"");
    let none_match = ("x-amz-copy-source-if-none-match", "\"other\"");
    for (conditions, holds) in [
        (vec![], true),
        (vec![since], false),
        (vec![unmodified], false),
        (vec![matches, unmodified], true),
        (vec![none_match, since], true),
        (vec![matches, since], false),
        (vec![none_match, unmodified], false),
        (vec![matches, unmodified, none_match, since], true),
    ] {
        CopyGateway::of_a_source_stamped(None)
            .judges(&conditions, holds)
            .await;
        // The same conditions over a source that has a time all hold.
        CopyGateway::published(None).judges(&conditions, true).await;
    }
}

/// A date that names no instant is `400` before the source is resolved, even beside an ETag
/// condition that outranks it. The wire test shows the destination unchanged.
#[tokio::test]
async fn a_date_that_cannot_be_read_is_400_before_the_source_is_resolved() {
    for (name, outranked_by, etag) in [
        (
            "x-amz-copy-source-if-modified-since",
            "x-amz-copy-source-if-none-match",
            "\"other\"",
        ),
        (
            "x-amz-copy-source-if-unmodified-since",
            "x-amz-copy-source-if-match",
            "\"50f7ce\"",
        ),
    ] {
        let date = (name, "1994-11-06T08:49:37Z");
        for conditions in [vec![date], vec![date, (outranked_by, etag)]] {
            let gateway = CopyGateway::published(None);
            let (head, body) = copy(Arc::clone(&gateway), &conditions).await;
            assert_eq!(head.status, StatusCode::BAD_REQUEST, "{conditions:?}");
            assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
            assert!(body.contains(name), "the answer names the header: {body}");
            assert!(gateway.resolves.lock().unwrap().is_empty());
            assert!(gateway.written.lock().unwrap().is_empty());
        }
    }
}

/// A date header that is not text is unreadable too. `sigv4::verify` refuses a signed header it
/// cannot read, so no request gets this far with one; the check does not lean on that.
#[test]
fn a_date_condition_is_readable_only_as_an_http_date_in_text() {
    let now_secs = Some(SOURCE_MODIFIED / 1_000);
    for name in [
        "x-amz-copy-source-if-modified-since",
        "x-amz-copy-source-if-unmodified-since",
    ] {
        let unreadable = |value: &[u8]| {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(name, HeaderValue::from_bytes(value).unwrap());
            unreadable_date_condition(&headers, now_secs)
        };
        // The three forms RFC 9110 has a recipient accept.
        for date in [
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "Sunday, 06-Nov-94 08:49:37 GMT",
            "Sun Nov  6 08:49:37 1994",
        ] {
            assert_eq!(unreadable(date.as_bytes()), None, "{date}");
        }
        for value in [
            &b""[..],
            b"tomorrow",
            b"\xff",
            b"Sun, 06 Nov 1994 08:49:37 \xc3\xa9",
        ] {
            assert_eq!(unreadable(value), Some(name), "{value:?}");
        }
    }
    assert_eq!(
        unreadable_date_condition(&axum::http::HeaderMap::new(), now_secs),
        None
    );
}

/// The answered time is shown as a HEAD would show it: a stored time in the future is the
/// response's own `Date`, never later than it (#768).
#[tokio::test]
async fn a_future_stored_time_is_answered_as_the_responses_own_date() {
    let (head, body) = copy(CopyGateway::published(Some(u64::MAX - 1)), &[]).await;
    assert_eq!(head.status, StatusCode::OK, "{body}");
    let date = head.headers["date"].to_str().unwrap();
    let date_secs = parse_imf_fixdate(date).expect("an IMF-fixdate");
    let shown = iso8601(date_secs * 1_000).unwrap();
    assert!(
        body.contains(&format!("<LastModified>{shown}</LastModified>")),
        "Date {date}: {body}"
    );
}

/// A gateway that does not report the time it committed (the seam's default) has it left out:
/// never invented, and never taken from the source.
#[tokio::test]
async fn a_time_the_gateway_does_not_report_is_left_out() {
    let (head, body) = copy(Arc::new(DefaultSeam(CopyGateway::published(None))), &[]).await;
    assert_eq!(head.status, StatusCode::OK, "{body}");
    assert!(!body.contains("LastModified"), "{body}");
    assert!(
        body.contains("<ETag>&quot;defa01&quot;</ETag>"),
        "the ETag of the default's own PUT: {body}"
    );
}

/// The seam types the ETag as an opaque string. One the answer cannot carry is left out, so the
/// client can still read that the copy was made: XML 1.0 has no place for U+FFFE or U+FFFF,
/// which an `ETag` header may hold, and the header's grammar has none for a quote.
#[tokio::test]
async fn an_etag_the_answer_cannot_carry_is_left_out() {
    for (etag, shown) in [
        ("tag\u{FFFE}", None),
        ("\u{FFFF}", None),
        ("a\"b", None),
        // Their neighbour is a character XML has, and markup is escaped.
        ("tag\u{FFFD}", Some("tag\u{FFFD}")),
        ("a&<b", Some("a&amp;&lt;b")),
    ] {
        let gateway = CopyGateway::answering(Ok(PublishedObject {
            etag: etag.to_string(),
            modified: Some(SOURCE_MODIFIED),
        }));
        let (head, body) = copy(gateway, &[]).await;
        assert_eq!(head.status, StatusCode::OK, "{etag:?}: {body}");
        let shown = shown.map_or(String::new(), |tag| {
            format!("<ETag>&quot;{tag}&quot;</ETag>")
        });
        assert_eq!(
            body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <CopyObjectResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LastModified>2023-11-14T22:13:20.000Z</LastModified>{shown}</CopyObjectResult>"
            ),
            "{etag:?}"
        );
    }
}

/// [`CopyGateway`] with the seam's default `publish_object_streaming` over a PUT.
struct DefaultSeam(Arc<CopyGateway>);

impl ContainerGateway for DefaultSeam {}
impl MultipartGateway for DefaultSeam {}

impl ObjectGateway for DefaultSeam {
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
        Ok("defa01".to_string())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        Arc::clone(&self.0).get_object_streaming(key).await
    }

    async fn head_object(&self, key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        self.0.head_object(key).await
    }

    async fn delete_object(&self, key: &str) -> wyrd_traits::Result<bool> {
        self.0.delete_object(key).await
    }
}

/// A source that read back shorter than its stored size is the gateway's fault. The write path
/// reports it as a body unlike its declared length, which from a PUT is `400 IncompleteBody`.
#[tokio::test]
async fn a_source_shorter_than_its_size_is_500_never_the_clients_fault() {
    let short = GatewayError::LengthMismatch { declared: 12 };
    let (head, body) = copy(CopyGateway::answering(Err(short.into())), &[]).await;
    assert_eq!(head.status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert!(body.contains("<Code>InternalError</Code>"), "{body}");

    // Any other refusal of the write answers as a PUT's does.
    let conflict = CopyGateway::answering(Err(GatewayError::Conflict.into()));
    let (head, body) = copy(conflict, &[]).await;
    assert_eq!(head.status, StatusCode::CONFLICT, "{body}");
}

/// An `aws-chunked` client frames even an empty body, so the frame around nothing is a copy's
/// empty body; one around something is refused, and so is a frame whose signature is wrong.
#[tokio::test]
async fn an_aws_chunked_copy_is_served_only_when_it_frames_nothing() {
    let framed = |content: &'static [u8], forge: bool| {
        move |seed: &str, amz_date: &str| {
            let date = &amz_date[..8];
            let ctx = sigv4::StreamingContext {
                seed_signature: seed.to_string(),
                signing_key: sigv4::signing_key_for(SECRET, date, "us-east-1", "s3"),
                date_time: amz_date.to_string(),
                scope: format!("{date}/us-east-1/s3/aws4_request"),
                signed: true,
                trailer: None,
                decoded_content_length: Some(content.len() as u64),
            };
            let mut out = Vec::new();
            let mut previous = ctx.seed_signature.clone();
            let chunks = [content, &[][..]];
            for data in chunks.iter().skip(usize::from(content.is_empty())) {
                let sig = streaming::sign_chunk(&ctx, &previous, data);
                let sent = if forge { "0".repeat(64) } else { sig.clone() };
                out.extend(format!("{:x};chunk-signature={sent}\r\n", data.len()).bytes());
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
                previous = sig;
            }
            out
        }
    };
    for (content, forge, status, code) in [
        (&b""[..], false, StatusCode::OK, "<CopyObjectResult"),
        (&b"x"[..], false, StatusCode::BAD_REQUEST, "InvalidRequest"),
        (
            &b""[..],
            true,
            StatusCode::FORBIDDEN,
            "SignatureDoesNotMatch",
        ),
    ] {
        let gateway = CopyGateway::published(None);
        let length = content.len().to_string();
        let (head, body) = signed_put(
            Arc::clone(&gateway),
            "/b/to",
            &[
                ("content-encoding", "aws-chunked"),
                ("x-amz-copy-source", "/b/source"),
                ("x-amz-decoded-content-length", &length),
            ],
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            framed(content, forge),
        )
        .await;
        assert_eq!(head.status, status, "{content:?}, forged {forge}: {body}");
        assert!(body.contains(code), "{content:?}, forged {forge}: {body}");
        assert_eq!(
            gateway.written.lock().unwrap().len(),
            usize::from(status == StatusCode::OK)
        );
    }
}

/// §6: how a source is spelled, and what it names.
#[test]
fn a_copy_source_is_decoded_once_and_split_at_its_first_slash() {
    for (raw, want) in [
        ("/b/k", "b/k"),
        ("b/k", "b/k"),
        ("/b/d/k", "b/d/k"),
        ("%2Fb%2Fk", "b/k"),
        // Only the one leading slash is taken off: this key starts with a slash.
        ("/b//k", "b//k"),
        ("b/a+b", "b/a+b"),
        ("b/a%20b", "b/a b"),
        ("b/a%2520b", "b/a%20b"),
        ("b/k%3FversionId=1", "b/k?versionId=1"),
        ("b/%C3%A9", "b/é"),
        ("b/%c3%a9", "b/é"),
    ] {
        assert_eq!(parse_copy_source(raw), Ok(want.to_string()), "{raw}");
    }
    for raw in ["b/k?versionId=1", "b/k?versionId=", "b/k?x=1&version%49d=2"] {
        assert_eq!(
            parse_copy_source(raw),
            Err(SourceRefusal::Versioned),
            "{raw}"
        );
    }
    for raw in [
        "", "/", "b", "/b", "/b/", "//k", "//b/k", "b/k?", "b/k?acl", "b/%", "b/%2", "b/%zz",
        "b/%+1", "b/%FF", "b/%C3", "b/a b", "b/a\tb",
    ] {
        assert!(
            matches!(parse_copy_source(raw), Err(SourceRefusal::Malformed(_))),
            "{raw:?}: {:?}",
            parse_copy_source(raw)
        );
    }
}

/// A copy onto itself is committed against the version it read. A source with no publication
/// time has no version to hold the commit to, so it is refused and nothing is written.
#[tokio::test]
async fn a_self_copy_of_an_object_without_a_version_is_501_and_writes_nothing() {
    let gateway = CopyGateway::of_a_source_stamped(None);
    let headers = [
        ("x-amz-copy-source", "/b/source"),
        ("x-amz-metadata-directive", "REPLACE"),
    ];
    let empty = crate::crypto::hex(&crate::crypto::sha256(b""));
    let (head, body) = signed_put(
        Arc::clone(&gateway),
        "/b/source",
        &headers,
        &empty,
        |_, _| Vec::new(),
    )
    .await;
    assert_eq!(head.status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(gateway.written.lock().unwrap().is_empty());
}

/// An ETag condition that is not one tag is refused, not judged: judged as one, a list holding
/// the source's tag would pass `if-none-match` and overwrite the destination.
#[tokio::test]
async fn a_source_etag_condition_that_is_not_one_tag_is_400_and_writes_nothing() {
    for name in [
        "x-amz-copy-source-if-match",
        "x-amz-copy-source-if-none-match",
    ] {
        for value in [
            "\"50f7ce\", \"other\"",
            "\"\"50f7ce\"\"",
            "\"50f7ce",
            "\"\"",
        ] {
            let gateway = CopyGateway::published(None);
            let (head, body) = copy(Arc::clone(&gateway), &[(name, value)]).await;
            assert_eq!(
                head.status,
                StatusCode::BAD_REQUEST,
                "{name} {value}: {body}"
            );
            assert!(gateway.written.lock().unwrap().is_empty(), "{name} {value}");
        }
    }
}
