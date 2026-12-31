use super::*;

#[test]
fn percent_decode_recovers_the_true_key() {
    // The real-SDK break: `my file.txt` arrives as `my%20file.txt` and must be stored
    // under the decoded key, not the literal `%20` form.
    assert_eq!(percent_decode_utf8("my%20file.txt"), "my file.txt");
    assert_eq!(percent_decode_utf8("a%2Fb"), "a/b");
    assert_eq!(percent_decode_utf8("plain-key"), "plain-key");
    // `+` is a literal in a path segment, not a space.
    assert_eq!(percent_decode_utf8("a+b"), "a+b");
    // A malformed escape passes through rather than erroring.
    assert_eq!(percent_decode_utf8("100%done"), "100%done");
}

#[test]
fn xml_escape_neutralises_markup_injection() {
    // An attacker-influenced signed-header name cannot break out of <Message>.
    assert_eq!(
        xml_escape("signed header `<x>&\"'` absent"),
        "signed header `&lt;x&gt;&amp;&quot;&apos;` absent"
    );
    assert_eq!(xml_escape("NoSuchKey"), "NoSuchKey");
}

/// The shared escaper's output reads back through a conforming XML 1.0 parser as the string
/// that went in, for every string whose characters XML 1.0 can carry (#668). A raw carriage
/// return would read back as a line feed (XML 1.0 §2.11); it is written as `&#xD;`, which reads
/// back as itself. Every string without a carriage return escapes exactly as before: the five
/// predefined entities and nothing else.
#[test]
fn xml_escape_round_trips_through_a_parser_carriage_returns_included() {
    for text in [
        "cr\rkey",
        "crlf\r\nkey",
        "\r",
        "\r\r\n\n",
        "lf\nkey",
        "tab\tkey",
        "a&b<c>\"d'e",
        "é and 日本",
        "",
    ] {
        let escaped = xml_escape(text);
        assert!(
            !escaped.contains('\r'),
            "no raw carriage return goes out: {escaped:?}"
        );
        let document = format!("<Key>{escaped}</Key>");
        let parsed = roxmltree::Document::parse(&document)
            .unwrap_or_else(|e| panic!("{document:?} is not well-formed: {e}"));
        let read = parsed.root_element().text().unwrap_or_default();
        assert_eq!(read, text, "{text:?} read back through {document:?}");
    }
    assert_eq!(xml_escape("cr\rkey"), "cr&#xD;key");
    for unchanged in [
        "k",
        "a&b<c>\"d'e",
        "lf\nkey",
        "tab\tkey",
        "ctl\u{1}key",
        "é",
    ] {
        let five_entities = unchanged
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&apos;");
        assert_eq!(xml_escape(unchanged), five_entities, "{unchanged:?}");
    }
}

/// `CreateMultipartUpload`'s answer names the bucket and key it was asked for, each reading back
/// through a conforming XML 1.0 parser as itself, carriage returns included (#668). A name
/// holding a character XML 1.0 cannot carry at all (U+0001) is left out of the document whole,
/// never sent raw or altered, and the document stays well-formed and still carries the upload id.
#[tokio::test]
async fn initiate_response_names_what_xml_can_carry_and_leaves_out_what_it_cannot() {
    const UPLOAD_ID: &str = "0123456789abcdef0123456789abcdef";
    async fn parsed(bucket: &str, key: &str) -> (Vec<u8>, String) {
        let response = initiate_response(bucket, key, UPLOAD_ID);
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the body");
        let text = String::from_utf8(body.to_vec()).expect("UTF-8");
        (body.to_vec(), text)
    }
    fn element(document: &roxmltree::Document<'_>, name: &str) -> Option<String> {
        document
            .root_element()
            .children()
            .find(|node| node.has_tag_name(("http://s3.amazonaws.com/doc/2006-03-01/", name)))
            .map(|node| node.text().unwrap_or_default().to_string())
    }

    for key in ["k", "cr\rkey", "crlf\r\nkey", "a&b<c>"] {
        let (bytes, text) = parsed("b", key).await;
        assert!(!bytes.contains(&b'\r'), "no raw carriage return: {text:?}");
        let document = roxmltree::Document::parse(&text).expect("well-formed");
        assert_eq!(element(&document, "Bucket").as_deref(), Some("b"));
        assert_eq!(element(&document, "Key").as_deref(), Some(key), "{text:?}");
        assert_eq!(element(&document, "UploadId").as_deref(), Some(UPLOAD_ID));
    }

    let (bytes, text) = parsed("b", "ctl\u{1}key").await;
    assert!(!bytes.contains(&0x01), "no U+0001 byte: {text:?}");
    let document = roxmltree::Document::parse(&text).expect("well-formed");
    assert_eq!(
        element(&document, "Key"),
        None,
        "the key is left out: {text:?}"
    );
    assert_eq!(element(&document, "Bucket").as_deref(), Some("b"));
    assert_eq!(element(&document, "UploadId").as_deref(), Some(UPLOAD_ID));
}

#[test]
fn content_type_header_falls_back_when_the_stored_value_is_not_a_valid_header() {
    // A well-formed stored type is rendered verbatim.
    assert_eq!(
        content_type_header(Some("text/plain; charset=utf-8")),
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    // No stored type -> the S3 default (an old record, or a PUT that declared none).
    assert_eq!(
        content_type_header(None),
        HeaderValue::from_static("application/octet-stream"),
    );
    // A stored type that is NOT a valid HTTP header value (control bytes / CRLF, which
    // the seam commits verbatim and #504/#506 can pass through) degrades to the default
    // instead of yielding an error the GET builder would `.expect(...)`-panic on.
    assert_eq!(
        content_type_header(Some("text/plain\r\ninjected: header")),
        HeaderValue::from_static("application/octet-stream"),
    );
    assert_eq!(
        content_type_header(Some("bad\u{0}byte")),
        HeaderValue::from_static("application/octet-stream"),
    );
}

#[test]
fn etag_header_renders_only_well_formed_entity_tags() {
    // The value this path actually mints — a lowercase-hex digest — renders quoted.
    assert_eq!(
        etag_header("0badc0de0badc0de"),
        Some(HeaderValue::from_static("\"0badc0de0badc0de\"")),
    );
    // Not a valid HTTP header value (CR/LF) — degrades to no header.
    assert_eq!(etag_header("0badc0de\r\ninjected: header"), None);
    // A VALID header value that is not a valid entity-tag (RFC 7232 §2.3): an
    // embedded `"` passes `HeaderValue`'s byte check but would quote to the
    // malformed `"abc"def"` — strict clients and caches may reject the response,
    // defeating the degradation. It must be omitted, not sent malformed.
    assert_eq!(etag_header("abc\"def"), None);
    // Spaces are header-valid but outside `etagc` too.
    assert_eq!(etag_header("abc def"), None);
}

#[test]
fn a_contents_row_omits_last_modified_when_the_store_never_recorded_one() {
    // An object whose metadata predates the timestamp model (`modified: None`) must NOT
    // be rendered with a fabricated epoch `<LastModified>1970-01-01…`: sync tools compare
    // `LastModified` to decide whether to transfer, and a zero backfill makes every local
    // copy look newer, silently leaving stale content in place. The element is omitted —
    // the same degradation the absent ETag right beside it already uses.
    // The clock is a day past the recorded time, so the cap (#768) leaves it as recorded.
    let now_secs = Some(1_700_086_400);
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "old-object".to_string(),
            size: 3,
            etag: None,
            modified: None,
        },
        false,
        now_secs,
    );
    assert!(
        !out.contains("<LastModified>"),
        "an unrecorded modified time must be omitted, never backfilled: {out}"
    );

    // A recorded timestamp still renders.
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "new-object".to_string(),
            size: 3,
            etag: None,
            modified: Some(1_700_000_000_000),
        },
        false,
        now_secs,
    );
    assert!(
        out.contains(&format!(
            "<LastModified>{}</LastModified>",
            iso8601(1_700_000_000_000).expect("in-range instant renders")
        )),
        "a recorded modified time renders as ISO-8601: {out}"
    );
}

/// A listing row's `<LastModified>` is the shown time (#768, RFC 9110 §8.8.2.1): a stored
/// time later than the response's clock reading is rendered as that reading, in whole
/// seconds, exactly as the `Last-Modified` header of a HEAD of the same object would be
/// (#767), and a stored time past year 9999 is shown rather than omitted.
#[test]
fn a_contents_row_shows_a_future_recorded_time_as_the_clock() {
    const NOW: u64 = 1_700_000_000;
    for stored in [
        NOW * 1_000 + 1,
        NOW * 1_000 + 3_600_000,
        253_402_300_800_000,
        u64::MAX,
    ] {
        let mut out = String::new();
        render_contents(
            &mut out,
            &ListedObject {
                key: "ahead".to_string(),
                size: 3,
                etag: None,
                modified: Some(stored),
            },
            false,
            Some(NOW),
        );
        assert!(
            out.contains("<LastModified>2023-11-14T22:13:20.000Z</LastModified>"),
            "stored {stored}: {out}"
        );
    }
    // Inside the clock's own second the row shows that second: stored and clock agree.
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "now".to_string(),
            size: 3,
            etag: None,
            modified: Some(NOW * 1_000 + 999),
        },
        false,
        Some(NOW),
    );
    assert!(
        out.contains("<LastModified>2023-11-14T22:13:20.000Z</LastModified>"),
        "{out}"
    );
}

#[test]
fn listing_and_header_formatters_both_truncate_to_whole_seconds() {
    // #767: the listing's `<LastModified>` and the `Last-Modified` header name the same
    // instant at one-second granularity for every stored value — on a second boundary,
    // off it, at the last millisecond of a second, and at the last renderable millisecond.
    for (millis, iso, imf) in [
        (
            1_700_000_000_000,
            "2023-11-14T22:13:20.000Z",
            "Tue, 14 Nov 2023 22:13:20 GMT",
        ),
        (
            1_700_000_000_750,
            "2023-11-14T22:13:20.000Z",
            "Tue, 14 Nov 2023 22:13:20 GMT",
        ),
        (
            1_700_000_000_999,
            "2023-11-14T22:13:20.000Z",
            "Tue, 14 Nov 2023 22:13:20 GMT",
        ),
        (
            253_402_300_799_999,
            "9999-12-31T23:59:59.000Z",
            "Fri, 31 Dec 9999 23:59:59 GMT",
        ),
    ] {
        assert_eq!(iso8601(millis).as_deref(), Some(iso), "iso8601({millis})");
        assert_eq!(
            http_date(millis).as_deref(),
            Some(imf),
            "http_date({millis})"
        );
    }
}

#[test]
fn the_shown_time_is_the_earlier_of_the_stored_time_and_the_clock() {
    // #768 / RFC 9110 §8.8.2.1. `NOW` is the serving clock in whole seconds:
    // 2023-11-14T22:13:20Z.
    const NOW: u64 = 1_700_000_000;
    const NOW_IMF: &str = "Tue, 14 Nov 2023 22:13:20 GMT";
    // A past stored time is shown as stored, so it renders its own second.
    assert_eq!(
        shown_modified(Some(1_699_999_000_750), Some(NOW)),
        Some(1_699_999_000_750)
    );
    // A stored time inside the clock's own second shows that same second.
    assert_eq!(
        shown_modified(Some(NOW * 1_000 + 250), Some(NOW)).map(|m| m / 1_000),
        Some(NOW)
    );
    // A future stored time, however far ahead, is shown as the clock.
    assert_eq!(
        shown_modified(Some(NOW * 1_000 + 3_600_000), Some(NOW)),
        Some(NOW * 1_000)
    );
    assert_eq!(shown_modified(Some(u64::MAX), Some(NOW)), Some(NOW * 1_000));
    // No stored time: nothing to show (the field is omitted, never fabricated).
    assert_eq!(shown_modified(None, Some(NOW)), None);
    // The `Date` comes from the same reading, so a capped time renders exactly as it.
    assert_eq!(
        date_header(Some(NOW)),
        Some(HeaderValue::from_static(NOW_IMF))
    );
    assert_eq!(
        shown_modified(Some(u64::MAX), Some(NOW))
            .and_then(http_date)
            .as_deref(),
        Some(NOW_IMF)
    );
    assert_eq!(
        shown_modified(Some(u64::MAX), Some(NOW))
            .and_then(iso8601)
            .as_deref(),
        Some("2023-11-14T22:13:20.000Z")
    );
    // A clock past year 9999 caps (the stored time is later still) but renders no `Date`,
    // which is left to hyper; `http_date` declines the five-digit year as before.
    assert_eq!(date_header(Some(253_402_300_800)), None);
}

/// A clock that cannot be read as a time after the epoch (`epoch_secs_now()` is `None`)
/// caps nothing and writes no `Date`: the stored time is shown as stored, the `Date` is
/// left to hyper (RFC 9110 §6.6.1), and no object is ever shown as modified in 1970 — the
/// value a `0` fallback for the clock would have produced on every surface.
#[test]
fn a_clock_that_cannot_be_read_caps_nothing_and_writes_no_date() {
    const STORED: u64 = 1_700_000_000_250;
    const STORED_IMF: &str = "Tue, 14 Nov 2023 22:13:20 GMT";
    const NO_CLOCK: Option<u64> = None;

    // The pure helpers: nothing capped (a far-future time included), no `Date`.
    assert_eq!(shown_modified(Some(STORED), NO_CLOCK), Some(STORED));
    assert_eq!(shown_modified(Some(u64::MAX), NO_CLOCK), Some(u64::MAX));
    assert_eq!(shown_modified(None, NO_CLOCK), None);
    assert_eq!(date_header(NO_CLOCK), None);

    // The `200`/`206` renderer: the stored time, and no `Date` written by the handler.
    let response = apply_object_headers(
        Response::builder().status(StatusCode::OK),
        None,
        Some("0badc0de0badc0de"),
        Some(STORED),
        NO_CLOCK,
    )
    .body(Body::empty())
    .expect("response");
    let header = |response: &Response, name: &str| {
        response
            .headers()
            .get(name)
            .map(|v| v.to_str().expect("ascii").to_owned())
    };
    assert_eq!(
        header(&response, "last-modified").as_deref(),
        Some(STORED_IMF)
    );
    assert_eq!(header(&response, "date"), None);

    // The `304` renderer likewise.
    let not_modified = not_modified_response(Some("0badc0de0badc0de"), Some(STORED), NO_CLOCK);
    assert_eq!(
        header(&not_modified, "last-modified").as_deref(),
        Some(STORED_IMF)
    );
    assert_eq!(header(&not_modified, "date"), None);

    // A listing row shows the stored time; a stored time no renderer can show is omitted,
    // as before the cap (there is no clock reading to show instead).
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "stored".to_string(),
            size: 3,
            etag: None,
            modified: Some(STORED),
        },
        false,
        NO_CLOCK,
    );
    assert!(
        out.contains("<LastModified>2023-11-14T22:13:20.000Z</LastModified>"),
        "{out}"
    );
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "far-future".to_string(),
            size: 3,
            etag: None,
            modified: Some(u64::MAX),
        },
        false,
        NO_CLOCK,
    );
    assert!(!out.contains("<LastModified>"), "{out}");
    assert!(!out.contains("1970"), "{out}");

    // The date preconditions still judge an IMF-fixdate (which needs no pivot) against the
    // stored time: not modified since its own second, modified since the second before.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("if-modified-since", HeaderValue::from_static(STORED_IMF));
    assert!(matches!(
        evaluate_conditionals(
            &Conditionals::from_headers(&headers),
            None,
            Some(STORED),
            NO_CLOCK
        ),
        Some(Precondition::NotModified)
    ));
    headers.insert(
        "if-modified-since",
        HeaderValue::from_static("Tue, 14 Nov 2023 22:13:19 GMT"),
    );
    assert!(evaluate_conditionals(
        &Conditionals::from_headers(&headers),
        None,
        Some(STORED),
        NO_CLOCK
    )
    .is_none());
}

#[test]
fn a_contents_row_omits_unpresentable_recorded_metadata() {
    // A RECORDED value can still be unpresentable; each degrades by omission so one
    // pathological record cannot poison the whole listing document (the GET path's
    // established behaviour, applied to the listing renderer).
    //
    // A `modified` past year 9999 has no valid RFC-3339 rendering (a five-digit year) —
    // the same bound `http_date` applies to the `Last-Modified` header on GET. With a clock
    // reading it is shown as that reading (#768, `a_contents_row_shows_a_future_recorded_
    // time_as_the_clock`); handed none to cap it at, the renderer still omits it rather
    // than emitting the malformed value.
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "far-future".to_string(),
            size: 3,
            etag: None,
            modified: Some(253_402_300_800_000),
        },
        false,
        None,
    );
    assert!(
        !out.contains("<LastModified>"),
        "a year-10000+ modified time must be omitted, not rendered malformed: {out}"
    );

    // A stored ETag that is not a well-formed entity-tag (here: an XML-1.0-forbidden
    // control byte `xml_escape` cannot neutralise) is omitted via the same `etag_header`
    // validation the GET path uses — never emitted into the document.
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "corrupt-etag".to_string(),
            size: 3,
            etag: Some("abc\u{0008}def".to_string()),
            modified: None,
        },
        false,
        None,
    );
    assert!(
        !out.contains("<ETag>"),
        "a malformed stored ETag must be omitted from the listing: {out}"
    );

    // The well-formed baseline still renders quoted.
    let mut out = String::new();
    render_contents(
        &mut out,
        &ListedObject {
            key: "ok".to_string(),
            size: 3,
            etag: Some("0badc0de0badc0de".to_string()),
            modified: None,
        },
        false,
        None,
    );
    assert!(
        out.contains("<ETag>&quot;0badc0de0badc0de&quot;</ETag>"),
        "a well-formed stored ETag renders S3-quoted (then XML-escaped): {out}"
    );
}

/// A gateway whose stored object carries a caller-chosen `content_type` and `etag` — used
/// to drive the real GET wire arm with a **malformed** stored value (ADR-0047: the seam
/// commits the client's declared type verbatim, and the stored etag is decoded liberally
/// per ADR-0045, so store corruption / out-of-band edits / #504/#506 can leave arbitrary
/// strings on either field).
struct StoredMetaGateway {
    content_type: Option<String>,
    etag: Option<String>,
    modified: Option<u64>,
    /// What a listing of any bucket returns (the bucket exists; empty by default).
    listed: Vec<ListedObject>,
    /// An entry that ends the listing's page, with more after it. `None` for a last page.
    more_after: Option<ListingEntry>,
    /// Every listing request the wire made of the seam, as [`asking`] writes it.
    asked: std::sync::Mutex<Vec<String>>,
}

/// `request` as text, to be kept past the call it was made in.
fn asking(request: &ListingRequest<'_>) -> String {
    format!("{request:?}")
}

impl StoredMetaGateway {
    /// The well-formed baseline — a valid stored etag, no content type, and an in-range
    /// modified time — that each test then perturbs on exactly the field it exercises.
    fn new() -> Self {
        Self {
            content_type: None,
            etag: Some("0badc0de0badc0de".to_string()),
            modified: Some(1_700_000_000_000),
            listed: Vec::new(),
            more_after: None,
            asked: std::sync::Mutex::default(),
        }
    }
}

impl ContainerGateway for StoredMetaGateway {
    async fn list_container(
        &self,
        _container: &str,
        request: ListingRequest<'_>,
    ) -> wyrd_traits::Result<Option<ListingPage>> {
        self.asked.lock().unwrap().push(asking(&request));
        let entries = self.listed.iter().cloned().map(ListingEntry::Object);
        Ok(Some(ListingPage {
            entries: entries.chain(self.more_after.clone()).collect(),
            more: self.more_after.is_some(),
        }))
    }
}

impl MultipartGateway for StoredMetaGateway {}

impl ObjectGateway for StoredMetaGateway {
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
        // The seam types the committed ETag as an opaque `String`; hand back whatever
        // the test configured, exactly as a foreign `ObjectGateway` implementation may.
        Ok(self.etag.clone().unwrap_or_default())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        _key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        let body = bytes::Bytes::from_static(b"object-body");
        Ok(Some(ObjectRead {
            size: body.len() as u64,
            stream: Box::pin(futures_util::stream::once(async move { Ok(body) })),
            etag: self.etag.clone(),
            content_type: self.content_type.clone(),
            modified: self.modified,
        }))
    }

    async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        Ok(Some(ObjectMeta {
            size: 11, // b"object-body".len()
            etag: self.etag.clone(),
            content_type: self.content_type.clone(),
            modified: self.modified,
        }))
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        Ok(false)
    }
}

/// Drive a signed `method` request with `body` at `/bucket/key` through the REAL router
/// against `gateway`, returning the response. Shared by the malformed-metadata degradation
/// tests so each exercises the production dispatch → wire arm → response builder, not a
/// stand-in.
async fn signed_through_router(
    gateway: Arc<StoredMetaGateway>,
    method: &str,
    body: &'static [u8],
) -> Response {
    signed_request_through_router(gateway, method, "/bucket/key", "", &[], body).await
}

/// [`signed_through_router`] generalised: a signed `method` request for `path` with the
/// canonical `query` (signed too, as a listing's is) and the unsigned `extra` headers,
/// through the REAL router against `gateway`.
async fn signed_request_through_router(
    gateway: Arc<StoredMetaGateway>,
    method: &str,
    path: &str,
    query: &str,
    extra: &[(&str, &str)],
    body: &'static [u8],
) -> Response {
    use tower::ServiceExt;

    let creds = crate::sigv4::Credentials {
        access_key_id: "AKIA".to_string(),
        secret_access_key: "secret".to_string(),
    };
    let router = S3Gateway::new(gateway, S3Config::new(vec![creds.clone()])).router();

    let host = "example.com";
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign(
        method,
        path,
        query,
        host,
        &amz_date,
        body,
        &creds,
        "us-east-1",
        "s3",
    );
    let uri = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let mut request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("host", host)
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256)
        // The declared length an HTTP client always sends; a PUT without one is
        // refused `411` (#671).
        .header("content-length", body.len());
    for (name, value) in extra {
        request = request.header(*name, *value);
    }
    router
        .oneshot(request.body(Body::from(body)).expect("request"))
        .await
        .expect("the router answers without panicking")
}

async fn signed_get_through_router(gateway: Arc<StoredMetaGateway>) -> Response {
    signed_through_router(gateway, "GET", b"").await
}

/// This host's clock in whole epoch seconds, the source the handlers' one reading
/// (`epoch_secs_now`) comes from, so readings taken around a request bracket it.
fn wall_secs() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs()
}

/// The named header of `response` as text, or a panic naming it.
fn header_text(response: &Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .unwrap_or_else(|| panic!("the response carries {name}"))
        .to_str()
        .expect("ascii")
        .to_owned()
}

/// `response`'s `Last-Modified` and its own `Date` name the same whole second, which lies
/// between the clock readings taken just before and after the request: the stored time was
/// in the future, so the shown time is the serving clock (#768, RFC 9110 §8.8.2.1). Returns
/// that second.
fn assert_shown_as_the_clock(response: &Response, before: u64, after: u64) -> u64 {
    let shown = header_text(response, "last-modified");
    assert_eq!(
        shown,
        header_text(response, "date"),
        "a future stored time is shown as the response's own Date"
    );
    let secs = parse_imf_fixdate(&shown)
        .unwrap_or_else(|| panic!("a well-formed IMF-fixdate, not {shown:?}"));
    assert!(
        (before..=after).contains(&secs),
        "the shown time {shown} is the serving clock, between {before} and {after}"
    );
    secs
}

/// HEAD shows a future stored time as its own `Date`, on the unranged `200` and the ranged
/// `206` alike, with the rest of the metadata intact (#768).
#[tokio::test]
async fn head_shows_a_future_stored_time_as_its_own_date() {
    // A stored time no clock can be at (and past year 9999, so unrenderable as stored).
    let gateway = Arc::new(StoredMetaGateway {
        modified: Some(u64::MAX - 1),
        ..StoredMetaGateway::new()
    });

    let before = wall_secs();
    let response =
        signed_request_through_router(Arc::clone(&gateway), "HEAD", "/bucket/key", "", &[], b"")
            .await;
    let after = wall_secs();
    assert_eq!(response.status(), StatusCode::OK);
    assert_shown_as_the_clock(&response, before, after);
    assert_eq!(header_text(&response, "etag"), "\"0badc0de0badc0de\"");
    assert_eq!(header_text(&response, "content-length"), "11");

    let before = wall_secs();
    let response = signed_request_through_router(
        gateway,
        "HEAD",
        "/bucket/key",
        "",
        &[("range", "bytes=0-3")],
        b"",
    )
    .await;
    let after = wall_secs();
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_shown_as_the_clock(&response, before, after);
    assert_eq!(header_text(&response, "content-range"), "bytes 0-3/11");
    assert_eq!(header_text(&response, "content-length"), "4");
}

/// A `304` for a future stored time shows the serving clock as its `Last-Modified` and
/// writes the same reading as its own `Date` (the handler sets both, #768), on GET and HEAD
/// alike: `If-Modified-Since` is judged against the shown time, so an instant at or after
/// the clock answers `304`, not the `200` the stored time would give.
#[tokio::test]
async fn a_304_for_a_future_stored_time_shows_its_own_date_on_get_and_head() {
    let gateway = Arc::new(StoredMetaGateway {
        modified: Some(u64::MAX - 1),
        ..StoredMetaGateway::new()
    });
    for method in ["GET", "HEAD"] {
        let before = wall_secs();
        // A minute past the clock: not before the shown time, so `304`.
        let since = http_date((before + 60) * 1_000).expect("in range");
        let response = signed_request_through_router(
            Arc::clone(&gateway),
            method,
            "/bucket/key",
            "",
            &[("if-modified-since", since.as_str())],
            b"",
        )
        .await;
        let after = wall_secs();
        assert_eq!(
            response.status(),
            StatusCode::NOT_MODIFIED,
            "{method} If-Modified-Since {since}"
        );
        assert_shown_as_the_clock(&response, before, after);
        assert_eq!(header_text(&response, "etag"), "\"0badc0de0badc0de\"");
    }
}

/// A listing (v2 and the v1 shim) shows a row's future stored time as the listing's own
/// `Date`, and a past one exactly as stored, so the listing and a HEAD of the same object
/// agree while a file carries a future stored time (#768, #767).
#[tokio::test]
async fn a_listing_shows_a_future_stored_time_as_its_own_date_and_a_past_one_as_stored() {
    let gateway = Arc::new(StoredMetaGateway {
        listed: vec![
            ListedObject {
                key: "ahead".to_string(),
                size: 3,
                etag: Some("0badc0de0badc0de".to_string()),
                modified: Some(u64::MAX - 1),
            },
            ListedObject {
                key: "behind".to_string(),
                size: 3,
                etag: None,
                modified: Some(1_700_000_000_250),
            },
        ],
        ..StoredMetaGateway::new()
    });
    for query in ["list-type=2", ""] {
        let before = wall_secs();
        let response =
            signed_request_through_router(Arc::clone(&gateway), "GET", "/bucket", query, &[], b"")
                .await;
        let after = wall_secs();
        assert_eq!(response.status(), StatusCode::OK, "GET /bucket?{query}");
        let date = header_text(&response, "date");
        let date_secs =
            parse_imf_fixdate(&date).unwrap_or_else(|| panic!("a well-formed Date, not {date:?}"));
        assert!(
            (before..=after).contains(&date_secs),
            "GET /bucket?{query}: Date {date} between {before} and {after}"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = std::str::from_utf8(&body).expect("UTF-8 listing");
        let shown = iso8601(date_secs * 1_000).expect("in range");
        assert!(
            body.contains(&format!(
                "<Key>ahead</Key><LastModified>{shown}</LastModified>"
            )),
            "GET /bucket?{query}: the future stored time is listed as the listing's own \
             Date {shown}: {body}"
        );
        assert!(
            body.contains("<Key>behind</Key><LastModified>2023-11-14T22:13:20.000Z</LastModified>"),
            "GET /bucket?{query}: the past stored time is listed as stored: {body}"
        );
    }
}

/// The document `GET /bucket?{query}` answers, and the one listing request it made of the seam.
/// `query` is written in the order it is signed in.
async fn listing(gateway: &Arc<StoredMetaGateway>, query: &str) -> (String, String) {
    let response =
        signed_request_through_router(Arc::clone(gateway), "GET", "/bucket", query, &[], b"").await;
    assert_eq!(response.status(), StatusCode::OK, "GET /bucket?{query}");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body = String::from_utf8(body.to_vec()).expect("UTF-8 listing");
    let asked = std::mem::take(&mut *gateway.asked.lock().unwrap());
    let [asked] = &asked[..] else {
        panic!("GET /bucket?{query} asks the seam once: {asked:?}");
    };
    (body, asked.clone())
}

/// A listing asks the seam for the one page its query names, and a page that more follows names
/// the way on: after its last key, or past everything under its last common prefix, which only the
/// v2 token can say (#1328). The v1 marker is the last entry itself, and an empty one is none.
#[tokio::test]
async fn a_listing_asks_for_one_page_and_resumes_after_its_last_entry() {
    let key = ListingEntry::Object(ListedObject {
        key: "a/1".to_string(),
        size: 3,
        etag: None,
        modified: None,
    });
    let prefix = ListingEntry::Group("a/".to_string());
    let encoded = |value: &str| value.replace('/', "%2F").replace('=', "%3D");
    for (last, name, resumed) in [
        (key, "a/1", ResumePoint::Name("a/1")),
        (prefix, "a/", ResumePoint::Group("a/")),
    ] {
        let gateway = Arc::new(StoredMetaGateway {
            more_after: Some(last),
            ..StoredMetaGateway::new()
        });

        let page_after = |after| {
            asking(&ListingRequest {
                prefix: "a",
                separator: None,
                after,
                limit: 7,
            })
        };
        let v2 = "list-type=2&max-keys=7&prefix=a";
        let (body, asked) = listing(&gateway, v2).await;
        assert_eq!(asked, page_after(None));
        let (_, token) = body
            .split_once("<NextContinuationToken>")
            .unwrap_or_else(|| panic!("a truncated page has a token: {body}"));
        let token = encoded(token.split_once('<').expect("the element is closed").0);
        let (_, asked) = listing(&gateway, &format!("continuation-token={token}&{v2}")).await;
        assert_eq!(asked, page_after(Some(resumed)));

        let page_after = |after| {
            asking(&ListingRequest {
                prefix: "",
                separator: Some("/"),
                after,
                limit: 1_000,
            })
        };
        let v1 = "delimiter=%2F&marker=";
        let (body, asked) = listing(&gateway, v1).await;
        assert_eq!(asked, page_after(None), "an empty marker is none");
        let marker = format!("<NextMarker>{name}</NextMarker>");
        assert!(body.contains(&marker), "{marker} in {body}");
        let (_, asked) = listing(&gateway, &format!("{v1}{}", encoded(name))).await;
        assert_eq!(asked, page_after(Some(ResumePoint::Name(name))));
    }
}

#[test]
fn rfc850_two_digit_years_resolve_relative_to_the_clock() {
    // RFC 9110 §5.6.7 (a MUST): a two-digit RFC-850 year is interpreted in the CURRENT
    // century first, and moved back 100 years only when that lands more than 50 years in
    // the future. All expectations are independent epoch oracles (Python `calendar.timegm`);
    // `now` is injected, so the rule is exercised deterministically at a fixed 2026 clock.
    const NOW_2026: u64 = 1_767_225_600; // 2026-01-01T00:00:00Z
                                         // `-75` → 2075 (49 years ahead ≤ 50: stays in the current century). The previous fixed
                                         // pivot-at-70 read this as 1975, turning an If-Unmodified-Since carrying 2075 into a
                                         // spurious 412.
    assert_eq!(
        parse_rfc850_date("Sunday, 20-Jul-75 08:49:37 GMT", NOW_2026),
        Some(3_330_838_177),
    );
    // `-77` → 2077 would be 51 years ahead (> 50): moved back to 1977.
    assert_eq!(
        parse_rfc850_date("Wednesday, 20-Jul-77 08:49:37 GMT", NOW_2026),
        Some(238_236_577),
    );
    // The RFC's own example stays 1994 (2094 is far in the future), and `-69` resolves to
    // 2069 — the same answers the old fixed pivot gave, so existing wire vectors hold.
    assert_eq!(
        parse_rfc850_date("Sunday, 06-Nov-94 08:49:37 GMT", NOW_2026),
        Some(784_111_777),
    );
    assert_eq!(
        parse_rfc850_date("Wednesday, 06-Nov-69 08:49:37 GMT", NOW_2026),
        Some(3_150_953_377),
    );

    // The cutoff bites at FULL TIMESTAMP precision, not year precision: with the clock at
    // 2026-07-20T09:00, a candidate 2076-07-20T10:00 is 50 years and ONE HOUR ahead —
    // more than 50 years → 1976 — while 2076-07-20T08:00 (one hour short of the mark)
    // stays 2076. A year-granular comparison gets the first one wrong.
    const NOW_MID_2026: u64 = 1_784_538_000; // 2026-07-20T09:00:00Z
    assert_eq!(
        parse_rfc850_date("Monday, 20-Jul-76 10:00:00 GMT", NOW_MID_2026),
        Some(206_704_800), // 1976-07-20T10:00:00Z
    );
    assert_eq!(
        parse_rfc850_date("Monday, 20-Jul-76 08:00:00 GMT", NOW_MID_2026),
        Some(3_362_457_600), // 2076-07-20T08:00:00Z
    );
}

#[test]
fn a_wildcard_validator_matches_object_existence_not_stored_etag_presence() {
    // RFC 9110 §13.1.1: `If-Match: *` is false only "if the origin server does not have a
    // current representation" — it tests EXISTENCE, not possession of a persisted
    // entity-tag. Every caller evaluates conditionals after resolving the object, so `*`
    // matches even a pre-ADR-0047 record whose stored ETag is `None`; gating on
    // `stored.is_some()` would 412 an `If-Match: *` overwrite guard and serve a full 200
    // to an `If-None-Match: *` cache probe on exactly those legacy records.
    assert!(
        etag_matches("*", None, true),
        "If-Match: * on a legacy record"
    );
    assert!(
        etag_matches("*", None, false),
        "If-None-Match: * on a legacy record"
    );
    assert!(etag_matches("*", Some("0badc0de"), true));
    assert!(etag_matches("*", Some("0badc0de"), false));
    // A SPECIFIC tag still never matches a record with no stored ETag.
    assert!(!etag_matches("\"0badc0de\"", None, true));
    assert!(!etag_matches("\"0badc0de\"", None, false));
}

/// The wildcard semantics end to end, on a legacy record with NO stored ETag: through the
/// real signed router, `If-None-Match: *` must answer `304` (the object exists — the
/// wildcard needs no persisted entity-tag), and `If-Match: *` must serve the `200`.
#[tokio::test]
async fn wildcard_conditionals_fire_on_etag_less_legacy_records() {
    let legacy = || {
        Arc::new(StoredMetaGateway {
            etag: None,
            ..StoredMetaGateway::new()
        })
    };
    let response = signed_get_with_header(legacy(), ("if-none-match", "*")).await;
    assert_eq!(
        response.status(),
        StatusCode::NOT_MODIFIED,
        "If-None-Match: * over an existing etag-less record revalidates (304)",
    );

    let response = signed_get_with_header(legacy(), ("if-match", "*")).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "If-Match: * over an existing etag-less record must NOT 412",
    );
}

/// [`signed_get_through_router`] plus one extra (unsigned) conditional header — the guard
/// applies whether or not the client put the header in its SigV4 signed-header set.
async fn signed_get_with_header(
    gateway: Arc<StoredMetaGateway>,
    (name, value): (&'static str, &'static str),
) -> Response {
    use tower::ServiceExt;

    let creds = crate::sigv4::Credentials {
        access_key_id: "AKIA".to_string(),
        secret_access_key: "secret".to_string(),
    };
    let router = S3Gateway::new(gateway, S3Config::new(vec![creds.clone()])).router();
    let host = "example.com";
    let path = "/bucket/key";
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign(
        "GET",
        path,
        "",
        host,
        &amz_date,
        b"",
        &creds,
        "us-east-1",
        "s3",
    );
    router
        .oneshot(
            axum::http::Request::builder()
                .method("GET")
                .uri(path)
                .header("host", host)
                .header("authorization", signed.authorization)
                .header("x-amz-date", signed.amz_date)
                .header("x-amz-content-sha256", signed.content_sha256)
                .header(name, value)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("the router answers without panicking")
}

/// A stored `content_type` that is NOT a valid HTTP header value must NOT panic a GET.
///
/// Pre-hardening, the GET arm passed the stored string straight to
/// `.header("content-type", <bad>)`, which records an invalid-`HeaderValue` error that
/// only surfaces when the body is built — at `.expect("streaming response is always
/// valid")` — so **every** read of such an object panics the handler (a 500 at best, a
/// denied read for good). The seam commits the client's declared type verbatim
/// (ADR-0047) and #504/#506 call it next with arbitrary strings, so this is reachable
/// without any HTTP client (axum rejects a malformed *request* header, but a malformed
/// *stored* value never passes through axum).
///
/// Driven through the REAL signed router dispatch → GET arm → response builder, so it
/// exercises the production `.expect(...)` path, not a stand-in. Post-hardening the GET
/// degrades the content type to `application/octet-stream` and serves the body.
#[tokio::test]
async fn a_malformed_stored_content_type_degrades_the_get_instead_of_panicking() {
    let gateway = Arc::new(StoredMetaGateway {
        // CRLF is a valid Rust string but never a valid HTTP header value.
        content_type: Some("text/plain\r\ninjected: header".to_string()),
        ..StoredMetaGateway::new()
    });
    let response = signed_get_through_router(gateway).await;

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a malformed stored content type must still serve the object — not panic the GET",
    );
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .expect("a GET carries a content-type")
            .to_str()
            .expect("the served content type is ascii"),
        "application/octet-stream",
        "an un-renderable stored content type degrades to the S3 default",
    );
    // The ETag is still surfaced — hardening the content type does not drop other metadata.
    assert_eq!(
        response
            .headers()
            .get("etag")
            .expect("a GET carries the stored ETag")
            .to_str()
            .expect("ascii"),
        "\"0badc0de0badc0de\"",
    );
}

/// A stored `etag` that is NOT a valid HTTP header value must NOT panic a GET.
///
/// Symmetric with the malformed-`content_type` case above and the residual gap it
/// left: pre-hardening the GET arm passed the stored etag straight to
/// `.header("etag", quote_etag(<bad>))`, which records an invalid-`HeaderValue` error
/// that only surfaces when the body is built — at `.expect("streaming response is always
/// valid")` — so **every** read of such an object panics the handler. The stored etag is
/// committed by the write path and decoded **liberally** at the metadata boundary
/// (ADR-0045), so store corruption or an out-of-band edit can leave a value carrying a
/// non-header byte (e.g. CR/LF) — reachable without any HTTP client, since axum only
/// screens malformed *request* headers, never a malformed *stored* value.
///
/// Driven through the REAL signed router dispatch → GET arm → response builder, so it
/// exercises the production `.expect(...)` path, not a stand-in. Post-hardening the GET
/// **omits** the `ETag` header (degrade, never panic) and serves the body.
#[tokio::test]
async fn a_malformed_stored_etag_degrades_the_get_instead_of_panicking() {
    let gateway = Arc::new(StoredMetaGateway {
        // A CR/LF byte is a valid Rust string but never a valid HTTP header value; quoting
        // it does not make it one, so it would poison the response builder.
        etag: Some("0badc0de\r\ninjected: header".to_string()),
        ..StoredMetaGateway::new()
    });
    let response = signed_get_through_router(gateway).await;

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a malformed stored etag must still serve the object — not panic the GET",
    );
    // The ETag header is OMITTED (degraded), not rendered — the object is still readable.
    assert!(
        response.headers().get("etag").is_none(),
        "an un-renderable stored etag degrades to no ETag header, never a panic",
    );
    // The rest of the response is intact: the body still serves and the content type is
    // present — hardening the etag drops only the etag.
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .expect("a GET carries a content-type")
            .to_str()
            .expect("ascii"),
        "application/octet-stream",
        "the content type is unaffected — a well-formed (here: absent) type still renders",
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("the body serves without panicking");
    assert_eq!(
        &body[..],
        b"object-body",
        "the object body is served in full despite the malformed stored etag",
    );
}

/// A stored `modified` past year 9999 is shown as the response time — never as a
/// malformed `Last-Modified`.
///
/// IMF-fixdate's year is exactly four digits, but metadata decoding accepts any `u64`
/// (ADR-0045), so store corruption or an out-of-band edit can leave a timestamp whose
/// year is 10000+. Such a value IS a valid HTTP header value, so the failure would not be
/// a panic but a five-digit year on the wire, which is not a valid IMF-fixdate (RFC 7231
/// §7.1.1.1) and can misparse in caching clients. It is also a time in the future, so the
/// shown-time cap (#768, RFC 9110 §8.8.2.1) shows it as the serving clock: the GET carries
/// a well-formed `Last-Modified` equal to its own `Date`. (Before #768 the header was
/// omitted; `http_date` itself still declines the render, checked below.) Everything else
/// still serves.
#[tokio::test]
async fn a_stored_modified_past_year_9999_is_shown_as_the_response_time() {
    // 253_402_300_800_000 ms is 10000-01-01T00:00:00Z — the first unrenderable instant.
    let gateway = Arc::new(StoredMetaGateway {
        modified: Some(253_402_300_800_000),
        ..StoredMetaGateway::new()
    });
    let response = signed_get_through_router(gateway).await;

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "an unrenderable stored modified time must still serve the object",
    );
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .unwrap_or_else(|| panic!("the GET carries {name}"))
            .to_str()
            .expect("ascii")
            .to_owned()
    };
    let shown = header("last-modified");
    assert_eq!(
        shown,
        header("date"),
        "a year-10000+ stored modified time is shown as the response's own Date",
    );
    assert!(
        parse_imf_fixdate(&shown).is_some(),
        "the shown Last-Modified is a well-formed IMF-fixdate, not a five-digit year: \
         {shown:?}",
    );
    // The rest of the metadata is intact — degrading the date drops only the date.
    assert_eq!(
        response
            .headers()
            .get("etag")
            .expect("a GET carries the stored ETag")
            .to_str()
            .expect("ascii"),
        "\"0badc0de0badc0de\"",
    );

    // And the boundary itself: the last renderable instant still renders (fixed 4-digit
    // year at its maximum), one millisecond later does not.
    assert_eq!(
        http_date(253_402_300_799_999).as_deref(),
        Some("Fri, 31 Dec 9999 23:59:59 GMT"),
    );
    assert_eq!(http_date(253_402_300_800_000), None);
    assert_eq!(http_date(u64::MAX), None);
}

/// A committed ETag that is NOT a valid HTTP header value must NOT panic a PUT.
///
/// The seam types the committed ETag as an opaque `String`
/// ([`ObjectGateway::put_object_streaming`]) — nothing in the contract requires it to be
/// a hex digest, so a foreign gateway implementation behind this generic wire layer can
/// hand back a value carrying a non-header byte (e.g. CR/LF). Pre-hardening,
/// `put_object_response` passed it straight to `.header("etag", ...)`, poisoning the
/// builder so the `.expect(...)` panicked the handler — every successful upload through
/// such a gateway answered with a connection reset instead of its 200. Post-hardening
/// the PUT omits the un-renderable `ETag` header and still answers 200, symmetric with
/// the GET-side `etag_header` degradation above.
#[tokio::test]
async fn an_unrenderable_committed_etag_degrades_the_put_instead_of_panicking() {
    let gateway = Arc::new(StoredMetaGateway {
        etag: Some("0badc0de\r\ninjected: header".to_string()),
        ..StoredMetaGateway::new()
    });
    let response = signed_through_router(gateway, "PUT", b"object-body").await;

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "an un-renderable committed etag must still answer the PUT — not panic it",
    );
    assert!(
        response.headers().get("etag").is_none(),
        "an un-renderable committed etag degrades to no ETag header, never a panic",
    );

    // The same wire path with a well-formed committed etag still serves it — the guard
    // degrades only the un-renderable case, not the happy path.
    let response =
        signed_through_router(Arc::new(StoredMetaGateway::new()), "PUT", b"object-body").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("etag")
            .expect("a PUT answers with the committed ETag")
            .to_str()
            .expect("ascii"),
        "\"0badc0de0badc0de\"",
    );
}

// ------------------------------------------------------------------------------------------
// Ranged-read seam correctness (issue #510 carry-forward items 3 & 4). These drive the REAL
// router (`S3Gateway::router()` → `dispatch` → `serve_get`) against a hand-crafted
// `ObjectGateway` double, so they exercise the production wiring — they reference the new
// `ByteRange`/`RangeRead`/`RangeOutcome` symbols and therefore ship WITH the fix (they are not
// the base red→green discriminator; `crates/server/tests/s3_range_conditional.rs` is).
// ------------------------------------------------------------------------------------------

/// Drive a signed request with arbitrary extra request headers (`range`, `if-*`) through the
/// REAL router against `gateway`, returning the response — the generic sibling of
/// `signed_through_router`, for the range-seam doubles below.
async fn signed_ranged_request<G: ObjectGateway + ContainerGateway + MultipartGateway>(
    gateway: Arc<G>,
    method: &str,
    extra_headers: &[(&str, &str)],
    body: &'static [u8],
) -> Response {
    use tower::ServiceExt;

    let creds = crate::sigv4::Credentials {
        access_key_id: "AKIA".to_string(),
        secret_access_key: "secret".to_string(),
    };
    let router = S3Gateway::new(gateway, S3Config::new(vec![creds.clone()])).router();

    let host = "example.com";
    let path = "/bucket/key";
    let amz_date = crate::sigv4::format_amz_date(SystemTime::now());
    let signed = crate::sigv4::sign(
        method,
        path,
        "",
        host,
        &amz_date,
        body,
        &creds,
        "us-east-1",
        "s3",
    );
    let mut builder = axum::http::Request::builder()
        .method(method)
        .uri(path)
        .header("host", host)
        .header("authorization", signed.authorization)
        .header("x-amz-date", signed.amz_date)
        .header("x-amz-content-sha256", signed.content_sha256);
    for (name, value) in extra_headers {
        builder = builder.header(*name, *value);
    }
    router
        .oneshot(builder.body(Body::from(body)).expect("request"))
        .await
        .expect("the router answers without panicking")
}

/// A gateway that serves a fixed object body but does NOT override `get_object_range`, so a
/// ranged GET through the router exercises the trait's **correctness-preserving default**
/// (full-object read via `get_object_streaming` + wire-side slice, in `gateway-core`). The
/// body is emitted in small source pieces so the default's slice crosses source-chunk
/// boundaries.
struct DefaultRangeSeamGateway {
    body: Vec<u8>,
}

impl ContainerGateway for DefaultRangeSeamGateway {}

impl MultipartGateway for DefaultRangeSeamGateway {}

impl ObjectGateway for DefaultRangeSeamGateway {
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
        Ok(String::new())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        _key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        let pieces: Vec<wyrd_traits::Result<bytes::Bytes>> = self
            .body
            .chunks(3)
            .map(|c| Ok(bytes::Bytes::copy_from_slice(c)))
            .collect();
        Ok(Some(ObjectRead {
            size: self.body.len() as u64,
            stream: Box::pin(futures_util::stream::iter(pieces)),
            etag: Some("seamdefault".to_string()),
            content_type: None,
            modified: None,
        }))
    }

    async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        Ok(Some(ObjectMeta {
            size: self.body.len() as u64,
            etag: Some("seamdefault".to_string()),
            content_type: None,
            modified: None,
        }))
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        Ok(false)
    }
    // get_object_range: DELIBERATELY the trait DEFAULT (item 4).
}

/// **Item 4.** A gateway that does not override `get_object_range` must still answer a ranged
/// GET of an EXISTING object with a correct `206` (and a `416` for an unsatisfiable range) —
/// NOT the `Ok(None)` → `404 NoSuchKey` landmine the previous default was, which would 404 an
/// object the wire layer just advertised `Accept-Ranges: bytes` for.
#[tokio::test]
async fn a_non_overriding_gateway_serves_ranges_via_the_correctness_preserving_default() {
    // 20-byte body: bytes 0..20.
    let body: Vec<u8> = (0u8..20).collect();
    let gateway = Arc::new(DefaultRangeSeamGateway { body: body.clone() });

    // A satisfiable range → 206 with the correct span, resolved by the DEFAULT (not a 404).
    let response =
        signed_ranged_request(Arc::clone(&gateway), "GET", &[("range", "bytes=8-15")], b"").await;
    assert_eq!(
        response.status(),
        StatusCode::PARTIAL_CONTENT,
        "the default get_object_range must answer 206 for an existing object, never 404"
    );
    assert_eq!(
        response
            .headers()
            .get("content-range")
            .expect("a 206 carries Content-Range")
            .to_str()
            .expect("ascii"),
        "bytes 8-15/20",
    );
    assert_eq!(
        response
            .headers()
            .get("content-length")
            .expect("a 206 carries Content-Length")
            .to_str()
            .expect("ascii"),
        "8",
    );
    let sliced = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert_eq!(
        &sliced[..],
        &body[8..16],
        "the default must slice the CORRECT span out of the full object"
    );

    // An unsatisfiable range → 416 (the default resolves it against the object size too).
    let response =
        signed_ranged_request(Arc::clone(&gateway), "GET", &[("range", "bytes=999-")], b"").await;
    assert_eq!(
        response.status(),
        StatusCode::RANGE_NOT_SATISFIABLE,
        "the default must answer 416 for an unsatisfiable range, not 404 or 200"
    );
}

/// A gateway whose `head_object` and `get_object_range` deliberately report DIFFERENT object
/// versions — the deterministic stand-in for the race the atomic seam closes: a PUT landing
/// between a metadata resolve and the body read. `head_object` reports the "stale" pre-write
/// view (size 100, etag `stalehead`); `get_object_range` reports the "fresh" post-write view
/// (size 40, etag `freshbody`) that the streamed bytes actually belong to.
struct VersionSkewGateway;

impl VersionSkewGateway {
    const FRESH_BODY: &'static [u8] = b"RANGEBYTES"; // 10 bytes, the served span
}

impl ContainerGateway for VersionSkewGateway {}

impl MultipartGateway for VersionSkewGateway {}

impl ObjectGateway for VersionSkewGateway {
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
        Ok(String::new())
    }

    async fn get_object_streaming(
        self: Arc<Self>,
        _key: &str,
    ) -> wyrd_traits::Result<Option<ObjectRead>> {
        // The "fresh" full object — only reached by a non-ranged GET, unused by this test.
        Ok(Some(ObjectRead {
            size: 40,
            stream: Box::pin(futures_util::stream::once(async move {
                Ok(bytes::Bytes::from_static(b"fresh"))
            })),
            etag: Some("freshbody".to_string()),
            content_type: None,
            modified: None,
        }))
    }

    async fn get_object_range(
        self: Arc<Self>,
        _key: &str,
        _range: ByteRange,
    ) -> wyrd_traits::Result<Option<RangeRead>> {
        // The FRESH view: the metadata and the bytes are one version (size 40, etag
        // `freshbody`). A racing overwrite is exactly what makes this differ from `head_object`
        // below; the wire layer must frame the 206 from THIS meta, not the stale head.
        let stream: ObjectStream = Box::pin(futures_util::stream::once(async move {
            Ok(bytes::Bytes::from_static(Self::FRESH_BODY))
        }));
        Ok(Some(RangeRead {
            meta: ObjectMeta {
                size: 40,
                etag: Some("freshbody".to_string()),
                content_type: None,
                modified: None,
            },
            outcome: RangeOutcome::Satisfiable {
                offset: 8,
                len: Self::FRESH_BODY.len() as u64,
                stream,
            },
        }))
    }

    async fn head_object(&self, _key: &str) -> wyrd_traits::Result<Option<ObjectMeta>> {
        // The STALE view a separate metadata resolve would return under a race.
        Ok(Some(ObjectMeta {
            size: 100,
            etag: Some("stalehead".to_string()),
            content_type: None,
            modified: None,
        }))
    }

    async fn delete_object(&self, _key: &str) -> wyrd_traits::Result<bool> {
        Ok(false)
    }
}

/// **Item 3.** A ranged GET must frame its `206` entirely from `get_object_range`'s single
/// resolve — the `Content-Range` total, `Content-Length`, `ETag`, and body all from the one
/// snapshot the bytes came from — never mixing in a *separate* `head_object` resolve. With the
/// two seams reporting different versions (the deterministic stand-in for a racing overwrite),
/// the `206` must name the range seam's `freshbody`/size-40, not the stale head's
/// `stalehead`/size-100: a version-mixed 206 (fresh bytes labelled with the stale size/etag)
/// is precisely what poisons an ETag-keyed cache.
#[tokio::test]
async fn ranged_206_is_framed_from_the_range_seam_not_a_separate_head_resolve() {
    let response = signed_ranged_request(
        Arc::new(VersionSkewGateway),
        "GET",
        &[("range", "bytes=8-17")],
        b"",
    )
    .await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let last = 8 + VersionSkewGateway::FRESH_BODY.len() - 1;
    assert_eq!(
        response
            .headers()
            .get("content-range")
            .expect("206 Content-Range")
            .to_str()
            .expect("ascii"),
        format!("bytes 8-{last}/40"),
        "the Content-Range total must be the range seam's size (40), not the stale head's (100)"
    );
    assert_eq!(
        response
            .headers()
            .get("etag")
            .expect("206 ETag")
            .to_str()
            .expect("ascii"),
        "\"freshbody\"",
        "the 206 must carry the range seam's ETag, not the stale head's — no version mixing"
    );
    assert_eq!(
        response
            .headers()
            .get("content-length")
            .expect("206 Content-Length")
            .to_str()
            .expect("ascii"),
        VersionSkewGateway::FRESH_BODY.len().to_string(),
    );
    let served = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert_eq!(
        &served[..],
        VersionSkewGateway::FRESH_BODY,
        "the served bytes are the range seam's span"
    );
}

/// **Item 2 (carry-forward).** A conditional GET's preconditions must be judged against the
/// SAME version its body is served from — the single `get_object_range`/`get_object_streaming`
/// resolve — never a separate `head_object` snapshot. With the two seams reporting different
/// versions (the deterministic stand-in for a racing overwrite between a metadata resolve and
/// the body read), an `If-Match` naming the STALE head's ETag must FAIL with `412`: it does not
/// match the version the served bytes belong to. Evaluating it against the stale head instead
/// would let it pass and emit a self-coherent `206`/`200` of a version the client's precondition
/// never authorised — the check-then-act window the atomic seam closes.
#[tokio::test]
async fn conditionals_are_judged_against_the_served_version_not_a_stale_head() {
    // Ranged path: If-Match on the STALE head's etag must 412 — the served version is
    // `freshbody`, which the stale `"stalehead"` never matches.
    let response = signed_ranged_request(
        Arc::new(VersionSkewGateway),
        "GET",
        &[("range", "bytes=8-17"), ("if-match", "\"stalehead\"")],
        b"",
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::PRECONDITION_FAILED,
        "a ranged If-Match against the stale head's etag must 412 — it judges the served \
         version (get_object_range's), not a separate head_object snapshot",
    );

    // Unranged path: the same window on the full-object resolve (`get_object_streaming`), which
    // also reports `freshbody` — a stale-head If-Match must 412 here too.
    let response = signed_ranged_request(
        Arc::new(VersionSkewGateway),
        "GET",
        &[("if-match", "\"stalehead\"")],
        b"",
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::PRECONDITION_FAILED,
        "an unranged If-Match must judge the served version (get_object_streaming's), not \
         the stale head_object snapshot",
    );

    // Positive control: If-Match on the SERVED version (`freshbody`) passes the fence → the
    // `206` is served — the fix rejects only the mismatched (stale) tag, not a genuine match.
    let response = signed_ranged_request(
        Arc::new(VersionSkewGateway),
        "GET",
        &[("range", "bytes=8-17"), ("if-match", "\"freshbody\"")],
        b"",
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::PARTIAL_CONTENT,
        "If-Match matching the served version passes → 206",
    );
}
