use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use wyrd_gateway_core::{
    ContainerGateway, ListedObject, ListingEntry, ListingPage, ListingRequest, MultipartGateway,
    ObjectGateway, ResumePoint,
};

use crate::dates::{civil_from_days, date_header, epoch_secs_now, shown_modified};
use crate::error::{error_response, gateway_error_response, xml_escape};
use crate::object::{etag_header, quote_etag};
use crate::request_id::RequestId;
use crate::routing::query_param;
use crate::AppState;

/// Render `epoch_millis` as an ISO-8601 / RFC-3339 UTC instant
/// (`2009-10-12T17:50:30.000Z`) — the shape S3 uses for a listing's `<LastModified>`
/// (distinct from the IMF-fixdate [`http_date`](crate::dates::http_date) uses for the `Last-Modified` *header*).
/// Shares [`civil_from_days`] with `http_date`, so no date dependency is pulled in.
///
/// **Whole seconds, always (#767).** The fraction is always `.000`: the stored millisecond
/// part is dropped, by the same `/ 1_000` truncation [`http_date`](crate::dates::http_date) applies to the
/// `Last-Modified` header, whose IMF-fixdate has one-second resolution (RFC 7231 §7.1.1.1).
/// The rule is that every S3 surface reporting an object's modification time names the
/// **same instant**, at that one-second granularity, for every stored value — so a client
/// that caches a listing's `LastModified` and revalidates with HEAD sees agreement, not a
/// sub-second formatting artefact. S3's own listings are second-granular the same way (its
/// `<LastModified>` values end `.000Z` and agree with HEAD to the second). The store still
/// keeps `modified` in epoch milliseconds (ADR-0047); only the rendering truncates.
///
/// `None` past year 9999 — the same bound [`http_date`](crate::dates::http_date) applies, for the same reason: the
/// stored `modified` is an unrestricted `u64`, and a five-digit year is not a valid RFC-3339
/// timestamp, so a strict SDK date parser would reject the whole listing document over one
/// pathological record. The caller omits the element instead (the ADR-0047 degradation).
pub(crate) fn iso8601(epoch_millis: u64) -> Option<String> {
    const SECS_PER_DAY: u64 = 86_400;
    // Whole seconds: the same truncation `http_date` applies (see the doc above).
    let secs = epoch_millis / 1_000;
    let days = (secs / SECS_PER_DAY) as i64;
    let sod = secs % SECS_PER_DAY;
    let (hour, minute, second) = (sod / 3_600, (sod % 3_600) / 60, sod % 60);
    let (year, month, day) = civil_from_days(days);
    if year > 9_999 {
        return None;
    }
    Some(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000Z"
    ))
}

/// One listing page as the wire shows it: the `<Contents>` rows, the `<CommonPrefixes>` (delimiter
/// rollups), whether the listing was truncated at `max-keys` (which counts both together), and,
/// when it was, TWO resume points, which differ only when the page ends with a rollup:
///
/// * `next_token` — v2's `<NextContinuationToken>` ([`continuation_token`]): past everything the
///   page consumed. After a rollup that is every key of the group, so the token never lists one of
///   them again, even to a client that changes `prefix` or drops `delimiter` between two pages.
/// * `next_marker` — the last item **returned**: the common prefix when the last entry was a
///   delimiter rollup, else the last content key. This is v1's `<NextMarker>` — AWS emits the
///   rollup's prefix (`a/`), and a client that stores and resends that prefix as `marker` must
///   skip the whole group, not re-receive it (issue #507 adversary). The seam's resume rule does
///   that: a name in a group, or naming it, is past the group ([`ResumePoint::Name`]).
///
/// That one rule is AWS's for both listing forms: "`CommonPrefixes` is filtered out from results
/// if it is not lexicographically greater than the `StartAfter` value" (ListObjectsV2,
/// `delimiter`) and "… than the key-marker" (ListObjects). It covers every resume mechanism: a
/// client resume inside a group (`start-after=a/1`) or naming it (`start-after=a/`), a
/// server-issued `NextMarker`, and a token issued before #1328, which held the group's last key.
struct ListPage {
    contents: Vec<ListedObject>,
    common_prefixes: Vec<String>,
    is_truncated: bool,
    next_token: Option<String>,
    next_marker: Option<String>,
}

impl ListPage {
    /// The page the seam answered, for the wire.
    fn of(page: ListingPage) -> Self {
        let last = page.entries.last().filter(|_| page.more);
        let next_token = last.map(continuation_token);
        let next_marker = last.map(|last| match last {
            ListingEntry::Object(object) => object.key.clone(),
            ListingEntry::Group(prefix) => prefix.clone(),
        });
        let mut contents = Vec::new();
        let mut common_prefixes = Vec::new();
        for entry in page.entries {
            match entry {
                ListingEntry::Object(object) => contents.push(object),
                ListingEntry::Group(prefix) => common_prefixes.push(prefix),
            }
        }
        Self {
            contents,
            common_prefixes,
            is_truncated: page.more,
            next_token,
            next_marker,
        }
    }
}

/// Handle a bucket-scoped listing GET — ListObjectsV2 (`?list-type=2`) or the v1 shim
/// (bare / `marker`). Parses the S3 query vocabulary, asks the neutral
/// [`ContainerGateway::list_container`] seam for the one page it names (#1328), and emits a
/// `<ListBucketResult>` by string building (no XML dependency — a human-gated decision). What the
/// page reads, and when a damaged record fails it, is the seam's doc.
pub(crate) async fn list_objects<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
    query: &str,
) -> Response
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    // `encoding-type` (issue #507 Delta 1). botocore injects `encoding-type=url` into EVERY
    // ListObjects/V2 request (aws-cli, boto3, rclone), so it is load-bearing for the stock
    // clients this feature targets — not optional. `url` turns on render-time percent-encoding
    // of the returned `Key`/`Prefix`/`Delimiter`/`CommonPrefixes` and the resume echoes
    // (`StartAfter`/`Marker`/`NextMarker`); the opaque continuation tokens stay untouched.
    // Encoding is RENDER-TIME ONLY — filtering, grouping, resume comparison and token payloads
    // all operate on raw keys. Any OTHER `encoding-type` value is a client error: AWS answers
    // `400 InvalidArgument` (matching S3), never a silent degrade.
    let encode = match query_param(query, "encoding-type") {
        None => false,
        Some(v) if v == "url" => true,
        Some(_) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "the `encoding-type` parameter must be `url`",
            )
        }
    };

    // v2 iff `list-type=2`. `list-type` present with any OTHER value is a client error — AWS
    // answers `400 InvalidArgument` rather than silently degrading to the v1 shim (which would
    // hide a client bug). Absent `list-type` is the v1 shim (a bare `GET /bucket`, or `?marker`).
    match query_param(query, "list-type") {
        None => {}
        Some(v) if v == "2" => {}
        Some(_) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "the `list-type` parameter must be 2",
            )
        }
    }
    let is_v2 = query_param(query, "list-type").as_deref() == Some("2");
    let prefix = query_param(query, "prefix").unwrap_or_default();
    let delimiter = query_param(query, "delimiter").filter(|d| !d.is_empty());

    // `max-keys` defaults to 1000 and clamps to it; a non-numeric value is a client error.
    let max_keys = match query_param(query, "max-keys") {
        None => 1000usize,
        Some(v) => match v.parse::<usize>() {
            Ok(n) => n.min(1000),
            Err(_) => {
                return error_response(
                    request_id,
                    StatusCode::BAD_REQUEST,
                    "InvalidArgument",
                    "max-keys is not a valid non-negative integer",
                )
            }
        },
    };

    // The resume point. v2: the OPAQUE base64 `continuation-token` says where the previous page
    // ended; one that does not decode is a 400, never a silent restart. v1: the raw `marker` IS a
    // key, used verbatim.
    let request_token = if is_v2 {
        query_param(query, "continuation-token")
    } else {
        None
    };
    let request_marker = if is_v2 {
        None
    } else {
        query_param(query, "marker")
    };
    // The v2 `start-after` request value, echoed back in `<StartAfter>` (AWS echoes the request
    // parameter regardless of whether a `continuation-token` overrides it as the resume point).
    let request_start_after = if is_v2 {
        query_param(query, "start-after").filter(|s| !s.is_empty())
    } else {
        None
    };
    let token_payload = request_token.as_deref().map(crate::checksum::base64_decode);
    let resume_after = if is_v2 {
        match &token_payload {
            Some(payload) => match payload.as_deref().and_then(token_resume_point) {
                Some(point) => Some(point),
                None => {
                    return error_response(
                        request_id,
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "the continuation-token is not valid",
                    )
                }
            },
            // No `continuation-token`: `start-after` (v2) sets the resume point for the FIRST
            // page — the listing begins strictly AFTER this key. Not silently ignored: a
            // `start-after` client would otherwise re-receive keys it already consumed
            // (issue #507 carry-forward). An empty value is treated as absent. Once a
            // `continuation-token` is present it takes precedence, and `start-after` is ignored
            // as the resume point (AWS semantics — the stock paginator resends `StartAfter`
            // alongside every token, so this is the NORMAL flow, not an edge; a `max(token,
            // start-after)` blend would be wrong).
            None => request_start_after.as_deref().map(ResumePoint::Name),
        }
    } else {
        let marker = request_marker.as_deref().filter(|m| !m.is_empty());
        marker.map(ResumePoint::Name)
    };
    // Drive the neutral seam: one page — or `None` (no bucket record). `max-keys=0` is a valid
    // request for zero keys. Its page is empty and **not** truncated, since a truncated page MUST
    // carry a resume point and an empty one has none: a conforming paginator would re-send for
    // ever (issue #507 adversary). The seam answers a limit of zero that way.
    let request = ListingRequest {
        prefix: &prefix,
        separator: delimiter.as_deref(),
        after: resume_after,
        limit: max_keys,
    };
    let page = match state.gateway.list_container(bucket, request).await {
        Ok(Some(page)) => ListPage::of(page),
        Ok(None) => {
            return error_response(
                request_id,
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "the specified bucket does not exist",
            )
        }
        Err(err) => return gateway_error_response(request_id, &err),
    };

    // One clock reading for this response (#768), taken once the page is read. Each row shows its
    // stored time capped at this reading, as HEAD and GET do, so the listing and HEAD keep agreeing
    // (#767) while a file carries a future stored time; the listing's `Date` is rendered from the
    // same reading below.
    let now_secs = epoch_secs_now();
    let view = ListView {
        bucket,
        prefix: &prefix,
        delimiter: delimiter.as_deref(),
        max_keys,
        encode,
    };
    let xml = if is_v2 {
        render_list_v2(
            &view,
            request_token.as_deref(),
            request_start_after.as_deref(),
            &page,
            now_secs,
        )
    } else {
        render_list_v1(
            &view,
            request_marker.as_deref().unwrap_or(""),
            &page,
            now_secs,
        )
    };
    let mut response = list_response(xml);
    if let Some(date) = date_header(now_secs) {
        response
            .headers_mut()
            .insert(axum::http::header::DATE, date);
    }
    response
}

/// Ends the payload of a continuation token that resumes past a common prefix. No UTF-8 text holds
/// this byte, so such a payload is never a key's.
const PAST_THE_GROUP: u8 = 0xFF;

/// The opaque ListObjectsV2 continuation token of a page that ends with `last`: standard base64 of
/// the key, or of the common prefix and [`PAST_THE_GROUP`].
fn continuation_token(last: &ListingEntry) -> String {
    match last {
        ListingEntry::Object(object) => crate::checksum::base64_encode(object.key.as_bytes()),
        ListingEntry::Group(prefix) => {
            crate::checksum::base64_encode(&[prefix.as_bytes(), &[PAST_THE_GROUP]].concat())
        }
    }
}

/// Where the token of this decoded `payload` resumes: the inverse of [`continuation_token`]. A
/// token issued before #1328 always held a key, and resumes after that key as it did.
///
/// `None` for a payload no page was given, which is not text or names an empty prefix — the caller
/// answers `400 InvalidArgument` (never a silent restart from the top).
fn token_resume_point(payload: &[u8]) -> Option<ResumePoint<'_>> {
    match payload.strip_suffix(&[PAST_THE_GROUP]) {
        Some([]) => None,
        Some(prefix) => std::str::from_utf8(prefix).ok().map(ResumePoint::Group),
        None => std::str::from_utf8(payload).ok().map(ResumePoint::Name),
    }
}

/// Percent-encode a listing value for `encoding-type=url` (issue #507 Delta 1). RENDER-TIME
/// ONLY — filtering, grouping, resume comparison and token payloads all use raw keys; this
/// projects a value onto the wire. Only the unreserved set `A-Za-z0-9`, `-`, `_`, `.`, `~`
/// plus `/` (S3 keeps a key's path separators literal) pass through unescaped; every other
/// byte encodes as `%XX` (upper-hex) over its UTF-8 bytes — a space becomes `%20`, never `+`
/// (botocore URL-decodes these values, so `a&b/c d` must return as `a%26b/c%20d`).
fn url_encode_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push(
                    char::from_digit(u32::from(b >> 4), 16)
                        .expect("nibble")
                        .to_ascii_uppercase(),
                );
                out.push(
                    char::from_digit(u32::from(b & 0x0f), 16)
                        .expect("nibble")
                        .to_ascii_uppercase(),
                );
            }
        }
    }
    out
}

/// Project a listing value onto the wire: under `encoding-type=url` percent-encode it
/// ([`url_encode_value`], Delta 1) THEN XML-escape; otherwise XML-escape only. URL-encoding
/// leaves no XML-special byte in practice, but the XML escape stays as the outer invariant
/// (ADR-0046 XML decision) so the output is well-formed either way. ListMultipartUploads projects
/// its keys through it too (`multipart_listing`).
pub(crate) fn project_value(s: &str, encode: bool) -> String {
    if encode {
        xml_escape(&url_encode_value(s))
    } else {
        xml_escape(s)
    }
}

/// Render one `<Contents>` row — key projected ([`project_value`]; URL-encoded under
/// `encoding-type=url`), size, the S3-quoted ETag (when recorded and well-formed), the
/// ISO-8601 `<LastModified>` (when recorded and renderable), and a `STANDARD` storage class.
/// An object whose metadata predates the timestamp model has `modified: None`; the element is
/// OMITTED then — like the ETag right below — never backfilled with the epoch: sync tools
/// (`aws s3 sync`, rclone) compare `LastModified` to decide whether to transfer, and a
/// fabricated `1970-01-01` makes every local copy look newer, silently leaving stale content
/// in place. This mirrors the GET/HEAD arm, which already omits the `Last-Modified` HEADER
/// for the same records (`modified.and_then(http_date)`), so a legacy object presents one
/// consistent "no recorded time" face on every surface; the stock SDKs model the field as
/// optional (a parse cannot fail on absence), and a consumer that then errors does so VISIBLY
/// — the fail-closed trade over silently corrupting sync decisions with invented data
/// (ADR-0047 stance).
///
/// The same degrade-by-omission covers the two ways a RECORDED value can still be
/// unpresentable, so one pathological record can never poison the whole listing document for
/// every other object in the bucket: a `modified` past year 9999 has no valid RFC-3339
/// rendering ([`iso8601`] returns `None`, the bound [`http_date`](crate::dates::http_date) already applies on GET),
/// and a stored ETag that is not a well-formed entity-tag (store corruption / out-of-band
/// edits — `xml_escape` cannot neutralise an XML-1.0-forbidden control byte) is omitted via
/// the SAME [`etag_header`] validation the GET path uses.
///
/// `<LastModified>` is the **shown** time ([`shown_modified`], #768): the stored time capped at
/// `now_secs`, the response's one clock reading, so a row never shows a time later than the
/// listing's `Date`, and a stored time past year 9999 is shown as that reading, not omitted as
/// unrenderable. The cap is applied here, per emitted row. `None` (a clock that could not be read)
/// caps nothing: the stored time is rendered as stored.
pub(crate) fn render_contents(
    out: &mut String,
    obj: &ListedObject,
    encode: bool,
    now_secs: Option<u64>,
) {
    out.push_str("<Contents><Key>");
    out.push_str(&project_value(&obj.key, encode));
    out.push_str("</Key>");
    if let Some(rendered) = shown_modified(obj.modified, now_secs).and_then(iso8601) {
        out.push_str("<LastModified>");
        out.push_str(&rendered);
        out.push_str("</LastModified>");
    }
    if let Some(etag) = obj.etag.as_deref().filter(|e| etag_header(e).is_some()) {
        out.push_str("<ETag>");
        out.push_str(&xml_escape(&quote_etag(etag)));
        out.push_str("</ETag>");
    }
    out.push_str("<Size>");
    out.push_str(&obj.size.to_string());
    out.push_str("</Size><StorageClass>STANDARD</StorageClass></Contents>");
}

/// Render the `<CommonPrefixes>` rollups (each already delimiter-terminated); each prefix is
/// projected ([`project_value`]; URL-encoded under `encoding-type=url`).
fn render_common_prefixes(out: &mut String, prefixes: &[String], encode: bool) {
    for cp in prefixes {
        out.push_str("<CommonPrefixes><Prefix>");
        out.push_str(&project_value(cp, encode));
        out.push_str("</Prefix></CommonPrefixes>");
    }
}

/// The request-level fields both listing renderers echo back into `<ListBucketResult>` — the
/// bucket name, `prefix`, `delimiter`, effective `max-keys`, and whether `encoding-type=url`
/// is in effect. Bundled so each renderer keeps a small argument list (clippy too-many-args).
struct ListView<'a> {
    bucket: &'a str,
    prefix: &'a str,
    delimiter: Option<&'a str>,
    max_keys: usize,
    encode: bool,
}

/// Emit a ListObjectsV2 `<ListBucketResult>` (issue #507). `KeyCount` is the COMBINED count
/// of `Contents` + `CommonPrefixes` returned; `NextContinuationToken` is present only when
/// the listing was truncated, and is the opaque token for the next page. Under
/// `encoding-type=url` (`view.encode`) the `Key`/`Prefix`/`Delimiter`/`CommonPrefixes`/
/// `StartAfter` values are percent-encoded and an `<EncodingType>url</EncodingType>` element is
/// emitted; the opaque `ContinuationToken`/`NextContinuationToken` are left UNTOUCHED so a
/// returned token resumes verbatim (Delta 1). `now_secs` is the response's one clock reading,
/// which each emitted row's `<LastModified>` is capped at ([`render_contents`], #768).
fn render_list_v2(
    view: &ListView<'_>,
    request_token: Option<&str>,
    start_after: Option<&str>,
    page: &ListPage,
    now_secs: Option<u64>,
) -> String {
    let encode = view.encode;
    let key_count = page.contents.len() + page.common_prefixes.len();
    let mut out = String::with_capacity(256 + key_count * 128);
    out.push_str(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    out.push_str(&format!("<Name>{}</Name>", xml_escape(view.bucket)));
    out.push_str(&format!(
        "<Prefix>{}</Prefix>",
        project_value(view.prefix, encode)
    ));
    out.push_str(&format!("<KeyCount>{key_count}</KeyCount>"));
    out.push_str(&format!("<MaxKeys>{}</MaxKeys>", view.max_keys));
    if let Some(delim) = view.delimiter {
        out.push_str(&format!(
            "<Delimiter>{}</Delimiter>",
            project_value(delim, encode)
        ));
    }
    // The `<EncodingType>` element is echoed only when the client asked for `url`, matching AWS.
    if encode {
        out.push_str("<EncodingType>url</EncodingType>");
    }
    out.push_str(&format!("<IsTruncated>{}</IsTruncated>", page.is_truncated));
    // The opaque tokens are echoed VERBATIM (only XML-escaped, never URL-encoded) so a returned
    // token resumes the listing exactly (Delta 1).
    if let Some(tok) = request_token {
        out.push_str(&format!(
            "<ContinuationToken>{}</ContinuationToken>",
            xml_escape(tok)
        ));
    }
    if let Some(next) = &page.next_token {
        out.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            xml_escape(next)
        ));
    }
    // Echo `<StartAfter>` when the request carried it (URL-encoded under `encoding-type=url`).
    if let Some(sa) = start_after {
        out.push_str(&format!(
            "<StartAfter>{}</StartAfter>",
            project_value(sa, encode)
        ));
    }
    for obj in &page.contents {
        render_contents(&mut out, obj, encode, now_secs);
    }
    render_common_prefixes(&mut out, &page.common_prefixes, encode);
    out.push_str("</ListBucketResult>");
    out
}

/// Emit a v1 ListObjects `<ListBucketResult>` — the thin compat shim (`GET /bucket`, no
/// `list-type`). `Marker`-based rather than token-based: it echoes the request `<Marker>`
/// and, when truncated with a delimiter, a `<NextMarker>` (the last RETURNED item — the
/// common prefix for a rollup, `page.next_marker`) the client resends as `marker`. `now_secs`
/// is the response's one clock reading, which each emitted row's `<LastModified>` is capped at
/// ([`render_contents`], #768).
fn render_list_v1(
    view: &ListView<'_>,
    request_marker: &str,
    page: &ListPage,
    now_secs: Option<u64>,
) -> String {
    let encode = view.encode;
    let key_count = page.contents.len() + page.common_prefixes.len();
    let mut out = String::with_capacity(256 + key_count * 128);
    out.push_str(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    out.push_str(&format!("<Name>{}</Name>", xml_escape(view.bucket)));
    out.push_str(&format!(
        "<Prefix>{}</Prefix>",
        project_value(view.prefix, encode)
    ));
    out.push_str(&format!(
        "<Marker>{}</Marker>",
        project_value(request_marker, encode)
    ));
    out.push_str(&format!("<MaxKeys>{}</MaxKeys>", view.max_keys));
    if let Some(delim) = view.delimiter {
        out.push_str(&format!(
            "<Delimiter>{}</Delimiter>",
            project_value(delim, encode)
        ));
    }
    // The `<EncodingType>` element is echoed only when the client asked for `url`, matching AWS.
    if encode {
        out.push_str("<EncodingType>url</EncodingType>");
    }
    out.push_str(&format!("<IsTruncated>{}</IsTruncated>", page.is_truncated));
    // AWS emits `<NextMarker>` in a v1 listing ONLY when a `delimiter` is set; without one the
    // client resumes from the last `<Key>` of `<Contents>` itself. Emitting it unconditionally
    // is a non-AWS superset that a conforming client ignores — match AWS and gate on delimiter
    // (issue #507 conformance nit). The value is the last RETURNED item (`next_marker`): for a
    // delimiter rollup that is the common prefix (`a/`), NOT a key of the group (`a/2`) — a
    // client that stores `a/` and resends it as `marker` must skip the whole group, which the
    // seam's resume rule guarantees ([`ListPage`]).
    // Under `encoding-type=url` the marker echo is URL-encoded (Delta 1).
    if let Some(next) = &page.next_marker {
        if view.delimiter.is_some() {
            out.push_str(&format!(
                "<NextMarker>{}</NextMarker>",
                project_value(next, encode)
            ));
        }
    }
    for obj in &page.contents {
        render_contents(&mut out, obj, encode, now_secs);
    }
    render_common_prefixes(&mut out, &page.common_prefixes, encode);
    out.push_str("</ListBucketResult>");
    out
}

/// A `200` XML listing response. Declares `content-length` so the access-log body wrapper
/// ([`AccessLogged`](crate::access_log::AccessLogged)) accounts the transfer as complete (see [`empty_response`](crate::object::empty_response)).
pub(crate) fn list_response(xml: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/xml")
        .header("content-length", xml.len().to_string())
        .body(Body::from(xml))
        .expect("static response is always valid")
}
