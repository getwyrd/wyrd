//! The wire side of the multipart listings: their parameters, the page a request asks for, and
//! the XML that names it. `ListMultipartUploads` (`GET /{bucket}?uploads`) is served here
//! (#1193); the parameter and paging rules are written for both listings, so `ListParts` joins
//! it here.
//!
//! The seam answers a listing **whole** and sorted (`MultipartGateway`: "Listings are
//! complete"), and the page is computed here over that one sorted view, as
//! [`list_objects`](crate::listing::list_objects) pages the answer of
//! [`ContainerGateway::list_container`](wyrd_gateway_core::ContainerGateway::list_container). A
//! page is the first entries the request's filter keeps past its resume point, at most its page
//! size, and `IsTruncated` says whether a kept entry is left after them ([`page`]). So a
//! truncated page always names where the next one resumes, and the next page starts strictly
//! after the last entry this one returned: nothing is lost and nothing repeats. `prefix` is part
//! of that filter, so it selects before the page is cut, as ListObjects' does.
//!
//! Every parameter is read as SigV4 signed it, its key and value decoded once
//! ([`DecodedQuery`]), and read strictly. A parameter sent twice is `400 InvalidArgument`,
//! never first-wins. A page size that is not canonical decimal digits from 1 to S3's 32-bit
//! signed bound is `400 InvalidArgument`, never parsed leniently (`+5`, `05`) and never
//! ignored. A parameter this front door does not implement (`delimiter`) is refused `501`,
//! never ignored: a listing that ignored it would answer as if the client had not asked.
//!
//! # Keys XML cannot carry
//!
//! A ListMultipartUploads page names every upload it returns by key, and its last as the
//! `NextKeyMarker` the next page resumes after. A key can hold a character XML 1.0 cannot carry
//! (a C0 control other than tab, line feed and carriage return, or U+FFFE / U+FFFF), which no
//! escape makes legal. Under `encoding-type=url` such a key is percent-encoded, as on
//! ListObjects; without it, a page that would have to name one is refused `400
//! InvalidArgument`, asking for `encoding-type=url`, rather than sent malformed or with the key,
//! or the marker past it, left out. The values the answer echoes (`key-marker`,
//! `upload-id-marker`, `prefix`) are held to the same rule when they are read.
//!
//! # The empty key
//!
//! S3 has no empty key, and this front door routes no request to one (`/{bucket}/` is the
//! bucket's path), so an empty `key-marker` is read as no marker, and an `upload-id-marker`
//! beside it is ignored, as S3 reads them. That reading holds only while no upload a page names
//! is on an empty key: a truncated page that ended on one would name an empty `NextKeyMarker`,
//! and the request resuming from it would be answered that page again, without end. So this
//! listing is never handed an upload on the empty key: the gateway that lists uploads, the
//! composition root's, answers an error for a bucket that holds one (`500 InternalError` here),
//! naming the upload for an operator to abort, and no page names one.

use std::num::NonZeroUsize;

use axum::http::StatusCode;
use axum::response::Response;
use wyrd_gateway_core::ListedUpload;

use crate::error::{error_response, xml_escape};
use crate::listing::{iso8601, list_response, project_value};
use crate::multipart::xml10_text;
use crate::request_id::RequestId;
use crate::routing::{parse_part_number, DecodedQuery};

/// The most entries one page carries, and the page size of a request that names none: S3's
/// 1,000.
const MAX_PAGE: NonZeroUsize = match NonZeroUsize::new(1000) {
    Some(max) => max,
    None => panic!("1000 is not zero"),
};

/// The largest page size S3 reads, its 32-bit signed bound. A larger one is refused; one past
/// [`MAX_PAGE`] and within this bound is clamped to [`MAX_PAGE`], as S3 clamps it.
const MAX_PARAMETER: u32 = i32::MAX.unsigned_abs();

/// The namespace of every S3 listing document.
const S3_XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

/// A listing request refused before the seam is called, or a page refused before it is sent:
/// the status, S3 code and message it answers. It stays this small value until the handler
/// turns it into the response ([`ParameterRefusal::response`]).
#[derive(Debug)]
pub(crate) struct ParameterRefusal {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ParameterRefusal {
    /// `400 InvalidArgument` saying `message`.
    fn invalid(message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "InvalidArgument",
            message,
        }
    }

    /// The error response the request answers.
    pub(crate) fn response(&self, request_id: RequestId) -> Response {
        error_response(request_id, self.status, self.code, &self.message)
    }
}

/// The one value of parameter `name`, if it is sent; `400 InvalidArgument` if it is sent more
/// than once. A listing that took the first or the last of two would answer a request the
/// client may not have meant, the reason `classify_query` refuses a repeated multipart key.
fn single<'q>(query: &'q DecodedQuery, name: &'q str) -> Result<Option<&'q str>, ParameterRefusal> {
    let mut values = query.values(name);
    let first = values.next();
    if values.next().is_some() {
        return Err(ParameterRefusal::invalid(format!(
            "the `{name}` parameter appears more than once; it may appear at most once"
        )));
    }
    Ok(first)
}

/// The page size parameter `name`: [`MAX_PAGE`] when it is not sent, else its value, clamped to
/// [`MAX_PAGE`]. The value must be canonical decimal digits, the grammar a part number is read
/// by ([`parse_part_number`]: no sign, no leading zero, no whitespace), from 1 to
/// [`MAX_PARAMETER`]; anything else, `0` and an empty value among them, is `400
/// InvalidArgument`. A page of no entries is refused rather than answered: with entries to list
/// it could only claim to be the last page, losing them all, or be truncated with no marker to
/// resume from.
fn page_size(query: &DecodedQuery, name: &str) -> Result<NonZeroUsize, ParameterRefusal> {
    let Some(value) = single(query, name)? else {
        return Ok(MAX_PAGE);
    };
    parse_part_number(value)
        .filter(|size| *size <= MAX_PARAMETER)
        .and_then(|size| NonZeroUsize::new(usize::try_from(size).ok()?))
        .map(|size| size.min(MAX_PAGE))
        .ok_or_else(|| {
            ParameterRefusal::invalid(format!(
                "the `{name}` parameter must be a whole number from 1 to {MAX_PARAMETER}, in \
                 decimal digits with no sign, no leading zero and no whitespace"
            ))
        })
}

/// One computed page over a sorted listing: the entries it returns, and whether an entry the
/// request asked for is left after them.
struct Page<'a, T> {
    entries: Vec<&'a T>,
    is_truncated: bool,
}

/// The page of `sorted` that `wanted` keeps: its first `max` kept entries, in order.
/// `IsTruncated` is whether a kept entry is left after them, never inferred from the page's
/// length, so a page that ends exactly on the last kept entry is not truncated. `max` is never
/// zero, so a truncated page always has a last entry to name as its resume point.
fn page<'a, T>(sorted: &'a [T], wanted: impl Fn(&T) -> bool, max: NonZeroUsize) -> Page<'a, T> {
    let mut kept = sorted.iter().filter(|entry| wanted(entry));
    let entries: Vec<&T> = kept.by_ref().take(max.get()).collect();
    let is_truncated = kept.next().is_some();
    Page {
        entries,
        is_truncated,
    }
}

/// The request's `ListMultipartUploads` parameters, read before the reaper gate and the seam:
/// `max-uploads`, the `key-marker` / `upload-id-marker` resume point, `prefix` and
/// `encoding-type`, with the text the answer echoes each as. `delimiter` is refused.
pub(crate) struct UploadsQuery {
    max_uploads: NonZeroUsize,
    key_marker: Option<String>,
    upload_id_marker: Option<String>,
    prefix: String,
    encode: bool,
    /// The `KeyMarker`, `UploadIdMarker` and `Prefix` the answer echoes, rendered as it names
    /// them; each was representable, or the request was refused.
    echoed: Echoed,
}

/// The parameter values a ListMultipartUploads answer echoes, rendered.
struct Echoed {
    key_marker: String,
    upload_id_marker: String,
    prefix: String,
}

impl UploadsQuery {
    /// Read the parameters of `query`, or the answer a malformed or unimplemented one gets.
    pub(crate) fn parse(query: &DecodedQuery) -> Result<Self, ParameterRefusal> {
        // `delimiter` groups keys into common prefixes; this front door does not, and a listing
        // that ignored it would answer as if it had not been sent. An empty one groups nothing.
        // It is read like every other parameter, so one sent twice is refused even when both
        // values are empty.
        if single(query, "delimiter")?.is_some_and(|delimiter| !delimiter.is_empty()) {
            return Err(ParameterRefusal {
                status: StatusCode::NOT_IMPLEMENTED,
                code: "NotImplemented",
                message: "the `delimiter` parameter of ListMultipartUploads is not implemented; \
                          send the request without it"
                    .to_string(),
            });
        }
        // `url` percent-encodes the keys the answer names, as on ListObjects; any other value is
        // a client error, never a silent plain answer.
        let encode = match single(query, "encoding-type")? {
            None => false,
            Some("url") => true,
            Some(_) => {
                return Err(ParameterRefusal::invalid(
                    "the `encoding-type` parameter must be `url`".to_string(),
                ))
            }
        };
        let max_uploads = page_size(query, "max-uploads")?;
        // An empty `key-marker` is no marker, as on S3, where no key is empty. No page this
        // listing answers names an empty `NextKeyMarker` to resume from (module doc, *The empty
        // key*), so no request resuming a page is read as one starting over.
        let key_marker = single(query, "key-marker")?.filter(|marker| !marker.is_empty());
        // S3 reads `upload-id-marker` only beside a `key-marker`, and ignores it otherwise.
        let upload_id_marker = single(query, "upload-id-marker")?
            .filter(|marker| !marker.is_empty() && key_marker.is_some());
        let prefix = single(query, "prefix")?.unwrap_or("");
        let unrepresentable = |name: &str| {
            ParameterRefusal::invalid(format!(
                "the `{name}` parameter holds a character XML 1.0 cannot carry; send \
                 `encoding-type=url` to list keys that hold one"
            ))
        };
        let shown = |value: &str| {
            if encode {
                Some(project_value(value, true))
            } else {
                xml10_text(value)
            }
        };
        let echoed = Echoed {
            key_marker: shown(key_marker.unwrap_or(""))
                .ok_or_else(|| unrepresentable("key-marker"))?,
            // An upload id is named as it is, never percent-encoded, so `encoding-type=url`
            // cannot carry one that holds such a character; and no upload id does.
            upload_id_marker: xml10_text(upload_id_marker.unwrap_or("")).ok_or_else(|| {
                ParameterRefusal::invalid(
                    "the `upload-id-marker` parameter holds a character XML 1.0 cannot carry, \
                     which no upload id does"
                        .to_string(),
                )
            })?,
            prefix: shown(prefix).ok_or_else(|| unrepresentable("prefix"))?,
        };
        Ok(Self {
            max_uploads,
            key_marker: key_marker.map(str::to_string),
            upload_id_marker: upload_id_marker.map(str::to_string),
            prefix: prefix.to_string(),
            encode,
            echoed,
        })
    }

    /// Whether the request asks for `upload`: its key starts with `prefix`, and it comes after
    /// the resume point. A `key-marker` alone resumes after **every** upload of that key; with an
    /// `upload-id-marker` too, after that key's uploads whose ids are not past it (S3's rule for
    /// the pair). Both compare as the seam sorts: by key, then by upload id.
    fn wants(&self, upload: &ListedUpload) -> bool {
        if !upload.key.starts_with(&self.prefix) {
            return false;
        }
        let Some(key_marker) = &self.key_marker else {
            return true;
        };
        match upload.key.as_str().cmp(key_marker.as_str()) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => self
                .upload_id_marker
                .as_deref()
                .is_some_and(|id_marker| upload.upload_id.as_str() > id_marker),
        }
    }

    /// `key` as the answer names it: percent-encoded under `encoding-type=url`, then XML-escaped;
    /// else XML-escaped, or the `400 InvalidArgument` the request answers when the key holds a
    /// character XML 1.0 cannot carry (module doc).
    fn key_text(&self, key: &str) -> Result<String, ParameterRefusal> {
        if self.encode {
            return Ok(project_value(key, true));
        }
        xml10_text(key).ok_or_else(|| {
            ParameterRefusal::invalid(
                "an upload this page would name has a key holding a character XML 1.0 cannot \
                 carry; send `encoding-type=url` to list it"
                    .to_string(),
            )
        })
    }
}

/// `200` and the `ListMultipartUploadsResult` page of `uploads`, the bucket's whole set of
/// listed uploads sorted by key, then upload id (the seam's contract), that `asked` selects: the
/// uploads under its `prefix` past its resume point, at most `max-uploads` of them. A truncated
/// page names its last upload as the `NextKeyMarker` / `NextUploadIdMarker` pair the next
/// request resumes after. `Err` is the `400` a page answers when it would have to name a key it
/// cannot carry (module doc): every key is rendered before any of the document is.
///
/// `<Initiated>` is the upload's creation time **as the seam gives it**
/// ([`ListedUpload::initiated`], epoch milliseconds), cut to whole seconds ([`iso8601`]) and
/// changed in no other way. It is a fact about the upload, fixed when the upload was created, so
/// every listing shows the same value for it, whichever gateway answers and whatever that
/// gateway's clock reads: a time ahead of the answering gateway's clock (the creating gateway's
/// clock ran ahead, or this one's was set back) is shown as stored. It is deliberately **not**
/// capped at the response's clock as a modification time is
/// ([`shown_modified`](crate::dates::shown_modified), #768). That cap is RFC 9110 §8.8.2.1's
/// rule for `Last-Modified` against `Date`, and it shows a future stored time as a "now" that
/// moves with each request; applied here it would report an unchanged upload as created at a
/// different time on each listing, which a client that compares upload ages (to abort old
/// ones) cannot use. So this function reads no clock, and the response's `Date` is the
/// server's own (hyper's). A time past year 9999 has no ISO-8601 rendering ([`iso8601`]); such
/// an upload is still listed, with its `<Initiated>` left out rather than made up.
///
/// The creation time is a wall-clock reading: a gateway holding an upload stamped by any other
/// clock answers the listing with an error, never with that stamp (the composition root's
/// does), so no date shown here is a reading of another clock.
pub(crate) fn list_uploads_response(
    bucket: &str,
    asked: &UploadsQuery,
    uploads: &[ListedUpload],
) -> Result<Response, ParameterRefusal> {
    let page = page(uploads, |upload| asked.wants(upload), asked.max_uploads);
    let named = page
        .entries
        .iter()
        .map(|upload| Ok((asked.key_text(&upload.key)?, *upload)))
        .collect::<Result<Vec<_>, ParameterRefusal>>()?;
    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListMultipartUploadsResult xmlns=\"{S3_XMLNS}\">"
    );
    // A bucket name XML cannot carry is left out, as the Initiate answer leaves it out
    // (`multipart::initiate_response`): the client named it.
    if let Some(bucket) = xml10_text(bucket) {
        xml.push_str(&format!("<Bucket>{bucket}</Bucket>"));
    }
    xml.push_str(&format!(
        "<KeyMarker>{}</KeyMarker><UploadIdMarker>{}</UploadIdMarker>",
        asked.echoed.key_marker, asked.echoed.upload_id_marker
    ));
    if page.is_truncated {
        // `page` returns at least one entry whenever it is truncated (`max` is never zero).
        if let Some((next, last)) = named.last() {
            xml.push_str(&format!(
                "<NextKeyMarker>{next}</NextKeyMarker>\
                 <NextUploadIdMarker>{}</NextUploadIdMarker>",
                xml_escape(&last.upload_id)
            ));
        }
    }
    xml.push_str(&format!("<Prefix>{}</Prefix>", asked.echoed.prefix));
    xml.push_str(&format!("<MaxUploads>{}</MaxUploads>", asked.max_uploads));
    if asked.encode {
        xml.push_str("<EncodingType>url</EncodingType>");
    }
    xml.push_str(&format!("<IsTruncated>{}</IsTruncated>", page.is_truncated));
    for (key, upload) in &named {
        xml.push_str(&format!(
            "<Upload><Key>{key}</Key><UploadId>{}</UploadId>",
            xml_escape(&upload.upload_id)
        ));
        // The stored creation time, never capped at a clock read here (doc above).
        if let Some(initiated) = iso8601(upload.initiated) {
            xml.push_str(&format!("<Initiated>{initiated}</Initiated>"));
        }
        xml.push_str("<StorageClass>STANDARD</StorageClass></Upload>");
    }
    xml.push_str("</ListMultipartUploadsResult>");
    Ok(list_response(xml))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload(key: &str, upload_id: &str) -> ListedUpload {
        ListedUpload {
            key: key.to_string(),
            upload_id: upload_id.to_string(),
            initiated: 0,
        }
    }

    fn parsed(query: &str) -> Result<UploadsQuery, ParameterRefusal> {
        UploadsQuery::parse(&DecodedQuery::decode(query))
    }

    fn asked(query: &str) -> UploadsQuery {
        parsed(query).unwrap_or_else(|refused| panic!("{query}: {}", refused.message))
    }

    /// The `(status, code)` a request refused at parse answers.
    fn refusal(query: &str) -> (u16, &'static str) {
        match parsed(query) {
            Ok(_) => panic!("{query} was not refused"),
            Err(refused) => (refused.status.as_u16(), refused.code),
        }
    }

    fn keys<'a>(page: &Page<'a, ListedUpload>) -> Vec<(&'a str, &'a str)> {
        page.entries
            .iter()
            .map(|upload| (upload.key.as_str(), upload.upload_id.as_str()))
            .collect()
    }

    fn size(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("not zero")
    }

    #[test]
    fn a_page_is_truncated_only_while_a_wanted_entry_is_left_after_it() {
        let sorted = [1, 2, 3, 4, 5, 6];
        let first = page(&sorted, |_| true, size(2));
        assert_eq!(first.entries, [&1, &2]);
        assert!(first.is_truncated);
        let exact = page(&sorted, |n| *n > 4, size(2));
        assert_eq!(exact.entries, [&5, &6]);
        assert!(!exact.is_truncated, "a page ending on the last entry");
        // Entries the filter drops after the page do not make it truncated.
        let even = page(&sorted, |n| n % 2 == 0 && *n < 5, size(2));
        assert_eq!(even.entries, [&2, &4]);
        assert!(!even.is_truncated, "only unwanted entries are left");
    }

    #[test]
    fn a_page_size_is_read_strictly_and_clamped() {
        assert_eq!(asked("uploads").max_uploads, MAX_PAGE);
        assert_eq!(asked("uploads&max-uploads=1").max_uploads, size(1));
        assert_eq!(asked("uploads&max-uploads=5000").max_uploads, MAX_PAGE);
        assert_eq!(
            asked("uploads&max-uploads=2147483647").max_uploads,
            MAX_PAGE
        );
        // An encoded key reads as its decoded spelling, as SigV4 signs it.
        assert_eq!(asked("uploads&max%2Duploads=2").max_uploads, size(2));
        for bad in [
            "0",
            "",
            "+1",
            "01",
            "-1",
            " 1",
            "1.0",
            "x",
            "2147483648",
            "99999999999",
        ] {
            let query = format!("uploads&max-uploads={bad}");
            assert_eq!(refusal(&query), (400, "InvalidArgument"), "{query}");
        }
        assert_eq!(refusal("uploads&max-uploads"), (400, "InvalidArgument"));
    }

    #[test]
    fn a_parameter_sent_twice_or_a_delimiter_is_refused() {
        for query in [
            "uploads&max-uploads=1&max-uploads=1",
            "uploads&key-marker=a&key-m%61rker=b",
            "uploads&prefix=a&prefix=a",
            "uploads&upload-id-marker=a&upload-id-marker=b",
            "uploads&encoding-type=url&encoding-type=url",
            "uploads&encoding-type=URL",
            "uploads&encoding-type=",
            // A repeated delimiter is refused as a repeat, whatever its values: empty ones too,
            // in every spelling of the key.
            "uploads&delimiter=&delimiter=",
            "uploads&delimiter=&d%65limiter=",
            "uploads&delimiter&delimiter",
            "uploads&delimiter=&delimiter=x",
            "uploads&delimiter=/&delimiter=/",
        ] {
            assert_eq!(refusal(query), (400, "InvalidArgument"), "{query}");
        }
        for query in ["uploads&delimiter=/", "uploads&d%65limiter=/"] {
            assert_eq!(refusal(query), (501, "NotImplemented"), "{query}");
        }
        // One empty delimiter groups nothing, so it is no request for grouping.
        assert!(parsed("uploads&delimiter=").is_ok());
        assert!(parsed("uploads&delimiter").is_ok());
    }

    #[test]
    fn a_refusal_answers_the_status_it_holds() {
        let ids = crate::request_id::RequestIds::new();
        for (query, status) in [("uploads&max-uploads=0", 400), ("uploads&delimiter=/", 501)] {
            let Err(refused) = parsed(query) else {
                panic!("{query} was not refused");
            };
            let response = refused.response(ids.mint());
            assert_eq!(response.status().as_u16(), status, "{query}");
        }
    }

    #[test]
    fn a_key_marker_alone_resumes_after_every_upload_of_its_key() {
        let uploads = [
            upload("j", "00"),
            upload("k", "00"),
            upload("k", "ff"),
            upload("k0", "00"),
        ];
        let marker = asked("uploads&key-marker=k");
        let after = page(&uploads, |u| marker.wants(u), MAX_PAGE);
        assert_eq!(keys(&after), [("k0", "00")]);
        // An upload id marker with no key marker is ignored, as S3 ignores it.
        let ignored = asked("uploads&upload-id-marker=zz");
        let all = page(&uploads, |u| ignored.wants(u), MAX_PAGE);
        assert_eq!(all.entries.len(), uploads.len());
        assert_eq!(ignored.echoed.upload_id_marker, "");
    }

    #[test]
    fn a_marker_pair_resumes_after_the_upload_it_names() {
        let uploads = [
            upload("k", "aa"),
            upload("k", "bb"),
            upload("k", "cc"),
            upload("l", "00"),
        ];
        let pair = asked("uploads&key-marker=k&upload-id-marker=bb");
        let after = page(&uploads, |u| pair.wants(u), MAX_PAGE);
        assert_eq!(keys(&after), [("k", "cc"), ("l", "00")]);
    }

    #[test]
    fn a_prefix_selects_before_the_page_is_cut() {
        let uploads = [
            upload("data/c", "01"),
            upload("logs/a", "02"),
            upload("logs/b", "03"),
            upload("logs/b", "04"),
            upload("zz", "05"),
        ];
        let logs = asked("uploads&prefix=logs/&max-uploads=2");
        let first = page(&uploads, |u| logs.wants(u), logs.max_uploads);
        assert_eq!(keys(&first), [("logs/a", "02"), ("logs/b", "03")]);
        assert!(first.is_truncated);
        let rest =
            asked("uploads&prefix=logs/&max-uploads=2&key-marker=logs/b&upload-id-marker=03");
        let second = page(&uploads, |u| rest.wants(u), rest.max_uploads);
        assert_eq!(keys(&second), [("logs/b", "04")]);
        assert!(!second.is_truncated, "`zz` is not under the prefix");
    }

    #[test]
    fn a_page_that_must_name_a_key_xml_cannot_carry_is_refused_unless_url_encoded() {
        let uploads = [upload("a", "01"), upload("k\u{1}", "02"), upload("z", "03")];
        let status = |query: &str, uploads: &[ListedUpload]| -> Result<u16, (u16, &str)> {
            list_uploads_response("b", &asked(query), uploads)
                .map(|response| response.status().as_u16())
                .map_err(|refused| (refused.status.as_u16(), refused.code))
        };
        assert_eq!(status("uploads&max-uploads=1", &uploads), Ok(200));
        assert_eq!(
            status("uploads&key-marker=a&max-uploads=1", &uploads),
            Err((400, "InvalidArgument"))
        );
        assert_eq!(status("uploads", &uploads), Err((400, "InvalidArgument")));
        let encoded = asked("uploads&encoding-type=url&key-marker=a&max-uploads=1");
        assert_eq!(encoded.key_text("k\u{1}").ok().as_deref(), Some("k%01"));
        assert_eq!(
            status(
                "uploads&encoding-type=url&key-marker=a&max-uploads=1",
                &uploads
            ),
            Ok(200)
        );
        // An echoed value is held to the same rule when it is read.
        for query in [
            "uploads&key-marker=k%01",
            "uploads&prefix=k%01",
            "uploads&key-marker=k&upload-id-marker=%01",
            "uploads&encoding-type=url&key-marker=k&upload-id-marker=%01",
        ] {
            assert_eq!(refusal(query), (400, "InvalidArgument"), "{query}");
        }
        let echoed = asked("uploads&encoding-type=url&key-marker=k%01&prefix=k%01");
        assert_eq!(echoed.echoed.key_marker, "k%01");
        assert_eq!(echoed.echoed.prefix, "k%01");
    }
}
