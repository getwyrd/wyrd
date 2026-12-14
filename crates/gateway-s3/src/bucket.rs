//! **CreateBucket** (`PUT /{bucket}`) and **HeadBucket** (`HEAD /{bucket}`) on the S3 wire
//! surface (#1221, ADR-0046 decisions 1, 2, 4 and 6). The bucket is the container the seam
//! speaks of ([`ContainerGateway`]): this module alone holds the S3 projection — the naming
//! rules, the `CreateBucketConfiguration` body and the S3 answers — and the composition root
//! holds the record, which it creates once under `require_absent` and never changes.

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use wyrd_gateway_core::{ContainerCreateAnswer, ContainerGateway};

use crate::bulk_delete::{char_data, malformed_xml};
use crate::error::{error_response, gateway_error_response};
use crate::multipart::read_intact_body;
use crate::object::empty_response;
use crate::request_id::RequestId;
use crate::routing::DecodedQuery;
use crate::sigv4;
use crate::AppState;

/// The most bytes a CreateBucket request body may carry, as it arrives on the wire, `aws-chunked`
/// framing included. The only body this gateway reads is a `CreateBucketConfiguration` naming a
/// `LocationConstraint`, a region name of a few dozen bytes in a document of under 200; the cap
/// bounds what the front door holds while it checks that the body arrived whole and as signed.
pub(crate) const MAX_CREATE_BUCKET_BODY_BYTES: usize = 4096;

/// The query keys a CreateBucket may carry: the operation's name an SDK may add (`x-id`), which
/// selects nothing. CreateBucket takes no query parameter of its own, and every other key on a
/// `PUT /{bucket}` names a bucket operation this gateway does not serve — the denylisted ones
/// are refused by the route's classifier, and one no list names (S3 adds bucket configurations
/// over time: `?metadataJournalTable`, `?abac`) is refused here, so it never creates a bucket
/// the client did not ask for.
const CREATE_BUCKET_QUERY_KEYS: &[&str] = &["x-id"];

/// The header S3 creates a bucket with Object Lock by. Object Lock is not implemented, so a
/// create that asks for it is refused, never served without it.
const OBJECT_LOCK_HEADER: &str = "x-amz-bucket-object-lock-enabled";

/// The header S3 picks a general-purpose bucket's namespace by: [`GLOBAL_NAMESPACE`], S3's
/// default where the header is absent, or [`ACCOUNT_REGIONAL_NAMESPACE`]. Every bucket this
/// gateway creates is in the one global namespace, so a create that asks for the other is
/// refused, never created in the global one.
const NAMESPACE_HEADER: &str = "x-amz-bucket-namespace";

/// The shared namespace every bucket of this gateway is in, as `x-amz-bucket-namespace` spells
/// it.
const GLOBAL_NAMESPACE: &str = "global";

/// The per-account, per-region namespace `x-amz-bucket-namespace` may ask for instead. Not
/// implemented.
const ACCOUNT_REGIONAL_NAMESPACE: &str = "account-regional";

/// The region a create names when it names none, by S3's convention: an empty body, a
/// `CreateBucketConfiguration` with no `<LocationConstraint>`, and an empty
/// `<LocationConstraint/>` all ask for `us-east-1`. A gateway configured for another region
/// refuses each of them as it refuses any other region, so a create never lands in a region the
/// client did not ask for.
const DEFAULT_LOCATION: &str = "us-east-1";

/// S3's legacy `LocationConstraint` alias, and the region it names: `EU` is `eu-west-1`
/// (`BucketLocationConstraint`), so a deployment in `eu-west-1` creates a bucket a client
/// constrains to `EU`.
const EU_ALIAS: (&str, &str) = ("EU", "eu-west-1");

/// Whether S3's bucket-naming rules (general-purpose buckets) allow `name`: 3 to 63 bytes of
/// lower-case letters, digits, `.` and `-`, starting and ending with a letter or digit, no two
/// adjacent dots, not in the form of an IPv4 address, and none of the reserved prefixes and
/// suffixes ([`RESERVED_PREFIXES`], [`RESERVED_SUFFIXES`]). The validator's test-side statement
/// of the same rules (`crates/validate/tests/smoke_loopback.rs`, `s3_allows_bucket_name`) must
/// agree with this one; the gateway does not depend on that crate.
///
/// Applied where a bucket is CREATED only, as `MAX_KEY_BYTES` is applied where an object is: a
/// record written before these rules (or outside the S3 surface) stays readable by HeadBucket
/// and listing.
pub(crate) fn s3_allows_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let allowed = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'.' || *b == b'-';
    let edge = |b: Option<&u8>| b.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let ip = name.split('.').count() == 4 && name.split('.').all(|part| part.parse::<u8>().is_ok());
    (3..=63).contains(&bytes.len())
        && bytes.iter().all(allowed)
        && edge(bytes.first())
        && edge(bytes.last())
        && !name.contains("..")
        && !ip
        && !RESERVED_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        && !RESERVED_SUFFIXES
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

/// The prefixes S3 reserves, which no general-purpose bucket name starts with: punycode
/// (`xn--`), and two S3 keeps for itself.
const RESERVED_PREFIXES: [&str; 3] = ["xn--", "sthree-", "amzn-s3-demo-"];

/// The suffixes S3 reserves for names that are not general-purpose buckets, which none ends
/// with: access-point aliases (`-s3alias`), Object Lambda access-point aliases (`--ol-s3`),
/// Multi-Region Access Points (`.mrap`), directory buckets (`--x-s3`), table buckets
/// (`--table-s3`) and account-regional-namespace buckets (`-an`). This gateway creates none of
/// those, so a name ending in one is refused, never created as an ordinary bucket.
const RESERVED_SUFFIXES: [&str; 6] = [
    "-s3alias",
    "--ol-s3",
    ".mrap",
    "--x-s3",
    "--table-s3",
    "-an",
];

/// Why a `CreateBucketConfiguration` body was refused.
#[derive(Debug, PartialEq, Eq)]
enum ConfigError {
    /// Not a well-formed `CreateBucketConfiguration` document: `400 MalformedXML`.
    Malformed,
    /// A well-formed document asking for an option this gateway does not implement (a
    /// directory bucket's `<Location>` or `<Bucket>`, or the bucket's `<Tags>`): `501
    /// NotImplemented`, naming it, never ignored.
    Unsupported(&'static str),
}

/// The `CreateBucketConfiguration` options this gateway does not implement: the two that
/// configure a directory bucket, and the tags to set on the new bucket.
const UNSUPPORTED_CONFIG_FIELDS: [&str; 3] = ["Location", "Bucket", "Tags"];

/// Whether `text` is XML whitespace only (XML 1.0 §2.3 `S`: space, tab, CR and LF), the only
/// characters XML lets stand outside or between elements as no content. Not [`str::trim`], whose
/// Unicode whitespace (U+00A0, U+0085, U+2028, …) is content to XML, or no XML character at all
/// (U+000B): a body of it is not a document, and text of it in the configuration is not empty.
fn is_xml_whitespace(text: &str) -> bool {
    text.chars().all(|c| matches!(c, ' ' | '\t' | '\r' | '\n'))
}

/// The region a CreateBucket body asks for. A body of XML whitespace only ([`is_xml_whitespace`],
/// the empty body included) carries no configuration and a `CreateBucketConfiguration` may name
/// no `<LocationConstraint>`: both ask for [`DEFAULT_LOCATION`], as S3 reads them. A named
/// constraint is S3's reading of the value: an empty `<LocationConstraint/>` names `us-east-1`
/// and the legacy `EU` names `eu-west-1` ([`EU_ALIAS`]); any other value is the region it spells.
/// Every other body is parsed, and refused unless it is a well-formed configuration:
/// well-formedness is [`roxmltree`]'s (which refuses DTDs), and the value is read fail-closed by
/// [`char_data`], as a bulk delete's `<Key>` is.
fn requested_region(body: &[u8]) -> Result<String, ConfigError> {
    let text = std::str::from_utf8(body).map_err(|_| ConfigError::Malformed)?;
    if is_xml_whitespace(text) {
        return Ok(DEFAULT_LOCATION.to_string());
    }
    let doc = roxmltree::Document::parse(text).map_err(|_| ConfigError::Malformed)?;
    let root = doc.root_element();
    if root.tag_name().name() != "CreateBucketConfiguration" {
        return Err(ConfigError::Malformed);
    }
    let mut constraint = None;
    for child in root.children() {
        if child.is_text() {
            if child.text().is_some_and(|t| !is_xml_whitespace(t)) {
                return Err(ConfigError::Malformed);
            }
            continue;
        }
        if !child.is_element() {
            continue;
        }
        let name = child.tag_name().name();
        if name == "LocationConstraint" {
            if constraint.is_some() {
                return Err(ConfigError::Malformed);
            }
            let value = char_data(&child).map_err(|()| ConfigError::Malformed)?;
            constraint = Some(if value.is_empty() {
                DEFAULT_LOCATION.to_string()
            } else if value == EU_ALIAS.0 {
                EU_ALIAS.1.to_string()
            } else {
                value
            });
        } else if let Some(field) = UNSUPPORTED_CONFIG_FIELDS.iter().find(|f| **f == name) {
            return Err(ConfigError::Unsupported(field));
        } else {
            return Err(ConfigError::Malformed);
        }
    }
    Ok(constraint.unwrap_or_else(|| DEFAULT_LOCATION.to_string()))
}

/// The `501` message for a CreateBucket query key outside [`CREATE_BUCKET_QUERY_KEYS`]. The key
/// is the client's, decoded, and may hold any character: it is named only when it is printable
/// ASCII, so the error document never carries a character XML 1.0 cannot (`error_response`
/// escapes markup, not control characters).
fn unsupported_query_message(key: &str) -> String {
    if !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic()) {
        format!("the `{key}` S3 subresource/operation is not supported")
    } else {
        "a query parameter names an S3 subresource/operation that is not supported".to_string()
    }
}

/// Whether the request asks for Object Lock: `Ok(true)` if any `x-amz-bucket-object-lock-enabled`
/// value is `true`, `Ok(false)` if there is none or every one is `false` (either case), `Err` for
/// any other value.
fn object_lock_requested(headers: &HeaderMap) -> Result<bool, ()> {
    let mut requested = false;
    for value in headers.get_all(OBJECT_LOCK_HEADER) {
        let value = value.to_str().map_err(|_| ())?;
        if value.eq_ignore_ascii_case("true") {
            requested = true;
        } else if !value.eq_ignore_ascii_case("false") {
            return Err(());
        }
    }
    Ok(requested)
}

/// Whether the request asks for a namespace other than the global one: `Ok(false)` if there is
/// no `x-amz-bucket-namespace` or every value is [`GLOBAL_NAMESPACE`], `Ok(true)` if any is
/// [`ACCOUNT_REGIONAL_NAMESPACE`], `Err` for any other value. The values are matched exactly, as
/// S3 spells them.
fn regional_namespace_requested(headers: &HeaderMap) -> Result<bool, ()> {
    let mut requested = false;
    for value in headers.get_all(NAMESPACE_HEADER) {
        match value.to_str().map_err(|_| ())? {
            GLOBAL_NAMESPACE => {}
            ACCOUNT_REGIONAL_NAMESPACE => requested = true,
            _ => return Err(()),
        }
    }
    Ok(requested)
}

/// **CreateBucket**: `PUT /{bucket}` (#1221). Every refusal is decided before the seam is
/// called, so a refused create writes no record:
///
/// 1. a query key other than [`CREATE_BUCKET_QUERY_KEYS`] is `501 NotImplemented`, naming it:
///    it asks for another bucket operation, never for a create;
/// 2. a namespace other than the global one asked for (`x-amz-bucket-namespace:
///    account-regional`) is `501 NotImplemented`, and a value S3 does not define `400
///    InvalidArgument`. This comes before the naming rules: an account-regional name ends in the
///    `-an` those rules reserve, and the answer that says why it is refused is the namespace's;
/// 3. a name S3's rules forbid ([`s3_allows_bucket_name`]) is `400 InvalidBucketName`;
/// 4. Object Lock asked for is `501 NotImplemented`; a value that is neither `true` nor `false`
///    is `400 InvalidArgument`;
/// 5. the body is read whole and checked against its payload mode ([`read_intact_body`]); a
///    body that is neither XML whitespace only nor a `CreateBucketConfiguration` is `400
///    MalformedXML`, one asking for a directory bucket or tags `501 NotImplemented`, and one
///    whose region ([`requested_region`]: `us-east-1` where it names none) is not this gateway's
///    configured region `400 IllegalLocationConstraintException`.
///
/// Then the seam creates the container under `require_absent`: `Created` answers `200` with the
/// bucket's `Location`, and `AlreadyExists` — the record existed, or a concurrent create
/// committed first — `409 BucketAlreadyOwnedByYou` (the single-owner Alpha deployment, ADR-0046
/// decision 4).
pub(crate) async fn create_bucket<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
    query: &DecodedQuery,
    headers: &HeaderMap,
    payload: sigv4::PayloadHash,
    body: Body,
) -> Response
where
    G: ContainerGateway,
{
    if let Some(key) = query.key_outside(CREATE_BUCKET_QUERY_KEYS) {
        return error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            &unsupported_query_message(key),
        );
    }
    match regional_namespace_requested(headers) {
        Ok(false) => {}
        Ok(true) => {
            return error_response(
                request_id,
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "the account-regional bucket namespace (x-amz-bucket-namespace) is not \
                 supported: every bucket is in the global namespace",
            )
        }
        Err(()) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "x-amz-bucket-namespace must be `global` or `account-regional`",
            )
        }
    }
    if !s3_allows_bucket_name(bucket) {
        return error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidBucketName",
            "the specified bucket is not valid: a bucket name is 3 to 63 lower-case letters, \
             digits, `.` and `-`, starts and ends with a letter or digit, has no `..`, is not \
             an IP address, and neither starts nor ends with a prefix or suffix S3 reserves",
        );
    }
    match object_lock_requested(headers) {
        Ok(false) => {}
        Ok(true) => {
            return error_response(
                request_id,
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "Object Lock (x-amz-bucket-object-lock-enabled) is not supported",
            )
        }
        Err(()) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "x-amz-bucket-object-lock-enabled must be `true` or `false`",
            )
        }
    }
    // ACL, grant and object-ownership headers (`x-amz-acl`, `x-amz-grant-*`,
    // `x-amz-object-ownership`) are not read, as no verb of this gateway reads them: ACLs are
    // outside the 0.1 Alpha S3 surface (#513) and outside this slice. Alpha has one owner
    // (ADR-0046 decision 4), and a bucket is open to the gateway's signed callers and no one else
    // whatever such a header asks, so ignoring one never opens a bucket wider. Refusing them is
    // one change for every verb, which must still accept the values that ask for what the
    // gateway does (`x-amz-acl: private`, `x-amz-object-ownership: BucketOwnerEnforced`).
    // deferred: #513 — refuse ACL, grant and object-ownership headers instead of ignoring them
    // Nothing reaches the seam, which commits, until the body has arrived whole and as signed.
    // This read waits on the client with no deadline, as multipart Create's does
    // (`multipart::intact_body`); a request-body deadline for every route but UploadPart, which
    // has its own (`PartBody`), is #1191's.
    // deferred: #1191
    let body = match read_intact_body(request_id, payload, body, MAX_CREATE_BUCKET_BODY_BYTES).await
    {
        Ok(body) => body,
        Err(refused) => return refused,
    };
    // A create that names no region asks for `us-east-1` (`DEFAULT_LOCATION`), so it is compared
    // as any other: never created on an endpoint configured for another region.
    //
    // A constraint naming the configured region creates, `us-east-1` included. S3 itself refuses
    // an explicit `<LocationConstraint>us-east-1</LocationConstraint>` (`400
    // InvalidLocationConstraint`: its default region is asked for by naming none); this gateway
    // deliberately does not. The client gets exactly the region it named, so nothing it asked
    // for is dropped, and a client that names it is served rather than refused.
    match requested_region(&body) {
        Ok(region) if region == state.config.region => {}
        Ok(_) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "IllegalLocationConstraintException",
                &format!(
                    "the location constraint, or us-east-1 where none is named, is another \
                     region than this endpoint's, {}",
                    state.config.region
                ),
            )
        }
        Err(ConfigError::Malformed) => return malformed_xml(request_id),
        Err(ConfigError::Unsupported(field)) => {
            return error_response(
                request_id,
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                &format!("the CreateBucketConfiguration `{field}` option is not supported"),
            )
        }
    }
    match state.gateway.create_container(bucket).await {
        Ok(ContainerCreateAnswer::Created) => {
            let mut response = empty_response(StatusCode::OK);
            // The name passed the naming rules above, so `/{bucket}` is a valid header value.
            if let Ok(location) = HeaderValue::from_str(&format!("/{bucket}")) {
                response.headers_mut().insert("location", location);
            }
            response
        }
        Ok(ContainerCreateAnswer::AlreadyExists) => error_response(
            request_id,
            StatusCode::CONFLICT,
            "BucketAlreadyOwnedByYou",
            "the bucket you tried to create already exists, and you own it",
        ),
        Ok(ContainerCreateAnswer::Unsupported) => error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "this gateway does not create buckets",
        ),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

/// **HeadBucket**: `HEAD /{bucket}` (#1221). `200` exactly when the bucket's record exists,
/// carrying `x-amz-bucket-region` (the configured region, ADR-0046 decision 4); `404` when it
/// does not. Neither has a body. No naming rule applies: a name the rules refuse cannot have
/// been created here, and one stored before them answers as it is.
pub(crate) async fn head_bucket<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
) -> Response
where
    G: ContainerGateway,
{
    // `x-amz-expected-bucket-owner` is not read, as no verb of this gateway reads it: Alpha has
    // one owner and no account id to compare it with (ADR-0046 decision 4), and ownership headers
    // are outside this slice.
    // deferred: #513 — answer x-amz-expected-bucket-owner on every verb
    match state.gateway.head_container(bucket).await {
        Ok(true) => {
            let mut response = empty_response(StatusCode::OK);
            if let Ok(region) = HeaderValue::from_str(&state.config.region) {
                response.headers_mut().insert("x-amz-bucket-region", region);
            }
            response
        }
        Ok(false) => empty_response(StatusCode::NOT_FOUND),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn naming_rules_allow_and_refuse_as_s3_does() {
        // A reserved suffix is refused as a suffix only: these end in its letters, not in it.
        for ok in [
            "photos",
            "abc",
            "my-bucket.v2",
            "a1b",
            &"a".repeat(63),
            "japan",
            "photos-and",
            "photos-an1",
            "an-photos",
        ] {
            assert!(s3_allows_bucket_name(ok), "{ok:?}");
        }
        for bad in [
            "ab",
            &"a".repeat(64),
            "Photos",
            "my_bucket",
            "192.168.5.4",
            "-photos",
            "photos-",
            ".photos",
            "photos.",
            "pho..tos",
            "pho/tos",
            "xn--photos",
            "sthree-photos",
            "amzn-s3-demo-photos",
            "photos-s3alias",
            "photos--ol-s3",
            "photos.mrap",
            "photos--x-s3",
            "photos--table-s3",
            "photos-an",
        ] {
            assert!(!s3_allows_bucket_name(bad), "{bad:?}");
        }
    }

    #[test]
    fn requested_region_reads_the_configuration() {
        let ns = "http://s3.amazonaws.com/doc/2006-03-01/";
        let region = |r: &str| Ok(r.to_string());
        // Naming no region asks for us-east-1: no configuration, or one with no constraint.
        for none in [
            &b""[..],
            b"  \n",
            b" \t\r\n",
            b"<CreateBucketConfiguration/>",
            b"<CreateBucketConfiguration>\n  </CreateBucketConfiguration>",
        ] {
            assert_eq!(
                requested_region(none),
                region("us-east-1"),
                "{:?}",
                String::from_utf8_lossy(none)
            );
        }
        let doc = format!(
            "<CreateBucketConfiguration xmlns=\"{ns}\">\
             <LocationConstraint>eu-west-1</LocationConstraint></CreateBucketConfiguration>"
        );
        assert_eq!(requested_region(doc.as_bytes()), region("eu-west-1"));
        assert_eq!(
            requested_region(
                b"<CreateBucketConfiguration><LocationConstraint/></CreateBucketConfiguration>"
            ),
            region("us-east-1")
        );
        assert_eq!(
            requested_region(
                b"<CreateBucketConfiguration><LocationConstraint>EU</LocationConstraint>\
                  </CreateBucketConfiguration>"
            ),
            region("eu-west-1")
        );
        // The value is read as sent: Unicode whitespace around it is part of it.
        assert_eq!(
            requested_region(
                "<CreateBucketConfiguration><LocationConstraint>\u{a0}eu-west-1\
                 </LocationConstraint></CreateBucketConfiguration>"
                    .as_bytes()
            ),
            region("\u{a0}eu-west-1")
        );
        for malformed in [
            &b"not xml"[..],
            b"<Other><LocationConstraint>x</LocationConstraint></Other>",
            b"<CreateBucketConfiguration><LocationConstraint>a</LocationConstraint>\
              <LocationConstraint>b</LocationConstraint></CreateBucketConfiguration>",
            b"<CreateBucketConfiguration><Unknown/></CreateBucketConfiguration>",
            b"<CreateBucketConfiguration>text</CreateBucketConfiguration>",
            b"<CreateBucketConfiguration><LocationConstraint><x/></LocationConstraint>\
              </CreateBucketConfiguration>",
            b"\xff\xfe",
        ] {
            assert_eq!(
                requested_region(malformed),
                Err(ConfigError::Malformed),
                "{}",
                String::from_utf8_lossy(malformed)
            );
        }
        // Whitespace to Unicode but not to XML is content: a body of it is no document, and
        // text of it in the configuration is not empty. U+000B is no XML character at all.
        for space in [
            "\u{a0}", "\u{85}", "\u{2028}", "\u{b}", "\u{3000}", "\u{feff}",
        ] {
            assert_eq!(
                requested_region(space.as_bytes()),
                Err(ConfigError::Malformed),
                "the body {space:?}"
            );
            let inside = format!("<CreateBucketConfiguration>{space}</CreateBucketConfiguration>");
            assert_eq!(
                requested_region(inside.as_bytes()),
                Err(ConfigError::Malformed),
                "{inside:?}"
            );
        }
        assert_eq!(
            requested_region(
                b"<CreateBucketConfiguration><Location><Name>x</Name></Location>\
                  </CreateBucketConfiguration>"
            ),
            Err(ConfigError::Unsupported("Location"))
        );
        assert_eq!(
            requested_region(
                b"<CreateBucketConfiguration><LocationConstraint>us-east-1</LocationConstraint>\
                  <Tags><Tag><Key>k</Key><Value>v</Value></Tag></Tags>\
                  </CreateBucketConfiguration>"
            ),
            Err(ConfigError::Unsupported("Tags"))
        );
    }

    #[test]
    fn create_bucket_refuses_every_query_key_but_x_id() {
        let outside = |raw: &str| {
            DecodedQuery::decode(raw)
                .key_outside(CREATE_BUCKET_QUERY_KEYS)
                .map(str::to_string)
        };
        assert_eq!(outside(""), None);
        assert_eq!(outside("x-id=CreateBucket"), None);
        // Matched decoded, as SigV4 signs it.
        assert_eq!(outside("x%2Did=CreateBucket"), None);
        for (raw, key) in [
            ("metadataJournalTable", "metadataJournalTable"),
            ("abac", "abac"),
            (
                "x-id=CreateBucket&metadataInventoryTable",
                "metadataInventoryTable",
            ),
            ("%61bac=", "abac"),
        ] {
            assert_eq!(outside(raw).as_deref(), Some(key), "{raw:?}");
        }
        // The refusal names a printable key, and leaves out one XML 1.0 cannot carry.
        assert!(unsupported_query_message("abac").contains("`abac`"));
        for unprintable in ["\u{1}", "a\u{1b}b", "", "k\u{7f}"] {
            let message = unsupported_query_message(unprintable);
            assert!(
                message.bytes().all(|b| b.is_ascii_graphic() || b == b' '),
                "{unprintable:?}: {message:?}"
            );
        }
    }

    #[test]
    fn object_lock_header_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(object_lock_requested(&headers), Ok(false));
        headers.insert(OBJECT_LOCK_HEADER, HeaderValue::from_static("False"));
        assert_eq!(object_lock_requested(&headers), Ok(false));
        headers.insert(OBJECT_LOCK_HEADER, HeaderValue::from_static("true"));
        assert_eq!(object_lock_requested(&headers), Ok(true));
        headers.insert(OBJECT_LOCK_HEADER, HeaderValue::from_static("yes"));
        assert_eq!(object_lock_requested(&headers), Err(()));
    }

    #[test]
    fn namespace_header_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(regional_namespace_requested(&headers), Ok(false));
        headers.insert(NAMESPACE_HEADER, HeaderValue::from_static("global"));
        assert_eq!(regional_namespace_requested(&headers), Ok(false));
        headers.insert(
            NAMESPACE_HEADER,
            HeaderValue::from_static("account-regional"),
        );
        assert_eq!(regional_namespace_requested(&headers), Ok(true));
        // Any value asking for the regional namespace decides, wherever it stands.
        headers.insert(NAMESPACE_HEADER, HeaderValue::from_static("global"));
        headers.append(
            NAMESPACE_HEADER,
            HeaderValue::from_static("account-regional"),
        );
        assert_eq!(regional_namespace_requested(&headers), Ok(true));
        // Matched exactly: another case, an empty value or a value S3 does not define is refused.
        for bad in [
            "Global",
            "ACCOUNT-REGIONAL",
            "",
            "regional",
            "global,account-regional",
        ] {
            headers.insert(NAMESPACE_HEADER, HeaderValue::from_static(bad));
            assert_eq!(regional_namespace_requested(&headers), Err(()), "{bad:?}");
        }
        headers.insert(
            NAMESPACE_HEADER,
            HeaderValue::from_bytes(b"glob\xffal").expect("an opaque header value"),
        );
        assert_eq!(regional_namespace_requested(&headers), Err(()));
    }
}
