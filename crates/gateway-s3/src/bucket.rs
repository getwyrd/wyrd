//! **CreateBucket** (`PUT /{bucket}`) and **HeadBucket** (`HEAD /{bucket}`) (#1221),
//! **ListBuckets** (`GET /`) and **GetBucketLocation** (`GET /{bucket}?location`) (#1222), and
//! **DeleteBucket** (`DELETE /{bucket}`, #1224), on the S3 wire surface (ADR-0046 decisions 1, 2,
//! 4, 5 and 6). The bucket is the container the seam speaks of ([`ContainerGateway`]): this
//! module alone holds the S3 projection — the naming rules, the `CreateBucketConfiguration` body
//! and the S3 answers — and the composition root holds the record, which it creates once under
//! `require_absent` and never changes, and removes only behind the bucket's deletion fence.

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use wyrd_gateway_core::{
    ContainerCreateAnswer, ContainerDeleteAnswer, ContainerGateway, ListedContainer,
};
use wyrd_traits::BoxError;

use crate::bulk_delete::{char_data, malformed_xml};
use crate::error::{error_response, gateway_error_response, xml_escape};
use crate::listing::{iso8601, list_response};
use crate::multipart::{read_intact_body, xml10_text};
use crate::object::empty_response;
use crate::request_id::RequestId;
use crate::routing::{parse_part_number, DecodedQuery};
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

/// The most bytes a DeleteBucket request body may carry, as it arrives on the wire, `aws-chunked`
/// framing included: CreateBucket's bound. DeleteBucket takes no body, so a client sends none or
/// an empty one; the bound caps what the front door holds while it proves a body arrived whole
/// and as signed, before anything changes.
pub(crate) const MAX_DELETE_BUCKET_BODY_BYTES: usize = MAX_CREATE_BUCKET_BODY_BYTES;

/// The query keys a DeleteBucket may carry: the operation's name an SDK may add (`x-id`), which
/// selects nothing. A `DELETE /{bucket}` with any other key names another bucket operation
/// (`?policy`, `?cors`, `?tagging` delete a bucket's configuration, never the bucket), so the
/// route serves DeleteBucket only when every key is one of these, and refuses anything else as it
/// did before DeleteBucket was served.
pub(crate) const DELETE_BUCKET_QUERY_KEYS: &[&str] = &["x-id"];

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

/// The `501` message for a query key a route refuses as not supported: a CreateBucket key outside
/// [`CREATE_BUCKET_QUERY_KEYS`], and every [`QueryRoute::Unsupported`](crate::routing::QueryRoute)
/// the classifier answers, which since #1222 includes a key beside `location` that no list names.
/// The key is the client's, decoded, and may hold any character: it is named only when it is
/// printable ASCII, so the error document never carries a character XML 1.0 cannot
/// (`error_response` escapes markup, not control characters). A denylisted key is printable
/// ASCII, so its message is unchanged.
pub(crate) fn unsupported_query_message(key: &str) -> String {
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

/// **DeleteBucket**: `DELETE /{bucket}` (#1224, ADR-0046 decisions 4 and 5). The body is read
/// whole, bounded by [`MAX_DELETE_BUCKET_BODY_BYTES`], and held to its signature first, as
/// CreateBucket's is, so a torn, oversize or forged body is refused before the seam is asked
/// anything. Then the seam's delete, behind the bucket's deletion fence
/// ([`ContainerGateway::delete_container`]):
///
/// * removed, an empty bucket: `204`, no body;
/// * no record: `404 NoSuchBucket`. No naming rule applies, as for HeadBucket: a name the rules
///   refuse has no record, and answers as any missing bucket does;
/// * an object, or an upload open or completing, in it: `409 BucketNotEmpty`, the bucket kept;
/// * another delete holding its fence, or this delete's fence taken over before it finished:
///   `409 OperationAborted`, nothing removed by this request.
///
/// The route sends this only a `DELETE /{bucket}` whose query keys are all in
/// [`DELETE_BUCKET_QUERY_KEYS`].
pub(crate) async fn delete_bucket<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
    payload: sigv4::PayloadHash,
    body: Body,
) -> Response
where
    G: ContainerGateway,
{
    // `x-amz-expected-bucket-owner` is not read, as no verb of this gateway reads it (Alpha has
    // one owner, ADR-0046 decision 4).
    // deferred: #513 — answer x-amz-expected-bucket-owner on every verb
    // Nothing reaches the seam, which commits, until the body has arrived whole and as signed.
    // deferred: #1191 — a request-body deadline, as for CreateBucket's read
    if let Err(refused) =
        read_intact_body(request_id, payload, body, MAX_DELETE_BUCKET_BODY_BYTES).await
    {
        return refused;
    }
    match state.gateway.delete_container(bucket).await {
        Ok(ContainerDeleteAnswer::Deleted) => empty_response(StatusCode::NO_CONTENT),
        Ok(ContainerDeleteAnswer::NotFound) => error_response(
            request_id,
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "the specified bucket does not exist",
        ),
        Ok(ContainerDeleteAnswer::NotEmpty) => error_response(
            request_id,
            StatusCode::CONFLICT,
            "BucketNotEmpty",
            "the bucket you tried to delete is not empty",
        ),
        Ok(ContainerDeleteAnswer::Busy) => error_response(
            request_id,
            StatusCode::CONFLICT,
            "OperationAborted",
            "a conflicting delete of this bucket is in progress; try again",
        ),
        Ok(ContainerDeleteAnswer::Unsupported) => error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "this gateway does not delete buckets",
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

/// The S3 namespace every bucket document of this module is in.
const S3_XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

/// The `<Owner><ID>` of every ListBuckets answer. Alpha has one owner and no account id
/// (ADR-0046 decision 4), so the owner is one fixed name: the same on every call and every node,
/// and naming no credential.
const OWNER_ID: &str = "wyrd";

/// The most buckets one ListBuckets page may ask for (`max-buckets`), as S3 bounds it, and the
/// size of a page that resumes from a `continuation-token` without naming one, as S3 sizes it.
const MAX_BUCKETS_LIMIT: usize = 10_000;

/// The ListBuckets filters this gateway does not implement. A request naming one is refused `501`,
/// never answered with the unfiltered list.
const UNSUPPORTED_LIST_BUCKETS_KEYS: [&str; 2] = ["prefix", "bucket-region"];

/// The value of the ListBuckets query parameter `name`: `None` when it is not sent, `Err` when it
/// is sent more than once (two values ask for two pages; neither is chosen).
fn single_value<'q>(query: &'q DecodedQuery, name: &'q str) -> Result<Option<&'q str>, String> {
    let mut values = query.values(name);
    let first = values.next();
    if values.next().is_some() {
        return Err(format!(
            "the `{name}` query parameter appears more than once; it may appear at most once"
        ));
    }
    Ok(first)
}

/// `max-buckets` as S3 takes it: from 1 to [`MAX_BUCKETS_LIMIT`], in the canonical decimal
/// grammar a part number is read by ([`parse_part_number`]: no sign, no leading zero, no
/// whitespace), as the multipart listings read their page sizes.
fn parse_max_buckets(value: &str) -> Option<usize> {
    parse_part_number(value)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| (1..=MAX_BUCKETS_LIMIT).contains(n))
}

/// The longest bucket name, in bytes, a ListBuckets continuation token carries. The client sends
/// the token back in the next request's query string, so what bounds it is what a request line
/// can carry, not what the store holds. 1024 is the longest name S3 itself takes in a query
/// string (an object key, as `start-after` or `marker`;
/// [`MAX_KEY_BYTES`](crate::dispatch::MAX_KEY_BYTES)). Its token is at most
/// [`MAX_BUCKET_TOKEN_CHARS`] base64 characters, and at most three times that with every
/// character percent-encoded, so the whole replay request line stays within 8 KiB, the limit
/// common HTTP front ends apply by default, and far within the 65,534-byte URI limit of the
/// `http` crate that hyper and the AWS SDKs build on. CreateBucket creates no name past 63 bytes,
/// but the container seam does not refuse one, and a restore or a hand edit can leave one.
const MAX_BUCKET_TOKEN_NAME_BYTES: usize = 1024;

/// The longest continuation token this gateway issues: base64 of a
/// [`MAX_BUCKET_TOKEN_NAME_BYTES`] name.
const MAX_BUCKET_TOKEN_CHARS: usize = MAX_BUCKET_TOKEN_NAME_BYTES.div_ceil(3) * 4;

/// The opaque ListBuckets continuation token for a page that ended at bucket `last`: standard
/// base64 of its name, as ListObjectsV2's tokens are. `None` for a name no token can resume
/// after: the empty name, whose token would be empty, which a client reads as the end of the
/// listing, and a name longer than [`MAX_BUCKET_TOKEN_NAME_BYTES`], whose token a client could
/// not send back.
fn encode_bucket_token(last: &str) -> Option<String> {
    if last.is_empty() || last.len() > MAX_BUCKET_TOKEN_NAME_BYTES {
        return None;
    }
    Some(crate::checksum::base64_encode(last.as_bytes()))
}

/// The bucket name a ListBuckets continuation token resumes after. `None` for a token this
/// gateway cannot have issued — longer than [`MAX_BUCKET_TOKEN_CHARS`], not canonical base64, not
/// UTF-8, or naming the empty name or one past [`MAX_BUCKET_TOKEN_NAME_BYTES`] — which is refused,
/// never read as "start from the top". The length is checked before the token is decoded.
fn decode_bucket_token(token: &str) -> Option<String> {
    if token.len() > MAX_BUCKET_TOKEN_CHARS {
        return None;
    }
    let bytes = crate::checksum::base64_decode(token)?;
    String::from_utf8(bytes)
        .ok()
        .filter(|name| !name.is_empty() && name.len() <= MAX_BUCKET_TOKEN_NAME_BYTES)
}

/// One ListBuckets page over `all`, the complete set sorted by name (the seam's contract,
/// [`ContainerGateway::list_containers`]): the buckets strictly after `after` (every bucket when
/// `None`), at most `max` of them (all when `None`), and the token that resumes after the last
/// one when more remain. Resuming strictly after a NAME, not at an index, keeps a page whole
/// when a bucket is created or deleted between pages: none is listed twice, and none that
/// existed throughout is skipped.
///
/// `Err` names the page's last bucket when more remain but no token can resume after it
/// ([`encode_bucket_token`]). That page is refused, never sent without a token (a client would
/// read it as the last page and lose every bucket after it) or with one a client cannot send
/// back. A page that ends the listing needs no token, so it is served whatever its last name is.
fn bucket_page<'a>(
    all: &'a [ListedContainer],
    after: Option<&str>,
    max: Option<usize>,
) -> Result<(&'a [ListedContainer], Option<String>), &'a str> {
    let start = after.map_or(0, |after| {
        all.partition_point(|bucket| bucket.name.as_str() <= after)
    });
    let rest = &all[start..];
    match max {
        Some(max) if rest.len() > max => {
            let page = &rest[..max];
            let next = page
                .last()
                .map(|last| encode_bucket_token(&last.name).ok_or(last.name.as_str()))
                .transpose()?;
            Ok((page, next))
        }
        _ => Ok((rest, None)),
    }
}

/// A listed bucket's `<Name>` text: its name, escaped as XML 1.0 character data ([`xml10_text`]),
/// or `None` for a name no ListBuckets page can carry. That is a name holding a character XML 1.0
/// cannot carry (a C0 control other than tab, line feed and carriage return, or U+FFFE /
/// U+FFFF), which no escape makes legal, and the empty name: a page that ended on it would carry
/// an empty `ContinuationToken`, which a client reads as the last page, so every bucket after it
/// would be lost to the client. CreateBucket creates neither, but the container seam refuses
/// neither, and a restore or a hand edit can leave such a record.
fn bucket_name_text(name: &str) -> Option<String> {
    if name.is_empty() {
        return None;
    }
    xml10_text(name)
}

/// Why a ListBuckets page fails when a bucket it would name has a name no page can carry
/// ([`bucket_name_text`]): the name, Rust-escaped, for the operator's log. The wire answers it
/// `500 InternalError`, as it answers a record that does not decode: the store holds a bucket
/// this listing cannot show, and leaving it out would tell the client of a set that is not the
/// store's.
fn unlistable_bucket(name: &str) -> BoxError {
    format!(
        "ListBuckets: the bucket {name:?} has a name a ListBuckets page cannot carry (empty, or \
         holding a character XML 1.0 cannot carry), so the page that would name it is refused"
    )
    .into()
}

/// How much of a bucket name [`unresumable_page`] puts in the log: enough to find the record,
/// never the whole of a name that may run to megabytes.
const LOGGED_NAME_CHARS: usize = 64;

/// Why a truncated ListBuckets page fails when no token can resume after its last bucket `last`
/// ([`encode_bucket_token`]): its length and the start of its name, Rust-escaped, for the
/// operator's log. The wire answers it `500 InternalError`: the store holds a bucket this paging
/// cannot step past. A request that does not page (no `max-buckets`, no token) still lists it,
/// and so does any page it does not end.
fn unresumable_page(last: &str) -> BoxError {
    let shown = last
        .char_indices()
        .nth(LOGGED_NAME_CHARS)
        .map_or(last, |(end, _)| &last[..end]);
    format!(
        "ListBuckets: the page ends at a bucket whose {}-byte name (starting {shown:?}) no \
         continuation token can carry (empty, or longer than {MAX_BUCKET_TOKEN_NAME_BYTES} \
         bytes), so the page is refused rather than sent with a token no client can send back",
        last.len()
    )
    .into()
}

/// **ListBuckets**: `GET /` (#1222, ADR-0046 decision 4). `200` with a `ListAllMyBucketsResult`
/// naming exactly the buckets whose records exist, sorted by name, each with the `CreationDate`
/// its record holds, under one fixed [`OWNER_ID`].
///
/// Paging is served, never ignored: `max-buckets` (1 to [`MAX_BUCKETS_LIMIT`]) bounds the page
/// and a truncated page carries a `ContinuationToken` that resumes strictly after its last
/// bucket ([`bucket_page`]). A request that resumes from a token without a `max-buckets` is
/// paged at [`MAX_BUCKETS_LIMIT`], as S3 pages it; one with neither is answered whole, within
/// the seam's `SCAN_CAP` (S3 answers an unpaginated ListBuckets whole only up to 10,000 buckets,
/// and refuses it for an account allowed more). A `max-buckets` S3 would not take, a token this
/// gateway cannot have issued, or either parameter sent twice is `400 InvalidArgument`. The `prefix` and `bucket-region` filters are not implemented and are
/// refused `501`, naming the parameter ([`UNSUPPORTED_LIST_BUCKETS_KEYS`]).
///
/// A page that would name a bucket whose name no page can carry ([`bucket_name_text`]) is
/// `500 InternalError`, the bucket named in the log, never sent malformed or with the bucket left
/// out. So is a truncated page that ends at a bucket no token can resume after
/// ([`bucket_page`], [`MAX_BUCKET_TOKEN_NAME_BYTES`]): every page a client receives lets it
/// resume, without loss or repetition, or is refused. Every name on the page is rendered before
/// any of the document is.
pub(crate) async fn list_buckets<G>(
    state: &AppState<G>,
    request_id: RequestId,
    query: &DecodedQuery,
) -> Response
where
    G: ContainerGateway,
{
    let invalid = |message: &str| {
        error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            message,
        )
    };
    if let Some(key) = UNSUPPORTED_LIST_BUCKETS_KEYS
        .iter()
        .find(|key| query.values(key).next().is_some())
    {
        return error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            &format!("the ListBuckets `{key}` filter is not supported"),
        );
    }
    let max = match single_value(query, "max-buckets") {
        Ok(None) => None,
        Ok(Some(value)) => match parse_max_buckets(value) {
            Some(max) => Some(max),
            None => {
                return invalid(&format!(
                    "max-buckets must be a whole number from 1 to {MAX_BUCKETS_LIMIT}"
                ))
            }
        },
        Err(why) => return invalid(&why),
    };
    let after = match single_value(query, "continuation-token") {
        Ok(None) => None,
        Ok(Some(token)) => match decode_bucket_token(token) {
            Some(after) => Some(after),
            None => return invalid("the continuation-token is not valid"),
        },
        Err(why) => return invalid(&why),
    };
    // A token without a `max-buckets` asks for S3's default page, not for the rest of the list.
    let max = max.or(after.is_some().then_some(MAX_BUCKETS_LIMIT));
    let all = match state.gateway.list_containers().await {
        Ok(all) => all,
        Err(err) => return gateway_error_response(request_id, &err),
    };
    let (page, next) = match bucket_page(&all, after.as_deref(), max) {
        Ok(paged) => paged,
        Err(last) => return gateway_error_response(request_id, &unresumable_page(last)),
    };
    let mut names = Vec::with_capacity(page.len());
    for bucket in page {
        match bucket_name_text(&bucket.name) {
            Some(name) => names.push(name),
            None => return gateway_error_response(request_id, &unlistable_bucket(&bucket.name)),
        }
    }
    let region = xml_escape(&state.config.region);
    let mut out = String::with_capacity(256 + page.len() * 160);
    out.push_str(&format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListAllMyBucketsResult xmlns=\"{S3_XMLNS}\">\
         <Owner><ID>{OWNER_ID}</ID><DisplayName>{OWNER_ID}</DisplayName></Owner><Buckets>"
    ));
    for (bucket, name) in page.iter().zip(&names) {
        out.push_str(&format!("<Bucket><Name>{name}</Name>"));
        // A creation time past year 9999 has no RFC 3339 form; the element is left out rather
        // than rendered as a date a strict SDK parser refuses (the ADR-0047 degradation).
        if let Some(created) = iso8601(bucket.created_millis) {
            out.push_str(&format!("<CreationDate>{created}</CreationDate>"));
        }
        out.push_str(&format!("<BucketRegion>{region}</BucketRegion></Bucket>"));
    }
    out.push_str("</Buckets>");
    if let Some(next) = next {
        out.push_str(&format!(
            "<ContinuationToken>{}</ContinuationToken>",
            xml_escape(&next)
        ));
    }
    out.push_str("</ListAllMyBucketsResult>");
    list_response(out)
}

/// **GetBucketLocation**: `GET /{bucket}?location` (#1222, ADR-0046 decision 4). `200` with a
/// `LocationConstraint` naming the configured region on an existing bucket — rendered empty for
/// `us-east-1`, as S3 renders its default region — and `404 NoSuchBucket` on an absent one, the
/// listing's answer to an absent bucket.
pub(crate) async fn get_bucket_location<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
) -> Response
where
    G: ContainerGateway,
{
    match state.gateway.head_container(bucket).await {
        Ok(true) => {
            let region = if state.config.region == DEFAULT_LOCATION {
                String::new()
            } else {
                xml_escape(&state.config.region)
            };
            list_response(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <LocationConstraint xmlns=\"{S3_XMLNS}\">{region}</LocationConstraint>"
            ))
        }
        Ok(false) => error_response(
            request_id,
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "the specified bucket does not exist",
        ),
        Err(err) => gateway_error_response(request_id, &err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bucket(name: &str) -> ListedContainer {
        ListedContainer {
            name: name.to_string(),
            created_millis: 0,
        }
    }

    fn names(page: &[ListedContainer]) -> Vec<&str> {
        page.iter().map(|bucket| bucket.name.as_str()).collect()
    }

    #[test]
    fn max_buckets_is_strict() {
        assert_eq!(parse_max_buckets("1"), Some(1));
        assert_eq!(parse_max_buckets("10000"), Some(10_000));
        for bad in [
            "",
            "0",
            "00",
            "01",
            "+1",
            "-1",
            " 1",
            "1 ",
            "10001",
            "1.0",
            "x",
            "99999999999999999999",
        ] {
            assert_eq!(parse_max_buckets(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn a_token_resumes_strictly_after_its_bucket() {
        let all = [bucket("aaa"), bucket("abc"), bucket("abcd"), bucket("bbb")];
        let (page, next) = bucket_page(&all, None, Some(2)).expect("every name has a token");
        assert_eq!(names(page), ["aaa", "abc"]);
        let next = next.expect("a truncated page carries a token");
        let after = decode_bucket_token(&next).expect("the token decodes");
        let (page, next) = bucket_page(&all, Some(&after), Some(2)).expect("the last page");
        assert_eq!(names(page), ["abcd", "bbb"]);
        assert_eq!(next, None, "the last page carries no token");
        // A token naming a bucket deleted since resumes after where it stood.
        let (page, _) = bucket_page(&all, Some("abca"), None).expect("unpaged");
        assert_eq!(names(page), ["abcd", "bbb"]);
        let (page, next) = bucket_page(&all, None, None).expect("unpaged");
        assert_eq!((page.len(), next), (4, None));
    }

    /// A truncated page is refused when no token can resume after its last bucket, and only
    /// then: the same bucket is served on a page it does not end, and on a page that ends the
    /// listing, which needs no token. The longest name a token carries is served and resumed.
    #[test]
    fn a_page_ending_at_a_name_no_token_can_carry_is_refused() {
        let longest = "a".repeat(MAX_BUCKET_TOKEN_NAME_BYTES);
        let too_long = "b".repeat(MAX_BUCKET_TOKEN_NAME_BYTES + 1);
        let all = [bucket(&longest), bucket(&too_long), bucket("zzz")];

        let (page, next) = bucket_page(&all, None, Some(1)).expect("the longest name resumes");
        assert_eq!(names(page), [longest.as_str()]);
        let next = next.expect("a truncated page carries a token");
        assert_eq!(next.len(), MAX_BUCKET_TOKEN_CHARS);
        let after = decode_bucket_token(&next).expect("an issued token decodes");
        assert_eq!(after, longest);

        // The page that would end at the over-long name is refused, naming it.
        assert_eq!(
            bucket_page(&all, Some(&after), Some(1)),
            Err(too_long.as_str())
        );
        assert_eq!(bucket_page(&all, None, Some(2)), Err(too_long.as_str()));
        // On a page it does not end, or one that ends the listing, it is served.
        let (page, next) = bucket_page(&all, Some(&after), Some(2)).expect("the last page");
        assert_eq!(names(page), [too_long.as_str(), "zzz"]);
        assert_eq!(next, None);
        let (page, next) = bucket_page(&all, None, None).expect("unpaged");
        assert_eq!((page.len(), next), (3, None));
        let (page, next) = bucket_page(&all, None, Some(3)).expect("one whole page");
        assert_eq!((page.len(), next), (3, None));

        // The empty name has no token either: it would read as the last page.
        let all = [bucket(""), bucket("aaa")];
        assert_eq!(bucket_page(&all, None, Some(1)), Err(""));
    }

    /// The longest token, every character percent-encoded (the worst case: `+`, `/` and `=` are
    /// each sent as three bytes), still fits the replay's request target in an 8 KiB request
    /// line, beside every other ListBuckets parameter this gateway takes.
    #[test]
    fn the_longest_token_fits_a_replay_request_line() {
        let longest = encode_bucket_token(&"a".repeat(MAX_BUCKET_TOKEN_NAME_BYTES))
            .expect("a name of the longest length has a token");
        assert_eq!(longest.len(), MAX_BUCKET_TOKEN_CHARS);
        let worst_wire = "%2B".repeat(MAX_BUCKET_TOKEN_CHARS);
        let target = format!(
            "/?continuation-token={worst_wire}&max-buckets={MAX_BUCKETS_LIMIT}&x-id=ListBuckets"
        );
        let request_line = format!("GET {target} HTTP/1.1\r\n");
        assert!(request_line.len() <= 8 * 1024, "{}", request_line.len());
    }

    #[test]
    fn a_page_names_only_a_bucket_xml_can_carry_and_a_token_can_resume_after() {
        assert_eq!(bucket_name_text("aaa").as_deref(), Some("aaa"));
        // Escaped so it reads back as itself, carriage return included.
        assert_eq!(
            bucket_name_text("a&b<c>\r").as_deref(),
            Some("a&amp;b&lt;c&gt;&#xD;")
        );
        assert_eq!(
            bucket_name_text("tab\tand\nline").as_deref(),
            Some("tab\tand\nline")
        );
        for unlistable in ["", "a\u{1}b", "\u{0}", "a\u{FFFE}", "\u{FFFF}"] {
            assert_eq!(bucket_name_text(unlistable), None, "{unlistable:?}");
        }
        // Every name a page can carry, up to the longest a token carries, gives a token that is
        // not empty and resumes after it.
        let longest = "ü".repeat(MAX_BUCKET_TOKEN_NAME_BYTES / 2);
        for name in ["a", "a&b", "ü", "a\rb", longest.as_str()] {
            let token = encode_bucket_token(name).expect("a name a token carries");
            assert!(!token.is_empty(), "{name:?}");
            assert_eq!(decode_bucket_token(&token).as_deref(), Some(name));
        }
        // The empty name has no token, and neither has a name past the longest.
        assert_eq!(encode_bucket_token(""), None);
        let too_long = "a".repeat(MAX_BUCKET_TOKEN_NAME_BYTES + 1);
        assert_eq!(encode_bucket_token(&too_long), None);
    }

    #[test]
    fn a_token_this_gateway_cannot_have_issued_is_refused() {
        assert_eq!(decode_bucket_token(""), None);
        assert_eq!(decode_bucket_token("not base64!"), None);
        assert_eq!(
            decode_bucket_token(&encode_bucket_token("aaa").expect("a token")).as_deref(),
            Some("aaa")
        );
        // Well-formed base64 of a name past the longest a token carries: never issued. A name
        // one or two bytes past it has a token no longer than an issued one, which its decoded
        // length refuses; three bytes past, the token is longer, which its length refuses before
        // it is decoded.
        for (past, chars) in [
            (1, MAX_BUCKET_TOKEN_CHARS),
            (2, MAX_BUCKET_TOKEN_CHARS),
            (3, MAX_BUCKET_TOKEN_CHARS + 4),
        ] {
            let name = "a".repeat(MAX_BUCKET_TOKEN_NAME_BYTES + past);
            let token = crate::checksum::base64_encode(name.as_bytes());
            assert_eq!(token.len(), chars, "{past} past");
            assert_eq!(decode_bucket_token(&token), None, "{past} past");
        }
        // A token longer than any issued one is refused before it is decoded.
        assert_eq!(decode_bucket_token(&"A".repeat(1 << 20)), None);
    }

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
