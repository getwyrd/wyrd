use axum::http::Method;

use crate::multipart::MultipartOp;

/// The S3 subresource query keys this object-only floor does not implement. A request
/// carrying any of them is refused (501) rather than falling through to a plain object
/// PUT/GET/DELETE (or, on the bucket route, a listing), which would mishandle it —
/// destructively for `DELETE ?tagging`, and silently for `GET /bucket?acl` (would read a
/// listing document). Benign params a normal SDK adds to ordinary requests (e.g.
/// `x-id=PutObject`) are not listed, so they still pass; this is a denylist of unsupported
/// operations, not a ban on all query strings.
///
/// Keys are matched **percent-decoded**, on every route ([`DecodedQuery`]), so no spelling
/// slips past. The three [`MULTIPART_KEYS`] and [`LOCATION_KEY`] are routed, not listed.
const UNSUPPORTED_SUBRESOURCES: &[&str] = &[
    "tagging",
    "acl",
    "versions",
    "versionId",
    "cors",
    "lifecycle",
    "policy",
    "website",
    "delete",
    "restore",
    "select",
    "retention",
    "legal-hold",
    "torrent",
    "accelerate",
    "logging",
    "notification",
    "replication",
    "encryption",
    "requestPayment",
    "analytics",
    "inventory",
    "metrics",
    "object-lock",
    "publicAccessBlock",
    "attributes",
    // Bucket-level subresource GETs whose query key differs from the object-level spelling
    // above: without these a `GET /bucket?versioning` (and the rest) slips past the bucket
    // route's fence and is answered with a `<ListBucketResult>` instead of a clean `501`,
    // dying in the client's XML decoder (`expected VersioningConfiguration`) — the "bucket
    // subresource op silently answered with a listing" the routing decision forbids (issue
    // #507 adversary). `versions` (object versions) is spelled differently from `versioning`
    // (bucket versioning config), so both must be listed.
    "versioning",
    "intelligent-tiering",
    "ownershipControls",
    "policyStatus",
    "metadataTable",
];

/// The three query keys that select an S3 multipart operation ([`MultipartOp`]). Routed by
/// [`classify_query`], never by the denylist; bulk delete refuses them by name
/// ([`foreign_subresource_on_delete`]).
const MULTIPART_KEYS: [&str; 3] = ["uploads", "uploadId", "partNumber"];

/// The query key that selects **GetBucketLocation** (`GET /{bucket}?location`, #1222). Routed by
/// [`classify_query`] after the denylist and the multipart keys, so it never outranks another
/// operation's key; bulk delete refuses it by name ([`foreign_subresource_on_delete`]).
const LOCATION_KEY: &str = "location";

/// The query keys a GetBucketLocation may carry: [`LOCATION_KEY`] and the operation's name an SDK
/// may add (`x-id`), which selects nothing. GetBucketLocation takes no parameter of its own, and
/// any other key beside `location` may select an operation no list names (S3 adds bucket
/// configurations over time: `?abac`, `?metadataConfiguration`), so [`classify_query`] serves
/// `location` only when every key is one of these (#1222), as CreateBucket takes only
/// `CREATE_BUCKET_QUERY_KEYS` (`bucket.rs`, #1221).
const LOCATION_QUERY_KEYS: &[&str] = &[LOCATION_KEY, "x-id"];

/// The query key that selects the object tagging operations. It stays on the denylist
/// ([`UNSUPPORTED_SUBRESOURCES`]): [`classify_query`] serves one form of it alone, a read-only
/// **GetObjectTagging** (`GET /{bucket}/{key}?tagging`, #1284), and every other method, path and
/// key beside it keeps the denylist's `501`.
const TAGGING_KEY: &str = "tagging";

/// The query keys a GetObjectTagging may carry: [`TAGGING_KEY`] and the operation's name an SDK
/// may add (`x-id`). Any other key beside `tagging` keeps its `501`: `versionId` would ask for
/// another version's tags, and a key no list names may select another operation.
const TAGGING_QUERY_KEYS: &[&str] = &[TAGGING_KEY, "x-id"];

/// The query key that selects **ListObjectsV2** on `GET /{bucket}` (`?list-type=2`), an operation
/// this gateway serves on the same route as GetBucketLocation. The listing reads it itself;
/// [`classify_query`] reads it only to answer it beside [`LOCATION_KEY`] as two operations' keys
/// at once, `400`, where any other key outside [`LOCATION_QUERY_KEYS`] is `501` (#1222).
const LIST_TYPE_KEY: &str = "list-type";

/// A request's query string with every parameter's key and value percent-decoded **exactly
/// once**: `dispatch` builds it after SigV4, and every route chooses by it (issue #667). The
/// multipart listings read their parameters from it too ([`DecodedQuery::values`]); ListObjects'
/// own parameters are still matched raw ([`query_param`]).
///
/// Once, because that is what SigV4 does: [`sigv4::canonical_query`](crate::sigv4::canonical_query) decodes each key and value
/// once and re-encodes it, so the parameter the client signed is the once-decoded one. Routing
/// on the RAW key let `PUT /b/k?part%4Eumber=1`, which signs as `partNumber`, miss the object
/// route's denylist and overwrite the object as a plain PUT (issue #491). Decoding twice would
/// be wrong the other way: `?part%254Eumber` signs as the literal key `part%4Eumber`, which is
/// not `partNumber`. A key with no `=` has the empty value, as in the canonical query.
pub(crate) struct DecodedQuery {
    params: Vec<(String, String)>,
}

impl DecodedQuery {
    pub(crate) fn decode(raw: &str) -> Self {
        let params = raw
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (key, value) = p.split_once('=').unwrap_or((p, ""));
                (percent_decode_utf8(key), percent_decode_utf8(value))
            })
            .collect();
        Self { params }
    }

    /// Every key, in query order.
    fn keys(&self) -> impl Iterator<Item = &str> {
        self.params.iter().map(|(key, _)| key.as_str())
    }

    /// The value of every occurrence of key `name`, in query order: none when it is not sent,
    /// and the empty value for a key sent with no `=`. The multipart listings read their
    /// parameters here, as SigV4 signed them (`multipart_listing`).
    pub(crate) fn values<'q>(&'q self, name: &'q str) -> impl Iterator<Item = &'q str> + 'q {
        self.params
            .iter()
            .filter(move |(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// The first key not in `allowed`, if any, in query order: what a write route that takes no
    /// parameter of its own refuses, so a key no list names never reaches the write
    /// (`bucket::create_bucket`, #1221).
    pub(crate) fn key_outside(&self, allowed: &[&str]) -> Option<&str> {
        self.keys().find(|key| !allowed.contains(key))
    }

    /// The first [`UNSUPPORTED_SUBRESOURCES`] key present, if any.
    fn unsupported_subresource(&self) -> Option<&str> {
        self.keys()
            .find(|key| UNSUPPORTED_SUBRESOURCES.contains(key))
    }
}

/// Which kind of path a request names, as far as [`classify_query`] needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryTarget {
    /// `/{bucket}` or `/{bucket}/` ([`bucket_scoped_path`]).
    Bucket,
    /// `/{bucket}/{key}` ([`split_bucket_key`]).
    Object,
    /// `/`, the service: ListBuckets' path (#1222).
    Service,
}

/// Where a request's query sends it, when not to the target's plain verb: the classification
/// [`classify_query`] makes for the bucket and object routes (issue #667).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum QueryRoute {
    /// A denylisted subresource ([`UNSUPPORTED_SUBRESOURCES`]), decoded: `501`, naming it.
    /// Checked first, so it wins over any multipart key beside it. Also a key beside
    /// `location` that GetBucketLocation does not take ([`LOCATION_QUERY_KEYS`]): that key is the
    /// client's and may hold any character, so it is named only through
    /// `bucket::unsupported_query_message`.
    Unsupported(String),
    /// A multipart key in a shape no S3 operation takes: a key missing or extra, a key
    /// repeated, a `partNumber` that is not canonical digits, or a method and path no
    /// multipart operation uses. `400 InvalidArgument`, carrying why.
    IllFormed(String),
    /// `GET` / `HEAD /{bucket}/{key}?partNumber=N`: GetObject / HeadObject of one part of an
    /// object. A valid S3 form that is not a multipart operation and is not implemented here:
    /// `501`, never `400`.
    PartRead,
    /// A well-formed multipart operation.
    Multipart(MultipartOp),
    /// `GET /{bucket}?location` with no key outside [`LOCATION_QUERY_KEYS`]: GetBucketLocation
    /// (#1222).
    Location,
    /// `GET /{bucket}/{key}?tagging` with no key outside [`TAGGING_QUERY_KEYS`]: GetObjectTagging
    /// (#1284), the one tagging operation served.
    ObjectTagging,
}

/// `partNumber` parsed as S3 numbers parts: canonical decimal digits that fit a `u32`. Strict
/// per the grammar rule (AGENTS.md, *Grammar strictness*): at least one ASCII digit, no sign
/// (`u32::from_str` alone accepts `+1`), no leading zero (`01`; a lone `0` is canonical), no
/// whitespace, no fraction. The RANGE (S3's `1..=10000`) is not checked here: the seam's
/// `upload_part` contract checks it first (`MultipartGateway`), so `0` parses here and is
/// refused there.
pub(crate) fn parse_part_number(value: &str) -> Option<u32> {
    let digits = !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    let leading_zero = value.len() > 1 && value.starts_with('0');
    if !digits || leading_zero {
        return None;
    }
    value.parse().ok()
}

/// Classify `query` for `method` on `target`: the one place a denylisted or multipart key picks
/// a route, so every spelling of such a key reaches the same arm (issue #667). `None` is the
/// target's plain verb: the object PUT/GET/HEAD/DELETE table, or the bucket listing.
///
/// In order:
/// 1. A denylisted subresource, in any spelling, wins: [`QueryRoute::Unsupported`]. One form is
///    served in its place: `tagging` on `GET /{bucket}/{key}` with no key beside it but `x-id`
///    is GetObjectTagging ([`QueryRoute::ObjectTagging`], #1284).
/// 2. No multipart key: `None`.
/// 3. A multipart key that appears twice is refused, never first-wins: two `uploadId`s name
///    two uploads, and two `partNumber`s two parts.
/// 4. `partNumber` must parse ([`parse_part_number`]).
/// 5. `location` beside a multipart key is two operations' keys at once:
///    [`QueryRoute::IllFormed`], never either operation.
/// 6. The keys present must be exactly the set one operation takes, on that operation's
///    method and path. Anything else is [`QueryRoute::IllFormed`], so no multipart key can
///    reach a plain verb or a listing.
/// 7. With no multipart key, `location` on `GET /{bucket}` is GetBucketLocation
///    ([`QueryRoute::Location`]) only when every key is one it takes ([`LOCATION_QUERY_KEYS`]).
///    `list-type`, ListObjectsV2's key, beside it is two operations' keys at once,
///    [`QueryRoute::IllFormed`]; any other key beside it is [`QueryRoute::Unsupported`], naming
///    that key, as it was while `location` was denylisted. On any other method or path
///    `location` is [`QueryRoute::Unsupported`] too.
pub(crate) fn classify_query(
    method: &Method,
    target: QueryTarget,
    query: &DecodedQuery,
) -> Option<QueryRoute> {
    if let Some(sub) = query.unsupported_subresource() {
        // The first denylisted key is `tagging` and no key stands outside the operation's own,
        // so no other denylisted key and no multipart key is beside it.
        let get_object_tagging = sub == TAGGING_KEY
            && target == QueryTarget::Object
            && method == Method::GET
            && query.key_outside(TAGGING_QUERY_KEYS).is_none();
        return Some(if get_object_tagging {
            QueryRoute::ObjectTagging
        } else {
            QueryRoute::Unsupported(sub.to_string())
        });
    }
    // Each multipart key's value, in `MULTIPART_KEYS` order, filled in one pass.
    let mut found = [None; MULTIPART_KEYS.len()];
    for (key, value) in &query.params {
        let Some(slot) = MULTIPART_KEYS.iter().position(|multipart| multipart == key) else {
            continue;
        };
        if found[slot].replace(value.as_str()).is_some() {
            return Some(QueryRoute::IllFormed(format!(
                "the `{key}` query parameter appears more than once; it may appear at most once"
            )));
        }
    }
    let location = query.keys().any(|key| key == LOCATION_KEY);
    if found.iter().all(Option::is_none) {
        return match (location, target, method) {
            (false, _, _) => None,
            (true, QueryTarget::Bucket, &Method::GET) => {
                if query.keys().any(|key| key == LIST_TYPE_KEY) {
                    Some(QueryRoute::IllFormed(format!(
                        "the `{LOCATION_KEY}` query parameter selects GetBucketLocation and \
                         cannot be combined with `{LIST_TYPE_KEY}`, which selects ListObjectsV2"
                    )))
                } else if let Some(key) = query.key_outside(LOCATION_QUERY_KEYS) {
                    Some(QueryRoute::Unsupported(key.to_string()))
                } else {
                    Some(QueryRoute::Location)
                }
            }
            (true, _, _) => Some(QueryRoute::Unsupported(LOCATION_KEY.to_string())),
        };
    }
    if location {
        return Some(QueryRoute::IllFormed(format!(
            "the `{LOCATION_KEY}` query parameter selects GetBucketLocation and cannot be combined \
             with a multipart query parameter"
        )));
    }
    let [uploads, upload_id, part_number] = found;
    let part_number =
        match part_number.map(parse_part_number) {
            None => None,
            Some(Some(number)) => Some(number),
            Some(None) => return Some(QueryRoute::IllFormed(
                "`partNumber` must be a part number in decimal digits, with no sign, no leading \
                 zero and no whitespace"
                    .to_string(),
            )),
        };
    let route = match (target, method, uploads.is_some(), upload_id, part_number) {
        (QueryTarget::Object, &Method::POST, true, None, None) => {
            QueryRoute::Multipart(MultipartOp::Create)
        }
        (QueryTarget::Object, &Method::PUT, false, Some(upload_id), Some(part_number)) => {
            QueryRoute::Multipart(MultipartOp::UploadPart {
                upload_id: upload_id.to_string(),
                part_number,
            })
        }
        (QueryTarget::Object, &Method::POST, false, Some(upload_id), None) => {
            QueryRoute::Multipart(MultipartOp::Complete {
                upload_id: upload_id.to_string(),
            })
        }
        (QueryTarget::Object, &Method::DELETE, false, Some(upload_id), None) => {
            QueryRoute::Multipart(MultipartOp::Abort {
                upload_id: upload_id.to_string(),
            })
        }
        (QueryTarget::Object, &Method::GET, false, Some(upload_id), None) => {
            QueryRoute::Multipart(MultipartOp::ListParts {
                upload_id: upload_id.to_string(),
            })
        }
        (QueryTarget::Object, &Method::GET | &Method::HEAD, false, None, Some(_)) => {
            QueryRoute::PartRead
        }
        (QueryTarget::Bucket, &Method::GET, true, None, None) => {
            QueryRoute::Multipart(MultipartOp::ListUploads)
        }
        _ => {
            let keys = MULTIPART_KEYS
                .iter()
                .zip(found)
                .filter(|(_, value)| value.is_some())
                .map(|(key, _)| format!("`{key}`"))
                .collect::<Vec<_>>()
                .join(", ");
            let path = match target {
                QueryTarget::Bucket => "a bucket",
                QueryTarget::Object => "an object",
                QueryTarget::Service => "the service",
            };
            QueryRoute::IllFormed(format!(
                "the multipart query parameters {keys} are not a valid {method} request on {path}"
            ))
        }
    };
    Some(route)
}

/// True if `query` names the **`delete`** subresource (`?delete`, `?delete=`, `?delete&x=1`,
/// `?d%65lete`) — the marker of a bulk **DeleteObjects** POST (issue #509). A **bare-key** match
/// on the DECODED key, so every spelling that signs as `delete` reaches the bulk route (issue
/// #667): [`query_param`], which requires `k=v`, would miss a valueless `?delete`. Used on the
/// bucket route to intercept `POST /bucket?delete` BEFORE the subresource denylist (which lists
/// `"delete"`) would refuse it — while `"delete"` stays on the OBJECT-path denylist so
/// `DELETE /b/k?delete` remains `501`.
pub(crate) fn is_delete_subresource(query: &DecodedQuery) -> bool {
    query.keys().any(|key| key == "delete")
}

/// The subresource a bulk-delete query carries BESIDES its own `delete` marker, if any: a
/// denylisted key or a multipart one, read off the [`DecodedQuery`] so no spelling slips past.
///
/// The bulk-delete route is intercepted BEFORE the denylist, so that `?delete` — which is itself on
/// the denylist — is not refused by it. That early return also skipped the denylist for every
/// OTHER key in the same query, making the one destructive route a hole in the fence every other
/// bucket verb passes through: `POST /bucket?delete&versionId=v` ran an ordinary UNVERSIONED bulk
/// delete while the client had explicitly asked for version semantics, destroying the current
/// object. That is the exact data-loss shape a `<VersionId>` in the BODY is refused for, reached by
/// the query spelling instead (PR #612 review).
///
/// Only the `delete` marker is exempt; every other denylisted key still refuses, and so does each
/// of the [`MULTIPART_KEYS`] and [`LOCATION_KEY`]. Those left the denylist for [`classify_query`],
/// which this route never reaches, so they are refused here by name: `POST /bucket?delete&uploadId=U`
/// must not run a bulk delete the client did not ask for (issue #667), nor
/// `POST /bucket?delete&location` (#1222). Benign query params are untouched, so
/// this narrows nothing a client legitimately sends.
pub(crate) fn foreign_subresource_on_delete(query: &DecodedQuery) -> Option<&str> {
    query.keys().find(|key| {
        *key != "delete"
            && (UNSUPPORTED_SUBRESOURCES.contains(key)
                || MULTIPART_KEYS.contains(key)
                || *key == LOCATION_KEY)
    })
}

/// Split a request path `/{bucket}/{key}` into `(bucket, key)`. `key` may itself contain
/// `/` (a nested key on the flat namespace). Returns `None` for a bucket-only or empty
/// path — bucket-level operations are out of scope.
pub(crate) fn split_bucket_key(path: &str) -> Option<(&str, &str)> {
    let (bucket, key) = path.trim_start_matches('/').split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((bucket, key))
}

/// The bucket name for a **bucket-scoped** path (`/{bucket}` or `/{bucket}/`), or `None`
/// for an object path (`/{bucket}/{key}`, non-empty key) or the empty path (`/`). The
/// counterpart to [`split_bucket_key`]: that one names objects, this one names buckets, and
/// the two partition every path so the dispatcher routes a listing without touching the
/// object-path guard (issue #507). The returned name is still percent-encoded — the caller
/// decodes it, exactly as the object path is decoded.
pub(crate) fn bucket_scoped_path(path: &str) -> Option<&str> {
    // Strip EXACTLY the one leading `/` an HTTP request-target always carries, not every
    // leading slash: `trim_start_matches('/')` would fold `//bucket` down to `bucket` and
    // answer it as a listing, hiding the empty-bucket-segment forms this match rejects
    // (issue #507 sign-off adversary). With a single strip, `//bucket` keeps its empty first
    // segment and falls through to the object-path guard's error instead of a bogus 200.
    let trimmed = path.strip_prefix('/')?;
    match trimmed.split_once('/') {
        // `/{bucket}/{key}` with a non-empty key → an OBJECT path; not bucket-scoped. A
        // double-slash path `//{key}` lands here too — empty bucket segment, non-empty
        // remainder — so it is refused a listing and falls to the object-path guard's error.
        Some((_, key)) if !key.is_empty() => None,
        // `/{bucket}/` → bucket-scoped (a trailing slash, empty key).
        Some((bucket, _)) if !bucket.is_empty() => Some(bucket),
        // `//` — an empty bucket segment (and empty key) → neither. Reachable now that only
        // the single leading `/` is stripped (was dead under `trim_start_matches`).
        Some(_) => None,
        // `/{bucket}` (no slash at all) → bucket-scoped; `/` (empty) → neither.
        None => (!trimmed.is_empty()).then_some(trimmed),
    }
}

/// The percent-decoded value of query parameter `name` (first occurrence), or `None` if
/// absent or valueless. S3 percent-encodes `prefix`/`delimiter`/`continuation-token` values,
/// so they are decoded with the same [`percent_decode_utf8`] the object path uses (`+` is a
/// literal, not a space — an S3 key/token is a path value, not form data).
pub(crate) fn query_param(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter_map(|p| p.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| percent_decode_utf8(v))
}

/// Percent-decode a path segment to its raw bytes and interpret them as UTF-8
/// (lossily — an object key is UTF-8 text). `%XX` escapes decode; a malformed escape
/// passes through literally. This recovers the client's true key from the encoded
/// request target (e.g. `my%20file.txt` → `my file.txt`), so the stored identity is the
/// key the client used, not its wire encoding (issue #364 carry-forward, real-SDK
/// break 1). `+` is **not** treated as a space — S3 keys are path segments, not form data.
pub(crate) fn percent_decode_utf8(s: &str) -> String {
    String::from_utf8_lossy(&percent_decode(s)).into_owned()
}

/// [`percent_decode_utf8`] for a value that must be well formed: `None` when a `%` is not
/// followed by two hex digits, or the decoded bytes are not UTF-8 (`x-amz-copy-source`, #766).
pub(crate) fn percent_decode_strict(s: &str) -> Option<String> {
    let escapes_are_whole = s.split('%').skip(1).all(|after| {
        let digits = after.as_bytes();
        digits.len() >= 2 && digits[..2].iter().all(u8::is_ascii_hexdigit)
    });
    if !escapes_are_whole {
        return None;
    }
    String::from_utf8(percent_decode(s)).ok()
}

/// The one decoder behind both: each `%XX` to its byte, everything else as it is.
fn percent_decode(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}
