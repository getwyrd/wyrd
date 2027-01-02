use std::time::SystemTime;

use axum::extract::Request;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use wyrd_gateway_core::{ContainerGateway, ContentHash, MultipartGateway, ObjectGateway};
use wyrd_traits::BoxError;

use crate::bucket::{
    create_bucket, delete_bucket, get_bucket_location, head_bucket, list_buckets,
    unsupported_query_message, DELETE_BUCKET_QUERY_KEYS,
};
use crate::bulk_delete::delete_objects;
use crate::copy::{copy_object, unsigned_copy_header, COPY_SOURCE};
use crate::error::{error_response, gateway_error_response};
use crate::listing::list_objects;
use crate::multipart::{multipart_response, MultipartTarget};
use crate::multipart_body::{RequestBody, RequestBodyError};
use crate::object::{
    declared_content_type, empty_response, get_object_tagging, put_object_response, serve_get,
    serve_head,
};
use crate::request_id::RequestId;
use crate::routing::{
    bucket_scoped_path, classify_query, foreign_subresource_on_delete, is_delete_subresource,
    percent_decode_utf8, split_bucket_key, DecodedQuery, QueryRoute, QueryTarget,
};
use crate::sigv4;
use crate::streaming;
use crate::write_condition::{condition_not_served, delete_condition, write_condition};
use crate::AppState;

/// The longest object key S3 allows, in bytes of the key's UTF-8 encoding (AWS S3 User Guide,
/// "Naming Amazon S3 objects"; issue #620). Measured on the DECODED key alone: never on its
/// percent-encoded wire form, never in characters, never on the flat `bucket/key` name.
///
/// Enforced ONLY where an object is CREATED (object PUT, and `CreateMultipartUpload`, which opens
/// the upload that will publish one), as `400 KeyTooLongError`. No read or
/// delete path checks it — not single-object GET, HEAD or DELETE, and not an entry of a bulk
/// **DeleteObjects** body — so an over-limit object that exists anyway (stored before this limit,
/// or written outside the S3 surface by `wyrd put --key` or `Gateway::put_object`) stays exactly
/// as readable and removable as it was, bounded only by the request limits that already apply
/// ([`MAX_DELETE_BODY_BYTES`](crate::bulk_delete::MAX_DELETE_BODY_BYTES); hyper's `414` for a request target over 65,534 bytes). A key past
/// that `414` ceiling has bulk delete as its ONLY S3 exit, which is why bulk delete must never
/// refuse a key for its length (#620 iteration-4 sign-off).
pub(crate) const MAX_KEY_BYTES: usize = 1024;

/// How the name of every header that asks for server-side encryption begins: the algorithm
/// header, which is this name alone, and the KMS, bucket-key and customer-key ones beside it.
/// A copy's `x-amz-copy-source-server-side-encryption-customer-*`, about the source, are not
/// among them: the copy refuses those itself ([`copy_source`](crate::copy::copy_source)).
const SERVER_SIDE_ENCRYPTION: &str = "x-amz-server-side-encryption";

/// The refusal of a write that asks for server-side encryption, if this one does: `501
/// NotImplemented`, naming the header (#1295). The gateway provides none (epic #513), and a
/// success would tell the client that data stored in the clear is encrypted.
///
/// Presence alone decides, as it does for a write condition (`write_condition`). The message
/// never repeats the value: `x-amz-server-side-encryption-customer-key` carries the client's
/// secret key.
///
/// Asked where each write is taken: the PUT arm of [`dispatch`] (PutObject and CopyObject) and
/// [`multipart_response`] (CreateMultipartUpload, UploadPart, UploadPartCopy and
/// CompleteMultipartUpload).
pub(crate) fn encryption_refusal(request_id: RequestId, headers: &HeaderMap) -> Option<Response> {
    let name = headers
        .keys()
        .map(|name| name.as_str())
        .find(|name| name.starts_with(SERVER_SIDE_ENCRYPTION))?;
    Some(error_response(
        request_id,
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        &format!(
            "the `{name}` header asks for server-side encryption, which this gateway does not \
             provide; nothing was changed"
        ),
    ))
}

pub(crate) async fn dispatch<G>(state: AppState<G>, req: Request, request_id: RequestId) -> Response
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    let (parts, body) = req.into_parts();
    // Every route is handed the request body as this, and nothing else to read it from, so none
    // waits on a client that has stopped sending past the one bound (#1191). Nothing is read here.
    let body = RequestBody::of(body);
    let method = parts.method.clone();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().unwrap_or("").to_string();

    // Fail-closed auth FIRST — before the body is touched (§14:86, carry-forward item 6):
    // an unsigned/bad-sig request is refused without materialising its body.
    let payload = match sigv4::verify(
        method.as_str(),
        &path,
        &query,
        &parts.headers,
        &state.config.credentials,
        &state.config.region,
        &state.config.service,
        // wall-clock exempt: SigV4's clock-skew window is defined against real
        // wall time (#619).
        #[allow(clippy::disallowed_methods)]
        SystemTime::now(),
    ) {
        Ok(payload) => payload,
        Err(err) => {
            // A rejected signature is worth a line of its own: in a field experiment a
            // misconfigured client (wrong region, skewed clock, stale key) presents as a wall
            // of 403s, and "which check failed" is the whole diagnosis. `warn`, not `error` —
            // the gateway is behaving correctly; the caller is not.
            tracing::warn!(
                target: "wyrd.gateway.s3.auth",
                // On the event, not inherited from the `info_span!` — a `warn`-only or
                // `error`-only filter drops the span and would strip the join key off the
                // very line the operator is grepping for (the same reason as the 500 path).
                request_id = %request_id,
                s3_code = err.s3_code(),
                reason = %err,
                "refused an unauthenticated request",
            );
            return error_response(
                request_id,
                StatusCode::FORBIDDEN,
                err.s3_code(),
                &err.to_string(),
            );
        }
    };

    // The query, percent-decoded ONCE, as SigV4 just canonicalised it. Route CHOICE reads it: bulk
    // delete, the bucket listing and the object verbs all classify these keys, so every spelling
    // of the bulk-delete marker, a denylisted key or a multipart key routes as its plain spelling
    // does (issue #667). ListMultipartUploads reads its parameters from it too (#1193), so
    // `?uploads&d%65limiter=/` is refused like `?uploads&delimiter=/`. ListObjects' own parameters
    // do not: `list_objects` still matches them raw ([`query_param`]), so `?list%2Dtype=3` is
    // ignored where `?list-type=3` is refused.
    let decoded = DecodedQuery::decode(&query);

    // ListBuckets (#1222): `GET /`, the service path, which names no bucket and so is neither
    // bucket-scoped nor an object path. Its query is classified like every other route's, so a
    // denylisted or multipart key on `/` is refused as it is anywhere else, and `?location` on it
    // is refused too. Other methods on `/` keep the object-path guard's `400` below.
    if path == "/" && method == Method::GET {
        return match classify_query(&method, QueryTarget::Service, &decoded) {
            None => list_buckets(&state, request_id, &decoded).await,
            Some(route) => service_route_refusal(request_id, route),
        };
    }

    // Bucket-scoped dispatch, split off BEFORE the object-path guard (issue #507, ADR-0046
    // routing decision). A path naming a bucket but no object (`/{bucket}` or `/{bucket}/`)
    // is a bucket-level request, not the malformed object path the guard below rejects —
    // `split_bucket_key` returns `None` for both, so without this split every bucket GET
    // would answer 400. `split_bucket_key` stays UNTOUCHED (it is load-bearing for object
    // verbs); the split routes bucket-scoped GET to the listing handler, PUT to CreateBucket
    // and HEAD to HeadBucket (#1221), DELETE to DeleteBucket (#1224), and leaves every other
    // bucket-scoped method on a 400.
    if let Some(bucket) = bucket_scoped_path(&path) {
        let bucket_name = percent_decode_utf8(bucket);
        // Bulk DeleteObjects (issue #509): `POST /bucket?delete` carries an XML `<Delete>` body
        // of keys and answers a `<DeleteResult>`. It is intercepted HERE, BEFORE the query
        // classifier below — whose denylist lists `"delete"` and would otherwise `501` it — so
        // the bulk handler runs. `"delete"` stays on the denylist, so `DELETE /b/k?delete` is
        // still `501`. `?delete` is detected with a bare-key match on the decoded query
        // ([`is_delete_subresource`]); `query_param` would miss a valueless `?delete`.
        if method == Method::POST && is_delete_subresource(&decoded) {
            // This interception runs BEFORE the classifier below, so the denylisted and the
            // multipart keys have to be refused for every OTHER key here — otherwise the
            // bulk-delete marker is a skeleton key that walks any of them past the fence and into
            // a destructive handler (`?delete&versionId=v` deleting the CURRENT object). Refuse
            // exactly as the denylist would have.
            if let Some(sub) = foreign_subresource_on_delete(&decoded) {
                return error_response(
                    request_id,
                    StatusCode::NOT_IMPLEMENTED,
                    "NotImplemented",
                    &format!("the `{sub}` S3 subresource/operation is not supported"),
                );
            }
            // Each key is deleted as `{bucket}/{key}`, so a decoded bucket containing `/` is
            // refused as the object verbs refuse it (#1223), before the body is read:
            // `POST /b%2Fa?delete` names no bucket, and never deletes `b/a/{key}` in bucket `b`.
            if bucket_name.contains('/') {
                return invalid_bucket_name(request_id);
            }
            return delete_objects(&state, request_id, &bucket_name, payload, body).await;
        }
        // The bucket path MUST still classify its query first: only a listing form
        // (`?list-type=2`, the v1 bare / `marker` / `prefix` / `delimiter` / `max-keys` forms,
        // and benign params) routes to listing. `GET /bucket?acl` / `?policy` / `?versions`
        // etc. stay `501 NotImplemented` so a bucket subresource op is never silently answered
        // with a listing document (which would let `aws s3api get-bucket-acl` read a listing).
        // `?uploads` is ListMultipartUploads, and `?uploadId` / `?partNumber` are refused `400`:
        // no multipart key reaches the listing. `GET /bucket?location` alone is
        // GetBucketLocation (#1222); beside a denylisted key it is that key's `501`, beside a
        // multipart key or ListObjectsV2's `list-type` `400`, and on any other method `501`.
        // The keys are DECODED before matching so a percent-encoded subresource (`?%61cl`,
        // `?upload%73`) cannot dodge the fence (issue #507 adversary).
        if let Some(route) = classify_query(&method, QueryTarget::Bucket, &decoded) {
            let target = MultipartTarget::Bucket {
                bucket: &bucket_name,
            };
            let request = RoutedRequest {
                headers: &parts.headers,
                query: &decoded,
                payload,
                body,
            };
            return query_route_response(&state, request_id, target, request, route).await;
        }
        return match method {
            Method::GET => list_objects(&state, request_id, &bucket_name, &query).await,
            // CreateBucket and HeadBucket (#1221, ADR-0046 decision 4). The classifier above
            // refuses only the denylisted and multipart keys, so `PUT /b?acl` is already `501`;
            // a PUT is a write, so CreateBucket refuses every other key it does not allow too
            // (`bucket::create_bucket`) — `PUT /b?metadataJournalTable` never creates a bucket.
            Method::PUT => {
                create_bucket(
                    &state,
                    request_id,
                    &bucket_name,
                    &decoded,
                    &parts.headers,
                    payload,
                    body,
                )
                .await
            }
            Method::HEAD => head_bucket(&state, request_id, &bucket_name).await,
            // DeleteBucket (#1224, ADR-0046 decisions 4 and 5) takes no query key but the `x-id`
            // an SDK may add. The classifier above already refused the denylisted keys
            // (`?policy`, `?cors`, `?tagging`, …) `501`; a DELETE carrying any other key names
            // some bucket operation that is not DeleteBucket and keeps the refusal below, so no
            // key this gateway does not know ever deletes a bucket.
            Method::DELETE if decoded.key_outside(DELETE_BUCKET_QUERY_KEYS).is_none() => {
                delete_bucket(&state, request_id, &bucket_name, payload, body).await
            }
            // Other bucket-scoped methods, and a DELETE that is not DeleteBucket, are refused.
            _ => error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "expected a bucket-scoped object path /{bucket}/{key}",
            ),
        };
    }

    let Some((bucket, key)) = split_bucket_key(&path) else {
        return error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "expected a bucket-scoped object path /{bucket}/{key}",
        );
    };
    // The wire path is percent-encoded (the form the client signs, so SigV4 uses it
    // verbatim above). The stored object identity is the **decoded** key, so a real SDK
    // key like `my file.txt` — sent as `/bucket/my%20file.txt` — is stored under
    // `bucket/my file.txt`, not the literal `bucket/my%20file.txt` (issue #364
    // carry-forward, real-SDK break 1). Bucket + key compose onto the M0 flat namespace.
    let bucket_name = percent_decode_utf8(bucket);
    let key_name = percent_decode_utf8(key);
    let object_key = format!("{bucket_name}/{key_name}");

    // Subresource and multipart query forms (?tagging, ?acl, ?uploadId, ?partNumber, …) never
    // reach the method table below, which dispatches by method alone: without this a
    // `PUT /b/k?partNumber=1&uploadId=…` (UploadPart) would silently OVERWRITE the whole object
    // and a `DELETE /b/k?uploadId=…` (AbortMultipartUpload) or `DELETE /b/k?tagging` would
    // DELETE the object itself, all answering 2xx. The classifier reads the DECODED query, so
    // an encoded spelling (`?part%4Eumber=1`) is refused like the plain one (issue #667).
    if let Some(route) = classify_query(&method, QueryTarget::Object, &decoded) {
        let target = MultipartTarget::Object {
            bucket: &bucket_name,
            key: &key_name,
        };
        let request = RoutedRequest {
            headers: &parts.headers,
            query: &decoded,
            payload,
            body,
        };
        return query_route_response(&state, request_id, target, request, route).await;
    }

    // A decoded bucket containing `/` names no bucket, and `/b%2Fa/k` names the same flat object
    // as `/b/a/k`. GET, HEAD and DELETE refuse it here, before the gateway is asked anything; the
    // PUT arm refuses it after its signed-copy-header check (#620, #766). The gateway finds an
    // object's bucket at the key's first `/` (#1223; ADR-0046 decision 6 keeps buckets off the
    // object seam), so without this a read or delete of `/b%2Fa/k` would act in bucket `b` while
    // bulk DeleteObjects on `/b%2Fa` refuses bucket `b/a`. The object stays reachable as `/b/a/k`.
    if bucket_name.contains('/') && matches!(method, Method::GET | Method::HEAD | Method::DELETE) {
        return invalid_bucket_name(request_id);
    }

    match method {
        Method::PUT => {
            // A header that turns this PUT into a copy, or changes the copy it makes, counts
            // only if the client signed it (#766): SigV4 leaves an unlisted header out of the
            // signature, so served unsigned, someone on the path could add one to a signed PUT
            // and overwrite its destination with another object. Checked first, before the
            // request is taken for either kind of PUT.
            if let Some(name) = unsigned_copy_header(&parts.headers) {
                tracing::warn!(
                    target: "wyrd.gateway.s3.auth",
                    request_id = %request_id,
                    s3_code = "AccessDenied",
                    header = name,
                    "refused a PUT carrying a copy header its signature does not cover",
                );
                return error_response(
                    request_id,
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    &format!("the `{name}` header must be signed, and sent once"),
                );
            }
            // Refuse an object this PUT would store under a name S3 cannot express (issue
            // #620), before any body byte is read, and BEFORE the copy and the payload-form
            // dispatch below, so the refusal holds alike for a copy's destination, a
            // single-shot signed body, an `aws-chunked` stream (the stock-SDK form) and an
            // `UNSIGNED-PAYLOAD` body. Only the CREATING path refuses: GET, HEAD, single-object
            // DELETE and bulk DeleteObjects stay open on any key, so an over-limit object stored
            // before this check (or written outside the S3 surface) is still removable and never
            // stranded (see [`MAX_KEY_BYTES`]).
            //
            // The path is split on its first LITERAL `/` and only then decoded, and bucket +
            // key are joined into one flat key. So `/b%2Fa/k` would store the same object as
            // `/b/a/k` while the key measured below is only `k` — a way round the length
            // limit. S3 bucket names cannot contain `/`, so a decoded bucket that does is
            // refused outright (every other object verb, bulk DeleteObjects and every multipart
            // route refuse it the same way).
            if bucket_name.contains('/') {
                return invalid_bucket_name(request_id);
            }
            // `str::len` is the UTF-8 byte length of the DECODED key — not its characters, not
            // its percent-encoded wire form — and it counts the key alone, not `bucket/key`.
            // `KeyTooLongError` is S3's own code for it.
            if key_name.len() > MAX_KEY_BYTES {
                return error_response(
                    request_id,
                    StatusCode::BAD_REQUEST,
                    "KeyTooLongError",
                    "your key is too long: an object key is at most 1024 bytes of UTF-8",
                );
            }
            // Encryption the client asked for and would not get (`encryption_refusal`). Refused
            // from the head, and before a copy leaves below, so PutObject and CopyObject share it.
            if let Some(refused) = encryption_refusal(request_id, &parts.headers) {
                return refused;
            }
            // `x-amz-copy-source` makes this PUT a CopyObject (#766): its bytes are the source
            // object's, read and rewritten through the same write path as any PUT's. It leaves
            // the ordinary PUT here, before the request body can be taken for the object: a
            // copy's body is empty, and storing it would destroy the destination (#504).
            if parts.headers.contains_key(COPY_SOURCE) {
                return copy_object(
                    &state,
                    request_id,
                    &object_key,
                    &parts.headers,
                    payload,
                    body,
                )
                .await;
            }
            // A condition on the write is not served yet, and stored without it the object could
            // replace one the client asked to spare (`write_condition`). Refused from the head,
            // before the body is taken. A copy's conditions are answered in `copy_object`.
            if let Some(name) = write_condition(&parts.headers) {
                return condition_not_served(request_id, name, "PutObject");
            }
            // Read from the request head BEFORE the body stream is consumed.
            let content_type = declared_content_type(&parts.headers);
            // The object length the PUT declares, read from the head before any body byte
            // (#671): `x-amz-decoded-content-length` for an `aws-chunked` upload (its
            // `Content-Length` counts the framing), `Content-Length` for a single-shot body.
            // S3 requires one; a PUT that declares none is refused `411`, since a length the
            // gateway cannot see up front is one it cannot hold to its ceiling. The declared
            // length then reaches the gateway, which refuses one past its single-PUT ceiling
            // (`400 EntityTooLarge`) before polling the body, and holds the body to it.
            let declared_len = match &payload {
                sigv4::PayloadHash::Streaming(ctx) => Ok(ctx.decoded_content_length),
                sigv4::PayloadHash::Signed(_) | sigv4::PayloadHash::Unsigned => {
                    declared_content_length(&parts.headers)
                }
            };
            let declared_len = match declared_len {
                Ok(Some(len)) => len,
                Ok(None) => {
                    let what = match &payload {
                        sigv4::PayloadHash::Streaming(_) => {
                            "an aws-chunked PUT must declare x-amz-decoded-content-length"
                        }
                        _ => "a PUT must declare its length in Content-Length",
                    };
                    return error_response(
                        request_id,
                        StatusCode::LENGTH_REQUIRED,
                        "MissingContentLength",
                        what,
                    );
                }
                Err(()) => {
                    return error_response(
                        request_id,
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "Content-Length is not a valid integer",
                    );
                }
            };
            // The body is streamed into the write path as it arrives, never buffered whole.
            let result = match payload {
                // An `aws-chunked` streaming-signature upload — the form a stock SDK sends.
                // De-frame + verify each chunk as it streams (fail-closed) and feed the raw
                // object bytes to the write path. The per-chunk signatures already
                // authenticated the body, so there is no separate content-hash to re-check
                // post-stream — hence `Unverified` to the writer (issue #364 carry-forward,
                // real-SDK streaming interop).
                sigv4::PayloadHash::Streaming(ctx) => {
                    let decoded = streaming::decode(body, ctx);
                    state
                        .gateway
                        .put_object_streaming(
                            &object_key,
                            decoded,
                            declared_len,
                            ContentHash::Unverified,
                            content_type,
                        )
                        .await
                }
                // A single-shot **signed** body: stream it straight in; the running hash is
                // checked against the signed digest before the commit.
                sigv4::PayloadHash::Signed(hex) => {
                    state
                        .gateway
                        .put_object_streaming(
                            &object_key,
                            body,
                            declared_len,
                            ContentHash::Expected(hex),
                            content_type,
                        )
                        .await
                }
                // A deliberately-unsigned body: stream it in with no post-stream hash check.
                sigv4::PayloadHash::Unsigned => {
                    state
                        .gateway
                        .put_object_streaming(
                            &object_key,
                            body,
                            declared_len,
                            ContentHash::Unverified,
                            content_type,
                        )
                        .await
                }
            };
            match result {
                // Answer with the committed object's ETag (ADR-0047): S3 quotes the value.
                Ok(etag) => put_object_response(&etag),
                Err(err) => gateway_error_response(request_id, &torn_put(err)),
            }
        }
        // GET honours a `Range` header (206 partial content / 416) and the conditional
        // preconditions (`If-Match`/`If-None-Match`/`If-Modified-Since`/`If-Unmodified-Since`
        // → 304/412), both evaluated BEFORE any body work, and advertises
        // `Accept-Ranges: bytes` (issue #510). Extracted so the dispatch stays a thin verb
        // table (peer `list_objects`).
        Method::GET => serve_get(&state, &parts.headers, &object_key, request_id).await,
        // HEAD answers exactly GET's metadata headers with no body (issue #506), now also
        // honouring the conditional preconditions and advertising `Accept-Ranges: bytes`
        // (issue #510). Resolved via the metadata-only `head_object` seam — not
        // `get_object_streaming` — so a HEAD of a large object costs a metadata round-trip,
        // never opens the fragment stream, and never spawns the chunk-reader task GET does.
        // `finish_response` classifies every HEAD response as body-less, so hyper suppresses
        // whatever body a builder sets and no access-log change is needed here.
        Method::HEAD => serve_head(&state, &parts.headers, &object_key, request_id).await,
        Method::DELETE => {
            // A condition is not served yet either: without it, a delete meant for one version of
            // the object would remove whatever is there (`write_condition`).
            if let Some(name) = delete_condition(&parts.headers) {
                return condition_not_served(request_id, name, "DeleteObject");
            }
            match state.gateway.delete_object(&object_key).await {
                // DELETE is idempotent: removing a present or an absent key both succeed.
                Ok(_) => empty_response(StatusCode::NO_CONTENT),
                Err(err) => gateway_error_response(request_id, &err),
            }
        }
        _ => error_response(
            request_id,
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "only object PUT, GET, HEAD, and DELETE are supported",
        ),
    }
}

/// Answer a request whose query [`classify_query`] routed away from its target's plain verb —
/// the one place each such answer lives, on the bucket route and the object route alike.
///
/// Every multipart shape, well-formed or not, first refuses a bucket name that decoded to
/// contain `/`. The path is split on its first LITERAL `/` and only then decoded, so `/b%2Fa/k`
/// names the same flat object as `/b/a/k`; S3 bucket names cannot contain `/`, so the alias is
/// refused here, before any session read, target match or core call, with the answer the object
/// PUT arm gives it. An ill-formed form keeps its `400` whatever the deployment declares; only a
/// well-formed multipart request reaches [`multipart_response`], which holds the reaper gate and
/// reads and checks the body before any seam call. No other answer here reads the body.
/// GetObjectTagging (#1284) refuses the same alias, as the object GET it stands beside does.
async fn query_route_response<G>(
    state: &AppState<G>,
    request_id: RequestId,
    target: MultipartTarget<'_>,
    request: RoutedRequest<'_>,
    route: QueryRoute,
) -> Response
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    let bucket = target.bucket();
    match route {
        QueryRoute::Unsupported(sub) => error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            &unsupported_query_message(&sub),
        ),
        QueryRoute::PartRead => error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            "the `partNumber` S3 subresource selects one part of an object, and GetObject / \
             HeadObject by part number are not implemented",
        ),
        QueryRoute::IllFormed(_) | QueryRoute::Multipart(_) | QueryRoute::ObjectTagging
            if bucket.contains('/') =>
        {
            invalid_bucket_name(request_id)
        }
        QueryRoute::IllFormed(why) => {
            error_response(request_id, StatusCode::BAD_REQUEST, "InvalidArgument", &why)
        }
        QueryRoute::Multipart(op) => {
            multipart_response(state, request_id, target, request, op).await
        }
        // `classify_query` answers `Location` for `GET /{bucket}` only: the target is a bucket.
        QueryRoute::Location => get_bucket_location(state, request_id, bucket).await,
        // And `ObjectTagging` for `GET /{bucket}/{key}` only: the target is an object. On a
        // bucket it names no operation served, and is refused as the denylist refuses it.
        QueryRoute::ObjectTagging => match target {
            MultipartTarget::Object { bucket, key } => {
                get_object_tagging(state, request_id, &format!("{bucket}/{key}")).await
            }
            MultipartTarget::Bucket { .. } => error_response(
                request_id,
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                &unsupported_query_message("tagging"),
            ),
        },
    }
}

/// Answer a `GET /` whose query [`classify_query`] routed away from ListBuckets (#1222). The
/// service path takes no subresource and no multipart operation, so the classifier only ever
/// answers it [`QueryRoute::Unsupported`] or [`QueryRoute::IllFormed`]; every other arm is
/// refused `400` all the same, never served as a listing.
fn service_route_refusal(request_id: RequestId, route: QueryRoute) -> Response {
    match route {
        QueryRoute::Unsupported(sub) => error_response(
            request_id,
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            &unsupported_query_message(&sub),
        ),
        QueryRoute::IllFormed(why) => {
            error_response(request_id, StatusCode::BAD_REQUEST, "InvalidArgument", &why)
        }
        QueryRoute::PartRead
        | QueryRoute::Multipart(_)
        | QueryRoute::Location
        | QueryRoute::ObjectTagging => error_response(
            request_id,
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "the query selects an operation the service path `/` does not take",
        ),
    }
}

/// What a classified query route may need of its request beyond the target: the head, the query
/// decoded once (a listing's parameters), the payload mode SigV4 verified, and the body, still
/// unread.
pub(crate) struct RoutedRequest<'a> {
    pub(crate) headers: &'a HeaderMap,
    pub(crate) query: &'a DecodedQuery,
    pub(crate) payload: sigv4::PayloadHash,
    pub(crate) body: RequestBody,
}

/// `400 InvalidBucketName` for a bucket name that decoded to contain `/`, which no S3 bucket
/// name can: the answer of every object verb, of bulk DeleteObjects and of every multipart route.
fn invalid_bucket_name(request_id: RequestId) -> Response {
    error_response(
        request_id,
        StatusCode::BAD_REQUEST,
        "InvalidBucketName",
        "the specified bucket is not valid: a bucket name cannot contain `/`",
    )
}

/// `err` from a PutObject's write, with a torn single-shot body handed on as the transport's own
/// error, which answers `500 InternalError`. That is the answer such a PUT had before its body
/// was held to a bound (#1191), and the bound does not change it: what a failed body should
/// answer is a question of its own (#1218). An `aws-chunked` PUT's decoder names the same failure
/// itself, and answers `400 IncompleteBody`.
fn torn_put(err: BoxError) -> BoxError {
    match err.downcast::<RequestBodyError>() {
        Ok(body) => match *body {
            RequestBodyError::Torn(transport) => transport,
            quiet @ RequestBodyError::Stalled { .. } => Box::new(quiet),
        },
        Err(other) => other,
    }
}

/// A single-shot PUT body's declared length (#671): its `Content-Length`. `Ok(None)` when it
/// declares none — no `Content-Length`, or a `Transfer-Encoding` body whose length is only
/// known once it has all arrived — which the PUT arm answers `411`. `Err` for a value that is
/// not a plain run of ASCII digits fitting a `u64` (stricter than `u64::from_str`, which takes
/// a leading `+`).
fn declared_content_length(headers: &axum::http::HeaderMap) -> Result<Option<u64>, ()> {
    if headers.contains_key("transfer-encoding") {
        return Ok(None);
    }
    let Some(value) = headers.get("content-length") else {
        return Ok(None);
    };
    let raw = value.to_str().map_err(|_| ())?;
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    raw.parse::<u64>().map(Some).map_err(|_| ())
}
