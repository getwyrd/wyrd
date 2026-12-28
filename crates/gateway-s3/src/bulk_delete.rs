use axum::http::StatusCode;
use axum::response::Response;
use futures_util::StreamExt;
use wyrd_gateway_core::{ContainerGateway, MultipartGateway, ObjectGateway};
use wyrd_traits::{BoxError, ErrorClass};

use crate::access_log::{worst_class, PartialFailure};
use crate::crypto;
use crate::error::{
    classify, error_response, gateway_error_response, record_gateway_error, xml_escape,
};
use crate::listing::list_response;
use crate::multipart_body::{RequestBody, RequestBodyError};
use crate::request_id::RequestId;
use crate::sigv4;
use crate::AppState;

/// The buffered-byte cap for a bulk **DeleteObjects** request body (issue #509). The body is
/// small (≤1000 keys) and SigV4-signed, so — unlike a streamed object PUT — it is buffered whole;
/// the cap is enforced BY CONSTRUCTION as the body is read (never by trusting `Content-Length`),
/// and an over-cap body is refused as `MalformedXML`.
///
/// The bound must sit in `[~6.2 MB, 9 MiB)`. FLOOR: a legal maximum request MUST fit **as it is
/// serialized on the wire — after XML escaping**. S3's longest legal key is 1024 bytes
/// ([`MAX_KEY_BYTES`](crate::dispatch::MAX_KEY_BYTES)), and one key character can occupy up to 6 body bytes once escaped
/// (`&quot;`/`&apos;`, or a `&#xNN;` character reference), so the worst case is 1000 × 1024 × 6
/// ≈ 6.14 MB of key text plus the `<Object><Key></Key></Object>` envelope (≈28 KB) ≈ 6.2 MB.
/// Sizing this floor on the RAW key bytes (~1.06 MB, the previous 2 MiB cap) fail-closed-rejected
/// a request that satisfies both documented limits — 1000 keys, each ≤1024 bytes — merely because
/// its keys contained `&` (PR #612 review). CEILING: the retained oversized-body test sends a
/// 9 MiB body, so the cap MUST be < 9 MiB to refuse it. 8 MiB sits in `[6.2 MB, 9 MiB)`.
///
/// The floor is what the cap must ADMIT, not a bound the parser enforces per entry: this cap is
/// the ONLY limit on one `<Key>`'s length (issue #620). [`parse_delete_request`] accepts any
/// non-empty key the body can carry, so a stored key longer than [`MAX_KEY_BYTES`](crate::dispatch::MAX_KEY_BYTES) — one that
/// predates the PUT-side limit, or was written outside the S3 surface — stays deletable in bulk,
/// including a key past hyper's 65,534-byte request-target ceiling, whose single-object DELETE
/// answers `414` before this crate runs. A key too long for this cap (only the in-process
/// `Gateway::put_object` can write one) has no S3 exit; that gap predates #620 and is not
/// widened by it.
///
/// A character reference may be padded with leading zeros (`&#x00000041;`) without bound, so no
/// finite cap accommodates EVERY escaping of a legal key; such a body is still refused. The floor
/// is sized for worst-case *standard* escaping, not adversarial padding.
pub(crate) const MAX_DELETE_BODY_BYTES: usize = 8 * 1024 * 1024;

/// How many per-key deletes a bulk **DeleteObjects** has in flight at once (issue #509).
///
/// The fan-out is what makes the bulk verb worth having: `delete_object` is a metadata operation
/// that can be a network round trip, so awaiting each key before starting the next made a 1000-key
/// batch cost the SUM of 1000 latencies — slower than the client just issuing 1000 parallel
/// single-object DELETE requests, which inverts the whole point of the batch (PR #612 review).
///
/// It stays BOUNDED so one request cannot open an unbounded number of concurrent metadata
/// operations against the backend, and the fan-out uses `buffered` — NOT `buffer_unordered` — so
/// results come back in request order and each `<Deleted>`/`<Error>` row still lines up with the
/// key that produced it. The response stays byte-for-byte deterministic.
const DELETE_FANOUT: usize = 16;
const _: () = assert!(
    MAX_DELETE_BODY_BYTES > 6_200_000 && MAX_DELETE_BODY_BYTES < 9 * 1024 * 1024,
    "MAX_DELETE_BODY_BYTES must exceed a legal 1000-key request AFTER XML escaping (~6.2 MB) and \
     stay under the 9 MiB oversized-body test's body",
);

/// Why buffering a request body was refused: over the byte cap, a client that went quiet, or a
/// broken read. Each route that buffers its body ([`buffer_capped`]) answers the first and the
/// last as its operation does, and a quiet client `400 RequestTimeout`, as every route does.
pub(crate) enum BufferError {
    /// The accumulated bytes would exceed the cap — refused AS READ, by construction (never by
    /// trusting `Content-Length`), before the whole body is resident.
    TooLarge,
    /// The client sent nothing for the body's bound (#1191). It carries the body's own error,
    /// which [`gateway_error_response`] answers `400 RequestTimeout` and logs.
    Stalled(BoxError),
    /// The request-body stream yielded an error before it completed (a truncated / aborted body).
    Read(#[allow(dead_code)] BoxError),
}

/// Buffer `body` whole into a `Vec<u8>`, refusing the moment the accumulated bytes would exceed
/// `cap`. The cap is a hard bound on what is materialised — the read stops at the first chunk
/// that would breach it, so an oversized body is never fully resident (issue #509, DeleteObjects
/// buffering). Used ONLY for small bodies — the signed bulk-delete body, and the body of a
/// multipart Create or Abort, which carries nothing (`multipart::intact_body`, #668); the object
/// PUT/GET paths stay streaming. How long it waits on a client that sends nothing is the body's
/// own bound ([`RequestBody`]).
pub(crate) async fn buffer_capped(
    mut body: RequestBody,
    cap: usize,
) -> Result<Vec<u8>, BufferError> {
    let mut buf: Vec<u8> = Vec::new();
    while let Some(piece) = body.next().await {
        let chunk = piece.map_err(|err| {
            if RequestBodyError::is_stalled(&err) {
                BufferError::Stalled(err)
            } else {
                BufferError::Read(err)
            }
        })?;
        if buf.len() + chunk.len() > cap {
            return Err(BufferError::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// A parsed, validated bulk-delete request: the requested object keys (literal, already
/// XML-entity-decoded once by the parser) and whether the client asked for a `Quiet` result.
struct DeleteRequest {
    keys: Vec<String>,
    quiet: bool,
}

/// Why a `<Delete>` body was refused — and therefore which S3 error the request answers. **Both
/// variants are returned BEFORE any `delete_object` call**, so a refused request authorises no
/// deletion whatsoever; the distinction is only about telling the client the truth.
enum DeleteRequestError {
    /// Not a well-formed / semantically valid `<Delete>` document ⇒ `400 MalformedXML`.
    Malformed,
    /// An `<Object>` carried a child that decides **which object, or whether,** the key is
    /// deleted, and this gateway cannot honour it ⇒ `501 NotImplemented`. The document is
    /// perfectly well-formed, so reporting it as malformed would misdirect the client; what is
    /// missing is the FEATURE, exactly as `?versionId` is missing on the object route. Carries the
    /// field name so the refusal says which one.
    UnhonourableObjectField(&'static str),
}

/// The `<Object>` children that decide **which object, or whether,** a key is deleted — the ones
/// that must never be silently dropped (PR #612 review).
///
/// `<VersionId>` scopes the delete to one version; `<ETag>`, `<LastModifiedTime>` and `<Size>` are
/// S3's **conditional-delete** fields, a client's "only delete this if it still looks like this".
/// Ignoring any of them converts a guarded request into an unconditional destruction of the CURRENT
/// object — the caller's precondition silently discarded, which is the worst possible failure on a
/// destructive verb: it destroys precisely the object the client was trying to protect.
///
/// Every OTHER unknown child stays inert decoration and is ignored (real S3 is lenient about
/// extras); these four are refused whole.
const UNHONOURABLE_OBJECT_FIELDS: [&str; 4] = ["VersionId", "ETag", "LastModifiedTime", "Size"];

/// `char_data`'s fail-closed `Err(())` is a MALFORMED body — this lets the extraction contract
/// keep its minimal error type while `?` lifts it into [`DeleteRequestError`] inside the parser.
impl From<()> for DeleteRequestError {
    fn from((): ()) -> Self {
        Self::Malformed
    }
}

/// The `400 MalformedXML` a DeleteObjects request answers when its body is not a well-formed
/// `<Delete>` document (or violates a semantic bound / the fail-closed key-extraction contract).
/// **The load-bearing safety invariant:** this is returned BEFORE any `delete_object` call, so a
/// rejected request authorises no deletion. `MalformedXML` is S3's own code (issue #509).
/// CompleteMultipartUpload answers a part list it cannot read the same way (#670).
pub(crate) fn malformed_xml(request_id: RequestId) -> Response {
    error_response(
        request_id,
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "the XML you provided was not well-formed or did not validate against the published schema",
    )
}

/// Bulk **DeleteObjects** (issue #509): `POST /bucket?delete` with an XML `<Delete>` body of
/// keys. Deletes each named key over the existing idempotent single-object seam and answers a
/// `200` S3 `<DeleteResult>` — a per-key `<Deleted>` (removed AND absent keys, S3 delete being
/// idempotent) or `<Error>` — honouring `<Quiet>`. In a bucket with no record it deletes nothing
/// and answers `404 NoSuchBucket` (ADR-0046 decision 4, #1223).
///
/// **The one destructive-path invariant** (the re-plan's whole point): any body that is not a
/// well-formed `<Delete>` document is `400 MalformedXML` and touches NO key. Well-formedness is
/// delegated WHOLE to [`roxmltree`] (a full XML-1.0 DOM validator that rejects DTDs by default —
/// no XXE), so this handler writes no hand-rolled grammar production and there is no next
/// production to miss (the five prior rejections were a hand-rolled tokenizer letting one more
/// XML production through each round).
pub(crate) async fn delete_objects<G>(
    state: &AppState<G>,
    request_id: RequestId,
    bucket: &str,
    payload: sigv4::PayloadHash,
    body: RequestBody,
) -> Response
where
    G: ObjectGateway + ContainerGateway + MultipartGateway,
{
    // Buffer the signed body whole under the byte cap (refused as read; see [`buffer_capped`]).
    // An over-cap body is `MalformedXML` — S3 refuses an over-large request body — and so is one
    // that broke off; a client that went quiet is `RequestTimeout` (#1191). Each fires before any
    // key is touched.
    let bytes = match buffer_capped(body, MAX_DELETE_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(BufferError::Stalled(quiet)) => return gateway_error_response(request_id, &quiet),
        Err(BufferError::TooLarge | BufferError::Read(_)) => return malformed_xml(request_id),
    };

    // **Body integrity is a PRECONDITION of the destructive fan-out**, not an optional extra: the
    // keys about to be deleted must be provably the keys the client sent. The match is EXHAUSTIVE
    // so a payload mode can never be added that silently skips the check (PR #612 review).
    match &payload {
        // Verify the signed digest EXACTLY as the PUT `Signed` path does: the buffered body is
        // checked against the signed `x-amz-content-sha256` before any key is touched.
        sigv4::PayloadHash::Signed(expected) => {
            let actual = crypto::hex(&crypto::sha256(&bytes));
            if !crypto::constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
                return error_response(
                    request_id,
                    StatusCode::BAD_REQUEST,
                    "XAmzContentSHA256Mismatch",
                    "the delivered body does not match the signed x-amz-content-sha256",
                );
            }
        }
        // `UNSIGNED-PAYLOAD` puts the body deliberately OUTSIDE the signature, and this gateway
        // validates no `Content-MD5`/`x-amz-checksum-*` — so nothing whatsoever proves the key
        // list arrived as sent. On a read that is a caller's own risk; on a bulk DELETE it means
        // corruption or tampering between signing and receipt can substitute keys and destroy the
        // wrong objects, irrecoverably. Real S3 will not accept a multi-object delete without an
        // integrity header either. Refuse before parsing — never delete on an unverified body.
        //
        // `aws-chunked` streaming is refused by the same rule (previously it was only refused
        // *implicitly*, because raw chunk framing is not a well-formed `<Delete>` document —
        // a fail-closed accident rather than a stated precondition).
        sigv4::PayloadHash::Unsigned | sigv4::PayloadHash::Streaming(_) => {
            return error_response(
                request_id,
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "DeleteObjects requires an integrity-protected body: send the payload digest in \
                 a signed x-amz-content-sha256 (UNSIGNED-PAYLOAD and aws-chunked streaming are \
                 refused for bulk delete, which deletes nothing unverified)",
            );
        }
    }

    // `roxmltree::Document::parse` takes `&str`, so a non-UTF-8 body cannot be a well-formed XML
    // document — it is `MalformedXML`, no key touched.
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return malformed_xml(request_id);
    };

    // Parse + walk the validated tree. ANY parse error, semantic-bound violation, or fail-closed
    // key-extraction violation ⇒ `MalformedXML`, no key touched; a version-scoped or
    // conditional-delete entry ⇒ `501`, also with no key touched.
    let request = match parse_delete_request(text) {
        Ok(request) => request,
        Err(DeleteRequestError::Malformed) => return malformed_xml(request_id),
        // Refuse the WHOLE request rather than mishandle part of it — the same rule the object
        // route applies to `?versionId` (:1582). Deleting only the unversioned entries would be a
        // partial success on a destructive op whose refused half is exactly the dangerous one.
        Err(DeleteRequestError::UnhonourableObjectField(field)) => {
            return error_response(
                request_id,
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                &format!(
                    "version-scoped and conditional deletes are not supported: an <Object> \
                     carrying a <{field}> is refused, and no key in this request was deleted"
                ),
            );
        }
    };

    // The bucket must exist (ADR-0046 decision 4, #1223): a bulk delete in a bucket with no
    // record is S3's whole-request `404 NoSuchBucket`, not a `200` of per-key rows. A plain read,
    // as HeadBucket makes; the fan-out below reads the bucket's creation once and every per-key
    // delete commits under it, so a bucket removed during the fan-out removes nothing more —
    // even one created again under the name — and those keys answer per-key `NoSuchBucket` rows.
    match state.gateway.head_container(bucket).await {
        Ok(true) => {}
        Ok(false) => {
            return error_response(
                request_id,
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "the specified bucket does not exist",
            )
        }
        Err(err) => return gateway_error_response(request_id, &err),
    }

    // Fan out over the seam's bulk delete ([`ObjectGateway::delete_objects`]): it reads the
    // bucket's creation ONCE and removes every key under it (#1224), so the request never reaches
    // into a bucket deleted and created again while it runs. Each key answers as the single-object
    // delete does: `Ok(_)` for both a removed and an already-absent key (S3 delete is idempotent —
    // both are `<Deleted>`), and a per-key gateway error becomes a per-key `<Error>` via the
    // shared [`classify`] rather than failing the whole batch.
    // Bounded-concurrency fan-out ([`DELETE_FANOUT`]): at most N deletes in flight, outcomes in
    // REQUEST order, so the batch costs the slowest window rather than the sum of every key's
    // latency while each row stays paired with its own key.
    let object_keys: Vec<String> = request
        .keys
        .iter()
        .map(|key| format!("{bucket}/{key}"))
        .collect();
    let outcomes = match state
        .gateway
        .delete_objects(&object_keys, DELETE_FANOUT)
        .await
    {
        Ok(outcomes) => request.keys.into_iter().zip(outcomes).collect::<Vec<_>>(),
        Err(err) => return gateway_error_response(request_id, &err),
    };

    let mut deleted: Vec<String> = Vec::new();
    let mut errors: Vec<(String, &'static str, String)> = Vec::new();
    // The class the RED sample keys on if any key failed — the most severe seen, so a mixed batch
    // is never filed under its mildest fault. `None` while the batch is still clean.
    let mut failure_class: Option<ErrorClass> = None;
    for (key, outcome) in outcomes {
        match outcome {
            Ok(_) => deleted.push(key),
            Err(err) => {
                let (status, code, message) = classify(&err);
                let class = wyrd_traits::classify(err.as_ref());
                failure_class = Some(match failure_class {
                    Some(seen) => worst_class(seen, class),
                    None => class,
                });
                // **Record the fault before the error is discarded.** The batch still answers
                // `200` with this key's `<Error>` row, so the request-level RED path sees a
                // success and reports nothing — this is the ONLY place the backend fault is
                // observable to an operator, and it carries the same request_id the client holds.
                //
                // The key is BUCKET-QUALIFIED, for the same reason `request_id` is a field on the
                // event rather than inherited from the span: `s3.request` is an `info_span!`, so
                // under an error-only filter it is never enabled and the path is not there to
                // disambiguate. Logging the bare XML key would make the same key in two buckets
                // indistinguishable in exactly the configuration an operator alerts on. Allocated
                // only on the failure arm.
                record_gateway_error(
                    request_id,
                    &err,
                    status,
                    code,
                    Some(&format!("{bucket}/{key}")),
                );
                errors.push((key, code, message));
            }
        }
    }

    let mut response = list_response(render_delete_result(&deleted, &errors, request.quiet));
    // **A batch that failed to delete keys is not a healthy request**, even though S3 requires it
    // to answer `200` with per-key `<Error>` rows. Neither the status line nor the stream outcome
    // can carry that, so the verdict rides in the extensions to the completion point: the marker
    // makes the RED sample count as errored, and the class keys it by the seam's own typed
    // classification instead of the `Terminal` default (PR #612 review).
    if let Some(class) = failure_class {
        response.extensions_mut().insert(PartialFailure);
        response.extensions_mut().insert(class);
    }
    response
}

/// Walk a buffered body as a well-formed S3 `<Delete>` document (issue #509), returning the
/// requested keys and the `Quiet` flag, or `Err(())` (⇒ `MalformedXML`, no key touched) on ANY
/// of:
///
///  * a [`roxmltree`] parse error — the WHOLE XML-1.0 grammar (exactly one root, matched/nested
///    tags, unique attribute names, valid char/entity references, no raw `<`/`&` in an attribute
///    value, comment/PI/CDATA grammar) is validated by construction, and DTDs are rejected (no
///    XXE); we write no XML validation of our own, so there is no next production to miss;
///  * a semantic bound: a root not locally named `Delete`, an empty key list, `>1000` `<Object>`,
///    an `<Object>` with zero or `>1` `<Key>`, or `>1` `<Quiet>`;
///  * the fail-closed key-extraction contract ([`char_data`]): a `<Key>` (or `<Quiet>`) whose
///    content is not a pure character-data run.
///
/// Elements are matched by LOCAL name, namespace-insensitively (`node.tag_name().name()`), so an
/// unqualified `<Delete>`, the S3-default-namespace form, and a prefixed `<s3:Delete>` are all
/// accepted (real S3's leniency / the stock SDK body). Unknown sibling elements are ignored ONLY
/// as children of `<Delete>` / `<Object>`.
///
/// [`UNHONOURABLE_OBJECT_FIELDS`] are the exception to that leniency: they are refused
/// ([`DeleteRequestError::UnhonourableObjectField`]), never ignored. Every other unknown element is
/// inert decoration, but those four decide WHICH object — or WHETHER — the key is deleted, so
/// dropping one silently converts a guarded request into an unconditional destruction of the
/// current object (PR #612 review).
fn parse_delete_request(text: &str) -> Result<DeleteRequest, DeleteRequestError> {
    let doc = roxmltree::Document::parse(text).map_err(|_| DeleteRequestError::Malformed)?;
    let root = doc.root_element();
    if root.tag_name().name() != "Delete" {
        return Err(DeleteRequestError::Malformed);
    }
    let mut keys: Vec<String> = Vec::new();
    let mut quiet = false;
    let mut quiet_seen = false;
    for child in root.children().filter(|n| n.is_element()) {
        match child.tag_name().name() {
            "Object" => {
                // **A child that decides WHICH object, or WHETHER, the key dies must never be
                // silently dropped** — see [`UNHONOURABLE_OBJECT_FIELDS`]. A `<VersionId>` turns
                // "delete this OLD version" into "delete the CURRENT object"; an `<ETag>` /
                // `<LastModifiedTime>` / `<Size>` turns "delete this only if it still looks like
                // this" into an unconditional delete, destroying exactly the object whose failed
                // precondition was supposed to save it. Both are irrecoverable, and `versionId` is
                // already on the object route's unsupported-subresource denylist, so honouring an
                // XML spelling while refusing the query spelling was self-inconsistent too
                // (PR #612 review).
                if let Some(field) = child.children().filter(|n| n.is_element()).find_map(|n| {
                    UNHONOURABLE_OBJECT_FIELDS
                        .iter()
                        .copied()
                        .find(|f| *f == n.tag_name().name())
                }) {
                    return Err(DeleteRequestError::UnhonourableObjectField(field));
                }
                let mut key_elems = child
                    .children()
                    .filter(|n| n.is_element() && n.tag_name().name() == "Key");
                let key_elem = key_elems.next().ok_or(DeleteRequestError::Malformed)?; // zero <Key>
                if key_elems.next().is_some() {
                    return Err(DeleteRequestError::Malformed); // >1 <Key> in one <Object>
                }
                let key = char_data(&key_elem)?;
                // An empty `<Key></Key>` is rejected — never a delete of `bucket/`.
                if key.is_empty() {
                    return Err(DeleteRequestError::Malformed);
                }
                keys.push(key);
            }
            "Quiet" => {
                if quiet_seen {
                    return Err(DeleteRequestError::Malformed); // >1 <Quiet> ⇒ malformed
                }
                quiet_seen = true;
                // `<Quiet>` content is subject to the same fail-closed extraction as `<Key>`, and
                // its VALUE is validated too. S3 types the field `xs:boolean`, whose lexical space
                // is exactly `true`/`false`/`1`/`0`.
                //
                // Comparing against the literal `true` alone was wrong in both directions: a
                // garbage value (`<Quiet>garbage</Quiet>`) silently read as "verbose" and
                // authorised the whole destructive fan-out, in a parser that otherwise refuses
                // every semantic violation before touching a key; and a perfectly valid `1`
                // answered a client's quiet request with a full listing (PR #612 review).
                // Refusing costs nothing here — no key has been touched yet.
                quiet = match char_data(&child)?.as_str() {
                    "true" | "1" => true,
                    "false" | "0" => false,
                    _ => return Err(DeleteRequestError::Malformed),
                };
            }
            // Other unknown sibling elements are ignored — S3 is lenient about extras in a
            // well-formed `<Delete>`. `<VersionId>` is NOT among them: it changes WHICH object a
            // key names, so it is refused above rather than dropped.
            _ => {}
        }
    }
    if keys.is_empty() || keys.len() > 1000 {
        return Err(DeleteRequestError::Malformed);
    }
    Ok(DeleteRequest { keys, quiet })
}

/// The character-data value of `node`, FAIL-CLOSED (issue #509 Scope (6)): `Err(())` if ANY child
/// is not a text/CDATA node — a child element, COMMENT, or processing-instruction inside a
/// `<Key>` / `<Quiet>` is malformed, never ignored (this closes the parses-but-deletes-wrong
/// class in key EXTRACTION, downstream of roxmltree's grammar gate). The value is built by
/// CONCATENATING the text/CDATA child values in document order — NOT [`roxmltree::Node::text`],
/// which is first-text-node-only and TRUNCATES a run split by a comment/PI (`<Key>a<!--x-->c`
/// → `.text()` = `a`, which is exactly why such a `<Key>` is rejected here). The value roxmltree
/// yields is ALREADY XML-entity-decoded exactly once: it is the literal object key, used verbatim
/// — NOT re-decoded, NOT percent-decoded, NOT whitespace-trimmed. CompleteMultipartUpload reads
/// its part numbers and ETags through it too (#670).
pub(crate) fn char_data(node: &roxmltree::Node) -> Result<String, ()> {
    let mut value = String::new();
    for child in node.children() {
        if !child.is_text() {
            return Err(());
        }
        value.push_str(child.text().unwrap_or(""));
    }
    Ok(value)
}

/// Render an S3 `<DeleteResult>` by string building with [`xml_escape`], mirroring 507's
/// `render_list_v2` / `list_response` (:913, :1032; escape :1893) — the maintainer-blessed
/// string-built output (`roxmltree` is adopted for INPUT parsing only). `Quiet=true` omits the
/// `<Deleted>` entries (the objects are still gone); `<Error>` entries are always emitted.
fn render_delete_result(
    deleted: &[String],
    errors: &[(String, &str, String)],
    quiet: bool,
) -> String {
    let mut out = String::with_capacity(128 + (deleted.len() + errors.len()) * 64);
    out.push_str(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    if !quiet {
        for key in deleted {
            out.push_str(&format!(
                "<Deleted><Key>{}</Key></Deleted>",
                xml_escape(key)
            ));
        }
    }
    for (key, code, message) in errors {
        out.push_str(&format!(
            "<Error><Key>{}</Key><Code>{}</Code><Message>{}</Message></Error>",
            xml_escape(key),
            xml_escape(code),
            xml_escape(message),
        ));
    }
    out.push_str("</DeleteResult>");
    out
}
