//! The `smoke` scenario (proposal 0017 §8, #939): every `required` operation of the capability
//! matrix, in every wire form its row covers, and every operation the matrix declares
//! `unsupported`, against the live endpoint, each answer judged by the profile the server's
//! release selects ([`crate::matrix`]). One worker; the sweep repeats until `--duration` has
//! passed, and a sweep running at the deadline finishes.
//!
//! The invariant: **the run never removes, overwrites or changes a byte or a bucket it did not
//! create in this run, and never reports a result its answers do not prove.** It rests on two
//! stated assumptions, which the run checks where it can and the report never claims past:
//!
//! * **The run prefix `<run-id>/` is this run's alone while it runs.** Before any write, one
//!   `ListObjectsV2` of the prefix with `max-keys=1` must come back empty (proposal 0017 §15);
//!   a key there, or a page that says more follow, refuses the run (exit 2) with nothing written.
//!   That listing is a `ListObjectsV2` answer first, judged by its row before anything else is
//!   sent: one the row calls fatal (a status other than `200`, a 2xx with no listing) is FAIL,
//!   with nothing written. Before the row sees it, an answer that puts the invocation at
//!   fault (`AccessDenied`, `InvalidAccessKeyId` or `SignatureDoesNotMatch` for the
//!   credentials, `AuthorizationHeaderMalformed` for `--region`, `NoSuchBucket` or
//!   `PermanentRedirect` for `--bucket`: `misconfiguration`)
//!   refuses the run as a bad argument would (exit 2), with nothing written.
//!   That proves only that nothing was under the prefix when the run started: a writer that
//!   enters it later is not seen, and a PUT sends no conditional-create header, so the run could
//!   overwrite such a key and later delete it. `--run-id` is never defaulted; choosing one no
//!   other client writes under is the operator's half.
//! * **No bucket by the probe name appears while the run runs.** `CreateBucket` and
//!   `DeleteBucket` name only [`probe_bucket`], a name S3's bucket-naming rules forbid, derived
//!   from `--run-id`, never `--bucket` (a `--bucket` equal to it is refused, exit 2). No run can
//!   prove from a 2xx that it owns a bucket, so a name a conforming endpoint cannot hold is the
//!   first guard; the second is a listing of that name before any write, which must answer
//!   `404 NoSuchBucket` (an `InvalidBucketName` proves only that the listing refused the name),
//!   or the run stops with nothing written: FAIL, `protocol` on `ListObjectsV2`, for a 5xx or a
//!   2xx that is not a listing, INCONCLUSIVE otherwise. The probe bucket is recorded before the
//!   `CreateBucket` probe and forgotten only when the same listing, right after the refused create
//!   and before any later probe, answers so again: a listing then is `oracle` on `CreateBucket`, a
//!   5xx or a malformed 2xx `protocol`, anything else stops the run INCONCLUSIVE, and the bucket is
//!   reported as left in place. A bucket by that name created at any other time is not seen.
//!
//! **The run's record.** Every key is proved absent by a `HEAD` and a GET of it (`Smoke::claim`),
//! then recorded, before the request that could create it (each object's PUT, and every key a
//! probe names): the listing before any write can be stale and still name the scope asked, so a
//! key already there is found by a second, independent look, `oracle` on `HeadObject` or
//! `GetObject`, and is never written, deleted or recorded. A key is forgotten only on two answers,
//! after a delete and after a probe alike: a `HEAD` of it that answers `404` with no body, read
//! whole (`absence`, the one absence check), and then a GET of it that answers `404 NoSuchKey`
//! (`read_absence`), so a key one read path still serves (a stale cache, say) is not called gone.
//! Any other answer keeps the key recorded: a 2xx is `oracle`, another status, another code or a
//! `404` with bytes after a `HEAD`'s head is `protocol`, after a probe as after a delete, and no
//! answer or a cut proves nothing. Cleanup deletes from that record alone, never from a listing
//! (§15: membership, not name shape), and a delete's own answer, a `<DeleteResult>` included,
//! never forgets a key.
//!
//! **Stopping.** Every answer is judged before the next request is sent. A listing is asked
//! for one page at a time, and a page whose status is not `200`, or that lists a key sorting
//! before one an earlier page listed, ends it before the next page is asked for, as do pages
//! whose entries already disagree with what the run wrote (a key it never wrote, one of another
//! size, one listed twice), which no later page could undo. A delete's own answer is judged before
//! any follow-up `HEAD`: if it is fatal, or none arrived, no `HEAD` follows. Its follow-ups go one
//! key at a time, and the first that does not prove its key absent is the last. A head that
//! arrived is an answer even when a deadline, or its connection ending, then cut its body. The run
//! stops at the first exercise that does not pass: a fatal class (§7) is FAIL; an answer the
//! matrix cannot judge (none arrived, a body cut short, by a deadline or by its connection, with
//! nothing wrong in what arrived first) is INCONCLUSIVE.
//! After either, it sends no further request and deletes nothing: every key still recorded is
//! reported as left in place, the evidence included (`integrity`: "stop, preserve state and the
//! object"). A run is PASS only when the matrix proves every `required` and `unsupported` row,
//! over at least `--duration`, with nothing left recorded.
//!
//! **Memory.** What a run holds does not grow with `--duration`. Each exercise is judged when it
//! ends; the run keeps a count of passes per operation and one exercise per operation for the
//! verdict (the one that stopped the run, else the first that passed), and drops every other
//! exercise with the object bytes it carried. A GET's body is read no further than one byte past
//! what its answer may carry (`observe::fetched`), however much the endpoint sends.

mod observe;
#[cfg(test)]
mod sim;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::io::Write;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use crate::matrix::{
    self, Body, Exercise, Expected, Listed, Operation, Profile, RowResult, RunVerdict, Unproved,
};
use crate::payload::Payload;
use crate::s3::{
    Answer, BodyFailure, ErrorCode, Head, NoResult, Outcome, Probe, PutSource, S3Client,
};
use crate::{ResolvedConfig, EXIT_FAIL, EXIT_INCONCLUSIVE, EXIT_IO, EXIT_OK, EXIT_USAGE};

/// The one worker count `smoke` runs. Worker pools are #749.
const WORKERS: u64 = 1;

/// The largest object `smoke` writes: of the tuning's size classes, those up to 64 KiB (the
/// empty object, one byte, 4 KiB and 64 KiB), every one inside one chunk at every chunk size the
/// tuning accepts. The size classes that reach a chunk and past it are the large-object
/// scenarios' (#761).
const LARGEST_OBJECT: u64 = 64 * 1024;

/// Keys per page of the listings `smoke` checks: few, so a sweep's handful of keys spans pages
/// and the listing is followed across them.
const LISTING_PAGE: u16 = 2;

/// The upload id the multipart probes after the first name. None exists: where
/// `CreateMultipartUpload` is unsupported none can be created.
const UPLOAD_ID: &str = "wyrd-validate-smoke-no-such-upload";

/// The strong entity-tag the negative conditional GET sends: one the object does not have
/// ([`other_tag`]).
const OTHER_TAG: &str = "\"wyrd-validate-smoke-other-tag\"";

/// The most bytes S3 allows a key. A `--run-id` under which a key the run writes would take more
/// is refused before any request: no endpoint can store such a key, and a URI that names one
/// stays well inside what the client can send ([`longest_key`]).
const LONGEST_KEY: usize = 1024;

/// The bytes of the longest key a run under `run_id` writes or names: a probe's key, or an
/// object's, in a sweep numbered as high as a sweep can be.
fn longest_key(run_id: &str) -> usize {
    let dir = format!("{run_id}/s{}/", u64::MAX);
    let object = dir.len() + LARGEST_OBJECT.to_string().len();
    probes(&dir, "", "")
        .iter()
        .filter_map(probe_key)
        .map(str::len)
        .fold(object, usize::max)
}

/// The start of every probe-bucket name ([`probe_bucket`]). The `~` is what breaks S3's bucket-
/// naming rules, today's (lower-case letters, digits, `.` and `-`) and the legacy us-east-1
/// ones (which add upper case and `_`) alike; it is one of URI's unreserved characters, so the
/// name reaches the endpoint as one path segment, unencoded.
const PROBE_BUCKET_STEM: &str = "wyrd-validate~probe~";

/// The bucket name the run's `CreateBucket` and `DeleteBucket` probes use: `wyrd-validate~probe~`
/// and the first 8 bytes of the SHA-256 of `--run-id`, in lower-case hex. A name S3's naming
/// rules forbid (the `~`), so no conforming endpoint holds a bucket by it, and per run id, so two
/// runs with different ids probe different names. It is never `--bucket` ([`run`] refuses that).
pub fn probe_bucket(run_id: &str) -> String {
    let digest: [u8; 32] = Sha256::digest(run_id.as_bytes()).into();
    let mut name = String::from(PROBE_BUCKET_STEM);
    for byte in &digest[..8] {
        // Writing to a `String` cannot fail.
        let _ = write!(name, "{byte:02x}");
    }
    name
}

/// Run `smoke` for `config`, whose echo `out` already holds: the report to `out`, the one-line
/// outcome to `err`, and the exit status.
///
/// Refused before any connection: a `--workers` other than one (INCONCLUSIVE), a `--bucket`
/// that is [`probe_bucket`]'s name (usage), a `--run-id` under which a key the run writes would
/// be longer than the 1,024 bytes S3 allows a key (usage), a `--server-version` that selects no
/// profile (INCONCLUSIVE). The requests run on a current-thread runtime of their own, on a
/// thread of their own, so this may be called from any context and blocks until the run ends.
pub fn run(config: &ResolvedConfig, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    let args = &config.args;
    if args.worker_count != WORKERS {
        let _ = writeln!(
            err,
            "wyrd-validate: `smoke` runs one worker, and `--workers` is {}; worker pools are \
             #749. No request was sent and nothing was validated — INCONCLUSIVE",
            args.workers
        );
        return EXIT_INCONCLUSIVE;
    }
    let probe = probe_bucket(&args.run_id);
    if args.bucket == probe {
        let _ = writeln!(
            err,
            "wyrd-validate: `--bucket` {:?} is the name this run's CreateBucket and DeleteBucket \
             probes use (derived from `--run-id`), so a probe would name the bucket under test. \
             Nothing was sent; choose another `--bucket` or `--run-id`",
            args.bucket
        );
        return EXIT_USAGE;
    }
    let longest = longest_key(&args.run_id);
    if longest > LONGEST_KEY {
        let _ = writeln!(
            err,
            "wyrd-validate: under `--run-id` of {} bytes, the longest key this run writes takes \
             {longest} bytes, past the {LONGEST_KEY} S3 allows a key. Nothing was sent; choose \
             a shorter `--run-id`",
            args.run_id.len()
        );
        return EXIT_USAGE;
    }
    let given = match &args.server_version {
        None => None,
        Some(version) => match matrix::select_reported(matrix::PROFILES, version) {
            Ok(profile) => Some(Selected {
                version: version.clone(),
                source: Source::Given,
                profile,
            }),
            Err(why) => {
                let _ = writeln!(
                    err,
                    "wyrd-validate: `--server-version` {version}: {why}, so no profile of the \
                     capability matrix says what that release must answer. No request was sent \
                     and nothing was validated — INCONCLUSIVE"
                );
                return EXIT_INCONCLUSIVE;
            }
        },
    };
    let sizes = match config.tuning.size_classes() {
        Ok(classes) => classes
            .into_iter()
            .map(|class| class.size)
            .filter(|size| *size <= LARGEST_OBJECT)
            .collect(),
        Err(e) => {
            let _ = writeln!(err, "wyrd-validate: {e}");
            return EXIT_USAGE;
        }
    };
    let plan = Plan {
        config: config.clone(),
        probe,
        given,
        sizes,
        duration: Duration::from_secs(args.duration_seconds),
    };
    match on_own_thread(move || go(plan)) {
        Ok(report) => report.write(out, err),
        Err(why) => {
            let _ = writeln!(
                err,
                "wyrd-validate: {why}; keys this run wrote under {:?} may be left in place — \
                 INCONCLUSIVE",
                format!("{}/", args.run_id)
            );
            EXIT_INCONCLUSIVE
        }
    }
}

/// Run the future `start` makes on a current-thread runtime of its own, on a thread of its own,
/// and hand back what it gives. Every wait inside the run is bounded by the client's deadlines
/// ([`crate::s3::Deadlines`]) and the sweeps by `--duration`, so the join is too.
///
/// The runtime is shut down without waiting for what it left behind, as a PUT's is
/// (`crate::s3`, `on_own_runtime`). The connector resolves a host name on the runtime's
/// blocking pool (`tokio`'s `TcpStream::connect` calls `getaddrinfo` there), and the connect
/// deadline ends the wait for that lookup, not the lookup. Dropping the runtime would wait for
/// it: a resolver that stalls would hold the report back past the deadline that had already
/// expired, for as long as it stalls. The lookup thread is left to end on its own; nothing it
/// returns is read.
fn on_own_thread<F>(start: impl FnOnce() -> F + Send + 'static) -> Result<F::Output, String>
where
    F: std::future::Future,
    F::Output: Send + 'static,
{
    std::thread::Builder::new()
        .name("wyrd-validate-smoke".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("cannot start the run's runtime: {e}"))?;
            let outcome = runtime.block_on(start());
            runtime.shutdown_background();
            Ok(outcome)
        })
        .map_err(|e| format!("cannot start the run's thread: {e}"))?
        .join()
        .map_err(|_| "the run's thread panicked".to_owned())?
}

/// What [`run`] hands the run's thread.
struct Plan {
    config: ResolvedConfig,
    probe: String,
    given: Option<Selected>,
    sizes: Vec<u64>,
    duration: Duration,
}

/// Where the release that selected the profile came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Given,
    ServerHeader,
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Given => "given",
            Self::ServerHeader => "from Server header",
        })
    }
}

/// The release the run is judged as, where it came from, and the profile it selects.
#[derive(Debug, Clone)]
struct Selected {
    version: String,
    source: Source,
    profile: &'static Profile,
}

/// The run, from the guards before any write to the last sweep.
async fn go(plan: Plan) -> Report {
    let Plan {
        config,
        probe,
        given,
        sizes,
        duration,
    } = plan;
    let client = S3Client::new(&config);
    let prefix = format!("{}/", config.args.run_id);

    // The occupied-prefix guard (proposal 0017 §15), which also carries the `Server` header.
    let not_established = |cause: &dyn fmt::Display| {
        format!(
            "the run could not establish that the run prefix {prefix:?} holds nothing, so it \
             wrote nothing: the listing of the prefix had {cause}"
        )
    };
    let page = client.list_objects_v2_page(&prefix, 1, None, None).await;
    let head = match &page {
        Ok((listing, _)) => listing.pages.first(),
        Err(NoResult::Answered(answer)) => Some(&answer.head),
        Err(cause @ NoResult::NoAnswer(_)) => {
            return Report::not_started(given, not_established(cause))
        }
    };
    // An answer that puts the invocation at fault, not the endpoint (credentials it refuses, a
    // `--bucket` it does not hold or serves elsewhere) refuses the run as a bad argument would,
    // before the row judges the answer: read first, so the refusal names its cause whether or
    // not the answer carries a `Server` header to select a release by.
    if let Err(NoResult::Answered(answer)) = &page {
        if let Some(cause) = misconfiguration(answer, &config) {
            let selected = given.or_else(|| from_server_header(head).ok());
            return Report::refused(
                selected,
                format!(
                    "the listing of the run prefix {prefix:?} before any write answered \
                     {answer}: {cause}. The run wrote nothing"
                ),
            );
        }
    }
    let selected = match given {
        Some(selected) => selected,
        None => match from_server_header(head) {
            Ok(selected) => selected,
            Err(why) => return Report::not_started(None, why),
        },
    };
    // The guard's answer is a `ListObjectsV2` answer, judged by that row before anything else is
    // sent: one the row calls fatal (a status other than the one it defines, a 2xx that holds
    // no listing) ends the run there, FAIL. What the page lists is the occupied-prefix check's
    // below, not the row's: the run has written nothing yet, so a key under the prefix is
    // another writer's, which refuses the run, not a wrong listing. The row is handed what the
    // page listed as what it should list, and so judges the rest of the answer.
    let (answer, listing) = observe::single_page(page);
    let listed = listing
        .as_ref()
        .map_or_else(|_| Vec::new(), |(entries, _)| entries.clone());
    let guard = Exercise::ListObjectsV2 {
        expected: listed,
        answer,
    };
    if let RowResult::Fatal { class, detail } = judged(selected.profile, &guard) {
        return Report::failed(
            selected,
            matrix::Fatal {
                operation: Operation::ListObjectsV2,
                class,
                detail: format!("the listing of the run prefix before any write: {detail}"),
            },
        );
    }
    let (entries, more) = match listing {
        Ok(listing) => listing,
        Err(why) => return Report::not_started(Some(selected), not_established(&why)),
    };
    if let Some(entry) = entries.first() {
        return Report::refused(
            Some(selected),
            format!(
                "the run prefix {prefix:?} already holds {:?}: smoke writes only under a prefix \
                 that holds nothing, and wrote nothing. Choose a `--run-id` no other run or \
                 client writes under",
                entry.key
            ),
        );
    }
    if more {
        return Report::refused(
            Some(selected),
            format!(
                "the listing of the run prefix {prefix:?} says more keys follow: smoke writes \
                 only under a prefix that holds nothing, and wrote nothing. Choose a `--run-id` \
                 no other run or client writes under"
            ),
        );
    }

    // The probe-bucket absence check, before any write.
    let mut bound = config.clone();
    bound.args.bucket.clone_from(&probe);
    let probe_client = S3Client::new(&bound);
    match probe_bucket_absent(&probe_client, &probe).await {
        Ok(()) => {}
        Err(NotAbsent::Unproved(why)) => return Report::not_started(Some(selected), why),
        Err(NotAbsent::Protocol(detail)) => {
            return Report::failed(
                selected,
                matrix::Fatal {
                    operation: Operation::ListObjectsV2,
                    class: matrix::FailureClass::Protocol,
                    detail,
                },
            )
        }
    }

    let mut smoke = Smoke {
        endpoint: Wire {
            client,
            probe_bucket: probe_client,
        },
        seed: config.args.seed.clone(),
        prefix,
        probe,
        sizes,
        profile: selected.profile,
        record: BTreeSet::new(),
        bucket: None,
        witnesses: BTreeMap::new(),
        passes: BTreeMap::new(),
        own: Vec::new(),
        halt: None,
    };
    // Clock: tokio's runtime clock, the monotonic one every deadline of the client sleeps on
    // (`crate::s3::Deadlines`), so the run's length and its requests' deadlines read one source.
    // The binary never pauses it.
    let started = Instant::now();
    let mut sweeps = 0;
    loop {
        sweeps += 1;
        let swept = smoke.sweep(sweeps).await;
        if swept.is_err() || started.elapsed() >= duration {
            break;
        }
    }
    let elapsed = started.elapsed();
    Report {
        selected: Some(selected),
        end: End::Ran(Box::new(smoke.finish(sweeps, elapsed, duration))),
    }
}

/// The release the endpoint's `Server` header names, and the profile it selects. The header
/// must be one field line `wyrd/<version>`; a version the matrix reads as unknown (`unknown`,
/// `+git.unknown[.dirty]`) selects nothing, and neither does none at all.
fn from_server_header(head: Option<&Head>) -> Result<Selected, String> {
    let ask = "pass `--server-version` to say which release the endpoint runs. No write was sent";
    let mut lines = head
        .into_iter()
        .flat_map(|head| head.header_lines("server"));
    let value = match (lines.next(), lines.next()) {
        (Some(value), None) => match std::str::from_utf8(value) {
            Ok(value) => value.to_owned(),
            Err(_) => {
                return Err(format!(
                    "the endpoint's `Server` header is not text ({:?}); {ask}",
                    String::from_utf8_lossy(value)
                ))
            }
        },
        (None, _) => return Err(format!("the endpoint sent no `Server` header; {ask}")),
        (Some(_), Some(_)) => {
            return Err(format!(
                "the endpoint sent more than one `Server` header; {ask}"
            ))
        }
    };
    let Some(version) = value.strip_prefix("wyrd/") else {
        return Err(format!(
            "the endpoint's `Server: {value}` names no Wyrd release; {ask}"
        ));
    };
    match matrix::select_reported(matrix::PROFILES, version) {
        Ok(profile) => Ok(Selected {
            version: version.to_owned(),
            source: Source::ServerHeader,
            profile,
        }),
        Err(why @ (matrix::NoProfile::Unknown | matrix::NoProfile::Unparsable(_))) => Err(format!(
            "the endpoint's `Server: {value}` selects no profile ({why}); {ask}"
        )),
        Err(why) => Err(format!(
            "the endpoint reports release {version} (from Server header), and {why}: no profile \
             of the capability matrix says what that release must answer. No write was sent"
        )),
    }
}

/// Why the listing of the run prefix before any write puts the invocation at fault, when it
/// does: an `<Error>` at a 4xx whose code says the credentials were refused (`AccessDenied`,
/// `InvalidAccessKeyId`, `SignatureDoesNotMatch`), that the request was signed for a region the
/// endpoint does not serve (`AuthorizationHeaderMalformed`, as Wyrd's gateway answers a
/// credential scope whose region is not its own), that `--bucket` names no bucket
/// (`NoSuchBucket`), or that the bucket is served by another endpoint or region
/// (`PermanentRedirect`, at a 4xx or at the `301` S3 gives it). Such a run is refused
/// ([`EXIT_USAGE`]), as a bad argument is, with nothing written. Every other answer that is not
/// the row's (a 2xx other than `200`, a 5xx, a 4xx under any other code, `RequestTimeTooSkewed`
/// included: #745 owns the authentication vectors) is the endpoint's to answer for, and the row
/// judges it. Named by the likely cause, the secret never among them.
fn misconfiguration(answer: &Answer, config: &ResolvedConfig) -> Option<String> {
    let Outcome::Error {
        code: ErrorCode::Code(code),
        ..
    } = &answer.outcome
    else {
        return None;
    };
    let status = answer.head.status;
    let client_error = (400..=499).contains(&status);
    let redirect = status == 301 && code == "PermanentRedirect";
    if !(client_error || redirect) {
        return None;
    }
    let credentials = &config.credentials;
    let (id, source) = (credentials.access_key_id(), credentials.source());
    let bucket = &config.args.bucket;
    let cause = match code.as_str() {
        "AccessDenied" => format!(
            "the endpoint denies the access key id {id} ({source}) a listing of `--bucket` \
             {bucket:?}; the likely cause is a credential pair without access to that bucket"
        ),
        "InvalidAccessKeyId" => format!(
            "the endpoint knows no access key id {id}; the likely cause is a wrong {}",
            source.id_var()
        ),
        "SignatureDoesNotMatch" => format!(
            "the endpoint rejects the signature of the access key id {id}; the likely cause is \
             a wrong {} for it, or a `--region` its credential scope does not name",
            source.secret_var()
        ),
        "AuthorizationHeaderMalformed" => format!(
            "the endpoint rejects the credential scope the access key id {id} signed under; the \
             likely cause is a `--region` {region:?} the endpoint does not serve",
            region = config.args.region
        ),
        "NoSuchBucket" => format!(
            "the endpoint holds no bucket {bucket:?}; the likely cause is a wrong `--bucket`"
        ),
        "PermanentRedirect" => format!(
            "the endpoint says the bucket {bucket:?} is served elsewhere; the likely cause is a \
             wrong `--endpoint` or `--region` for it"
        ),
        _ => return None,
    };
    Some(cause)
}

/// What a listing of the probe bucket showed about whether a bucket by that name exists
/// ([`probe_bucket_check`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProbeBucket {
    /// `404 NoSuchBucket`, as Wyrd answers a name with no record. Nothing else: `400
    /// InvalidBucketName` proves only that the listing refused the name, not that no bucket by
    /// it exists for the operations the probes send.
    Absent,
    /// A listing: a bucket by that name exists.
    Exists(String),
    /// An answer that is not the defined one (proposal 0017 §7): a 5xx, whatever its body, or a
    /// 2xx other than `200`, or a `200` whose body is not one listing page, ill-framed included,
    /// and not merely cut short. It says nothing of whether the bucket exists.
    Protocol(String),
    /// Anything else: no answer, a reply that is no response, or an answer that neither lists nor
    /// refuses the name as one with no bucket. A bucket by that name may exist.
    Unproved(String),
}

/// What `page`, a one-key listing of the probe bucket `probe`, shows about it.
fn probe_bucket_check(
    probe: &str,
    page: Result<(crate::s3::Listing, Option<String>), NoResult>,
) -> ProbeBucket {
    let answer = match page {
        Err(NoResult::Answered(answer)) => answer,
        Ok((listing, _)) => {
            let status = listing.pages.first().map_or(0, |head| head.status);
            return ProbeBucket::Exists(format!(
                "a listing of the probe bucket {probe:?} answered HTTP {status} with a listing"
            ));
        }
        Err(NoResult::NoAnswer(e)) => {
            return ProbeBucket::Unproved(format!(
                "a listing of the probe bucket {probe:?} got {} ({e})",
                e.got()
            ))
        }
    };
    let absent = matches!(
        (&answer.head.status, &answer.outcome),
        (
            404,
            Outcome::Error {
                code: ErrorCode::Code(code),
                ..
            },
        ) if code == "NoSuchBucket"
    );
    if absent {
        return ProbeBucket::Absent;
    }
    let status = answer.head.status;
    // A body cut or timed out is unseen past a count, and shows nothing wrong; one whose framing
    // cannot mark its end, carries bytes that are not framing, or runs past its end is an answer
    // no S3 server sends.
    let seen = !matches!(
        answer.outcome,
        Outcome::BodyFailed(
            BodyFailure::Timeout { .. }
                | BodyFailure::Transport { .. }
                | BodyFailure::OverBudget { .. }
        )
    );
    // A 2xx other than the listing's `200` is wrong by its head alone, whatever its body.
    let wrong_success = (201..=299).contains(&status);
    if (500..=599).contains(&status) || wrong_success || (status == 200 && seen) {
        return ProbeBucket::Protocol(format!(
            "a listing of the probe bucket {probe:?} answered {answer}, neither a listing nor \
             a refusal"
        ));
    }
    ProbeBucket::Unproved(format!(
        "a listing of the probe bucket {probe:?} answered {answer}, not 404 NoSuchBucket"
    ))
}

/// Why the probe-bucket check before any write did not let the run go on.
enum NotAbsent {
    /// It proves nothing either way: the run stops INCONCLUSIVE.
    Unproved(String),
    /// Its answer is not the defined one ([`ProbeBucket::Protocol`]): FAIL, `protocol` on the
    /// `ListObjectsV2` it sent.
    Protocol(String),
}

/// Whether a listing of the probe bucket shows no bucket by that name, before any write.
/// Anything but [`ProbeBucket::Absent`] may mean a bucket by that name exists, and the run sends
/// no bucket probe.
async fn probe_bucket_absent(client: &S3Client, probe: &str) -> Result<(), NotAbsent> {
    match probe_bucket_check(probe, client.list_objects_v2_page("", 1, None, None).await) {
        ProbeBucket::Absent => Ok(()),
        ProbeBucket::Exists(why) => Err(NotAbsent::Unproved(format!(
            "{why}: a bucket by that name may exist, so no bucket probe can be sent. No write \
             was sent"
        ))),
        ProbeBucket::Unproved(why) => Err(NotAbsent::Unproved(format!(
            "{why}, so the run cannot show no bucket by that name exists, and no bucket probe \
             can be sent. No write was sent"
        ))),
        ProbeBucket::Protocol(why) => Err(NotAbsent::Protocol(format!(
            "the listing of the probe bucket before any write: {why}. No write was sent"
        ))),
    }
}

/// The run stopped at an exercise that did not pass, or at a key it could not prove absent.
struct Stopped;

/// One step of a sweep: `Err` once the run has stopped.
type Step = Result<(), Stopped>;

/// Which listing a sweep sends: `ListObjectsV2`, or the version 1 `ListObjects`.
#[derive(Debug, Clone, Copy)]
enum ListForm {
    V2,
    V1,
}

/// A sweep's object, written and read back.
struct Written {
    key: String,
    size: u64,
}

/// The requests a sweep sends, each answer observed as the matrix reads it: the lifecycle's one
/// seam to the endpoint. [`S3Client`] is the binary's, over the wire; the seeded simulation in
/// `smoke/sim.rs` answers in memory, with faults it injects by seed, so the record, the stops
/// and the cleanup are driven deterministically through this same [`Smoke`] code.
///
/// Every request goes through [`Smoke::endpoint`], which first shows the endpoint the run's
/// record as it stands ([`Endpoint::witness`]): the simulation checks there that a key is
/// recorded before any request that could create it, and forgotten only after a `HEAD` and a
/// GET proved it gone.
trait Endpoint {
    /// The run's record, as it stands before the next request. Nothing to do on the wire.
    fn witness(&self, _record: &BTreeSet<String>) {}
    /// A PUT of `payload` to `key`: the answer, whether the request body had ended when the
    /// answer's head arrived, and the answer's `ETag`.
    async fn put(&self, key: &str, payload: &Payload) -> (matrix::Answer, bool, Option<String>);
    /// A whole GET of `key`, read no further than one byte past `most`.
    async fn get(&self, key: &str, most: u64) -> matrix::Answer;
    /// A HEAD of `key`.
    async fn head(&self, key: &str) -> matrix::Answer;
    /// A GET of `bytes=first-last` of `key`, read no further than one byte past the span.
    async fn get_range(&self, key: &str, first: u64, last: u64) -> matrix::Answer;
    /// A GET of `key` with `If-None-Match: tag`, read no further than one byte past `most`.
    async fn get_if_none_match(&self, key: &str, tag: &str, most: u64) -> matrix::Answer;
    /// `prefix` listed in `form`, followed page by page as [`observe::Pages`] reads them.
    async fn listing(&self, form: ListForm, prefix: &str, expected: &[Listed]) -> matrix::Answer;
    /// One probe of an operation the profile declares unsupported.
    async fn probe(&self, probe: &Probe) -> matrix::Answer;
    /// The single-object DELETE of `key`.
    async fn delete_one(&self, key: &str) -> matrix::Answer;
    /// The bulk `DeleteObjects` of `keys`.
    async fn delete_many(&self, keys: &[String]) -> matrix::Answer;
    /// A one-key listing of the probe bucket `probe`, read as [`probe_bucket_check`] reads it.
    async fn probe_bucket(&self, probe: &str) -> ProbeBucket;
}

/// The binary's endpoint: the client of `--bucket`, and one of the probe bucket, which only
/// lists it ([`Endpoint::probe_bucket`]).
struct Wire {
    client: S3Client,
    probe_bucket: S3Client,
}

impl Endpoint for Wire {
    async fn put(&self, key: &str, payload: &Payload) -> (matrix::Answer, bool, Option<String>) {
        let pieces = payload
            .pieces()
            .map(|piece| Ok::<_, std::io::Error>(Bytes::from(piece)));
        let source = PutSource::new(payload.size(), stream::iter(pieces));
        let (result, seen) = self.client.put_object_seen(key, source).await;
        let etag = seen
            .head
            .as_ref()
            .and_then(|head| head.header("etag"))
            .map(str::to_owned);
        let (answer, ended) = observe::put(result, &seen);
        (answer, ended, etag)
    }

    async fn get(&self, key: &str, most: u64) -> matrix::Answer {
        observe::fetched(self.client.get_object_fetched(key).await, most).await
    }

    async fn head(&self, key: &str) -> matrix::Answer {
        observe::answered(self.client.head_object(key).await)
    }

    async fn get_range(&self, key: &str, first: u64, last: u64) -> matrix::Answer {
        observe::fetched(
            self.client.get_object_range(key, first, last).await,
            last - first + 1,
        )
        .await
    }

    async fn get_if_none_match(&self, key: &str, tag: &str, most: u64) -> matrix::Answer {
        observe::fetched(self.client.get_object_if_none_match(key, tag).await, most).await
    }

    /// One page at a time: each page is looked at before the next is asked for
    /// ([`observe::Pages`]), so a page that already ends the listing (a status other than
    /// `200`, no listing in it, a key that sorts before one an earlier page listed, or entries
    /// that already disagree with `expected`: a key not written, one of another size, one listed
    /// twice) is its answer, no further page is asked for, and no later page can lose what it
    /// showed.
    async fn listing(&self, form: ListForm, prefix: &str, expected: &[Listed]) -> matrix::Answer {
        let mut pages = observe::Pages::new(expected.to_vec());
        let mut from = None;
        loop {
            let page = match form {
                ListForm::V2 => {
                    self.client
                        .list_objects_v2_page(prefix, LISTING_PAGE, from.take(), pages.last_key())
                        .await
                }
                ListForm::V1 => {
                    self.client
                        .list_objects_v1_page(prefix, LISTING_PAGE, from.take(), pages.last_key())
                        .await
                }
            };
            match pages.add(page) {
                observe::Paged::Next(next) => from = Some(next),
                observe::Paged::Answer(answer) => return answer,
            }
        }
    }

    async fn probe(&self, probe: &Probe) -> matrix::Answer {
        observe::answered(self.client.probe(probe).await)
    }

    async fn delete_one(&self, key: &str) -> matrix::Answer {
        let (result, seen) = self.client.delete_object_seen(key).await;
        observe::deleted(result, &seen)
    }

    async fn delete_many(&self, keys: &[String]) -> matrix::Answer {
        observe::delete_result(self.client.delete_objects(keys).await)
    }

    async fn probe_bucket(&self, probe: &str) -> ProbeBucket {
        probe_bucket_check(
            probe,
            self.probe_bucket
                .list_objects_v2_page("", 1, None, None)
                .await,
        )
    }
}

/// A run in progress: its endpoint, its record, and what its exercises showed.
struct Smoke<E> {
    endpoint: E,
    seed: String,
    prefix: String,
    probe: String,
    sizes: Vec<u64>,
    profile: &'static Profile,
    /// Every key the run may have written and has not proved absent (module docs).
    record: BTreeSet<String>,
    /// The probe bucket, from before the `CreateBucket` probe that could create it until a
    /// listing of it after that probe shows no bucket by its name
    /// ([`Smoke::probe_bucket_still_absent`]); kept, it is reported as left in place.
    bucket: Option<String>,
    /// One exercise per operation, which is all the run's verdict reads ([`Smoke::judge`]):
    /// the one that stopped the run, else the first that passed. Every other exercise is
    /// dropped once judged, so what the run holds does not grow with `--duration`.
    witnesses: BTreeMap<Operation, Exercise>,
    /// Passing exercises per operation, for the report.
    passes: BTreeMap<Operation, usize>,
    /// Fatal facts the run found beside the matrix's rows: a key a refused probe named that a
    /// `HEAD` then found.
    own: Vec<matrix::Fatal>,
    /// Why the run stopped, when no exercise's result says it.
    halt: Option<String>,
}

impl<E: Endpoint> Smoke<E> {
    /// The endpoint, for the next request, shown the record as it stands ([`Endpoint::witness`]).
    fn endpoint(&self) -> &E {
        self.endpoint.witness(&self.record);
        &self.endpoint
    }

    /// One sweep, under `<run-id>/s<sweep>/`: each size written, read whole, `HEAD`, read by
    /// range and by both conditions; both listings of the run prefix; every unsupported
    /// operation probed; then the sweep's keys deleted, one alone and the rest in bulk, each
    /// delete followed by a `HEAD` of each key it named, one at a time ([`Smoke::followed`]).
    async fn sweep(&mut self, sweep: u64) -> Step {
        let dir = format!("{}s{sweep}/", self.prefix);
        let mut written = Vec::new();
        for size in self.sizes.clone() {
            written.push(self.object(&dir, size).await?);
        }
        let expected: Vec<Listed> = written
            .iter()
            .map(|object| Listed {
                key: object.key.clone(),
                size: object.size,
            })
            .collect();
        let answer = self.listing(ListForm::V2, &expected).await;
        self.judge(Exercise::ListObjectsV2 {
            expected: expected.clone(),
            answer,
        })?;
        let answer = self.listing(ListForm::V1, &expected).await;
        self.judge(Exercise::ListObjects { expected, answer })?;
        // While the sweep's objects exist: CopyObject names the largest as its source.
        if let Some(source) = written.last() {
            let source = source.key.clone();
            self.probes(&dir, &source).await?;
        }
        let mut keys = written.into_iter().map(|object| object.key);
        if let Some(first) = keys.next() {
            self.delete_one(first).await?;
        }
        let rest: Vec<String> = keys.collect();
        if !rest.is_empty() {
            self.delete_many(rest).await?;
        }
        Ok(())
    }

    /// The run prefix listed in `form`, [`LISTING_PAGE`] keys a page, followed one page at a
    /// time ([`Endpoint::listing`]).
    async fn listing(&self, form: ListForm, expected: &[Listed]) -> matrix::Answer {
        self.endpoint().listing(form, &self.prefix, expected).await
    }

    /// Write one object of `size` bytes (#744's payload for its key, generation 1) and read it
    /// back every way the matrix's read rows cover.
    async fn object(&mut self, dir: &str, size: u64) -> Result<Written, Stopped> {
        let key = format!("{dir}{size}");
        let payload = Payload::new(&self.seed, &key, size, 1);
        let object: Vec<u8> = payload.pieces().flatten().collect();
        // Proved absent, then recorded, before the request that could create it.
        self.claim(&key).await?;
        let (answer, ended, etag) = self.endpoint().put(&key, &payload).await;
        self.judge(Exercise::PutObject {
            answer,
            request_body_ended: ended,
        })?;
        // The row passed, so its answer carried one strong entity-tag: this one.
        let Some(etag) = etag else {
            return Err(self.stop("a PUT passed with no ETag recorded".to_owned()));
        };

        // Each GET is read no further than one byte past what its answer may carry: the object,
        // or the span asked.
        let answer = self.endpoint().get(&key, size).await;
        self.judge(Exercise::GetObject {
            object: object.clone(),
            answer,
        })?;
        let answer = self.endpoint().head(&key).await;
        self.judge(Exercise::HeadObject {
            size,
            etag: etag.clone(),
            answer,
        })?;
        if size > 0 {
            let (first, last) = (size / 4, size / 2);
            let answer = self.endpoint().get_range(&key, first, last).await;
            self.judge(Exercise::GetObjectRanged {
                object: object.clone(),
                first,
                last,
                answer,
            })?;
        }
        let answer = self.endpoint().get_if_none_match(&key, &etag, size).await;
        self.judge(Exercise::GetObjectIfNoneMatchHit {
            sent: etag.clone(),
            etag: etag.clone(),
            object: object.clone(),
            answer,
        })?;
        let other = other_tag(&etag);
        let answer = self.endpoint().get_if_none_match(&key, &other, size).await;
        self.judge(Exercise::GetObjectIfNoneMatchMiss {
            sent: other,
            etag,
            object,
            answer,
        })?;
        Ok(Written { key, size })
    }

    /// Probe every operation the profile declares unsupported. Each key a probe names is claimed
    /// ([`Smoke::claim`]) before the probe and, once every probe is answered, proved absent by a
    /// `HEAD` and a GET.
    async fn probes(&mut self, dir: &str, source: &str) -> Step {
        let mut named = Vec::new();
        for probe in probes(dir, source, &self.probe) {
            let operation = operation_of(&probe);
            // A `supported, not checked` row is not probed: the tool cannot check what the
            // operation does, and could not clean up what it created.
            let unsupported = self
                .profile
                .row(operation)
                .is_some_and(|row| matches!(row.expected, Expected::Unsupported { .. }));
            if !unsupported {
                continue;
            }
            if let Some(key) = probe_key(&probe) {
                self.claim(key).await?;
                named.push((operation, key.to_owned()));
            }
            if let Probe::CreateBucket { bucket } = &probe {
                self.bucket = Some(bucket.clone());
            }
            let answer = self.endpoint().probe(&probe).await;
            self.judge(Exercise::Other { operation, answer })?;
            if operation == Operation::CreateBucket {
                self.probe_bucket_still_absent().await?;
            }
        }
        for (operation, key) in named {
            self.probe_key_absent(operation, &key).await?;
        }
        Ok(())
    }

    /// Prove `key` absent by a `HEAD` of it ([`absence`]) and a GET of it ([`Smoke::read_gone`]),
    /// the same two looks that forget a key, then record it, before the request that could create
    /// it. The listing before any write showed the run prefix empty, but a listing can be stale and
    /// still name the scope asked; a point read of each key is a second, independent look, so a key
    /// already there is never overwritten, and never deleted as the run's. Found there (a 2xx), it
    /// is `oracle`, the run's own fatal fact on `HeadObject` or `GetObject`, whichever found it:
    /// under the assumption that no other client writes under the run prefix while the run does
    /// (§15), the listing missed it. A wrong status or a body after the head is `protocol`; no
    /// answer, or a cut, proves nothing either way. Either of those stops the run there, with
    /// nothing sent that could write the key, and the key not recorded: it is not the run's.
    async fn claim(&mut self, key: &str) -> Step {
        let answer = self.endpoint().head(key).await;
        let (mut found, mut operation) = (absence(key, &answer), Operation::HeadObject);
        if matches!(found, Absence::Proved) {
            (found, operation) = (self.read_gone(key).await, Operation::GetObject);
        }
        match found {
            Absence::Proved => {
                self.record.insert(key.to_owned());
                Ok(())
            }
            Absence::Fatal(class, detail) => {
                self.own.push(matrix::Fatal {
                    operation,
                    class,
                    detail: format!(
                        "before the run wrote {key:?}, under a run prefix the listing before any \
                         write showed empty: {detail}"
                    ),
                });
                Err(Stopped)
            }
            Absence::Unproved(why) => Err(self.stop(format!(
                "{why}, before the run wrote {key:?}, which does not prove nothing is there; \
                 the run did not write it"
            ))),
        }
    }

    /// Prove that the refused `CreateBucket` created no bucket, by a listing of the probe bucket
    /// right after it, before any later probe (`DeleteBucket` among them) could hide what it did.
    /// A listing is `oracle`, the run's own fatal fact on `CreateBucket`: the endpoint refused
    /// the create and holds the bucket, which the run leaves in place and names. A 5xx, or a
    /// 2xx whose whole body is not a listing page, is `protocol` there: an answer, and not the
    /// defined one. Anything else but
    /// `404 NoSuchBucket` proves nothing either way, and stops the run there. Each keeps the
    /// bucket recorded, so it is reported as left in place.
    async fn probe_bucket_still_absent(&mut self) -> Step {
        let probe = self.probe.clone();
        match self.endpoint().probe_bucket(&probe).await {
            ProbeBucket::Absent => {
                self.bucket = None;
                Ok(())
            }
            ProbeBucket::Exists(why) => {
                self.own.push(matrix::Fatal {
                    operation: Operation::CreateBucket,
                    class: matrix::FailureClass::Oracle,
                    detail: format!(
                        "the bucket the refused CreateBucket probe named: {why}, so the bucket \
                         exists"
                    ),
                });
                Err(Stopped)
            }
            ProbeBucket::Protocol(why) => {
                self.own.push(matrix::Fatal {
                    operation: Operation::CreateBucket,
                    class: matrix::FailureClass::Protocol,
                    detail: format!(
                        "the listing of the probe bucket after the refused CreateBucket probe: \
                         {why}"
                    ),
                });
                Err(Stopped)
            }
            ProbeBucket::Unproved(why) => Err(self.stop(format!(
                "{why}, after the refused CreateBucket probe, which does not prove it created no \
                 bucket"
            ))),
        }
    }

    /// Prove absent the key a refused probe of `operation` named, by a `HEAD` of it, judged by
    /// the run's one absence check ([`absence`]), then a GET of it ([`Smoke::read_gone`]).
    /// Proved, the key is forgotten. A fatal fact is the run's own, on `operation`: a 2xx means
    /// something wrote the key although its probe was refused (`oracle`), and a wrong status or
    /// a body is `protocol`, the class a delete's follow-up gets for the same answer. No answer, a
    /// reply that is no response, or a cut before any byte, proves nothing either way. Either of
    /// those stops the run there, and the key stays recorded.
    async fn probe_key_absent(&mut self, operation: Operation, key: &str) -> Step {
        let answer = self.endpoint().head(key).await;
        let mut found = absence(key, &answer);
        if matches!(found, Absence::Proved) {
            found = self.read_gone(key).await;
        }
        match found {
            Absence::Proved => {
                self.record.remove(key);
                Ok(())
            }
            Absence::Fatal(class, detail) => {
                self.own.push(matrix::Fatal {
                    operation,
                    class,
                    detail: format!("the key the refused {operation:?} probe named: {detail}"),
                });
                Err(Stopped)
            }
            Absence::Unproved(why) => Err(self.stop(format!(
                "{why}, the key the {operation:?} probe named, which does not prove it absent"
            ))),
        }
    }

    /// A GET of `key`, sent right after a `HEAD` of it answered `404` with no body: the read a
    /// key that is gone must refuse too ([`read_absence`]), so one path that still serves it (a
    /// stale cache, say) is not missed behind the other.
    async fn read_gone(&mut self, key: &str) -> Absence {
        // Nothing should arrive, so nothing of a body is kept: a 2xx is a fact whatever it holds.
        let answer = self.endpoint().get(key, 0).await;
        read_absence(key, &answer)
    }

    /// The single-object DELETE of `key`, then its follow-up ([`Smoke::followed`]).
    async fn delete_one(&mut self, key: String) -> Step {
        let answer = self.endpoint().delete_one(&key).await;
        let keys = [key];
        self.followed(Operation::DeleteObject, &keys, |follow_ups| {
            Exercise::DeleteObject {
                key: keys[0].clone(),
                answer: answer.clone(),
                follow_ups,
            }
        })
        .await
    }

    /// The bulk `DeleteObjects` of `keys`, then their follow-ups ([`Smoke::followed`]). The
    /// `<DeleteResult>` forgets nothing.
    async fn delete_many(&mut self, keys: Vec<String>) -> Step {
        let answer = self.endpoint().delete_many(&keys).await;
        self.followed(Operation::DeleteObjects, &keys, |follow_ups| {
            Exercise::DeleteObjects {
                keys: keys.clone(),
                answer: answer.clone(),
                follow_ups,
            }
        })
        .await
    }

    /// A delete of `keys` that has answered, as the exercise `delete` makes of its follow-ups.
    /// Its own answer is judged first, with no follow-up: if that already ends the run (a fatal
    /// fact, or no response at all), no `HEAD` is sent. Otherwise one `HEAD` of each key, in
    /// order, each sent only after the one before proved its key absent: its `HEAD` by
    /// [`absence`], then a GET of it by [`read_absence`], which together alone forget a key;
    /// then the delete is judged with every follow-up sent. A GET that does not prove its key
    /// gone ends the run there, the run's own fatal fact on `operation` or no answer.
    async fn followed(
        &mut self,
        operation: Operation,
        keys: &[String],
        delete: impl Fn(Vec<(String, matrix::Answer)>) -> Exercise,
    ) -> Step {
        let alone = delete(Vec::new());
        if self.ends_the_run(&alone) {
            return self.judge(alone);
        }
        drop(alone);
        let mut follow_ups = Vec::with_capacity(keys.len());
        for key in keys {
            let answer = self.endpoint().head(key).await;
            let absent = matches!(absence(key, &answer), Absence::Proved);
            follow_ups.push((key.clone(), answer));
            if !absent {
                break;
            }
            match self.read_gone(key).await {
                Absence::Proved => {
                    self.record.remove(key);
                }
                Absence::Fatal(class, detail) => {
                    self.own.push(matrix::Fatal {
                        operation,
                        class,
                        detail: format!("a key the {operation:?} deleted: {detail}"),
                    });
                    return Err(Stopped);
                }
                Absence::Unproved(why) => {
                    return Err(self.stop(format!(
                        "{why}, a key the {operation:?} deleted, which does not prove it gone"
                    )))
                }
            }
        }
        self.judge(delete(follow_ups))
    }

    /// The result `exercise` has by its row.
    fn result_of(&self, exercise: &Exercise) -> RowResult {
        judged(self.profile, exercise)
    }

    /// Whether a delete's own answer, judged with no follow-up yet, already ends the run: a
    /// fatal fact, no answer, or a reply that is no response. The missing follow-ups only leave
    /// the row unproved, so those three are what the answer itself shows.
    fn ends_the_run(&self, delete: &Exercise) -> bool {
        matches!(
            self.result_of(delete),
            RowResult::Fatal { .. } | RowResult::NoAnswer { .. } | RowResult::UnusableReply { .. }
        )
    }

    /// Judge `exercise` by its row and go on only if it passed (or its row is one the tool does
    /// not check). A pass adds to its row's count; the exercise is kept only as its row's
    /// witness ([`Smoke::witnesses`]), so a later pass of a row already witnessed is dropped
    /// here, with whatever object bytes it carried.
    fn judge(&mut self, exercise: Exercise) -> Step {
        let operation = exercise.operation();
        let goes_on = match self.result_of(&exercise) {
            RowResult::Pass => {
                *self.passes.entry(operation).or_default() += 1;
                true
            }
            RowResult::NotChecked { .. } => true,
            RowResult::Fatal { .. }
            | RowResult::NoAnswer { .. }
            | RowResult::UnusableReply { .. }
            | RowResult::Unsettled { .. } => false,
        };
        if goes_on {
            self.witnesses.entry(operation).or_insert(exercise);
            Ok(())
        } else {
            // The run stops here, so this is the last exercise judged: its row's verdict is
            // this one's.
            self.witnesses.insert(operation, exercise);
            Err(Stopped)
        }
    }

    /// Stop the run for `why`, which no exercise's result says.
    fn stop(&mut self, why: String) -> Stopped {
        self.halt.get_or_insert(why);
        Stopped
    }

    /// What the sweeps showed. The matrix's verdict reads one exercise per operation, and gives
    /// what it would give on every exercise the run judged: each of those but the last went on
    /// (it passed, or its row is not checked), and a row's further passes add nothing to a
    /// verdict that proves a row whose every exercise passed ([`matrix::verdict`]).
    fn finish(self, sweeps: u64, elapsed: Duration, duration: Duration) -> Ran {
        let witnesses: Vec<Exercise> = self.witnesses.into_values().collect();
        Ran {
            verdict: matrix::verdict(self.profile, &witnesses),
            sweeps,
            elapsed,
            duration,
            passes: self.passes,
            own: self.own,
            halt: self.halt,
            left: self.record,
            bucket_left: self.bucket,
            sizes: self.sizes,
        }
    }
}

/// The result `exercise` has by `profile`'s row for it; a profile with no such row leaves it
/// unsettled.
fn judged(profile: &Profile, exercise: &Exercise) -> RowResult {
    let operation = exercise.operation();
    match profile.row(operation) {
        Some(row) => matrix::classify(row, exercise),
        None => RowResult::Unsettled {
            why: format!(
                "the {} profile declares no {operation:?} row",
                profile.name()
            ),
        },
    }
}

/// What a `HEAD` of a key the run wants gone showed ([`absence`]).
#[derive(Debug)]
enum Absence {
    /// `404` with no body: the key is absent, and the run forgets it.
    Proved,
    /// A fact that proves the answer wrong: a 2xx is `oracle` (the key exists), any other
    /// status but `404`, or a body after the head, is `protocol`.
    Fatal(matrix::FailureClass, String),
    /// Nothing either way: no answer, a reply that is no response, or a `404` cut off before any
    /// of its body arrived.
    Unproved(String),
}

/// What `answer`, to a `HEAD` of `key`, shows about whether the key is absent: the run's one
/// absence check, after a delete and after a probe alike, and the only answer it forgets a key
/// on is [`Absence::Proved`]. It reads the answer as the matrix reads a delete's follow-up
/// `HEAD` of a key the delete named (`crate::matrix`'s `follow_up`, which `matrix.rs` keeps
/// private): the status, `404` defined, a 2xx `oracle` and any other `protocol`; then the body,
/// none defined, any byte of one (before a cut or not), or one that is not empty and whole,
/// `protocol`, and a cut before any byte unproved. So a key the run forgets is one whose
/// follow-up the matrix passes, and a probe key's `HEAD` gets the class a delete's follow-up
/// gets for the same answer. After a delete the matrix still judges the follow-ups itself, with
/// the delete; this only decides what is forgotten and whether another `HEAD` is sent.
fn absence(key: &str, answer: &matrix::Answer) -> Absence {
    let response = match answer {
        matrix::Answer::NoAnswer { why } => {
            return Absence::Unproved(format!("the HEAD of {key:?} got no answer ({why})"))
        }
        matrix::Answer::UnusableReply { why } => {
            return Absence::Unproved(format!("the HEAD of {key:?} got an unusable reply ({why})"))
        }
        matrix::Answer::Response(response) => response,
    };
    let got = response.status;
    if (200..=299).contains(&got) {
        return Absence::Fatal(
            matrix::FailureClass::Oracle,
            format!("{key:?} answered {got} to a HEAD: the key exists"),
        );
    }
    if got != 404 {
        return Absence::Fatal(
            matrix::FailureClass::Protocol,
            format!("the HEAD of {key:?} answered {got}; a HEAD of a key that is gone answers 404"),
        );
    }
    let body = match &response.body {
        Body::Empty => return Absence::Proved,
        Body::Bytes(bytes) if bytes.is_empty() => return Absence::Proved,
        Body::Cut { arrived, why } if arrived_none(arrived) => {
            return Absence::Unproved(format!(
                "the HEAD of {key:?} answered 404 and was cut off after the head: {why}"
            ))
        }
        Body::Bytes(_) | Body::Cut { .. } => "bytes after the head".to_owned(),
        Body::Unreadable { why } => format!("a body that is not empty and whole: {why}"),
        Body::Listing(_) | Body::DeleteResult(_) => "a document".to_owned(),
    };
    Absence::Fatal(
        matrix::FailureClass::Protocol,
        format!("the HEAD of {key:?} answered 404 with {body}; a HEAD answers with no body"),
    )
}

/// Whether a GET of `key`, sent after a `HEAD` of it answered `404` with no body, proves the key
/// gone too: `404` with S3's `NoSuchKey` `<Error>`, read whole. A 2xx serves a key the `HEAD`
/// called gone (`oracle`); another status, another code, or a body that is not one `<Error>`
/// is `protocol`. No answer, a reply that is no response, or a `404` cut before its body ended,
/// proves nothing either way.
fn read_absence(key: &str, answer: &matrix::Answer) -> Absence {
    let response = match answer {
        matrix::Answer::NoAnswer { why } => {
            return Absence::Unproved(format!("the GET of {key:?} got no answer ({why})"))
        }
        matrix::Answer::UnusableReply { why } => {
            return Absence::Unproved(format!("the GET of {key:?} got an unusable reply ({why})"))
        }
        matrix::Answer::Response(response) => response,
    };
    let got = response.status;
    if (200..=299).contains(&got) {
        return Absence::Fatal(
            matrix::FailureClass::Oracle,
            format!(
                "{key:?} answered {got} to a GET after a HEAD of it answered 404: the key is \
                 still served"
            ),
        );
    }
    if got == 404 {
        match (&response.error_code, &response.body) {
            (_, Body::Cut { why, .. }) => {
                return Absence::Unproved(format!(
                    "the GET of {key:?} answered 404 and was cut off: {why}"
                ))
            }
            (Some(ErrorCode::Code(code)), Body::Empty) if code == "NoSuchKey" => {
                return Absence::Proved
            }
            _ => {}
        }
    }
    let code = match &response.error_code {
        Some(ErrorCode::Code(code)) => format!(" {code}"),
        _ => String::new(),
    };
    let body = match &response.body {
        Body::Unreadable { why } => format!(", {why}"),
        _ => String::new(),
    };
    Absence::Fatal(
        matrix::FailureClass::Protocol,
        format!(
            "the GET of {key:?} answered {got}{code}{body}; a GET of a key that is gone answers \
             404 NoSuchKey"
        ),
    )
}

/// Whether nothing arrived before a cut.
fn arrived_none(arrived: &matrix::Arrived) -> bool {
    match arrived {
        matrix::Arrived::Bytes(bytes) => bytes.is_empty(),
        matrix::Arrived::Count(count) => *count == 0,
    }
}

/// A strong entity-tag that is not `etag`: the negative conditional GET's.
fn other_tag(etag: &str) -> String {
    if etag == OTHER_TAG {
        "\"wyrd-validate-smoke-another-tag\"".to_owned()
    } else {
        OTHER_TAG.to_owned()
    }
}

/// One probe of each operation the matrix may declare unsupported, in the order sent: those
/// that name a key name `<dir>probe-<operation>`, `CopyObject` copying from `source`, and the
/// bucket probes that name a bucket name `probe`. The read-only bucket probes name `--bucket`.
fn probes(dir: &str, source: &str, probe: &str) -> Vec<Probe> {
    let key = |operation: &str| format!("{dir}probe-{operation}");
    let upload_id = || UPLOAD_ID.to_owned();
    vec![
        Probe::CopyObject {
            key: key("CopyObject"),
            source_key: copy_source(source),
        },
        Probe::CreateMultipartUpload {
            key: key("CreateMultipartUpload"),
        },
        Probe::UploadPart {
            key: key("UploadPart"),
            upload_id: upload_id(),
        },
        Probe::CompleteMultipartUpload {
            key: key("CompleteMultipartUpload"),
            upload_id: upload_id(),
        },
        Probe::AbortMultipartUpload {
            key: key("AbortMultipartUpload"),
            upload_id: upload_id(),
        },
        Probe::ListParts {
            key: key("ListParts"),
            upload_id: upload_id(),
        },
        Probe::ListMultipartUploads,
        Probe::GetBucketLocation,
        Probe::HeadBucket,
        Probe::ListBuckets,
        Probe::CreateBucket {
            bucket: probe.to_owned(),
        },
        Probe::DeleteBucket {
            bucket: probe.to_owned(),
        },
    ]
}

/// The key a probe names, if it names one.
fn probe_key(probe: &Probe) -> Option<&str> {
    match probe {
        Probe::CopyObject { key, .. }
        | Probe::CreateMultipartUpload { key }
        | Probe::UploadPart { key, .. }
        | Probe::CompleteMultipartUpload { key, .. }
        | Probe::AbortMultipartUpload { key, .. }
        | Probe::ListParts { key, .. } => Some(key),
        Probe::ListMultipartUploads
        | Probe::GetBucketLocation
        | Probe::CreateBucket { .. }
        | Probe::DeleteBucket { .. }
        | Probe::ListBuckets
        | Probe::HeadBucket => None,
    }
}

/// The matrix's row for a probe.
fn operation_of(probe: &Probe) -> Operation {
    match probe {
        Probe::CopyObject { .. } => Operation::CopyObject,
        Probe::CreateMultipartUpload { .. } => Operation::CreateMultipartUpload,
        Probe::UploadPart { .. } => Operation::UploadPart,
        Probe::CompleteMultipartUpload { .. } => Operation::CompleteMultipartUpload,
        Probe::AbortMultipartUpload { .. } => Operation::AbortMultipartUpload,
        Probe::ListParts { .. } => Operation::ListParts,
        Probe::ListMultipartUploads => Operation::ListMultipartUploads,
        Probe::GetBucketLocation => Operation::GetBucketLocation,
        Probe::CreateBucket { .. } => Operation::CreateBucket,
        Probe::DeleteBucket { .. } => Operation::DeleteBucket,
        Probe::ListBuckets => Operation::ListBuckets,
        Probe::HeadBucket => Operation::HeadBucket,
    }
}

/// `key` as the source key of `x-amz-copy-source`, which the client sends as given: every byte
/// but URI's unreserved characters and `/` percent-encoded, in upper-case hex.
fn copy_source(key: &str) -> String {
    let mut encoded = String::with_capacity(key.len());
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            encoded.push(char::from(byte));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// How a run ended, for the report.
struct Report {
    selected: Option<Selected>,
    end: End,
}

enum End {
    /// Refused before any write (the run prefix holds a key; the endpoint refuses the
    /// credentials, or holds no `--bucket`: [`misconfiguration`]): a usage status.
    Refused(String),
    /// Stopped before any write, with nothing validated.
    NotStarted(String),
    /// Stopped before any write by a fatal fact in an answer it got (the occupied-prefix
    /// guard's listing, or the probe-bucket listing's).
    Failed(matrix::Fatal),
    /// The sweeps ran. Boxed: the rest are a line of text.
    Ran(Box<Ran>),
}

/// What the sweeps showed.
struct Ran {
    verdict: RunVerdict,
    sweeps: u64,
    elapsed: Duration,
    duration: Duration,
    passes: BTreeMap<Operation, usize>,
    own: Vec<matrix::Fatal>,
    halt: Option<String>,
    left: BTreeSet<String>,
    /// The probe bucket, when a `CreateBucket` probe was sent and no listing after it showed
    /// that it created no bucket.
    bucket_left: Option<String>,
    /// The object sizes each sweep wrote.
    sizes: Vec<u64>,
}

impl Ran {
    /// The first fatal fact, in the order found. Any one makes the run FAIL (proposal 0017
    /// §7-8).
    fn first_fatal(&self) -> Option<&matrix::Fatal> {
        self.verdict.fatal.first().or(self.own.first())
    }

    /// Why a run with no fatal fact is not PASS, when it is not: the first of something that
    /// stopped it, a row the matrix did not prove, keys not proved deleted, a run shorter than
    /// `--duration`, or a matrix verdict that is not a pass. Such a run is INCONCLUSIVE; with
    /// none of them it is PASS.
    fn shortfall(&self) -> Option<String> {
        if let Some(halt) = &self.halt {
            return Some(halt.clone());
        }
        if let Some((operation, why)) = self.verdict.unproved.first() {
            return Some(format!("{operation:?} not proved: {}", unproved(why)));
        }
        if let Some(bucket) = &self.bucket_left {
            return Some(format!(
                "the bucket {bucket:?} the CreateBucket probe named was not proved absent"
            ));
        }
        if !self.left.is_empty() {
            return Some(format!(
                "{} keys this run wrote were not proved deleted",
                self.left.len()
            ));
        }
        if self.elapsed < self.duration {
            return Some(format!(
                "the run lasted {:.3} s of the {} s asked",
                self.elapsed.as_secs_f64(),
                self.duration.as_secs()
            ));
        }
        if self.verdict.outcome != matrix::Outcome::Pass {
            return Some("the matrix proved no row".to_owned());
        }
        None
    }
}

/// A fatal fact as the report states it: its class, its operation, and what showed it.
fn fact(fatal: &matrix::Fatal) -> String {
    format!("{} on {:?}: {}", fatal.class, fatal.operation, fatal.detail)
}

fn unproved(why: &Unproved) -> String {
    match why {
        Unproved::NotExercised => "not exercised".to_owned(),
        Unproved::NoAnswer { why } => format!("no answer: {why}"),
        Unproved::UnusableReply { why } | Unproved::Unsettled { why } => why.clone(),
        Unproved::Undeclared => "exercised, but the profile declares no row for it".to_owned(),
    }
}

impl Report {
    fn refused(selected: Option<Selected>, why: String) -> Self {
        Self {
            selected,
            end: End::Refused(why),
        }
    }

    fn not_started(selected: Option<Selected>, why: String) -> Self {
        Self {
            selected,
            end: End::NotStarted(why),
        }
    }

    fn failed(selected: Selected, fatal: matrix::Fatal) -> Self {
        Self {
            selected: Some(selected),
            end: End::Failed(fatal),
        }
    }

    /// Write the report to `out` and the outcome to `err`; the exit status. A report that
    /// cannot be written is [`EXIT_IO`]: the run's result did not reach its reader.
    fn write(&self, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
        let mut text = String::from("wyrd-validate: smoke\n");
        if let Some(selected) = &self.selected {
            let _ = writeln!(
                text,
                "  server-version = {} ({})",
                selected.version, selected.source
            );
            let _ = writeln!(text, "  profile = {}", selected.profile.name());
        }
        let (status, outcome) = match &self.end {
            End::Refused(why) => {
                text.push_str("  written: nothing (refused before any write)\n");
                (EXIT_USAGE, format!("refused: {why}"))
            }
            End::NotStarted(why) => {
                text.push_str("  written: nothing (stopped before any write)\n");
                (EXIT_INCONCLUSIVE, format!("INCONCLUSIVE — {why}"))
            }
            End::Failed(fatal) => {
                text.push_str("  written: nothing (stopped before any write)\n");
                let _ = writeln!(text, "  fatal: {}", fact(fatal));
                (EXIT_FAIL, format!("FAIL — {}", fact(fatal)))
            }
            End::Ran(ran) => {
                // `selected` is set for every run that reached its sweeps.
                if let Some(selected) = &self.selected {
                    ran.write(&mut text, selected.profile);
                }
                match (ran.first_fatal(), ran.shortfall()) {
                    (Some(fatal), _) => (EXIT_FAIL, format!("FAIL — {}", fact(fatal))),
                    (None, Some(why)) => (EXIT_INCONCLUSIVE, format!("INCONCLUSIVE — {why}")),
                    (None, None) => (
                        EXIT_OK,
                        format!(
                            "PASS — every row proved over {} sweeps in {:.3} s",
                            ran.sweeps,
                            ran.elapsed.as_secs_f64()
                        ),
                    ),
                }
            }
        };
        let written = out.write_all(text.as_bytes()).and_then(|()| out.flush());
        if let Err(e) = written {
            let _ = writeln!(
                err,
                "wyrd-validate: cannot write the run's report to stdout: {e}; smoke {outcome}"
            );
            return EXIT_IO;
        }
        let _ = writeln!(err, "wyrd-validate: smoke {outcome}");
        status
    }
}

impl Ran {
    /// The run's own lines of the report: the sizes it wrote, how long it ran, each row with
    /// its passes, every fatal fact, every unproved row, and what is left in place.
    fn write(&self, text: &mut String, profile: &Profile) {
        let sizes: Vec<String> = self.sizes.iter().map(u64::to_string).collect();
        let _ = writeln!(
            text,
            "  sizes = {} bytes (the size classes up to 64 KiB; larger ones are #761's)",
            sizes.join(", ")
        );
        let _ = writeln!(text, "  sweeps = {}", self.sweeps);
        let _ = writeln!(text, "  elapsed = {:.3} s", self.elapsed.as_secs_f64());
        for row in profile.rows() {
            let operation = row.operation;
            match row.expected {
                Expected::SupportedNotChecked { .. } => {
                    let _ = writeln!(text, "  row {operation:?} ({}): not covered", row.expected);
                }
                Expected::Required | Expected::Unsupported { .. } => {
                    let passed = self.passes.get(&operation).copied().unwrap_or(0);
                    let _ = writeln!(
                        text,
                        "  row {operation:?} ({}): {passed} passed",
                        row.expected
                    );
                }
            }
        }
        for fatal in self.verdict.fatal.iter().chain(&self.own) {
            let _ = writeln!(text, "  fatal: {}", fact(fatal));
        }
        for (operation, why) in &self.verdict.unproved {
            let _ = writeln!(text, "  unproved: {operation:?}: {}", unproved(why));
        }
        if let Some(halt) = &self.halt {
            let _ = writeln!(text, "  stopped: {halt}");
        }
        if let Some(bucket) = &self.bucket_left {
            let _ = writeln!(
                text,
                "  the bucket below was named by a CreateBucket probe and not proved absent after \
                 it; the run sent nothing more for it, so it is left in place and may exist on \
                 the endpoint\n  left in place: bucket {bucket:?}"
            );
        }
        if self.left.is_empty() {
            text.push_str(
                "  left in place: nothing (every key this run wrote was proved deleted)\n",
            );
        } else {
            text.push_str(
                "  each key below was recorded before the request that could write it and not \
                 proved deleted; the run sent nothing more for it, so it is left in place and \
                 may still be on the endpoint\n",
            );
            for key in &self.left {
                let _ = writeln!(text, "  left in place: {key:?}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    /// The run's thread hands back what the run made while a task is still stalled on its
    /// runtime's blocking pool, where the client's name lookup runs and nothing can interrupt
    /// it. `tests/smoke_loopback.rs` shows the same through the binary, with the C library's
    /// lookup itself stalled, where the host has a C compiler.
    #[test]
    fn the_run_s_thread_does_not_wait_for_a_task_stalled_on_the_blocking_pool() {
        const STALLED: Duration = Duration::from_secs(20);
        // Monotonic, read on this thread around the call.
        let started = Instant::now();
        let outcome = on_own_thread(|| async {
            let (running, is_running) = tokio::sync::oneshot::channel();
            // Detached, as a lookup whose connect deadline has expired is.
            drop(tokio::task::spawn_blocking(move || {
                let _ = running.send(());
                std::thread::sleep(STALLED);
            }));
            // Only a task that has started is one a runtime's drop waits for.
            is_running.await.expect("the blocking task started");
            "the report"
        });
        let took = started.elapsed();
        assert_eq!(outcome, Ok("the report"));
        assert!(
            took < STALLED / 2,
            "the run's thread took {took:?} to hand back its report, held up by a task stalled \
             for {STALLED:?}"
        );
    }
}
