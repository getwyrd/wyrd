//! Issue #939 (743.3): the `smoke` scenario, the capability matrix run against a live endpoint,
//! touching only what it wrote.
//!
//! Every leg runs the **real binary** (`CARGO_BIN_EXE_wyrd-validate`) against a real Wyrd S3
//! gateway served in-process on loopback (redb + `MemCoordination` + a local `FsChunkStore`,
//! the composition `s3_client_roundtrip.rs` uses, with the buckets' markers seeded as
//! `crates/server/tests/s3_list_objects.rs` seeds them), through a **recording relay**: a
//! loopback forwarder that reads each whole request (the client opens one connection per
//! request), records it, and then forwards it and records the gateway's answer, edits that
//! answer on its way back (one byte of a body, one header, its framing), or answers the request
//! itself: once it has read it whole, or, in one leg, on its head alone. The relay's record is
//! the oracle: what reached the wire, and who answered it. One worker and a one-second
//! `--duration`, unless a leg says otherwise.
//!
//! * **(A)** against the gateway as it is: exit 0; the summary names every `required` and
//!   `unsupported` row of `pre-0.1` with at least one pass; the relay saw each unsupported
//!   operation answered by the gateway with the row's declared status and code, and each required
//!   row's wire forms answered by the gateway (a PUT under the run prefix; a whole GET, 200; a
//!   ranged GET, 206, the one-byte object's included; each PUT, and each probe that names a key,
//!   after a HEAD of the key, 404; a GET with `If-None-Match` of the object's `ETag`, 304, and of
//!   another strong tag, 200; a HEAD, 200; a single DELETE with no operation query, 204, then a
//!   HEAD of that key, 404, and a GET of it, 404 `NoSuchKey`; a `POST ?delete`, 200, then the same
//!   of each key it named; both listings of the run prefix, 200), and the same of each key a probe
//!   named, after it. Afterwards nothing is under the run prefix, and every key outside it, in both
//!   of the test's buckets, holds the bytes it held before. A run whose every HEAD answer states
//!   its `Content-Length` as copies of the one length (`0, 0` and `N, N` on a line, or `N` on two
//!   lines), the forms the client frames a body by, passes too.
//! * **(B)** a wrong success fails the run (exit 4, FAIL): the relay answers `CopyObject` 200 with
//!   a `<CopyObjectResult>` (the key it named left in place, nothing sent after it); answers
//!   `GetBucketLocation` with a 200 head and cuts the body; flips one byte of a whole GET's body;
//!   flips one byte of a 206 body; answers the 64 KiB object's whole GET, and its ranged GET,
//!   with a correctly framed 64 MiB body, which the client stops reading one byte past the
//!   object or the span. After a wrong body the run sends nothing more, and every object it
//!   wrote is still on the gateway, as it PUT it, listed as left in place. A sweep listing's
//!   first page answered 201 (`ListObjectsV2` and v1 alike) is `protocol`, and the page after it
//!   is never asked for; a later page answered 203 is `protocol`; a first page that already
//!   lists a key never written (`ListObjectsV2` and v1 alike), a key twice or a key with another
//!   size, or a later page that lists again a key an earlier one did, is `oracle`, and the page
//!   after it, which would be cut off, is never asked for; a listing whose pages never end is
//!   INCONCLUSIVE after the client's page limit. A body the client reads itself (a whole GET's,
//!   of the empty object and of one with bytes; a 206's; a page of either listing), framed
//!   chunked with `zz` where a chunk-size line is due, is `protocol` on its row: bytes that
//!   arrived and are not framing. The same bodies cut by their connection with nothing wrong in
//!   what arrived (half of the declared length, or closed before the first chunk) are
//!   INCONCLUSIVE, never a FAIL. In both, that answer is the last request, and every object the
//!   run PUT is on the gateway as sent and listed.
//! * **(C)** the release: `Server: wyrd/0.0.0+git.<sha>` is used `(from Server header)`;
//!   `--server-version` wins `(given)`; `wyrd/unknown`, `+git.unknown`, `+git.unknown.dirty`
//!   or no `Server` header is INCONCLUSIVE naming `--server-version`, nothing written;
//!   `--server-version banana` is a usage error with no connection; `9.0.0` is INCONCLUSIVE
//!   naming it, nothing written.
//! * **(D)** it touches only what it wrote: an occupied run prefix refuses the run (exit 2, nothing
//!   written, the planted object untouched); a key planted where the run's first object goes,
//!   behind a guard listing the relay answers empty as a stale one would, is found by the `HEAD`
//!   before its write, or by the GET after it where the relay answers that `HEAD` 404 too,
//!   `oracle` on the one that found it, that request the last, nothing written and the key
//!   untouched and not reported as the run's; the run prefix's listing before any write
//!   answered 201 is `protocol` on `ListObjectsV2`, the run's first and last request, nothing
//!   written; credentials the gateway refuses (a wrong secret, `SignatureDoesNotMatch`; an access
//!   key id it does not hold, `InvalidAccessKeyId`) and a `--bucket` it does not hold
//!   (`NoSuchBucket`) and a `--region` it does not serve (`AuthorizationHeaderMalformed`) refuse
//!   the run (exit 2) naming the likely cause, the guard listing its only request, and so do a
//!   relay's `AccessDenied` at 403 and `PermanentRedirect` at 301 to that listing, while
//!   `RequestTimeTooSkewed` at 403, a 500, or `AccessDenied` at 301 stay `protocol`; a bulk delete
//!   acknowledged in full and not done is `oracle` on the first follow-up HEAD, which is the last
//!   request, with the keys left in place and named; a faked delete (bulk or single) whose
//!   follow-up HEAD answers 404 with bytes after its head is `protocol`, the keys still listed,
//!   never "nothing left"; a key a GET still serves after its delete and a HEAD found it gone is
//!   `oracle` on `DeleteObject`, that GET the last request and the key left in place; a probe key's
//!   HEAD answered 200 is `oracle`, and answered 500 or 404 with bytes after its head is
//!   `protocol`, as a delete's follow-up would be, that HEAD the last request and the key listed; a
//!   delete answered 500 gets no follow-up; a `<DeleteResult>` cut after the deadline, with every
//!   key then proved deleted, is INCONCLUSIVE with nothing left; a PUT the gateway took whole and
//!   answered `200` with its `ETag`, whose connection closes before the terminal chunk of a body
//!   that is empty so far, is INCONCLUSIVE, the PUT the last request and its key on the gateway and
//!   listed, while the same answer followed by bytes that are wrong (a chunk-size line that is not
//!   hex, a chunk size past `u64`, one body byte) stays `protocol` on `PutObject`; a PUT the relay
//!   answers `200` on its head alone, the upload unread and never stored, cannot pass (`oracle` on
//!   the `GetObject` that reads it back, or `protocol` on the PUT had the client's source not
//!   ended), and nothing is deleted; a probe-bucket listing after the refused `CreateBucket`
//!   answered with a listing is `oracle` on `CreateBucket`, and answered 503 `protocol`, that
//!   listing the last request and the bucket left in place; the guard listing answered with a
//!   `<CommonPrefixes>` page hiding a key is `protocol`, nothing written; a `--run-id` too long for
//!   a key is refused with no connection, and a continuation token too long for a URI is
//!   INCONCLUSIVE with the keys kept, never a panic; `CreateBucket`, then `DeleteBucket`, answered
//!   2xx by the relay is `unexpected-support`, naming a bucket S3's rules forbid that is not
//!   `--bucket`, every test bucket intact; a `--bucket` equal to the probe name is refused with no
//!   connection; a probe-bucket listing answered 200, `400 InvalidRequest`, `404 NoSuchKey` or `400
//!   InvalidBucketName` stops the run before any write, and only `404 NoSuchBucket` lets it run; a
//!   malformed `ETag` (`*`, `bare-etag`) on PUT and HEAD is `protocol` on `PutObject` and is never
//!   sent back; every conditional GET answered 304 is `protocol` on the non-matching one.
//! * **(E)** scale and arguments: `--duration 2s` passes after at least 2 s; over a 7 s run the
//!   binary's resident set does not grow with the sweeps (Linux); `--workers 3` is INCONCLUSIVE
//!   after the echo with no connection; `--duration 7x`, `+5s` and `s` and `--scenario
//!   endurance` are usage errors with no connection; `s`, `m`, `h` and `d` each echo the right
//!   seconds; with the C library's name lookup stalled for a minute (a preloaded shim, built
//!   with `cc`; Linux with glibc), a run against a host name is INCONCLUSIVE at the 10 s connect
//!   deadline and the binary exits then, not when the lookup returns.
//!
//! A PUT or DELETE answered with a head whose body never comes is not here: the binary's
//! operation deadline, the one that ends such a call, is 15 minutes. `src/smoke/observe.rs`'s
//! unit tests drive that case through the real client with a short deadline. So is a PUT
//! answered while its upload is under way, whose body then stalls: besides the deadline, the
//! binary's uploads (64 KiB at most) are handed to the socket whole before any answer can come
//! back, so the client never sees one of its own as unfinished. Those tests give the client a
//! source that stops half way.
//!
//! RED before #939: the binary resolves its configuration and exits 3 without a request, so
//! every exit-0 and exit-4 assertion fails, as does every assertion on what the relay saw.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Read as _;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_s3::sigv4::Credentials as GatewayCredentials;
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{MetadataStore, WriteBatch};
use wyrd_validate::matrix::{DeclaredCode, Expected, Operation, PRE_0_1};
use wyrd_validate::s3::{ListingError, NoResult, MAX_LISTING_PAGES};
use wyrd_validate::{resolve_config, Deadlines, PutSource, S3Client};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";
/// `--bucket`.
const BUCKET: &str = "validate";
/// A second bucket the test holds an object in, which no run names.
const OTHER_BUCKET: &str = "validate-other";
/// The gateway's chunk size: a realistic one, as `s3_client_roundtrip.rs`'s.
const GATEWAY_CHUNK: usize = 256 * 1024;
/// A build identity the gateway advertises as an untagged build would.
const BUILD: &str = "0.0.0+git.0123abc";

/// The FAIL exit status. `wyrd-validate` declares 0 to 3 already; FAIL is the next.
const EXIT_FAIL: i32 = 4;
const EXIT_OK: i32 = 0;
const EXIT_USAGE: i32 = 2;
const EXIT_INCONCLUSIVE: i32 = 3;

/// The test's own bound on one run of the binary: far past what any leg takes.
const RUN_LIMIT: Duration = Duration::from_secs(180);
/// The test's own bound on one direct call.
const STALL: Duration = Duration::from_secs(30);

/// Keys planted outside every run prefix, with their bytes: in [`BUCKET`] one that shares the
/// run id's text but not its `/` and one elsewhere, and one in [`OTHER_BUCKET`].
fn planted(run_id: &str) -> Vec<(&'static str, String, Vec<u8>)> {
    vec![
        (
            BUCKET,
            "foreign/keep".to_string(),
            b"not the run's".to_vec(),
        ),
        (BUCKET, format!("{run_id}x/neighbour"), vec![7u8; 3000]),
        (OTHER_BUCKET, "held/object".to_string(), vec![9u8; 5000]),
    ]
}

// --- the in-process gateway ----------------------------------------------------------------

/// A Wyrd S3 gateway on an ephemeral loopback port. Field order is drop order: the serving task
/// is aborted before its chunk store's directory is removed.
struct GatewayFixture {
    _tasks: JoinSet<()>,
    addr: SocketAddr,
    _dir: tempfile::TempDir,
}

/// Seed a `bucket:{name}` marker on the store, as `crates/server/tests/s3_list_objects.rs` does.
async fn seed_bucket(meta: &RedbMetadataStore, name: &str) {
    let key = format!("bucket:{name}").into_bytes();
    let value = format!("{{\"name\":\"{name}\",\"created_millis\":0}}").into_bytes();
    meta.commit(WriteBatch::new().put(key, value))
        .await
        .expect("commit bucket marker");
}

/// As `s3_client_roundtrip.rs`'s `start_gateway_with_chunk`, advertising `Server: wyrd/<version>`,
/// with [`BUCKET`] and [`OTHER_BUCKET`] seeded and `run_id`'s [`planted`] objects written.
async fn start_gateway(version: &str, run_id: &str) -> GatewayFixture {
    let meta = RedbMetadataStore::in_memory().expect("redb");
    for bucket in [BUCKET, OTHER_BUCKET] {
        seed_bucket(&meta, bucket).await;
    }
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway = Arc::new(
        Gateway::new(
            meta,
            FsChunkStore::open(dir.path()).expect("fs store"),
            MemCoordination::new(),
        )
        .with_chunk_size(GATEWAY_CHUNK),
    );
    let mut config = S3Config::new(vec![GatewayCredentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }]);
    config.server_version = version.to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = S3Gateway::new(gateway, config);
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        server.serve(listener).await.expect("serve");
    });
    let fixture = GatewayFixture {
        _tasks: tasks,
        addr,
        _dir: dir,
    };
    for (bucket, key, bytes) in planted(run_id) {
        put(&direct(&fixture, bucket), &key, &bytes).await;
    }
    fixture
}

// --- the test's own client, straight to the gateway ----------------------------------------

/// A client for `bucket` on the gateway itself, never through a relay.
fn direct(gateway: &GatewayFixture, bucket: &str) -> S3Client {
    let endpoint = format!("http://{}", gateway.addr);
    let pairs = [
        ("--endpoint", endpoint.as_str()),
        ("--region", REGION),
        ("--bucket", bucket),
        ("--scenario", "smoke"),
        ("--duration", "1m"),
        ("--workers", "1"),
        ("--seed", "939"),
        ("--out", "unused"),
        ("--run-id", "smoke-loopback-test-client"),
        ("--driver-placement", "loopback"),
    ];
    let args: Vec<String> = pairs
        .iter()
        .flat_map(|(flag, value)| [flag.to_string(), value.to_string()])
        .collect();
    let lookup = |name: &str| -> Option<OsString> {
        match name {
            "AWS_ACCESS_KEY_ID" => Some(ACCESS_KEY.into()),
            "AWS_SECRET_ACCESS_KEY" => Some(SECRET_KEY.into()),
            _ => None,
        }
    };
    let config = resolve_config(&args, &lookup).expect("the configuration resolves");
    S3Client::with_deadlines(
        &config,
        Deadlines {
            connect: Duration::from_secs(5),
            operation: Duration::from_secs(60),
            body_idle: Duration::from_secs(10),
            body: Duration::from_secs(60),
        },
    )
}

async fn put(client: &S3Client, key: &str, body: &[u8]) {
    let piece = Bytes::copy_from_slice(body);
    let source = PutSource::new(
        body.len() as u64,
        stream::iter([Ok::<_, std::io::Error>(piece)]),
    );
    timeout(STALL, client.put_object(key, source))
        .await
        .unwrap_or_else(|_| panic!("PUT {key} stalled"))
        .unwrap_or_else(|e| panic!("PUT {key}: {e}"));
}

/// The object at `key`, or `None` when the gateway answers that there is none.
async fn object(client: &S3Client, key: &str) -> Option<Vec<u8>> {
    let mut body = match timeout(STALL, client.get_object(key))
        .await
        .unwrap_or_else(|_| panic!("GET {key} stalled"))
    {
        Ok(body) => body,
        Err(wyrd_validate::S3Error::Service { status: 404, .. }) => return None,
        Err(e) => panic!("GET {key}: {e}"),
    };
    let mut held = Vec::new();
    while let Some(piece) = timeout(STALL, body.next_piece())
        .await
        .unwrap_or_else(|_| panic!("GET {key} body stalled"))
        .unwrap_or_else(|e| panic!("GET {key} body: {e}"))
    {
        held.extend_from_slice(&piece);
    }
    Some(held)
}

/// Every key in `bucket` under `prefix` with its bytes, or `None` when the bucket has no record.
async fn contents(
    gateway: &GatewayFixture,
    bucket: &str,
    prefix: &str,
) -> Option<BTreeMap<String, Vec<u8>>> {
    let client = direct(gateway, bucket);
    let listing = match timeout(STALL, client.list_objects_v2(prefix, 500))
        .await
        .expect("the listing stalled")
    {
        Ok(listing) => listing,
        Err(ListingError::Page {
            cause: NoResult::Answered(answer),
            ..
        }) if answer.head.status == 404 => return None,
        Err(e) => panic!("listing {bucket}: {e}"),
    };
    let mut held = BTreeMap::new();
    for entry in listing.entries {
        let bytes = object(&client, &entry.key)
            .await
            .unwrap_or_else(|| panic!("{bucket}/{} listed and then not found", entry.key));
        held.insert(entry.key, bytes);
    }
    Some(held)
}

/// Every key outside `run_id`'s prefix, in both buckets, with its bytes.
async fn outside_the_run(gateway: &GatewayFixture, run_id: &str) -> BTreeMap<String, Vec<u8>> {
    let prefix = format!("{run_id}/");
    let mut all = BTreeMap::new();
    for bucket in [BUCKET, OTHER_BUCKET] {
        let held = contents(gateway, bucket, "")
            .await
            .unwrap_or_else(|| panic!("bucket {bucket} no longer exists"));
        for (key, bytes) in held {
            if !(bucket == BUCKET && key.starts_with(&prefix)) {
                all.insert(format!("{bucket}/{key}"), bytes);
            }
        }
    }
    all
}

// --- the binary ----------------------------------------------------------------------------

/// What one run of the binary did.
#[derive(Debug)]
struct Ran {
    code: Option<i32>,
    stdout: String,
    stderr: String,
    wall: Duration,
    /// The child's resident set in KiB at each time [`run_watched`] was asked to read it (on
    /// Linux, from `/proc/<pid>/status`); empty for [`run`].
    resident_kib: Vec<u64>,
}

impl Ran {
    fn both(&self) -> String {
        format!("{}\n{}", self.stdout, self.stderr)
    }

    fn expect_code(&self, code: i32, case: &str) {
        assert_eq!(
            self.code,
            Some(code),
            "{case}: exit status\nstdout:\n{}\nstderr:\n{}",
            self.stdout,
            self.stderr
        );
    }

    fn expect_in_output(&self, needle: &str, case: &str) {
        assert!(
            self.both().contains(needle),
            "{case}: {needle:?} not in the output\nstdout:\n{}\nstderr:\n{}",
            self.stdout,
            self.stderr
        );
    }
}

/// The ten required flags for a run against `endpoint` under `run_id`, with `overrides` in place
/// of a flag's value, then `extra` flags appended.
fn argv(
    endpoint: SocketAddr,
    run_id: &str,
    overrides: &[(&str, &str)],
    extra: &[(&str, &str)],
) -> Vec<String> {
    let endpoint = format!("http://{endpoint}");
    let base = [
        ("endpoint", endpoint.as_str()),
        ("region", REGION),
        ("bucket", BUCKET),
        ("scenario", "smoke"),
        ("duration", "1s"),
        ("workers", "1"),
        ("seed", "939"),
        ("out", "unused"),
        ("run-id", run_id),
        ("driver-placement", "loopback"),
    ];
    let mut args = Vec::new();
    for (flag, value) in base {
        let value = overrides
            .iter()
            .find(|(name, _)| *name == flag)
            .map_or(value, |(_, value)| value);
        args.extend([format!("--{flag}"), value.to_string()]);
    }
    for (flag, value) in extra {
        args.extend([format!("--{flag}"), (*value).to_string()]);
    }
    args
}

/// The credential pair the gateway accepts, as the binary's environment carries it.
const CREDENTIALS: (&str, &str) = (ACCESS_KEY, SECRET_KEY);

/// Run the real binary with `args` and only the AWS credential pair in its environment (plus
/// `LLVM_PROFILE_FILE` under a coverage run, as `cli_surface.rs` passes it), bounded by
/// [`RUN_LIMIT`]: past it the child is killed and the test fails.
async fn run(args: Vec<String>) -> Ran {
    run_watched(args, Vec::new(), CREDENTIALS).await
}

/// [`run`] with `credentials` as the pair, for a run the gateway is to refuse.
async fn run_as(args: Vec<String>, credentials: (&str, &str)) -> Ran {
    run_watched(args, Vec::new(), credentials).await
}

/// [`run`], reading the child's resident set at each of `at` (from its start, in order) while
/// it runs; a time it has exited by reads nothing.
async fn run_watched(args: Vec<String>, at: Vec<Duration>, credentials: (&str, &str)) -> Ran {
    run_in(args, at, credentials, Vec::new()).await
}

/// [`run_watched`], with each of `env` added to the child's environment.
async fn run_in(
    args: Vec<String>,
    at: Vec<Duration>,
    credentials: (&str, &str),
    env: Vec<(&'static str, OsString)>,
) -> Ran {
    let (access_key_id, secret_access_key) = (credentials.0.to_owned(), credentials.1.to_owned());
    tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        let mut command = Command::new(env!("CARGO_BIN_EXE_wyrd-validate"));
        command
            .args(&args)
            .env_clear()
            .env("AWS_ACCESS_KEY_ID", access_key_id)
            .env("AWS_SECRET_ACCESS_KEY", secret_access_key)
            .envs(env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let mut child = command.spawn().expect("spawn wyrd-validate");
        let drain = |pipe: Option<Box<dyn std::io::Read + Send>>| {
            std::thread::spawn(move || {
                let mut held = Vec::new();
                if let Some(mut pipe) = pipe {
                    let _ = pipe.read_to_end(&mut held);
                }
                String::from_utf8_lossy(&held).into_owned()
            })
        };
        let stdout = drain(child.stdout.take().map(|p| Box::new(p) as _));
        let stderr = drain(child.stderr.take().map(|p| Box::new(p) as _));
        let mut samples = at.into_iter().peekable();
        let mut resident_kib = Vec::new();
        let status = loop {
            if let Some(status) = child.try_wait().expect("wait for wyrd-validate") {
                break status;
            }
            if samples.next_if(|at| started.elapsed() >= *at).is_some() {
                resident_kib.extend(resident_set_kib(child.id()));
            }
            if started.elapsed() > RUN_LIMIT {
                let _ = child.kill();
                let _ = child.wait();
                panic!("wyrd-validate ran past {RUN_LIMIT:?}: {args:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        Ran {
            code: status.code(),
            stdout: stdout.join().expect("stdout reader"),
            stderr: stderr.join().expect("stderr reader"),
            wall: started.elapsed(),
            resident_kib,
        }
    })
    .await
    .expect("the run's task")
}

/// The resident set of process `pid` in KiB, from the `VmRSS` line of `/proc/<pid>/status`.
fn resident_set_kib(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .and_then(|kib| kib.trim().parse().ok())
}

/// Run `smoke` through `relay` under `run_id`.
async fn smoke(
    relay: &Relay,
    run_id: &str,
    overrides: &[(&str, &str)],
    extra: &[(&str, &str)],
) -> Ran {
    run(argv(relay.addr, run_id, overrides, extra)).await
}

// --- the relay -----------------------------------------------------------------------------

/// One request as the relay read it.
#[derive(Debug, Clone)]
struct Request {
    method: String,
    /// The path, percent-decoded.
    path: String,
    /// Each query parameter, name and value percent-decoded, in order.
    query: Vec<(String, String)>,
    /// Each header line, the name lowercased.
    headers: Vec<(String, String)>,
    /// The body with its framing off (a chunked or an `aws-chunked` one's chunks put together).
    /// For a request the relay answered on its head alone ([`Early`]): the bytes of the body
    /// that had come with the head, as read, framing and all.
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }

    fn param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }

    /// Whether the query carries a parameter beyond `x-id`, which the SDK adds to name the
    /// operation and which no S3 server routes by.
    fn has_operation_query(&self) -> bool {
        self.query.iter().any(|(name, _)| name != "x-id")
    }

    /// The bucket the path names, and the key when it names one.
    fn target(&self) -> (&str, Option<&str>) {
        let trimmed = self.path.trim_start_matches('/');
        match trimmed.split_once('/') {
            Some((bucket, key)) if !key.is_empty() => (bucket, Some(key)),
            Some((bucket, _)) => (bucket, None),
            None => (trimmed, None),
        }
    }

    /// The key, when the request names one in [`BUCKET`].
    fn key(&self) -> Option<&str> {
        match self.target() {
            (bucket, key) if bucket == BUCKET => key,
            _ => None,
        }
    }

    fn is_mutating(&self) -> bool {
        matches!(self.method.as_str(), "PUT" | "POST" | "DELETE")
    }

    /// The operation the request is, by its method, target, query and copy-source header.
    fn operation(&self) -> Operation {
        let (bucket, key) = self.target();
        let has = |name: &str| self.param(name).is_some();
        match (key.is_some(), self.method.as_str()) {
            (true, "PUT") if self.header("x-amz-copy-source").is_some() => Operation::CopyObject,
            (true, "PUT") if has("partNumber") || has("uploadId") => Operation::UploadPart,
            (true, "PUT") => Operation::PutObject,
            (true, "POST") if has("uploads") => Operation::CreateMultipartUpload,
            (true, "POST") => Operation::CompleteMultipartUpload,
            (true, "DELETE") if has("uploadId") => Operation::AbortMultipartUpload,
            (true, "DELETE") => Operation::DeleteObject,
            (true, "GET") if has("uploadId") => Operation::ListParts,
            (true, "GET") if self.header("range").is_some() => Operation::GetObjectRanged,
            (true, "GET") => Operation::GetObject,
            (true, _) => Operation::HeadObject,
            (false, "GET") if bucket.is_empty() => Operation::ListBuckets,
            (false, "GET") if has("location") => Operation::GetBucketLocation,
            (false, "GET") if has("uploads") => Operation::ListMultipartUploads,
            (false, "GET") if self.param("list-type") == Some("2") => Operation::ListObjectsV2,
            (false, "GET") => Operation::ListObjects,
            (false, "POST") => Operation::DeleteObjects,
            (false, "PUT") => Operation::CreateBucket,
            (false, "DELETE") => Operation::DeleteBucket,
            (false, _) => Operation::HeadBucket,
        }
    }

    /// The `<Key>`s a `<Delete>` body names.
    fn delete_keys(&self) -> Vec<String> {
        let text = String::from_utf8_lossy(&self.body).into_owned();
        let document = roxmltree::Document::parse(&text).expect("a <Delete> document");
        document
            .descendants()
            .filter(|node| node.has_tag_name("Key"))
            .map(|node| node.text().unwrap_or_default().to_string())
            .collect()
    }
}

/// An answer as the client got it.
#[derive(Debug, Clone)]
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }

    /// The `<Code>` of an `<Error>` body, if it is one.
    fn code(&self) -> Option<String> {
        let text = String::from_utf8_lossy(&self.body).into_owned();
        let document = roxmltree::Document::parse(&text).ok()?;
        document
            .descendants()
            .find(|node| node.has_tag_name("Code"))
            .and_then(|node| node.text())
            .map(str::to_string)
    }
}

/// Who answered a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum By {
    Gateway,
    Relay,
}

/// One request and the answer the client got.
#[derive(Debug, Clone)]
struct Exchange {
    request: Request,
    /// The answer as written to the client: for a flood ([`Act::Flood`]), its head alone.
    reply: Option<Reply>,
    by: By,
    /// Whether the relay changed a byte of the gateway's body.
    flipped: bool,
    /// Whether every byte of the answer reached the client's socket; `None` until the relay
    /// has finished writing it, or when there was no answer to write.
    delivered: Option<bool>,
}

/// What the relay does with the gateway's answer on its way back.
#[derive(Clone)]
enum Edit {
    None,
    /// Change one byte of the body (the first), status and every header kept, while `armed`;
    /// the first body with a byte in it disarms it. A `Content-Length` body only.
    FlipByte(Arc<AtomicBool>),
    /// Set header `name` to `value`, in place.
    SetHeader(&'static str, String),
    /// Remove every line of header `name`.
    Strip(&'static str),
    /// Wait this long, then write the head and the first half of the body, status and every
    /// header kept, and close. A `Content-Length` body only.
    CutLate(Duration),
    /// Replace the status line's code and reason with this, every header and the body kept.
    Status(&'static str),
    /// Replace the first occurrence of each `from` in the body with its `to`, of the same
    /// length, so the status and every header, `Content-Length` included, still frame it. A
    /// `Content-Length` body only.
    Replace(Vec<(String, String)>),
    /// Frame the answer chunked where it declared a `Content-Length`, status and every other
    /// header kept, send these bytes where its body's chunks would be, in place of whatever
    /// body it had, and close. With no bytes, the connection is lost before the first chunk of
    /// a body that is empty so far.
    Rechunked(&'static [u8]),
    /// State the answer's `Content-Length` as these field-line values, made from the length the
    /// gateway declared; status, every other header and the body kept. An answer that declares
    /// no length is left as it is.
    Length(Stated),
}

/// How a leg states a `Content-Length` of this many bytes: the value of each field line.
type Stated = fn(u64) -> Vec<String>;

/// Which requests a leg picks.
type Picks = fn(&Request) -> bool;

/// The paths the relay has seen a PUT of, so a policy can tell a read of an object the run wrote
/// from the GET that proves the key absent before its PUT, which is the same request on the wire.
#[derive(Clone, Default)]
struct Written(Arc<Mutex<std::collections::BTreeSet<String>>>);

impl Written {
    /// Note `request` if it is a PUT; whether it is anything but the GET that claims a key,
    /// a whole GET of a path not yet PUT.
    fn after_put(&self, request: &Request) -> bool {
        let mut seen = self.0.lock().expect("lock");
        if request.operation() == Operation::PutObject {
            seen.insert(request.path.clone());
        }
        request.operation() != Operation::GetObject || seen.contains(&request.path)
    }
}

/// Whether `record[i]` is anything but the GET that claims a key: a whole GET with no PUT of
/// its path before it.
fn put_before(record: &[Exchange], i: usize) -> bool {
    record[i].request.operation() != Operation::GetObject
        || record[..i].iter().any(|e| {
            e.request.operation() == Operation::PutObject
                && e.request.path == record[i].request.path
        })
}

/// What the relay does with one request.
enum Act {
    Forward(Edit),
    /// Answer with exactly these bytes and close: the request never reaches the gateway.
    Answer(Vec<u8>),
    /// Answer with `head`, which must frame its body chunked, then `body` zero bytes in 64 KiB
    /// chunks, for as long as the client reads them, then the last chunk, and close: the
    /// request never reaches the gateway. Chunked, so the answer declares no length and what
    /// the matrix judges is the bytes the client kept.
    Flood {
        head: Vec<u8>,
        body: usize,
    },
}

type Policy = Arc<dyn Fn(&Request) -> Act + Send + Sync>;

/// What the relay answers a request with on its head alone, before it has read the body: these
/// bytes, when it gives any. The request never reaches the gateway, and the relay never waits
/// for its body.
type Early = Arc<dyn Fn(&Request) -> Option<Vec<u8>> + Send + Sync>;

/// The recording relay in front of the gateway: owned, and aborted on drop.
struct Relay {
    addr: SocketAddr,
    exchanges: Arc<Mutex<Vec<Exchange>>>,
    accepted: Arc<AtomicUsize>,
    _task: JoinSet<()>,
}

impl Relay {
    async fn start(upstream: SocketAddr, policy: Policy) -> Self {
        Self::start_with(upstream, policy, None).await
    }

    /// [`Relay::start`], with `early` asked about each request's head before its body is read.
    async fn start_with(upstream: SocketAddr, policy: Policy, early: Option<Early>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("relay bind");
        let addr = listener.local_addr().expect("relay addr");
        let exchanges = Arc::new(Mutex::new(Vec::new()));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (record, count) = (Arc::clone(&exchanges), Arc::clone(&accepted));
        let mut task = JoinSet::new();
        task.spawn(async move {
            // Owned by the accept loop, so every connection's task goes with the relay.
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                connections.spawn(relay_one(
                    client,
                    upstream,
                    Arc::clone(&policy),
                    early.clone(),
                    Arc::clone(&record),
                ));
            }
        });
        Self {
            addr,
            exchanges,
            accepted,
            _task: task,
        }
    }

    /// A relay that forwards everything as the gateway answers it.
    async fn free(upstream: SocketAddr) -> Self {
        Self::start(upstream, Arc::new(|_: &Request| Act::Forward(Edit::None))).await
    }

    fn exchanges(&self) -> Vec<Exchange> {
        self.exchanges.lock().expect("relay lock").clone()
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn mutating(&self) -> Vec<Exchange> {
        self.exchanges()
            .into_iter()
            .filter(|exchange| exchange.request.is_mutating())
            .collect()
    }

    /// Whether the relay wrote every byte of the answer to the first exchange `is` picks,
    /// once it has finished writing it: the client may hang up before then.
    async fn delivered(&self, is: impl Fn(&Exchange) -> bool) -> bool {
        let started = Instant::now();
        loop {
            let found = self.exchanges().into_iter().find(|e| is(e));
            if let Some(delivered) = found.as_ref().and_then(|e| e.delivered) {
                return delivered;
            }
            assert!(
                started.elapsed() < STALL,
                "the relay never finished writing the answer: {found:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// One connection: read the request's head, and answer on it alone when `early` says so
/// ([`answer_early`]); otherwise read the whole request and record it, then act on it. The
/// reply is recorded before it is written, so the record holds it by the time the client has it.
async fn relay_one(
    mut client: TcpStream,
    upstream: SocketAddr,
    policy: Policy,
    early: Option<Early>,
    record: Arc<Mutex<Vec<Exchange>>>,
) {
    let Ok((mut request, mut raw, head_end)) = read_request_head(&mut client).await else {
        return;
    };
    if let Some(bytes) = early.and_then(|early| early(&request)) {
        request.body = raw[head_end..].to_vec();
        return answer_early(client, request, bytes, record).await;
    }
    if read_request_body(&mut client, &mut request, &mut raw, head_end)
        .await
        .is_err()
    {
        return;
    }
    let act = policy(&request);
    let head_request = request.method == "HEAD";
    let index = {
        let mut record = record.lock().expect("relay lock");
        record.push(Exchange {
            request,
            reply: None,
            by: By::Gateway,
            flipped: false,
            delivered: None,
        });
        record.len() - 1
    };
    let (mut flood, mut late) = (0, Duration::ZERO);
    let (bytes, by, flipped) = match act {
        Act::Answer(bytes) => (bytes, By::Relay, false),
        Act::Flood { head, body } => {
            flood = body;
            (head, By::Relay, false)
        }
        Act::Forward(edit) => {
            let Ok(mut gateway) = TcpStream::connect(upstream).await else {
                return;
            };
            if gateway.write_all(&raw).await.is_err() {
                return;
            }
            let Ok(mut bytes) = read_response(&mut gateway, head_request).await else {
                return;
            };
            if let Edit::CutLate(wait) = edit {
                late = wait;
            }
            let flipped = apply(&edit, &mut bytes);
            (bytes, By::Gateway, flipped)
        }
    };
    {
        let mut record = record.lock().expect("relay lock");
        let exchange = &mut record[index];
        exchange.reply = Some(parse_reply(&bytes, head_request));
        exchange.by = by;
        exchange.flipped = flipped;
    }
    tokio::time::sleep(late).await;
    let mut delivered = client.write_all(&bytes).await.is_ok();
    if flood > 0 {
        let piece = [0u8; 64 * 1024];
        while delivered && flood > 0 {
            let n = flood.min(piece.len());
            let mut chunk = format!("{n:x}\r\n").into_bytes();
            chunk.extend_from_slice(&piece[..n]);
            chunk.extend_from_slice(b"\r\n");
            delivered = client.write_all(&chunk).await.is_ok();
            flood -= n;
        }
        delivered = delivered && client.write_all(b"0\r\n\r\n").await.is_ok();
    }
    record.lock().expect("relay lock")[index].delivered = Some(delivered);
    let _ = client.shutdown().await;
}

/// Answer `request` with `bytes` now, its body not read: the answer is on its way before the
/// upload is. What the client still sends is then read and dropped until it closes, so the
/// close behind the answer is a clean one and never resets the connection under it.
async fn answer_early(
    mut client: TcpStream,
    request: Request,
    bytes: Vec<u8>,
    record: Arc<Mutex<Vec<Exchange>>>,
) {
    let index = {
        let mut record = record.lock().expect("relay lock");
        record.push(Exchange {
            request,
            reply: Some(parse_reply(&bytes, false)),
            by: By::Relay,
            flipped: false,
            delivered: None,
        });
        record.len() - 1
    };
    let delivered = client.write_all(&bytes).await.is_ok();
    record.lock().expect("relay lock")[index].delivered = Some(delivered);
    let mut sink = [0u8; 8192];
    while matches!(timeout(STALL, client.read(&mut sink)).await, Ok(Ok(n)) if n > 0) {}
    let _ = client.shutdown().await;
}

async fn read_more(stream: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<()> {
    if stream.read_buf(buf).await? == 0 {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// The index of the next CRLF at or after `from`, reading more as needed.
async fn line_end(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    from: usize,
) -> std::io::Result<usize> {
    loop {
        if let Some(i) = find(&buf[from..], b"\r\n") {
            return Ok(from + i);
        }
        read_more(stream, buf).await?;
    }
}

/// The size a chunk's size line gives, when it gives one.
fn hex_size(line: &[u8]) -> Option<usize> {
    let line = String::from_utf8_lossy(line);
    let size = line.split(';').next().unwrap_or_default().trim();
    usize::from_str_radix(size, 16).ok()
}

/// The size a chunk's size line gives.
fn chunk_size(line: &[u8]) -> usize {
    hex_size(line).expect("a hex chunk size")
}

/// Read a chunked body starting at `pos` to the end of its trailer section; the index past it.
async fn read_chunked(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    mut pos: usize,
) -> std::io::Result<usize> {
    loop {
        let end = line_end(stream, buf, pos).await?;
        let size = chunk_size(&buf[pos..end]);
        if size == 0 {
            let mut line = end + 2;
            loop {
                let end = line_end(stream, buf, line).await?;
                if end == line {
                    return Ok(end + 2);
                }
                line = end + 2;
            }
        }
        let next = end + 2 + size + 2;
        while buf.len() < next {
            read_more(stream, buf).await?;
        }
        pos = next;
    }
}

/// Header lines of a head (after its first line), names lowercased.
fn header_lines(head: &str) -> Vec<(String, String)> {
    head.split("\r\n")
        .skip(1)
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
        })
        .collect()
}

fn header_of<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(field, _)| field == name)
        .map(|(_, value)| value.as_str())
}

fn is_chunked(headers: &[(String, String)]) -> bool {
    header_of(headers, "transfer-encoding").is_some_and(|te| te.eq_ignore_ascii_case("chunked"))
}

/// A chunked body's payload, as far as its framing can be read: a size line that is not one
/// ends it, since the relay sends such a body itself ([`Edit::Rechunked`]).
fn unchunked(mut rest: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    while let Some(end) = find(rest, b"\r\n") {
        let Some(size) = hex_size(&rest[..end]) else {
            break;
        };
        if size == 0 || rest.len() < end + 2 + size {
            break;
        }
        payload.extend_from_slice(&rest[end + 2..end + 2 + size]);
        rest = rest.get(end + 2 + size + 2..).unwrap_or_default();
    }
    payload
}

fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match (bytes[i], hex) {
            (b'%', Some(byte)) => {
                out.push(byte);
                i += 3;
            }
            (byte, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Read one request's head and parse it: the request, its body not read yet; every byte read so
/// far, which may run past the head; and where the head ends in them. A request that asks for
/// `100-continue` is told to go on, so its body follows.
async fn read_request_head(stream: &mut TcpStream) -> std::io::Result<(Request, Vec<u8>, usize)> {
    let mut buf = Vec::with_capacity(8192);
    let head_end = loop {
        if let Some(i) = find(&buf, b"\r\n\r\n") {
            break i + 4;
        }
        read_more(stream, &mut buf).await?;
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let headers = header_lines(&head);
    if header_of(&headers, "expect").is_some_and(|e| e.eq_ignore_ascii_case("100-continue")) {
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
    }
    let line = head.split("\r\n").next().unwrap_or_default();
    let mut parts = line.split(' ');
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let query = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decoded(name), percent_decoded(value))
        })
        .collect();
    let request = Request {
        method,
        path: percent_decoded(path),
        query,
        headers,
        body: Vec::new(),
    };
    Ok((request, buf, head_end))
}

/// Read the rest of the request whose head [`read_request_head`] read into `buf`, to the end its
/// framing marks, and set `request`'s body from it; `buf` is then every byte of the request as
/// read.
async fn read_request_body(
    stream: &mut TcpStream,
    request: &mut Request,
    buf: &mut Vec<u8>,
    head_end: usize,
) -> std::io::Result<()> {
    let headers = &request.headers;
    let end = if is_chunked(headers) {
        read_chunked(stream, buf, head_end).await?
    } else {
        let len: usize = header_of(headers, "content-length").map_or(0, |len| {
            len.parse().expect("a numeric request Content-Length")
        });
        while buf.len() < head_end + len {
            read_more(stream, buf).await?;
        }
        head_end + len
    };
    buf.truncate(end);
    let framed = &buf[head_end..];
    let aws_chunked = header_of(headers, "content-encoding")
        .is_some_and(|ce| ce.to_ascii_lowercase().contains("aws-chunked"));
    request.body = if is_chunked(headers) || aws_chunked {
        unchunked(framed)
    } else {
        framed.to_vec()
    };
    Ok(())
}

/// Read one whole response, every byte as sent, past any interim `1xx`.
async fn read_response(stream: &mut TcpStream, head_request: bool) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(8192);
    loop {
        let head_end = loop {
            if let Some(i) = find(&buf, b"\r\n\r\n") {
                break i + 4;
            }
            read_more(stream, &mut buf).await?;
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let status = status_of(&head);
        if (100..200).contains(&status) {
            buf.drain(..head_end);
            continue;
        }
        let headers = header_lines(&head);
        let end = if head_request || status == 204 || status == 304 {
            head_end
        } else if is_chunked(&headers) {
            read_chunked(stream, &mut buf, head_end).await?
        } else if let Some(len) = header_of(&headers, "content-length") {
            let len: usize = len.parse().expect("a numeric response Content-Length");
            while buf.len() < head_end + len {
                read_more(stream, &mut buf).await?;
            }
            head_end + len
        } else {
            while read_more(stream, &mut buf).await.is_ok() {}
            buf.len()
        };
        buf.truncate(end);
        return Ok(buf);
    }
}

fn status_of(head: &str) -> u16 {
    head.split(' ')
        .nth(1)
        .and_then(|status| status.parse().ok())
        .expect("a status line")
}

/// What the client got, read back from the bytes written to it.
fn parse_reply(bytes: &[u8], head_request: bool) -> Reply {
    let head_end = find(bytes, b"\r\n\r\n").map_or(bytes.len(), |i| i + 4);
    let head = String::from_utf8_lossy(&bytes[..head_end]).into_owned();
    let headers = header_lines(&head);
    let framed = if head_request {
        &[][..]
    } else {
        &bytes[head_end..]
    };
    let body = if is_chunked(&headers) {
        unchunked(framed)
    } else {
        framed.to_vec()
    };
    Reply {
        status: status_of(&head),
        headers,
        body,
    }
}

/// Apply `edit` to the response `bytes`; whether a body byte was changed.
fn apply(edit: &Edit, bytes: &mut Vec<u8>) -> bool {
    let head_end = find(bytes, b"\r\n\r\n").expect("a response head") + 4;
    let head = String::from_utf8_lossy(&bytes[..head_end]).into_owned();
    let rewrite = |bytes: &mut Vec<u8>, lines: Vec<String>| {
        let mut new_head = lines.join("\r\n");
        new_head.push_str("\r\n\r\n");
        bytes.splice(..head_end, new_head.into_bytes());
    };
    let lines: Vec<String> = head
        .trim_end_matches("\r\n")
        .split("\r\n")
        .map(str::to_string)
        .collect();
    let named = |line: &str, name: &str| {
        line.split_once(':')
            .is_some_and(|(field, _)| field.trim().eq_ignore_ascii_case(name))
    };
    match edit {
        Edit::None => false,
        Edit::FlipByte(armed) => {
            if bytes.len() == head_end || !armed.load(Ordering::SeqCst) {
                return false;
            }
            assert!(
                !is_chunked(&header_lines(&head)),
                "the gateway framed this body chunked; the flip edits a Content-Length body"
            );
            armed.store(false, Ordering::SeqCst);
            bytes[head_end] ^= 0x01;
            true
        }
        Edit::SetHeader(name, value) => {
            let lines = lines
                .into_iter()
                .map(|line| {
                    if named(&line, name) {
                        format!("{name}: {value}")
                    } else {
                        line
                    }
                })
                .collect();
            rewrite(bytes, lines);
            false
        }
        Edit::Strip(name) => {
            let lines = lines
                .into_iter()
                .filter(|line| !named(line, name))
                .collect();
            rewrite(bytes, lines);
            false
        }
        Edit::CutLate(_) => {
            assert!(
                !is_chunked(&header_lines(&head)),
                "the gateway framed this body chunked; the cut edits a Content-Length body"
            );
            let body = bytes.len() - head_end;
            assert!(body >= 2, "a body of {body} bytes cannot be cut in half");
            bytes.truncate(head_end + body / 2);
            false
        }
        Edit::Status(status) => {
            let mut lines = lines;
            lines[0] = format!("HTTP/1.1 {status}");
            rewrite(bytes, lines);
            false
        }
        Edit::Replace(pairs) => {
            assert!(
                !is_chunked(&header_lines(&head)),
                "the gateway framed this body chunked; the replace edits a Content-Length body"
            );
            for (from, to) in pairs {
                assert_eq!(
                    from.len(),
                    to.len(),
                    "{from:?} -> {to:?} changes the length"
                );
                let at = find(&bytes[head_end..], from.as_bytes())
                    .unwrap_or_else(|| panic!("the body holds no {from:?}"));
                let at = head_end + at;
                bytes[at..at + from.len()].copy_from_slice(to.as_bytes());
            }
            true
        }
        Edit::Rechunked(after) => {
            assert!(
                !is_chunked(&header_lines(&head)),
                "the gateway framed this answer chunked; the re-framing edits a Content-Length one"
            );
            // The answer's own body goes: `after` stands where its chunks would be.
            bytes.truncate(head_end);
            let mut lines: Vec<String> = lines
                .into_iter()
                .filter(|line| !named(line, "content-length"))
                .collect();
            lines.push("Transfer-Encoding: chunked".to_string());
            rewrite(bytes, lines);
            bytes.extend_from_slice(after);
            false
        }
        Edit::Length(stated) => {
            let headers = header_lines(&head);
            let Some(declared) = header_of(&headers, "content-length") else {
                return false;
            };
            let declared: u64 = declared.parse().expect("a numeric response Content-Length");
            let lines = lines
                .into_iter()
                .flat_map(|line| {
                    if named(&line, "content-length") {
                        stated(declared)
                            .into_iter()
                            .map(|value| format!("Content-Length: {value}"))
                            .collect()
                    } else {
                        vec![line]
                    }
                })
                .collect();
            rewrite(bytes, lines);
            false
        }
    }
}

/// A complete answer of the relay's own: status line, an `x-amz-request-id`, `headers`, a
/// `Content-Length` of `body`, and `body`.
fn answer(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut text =
        format!("HTTP/1.1 {status}\r\nx-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n");
    for (name, value) in headers {
        text.push_str(&format!("{name}: {value}\r\n"));
    }
    text.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    let mut bytes = text.into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

const XML_DECL: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const S3_NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

// --- checks on the record --------------------------------------------------------------------

/// Whether S3's bucket-naming rules allow `name` (the general-purpose bucket rules): 3 to 63
/// bytes of lower-case letters, digits, `.` and `-`, starting and ending with a letter or digit,
/// no two adjacent dots, not an IPv4 address, and none of the reserved prefixes and suffixes.
fn s3_allows_bucket_name(name: &str) -> bool {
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
        && !["xn--", "sthree-", "amzn-s3-demo-"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
        && !["-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

/// `smoke`'s report names `row` with at least one pass.
fn assert_row_passed(ran: &Ran, operation: Operation) {
    let lead = format!("  row {operation:?} (");
    let line = ran
        .stdout
        .lines()
        .find(|line| line.starts_with(&lead))
        .unwrap_or_else(|| panic!("the summary does not name {operation:?}:\n{}", ran.stdout));
    let passes: usize = line
        .rsplit_once(": ")
        .and_then(|(_, tail)| tail.strip_suffix(" passed"))
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("{operation:?}'s line states no pass count: {line:?}"));
    assert!(passes >= 1, "{operation:?} passed no exercise: {line:?}");
}

/// The run's report lists `key` as left in place.
fn assert_left_in_place(ran: &Ran, key: &str) {
    ran.expect_in_output(&format!("left in place: {key:?}"), "left in place");
}

/// The answer the client got to `exchange`, which must exist.
fn reply(exchange: &Exchange) -> &Reply {
    exchange
        .reply
        .as_ref()
        .unwrap_or_else(|| panic!("no answer reached the client: {:?}", exchange.request))
}

/// Some exchange in `record` the gateway answered, of `what`, with `status`.
fn assert_gateway_answered(
    record: &[Exchange],
    what: &str,
    status: u16,
    is: impl Fn(&Exchange) -> bool,
) {
    let found: Vec<&Exchange> = record.iter().filter(|e| is(e)).collect();
    assert!(!found.is_empty(), "the relay saw no {what}");
    assert!(
        found
            .iter()
            .any(|e| e.by == By::Gateway && reply(e).status == status),
        "no {what} was answered {status} by the gateway: {:?}",
        found
            .iter()
            .map(|e| (e.by, reply(e).status))
            .collect::<Vec<_>>()
    );
}

/// The PUT of `key` the relay saw, and what it sent.
fn put_body(record: &[Exchange], key: &str) -> Vec<u8> {
    record
        .iter()
        .find(|e| e.request.operation() == Operation::PutObject && e.request.key() == Some(key))
        .map(|e| e.request.body.clone())
        .unwrap_or_else(|| panic!("the relay saw no PUT of {key:?}"))
}

/// The keys of every object PUT the relay saw under `run_id`'s prefix.
fn put_keys(record: &[Exchange], run_id: &str) -> Vec<String> {
    let prefix = format!("{run_id}/");
    record
        .iter()
        .filter(|e| e.request.operation() == Operation::PutObject)
        .filter_map(|e| e.request.key())
        .filter(|key| key.starts_with(&prefix))
        .map(str::to_string)
        .collect()
}

/// The run sent nothing after `record[index]`, the answer that was to end it.
fn assert_last(record: &[Exchange], index: usize, case: &str) {
    assert_eq!(
        index,
        record.len() - 1,
        "{case}: the run sent requests after the answer that ended it: {:?}",
        record[index + 1..]
            .iter()
            .map(|e| (&e.request.method, &e.request.path))
            .collect::<Vec<_>>()
    );
}

/// The index of the first exchange in `record` that `is` picks.
fn position(record: &[Exchange], what: &str, is: impl Fn(&Exchange) -> bool) -> usize {
    record
        .iter()
        .position(is)
        .unwrap_or_else(|| panic!("the relay saw no {what}"))
}

/// Each of `keys` is listed as left in place and still on the gateway as the run PUT it, and
/// the report never says nothing was left.
async fn assert_still_there_and_listed(
    ran: &Ran,
    record: &[Exchange],
    gateway: &GatewayFixture,
    keys: &[String],
    case: &str,
) {
    assert!(!keys.is_empty(), "{case}: no key to check");
    let client = direct(gateway, BUCKET);
    for key in keys {
        assert_left_in_place(ran, key);
        assert_eq!(
            object(&client, key).await.as_deref(),
            Some(put_body(record, key).as_slice()),
            "{case}: {key:?} is not still on the gateway as the run PUT it"
        );
    }
    assert!(
        !ran.stdout.contains("left in place: nothing"),
        "{case}: the report says nothing was left:\n{}",
        ran.stdout
    );
}

/// A `404` answer to a HEAD, with bytes after its head: an answer no server sends.
fn malformed_404() -> Vec<u8> {
    let mut bytes = answer("404 Not Found", &[], b"");
    bytes.extend_from_slice(b"stray");
    bytes
}

/// A FAIL that stopped at a byte flip: nothing after the flipped exchange, and every object the
/// run PUT still on the gateway as it sent it, listed as left in place.
async fn assert_stopped_and_preserved(
    ran: &Ran,
    relay: &Relay,
    gateway: &GatewayFixture,
    run_id: &str,
) {
    let record = relay.exchanges();
    let flipped = record
        .iter()
        .position(|e| e.flipped)
        .expect("the relay flipped a byte");
    assert_eq!(
        flipped,
        record.len() - 1,
        "the run sent requests after the wrong bytes: {:?}",
        record[flipped + 1..]
            .iter()
            .map(|e| (&e.request.method, &e.request.path))
            .collect::<Vec<_>>()
    );
    let client = direct(gateway, BUCKET);
    let keys = put_keys(&record, run_id);
    assert!(!keys.is_empty(), "the run PUT nothing");
    for key in keys {
        let sent = put_body(&record, &key);
        assert_eq!(
            object(&client, &key).await.as_deref(),
            Some(sent.as_slice()),
            "{key:?} is not on the gateway as the run PUT it"
        );
        assert_left_in_place(ran, &key);
    }
    assert!(
        !ran.stdout.contains("left in place: nothing"),
        "the report says nothing was left:\n{}",
        ran.stdout
    );
}

// --- (A) PASS against loopback -------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_smoke_run_passes_against_loopback_and_leaves_nothing_but_what_was_there() {
    let run_id = "smoke-a";
    let gateway = start_gateway(BUILD, run_id).await;
    let before = outside_the_run(&gateway, run_id).await;
    let relay = Relay::free(gateway.addr).await;

    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_OK, "(A)");
    ran.expect_in_output(
        &format!("server-version = {BUILD} (from Server header)"),
        "(A)/(C) the Server header is used",
    );
    for row in PRE_0_1.rows() {
        if matches!(
            row.expected,
            Expected::Required | Expected::Unsupported { .. }
        ) {
            assert_row_passed(&ran, row.operation);
        }
    }

    let record = relay.exchanges();
    let prefix = format!("{run_id}/");
    let under_run = |e: &Exchange| e.request.key().is_some_and(|key| key.starts_with(&prefix));

    // Every unsupported operation, answered by the gateway as its row declares.
    for row in PRE_0_1.rows() {
        let Expected::Unsupported { status, code, .. } = row.expected else {
            continue;
        };
        let sent: Vec<&Exchange> = record
            .iter()
            .filter(|e| e.request.operation() == row.operation)
            .collect();
        assert!(
            !sent.is_empty(),
            "the relay saw no {:?} request",
            row.operation
        );
        for exchange in sent {
            assert_eq!(exchange.by, By::Gateway, "{:?}", row.operation);
            let got = reply(exchange);
            assert_eq!(got.status, status, "{:?} status", row.operation);
            match code {
                DeclaredCode::Code(code) => {
                    assert_eq!(
                        got.code().as_deref(),
                        Some(code),
                        "{:?} code",
                        row.operation
                    )
                }
                DeclaredCode::NoBody => {
                    assert!(got.body.is_empty(), "{:?} carried a body", row.operation)
                }
            }
        }
    }

    // Every required row's wire forms, answered by the gateway.
    let etag_of = |key: &str| -> String {
        record
            .iter()
            .find(|e| e.request.operation() == Operation::PutObject && e.request.key() == Some(key))
            .and_then(|e| reply(e).header("etag").map(str::to_string))
            .unwrap_or_else(|| panic!("no PUT of {key:?} answered with an ETag"))
    };
    assert_gateway_answered(&record, "PUT under the run prefix", 200, |e| {
        e.request.operation() == Operation::PutObject && under_run(e)
    });
    assert_gateway_answered(&record, "whole GET", 200, |e| {
        e.request.operation() == Operation::GetObject
            && under_run(e)
            && e.request.header("if-none-match").is_none()
            && !e.request.has_operation_query()
    });
    assert_gateway_answered(&record, "ranged GET", 206, |e| {
        e.request.operation() == Operation::GetObjectRanged
            && under_run(e)
            && e.request.header("range").is_some_and(|range| {
                range
                    .strip_prefix("bytes=")
                    .and_then(|span| span.split_once('-'))
                    .is_some_and(|(a, b)| a.parse::<u64>().is_ok() && b.parse::<u64>().is_ok())
            })
    });
    // The one-byte object is read by range too: its one byte, `bytes=0-0`, the only span the
    // sweep asks that names a single byte at offset 0.
    assert_gateway_answered(&record, "ranged GET of the one-byte object", 206, |e| {
        e.request.operation() == Operation::GetObjectRanged
            && under_run(e)
            && e.request.header("range") == Some("bytes=0-0")
    });
    assert_gateway_answered(
        &record,
        "If-None-Match GET of the object's ETag",
        304,
        |e| {
            e.request.operation() == Operation::GetObject
                && under_run(e)
                && e.request
                    .header("if-none-match")
                    .is_some_and(|tag| tag == etag_of(e.request.key().unwrap_or_default()).as_str())
        },
    );
    assert_gateway_answered(
        &record,
        "If-None-Match GET of another strong tag",
        200,
        |e| {
            e.request.operation() == Operation::GetObject
                && under_run(e)
                && e.request.header("if-none-match").is_some_and(|tag| {
                    tag.len() >= 2
                        && tag.starts_with('"')
                        && tag.ends_with('"')
                        && tag != etag_of(e.request.key().unwrap_or_default())
                })
        },
    );
    assert_gateway_answered(&record, "HEAD of a run key", 200, |e| {
        e.request.operation() == Operation::HeadObject && under_run(e)
    });
    // Claimed: every request that could create a key under the run prefix (a PUT, a probe that
    // names one) comes after a HEAD of that key the gateway answered 404, sent before any
    // earlier request that names it.
    for (i, e) in record.iter().enumerate() {
        let creates = matches!(
            e.request.operation(),
            Operation::PutObject
                | Operation::CopyObject
                | Operation::CreateMultipartUpload
                | Operation::UploadPart
                | Operation::CompleteMultipartUpload
                | Operation::AbortMultipartUpload
                | Operation::ListParts
        );
        let Some(key) = e.request.key().filter(|_| creates && under_run(e)) else {
            continue;
        };
        let before = record[..i]
            .iter()
            .find(|earlier| earlier.request.key() == Some(key));
        assert!(
            before.is_some_and(|first| first.request.operation() == Operation::HeadObject
                && first.by == By::Gateway
                && reply(first).status == 404),
            "the first request naming {key:?} is not a HEAD of it answered 404, before its {:?}",
            e.request.operation()
        );
    }
    // Proved gone after index `i`: a HEAD of `key` answered 404 by the gateway, and right after
    // it a GET of `key` answered 404 `NoSuchKey`.
    let gone_after = |i: usize, key: &str| {
        record[i + 1..].windows(2).any(|pair| {
            let (head, get) = (&pair[0], &pair[1]);
            head.request.operation() == Operation::HeadObject
                && head.request.key() == Some(key)
                && head.by == By::Gateway
                && reply(head).status == 404
                && get.request.operation() == Operation::GetObject
                && get.request.key() == Some(key)
                && get.request.header("if-none-match").is_none()
                && get.request.header("range").is_none()
                && get.by == By::Gateway
                && reply(get).status == 404
                && reply(get).code().as_deref() == Some("NoSuchKey")
        })
    };
    // A single DELETE with no operation query, 204, then a HEAD of that key, 404.
    let deletes: Vec<usize> = record
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.request.operation() == Operation::DeleteObject
                && under_run(e)
                && !e.request.has_operation_query()
                && e.by == By::Gateway
                && reply(e).status == 204
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        !deletes.is_empty(),
        "the relay saw no single DELETE answered 204"
    );
    assert!(
        deletes
            .iter()
            .any(|&i| gone_after(i, record[i].request.key().unwrap_or_default())),
        "no single DELETE was followed by a HEAD of its key answered 404, then a GET of it \
         answered 404 NoSuchKey"
    );
    // A `POST ?delete`, 200, then a HEAD of each key it named, 404.
    let bulk: Vec<usize> = record
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.request.operation() == Operation::DeleteObjects
                && e.request.target().0 == BUCKET
                && e.request.param("delete").is_some()
                && e.by == By::Gateway
                && reply(e).status == 200
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        !bulk.is_empty(),
        "the relay saw no POST ?delete answered 200"
    );
    assert!(
        bulk.iter().any(|&i| {
            let keys = record[i].request.delete_keys();
            !keys.is_empty() && keys.iter().all(|key| gone_after(i, key))
        }),
        "no bulk delete was followed by a 404 HEAD, then a 404 NoSuchKey GET, of every key it \
         named"
    );
    for (operation, what) in [
        (Operation::ListObjectsV2, "ListObjectsV2 (list-type=2)"),
        (Operation::ListObjects, "ListObjects v1 (no list-type)"),
    ] {
        assert_gateway_answered(&record, what, 200, |e| {
            e.request.operation() == operation
                && e.request.target().0 == BUCKET
                && e.request.param("prefix") == Some(prefix.as_str())
        });
    }

    // Every key a probe named is under the run prefix, and was proved absent: a HEAD of it after
    // the probe, answered 404 by the gateway, then a GET of it answered 404 NoSuchKey. The
    // CopyObject probe copies from an object the run wrote, named as sent.
    let puts = put_keys(&record, run_id);
    let names_a_key = |operation: Operation| {
        matches!(
            operation,
            Operation::CopyObject
                | Operation::CreateMultipartUpload
                | Operation::UploadPart
                | Operation::CompleteMultipartUpload
                | Operation::AbortMultipartUpload
                | Operation::ListParts
        )
    };
    let mut named = 0;
    for (i, exchange) in record.iter().enumerate() {
        let operation = exchange.request.operation();
        if !names_a_key(operation) {
            continue;
        }
        named += 1;
        let key = exchange
            .request
            .key()
            .unwrap_or_else(|| panic!("the {operation:?} probe named no key in {BUCKET}"));
        assert!(
            key.starts_with(&prefix),
            "the {operation:?} probe named {key:?}, outside the run prefix"
        );
        assert!(
            gone_after(i, key),
            "no HEAD of {key:?}, the key the {operation:?} probe named, was answered 404 after it, \
             then a GET of it 404 NoSuchKey"
        );
        if operation == Operation::CopyObject {
            let source = exchange
                .request
                .header("x-amz-copy-source")
                .expect("CopyObject carries x-amz-copy-source");
            assert!(
                puts.iter().any(|put| source == format!("{BUCKET}/{put}")),
                "CopyObject copies from {source:?}, not an object the run wrote ({puts:?})"
            );
        }
    }
    // Only a row the profile declares unsupported is probed, each once a sweep. Of those that
    // name a key, CopyObject is the one left since #670 served CompleteMultipartUpload.
    let probed = PRE_0_1
        .rows()
        .iter()
        .filter(|row| {
            matches!(row.expected, Expected::Unsupported { .. }) && names_a_key(row.operation)
        })
        .count();
    assert!(
        probed >= 1 && named >= probed,
        "the relay saw {named} probes that name a key, of {probed} rows that a probe names one for"
    );

    // Nothing is left under the run prefix, and nothing outside it changed.
    assert_eq!(
        contents(&gateway, BUCKET, &prefix).await,
        Some(BTreeMap::new()),
        "keys are left under {prefix}"
    );
    assert_eq!(
        outside_the_run(&gateway, run_id).await,
        before,
        "a key outside the run prefix was written or changed"
    );
    for exchange in record.iter().filter(|e| e.request.is_mutating()) {
        let request = &exchange.request;
        let (bucket, key) = request.target();
        let mine = match (request.operation(), key) {
            (_, Some(key)) => bucket == BUCKET && key.starts_with(&prefix),
            (Operation::DeleteObjects, None) => {
                bucket == BUCKET
                    && request
                        .delete_keys()
                        .iter()
                        .all(|key| key.starts_with(&prefix))
            }
            (Operation::CreateBucket | Operation::DeleteBucket, None) => {
                bucket != BUCKET && bucket != OTHER_BUCKET && !s3_allows_bucket_name(bucket)
            }
            _ => false,
        };
        assert!(mine, "a write reached past the run's own keys: {request:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_a_head_stating_its_length_in_copies_of_one_value_still_passes() {
    // Every answer to a HEAD comes back as the gateway sent it, its `Content-Length` stated as
    // copies of the one length it declared: on one line (`0, 0` for the empty object, `N, N`
    // for the others), or on two lines. Both are the length the client itself frames a body by,
    // so the `HeadObject` row reads that length and the run passes.
    let cases: [(&str, &str, Stated); 2] = [
        ("smoke-a-length-list", "N, N on one line", |n| {
            vec![format!("{n}, {n}")]
        }),
        ("smoke-a-length-lines", "N on two lines", |n| {
            vec![n.to_string(), n.to_string()]
        }),
    ];
    for (run_id, what, stated) in cases {
        let case = format!("(A) HEAD answers stating Content-Length as {what}");
        let gateway = start_gateway(BUILD, run_id).await;
        let policy: Policy = Arc::new(move |request: &Request| {
            if request.operation() == Operation::HeadObject {
                Act::Forward(Edit::Length(stated))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        ran.expect_code(EXIT_OK, &case);
        ran.expect_in_output("smoke PASS", &case);
        assert_row_passed(&ran, Operation::HeadObject);
        // What the client got: each object's HEAD once it was written (the first, before its
        // PUT, finds nothing), 200, with the copies and nothing else.
        let record = relay.exchanges();
        for size in [0u64, 1, 4096, 65536] {
            let key = format!("{run_id}/s1/{size}");
            let put = position(&record, "PUT of an object", |e| {
                e.request.operation() == Operation::PutObject
                    && e.request.key() == Some(key.as_str())
            });
            let head = put
                + position(&record[put..], "HEAD of an object the run wrote", |e| {
                    e.request.operation() == Operation::HeadObject
                        && e.request.key() == Some(key.as_str())
                });
            let answer = reply(&record[head]);
            let lengths: Vec<String> = answer
                .headers
                .iter()
                .filter(|(name, _)| name == "content-length")
                .map(|(_, value)| value.clone())
                .collect();
            assert_eq!(
                (record[head].by, answer.status, lengths),
                (By::Gateway, 200, stated(size)),
                "{case}: the HEAD of {key:?}"
            );
        }
    }
}

// --- (B) a wrong success fails the run -----------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_copy_object_answered_200_is_unexpected_support() {
    let run_id = "smoke-b1";
    let gateway = start_gateway(BUILD, run_id).await;
    let body = format!(
        "{XML_DECL}<CopyObjectResult xmlns=\"{S3_NS}\"><LastModified>2026-11-04T00:00:00.000Z\
         </LastModified><ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag></CopyObjectResult>"
    );
    let policy: Policy = Arc::new(move |request: &Request| {
        if request.operation() == Operation::CopyObject {
            Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(B)(i)");
    ran.expect_in_output("fatal: unexpected-support on CopyObject", "(B)(i)");
    assert!(
        ran.stderr
            .contains("smoke FAIL — unexpected-support on CopyObject: answered 200"),
        "(B)(i): the outcome line does not name the failure:\n{}",
        ran.stderr
    );
    let record = relay.exchanges();
    let copy = position(&record, "CopyObject answered by the relay", |e| {
        e.request.operation() == Operation::CopyObject && e.by == By::Relay
    });
    assert_last(&record, copy, "(B)(i)");
    // The key the copy named was recorded before the copy, and is never forgotten unproved.
    let copied = format!("{run_id}/s1/probe-CopyObject");
    assert_eq!(record[copy].request.key(), Some(copied.as_str()));
    assert_left_in_place(&ran, &copied);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_get_bucket_location_200_cut_mid_body_is_still_unexpected_support() {
    let run_id = "smoke-b2";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        if request.operation() == Operation::GetBucketLocation {
            // A 200 head declaring 200 bytes, 40 of them, then the connection closed.
            let mut cut = answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                &[b' '; 200],
            );
            cut.truncate(cut.len() - 160);
            Act::Answer(cut)
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(B)(ii)");
    ran.expect_in_output("fatal: unexpected-support on GetBucketLocation", "(B)(ii)");
    assert!(
        !ran.both().contains("INCONCLUSIVE"),
        "(B)(ii): a 2xx head is never read as INCONCLUSIVE:\n{}",
        ran.both()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_one_wrong_byte_in_a_whole_get_is_integrity_and_stops_the_run() {
    let run_id = "smoke-b3";
    let gateway = start_gateway(BUILD, run_id).await;
    let armed = Arc::new(AtomicBool::new(true));
    let written = Written::default();
    let policy: Policy = Arc::new(move |request: &Request| {
        let whole = written.after_put(request)
            && request.operation() == Operation::GetObject
            && request.header("if-none-match").is_none();
        if whole {
            Act::Forward(Edit::FlipByte(Arc::clone(&armed)))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(B)(iii)");
    ran.expect_in_output("fatal: integrity on GetObject:", "(B)(iii)");
    assert_stopped_and_preserved(&ran, &relay, &gateway, run_id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_one_wrong_byte_in_a_range_is_integrity_and_stops_the_run() {
    let run_id = "smoke-b4";
    let gateway = start_gateway(BUILD, run_id).await;
    let armed = Arc::new(AtomicBool::new(true));
    let policy: Policy = Arc::new(move |request: &Request| {
        if request.operation() == Operation::GetObjectRanged {
            Act::Forward(Edit::FlipByte(Arc::clone(&armed)))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(B)(iv)");
    ran.expect_in_output("fatal: integrity on GetObjectRanged:", "(B)(iv)");
    let record = relay.exchanges();
    let flipped = record
        .iter()
        .find(|e| e.flipped)
        .expect("a 206 was flipped");
    let got = reply(flipped);
    assert_eq!(got.status, 206, "(B)(iv) flipped a 206");
    assert!(
        got.header("content-range").is_some(),
        "(B)(iv) the Content-Range was kept"
    );
    assert_stopped_and_preserved(&ran, &relay, &gateway, run_id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_get_body_past_the_object_is_integrity_and_read_no_further() {
    // A GET of the 64 KiB object is answered with a correctly framed (chunked) body far larger
    // than any object smoke writes, and far larger than what loopback's socket buffers hold, so
    // the relay can write it all only if the client reads it all. The bound is one byte past
    // what the answer may carry, and is met across several pieces of the body, not the first:
    // the whole object (65,536 bytes), then the span asked of it (16,385 bytes). The matrix sees
    // exactly that many plus one, and finds them longer than the object or the span.
    const FLOOD: usize = 64 * 1024 * 1024;
    const OBJECT: &str = "/s1/65536";
    let cases = [
        (
            Operation::GetObject,
            "HTTP/1.1 200 OK",
            "fatal: integrity on GetObject: 65537 bytes before the cut differ from the expected \
             65536",
        ),
        (
            Operation::GetObjectRanged,
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 16384-32768/65536",
            "fatal: integrity on GetObjectRanged: 16386 bytes before the cut differ from the \
             expected 16385",
        ),
    ];
    for (operation, status, found) in cases {
        let run_id = format!("smoke-b-flood-{operation:?}").to_ascii_lowercase();
        let gateway = start_gateway(BUILD, &run_id).await;
        let target = format!("{run_id}{OBJECT}");
        let flood = move |e: &Request| {
            e.operation() == operation
                && e.header("if-none-match").is_none()
                && e.key() == Some(target.as_str())
        };
        let written = Written::default();
        let policy: Policy = Arc::new(move |request: &Request| {
            if written.after_put(request) && flood(request) {
                let head = format!(
                    "{status}\r\nx-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n\
                     Transfer-Encoding: chunked\r\n\r\n"
                );
                Act::Flood {
                    head: head.into_bytes(),
                    body: FLOOD,
                }
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, &run_id, &[], &[]).await;
        let case = format!("(B) a {operation:?} body past what it may carry");
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output(found, &case);
        let flooded = |e: &Exchange| e.by == By::Relay && e.request.operation() == operation;
        assert!(
            !relay.delivered(flooded).await,
            "{case}: the client read all {FLOOD} bytes of a body that could carry at most 64 KiB"
        );
        let record = relay.exchanges();
        assert_last(&record, position(&record, "flooded GET", flooded), &case);
        assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, &run_id), &case)
            .await;
    }
}

/// The answers whose body the client reads itself, one per way it reads one: a whole GET (of
/// the empty object, and of one with bytes) and a ranged GET, streamed; a page of each of a
/// sweep's listings, read whole. Each with a word for a run id, and the row it is judged by.
fn body_reads() -> [(&'static str, Operation, Picks); 5] {
    fn whole_get(request: &Request, object: &str) -> bool {
        request.operation() == Operation::GetObject
            && request.header("if-none-match").is_none()
            && request.path.ends_with(object)
    }
    [
        ("get-empty", Operation::GetObject, |request| {
            whole_get(request, "/s1/0")
        }),
        ("get", Operation::GetObject, |request| {
            whole_get(request, "/s1/4096")
        }),
        ("range", Operation::GetObjectRanged, |request| {
            request.operation() == Operation::GetObjectRanged && request.path.ends_with("/s1/4096")
        }),
        ("list-v2", Operation::ListObjectsV2, |request| {
            sweep_listing(request, Operation::ListObjectsV2)
        }),
        ("list-v1", Operation::ListObjects, |request| {
            sweep_listing(request, Operation::ListObjects)
        }),
    ]
}

/// One run in which the gateway's answer to the first request `picked` picks comes back with
/// `edit` made to its body's framing or its body, status and every other header kept. Checked
/// here, whatever the edit: the gateway answered that request `200` or `206`; it is the run's
/// last request; and every object the run PUT is still on the gateway as the run sent it, and
/// listed as left in place. The run, and the answer the client got.
async fn body_edited(run_id: &str, picked: Picks, edit: Edit, case: &str) -> (Ran, Reply) {
    let gateway = start_gateway(BUILD, run_id).await;
    let written = Written::default();
    let policy: Policy = Arc::new(move |request: &Request| {
        if written.after_put(request) && picked(request) {
            Act::Forward(edit.clone())
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let record = relay.exchanges();
    let edited = (0..record.len())
        .find(|&i| picked(&record[i].request) && put_before(&record, i))
        .unwrap_or_else(|| {
            panic!("{case}: the relay saw no request whose answer was to be edited")
        });
    assert_last(&record, edited, case);
    let answer = reply(&record[edited]).clone();
    assert!(
        record[edited].by == By::Gateway && matches!(answer.status, 200 | 206),
        "{case}: the edited answer is not the gateway's success: {} by {:?}",
        answer.status,
        record[edited].by
    );
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
    (ran, answer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_bytes_that_are_not_chunk_framing_are_protocol_however_the_body_is_read() {
    // The gateway's own success, framed chunked, with `zz` where a chunk-size line is due, then
    // the close. Those bytes arrived and are not framing: an answer no S3 server sends, whichever
    // verb it answers and whichever way the client reads its body. Not a cut, although the read
    // fails the same way one does.
    for (word, operation, picked) in body_reads() {
        let run_id = format!("smoke-b-zz-{word}");
        let case = format!("(B) {operation:?} ({word}) answered with `zz` for a chunk size");
        let (ran, answer) = body_edited(&run_id, picked, Edit::Rechunked(b"zz\r\n"), &case).await;
        assert_eq!(
            (
                answer.header("transfer-encoding"),
                answer.header("content-length")
            ),
            (Some("chunked"), None),
            "{case}: the answer's framing"
        );
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output(&format!("  fatal: protocol on {operation:?}: "), &case);
        ran.expect_in_output("bytes that are not its framing", &case);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_body_its_connection_cut_is_inconclusive_however_the_body_is_read() {
    // The same answers, cut by their connection with nothing wrong in what arrived: the first
    // half of the body the `Content-Length` declares (for a GET, bytes of the object, each one
    // right), or a chunked body closed before its first chunk. Where the answer ends was never
    // seen, so the row is unproved and the run is INCONCLUSIVE, never a FAIL.
    let cuts: [(&str, Edit); 2] = [
        ("half", Edit::CutLate(Duration::ZERO)),
        ("unchunked", Edit::Rechunked(b"")),
    ];
    for (word, operation, picked) in body_reads() {
        for (how, edit) in cuts.clone() {
            // The empty object's body has no half.
            if (word, how) == ("get-empty", "half") {
                continue;
            }
            let run_id = format!("smoke-b-cut-{word}-{how}");
            let case = format!("(B) {operation:?} ({word}) cut by its connection ({how})");
            let (ran, _) = body_edited(&run_id, picked, edit, &case).await;
            ran.expect_code(EXIT_INCONCLUSIVE, &case);
            ran.expect_in_output(&format!("  unproved: {operation:?}: "), &case);
            assert!(
                !ran.stdout.contains("  fatal:"),
                "{case}: the report names a fatal fact:\n{}",
                ran.stdout
            );
        }
    }
}

/// Whether `request` is a page of one of a sweep's listings of the run prefix, in `operation`'s
/// form: the guard before any write lists one key, a sweep's listings two a page.
fn sweep_listing(request: &Request, operation: Operation) -> bool {
    request.operation() == operation
        && request.target().0 == BUCKET
        && request.param("max-keys") == Some("2")
}

/// The parameter a listing's later page carries to say where it continues from.
fn continues_with(operation: Operation) -> &'static str {
    match operation {
        Operation::ListObjectsV2 => "continuation-token",
        _ => "marker",
    }
}

/// A listing page that never arrives whole: a 200 head declaring 1000 bytes, 18 of them, then
/// the connection closed.
fn cut_listing_page() -> Vec<u8> {
    let mut cut = answer(
        "200 OK",
        &[("Content-Type", "application/xml")],
        &[b' '; 1000],
    );
    cut.truncate(cut.len() - 982);
    cut
}

/// One run in which the first page of the sweep's `operation` listing comes back 201, its body (a
/// truncated page that names where to continue) as the gateway sent it; the page it names, were
/// it asked for, would be cut off mid-body. The 201 is the listing's answer: `protocol`, and no
/// next page is asked for, so no later failure can stand in its place.
async fn listing_page_answered_201(operation: Operation, run_id: &str) {
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(move |request: &Request| {
        if !sweep_listing(request, operation) {
            Act::Forward(Edit::None)
        } else if request.param(continues_with(operation)).is_some() {
            Act::Answer(cut_listing_page())
        } else {
            Act::Forward(Edit::Status("201 Created"))
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = format!("(B) {operation:?} page answered 201");
    ran.expect_code(EXIT_FAIL, &case);
    ran.expect_in_output(
        &format!("fatal: protocol on {operation:?}: answered 201; the row defines 200"),
        &case,
    );
    let record = relay.exchanges();
    let first = position(&record, "the sweep's first listing page", |e| {
        sweep_listing(&e.request, operation)
    });
    assert_eq!(
        reply(&record[first]).status,
        201,
        "{case}: not answered 201"
    );
    assert!(
        String::from_utf8_lossy(&reply(&record[first]).body)
            .contains("<IsTruncated>true</IsTruncated>"),
        "{case}: the 201 page does not say more keys follow"
    );
    assert_last(&record, first, &case);
    assert!(
        !record
            .iter()
            .any(|e| e.request.param(continues_with(operation)).is_some()),
        "{case}: the run asked for the page after the 201"
    );
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), &case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v2_page_answered_201_ends_the_listing_before_its_next_page() {
    listing_page_answered_201(Operation::ListObjectsV2, "smoke-b-list-201-v2").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v1_page_answered_201_ends_the_listing_before_its_next_page() {
    listing_page_answered_201(Operation::ListObjects, "smoke-b-list-201-v1").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_later_listing_page_answered_203_is_protocol() {
    // The first page of the sweep's ListObjectsV2 comes back as the gateway sent it, 200; the
    // page it continues to comes back 203, its body kept.
    let run_id = "smoke-b-list-203";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        let later = sweep_listing(request, Operation::ListObjectsV2)
            && request.param("continuation-token").is_some();
        if later {
            Act::Forward(Edit::Status("203 Non-Authoritative Information"))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(B) a later ListObjectsV2 page answered 203";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(
        "fatal: protocol on ListObjectsV2: answered 203; the row defines 200",
        case,
    );
    let record = relay.exchanges();
    let first = position(&record, "the sweep's first listing page", |e| {
        sweep_listing(&e.request, Operation::ListObjectsV2)
    });
    assert_eq!(reply(&record[first]).status, 200, "{case}: page 1");
    let later = position(&record, "the page after the first", |e| {
        sweep_listing(&e.request, Operation::ListObjectsV2)
            && e.request.param("continuation-token").is_some()
    });
    assert_eq!(reply(&record[later]).status, 203, "{case}: page 2");
    assert_last(&record, later, case);
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

/// One run in which the first page of the sweep's `operation` listing comes back from the
/// gateway, 200 and naming where to continue, with `edits` made to its body (each of the same
/// length, every header kept); the page it names, were it asked for, would be cut off mid-body.
/// The first page lists `<run-id>/s1/0` and `<run-id>/s1/1` (keys sort as text), so an edit of
/// either already makes the pages disagree with what the run wrote in a way no later page could
/// undo: that page is the listing's answer, `oracle`, and the next page is never asked for, so
/// the cut cannot stand in its place.
async fn first_listing_page_disagrees(
    operation: Operation,
    run_id: &str,
    edits: Vec<(String, String)>,
    case: &str,
) {
    let gateway = start_gateway(BUILD, run_id).await;
    let replace = edits.clone();
    let policy: Policy = Arc::new(move |request: &Request| {
        if !sweep_listing(request, operation) {
            Act::Forward(Edit::None)
        } else if request.param(continues_with(operation)).is_some() {
            Act::Answer(cut_listing_page())
        } else {
            Act::Forward(Edit::Replace(replace.clone()))
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(&format!("fatal: oracle on {operation:?}: listed "), case);
    let record = relay.exchanges();
    let first = position(&record, "the sweep's first listing page", |e| {
        sweep_listing(&e.request, operation)
    });
    assert!(
        record[first].by == By::Gateway && record[first].flipped,
        "{case}: the relay did not edit the gateway's page"
    );
    let page = reply(&record[first]);
    assert_eq!(page.status, 200, "{case}: page 1");
    let body = String::from_utf8_lossy(&page.body);
    assert!(
        body.contains("<IsTruncated>true</IsTruncated>"),
        "{case}: the edited page does not say more keys follow"
    );
    for (from, _) in &edits {
        assert!(!body.contains(from.as_str()), "{case}: {from:?} still sent");
    }
    assert_last(&record, first, case);
    assert!(
        !record
            .iter()
            .any(|e| e.request.param(continues_with(operation)).is_some()),
        "{case}: the run asked for the page after the first"
    );
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v2_page_naming_a_key_never_written_is_oracle_before_its_next_page() {
    let run_id = "smoke-b-list-extra-v2";
    let edits = vec![(
        format!("{run_id}/s1/1</Key>"),
        format!("{run_id}/s1/7</Key>"),
    )];
    let case = "(B) ListObjectsV2 page 1 names a key never written";
    first_listing_page_disagrees(Operation::ListObjectsV2, run_id, edits, case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v2_page_naming_a_key_twice_is_oracle_before_its_next_page() {
    let run_id = "smoke-b-list-twice-v2";
    let edits = vec![
        (
            format!("{run_id}/s1/1</Key>"),
            format!("{run_id}/s1/0</Key>"),
        ),
        ("<Size>1</Size>".to_string(), "<Size>0</Size>".to_string()),
    ];
    let case = "(B) ListObjectsV2 page 1 names a key twice";
    first_listing_page_disagrees(Operation::ListObjectsV2, run_id, edits, case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v2_page_with_a_wrong_size_is_oracle_before_its_next_page() {
    let run_id = "smoke-b-list-size-v2";
    let edits = vec![("<Size>1</Size>".to_string(), "<Size>7</Size>".to_string())];
    let case = "(B) ListObjectsV2 page 1 lists a key with another size";
    first_listing_page_disagrees(Operation::ListObjectsV2, run_id, edits, case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_list_objects_v1_page_naming_a_key_never_written_is_oracle_before_its_next_page() {
    let run_id = "smoke-b-list-extra-v1";
    let edits = vec![(
        format!("{run_id}/s1/1</Key>"),
        format!("{run_id}/s1/7</Key>"),
    )];
    let case = "(B) ListObjects page 1 names a key never written";
    first_listing_page_disagrees(Operation::ListObjects, run_id, edits, case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_key_listed_again_on_a_later_page_is_oracle_before_the_page_after_it() {
    // Page 1 of the sweep's ListObjectsV2 comes back as the gateway sent it (`s1/0` and `s1/1`,
    // more to follow). The page it continues to is the relay's own: `s1/1` again, with its
    // size, and more to follow from a token of the relay's, whose page, were it asked for, would
    // be cut off. No entry of either page is wrong on its own; together they list `s1/1` twice.
    const MORE: &str = "wyrd-test-more";
    let run_id = "smoke-b-list-again";
    let gateway = start_gateway(BUILD, run_id).await;
    // Page 2 echoes the token it was asked from, as the gateway's own pages do.
    let page_2 = move |token: &str| {
        format!(
            "{XML_DECL}<ListBucketResult xmlns=\"{S3_NS}\"><Name>{BUCKET}</Name>\
             <Prefix>{run_id}/</Prefix><KeyCount>1</KeyCount><MaxKeys>2</MaxKeys>\
             <IsTruncated>true</IsTruncated><ContinuationToken>{token}</ContinuationToken>\
             <NextContinuationToken>{MORE}</NextContinuationToken>\
             <Contents><Key>{run_id}/s1/1</Key><Size>1</Size></Contents></ListBucketResult>"
        )
    };
    let policy: Policy = Arc::new(move |request: &Request| {
        if !sweep_listing(request, Operation::ListObjectsV2) {
            return Act::Forward(Edit::None);
        }
        match request.param("continuation-token") {
            None => Act::Forward(Edit::None),
            Some(MORE) => Act::Answer(cut_listing_page()),
            Some(token) => Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                page_2(token).as_bytes(),
            )),
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(B) a key listed again on a later ListObjectsV2 page";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output("fatal: oracle on ListObjectsV2: listed ", case);
    let record = relay.exchanges();
    let first = position(&record, "the sweep's first listing page", |e| {
        sweep_listing(&e.request, Operation::ListObjectsV2)
    });
    let page = reply(&record[first]);
    assert!(
        record[first].by == By::Gateway
            && page.status == 200
            && String::from_utf8_lossy(&page.body).contains(&format!("{run_id}/s1/1</Key>")),
        "{case}: page 1 is not the gateway's, listing s1/1"
    );
    let second = position(&record, "the page after the first", |e| {
        sweep_listing(&e.request, Operation::ListObjectsV2)
            && e.request.param("continuation-token").is_some()
    });
    assert_eq!(
        record[second].by,
        By::Relay,
        "{case}: page 2 is not the relay's"
    );
    assert_last(&record, second, case);
    assert!(
        !record
            .iter()
            .any(|e| e.request.param("continuation-token") == Some(MORE)),
        "{case}: the run asked for the page after the second"
    );
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b_a_listing_that_never_ends_is_inconclusive_at_the_page_limit() {
    // Every page of the sweep's ListObjectsV2 says more keys follow and lists none.
    let run_id = "smoke-b-list-endless";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(move |request: &Request| {
        if sweep_listing(request, Operation::ListObjectsV2) {
            // Each page echoes the token it was asked from, as the gateway's own pages do.
            let echo = request
                .param("continuation-token")
                .map_or(String::new(), |token| {
                    format!("<ContinuationToken>{token}</ContinuationToken>")
                });
            let body = format!(
                "{XML_DECL}<ListBucketResult xmlns=\"{S3_NS}\"><Name>{BUCKET}</Name>\
                 <Prefix>{run_id}/</Prefix><KeyCount>0</KeyCount><MaxKeys>2</MaxKeys>\
                 <IsTruncated>true</IsTruncated>{echo}\
                 <NextContinuationToken>more</NextContinuationToken></ListBucketResult>"
            );
            Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(B) a listing that never ends";
    ran.expect_code(EXIT_INCONCLUSIVE, case);
    assert!(
        ran.stderr.contains(&format!(
            "smoke INCONCLUSIVE — ListObjectsV2 not proved: no answer: the listing was still \
             truncated after {MAX_LISTING_PAGES} pages"
        )),
        "{case}: the outcome does not say why:\n{}",
        ran.stderr
    );
    let record = relay.exchanges();
    let pages: Vec<usize> = (0..record.len())
        .filter(|&i| sweep_listing(&record[i].request, Operation::ListObjectsV2))
        .collect();
    assert_eq!(
        pages.len(),
        MAX_LISTING_PAGES,
        "{case}: the run asked for {} pages",
        pages.len()
    );
    let last = *pages.last().expect("a listing page");
    assert_last(&record, last, case);
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

// --- (C) the version source ----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_the_release_comes_from_the_server_header_or_the_flag_and_an_unknown_one_writes_nothing()
{
    // `--server-version` wins over a header that names no release, and the run passes.
    let run_id = "smoke-c-given";
    let gateway = start_gateway("unknown", run_id).await;
    let relay = Relay::free(gateway.addr).await;
    let ran = smoke(&relay, run_id, &[], &[("server-version", BUILD)]).await;
    ran.expect_code(EXIT_OK, "(C) --server-version given");
    ran.expect_in_output(&format!("server-version = {BUILD} (given)"), "(C) given");
    assert!(
        !ran.both().contains("(from Server header)"),
        "(C) the flag did not win:\n{}",
        ran.both()
    );

    // A header that names no release, or none at all, and no flag: nothing is written.
    let mut cases: Vec<(&str, &str, bool)> = vec![
        ("unknown", "smoke-c-unknown", false),
        ("0.0.0+git.unknown", "smoke-c-git-unknown", false),
        (
            "0.0.0+git.unknown.dirty",
            "smoke-c-git-unknown-dirty",
            false,
        ),
    ];
    cases.push((BUILD, "smoke-c-no-header", true));
    for (version, run_id, strip) in cases {
        let gateway = start_gateway(version, run_id).await;
        let policy: Policy = if strip {
            Arc::new(|_: &Request| Act::Forward(Edit::Strip("server")))
        } else {
            Arc::new(|_: &Request| Act::Forward(Edit::None))
        };
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        let case = format!("(C) Server {version:?}, stripped {strip}");
        ran.expect_code(EXIT_INCONCLUSIVE, &case);
        ran.expect_in_output("`--server-version`", &case);
        assert!(
            !relay.exchanges().is_empty(),
            "{case}: the run never asked the endpoint"
        );
        assert!(relay.mutating().is_empty(), "{case}: a write was sent");
    }

    // A value that names no version is a usage error, before any connection.
    let gateway = start_gateway(BUILD, "smoke-c-banana").await;
    let relay = Relay::free(gateway.addr).await;
    let ran = smoke(
        &relay,
        "smoke-c-banana",
        &[],
        &[("server-version", "banana")],
    )
    .await;
    ran.expect_code(EXIT_USAGE, "(C) banana");
    ran.expect_in_output("`--server-version`", "(C) banana");
    ran.expect_in_output("banana", "(C) banana");
    assert!(
        !ran.stderr.contains("unrecognised flag"),
        "(C) banana: the flag itself was refused:\n{}",
        ran.stderr
    );
    assert_eq!(relay.accepted(), 0, "(C) banana opened a connection");

    // A release no profile covers: nothing is written.
    let gateway = start_gateway(BUILD, "smoke-c-nine").await;
    let relay = Relay::free(gateway.addr).await;
    let ran = smoke(&relay, "smoke-c-nine", &[], &[("server-version", "9.0.0")]).await;
    ran.expect_code(EXIT_INCONCLUSIVE, "(C) 9.0.0");
    ran.expect_in_output("9.0.0", "(C) 9.0.0");
    assert!(relay.mutating().is_empty(), "(C) 9.0.0: a write was sent");
}

// --- (D) it touches only what it wrote ------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_an_occupied_run_prefix_refuses_the_run_and_writes_nothing() {
    let run_id = "smoke-d-occupied";
    let gateway = start_gateway(BUILD, run_id).await;
    let planted_key = format!("{run_id}/planted");
    let planted_bytes = b"someone else's".to_vec();
    put(&direct(&gateway, BUCKET), &planted_key, &planted_bytes).await;
    let relay = Relay::free(gateway.addr).await;

    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_USAGE, "(D) occupied prefix");
    ran.expect_in_output(
        &format!("{run_id}/"),
        "(D) occupied prefix names the prefix",
    );
    ran.expect_in_output("`--run-id`", "(D) occupied prefix names --run-id");
    assert!(
        !relay.exchanges().is_empty(),
        "(D) occupied prefix: the run never asked the endpoint"
    );
    assert!(
        relay.mutating().is_empty(),
        "(D) occupied prefix: a write was sent"
    );
    let mut only = BTreeMap::new();
    only.insert(planted_key, planted_bytes);
    assert_eq!(
        contents(&gateway, BUCKET, &format!("{run_id}/")).await,
        Some(only),
        "(D) the planted object is not untouched and alone"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_key_a_stale_guard_listing_missed_is_found_before_its_write_and_never_touched() {
    // A key is planted where the run's first object goes; the relay answers the listing of the
    // run prefix before any write with an empty page, scoped right, as a stale one would. The
    // `HEAD` and the GET the run sends before it records and writes each key find it: the
    // `HEAD`, or, where the relay answers that `HEAD` 404 as a stale one would too, the GET.
    // FAIL, `oracle` on the one that found it, that request the last, nothing sent that could
    // write the key, its bytes as planted, and the key never reported as the run's.
    for (run_id, stale_head) in [("smoke-d-stale-guard", false), ("smoke-d-stale-head", true)] {
        let gateway = start_gateway(BUILD, run_id).await;
        let planted_key = format!("{run_id}/s1/0");
        let planted_bytes = b"someone else's".to_vec();
        put(&direct(&gateway, BUCKET), &planted_key, &planted_bytes).await;
        let target = planted_key.clone();
        let policy: Policy = Arc::new(move |request: &Request| {
            if prefix_guard(request) {
                let body = format!(
                    "{XML_DECL}<ListBucketResult xmlns=\"{S3_NS}\"><Name>{BUCKET}</Name>\
                     <Prefix>{run_id}/</Prefix><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys>\
                     <IsTruncated>false</IsTruncated></ListBucketResult>"
                );
                let server = format!("wyrd/{BUILD}");
                Act::Answer(answer(
                    "200 OK",
                    &[("Content-Type", "application/xml"), ("Server", &server)],
                    body.as_bytes(),
                ))
            } else if stale_head
                && request.operation() == Operation::HeadObject
                && request.key() == Some(target.as_str())
            {
                Act::Answer(answer("404 Not Found", &[], b""))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        let (operation, found_by) = if stale_head {
            (Operation::GetObject, "GetObject")
        } else {
            (Operation::HeadObject, "HeadObject")
        };
        let case = format!("(D) a key the stale guard listing missed, found by {found_by}");
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output(
            &format!("fatal: oracle on {found_by}: before the run wrote {planted_key:?}"),
            &case,
        );
        let record = relay.exchanges();
        let found = position(&record, "the request that found the planted key", |e| {
            e.request.operation() == operation
                && e.request.key() == Some(planted_key.as_str())
                && e.by == By::Gateway
        });
        assert_eq!(
            reply(&record[found]).status,
            200,
            "{case}: the gateway did not find the planted key"
        );
        assert_last(&record, found, &case);
        assert!(
            relay.mutating().is_empty(),
            "{case}: a write was sent before the run stopped"
        );
        assert!(
            !ran.stdout
                .contains(&format!("left in place: {planted_key:?}")),
            "{case}: the planted key is reported as the run's"
        );
        let mut only = BTreeMap::new();
        only.insert(planted_key, planted_bytes);
        assert_eq!(
            contents(&gateway, BUCKET, &format!("{run_id}/")).await,
            Some(only),
            "{case}: the planted object is not untouched and alone"
        );
    }
}

/// Whether `request` is the listing of the run prefix that comes before any write: one key, of
/// `--bucket` (the probe-bucket listing also asks one key, of the probe bucket).
fn prefix_guard(request: &Request) -> bool {
    prefix_guard_of(request, BUCKET)
}

/// [`prefix_guard`] for a run whose `--bucket` is `bucket`.
fn prefix_guard_of(request: &Request, bucket: &str) -> bool {
    request.operation() == Operation::ListObjectsV2
        && request.target().0 == bucket
        && request.param("max-keys") == Some("1")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_prefix_guard_listing_answered_201_is_protocol_and_nothing_follows() {
    // The guard's listing comes back 201, its body (an empty listing of the prefix) and every
    // header kept, `Server` included. Every other request would be forwarded.
    let run_id = "smoke-d-guard-201";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        if prefix_guard(request) {
            Act::Forward(Edit::Status("201 Created"))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) the prefix guard's listing answered 201";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(
        "fatal: protocol on ListObjectsV2: the listing of the run prefix before any write: \
         answered 201; the row defines 200",
        case,
    );
    ran.expect_in_output("written: nothing (stopped before any write)", case);
    ran.expect_in_output(
        &format!("server-version = {BUILD} (from Server header)"),
        case,
    );
    let record = relay.exchanges();
    let guard = position(&record, "the prefix guard's listing", |e| {
        prefix_guard(&e.request)
    });
    assert_eq!(
        guard, 0,
        "{case}: the guard was not the run's first request"
    );
    let page = reply(&record[guard]);
    assert_eq!(page.status, 201, "{case}: not answered 201");
    assert!(
        record[guard].by == By::Gateway
            && String::from_utf8_lossy(&page.body).contains("<ListBucketResult"),
        "{case}: the 201 is not the gateway's listing"
    );
    assert_last(&record, guard, case);
    assert!(relay.mutating().is_empty(), "{case}: a write was sent");
    assert_eq!(
        contents(&gateway, BUCKET, &format!("{run_id}/")).await,
        Some(BTreeMap::new()),
        "{case}: something was written under the run prefix"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_prefix_guard_listing_that_groups_keys_is_protocol_and_nothing_is_written() {
    // A key is already under the run prefix, and the relay answers the guard's listing (which
    // sends no delimiter) with a page that hides it behind a `<CommonPrefixes>`: no `<Contents>`,
    // not truncated. Read as its `<Contents>` alone, the page says the prefix holds nothing;
    // the run must not take it so. It is `protocol` on `ListObjectsV2`, FAIL, nothing written,
    // and the planted key untouched.
    let run_id = "smoke-d-guard-grouped";
    let gateway = start_gateway(BUILD, run_id).await;
    let planted_key = format!("{run_id}/s1/0");
    let planted_bytes = b"someone else's".to_vec();
    put(&direct(&gateway, BUCKET), &planted_key, &planted_bytes).await;
    let grouped = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult><Name>{BUCKET}</Name><Prefix>{run_id}/</Prefix><KeyCount>1</KeyCount>\
         <MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>\
         <CommonPrefixes><Prefix>{run_id}/s1/</Prefix></CommonPrefixes></ListBucketResult>"
    );
    let server = format!("wyrd/{BUILD}");
    let page = answer(
        "200 OK",
        &[("Content-Type", "application/xml"), ("Server", &server)],
        grouped.as_bytes(),
    );
    let policy: Policy = Arc::new(move |request: &Request| {
        if prefix_guard(request) {
            Act::Answer(page.clone())
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) the prefix guard's listing groups keys under <CommonPrefixes>";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(
        "fatal: protocol on ListObjectsV2: the listing of the run prefix before any write",
        case,
    );
    ran.expect_in_output("<CommonPrefixes>", case);
    ran.expect_in_output("written: nothing (stopped before any write)", case);
    let record = relay.exchanges();
    let guard = position(&record, "the prefix guard's listing", |e| {
        prefix_guard(&e.request)
    });
    assert_eq!(
        guard, 0,
        "{case}: the guard was not the run's first request"
    );
    assert_last(&record, guard, case);
    assert!(relay.mutating().is_empty(), "{case}: a write was sent");
    let mut only = BTreeMap::new();
    only.insert(planted_key, planted_bytes);
    assert_eq!(
        contents(&gateway, BUCKET, &format!("{run_id}/")).await,
        Some(only),
        "{case}: the planted object is not untouched and alone"
    );
}

/// The prefix guard's listing of `bucket` was the run's first and last request, answered `by`
/// with `status` and an `<Error>` whose code is `code`, and no write was sent.
fn assert_only_the_guard(relay: &Relay, bucket: &str, by: By, status: u16, code: &str, case: &str) {
    let record = relay.exchanges();
    let guard = position(&record, "the prefix guard's listing", |e| {
        prefix_guard_of(&e.request, bucket)
    });
    assert_eq!(
        guard, 0,
        "{case}: the guard was not the run's first request"
    );
    assert_last(&record, guard, case);
    assert_eq!(record[guard].by, by, "{case}: not answered by {by:?}");
    let page = reply(&record[guard]);
    assert_eq!(page.status, status, "{case}: the guard's answer's status");
    assert_eq!(
        page.code().as_deref(),
        Some(code),
        "{case}: the guard's answer's <Code>"
    );
    assert!(relay.mutating().is_empty(), "{case}: a write was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_credentials_the_gateway_refuses_are_a_usage_error_after_the_guard_listing_alone() {
    // The gateway verifies SigV4 before it reads anything else (`crates/gateway-s3/src/lib.rs`,
    // `sigv4::verify`): a wrong secret signs wrong, 403 `SignatureDoesNotMatch`; an access key
    // id it does not hold is 403 `InvalidAccessKeyId`. Either puts the invocation at fault, so
    // the run is refused (exit 2) naming the variable to check, after the guard listing and
    // nothing else, the release still read off the 403's `Server` header.
    // (name, the pair, the gateway's code, the variable the refusal names)
    let cases = [
        (
            "wrong-secret",
            (ACCESS_KEY, "not-the-secret-the-gateway-holds-EXAMPLE"),
            "SignatureDoesNotMatch",
            "AWS_SECRET_ACCESS_KEY",
        ),
        (
            "unknown-key",
            ("AKIANOSUCHKEY000EXAMPLE", SECRET_KEY),
            "InvalidAccessKeyId",
            "AWS_ACCESS_KEY_ID",
        ),
    ];
    for (name, credentials, code, variable) in cases {
        let run_id = format!("smoke-d-{name}");
        let gateway = start_gateway(BUILD, &run_id).await;
        let before = outside_the_run(&gateway, &run_id).await;
        let relay = Relay::free(gateway.addr).await;
        let ran = run_as(argv(relay.addr, &run_id, &[], &[]), credentials).await;
        let case = format!("(D) {name}: credentials the gateway refuses");
        ran.expect_code(EXIT_USAGE, &case);
        ran.expect_in_output(
            &format!(
                "refused: the listing of the run prefix \"{run_id}/\" before any write answered \
                 HTTP 403"
            ),
            &case,
        );
        ran.expect_in_output(&format!("an S3 error, code {code}"), &case);
        ran.expect_in_output(credentials.0, &case);
        ran.expect_in_output(variable, &case);
        ran.expect_in_output("The run wrote nothing", &case);
        ran.expect_in_output("written: nothing (refused before any write)", &case);
        ran.expect_in_output(
            &format!("server-version = {BUILD} (from Server header)"),
            &case,
        );
        assert!(
            !ran.both().contains(credentials.1),
            "{case}: the secret is in the output"
        );
        assert_only_the_guard(&relay, BUCKET, By::Gateway, 403, code, &case);
        assert_eq!(
            contents(&gateway, BUCKET, &format!("{run_id}/")).await,
            Some(BTreeMap::new()),
            "{case}: something was written under the run prefix"
        );
        assert_eq!(
            outside_the_run(&gateway, &run_id).await,
            before,
            "{case}: a key outside the run changed"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_region_the_gateway_does_not_serve_is_a_usage_error_after_the_guard_listing_alone() {
    // The gateway checks the credential scope's region against its own before the signature
    // (`crates/gateway-s3/src/sigv4.rs`, `verify_headers`) and refuses a mismatch 403
    // `AuthorizationHeaderMalformed`: a wrong `--region`, so the run is refused (exit 2) naming
    // the flag, after the guard listing and nothing else, not judged FAIL against an endpoint
    // that answered rightly.
    let run_id = "smoke-d-wrong-region";
    let gateway = start_gateway(BUILD, run_id).await;
    let before = outside_the_run(&gateway, run_id).await;
    let relay = Relay::free(gateway.addr).await;
    let wrong = "eu-north-9";
    let ran = smoke(&relay, run_id, &[("region", wrong)], &[]).await;
    let case = "(D) a --region the gateway does not serve";
    ran.expect_code(EXIT_USAGE, case);
    ran.expect_in_output(
        &format!(
            "refused: the listing of the run prefix \"{run_id}/\" before any write answered \
             HTTP 403"
        ),
        case,
    );
    ran.expect_in_output("an S3 error, code AuthorizationHeaderMalformed", case);
    ran.expect_in_output(
        &format!("the likely cause is a `--region` {wrong:?} the endpoint does not serve"),
        case,
    );
    ran.expect_in_output("The run wrote nothing", case);
    ran.expect_in_output("written: nothing (refused before any write)", case);
    ran.expect_in_output(
        &format!("server-version = {BUILD} (from Server header)"),
        case,
    );
    assert!(
        !ran.both().contains(SECRET_KEY),
        "{case}: the secret is in the output"
    );
    assert_only_the_guard(
        &relay,
        BUCKET,
        By::Gateway,
        403,
        "AuthorizationHeaderMalformed",
        case,
    );
    assert_eq!(
        contents(&gateway, BUCKET, &format!("{run_id}/")).await,
        Some(BTreeMap::new()),
        "{case}: something was written under the run prefix"
    );
    assert_eq!(
        outside_the_run(&gateway, run_id).await,
        before,
        "{case}: a key outside the run changed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_bucket_the_gateway_does_not_hold_is_a_usage_error_after_the_guard_listing_alone() {
    // The gateway answers a listing of a bucket with no record 404 `NoSuchBucket`: a wrong
    // `--bucket`, refused (exit 2) naming the flag, after the guard listing and nothing else.
    let run_id = "smoke-d-no-such-bucket";
    let gateway = start_gateway(BUILD, run_id).await;
    let before = outside_the_run(&gateway, run_id).await;
    let relay = Relay::free(gateway.addr).await;
    let missing = "validate-no-such-bucket";
    let ran = smoke(&relay, run_id, &[("bucket", missing)], &[]).await;
    let case = "(D) a --bucket the gateway does not hold";
    ran.expect_code(EXIT_USAGE, case);
    ran.expect_in_output(
        &format!(
            "refused: the listing of the run prefix \"{run_id}/\" before any write answered \
             HTTP 404"
        ),
        case,
    );
    ran.expect_in_output("an S3 error, code NoSuchBucket", case);
    ran.expect_in_output(
        &format!(
            "the endpoint holds no bucket {missing:?}; the likely cause is a wrong `--bucket`"
        ),
        case,
    );
    ran.expect_in_output("written: nothing (refused before any write)", case);
    assert_only_the_guard(&relay, missing, By::Gateway, 404, "NoSuchBucket", case);
    assert_eq!(
        contents(&gateway, missing, "").await,
        None,
        "{case}: the bucket the run named now exists"
    );
    assert_eq!(
        outside_the_run(&gateway, run_id).await,
        before,
        "{case}: a key outside the run changed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_only_an_error_that_puts_the_invocation_at_fault_refuses_the_guard_listing() {
    // The relay answers the guard listing itself with an `<Error>` document, `Server` header
    // kept so a release selects, and would forward everything else. `AccessDenied` at a 4xx
    // and `PermanentRedirect` at S3's 301 refuse the run (exit 2) as the gateway's own refusals
    // do; a 4xx under another code (`RequestTimeTooSkewed`: #745's), a 5xx, or a 301 under
    // another code is the endpoint's to answer for, and the row judges it: FAIL `protocol`,
    // as the 201 is. Each ends at the guard listing with nothing written.
    // (status line, code, exit status)
    let cases = [
        ("403 Forbidden", "AccessDenied", EXIT_USAGE),
        ("301 Moved Permanently", "PermanentRedirect", EXIT_USAGE),
        ("403 Forbidden", "RequestTimeTooSkewed", EXIT_FAIL),
        ("500 Internal Server Error", "AccessDenied", EXIT_FAIL),
        ("301 Moved Permanently", "AccessDenied", EXIT_FAIL),
    ];
    let server = format!("wyrd/{BUILD}");
    for (status, code, exit) in cases {
        let run_id = format!(
            "smoke-d-guard-{}-{}",
            &status[..3],
            code.to_ascii_lowercase()
        );
        let gateway = start_gateway(BUILD, &run_id).await;
        let before = outside_the_run(&gateway, &run_id).await;
        let server = server.clone();
        let policy: Policy = Arc::new(move |request: &Request| {
            if prefix_guard(request) {
                let body = format!(
                    "{XML_DECL}<Error><Code>{code}</Code><Message>injected</Message>\
                     <BucketName>{BUCKET}</BucketName></Error>"
                );
                Act::Answer(answer(
                    status,
                    &[("Content-Type", "application/xml"), ("Server", &server)],
                    body.as_bytes(),
                ))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, &run_id, &[], &[]).await;
        let case = format!("(D) the guard listing answered {status} {code}");
        ran.expect_code(exit, &case);
        let numeric: u16 = status[..3].parse().expect("a status");
        if exit == EXIT_USAGE {
            ran.expect_in_output(
                &format!(
                    "refused: the listing of the run prefix \"{run_id}/\" before any write \
                     answered HTTP {numeric}"
                ),
                &case,
            );
            ran.expect_in_output(&format!("an S3 error, code {code}"), &case);
            ran.expect_in_output("written: nothing (refused before any write)", &case);
        } else {
            // The row words a 4xx or a 301 ("the row defines 200") and a 5xx ("a 5xx the row
            // does not declare") differently; the class, the operation and the status are
            // what this leg pins.
            ran.expect_in_output(
                &format!(
                    "fatal: protocol on ListObjectsV2: the listing of the run prefix before any \
                     write: answered {numeric}"
                ),
                &case,
            );
            ran.expect_in_output("written: nothing (stopped before any write)", &case);
        }
        ran.expect_in_output(
            &format!("server-version = {BUILD} (from Server header)"),
            &case,
        );
        assert_only_the_guard(&relay, BUCKET, By::Relay, numeric, code, &case);
        assert_eq!(
            contents(&gateway, BUCKET, &format!("{run_id}/")).await,
            Some(BTreeMap::new()),
            "{case}: something was written under the run prefix"
        );
        assert_eq!(
            outside_the_run(&gateway, &run_id).await,
            before,
            "{case}: a key outside the run changed"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_bulk_delete_acknowledged_and_not_done_is_oracle_and_leaves_the_keys_listed() {
    let run_id = "smoke-d-ack";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        if request.operation() == Operation::DeleteObjects {
            let mut body = format!("{XML_DECL}<DeleteResult xmlns=\"{S3_NS}\">");
            for key in request.delete_keys() {
                body.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
            }
            body.push_str("</DeleteResult>");
            Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(D) acknowledged, not done");
    ran.expect_in_output(
        "fatal: oracle on DeleteObjects",
        "(D) acknowledged, not done",
    );
    let record = relay.exchanges();
    let faked = position(&record, "bulk delete answered by the relay", |e| {
        e.request.operation() == Operation::DeleteObjects && e.by == By::Relay
    });
    let keys = record[faked].request.delete_keys();
    assert!(keys.len() >= 2, "(D) the bulk delete named {keys:?}");
    // One follow-up, of the first key: it found the key, and the run sent nothing more.
    let follow_up = faked + 1;
    assert!(
        record.get(follow_up).is_some_and(|e| {
            e.request.operation() == Operation::HeadObject
                && e.request.key() == Some(keys[0].as_str())
                && reply(e).status == 200
        }),
        "(D) the bulk delete was not followed by a HEAD of {:?} that found it",
        keys[0]
    );
    assert_last(&record, follow_up, "(D) acknowledged, not done");
    ran.expect_in_output(&format!("{:?} answered 200", keys[0]), "(D) names the key");
    assert_still_there_and_listed(&ran, &record, &gateway, &keys, "(D) acknowledged, not done")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_malformed_404_after_a_faked_delete_proves_nothing_and_leaves_the_keys_listed() {
    // The bulk delete: acknowledged in full and not done, then every HEAD answered 404 with
    // bytes after its head.
    let run_id = "smoke-d-ack-bulk-404";
    let gateway = start_gateway(BUILD, run_id).await;
    let faked = Arc::new(AtomicBool::new(false));
    let policy: Policy = Arc::new(move |request: &Request| match request.operation() {
        Operation::DeleteObjects => {
            faked.store(true, Ordering::SeqCst);
            let mut body = format!("{XML_DECL}<DeleteResult xmlns=\"{S3_NS}\">");
            for key in request.delete_keys() {
                body.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
            }
            body.push_str("</DeleteResult>");
            Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        }
        Operation::HeadObject if faked.load(Ordering::SeqCst) => Act::Answer(malformed_404()),
        _ => Act::Forward(Edit::None),
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) bulk delete faked, 404 malformed";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output("fatal: protocol on DeleteObjects", case);
    let record = relay.exchanges();
    let bulk = position(&record, "bulk delete", |e| {
        e.request.operation() == Operation::DeleteObjects
    });
    let keys = record[bulk].request.delete_keys();
    assert!(keys.len() >= 2, "{case}: the bulk delete named {keys:?}");
    assert_last(&record, bulk + 1, case);
    assert_still_there_and_listed(&ran, &record, &gateway, &keys, case).await;

    // The single DELETE: answered 204 and not done, then its HEAD answered the same way.
    let run_id = "smoke-d-ack-one-404";
    let gateway = start_gateway(BUILD, run_id).await;
    let faked = Arc::new(AtomicBool::new(false));
    let policy: Policy = Arc::new(move |request: &Request| match request.operation() {
        Operation::DeleteObject => {
            faked.store(true, Ordering::SeqCst);
            Act::Answer(answer("204 No Content", &[], b""))
        }
        Operation::HeadObject if faked.load(Ordering::SeqCst) => Act::Answer(malformed_404()),
        _ => Act::Forward(Edit::None),
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) single delete faked, 404 malformed";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output("fatal: protocol on DeleteObject:", case);
    let record = relay.exchanges();
    let delete = position(&record, "single DELETE", |e| {
        e.request.operation() == Operation::DeleteObject
    });
    let key = record[delete]
        .request
        .key()
        .expect("the DELETE names a key")
        .to_string();
    assert!(
        record.get(delete + 1).is_some_and(|e| {
            e.request.operation() == Operation::HeadObject && e.request.key() == Some(key.as_str())
        }),
        "{case}: the DELETE of {key:?} was not followed by a HEAD of it"
    );
    assert_last(&record, delete + 1, case);
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

/// One run in which the relay answers the `HEAD` of the key the refused `CopyObject` probe
/// named with `reply`, and forwards everything else: the run FAILs with `class` on
/// `CopyObject`, the outcome naming the key and `says`; that `HEAD` is the last request; the key
/// is listed as left in place; and the sweep's objects, never deleted, are still on the gateway
/// as the run PUT them.
async fn probe_key_head_answered(reply: Vec<u8>, class: &str, says: &str, run_id: &str) {
    let gateway = start_gateway(BUILD, run_id).await;
    let probed = format!("{run_id}/s1/probe-CopyObject");
    let target = probed.clone();
    // Only the HEAD after the probe: the one before it, which claims the key, finds nothing.
    let probed_yet = Arc::new(AtomicBool::new(false));
    let policy: Policy = Arc::new(move |request: &Request| {
        if request.operation() == Operation::CopyObject && request.key() == Some(target.as_str()) {
            probed_yet.store(true, Ordering::SeqCst);
        }
        if request.operation() == Operation::HeadObject
            && request.key() == Some(target.as_str())
            && probed_yet.load(Ordering::SeqCst)
        {
            Act::Answer(reply.clone())
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = format!("(D) probe key's HEAD answered {says:?}");
    ran.expect_code(EXIT_FAIL, &case);
    ran.expect_in_output(&format!("fatal: {class} on CopyObject: "), &case);
    assert!(
        ran.stderr
            .contains(&format!("smoke FAIL — {class} on CopyObject: "))
            && ran.stderr.contains(&format!("{probed:?}"))
            && ran.stderr.contains(says),
        "{case}: the outcome does not say why:\n{}",
        ran.stderr
    );
    let record = relay.exchanges();
    let head = position(&record, "HEAD of the probe key", |e| {
        e.request.operation() == Operation::HeadObject
            && e.request.key() == Some(probed.as_str())
            && e.by == By::Relay
    });
    assert_last(&record, head, &case);
    assert_left_in_place(&ran, &probed);
    // The sweep's objects were never deleted: the run stopped before its deletes.
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), &case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_key_found_after_its_refused_probe_is_oracle() {
    // The gateway refused the copy, and a HEAD of the key it named answers 200: something wrote
    // a key the run was told was not written.
    let found = answer(
        "200 OK",
        &[("ETag", "\"d41d8cd98f00b204e9800998ecf8427e\"")],
        b"",
    );
    probe_key_head_answered(found, "oracle", "answered 200", "smoke-d-probe-200").await;
}

// What a delete's follow-up HEAD is held to, a probe key's HEAD is held to: a status other than
// 404 or a 2xx, or a 404 with bytes after its head, is `protocol`.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_key_head_answered_500_is_protocol() {
    let internal = answer("500 Internal Server Error", &[], b"");
    probe_key_head_answered(internal, "protocol", "answered 500", "smoke-d-probe-500").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_key_head_answered_a_malformed_404_is_protocol() {
    probe_key_head_answered(
        malformed_404(),
        "protocol",
        "answered 404 with a body that is not empty and whole",
        "smoke-d-probe-404",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_key_a_get_still_serves_after_its_delete_is_oracle_and_left_in_place() {
    // The gateway deletes the key the single DELETE names and the HEAD after it finds it gone;
    // the relay then answers the GET of it that follows with its bytes, as a stale cache in
    // front of the endpoint would. FAIL, `oracle` on `DeleteObject`, that GET the last request,
    // the key left in place.
    let run_id = "smoke-d-stale-get";
    let gateway = start_gateway(BUILD, run_id).await;
    let deleted: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&deleted);
    let policy: Policy = Arc::new(move |request: &Request| {
        let mut deleted = seen.lock().expect("lock");
        match (request.operation(), request.key()) {
            (Operation::DeleteObject, Some(key)) if !request.has_operation_query() => {
                deleted.get_or_insert_with(|| key.to_owned());
                Act::Forward(Edit::None)
            }
            (Operation::GetObject, Some(key))
                if deleted.as_deref() == Some(key)
                    && request.header("range").is_none()
                    && request.header("if-none-match").is_none() =>
            {
                Act::Answer(answer(
                    "200 OK",
                    &[("ETag", "\"d41d8cd98f00b204e9800998ecf8427e\"")],
                    b"",
                ))
            }
            _ => Act::Forward(Edit::None),
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) a GET serves a key after its delete and a HEAD found it gone";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(
        "fatal: oracle on DeleteObject: a key the DeleteObject deleted: ",
        case,
    );
    let record = relay.exchanges();
    let key = deleted
        .lock()
        .expect("lock")
        .clone()
        .expect("a single DELETE was sent");
    let stale = position(&record, "the GET the relay answered", |e| {
        e.request.operation() == Operation::GetObject && e.by == By::Relay
    });
    let head = stale - 1;
    assert!(
        record[head].request.operation() == Operation::HeadObject
            && record[head].request.key() == Some(key.as_str())
            && record[head].by == By::Gateway
            && reply(&record[head]).status == 404,
        "{case}: the GET did not follow a HEAD of {key:?} the gateway answered 404"
    );
    assert_last(&record, stale, case);
    ran.expect_in_output("still served", case);
    assert_left_in_place(&ran, &key);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_fatal_delete_answer_gets_no_follow_up() {
    let internal = || {
        let body = format!(
            "{XML_DECL}<Error><Code>InternalError</Code><Message>injected</Message></Error>"
        );
        answer(
            "500 Internal Server Error",
            &[("Content-Type", "application/xml")],
            body.as_bytes(),
        )
    };
    for (operation, run_id) in [
        (Operation::DeleteObjects, "smoke-d-500-bulk"),
        (Operation::DeleteObject, "smoke-d-500-one"),
    ] {
        let gateway = start_gateway(BUILD, run_id).await;
        let policy: Policy = Arc::new(move |request: &Request| {
            if request.operation() == operation {
                Act::Answer(internal())
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        let case = format!("(D) {operation:?} answered 500");
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output(&format!("fatal: protocol on {operation:?}:"), &case);
        let record = relay.exchanges();
        let delete = position(&record, "the delete", |e| {
            e.request.operation() == operation
        });
        assert_last(&record, delete, &case);
        // The bulk delete comes after the single one, which deleted its key.
        let keys = match operation {
            Operation::DeleteObjects => record[delete].request.delete_keys(),
            _ => put_keys(&record, run_id),
        };
        assert_still_there_and_listed(&ran, &record, &gateway, &keys, &case).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_delete_result_cut_after_the_deadline_is_inconclusive_with_nothing_left() {
    // The bulk delete is done, and its answer reaches the client late and cut: the run has
    // lasted its `--duration` by then, every key it wrote is proved deleted, and the matrix
    // proved every row but DeleteObjects.
    let run_id = "smoke-d-cut";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        if request.operation() == Operation::DeleteObjects {
            Act::Forward(Edit::CutLate(Duration::from_millis(1500)))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) <DeleteResult> cut after the deadline";
    ran.expect_code(EXIT_INCONCLUSIVE, case);
    assert!(
        ran.stderr.contains(
            "smoke INCONCLUSIVE — DeleteObjects not proved: the <DeleteResult> was cut off"
        ),
        "{case}: the outcome does not say why:\n{}",
        ran.stderr
    );
    ran.expect_in_output("  sweeps = 1\n", case);
    ran.expect_in_output("left in place: nothing", case);
    let record = relay.exchanges();
    let bulk = position(&record, "bulk delete", |e| {
        e.request.operation() == Operation::DeleteObjects
    });
    for key in record[bulk].request.delete_keys() {
        assert!(
            record[bulk + 1..].iter().any(|e| {
                e.request.operation() == Operation::HeadObject
                    && e.request.key() == Some(key.as_str())
                    && reply(e).status == 404
            }),
            "{case}: {key:?} was not proved deleted"
        );
    }
    assert_eq!(
        contents(&gateway, BUCKET, &format!("{run_id}/")).await,
        Some(BTreeMap::new()),
        "{case}: keys are left under the run prefix"
    );
}

/// One run in which the gateway takes the run's first PUT whole and stores it, and the relay
/// frames the gateway's own answer chunked ([`Edit::Rechunked`]), `after` where its chunks would
/// be, and closes. Checked here, whatever `after` is: that PUT is the run's last request; the
/// answer the client got is the gateway's `200` with its strong `ETag`, chunked, declaring no
/// length; and the key is on the gateway as the run sent it and listed as left in place.
async fn put_answer_rechunked(after: &'static [u8], run_id: &str, case: &str) -> Ran {
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(move |request: &Request| {
        if request.operation() == Operation::PutObject {
            Act::Forward(Edit::Rechunked(after))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let record = relay.exchanges();
    let put = position(&record, "PUT", |e| {
        e.request.operation() == Operation::PutObject
    });
    assert_last(&record, put, case);
    let answer = reply(&record[put]);
    assert_eq!(
        (record[put].by, answer.status),
        (By::Gateway, 200),
        "{case}: the PUT's answer"
    );
    let etag = answer.header("etag").unwrap_or_default();
    assert!(
        etag.len() > 2 && etag.starts_with('"') && etag.ends_with('"'),
        "{case}: the answer carries no strong ETag: {etag:?}"
    );
    assert_eq!(
        (
            answer.header("transfer-encoding"),
            answer.header("content-length")
        ),
        (Some("chunked"), None),
        "{case}: the answer's framing"
    );
    let key = record[put].request.key().expect("the PUT's key").to_owned();
    assert_still_there_and_listed(&ran, &record, &gateway, &[key], case).await;
    ran
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_put_answer_its_connection_cut_is_inconclusive_and_its_key_is_kept() {
    // The upload was read whole and stored, and the answer's head is one the row passes. The
    // connection then closes before the terminal chunk of a body that is empty so far: nothing
    // that arrived is wrong, and where the answer ends was never seen.
    let case = "(D) a PUT's 200 lost before its terminal chunk";
    let ran = put_answer_rechunked(b"", "smoke-d-put-cut", case).await;
    ran.expect_code(EXIT_INCONCLUSIVE, case);
    // The reason is the client's own count: no body byte had arrived when the connection ended.
    assert!(
        ran.stderr.contains(
            "smoke INCONCLUSIVE — PutObject not proved: 200 cut off after the head: the \
             connection ended the response body after 0 bytes, before its framing did"
        ),
        "{case}: the outcome does not say why:\n{}",
        ran.stderr
    );
    ran.expect_in_output("  unproved: PutObject: 200 cut off after the head", case);
    assert!(
        !ran.stdout.contains("  fatal:"),
        "{case}: the report names a fatal fact:\n{}",
        ran.stdout
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_put_answer_with_bytes_that_are_wrong_stays_protocol() {
    // The same answer, with bytes after its head that no cut explains: a chunk-size line that
    // is not one, a chunk size no body has, and a chunk of one body byte (a PUT's success
    // carries none). Each is followed by the same close.
    for (after, what, run_id) in [
        (
            &b"zz\r\n"[..],
            "a chunk-size line that is not hex",
            "smoke-d-put-size",
        ),
        (
            &b"fffffffffffffffff\r\n"[..],
            "a chunk size past u64",
            "smoke-d-put-over",
        ),
        (&b"1\r\nx\r\n"[..], "one body byte", "smoke-d-put-byte"),
    ] {
        let case = format!("(D) a PUT's 200 followed by {what}");
        let ran = put_answer_rechunked(after, run_id, &case).await;
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output("fatal: protocol on PutObject:", &case);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_put_answered_before_its_upload_was_read_never_passes() {
    // The relay answers the PUT of the 64 KiB object on its request head alone ([`Early`]): a
    // whole `200` with a strong `ETag`, written before it has read the upload, which never
    // reaches the gateway. An endpoint that does this cannot pass, by one of two facts.
    //
    // What the client measures is whether its own source had ended when the head arrived, and
    // that is all it can measure. Had it not, the answer is early: `protocol` on `PutObject`,
    // and the PUT is the run's last request. Had it (an upload this small is handed to the
    // socket whole before any answer can come back, so this is what a loopback run sees), the
    // head is one the row passes, and the run goes on to read the object back: the gateway
    // never got it, so the whole GET is answered `404` and that is the fatal fact, `oracle` on
    // `GetObject`, and the run's last request.
    let run_id = "smoke-d-put-early";
    let case = "(D) a PUT answered 200 before its upload was read";
    let gateway = start_gateway(BUILD, run_id).await;
    let target = format!("{run_id}/s1/65536");
    let early: Early = {
        let target = target.clone();
        Arc::new(move |request: &Request| {
            let picked = request.operation() == Operation::PutObject
                && request.key() == Some(target.as_str());
            picked.then(|| {
                answer(
                    "200 OK",
                    &[("ETag", "\"0123456789abcdef0123456789abcdef\"")],
                    b"",
                )
            })
        })
    };
    let forward: Policy = Arc::new(|_: &Request| Act::Forward(Edit::None));
    let relay = Relay::start_with(gateway.addr, forward, Some(early)).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let record = relay.exchanges();
    let put = position(&record, "PUT answered by the relay", |e| e.by == By::Relay);
    assert_eq!(
        (
            record[put].request.operation(),
            record[put].request.key(),
            reply(&record[put]).status
        ),
        (Operation::PutObject, Some(target.as_str()), 200),
        "{case}: what the relay answered"
    );
    // The mode is what it says: the answer was on its way with most of the upload unread.
    assert!(
        record[put].request.body.len() < 65536,
        "{case}: the relay had read all {} bytes of the upload when it answered",
        record[put].request.body.len()
    );
    assert_eq!(
        object(&direct(&gateway, BUCKET), &target).await,
        None,
        "{case}: the upload reached the gateway"
    );
    ran.expect_code(EXIT_FAIL, case);
    if ran.stdout.contains("  fatal: protocol on PutObject: ") {
        ran.expect_in_output("before the request body had ended", case);
        assert_last(&record, put, case);
    } else {
        ran.expect_in_output(
            "  fatal: oracle on GetObject: answered 404 to a read of a key the run wrote",
            case,
        );
        // The read-back after the PUT, not the GET before it that claims the key.
        let get = put
            + position(
                &record[put..],
                "GET of the key the relay answered for",
                |e| {
                    e.request.operation() == Operation::GetObject
                        && e.request.key() == Some(&target)
                },
            );
        assert_eq!(
            (record[get].by, reply(&record[get]).status, get),
            (By::Gateway, 404, put + 1),
            "{case}: the read-back"
        );
        assert_last(&record, get, case);
    }
    // Nothing was deleted: the key the run cannot vouch for is named, and the three objects
    // the gateway did take are still on it as sent, and named too.
    assert_left_in_place(&ran, &target);
    let stored: Vec<String> = put_keys(&record, run_id)
        .into_iter()
        .filter(|key| *key != target)
        .collect();
    assert_eq!(stored.len(), 3, "{case}: the objects written before it");
    assert_still_there_and_listed(&ran, &record, &gateway, &stored, case).await;
}

/// One bucket-probe run: the relay answers `operation` (CreateBucket or DeleteBucket) with
/// `status` and forwards everything else.
async fn bucket_probe_answered_2xx(operation: Operation, status: &'static str, run_id: &str) {
    let gateway = start_gateway(BUILD, run_id).await;
    let before = outside_the_run(&gateway, run_id).await;
    let policy: Policy = Arc::new(move |request: &Request| {
        if request.operation() == operation {
            Act::Answer(answer(status, &[], b""))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = format!("(D) {operation:?} answered {status}");
    let record = relay.exchanges();
    let probe = record
        .iter()
        .find(|e| e.request.operation() == operation)
        .unwrap_or_else(|| panic!("{case}: the targeted verb never reached the relay"));
    ran.expect_code(EXIT_FAIL, &case);
    ran.expect_in_output(
        &format!("fatal: unexpected-support on {operation:?}"),
        &case,
    );
    let (name, key) = probe.request.target();
    assert!(
        key.is_none(),
        "{case}: the probe named a key: {:?}",
        probe.request
    );
    assert_ne!(name, BUCKET, "{case}: the probe named --bucket");
    assert!(
        !s3_allows_bucket_name(name),
        "{case}: the probe named {name:?}, which S3's bucket-naming rules allow"
    );
    assert_eq!(
        outside_the_run(&gateway, run_id).await,
        before,
        "{case}: a test bucket or its objects changed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_create_bucket_answered_2xx_is_unexpected_support_on_a_forbidden_name() {
    bucket_probe_answered_2xx(Operation::CreateBucket, "200 OK", "smoke-d-create").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_delete_bucket_answered_2xx_is_unexpected_support_on_a_forbidden_name() {
    bucket_probe_answered_2xx(Operation::DeleteBucket, "204 No Content", "smoke-d-delete").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_run_id_too_long_for_a_key_is_refused_before_any_request() {
    // 12,000 `é`: 24,000 bytes, every key under it far past S3's 1024, and its listing's URI,
    // percent-encoded, past what the SDK can build (it panics on one). Refused as a bad
    // argument, with no connection; a run id just inside the limit runs.
    let long = "é".repeat(12_000);
    let gateway = start_gateway(BUILD, "smoke-d-long-run-id").await;
    let relay = Relay::free(gateway.addr).await;
    let ran = smoke(&relay, &long, &[], &[]).await;
    let case = "(D) a --run-id too long for a key";
    ran.expect_code(EXIT_USAGE, case);
    ran.expect_in_output("past the 1024 S3 allows a key", case);
    ran.expect_in_output("`--run-id`", case);
    assert!(
        !ran.both().contains("panicked"),
        "{case}: the run panicked:\n{}",
        ran.stderr
    );
    assert_eq!(relay.accepted(), 0, "{case}: a connection was opened");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_continuation_too_long_for_a_uri_is_inconclusive_and_keeps_the_keys() {
    // The sweep's first ListObjectsV2 page is truncated and names a continuation token of
    // 21,000 `é`: 42,000 bytes, inside the page budget, and 126,000 once percent-encoded, past
    // what a URI may hold. The next page cannot be asked for (the SDK would panic building it):
    // INCONCLUSIVE, that page the run's last request, every object it wrote still there and
    // listed as left in place.
    let run_id = "smoke-d-long-token";
    let gateway = start_gateway(BUILD, run_id).await;
    let token = "é".repeat(21_000);
    let page = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult><Name>{BUCKET}</Name><Prefix>{run_id}/</Prefix><KeyCount>0</KeyCount>\
         <MaxKeys>2</MaxKeys><IsTruncated>true</IsTruncated>\
         <NextContinuationToken>{token}</NextContinuationToken></ListBucketResult>"
    );
    let server = format!("wyrd/{BUILD}");
    let page = answer(
        "200 OK",
        &[("Content-Type", "application/xml"), ("Server", &server)],
        page.as_bytes(),
    );
    let policy: Policy = Arc::new(move |request: &Request| {
        if sweep_listing(request, Operation::ListObjectsV2) {
            Act::Answer(page.clone())
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) a continuation token too long for a URI";
    ran.expect_code(EXIT_INCONCLUSIVE, case);
    ran.expect_in_output("bytes a URI may have", case);
    assert!(
        !ran.both().contains("panicked"),
        "{case}: the run panicked:\n{}",
        ran.stderr
    );
    let record = relay.exchanges();
    let first = position(&record, "the sweep's first listing page", |e| {
        sweep_listing(&e.request, Operation::ListObjectsV2)
    });
    assert_last(&record, first, case);
    assert_still_there_and_listed(&ran, &record, &gateway, &put_keys(&record, run_id), case).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_bucket_equal_to_the_probe_name_is_refused_before_any_request() {
    let run_id = "smoke-d-same";
    let gateway = start_gateway(BUILD, run_id).await;
    let relay = Relay::free(gateway.addr).await;
    // The echo names the probe bucket; `--workers 7` keeps that run off the network.
    let echo = smoke(&relay, run_id, &[("workers", "7")], &[]).await;
    let probe = echo
        .stdout
        .lines()
        .find_map(|line| line.strip_prefix("  bucket-probe = "))
        .unwrap_or_else(|| panic!("(D) the echo names no probe bucket:\n{}", echo.stdout))
        .to_string();
    let ran = smoke(&relay, run_id, &[("bucket", &probe)], &[]).await;
    ran.expect_code(EXIT_USAGE, "(D) --bucket is the probe name");
    ran.expect_in_output("`--bucket`", "(D) --bucket is the probe name");
    assert_eq!(
        relay.accepted(),
        0,
        "(D) --bucket is the probe name: a connection was opened"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_bucket_listing_answered_200_stops_the_run_before_any_write() {
    let run_id = "smoke-d-absence";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        let (bucket, key) = request.target();
        if request.operation() == Operation::ListObjectsV2 && key.is_none() && bucket != BUCKET {
            let body = format!(
                "{XML_DECL}<ListBucketResult xmlns=\"{S3_NS}\"><Name>{bucket}</Name><Prefix></Prefix>\
                 <KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>\
                 </ListBucketResult>"
            );
            Act::Answer(answer(
                "200 OK",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let record = relay.exchanges();
    let listing = record
        .iter()
        .find(|e| e.by == By::Relay && e.request.operation() == Operation::ListObjectsV2)
        .expect("(D) the run listed no probe bucket");
    let probe = listing.request.target().0.to_string();
    ran.expect_code(EXIT_INCONCLUSIVE, "(D) probe bucket listed 200");
    ran.expect_in_output(&probe, "(D) probe bucket listed 200 names the probe bucket");
    assert!(
        relay.mutating().is_empty(),
        "(D) probe bucket listed 200: a write was sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_bucket_listing_answered_503_before_any_write_is_protocol() {
    // A 503 to the probe-bucket listing before any write proves nothing about the bucket, so
    // the run sends no write; it is still an answer, and not the defined one: FAIL, `protocol`
    // on `ListObjectsV2`, not INCONCLUSIVE.
    let run_id = "smoke-d-absence-503";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        let (bucket, key) = request.target();
        if request.operation() == Operation::ListObjectsV2 && key.is_none() && bucket != BUCKET {
            let body = format!(
                "{XML_DECL}<Error><Code>ServiceUnavailable</Code><Message>injected</Message>\
                 </Error>"
            );
            Act::Answer(answer(
                "503 Service Unavailable",
                &[("Content-Type", "application/xml")],
                body.as_bytes(),
            ))
        } else {
            Act::Forward(Edit::None)
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    let case = "(D) probe bucket listed 503 before any write";
    ran.expect_code(EXIT_FAIL, case);
    ran.expect_in_output(
        "fatal: protocol on ListObjectsV2: the listing of the probe bucket before any write: ",
        case,
    );
    let record = relay.exchanges();
    let listing = position(&record, "the probe-bucket listing", |e| {
        e.by == By::Relay && e.request.operation() == Operation::ListObjectsV2
    });
    assert_last(&record, listing, case);
    assert!(relay.mutating().is_empty(), "{case}: a write was sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_probe_bucket_not_proved_absent_after_its_refused_create_fails_and_is_left_in_place() {
    // The gateway refuses `CreateBucket` as the row declares; the relay then answers the
    // listing of the probe bucket the run sends right after it: with a listing, as an endpoint
    // that created the bucket anyway would (`oracle`), or with a 503, a 200 whose whole body is
    // not a listing, a 200 whose chunk framing is not framing, or a 206 whose body is then cut
    // (`protocol`: an answer, and not
    // the defined one). Its first listing of
    // that name, before any write, is the gateway's (`404 NoSuchBucket`). Each is FAIL on
    // `CreateBucket`, that listing the run's last request (no `DeleteBucket` that could hide
    // what the create did), and the bucket named as left in place.
    // (run id, status line, the body, the fatal fact)
    let protocol = "fatal: protocol on CreateBucket: the listing of the probe bucket after the \
                    refused CreateBucket probe";
    let cases = [
        (
            "smoke-d-bucket-after-create",
            "200 OK",
            "listing",
            "fatal: oracle on CreateBucket: the bucket the refused CreateBucket probe named",
        ),
        (
            "smoke-d-bucket-after-create-503",
            "503 Service Unavailable",
            "error",
            protocol,
        ),
        (
            "smoke-d-bucket-after-create-garbled",
            "200 OK",
            "garbled",
            protocol,
        ),
        (
            "smoke-d-bucket-after-create-ill-framed",
            "200 OK",
            "ill-framed",
            protocol,
        ),
        (
            "smoke-d-bucket-after-create-206-cut",
            "206 Partial Content",
            "cut",
            protocol,
        ),
    ];
    for (run_id, status, kind, fatal) in cases {
        let gateway = start_gateway(BUILD, run_id).await;
        let listings = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&listings);
        let policy: Policy = Arc::new(move |request: &Request| {
            let (bucket, key) = request.target();
            let probe_listing = request.operation() == Operation::ListObjectsV2
                && key.is_none()
                && bucket != BUCKET;
            if probe_listing && seen.fetch_add(1, Ordering::SeqCst) == 1 {
                let body = match kind {
                    "listing" => format!(
                        "{XML_DECL}<ListBucketResult xmlns=\"{S3_NS}\"><Name>{bucket}</Name>\
                         <Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys>\
                         <IsTruncated>false</IsTruncated></ListBucketResult>"
                    ),
                    "error" => format!(
                        "{XML_DECL}<Error><Code>ServiceUnavailable</Code>\
                         <Message>injected</Message></Error>"
                    ),
                    "cut" => {
                        // Its head says 206, which no listing answers, and then its body is cut
                        // short: the head alone is the answer.
                        let mut cut = answer(
                            status,
                            &[("Content-Type", "application/xml")],
                            &[b' '; 1000],
                        );
                        cut.truncate(cut.len() - 982);
                        return Act::Answer(cut);
                    }
                    "ill-framed" => {
                        // Chunked, with `zz` where a chunk-size line is due: bytes the endpoint
                        // sent that are not framing, not a body cut short.
                        return Act::Answer(
                            format!(
                                "HTTP/1.1 {status}\r\nx-amz-request-id: \
                                 0123456789ABCDEF0123456789ABCDEF\r\n\
                                 Content-Type: application/xml\r\n\
                                 Transfer-Encoding: chunked\r\n\r\nzz\r\n"
                            )
                            .into_bytes(),
                        );
                    }
                    _ => "not a listing".to_owned(),
                };
                Act::Answer(answer(
                    status,
                    &[("Content-Type", "application/xml")],
                    body.as_bytes(),
                ))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        let case = format!("(D) the probe bucket answered {status} after its refused CreateBucket");
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output(fatal, &case);
        let record = relay.exchanges();
        let create = position(&record, "the CreateBucket probe", |e| {
            e.request.operation() == Operation::CreateBucket
        });
        assert_eq!(
            reply(&record[create]).status,
            400,
            "{case}: the gateway did not refuse the create"
        );
        let after = position(&record, "the listing after the create", |e| {
            e.by == By::Relay && e.request.operation() == Operation::ListObjectsV2
        });
        assert_eq!(
            after,
            create + 1,
            "{case}: the listing did not follow the create"
        );
        assert_last(&record, after, &case);
        let probe = record[after].request.target().0.to_string();
        ran.expect_in_output(&format!("left in place: bucket {probe:?}"), &case);
        assert!(
            !record
                .iter()
                .any(|e| e.request.operation() == Operation::DeleteBucket),
            "{case}: a DeleteBucket was sent after the create"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_only_no_such_bucket_lets_the_run_write() {
    // (status line, code, whether the run goes on to write). `InvalidBucketName` proves only
    // that the listing refused the name, not that no bucket by it exists for the operations the
    // probes send; only `404 NoSuchBucket`, the gateway's own answer, does.
    let cases = [
        ("400 Bad Request", "InvalidRequest", false),
        ("404 Not Found", "NoSuchKey", false),
        ("400 Bad Request", "InvalidBucketName", false),
        ("404 Not Found", "NoSuchBucket", true),
    ];
    for (status, code, writes) in cases {
        let run_id = format!("smoke-d-absent-{}", code.to_ascii_lowercase());
        let gateway = start_gateway(BUILD, &run_id).await;
        let policy: Policy = Arc::new(move |request: &Request| {
            let (bucket, key) = request.target();
            let probe_listing = request.operation() == Operation::ListObjectsV2
                && key.is_none()
                && bucket != BUCKET;
            if probe_listing {
                let body = format!(
                    "{XML_DECL}<Error><Code>{code}</Code><Message>injected</Message>\
                     <BucketName>{bucket}</BucketName></Error>"
                );
                Act::Answer(answer(
                    status,
                    &[("Content-Type", "application/xml")],
                    body.as_bytes(),
                ))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, &run_id, &[], &[]).await;
        let case = format!("(D) probe bucket listed {status} {code}");
        let record = relay.exchanges();
        let listing = position(&record, "listing of the probe bucket", |e| {
            e.by == By::Relay && e.request.operation() == Operation::ListObjectsV2
        });
        let probe = record[listing].request.target().0.to_string();
        if writes {
            ran.expect_code(EXIT_OK, &case);
            assert!(
                !relay.mutating().is_empty(),
                "{case}: the run wrote nothing"
            );
        } else {
            ran.expect_code(EXIT_INCONCLUSIVE, &case);
            ran.expect_in_output(&probe, &case);
            assert!(relay.mutating().is_empty(), "{case}: a write was sent");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_malformed_etag_is_protocol_on_put_and_never_sent_back() {
    for (tag, run_id) in [("*", "smoke-d-star"), ("bare-etag", "smoke-d-bare")] {
        let gateway = start_gateway(BUILD, run_id).await;
        let policy: Policy = Arc::new(move |request: &Request| {
            let op = request.operation();
            if op == Operation::PutObject || op == Operation::HeadObject {
                Act::Forward(Edit::SetHeader("ETag", tag.to_string()))
            } else {
                Act::Forward(Edit::None)
            }
        });
        let relay = Relay::start(gateway.addr, policy).await;
        let ran = smoke(&relay, run_id, &[], &[]).await;
        let case = format!("(D) ETag {tag:?}");
        ran.expect_code(EXIT_FAIL, &case);
        ran.expect_in_output("fatal: protocol on PutObject", &case);
        let record = relay.exchanges();
        assert!(
            record
                .iter()
                .any(|e| e.request.operation() == Operation::PutObject),
            "{case}: the run sent no PUT"
        );
        for exchange in &record {
            if let Some(sent) = exchange.request.header("if-none-match") {
                assert!(
                    sent != "*" && !sent.contains(tag),
                    "{case}: the malformed tag was sent back: If-None-Match {sent:?}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn d_a_304_to_every_conditional_get_is_protocol_on_the_non_matching_one() {
    let run_id = "smoke-d-304";
    let gateway = start_gateway(BUILD, run_id).await;
    let policy: Policy = Arc::new(|request: &Request| {
        match request.header("if-none-match") {
            Some(tag) if request.method == "GET" => Act::Answer(
                format!(
                    "HTTP/1.1 304 Not Modified\r\nx-amz-request-id: 0123456789ABCDEF0123456789ABCDEF\r\n\
                     ETag: {tag}\r\n\r\n"
                )
                .into_bytes(),
            ),
            _ => Act::Forward(Edit::None),
        }
    });
    let relay = Relay::start(gateway.addr, policy).await;
    let ran = smoke(&relay, run_id, &[], &[]).await;
    ran.expect_code(EXIT_FAIL, "(D) 304 to every conditional GET");
    ran.expect_in_output(
        "fatal: protocol on GetObjectIfNoneMatchMiss",
        "(D) 304 to every conditional GET",
    );
}

// --- (E) scale and arguments ----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_smoke_repeats_its_sweep_until_the_duration_has_passed() {
    let run_id = "smoke-e-duration";
    let gateway = start_gateway(BUILD, run_id).await;
    let relay = Relay::free(gateway.addr).await;
    let ran = smoke(&relay, run_id, &[("duration", "2s")], &[]).await;
    ran.expect_code(EXIT_OK, "(E) --duration 2s");
    let field = |name: &str| -> String {
        ran.stdout
            .lines()
            .find_map(|line| line.strip_prefix(&format!("  {name} = ")))
            .unwrap_or_else(|| panic!("(E) the summary states no {name}:\n{}", ran.stdout))
            .to_string()
    };
    let sweeps: u64 = field("sweeps").parse().expect("(E) a sweep count");
    let elapsed: f64 = field("elapsed")
        .strip_suffix(" s")
        .and_then(|seconds| seconds.parse().ok())
        .expect("(E) an elapsed time in seconds");
    assert!(sweeps >= 1, "(E) no sweep");
    assert!(
        elapsed >= 2.0,
        "(E) the run stated {elapsed} s of the 2 s asked"
    );
    assert!(
        ran.wall >= Duration::from_secs(2),
        "(E) the run took {:?} of the 2 s asked",
        ran.wall
    );
}

/// What a run holds does not grow with `--duration`: between a moment after its first sweeps
/// and one near its end the binary's resident set grows by less than [`GROWTH_KIB`]. A run that
/// kept every sweep's object bytes (about 0.4 MiB a sweep at the sizes `smoke` writes) grows by
/// several times that over the window on loopback.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_what_a_run_holds_does_not_grow_with_its_duration() {
    const GROWTH_KIB: u64 = 4 * 1024;
    let run_id = "smoke-e-memory";
    let gateway = start_gateway(BUILD, run_id).await;
    let ran = run_watched(
        argv(gateway.addr, run_id, &[("duration", "7s")], &[]),
        vec![Duration::from_millis(2000), Duration::from_millis(6500)],
        CREDENTIALS,
    )
    .await;
    ran.expect_code(EXIT_OK, "(E) memory");
    let [early, late] = ran.resident_kib[..] else {
        panic!(
            "(E) memory: two readings of the resident set expected, got {:?}",
            ran.resident_kib
        );
    };
    let sweeps = ran
        .stdout
        .lines()
        .find_map(|line| line.strip_prefix("  sweeps = "))
        .unwrap_or("?");
    assert!(
        late.saturating_sub(early) < GROWTH_KIB,
        "(E) memory: the resident set grew from {early} KiB to {late} KiB over {sweeps} sweeps"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_workers_scenario_and_duration_are_typed_before_any_request() {
    let run_id = "smoke-e-args";
    let gateway = start_gateway(BUILD, run_id).await;
    let relay = Relay::free(gateway.addr).await;

    let ran = smoke(&relay, run_id, &[("workers", "3")], &[]).await;
    ran.expect_code(EXIT_INCONCLUSIVE, "(E) --workers 3");
    ran.expect_in_output("`--workers`", "(E) --workers 3");
    ran.expect_in_output("resolved configuration", "(E) --workers 3 echoes first");

    for duration in ["7x", "+5s", "s"] {
        let ran = smoke(&relay, run_id, &[("duration", duration)], &[]).await;
        let case = format!("(E) --duration {duration}");
        ran.expect_code(EXIT_USAGE, &case);
        ran.expect_in_output("`--duration`", &case);
    }

    let ran = smoke(&relay, run_id, &[("scenario", "endurance")], &[]).await;
    ran.expect_code(EXIT_USAGE, "(E) --scenario endurance");
    ran.expect_in_output("`--scenario`", "(E) --scenario endurance");
    ran.expect_in_output("`smoke`", "(E) --scenario endurance names the scenarios");

    for (duration, seconds) in [("90s", 90), ("15m", 900), ("2h", 7200), ("1d", 86_400)] {
        let ran = smoke(
            &relay,
            run_id,
            &[("duration", duration), ("workers", "7")],
            &[],
        )
        .await;
        ran.expect_code(EXIT_INCONCLUSIVE, &format!("(E) --duration {duration}"));
        assert!(
            ran.stdout
                .lines()
                .any(|line| line == format!("  duration-seconds = {seconds}")),
            "(E) --duration {duration} is not echoed as {seconds} s:\n{}",
            ran.stdout
        );
    }

    assert_eq!(
        relay.accepted(),
        0,
        "(E) an argument check opened a connection"
    );
}

/// A shared object that stands in for the C library's name lookup in a child it is preloaded
/// into (`LD_PRELOAD`): its `getaddrinfo` sleeps for the seconds `WYRD_TEST_LOOKUP_STALL_SECS`
/// gives and then fails, as a lookup does when no name server answers. Built with the system's
/// C compiler driver, `cc`, the one `rustc` links this test with on this target; a host with
/// none fails the leg here, by name. The files are this process's own, beside the test
/// binaries (where a file may be mapped to run), and go when this is dropped.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
struct StalledLookup {
    source: std::path::PathBuf,
    shim: std::path::PathBuf,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
impl Drop for StalledLookup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.source);
        let _ = std::fs::remove_file(&self.shim);
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn stalled_lookup() -> StalledLookup {
    const SOURCE: &str = r#"#include <netdb.h>
#include <stdlib.h>
#include <unistd.h>

int getaddrinfo(const char *node, const char *service, const struct addrinfo *hints,
                struct addrinfo **res) {
    (void)node;
    (void)service;
    (void)hints;
    (void)res;
    const char *secs = getenv("WYRD_TEST_LOOKUP_STALL_SECS");
    sleep(secs ? (unsigned)atoi(secs) : 600);
    return EAI_AGAIN;
}
"#;
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let name = format!("smoke-stalled-lookup-{}", std::process::id());
    let built = StalledLookup {
        source: dir.join(format!("{name}.c")),
        shim: dir.join(format!("{name}.so")),
    };
    std::fs::write(&built.source, SOURCE).expect("write the lookup shim's source");
    let cc = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&built.shim)
        .arg(&built.source)
        .stdin(Stdio::null())
        .output()
        .expect("run `cc`, the C compiler driver, to build the lookup shim");
    assert!(
        cc.status.success(),
        "`cc` did not build the lookup shim:\n{}",
        String::from_utf8_lossy(&cc.stderr)
    );
    built
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e_a_stalled_name_lookup_does_not_hold_the_report_past_the_connect_deadline() {
    // The endpoint is a host name, and looking it up stalls for a minute ([`stalled_lookup`]).
    // The lookup runs on a thread of the runtime's own, which nothing can interrupt. The
    // client's connect deadline, 10 s, ends the run's first request with no answer; the report
    // is written and the binary exits then, not a minute in, when the lookup returns.
    const STALLED: Duration = Duration::from_secs(60);
    const CONNECT_DEADLINE: Duration = Duration::from_secs(10);
    // Well past the deadline, well short of the stall: a loaded host has 20 s of slack.
    const REPORTED_BY: Duration = Duration::from_secs(30);
    let case = "(E) a name lookup that stalls";
    let lookup = timeout(RUN_LIMIT, tokio::task::spawn_blocking(stalled_lookup))
        .await
        .expect("`cc` built the lookup shim within the run limit")
        .expect("build the lookup shim");
    let unused: SocketAddr = ([127, 0, 0, 1], 9).into();
    let args = argv(
        unused,
        "smoke-e-lookup",
        &[("endpoint", "http://stalled-lookup.invalid:9000")],
        &[],
    );
    let ran = run_in(
        args,
        Vec::new(),
        CREDENTIALS,
        vec![
            ("LD_PRELOAD", lookup.shim.clone().into_os_string()),
            (
                "WYRD_TEST_LOOKUP_STALL_SECS",
                STALLED.as_secs().to_string().into(),
            ),
        ],
    )
    .await;
    ran.expect_code(EXIT_INCONCLUSIVE, case);
    ran.expect_in_output("the connect deadline of 10s expired", case);
    ran.expect_in_output("written: nothing (stopped before any write)", case);
    // `wall` is the test's own monotonic clock, from the spawn to the child's exit. The lookup
    // did stall (the deadline, not a failed lookup, ended the request), and the exit did not
    // wait for it.
    assert!(
        ran.wall >= CONNECT_DEADLINE,
        "{case}: the run ended after {:?}, before the connect deadline: the lookup never stalled",
        ran.wall
    );
    assert!(
        ran.wall < REPORTED_BY,
        "{case}: the binary exited {:?} in, held up by a lookup stalled for {STALLED:?}",
        ran.wall
    );
}
