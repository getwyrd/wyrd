//! **The multipart reaper gate and its alarm** (issue #668, legs E0–E3 and P): an S3 front door
//! serves multipart uploads only on a deployment that declares the reaper that is the only exit
//! for an abandoned upload (`0016:236-268`), raises a repeating operator alarm while it is not
//! declared, and refuses and alarms a Create whose budget profile differs from the fleet ledger's
//! (`0016:348`).
//!
//! One `#[tokio::test]` runs every leg in sequence, because the legs change the process
//! environment, which the gateway reads when it starts. Each gateway is served in-process by the
//! production entry point `wyrd_server::cli::serve_s3` over a real `Gateway` (redb in memory,
//! chunks on a temp dir), and the alarm is read at the two destinations production has: a log
//! capture installed process-wide before any gateway starts, and a **metrics-only** dispatch
//! (`DurabilityTelemetry::metrics_dispatch`, as the `s3` role builds it) passed as `serve_s3`'s
//! `metrics` argument and read back through `gather_prometheus`. An audit event raised inside the
//! metrics dispatch never reaches the log capture, and a counter raised on the log never reaches
//! the metrics, so each destination has to get its own signal for a leg to pass.
//!
//! This is a binary of its own because `tracing` caches each callsite's interest process-wide: a
//! gateway in the same process with no capturing subscriber could cache this test's callsites as
//! disabled (the #214 race, `crates/custodian/tests/gc_telemetry.rs:6-13`).
//!
//! * **(E0)** With the variable absent, and with `false`, Create, Abort and ListMultipartUploads
//!   (#1193) answer `503 ServiceUnavailable` with no `Retry-After`, naming the variable; PUT, GET
//!   and DELETE are unaffected. `yes`, `1` and an empty value are refused at load: `serve_s3`
//!   returns an error and answers nothing. With `true` the verbs serve: the listing names the
//!   upload Create opened.
//! * **(E1)** While undeclared, a counter and an audit event are raised, each at its destination.
//! * **(E2)** A second pair follows at both destinations without a restart.
//! * **(E3)** A declared gateway, run for more than two of the alarm's intervals, raises neither.
//!   The baseline is read before that gateway starts, so a signal raised as it starts counts.
//! * **(P)** A Create against a ledger recording another profile answers `503
//!   ServiceUnavailable`, writes nothing, and raises one audit event naming both profiles and one
//!   counter per refused Create, both apart from E's.
//!
//! On the base (before #668) the first assertion fails: Create answers `501 NotImplemented`. This
//! file uses only API the base already has.

#![forbid(unsafe_code)]

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::multipart::{decode_admission_record, Budget, MPUCTL_KEY};
use wyrd_gateway_s3::sigv4::{format_amz_date, sign, Credentials};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::cli::serve_s3;
use wyrd_server::Gateway;
use wyrd_telemetry::{DurabilityTelemetry, ExporterConfig};
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";

/// The variable a deployment declares its multipart reaper with.
const REAPER_DECLARATION: &str = "WYRD_S3_MULTIPART_REAPER_DEPLOYED";

/// The target every multipart operator signal is raised on, and each signal's `action`.
const AUDIT_TARGET: &str = "wyrd.gateway.multipart.audit";
const UNDECLARED: &str = "reaper-undeclared";
const SKEW: &str = "profile-skew";
/// The counter of each signal, as the `tracing`→OTel bridge names it.
const UNDECLARED_COUNTER: &str = "s3_multipart_reaper_undeclared";
const SKEW_COUNTER: &str = "multipart_profile_skew_refusals";

/// A well-formed upload id; with the reaper undeclared, an Abort never looks it up.
const UPLOAD_ID: &str = "0123456789abcdef0123456789abcdef";

/// How long one request/response exchange may take before the test fails instead of hanging.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a signal raised at once may take to be seen.
const PROMPT: Duration = Duration::from_secs(10);
/// How long a poll waits between two looks.
const POLL: Duration = Duration::from_millis(20);
/// The longest alarm interval this test will wait out (it waits more than two of them).
const MAX_INTERVAL: Duration = Duration::from_secs(60);

type Backend = Gateway<Shared, FsChunkStore, MemCoordination>;

// ---- the log capture --------------------------------------------------------------------------

/// One event the process-wide log capture saw: its target and its fields as text.
#[derive(Debug, Clone)]
struct Captured {
    target: String,
    fields: Vec<(String, String)>,
}

impl Captured {
    fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(found, _)| found == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Collects every event's fields as text: a string as it is, anything else as its `Debug`.
#[derive(Default)]
struct Fields(Vec<(String, String)>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0
            .push((field.name().to_string(), format!("{value:?}")));
    }
}

/// The log capture: a `tracing` layer that keeps every event it is handed.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Captured>>>);

impl<S: Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.events().push(Captured {
            target: event.metadata().target().to_string(),
            fields: fields.0,
        });
    }
}

impl Capture {
    fn events(&self) -> MutexGuard<'_, Vec<Captured>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Every multipart audit event raised with `action`.
    fn audits(&self, action: &str) -> Vec<Captured> {
        self.events()
            .iter()
            .filter(|event| event.target == AUDIT_TARGET && event.field("action") == Some(action))
            .cloned()
            .collect()
    }
}

/// The value of `monotonic_counter.{name}` read back off the Prometheus surface, summed over its
/// samples: `0` if it was never raised. The exporter suffixes a counter `_total`; either spelling
/// is accepted (`custodian_day_one.rs`, `counter_total`).
fn counter(telemetry: &DurabilityTelemetry, name: &str) -> u64 {
    telemetry.flush().expect("flush the meter provider");
    let exposed = telemetry.gather_prometheus().expect("a Prometheus surface");
    let with_suffix = format!("{name}_total");
    exposed
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let (key, value) = line.rsplit_once(char::is_whitespace)?;
            let metric = key.split('{').next().unwrap_or(key);
            (metric == name || metric == with_suffix)
                .then(|| value.trim().parse::<f64>().ok())
                .flatten()
        })
        .map(|value| value as u64)
        .sum()
}

/// What each destination holds of one signal: the counter, and how many audit events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Signals {
    counted: u64,
    audited: usize,
}

fn signals(
    telemetry: &DurabilityTelemetry,
    capture: &Capture,
    metric: &str,
    action: &str,
) -> Signals {
    Signals {
        counted: counter(telemetry, metric),
        audited: capture.audits(action).len(),
    }
}

/// Poll `probe` until it answers `Some`, failing after `deadline`.
async fn eventually<T, F, Fut>(what: &str, deadline: Duration, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let until = Instant::now() + deadline;
    loop {
        if let Some(found) = probe().await {
            return found;
        }
        assert!(Instant::now() < until, "{what}: not within {deadline:?}");
        tokio::time::sleep(POLL).await;
    }
}

// ---- the served gateway -------------------------------------------------------------------------

/// The gateway's metadata store: the redb store in memory, shared so the test keeps a handle on
/// it. Every call is forwarded as it is.
#[derive(Clone)]
struct Shared(Arc<RedbMetadataStore>);

#[async_trait]
impl MetadataStore for Shared {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.0.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.0.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.0.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.0.commit(batch).await
    }
}

impl Shared {
    /// Every `mpu:` session record.
    async fn sessions(&self) -> Vec<(Vec<u8>, Bytes)> {
        self.0.scan(b"mpu:").await.expect("scan mpu:")
    }

    /// The `mpuctl` ledger's bytes.
    async fn ledger(&self) -> Option<Bytes> {
        let mut found = self.0.scan(MPUCTL_KEY).await.expect("scan mpuctl");
        found.retain(|(key, _)| key.as_slice() == MPUCTL_KEY);
        found.pop().map(|(_, value)| value)
    }
}

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A fresh gateway over a fresh store with bucket `b` marked, and the test's handle on the store.
async fn gateway(dir: &tempfile::TempDir) -> (Arc<Backend>, Shared) {
    let store = Shared(Arc::new(RedbMetadataStore::in_memory().expect("redb")));
    let marker = WriteBatch::new().put(
        b"bucket:b".to_vec(),
        b"{\"name\":\"b\",\"created_millis\":0}".to_vec(),
    );
    let outcome = store.0.commit(marker).await.expect("commit bucket marker");
    assert_eq!(outcome, CommitOutcome::Committed);
    let gateway = Gateway::new(
        store.clone(),
        FsChunkStore::open(dir.path()).expect("fs store"),
        MemCoordination::new(),
    );
    (Arc::new(gateway), store)
}

/// A gateway serving on loopback through `serve_s3`, its metrics into the test's telemetry.
struct Served {
    addr: SocketAddr,
    store: Shared,
    server: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Served {
    /// Serve a fresh gateway as the environment now declares it, and wait until it answers.
    async fn start(telemetry: &DurabilityTelemetry) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let (gateway, store) = gateway(&dir).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let metrics = Some(telemetry.metrics_dispatch());
        let server = tokio::spawn(async move {
            serve_s3(
                gateway,
                vec![credentials()],
                REGION.to_string(),
                listener,
                metrics,
            )
            .await
            .expect("serve_s3");
        });
        let probe = send(addr, "GET", "/b/no-such-key", "", b"").await;
        assert_eq!(probe.status, 404, "the probe GET: {}", probe.text());
        Self {
            addr,
            store,
            server,
            _dir: dir,
        }
    }

    /// Stop serving, and wait until the serve has ended: everything it ran ends with it.
    async fn stop(&mut self) {
        self.server.abort();
        let ended = (&mut self.server).await;
        assert!(
            ended.as_ref().is_err_and(|err| err.is_cancelled()),
            "the serve ended by its cancellation: {ended:?}"
        );
    }
}

// ---- the wire -----------------------------------------------------------------------------------

/// One HTTP response: its status, its headers, and its de-framed body.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(found, _)| found.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    }

    fn element(&self, name: &str) -> Option<String> {
        let text = self.text();
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = text.find(&open)? + open.len();
        let end = start + text[start..].find(&close)?;
        Some(text[start..end].to_string())
    }

    /// Fail unless this is `status` with S3 error code `code` (`None`: no error body).
    fn expect(&self, status: u16, code: Option<&str>, context: &str) {
        assert_eq!(
            (self.status, self.element("Code").as_deref()),
            (status, code),
            "{context}: {}",
            self.text()
        );
    }

    /// Fail unless this is `503 ServiceUnavailable` with no `Retry-After` (no wait ends the
    /// refusal; only the operator does), whose message contains each of `names`.
    fn expect_unavailable(&self, names: &[&str], context: &str) {
        self.expect(503, Some("ServiceUnavailable"), context);
        assert_eq!(
            self.header("retry-after"),
            None,
            "{context}: no Retry-After"
        );
        let message = self.element("Message").unwrap_or_default();
        for name in names {
            assert!(
                message.contains(name),
                "{context}: the message names {name:?}: {message:?}"
            );
        }
    }
}

/// Send one SigV4-signed `method` on `path` with `query` and `body`, and read the whole response.
/// Bounded: a server that never answers fails the test instead of hanging it.
async fn send(addr: SocketAddr, method: &str, path: &str, query: &str, body: &[u8]) -> Reply {
    let host = addr.to_string();
    // wall-clock exempt (test crate): a SigV4 request date must be the real clock the gateway
    // checks a signature's freshness against; no lifecycle under test reads it.
    #[allow(clippy::disallowed_methods)]
    let amz_date = format_amz_date(SystemTime::now());
    let signed = sign(
        method,
        path,
        query,
        &host,
        &amz_date,
        body,
        &credentials(),
        REGION,
        "s3",
    );
    let target = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    let mut request = format!(
        "{method} {target} HTTP/1.1\r\nhost: {host}\r\nauthorization: {}\r\nx-amz-date: {}\r\n\
         x-amz-content-sha256: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        signed.authorization,
        signed.amz_date,
        signed.content_sha256,
        body.len(),
    )
    .into_bytes();
    request.extend_from_slice(body);
    let exchange = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(&request).await.expect("write request");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read response");
        raw
    };
    let raw = tokio::time::timeout(HTTP_TIMEOUT, exchange)
        .await
        .unwrap_or_else(|_| panic!("{method} {target}: no response within {HTTP_TIMEOUT:?}"));
    parse_response(&raw, method == "HEAD").unwrap_or_else(|e| {
        panic!(
            "{method} {target}: {e}\nraw response: {}",
            String::from_utf8_lossy(&raw)
        )
    })
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parse one HTTP/1.1 response whose framing must prove the body whole; a HEAD, `204` or `304`
/// has none. The rules of `s3_multipart_routing.rs`'s parser.
fn parse_response(raw: &[u8], head_only: bool) -> std::result::Result<Reply, String> {
    let head_end = find(raw, b"\r\n\r\n").ok_or("no end of the header section")?;
    let head = std::str::from_utf8(&raw[..head_end]).map_err(|e| format!("head: {e}"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("empty response")?;
    let mut parts = status_line.splitn(3, ' ');
    if !matches!(parts.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
        return Err(format!("status line `{status_line}`: bad version"));
    }
    let status = parts
        .next()
        .filter(|code| code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("status line `{status_line}`: bad status code"))?;
    let mut headers = Vec::new();
    let mut content_length = None;
    let mut chunked = false;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| format!("header line `{line}` has no colon"))?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some()
                || value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(format!("bad or repeated content-length `{value}`"));
            }
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|e| format!("content-length `{value}`: {e}"))?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(format!(
                    "unsupported or repeated transfer-encoding `{value}`"
                ));
            }
            chunked = true;
        }
        headers.push((name.to_string(), value.to_string()));
    }
    let rest = &raw[head_end + 4..];
    let bodyless = head_only || status == 204 || status == 304;
    let body = if bodyless {
        if !rest.is_empty() {
            return Err(format!("{} bytes after a bodyless response", rest.len()));
        }
        Vec::new()
    } else {
        match (chunked, content_length) {
            (true, Some(_)) => return Err("both chunked and content-length".to_string()),
            (true, None) => decode_chunked(rest)?,
            (false, Some(declared)) => {
                if rest.len() != declared {
                    return Err(format!(
                        "content-length declared {declared} bytes, received {}",
                        rest.len()
                    ));
                }
                rest.to_vec()
            }
            (false, None) => {
                return Err("neither content-length nor chunked: body length unprovable".into())
            }
        }
    };
    Ok(Reply {
        status,
        headers,
        body,
    })
}

/// Decode a chunked body that must end exactly at the final CRLF.
fn decode_chunked(mut rest: &[u8]) -> std::result::Result<Vec<u8>, String> {
    let mut body = Vec::new();
    loop {
        let line_end = find(rest, b"\r\n").ok_or("chunk-size line without CRLF (truncated)")?;
        let line =
            std::str::from_utf8(&rest[..line_end]).map_err(|e| format!("chunk size: {e}"))?;
        let size_hex = line.split(';').next().unwrap_or_default();
        if size_hex.is_empty() || !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("bad chunk-size line `{line}`"));
        }
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|e| format!("chunk-size line `{line}`: {e}"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        let framed = size
            .checked_add(2)
            .filter(|&framed| rest.len() >= framed)
            .ok_or_else(|| format!("chunk of {size} bytes truncated"))?;
        if &rest[size..framed] != b"\r\n" {
            return Err("chunk data not followed by CRLF".to_string());
        }
        body.extend_from_slice(&rest[..size]);
        rest = &rest[framed..];
    }
    loop {
        let line_end =
            find(rest, b"\r\n").ok_or("chunked body lacks its final CRLF (truncated)")?;
        if line_end == 0 {
            rest = &rest[2..];
            break;
        }
        rest = &rest[line_end + 2..];
    }
    if !rest.is_empty() {
        return Err(format!("{} bytes after the chunked body", rest.len()));
    }
    Ok(body)
}

// ---- the legs -----------------------------------------------------------------------------------

/// **(E0)** On an undeclared gateway, Create, Abort and ListMultipartUploads are refused `503`
/// naming the variable, and the ordinary object verbs serve as before.
async fn refused_unless_declared(served: &Served, context: &str) {
    send(served.addr, "POST", "/b/k", "uploads", b"")
        .await
        .expect_unavailable(
            &["CreateMultipartUpload", REAPER_DECLARATION],
            &format!("Create with {context}"),
        );
    send(
        served.addr,
        "DELETE",
        "/b/k",
        &format!("uploadId={UPLOAD_ID}"),
        b"",
    )
    .await
    .expect_unavailable(
        &["AbortMultipartUpload", REAPER_DECLARATION],
        &format!("Abort with {context}"),
    );
    send(served.addr, "GET", "/b", "uploads", b"")
        .await
        .expect_unavailable(
            &["ListMultipartUploads", REAPER_DECLARATION],
            &format!("ListMultipartUploads with {context}"),
        );
    assert!(
        served.store.sessions().await.is_empty() && served.store.ledger().await.is_none(),
        "{context}: a refused verb writes nothing"
    );

    let bytes = b"an ordinary object";
    send(served.addr, "PUT", "/b/o", "", bytes).await.expect(
        200,
        None,
        &format!("PUT with {context}"),
    );
    let get = send(served.addr, "GET", "/b/o", "", b"").await;
    get.expect(200, None, &format!("GET with {context}"));
    assert_eq!(get.body, bytes);
    send(served.addr, "DELETE", "/b/o", "", b"").await.expect(
        204,
        None,
        &format!("DELETE with {context}"),
    );
}

/// **(E0)** On a declared gateway, ListMultipartUploads serves: `200`, naming `upload_id`, the
/// upload Create opened, and no other.
async fn list_uploads_served(served: &Served, upload_id: &str) {
    let reply = send(served.addr, "GET", "/b", "uploads", b"").await;
    reply.expect(200, None, "ListMultipartUploads with the reaper declared");
    let listing = reply.text();
    assert_eq!(
        listing.matches("<Upload>").count(),
        1,
        "one upload listed: {listing}"
    );
    assert_eq!(
        reply.element("UploadId").as_deref(),
        Some(upload_id),
        "the upload Create opened: {listing}"
    );
}

/// **(E0)** With the variable set to `value`, `serve_s3` refuses at load: it returns an error
/// naming the variable before it serves, and its listener answers nothing.
async fn refused_at_load(telemetry: &DurabilityTelemetry, value: &str) {
    std::env::set_var(REAPER_DECLARATION, value);
    let dir = tempfile::tempdir().expect("temp dir");
    let (gateway, _store) = gateway(&dir).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let serve = serve_s3(
        gateway,
        vec![credentials()],
        REGION.to_string(),
        listener,
        Some(telemetry.metrics_dispatch()),
    );
    let refused = tokio::time::timeout(PROMPT, serve)
        .await
        .unwrap_or_else(|_| panic!("{REAPER_DECLARATION}={value:?}: serve_s3 served"))
        .expect_err("serve_s3 refuses a declaration that is neither true nor false");
    assert!(
        refused.to_string().contains(REAPER_DECLARATION),
        "{REAPER_DECLARATION}={value:?}: the error names the variable: {refused}"
    );
    // The listener went with the refused serve: a request reaches no one.
    if let Ok(mut stream) = TcpStream::connect(addr).await {
        let _ = stream
            .write_all(b"GET /b/k HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
            .await;
        let mut answer = Vec::new();
        let _ = tokio::time::timeout(PROMPT, stream.read_to_end(&mut answer)).await;
        assert!(
            answer.is_empty(),
            "{REAPER_DECLARATION}={value:?}: a request was answered: {}",
            String::from_utf8_lossy(&answer)
        );
    }
}

#[tokio::test]
async fn the_reaper_gate_refuses_alarms_and_falls_silent_once_declared() {
    // The log capture, process-wide, before any gateway starts.
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .expect("this binary's only global subscriber");
    let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
    let undeclared = || signals(&telemetry, &capture, UNDECLARED_COUNTER, UNDECLARED);

    // (E0) The variable absent. (E1) Its alarm reaches both destinations, each its own signal.
    std::env::remove_var(REAPER_DECLARATION);
    let mut absent = Served::start(&telemetry).await;
    refused_unless_declared(&absent, "the variable absent").await;
    eventually(
        "the undeclared gateway's first alarm, at both destinations",
        PROMPT,
        || {
            let now = undeclared();
            async move { (now.counted >= 1 && now.audited >= 1).then_some(()) }
        },
    )
    .await;
    let alarm = capture.audits(UNDECLARED).remove(0);
    assert_eq!(
        alarm.field("variable"),
        Some(REAPER_DECLARATION),
        "the alarm names the variable: {alarm:?}"
    );
    let interval = alarm
        .field("interval_secs")
        .and_then(|secs| secs.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or_else(|| panic!("the alarm states its interval: {alarm:?}"));
    assert!(
        !interval.is_zero() && interval <= MAX_INTERVAL,
        "an alarm interval this test can wait out: {interval:?}"
    );
    absent.stop().await;

    // (E0) `false`. (E2) A second alarm follows the first, at both destinations, on the same
    // gateway: the first gateway has stopped, so nothing else raises one.
    let stopped = undeclared();
    std::env::set_var(REAPER_DECLARATION, "false");
    let mut off = Served::start(&telemetry).await;
    refused_unless_declared(&off, "the variable `false`").await;
    let first =
        eventually("the `false` gateway's first alarm", PROMPT, || {
            let now = undeclared();
            async move {
                (now.counted > stopped.counted && now.audited > stopped.audited).then_some(now)
            }
        })
        .await;
    eventually(
        "a second alarm without a restart, at both destinations",
        interval + PROMPT,
        || {
            let now = undeclared();
            async move {
                (now.counted > first.counted && now.audited > first.audited).then_some(())
            }
        },
    )
    .await;
    off.stop().await;

    // (E0) Neither `true` nor `false`: refused at load.
    for value in ["yes", "1", ""] {
        refused_at_load(&telemetry, value).await;
    }

    // (E0) `true`: the verbs serve. (E3) And no alarm is raised, at either destination, over
    // more than two intervals. The baseline is read before the declared gateway starts: every
    // undeclared gateway has stopped, so a signal past it can only be the declared one's, its
    // start included.
    let quiet = undeclared();
    std::env::set_var(REAPER_DECLARATION, "true");
    let declared = Served::start(&telemetry).await;
    let created = send(declared.addr, "POST", "/b/k", "uploads", b"").await;
    created.expect(200, None, "Create with the reaper declared");
    let upload_id = created.element("UploadId").expect("an upload id");
    list_uploads_served(&declared, &upload_id).await;
    send(
        declared.addr,
        "DELETE",
        "/b/k",
        &format!("uploadId={upload_id}"),
        b"",
    )
    .await
    .expect(204, None, "Abort with the reaper declared");
    tokio::time::sleep(interval * 2 + Duration::from_secs(1)).await;
    assert_eq!(
        undeclared(),
        quiet,
        "a declared gateway raises no reaper alarm at either destination"
    );

    // (P) A ledger recording another profile: Create is refused and alarmed, once per Create. The
    // ledger the Create above wrote is replaced, under its own bytes, by the canonical bytes of
    // one counting as many sessions under a profile whose `W_ref` differs from the shipped one.
    let shipped = declared.store.ledger().await.expect("the Create's ledger");
    let count = decode_admission_record(&shipped)
        .expect("a canonical ledger")
        .count();
    let w_ref = Budget::shipped().w_ref();
    let skewed_profile = (1..=64)
        .find_map(|bump| {
            let mut wire = serde_json::to_value(Budget::shipped()).expect("a profile is JSON");
            wire["w_ref"] = Value::from(w_ref + bump);
            serde_json::from_value::<Budget>(wire).ok()
        })
        .expect("a valid profile with another W_ref");
    let skewed_w_ref = skewed_profile.w_ref();
    assert_ne!(skewed_profile, Budget::shipped());
    let skewed = format!(
        "{{\"count\":{count},\"max_sessions\":{},\"profile\":{}}}",
        skewed_profile.max_sessions(),
        serde_json::to_string(&skewed_profile).expect("a profile is JSON")
    );
    let decoded =
        decode_admission_record(skewed.as_bytes()).expect("the skewed ledger is canonical");
    assert_eq!(decoded.profile(), &skewed_profile);
    let plant = WriteBatch::new()
        .require(MPUCTL_KEY.to_vec(), shipped)
        .put(MPUCTL_KEY.to_vec(), skewed.clone().into_bytes());
    let planted = declared
        .store
        .0
        .commit(plant)
        .await
        .expect("plant the ledger");
    assert_eq!(planted, CommitOutcome::Committed);

    let sessions = declared.store.sessions().await;
    for refused in 1..=2 {
        let before = signals(&telemetry, &capture, SKEW_COUNTER, SKEW);
        let reply = send(declared.addr, "POST", "/b/k", "uploads", b"").await;
        reply.expect_unavailable(&["profile"], "Create against a skewed ledger");
        let message = reply.element("Message").unwrap_or_default();
        for budget in [w_ref.to_string(), skewed_w_ref.to_string()] {
            assert!(
                !message.contains(&budget),
                "the client's message names no budget: {message:?}"
            );
        }
        assert_eq!(
            declared.store.sessions().await,
            sessions,
            "no session appeared"
        );
        assert_eq!(
            declared.store.ledger().await.as_deref(),
            Some(skewed.as_bytes()),
            "the ledger is byte-identical"
        );
        let after =
            eventually("the skew's signals", PROMPT, || {
                let now = signals(&telemetry, &capture, SKEW_COUNTER, SKEW);
                async move {
                    (now.counted > before.counted && now.audited > before.audited).then_some(now)
                }
            })
            .await;
        assert_eq!(
            after,
            Signals {
                counted: before.counted + 1,
                audited: before.audited + 1,
            },
            "one counter and one audit event for refused Create {refused}"
        );
        let audit = capture.audits(SKEW).pop().expect("the skew's audit event");
        let named = |field: &str, w_ref: u64| {
            audit
                .field(field)
                .is_some_and(|profile| profile.contains(&format!("w_ref: {w_ref},")))
        };
        assert!(
            named("local", w_ref) && named("ledger", skewed_w_ref),
            "the audit event names both profiles: {audit:?}"
        );
    }
    assert_eq!(undeclared(), quiet, "the skew raises nothing of E's");
    std::env::remove_var(REAPER_DECLARATION);
}
