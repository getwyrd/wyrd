//! Issue #972: the plain GET of one object reports an object only for the status S3 answers it
//! with. [`S3Client::get_object`] sends no `Range`, so that status is `200`; a `206` answers a
//! range request (RFC 9110 §15.3.7) and carries part of an object, never the object.
//!
//! The production [`S3Client`] runs against a **scripted endpoint**: a loopback TCP listener
//! that reads one whole request and answers with the exact bytes written here, so no server in
//! between can correct the answer under test. The endpoint keeps the request head it read, so
//! each case also shows which request drew the answer: the plain GET with no `Range`, the
//! ranged one with it.
//!
//! * **(a)** Every other 2xx to the plain GET is [`S3Error::Unreadable`] with that status, the
//!   response's `x-amz-request-id` and a detail that names the status, however the answer is
//!   framed and whatever it carries, all the object's bytes included. The refusal is the
//!   head's: it does not wait for a body the endpoint holds back.
//! * **(b)** A `200` is still the whole object, byte for byte, with a `Content-Length` and
//!   chunked, the empty object included.
//! * **(c)** The statuses other requests are answered with still succeed: a ranged GET's `206`,
//!   a DELETE's `204`, a PUT's `200`.
//!
//! The detail is searched for `HTTP <status>`, words only the client's own report carries: the
//! SDK's report beside it quotes the response's status as a number, and its headers.

#![forbid(unsafe_code)]

use std::ffi::OsString;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use wyrd_validate::s3::Fetched;
use wyrd_validate::{
    resolve_config, Deadlines, ObjectBody, PutSource, ResolvedConfig, S3Client, S3Error,
};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const KEY: &str = "object";

/// The length of the object the endpoint is asked for.
const OBJECT_LEN: usize = 3000;
/// The bytes a PUT sends.
const PUT_BODY: &[u8] = b"sixteen bytes!!!";
/// The `ETag` a PUT is answered with.
const ETAG: &str = "\"0123456789abcdef0123456789abcdef\"";

/// The test's bound on one call: longer than every deadline of the client's, so one of those
/// fires first where one applies.
const STALL: Duration = Duration::from_secs(30);
/// How long the endpoint waits for the client to close the connection once it has written its
/// answer, and half of what the test waits for the endpoint's record.
const CLOSE_WAIT: Duration = Duration::from_secs(10);

// --- objects and answers -------------------------------------------------------------------

/// The object: each byte a function of its offset, so a dropped, repeated or reordered piece
/// cannot compare equal.
fn object() -> Vec<u8> {
    (0..OBJECT_LEN as u64)
        .map(|offset| (offset.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as u8 ^ offset as u8)
        .collect()
}

/// `data` as one whole chunked body (RFC 9112 §7.1), in chunks of at most `size` bytes, its
/// terminal chunk included.
fn chunked(data: &[u8], size: usize) -> Vec<u8> {
    let mut framed = Vec::new();
    for chunk in data.chunks(size) {
        framed.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        framed.extend_from_slice(chunk);
        framed.extend_from_slice(b"\r\n");
    }
    framed.extend_from_slice(b"0\r\n\r\n");
    framed
}

type Header = (&'static str, String);

fn length(n: usize) -> Header {
    ("Content-Length", n.to_string())
}

fn transfer_encoding(coding: &str) -> Header {
    ("Transfer-Encoding", coding.to_string())
}

/// The `Content-Range` of bytes `first` to `last` of the object.
fn content_range(first: usize, last: usize) -> Header {
    (
        "Content-Range",
        format!("bytes {first}-{last}/{OBJECT_LEN}"),
    )
}

/// One scripted answer.
struct Script {
    /// The status code and reason phrase.
    status: &'static str,
    /// The `x-amz-request-id`, when the answer carries one.
    request_id: Option<String>,
    headers: Vec<Header>,
    /// The bytes after the head, as sent.
    body: Vec<u8>,
    /// Whether the endpoint keeps its side of the connection open after `body`, rather than
    /// ending it: what is missing of a body is then held back, not cut off.
    held_open: bool,
}

impl Script {
    fn new(status: &'static str, request_id: &str, headers: Vec<Header>, body: Vec<u8>) -> Self {
        Self {
            status,
            request_id: Some(request_id.to_string()),
            headers,
            body,
            held_open: false,
        }
    }

    fn bytes(&self) -> Vec<u8> {
        let mut head = format!("HTTP/1.1 {}\r\n", self.status);
        if let Some(id) = &self.request_id {
            let _ = write!(head, "x-amz-request-id: {id}\r\n");
        }
        for (name, value) in &self.headers {
            let _ = write!(head, "{name}: {value}\r\n");
        }
        head.push_str("\r\n");
        let mut bytes = head.into_bytes();
        bytes.extend_from_slice(&self.body);
        bytes
    }
}

// --- the scripted endpoint -----------------------------------------------------------------

/// What the endpoint saw of one exchange.
#[derive(Debug)]
struct Served {
    /// The request head, as text.
    request: String,
    /// Whether the client closed the connection within [`CLOSE_WAIT`] of the answer.
    closed_by_client: bool,
}

impl Served {
    fn method(&self) -> &str {
        self.request.split(' ').next().unwrap_or_default()
    }

    fn header(&self, name: &str) -> Option<&str> {
        header(&self.request, name)
    }
}

/// The value of header `name` (any case) in the request head `head`.
fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (field, value) = line.split_once(':')?;
        field
            .trim()
            .eq_ignore_ascii_case(name)
            .then_some(value.trim())
    })
}

/// One scripted exchange on an ephemeral loopback port. The serving task is owned and aborted
/// on drop.
struct Endpoint {
    addr: SocketAddr,
    task: JoinSet<std::io::Result<Served>>,
}

impl Endpoint {
    async fn start(script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("endpoint bind");
        let addr = listener.local_addr().expect("endpoint addr");
        let mut task = JoinSet::new();
        task.spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let request = read_request(&mut stream).await?;
            stream.write_all(&script.bytes()).await?;
            if !script.held_open {
                // Only this side, then wait for the client to close its own, so the client
                // reads the end of the answer as an end and never as a reset.
                let _ = stream.shutdown().await;
            }
            let mut sink = [0u8; 1024];
            let closed_by_client = timeout(CLOSE_WAIT, async {
                while matches!(stream.read(&mut sink).await, Ok(n) if n > 0) {}
            })
            .await
            .is_ok();
            Ok(Served {
                request,
                closed_by_client,
            })
        });
        Self { addr, task }
    }

    async fn served(mut self, case: &str) -> Served {
        timeout(2 * CLOSE_WAIT, self.task.join_next())
            .await
            .unwrap_or_else(|_| panic!("{case}: the endpoint never finished"))
            .expect("the endpoint ran")
            .expect("the endpoint task did not panic")
            .unwrap_or_else(|e| panic!("{case}: the endpoint failed: {e}"))
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn read_more(stream: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<()> {
    match stream.read_buf(buf).await? {
        0 => Err(std::io::ErrorKind::UnexpectedEof.into()),
        _ => Ok(()),
    }
}

/// Read one whole request, head and body, so the answer comes after the request it answers.
/// Returns its head. The one request here with a body is the PUT's, whose length the client
/// declares; a request framed any other way is refused rather than answered early.
async fn read_request(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut buf = Vec::with_capacity(4096);
    let head_end = loop {
        if let Some(i) = find(&buf, b"\r\n\r\n") {
            break i + 4;
        }
        read_more(stream, &mut buf).await?;
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    if let Some(coding) = header(&head, "transfer-encoding") {
        return Err(std::io::Error::other(format!(
            "a request framed by a Transfer-Encoding ({coding}), which this endpoint does not read"
        )));
    }
    let body: usize = header(&head, "content-length").map_or(0, |n| {
        n.parse().expect("a request Content-Length is a number")
    });
    while buf.len() < head_end + body {
        read_more(stream, &mut buf).await?;
    }
    Ok(head)
}

// --- the client, built the way the binary builds it ----------------------------------------

/// A resolved configuration for `endpoint`, through the production argument parser and
/// credential resolution.
fn resolved(endpoint: SocketAddr) -> ResolvedConfig {
    let endpoint = format!("http://{endpoint}");
    let pairs = [
        ("--endpoint", endpoint.as_str()),
        ("--region", "us-east-1"),
        ("--bucket", "validate"),
        ("--scenario", "smoke"),
        ("--duration", "1m"),
        ("--workers", "1"),
        ("--seed", "972"),
        ("--out", "unused"),
        ("--run-id", "s3-client-get-status"),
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
    resolve_config(&args, &lookup).expect("the configuration resolves")
}

/// The client under test: production defaults except the deadlines, shortened so a hung case
/// fails fast.
fn client(endpoint: SocketAddr) -> S3Client {
    let deadlines = Deadlines {
        connect: Duration::from_secs(5),
        operation: Duration::from_secs(15),
        body_idle: Duration::from_secs(5),
        body: Duration::from_secs(15),
    };
    S3Client::with_deadlines(&resolved(endpoint), deadlines)
}

/// Every byte `body` hands over, or how it failed.
async fn drained(mut body: ObjectBody) -> Result<Vec<u8>, S3Error> {
    let mut bytes = Vec::new();
    while let Some(piece) = body.next_piece().await? {
        bytes.extend_from_slice(&piece);
    }
    Ok(bytes)
}

/// `call` within [`STALL`].
async fn bounded<T>(case: &str, call: impl std::future::Future<Output = T>) -> T {
    timeout(STALL, call)
        .await
        .unwrap_or_else(|_| panic!("{case}: no outcome within {STALL:?}"))
}

/// What `get_object` returned for one answer: the declared length of the object and every byte
/// of it, or the error of the call or of its body.
type Got = Result<(Option<u64>, Vec<u8>), S3Error>;

/// The plain GET of [`KEY`], answered with `script`. Checks that what the endpoint answered was
/// a GET with no `Range`, and that the client closed the connection after it.
async fn plain_get(case: &str, script: Script) -> Got {
    let endpoint = Endpoint::start(script).await;
    let client = client(endpoint.addr);
    let got = bounded(case, async {
        let body = client.get_object(KEY).await?;
        Ok((body.content_length(), drained(body).await?))
    })
    .await;
    let served = endpoint.served(case).await;
    assert_eq!(served.method(), "GET", "{case}: {served:?}");
    assert_eq!(served.header("range"), None, "{case}: {served:?}");
    assert!(served.closed_by_client, "{case}: {served:?}");
    got
}

/// `got`, in words short enough for a failure message.
fn shown(got: &Got) -> String {
    match got {
        Ok((declared, bytes)) => format!(
            "an object of {} bytes, declared as {declared:?}",
            bytes.len()
        ),
        Err(e) => format!("{e:?}"),
    }
}

// --- (a) any other 2xx is no object ---------------------------------------------------------

#[tokio::test]
async fn a_2xx_other_than_200_to_a_plain_get_is_unreadable_never_an_object() {
    let object = object();
    let part = object[..100].to_vec();
    let cases: Vec<(&str, u16, Script)> = vec![
        // The three answers issue #972 found reported as objects.
        (
            "a 206 carrying 100 of 3,000 bytes",
            206,
            Script::new(
                "206 Partial Content",
                "972-206-part",
                vec![content_range(0, 99), length(100)],
                part.clone(),
            ),
        ),
        (
            "a 203",
            203,
            Script::new(
                "203 Non-Authoritative Information",
                "972-203",
                vec![length(100)],
                part.clone(),
            ),
        ),
        (
            "a 204 of declared length 0",
            204,
            Script::new("204 No Content", "972-204-length", vec![length(0)], vec![]),
        ),
        // Refused for its status, not for the framing it lacks.
        (
            "a 204 with no framing header",
            204,
            Script::new("204 No Content", "972-204-bare", vec![], vec![]),
        ),
        (
            "a 201 with a body",
            201,
            Script::new("201 Created", "972-201", vec![length(100)], part.clone()),
        ),
        // Every byte of the object, and still not the answer to this request.
        (
            "a 206 carrying all 3,000 bytes",
            206,
            Script::new(
                "206 Partial Content",
                "972-206-whole",
                vec![content_range(0, OBJECT_LEN - 1), length(OBJECT_LEN)],
                object.clone(),
            ),
        ),
        (
            "a chunked 206",
            206,
            Script::new(
                "206 Partial Content",
                "972-206-chunked",
                vec![content_range(0, 99), transfer_encoding("chunked")],
                chunked(&part, 64),
            ),
        ),
        // Framing a `200` would be a body error for: the status is judged first.
        (
            "a close-delimited 206",
            206,
            Script::new(
                "206 Partial Content",
                "972-206-close",
                vec![content_range(0, 99)],
                part.clone(),
            ),
        ),
        (
            "a 206 in a coding the client does not read",
            206,
            Script::new(
                "206 Partial Content",
                "972-206-gzip",
                vec![content_range(0, 99), transfer_encoding("gzip")],
                part.clone(),
            ),
        ),
        // A 2xx no specification defines.
        (
            "a 299",
            299,
            Script::new("299 Fine", "972-299", vec![length(100)], part.clone()),
        ),
        // The request id is the server's or none.
        (
            "a 206 with no request id",
            206,
            Script {
                request_id: None,
                ..Script::new(
                    "206 Partial Content",
                    "",
                    vec![content_range(0, 99), length(100)],
                    part,
                )
            },
        ),
        // Judged on the head: the body the endpoint declares never comes.
        (
            "a 206 whose body is held back",
            206,
            Script {
                held_open: true,
                ..Script::new(
                    "206 Partial Content",
                    "972-206-held",
                    vec![content_range(0, 99), length(100)],
                    vec![],
                )
            },
        ),
    ];
    // Every case is run, so one that fails does not hide the others.
    let mut failures = Vec::new();
    for (case, status, script) in cases {
        let request_id = script.request_id.clone();
        let got = plain_get(case, script).await;
        let names_the_status = format!("HTTP {status}");
        let refused = matches!(
            &got,
            Err(S3Error::Unreadable {
                status: reported,
                request_id: id,
                detail,
            }) if *reported == status && *id == request_id && detail.contains(&names_the_status)
        );
        if !refused {
            failures.push(format!("{case}: {}", shown(&got)));
        }
    }
    assert!(
        failures.is_empty(),
        "{} answer(s) not refused as Unreadable with their status, request id and a detail \
         naming the status:\n  {}",
        failures.len(),
        failures.join("\n  ")
    );
}

// --- (b) a 200 is the whole object ----------------------------------------------------------

#[tokio::test]
async fn a_200_to_a_plain_get_is_the_whole_object() {
    let object = object();
    let cases = [
        (
            "with a Content-Length",
            vec![length(OBJECT_LEN)],
            &object[..],
        ),
        ("chunked", vec![transfer_encoding("chunked")], &object[..]),
        ("empty, with a Content-Length", vec![length(0)], &[][..]),
        (
            "empty, chunked",
            vec![transfer_encoding("chunked")],
            &[][..],
        ),
    ];
    for (case, framing, sent) in cases {
        let by_length = framing[0].0 == "Content-Length";
        let body = if by_length {
            sent.to_vec()
        } else {
            chunked(sent, 1024)
        };
        let got = plain_get(case, Script::new("200 OK", "972-200", framing, body)).await;
        let declared = by_length.then_some(sent.len() as u64);
        assert!(
            matches!(&got, Ok((of, bytes)) if *of == declared && bytes == sent),
            "{case}: expected the {}-byte object, declared as {declared:?}, got {}",
            sent.len(),
            shown(&got)
        );
    }
}

// --- (c) the other requests' own successes --------------------------------------------------

#[tokio::test]
async fn a_ranged_gets_206_a_deletes_204_and_a_puts_200_are_still_successes() {
    // The same `206` as in (a), to the request it answers.
    let part = object()[..100].to_vec();
    let endpoint = Endpoint::start(Script::new(
        "206 Partial Content",
        "972-ranged",
        vec![content_range(0, 99), length(100)],
        part.clone(),
    ))
    .await;
    let client_of_range = client(endpoint.addr);
    let fetched = bounded("ranged GET", client_of_range.get_object_range(KEY, 0, 99))
        .await
        .unwrap_or_else(|e| panic!("ranged GET: {e}"));
    let Fetched::Object {
        head,
        body: Ok(body),
    } = fetched
    else {
        panic!("a 206 to a ranged GET streams its body: {fetched:?}");
    };
    assert_eq!(head.status, 206);
    assert_eq!(head.request_id(), Some("972-ranged"));
    assert_eq!(head.header("content-range"), Some("bytes 0-99/3000"));
    let bytes = bounded("ranged GET body", drained(*body)).await;
    assert_eq!(bytes, Ok(part), "ranged GET");
    let served = endpoint.served("ranged GET").await;
    assert_eq!(served.method(), "GET", "{served:?}");
    assert_eq!(served.header("range"), Some("bytes=0-99"), "{served:?}");

    let endpoint =
        Endpoint::start(Script::new("204 No Content", "972-delete", vec![], vec![])).await;
    let client_of_delete = client(endpoint.addr);
    let deleted = bounded("DELETE", client_of_delete.delete_object(KEY)).await;
    assert_eq!(deleted, Ok(()), "DELETE");
    let served = endpoint.served("DELETE").await;
    assert_eq!(served.method(), "DELETE", "{served:?}");

    let endpoint = Endpoint::start(Script::new(
        "200 OK",
        "972-put",
        vec![("ETag", ETAG.to_string()), length(0)],
        vec![],
    ))
    .await;
    let client_of_put = client(endpoint.addr);
    let source = stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(PUT_BODY))]);
    let source = PutSource::new(PUT_BODY.len() as u64, source);
    let put = bounded("PUT", client_of_put.put_object(KEY, source))
        .await
        .unwrap_or_else(|e| panic!("PUT: {e}"));
    assert_eq!(put.etag.as_deref(), Some(ETAG), "PUT");
    let served = endpoint.served("PUT").await;
    assert_eq!(served.method(), "PUT", "{served:?}");
}
