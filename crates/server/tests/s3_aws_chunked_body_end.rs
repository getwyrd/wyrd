//! An `aws-chunked` body ends where its transport ends, and the task that reads it stops with
//! its consumer (#1192).
//!
//! The decoder (`wyrd_gateway_s3::streaming::decode`) is shared by every path that takes an
//! `aws-chunked` body. Two faults lived in it:
//!
//! 1. Under the plain no-trailer framing (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`) it reported a
//!    clean end at the terminating zero-length chunk without reading on. Bytes sent after the
//!    terminator, inside the declared `Content-Length`, were dropped and the PUT answered `200`;
//!    a body whose `Content-Length` declared more than its framing carried was committed
//!    before the rest arrived, or whether or not it ever did.
//! 2. Its reader task outlived its consumer: the decoded stream did not own it, and the task
//!    noticed a dropped consumer only when it next had a chunk to send, so a quiet client kept
//!    the request body alive.
//!
//! Legs A–C drive the real router, SigV4 verifier, decoder and PUT write path over a loopback
//! listener, writing each request as raw bytes so the test controls the framing, the
//! `Content-Length` and when the client stops sending. Legs D–G drive the public decoder
//! directly with a source the test controls. E also checks that a transport fault's own cause
//! survives decoding, and that a stream which has ended or failed stays ended however often it
//! is polled again. F checks that a transport which panics before its end never yields a
//! clean end. G is a seeded campaign: each seed picks an object, how its framing is split into
//! transport frames, how source deliveries interleave with consumer polls, and how the
//! transport resolves (it ends, sends extra bytes, fails, or stays open while the consumer
//! drops the stream). It polls with a no-op waker, so a seed replays exactly.
//!
//! Every request is built from the public SigV4 client primitives present on the base tree
//! (`sign`, `sign_with_payload_hash`, `signing_key_for`, `crypto`), and the chunk signer is
//! written here from those primitives (mirrors `s3_streaming_trailer.rs`), so the file builds
//! unchanged against the base and its RED legs fail by assertion.

#![forbid(unsafe_code)]
// wall-clock exempt (test crate): SigV4 request dates against a live in-process server use
// real wall time; nothing here mixes clock sources within one asserted lifecycle (#619).
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_s3::crypto::{hex, hmac_sha256, sha256};
use wyrd_gateway_s3::sigv4::{
    format_amz_date, sign, sign_with_payload_hash, signing_key_for, Credentials, StreamingContext,
};
use wyrd_gateway_s3::streaming::{decode, DecodedStream, StreamingError};
use wyrd_gateway_s3::{S3Config, S3Gateway};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::BoxError;

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";
const SENTINEL: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

/// SHA-256 of the empty string, the fixed `Hash("")` line of every chunk string-to-sign.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

type Backend = Gateway<RedbMetadataStore, FsChunkStore, MemCoordination>;

/// Start the S3 gateway on an ephemeral loopback port (mirrors
/// `s3_streaming_trailer.rs::start_gateway`): a small store chunk size, so an object spans
/// several store chunks, under the single-PUT ceiling of 158 × 8 = 1,264 bytes (#671).
async fn start_gateway() -> (SocketAddr, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let gateway: Arc<Backend> = Arc::new(
        Gateway::new(
            RedbMetadataStore::in_memory().expect("redb"),
            FsChunkStore::open(dir.path()).expect("fs store"),
            MemCoordination::new(),
        )
        .with_chunk_size(8),
    );
    let config = S3Config::new(vec![Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }]);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = S3Gateway::new(gateway, config);
    tokio::spawn(async move {
        server.serve(listener).await.expect("serve");
    });
    // The object verbs need their bucket's record (ADR-0046 decision 4, #1223): create it over
    // S3, as a client does (CreateBucket, #1221).
    let signed = sign(
        "PUT",
        "/wyrd-bucket",
        "",
        &addr.to_string(),
        &format_amz_date(SystemTime::now()),
        b"",
        &creds(),
        REGION,
        "s3",
    );
    let headers = vec![
        ("authorization".to_string(), signed.authorization),
        ("x-amz-date".to_string(), signed.amz_date),
        ("x-amz-content-sha256".to_string(), signed.content_sha256),
    ];
    // Held to a bound as a whole (`exchange` bounds only its read), so a gateway that never
    // answers fails set-up instead of hanging it.
    let created = tokio::time::timeout(
        Duration::from_secs(30),
        exchange(addr, &head("PUT", "/wyrd-bucket", addr, &headers, 0), b""),
    )
    .await
    .expect("CreateBucket wyrd-bucket answered within 30s");
    assert_eq!(created.status, 200, "CreateBucket wyrd-bucket: {created:?}");
    (addr, dir)
}

fn creds() -> Credentials {
    Credentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }
}

/// A parsed answer: status, the S3 `<Code>` if the body carries one, and the body.
#[derive(Debug)]
struct Reply {
    status: u16,
    code: Option<String>,
    body: Vec<u8>,
}

fn parse_response(raw: &[u8]) -> Reply {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no header terminator in {:?}", String::from_utf8_lossy(raw)));
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .expect("status code")
        .parse()
        .expect("numeric status");
    let raw_body = &raw[split + 4..];
    let chunked = head.lines().any(|l| {
        let l = l.to_ascii_lowercase();
        l.starts_with("transfer-encoding:") && l.contains("chunked")
    });
    let body = if chunked {
        dechunk(raw_body)
    } else {
        raw_body.to_vec()
    };
    let text = String::from_utf8_lossy(&body);
    let code = text
        .split_once("<Code>")
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code.to_string());
    Reply { status, code, body }
}

/// Decode an HTTP/1.1 chunked-transfer body.
fn dechunk(mut raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let line_end = raw
            .windows(2)
            .position(|w| w == b"\r\n")
            .expect("chunk size line");
        let size = usize::from_str_radix(String::from_utf8_lossy(&raw[..line_end]).trim(), 16)
            .expect("hex chunk size");
        raw = &raw[line_end + 2..];
        if size == 0 {
            break;
        }
        out.extend_from_slice(&raw[..size]);
        raw = &raw[size + 2..];
    }
    out
}

/// The request head, with `content_length` as the declared `Content-Length`.
fn head(
    method: &str,
    path: &str,
    addr: SocketAddr,
    headers: &[(String, String)],
    content_length: usize,
) -> Vec<u8> {
    let mut request = format!("{method} {path} HTTP/1.1\r\nhost: {addr}\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!("content-length: {content_length}\r\n"));
    request.push_str("connection: close\r\n\r\n");
    request.into_bytes()
}

/// Send one request whose whole wire body is `body` on a fresh connection and read the answer.
async fn exchange(addr: SocketAddr, head: &[u8], body: &[u8]) -> Reply {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(head).await.expect("write head");
    stream.write_all(body).await.expect("write body");
    stream.flush().await.expect("flush");
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut raw))
        .await
        .expect("an answer within 10 s")
        .expect("read response");
    parse_response(&raw)
}

/// A signed GET of `path`.
async fn get(addr: SocketAddr, path: &str) -> Reply {
    let amz_date = format_amz_date(SystemTime::now());
    let signed = sign(
        "GET",
        path,
        "",
        &addr.to_string(),
        &amz_date,
        b"",
        &creds(),
        REGION,
        "s3",
    );
    let headers = vec![
        ("authorization".to_string(), signed.authorization),
        ("x-amz-date".to_string(), signed.amz_date),
        ("x-amz-content-sha256".to_string(), signed.content_sha256),
    ];
    exchange(addr, &head("GET", path, addr, &headers, 0), b"").await
}

/// The material a client's chunk signer holds.
struct ChunkSigner {
    signing_key: [u8; 32],
    date_time: String,
    scope: String,
}

impl ChunkSigner {
    /// The SigV4 chunk signature for `data` chained from `previous` (AWS "Transferring Payload
    /// in Multiple Chunks"), written from the public `crypto` primitives.
    fn sign(&self, previous: &str, data: &[u8]) -> String {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{}\n{}\n{}",
            self.date_time,
            self.scope,
            previous,
            EMPTY_SHA256,
            hex(&sha256(data))
        );
        hex(&hmac_sha256(&self.signing_key, string_to_sign.as_bytes()))
    }

    /// Frame `object` in `chunk`-byte signed chunks, then the terminating zero-length chunk
    /// `0;chunk-signature=…\r\n\r\n` of the plain no-trailer framing.
    fn frame(&self, seed: &str, object: &[u8], chunk: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut prev = seed.to_string();
        for data in object.chunks(chunk) {
            prev = self.sign(&prev, data);
            out.extend_from_slice(
                format!("{:x};chunk-signature={prev}\r\n", data.len()).as_bytes(),
            );
            out.extend_from_slice(data);
            out.extend_from_slice(b"\r\n");
        }
        prev = self.sign(&prev, b"");
        out.extend_from_slice(format!("0;chunk-signature={prev}\r\n\r\n").as_bytes());
        out
    }
}

/// A signed no-trailer `aws-chunked` PutObject of `object` to `path`: its headers (without
/// `Content-Length`, which each leg sets) and its complete framing.
fn chunked_put(addr: SocketAddr, path: &str, object: &[u8]) -> (Vec<(String, String)>, Vec<u8>) {
    let amz_date = format_amz_date(SystemTime::now());
    let seed = sign_with_payload_hash(
        "PUT",
        path,
        "",
        &addr.to_string(),
        &amz_date,
        SENTINEL,
        &creds(),
        REGION,
        "s3",
    );
    let seed_signature = seed
        .authorization
        .rsplit("Signature=")
        .next()
        .expect("authorization carries a Signature=")
        .to_string();
    let signer = ChunkSigner {
        signing_key: signing_key_for(SECRET_KEY, &amz_date[..8], REGION, "s3"),
        date_time: amz_date.clone(),
        scope: format!("{}/{REGION}/s3/aws4_request", &amz_date[..8]),
    };
    let framed = signer.frame(&seed_signature, object, 128);
    let headers = vec![
        ("authorization".to_string(), seed.authorization),
        ("x-amz-date".to_string(), seed.amz_date),
        ("x-amz-content-sha256".to_string(), seed.content_sha256),
        ("content-encoding".to_string(), "aws-chunked".to_string()),
        (
            "x-amz-decoded-content-length".to_string(),
            object.len().to_string(),
        ),
    ];
    (headers, framed)
}

fn object(seed: u32, len: u32) -> Vec<u8> {
    (0..len).map(|i| ((i * 7 + seed) % 251) as u8).collect()
}

/// Asserts the key at `path` holds `before`: absent (`404 NoSuchKey`) or the prior bytes.
async fn assert_unwritten(addr: SocketAddr, path: &str, before: Option<&[u8]>, what: &str) {
    let reply = get(addr, path).await;
    match before {
        None => {
            assert_eq!(
                (reply.status, reply.code.as_deref()),
                (404, Some("NoSuchKey")),
                "{what}: the key must not be written"
            );
        }
        Some(bytes) => {
            assert_eq!(
                reply.status, 200,
                "{what}: the prior object must still be served"
            );
            assert_eq!(
                reply.body, bytes,
                "{what}: the prior object's bytes must be unchanged"
            );
        }
    }
}

/// Write `object` at `path` with a well-formed body, for the legs that need a prior object.
async fn put_whole(addr: SocketAddr, path: &str, object: &[u8]) {
    let (headers, framed) = chunked_put(addr, path, object);
    let reply = exchange(
        addr,
        &head("PUT", path, addr, &headers, framed.len()),
        &framed,
    )
    .await;
    assert_eq!(
        reply.status, 200,
        "the prior object must be written: {reply:?}"
    );
}

/// **(A)** Bytes after the terminating chunk, counted in `Content-Length`, are refused `400
/// InvalidRequest` and the key is not written: absent stays absent, a prior object stays.
#[tokio::test]
async fn bytes_after_the_terminating_chunk_are_refused_and_nothing_is_written() {
    let (addr, _dir) = start_gateway().await;
    let prior = object(1, 300);
    put_whole(addr, "/wyrd-bucket/a-held", &prior).await;

    for (path, before) in [
        ("/wyrd-bucket/a-fresh", None),
        ("/wyrd-bucket/a-held", Some(prior.as_slice())),
    ] {
        let (headers, mut framed) = chunked_put(addr, path, &object(2, 1000));
        framed.extend_from_slice(b"extra");
        let reply = exchange(
            addr,
            &head("PUT", path, addr, &headers, framed.len()),
            &framed,
        )
        .await;
        assert_eq!(
            (reply.status, reply.code.as_deref()),
            (400, Some("InvalidRequest")),
            "{path}: five bytes after the terminator must be refused: {:?}",
            String::from_utf8_lossy(&reply.body)
        );
        assert_unwritten(addr, path, before, "bytes after the terminator").await;
    }
}

/// **(B)** A body 10 bytes shorter than its `Content-Length`: while the client holds its
/// connection open after the terminator, no answer arrives and nothing is published; once it
/// shuts down its write half the PUT is refused `400 IncompleteBody` and the key is not
/// written.
#[tokio::test]
async fn a_body_short_of_its_content_length_waits_then_is_refused_incomplete() {
    let (addr, _dir) = start_gateway().await;
    let prior = object(3, 300);
    put_whole(addr, "/wyrd-bucket/b-held", &prior).await;

    for (path, before) in [
        ("/wyrd-bucket/b-fresh", None),
        ("/wyrd-bucket/b-held", Some(prior.as_slice())),
    ] {
        let (headers, framed) = chunked_put(addr, path, &object(4, 1000));
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(&head("PUT", path, addr, &headers, framed.len() + 10))
            .await
            .expect("write head");
        stream.write_all(&framed).await.expect("write framing");
        stream.flush().await.expect("flush");

        // Held open for 1 s: no answer, and nothing published meanwhile.
        let mut first = [0u8; 1];
        let early = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut first)).await;
        assert!(
            early.is_err(),
            "{path}: the PUT must not be answered while its declared bytes have not arrived \
             (read {early:?})"
        );
        assert_unwritten(
            addr,
            path,
            before,
            "while the body is short and the client waits",
        )
        .await;

        // The client stops sending: the body did not arrive whole.
        stream.shutdown().await.expect("shut down the write half");
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut raw))
            .await
            .expect("an answer within 10 s of the shutdown")
            .expect("read response");
        let reply = parse_response(&raw);
        assert_eq!(
            (reply.status, reply.code.as_deref()),
            (400, Some("IncompleteBody")),
            "{path}: a body short of its Content-Length must be refused: {:?}",
            String::from_utf8_lossy(&reply.body)
        );
        assert_unwritten(addr, path, before, "after the short body was refused").await;
    }
}

/// **(C)** Guard: the same PutObject with `Content-Length` exactly its framing answers `200`
/// within 5 s and GET returns its bytes. A fix that waited for bytes the `Content-Length` says
/// are not coming would fail here.
#[tokio::test]
async fn a_well_formed_body_is_still_accepted_promptly() {
    let (addr, _dir) = start_gateway().await;
    let path = "/wyrd-bucket/c-whole";
    let body = object(5, 1000);
    let (headers, framed) = chunked_put(addr, path, &body);
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        exchange(
            addr,
            &head("PUT", path, addr, &headers, framed.len()),
            &framed,
        ),
    )
    .await
    .expect("a well-formed PUT is answered within 5 s");
    assert_eq!(
        reply.status,
        200,
        "{:?}",
        String::from_utf8_lossy(&reply.body)
    );
    let got = get(addr, path).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body, body, "the object must round-trip byte-identical");
}

/// A decoder context for the decoder-level legs: signed, no trailer.
fn decoder_ctx(decoded_content_length: u64) -> (StreamingContext, ChunkSigner) {
    let signer = ChunkSigner {
        signing_key: signing_key_for(SECRET_KEY, "20261211", REGION, "s3"),
        date_time: "20261211T000000Z".to_string(),
        scope: format!("20261211/{REGION}/s3/aws4_request"),
    };
    let ctx = StreamingContext {
        seed_signature: "a".repeat(64),
        signing_key: signer.signing_key,
        date_time: signer.date_time.clone(),
        scope: signer.scope.clone(),
        signed: true,
        trailer: None,
        decoded_content_length: Some(decoded_content_length),
    };
    (ctx, signer)
}

/// Sets its flag when dropped: proof that whatever held it let it go.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The plain no-trailer terminator `0;chunk-signature=<64 hex>\r\n\r\n` is this long.
const TERMINATOR_LEN: usize = "0;chunk-signature=".len() + 64 + 4;

/// `framed` without its terminating chunk: every data chunk, whole.
fn without_terminator(framed: &[u8]) -> Bytes {
    let cut = framed.len() - TERMINATOR_LEN;
    assert!(
        framed[cut..].starts_with(b"0;chunk-signature="),
        "the framing ends in its terminator"
    );
    Bytes::copy_from_slice(&framed[..cut])
}

/// **(D)** The reader stops with its consumer: dropping the decoded stream releases its source
/// within 1 s, while the source stays pending. Two shapes: the source yields part of a chunk
/// header (the decode is waiting on the client), or it yields twelve whole chunks of which the
/// consumer takes one (the decode could run ahead of its consumer, as the base tree's reader
/// did until its channel was full).
#[tokio::test]
async fn dropping_the_decoded_stream_releases_a_source_that_sends_nothing() {
    for ahead in [false, true] {
        let body = object(5, 1200);
        let (ctx, signer) = decoder_ctx(body.len() as u64);
        let delivered = if ahead {
            without_terminator(&signer.frame(&ctx.seed_signature, &body, 100))
        } else {
            Bytes::from_static(b"10;chunk-sig")
        };
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&dropped));
        let source = futures_util::stream::iter([Ok::<Bytes, BoxError>(delivered)])
            .chain(futures_util::stream::pending())
            .map(move |item| {
                let _held = &flag;
                item
            });
        let mut decoded = decode(Box::pin(source), ctx);

        let first = tokio::time::timeout(Duration::from_millis(100), decoded.next()).await;
        if ahead {
            let first = first
                .expect("a whole chunk is decoded")
                .expect("the stream has not ended")
                .expect("the chunk verifies");
            assert_eq!(first, body[..100], "the first chunk, decoded");
        } else {
            assert!(
                first.is_err(),
                "nothing to yield from half a chunk header: {first:?}"
            );
        }
        assert!(
            !dropped.load(Ordering::SeqCst),
            "the source is held while the stream is (ahead: {ahead})"
        );
        drop(decoded);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while !dropped.load(Ordering::SeqCst) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the reader still holds the source 1 s after its decoded stream was dropped \
                 (ahead: {ahead})"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// How the test releases the source in leg E.
enum Release {
    End,
    Error,
}

/// A decoded stream that has ended, or has yielded its first error, stays ended: each later
/// poll is its end again, with no further item and no panic. A consumer that keeps no
/// "finished" flag of its own may poll once more after the end.
async fn assert_stays_ended(decoded: &mut DecodedStream, what: &str) {
    for poll in 1..=3 {
        let again = tokio::time::timeout(Duration::from_secs(5), decoded.next())
            .await
            .unwrap_or_else(|_| panic!("{what}: poll {poll} after the end must not wait"));
        assert!(
            again.is_none(),
            "{what}: poll {poll} after the end must be the end again, not {:?}",
            again.map(|item| item.map(|bytes| bytes.len()))
        );
    }
}

/// **(E)** After the terminator the decoder waits for the transport: it yields neither an end
/// nor an error while the source is pending, ends cleanly when the source ends, and fails
/// when the source fails. Either way it then stays ended ([`assert_stays_ended`]).
#[tokio::test]
async fn the_decoded_stream_ends_only_when_its_transport_does() {
    for release in [Release::End, Release::Error] {
        let body = object(6, 300);
        let (ctx, signer) = decoder_ctx(body.len() as u64);
        let framed = signer.frame(&ctx.seed_signature, &body, 128);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
        tx.send(Ok(Bytes::from(framed))).expect("queue the framing");
        let source = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
        let mut decoded = decode(Box::pin(source), ctx);

        let mut got = Vec::new();
        while got.len() < body.len() {
            let item = tokio::time::timeout(Duration::from_secs(5), decoded.next())
                .await
                .expect("the decoded bytes arrive")
                .expect("the stream has not ended before its bytes")
                .expect("the decoded bytes are not an error");
            got.extend_from_slice(&item);
        }
        assert_eq!(got, body);

        let waiting = tokio::time::timeout(Duration::from_millis(500), decoded.next()).await;
        assert!(
            waiting.is_err(),
            "the decoded stream must neither end nor fail while its transport is still open \
             after the terminator: {:?}",
            waiting.map(|item| item.map(|r| r.map(|b| b.len())))
        );

        match release {
            Release::End => {
                drop(tx);
                let last = tokio::time::timeout(Duration::from_secs(5), decoded.next())
                    .await
                    .expect("the stream ends once its transport does");
                assert!(
                    last.is_none(),
                    "a clean end, not {:?}",
                    last.map(|r| r.is_ok())
                );
                assert_stays_ended(&mut decoded, "after a clean end").await;
            }
            Release::Error => {
                let fault: BoxError = Box::new(BodyReadFailed(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "connection reset by peer",
                )));
                tx.send(Err(fault)).expect("queue the transport fault");
                drop(tx);
                let last = tokio::time::timeout(Duration::from_secs(5), decoded.next())
                    .await
                    .expect("the stream reports its transport's failure");
                let err = match last {
                    Some(Err(err)) => err,
                    other => panic!(
                        "a transport that fails after the terminator must fail the stream, \
                         never end it cleanly: {:?}",
                        other.map(|r| r.is_ok())
                    ),
                };
                let chain = cause_chain(&err);
                assert!(
                    chain
                        .iter()
                        .any(|cause| cause == "connection reset by peer"),
                    "the transport fault's own cause must survive decoding, for the error \
                     log's cause chain: {chain:?}"
                );
                assert_stays_ended(&mut decoded, "after the stream's first error").await;
            }
        }
    }
}

/// A transport fault whose root cause is reachable only through `source()`, as hyper's and
/// axum's body errors are: their own text is a short description.
#[derive(Debug)]
struct BodyReadFailed(std::io::Error);

impl std::fmt::Display for BodyReadFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "error reading a body from connection")
    }
}

impl std::error::Error for BodyReadFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Every message in `err`'s cause chain, its own first.
fn cause_chain(err: &BoxError) -> Vec<String> {
    let mut chain = vec![err.to_string()];
    let mut source = std::error::Error::source(err.as_ref());
    while let Some(cause) = source {
        chain.push(cause.to_string());
        source = cause.source();
    }
    chain
}

/// **(F)** A transport that dies after the framing, before its end, never yields a clean end:
/// a source that yields one complete framing and then panics on its next poll. A clean end
/// here is what the write path would commit. The consumer runs on a task of its own, so the
/// panic is observed rather than failing the test: it may reach the consumer as an error item
/// or unwind through the consumer's own poll, never as the stream's end.
#[tokio::test]
async fn a_transport_that_dies_before_its_end_never_ends_the_stream_cleanly() {
    let body = object(7, 300);
    let (ctx, signer) = decoder_ctx(body.len() as u64);
    let mut framing = Some(Bytes::from(signer.frame(&ctx.seed_signature, &body, 128)));
    let source = futures_util::stream::poll_fn(move |_| match framing.take() {
        Some(framed) => std::task::Poll::Ready(Some(Ok::<Bytes, BoxError>(framed))),
        None => panic!("the transport failed in a way no error describes"),
    });
    let mut decoded = decode(Box::pin(source), ctx);
    let consumer = tokio::spawn(async move {
        let mut got = Vec::new();
        loop {
            match decoded.next().await {
                Some(Ok(bytes)) => got.extend_from_slice(&bytes),
                Some(Err(_)) => return (got, "an error"),
                None => return (got, "a clean end"),
            }
        }
    });

    match tokio::time::timeout(Duration::from_secs(5), consumer)
        .await
        .expect("the consumer finishes")
    {
        Err(joined) => assert!(
            joined.is_panic(),
            "the consumer unwound with the transport's panic, it was not cancelled: {joined}"
        ),
        Ok((got, end)) => {
            assert_eq!(got, body);
            assert_eq!(
                end, "an error",
                "a transport that died before its end must never end the decoded stream cleanly"
            );
        }
    }
}

/// A small seeded generator (SplitMix64), so each campaign case is a pure function of its seed.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `0..n`.
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn coin(&mut self) -> bool {
        self.next() & 1 == 1
    }
}

/// What the decoded stream has shown after a [`settle`].
#[derive(Debug)]
enum Seen {
    /// Pending: neither an end nor an error.
    Open,
    Ended,
    Failed(BoxError),
}

/// Poll `decoded` with a no-op waker until it is pending, ends or fails, appending the bytes it
/// yields to `got`. A pending poll is retried after a few runtime yields, so a decode that runs
/// on a task of its own (as the base tree's did) gets the same chance to make progress as one
/// that runs inside these polls.
async fn settle(decoded: &mut DecodedStream, got: &mut Vec<u8>) -> Seen {
    let mut idle = 0;
    loop {
        let polled = decoded.poll_next_unpin(&mut Context::from_waker(Waker::noop()));
        match polled {
            Poll::Ready(Some(Ok(bytes))) => {
                got.extend_from_slice(&bytes);
                idle = 0;
            }
            Poll::Ready(Some(Err(err))) => return Seen::Failed(err),
            Poll::Ready(None) => return Seen::Ended,
            Poll::Pending if idle == 8 => return Seen::Open,
            Poll::Pending => {
                idle += 1;
                tokio::task::yield_now().await;
            }
        }
    }
}

/// How a campaign case's transport resolves.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Resolution {
    /// The whole framing, then the transport's end: a clean end, with every byte.
    End,
    /// The whole framing, then 1 to 8 more bytes: a framing error, never an end.
    Extra,
    /// A seeded prefix of the frames, then a transport fault: an error that keeps the fault's
    /// cause, never an end.
    Fault,
    /// A seeded prefix of the frames, then the consumer drops the stream while the transport
    /// stays open: the source is released.
    Drop,
}

/// The campaign's seeds: `0..CAMPAIGN_SEEDS`. A failure names its seed, and the case replays
/// exactly: the decode runs inside the campaign's own no-op-waker polls and reads no clock.
const CAMPAIGN_SEEDS: u64 = 256;

/// **(G)** The end rule and the reader's lifetime, over seeded orders of transport events and
/// consumer polls. Each seed picks an object and a chunk size, splits the framing into
/// transport frames, interleaves their delivery with consumer polls, and picks how the
/// transport resolves ([`Resolution`]). In every case:
/// - while the transport is open and has carried only part or all of a valid framing, the
///   decoded stream stays pending (no end, no error), and what it has yielded is a prefix of
///   the object;
/// - the stream ends cleanly only for [`Resolution::End`], with every byte;
/// - once it has ended or failed, every later poll is its end again: no further item, no panic;
/// - dropping the decoded stream releases its source, whether the transport is open or not.
#[tokio::test]
async fn seeded_orders_of_transport_and_consumer_keep_the_end_rule() {
    for seed in 0..CAMPAIGN_SEEDS {
        campaign_case(seed).await;
    }
}

async fn campaign_case(seed: u64) {
    let mut rng = Seeded(seed);
    let body = object(seed as u32, rng.below(600) as u32);
    let chunk = 1 + rng.below(256);
    let (ctx, signer) = decoder_ctx(body.len() as u64);
    let framed = signer.frame(&ctx.seed_signature, &body, chunk);
    let mut frames = Vec::new();
    let mut rest = &framed[..];
    while !rest.is_empty() {
        let take = (1 + rng.below(97)).min(rest.len());
        frames.push(Bytes::copy_from_slice(&rest[..take]));
        rest = &rest[take..];
    }
    let resolution = [
        Resolution::End,
        Resolution::Extra,
        Resolution::Fault,
        Resolution::Drop,
    ][rng.below(4)];
    // A quarter of the faults and drops come after the whole framing, where the decode is
    // waiting for its transport's end; the rest at any frame.
    let at = match resolution {
        Resolution::End | Resolution::Extra => frames.len(),
        Resolution::Fault | Resolution::Drop if rng.below(4) == 0 => frames.len(),
        Resolution::Fault | Resolution::Drop => rng.below(frames.len() + 1),
    };
    let case = format!(
        "seed {seed}: {resolution:?} after {at} of {} frames, object {} bytes in {chunk}-byte \
         chunks",
        frames.len(),
        body.len()
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, BoxError>>();
    let released = Arc::new(AtomicBool::new(false));
    let flag = DropFlag(Arc::clone(&released));
    let source = futures_util::stream::poll_fn(move |cx| {
        let _held = &flag;
        rx.poll_recv(cx)
    });
    let mut decoded = decode(Box::pin(source), ctx);
    let mut got = Vec::new();

    // Deliver the first `at` frames, polling the consumer between deliveries in a seeded order
    // (a consumer that does not poll leaves frames queued in the transport).
    for frame in &frames[..at] {
        tx.send(Ok(frame.clone())).expect("the source is held");
        if rng.coin() {
            let seen = settle(&mut decoded, &mut got).await;
            assert!(
                matches!(seen, Seen::Open),
                "{case}: the decoded stream must stay pending while its open transport has \
                 carried only framing: {seen:?}"
            );
            assert!(
                body.starts_with(&got),
                "{case}: yielded bytes are not the object's"
            );
        }
    }
    if resolution != Resolution::Drop || rng.coin() {
        let seen = settle(&mut decoded, &mut got).await;
        assert!(
            matches!(seen, Seen::Open),
            "{case}: the decoded stream must stay pending while its open transport has carried \
             only framing: {seen:?}"
        );
        assert!(
            body.starts_with(&got),
            "{case}: yielded bytes are not the object's"
        );
    }

    match resolution {
        Resolution::End => {
            drop(tx);
            let seen = settle(&mut decoded, &mut got).await;
            assert!(
                matches!(seen, Seen::Ended),
                "{case}: a whole framing, then the transport's end, is a clean end: {seen:?}"
            );
            assert_eq!(got, body, "{case}: every byte, in order");
        }
        Resolution::Extra => {
            let extra: Vec<u8> = (0..1 + rng.below(8)).map(|_| rng.next() as u8).collect();
            tx.send(Ok(Bytes::from(extra))).expect("the source is held");
            match settle(&mut decoded, &mut got).await {
                Seen::Failed(err) => assert!(
                    matches!(
                        err.downcast_ref::<StreamingError>(),
                        Some(StreamingError::Framing(_))
                    ),
                    "{case}: bytes after the framing are a framing error: {err}"
                ),
                other => panic!("{case}: bytes after the framing must fail the stream: {other:?}"),
            }
        }
        Resolution::Fault => {
            let fault: BoxError = Box::new(BodyReadFailed(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            )));
            tx.send(Err(fault)).expect("the source is held");
            match settle(&mut decoded, &mut got).await {
                Seen::Failed(err) => {
                    let chain = cause_chain(&err);
                    assert!(
                        chain
                            .iter()
                            .any(|cause| cause == "connection reset by peer"),
                        "{case}: the fault's own cause survives decoding: {chain:?}"
                    );
                }
                other => panic!("{case}: a transport fault must fail the stream: {other:?}"),
            }
        }
        // The transport stays open (`tx` is held) while the consumer goes away.
        Resolution::Drop => {}
    }

    // Ended or failed, the stream stays ended however often it is polled again.
    if resolution != Resolution::Drop {
        let yielded = got.len();
        for poll in 1..=3 {
            let seen = settle(&mut decoded, &mut got).await;
            assert!(
                matches!(seen, Seen::Ended) && got.len() == yielded,
                "{case}: poll {poll} after the end or the first error must be the end again: \
                 {seen:?} after {} more bytes",
                got.len() - yielded
            );
        }
    }

    drop(decoded);
    for _ in 0..8 {
        if released.load(Ordering::SeqCst) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        released.load(Ordering::SeqCst),
        "{case}: dropping the decoded stream must release its source"
    );
}
