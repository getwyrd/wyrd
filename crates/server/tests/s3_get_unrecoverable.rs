//! Issue #464: a `GET` of an object that cannot be served at all answers a structured,
//! retryable S3 error, not `200 OK` followed by a cut connection.
//!
//! A `GET` sends `200` and the object's `Content-Length` and only then rebuilds chunks as the
//! body is read. That is deliberate (#364): a fault in the middle of a body is a short read the
//! client can detect. But when the **first** chunk already has fewer than `k` readable fragments,
//! the gateway had promised the whole object before it found it could send none of it, and the
//! client saw `IncompleteRead(0 bytes read, …)`: no S3 error code, and nothing to tell it from a
//! network fault.
//!
//! This drives the production composition (`wyrd_server::cli::serve_s3_role`, which `cmd_s3`
//! calls) over real loopback gRPC D servers with a stock `aws-sdk-s3` client, as
//! `s3_gateway_cluster.rs` does, and takes the cluster below `k` for one chunk at a time by
//! hiding that chunk's fragment directory on two of the four D servers.
//!
//! RED before the fix: the `GET` with chunk 0 below `k` answers `200`, and its body fails.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use aws_sdk_s3::config::{Credentials as SdkCredentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_chunkstore_grpc::{ChunkStoreServer, ChunkStoreService};
use wyrd_gateway_s3::sigv4::Credentials as GatewayCredentials;
use wyrd_server::cli::{serve_s3_role, CoordinationBackend, MetadataBackend};

const ACCESS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const REGION: &str = "us-east-1";
/// The gateway's default chunk size, which this test leaves in place.
const CHUNK: usize = 1024 * 1024;
/// Two chunks: one whole, one short.
const OBJECT_LEN: usize = CHUNK + 300_000;

/// One D server over a fresh `FsChunkStore` on an ephemeral loopback port
/// (`s3_gateway_cluster.rs`'s `spawn_dserver`).
async fn spawn_dserver() -> (String, tempfile::TempDir, tokio::task::JoinHandle<()>) {
    let dir = tempfile::tempdir().expect("temp dir");
    let store = FsChunkStore::open(dir.path()).expect("open store");
    let service = ChunkStoreService::new(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(ChunkStoreServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve");
    });
    (format!("http://{addr}"), dir, server)
}

/// A stock SDK client with retries off, so one request is one answer.
fn sdk_client(addr: SocketAddr) -> Client {
    let http_client = aws_smithy_http_client::Builder::new().build_http();
    let config = aws_sdk_s3::Config::builder()
        .behavior_version_latest()
        .region(Region::new(REGION))
        .endpoint_url(format!("http://{addr}"))
        .credentials_provider(SdkCredentials::new(
            ACCESS_KEY, SECRET_KEY, None, None, "static",
        ))
        .http_client(http_client)
        .force_path_style(true)
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
        .stalled_stream_protection(aws_sdk_s3::config::StalledStreamProtectionConfig::disabled())
        .build();
    Client::from_conf(config)
}

/// The chunk directories (`<root>/<32-hex chunk>`, `chunkstore-fs`) under the D server roots.
fn chunk_names(roots: &[PathBuf]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for root in roots {
        for entry in std::fs::read_dir(root)
            .expect("read a D server root")
            .flatten()
        {
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.path().is_dir() && name.len() == 32 {
                names.insert(name);
            }
        }
    }
    names
}

fn hidden(root: &Path, chunk: &str) -> PathBuf {
    root.join(format!("{chunk}.hidden"))
}

/// Take `chunk` below `k` on the cluster: move its directory aside on each of `roots`, so those
/// D servers answer "no such fragment" for it. Their other chunks are untouched.
fn hide(roots: &[PathBuf], chunk: &str) {
    for root in roots {
        let dir = root.join(chunk);
        if dir.is_dir() {
            std::fs::rename(&dir, hidden(root, chunk)).expect("hide a chunk directory");
        }
    }
}

fn unhide(roots: &[PathBuf], chunk: &str) {
    for root in roots {
        let aside = hidden(root, chunk);
        if aside.is_dir() {
            std::fs::rename(&aside, root.join(chunk)).expect("restore a chunk directory");
        }
    }
}

/// What a whole-object `GET` did.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
    /// A status line and an S3 error code, before any body.
    Refused { status: u16, code: String },
    /// `200`, then a body that ended before its declared length.
    ShortRead,
    /// `200` and the whole body.
    Whole,
}

async fn get(client: &Client, bucket: &str, key: &str) -> Answer {
    let sent = client.get_object().bucket(bucket).key(key).send().await;
    match sent {
        Ok(got) => match got.body.collect().await.map(|body| body.into_bytes().len()) {
            Ok(OBJECT_LEN) => Answer::Whole,
            Ok(_) | Err(_) => Answer::ShortRead,
        },
        Err(err) => Answer::Refused {
            status: err
                .raw_response()
                .map(|r| r.status().as_u16())
                .expect("a refused GET carries an HTTP response"),
            code: err.code().unwrap_or("<no S3 error code>").to_string(),
        },
    }
}

fn unavailable() -> Answer {
    Answer::Refused {
        status: 503,
        code: "ServiceUnavailable".to_string(),
    }
}

/// The whole scenario is held to a bound: the client sets no deadlines and has stalled-stream
/// protection off, so a gateway that stops answering, or a body that never ends, fails the test
/// instead of hanging it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_whose_first_chunk_is_below_k_answers_503_before_any_body() {
    tokio::time::timeout(std::time::Duration::from_secs(240), scenario())
        .await
        .expect("the scenario ends within 240s");
}

async fn scenario() {
    // The multipart verbs answer only in a deployment that declares its reaper, which the gateway
    // reads once as it starts. This file holds one test, so nothing else reads the variable.
    std::env::set_var("WYRD_S3_MULTIPART_REAPER_DEPLOYED", "true");

    // Four D servers, rs(6,3): 9 fragments of a chunk over 4 servers, at most 3 on one. Hiding
    // a chunk on two servers leaves at most 5 readable, below k = 6.
    let mut endpoints = Vec::new();
    let mut dirs = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..4 {
        let (endpoint, dir, server) = spawn_dserver().await;
        endpoints.push(endpoint);
        dirs.push(dir);
        servers.push(server);
    }
    let roots: Vec<PathBuf> = dirs.iter().map(|d| d.path().to_path_buf()).collect();
    let two = &roots[..2];

    let data_dir = tempfile::tempdir().expect("data dir");
    let data_dir_path = data_dir.path().to_str().unwrap().to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind gateway");
    let gateway_addr = listener.local_addr().expect("gateway addr");
    let credentials = vec![GatewayCredentials {
        access_key_id: ACCESS_KEY.to_string(),
        secret_access_key: SECRET_KEY.to_string(),
    }];
    let serve_endpoints = endpoints.clone();
    let gateway_task = tokio::spawn(async move {
        serve_s3_role(
            MetadataBackend::Redb,
            CoordinationBackend::Mem,
            &data_dir_path,
            Some(&serve_endpoints),
            None,
            credentials,
            REGION.to_string(),
            listener,
            None,
        )
        .await
    });

    let client = sdk_client(gateway_addr);
    let bucket = "wyrd-bucket";
    let key = "unrecoverable/object";
    let object: Vec<u8> = (0..OBJECT_LEN).map(|i| (i % 251) as u8).collect();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        client.create_bucket().bucket(bucket).send(),
    )
    .await
    .expect("CreateBucket answers within 30s")
    .expect("CreateBucket is accepted");
    let put = client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(object.clone()))
        .send()
        .await
        .expect("the PUT is accepted");
    let etag = put.e_tag().expect("the PUT answers an ETag").to_string();

    let chunks: Vec<String> = chunk_names(&roots).into_iter().collect();
    assert_eq!(
        chunks.len(),
        2,
        "the object is two chunks on the D servers: {chunks:?}"
    );
    assert_eq!(get(&client, bucket, key).await, Answer::Whole);

    // Each chunk below k in turn. Which directory is the object's first chunk is not knowable
    // from the disk, and does not need to be: one of the two is, and the answers must be one of
    // each kind.
    let mut first_chunk = None;
    let mut answers = Vec::new();
    for chunk in &chunks {
        hide(two, chunk);
        let answer = get(&client, bucket, key).await;
        unhide(two, chunk);
        if answer == unavailable() {
            first_chunk = Some(chunk.clone());
        }
        answers.push(answer);
    }
    assert!(
        answers.contains(&unavailable()),
        "a GET whose first chunk is below k answers 503 ServiceUnavailable before any body, \
         not 200 and a cut connection (#464): {answers:?}"
    );
    assert!(
        answers.contains(&Answer::ShortRead),
        "a GET whose later chunk is below k still answers 200 and a detectable short read \
         (#364): {answers:?}"
    );
    let first_chunk = first_chunk.expect("one of the two chunks is the first");

    // With the first chunk below k:
    hide(two, &first_chunk);

    // a range inside it is refused the same way, before a 206 is sent;
    let ranged = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .range("bytes=0-99")
        .send()
        .await
        .expect_err("a range over the unreadable chunk is refused");
    assert_eq!(
        (
            ranged.raw_response().map(|r| r.status().as_u16()),
            ranged.code()
        ),
        (Some(503), Some("ServiceUnavailable")),
        "a ranged GET over a chunk below k answers 503 before any body"
    );

    // a range wholly inside the second chunk reads only that chunk, and is served;
    let tail = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .range(format!("bytes={}-{}", CHUNK, CHUNK + 99))
        .send()
        .await
        .expect("a range the readable chunk covers is served");
    let tail = tail.body.collect().await.expect("its body").into_bytes();
    assert_eq!(tail.as_ref(), &object[CHUNK..CHUNK + 100]);

    // and a conditional GET that needs no body still reads no chunk: 304, not 503.
    let not_modified = client
        .get_object()
        .bucket(bucket)
        .key(key)
        .if_none_match(&etag)
        .send()
        .await
        .expect_err("If-None-Match with the object's ETag is 304");
    assert_eq!(
        not_modified.raw_response().map(|r| r.status().as_u16()),
        Some(304),
        "a precondition that settles the request is answered before any chunk is read"
    );

    // A part copied from it (UploadPartCopy, #1284) reads the same stream, so it is refused the
    // same way.
    let upload = client
        .create_multipart_upload()
        .bucket(bucket)
        .key("unrecoverable/copy")
        .send()
        .await
        .expect("CreateMultipartUpload is accepted");
    let upload_id = upload.upload_id().expect("an upload id");
    let copy_part = || {
        client
            .upload_part_copy()
            .bucket(bucket)
            .key("unrecoverable/copy")
            .upload_id(upload_id)
            .part_number(1)
            .copy_source(format!("{bucket}/{key}"))
            .send()
    };
    let refused = copy_part()
        .await
        .expect_err("a part copy of the unreadable object is refused");
    assert_eq!(
        (
            refused.raw_response().map(|r| r.status().as_u16()),
            refused.code()
        ),
        (Some(503), Some("ServiceUnavailable")),
        "a part copy whose source chunk is below k answers 503"
    );

    // The fragments back, the object is whole again: the 503 was the truth about then, and
    // nothing about the object was changed by it. The upload the copy was refused on takes it now.
    unhide(two, &first_chunk);
    assert_eq!(get(&client, bucket, key).await, Answer::Whole);
    copy_part()
        .await
        .expect("the same part copy is served once the source is readable");

    gateway_task.abort();
    for server in servers {
        server.abort();
    }
}
