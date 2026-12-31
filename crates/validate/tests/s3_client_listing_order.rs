//! Issue #1173: S3 lists keys in ascending UTF-8 byte order across the whole listing, however it
//! is cut into pages, so a page that starts with a key sorting before the last key of an earlier
//! page is a protocol error on that page, found before the next page is asked for.
//!
//! The production [`S3Client`] follows `ListObjectsV2` and `ListObjects` (version 1) against a
//! scripted loopback endpoint that answers one page a request and records every request it read.
//! Each case runs in both versions:
//!
//! * **(a)** `[c, d]` then `[a, b]`: refused on page 2, naming both keys; page 3, which page 2
//!   says exists, is never asked for;
//! * **(b)** the same with an empty page between the two, refused on page 3;
//! * **(c)** the order is by UTF-8 bytes: `Z` then `a` passes, `a` then `Z` is refused;
//! * **(d)** a listing in order passes, and so does one that lists a key again at a page boundary
//!   (`[a, b]`, `[b, c]`): a key listed twice is the caller's to judge;
//! * **(e)** a key listed again out of order (`[a, b]` then `[a]`) is refused on page 2.
//!
//! Every version 1 page names a `<NextMarker>` that sorts before every key listed: a page is
//! already refused for a key at or before the marker it was asked from, which would hide the
//! order between the pages.
//!
//! RED before #1173: (a), (b), the refused half of (c), and (e) return the whole listing.

#![forbid(unsafe_code)]

use std::ffi::OsString;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::timeout;
use wyrd_validate::s3::{Answer, Listing, ListingError, NoResult, Outcome};
use wyrd_validate::{resolve_config, Deadlines, S3Client};

const BUCKET: &str = "validate";
const PREFIX: &str = "list/";
/// The test's own bound on one listing call, past every client deadline.
const STALL: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Version {
    V1,
    V2,
}

const VERSIONS: [Version; 2] = [Version::V1, Version::V2];

/// What page `page` (the first is 1) is asked from: sorts before every key under [`PREFIX`].
fn cursor(page: usize) -> String {
    format!("list-{page}")
}

/// Page `page` of a listing in `version`, listing `keys` (each under [`PREFIX`]): it echoes the
/// cursor it is asked from and, unless it is `last`, names the next page's.
fn page_body(version: Version, page: usize, keys: &[&str], last: bool) -> String {
    let entries: String = keys
        .iter()
        .map(|key| format!("<Contents><Key>{PREFIX}{key}</Key><Size>7</Size></Contents>"))
        .collect();
    let (echo, next, count) = match version {
        Version::V1 => ("Marker", "NextMarker", String::new()),
        Version::V2 => (
            "ContinuationToken",
            "NextContinuationToken",
            format!("<KeyCount>{}</KeyCount>", keys.len()),
        ),
    };
    let echo = if page == 1 {
        String::new()
    } else {
        format!("<{echo}>{}</{echo}>", cursor(page))
    };
    let next = if last {
        String::new()
    } else {
        format!("<{next}>{}</{next}>", cursor(page + 1))
    };
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>{BUCKET}</Name><Prefix>{PREFIX}</Prefix>{count}<MaxKeys>2</MaxKeys>\
         <IsTruncated>{}</IsTruncated>{echo}{next}{entries}</ListBucketResult>",
        !last
    )
}

/// A loopback endpoint that answers its `n`th request with the `n`th page and any request past
/// the last with a `500`, recording every request head it read. Owned, and aborted on drop.
struct Endpoint {
    addr: SocketAddr,
    heads: Arc<Mutex<Vec<String>>>,
    _task: JoinSet<()>,
}

impl Endpoint {
    async fn start(pages: Vec<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let heads = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&heads);
        let mut task = JoinSet::new();
        task.spawn(async move {
            let mut pages = pages.into_iter();
            // One request a connection, as the client sends them. A listing's GET has no body.
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    match stream.read_buf(&mut head).await {
                        Ok(n) if n > 0 => {}
                        _ => break,
                    }
                }
                record
                    .lock()
                    .expect("lock")
                    .push(String::from_utf8_lossy(&head).into_owned());
                let (status, body) = pages.next().map_or_else(
                    || ("500 Internal Server Error", String::new()),
                    |page| ("200 OK", page),
                );
                let answer = format!(
                    "HTTP/1.1 {status}\r\nx-amz-request-id: listing-order\r\n\
                     Content-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                // A client that hung up shows in what the call returns.
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        Self {
            addr,
            heads,
            _task: task,
        }
    }
}

/// A client for `addr`, configured through the production argument parser.
fn client(addr: SocketAddr) -> S3Client {
    let endpoint = format!("http://{addr}");
    let args: Vec<String> = [
        ("--endpoint", endpoint.as_str()),
        ("--region", "us-east-1"),
        ("--bucket", BUCKET),
        ("--scenario", "smoke"),
        ("--duration", "1m"),
        ("--workers", "1"),
        ("--seed", "1173"),
        ("--out", "unused"),
        ("--run-id", "s3-client-listing-order"),
        ("--driver-placement", "loopback"),
    ]
    .iter()
    .flat_map(|(flag, value)| [flag.to_string(), value.to_string()])
    .collect();
    let lookup = |name: &str| -> Option<OsString> {
        match name {
            "AWS_ACCESS_KEY_ID" => Some("AKIAIOSFODNN7EXAMPLE".into()),
            "AWS_SECRET_ACCESS_KEY" => Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            _ => None,
        }
    };
    let config = resolve_config(&args, &lookup).expect("the configuration resolves");
    let deadlines = Deadlines {
        connect: Duration::from_secs(5),
        operation: Duration::from_secs(10),
        body_idle: Duration::from_secs(5),
        body: Duration::from_secs(10),
    };
    S3Client::with_deadlines(&config, deadlines)
}

/// The listing of `pages`, the last of them ending it, as the client's own call in `version`
/// follows it. Asserts that the endpoint was asked for exactly the first `asked` pages, in order.
async fn listed(
    version: Version,
    pages: &[&[&str]],
    asked: usize,
    case: &str,
) -> Result<Listing, ListingError> {
    let bodies = (1..)
        .zip(pages)
        .map(|(page, keys)| page_body(version, page, keys, page == pages.len()))
        .collect();
    let endpoint = Endpoint::start(bodies).await;
    let client = client(endpoint.addr);
    let listing = timeout(STALL, async {
        match version {
            Version::V1 => client.list_objects_v1(PREFIX, 2).await,
            Version::V2 => client.list_objects_v2(PREFIX, 2).await,
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{case}: no outcome within {STALL:?}"));
    let heads = endpoint.heads.lock().expect("lock").clone();
    assert_eq!(
        heads.len(),
        asked,
        "{case}: pages asked for; the call gave {listing:?}"
    );
    for (page, head) in (1..).zip(&heads) {
        assert!(
            page == 1 || head.contains(&cursor(page)),
            "{case}: request {page} does not continue from page {}:\n{head}",
            page - 1
        );
    }
    listing
}

/// `pages`, in both versions, is refused on page `refused` because it lists `key` after `after`,
/// and the page after it is never asked for although there is one.
async fn assert_out_of_order(pages: &[&[&str]], refused: usize, key: &str, after: &str) {
    assert!(refused < pages.len(), "no page follows the refused one");
    for version in VERSIONS {
        let case = format!("{version:?} {pages:?}");
        match listed(version, pages, refused, &case).await {
            Err(ListingError::Page {
                page,
                cause:
                    NoResult::Answered(Answer {
                        head,
                        outcome: Outcome::Unreadable { detail, .. },
                    }),
            }) => {
                assert_eq!(page, refused, "{case}: the page refused");
                assert_eq!(head.status, 200, "{case}");
                for needle in [
                    format!("{:?}", format!("{PREFIX}{key}")),
                    format!("{:?}", format!("{PREFIX}{after}")),
                    "not in ascending order".to_string(),
                ] {
                    assert!(detail.contains(&needle), "{case}: no {needle} in {detail}");
                }
            }
            other => panic!("{case}: not refused for its order: {other:?}"),
        }
    }
}

/// `pages`, in both versions, is followed to its end and reported whole, every key as listed.
async fn assert_whole(pages: &[&[&str]]) {
    for version in VERSIONS {
        let case = format!("{version:?} {pages:?}");
        let listing = listed(version, pages, pages.len(), &case)
            .await
            .unwrap_or_else(|e| panic!("{case}: refused: {e}"));
        let got: Vec<&str> = listing.entries.iter().map(|e| e.key.as_str()).collect();
        let want: Vec<String> = pages
            .iter()
            .copied()
            .flatten()
            .map(|key| format!("{PREFIX}{key}"))
            .collect();
        assert_eq!(got, want, "{case}");
    }
}

#[tokio::test]
async fn a_a_page_that_sorts_before_an_earlier_one_is_refused_before_the_next() {
    assert_out_of_order(&[&["c", "d"], &["a", "b"], &["e"]], 2, "a", "d").await;
    // One key back is enough: the page is held to the last key before it, not to the first.
    assert_out_of_order(&[&["a", "c"], &["b", "d"], &["e"]], 2, "b", "c").await;
}

#[tokio::test]
async fn b_an_empty_page_between_the_two_does_not_hide_the_order() {
    assert_out_of_order(&[&["c", "d"], &[], &["a", "b"], &["e"]], 3, "a", "d").await;
}

#[tokio::test]
async fn c_the_order_is_by_utf_8_bytes() {
    assert_whole(&[&["Z"], &["a"]]).await;
    assert_out_of_order(&[&["a"], &["Z"], &["b"]], 2, "Z", "a").await;
    // UTF-16 code units would order these the other way: U+FFFD is `EF BF BD` in UTF-8, and
    // U+10000 is `F0 90 80 80` (in UTF-16, `D800 DC00`, before `FFFD`).
    assert_whole(&[&["\u{fffd}"], &["\u{10000}"]]).await;
}

#[tokio::test]
async fn d_a_listing_in_order_passes_and_a_key_repeated_at_a_boundary_is_no_order_error() {
    assert_whole(&[&["a", "b"], &["c", "d"], &[], &["e"]]).await;
    assert_whole(&[&["a", "b"], &["b", "c"]]).await;
}

#[tokio::test]
async fn e_a_key_listed_again_out_of_order_is_an_order_error() {
    assert_out_of_order(&[&["a", "b"], &["a"], &["c"]], 2, "a", "b").await;
}
