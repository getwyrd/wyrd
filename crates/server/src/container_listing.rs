//! **A container listing** at the composition root (#507, #1328, ADR-0046): one page of the
//! container seam's [`list_container`](wyrd_gateway_core::ContainerGateway::list_container),
//! whose doc says what a page answers and what it may read.
//!
//! The page is one walk of the container's directory entries, from the resume point on, a
//! **window** at a time: a page of entries ([`metadata::checked_page`]), then the records they
//! bind in one multi-key read ([`read::read_inodes`], ADR-0051). The names of a window are taken in
//! key order until the page is settled, and each is one of:
//!
//! * a name of a group already listed, or resumed past: passed over, whatever is under it;
//! * a name with no published record: stepped over, as a GET would not find it;
//! * a name whose entry or record cannot be read: the page fails;
//! * a published object once the page is full: the answer that there is more;
//! * the first published name of a group: the group is the entry;
//! * any other published object: an entry of the page.
//!
//! Only the names up to the one that settles the page decide it. A window may reach past that
//! name, and damage there does not fail the page, so the answer does not depend on how large the
//! windows are.
//!
//! # The size of a window
//!
//! A page wants an entry for each one it has room for and one to look ahead. Its first window is
//! that many names, and each next one as many as the entries still wanted take **at the rate of the
//! last window**: one name each in a container of published objects, which is so read exactly that
//! far, and more over names that cannot be listed and over groups.
//!
//! With a separator, any name may open a group whose other names are read for nothing. So no window
//! is over [`NAMES_PER_ENTRY`] names for each entry the last one found, the first counting as after
//! one, and two for each name it stepped over. That bounds what a page reads of its groups, whatever
//! their sizes, by its entries and by the names it steps over. It still lets the windows grow over
//! groups smaller than that, and over names that cannot be listed, few or many between two entries.
//!
//! A window that finds nothing is followed by one twice its size, so a run of names that cannot be
//! listed takes few round trips. No window is over [`GET_MANY_CAP`] names.
//!
//! # How long a page may take
//!
//! A window is two store calls, and the windows of a page are read one after the other, as each
//! starts where the last one ended. Two kinds of page take many. One steps over very many names
//! that cannot be listed: no number of them bounds it. The other lists groups of
//! [`NAMES_PER_ENTRY`] names or more: each is a window of its own, so 1,000 of them are some 2,000
//! calls.
//!
//! So the whole page, not each read, has [`PAGE_BOUND`] to be settled. One that is not is an error,
//! never a page that guesses what follows it, and a client gets further by asking for fewer keys a
//! page. That does not help within a run of names that cannot be listed: it is crossed in one page
//! or not at all.

use std::time::Duration;

use tokio::time::Instant;
use wyrd_core::metadata::{self, DirentRecord, InodeId, InodeRecord, InodeState};
use wyrd_core::read;
use wyrd_gateway_core::{ListedObject, ListingEntry, ListingPage, ListingRequest, ResumePoint};
use wyrd_traits::{BoxError, MetadataStore, Result, TransientFault, GET_MANY_CAP};

use crate::ROOT;

/// The most names a listing that rolls up groups reads for each entry it finds, beside what the
/// names it steps over cost it. It is what a large group costs a page, and over groups smaller than
/// this the windows grow. A larger number would save calls over larger groups and read more of each
/// for nothing.
const NAMES_PER_ENTRY: usize = 32;

/// The longest one page may take, from its first read to its last. It sits above the longest one
/// store call may take by the store's own deadline (50 s, TiKV's default), so a store that cannot
/// be reached is reported by the store's error.
///
/// Measured on tokio's monotonic clock alone, and nothing stored is stamped with it (ADR-0009).
const PAGE_BOUND: Duration = Duration::from_secs(60);

/// `listing`, all the reads of one page of `container`, if it ends within [`PAGE_BOUND`]. It only
/// reads, so dropping it half way leaves nothing behind.
pub(crate) async fn within_bound<T>(
    container: &str,
    listing: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let deadline = Instant::now() + PAGE_BOUND;
    let late = || -> BoxError {
        Box::new(TransientFault::new(format!(
            "a listing page of {container} was not settled within {PAGE_BOUND:?}"
        )))
    };
    // A listing that failed says why itself, however late.
    let listed = tokio::time::timeout(PAGE_BOUND, listing)
        .await
        .map_err(|_| late())??;
    // The timeout polls the listing before it looks at its timer, and a store in this process
    // answers without suspending. So a page whose last reads ran past the deadline comes back from
    // it like one that was in time.
    if Instant::now() < deadline {
        Ok(listed)
    } else {
        Err(late())
    }
}

/// The page of `container` that `request` asks for. That the container exists is the caller's to
/// have read.
pub(crate) async fn page(
    meta: &impl MetadataStore,
    container: &str,
    request: ListingRequest<'_>,
) -> Result<ListingPage> {
    let mut page = ListingPage::default();
    if request.limit == 0 {
        return Ok(page);
    }
    // The entries of the flat `{container}/{name}` encoding (ADR-0046 decision 3). The `/` fences
    // container `foo` off from `foobar`.
    let names = metadata::dirent_key(ROOT, &format!("{container}/"));
    let under = |name: &[u8]| [names.as_slice(), name].concat();
    let listed = under(request.prefix.as_bytes());

    // How far the walk has come: past every name up to `after`, and past every name of `group`, as
    // a key, wherever it sorts.
    let (mut after, mut group) = match request.after {
        None => (None, None),
        Some(ResumePoint::Name(name)) => match group_of(name.as_bytes(), &request) {
            Some(group) => (None, Some(under(group))),
            None => (Some(under(name.as_bytes())), None),
        },
        // This request may roll the group up into a wider one: its prefix and separator are its own.
        Some(ResumePoint::Group(group)) => {
            let group = group.as_bytes();
            let widest = group_of(group, &request).unwrap_or(group);
            (None, Some(under(widest)))
        }
    };

    let per_entry = match request.separator {
        Some(_) => NAMES_PER_ENTRY,
        None => GET_MANY_CAP,
    };
    // The entries the page has room for, and one to look ahead.
    let wanted = |page: &ListingPage| (request.limit - page.entries.len()).saturating_add(1);
    let mut size = per_entry.min(wanted(&page));
    loop {
        let cursor = after.clone().max(group.as_deref().map(past_text_of));
        let window = window(meta, &listed, cursor.as_deref(), size).await?;
        let (before, read) = (page.entries.len(), window.names.len());
        let mut stepped_over = 0;
        for (key, record) in window.names {
            if group.as_ref().is_some_and(|group| key.starts_with(group)) {
                after = Some(key);
                continue;
            }
            // No record (a torn write) or one still `Pending` (a write not yet committed) is no
            // object: only committed content is readable, as on the GET path.
            let Some(object) = record?.filter(|record| record.state == InodeState::Committed)
            else {
                stepped_over += 1;
                after = Some(key);
                continue;
            };
            if page.entries.len() == request.limit {
                page.more = true;
                return Ok(page);
            }
            let name = &key[names.len()..];
            let entry = match group_of(name, &request) {
                Some(of) => {
                    group = Some(under(of));
                    ListingEntry::Group(text(of, &key)?)
                }
                None => ListingEntry::Object(ListedObject {
                    key: text(name, &key)?,
                    size: object.size,
                    etag: object.etag,
                    modified: object.modified,
                }),
            };
            page.entries.push(entry);
            after = Some(key);
        }
        if window.last {
            return Ok(page);
        }
        size = match page.entries.len() - before {
            0 => size * 2,
            found => wanted(&page)
                .saturating_mul(read)
                .div_ceil(found)
                .min(found * per_entry + stepped_over * 2),
        }
        .min(GET_MANY_CAP);
        // A store in this process may answer every read without suspending. A long walk over one
        // would hold its thread, and nothing would look at the page's time bound.
        tokio::task::yield_now().await;
    }
}

/// The group `name` is rolled up into: the name up to and including the first separator past the
/// request's prefix. `None` for a name that is listed as itself.
///
/// Decided on the bytes, as the store orders them, so a damaged name is in the group its bytes put
/// it in. For names that are text it is the answer a search of the text gives.
fn group_of<'n>(name: &'n [u8], request: &ListingRequest<'_>) -> Option<&'n [u8]> {
    let separator = request.separator?.as_bytes();
    let rest = name.strip_prefix(request.prefix.as_bytes())?;
    let at = rest
        .windows(separator.len())
        .position(|found| found == separator)?;
    Some(&name[..request.prefix.len() + at + separator.len()])
}

/// A cursor past every name of `group` that is text, and before any name that sorts after the
/// group. The store's cursor is exclusive and need not name a key, and no text holds the byte 0xFF.
///
/// No cursor is past every name of a group: a damaged one that goes on after a 0xFF sorts after
/// this, and the walk passes over it by its group. Nor would the group with its last byte raised
/// do. That may be a name (`a0` follows the group `a/`), and the walk would lose it.
fn past_text_of(group: &[u8]) -> Vec<u8> {
    [group, &[0xFF]].concat()
}

/// `shown`, a name or a group of the entry `key`, as the text a page lists it by. An object's key is
/// text, so anything else is damage: under a made-up name no request could read it, and a page that
/// resumed after that name could be sent back over it for ever.
fn text(shown: &[u8], key: &[u8]) -> Result<String> {
    match std::str::from_utf8(shown) {
        Ok(text) => Ok(text.to_owned()),
        Err(why) => Err(unreadable("name", key, &why)),
    }
}

/// Consecutive names of a walk, read together.
struct Window {
    /// Each name's entry key and what is at the id it binds, in key order, or why that cannot be
    /// read.
    names: Vec<(Vec<u8>, Result<Option<InodeRecord>>)>,
    /// Whether the walk has no name after these.
    last: bool,
}

/// The first `size` names under `listed` after `after`, or fewer.
async fn window(
    meta: &impl MetadataStore,
    listed: &[u8],
    after: Option<&[u8]>,
    size: usize,
) -> Result<Window> {
    let (rows, next) =
        metadata::checked_page(meta, listed, "a container listing", after, size).await?;
    let entries: Vec<(Vec<u8>, Result<InodeId>)> = rows
        .into_iter()
        .map(|(key, entry)| {
            let id = match entry.decoded(metadata::decode::<DirentRecord>) {
                Ok(entry) => Ok(entry.inode),
                Err(why) => Err(unreadable("directory entry", &key, &why)),
            };
            (key, id)
        })
        .collect();
    let ids: Vec<InodeId> = entries
        .iter()
        .filter_map(|(_, id)| id.as_ref().ok().copied())
        .collect();
    // These reads are by id with the name not held over them, unlike the GET path's (#1246) —
    // deferred: #1244.
    let mut records = read::read_inodes(meta, &ids).await?.into_iter();
    let names = entries
        .into_iter()
        .map(|(key, id)| {
            let record = id.and_then(|_| {
                let record = records.next().expect("one answer for each id asked");
                record.map_err(|why| unreadable("object record", &key, &why))
            });
            (key, record)
        })
        .collect();
    Ok(Window {
        names,
        last: next.is_none(),
    })
}

/// Why a page fails at the entry `key`: its `what` cannot be read. The wire answers it as an
/// internal error, and the operator's log names the entry.
fn unreadable(what: &str, key: &[u8], why: &dyn std::fmt::Display) -> BoxError {
    format!(
        "a container listing cannot read the {what} of {}: {why}",
        key.escape_ascii()
    )
    .into()
}
