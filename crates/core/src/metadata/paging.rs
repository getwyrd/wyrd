//! The check a paged walk of the metadata store makes of each page before it reads a row.

use super::stored_value::StoredRows;
use super::*;
use wyrd_traits::BoxError;

/// One page of `prefix` after `after` from [`MetadataStore::scan_page`], refused unless it keeps
/// that method's contract (the page bound and clauses 1 to 3, `crates/traits/src/lib.rs`). A
/// walk that trusted a broken page could read past its budget, read a row twice, or loop
/// forever, so before any row is read:
///
/// * the page holds at most `limit` rows;
/// * every key is under `prefix` and strictly past the one before it, the first strictly past
///   `after`: none is behind the cursor, out of order, or repeated;
/// * `next` is `None` or exactly `Some(last key)`, and so always `None` on an empty page.
///   Rows that move forward are not enough: a `next` behind the last row sends the walk back
///   over it forever, and one past it skips the keys between.
///
/// A row whose value the store refused as too large is a row of the page like any other: it comes
/// back in its place in key order, as [`StoredValue::Refused`], and the clauses hold over all the
/// page's keys together.
///
/// A walk that resumes only from a `next` this returned moves strictly forward, so it ends on
/// a finite store. The shape follows the custodian's `checked_page`
/// (`crates/custodian/src/gc.rs`), which checks only the bound and the last row.
///
/// # Errors
///
/// The store's own error, unchanged, unless it is the refusal above; or an error naming the
/// walk (`walk`), the page (`prefix` and `after`, rendered with the injective
/// [`slice::escape_ascii`]) and the clause it breaks.
pub(crate) async fn checked_page(
    store: &(impl MetadataStore + ?Sized),
    prefix: &[u8],
    walk: &str,
    after: Option<&[u8]>,
    limit: usize,
) -> Result<(StoredRows, Option<Vec<u8>>)> {
    let (page, next) = page_under(store, prefix, after, limit).await?;
    match contract_breach(&page, next.as_deref(), prefix, after, limit) {
        None => Ok((page, next)),
        Some(breach) => Err(BoxError::from(format!(
            "{walk}: scan_page under {} after {} {breach} — refused rather than walked",
            prefix.escape_ascii(),
            after.map_or_else(
                || "the start of the prefix".to_owned(),
                |after| after.escape_ascii().to_string(),
            ),
        ))),
    }
}

/// How one page breaks the contract [`checked_page`] holds it to, or `None` if it does not.
fn contract_breach<V>(
    page: &[(Vec<u8>, V)],
    next: Option<&[u8]>,
    prefix: &[u8],
    after: Option<&[u8]>,
    limit: usize,
) -> Option<String> {
    if page.len() > limit {
        return Some(format!(
            "returned {} rows for a limit of {limit}",
            page.len()
        ));
    }
    let mut floor = after;
    for (key, _) in page {
        if !key.starts_with(prefix) {
            return Some(format!(
                "returned {}, outside the prefix",
                key.escape_ascii()
            ));
        }
        if let Some(floor) = floor.filter(|floor| key.as_slice() <= *floor) {
            return Some(format!(
                "returned {} at or behind {}, so its rows are not in order past the cursor",
                key.escape_ascii(),
                floor.escape_ascii(),
            ));
        }
        floor = Some(key.as_slice());
    }
    match (page.last(), next) {
        (_, None) => None,
        (Some((last, _)), Some(next)) if next == last.as_slice() => None,
        (Some((last, _)), Some(next)) => Some(format!(
            "returned rows ending at {} with the cursor {}: the cursor must be none or the last \
             key returned",
            last.escape_ascii(),
            next.escape_ascii(),
        )),
        (None, Some(next)) => Some(format!(
            "returned an empty page with the cursor {}: an empty page is always terminal",
            next.escape_ascii(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each clause refuses the page that breaks it (`after = p:2`, limit 2), and every page
    /// the contract allows passes. Only here are the row-order clauses reached.
    #[test]
    fn each_clause_refuses_the_page_that_breaks_it() {
        let check = |keys: &[&str], next: Option<&str>| {
            let page: Vec<_> = keys
                .iter()
                .map(|key| (key.as_bytes().to_vec(), Bytes::new()))
                .collect();
            contract_breach(&page, next.map(str::as_bytes), b"p:", Some(b"p:2"), 2)
        };
        for (keys, next) in [
            (&["p:3", "p:4"][..], Some("p:4")),
            (&["p:3"], None),
            (&["p:3"], Some("p:3")),
            (&[], None),
        ] {
            assert_eq!(check(keys, next), None, "{keys:?} / {next:?}");
        }
        for (keys, next, refusal) in [
            (
                &["p:3", "p:4", "p:5"][..],
                Some("p:5"),
                "3 rows for a limit of 2",
            ),
            (&["p:1", "p:3"], Some("p:3"), "p:1 at or behind p:2"),
            (&["p:2"], None, "p:2 at or behind p:2"),
            (&["p:5", "p:3"], Some("p:3"), "p:3 at or behind p:5"),
            (&["p:3", "p:3"], Some("p:3"), "p:3 at or behind p:3"),
            (&["p:3", "zz"], Some("zz"), "zz, outside the prefix"),
            (&["p:3"], Some("p:2"), "ending at p:3 with the cursor p:2"),
            (&["p:3"], Some("p:9"), "ending at p:3 with the cursor p:9"),
            (&[], Some("p:2"), "an empty page with the cursor p:2"),
        ] {
            let breach = check(keys, next).expect("the page breaks the contract");
            assert!(breach.contains(refusal), "{keys:?} / {next:?}: {breach}");
        }
        // The first page has no cursor to be past.
        assert_eq!(
            contract_breach(&[(b"p:1".to_vec(), Bytes::new())], None, b"p:", None, 1),
            None
        );
    }
}
