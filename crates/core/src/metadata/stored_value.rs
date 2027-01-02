//! A stored value as a read met it: its bytes, or the length of one the store refused to return.
//!
//! A store may refuse a value past [`MAX_VALUE_BYTES`] with [`ValueCeilingExceeded`]. That is a
//! fault of the row, not of the store, so a reader gives it the branch an undecodable value under
//! the same key takes and handles the other rows of the read as before. The reads here put each
//! refused key back in its place among the rows, so a reader decides that once per row and never
//! handles the error itself. Any other error, and a refusal that does not name what was read, is
//! the store's own and passes through unchanged.
//!
//! Public because the custodian's readers follow the same rule over the same namespaces
//! (`wyrd-custodian`): one merge of a refused page and one wording of a refusal, not two.

use std::collections::BTreeSet;

use wyrd_traits::{BoxError, OversizedValue, ValueCeilingExceeded, GET_MANY_CAP};

use super::*;
use crate::multipart::RecordError;

/// One stored value, as a read of its key answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredValue {
    /// The store returned its bytes.
    Read(Bytes),
    /// The store refused it as past its ceiling.
    Refused(RefusedValue),
}

/// What is known of a value the store refused: how long it is, and the ceiling it passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedValue {
    /// The value's length.
    pub bytes: usize,
    /// The ceiling it passed.
    pub ceiling: usize,
}

impl fmt::Display for RefusedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { bytes, ceiling } = self;
        write!(
            f,
            "the store refused the value: {bytes} bytes, over the {ceiling}-byte value ceiling"
        )
    }
}

impl RefusedValue {
    /// The value as a record of `namespace`: a malformed one, as bytes that do not decode are.
    fn malformed(&self, namespace: &'static str) -> RecordError {
        RecordError::MalformedRecordValue {
            namespace,
            detail: self.to_string(),
        }
    }
}

impl StoredValue {
    /// Whether the value is exactly `bytes`. A refused value never is: `bytes` came from a read
    /// or an encoder, and this value is one no read returns.
    pub fn is(&self, bytes: &[u8]) -> bool {
        matches!(self, Self::Read(found) if found == bytes)
    }

    /// The value as `decoder` reads it, or why it has none: the decoder's own fault, or the store's
    /// refusal, as a reader that contains either reports it.
    pub fn decoded<'v, T, E: fmt::Display>(
        &'v self,
        decoder: impl FnOnce(&'v [u8]) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, String> {
        self.decoded_with_bytes(decoder).map(|(_, decoded)| decoded)
    }

    /// [`Self::decoded`], with the bytes it was decoded from, for a reader that also requires them
    /// in a commit.
    pub fn decoded_with_bytes<'v, T, E: fmt::Display>(
        &'v self,
        decoder: impl FnOnce(&'v [u8]) -> std::result::Result<T, E>,
    ) -> std::result::Result<(&'v Bytes, T), String> {
        match self {
            Self::Read(value) => match decoder(value) {
                Ok(decoded) => Ok((value, decoded)),
                Err(fault) => Err(fault.to_string()),
            },
            Self::Refused(refused) => Err(refused.to_string()),
        }
    }

    /// The value's bytes, if the store returned them.
    pub fn read(&self) -> Option<&Bytes> {
        match self {
            Self::Read(value) => Some(value),
            Self::Refused(_) => None,
        }
    }

    /// The value as `decoder` reads a record of `namespace`. A refused value is a malformed
    /// record of that namespace, as bytes that do not decode are.
    pub(crate) fn record<T>(
        &self,
        namespace: &'static str,
        decoder: impl FnOnce(&[u8]) -> std::result::Result<T, RecordError>,
    ) -> std::result::Result<T, RecordError> {
        match self {
            Self::Read(value) => decoder(value),
            Self::Refused(refused) => Err(refused.malformed(namespace)),
        }
    }

    /// The value's bytes, for a reader that also requires them in a commit. A refused value has
    /// none to give, and is a malformed record of `namespace`.
    pub(crate) fn into_bytes(
        self,
        namespace: &'static str,
    ) -> std::result::Result<Bytes, RecordError> {
        match self {
            Self::Read(value) => Ok(value),
            Self::Refused(refused) => Err(refused.malformed(namespace)),
        }
    }
}

/// Rows of one read, each key with its value or its refusal.
pub type StoredRows = Vec<(Vec<u8>, StoredValue)>;

/// The value under `key` ([`MetadataStore::get`]).
pub async fn value_at(
    store: &(impl MetadataStore + ?Sized),
    key: &[u8],
) -> Result<Option<StoredValue>> {
    match store.get(key).await {
        Ok(found) => Ok(found.map(StoredValue::Read)),
        Err(fault) => match refusal_of(&fault, key) {
            Some(refused) => Ok(Some(StoredValue::Refused(refused))),
            None => Err(fault),
        },
    }
}

/// The value under each of `keys` (`None` for an absent key), in the order of `keys`: one
/// [`MetadataStore::get_many`] for each [`GET_MANY_CAP`] keys (ADR-0051), so a caller may ask for
/// any number.
///
/// Each call reads its own keys at one read version; two calls read at two. A caller that needs
/// every key at one instant asks for at most the cap. A caller that only needs each value as some
/// read found it, and pins what it acts on in its own commit, may ask for more.
///
/// # Errors
///
/// The store's own error, unchanged: a value the store refuses as too large fails the read it is
/// in ([`refusal_of`] tells which key). Also an error, naming `what` was being read, if the store
/// answers a different number of entries than it was asked for. `get_many` is positional (one
/// entry per key, in the order asked), and an answer of another length cannot be paired with its
/// keys: pairing what did come back would hand some key another key's value, or none, without a
/// word, so the read is refused.
pub async fn values_at(
    store: &(impl MetadataStore + ?Sized),
    keys: &[Vec<u8>],
    what: &str,
) -> Result<Vec<Option<Bytes>>> {
    let mut values = Vec::with_capacity(keys.len());
    for window in keys.chunks(GET_MANY_CAP) {
        let asked: Vec<&[u8]> = window.iter().map(Vec::as_slice).collect();
        let answered = store.get_many(&asked).await?;
        if answered.len() != asked.len() {
            return Err(BoxError::from(format!(
                "get_many answered {} entries for {} {what} — refused rather than paired with \
                 the wrong keys",
                answered.len(),
                asked.len(),
            )));
        }
        values.extend(answered);
    }
    Ok(values)
}

/// [`values_at`], with a value the store refused in its key's place, as [`value_at`] answers one.
///
/// A refused read carries the other rows it found, so nothing is read twice, and a key it names in
/// neither list holds nothing: the clause of [`MetadataStore::get_many`] on a refusal, which the
/// conformance suite holds every store to.
///
/// # Errors
///
/// As [`values_at`], except for a refusal of the keys asked. One that no `get_many` of them raises
/// is the store's own error: it names another key, or one key twice, or carries a cursor. What it
/// leaves out is then not known to be absent, and to answer it as absent would lose a row without
/// a word.
pub async fn stored_values_at(
    store: &(impl MetadataStore + ?Sized),
    keys: &[Vec<u8>],
    what: &str,
) -> Result<Vec<Option<StoredValue>>> {
    let mut values = Vec::with_capacity(keys.len());
    for window in keys.chunks(GET_MANY_CAP) {
        match values_at(store, window, what).await {
            Ok(found) => values.extend(found.into_iter().map(|value| value.map(StoredValue::Read))),
            Err(fault) if !refuses_only(&fault, window) => return Err(fault),
            Err(fault) => {
                let (rows, _) = with_refused(fault)?;
                let found: BTreeMap<Vec<u8>, StoredValue> = rows.into_iter().collect();
                // A key asked twice is answered twice.
                values.extend(window.iter().map(|key| found.get(key).cloned()));
            }
        }
    }
    Ok(values)
}

/// Whether `fault` is a refusal that a `get_many` of `keys` may raise: every key it names, refused
/// or read, is one of them and is named once, and it has no cursor.
fn refuses_only(fault: &BoxError, keys: &[Vec<u8>]) -> bool {
    let Some(refusal) = fault.downcast_ref::<ValueCeilingExceeded>() else {
        return false;
    };
    let mut asked: BTreeSet<&Vec<u8>> = keys.iter().collect();
    let refused = refusal.oversized.iter().map(|row| &row.key);
    let read = refusal.admissible.iter().map(|(key, _)| key);
    refusal.next.is_none() && refused.chain(read).all(|key| asked.remove(key))
}

/// Whether `fault` is a refusal of a `get_many` of `keys` that shows `key`, one of them, to hold
/// nothing: the refusal names every key that holds a value, so one it leaves out is absent, as
/// [`stored_values_at`] reads it. For a caller that needs the store's own error wherever `key`
/// holds a value.
pub(crate) fn refused_without(fault: &BoxError, keys: &[Vec<u8>], key: &[u8]) -> bool {
    refuses_only(fault, keys)
        && fault
            .downcast_ref::<ValueCeilingExceeded>()
            .is_some_and(|refusal| {
                let mut refused = refusal.oversized.iter().map(|row| &row.key).peekable();
                let read = refusal.admissible.iter().map(|(key, _)| key);
                // One that refuses nothing is no answer, as for `with_refused`.
                refused.peek().is_some() && refused.chain(read).all(|named| named != key)
            })
}

/// What `fault`, raised by a `get` of `key`, says of the value there, if it is that value's
/// refusal.
pub(crate) fn refusal_of(fault: &BoxError, key: &[u8]) -> Option<RefusedValue> {
    let refusal = fault.downcast_ref::<ValueCeilingExceeded>()?;
    let oversized = refusal.oversized.iter().find(|value| value.key == key)?;
    Some(RefusedValue {
        bytes: oversized.bytes,
        ceiling: refusal.ceiling,
    })
}

/// The rows whose values a store refused to return, in key order, when that is why a read failed
/// with `fault`; none for any other error.
///
/// Each of them **exists**. So a caller outside this crate that asks only whether a row is there,
/// or whether it still holds bytes the caller knows, has its answer in a failed read too, once it
/// finds the key it asked for among them.
pub fn refused_rows(fault: &BoxError) -> &[OversizedValue] {
    fault
        .downcast_ref::<ValueCeilingExceeded>()
        .map_or(&[], |refusal| &refusal.oversized)
}

/// Every row under `prefix` ([`MetadataStore::scan`]). A refusal that names any key outside
/// `prefix` is not this scan's, whatever else it names, and is the store's own error.
///
/// The order is the scan's, which the seam leaves unspecified; the rows of a refused scan come in
/// key order. A reader whose outcome depends on which row it meets first has to sort them.
pub async fn rows_under(
    store: &(impl MetadataStore + ?Sized),
    prefix: &[u8],
) -> Result<StoredRows> {
    match store.scan(prefix).await {
        Ok(rows) => Ok(all_read(rows)),
        Err(fault)
            if refused_rows(&fault)
                .iter()
                .any(|row| !row.key.starts_with(prefix)) =>
        {
            Err(fault)
        }
        Err(fault) => with_refused(fault).map(|(rows, _)| rows),
    }
}

/// One page of `prefix` after `after` ([`MetadataStore::scan_page`]), with its cursor. A refused
/// row is a row of the page.
pub async fn page_under(
    store: &(impl MetadataStore + ?Sized),
    prefix: &[u8],
    after: Option<&[u8]>,
    limit: usize,
) -> Result<(StoredRows, Option<Vec<u8>>)> {
    match store.scan_page(prefix, after, limit).await {
        Ok((rows, next)) => Ok((all_read(rows), next)),
        Err(fault) => with_refused(fault),
    }
}

fn all_read(rows: Vec<(Vec<u8>, Bytes)>) -> StoredRows {
    rows.into_iter()
        .map(|(key, value)| (key, StoredValue::Read(value)))
        .collect()
}

/// The rows a refused `scan`, `scan_page` or `get_many` met, admissible and oversized merged by
/// key, and its cursor. The merge keeps each list's own order, so a list that is out of order or
/// repeats a key still is after it, where [`super::paging::checked_page`] refuses it.
fn with_refused(fault: BoxError) -> Result<(StoredRows, Option<Vec<u8>>)> {
    let refusal = fault.downcast::<ValueCeilingExceeded>()?;
    if refusal.oversized.is_empty() {
        return Err(refusal);
    }
    let ValueCeilingExceeded {
        ceiling,
        oversized,
        admissible,
        next,
    } = *refusal;
    let mut rows = Vec::with_capacity(admissible.len() + oversized.len());
    let mut refused = oversized
        .into_iter()
        .map(|OversizedValue { key, bytes }| {
            let refused = RefusedValue { bytes, ceiling };
            (key, StoredValue::Refused(refused))
        })
        .peekable();
    for (key, value) in admissible {
        while let Some(row) = refused.next_if(|(oversized, _)| *oversized <= key) {
            rows.push(row);
        }
        rows.push((key, StoredValue::Read(value)));
    }
    rows.extend(refused);
    Ok((rows, next))
}

#[cfg(test)]
mod tests {
    use super::super::paging::checked_page;
    use super::*;

    /// A store every read of which fails with the refusal it holds.
    struct Raising(ValueCeilingExceeded);

    #[async_trait::async_trait]
    impl MetadataStore for Raising {
        async fn get(&self, _: &[u8]) -> Result<Option<Bytes>> {
            Err(Box::new(self.0.clone()))
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, _: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
            Err(Box::new(self.0.clone()))
        }

        async fn scan_page(
            &self,
            _: &[u8],
            _: Option<&[u8]>,
            _: usize,
        ) -> Result<wyrd_traits::ScanPage> {
            Err(Box::new(self.0.clone()))
        }

        async fn commit(&self, _: WriteBatch) -> Result<CommitOutcome> {
            unreachable!("a read commits nothing")
        }
    }

    fn raising(oversized: &[&str], admissible: &[&str], next: Option<&str>) -> Raising {
        let key = |key: &&str| key.as_bytes().to_vec();
        Raising(ValueCeilingExceeded {
            ceiling: 10,
            oversized: oversized
                .iter()
                .map(|name| OversizedValue {
                    key: key(name),
                    bytes: 11,
                })
                .collect(),
            admissible: admissible
                .iter()
                .map(|name| (key(name), Bytes::from_static(b"small")))
                .collect(),
            next: next.as_ref().map(key),
        })
    }

    /// The keys of `rows` in order, a refused one marked.
    fn names(rows: &StoredRows) -> Vec<String> {
        rows.iter()
            .map(|(key, value)| {
                let mark = match value {
                    StoredValue::Read(_) => "",
                    StoredValue::Refused(refused) => {
                        assert_eq!((refused.bytes, refused.ceiling), (11, 10));
                        "!"
                    }
                };
                format!("{}{mark}", key.escape_ascii())
            })
            .collect()
    }

    /// A key is shown absent only by a refusal of the keys asked that leaves it out.
    #[test]
    fn only_a_refusal_of_the_keys_asked_shows_one_absent() {
        let keys = [b"p:1".to_vec(), b"p:2".to_vec()];
        let absent = |fault: &BoxError| refused_without(fault, &keys, b"p:1");
        for (store, expected) in [
            (raising(&["p:2"], &[], None), true),
            (raising(&["p:2"], &["p:1"], None), false),
            (raising(&["p:1", "p:2"], &[], None), false),
            (raising(&["p:1"], &["p:2"], None), false),
            (raising(&["q:1"], &[], None), false),
            (raising(&["p:2"], &[], Some("p:2")), false),
            (raising(&[], &["p:2"], None), false),
            (raising(&[], &[], None), false),
        ] {
            let fault: BoxError = Box::new(store.0);
            assert_eq!(absent(&fault), expected, "{fault:?}");
        }
        assert!(!absent(&"the store is down".into()));
    }

    /// A refusal of `asked` says so and nothing else; one that names no such value is the store's
    /// own error, whatever its type.
    #[test]
    fn only_a_refusal_that_names_what_was_read_is_a_value() {
        let refused = pollster::block_on(value_at(&raising(&["p:1"], &[], None), b"p:1"));
        assert_eq!(
            refused.unwrap(),
            Some(StoredValue::Refused(RefusedValue {
                bytes: 11,
                ceiling: 10
            }))
        );
        for store in [raising(&["p:2"], &[], None), raising(&[], &[], None)] {
            let fault = pollster::block_on(value_at(&store, b"p:1")).unwrap_err();
            assert_eq!(
                fault.downcast_ref::<ValueCeilingExceeded>(),
                Some(&store.0),
                "unchanged"
            );
        }
        for store in [
            raising(&[], &["p:1"], None),
            raising(&["q:1"], &["p:1"], None),
            raising(&["p:1", "q:1"], &["p:2"], None),
        ] {
            let fault = pollster::block_on(rows_under(&store, b"p:")).unwrap_err();
            assert_eq!(
                fault.downcast_ref::<ValueCeilingExceeded>(),
                Some(&store.0),
                "unchanged"
            );
        }
    }

    /// A refused read of several keys answers each of them: the rows it carries, the refused ones in
    /// their keys' places, and nothing under a key it names in neither list. One that no read of
    /// those keys raises is the store's own error: it names another key in either list, one key
    /// twice, no refused key, or a cursor.
    #[test]
    fn a_refused_read_of_several_keys_answers_each_of_them() {
        let read = |store: &Raising, keys: &[&str]| {
            let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
            pollster::block_on(stored_values_at(store, &keys, "test keys"))
        };
        let small = Some(StoredValue::Read(Bytes::from_static(b"small")));
        let refused = Some(StoredValue::Refused(RefusedValue {
            bytes: 11,
            ceiling: 10,
        }));

        let store = raising(&["p:1", "p:4"], &["p:2"], None);
        let found = read(&store, &["p:4", "p:2", "p:3", "p:1", "p:2"]).unwrap();
        assert_eq!(
            found,
            [refused.clone(), small.clone(), None, refused, small]
        );

        for store in [
            raising(&["q:1"], &["p:1"], None),
            raising(&["p:1", "q:1"], &["p:2"], None),
            raising(&["p:1"], &["q:1"], None),
            raising(&["p:1"], &["p:2", "q:1"], None),
            raising(&["p:1"], &["p:1"], None),
            raising(&["p:1", "p:1"], &["p:2"], None),
            raising(&["p:1"], &["p:2", "p:2"], None),
            raising(&["p:1"], &[], Some("p:1")),
            raising(&[], &["p:1"], None),
        ] {
            let fault = read(&store, &["p:1", "p:2"]).unwrap_err();
            assert_eq!(
                fault.downcast_ref::<ValueCeilingExceeded>(),
                Some(&store.0),
                "unchanged"
            );
        }
    }

    /// A value decodes to what its decoder makes of it, with the bytes it came from; one that does
    /// not, and one the store refused, each say why, and neither is bytes a commit could require.
    #[test]
    fn a_value_is_decoded_or_says_why_not() {
        let decoder = |value: &[u8]| match value {
            b"good" => Ok(4),
            _ => Err("not good"),
        };
        let good = StoredValue::Read(Bytes::from_static(b"good"));
        let bad = StoredValue::Read(Bytes::from_static(b"bad"));
        let refused = RefusedValue {
            bytes: 11,
            ceiling: 10,
        };
        let refusal = refused.to_string();
        let refused = StoredValue::Refused(refused);

        assert_eq!(good.decoded(decoder), Ok(4));
        let bytes = Bytes::from_static(b"good");
        assert_eq!(good.decoded_with_bytes(decoder), Ok((&bytes, 4)));
        assert_eq!(good.read(), Some(&bytes));
        assert!(good.is(b"good") && !good.is(b"bad"));

        assert_eq!(bad.decoded(decoder), Err("not good".to_owned()));
        assert_eq!(refused.decoded(decoder), Err(refusal));
        assert_eq!(refused.read(), None);
        assert!(!refused.is(b"") && !refused.is(b"good"));
    }

    /// The oversized rows go back among the admissible ones where their keys put them: first,
    /// between, last, and alone.
    #[test]
    fn refused_rows_come_back_in_key_order() {
        for (oversized, admissible, rows) in [
            (
                &["p:1", "p:3", "p:4", "p:6"][..],
                &["p:2", "p:5"][..],
                &["p:1!", "p:2", "p:3!", "p:4!", "p:5", "p:6!"][..],
            ),
            (&["p:1", "p:2"], &[], &["p:1!", "p:2!"]),
        ] {
            let found =
                pollster::block_on(rows_under(&raising(oversized, admissible, None), b"p:"));
            assert_eq!(names(&found.unwrap()), rows);
        }
    }

    /// The page contract holds over the two lists as one page: a refused row may be the cursor,
    /// uses a slot of the limit, and breaks a clause as any row does.
    #[test]
    fn a_page_is_held_to_its_contract_over_refused_rows_too() {
        let page = |oversized: &[&str], admissible: &[&str], next: Option<&str>| {
            let store = raising(oversized, admissible, next);
            pollster::block_on(checked_page(&store, b"p:", "a walk", Some(b"p:2"), 3))
        };
        let (rows, next) = page(&["p:4", "p:5"], &["p:3"], Some("p:5")).unwrap();
        assert_eq!(names(&rows), ["p:3", "p:4!", "p:5!"]);
        assert_eq!(next.as_deref(), Some(&b"p:5"[..]));

        for (oversized, admissible, next, refusal) in [
            (
                &["p:4", "p:6"][..],
                &["p:3", "p:5"][..],
                Some("p:6"),
                "4 rows for a limit of 3",
            ),
            (&["p:2"], &["p:3"], Some("p:3"), "p:2 at or behind p:2"),
            (&["p:3"], &["p:3"], Some("p:3"), "p:3 at or behind p:3"),
            (
                &["p:5", "p:4"],
                &["p:3"],
                Some("p:4"),
                "p:4 at or behind p:5",
            ),
            (&["zz"], &["p:3"], Some("zz"), "zz, outside the prefix"),
            (
                &["p:4"],
                &["p:3"],
                Some("p:3"),
                "ending at p:4 with the cursor p:3",
            ),
        ] {
            let breach = page(oversized, admissible, next).unwrap_err().to_string();
            assert!(breach.contains(refusal), "{oversized:?}: {breach}");
        }
    }
}
