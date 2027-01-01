//! redb-backed [`MetadataStore`]: the embedded, single-process metadata backend
//! for dev and the NAS profile (ADR-0008). TiKV is the production backend behind
//! the same trait; choosing between them is composition in `server` (ADR-0010),
//! not a refactor here.
//!
//! redb gives multi-key atomicity directly: a [`commit`](MetadataStore::commit)
//! is one redb write transaction, and because redb serializes write
//! transactions, checking preconditions *inside* that transaction is what makes
//! version compare-and-set correct — a second writer sees the first's committed
//! state and its precondition fails.
//!
//! **Completeness-or-fail-loud (#262, ADR-0011; #516).** A `scan` returns the
//! complete matching set or `Err` — never a silently truncated `Vec`, because a
//! short `inode:` listing shrinks GC's never-reclaim safety set (data loss). The
//! two distributed backends enforce that with a shared [`SCAN_CAP`] above which
//! they fail loud; this backend had *neither* a cap nor a truncation — it could
//! not silently truncate (so it never violated the clause), but it did not
//! enforce it either, and would happily materialize an unbounded `Vec` where FDB
//! or TiKV had returned a loud [`ScanCapExceeded`]. It now raises the **same**
//! seam-crate error at the **same** cap, so the local/dev backend behaves like
//! production at the boundary.
//!
//! **No read returns an oversized value (#674).** redb stores a value of any size, so
//! this backend holds the contract's value ceiling on **read**: the length is checked
//! on the bytes redb lends out, before anything is copied. What that cannot save is
//! redb's own transient read of the row's pages, which happens before the length is
//! visible.
//!
//! **Every operation terminates (#517)** — the contract's liveness clause — is
//! satisfied here *vacuously*, and that is a finding, not an omission. The other
//! two backends need an explicit deadline because they can wait on a network that
//! never answers: FoundationDB's client retries an unreachable cluster forever, and
//! tikv-client leaves both connection establishment and the TSO stream unbounded.
//! redb is an **embedded, single-process** store — every operation is a local
//! memory or file read under a redb transaction, with no network, no retry loop and
//! nothing to wait on that is not the OS's own I/O. There is no unbounded wait to
//! bound, so this backend adds no timeout: one would be a knob with nothing behind
//! it. (Contention is not a hazard either: redb serializes write transactions
//! internally, so a `commit` waits on a lock held by an in-process writer that is
//! itself bounded.)

#![forbid(unsafe_code)]

use std::ops::Bound;

use async_trait::async_trait;
use bytes::Bytes;
use redb::{
    backends::InMemoryBackend, Database, DatabaseError, ReadableDatabase, ReadableTable,
    StorageError, TableDefinition, TableError,
};
use wyrd_traits::{
    admit_value, get_many_admits, page_limit, page_start, BoxError, CommitOutcome, ManyRows,
    ManyValues, MetadataStore, PageStart, ReadRows, Result, ScanPage, WriteBatch,
};

/// The shared per-`scan` ceiling and its fail-loud error, re-exported from the
/// seam crate so a caller can name them without depending on `wyrd-traits`
/// directly — the same courtesy `metadata-fdb` and `metadata-tikv` extend.
/// [`ZeroPageLimit`] joins them for the paginated read (#634).
pub use wyrd_traits::{ScanCapExceeded, ZeroPageLimit, SCAN_CAP};

/// All metadata lives in one keyspace; the model namespaces keys by prefix
/// (`inode:`, `dirent:`, `pending:`, `meta:`).
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("wyrd.metadata.v0");

/// A [`MetadataStore`] backed by an embedded redb database.
pub struct RedbMetadataStore {
    db: Database,
    scan_cap: usize,
}

/// Why [`RedbMetadataStore::open_existing`] opened nothing: no metadata store is at the path.
///
/// Every other failure of that open is redb's own error, unchanged — a lock another process
/// holds, an I/O fault, a file that is not a redb database. Something is there in those cases,
/// and it could not be opened; here nothing is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoExistingStore {
    /// No file is at the path.
    Missing,
    /// The file is there and holds no byte: what [`RedbMetadataStore::open`] would initialize a
    /// new store in.
    Empty,
    /// A redb database without the metadata table: [`RedbMetadataStore::open`] writes that table
    /// before it returns, so no store was ever opened here.
    Uninitialized,
}

impl NoExistingStore {
    /// Which absence, if any, redb's refusal to open `path` reports.
    fn behind(refusal: &DatabaseError, path: &std::path::Path) -> Option<Self> {
        let DatabaseError::Storage(StorageError::Io(fault)) = refusal else {
            return None;
        };
        match fault.kind() {
            std::io::ErrorKind::NotFound => Some(Self::Missing),
            // redb refuses an empty file as invalid data, the kind it also gives a file that is
            // not a redb database. The refusal is redb's, made on the handle it opened; this
            // length only chooses which of the two the caller is told.
            std::io::ErrorKind::InvalidData
                if std::fs::metadata(path).is_ok_and(|file| file.len() == 0) =>
            {
                Some(Self::Empty)
            }
            _ => None,
        }
    }
}

impl std::fmt::Display for NoExistingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Missing => "no file is there",
            Self::Empty => "the file is empty",
            Self::Uninitialized => "the file is a redb database with no metadata table",
        })
    }
}

impl std::error::Error for NoExistingStore {}

impl RedbMetadataStore {
    /// Open (creating if needed) a redb database at `path`.
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::from_db(Database::create(path)?)
    }

    /// Open the store at `path` **only if one is already there** — for a caller whose answer is
    /// a statement about an existing store, and for whom an empty store made on the spot would
    /// be a false one.
    ///
    /// Nothing is created: not the file, not a database in an empty file, not the metadata table
    /// in a database that lacks it. The decision is redb's own non-creating open, taken on the
    /// one handle it opens, so there is no check before the open for another process to get
    /// between.
    ///
    /// # Errors
    ///
    /// [`NoExistingStore`] when no store is at `path`; otherwise redb's own error.
    pub fn open_existing(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = path.as_ref();
        let db = Database::open(path).map_err(|refusal| {
            match NoExistingStore::behind(&refusal, path) {
                Some(absent) => BoxError::from(absent),
                None => BoxError::from(refusal),
            }
        })?;
        // Read, never written: `from_db` would create the table this checks for.
        match db.begin_read()?.open_table(TABLE) {
            Ok(_) => {}
            Err(TableError::TableDoesNotExist(_)) => {
                return Err(NoExistingStore::Uninitialized.into())
            }
            Err(other) => return Err(other.into()),
        }
        Ok(Self {
            db,
            scan_cap: SCAN_CAP,
        })
    }

    /// Create a store backed by an in-memory redb database — for tests and
    /// ephemeral dev use. Deterministic and disk-free.
    pub fn in_memory() -> Result<Self> {
        Self::from_db(Database::builder().create_with_backend(InMemoryBackend::new())?)
    }

    /// Lower this store's per-`scan` cap, so the fail-loud arm is reachable in a
    /// test without materializing 2^20 keys. It bounds a
    /// [`scan_page`](MetadataStore::scan_page) page too — no page may exceed the
    /// cap (#634) — which is what makes the cap-escape clause reachable: a
    /// population this `scan` refuses whole is still walkable page by page.
    ///
    /// It **refuses to raise** the cap — `min` with [`SCAN_CAP`], exactly as
    /// `FdbMetadataStore::with_scan_cap` does: the cap is a correctness constraint
    /// (#262), not a knob a caller may loosen.
    #[must_use]
    pub fn with_scan_cap(mut self, cap: usize) -> Self {
        self.scan_cap = cap.min(SCAN_CAP);
        self
    }

    /// This store's effective per-`scan` cap — so the clamp above is observable, and
    /// therefore testable, rather than merely asserted around.
    #[must_use]
    pub fn scan_cap(&self) -> usize {
        self.scan_cap
    }

    fn from_db(db: Database) -> Result<Self> {
        // Materialize the table up front so the read paths never race a
        // not-yet-created table.
        let txn = db.begin_write()?;
        txn.open_table(TABLE)?;
        txn.commit()?;
        Ok(Self {
            db,
            scan_cap: SCAN_CAP,
        })
    }
}

#[async_trait]
impl MetadataStore for RedbMetadataStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        // Bound to a local so the guard redb 5 returns, which borrows `table`, is
        // dropped before `table` is (redb 5 ties `AccessGuard` to its table).
        let value = table
            .get(key)?
            .map(|v| admit_value(key, v.value(), Bytes::copy_from_slice))
            .transpose()?;
        Ok(value)
    }

    /// Every key read inside **one** read transaction. A redb read transaction is a snapshot
    /// of the database as of the instant it began, so the answer is one cut however many
    /// write transactions commit while it is read (ADR-0051).
    async fn get_many(&self, keys: &[&[u8]]) -> Result<ManyValues> {
        get_many_admits(keys.len())?;
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        let mut rows = ManyRows::default();
        for key in keys {
            // One guard at a time: redb's page is released before the next key is read, and an
            // oversized value is never copied.
            let found = table.get(*key)?;
            rows.push(
                key,
                found.as_ref().map(|v| v.value()),
                Bytes::copy_from_slice,
            );
        }
        rows.finish()
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        let mut rows = ReadRows::default();
        for entry in table.iter()? {
            let (k, v) = entry?;
            let key = k.value();
            if key.starts_with(prefix) {
                rows.push(key.to_vec(), v.value(), Bytes::copy_from_slice);
                // Fail loud the moment the accumulated set passes the cap, and drop
                // the partial set — never return a truncated result (#262,
                // ADR-0011). `>` not `>=`, so a scan returning exactly `cap` keys is
                // a legal complete result, matching the boundary the other two
                // backends already agreed on (`metadata-tikv`'s `after_page`). An
                // oversized row counts, and the cap outranks its refusal.
                if rows.count() > self.scan_cap {
                    return Err(BoxError::from(ScanCapExceeded {
                        cap: self.scan_cap,
                        prefix: prefix.to_vec(),
                    }));
                }
            }
        }
        rows.into_rows()
    }

    /// One page of the `prefix` range, read natively from redb's own ordered
    /// B-tree — **not** a slice of [`scan`](MetadataStore::scan), which would
    /// inherit the cap this method exists to escape (#634).
    ///
    /// redb stores keys byte-ordered, so the contract's raw byte-lexicographic
    /// order and its exclusive cursor are both the range read itself:
    /// `Bound::Excluded(after)` starts the page strictly past the cursor, and the
    /// first key that does not carry `prefix` ends it. The three page-bound
    /// decisions are the seam's, not this backend's ([`page_limit`],
    /// [`page_start`], [`ReadRows::into_page`]), so every backend answers them
    /// identically; the cap is involved only as the clamp on `limit`, and `scan`'s
    /// fail-loud behaviour is untouched.
    ///
    /// # Errors
    ///
    /// [`ZeroPageLimit`] when the page bound resolves to zero (`limit == 0`, or a
    /// store configured `with_scan_cap(0)` — a bound of zero is refused, never
    /// answered with a page), [`wyrd_traits::ValueCeilingExceeded`] when the page met
    /// an oversized value, plus redb's own transaction/table errors.
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        // Resolved first, and `>= 1` by construction: a page bound of zero is
        // rejected here rather than turning the loop below into an unbounded read.
        let limit = page_limit(limit, self.scan_cap, prefix)?;
        // Where the page starts is the seam's decision, and all three of its arms
        // are answered here: an ordinary cursor is an exclusive lower bound; a
        // cursor below the range (or none at all) starts at `prefix` itself, so a
        // caller cannot be told an unexhausted prefix is done; and a cursor at or
        // past the prefix's exclusive end is an empty terminal page, taken before
        // any transaction is opened because there is provably nothing to read.
        let lower = match page_start(prefix, after) {
            PageStart::After(cursor) => Bound::Excluded(cursor),
            PageStart::Prefix => Bound::Included(prefix),
            PageStart::PastPrefix => return Ok((Vec::new(), None)),
        };
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        let mut rows = ReadRows::default();
        for entry in table.range((lower, Bound::Unbounded))? {
            let (k, v) = entry?;
            let key = k.value();
            // The range is ordered, so the first key outside the prefix ends it.
            if !key.starts_with(prefix) {
                break;
            }
            // The seam's two page bounds, not local comparisons: a row that would
            // take the page past its byte budget is left out (and not copied), and
            // the condition this loop stops on IS the condition `into_page` emits a
            // cursor from, so a page that stops filling can never be labelled
            // "prefix exhausted".
            if !rows.push_in_page(key.to_vec(), v.value(), Bytes::copy_from_slice)
                || rows.page_ended(limit)
            {
                break;
            }
        }
        // A page the range ran out under has exhausted the prefix at this instant;
        // one that stopped at its row or byte bound may have more behind it, so it
        // carries the last key as the cursor. An empty page therefore never carries
        // one — a non-terminal answer that made no progress is what makes a drain
        // loop forever.
        rows.into_page(limit)
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let txn = self.db.begin_write()?;
        let mut table = txn.open_table(TABLE)?;

        // Every precondition is read and checked within this serialized write
        // transaction; any mismatch aborts (txn drops on return) with no writes.
        for pc in &batch.preconditions {
            let current = table.get(pc.key.as_slice())?;
            let holds = match &pc.expected {
                Some(expected) => current.as_ref().map(|g| g.value()) == Some(expected.as_ref()),
                None => current.is_none(),
            };
            if !holds {
                return Ok(CommitOutcome::Conflict);
            }
        }

        for (key, value) in &batch.puts {
            table.insert(key.as_slice(), value.as_ref())?;
        }
        for key in &batch.deletes {
            table.remove(key.as_slice())?;
        }

        drop(table);
        txn.commit()?;
        Ok(CommitOutcome::Committed)
    }
}

/// #577 — this backend's faults all classify **terminal** at the seam, and that is a
/// finding rather than an omission (the same shape as the `#517` liveness note above).
///
/// The transient class is "unreachable / timed out / busy", and redb is an **embedded,
/// single-process** store: there is no network to drop, no peer to be unreachable, no
/// deadline to expire. It has nothing to raise a `wyrd_traits::TransientFault` *about*, so
/// it raises none — and its errors reach `Terminal` through the seam's fail-safe default
/// rather than through any redb-specific mapping. These tests exist so that "redb produces
/// no transient class" is an asserted property instead of an assumption: a caller that
/// swaps redb for a distributed backend must find the transient class appearing, and a
/// caller on redb must never see it and start retrying a permanent fault.
///
/// The negative half — *nothing this backend raises is transient* — is carried by the
/// error tests themselves: each drives a real fault this backend actually produces and
/// asserts it classifies terminal, never transient (#591). It is deliberately **not**
/// stated as its own test over a success path: a `get` that returns `Ok` can never
/// witness a classification, so such a test would pass vacuously no matter what the
/// backend raised.
#[cfg(test)]
mod error_class_tests {
    use super::*;
    use wyrd_traits::{classify, ErrorClass};

    /// A real cap breach from a real store — the fail-loud error this backend raises most
    /// deliberately (#262: a truncated scan is data loss). Retrying it is futile: the same
    /// scan returns the same too-large set, forever.
    #[test]
    fn a_scan_cap_breach_classifies_terminal() {
        let store = RedbMetadataStore::in_memory()
            .expect("in-memory store")
            .with_scan_cap(1);
        pollster::block_on(async {
            store
                .commit(WriteBatch::new().put(b"k:1".to_vec(), "a").put(b"k:2", "b"))
                .await
                .expect("seed");
            let err = store
                .scan(b"k:")
                .await
                .expect_err("two keys past a cap of one must fail loud");
            assert!(
                err.downcast_ref::<ScanCapExceeded>().is_some(),
                "the fail-loud error stays the seam type callers downcast: {err}"
            );
            assert_eq!(
                classify(err.as_ref()),
                ErrorClass::Terminal,
                "a cap breach is permanent — the identical scan breaches it again: {err}"
            );
            assert!(
                !classify(err.as_ref()).is_transient(),
                "an embedded store must never offer a retry that cannot help: {err}"
            );
        });
    }

    /// The paginated read's own refusal, from a real store: a page bound that resolves
    /// to zero is rejected rather than answered (#634), and the class a caller must
    /// see for it is **terminal**. Neither half of the bound moves on its own — the
    /// caller's `limit` is its argument and the store's cap is its configuration — so
    /// a transient class here would be a drain retrying a call that can only ever be
    /// refused. Driven through `scan_page` rather than by constructing the error,
    /// because the pin is worth having only if this backend really raises it.
    #[test]
    fn a_zero_page_bound_classifies_terminal() {
        let store = RedbMetadataStore::in_memory()
            .expect("in-memory store")
            .with_scan_cap(0);
        pollster::block_on(async {
            store
                .commit(WriteBatch::new().put(b"k:1".to_vec(), "a"))
                .await
                .expect("seed");
            let err = store
                .scan_page(b"k:", None, 4)
                .await
                .expect_err("a store whose effective cap is zero must refuse every page");
            assert!(
                err.downcast_ref::<ZeroPageLimit>().is_some(),
                "the refusal stays the seam type callers downcast: {err}"
            );
            assert_eq!(
                classify(err.as_ref()),
                ErrorClass::Terminal,
                "a page bound of zero is permanent — the identical call is refused \
                 again: {err}"
            );
            assert!(
                !classify(err.as_ref()).is_transient(),
                "an embedded store must never offer a retry that cannot help: {err}"
            );
        });
    }

    /// A genuine redb-native fault (an unopenable database), not a synthesized one: the
    /// backend's own error type reaches the seam and classifies terminal by the fail-safe
    /// default, with no per-backend mapping needed.
    #[test]
    fn a_native_redb_fault_classifies_terminal() {
        let err = RedbMetadataStore::open("/nonexistent-directory-577/metadata.redb")
            .err()
            .expect("opening a database under a nonexistent directory must fail");
        assert_eq!(
            classify(err.as_ref()),
            ErrorClass::Terminal,
            "an unclassified backend fault defaults to terminal, never transient: {err}"
        );
        assert!(
            !classify(err.as_ref()).is_transient(),
            "an embedded store must never offer a retry that cannot help: {err}"
        );
    }
}

/// [`RedbMetadataStore::open_existing`] opens a store that is there and creates nothing where
/// one is not. Each refusal is driven on a real file, and each test then reads the path back:
/// "refused" is only half the property, "and left as it was" is the other.
#[cfg(test)]
mod open_existing_tests {
    use super::*;

    /// Why `open_existing` refused, as the typed absence a caller matches on.
    fn absence(path: &std::path::Path) -> Option<NoExistingStore> {
        let refusal = RedbMetadataStore::open_existing(path)
            .err()
            .expect("nothing to open here");
        refusal.downcast_ref::<NoExistingStore>().copied()
    }

    /// Whether the redb database at `path` holds the metadata table.
    fn has_metadata_table(path: &std::path::Path) -> bool {
        let db = Database::open(path).expect("a redb database");
        let txn = db.begin_read().expect("a read transaction");
        match txn.open_table(TABLE) {
            Ok(_) => true,
            Err(TableError::TableDoesNotExist(_)) => false,
            Err(other) => panic!("the table could not be looked for: {other}"),
        }
    }

    #[test]
    fn a_missing_file_is_refused_and_not_created() {
        let dir = tempfile::tempdir().expect("temp dir");

        let path = dir.path().join("meta.redb");
        assert_eq!(absence(&path), Some(NoExistingStore::Missing));
        assert!(!path.exists(), "the refusal created no file");

        // A missing directory is the same absence, and is not created either.
        let nested = dir.path().join("no-such-dir").join("meta.redb");
        assert_eq!(absence(&nested), Some(NoExistingStore::Missing));
        assert!(!dir.path().join("no-such-dir").exists());
    }

    /// The fixture is the input `open` initializes: the last lines show it doing so, on the very
    /// file `open_existing` has just left at zero bytes.
    #[test]
    fn an_empty_file_is_refused_and_left_empty() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta.redb");
        std::fs::File::create(&path).expect("an empty file");

        assert_eq!(absence(&path), Some(NoExistingStore::Empty));
        assert_eq!(
            std::fs::metadata(&path).expect("still there").len(),
            0,
            "no database was initialized in it"
        );

        drop(RedbMetadataStore::open(&path).expect("`open` initializes an empty file"));
        assert!(std::fs::metadata(&path).expect("still there").len() > 0);
        RedbMetadataStore::open_existing(&path).expect("and now a store is there");
    }

    #[test]
    fn a_database_with_no_metadata_table_is_refused_and_given_none() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta.redb");
        drop(Database::create(&path).expect("a redb database and nothing in it"));

        assert_eq!(absence(&path), Some(NoExistingStore::Uninitialized));
        assert!(
            !has_metadata_table(&path),
            "the refusal did not create the table it looked for"
        );

        drop(RedbMetadataStore::open(&path).expect("`open` writes the table"));
        assert!(has_metadata_table(&path));
        RedbMetadataStore::open_existing(&path).expect("and now a store is there");
    }

    /// Something is at the path and it is not a store: redb's own error, not an absence, and the
    /// file is not touched.
    #[test]
    fn a_file_that_is_not_a_database_keeps_redbs_error() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta.redb");
        let bytes = b"not a redb database, and longer than its magic number";
        std::fs::write(&path, bytes).expect("a foreign file");

        let refusal = RedbMetadataStore::open_existing(&path)
            .err()
            .expect("not a database");
        assert!(
            refusal.downcast_ref::<NoExistingStore>().is_none(),
            "a foreign file is not reported as no file: {refusal}"
        );
        assert!(
            refusal.downcast_ref::<DatabaseError>().is_some(),
            "{refusal}"
        );
        assert_eq!(std::fs::read(&path).expect("still there"), bytes);
    }

    /// A store another handle holds is there. Reporting it as absent would send an operator
    /// looking for a store that a running node has open.
    #[test]
    fn a_store_held_open_elsewhere_is_not_reported_absent() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta.redb");
        let held = RedbMetadataStore::open(&path).expect("the first handle");

        let refusal = RedbMetadataStore::open_existing(&path)
            .err()
            .expect("redb holds an exclusive lock");
        assert!(
            refusal.downcast_ref::<NoExistingStore>().is_none(),
            "{refusal}"
        );
        assert!(
            matches!(
                refusal.downcast_ref::<DatabaseError>(),
                Some(DatabaseError::DatabaseAlreadyOpen)
            ),
            "{refusal}"
        );
        drop(held);
    }

    #[test]
    fn an_existing_store_is_opened_with_what_it_holds() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("meta.redb");
        pollster::block_on(async {
            let writer = RedbMetadataStore::open(&path).expect("a writer makes the store");
            writer
                .commit(WriteBatch::new().put(b"k:1".to_vec(), "a"))
                .await
                .expect("seed");
            drop(writer);

            let store = RedbMetadataStore::open_existing(&path).expect("the store is there");
            assert_eq!(store.scan_cap(), SCAN_CAP);
            assert_eq!(
                store.get(b"k:1").await.expect("get"),
                Some(Bytes::from_static(b"a"))
            );
            // It is the store, not a view of it: a write through this handle lands.
            let outcome = store
                .commit(WriteBatch::new().put(b"k:2".to_vec(), "b"))
                .await
                .expect("commit");
            assert_eq!(outcome, CommitOutcome::Committed);
            assert_eq!(store.scan(b"k:").await.expect("scan").len(), 2);
        });
    }

    /// The three absences read differently: a caller prints this text beside the path.
    #[test]
    fn each_absence_says_which_it_is() {
        assert_eq!(NoExistingStore::Missing.to_string(), "no file is there");
        assert_eq!(NoExistingStore::Empty.to_string(), "the file is empty");
        assert_eq!(
            NoExistingStore::Uninitialized.to_string(),
            "the file is a redb database with no metadata table"
        );
    }
}
