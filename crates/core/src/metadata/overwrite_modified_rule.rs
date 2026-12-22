use super::*;
use std::sync::{Arc, Mutex};

/// A publisher stamp a quarter into a second.
const T: u64 = 1_700_000_000_250;
/// One day in milliseconds, as a literal on purpose: the warning threshold
/// `MODIFIED_LEAD_WARN_MILLIS` is asserted against this and against literal leads either
/// side of it, never derived from the constant, so a wrong constant is caught here.
const DAY: u64 = 86_400_000;

/// A well-formed segmented root (two segments tiling `size`) that carries a time, so an
/// unstamped overwrite of it meets both refusals.
const SEGMENTED_STAMPED_ROOT: &[u8] = br#"{"size":12,"chunk_map":{"group":{"nonce":"0123456789abcdef0123456789abcdef","epoch":1},"segment_count":2,"segments":[{"index":0,"byte_offset":0,"byte_len":5},{"index":1,"byte_offset":5,"byte_len":7}]},"state":"Committed","version":1,"modified":1700000000250}"#;

fn store() -> wyrd_metadata_redb::RedbMetadataStore {
    wyrd_metadata_redb::RedbMetadataStore::in_memory().expect("in-memory redb store")
}

/// A committed flat record with the given `modified`, stored under `inode:<id>`.
fn seed(store: &impl MetadataStore, id: InodeId, modified: Option<u64>) -> (InodeRecord, Bytes) {
    let prior = InodeRecord {
        size: 0,
        chunk_map: Vec::new().into(),
        state: InodeState::Committed,
        version: 1,
        etag: Some("prior".to_owned()),
        content_type: None,
        modified,
    };
    let bytes = encode(&prior);
    assert_eq!(
        pollster::block_on(store.commit(WriteBatch::new().put(inode_key(id), bytes.clone())))
            .unwrap(),
        CommitOutcome::Committed
    );
    (prior, bytes)
}

fn published(modified: Option<u64>) -> ObjectMeta {
    ObjectMeta {
        etag: Some("next".to_owned()),
        content_type: None,
        modified,
    }
}

/// The typed refusal behind a boxed commit error, recovered by downcast as a caller that
/// must act on it would.
fn refusal<R: std::fmt::Debug>(result: Result<R>) -> UnstampedOverwrite {
    let err = result.expect_err("an unstamped overwrite of a stamped version is refused");
    *err.downcast::<UnstampedOverwrite>()
        .expect("the refusal is the typed UnstampedOverwrite")
}

#[test]
fn the_rule_orders_an_overwrite_after_the_prior() {
    for (prior, publisher, want) in [
        (Some(T), Some(T), Some(T + 1)),
        (Some(T + 500), Some(T), Some(T + 501)),
        (Some(T - 1), Some(T), Some(T)),
        (Some(T - 5_000), Some(T), Some(T)),
        (None, Some(T), Some(T)),
        (None, None, None),
        // A lead of at most a day stays below the warning: only the logging test below
        // reaches it (see `logged`). Leads past a day, up to `u64::MAX`, are pinned there
        // and end to end in `crates/server/tests/last_modified_monotonic.rs`.
        (Some(T + DAY), Some(T), Some(T + DAY + 1)),
        (Some(u64::MAX - 1), Some(u64::MAX - 1), Some(u64::MAX)),
    ] {
        assert_eq!(
            overwrite_modified(7, prior, publisher),
            Ok(want),
            "prior {prior:?}, publisher {publisher:?}"
        );
        assert_eq!(
            ordered_modified(prior, publisher),
            want,
            "what a commit under the rule stored: prior {prior:?}, publisher {publisher:?}"
        );
    }
    let refused = overwrite_modified(7, Some(T + 5_000), None);
    assert_eq!(
        refused,
        Err(UnstampedOverwrite {
            inode: 7,
            prior_modified: T + 5_000
        })
    );
    assert_eq!(
        refused.unwrap_err().to_string(),
        "refused an overwrite of inode 7 that carries no modified time over a version \
         stamped at 1700000005250 ms: nothing was written; a publication over a stamped \
         version must carry its own time",
        "the refusal names the file and the stamped version it would have replaced"
    );
}

#[test]
fn both_commits_refuse_an_unstamped_overwrite_with_a_typed_error_and_write_nothing() {
    let store = store();
    let (prior, bytes) = seed(&store, 2, Some(T));
    let want = UnstampedOverwrite {
        inode: 2,
        prior_modified: T,
    };
    assert_eq!(
        refusal(pollster::block_on(commit_chunk_map_superseding(
            &store,
            2,
            &prior,
            vec![],
            0,
            0,
            &published(None),
        ))),
        want
    );
    assert_eq!(
        refusal(pollster::block_on(commit_chunk_map_superseding_leased(
            &store,
            None,
            2,
            &prior,
            vec![],
            0,
            0,
            &[],
            0,
            &published(None),
        ))),
        want
    );
    assert_eq!(
        pollster::block_on(store.get(&inode_key(2)))
            .unwrap()
            .as_deref(),
        Some(&bytes[..]),
        "a refused overwrite leaves the stored record byte-for-byte unchanged"
    );
    assert!(
        pollster::block_on(store.scan(ORPHAN_PREFIX))
            .unwrap()
            .is_empty(),
        "a refused overwrite deadlines no fragment"
    );
}

#[test]
fn the_segmented_refusal_outranks_the_stamp_refusal() {
    // Both refusals apply to an unstamped overwrite of a stamped segmented root. The
    // shape is judged first, so the caller learns the shape no overwrite of this build
    // can replace rather than a stamp it could add and still fail on.
    let store = store();
    let prior: InodeRecord = decode(SEGMENTED_STAMPED_ROOT).unwrap();
    assert_eq!(prior.modified, Some(T));
    let shape = |result: Result<CommitOutcome>| {
        *result
            .expect_err("refused")
            .downcast::<ChunkMapError>()
            .expect("the shape refusal comes first")
    };
    assert_eq!(
        shape(pollster::block_on(commit_chunk_map_superseding(
            &store,
            2,
            &prior,
            vec![],
            12,
            0,
            &published(None),
        ))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "commit_chunk_map_superseding"
        }
    );
    assert_eq!(
        shape(pollster::block_on(commit_chunk_map_superseding_leased(
            &store,
            None,
            2,
            &prior,
            vec![],
            12,
            0,
            &[],
            0,
            &published(None),
        ))),
        ChunkMapError::SegmentedMapUnsupported {
            operation: "commit_chunk_map_superseding_leased"
        }
    );
}

#[test]
fn the_leased_commit_judges_the_stamp_before_the_leases() {
    // The new chunk's lease is already reaped (no `pending:` entry), which on its own
    // answers `Ok(Conflict)`: the retry answer. An unstamped overwrite must not be told
    // to retry — no retry stamps it — so the typed refusal is the answer here too.
    let store = store();
    let (prior, bytes) = seed(&store, 2, Some(T + 5_000));
    assert_eq!(
        refusal(pollster::block_on(commit_chunk_map_superseding_leased(
            &store,
            None,
            2,
            &prior,
            vec![],
            0,
            0,
            &[9],
            10,
            &published(None),
        ))),
        UnstampedOverwrite {
            inode: 2,
            prior_modified: T + 5_000
        }
    );
    assert_eq!(
        pollster::block_on(store.get(&inode_key(2)))
            .unwrap()
            .as_deref(),
        Some(&bytes[..])
    );
    // The same overwrite, stamped, still meets the lapsed lease: the order changes only
    // which refusal an unstamped overwrite gets.
    assert_eq!(
        pollster::block_on(commit_chunk_map_superseding_leased(
            &store,
            None,
            2,
            &prior,
            vec![],
            0,
            0,
            &[9],
            10,
            &published(Some(T)),
        ))
        .unwrap(),
        CommitOutcome::Conflict
    );
}

/// A `MakeWriter` collecting what the subscriber emits (the `crates/core/tests/
/// read_repair.rs` capture), so the warning is asserted from what was actually logged.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Capture {
    fn contents(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'w> tracing_subscriber::fmt::MakeWriter<'w> for Capture {
    type Writer = Self;
    fn make_writer(&'w self) -> Self::Writer {
        self.clone()
    }
}

/// Run `f` with a JSON capture installed as this thread's subscriber. No global default is
/// installed (the ADR-0035 statics gate forbids one in a scanned crate): installing the
/// scoped dispatcher re-registers every callsite's interest, and this module's
/// `a_prior_more_than_a_day_ahead_is_still_ordered_after_and_is_logged` is the only test
/// in this binary that reaches the warning, so no sibling can latch it off first.
fn logged<R>(f: impl FnOnce() -> R) -> (R, String) {
    use tracing_subscriber::layer::SubscriberExt;
    let capture = Capture::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(capture.clone()),
        ),
    );
    let out = {
        let _guard = tracing::dispatcher::set_default(&dispatch);
        f()
    };
    (out, capture.contents())
}

#[test]
fn a_prior_more_than_a_day_ahead_is_still_ordered_after_and_is_logged() {
    // The threshold is one day, 86_400_000 ms, pinned with literal leads on both sides so
    // the constant itself is under test: one millisecond past a day is logged ...
    let (committed, log) = logged(|| overwrite_modified(3, Some(T + 86_400_001), Some(T)));
    assert_eq!(
        committed,
        Ok(Some(T + 86_400_002)),
        "the warning changes nothing: no cap, no correction"
    );
    assert!(
        log.contains(r#""target":"wyrd.metadata.modified""#)
            && log.contains(r#""level":"WARN""#)
            && log.contains(&format!(r#""prior":{}"#, T + 86_400_001))
            && log.contains(&format!(r#""published":{T}"#))
            && log.contains(r#""lead_millis":86400001"#),
        "a lead past a day names both readings and the lead: {log}"
    );

    // A committed overwrite reports that same value without judging it again, so the one clock
    // that was wrong is named once per overwrite.
    let (stored, log) = logged(|| ordered_modified(Some(T + 86_400_001), Some(T)));
    assert_eq!(stored, Some(T + 86_400_002));
    assert!(
        log.is_empty(),
        "reporting the stored time logs nothing: {log}"
    );

    // No heal at the top of the range either: logged, and still ordered after.
    let (committed, log) = logged(|| overwrite_modified(3, Some(u64::MAX), Some(T)));
    assert_eq!(committed, Ok(Some(u64::MAX)));
    assert!(
        log.contains(&format!(r#""lead_millis":{}"#, u64::MAX - T)),
        "{log}"
    );

    // ... and exactly a day, or one millisecond short of it, is not.
    for lead in [86_400_000, 86_399_999] {
        let (committed, log) = logged(|| overwrite_modified(3, Some(T + lead), Some(T)));
        assert_eq!(committed, Ok(Some(T + lead + 1)));
        assert!(
            log.is_empty(),
            "a lead of {lead} ms (not more than a day) is not logged: {log}"
        );
    }
}
