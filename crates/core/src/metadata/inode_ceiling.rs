use super::*;

const ID: InodeId = 7;
const PARENT: InodeId = 1;
const NAME: &str = "wide";

/// Every commit in this crate that puts a whole **flat** inode record. A segmented root is weighed
/// by its own committer (`crate::staged_publication`), a moved placement by [`repoint_chunk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    Create,
    CreateLeased,
    Repair,
    Overwrite,
    OverwriteLeased,
    OverwriteNamed,
}

const COMMITS: [Commit; 6] = [
    Commit::Create,
    Commit::CreateLeased,
    Commit::Repair,
    Commit::Overwrite,
    Commit::OverwriteLeased,
    Commit::OverwriteNamed,
];

/// Every row in the store.
fn rows(store: &impl MetadataStore) -> Vec<(Vec<u8>, Bytes)> {
    pollster::block_on(store.scan(b"")).unwrap()
}

/// A chunk list as a small `--chunk-size` writes one: nearly all of the record's length.
fn chunks() -> Vec<ChunkRef> {
    (0..1_500)
        .map(|id| ChunkRef {
            id,
            scheme: EcScheme::None,
            len: 1,
            placement: vec![0],
        })
        .collect()
}

/// The record a commit of [`chunks`] at `version` puts, its content type padded so that it encodes
/// to exactly `bytes`.
fn record(version: u64, bytes: usize) -> InodeRecord {
    let chunks = chunks();
    let mut record = InodeRecord {
        size: chunks.len() as u64,
        chunk_map: chunks.into(),
        state: InodeState::Committed,
        version,
        content_type: Some(String::new()),
        ..Default::default()
    };
    let pad = bytes - encode(&record).len();
    record.content_type = Some("x".repeat(pad));
    assert_eq!(encode(&record).len(), bytes);
    record
}

/// Drive `commit` on a fresh store, so that the record it puts encodes to exactly `bytes`, under
/// `pending` leases. Answers with the store, the rows it held before, the record, and the answer.
#[allow(clippy::type_complexity)]
fn drive(
    commit: Commit,
    bytes: usize,
    pending: &[ChunkId],
) -> (
    wyrd_metadata_redb::RedbMetadataStore,
    Vec<(Vec<u8>, Bytes)>,
    InodeRecord,
    Result<CommitOutcome>,
) {
    let store = wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap();
    let creates = matches!(commit, Commit::Create | Commit::CreateLeased);
    let next = record(if creates { 1 } else { 2 }, bytes);
    // What an overwrite or a repair replaces: the same object with no chunks yet. A repair keeps
    // the content type it finds.
    let prior = InodeRecord {
        chunk_map: Vec::new().into(),
        size: 0,
        version: 1,
        content_type: next
            .content_type
            .clone()
            .filter(|_| commit == Commit::Repair),
        ..next.clone()
    };
    if !creates {
        let seeded = pollster::block_on(create(&store, PARENT, NAME, ID, &prior)).unwrap();
        assert_eq!(seeded, CommitOutcome::Committed);
    }
    let before = rows(&store);
    let meta = next.object_meta();
    let (list, size) = (chunks(), next.size);
    let answer = pollster::block_on(async {
        match commit {
            Commit::Create => create(&store, PARENT, NAME, ID, &next).await,
            Commit::CreateLeased => {
                create_leased(&store, None, PARENT, NAME, ID, &next, pending, 0).await
            }
            Commit::Repair => commit_chunk_map(&store, ID, &prior, list, size).await,
            Commit::Overwrite => {
                commit_chunk_map_superseding(&store, ID, &prior, list, size, 0, &meta).await
            }
            Commit::OverwriteLeased => {
                commit_chunk_map_superseding_leased(
                    &store, None, ID, &prior, list, size, 0, pending, 0, &meta,
                )
                .await
            }
            Commit::OverwriteNamed => {
                let name = NamePin::read(&store, PARENT, NAME).await?.unwrap();
                commit_named_chunk_map_superseding_leased(
                    &store, None, &name, &prior, list, size, 0, pending, 0, &meta,
                )
                .await
            }
        }
    });
    (store, before, next, answer)
}

#[test]
fn a_record_past_the_ceiling_is_refused_by_every_commit_and_nothing_is_written() {
    for commit in COMMITS {
        // With no leases to hold, and with one that has lapsed: a retry cannot shorten the record,
        // so the answer is never the `Conflict` that invites one.
        for pending in [&[][..], &[9]] {
            let (store, before, _, answer) = drive(commit, MAX_VALUE_BYTES + 1, pending);
            let refusal = match answer {
                Err(refusal) => refusal,
                Ok(outcome) => panic!("{commit:?} answered {outcome:?} for an unreadable record"),
            };
            assert_eq!(
                *refusal.downcast::<InodeOverCeiling>().expect("typed"),
                InodeOverCeiling {
                    inode: ID,
                    bytes: 100_001,
                    ceiling: 100_000,
                },
                "{commit:?}"
            );
            assert_eq!(rows(&store), before, "{commit:?} wrote something");
        }
    }
}

#[test]
fn a_record_of_exactly_the_ceiling_is_published_read_and_deleted() {
    for commit in COMMITS {
        let (store, _, record, answer) = drive(commit, MAX_VALUE_BYTES, &[]);
        assert_eq!(answer.unwrap(), CommitOutcome::Committed, "{commit:?}");
        let read = pollster::block_on(store.get(&inode_key(ID))).unwrap();
        assert!(read == Some(encode(&record)), "{commit:?}: read back whole");
        let deleted = pollster::block_on(unlink(&store, None, PARENT, NAME, 0)).unwrap();
        assert_eq!(
            deleted.expect("the name is bound").outcome,
            CommitOutcome::Committed,
            "{commit:?}"
        );
        assert_eq!(pollster::block_on(store.get(&inode_key(ID))).unwrap(), None);
    }
}

#[test]
fn the_refusal_says_what_was_too_long_and_that_nothing_was_committed() {
    let refusal = record(1, MAX_VALUE_BYTES + 1).encoded_for_commit(ID);
    assert_eq!(
        refusal.unwrap_err().to_string(),
        "refused to commit the record of inode 7: it encodes to 100001 bytes, past the \
         100000-byte value ceiling, so no read could return it; nothing was committed"
    );
}
