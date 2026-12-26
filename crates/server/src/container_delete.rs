//! **DeleteBucket** at the composition root (#1224, ADR-0046 decisions 4 and 5): the container
//! seam's [`delete_container`](wyrd_gateway_core::ContainerGateway::delete_container), over the
//! bucket's deletion fence (`wyrd_core::metadata::bucket_fence`).
//!
//! # The protocol
//!
//! | Step | Commit | Answer when it loses |
//! |---|---|---|
//! | take the fence | `require(bucket:<n>)`, `require(bucket-creation:<n>)` and `require(bucket-fence-epoch:<n>)` as read (absent where the read found none); `require_absent(bucket-deleting:<n>)`, or for a take-over `require(bucket-deleting:<n> == the expired bytes read)`; put the fence, `{token, taken_millis}` | `NotFound` when the record is gone by then, else `Busy` |
//! | judge emptiness | none: one bounded page of the bucket's dirents and one scan of the `mpu:` sessions | |
//! | empty: remove | `require(bucket-deleting:<n> == the fence's bytes)`, the record and the creation as read; delete all three and `bucket-fence-epoch:<n>` | `Busy`: the fence was taken over |
//! | not empty: release | `require(bucket-deleting:<n> == the fence's bytes)`; delete it | `Busy`: the fence was taken over |
//! | the take failed: void it, then release | `require(bucket:<n>)` and `require(bucket-creation:<n>)` as read; put a fresh `bucket-fence-epoch:<n>`. Then the release above | the take cannot land either way (*A step that fails*) |
//!
//! While the fence stands, every write into the bucket loses its commit (each requires the fence
//! absent, `metadata::require_bucket`), so nothing can be published into the bucket or removed
//! from it between the emptiness check and the removal, and the check, made after the fence
//! landed, sees everything that will ever be in the bucket before the removal. A bucket is
//! empty when it has no dirent under `dirent:<root>/<n>/` and no `Open` or `Completing` upload
//! session on a key in it: an upload that may still publish an object. An `Aborting` or
//! `Completed` session never publishes again, so it does not keep the bucket, and it outlives the
//! record until the reaper retires it (the reaper does not read the record).
//!
//! # Expiring ownership
//!
//! ADR-0046 decision 5 lets a later attempt take over "a fence orphaned by a crash". The store
//! cannot tell a holder that crashed from one that stalled, so this delete reads "orphaned" as
//! **expired**: a fence older than [`FENCE_TAKEOVER_MILLIS`] is taken over, by a compare-and-set
//! on its exact bytes, which invalidates every later step of the attempt that wrote it. A fence
//! younger than the window, or stamped ahead of the clock, answers `Busy` and changes nothing. A
//! live delete that crosses the window anyway loses its fence and then its answer: every later
//! step of it requires bytes that are gone, so it removes and releases nothing and answers
//! `Busy`, never `Deleted`. Safety never rests on the window, only on the exact-bytes
//! preconditions; the window decides liveness alone.
//!
//! # One clock
//!
//! The fence's stamp and the judgement of its age both read [`now_millis`], the access layer's
//! one wall clock (ADR-0009): the fence's whole lifecycle runs on it, and madsim virtualises it
//! under DST.
//!
//! # A request dropped mid-delete
//!
//! The delete runs on a task of its own, as the multipart verbs do (`multipart`, module doc): the
//! request awaits its handle, and dropping the request detaches the task and never aborts it, so
//! a client that hangs up after the fence lands never leaves the fence standing. What bounds the
//! task is the store: every store call ends by the store's own deadlines.
//!
//! # A step that fails
//!
//! A step that fails after the fence may have landed (a store error, a commit whose outcome the
//! store cannot report, a session record that does not decode) cleans up before the error is
//! answered, and the cleanup must not end while a fence of this delete can still appear.
//!
//! * **The take itself failed.** It may have landed, and it may land later still: a distributed
//!   store may apply a batch after it answered `CommitUnknownResult { may_still_commit: true }`
//!   (`crates/traits/src/lib.rs`, `CommitUnknownResult`). A release sent now could find no fence,
//!   lose, and be followed by the take landing with no owner left. So the delete first **voids**
//!   the take ([`bucket_fence::void`]): it writes a fresh value as the bucket's fence epoch,
//!   which the take requires as read, so once the void commits the take can never land. The void
//!   requires the record and the creation identity the take requires, and neither comes back
//!   once gone, so a void that answers `Conflict` has found the take unable to land as well.
//!   Only then is the fence released.
//! * **The release** requires the fence's exact bytes, so it removes this delete's fence if it
//!   stands and nothing otherwise. `Committed` or `Conflict` ends the cleanup: the take landed or
//!   was voided before it, so no fence of this delete stands then or can appear later. A release
//!   that errs is checked by reading the fence and sent again while the fence is still this
//!   delete's; one that lands late removes only these bytes, which no fence holds again.
//!
//! Each of the two is sent at most [`CLEANUP_ROUNDS`] times; a void that fails every round is
//! logged and the release still sent, since the take may have landed already. Only a store that
//! fails every round leaves the fence, or a take that may still land: the delete logs that, and a
//! later delete takes the fence over once it expires.
//!
//! deferred: #1235 — clear a crash-orphaned fence on a non-empty bucket. A fence left by a crash
//! keeps refusing writes into the bucket until a later DELETE takes it over; nothing else clears
//! it.

use std::sync::Arc;

use bytes::Bytes;
use tracing::Instrument;
use wyrd_core::metadata::{self, bucket_fence, BucketFence, BucketPin};
use wyrd_core::multipart::{decode_session_record, parse_mpu_key, SessionState, MPU_PREFIX};
use wyrd_gateway_core::ContainerDeleteAnswer;
use wyrd_traits::{BoxError, CommitOutcome, MetadataStore, Result};

use crate::{now_millis, random_token, row_exists, ROOT};

/// The **take-over window** of a bucket's deletion fence: a fence older than this, on the clock
/// that stamped it, is expired, and a later delete takes it over. Five minutes.
///
/// Sized for liveness, as `W_COMPLETING_MILLIS` is (`crates/custodian/src/reaper.rs`): a live
/// delete is the fence commit, one bounded page of the bucket's dirents, one scan of the upload
/// sessions (bounded by the admission ledger's session cap) and one more commit, each ended by the
/// store's five-second transaction envelope, so about half a minute at the very worst. Five
/// minutes is long enough that a live delete is not taken over in practice, and short enough that
/// a bucket whose delete crashed takes writes again within minutes of its next DELETE. A delete
/// that does cross it loses its answer, never the bucket's contents (module doc).
pub(crate) const FENCE_TAKEOVER_MILLIS: u64 = 5 * 60 * 1_000;

/// How many times a failed delete sends each commit of its cleanup — the void of a take whose
/// outcome it does not know, and the release of its fence — before it gives up and logs (module
/// doc, *A step that fails*). Every round is ended by the store's own deadlines.
const CLEANUP_ROUNDS: usize = 3;

/// DeleteBucket of `container`, run to its end on a task of its own (module doc).
pub(crate) async fn delete<M>(meta: &Arc<M>, container: &str) -> Result<ContainerDeleteAnswer>
where
    M: MetadataStore + Send + Sync + 'static,
{
    let meta = Arc::clone(meta);
    let name = container.to_owned();
    let task = tokio::spawn(
        async move { delete_held(&*meta, &name).await }.instrument(tracing::Span::current()),
    );
    task.await
        .map_err(|failed| -> BoxError { Box::new(failed) })?
}

/// The delete itself (module doc, *The protocol*).
async fn delete_held(meta: &impl MetadataStore, name: &str) -> Result<ContainerDeleteAnswer> {
    // deferred: #1226 — seeded Tier-0 DST of the bucket deletion fence
    let Some(pin) = BucketPin::read_held(meta, name).await? else {
        return Ok(ContainerDeleteAnswer::NotFound);
    };
    // Read before the fence: the take requires it as read, so a void committed after this read
    // makes the take lose however late the store applies it (module doc, *A step that fails*).
    let epoch = meta.get(&metadata::bucket_fence_epoch_key(name)).await?;
    let stale = meta.get(&metadata::bucket_fence_key(name)).await?;
    if let Some(stale) = &stale {
        // A fence that does not decode is a structural fault (ADR-0045): an error, and the fence
        // stays as it is, never a fence of any age.
        let found: BucketFence = metadata::decode(stale)?;
        // The fence was stamped on `now_millis`, and its age is judged on it too (module doc,
        // *One clock*).
        // deferred: #1235 — clear a crash-orphaned fence on a non-empty bucket
        if !expired(found.taken_millis, now_millis()) {
            return Ok(ContainerDeleteAnswer::Busy);
        }
    }
    let fence = metadata::encode(&BucketFence {
        token: random_token(),
        taken_millis: now_millis(),
    });
    match meta
        .commit(bucket_fence::take(
            &pin,
            epoch.as_ref(),
            stale.as_ref(),
            &fence,
        ))
        .await
    {
        Ok(CommitOutcome::Committed) => {}
        // Another delete took the fence first, or finished: the record says which.
        Ok(CommitOutcome::Conflict) => {
            let recorded = row_exists(meta, &metadata::bucket_key(name)).await?;
            return Ok(if recorded {
                ContainerDeleteAnswer::Busy
            } else {
                ContainerDeleteAnswer::NotFound
            });
        }
        // The fence may have landed, or may land later (an unknown outcome): void the take so it
        // cannot land any more, then take the fence down if it did.
        Err(failure) => return Err(void_then(meta, &pin, &fence, failure).await),
    }
    let empty = match is_empty(meta, name).await {
        Ok(empty) => empty,
        Err(failure) => return Err(release_then(meta, name, &fence, failure).await),
    };
    let (batch, answer) = if empty {
        (
            bucket_fence::remove_bucket(&pin, &fence),
            ContainerDeleteAnswer::Deleted,
        )
    } else {
        (
            bucket_fence::release(name, &fence),
            ContainerDeleteAnswer::NotEmpty,
        )
    };
    match meta.commit(batch).await {
        Ok(CommitOutcome::Committed) => Ok(answer),
        // Every step requires the fence's exact bytes: a loss means a later delete took the fence
        // over (module doc, *Expiring ownership*), and it, not this one, now owns what is left.
        Ok(CommitOutcome::Conflict) => Ok(ContainerDeleteAnswer::Busy),
        Err(failure) => Err(release_then(meta, name, &fence, failure).await),
    }
}

/// Whether a fence stamped at `taken_millis` is expired at `now`: older than
/// [`FENCE_TAKEOVER_MILLIS`]. A stamp ahead of `now` is not: its age is unknown, and taking it
/// over could end a live delete at once.
fn expired(taken_millis: u64, now: u64) -> bool {
    now.checked_sub(taken_millis)
        .is_some_and(|age| age >= FENCE_TAKEOVER_MILLIS)
}

/// Whether the bucket `name` is empty (module doc): no dirent under the bucket's prefix, and no
/// `Open` or `Completing` session on a key in it. A session key or record that does not decode is
/// an error that names the key, never skipped (ADR-0045): the bucket is not judged empty past a
/// session it cannot read. A record the store refuses to return as too large is one of these.
///
/// The sessions are judged in key order, and the first that decides gives the answer: a live one of
/// the bucket keeps it, even where a damaged one follows. The seam leaves a scan's order
/// unspecified, so they are sorted here. Otherwise the same records could be answered differently
/// by two stores, or by one store that returned a damaged value and then refused it.
async fn is_empty(meta: &impl MetadataStore, name: &str) -> Result<bool> {
    let in_bucket = format!("{name}/");
    // One bounded page: a dirent is enough to keep the bucket, however many there are, and
    // whatever its value: one the store refuses to return is there too.
    let dirents = metadata::dirent_key(ROOT, &in_bucket);
    let occupied = match meta.scan_page(&dirents, None, 1).await {
        Ok((page, _)) => !page.is_empty(),
        Err(fault)
            if metadata::refused_rows(&fault)
                .iter()
                .any(|row| row.key.starts_with(&dirents)) =>
        {
            true
        }
        Err(fault) => return Err(fault),
    };
    if occupied {
        return Ok(false);
    }
    let mut sessions = metadata::rows_under(meta, MPU_PREFIX).await?;
    sessions.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    for (key, value) in sessions {
        let torn = |reason: &dyn std::fmt::Display| -> BoxError {
            format!(
                "delete bucket {name}: the session record at {} is invalid: {reason}",
                String::from_utf8_lossy(&key)
            )
            .into()
        };
        parse_mpu_key(&key).map_err(|err| torn(&err))?;
        let session = value
            .decoded(decode_session_record)
            .map_err(|err| torn(&err))?;
        if session.parent() != ROOT || !session.object().starts_with(&in_bucket) {
            continue;
        }
        if matches!(
            session.state(),
            SessionState::Open {} | SessionState::Completing { .. }
        ) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Settle a take that answered `failure`, then hand `failure` back to be answered: void the take
/// so it can never land, then release the fence (module doc, *A step that fails*). A release
/// alone would not do: sent before a take that may still commit has landed, it finds no fence and
/// loses, and the take then lands with no owner left to release it.
async fn void_then(
    meta: &impl MetadataStore,
    pin: &BucketPin,
    fence: &Bytes,
    failure: BoxError,
) -> BoxError {
    let mut last = None;
    for _ in 0..CLEANUP_ROUNDS {
        let epoch = Bytes::from(random_token());
        match meta.commit(bucket_fence::void(pin, &epoch)).await {
            // Either way the take cannot land any more (`bucket_fence::void`): what stands now is
            // all there will be.
            Ok(CommitOutcome::Committed | CommitOutcome::Conflict) => {
                return release_then(meta, pin.name(), fence, failure).await;
            }
            // A void that lands late does no harm: it touches no fence, and only makes a take
            // that read the epoch before it lose.
            Err(void) => last = Some(void),
        }
    }
    tracing::error!(
        target: "wyrd.gateway.container",
        bucket = %pin.name(),
        error = %failure,
        void_error = %last.map_or_else(String::new, |void| void.to_string()),
        "DeleteBucket could not tell whether its fence landed, and could not void it: the fence \
         may still land, and then stands until a later DeleteBucket takes it over once it has \
         expired",
    );
    // The take may have landed already: its fence, if it stands, is still this delete's to
    // release.
    release_then(meta, pin.name(), fence, failure).await
}

/// Release this delete's fence after `failure`, then hand `failure` back to be answered. Called
/// once the take has landed or been voided, so a fence of this delete that is not there now
/// never appears later (save after a void that failed every round, which [`void_then`] logs). The
/// release requires the fence's exact bytes, so it removes this delete's
/// fence if it stands and changes nothing otherwise (module doc). Its own failure is logged,
/// never answered over `failure`, which is what the client is told.
async fn release_then(
    meta: &impl MetadataStore,
    name: &str,
    fence: &Bytes,
    failure: BoxError,
) -> BoxError {
    let mut last = None;
    for _ in 0..CLEANUP_ROUNDS {
        match meta.commit(bucket_fence::release(name, fence)).await {
            // Released, or not there: either way no fence of this delete stands, and none can
            // appear.
            Ok(CommitOutcome::Committed | CommitOutcome::Conflict) => return failure,
            // The release may have landed: the fence says. Still this delete's, it is sent again;
            // a release that lands late removes only these bytes, which no fence holds again.
            Err(release) => {
                let fence_key = metadata::bucket_fence_key(name);
                let stands = match meta.get(&fence_key).await {
                    Ok(found) => found.as_ref() == Some(fence),
                    // A fence the store refuses to return is not this delete's, whose bytes it
                    // would have returned. Any other error does not say whose it is.
                    Err(fault) => !metadata::refused_rows(&fault)
                        .iter()
                        .any(|row| row.key == fence_key),
                };
                if !stands {
                    return failure;
                }
                last = Some(release);
            }
        }
    }
    tracing::error!(
        target: "wyrd.gateway.container",
        bucket = %name,
        error = %failure,
        release_error = %last.map_or_else(String::new, |release| release.to_string()),
        "DeleteBucket failed after its fence may have landed, and every release failed too: the \
         fence may stand until a later DeleteBucket takes it over once it has expired",
    );
    failure
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{oversized, refusal, Failing, Refusing};
    use wyrd_core::multipart::{mpu_key, UploadId};
    use wyrd_traits::{ScanPage, WriteBatch};

    #[test]
    fn a_fence_expires_at_the_window_and_never_ahead_of_the_clock() {
        let now = 10 * FENCE_TAKEOVER_MILLIS;
        assert!(!expired(now, now), "a fence taken now is live");
        assert!(!expired(now - FENCE_TAKEOVER_MILLIS + 1, now));
        assert!(expired(now - FENCE_TAKEOVER_MILLIS, now));
        assert!(expired(0, now));
        assert!(!expired(now + 1, now), "a stamp ahead of the clock is live");
    }

    const NAME: &str = "photos";

    /// `photos`, with a record any delete can pin, and `rows` beside it.
    fn bucket_and(rows: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> Refusing {
        let record = Bytes::from_static(br#"{"name":"photos","created_at_millis":1}"#);
        Refusing::holding(
            [(metadata::bucket_key(NAME), record)]
                .into_iter()
                .chain(rows),
        )
    }

    /// A `get`'s refusal of the value under `key`.
    fn refused(key: Vec<u8>) -> BoxError {
        refusal([key], (Vec::new(), None))
    }

    /// #1280: an object whose entry the store refuses to return keeps its bucket, and the delete
    /// leaves no fence. A neighbour's entry does not.
    #[test]
    fn an_entry_the_store_refuses_keeps_the_bucket() {
        for (name, answer) in [
            ("photos/cat", ContainerDeleteAnswer::NotEmpty),
            ("photos-archive/cat", ContainerDeleteAnswer::Deleted),
        ] {
            let store = bucket_and([(metadata::dirent_key(ROOT, name), oversized())]);
            let answered = pollster::block_on(delete_held(&store, NAME)).unwrap();
            assert_eq!(answered, answer, "{name}");
            let fence = pollster::block_on(store.get(&metadata::bucket_fence_key(NAME)));
            assert_eq!(fence.unwrap(), None, "{name}");
        }
    }

    /// The emptiness check answers only for a row of the bucket. Any other failed read, the refusal
    /// of a row outside it included, is an error, never an empty bucket nor a full one.
    #[test]
    fn a_failed_read_of_the_entries_is_an_error_unless_it_refuses_one_of_them() {
        let reads: [fn() -> BoxError; 2] = [
            || refused(metadata::dirent_key(ROOT, "photos-archive/cat")),
            || "the store is down".into(),
        ];
        for read in reads {
            let fault = pollster::block_on(is_empty(&Failing::with(read), NAME)).unwrap_err();
            assert_eq!(fault.to_string(), read().to_string());
        }
    }

    /// The key of session `n`; they sort by `n`.
    fn session_key(n: u32) -> Vec<u8> {
        mpu_key(&UploadId::new(format!("{n:032x}")).unwrap())
    }

    /// Session `n`, an open upload on `object`.
    fn live(n: u32, object: &str) -> (Vec<u8>, Bytes) {
        let record = format!(
            r#"{{"parent":{ROOT},"object":"{object}","created_at_millis":1,"clock_source":"wall","segment_nonce":"{n:032x}","epoch":0,"attempts":0,"state":{{"kind":"Open"}}}}"#
        );
        (session_key(n), Bytes::from(record))
    }

    type Rows = Vec<(Vec<u8>, Bytes)>;

    /// `store`, whose answer to a `scan` comes through `scanned`.
    struct Scanning<S, F> {
        store: S,
        scanned: F,
    }

    #[async_trait::async_trait]
    impl<S, F> MetadataStore for Scanning<S, F>
    where
        S: MetadataStore,
        F: Fn(Result<Rows>) -> Result<Rows> + Send + Sync,
    {
        async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
            self.store.get(key).await
        }

        async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
            wyrd_testkit::test_double_get_many(self, keys).await
        }

        async fn scan(&self, prefix: &[u8]) -> Result<Rows> {
            (self.scanned)(self.store.scan(prefix).await)
        }

        async fn scan_page(
            &self,
            prefix: &[u8],
            after: Option<&[u8]>,
            limit: usize,
        ) -> Result<ScanPage> {
            self.store.scan_page(prefix, after, limit).await
        }

        async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
            self.store.commit(batch).await
        }
    }

    /// `store`, returning a scan's rows from the last key to the first, as the seam allows: it leaves
    /// their order unspecified. A refusal lists its rows in key order whatever the store.
    fn descending(store: impl MetadataStore) -> impl MetadataStore {
        let scanned = |found: Result<Rows>| found.map(|rows| rows.into_iter().rev().collect());
        Scanning { store, scanned }
    }

    type Ended = std::result::Result<ContainerDeleteAnswer, String>;

    /// How a delete of `photos` ended on `store`, once no fence of it is left there.
    fn deleted(store: &impl MetadataStore) -> Ended {
        let answered = pollster::block_on(delete_held(store, NAME));
        let fence = pollster::block_on(store.get(&metadata::bucket_fence_key(NAME)));
        assert_eq!(fence.unwrap(), None, "no fence is left");
        answered.map_err(|fault| fault.to_string())
    }

    /// How a delete of `photos` ends beside `sessions`, on each kind of store: one that refuses an
    /// oversized value and one that returns it, each scanning in key order and in descending order.
    fn deleted_beside(sessions: &[(Vec<u8>, Bytes)]) -> [(&'static str, Ended); 4] {
        let refusing = || bucket_and(sessions.iter().cloned());
        let plain = || refusing().redb;
        [
            ("refusing", deleted(&refusing())),
            ("plain", deleted(&plain())),
            ("refusing, descending", deleted(&descending(refusing()))),
            ("plain, descending", deleted(&descending(plain()))),
        ]
    }

    /// #1312: a live upload of the bucket keeps it when it sorts before a session that cannot be
    /// read, whether the store refuses that session or returns bytes that do not decode, and in
    /// whatever order it scans.
    #[test]
    fn a_live_upload_before_an_oversized_session_keeps_the_bucket() {
        let sessions = [live(1, "photos/cat"), (session_key(2), oversized())];
        for (store, answered) in deleted_beside(&sessions) {
            assert_eq!(answered, Ok(ContainerDeleteAnswer::NotEmpty), "{store}");
        }
    }

    /// #1312: with no live upload of the bucket before it, a session that cannot be read is an error
    /// that names it: the bucket is judged neither empty nor full past it.
    #[test]
    fn an_oversized_session_no_live_upload_precedes_is_an_error_that_names_it() {
        let damaged = (session_key(2), oversized());
        let named = String::from_utf8(session_key(2)).unwrap();
        let named = format!("the session record at {named} is invalid");
        for sessions in [
            vec![damaged.clone()],
            vec![damaged.clone(), live(3, "photos/cat")],
            vec![live(1, "photos-archive/cat"), damaged],
        ] {
            for (store, answered) in deleted_beside(&sessions) {
                let fault = answered.expect_err(store);
                assert!(fault.contains(&named), "{store}: {fault}");
            }
        }
    }

    /// A refusal of the session scan that names a key outside `mpu:`, on either side of it, does not
    /// say what the scan met. So it is the store's own error, though a live upload of the bucket is
    /// among the rows it carries.
    #[test]
    fn a_refusal_of_the_session_scan_that_names_another_row_is_the_stores_error() {
        for other in ["pending:1", "bucket:other"] {
            let misnaming = |rows| refusal([other.into()], (rows, None));
            let upload = live(1, "photos/cat");
            let store = Scanning {
                store: bucket_and([upload.clone()]),
                scanned: |scanned: Result<Rows>| Err(misnaming(scanned?)),
            };
            let fault = deleted(&store).expect_err(other);
            assert_eq!(fault, misnaming(vec![upload]).to_string());
        }
    }

    /// A take that loses because the bucket's record changed finds a record there, though the
    /// store refuses to return it: the bucket is busy, not gone.
    #[test]
    fn a_take_that_loses_to_a_record_the_store_refuses_finds_the_bucket_busy() {
        let store = bucket_and([]);
        let changed = WriteBatch::new().put(metadata::bucket_key(NAME), oversized());
        *store.rival.lock().unwrap() = Some(changed);
        let answered = pollster::block_on(delete_held(&store, NAME)).unwrap();
        assert_eq!(answered, ContainerDeleteAnswer::Busy);
        assert!(store.rival.lock().unwrap().is_none());
    }

    /// A release that failed is sent again while the fence may still be this delete's. One the
    /// store refuses to return is not: this delete's own bytes would have come back. A read that
    /// failed otherwise does not say.
    #[test]
    fn a_failed_release_is_not_sent_again_over_a_fence_the_store_refuses() {
        let fence = Bytes::from_static(b"this delete's fence");
        let reads: [(fn() -> BoxError, usize); 3] = [
            (|| refused(metadata::bucket_fence_key(NAME)), 1),
            (
                || refused(metadata::bucket_fence_key("photos-archive")),
                CLEANUP_ROUNDS,
            ),
            (|| "the store is down".into(), CLEANUP_ROUNDS),
        ];
        for (read, rounds) in reads {
            let store = Failing::with(read);
            let failure = BoxError::from("what the delete failed with");
            let answered = pollster::block_on(release_then(&store, NAME, &fence, failure));
            assert_eq!(answered.to_string(), "what the delete failed with");
            let sent = store.commits.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(sent, rounds as u64, "{}", read());
        }
    }
}
