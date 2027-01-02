//! The L4 metadata model, layered on the narrow [`MetadataStore`] primitive.
//!
//! The store is a conditional key/value commit; this module gives it
//! filesystem meaning (architecture §5): hierarchical **inode + dirent** keys so
//! that `create` writes an inode and its dirent atomically and `rename` is a
//! single dirent mutation, a per-inode **version** for compare-and-set at the
//! commit point, and the **pending-chunk ledger**. It is backend-agnostic —
//! generic over `&impl MetadataStore` — so the same model runs over redb today
//! and TiKV later (ADR-0008, ADR-0010).
//!
//! Records are encoded as JSON for M0 (debuggable; a compact codec is a later
//! optimization). The four-phase write protocol that drives these operations
//! lands with the client write path (M0.5).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use bytes::Bytes;
use serde::de::{DeserializeOwned, Error as DeError, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use wyrd_traits::{
    ChunkId, CommitOutcome, DServerId, FragmentId, MetadataStore, Result, WriteBatch,
};

mod chunk_map;
pub mod identity_marker;
mod inode;
mod ops;
mod orphan;
mod paging;
mod pending;
mod resolve;
mod retirement;
mod segmented;
mod stored_value;

pub use chunk_map::*;
pub use identity_marker::{Marker, MARKER_KEY};
pub use inode::*;
pub use ops::*;
pub use orphan::*;
pub use paging::checked_page;
pub use pending::*;
pub use resolve::*;
pub use retirement::{Unretirable, UnretirableGeneration};
pub use segmented::*;
pub use stored_value::{
    page_under, refused_rows, rows_under, stored_values_at, value_at, values_at, RefusedValue,
    StoredRows, StoredValue,
};

pub(crate) use retirement::{owed_generation, prove_retirable, OwedGeneration};
pub(crate) use stored_value::refusal_of;
use stored_value::refused_without;

/// An inode identifier.
pub type InodeId = u64;

/// The reserved global version-fence counter (ADR-0015). Initialized but not yet
/// enforced as a read fence in M0; per-inode versions carry the commit CAS.
pub const VERSION_KEY: &[u8] = b"meta:version";

/// Key for an inode record: `inode:<id>`.
pub fn inode_key(id: InodeId) -> Vec<u8> {
    format!("inode:{id}").into_bytes()
}

/// Key for a directory entry: `dirent:<parent_id>/<name>`.
pub fn dirent_key(parent: InodeId, name: &str) -> Vec<u8> {
    format!("dirent:{parent}/{name}").into_bytes()
}

/// Key for a pending-chunk ledger entry: `pending:<chunk_id>`.
pub fn pending_key(chunk: ChunkId) -> Vec<u8> {
    format!("pending:{chunk}").into_bytes()
}

/// Key for a **bucket record**: `bucket:<name>` (ADR-0046 decision 1) — disjoint from
/// `inode:`/`dirent:`/`pending:`/`orphan:`. The record is the authority on bucket
/// existence. CreateBucket (#1221) **writes** it, once, under `require_absent`; HeadBucket,
/// ListObjectsV2 (#507), the object verbs (#1223) and multipart Create **read** it, so an absent
/// bucket answers `NoSuchBucket` (or HeadBucket's `404`) rather than an empty listing or a
/// missing key. Every commit made in the bucket pins its exact bytes ([`require_bucket`]), and
/// only DeleteBucket (#1224) removes it, under the bucket's deletion fence
/// ([`bucket_fence_key`]).
pub fn bucket_key(name: &str) -> Vec<u8> {
    format!("bucket:{name}").into_bytes()
}

/// Key for a bucket's **creation identity**: `bucket-creation:<name>` (#1224, ADR-0046 decision
/// 2). The bucket record holds only the name and the creation time, so a bucket deleted and
/// created again in the same millisecond, or across a backward step of the wall clock, writes the
/// very bytes the deleted one held, and a write that pinned the deleted bucket by those bytes
/// alone would land in the new one. This key tells one creation of a name from the next instead:
/// CreateBucket writes it in the commit that writes the record, with a value fresh to that
/// creation (a random token, so it never repeats whatever the clock does), DeleteBucket removes it
/// in the commit that removes the record, and every write pinned to the bucket requires it as read
/// ([`require_bucket`]). Decision 2 puts per-bucket state under keys of its own, so the record
/// keeps its shape.
///
/// The value is opaque: nothing decodes it, and it is only ever compared byte for byte. A bucket
/// record written before this key existed, or planted by a test, has none; a write in such a
/// bucket requires it absent, which is what it was, so that bucket keeps working with no backfill.
///
/// Its prefix is not `bucket:`'s (`bucket-` is not `bucket:`), so ListBuckets' scan of `bucket:`
/// never reads it.
pub fn bucket_creation_key(name: &str) -> Vec<u8> {
    format!("bucket-creation:{name}").into_bytes()
}

/// Key for a bucket's **deletion fence**: `bucket-deleting:<name>`, the key ADR-0046 decision 5
/// names (#1224). DeleteBucket takes it, exclusively, before it judges the bucket empty; while it
/// stands every write pinned to the bucket refuses (each requires it absent, [`require_bucket`]),
/// and only the holder, by its exact bytes ([`BucketFence`]), can remove the bucket or the fence.
/// Its prefix is not `bucket:`'s, so ListBuckets never reads it.
pub fn bucket_fence_key(name: &str) -> Vec<u8> {
    format!("bucket-deleting:{name}").into_bytes()
}

/// Key for a bucket's **fence epoch**: `bucket-fence-epoch:<name>` (#1224). Every take of the
/// bucket's deletion fence ([`bucket_fence::take`]) requires it as read, and nothing else reads
/// it: no write in the bucket names it.
///
/// It exists for a take whose outcome the store cannot report. A distributed store may apply a
/// batch **after** it answered `CommitUnknownResult { may_still_commit: true }`, so a delete that
/// meets that answer cannot settle its take by releasing the fence: a release sent before the
/// take lands finds no fence and loses, and the take then lands with no owner left to release
/// it. The take requires the fence absent, a state every release returns to, so nothing about
/// the fence key alone can stop it. The delete **voids** the take instead
/// ([`bucket_fence::void`]): it writes a fresh value here, and once that commits the take can
/// never land: its precondition names a value this key never holds again while the bucket is
/// that creation, and the take requires that creation too. Only then does the delete read the
/// fence for what is left (`crates/server/src/container_delete.rs`).
///
/// Absent until a delete first voids a take; removed with the record. The value is opaque (a
/// random token, fresh to each void), never decoded, and only ever compared byte for byte. Its
/// prefix is not `bucket:`'s, so ListBuckets never reads it.
pub fn bucket_fence_epoch_key(name: &str) -> Vec<u8> {
    format!("bucket-fence-epoch:{name}").into_bytes()
}

/// The value of a bucket's deletion fence ([`bucket_fence_key`], ADR-0046 decision 5): a token
/// unique to the delete attempt that took it, and when it was taken.
///
/// Encoded as JSON by [`encode`] in field order, `{"token":…,"taken_millis":…}`. A field it does
/// not know, or a missing one, is refused at decode (ADR-0045): a fence that does not decode is
/// an error to the delete that reads it, never a fence of any age. As for [`BucketRecord`], a
/// precondition on the fence names its bytes as read or as written, never [`encode`] of a decoded
/// value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BucketFence {
    /// The delete attempt's own token, so two attempts never write the same bytes and each step
    /// of one precondition on bytes no other attempt holds.
    pub token: String,
    /// When the fence was taken, in milliseconds since the Unix epoch, on the access layer's one
    /// wall clock. The same clock judges its age: a later delete takes over a fence older than
    /// its take-over window (the composition root's `FENCE_TAKEOVER_MILLIS`), so the stamp and
    /// that judgement share one source (ADR-0009, one clock per correctness lifecycle).
    pub taken_millis: u64,
}

/// The value of a [`bucket_key`] record (ADR-0046 decisions 1 and 2): the bucket's name and
/// its creation time, and nothing else. The record is **immutable** — written once by
/// CreateBucket and never rewritten — so a write that preconditions on its exact bytes
/// (`WriteBatch::require`) can never lose that precondition to a change of the record itself.
/// Mutable per-bucket state lives under keys of its own (decision 2).
///
/// Encoded as JSON by [`encode`] in field order, `{"name":…,"created_millis":…}`. A field it
/// does not know is refused at decode (ADR-0045: a structural fault is an error, never a value).
/// Decoding does not pin the bytes: serde accepts the fields in any order and with any
/// whitespace, so only [`encode`]'s own output re-encodes to the bytes it was decoded from. A
/// precondition on the record (`WriteBatch::require`) therefore names the bytes as read from the
/// store, never [`encode`] of the decoded value — a record seeded or restored in another
/// spelling would otherwise fail that precondition on every write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BucketRecord {
    /// The bucket's name: the `<name>` of its [`bucket_key`].
    pub name: String,
    /// When the bucket was created, in milliseconds since the Unix epoch, on the access
    /// layer's wall clock (the clock that stamps an object's publication time, ADR-0047). It
    /// decides nothing: no lease, expiry or GC reads it, so it owns no correctness lifecycle.
    pub created_millis: u64,
}

/// The bucket precondition of ADR-0046 §4 and §5, kept in this one place: `require` on the
/// record's exact bytes as read (`docs/design/adr/0046-bucket-model-real-namespace.md:93-95`),
/// `require` on the creation identity as read ([`bucket_creation_key`]), and `require_absent` on
/// the deletion fence ([`bucket_fence_key`]); for a name that had no bucket when it was read, the
/// record and the creation identity required absent instead. Every commit made in a bucket
/// reaches it: an object PUT's create or overwrite and a DeleteObject's unlink (through
/// [`BucketPin::require`]), the buffered PUT and `write::write_new_object` (the one function both
/// `wyrd put` compositions call), multipart Create's admission and multipart Complete's flip.
///
/// So the commit lands only while the bucket is the very creation the writer read and no delete
/// holds it: a record removed or a creation replaced (even by a record of the same bytes) or a
/// fence taken before the commit makes it lose with [`CommitOutcome::Conflict`] and change
/// nothing. The record is immutable (decision 2), so the bytes a writer read are the bytes it
/// pins. Each clause is in the writer's own commit, never in a read before it: the store checks
/// preconditions against committed state at the commit (`crates/traits/src/lib.rs:1262-1269`),
/// so the property holds whatever happens between the read and the commit.
pub fn require_bucket(batch: WriteBatch, pin: &BucketPin) -> WriteBatch {
    // deferred: #1226 — seeded Tier-0 DST of the bucket precondition
    require_creation(batch, pin).require_absent(bucket_fence_key(&pin.name))
}

/// `batch` requiring the record and the creation identity as `pin` read them (each absent where
/// the read found none), and nothing of the fence: [`require_bucket`]'s first two clauses, and
/// what the fence's own commits ([`bucket_fence`]) carry beside their clause on it.
fn require_creation(batch: WriteBatch, pin: &BucketPin) -> WriteBatch {
    let batch = match &pin.marker {
        Some(marker) => batch.require(bucket_key(&pin.name), marker.clone()),
        None => batch.require_absent(bucket_key(&pin.name)),
    };
    match &pin.creation {
        Some(creation) => batch.require(bucket_creation_key(&pin.name), creation.clone()),
        None => batch.require_absent(bucket_creation_key(&pin.name)),
    }
}

/// A bucket as one read found it: its name, the record's exact bytes, and its creation identity
/// ([`bucket_creation_key`]), both as they stood at **one instant** (one
/// [`MetadataStore::get_many`], ADR-0051), so a pin never holds the record of one creation and the
/// identity of another, even where the two wrote the same record bytes. A write or a removal made
/// in the bucket carries [`require_bucket`] on these in its own commit ([`BucketPin::require`]), so
/// it lands only while the bucket is that creation and no delete holds it (ADR-0046 §4 and §5).
///
/// A pin of a name with **no** bucket ([`BucketPin::read_name`]) holds no record: a commit under
/// it requires the record absent, so it lands only while the name still has no bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketPin {
    name: String,
    marker: Option<Bytes>,
    creation: Option<Bytes>,
}

impl BucketPin {
    /// The record and the creation identity under `keys` ([`Self::keys`]), read at one instant.
    /// Every read that takes a pin takes its bytes from here.
    ///
    /// # Errors
    ///
    /// The store's own error, unchanged: a value it refuses as too large fails the whole read.
    /// Also an error if the store answers other than one entry for each of the two keys, which
    /// cannot be paired with them.
    async fn creation_at(
        store: &impl MetadataStore,
        [record, identity]: &[Vec<u8>; 2],
    ) -> Result<[Option<Bytes>; 2]> {
        let answered = store.get_many(&[record, identity]).await?;
        <[Option<Bytes>; 2]>::try_from(answered).map_err(|answered| {
            format!(
                "get_many answered {} entries for a bucket's record and its creation identity — \
                 refused rather than paired with the wrong keys",
                answered.len()
            )
            .into()
        })
    }

    /// The keys of `name`'s record and of its creation identity, in that order.
    fn keys(name: &str) -> [Vec<u8>; 2] {
        [bucket_key(name), bucket_creation_key(name)]
    }

    /// Read the bucket `name` as a write in it pins it: its pin, or `None` when the bucket has no
    /// record **or a delete holds its fence**. A write refused by a standing fence is refused as a
    /// write into a missing bucket is (ADR-0046 decisions 4 and 5).
    pub async fn read(store: &impl MetadataStore, name: &str) -> Result<Option<Self>> {
        Ok(Self::read_name(store, name)
            .await?
            .filter(|pin| pin.marker.is_some()))
    }

    /// Read the name `name` as a write that may be made outside any bucket pins it: the bucket's
    /// pin when it has a record, as [`read`](Self::read) gives it; a pin that requires the record
    /// absent when it has none, so a write made under it lands only while the name still has no
    /// bucket; and `None` when a delete holds the name's fence.
    ///
    /// The fence is read after the record and the creation identity, by a read of its own: every
    /// commit under the pin requires it absent itself, so it need not be of their instant.
    pub async fn read_name(store: &impl MetadataStore, name: &str) -> Result<Option<Self>> {
        let [marker, creation] = Self::creation_at(store, &Self::keys(name)).await?;
        if value_at(store, &bucket_fence_key(name)).await?.is_some() {
            return Ok(None);
        }
        Ok(Some(Self {
            name: name.to_owned(),
            marker,
            creation,
        }))
    }

    /// Read the bucket `name` as its delete pins it: the record and the creation identity as
    /// read, whatever its fence holds (the delete reads the fence itself). `None` when the bucket
    /// has no record, whatever its creation identity's key holds: where the store refuses that
    /// value as too large and the refusal shows there is no record, the answer is `None` too.
    pub async fn read_held(store: &impl MetadataStore, name: &str) -> Result<Option<Self>> {
        let keys = Self::keys(name);
        let [marker, creation] = match Self::creation_at(store, &keys).await {
            Err(fault) if refused_without(&fault, &keys, &keys[0]) => return Ok(None),
            read => read?,
        };
        Ok(marker.is_some().then(|| Self {
            name: name.to_owned(),
            marker,
            creation,
        }))
    }

    /// Read the bucket again, for a caller that holds this pin and asks only what became of the
    /// bucket: after a commit under the pin lost, say. It reads what
    /// [`read_name`](Self::read_name) reads, but each key by a read of its own: the record, then
    /// the creation identity, then the fence.
    ///
    /// The answer is a judgement, never bytes to require. So the record and the creation identity
    /// need not be of one instant: an identity is unique to one creation, so a record and an
    /// identity read from two creations are never both the ones pinned. And a record or a creation
    /// identity the store refuses to return as too large has a judgement, the same as one that does
    /// not decode: the value is there, and it is not the one pinned, which a read returned. A read
    /// that takes a pin has no bytes to require in that case, and stops with the store's error.
    pub async fn read_again(&self, store: &impl MetadataStore) -> Result<BucketNow> {
        let marker = value_at(store, &bucket_key(&self.name)).await?;
        let creation = value_at(store, &bucket_creation_key(&self.name)).await?;
        if value_at(store, &bucket_fence_key(&self.name))
            .await?
            .is_some()
        {
            return Ok(BucketNow::Held);
        }
        let pinned = |bytes: &Option<Bytes>| bytes.clone().map(StoredValue::Read);
        Ok(
            if marker == pinned(&self.marker) && creation == pinned(&self.creation) {
                BucketNow::Unchanged
            } else if self.marker.is_some() && marker.is_none() {
                BucketNow::Removed
            } else {
                BucketNow::Changed
            },
        )
    }

    /// The bucket's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The record's exact bytes as read: `None` for a name that had no bucket.
    pub fn marker(&self) -> Option<&Bytes> {
        self.marker.as_ref()
    }

    /// `batch` with this bucket's precondition ([`require_bucket`]).
    pub fn require(&self, batch: WriteBatch) -> WriteBatch {
        require_bucket(batch, self)
    }
}

/// What became of a pinned bucket, as a later read finds it ([`BucketPin::read_again`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketNow {
    /// The record and the creation identity are the ones pinned, each absent where the pin holds
    /// none, and no delete holds the bucket: a commit under the pin can still land.
    Unchanged,
    /// The pin holds a record, and the bucket has none now.
    Removed,
    /// A delete holds the bucket's fence.
    Held,
    /// Anything else: the bucket was created again, or was created where the pin holds no record,
    /// or its record or creation identity is damaged.
    Changed,
}

/// The bucket deletion fence's commits (ADR-0046 decision 5, #1224), each built here so the keys
/// they name are the ones [`require_bucket`] requires absent. `fence` is always the exact bytes
/// the holder wrote; no step names a fence it does not hold.
pub mod bucket_fence {
    use super::*;

    /// Take `pin`'s fence, writing `fence`: one commit requiring the record and the creation as
    /// read, the fence epoch as read (`epoch`, absent where the read found none,
    /// [`bucket_fence_epoch_key`]), and the fence either absent (`stale: None`) or still the exact
    /// bytes `stale` that an older attempt left (a take-over). Of two attempts racing for one
    /// fence, one lands and the other loses with `Conflict`; a take-over atomically invalidates
    /// every later step of the attempt that wrote `stale`, since each of those requires `stale`
    /// there. A [`void`] committed after the epoch was read makes the take lose too, however late
    /// the store applies it.
    pub fn take(
        pin: &BucketPin,
        epoch: Option<&Bytes>,
        stale: Option<&Bytes>,
        fence: &Bytes,
    ) -> WriteBatch {
        // deferred: #1226 — seeded Tier-0 DST of the bucket deletion fence
        let batch = require_creation(WriteBatch::new(), pin);
        let batch = match epoch {
            Some(epoch) => batch.require(bucket_fence_epoch_key(&pin.name), epoch.clone()),
            None => batch.require_absent(bucket_fence_epoch_key(&pin.name)),
        };
        let key = bucket_fence_key(&pin.name);
        let batch = match stale {
            Some(stale) => batch.require(key.clone(), stale.clone()),
            None => batch.require_absent(key.clone()),
        };
        batch.put(key, fence.clone())
    }

    /// Remove the bucket under its fence: one commit requiring the fence's exact bytes and the
    /// record and creation as read, deleting the record, the creation identity, the fence and the
    /// fence epoch (whether or not one was read: a void may land at any time before this). Lands
    /// only for the fence's holder; any other answers `Conflict` and removes nothing.
    pub fn remove_bucket(pin: &BucketPin, fence: &Bytes) -> WriteBatch {
        let batch = require_creation(WriteBatch::new(), pin)
            .require(bucket_fence_key(&pin.name), fence.clone())
            .delete(bucket_key(&pin.name));
        let batch = match pin.creation {
            Some(_) => batch.delete(bucket_creation_key(&pin.name)),
            None => batch,
        };
        batch
            .delete(bucket_fence_key(&pin.name))
            .delete(bucket_fence_epoch_key(&pin.name))
    }

    /// Void every take of `pin`'s fence still in flight, by writing `epoch`, a value fresh to
    /// this call, as the fence epoch ([`bucket_fence_epoch_key`]): one commit requiring the
    /// record and the creation as read, as the takes it voids do. It touches no fence, so it
    /// refuses no write and removes no holder's fence.
    ///
    /// `Committed` voids every take that read the epoch before: each requires a value the key
    /// never holds again while the bucket is this creation (the key goes absent only with the
    /// record and the creation identity), and each requires this creation. `Conflict` means the record or the creation identity is no longer the
    /// one read, which voids those takes too: the record is removed only with its creation
    /// identity, and a creation draws a fresh identity, so neither comes back.
    pub fn void(pin: &BucketPin, epoch: &Bytes) -> WriteBatch {
        require_creation(WriteBatch::new(), pin)
            .put(bucket_fence_epoch_key(&pin.name), epoch.clone())
    }

    /// Release the fence, keeping the bucket and re-opening writes: one commit requiring the
    /// fence's exact bytes and deleting it. Lands only for the fence's holder.
    pub fn release(name: &str, fence: &Bytes) -> WriteBatch {
        WriteBatch::new()
            .require(bucket_fence_key(name), fence.clone())
            .delete(bucket_fence_key(name))
    }
}

/// A write refused because a delete holds the bucket its name is in (ADR-0046 decision 5): the
/// bucket's deletion fence stood when the write read it, so nothing was written. A writer outside
/// the S3 surface (`write::write_new_object`) answers it; the S3 writers answer `NoSuchBucket`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketDeleting {
    /// The bucket the write named.
    pub bucket: String,
}

impl fmt::Display for BucketDeleting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the bucket `{}` is being deleted, so nothing was written to it",
            self.bucket
        )
    }
}

impl std::error::Error for BucketDeleting {}

/// The inode every bucket's objects are bound under: the flat `{bucket}/{key}` dirents of
/// ADR-0046 decision 3 sit under the root inode, `0`.
pub const BUCKET_ROOT: InodeId = 0;

/// The bucket a dirent `name` under `parent` is stored in by the flat `{bucket}/{key}` encoding
/// (ADR-0046 decision 3): the segment of `name` before its first `/`, for a name under
/// [`BUCKET_ROOT`]. `None` for a name with no `/` or under another parent, which is in no bucket.
pub fn bucket_of(parent: InodeId, name: &str) -> Option<&str> {
    if parent != BUCKET_ROOT {
        return None;
    }
    name.split_once('/').map(|(bucket, _)| bucket)
}

/// Key prefix for the **orphan ledger** — the reader-safe grace record an orphaning
/// operation (a delete, or a completed reconstruction / rebalance) writes when it
/// strands a fragment, so the custodian **GC** loop reclaims the bytes only once the
/// grace window has elapsed (proposal 0005, "The four custodian loops" / GC,
/// `0005:288-295`; the reader-safe window `0005:291-294`). The value is an
/// [`OrphanMark`]: the logical-millis instant the fragment became orphaned, in one of
/// the three shapes [`decode_orphan_mark`] reads.
pub const ORPHAN_PREFIX: &[u8] = b"orphan:";

/// Key for an orphan-ledger grace record: `orphan:<dserver>:<chunk>:<index>`.
///
/// Defined here beside [`pending_key`] because the orphan ledger is a **metadata-store
/// key protocol shared by both sides of a delete**: the delete path ([`unlink`], and the
/// gateway's `delete_object`) **writes** it, and the custodian GC
/// (`crates/custodian/src/gc.rs`) **reads** it. A single source of truth so a delete's
/// grace record and GC's scan can never key-format-drift — the crash-leak backstop is only
/// real if the record a delete writes is the exact key GC reclaims (issue #364).
pub fn orphan_key(dserver: DServerId, frag: FragmentId) -> Vec<u8> {
    OrphanKey(dserver, frag).to_string().into_bytes()
}

/// The length of [`orphan_key`]`(dserver, frag)`, counted through the same rendering without
/// allocating it: what a removal's budget check charges for an inline mark it has not built
/// (`metadata/retirement.rs`, `inline_fits`).
pub(crate) fn orphan_key_len(dserver: DServerId, frag: FragmentId) -> usize {
    struct Count(usize);
    impl fmt::Write for Count {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            self.0 += s.len();
            Ok(())
        }
    }
    let mut count = Count(0);
    // Infallible: `Count` never errors and `OrphanKey`'s `Display` only forwards to it.
    let _ = fmt::write(&mut count, format_args!("{}", OrphanKey(dserver, frag)));
    count.0
}

/// The one rendering of an orphan-ledger key, shared by [`orphan_key`] and [`orphan_key_len`]
/// so the length a budget check charges can never drift from the key a removal writes.
struct OrphanKey(DServerId, FragmentId);

impl fmt::Display for OrphanKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(dserver, frag) = self;
        write!(f, "orphan:{dserver}:{}:{}", frag.chunk, frag.index)
    }
}

/// Parse an [`orphan_key`] back into its `(dserver, fragment)`, or `None` if `key` is
/// not a well-formed orphan-ledger key. The inverse GC uses to read the ledger.
pub fn parse_orphan_key(key: &[u8]) -> Option<(DServerId, FragmentId)> {
    parse_position(std::str::from_utf8(key).ok()?.strip_prefix("orphan:")?)
}

/// `<dserver>:<chunk>:<index>`, the position an [`orphan_key`] and a [`vacated_key`] name.
fn parse_position(position: &str) -> Option<(DServerId, FragmentId)> {
    let mut parts = position.splitn(3, ':');
    let dserver = parts.next()?.parse().ok()?;
    let chunk = parts.next()?.parse().ok()?;
    let index = parts.next()?.parse().ok()?;
    Some((dserver, FragmentId { chunk, index }))
}

/// Key prefix for the **settlement records** of vacated positions (#1311): one record per position
/// a committed repair or evacuation moved a fragment away from while nobody could read the `orphan:`
/// mark already there, because it does not decode or the store refused to return it, so that the
/// move could not mark the position. The commit that moves the fragment writes the record, and until
/// it is gone the garbage collector deletes nothing at the position.
///
/// Its value is the [`OrphanMark`] that commit would have written there, in the one codec of every
/// mark ([`encode_orphan_mark`]). Settling the record leaves a mark at least as young at the
/// position and deletes the record, in one commit; beside a `reclaiming` mark another writer put
/// there, that waits until the fragment's grace is over, and leaves that mark. A record's
/// **presence** is what holds the fragment, whatever its value: one that does not decode holds it
/// too, and is left for a human.
///
/// The retirement drain leaves the same record at a position its obligation names whose mark nobody
/// can read (#1181), stamped at the drain and naming the obligation; until the drain has read the
/// mark again, the record is a **claim** instead, which says only that the drain is about to
/// (`crates/custodian/src/vacated.rs`).
///
/// Defined here, beside [`ORPHAN_PREFIX`], as part of the same key protocol; the custodian's movers
/// and its retirement drain write it and its garbage collector reads it
/// (`crates/custodian/src/vacated.rs`). No other prefix is a prefix of it, nor it of another, so no
/// scan of a neighbour returns one.
pub const VACATED_PREFIX: &[u8] = b"vacated:";

/// Key for the settlement record of one vacated position: `vacated:<dserver>:<chunk>:<index>`, the
/// position spelled as [`orphan_key`] spells it.
pub fn vacated_key(dserver: DServerId, frag: FragmentId) -> Vec<u8> {
    format!("vacated:{dserver}:{}:{}", frag.chunk, frag.index).into_bytes()
}

/// Parse a [`vacated_key`] back into its `(dserver, fragment)`, or `None` if `key` is not one.
/// Lenient about each number's spelling, as [`parse_orphan_key`] is: a reader that acts on the
/// record checks that [`vacated_key`] spells the position as the very key it read.
pub fn parse_vacated_key(key: &[u8]) -> Option<(DServerId, FragmentId)> {
    parse_position(std::str::from_utf8(key).ok()?.strip_prefix("vacated:")?)
}

/// Key prefix for the **spare** settlement records (#1181): where the retirement drain leaves its
/// record while the one at the position's [`vacated_key`] cannot be read, which no writer replaces
/// (ADR-0045 decision 3). The same record, held to the same rules: while either stands, the garbage
/// collector deletes nothing at the position.
pub const VACATED_SPARE_PREFIX: &[u8] = b"vacated-spare:";

/// Key for a position's spare settlement record: `vacated-spare:<dserver>:<chunk>:<index>`, the
/// position spelled as [`orphan_key`] spells it.
pub fn vacated_spare_key(dserver: DServerId, frag: FragmentId) -> Vec<u8> {
    format!("vacated-spare:{dserver}:{}:{}", frag.chunk, frag.index).into_bytes()
}

/// Parse a [`vacated_spare_key`] back into its `(dserver, fragment)`, or `None` if `key` is not
/// one. Lenient as [`parse_vacated_key`] is, and checked by its reader the same way.
pub fn parse_vacated_spare_key(key: &[u8]) -> Option<(DServerId, FragmentId)> {
    parse_position(
        std::str::from_utf8(key)
            .ok()?
            .strip_prefix("vacated-spare:")?,
    )
}

/// Key prefix for the **desired-state** ledger: one record per D server an operator has asked
/// to drain or decommission (proposal 0005 §"Declarative management hook"). The custodian
/// writes and reads it (`crates/custodian/src/desired_state.rs`); the multipart staging writer
/// reads it too, because every batch that installs an owned `sidx:` entry carries
/// `require_absent` on the key of each server in the placement it records (the drain fence,
/// proposal 0016 `0016:353`, `:659`).
///
/// Defined here, beside [`orphan_key`], for the reason that key is: two crates must spell one
/// key, and core cannot depend on the custodian (ADR-0010). A fence that `require_absent`s a
/// key the drain writer spells differently fences nothing.
pub const DESIRED_DSERVER_PREFIX: &[u8] = b"desired:dserver:";

/// Key for one D server's desired-state record: `desired:dserver:<id>`. The bytes are the ones
/// the custodian has always written, so records already in a store keep their meaning.
pub fn desired_dserver_key(dserver: DServerId) -> Vec<u8> {
    format!("desired:dserver:{dserver}").into_bytes()
}

/// Parse a [`desired_dserver_key`] back into its D-server id, or `None` if `key` is not one.
/// The inverse the custodian's drain listing and the staging writer's drain read share.
pub fn parse_desired_dserver_key(key: &[u8]) -> Option<DServerId> {
    std::str::from_utf8(key)
        .ok()?
        .strip_prefix("desired:dserver:")?
        .parse()
        .ok()
}

/// The most segments one root may name (`0016:2432-2440`).
///
/// Its **budget rule** is `0016:1467`: `max_segref_bytes × MAX_ROOT_SEGMENTS ≤ V / 2` —
/// a worst-case segment table fits [`MAX_ROOT_VALUE_BYTES`], i.e. HALF the value ceiling,
/// not merely inside it. The other half is the reserve the caller's object metadata and
/// any later field addition are spent from, so raising this constant means re-measuring
/// the encoded worst case against [`MAX_ROOT_VALUE_BYTES`]
/// (`crates/core/tests/segmented_map_record.rs` measures exactly that, on
/// `encode(...).len()`, with and without a reserve-filling metadata block).
///
/// A **capacity** guard, enforced where a segment table becomes work — the publication
/// that writes one and the ranged read that would spend it (#649/#653) — and
/// deliberately **not** at decode: rejecting a stored record on a derived capacity
/// constant would turn a durable object unreadable if the constant ever moved
/// (ADR-0045's liberal-on-read boundary). A stored table past this ceiling therefore
/// still decodes, and fails closed only when something tries to resolve it.
///
/// Contrast [`MAX_SEGMENT_INDEX`], which *is* a decode invariant: this constant is a
/// number this deployment chooses, that one is the addressable key space of the stored
/// format itself.
pub const MAX_ROOT_SEGMENTS: usize = 512;

/// The value ceiling every backend inherits: the seam's own constant, so the length this model
/// weighs a record against and the length a store refuses a value past cannot drift apart.
pub use wyrd_traits::MAX_VALUE_BYTES;

/// The byte budget the **segment table and the root's own fields** must fit: half
/// [`MAX_VALUE_BYTES`], the 2× headroom `0016:1467` requires of [`MAX_ROOT_SEGMENTS`]
/// (`max_segref_bytes × MAX_ROOT_SEGMENTS ≤ V / 2`).
///
/// The **other half is a reserve**, and it is spent on things the record shape does not
/// choose: the ADR-0047 object metadata a client supplies (`etag`, `content_type`,
/// `modified` — `content_type` is verbatim from the request header, so its width is the
/// caller's), and whatever field a later revision adds. Sizing the segment table against
/// the *whole* ceiling instead would leave a root that is legal today and unwritable the
/// moment either grows — and a root that cannot be re-written is an object whose
/// placement can never be repaired (every repair is `require(inode, encode(prior)) +
/// put(inode, encode(next))`), so the headroom is a durability property rather than
/// tidiness.
///
/// The split is measured, not asserted in prose: `crates/core/tests/segmented_map_record.rs`
/// encodes a worst-case `MAX_ROOT_SEGMENTS` root and requires (a) the table root inside
/// this budget and (b) that same root carrying object metadata filling the whole reserve
/// still inside [`MAX_VALUE_BYTES`]. A record whose metadata takes it past the ceiling is
/// refused when it is *published*, before anything is written, whichever backend holds the
/// store: the committer of a segmented root weighs it, as every flat commit weighs its record
/// ([`InodeRecord::encoded_for_commit`]), so no object is published that no read returns.
/// Bounding a caller-supplied header belongs to the protocol gateway, not to the record
/// shape. The `const` assertion below keeps the two halves tied if either is edited.
pub const MAX_ROOT_VALUE_BYTES: usize = 50_000;

const _: () = assert!(MAX_ROOT_VALUE_BYTES * 2 <= MAX_VALUE_BYTES);

/// Whether an already-encoded **flat** record crosses the value ceiling every backend
/// inherits ([`MAX_VALUE_BYTES`]): `Some` names the ceiling it crossed (the caller's audit
/// line reports it beside the record's own length), `None` means the write may proceed.
///
/// The check a placement-maintenance write path (reconstruction / rebalance) makes on its
/// own `encode(&next)` **before it writes anything at all**, so a repoint that would not
/// survive on the tightest backend is REFUSED — classified, persisting nothing, and
/// distinguishable by the caller from a lost CAS ([`CommitOutcome::Conflict`]): a lost CAS
/// is worth retrying next pass, this shape never is until something shrinks the record.
/// Without it the write either reaches [`MetadataStore::commit`] as a raw backend `Err`
/// indistinguishable from a transient fault, or — on a store with no native enforcement —
/// commits a record that can then never be read or re-written, and `:333-341` above is what that
/// costs: *a root that cannot be re-written is an object whose placement can never be
/// repaired* (every repair is `require(inode, encode(prior)) + put(inode, encode(next))`).
///
/// Bound by the FULL ceiling ([`MAX_VALUE_BYTES`]), not the [`MAX_ROOT_VALUE_BYTES`] half:
/// that half exists to budget a **segmented** root's segment table against the reserve its
/// object metadata is spent from, and a flat record has no segment table — its whole value
/// *is* the record. The segmented arm of [`repoint_chunk`] weighs its record here too, for
/// the same reason: what it rewrites is one **segment** record, whose whole value is
/// likewise the record and which the resolver reads up to exactly this ceiling
/// (`read_group_range`). A placement move never re-encodes a segmented root, so
/// [`MAX_ROOT_VALUE_BYTES`] bounds only the publication that writes a segment table.
///
/// A record landing EXACTLY on [`MAX_VALUE_BYTES`] is admissible and is **not** refused —
/// the same `>` boundary the resolver's read side refuses a stored row on (`:2493`), so
/// nothing refused here is a record a conforming write could have stored.
pub fn flat_value_ceiling_crossed(encoded: &[u8]) -> Option<usize> {
    (encoded.len() > MAX_VALUE_BYTES).then_some(MAX_VALUE_BYTES)
}

/// Encode a record to its stored bytes. Serialization of these plain structs is
/// infallible.
pub fn encode<T: Serialize>(value: &T) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("metadata record serialization is infallible"))
}

/// Decode a record from stored bytes.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(serde_json::from_slice(bytes)?)
}

#[cfg(test)]
mod tests;

/// The #648 rules `crates/core/tests/segmented_map_record.rs` cannot reach — either
/// because they need a patch-added symbol (`parse_seg_key`, `SegmentRecord`,
/// `MAX_SEGMENT_INDEX`, `ChunkMapError`) or because they assert **which** typed reason
/// refused a record, which the boxed trait error only yields on downcast. That file
/// imports nothing this patch adds, so it can stay an assertion-red on `origin/main`;
/// these live co-located instead, where `C4-ci` runs them.
///
/// Covered here: the two decode invariants the brief names (a wrong-width `seg:` key
/// index; a segment record whose chunk lengths do not sum to its declared span), the
/// key-space bound that is also the format's segment-count maximum, the canonical-epoch
/// key grammar, and the **write-side** guards — no record this build cannot read back or
/// cannot publish completely may reach the store.
#[cfg(test)]
mod segmented_shape_invariants;

/// The `orphan:` value codec ([`OrphanMark`]): each of the three shapes round-trips byte for
/// byte, the legacy shape is exactly what every existing writer spells, and every value outside
/// the encoder's image is refused rather than read. Co-located because the custodian's
/// discriminator (`crates/custodian/tests/gc_reclaim_intent.rs`) names no symbol this codec adds.
#[cfg(test)]
mod orphan_mark_codec;

/// [`repoint_chunk`]: each arm, each pin, the ceiling, and the two addressing helpers.
/// Every test builds the batch and applies it to a real (in-memory redb) store that the
/// test mutates by hand in between, so "nothing written" is a byte comparison of the whole
/// store rather than an assumption about the batch.
#[cfg(test)]
mod placement_move;

/// The overwrite stamp rule (#768) at its home: [`overwrite_modified`]'s values, its refusal
/// surfacing from **both** overwrite commits as the typed [`UnstampedOverwrite`] (never the
/// retriable `Conflict`) with nothing written, the documented order of refusals, and the
/// far-ahead warning that changes nothing it commits. The exact values through both commits
/// and the gateway's PUT paths are pinned end to end by
/// `crates/server/tests/last_modified_monotonic.rs`.
#[cfg(test)]
mod overwrite_modified_rule;

/// The write side of the value ceiling (#1282): every commit of a whole inode record refuses one no
/// store could read back, as the typed [`InodeOverCeiling`] and with nothing written, and one of
/// exactly the ceiling is published, read and deleted. That delete meets no orphan-identity marker,
/// so it marks inline; under a valid one, where the chunk list is too long for one retirement
/// obligation, `crates/custodian/tests/over_ceiling_flat_retirement.rs` drives every removal of
/// such a record to its last fragment (#1180).
#[cfg(test)]
mod inode_ceiling;
