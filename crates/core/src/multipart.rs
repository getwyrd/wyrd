//! The **multipart commit protocol**'s key space and the validated identity types it is
//! spelled in (proposal 0016,
//! `docs/design/proposals/draft/0016-multipart-commit-protocol.md`).
//!
//! This is slices 1–3 of 3 of issue #654's own re-split (itself slice 1 of 7 of #636). This
//! file is deliberately **pure**: no [`wyrd_traits::MetadataStore`] call, no `WriteBatch`, no
//! `async fn`. The protocol's store round trips live beside it, in child modules, and use only
//! what this file defines: [`create`], `CreateMultipartUpload`'s admission and session creation
//! (#894), [`abort`], `AbortMultipartUpload`'s teardown fence and the one builder of that
//! fence's batch (#895), [`complete`], `CompleteMultipartUpload`: the fence, the validation
//! against the frozen part set, and the release of a rejected request's fence (#1007), then the
//! flat publication and its root flip (#1008), [`stage`], `UploadPart`'s staging half: the slot
//! reserve and the owned intent
//! per chunk (#932), and [`commit`], `UploadPart`'s commit half: the part commit and its
//! live-session compensation (#1027), and the classification of either one answered `Conflict`
//! (#1028). After this file a reader can name every key the protocol
//! will ever write (`0016` §1, `:333-527`), parse it back, **and decode the record values that
//! key space names** — the `mpuctl` singleton ([`AdmissionRecord`], its [`Budget`] profile and
//! the two derivations that profile establishes, `0016:348`, `:1469-1470`), the `mpufence`
//! singleton ([`FenceGeneration`], the restore-fence generation of `0016:723-728`), the
//! in-flight lifecycle records ([`SessionRecord`], [`SlotRecord`], [`PartRecord`],
//! [`PartSummary`]), and the two whose identity lives partly in their **key**: the retirement
//! obligation ([`RetirePayload`]) and the owned staging entry ([`OwnedEntry`] — `sidx:`'s
//! [`crate::metadata::PendingEntry`] with its two ownership fields, its planned placement a
//! [`StagedPlacement`]). It also **answers** the protocol's verbs, in one typed vocabulary every
//! later slice uses (issue #693): decision 3's verb × state table as total pure functions
//! ([`answer`], `0016:894-1037`), the object's identity ([`multipart_etag`] — the composition
//! ADR-0047 deferred, `0016:3064-3070`), and the request identity a `Completed` tombstone
//! answers a retry on ([`complete_fingerprint`], `0016:898-908`).
//!
//! It also carries the protocol's **numbers** (issue #655, slice 2 of 7 of #636; section 14):
//! every knob `0016`'s table settles a range for, valued as a named constant with its
//! derivation, and [`knob_clamps_hold`], which checks a whole [`KnobSet`] against that table —
//! the profile half of it through [`Budget`]'s own rules and derivations, so the ledger and the
//! configuration can never disagree about what a number means.
//!
//! There is **no** `encode_record`/`decode_record` envelope, and this header's earlier forward
//! reference to one is withdrawn: `0016` §1 gives every value a **key-determined** shape
//! (`:333-356`) and a stored value carries no type tag, so a per-record arm would have nothing
//! to dispatch on. Each record type instead validates inside its own `Deserialize` over the
//! store-wide codec [`crate::metadata::encode`] / [`crate::metadata::decode`] — the shape
//! [`AdmissionRecord`] lands here and every later child repeats.
//!
//! **Two records break that shape, deliberately.** Most of the retirement obligation's rules
//! are relations against its own **key**, so it takes the key as a decoder parameter
//! ([`decode_retire_obligation`]) and carries **no** `Deserialize` at all — a decode that cannot
//! see the key cannot validate against it, and a payload obtained that way would be exactly the
//! value ADR-0045 decision 1 forbids. That is also the second reason a value-only dispatching
//! envelope could not have served this key space.
//!
//! The owned staging entry takes its key too ([`decode_owned_entry`]): its `owner` must be the
//! upload id the key names, and its shape must be the one its namespace holds. Its value *is*
//! the shared `pending:` record, which keeps a shape-level `Deserialize` — live `pending:`
//! readers and a stored corpus depend on it — so the namespace rule is carried by **one decode
//! entry point per namespace** instead: [`decode_owned_entry`] refuses an ordinary lease under
//! `sidx:`, and [`crate::metadata::decode_pending_entry`], which every `pending:` reader goes
//! through, refuses an owned entry under `pending:` — the rule the `pending:` writers also apply
//! to what they store.
//!
//! # The keyed classes (`0016` §1, `:333-527`)
//!
//! | Key | What it addresses |
//! |---|---|
//! | `mpuctl` | the fleet **admission ledger** singleton — no id, no parser |
//! | `mpufence` | the **restore-fence generation** singleton ([`FenceGeneration`]) — no id, no parser |
//! | `mpu:<id>` | one **session** |
//! | `slot:<id>:<k>` | one **in-flight part slot**; the key space *is* the per-session cap |
//! | `part:<id>:<n>` | a **committed part** |
//! | `psum:<id>:<n>` | that part's **summary** |
//! | `sidx:<id>:<n>:<chunk>` | one **owned staging entry** ([`OwnedEntry`], stored as a [`crate::metadata::PendingEntry`] carrying `owner`/`staged`), under a prefix disjoint from `pending:` (`0016:475-491`) |
//! | `retire:bytes:<token>` | a **retirement obligation** ([`RetirePayload`]): orphan-mark bytes, then delete the naming records |
//! | `retire:records:<token>` | records to delete whose bytes something else protects (the same payload, records mode) |
//!
//! Every prefix here is disjoint from every other and from the pre-existing `inode:` /
//! `dirent:` / `pending:` / `bucket:` / `orphan:` (`metadata.rs:30-70`), `seg:` / `seggrp:`
//! (`metadata.rs:293-300`), `vacated:` ([`crate::metadata::VACATED_PREFIX`]), `vacated-spare:`
//! ([`crate::metadata::VACATED_SPARE_PREFIX`]) and `desired:dserver:`
//! ([`crate::metadata::DESIRED_DSERVER_PREFIX`]),
//! and none is a prefix of another, so no `scan` returns a neighbour's records
//! (`0016:333-356`; ADR-0046 decision 1, disjoint first-class records under a disjoint
//! prefix — never an encoding smuggled into an existing namespace).
//!
//! # Structural validity is a type, not a convention (ADR-0045)
//!
//! Every component a key is built from arrives here as a **validated type** —
//! [`UploadId`], [`AttemptId`], [`PartNumber`], [`SlotIndex`], [`Digest`] — mirroring
//! [`crate::metadata::SegmentNonce`], whose doc records why (`metadata.rs:714-733`):
//! parsing the rule into the type is what makes an unvalidated value *unrepresentable*
//! rather than merely unlikely (ADR-0045, parse-don't-validate). Two consequences this
//! module leans on:
//!
//! * every key constructor is **total and infallible** — it cannot mint a key its own
//!   parser would reject, the property `seg_key` states at `metadata.rs:1219-1233`;
//! * `parse(key(x)) == x` for every keyed class, and a **non-canonical** spelling of the
//!   same record (`slot:<id>:7`, `slot:<id>:0000007`, `slot:<id>:+7`) parses as **no**
//!   record at all. Two spellings of one record would defeat a `require_absent` guard and
//!   hide a record from a bounded range scan — residue nothing enumerates and therefore
//!   nothing reclaims (**C-1**, `docs/principles.md` §5 C-1, the form
//!   `metadata.rs:724` cites it in).
//!
//! Structural validity is checked **at decode**, never by convention at a call site
//! (`0016:390-414`).
//!
//! # What writes these records — and the living-architecture doc says exactly that
//!
//! This file is the key **grammar** plus the record **shapes**: it makes no store call. Its
//! writer-side API is the post-restore fence's two teardowns ([`SessionRecord::open_teardown`],
//! #841, and [`SessionRecord::completing_teardown`], #842), the generation record that pass
//! keeps ([`FenceGeneration`], #810), one creation route each for a fresh session and for
//! the admission ledger, which [`create::create_session`] commits (#894), the part
//! commit's part record, the summary derived from it, and its per-part `{chunks}` obligation,
//! which [`commit::commit_part`] commits (#1027), and the root flip's `Completed` session and
//! its three obligation rows, which [`complete::complete_upload`] commits (#1008). So Create
//! now writes `mpuctl`, `mpu:` and `seggrp:`, and Abort ([`abort::abort_session`], #895) writes
//! `mpu:` and `retire:bytes:` through the one fence batch builder the restore fence also commits
//! ([`abort::fence_batch`]); neither has a production caller until the S3 verbs are wired
//! (#668). Staging ([`stage::stage_part`], #932) writes `slot:` and `sidx:`, and the part
//! commit ([`commit::commit_part`], #1027) writes `part:`, `psum:` and a per-part
//! `retire:bytes:` `{chunks}` obligation, releasing the slot and deleting the owned entries in
//! the same batch; the S3 `UploadPart` verb calls both, through [`commit::upload_part`] (#1194).
//! The Complete fence
//! ([`complete::fence_complete`], #1007) writes `mpu:` only: the fence and, for a rejected
//! request, its release. The Complete verb ([`complete::complete_upload`], #1008) adds the flat
//! root flip: the session at `Completed`, the inode and dirent through
//! [`crate::staged_publication`], and the flip's `retire:records:` and `retire:bytes:`
//! obligations, in one batch. Past one flat map it first writes the attempt's `seg:` records,
//! moving the session's segment cursor in each batch, and a release once one landed installs
//! that attempt's `retire:records:` `{seg}` obligation (#1009). Neither has a production caller
//! until the S3 verb is wired (#670); the recovery from an unknown commit outcome (#1010) only
//! re-sends those batches. Sizing the flip's part sets against the value ceiling (#1011) adds no
//! writer either: a set too large is a rejection, answered before the fence or through the
//! fence's release. Every other first writer is a store round trip still to land (#659).
//! An earlier revision of this header deferred the living-architecture update to "the slice
//! that first *persists* one"; that clause is **withdrawn**, because it is not what the doc or
//! the convention ended up saying. The living architecture doc describes the system **as it
//! is** (`docs/design/README.md:28`), and a persisted record *definition* is part of that
//! system the moment it is merged — `AGENTS.md:154-158` makes updating it in the same PR a
//! merge requirement, not a follow-up. Its metadata model
//! (`docs/design/architecture/05-building-block-view.md:206`) therefore records these
//! record **types**, says which of them Create and Abort now write, and lists the answer table
//! and the multipart ETag and Complete fingerprint a `Completed` session stores; it defers the
//! rest of the *protocol* — the other fenced transitions, staged publication and the retirement
//! drain — to the proposal, whose §1 (`0016:333-356`) stays the normative description of this
//! key space.
//!
//! One type here does reach a live path: the owned entry's value is the shared
//! [`crate::metadata::PendingEntry`], which every streaming write already puts under
//! `pending:`. Its two ownership fields are additive and omitted when absent, so every
//! `pending:` record written today decodes and re-encodes byte-identically. What changes on that
//! path is the namespace rule, applied in both directions: the `pending:` readers refuse an owned
//! or torn value rather than read it as an ordinary lease, and the two `pending:` writers refuse
//! to store one. An expiry sweep that meets such a value skips it, reclaiming nothing on it, and
//! goes on with the rest — `write::sweep_expired_leases` then reports each skipped key in its
//! error, and GC's expired-lease input names each on its audit seam. Neither runs by default in a
//! deployment: the first has no production caller, and GC reads `pending:` only when an operator
//! arms that input (`--gc-expired-pending`), so until then such a value simply stays in place.

use std::cmp::Ordering;
use std::fmt;
use std::num::NonZeroU64;

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
// `sha2::Digest` is the trait `Sha256::new`/`update`/`finalize` come from (the peer usage,
// `crates/gateway-s3/src/crypto.rs:21`); imported anonymously so it never shadows this
// module's own `Digest`, the SHA-256 *value* type (ADR-0047).
use sha2::{Digest as _, Sha256};
use wyrd_traits::{ChunkId, DServerId, SCAN_CAP};

use crate::erasure;
use crate::metadata::{
    self, ChunkRef, EcScheme, InodeId, SegmentGroup, SegmentNonce, MAX_ROOT_SEGMENTS,
    MAX_ROOT_VALUE_BYTES, MAX_VALUE_BYTES,
};

pub mod abort;
pub mod commit;
pub mod complete;
pub mod create;
pub mod expire;
pub mod stage;

mod admission;
mod answers;
mod error;
mod fence;
mod keys;
mod knobs;
mod owned;
mod part;
mod retire;
mod session;
mod slot;

pub use admission::*;
pub use answers::*;
pub use error::*;
pub use fence::*;
pub use keys::*;
pub use knobs::*;
pub use owned::*;
pub use part::*;
pub use retire::*;
pub use session::*;
pub use slot::*;
