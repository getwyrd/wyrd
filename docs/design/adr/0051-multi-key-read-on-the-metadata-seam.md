---
created: 26.12.2026 11:39
type: adr
status: Proposed
tags:
  - adr
  - metadata
  - traits
  - conformance
---
# 0051. A multi-key read at one read version on the `MetadataStore` seam (`get_many`); no range precondition

## Context

`MetadataStore` is a narrow key/value seam: `get`, `scan`, `scan_page`, and one atomic
`commit` of a `WriteBatch` guarded by single-key preconditions. It is narrow on purpose
(ADR-0008, carried forward by ADR-0042), so that a backend swap is a composition change
(ADR-0010, ADR-0016). Issue #1329
asks whether two additions belong on it: a read of several keys at one read version, and a
precondition that a key range is empty.

What is true whatever we decide:

- **Each `get` is its own read version.** On FoundationDB it is its own transaction, on
  TiKV its own timestamp, on redb its own read transaction. Two keys read by two calls are
  never known to have held together.
- **Callers already need "these keys, at one instant", and build it by hand.** A read by
  name (`resolve_named` in `crates/core/src/metadata/resolve.rs`) reads the dirent, then
  the root its id names, then reads both again to confirm the name still bound that root.
  That is five store calls for a GET of a flat object, counting the bucket check. Where a
  re-read cannot settle it (an empty object's root can come back byte for byte),
  `NamePin::binds` sends a commit that carries two preconditions and writes nothing, and
  reads `Committed` as "both held together". That costs a serialized write transaction on
  redb and two locking reads on TiKV, to learn something a read could answer.
- **Independent point reads run in loops.** The lease guards before a publishing commit
  are one `get` per chunk (`live_lease_guards`), and a listing reads one inode per dirent
  (#1328). Issuing them concurrently (#1334) fixes the latency. It still costs one
  transaction per key and yields no common instant.
- **One caller wants a range precondition.** The inode allocator must not issue an id that
  has an outstanding `retire:bytes:g:<id>:` obligation. It reads that range just before
  its claim commit, because a precondition cannot pin a range (#1249). The cost of the gap
  is a temporary `Conflict` on a later retirement, reachable only after the allocation
  counter has been damaged. No data is lost.
- **The backends differ on ranges, not on multi-key reads.** All three read many keys at
  one version natively: FoundationDB within one transaction, TiKV with `batch_get` on one
  snapshot, redb within one read transaction. A range that conflicts with a concurrent
  insert is different. FoundationDB has it (a read-conflict range) and redb gets it for
  free from its single writer. TiKV has not: it gives snapshot isolation with locks on
  keys only (`get_for_update`, `lock_keys`), so an insert under a range that a transaction
  found empty goes undetected. ADR-0042 keeps TiKV as the ranked fallback, and the shared
  conformance suite runs on it.
- **The seam is implemented about 180 times** in the workspace: three production backends,
  two simulated ones in `crates/dst`, and test doubles. About 80 files read
  `batch.preconditions` directly, and many doubles apply a batch by walking that list.

## Decision

### 1. We will add `get_many`: a read of several keys at one read version

```rust
async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>>;
```

The contract, as numbered clauses for the conformance suite:

1. **Positional.** The answer has one entry per key asked, in the order asked. A key asked
   twice is answered twice, identically. An empty request answers an empty `Vec`.
2. **One cut.** Every entry reflects the same instant of committed state, and that instant
   is no earlier than the call's start: nothing committed before the call is missed
   (contract clause 4 of the trait). A batch that writes several of the keys is seen
   whole or not at all.
3. **Bounded, never truncated.** A request for more than `GET_MANY_CAP` keys fails with a
   typed error. It is not clamped: a clamped answer would silently leave keys out.
   `GET_MANY_CAP` is 1,000, one S3 listing page. A caller with more keys sends several
   requests and gets one cut per request, not one across them.
4. **Value ceiling.** A value over `MAX_VALUE_BYTES` fails the call with
   `ValueCeilingExceeded`, as a scan does: `oversized` names each such key, `admissible`
   carries the rows of the other keys that are present, and `next` is `None`.
5. **Whole or `Err`.** A retryable store error restarts the whole read at a fresh version,
   inside the backend's existing attempt budget and deadline. Entries from two versions
   are never mixed, and no partial answer is returned.
6. **A read, not a guard.** `get_many` registers nothing for conflict detection. A caller
   that acts on what it read still guards its batch with preconditions; correctness stays
   with the in-commit re-check (contract clause 2).

**It is a required method with no default body**, as `scan_page` is. A default that loops
over `get` compiles everywhere and breaks clause 2, and a single-threaded test cannot
reliably catch that. Test doubles that need only *a* body call a `wyrd-testkit` helper
that loops over the double's own `get`, so a double that injects a race at `get` keeps
injecting it. The production backends take `wyrd-testkit` as a dev-dependency only, so
they cannot name the helper.

How each backend meets it:

| Backend | Mechanism |
|---|---|
| FoundationDB | One transaction: all `get`s issued together and awaited together, so one read version and one round of requests. |
| TiKV | One snapshot at one timestamp, `batch_get`; the pairs it returns are mapped back to positions, absent keys to `None`. |
| redb | One read transaction. |
| Simulated FoundationDB and TiKV | The network hop a `get` takes, once, then every key read under the model's one lock, with the same in-flight settling a `get` does. |

### 2. We will not add a range precondition

The seam keeps single-key preconditions. Three reasons:

- **TiKV cannot implement it.** A clause one of the shipped backends cannot meet either
  removes that backend from the conformance suite or splits callers into two code paths.
  ADR-0042 retained TiKV as the fallback so that falling back is a decision already
  reasoned. Emulating a range lock inside the TiKV backend would need a guard key that
  every writer under the range also takes, and TiKV's locks are exclusive, so that guard
  would serialize those writers.
- **One consumer, and a minor one.** #1249 is the only caller, and its cost is a temporary
  refusal after counter damage. DeleteBucket's emptiness check looks like a second, but it
  is not: ADR-0046 settled it with a deletion fence, and a bucket is empty only when no
  `Open` or `Completing` upload session exists in it, which is a condition on values, not
  on a key range.
- **The change is wide.** `Precondition` would have to become an enum, touching about 80
  files, or gain a sibling list that every hand-rolled `commit` in a test double would
  ignore without failing.

#1249 is therefore closed in the metadata model, or accepted as documented. The model
route is a guard on one key: retirement installs and the allocator's claim meet on a
per-id key that the claim can `require_absent`. That is a persisted-format change, which
ADR-0050 (Proposed) governs, and it belongs to #1249, not to this ADR.

**What reopens this:** a consumer whose only alternative is a hot guard key on a busy
prefix (an atomic "directory is empty" for a POSIX gateway is the likely one), or a
superseding decision that TiKV is no longer a conformance target. If reopened, the shape
is `WriteBatch::require_prefix_absent(prefix)`, with `Precondition` as an enum so that
every implementation must handle it; FoundationDB reads one key of the range non-snapshot
inside the commit transaction, and redb checks the range inside its write transaction.

## Alternatives considered

- **Concurrent single `get`s and nothing else (#1334).** Worth doing wherever keys are
  independent, and it needs no seam change. It gives no common instant, so the
  confirmation reads and `NamePin::binds` stay, and it costs one transaction per key.
- **A read view:** a handle whose `get`, `scan` and `scan_page` all read at one version.
  It is more general, because reads that depend on each other (dirent, then root, then
  segments) would share one instant and the name-binding confirmation would disappear.
  Rejected for now. A view has a lifetime that must be bounded (FoundationDB ends a
  transaction after five seconds), it is a second trait across the same 180
  implementations, and the simulated stores would have to keep versions. `get_many`
  removes most of the same store calls and does not rule a view out later.
- **Interactive read-write transactions.** Rejected. They would move conflict handling,
  retries and unknown-result commits out of the one commit point into every caller.
- **Keep precondition-only commits as the multi-key check.** The status quo for
  `NamePin::binds`. It checks bytes the caller already holds; it cannot read. It is a
  write transaction on redb and takes locks on TiKV.
- **Point keys and a range page in one call.** It would put a segmented map's root and its
  segment range in one cut. Deferred: the existing rule (the root moves first, and one
  re-read settles it) already covers that case, and `get_many` shortens the re-read.

## Consequences

**Store calls saved,** counted from the code and not measured:

| Caller | Today | With `get_many` |
|---|---|---|
| GET or HEAD by name, flat map | bucket, dirent, root, then two confirming reads (or one precondition-only commit for an empty object) | `[bucket, dirent]`, then `[dirent, root]`: two calls, and the second is the confirmation |
| The same, segmented map | the above, plus the range pages and a root re-read | the range pages, then one `[dirent, root]` call that serves as both re-reads |
| Lease guards before a publishing commit | one `get` per chunk | one call per 1,000 chunks |
| ListObjects page (#1328) | one `get` per dirent | one call per page |
| `NamePin::binds` | a commit that writes nothing | a read |

A read by name also gets simpler, not only shorter. Dirent and root seen at one instant
need no argument about whether a root's bytes can come back, so the separate path for
empty objects goes away.

**Work this creates,** each its own issue and pull request:

1. The method, the testkit helper, and a body in every implementation. Mechanical, but it
   touches about 180 `impl` blocks, as `scan_page` did.
2. Conformance clauses for the six points above, run on every backend and both simulated
   stores, with a deliberately wrong store for each clause in
   `crates/metadata-conformance/tests/` that shows the clause can fail. The one-cut clause
   moves a token between two keys in one batch while a reader calls `get_many`; the reader
   must see the token at exactly one key. On redb that passes trivially, as the scan-cut
   clause does. Its weight is on the simulated stores and the live clusters.
3. Callers move one at a time: the name resolver, the lease guards, the listing. Each
   move that changes a read's interleaving needs seeded DST coverage.
4. The trait's contract prose gains the clauses, and the living architecture overview
   changes with the code, not with this ADR.

**What it commits us to.** Every future backend must read many keys at one version. redb
and the three finalists of ADR-0042 all can. Removing the method later is as mechanical as
adding it.

**What stays as it is.** The commit point is still the only place a race is decided. TiKV
remains a full conformance target. The deletion fence of ADR-0046 is untouched.

**What stays open elsewhere.** #1249 keeps its gap until the model closes it, and the
`// deferred: #1249` marker in the allocator stays until then.
