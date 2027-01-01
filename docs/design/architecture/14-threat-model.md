---
created: 22.06.2026 18:45
type: architecture
status: living
tags:
  - architecture
  - security
  - threat-model
---
# 14. Threat model

A living, adversarial view of the storage system: what is worth attacking, where the
trust boundaries are, who the adversaries are, and which attacks a distributed file store
must withstand — each mapped to the decision that mitigates it. The trust framing follows
single-provider, closed federation (section 8.5, ADR-0005); this chapter is the model
itself. **STRIDE** classifies (section 14.4); the reader and abuse-case tests are the
verification rubric, run under the deterministic-simulation harness (ADR-0009, section 13).
It is **v0/evolving** and hardens as surfaces are built — a threat model is never "complete",
and most of Wyrd's attack surface (the network and the multi-tenant boundary) does not exist
in code until M2.

## 14.1 Assets

| Asset | Why it matters |
|-------|----------------|
| Bulk chunk data / fragments (D servers) | Confidentiality + integrity of the stored bytes; ciphertext-only when encrypted, integrity-checksummed (crc32c) so corruption is detectable without the key (ADR-0019, ADR-0021). |
| Tenant keys (KEKs / DEKs) | Decrypt everything under a tenant if stolen; held in an external KMS behind the `KeyService` trait, never persisted unwrapped, per-tenant separation bounds blast radius (ADR-0021). |
| Metadata / namespace (inodes, dirents, chunk maps, ACLs) | Tamper to lose / resurrect files or orphan chunks; the global namespace (L2) is linearizable, zonal metadata (L4) consensus-replicated (ADR-0020, ADR-0008). |
| The commit point (the `meta:version` counter) | The single linearization authority; tamper for torn state or a lost write (ADR-0015). |
| Coordination state — leases, fencing tokens (L5) | Leases gate GC reclamation; fencing tokens gate the single-active custodian; tamper for split-brain or premature deletion (ADR-0006, ADR-0007). |
| The audit / event log | Tamper to hide a deletion, placement, or admission; append-only, the provider's compliance (GDPR-deletion) proof (section 8.3). |
| Service identities (internal mTLS certs) | Impersonate a component on the internal fabric; the certificate *is* the identity (ADR-0005, ADR-0025). |
| External access credentials (OIDC tokens, S3 access keys) | Impersonate an external principal at the gateway (section 8.5). |

## 14.2 Trust boundaries

Boundaries from least- to most-trusted. The shape follows the dumb-storage / thick-client /
centralized-policy split (sections 3, 5, 8.5).

- **Internet** — external clients (SDK, S3, WebDAV callers), relying applications. Untrusted.
- **Access layer / gateway (L1)** — the authentication *and* authorization boundary: it
  resolves the caller, fetches the version-fenced ACL, and enforces quota / rate *before*
  issuing any storage operation. Nothing below L1 re-authenticates the external principal
  (section 8.5).
- **D servers (the dumb storage tier)** — the **least-trusted internal data tier**:
  tenant-oblivious, holding only opaque (ciphertext, when encryption is on) fragments and
  their checksums, addressed by chunk id. They may run on less-trusted storage hardware
  (ADR-0021).
- **Zonal metadata + coordination (L4 / L5)** — the commit authority and the lease/fencing
  store; network-isolated to the zone's control components, fronted by the mTLS fabric
  (section 8.5).
- **Global namespace / control plane (L2)** — the **most-trusted** tier: the linearizable
  namespace, placement, zone registry, and the authoritative ACLs (ADR-0020).
- **Custodian (L4)** — the single-active, fenced maintenance plane; it holds the GC *delete*
  authority, so it is a high-consequence component (ADR-0011).
- **KMS / `KeyService`** — the key-custody boundary; it holds KEKs and never sees plaintext
  data (ADR-0021).
- **Admin / management plane** — the operator surface (ADR-0013).
- **Tenant isolation** — a cross-cutting boundary: no cross-tenant read or traversal on any
  path (section 8.8, ADR-0022).

**D-server-compromise blast radius (a stated property).** An attacker who fully compromises
a D server gains **only ciphertext fragments and their checksums** — no keys (KMS-held), no
metadata or namespace, no ACLs. They **cannot** forge a commit (the commit point is the
metadata store's, fenced by version), and they **cannot** cause durability loss of a chunk
they do not hold (its *k+m* fragments are placed across distinct failure domains, so any *k*
survivors reconstruct it). They **can** deny service for the fragments they hold, or return
a *stale / corrupted* fragment — which is caught on read by the crc32c payload checksum and
by the scrubber, then reconstructed from survivors. This bounded blast radius is the security
payoff of the dumb-D-server / thick-client split (section 8.5, ADR-0019, ADR-0021) and is the
storage analog of an edge-cache compromise: a less-trusted tier holds no secret worth stealing.

## 14.3 Adversaries

Anonymous internet attacker · malicious or compromised external client (S3 / SDK / WebDAV) ·
malicious or compromised tenant administrator · a co-tenant (isolation breach) · network MITM
on the internal fabric · a compromised D server (less-trusted storage hardware) · a compromised
custodian or coordination node · malicious insider / operator · supply-chain attacker · a
non-Rust thick-client re-implementer that writes corrupt or non-atomic data (a *correctness*
adversary, section 8.6).

## 14.4 STRIDE, per boundary

| | D server (storage tier) | Gateway (L1) | Metadata · coordination · custodian (core) |
|---|---|---|---|
| **Spoofing** | mTLS service identity, no plaintext fallback (ADR-0025) | external principal auth: OIDC / S3 SigV4 / mTLS (section 8.5) | mTLS + fencing-token identity (ADR-0006) |
| **Tampering** | crc32c checksums + chunk-id binding; EC reconstruction (ADR-0019) | request authorized before any storage op | the commit point + append-only audit log (ADR-0015, section 8.3) |
| **Repudiation** | — | per-request audit at admission | the event stream is the audit truth (section 8.3) |
| **Information disclosure** | ciphertext-only at rest (ADR-0021) | ACL-gated reads, version-fenced. **Accepted disclosure:** every response the S3 gateway service produces — the pre-auth `403` included — carries `Server: wyrd/<build identity>`, so an unauthenticated caller learns the exact build. For a release that is the version `cargo xtask dist` wrote to the tarball's `VERSION` (`0.1.0` on a tag, `0.1.0+git.3.abc12de` past one), which also carries a `dirty` marker — `0.1.0+git.dirty`, `0.1.0+git.3.abc12de.dirty` — when the release was cut from a modified tree, so that fact is disclosed too; a hand-built binary names the commit it was built on and says nothing about edits on top of it. Intended: it keys version-specific client behaviour and bug reports to the build (proposal 0017 §3). An operator who must not disclose it rewrites or strips `Server` at a fronting proxy; there is no knob in the gateway. Responses hyper answers before the service runs (a malformed request line, an oversized header section) carry no `Server` | envelope encryption; tenant partition (ADR-0020, ADR-0022) |
| **Denial of service** | scrub + reconstruct around a lost/slow D server | **the write-path DoS target** → admission quota + rate (section 8.9) | per-tenant op-rate fairness; nothing data-proportional in L5 (ADR-0006) |
| **Elevation of privilege** | none (no secrets, tenant-oblivious) | stale-ACL defeat → linearizable, version-fenced ACLs (section 8.1) | premature GC / split-brain → reader-safe grace + fencing (custodian) |

## 14.5 The storage attack catalog

Each defended attack maps to the decision that owns it.

| Attack | Mitigation | Owned by |
|--------|-----------|----------|
| Malformed / malicious fragment parse (overrun, integer overflow, oversized payload-length) | header checksum verified *before* any field is acted on; every read bounds-checked; reserved flags and unknown code points rejected; `#![forbid(unsafe_code)]`; continuously fuzzed | ADR-0019, section 13 |
| Silent bit rot / fragment corruption | crc32c header + payload checksums verified on read; scrubber detects within scrub-cycle P; reconstruct from *k* survivors | ADR-0019, section 8.2 (Q2) |
| Tampered-fragment substitution by a compromised D server | payload checksum over the *stored* bytes + chunk-id binding; EC reconstruction from *k* honest survivors | ADR-0019 |
| Torn write / half-commit observable | one linearizable commit point; pending-chunk ledger makes a failed write's chunks collectable, never half-visible; one exception leaks storage and loses no data: a fragment that lands after the GC pass that retires its chunk's expired lease has listed the chunk's fragments is kept with no record naming it (§14.9, #1225) | ADR-0015 (Q3) |
| Premature GC of a still-referenced fragment (silent data loss) | reader-safe grace window; lease-expiry + orphan-ledger discipline; the "never reclaim a referenced fragment" invariant asserted under DST | custodian, ADR-0011 (Q3) |
| Clock skew extends a lease or breaks GC timing | bounded skew tolerance + authenticated time source + implausible-clock fail-closed / drain | ADR-0024 |
| Split-brain custodian / two active maintainers | leadership fencing token; single-active reconciliation; a stale term is fenced | ADR-0006, ADR-0007 |
| Read against a stale / just-revoked ACL | ACLs live in the globally linearizable namespace (L2) and are version-fenced at the gateway before the op | section 8.1, 8.5; ADR-0015 |
| Cross-tenant read / traversal | four boundaries — namespace partition + envelope crypto + quota + rate (defense-in-depth) | ADR-0022, ADR-0020, ADR-0021 |
| A name's id issued again under a read or write of that name (a GET or HEAD answering another object's bytes, size or ETag; an overwrite landing on another object; an error about another object reported under the name) | every name-addressed read takes its generation from one lookup that restarts from the name and answers only for a root the name bound at one instant: it reads the name's entry, then the entry and the root together in one `get_many` (one read version, ADR-0051, #1346), and a segmented map, which is read after that, is confirmed by the same read once more; an overwrite requires the name's entry, as read, in its own commit; a GET, HEAD or PUT reports an error or refusal about what the id held only if it was read together with the name's entry or that read is repeated and still shows the name binding it, otherwise the read restarts and the PUT loses as a conflict, and a check that cannot be made reports its own failure; no lookup spends a commit; not yet covered: the object listing (#1244), and the errors DELETE and CompleteMultipartUpload raise about the record at the name's id (their commits do require the name's entry) | section 6.2, step 2 (#1246) |
| Stolen disk / compromised D server reads data | ciphertext-only at rest; per-tenant envelope encryption; key never leaves the KMS | ADR-0021 |
| Tenant-key (KEK) compromise | per-tenant key separation bounds blast radius; rotation is re-wrap; crypto-erase; KMS custody behind `KeyService` | ADR-0021 |
| Internal service spoofing / MITM on the fabric | mTLS under the provider CA; certificate-as-identity; least authority per component; **no plaintext fallback** | ADR-0005, ADR-0025 |
| External-principal impersonation | OIDC / OAuth2 bearer, S3 SigV4, OIDC + mTLS for management — all at the gateway | section 8.5 |
| Write-path DoS / resource exhaustion | admission control: quota + rate + failure-domain room, all fail-closed | section 8.9, ADR-0022 |
| One oversized metadata value, corrupt or hostile, copied whole into the heap of every reader that meets its row | no read of the metadata store returns a value past 100,000 bytes, on any backend: `get`, `scan` and `scan_page` refuse it with a typed error that names the row and carries the healthy rows beside it, and for a page its cursor, so a reader treats the row as one damaged record; no commit writes an object's own record past that length, so a client cannot plant one with a long `Content-Type` and so stop its bucket's listing and GC; a `scan_page` page is bounded in bytes as well, ending with its cursor before the row that would take it past 4 MiB, so many values just under the ceiling cannot make one page large; not bounded: what a store reads before it can see a value's length, and the total size of a `scan`, which its row cap alone bounds | #674, no ADR yet; section 5 |
| A compromised D server that holds the custodian in one fragment listing, by answering "more" for ever | the client refuses a piece that does not move past its cursor or holds more ids than it asked for, and ends every listing at a five-minute budget, as an error with none of the ids; not bounded: the memory the listing takes until then (section 14.8) | #1327, no ADR; section 5.2 (L4) |
| One S3 listing request that holds the gateway and the metadata store for as long as a run of names with no published object lasts, or for the two store calls each of 1,000 large common prefixes takes | a listing page reads at most 1,000 names at a time and holds only those, and one not settled in 60 seconds is an error, never a short page; not bounded: how many such requests a client sends, and a run too long to step over in that time hides the keys after it from a listing that has to cross it (a page of too many large prefixes is asked for again with a smaller `max-keys`) | #1328, no ADR; section 5 |
| Treating coordination (etcd, L5) as a database | architectural rule: nothing data-proportional in L5; sized in kilobytes | section 11 (risks), ADR-0006 |
| Supply-chain compromise | permissive-only dependency criteria; `cargo-deny` advisory + license wall; `cargo-machete`; DCO | ADR-0008 |
| Prompt injection through issue text into the triage bot (mislabel, abusive comment, spend) | the model gets no tools and no token; its answer is validated against the label sets and the priority computed by code; reasons that echo the issue, a single identifier-like token included, are withheld and markup neutralised; the work is split into two jobs: `classify` runs the model with `contents: read`, `issues: read` and `id-token: write` and only writes a plan artifact, and `apply` holds `contents: read` and `issues: write`, runs no model, checks the plan against the label set and owner table, and calls just the label, assignee and comment endpoints (the wider `issues: write` reach, editing or closing issues, needs a compromise of the `apply` job's hash-pinned code or dependencies); the Claude API token is federated, short-lived and accepted only from `main`; a workspace spending limit caps cost | ADR-0048 |
| Multi-language client divergence (corrupt / non-atomic data) | spec-first on-disk format + conformance vectors; a Rust core with FFI is the reserved alternative to reimplementation | ADR-0002, section 8.6, 8.7 |
| Backup that cannot restore (recursive dependency) | backups must not depend on the system they back up; the recursion bottoms out in independent storage | section 8.2 |
| Multipart publication from a restored metadata image (an upload the image still holds published over bytes GC reclaimed after the image was taken) | the deployment order: the post-restore pass (`wyrd custodian --reconcile-after-restore`) runs and completes before any gateway is re-enabled; in depth, the S3 front door refuses every multipart verb while the restore-fence record names a pass that has not completed, and on a record it cannot read | proposal 0016, section 6.5 |
| A write racing a bucket's deletion (an object or upload published into a bucket after its emptiness check and stranded once the record is gone; a write landing in a later bucket of the same name; a second or stalled delete removing what another delete holds; a fence acquisition that lands after its delete gave up, leaving a bucket that refuses every write) | the deletion fence `bucket-deleting:{name}`, taken by a compare-and-set that requires it absent (or, once expired, its exact bytes); every bucket write requires, in its own commit, the record and the creation identity `bucket-creation:{name}` as read and the fence absent; every later step of a delete requires its own fence's exact bytes; a take whose outcome is unknown is voided through the fence epoch `bucket-fence-epoch:{name}` before the fence is released | ADR-0046 decisions 2 and 5, section 6.7 |
| A CompleteMultipartUpload part list changed in flight, or sent by a party that read the request's headers, on a path with no TLS (the list is outside the signature when the client sends `UNSIGNED-PAYLOAD`, as stock aws-cli v2 does on every Complete; #1459) | the signature still fixes the key and the upload id, and core checks every list: each named part must be one the upload holds, under the SHA-256 core computed over its stored bytes, in strictly ascending order. So such a list cannot publish bytes that were not uploaded to that upload as one of its parts, nor reorder or repeat parts; it can leave parts out (accepted, §14.8). A signed body (a payload digest or signed `aws-chunked`) is verified before it is read as a list, and TLS to the gateway closes the path | section 6.7, `gateway-s3` `multipart_complete` |

## 14.6 Abuse-case tests

The catalog above is made *mechanical*: each defended attack is asserted **to fail**,
seed-reproducible, from the milestone where its surface first exists — the security analog of
the conformance vectors (section 8.6). Representative cases:

- a fragment with a corrupted header checksum is rejected, before any header field is trusted (M0);
- a fragment with a flipped payload byte is rejected, and the chunk still reconstructs from *k* survivors (M1);
- a write interrupted at every step leaves either the old version or the new, never a hybrid, and its orphans are collected, except a fragment that lands after the GC pass that retires its chunk's lease has listed the chunk's fragments, which the test allows as a leftover (§14.9, #1225) (M0, Q3);
- a referenced fragment is never reclaimed while a reader holds the old version (M3, Q3);
- a lease expired past the skew budget does not renew (M3, ADR-0024);
- a fragment offered under the wrong chunk id is rejected (M2);
- a plaintext (non-mTLS) internal dial is refused (M2, ADR-0025);
- a D server whose fragment listing always advances and never finishes is cut off, and none of its answer is used (M4).

A defended attack that ever succeeds becomes a permanent regression. The reader's parse path
(`chunk_format::decode`) should additionally be fuzzed continuously (a planned addition, section
14.9), since it is the one component that consumes fully untrusted bytes — a fixed conformance
corpus cannot explore the input space the way coverage-guided fuzzing does.

## 14.7 Threat → test map

The catalog mapped to where each threat is verified. Tiers are the realism-and-cost ladder of
section 13; "DST" is Tier 0, the correctness authority.

| Threat | Test | Tier | Milestone |
|--------|------|------|-----------|
| Malformed-fragment parse | `chunk-format` reader unit + conformance vectors (fuzzing planned, §14.9) | 0 | M0 → continuous |
| Bit rot / corruption detection | checksum-verify + scrub property tests | 0–1 | M1 / M3 |
| Torn write / atomicity | commit-protocol property tests under fault injection (`wyrd-dst`); the buffered-PUT leg beside GC (`crates/dst/tests/network.rs`) allows for a late fragment GC keeps unnamed and does not assert it is collected (§14.9, #1225) | 0 | M0 |
| Premature GC | custodian GC property test: referenced fragment never reclaimed; a fragment a move left under a mark nobody can read (undecodable, or refused by the store) keeps its whole reader grace, and goes after it, though another writer changes that mark (a `reclaiming` one put in its place ends no grace), the move's pass stops between its commits or a GC pass overlaps them; a move that could leave no such evidence is not made, and no pass deletes a fragment that a move back has placed again under the default lease policy (`vacated_mark_settlement`, `restored_reclaiming_mark`; seeded in `wyrd-dst` `custodian`). A fragment of a removed object under such a mark keeps the grace the retirement drain puts on record for it, counted from the drain, though an operator changes the mark or the drain's pass stops between its commits; where GC has already decided to reclaim the fragment, under a mark an operator put back, the drain records no grace for it (`unreadable_mark_on_an_owed_position`, a deterministic test only: not seeded, #660) | 0 | M3 |
| Oversized metadata value | the shared conformance clauses `contract_reads_refuse_an_oversized_value`, `contract_scan_cap_counts_an_oversized_row` and `contract_scan_page_bounds_a_page_in_bytes` (a page of values under the ceiling is bounded in bytes too), on redb, and under DST on redb and the simulated TiKV and FoundationDB; redb held to the whole error (`value_ceiling`); core's and the custodian's readers held to what they do with a damaged row (`oversized_value_readers`); every commit of an object's record held to refusing one past the ceiling, and a bucket to listing after an S3 PUT that tried (`inode_ceiling`, `s3_object_metadata`) | 0 | M4 |
| Endless or short fragment listing | a scripted D server that always advances, and one that sheds every request, each end the call at its budget as an error; a piece that repeats, goes back or is longer than asked for is refused (`wyrd-chunkstore-grpc` `client`); a store root swapped between two pieces or within one ends the listing as a transient error, whatever the new root holds, and one swapped away and back within a piece hides none of its fragments (`wyrd-chunkstore-fs` `conformance`); a root swapped between two pieces that a caller asks for one by one over a real connection is an error, and a fan-out refuses to be listed that way (`wyrd-chunkstore-grpc` `client`, `fanout`); seeded DST fails a later piece, or swaps the storage before it, and requires an error (`wyrd-dst` `network`) | 0 | M4 |
| Endless object listing | over a paused clock, a page that steps over many names ends at its time bound as an error, whether each read is quick or one never ends, a page whose last read ends at the bound or past it is an error too, and one settled before it is answered exactly (`wyrd-server` `listing_page_reads_are_bounded`) | 0 | M4 |
| Clock skew / lease expiry | manual-clock skew injection (DST); `libfaketime` / NTP manipulation (Tier 1) | 0–1 | M3 |
| Split-brain custodian | fencing-token property test | 0 | M3 |
| Cross-tenant isolation | namespace + crypto + quota + rate isolation tests | 0–1 | M2 → M4 |
| A name's id issued again under a read or write of that name | a store wrapper issues the id again between the lookup's reads (once; twice, so the name's entry reads back byte-equal; on every read; mid segment resolve; an empty object written back byte for byte; the name bound again before a GET or PUT can check an error or finding about what it read; the binding read itself failing) and no GET, HEAD or PUT of the name answers, overwrites or reports on the other object (`name_binding_across_id_reuse`); seeded DST races named reads and overwrites against a churner issuing the id again, and both the pre-#1246 by-id composition and the named lookup over a `get_many` that is not one cut reach the other object on the same seeds (`wyrd-dst` `concurrency`) | 0 | M4 |
| Internal service spoofing | mTLS-required dial test; plaintext refused | 1 | M2 |
| Consistency under partition | Jepsen against a local cluster (ADR-0015) | 1 | M2 → |
| Supply-chain | `cargo-deny` advisory + license wall in CI | 0 | M0 |
| Static-analysis findings | CodeQL (Rust), non-gating (planned, §14.9) | 0 | M0 → |
| Multipart publication from a restored image | the S3 front door's restore gate: a record naming an unfinished pass, one that does not decode and a failed read of it each refuse all six multipart verbs; a complete or absent record serves them (`s3_multipart_complete`) | 0 | M4 |
| A write racing a bucket's deletion | a writer held before its commit while a delete takes the fence, and one started while a fence stands, publishes or removes nothing; two takes racing for one fence, fresh or expired, land exactly one; a live delete whose fence is taken over completes no later step; a take that lands only after its delete answered leaves no fence; a writer pinned to a deleted bucket never lands in its re-creation, and a delete pinned to it never fences it (`s3_bucket_delete`); seeded DST of the fence is #1226 | 0 | M4 |
| A Complete part list changed in flight | a Complete sent `UNSIGNED-PAYLOAD` that names an ETag the upload never recorded, a part it does not hold, or parts out of order publishes nothing and leaves the upload open; one with a signed digest that is not its body's, and one as `STREAMING-UNSIGNED-PAYLOAD-TRAILER`, is refused before anything is read from the store (`s3_multipart_complete`) | 0 | M4 |

## 14.8 Residual and accepted risks

- **Replication-lag staleness window** — stale-tolerant reads may lag the latest by up to the
  replication lag; the deliberate cost of edge-local reads (section 8.1).
- **Bounded repair / scrub latency** — corruption is detected within the scrub-cycle period P,
  not instantaneously (Q2).
- **D-server-held ciphertext** — a compromised D server holds ciphertext; confidentiality rests
  on the KEK staying in the KMS, bounded by per-tenant key separation (ADR-0021).
- **Admission fail-closed availability cost** — under pressure a write is refused, never
  half-done; correctness outranks admission (section 8.9).
- **Listing memory** — a custodian pass holds a D server's whole fragment listing in memory, 32
  bytes an id. While a listing was one gRPC message, that message capped it at about 175,000 ids,
  under 6 MB. Listing in pieces (#1327) took that cap away and put none in its place: a D server
  that holds very many fragments, or a compromised one that makes them up until the five-minute
  budget ends, can fill the custodian's memory. Bounding it means handing the listing to the
  passes piece by piece, which is not done yet.
- **Single-provider operator trust** — operators are trusted within the provider (no
  cross-operator verify-everything, ADR-0005); insider risk is bounded by the append-only
  audit log and envelope encryption (the operator cannot read a tenant's directory).
- **Restore order is the operator's** — a restore rewinds the restore-fence record with the rest
  of the image, so until the post-restore pass starts it reads complete or absent, as it does
  once the pass has finished. No gateway can tell the two apart; keeping multipart off a
  restored image rests on the deployment order (section 6.5), and the gate catches only a
  gateway brought up while a pass runs or after one stopped short. A signal scoped to the
  restore itself would close this; none exists today.
- **An unsigned multipart part list on a plaintext path** — the S3 gateway serves a
  CompleteMultipartUpload whose body is sent `UNSIGNED-PAYLOAD` (#1459), because stock aws-cli
  v2 sends every Complete that way and AWS S3 serves it. The part list is then outside the
  request's signature and its integrity rests on the transport. Where no TLS protects the path
  to the gateway, a party that can alter the request, or that reads its headers and sends them
  with a body of its own while the signature is fresh, can publish the client's object from a
  subset of the parts the client uploaded: parts left out, never parts added, swapped for
  other bytes, reordered or repeated (§14.5). The client is answered `200`; only the ETag and
  the length show the loss. Clients that sign the body (boto3 does) are not exposed, and
  neither is any client behind TLS end to end. Accepted for 0.1 Alpha; tying an unsigned
  Complete body to its sender again without breaking stock clients is #1464.
- **Issue text sent to the model provider** — the triage bot sends each issue's title and
  description to Anthropic's API. The text is already public; a secret a reporter pasted is
  the residual exposure, and the bot asks for it to be rotated (ADR-0048).

## 14.9 Gaps and their disposition

The threat model records its own holes and tracks them to closure.

**Decided in (Proposed) ADRs** (they refine the architecture):

- **Clock / time-source trust** — bounded skew + authenticated time + implausible-clock
  fail-closed (ADR-0024).
- **Internal service-to-service trust** — the enforcement contract for the mTLS fabric
  already chosen in ADR-0005: least authority per component, certificate-as-identity, no
  plaintext fallback (ADR-0025). M2 refuses plaintext on the wire; the *enforcement* half —
  authorization against a first-class identity, so a valid certificate cannot do
  out-of-role operations — is retired at M5 (proposal 0013), which cites this gap as its
  load-bearing risk.
- **Build / release integrity** — signed releases (Sigstore/cosign keyless), SLSA build
  provenance, and commit-SHA-pinned Actions (ADR-0030); binding from the first published
  release artifact.

**Still genuinely open**:

- **Key-compromise emergency response** — a runbook for wholesale KEK revocation + forced
  re-encryption (distinct from planned re-wrap rotation, ADR-0021) is not yet written.
- **The proto / network input-validation surface** — fuzzing and hardening of the gRPC decode
  path land with the networked tier (M2); only the on-disk reader is hardened today.
- **CI security workflows** — a CodeQL (Rust) static-analysis workflow and a coverage-guided
  fuzz target on `chunk_format::decode` are *planned* additions, alongside the existing
  `cargo-deny`, Dependabot, and `cargo-mutants` jobs; OSS-Fuzz / Scorecard enrolment is reserved.
- **A failed write's late fragment is not collected** — §14.5 says the pending-chunk ledger
  makes a failed write's chunks collectable. One case is outside that: a fragment of a chunk whose
  own writes outlast its lease can land after a GC pass has listed the chunk's fragments. That
  pass reclaims the fragments its listing found and then retires the lease, so the late fragment,
  whether it lands before the lease is retired or after, is kept with no record naming it:
  `pending:` entries have no late-write bound yet (section 6.1). The effect is leaked storage, not lost or wrong
  data: the write published nothing. A writer that can stall its own fragment writes, or a slow
  D server, can repeat it. #1225 owns closing it.
- **Privacy threat modeling (LINDDUN)** — a deeper privacy pass over metadata / PII is reserved,
  not built into this STRIDE pass.
