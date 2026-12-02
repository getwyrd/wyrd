---
created: 02.12.2026 21:41
type: adr
status: Proposed
tags:
  - adr
  - metadata
  - operations
  - compatibility
---
# 0050. Upgrade and metadata-migration policy: a store-wide format epoch, expand → switch → contract across releases, metadata writers fenced by their keep-alive, and engine upgrades kept separate from format changes

## Context

Wyrd has no release yet (`version = "0.0.0"`), so nothing in production has to be migrated today. The first time a production cluster runs, that changes for good. A production cluster is many processes sharing one distributed `MetadataStore` on FoundationDB (ADR-0042). Upgrading it means replacing those processes one at a time while the cluster serves traffic. For some period, two releases of Wyrd read and write the same metadata. This ADR sets the rules for that period before the first release, while they are still cheap to adopt.

Only some processes touch the metadata store. The **gateways** (`wyrd s3`, `put`, `mpu`) and the **custodian** read and commit metadata. **D servers** never open a `MetadataStore`: they hold fragments, whose format the chunk format versions on its own.

Four things can change across an upgrade, and each has its own versioning:

1. **The on-disk chunk/fragment format.** It is already covered. ADR-0002 makes it spec-first. ADR-0019 gives every fragment a magic and a `format_version`, and ADR-0008/ADR-0042 record the durability scheme per chunk so that mixed-era data stays readable. This ADR changes none of that.
2. **The wire protocols** between components (`wyrd.v0` protobuf, ADR-0002). They are implementation-first and versioned by package.
3. **The logical metadata format.** This covers the keys and JSON records that `crates/core/src/metadata.rs` and `multipart.rs` keep in the `MetadataStore`: inodes, dirents, the pending, orphan, desired-state and retirement ledgers, buckets and multipart records. Nothing versions it today. Records carry no version number. Changes so far have been absorbed by tolerant readers (the three-shape orphan mark, `#[serde(default)]` fields, ADR-0040's identity fallback). Record types also disagree on unknown fields: some are closed (`deny_unknown_fields`) and some are open. In a fleet running two releases, each kind fails differently. An older binary faults on a closed record that carries a newer field. An older binary reads an open record, rewrites it and silently drops the newer field. The second is silent metadata loss.
4. **The storage engine underneath the `MetadataStore`.** That means the FoundationDB cluster and client version (`fdb-7_3`, API 730) in production, and the `redb` library in the embedded profile (ADR-0014).

The project has already solved one-off migrations three times without a general rule:

- the backfill custodian pass (#350, `crates/custodian/src/backfill.rs`). It rewrites old records through version-conditional commits and publishes the remaining population.
- the durable completion marker and the gate that waits for it before a routing switch (#1014, proposal 0016).
- ADR-0040 decision 6's removal gate (#363). It foresees "a metadata format-version bump" without defining one.

This ADR defines that version and the procedure around it.

The hard case in any such procedure is a process that started before a format switch and does not notice it. That can be a gateway cut off by a network partition, paused by the runtime, or on a suspended VM. It keeps writing the old format after the rest of the fleet has moved on. If nothing stops it, a later release that no longer reads the old format cannot read those records. Checking the epoch inside every metadata commit would stop it, but at a cost on every write: an extra read of one key that every commit touches (a read hotspot on FoundationDB), and a change of every blind commit into a conditional one, which today have different retry and conflict semantics in `metadata-fdb`. D servers already solve the same problem a cheaper way. They hold an etcd keep-alive (`Coordination::register`/`renew`), and a D server that cannot renew it stops serving on its own (`crates/server/src/dserver.rs`, "lease lost; stop serving"). This ADR applies that pattern to the processes that write metadata.

## Decision

### 1. A store-wide metadata format epoch

The metadata format carries one **format epoch**: a non-negative integer recorded under the reserved key `meta:format`. The key is distinct from ADR-0015's `meta:version` fence, which keeps its meaning. A store without the key is at **epoch 0**, which is the format Wyrd writes today. The record also holds the completion markers of finished backfills (decision 3).

Every Wyrd binary declares two constants: `FORMAT_MIN`, the oldest epoch it can read, and `FORMAT_MAX`, the newest epoch it can read and write.

- At startup, a binary MUST read `meta:format` and MUST refuse to run against a store whose epoch is outside `FORMAT_MIN..=FORMAT_MAX`. The refusal is a typed startup error that names both values.
- A binary MUST write the format of the **store's** epoch, never simply its own newest. A release that can write epoch N+1 keeps writing epoch N until the store is switched.

**Any change that an older reader could misread or lose is a format change and needs an epoch.** That includes adding a field. On an open record, an older writer drops the new field when it rewrites the record. On a closed record, an older reader faults on it. A field MAY be added without an epoch only if losing it is harmless by design, and the pull request MUST say so.

### 2. Metadata writers are fenced by their keep-alive

Every process that opens the `MetadataStore` (gateways, the custodian, and one-shot commands such as `wyrd mpu abort`) holds a **keep-alive** in the coordination registry, as D servers already do. Its value names the process's release, its `FORMAT_MIN` and `FORMAT_MAX`, and the epoch it is currently writing.

- **Renewal checks the format.** On every renewal the process also reads `meta:format`. A renewal counts only if both succeed. If the epoch has changed and is still in the process's range, it starts writing the new epoch and updates its registration to say so. If the epoch is outside its range, it stops serving and exits with the typed startup error of decision 1.
- **A process that cannot renew stops by itself.** When a process has not renewed successfully within the **keep-alive timeout**, it MUST stop serving metadata requests, reads and writes alike, until it renews again. Nobody has to reach it to tell it so. A process cut off from the fleet therefore stops within one timeout.
- **A commit starts only under a valid keep-alive.** Before it begins a metadata transaction, and again before every retry of one, a process MUST check that its keep-alive is still valid. This is a comparison against a deadline in memory: the commit path gains no network call and no key read, and blind and conditional commits keep their current semantics.
- **The timeout is in minutes and configurable.** The default is 5 minutes, renewed every minute. A short network interruption then never stops writes. A longer timeout costs only a longer wait before a migration is declared complete (decision 3), and migrations are rare.
- **Clocks.** Each process times its own keep-alive deadline on its own monotonic clock. The custodian times the wait in decision 3 on its own monotonic clock. Clocks on different machines do not have to agree. They only have to run at roughly the right rate, which the safety margin in decision 3 covers. This names the clock source for each of the two checks, as the one-clock-per-lifecycle rule asks (ADR-0009, ADR-0024).
- **A commit that was already in flight is bounded by FoundationDB.** A process can check its keep-alive, then pause, then try to commit after the keep-alive has run out. FoundationDB refuses any transaction older than about 5 seconds (`transaction_too_old`), so such a commit either lands within 5 seconds of starting or not at all. The conformance suite MUST pin this limit, so that a change of FoundationDB version or configuration cannot silently remove it.
- **The embedded profile** keeps this rule trivially. A redb store is one file held under an exclusive lock by one process (ADR-0014), so no other process can write to it, and its in-memory coordination backend always renews.

The gateways' existing node registration (`announce`, a one-hour lease that is not renewed) is replaced by this keep-alive.

### 3. Expand → switch → contract

A format change from epoch N to N+1 spans at least two releases and has one operator action between them.

1. **Expand (release A).** Release A reads both N and N+1 and writes N (`FORMAT_MIN = N`, `FORMAT_MAX = N+1`). It is rolled out the normal way, while older releases are still running. Rolling back to the previous release is safe, because nothing in N+1 has been written.
2. **Switch (operator action).** The operator advances the epoch with one conditional commit (`N → N+1`). The command MUST first check the coordination registry and MUST refuse unless every registered process supports N+1. After the switch, each process moves to N+1 at its next renewal and records that in its registration.
   - **Retreat** (`N+1 → N`) is allowed while every registered process is release A or newer, because release A reads both. Records already written in N+1 stay readable. The backfill re-converts them after the next switch.
3. **Backfill.** After the switch, a custodian pass rewrites every remaining epoch-N record to N+1. It uses version-conditional commits and a resumable cursor, and it publishes the remaining count on the durability telemetry plane (ADR-0011, ADR-0012). This is the pattern `backfill.rs` already uses.
4. **Completion.** The custodian writes the **completion marker for N+1** into `meta:format` only when all three of these hold:
   - every registered process reports that it writes N+1;
   - one keep-alive timeout, plus FoundationDB's 5-second transaction limit, plus a safety margin, has passed since the switch, timed on the custodian's own clock. After that, a process that never heard of the switch has stopped (decision 2), and none of its commits can still land.
   - a full backfill pass, started after that wait, has found no epoch-N record.

   This follows #1014's durable completion marker.
5. **Contract (release C, a later release).** Release C removes the epoch-N decoder from the paths that serve requests (`FORMAT_MIN = N+1`). It MUST refuse to start unless the store is at N+1 or later **and** the N+1 completion marker is present. This replaces ADR-0040 decision 6's open-ended removal gate with a concrete one.
   - **The custodian keeps the N → N+1 converter.** If an epoch-N record appears after the contract anyway, the request path answers with a typed read fault, and the custodian converts the record and reports it as NEEDS-HUMAN (ADR-0045). A broken timing assumption then costs a visible fault, not a lost record.

After the switch, rolling back to a release *older than A* is impossible by construction, because those releases refuse to start. That is the intended one-way door. It is moved to the switch, an explicit operator act that can be undone until the contract release ships, instead of happening implicitly during a binary rollout.

### 4. Mixed-release fleets

- Any two **adjacent** releases MUST interoperate in one cluster, both over the wire and over metadata. No rollout order between gateways, D servers and the custodian is assumed.
- A release names the oldest release it can be upgraded from, and the release notes say so. An operator MUST NOT skip a release that carries an expand or contract step.
- Maintenance loops follow ADR-0045: a record a binary cannot classify is skipped, surfaced as NEEDS-HUMAN and never rewritten. With decisions 1 and 2 in place, that case means corruption, not a newer release.
- Wire changes follow the same adjacency rule: a release keeps serving the previous release's messages. The detailed protobuf evolution rules (a `wyrd.v1` package, reserved field numbers) are left to the wire protocols' own documentation.

### 5. Engine upgrades are separate from format changes

An upgrade of the storage engine MUST NOT be bundled with a metadata format change in the same release. Each is rolled out and rolled back on its own.

- **FoundationDB.** A cluster upgrade follows FoundationDB's own procedure. Raising the API version the client selects (today 730) is a Wyrd release of its own and is not tied to the cluster upgrade. How the production gateway build stays connected across a cluster version change (FoundationDB's client packaging) is **deferred**: it is decided when the production deployment is prepared, and proven in the #257 battery then.
- **redb (embedded profile).** The embedded profile has no production promise (ADR-0014). Each store is one file owned by one process, so an upgrade is offline: stop, replace the binary, start. A pull request that raises redb's **major** version MUST add a test that opens a store written by the previous major and reads every key and value back byte for byte. It MUST also state in its description whether the previous major can still open the file afterwards. #1130 (redb 4 → 5) is the first case.
- **Changing backends** (embedded → FoundationDB, or to ADR-0042's ranked fallback) is a data export and import, not an upgrade. It is out of scope here and needs its own decision when it comes up.

### 6. Every format change is proven before it ships

The pull request that introduces epoch N+1 MUST ship:

- a **fixture corpus** of epoch-N records, kept under the conformance suite like the chunk format's test vectors (ADR-0002), and read back by every release whose `FORMAT_MIN` is N or lower;
- a **deterministic-simulation scenario** (ADR-0009) in which release-A writers race the switch and the backfill pass. It MUST include a writer that is partitioned from coordination and a writer that pauses between its keep-alive check and its commit, and show that no record is lost or misread and that the completion marker is written only when nothing in N remains;
- the **conformance run** over every `MetadataStore` backend.

### 7. Until the first production release

Before the first release that declares production support, a format change MAY still be made by discarding stores, provided the release notes say so. Decisions 1 and 2 (the `meta:format` key, the startup check, and the keep-alive fence for metadata writers) MUST be in place by that first production release, and the store it creates starts at epoch 0. Which release counts as the first production release is **deferred**: it is decided when it is time, alongside the chunk format's v1 trigger (#34, #326).

### What we reject

- **Checking the epoch inside every commit.** It would stop a stale writer through the database itself, but it costs every write an extra read of one shared key and changes the commit semantics of every blind writer. The keep-alive fence gives the same protection with a check in memory, at the price of the timing assumption stated in decision 2, which the converter in decision 3 backs up.
- **A fence that depends on short timeouts.** A timeout of seconds would stop writes on ordinary network hiccups. A timeout of minutes only lengthens a rare migration.
- **Per-record version numbers as the gate.** They show what a record *is*, not whether every binary in the fleet can handle it. A single store-wide epoch makes the switch atomic and checkable. Records MAY still carry shape markers for their own decoding.
- **Stop-the-world migrations** for the distributed profile. They make an upgrade an outage, and they put the one-way door inside the outage window, where rolling back is hardest.
- **Relying on tolerant readers alone.** That is how the open-versus-closed field hazard in the context arose.

## Consequences

- An upgrade of a production cluster becomes a rolling binary rollout plus at most one explicit, preflighted and reversible operator action. The one-way step is visible and happens after the new release has run in production.
- The write path costs nothing extra in normal operation: one comparison against a deadline before each commit. Each metadata-writing process adds one keep-alive renewal and one read of `meta:format` per renewal interval.
- Gateways and the custodian now depend on the coordination registry the way D servers already do. A coordination outage longer than the keep-alive timeout stops metadata requests. It already stops D servers, without which nothing can be written, so the cluster gains no new way to fail.
- Safety against a stale writer rests on a timing assumption: each machine's clock runs at roughly the right rate, and FoundationDB refuses transactions older than about 5 seconds. Both are covered by the safety margin, the conformance pin, and the simulation scenario. If the assumption breaks anyway, the converter kept in the custodian turns the damage into a reported fault instead of a lost record.
- A format change costs at least two releases, a backfill, and a wait of about one keep-alive timeout before completion. Changes that are harmless to lose avoid that cost, but have to say why.
- Existing one-off mechanisms are generalised rather than replaced. The #350 backfill pass, #1014's completion marker and ADR-0040 decision 6's removal gate (#363) become instances of decision 3. This ADR refines ADR-0040 decision 6 and ADR-0045. It supersedes neither.
- The chunk format (ADR-0002, ADR-0019) is unaffected. Fragments remain self-describing and readable across eras.
- Deferred by decision, not left open: which release is the first production release (decision 7), and how the FoundationDB client is packaged across cluster upgrades (decision 5).
- Follow-on work: implement decisions 1 and 2 (the key, the startup check, the keep-alive for gateways and the custodian replacing `announce`) with their simulation scenario; add the conformance pin for FoundationDB's transaction limit; add the fixture corpus home in the conformance suite; complete #1130 under decision 5.
