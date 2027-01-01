---
created: 24.12.2026 05:00
type: proposal
status: accepted
author: Eduard Ralph
tracking-issue: "#1308"
tags:
  - proposal
  - release
  - process
---
# Proposal: release strategy — candidates, release branches and patch releases

> **What this settles.** How a Wyrd version is numbered, where it is tagged, how release
> candidates lead to a final release, which way fixes travel, and how milestones relate to
> versions. It adopts the strategy
> [pdca-harness](https://github.com/eduralph/pdca-harness#releases) uses, with the changes a
> storage system needs. 0.1 Alpha is the first release to follow it.
>
> **What this does not settle.** How artifacts are signed (ADR-0030), what the
> endurance run must show (proposal 0017), release dates, or a support period for old versions.

## Motivation

This section describes the repository before the proposal.

Wyrd has no tag, no release branch and no written release process. The maintainer has decided that
0.1 Alpha is the first tagged release and that it starts with a release candidate
([#382](https://github.com/getwyrd/wyrd/issues/382)). Several things need an answer before that
first tag:

- **A tag publishes.** `release.yml` runs on every `v*` tag, then builds, signs and attaches the
  artifacts to a GitHub Release. A candidate tag does this too.
- **A candidate would be published as an ordinary release.** The workflow's `gh release create`
  does not pass `--prerelease`.
- **The tag name reaches the binary.** The version comes from `git describe`, and `wyrd-validate`
  accepts only a three-part version. A tag named `v0.1-rc1` would leave it unable to give a verdict.
- **The 7-day endurance run needs a build that stands still** while `main` keeps moving.

pdca-harness has used release branches and patch tags since 0.59, and candidates since 0.60. That
gives a tested pattern to start from.

## Design

### 1. Versions and tags

| Kind | Tag | Tagged on | GitHub Release |
|---|---|---|---|
| Candidate | `vX.Y.0-rc.N`, N from 1 | `release/X.Y` | pre-release |
| Release | `vX.Y.0` | `release/X.Y`, on the last candidate's commit | normal |
| Patch | `vX.Y.Z`, Z from 1 | `release/X.Y` | normal |

- Each release raises the minor version. A patch release carries fixes only: no feature, no change
  to the on-disk format or to a wire contract.
- "0.1 Alpha" is the name of a release, not part of a version. Its tags are `v0.1.0-rc.1`, then
  `v0.1.0`.
- **Every tag is annotated** (`git tag -a`) and carries its release notes. This also keeps the
  version right: the final tag shares a commit with the last candidate, and `git describe` prefers
  an annotated tag to a lightweight one. A lightweight `v0.1.0` beside an annotated `v0.1.0-rc.1`
  would build a final release that calls itself `0.1.0-rc.1`.
- **Builds of `main` report the next version with `-dev`** once a release branch is cut, such as
  `0.2.0-dev` plus the commit, so none of them can be taken for a candidate or a release
  (maintainer decision, 2027-01-01).
- A published tag is never moved or reused. A bad candidate is followed by the next one, a bad
  release by a patch.

### 2. From candidate to release

1. **Cut.** When the milestone has no open issue that blocks a candidate, `release/X.Y` is cut from
   `main` and `vX.Y.0-rc.1` is tagged on it. There is no freeze: `main` moves on to the next version.
2. **Test.** The release's long-running evidence is gathered on the candidate's tag. For 0.1 Alpha
   that is the 24-hour and the 7-day endurance run
   ([#1305](https://github.com/getwyrd/wyrd/issues/1305)).
3. **Fix.** A finding that breaks a core promise is fixed as section 3 describes and tagged as the
   next candidate. Any other finding waits for a later release.
4. **Release.** `vX.Y.0` is tagged on the last candidate's commit once the evidence for that commit
   is complete and nothing in the milestone is open.

**A new candidate is needed when a core promise is broken**: data loss, wrong data, a broken
consistency guarantee, a security defect, or a failed gating run. Performance and other attributes
do not force one, whatever the numbers. This matches proposal 0017, whose verdict covers
correctness only.

**Data written by a candidate is test data.** Nothing promises that a later candidate or the final
release can read it, and a candidate's release notes say so.

**The final tag goes on the commit that was tested, with no exception.** A new commit, however
small, is a new candidate and needs the evidence again. This answers, for a gating run, the
question of what a cherry-pick landing mid-run does. The run tests a tag, so it stays valid
evidence for that tag, but it cannot release a later commit.

The final build is not the same file as the candidate: it is rebuilt from the same commit and
carries a different version string. Anything that depends on the version must therefore be tested
before the final tag, by running `cargo build` on the candidate's commit with
`WYRD_VERSION=X.Y.0` set. For 0.1.0 this matters at once. `wyrd-validate` has one capability profile, covering versions below `0.1.0`, so it
finds no profile for the final release. The `0.1.0` profile has to be in the last candidate.

### 3. Release branches and fixes

- `release/X.Y` lives from the first candidate until the next minor release ships. Until then the
  previous release branch still receives fixes. After that it gets none, but it is kept as the
  record of what shipped.
- **Fixes land on `main` first and are then cherry-picked** (`git cherry-pick -x`) onto the release
  branch in their own pull request. This includes release blockers.
- A cherry-pick runs the full gate against the release branch. That it applies cleanly does not
  show it is correct there.
- If the defect no longer exists on `main`, the fix is made on the release branch alone, and its
  pull request says why.
- The release branch takes fixes and release documentation only. Features wait for the next release.
- The pull request to `main` closes the issue. The cherry-pick uses `Refs #N`.
- `release/**` has the same required checks as `main`.

### 4. Milestones

- A release has one milestone. Between the first candidate and the final tag it holds only what
  blocks the final tag. Everything else moves out when the candidate is cut.
- The milestone closes when `vX.Y.0` is tagged, not at a candidate.
- A patch release gets its own milestone, such as `0.1.1`.
- The capability milestones of the implementation arc (M5 to M11, proposal 0013) stay as they are.
  They describe what the system can do, not a version, so a release may contain part of one.

### 5. What differs from pdca-harness

| Topic | pdca-harness | Wyrd | Why |
|---|---|---|---|
| Candidate name | `-rcN` | `-rc.N` | SemVer compares `rc10` and `rc2` as text and puts `rc10` first; `rc.10` sorts after `rc.2`. Proposal 0017 already uses this form. |
| Direction of fixes | either way, `main` first by default | `main` first, always | The maintainer's rule for Wyrd since 2026-08-16. A fix that exists only on a release branch comes back as a bug in the next release. |
| Evidence for the final | the candidate runs on real instances | named runs on the candidate's tag, with a committed verdict | A storage system's durability claim needs evidence that can be checked. |
| What a tag does | names a version that `copier` can fetch | also builds and signs artifacts | A wrong tag here publishes something people may install. |
| Milestones | one per version | one per release, beside the capability milestones | The implementation arc already uses milestones for capabilities. |

### 6. Work this needs

**Before `v0.1.0-rc.1`:**

1. `release.yml` marks a tag with a pre-release part as a GitHub pre-release, and refuses a
   lightweight tag, a tag that is not `vX.Y.Z` or `vX.Y.Z-rc.N`, and a final `vX.Y.0` with no
   candidate on the same commit. It also fails if the version it built is not the tag's version.
   The workflow runs as it stands in the tagged commit, so this must
   be on `main` before the branch is cut.
2. `ci.yml` and `codeql.yml` also run on pushes to `release/**`, and `codeql.yml` on pull requests
   to it. Today both cover only `main` there, so a release branch's tip would have no result of its
   own.
3. Branch protection covers `release/**`, and only maintainers can create `v*` tags.
4. The release rehearsal in [#876](https://github.com/getwyrd/wyrd/issues/876) has been run.
5. ADR-0030 is ratified ([#382](https://github.com/getwyrd/wyrd/issues/382)).

**Before `main` takes its first change for the version after 0.1:** its builds report that version
with `-dev` ([#1475](https://github.com/getwyrd/wyrd/issues/1475)).

**In every 0.1.0 tag message:** a "Known limits" section
([#1340](https://github.com/getwyrd/wyrd/issues/1340)). Its text is kept, ready to paste, in
[0.1 Alpha — known limits](../../architecture/alpha-0.1-known-limits.md), and is checked against
the open issues when the tag is made.

**Before the last candidate of 0.1.0:** the `0.1.0` capability profile in `wyrd-validate`
([#1474](https://github.com/getwyrd/wyrd/issues/1474)).

**Before `v0.1.0`:** the endurance verdict is committed
([#1305](https://github.com/getwyrd/wyrd/issues/1305)). It is committed on `main`, because a commit
on the release branch would be a new candidate.

## Alternatives considered

- **Tag releases on `main`, with no release branch.** Simpler, but either `main` freezes for the
  endurance run or the final tag lands on a commit nobody tested.
- **Go straight to `v0.1.0`.** The first run of the release pipeline and the first endurance run
  would then both happen on the final version, where a mistake can only be fixed with a new version.
- **Allow fixes to start on the release branch**, as pdca-harness does. Faster under pressure, but
  that is when the merge back to `main` gets forgotten.
- **Let a small fix after the last candidate go into the final.** This saves up to a week. It also
  needs someone to judge what "small" means at the worst moment.
- **Use the arc's milestones as versions** (M8 becomes a version). This ties each release to a whole
  capability and would leave no version for 0.1 Alpha, which falls between milestones.

## Graduation criteria

1. The items in section 6 are done, each at its stated point.
2. `v0.1.0-rc.1` is published as a pre-release. Its signatures and provenance verify, and both
   binaries report `0.1.0-rc.1`.
3. `v0.1.0` is on the same commit as the last candidate, reports `0.1.0`, and `wyrd-validate`
   selects the `0.1.0` profile for it.
4. At least one fix has gone from `main` to `release/0.1` by cherry-pick, with the full gate run on
   the release branch.
5. The rules have moved into living documents: a "Releases" section in the README, the
   organizational constraints (architecture section 2.2), the glossary, and the supported versions
   in `SECURITY.md`. The release-branch rule in wyrd-pdca's integration guide points to them.

This is process, so it adds no DST or telemetry requirement. The release's own evidence is
proposal 0017's.

## Backward compatibility

No version has been released, so nothing existing changes. For later releases, the "one-version
gap" of architecture section 8.7 is read as neighbouring **minor** versions. Patch releases of one
minor version interoperate freely, because they change neither the format nor a wire contract.

## Open questions

1. **Which version is M8**, the arc's Step-2 release point? This does not need an answer for 0.1.
