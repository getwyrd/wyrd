//! The release tag checks of proposal 0018 section 6 (#1308): what `release.yml` refuses
//! before it builds, and what it refuses to publish after.
//!
//! The rules are `xtask::release_tag`'s. They are driven here against real repositories made
//! in a scratch directory, with real annotated and lightweight tags, because "annotated" and
//! "on the same commit" are facts only git can state. The last tests pin that the workflows
//! call the checks, and where.

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::Command;

use xtask::release_tag::{
    check, check_built, kind, last_candidate, ReleaseTag, TagRef, RELEASE_TRIPLE,
};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask is nested under the workspace root")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    let path = workspace_root().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// A scratch directory of this test's own, removed when the value drops.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("wyrd-release-tag-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create the scratch directory");
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Run git in `repo`, isolated from the machine's and the user's configuration.
fn git(repo: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.invalid")
        .output()
        .expect("spawn git");
    assert!(output.status.success(), "git {args:?} failed: {output:?}");
}

/// A repository with one commit.
fn repo(name: &str) -> Scratch {
    let scratch = Scratch::new(name);
    git(&scratch.0, &["init", "--quiet", "--initial-branch=main"]);
    commit(&scratch.0, "first");
    scratch
}

fn commit(repo: &Path, message: &str) {
    git(repo, &["commit", "--quiet", "--allow-empty", "-m", message]);
}

fn annotated(repo: &Path, tag: &str) {
    git(repo, &["tag", "-a", tag, "-m", "release notes"]);
}

fn lightweight(repo: &Path, tag: &str) {
    git(repo, &["tag", tag]);
}

#[test]
fn a_release_tag_is_vxyz_or_a_numbered_candidate() {
    for (tag, version, candidate) in [
        ("v0.1.0", "0.1.0", false),
        ("v0.1.0-rc.1", "0.1.0-rc.1", true),
        ("v0.1.0-rc.10", "0.1.0-rc.10", true),
        ("v0.1.1", "0.1.1", false),
        ("v12.34.56", "12.34.56", false),
        ("v1.0.3-rc.2", "1.0.3-rc.2", true),
    ] {
        let parsed = ReleaseTag::parse(tag).unwrap_or_else(|e| panic!("{tag}: {e}"));
        assert_eq!(parsed.version(), version);
        assert_eq!(parsed.is_candidate(), candidate, "{tag}");
        assert_eq!(parsed.to_string(), tag);
        assert_eq!(
            kind(&parsed),
            if candidate { "candidate" } else { "release" }
        );
    }
}

#[test]
fn a_malformed_tag_is_refused() {
    for tag in [
        "",
        "v",
        "0.1.0",
        "V0.1.0",
        "v0.1",
        "v0.1-rc1",
        "v0.1.0.0",
        "v0.1.0-rc1",
        "v0.1.0-rc.0",
        "v0.1.0-rc.",
        "v0.1.0-rc.01",
        "v0.1.0-rc.1.2",
        "v0.1.0-rc.1-rc.2",
        "v0.1.0-RC.1",
        "v0.1.0-beta.1",
        "v0.1.0-",
        "v0.1.0+build",
        "v0.1.0-rc.1+build",
        "v00.1.0",
        "v0.01.0",
        "v0.1.00",
        "v0.1.+0",
        "v0.-1.0",
        "v0.1.0 ",
        " v0.1.0",
        "v0.1.0\n",
        "v0.1.x",
        "v0..0",
        "v٠.1.0",
        "v0.1.99999999999999999999999",
        "vnext",
        "v0.1.0-rc.1/../x",
    ] {
        let refused = ReleaseTag::parse(tag).expect_err(tag);
        assert!(
            refused.contains("is not a release tag"),
            "{tag:?}: {refused}"
        );
    }
}

#[test]
fn only_a_final_minor_release_needs_a_candidate() {
    let needs = |tag: &str| ReleaseTag::parse(tag).unwrap().needs_candidate();
    assert!(needs("v0.1.0"));
    assert!(needs("v2.0.0"));
    assert!(!needs("v0.1.1"), "a patch release has no candidate");
    assert!(!needs("v0.1.0-rc.1"), "a candidate is its own evidence");
}

#[test]
fn the_last_candidate_is_the_highest_annotated_one_of_the_same_version() {
    let release = ReleaseTag::parse("v0.2.0").unwrap();
    let at = |name: &str, annotated: bool, _commit: &str| TagRef {
        name: name.to_string(),
        annotated,
    };
    let last = |tags: &[TagRef]| last_candidate(&release, tags).map(|tag| tag.name.clone());

    assert_eq!(last(&[]), None);
    assert_eq!(last(&[at("v0.2.0", true, "a")]), None);
    assert_eq!(last(&[at("v0.2.0-rc.1", false, "a")]), None, "lightweight");
    assert_eq!(last(&[at("v0.1.0-rc.1", true, "a")]), None, "another minor");
    assert_eq!(last(&[at("v0.2.1-rc.1", true, "a")]), None, "another patch");
    assert_eq!(last(&[at("v0.2.0-rc1", true, "a")]), None, "malformed");
    // Numeric order, not text order: rc.10 is after rc.9.
    assert_eq!(
        last(&[
            at("v0.2.0-rc.9", true, "a"),
            at("v0.2.0-rc.10", true, "b"),
            at("v0.2.0-rc.2", true, "c"),
            at("v0.2.0-rc.11", false, "d"),
            at("v0.3.0-rc.12", true, "e"),
        ]),
        Some("v0.2.0-rc.10".to_string())
    );
}

#[test]
fn an_annotated_candidate_passes() {
    let repo = repo("candidate");
    annotated(&repo.0, "v0.1.0-rc.1");
    let tag = check(&repo.0, "v0.1.0-rc.1").expect("an annotated candidate is accepted");
    assert!(tag.is_candidate());
}

#[test]
fn a_lightweight_tag_is_refused() {
    let repo = repo("lightweight");
    lightweight(&repo.0, "v0.1.0-rc.1");
    let refused = check(&repo.0, "v0.1.0-rc.1").expect_err("lightweight");
    assert!(refused.contains("is lightweight"), "{refused}");

    // Also beside an annotated candidate on the same commit: the case that would build a
    // final release calling itself the candidate.
    let repo = self::repo("lightweight-final");
    annotated(&repo.0, "v0.1.0-rc.1");
    lightweight(&repo.0, "v0.1.0");
    let refused = check(&repo.0, "v0.1.0").expect_err("lightweight final");
    assert!(refused.contains("is lightweight"), "{refused}");
}

#[test]
fn a_ref_that_names_another_tags_object_is_not_annotated() {
    // `git tag <new> <annotated tag>` makes a lightweight ref to the other tag's object: its
    // type reads `tag`, but it carries the other tag's name and notes.
    let repo = repo("alias");
    annotated(&repo.0, "other");
    git(&repo.0, &["tag", "v0.1.0-rc.1", "other"]);
    let refused = check(&repo.0, "v0.1.0-rc.1").expect_err("an alias");
    assert!(refused.contains("names another tag's object"), "{refused}");

    // Nor does such an alias count as the candidate of a final tag.
    annotated(&repo.0, "v0.1.0");
    let refused = check(&repo.0, "v0.1.0").expect_err("an alias as the candidate");
    assert!(refused.contains("has no annotated candidate"), "{refused}");
}

#[test]
fn a_candidate_tagged_on_another_tag_still_names_its_commit() {
    // An annotated candidate made against an annotated tag points at a tag object, not at the
    // commit. Both it and the final tag are followed down to the commit.
    let repo = repo("nested");
    annotated(&repo.0, "base");
    git(
        &repo.0,
        &["tag", "-a", "v0.1.0-rc.1", "-m", "notes", "base"],
    );
    check(&repo.0, "v0.1.0-rc.1").expect("a nested candidate");
    annotated(&repo.0, "v0.1.0");
    check(&repo.0, "v0.1.0").expect("the final tag is on the candidate's commit");
}

#[test]
fn a_malformed_or_absent_tag_is_refused_by_the_check() {
    let repo = repo("malformed");
    annotated(&repo.0, "v0.1-rc1");
    let refused = check(&repo.0, "v0.1-rc1").expect_err("malformed");
    assert!(refused.contains("is not a release tag"), "{refused}");

    let refused = check(&repo.0, "v0.1.0-rc.1").expect_err("absent");
    assert!(refused.contains("is not in this repository"), "{refused}");
}

#[test]
fn a_final_tag_needs_a_candidate_on_its_own_commit() {
    // The candidate's commit: accepted.
    let repo = repo("final");
    annotated(&repo.0, "v0.1.0-rc.1");
    commit(&repo.0, "a fix");
    annotated(&repo.0, "v0.1.0-rc.2");
    annotated(&repo.0, "v0.1.0");
    let tag = check(&repo.0, "v0.1.0").expect("the final tag sits on rc.2's commit");
    assert!(!tag.is_candidate());

    // One commit past the last candidate: refused, however small the commit.
    let repo = self::repo("final-moved");
    annotated(&repo.0, "v0.1.0-rc.1");
    commit(&repo.0, "one more change");
    annotated(&repo.0, "v0.1.0");
    let refused = check(&repo.0, "v0.1.0").expect_err("no candidate on this commit");
    assert!(
        refused.contains("its last candidate `v0.1.0-rc.1` is on"),
        "{refused}"
    );

    // On a candidate a later one superseded: refused, or the release would lack rc.2's fix.
    let repo = self::repo("final-superseded");
    annotated(&repo.0, "v0.1.0-rc.1");
    git(
        &repo.0,
        &["tag", "-a", "v0.1.0", "-m", "notes", "v0.1.0-rc.1"],
    );
    commit(&repo.0, "a fix");
    annotated(&repo.0, "v0.1.0-rc.2");
    let refused = check(&repo.0, "v0.1.0").expect_err("rc.1 was superseded");
    assert!(
        refused.contains("its last candidate `v0.1.0-rc.2` is on"),
        "{refused}"
    );

    // No candidate at all, another release's candidate, or a lightweight one: refused.
    let repo = self::repo("final-bare");
    annotated(&repo.0, "v0.1.0");
    annotated(&repo.0, "v0.2.0-rc.1");
    lightweight(&repo.0, "v0.3.0-rc.1");
    annotated(&repo.0, "v0.3.0");
    for tag in ["v0.1.0", "v0.3.0"] {
        let refused = check(&repo.0, tag).expect_err(tag);
        assert!(refused.contains("has no annotated candidate"), "{refused}");
    }
}

#[test]
fn a_patch_release_needs_no_candidate() {
    let repo = repo("patch");
    annotated(&repo.0, "v0.1.1");
    check(&repo.0, "v0.1.1").expect("a patch release is tagged without a candidate");
}

/// Write what `cargo xtask dist` would: the operator tarball, named for `named` and carrying a
/// `VERSION` file that says `says`, and a `SHA256SUMS` that lists this build alone, replacing
/// any earlier one.
fn dist_with(dist: &Path, named: &str, says: &str) {
    let top = format!("wyrd-{named}-{RELEASE_TRIPLE}");
    std::fs::create_dir_all(dist.join(&top)).expect("stage");
    std::fs::write(
        dist.join(&top).join("VERSION"),
        format!("version: {says}\nflavor: fdb\nfoundationdb-clients: 7.3.77\n"),
    )
    .expect("write VERSION");
    let status = Command::new("tar")
        .args(["czf", &format!("{top}.tar.gz"), &top])
        .current_dir(dist)
        .status()
        .expect("spawn tar");
    assert!(status.success());
    std::fs::write(
        dist.join("SHA256SUMS"),
        format!(
            "{}  {top}.tar.gz\n{}  wyrd-{named}-fdb.oci.tar.gz\n",
            "0".repeat(64),
            "1".repeat(64)
        ),
    )
    .expect("write SHA256SUMS");
}

#[test]
fn the_built_version_must_be_the_tags() {
    let candidate = ReleaseTag::parse("v0.1.0-rc.1").unwrap();
    let release = ReleaseTag::parse("v0.1.0").unwrap();

    let scratch = Scratch::new("built");
    dist_with(&scratch.0, "0.1.0-rc.1", "0.1.0-rc.1");
    check_built(&scratch.0, &candidate).expect("the candidate's own build");
    // The final tag on the candidate's commit, built while `git describe` still answered the
    // candidate: the build names itself 0.1.0-rc.1 and is refused.
    let refused = check_built(&scratch.0, &release).expect_err("a candidate build");
    assert!(refused.contains("is not version 0.1.0"), "{refused}");
    assert!(refused.contains("wyrd-0.1.0-rc.1-"), "{refused}");

    // A build between tags, and nothing built at all.
    let scratch = Scratch::new("built-between");
    let refused = check_built(&scratch.0, &release).expect_err("nothing built");
    assert!(refused.contains(": nothing)"), "{refused}");
    dist_with(&scratch.0, "0.1.0+git.3.abc12de", "0.1.0+git.3.abc12de");
    check_built(&scratch.0, &release).expect_err("a build past the tag");

    // The name is right and the VERSION file is not.
    let scratch = Scratch::new("built-version-file");
    dist_with(&scratch.0, "0.1.0", "0.1.0-rc.1");
    let refused = check_built(&scratch.0, &release).expect_err("VERSION disagrees");
    assert!(refused.contains("VERSION file"), "{refused}");

    // A reused checkout: the final was built, then the candidate. Both tarballs are there, and
    // only the candidate is the build at hand.
    let scratch = Scratch::new("built-stale");
    dist_with(&scratch.0, "0.1.0", "0.1.0");
    dist_with(&scratch.0, "0.1.0-rc.1", "0.1.0-rc.1");
    check_built(&scratch.0, &candidate).expect("the last build");
    let refused = check_built(&scratch.0, &release).expect_err("an older build's tarball");
    assert!(refused.contains("is not version 0.1.0"), "{refused}");

    // No manifest at all.
    let scratch = Scratch::new("built-no-manifest");
    dist_with(&scratch.0, "0.1.0", "0.1.0");
    std::fs::remove_file(scratch.0.join("SHA256SUMS")).expect("remove the manifest");
    check_built(&scratch.0, &release).expect_err("no SHA256SUMS");

    let scratch = Scratch::new("built-final");
    dist_with(&scratch.0, "0.1.0", "0.1.0");
    check_built(&scratch.0, &release).expect("the final build");
}

/// The text of one job of a workflow: from its `  <job>:` line to the next job.
fn job<'a>(workflow: &'a str, name: &str) -> &'a str {
    let start = workflow
        .find(&format!("\n  {name}:\n"))
        .unwrap_or_else(|| panic!("no job `{name}`"));
    let body = &workflow[start + 1..];
    let end = body
        .match_indices("\n  ")
        .map(|(at, _)| at)
        .find(|&at| {
            let line = body[at + 1..].lines().next().unwrap_or("");
            at > 0 && line.starts_with("  ") && !line.starts_with("   ") && line.ends_with(':')
        })
        .unwrap_or(body.len());
    &body[..end]
}

fn position(text: &str, needle: &str) -> usize {
    text.find(needle)
        .unwrap_or_else(|| panic!("`{needle}` is missing"))
}

#[test]
fn release_yml_checks_the_tag_before_it_builds_and_the_version_before_it_signs() {
    let workflow = read(".github/workflows/release.yml");

    let tag = job(&workflow, "tag");
    assert!(tag.contains("    permissions:\n      contents: read\n    steps:"));
    assert!(tag.contains("          fetch-tags: true"));
    let grammar = position(tag, "cargo xtask release-tag kind \"$GITHUB_REF_NAME\"");
    let fetch = position(tag, "git fetch --force --no-tags origin");
    let check = position(tag, "cargo xtask release-tag check \"$GITHUB_REF_NAME\"");
    assert!(
        grammar < fetch && fetch < check,
        "grammar, then the tag as the remote holds it, then the check"
    );

    let release = job(&workflow, "release");
    assert!(
        release.contains("    needs: [tag, advisories]\n"),
        "nothing is built for a tag the check refused"
    );
    let fetch = position(release, "git fetch --force --no-tags origin");
    let recheck = position(
        release,
        "cargo xtask release-tag check \"$GITHUB_REF_NAME\"",
    );
    let head = position(
        release,
        "git rev-parse --verify \"refs/tags/$GITHUB_REF_NAME^{commit}\"",
    );
    let build = position(release, "run: cargo xtask dist --oci-archive");
    assert!(
        fetch < recheck && recheck < head && head < build,
        "a re-run of this job alone checks the tag again, as it is now"
    );
    let built = position(
        release,
        "run: cargo xtask release-tag built \"$GITHUB_REF_NAME\"",
    );
    let sign = position(release, "cosign sign-blob");
    let publish = position(release, "gh release create");
    assert!(fetch < build, "git describe must see the annotated tag");
    assert!(build < built && built < sign && sign < publish);

    let create = &release[publish..];
    assert!(
        release.contains("if [ \"$kind\" = candidate ]; then set -- --prerelease; else set --; fi"),
        "a candidate is published as a pre-release"
    );
    assert!(create.starts_with("gh release create \"$GITHUB_REF_NAME\" --verify-tag \"$@\""));
}

#[test]
fn the_gate_and_codeql_cover_release_branches() {
    let ci = read(".github/workflows/ci.yml");
    assert!(
        ci.contains(
            "on:\n  push:\n    branches: [main, \"release/**\"]\n  pull_request:\n    types:"
        ),
        "ci.yml runs on pushes to release branches, and on every pull request"
    );
    let codeql = read(".github/workflows/codeql.yml");
    assert!(
        codeql.contains(
            "on:\n  push:\n    branches: [main, \"release/**\"]\n  pull_request:\n    branches: [main, \"release/**\"]\n"
        ),
        "codeql.yml scans pushes and pull requests to release branches"
    );
}
