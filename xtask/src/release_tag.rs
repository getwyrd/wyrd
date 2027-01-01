//! What `release.yml` checks about the tag it was started by (proposal 0018 section 6, #1308).
//!
//! A `v*` tag builds, signs and publishes artifacts, so a wrong tag publishes something people
//! may install. The release workflow therefore refuses, before it builds anything:
//!
//! - a tag that is not `vX.Y.Z` or `vX.Y.Z-rc.N` ([`ReleaseTag::parse`]);
//! - a lightweight tag: every release tag is annotated and carries its release notes, and
//!   `git describe` prefers an annotated tag, so a lightweight `v0.1.0` beside an annotated
//!   `v0.1.0-rc.1` would build a final release that calls itself `0.1.0-rc.1`;
//! - a final `vX.Y.0` that is not on the commit of its last candidate, the `vX.Y.0-rc.N` with
//!   the highest N: the final tag goes on the commit that was tested.
//!
//! And after the build it refuses to publish artifacts whose version is not the tag's
//! ([`check_built`]).
//!
//! The rules live here rather than in the workflow's YAML so that they run on a laptop and are
//! tested (`xtask/tests/release_tag.rs`); the workflow only calls `cargo xtask release-tag`.

use std::fmt;
use std::path::Path;
use std::process::Command;

use crate::dist::DIST_DIR;

/// The triple in the operator tarball's name for the image build `release.yml` runs
/// (`cargo xtask dist` without `--host`).
pub const RELEASE_TRIPLE: &str = "x86_64-unknown-linux-gnu";

/// A release tag: `vX.Y.Z`, or the candidate `vX.Y.Z-rc.N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseTag {
    major: u64,
    minor: u64,
    patch: u64,
    candidate: Option<u64>,
}

impl ReleaseTag {
    /// Parse a tag name. Accepts exactly `vX.Y.Z` and `vX.Y.Z-rc.N`: decimal numbers with no
    /// sign and no leading zero, and N from 1. Anything else is refused, never repaired —
    /// `v0.1-rc1`, `v0.1.0-rc1`, `v0.1.0-beta.1`, `0.1.0`, `v0.1.0+build` included.
    pub fn parse(tag: &str) -> Result<Self, String> {
        let refuse = |why: &str| {
            Err(format!(
                "`{tag}` is not a release tag ({why}); a release tag is vX.Y.Z or vX.Y.Z-rc.N"
            ))
        };
        let Some(rest) = tag.strip_prefix('v') else {
            return refuse("it does not start with `v`");
        };
        let (core, candidate) = match rest.split_once('-') {
            None => (rest, None),
            Some((core, pre)) => {
                let Some(n) = pre.strip_prefix("rc.") else {
                    return refuse("the only pre-release part allowed is `rc.N`");
                };
                match number(n) {
                    Some(0) => return refuse("candidates are numbered from 1"),
                    Some(n) => (core, Some(n)),
                    None => return refuse("the candidate number is not a plain decimal number"),
                }
            }
        };
        let parts: Vec<&str> = core.split('.').collect();
        let [major, minor, patch] = parts.as_slice() else {
            return refuse("the version does not have three parts");
        };
        match (number(major), number(minor), number(patch)) {
            (Some(major), Some(minor), Some(patch)) => Ok(Self {
                major,
                minor,
                patch,
                candidate,
            }),
            _ => refuse("a version part is not a plain decimal number"),
        }
    }

    /// The version a build of this tag must report: the tag without its `v`.
    pub fn version(&self) -> String {
        let Self {
            major,
            minor,
            patch,
            ..
        } = self;
        match self.candidate {
            Some(n) => format!("{major}.{minor}.{patch}-rc.{n}"),
            None => format!("{major}.{minor}.{patch}"),
        }
    }

    /// Whether the tag is a candidate, which is published as a GitHub pre-release.
    pub fn is_candidate(&self) -> bool {
        self.candidate.is_some()
    }

    /// Whether the tag is a final `vX.Y.0`, which goes on its last candidate's commit. A patch
    /// release (`vX.Y.Z`, Z from 1) needs none.
    pub fn needs_candidate(&self) -> bool {
        self.candidate.is_none() && self.patch == 0
    }

    /// Whether `self` is a candidate of the final release `release`: the same `X.Y.Z`.
    pub fn is_candidate_of(&self, release: &ReleaseTag) -> bool {
        self.is_candidate()
            && !release.is_candidate()
            && (self.major, self.minor, self.patch) == (release.major, release.minor, release.patch)
    }
}

impl fmt::Display for ReleaseTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.version())
    }
}

/// A plain decimal number: ASCII digits only, no leading zero except `0` itself, inside `u64`.
fn number(text: &str) -> Option<u64> {
    let plain = !text.is_empty()
        && text.bytes().all(|b| b.is_ascii_digit())
        && (text == "0" || !text.starts_with('0'));
    if plain {
        text.parse().ok()
    } else {
        None
    }
}

/// One tag of the repository: its name and whether it is annotated. A tag is annotated only
/// if its ref names a tag object that carries the ref's own name: a ref that names another
/// tag's object (`git tag v0.1.0 v0.1.0-rc.1^{tag}`) is a lightweight alias, with no release
/// notes of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagRef {
    pub name: String,
    pub annotated: bool,
}

/// Every tag of the repository at `root`.
fn tags(root: &Path) -> Result<Vec<TagRef>, String> {
    // Tab-separated: the name a tag object carries is empty for a lightweight tag.
    let listed = git(
        root,
        &[
            "for-each-ref",
            "--format=%(objecttype)%09%(tag)%09%(refname:strip=2)",
            "refs/tags",
        ],
    )?;
    Ok(listed
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, '\t');
            let (kind, carried, name) = (fields.next()?, fields.next()?, fields.next()?);
            Some(TagRef {
                name: name.to_string(),
                annotated: kind == "tag" && carried == name,
            })
        })
        .collect())
}

/// The commit a tag names, through however many tag objects.
fn commit_of(root: &Path, name: &str) -> Result<String, String> {
    git(
        root,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/tags/{name}^{{commit}}"),
        ],
    )
    .map_err(|e| format!("tag `{name}` does not name a commit: {e}"))
}

/// The last candidate of the final tag `release` among `tags`: the annotated `vX.Y.Z-rc.N`
/// with the highest N. Pure. A lightweight candidate does not count: this same check refused
/// to publish it.
pub fn last_candidate<'a>(release: &ReleaseTag, tags: &'a [TagRef]) -> Option<&'a TagRef> {
    tags.iter()
        .filter(|tag| tag.annotated)
        .filter_map(|tag| {
            let parsed = ReleaseTag::parse(&tag.name).ok()?;
            let number = parsed
                .candidate
                .filter(|_| parsed.is_candidate_of(release))?;
            Some((number, tag))
        })
        .max_by_key(|(number, _)| *number)
        .map(|(_, tag)| tag)
}

fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|e| format!("release-tag: spawn git {}: {e}", args.join(" ")))?;
    if !out.status.success() {
        return Err(format!(
            "release-tag: git {} failed ({}): {}",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Check the tag `name` in the repository at `root` before anything is built: its grammar, that
/// it is annotated and names a commit, and, for a final `vX.Y.0`, that it sits on the commit of
/// its last annotated candidate. Reads the local repository only, so the caller must have fetched
/// the tags as they are on the remote.
pub fn check(root: &Path, name: &str) -> Result<ReleaseTag, String> {
    // The grammar first: only a name that passed it is handed to git.
    let tag = ReleaseTag::parse(name)?;
    let tags = tags(root)?;
    let Some(found) = tags.iter().find(|found| found.name == name) else {
        return Err(format!("tag `{name}` is not in this repository"));
    };
    if !found.annotated {
        return Err(format!(
            "tag `{name}` is lightweight, or names another tag's object; a release tag is \
             annotated (`git tag -a`) and carries its own release notes"
        ));
    }
    let commit = commit_of(root, name)?;

    if tag.needs_candidate() {
        let Some(last) = last_candidate(&tag, &tags) else {
            return Err(format!(
                "final tag `{name}` has no annotated candidate `{name}-rc.N`; the final tag goes \
                 on the commit the last candidate tested"
            ));
        };
        let tested = commit_of(root, &last.name)?;
        if tested != commit {
            return Err(format!(
                "final tag `{name}` is on commit {commit}, but its last candidate `{}` is on \
                 {tested}; the final tag goes on the commit the last candidate tested",
                last.name
            ));
        }
    }
    Ok(tag)
}

/// Check that what `cargo xtask dist` last built under `dist` is the tag's version: the
/// operator tarball its `SHA256SUMS` lists is named for the tag's version, and that tarball's
/// `VERSION` file says it. (`release.yml`'s installer smoke then holds the shipped binary to
/// that `VERSION` file.) So a build that named itself for another version — a `git describe`
/// that found another tag — is refused before anything is signed or published.
///
/// `SHA256SUMS` is read because it names the last build alone: `dist` rewrites it on every
/// run and leaves earlier tarballs where they are, so a tarball of the right name can be an
/// older build's.
pub fn check_built(dist: &Path, tag: &ReleaseTag) -> Result<(), String> {
    let version = tag.version();
    let top = format!("wyrd-{version}-{RELEASE_TRIPLE}");
    let name = format!("{top}.tar.gz");
    let tarball = dist.join(&name);
    let sums = std::fs::read_to_string(dist.join("SHA256SUMS")).unwrap_or_default();
    let suffix = format!("-{RELEASE_TRIPLE}.tar.gz");
    let built: Vec<&str> = sums
        .lines()
        .filter_map(|line| line.split_whitespace().nth(1))
        .filter(|listed| listed.ends_with(&suffix))
        .collect();
    if built != [name.as_str()] || !tarball.is_file() {
        let found = built_names(dist);
        return Err(format!(
            "the build is not version {version}: SHA256SUMS lists the operator tarball(s) \
             {built:?}, not {name} alone (in {}: {found}). The version comes from `git \
             describe`, so another tag was nearer than `{tag}`",
            dist.display()
        ));
    }
    let out = Command::new("tar")
        .arg("-xzOf")
        .arg(&tarball)
        .arg(format!("{top}/VERSION"))
        .output()
        .map_err(|e| format!("release-tag: spawn tar: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "release-tag: cannot read {top}/VERSION from {}: {}",
            tarball.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let shipped: Vec<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("version: "))
        .collect();
    if shipped != [version.as_str()] {
        return Err(format!(
            "the build is not version {version}: the VERSION file in {} says {shipped:?}",
            tarball.display()
        ));
    }
    Ok(())
}

/// The artifact names under `dist`, for the message of a failed [`check_built`].
fn built_names(dist: &Path) -> String {
    let mut names: Vec<String> = std::fs::read_dir(dist)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tar.gz"))
        .collect();
    names.sort();
    if names.is_empty() {
        "nothing".to_string()
    } else {
        names.join(", ")
    }
}

const USAGE: &str = "usage: cargo xtask release-tag <check|built|kind> <tag>\n\
    \x20 check  refuse a tag that is malformed, lightweight, or a final vX.Y.0 that is not on \
    its last candidate's commit\n\
    \x20 built  refuse a target/dist whose version is not the tag's (run after `cargo xtask dist`)\n\
    \x20 kind   print `candidate` or `release` for a well-formed tag";

/// The `cargo xtask release-tag` entry point, run from the workspace `root`.
pub fn run(root: &Path, args: &[String]) -> Result<(), String> {
    let [action, name] = args else {
        return Err(USAGE.to_string());
    };
    match action.as_str() {
        "check" => {
            let tag = check(root, name)?;
            println!(
                "release-tag: {tag} is a well-formed, annotated {} tag; builds must report {}",
                kind(&tag),
                tag.version()
            );
            Ok(())
        }
        "built" => {
            let tag = ReleaseTag::parse(name)?;
            check_built(&root.join(DIST_DIR), &tag)?;
            println!("release-tag: the build is version {}", tag.version());
            Ok(())
        }
        "kind" => {
            println!("{}", kind(&ReleaseTag::parse(name)?));
            Ok(())
        }
        _ => Err(USAGE.to_string()),
    }
}

/// `candidate` or `release`: what `release.yml` reads to decide on `--prerelease`.
pub fn kind(tag: &ReleaseTag) -> &'static str {
    if tag.is_candidate() {
        "candidate"
    } else {
        "release"
    }
}
