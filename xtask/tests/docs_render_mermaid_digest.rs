//! The docs renderer publishes `assets/mermaid.min.js` only when its bytes match the
//! SHA-256 committed beside the pinned version (#282).
//!
//! The library reaches the site from three sources: the download, the `.cache/` file and the
//! file `MERMAID_JS` names. Each has a leg with wrong bytes and one with the right ones.
//! Every leg drives `docs/publishing/tools/render_site.py` itself. None uses the network or
//! the checkout's own `.cache/`: the "CDN" is a `file://` URL into a scratch directory, and
//! the expected digest is that of [`GENUINE`].

#![forbid(unsafe_code)]

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// Stands in for the genuine library, by replacing the renderer's expected digest.
const GENUINE: &str = "genuine mermaid";
const GENUINE_SHA256: &str = "e1f265b48e98c450fe76d9757d0b74e6306c7008267914e40e54de162d1fe8c0";
const TAMPERED: &str = "tampered";
const TAMPERED_SHA256: &str = "d121be3103007b41edf96f8262925f8c7d61894afe9a041843b631f69445bc57";
/// Wrong bytes that differ from [`TAMPERED`], for a leg where two sources are bad.
const TAMPERED_DOWNLOAD: &str = "tampered download";
const TAMPERED_DOWNLOAD_SHA256: &str =
    "001b2d261d25c8f393ce6e19976207a8cde498370dd01dc93a683f21e84cce7e";

/// Runs the renderer's own `ensure_mermaid` against a scratch root.
/// argv: tools directory, scratch root, expected digest, eviction (see [`Evict`]).
const DRIVER: &str = r#"
import sys
from pathlib import Path

tools, root, digest, evict = sys.argv[1:]
root = Path(root)
sys.path.insert(0, tools)
import render_site

render_site.REPO_ROOT = root
render_site.MERMAID_URL = (root / "cdn.js").as_uri()
render_site.MERMAID_SHA256 = digest

if evict != "never":
    read_bytes = Path.read_bytes

    def evicting_read(path):
        # The first read of the cache entry: another render deletes it around this one's.
        if path.parent != root / ".cache":
            return read_bytes(path)
        Path.read_bytes = read_bytes
        if evict == "before-read":
            path.unlink()
        data = read_bytes(path)
        if evict == "after-read":
            path.unlink()
        return data

    Path.read_bytes = evicting_read

renderer = render_site.Renderer(root / "site")
renderer.needs_mermaid = True
renderer.ensure_mermaid()
"#;

/// When another render deletes the shared cache entry, relative to this render's read of it.
#[derive(Clone, Copy)]
enum Evict {
    Never,
    BeforeRead,
    AfterRead,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask crate is nested under the workspace root")
        .to_path_buf()
}

/// Whether the renderer's packages are installed, by the rule `docs_check`
/// (`xtask/src/main.rs`) follows: without them the leg fails in CI and is skipped with a
/// warning locally.
fn renderer_deps_present() -> bool {
    static PRESENT: OnceLock<bool> = OnceLock::new();
    *PRESENT.get_or_init(|| {
        let present = Command::new("python3")
            .args(["-c", "import markdown_it, yaml"])
            .output()
            .is_ok_and(|o| o.status.success());
        if !present && std::env::var_os("CI").is_none() {
            // Not `eprintln!`: the test harness hides that output when a test passes, so a
            // run that checked nothing would look like a full pass.
            writeln!(
                std::io::stderr(),
                "\nwarning: docs renderer deps not installed; every docs_render_mermaid_digest \
                 test is SKIPPED and proves nothing, although it reports `ok`. Install them with \
                 `pip install \"markdown-it-py[linkify]==3.0.0\" \"PyYAML==6.0.2\"`."
            )
            .expect("write the skip warning");
        }
        present
    })
}

/// A scratch root for one leg, removed on drop. Holds what the renderer may read and write.
struct Scratch(PathBuf);

impl Scratch {
    /// `None` when the leg must be skipped (see [`renderer_deps_present`]).
    fn new(leg: &str) -> Option<Self> {
        if !renderer_deps_present() {
            assert!(
                std::env::var_os("CI").is_none(),
                "the docs renderer deps (markdown-it-py, PyYAML) are not installed but are \
                 required in CI"
            );
            return None;
        }
        let root = std::env::temp_dir().join(format!("wyrd-mermaid-{leg}-{}", std::process::id()));
        // A killed run leaves its directory behind, and process ids are reused.
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create the scratch root");
        Some(Self(root))
    }

    /// What the renderer's download returns.
    fn cdn(self, bytes: &str) -> Self {
        std::fs::write(self.0.join("cdn.js"), bytes).expect("write the file:// download");
        self
    }

    fn cache(self, bytes: &str) -> Self {
        std::fs::create_dir_all(self.0.join(".cache")).expect("create the cache directory");
        std::fs::write(self.cache_path(), bytes).expect("write the cache entry");
        self
    }

    /// The file `MERMAID_JS` names, in legs that set it.
    fn user_file(self, bytes: &str) -> Self {
        std::fs::write(self.user_path(), bytes).expect("write the MERMAID_JS file");
        self
    }

    /// The name `render_site.py` gives its cache entry, so it carries the pinned version.
    fn cache_path(&self) -> PathBuf {
        let script = workspace_root().join("docs/publishing/tools/render_site.py");
        let script = std::fs::read_to_string(script).expect("read render_site.py");
        let version = script
            .lines()
            .find_map(|line| line.strip_prefix("MERMAID_VERSION = "))
            .expect("render_site.py pins MERMAID_VERSION")
            .trim_matches('"');
        self.0.join(format!(".cache/mermaid-{version}.min.js"))
    }

    fn user_path(&self) -> PathBuf {
        self.0.join("user.js")
    }

    fn published(&self) -> Option<String> {
        std::fs::read_to_string(self.0.join("site/assets/mermaid.min.js")).ok()
    }

    fn cached(&self) -> Option<String> {
        std::fs::read_to_string(self.cache_path()).ok()
    }

    /// `ensure_mermaid` with `MERMAID_JS` unset: the cache and download sources.
    fn ensure_mermaid(&self, evict: Evict) -> Outcome {
        run(self.driver(evict).env_remove("MERMAID_JS"))
    }

    fn driver(&self, evict: Evict) -> Command {
        let mut command = Command::new("python3");
        command
            .args(["-B", "-c", DRIVER])
            .arg(workspace_root().join("docs/publishing/tools"))
            .arg(&self.0)
            .arg(GENUINE_SHA256)
            .arg(match evict {
                Evict::Never => "never",
                Evict::BeforeRead => "before-read",
                Evict::AfterRead => "after-read",
            });
        command
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Outcome {
    success: bool,
    stderr: String,
}

fn run(command: &mut Command) -> Outcome {
    let output = command.output().expect("spawn python3");
    Outcome {
        success: output.status.success(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

impl Outcome {
    #[track_caller]
    fn assert_accepted(&self) {
        assert!(self.success, "the render must succeed: {}", self.stderr);
    }

    /// Refused for its digest, not by some unrelated failure: the error names all of `named`.
    #[track_caller]
    fn assert_refused_naming(&self, named: &[&str]) {
        assert!(!self.success, "the render must fail: {}", self.stderr);
        for part in named {
            assert!(
                self.stderr.contains(part),
                "the error must name {part:?}: {}",
                self.stderr
            );
        }
    }
}

// ─── MERMAID_JS ─────────────────────────────────────────────────────────────────

/// The whole script, as an operator runs it, against its own committed digest.
#[test]
fn render_refuses_a_wrong_mermaid_js_file() {
    let Some(scratch) = Scratch::new("env-wrong") else {
        return;
    };
    let scratch = scratch.user_file(TAMPERED);
    let user_file = scratch.user_path();
    let outcome = run(Command::new("python3")
        .arg("-B")
        .arg(workspace_root().join("docs/publishing/tools/render_site.py"))
        .arg("--out")
        .arg(scratch.0.join("site"))
        .env("MERMAID_JS", &user_file));

    assert_eq!(scratch.published(), None, "wrong bytes must not be output");
    outcome.assert_refused_naming(&["MERMAID_JS", &user_file.to_string_lossy(), TAMPERED_SHA256]);
    assert_eq!(
        std::fs::read_to_string(&user_file).ok().as_deref(),
        Some(TAMPERED),
        "the user's file must be left as it was"
    );
}

/// The user's wrong file is refused even where a good download could stand in for it.
#[test]
fn wrong_mermaid_js_file_is_not_replaced_by_a_download() {
    let Some(scratch) = Scratch::new("env-wrong-cdn-good") else {
        return;
    };
    let scratch = scratch.user_file(TAMPERED).cdn(GENUINE);
    let user_file = scratch.user_path();
    let outcome = run(scratch.driver(Evict::Never).env("MERMAID_JS", &user_file));

    assert_eq!(scratch.published(), None, "wrong bytes must not be output");
    outcome.assert_refused_naming(&[
        &user_file.to_string_lossy(),
        GENUINE_SHA256,
        TAMPERED_SHA256,
    ]);
    assert_eq!(
        std::fs::read_to_string(&user_file).ok().as_deref(),
        Some(TAMPERED),
        "the user's file must be left as it was"
    );
}

#[test]
fn genuine_mermaid_js_file_is_published() {
    let Some(scratch) = Scratch::new("env-good") else {
        return;
    };
    // The cache and the download are both wrong, so only the user's file can be the source.
    let scratch = scratch.user_file(GENUINE).cache(TAMPERED).cdn(TAMPERED);
    let outcome = run(scratch
        .driver(Evict::Never)
        .env("MERMAID_JS", scratch.user_path()));

    outcome.assert_accepted();
    assert_eq!(scratch.published().as_deref(), Some(GENUINE));
}

// ─── the download ───────────────────────────────────────────────────────────────

#[test]
fn wrong_download_is_neither_published_nor_cached() {
    let Some(scratch) = Scratch::new("cdn-wrong") else {
        return;
    };
    let scratch = scratch.cdn(TAMPERED);
    let outcome = scratch.ensure_mermaid(Evict::Never);

    assert_eq!(scratch.published(), None, "wrong bytes must not be output");
    assert_eq!(scratch.cached(), None, "wrong bytes must not be cached");
    outcome.assert_refused_naming(&["file://", "cdn.js", GENUINE_SHA256, TAMPERED_SHA256]);
}

#[test]
fn genuine_download_is_published_and_cached() {
    let Some(scratch) = Scratch::new("cdn-good") else {
        return;
    };
    let scratch = scratch.cdn(GENUINE);

    scratch.ensure_mermaid(Evict::Never).assert_accepted();
    assert_eq!(scratch.published().as_deref(), Some(GENUINE));
    assert_eq!(scratch.cached().as_deref(), Some(GENUINE));
}

// ─── the cache ──────────────────────────────────────────────────────────────────

#[test]
fn genuine_cache_entry_is_published_without_a_download() {
    let Some(scratch) = Scratch::new("cache-good") else {
        return;
    };
    let scratch = scratch.cache(GENUINE).cdn(TAMPERED);

    scratch.ensure_mermaid(Evict::Never).assert_accepted();
    assert_eq!(scratch.published().as_deref(), Some(GENUINE));
}

/// The bytes published are the bytes that were checked, not a second read of a file that
/// another render may have changed since.
#[test]
fn cache_entry_is_not_read_again_after_the_check() {
    let Some(scratch) = Scratch::new("cache-good-gone-after") else {
        return;
    };
    let scratch = scratch.cache(GENUINE).cdn(TAMPERED);

    scratch.ensure_mermaid(Evict::AfterRead).assert_accepted();
    assert_eq!(scratch.published().as_deref(), Some(GENUINE));
}

#[test]
fn wrong_cache_entry_is_replaced_by_a_genuine_download() {
    let Some(scratch) = Scratch::new("cache-wrong-cdn-good") else {
        return;
    };
    let scratch = scratch.cache(TAMPERED).cdn(GENUINE);
    let outcome = scratch.ensure_mermaid(Evict::Never);

    assert_eq!(scratch.published().as_deref(), Some(GENUINE));
    assert_eq!(scratch.cached().as_deref(), Some(GENUINE));
    outcome.assert_accepted();
    assert!(
        outcome.stderr.contains(TAMPERED_SHA256),
        "the wrong cache entry must be reported: {}",
        outcome.stderr
    );
}

#[test]
fn wrong_cache_entry_and_wrong_download_fail_the_render() {
    let Some(scratch) = Scratch::new("cache-wrong-cdn-wrong") else {
        return;
    };
    let scratch = scratch.cache(TAMPERED).cdn(TAMPERED_DOWNLOAD);
    let outcome = scratch.ensure_mermaid(Evict::Never);

    assert_eq!(scratch.published(), None, "wrong bytes must not be output");
    assert_ne!(
        scratch.cached().as_deref(),
        Some(TAMPERED_DOWNLOAD),
        "wrong bytes from a download must not be cached"
    );
    outcome.assert_refused_naming(&["cdn.js", GENUINE_SHA256, TAMPERED_DOWNLOAD_SHA256]);
}

/// Renders with separate output directories still share `.cache/`. An entry another one
/// deletes, just before or just after this one reads it, is a miss and not a crash.
#[test]
fn cache_entry_deleted_by_another_render_is_downloaded_again() {
    for (leg, evict) in [
        ("cache-gone-before", Evict::BeforeRead),
        ("cache-gone-after", Evict::AfterRead),
    ] {
        let Some(scratch) = Scratch::new(leg) else {
            return;
        };
        let scratch = scratch.cache(TAMPERED).cdn(GENUINE);

        scratch.ensure_mermaid(evict).assert_accepted();
        assert_eq!(scratch.published().as_deref(), Some(GENUINE), "{leg}");
        assert_eq!(scratch.cached().as_deref(), Some(GENUINE), "{leg}");
    }
}
