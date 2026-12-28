//! Documentation source is data: nothing written in it runs on the published site (#284).
//!
//! Every leg drives `docs/publishing/tools/render_site.py` itself, on input of its own. That
//! script is the only file read under `docs/`; the templates and pages come from a scratch
//! directory. CI skips this test when only the rest of `docs/` changes, so it must not depend
//! on anything there.

#![forbid(unsafe_code)]

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use serde_json::{json, Value};

/// Calls one function of the renderer and prints what it returns.
/// argv: tools directory, scratch root, function, its argument as JSON.
const DRIVER: &str = r#"
import json
import sys
from pathlib import Path

tools, root, function, argument = sys.argv[1:]
root = Path(root)
argument = json.loads(argument)
sys.path.insert(0, tools)
try:
    import render_site
except Exception as error:
    sys.exit(f"setup: cannot import the docs renderer: {error!r}")

render_site.DOCS_ROOT = root / "docs"
render_site.HOME_DATA = root / "docs/index.yml"
render_site.REFERENCES_DATA = root / "docs/references.yml"
render_site.SITE_DIR = root / "static"
render_site.TEMPLATE = root / "page.html"
render_site.HOME_TEMPLATE = root / "home.html"
# The library's download has its own test, docs_render_mermaid_digest.rs.
render_site.Renderer.ensure_mermaid = lambda self: None

renderer = render_site.Renderer(root / "site")
if function == "check":  # what `render_site.py --check` runs
    sys.exit(renderer.run(check=True))
elif function == "render_markdown":
    print(renderer.render_markdown("design/specs/page.md", argument)[0], end="")
else:
    print(getattr(renderer, function)(argument), end="")
"#;

fn tools() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask crate is nested under the workspace root")
        .join("docs/publishing/tools")
}

/// Whether the renderer's packages are installed, by the rule `docs_check`
/// (`xtask/src/main.rs`) follows: without them the test fails in CI and is skipped with a
/// warning locally.
fn renderer_deps_present() -> bool {
    static PRESENT: OnceLock<bool> = OnceLock::new();
    let present = *PRESENT.get_or_init(|| {
        let present = Command::new("python3")
            .args(["-c", "import markdown_it, yaml"])
            .output()
            .is_ok_and(|o| o.status.success());
        if !present && std::env::var_os("CI").is_none() {
            // Not `eprintln!`: the test harness hides that output when a test passes, so a
            // run that checked nothing would look like a full pass.
            writeln!(
                std::io::stderr(),
                "\nwarning: docs renderer deps not installed; every docs_render_raw_html test \
                 is SKIPPED and proves nothing, although it reports `ok`. Install them with \
                 `pip install \"markdown-it-py[linkify]==3.0.0\" \"PyYAML==6.0.2\"`."
            )
            .expect("write the skip warning");
        }
        present
    });
    assert!(
        present || std::env::var_os("CI").is_none(),
        "setup: the docs renderer deps (markdown-it-py, PyYAML) are not installed but are \
         required in CI"
    );
    present
}

/// The renderer on a scratch checkout, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    /// `None` when the leg must be skipped (see [`renderer_deps_present`]).
    fn new(leg: &str) -> Option<Self> {
        if !renderer_deps_present() {
            return None;
        }
        let root = std::env::temp_dir().join(format!("wyrd-raw-html-{leg}-{}", std::process::id()));
        // A killed run leaves its directory behind, and process ids are reused.
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("static")).expect("create the scratch root");
        let scratch = Self(root);
        Some(
            scratch
                .file("page.html", "{{TITLE}}|{{DESCRIPTION}}|{{CONTENT}}")
                .file(
                    "home.html",
                    "{{TITLE}}|{{DESCRIPTION}}|{{OG_TITLE}}|{{OG_DESCRIPTION}}|{{CONTENT}}",
                )
                .file("docs/NAME.md", "# Name\n")
                .file("docs/design/README.md", "# Hub\n"),
        )
    }

    fn file(self, path: &str, text: &str) -> Self {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().expect("a path under the root"))
            .expect("create the parent directory");
        std::fs::write(path, text).expect("write a scratch file");
        self
    }

    fn call(&self, function: &str, argument: &Value) -> Outcome {
        let output = Command::new("python3")
            .args(["-B", "-X", "utf8", "-c", DRIVER])
            .arg(tools())
            .arg(&self.0)
            .arg(function)
            .arg(argument.to_string())
            .output()
            .expect("setup: spawn python3");
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!stderr.starts_with("setup:"), "{stderr}");
        Outcome {
            success: output.status.success(),
            stdout: String::from_utf8(output.stdout).expect("the renderer prints UTF-8"),
            stderr,
        }
    }

    /// What `function` returns; it must not fail.
    #[track_caller]
    fn html(&self, function: &str, argument: &Value) -> String {
        let outcome = self.call(function, argument);
        assert!(outcome.success, "{function} failed: {}", outcome.stderr);
        outcome.stdout
    }

    /// `render_site.py --check` over the scratch docs.
    fn check(&self) -> Outcome {
        self.call("check", &Value::Null)
    }

    fn page(&self, path: &str) -> String {
        std::fs::read_to_string(self.0.join("site").join(path)).expect("read a rendered page")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Outcome {
    success: bool,
    stdout: String,
    stderr: String,
}

/// `index.yml` content with `text` in every text field.
fn home(text: &str) -> Value {
    json!({
        "hero": {
            "status": text, "title": text, "lede": text, "pron": text,
            "ctas": [{ "label": text, "href": "/adr/" }],
        },
        "sections": [{
            "eyebrow": text, "heading": text, "body": [text],
            "props": [{ "term": text, "desc": text }],
            "norns": [{ "name": text, "gloss": text, "role": text }],
            "note": text, "quote": text,
        }],
    })
}
const HOME_TEXT_FIELDS: usize = 15;

/// `references.yml` content with `text` in every text field.
fn references(text: &str) -> Value {
    json!({
        "meta": { "title": text },
        "intro": text,
        "groups": [{
            "heading": text, "intro": text,
            "items": [{ "title": text, "href": "/adr/", "note": text }],
        }],
    })
}
const REFERENCES_TEXT_FIELDS: usize = 6;

/// The two functions that render an `href` field, each with one that is `href`.
fn with_href(href: &str) -> [(&'static str, Value); 2] {
    [
        (
            "home_content",
            json!({ "hero": { "ctas": [{ "label": "go", "href": href }] } }),
        ),
        (
            "references_content",
            json!({ "groups": [{ "items": [{ "title": "go", "href": href }] }] }),
        ),
    ]
}

// ─── raw HTML ───────────────────────────────────────────────────────────────────

/// Every function that renders text escapes `raw` to `text`, everywhere it stands.
#[track_caller]
fn assert_shown_as_text(scratch: &Scratch, raw: &str, text: &str) {
    // In a document at the start of a line and inside one: the parser has a rule for each.
    let document = format!("{raw}\n\nsee {raw}\n");
    let published: Vec<String> = [
        ("render_markdown", json!(document), 2),
        ("inline", json!(raw), 1),
        ("home_content", home(raw), HOME_TEXT_FIELDS),
        (
            "references_content",
            references(raw),
            REFERENCES_TEXT_FIELDS,
        ),
    ]
    .into_iter()
    .filter_map(|(function, argument, places)| {
        let html = scratch.html(function, &argument);
        let escaped = !html.contains(raw) && html.matches(text).count() == places;
        (!escaped).then(|| format!("--- {function}:\n{html}"))
    })
    .collect();
    assert!(
        published.is_empty(),
        "{raw} must read as text in every place:\n{}",
        published.join("\n")
    );
}

#[test]
fn a_script_block_is_shown_as_text() {
    let Some(scratch) = Scratch::new("script") else {
        return;
    };
    assert_shown_as_text(
        &scratch,
        "<script>alert(1)</script>",
        "&lt;script&gt;alert(1)&lt;/script&gt;",
    );
}

#[test]
fn an_image_with_an_event_handler_is_shown_as_text() {
    let Some(scratch) = Scratch::new("image") else {
        return;
    };
    assert_shown_as_text(
        &scratch,
        "<img src=x onerror=alert(1)>",
        "&lt;img src=x onerror=alert(1)&gt;",
    );
}

// ─── href fields ────────────────────────────────────────────────────────────────

#[test]
fn a_script_href_fails_the_build() {
    let Some(scratch) = Scratch::new("href-script") else {
        return;
    };
    let mut wrong = Vec::new();
    for (href, named) in [
        ("javascript:alert(1)", "'javascript:alert(1)'"),
        ("JavaScript:alert(1)", "'JavaScript:alert(1)'"),
        ("vbscript:alert(1)", "'vbscript:alert(1)'"),
        ("data:text/html,alert", "'data:text/html,alert'"),
        // A browser drops a leading control or space, and a tab or newline anywhere.
        (" javascript:alert(1)", "' javascript:alert(1)'"),
        ("\u{1}javascript:alert(1)", r"'\x01javascript:alert(1)'"),
        ("java\tscript:alert(1)", r"'java\tscript:alert(1)'"),
        ("javascript\n:alert(1)", r"'javascript\n:alert(1)'"),
    ] {
        for (function, data) in with_href(href) {
            let outcome = scratch.call(function, &data);
            if outcome.success || !outcome.stderr.contains(&format!("href {named}")) {
                let link = outcome.stdout.lines().find(|line| line.contains("href="));
                wrong.push(format!(
                    "{function}, {href:?}: published {link:?}, stderr {:?}",
                    outcome.stderr
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "each of these must fail the build with the href named:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn an_ordinary_href_is_published_as_it_is() {
    let Some(scratch) = Scratch::new("href-ordinary") else {
        return;
    };
    for (href, attribute) in [
        ("/adr/", "/adr/"),
        ("https://etcd.io/", "https://etcd.io/"),
        (
            "https://etcd.io/?a=1&b=2#c",
            "https://etcd.io/?a=1&amp;b=2#c",
        ),
    ] {
        for (function, data) in with_href(href) {
            let html = scratch.html(function, &data);
            assert!(
                html.contains(&format!(r#"href="{attribute}">go</a>"#)),
                "{function}: {html}"
            );
        }
    }
}

// ─── text and file names on an assembled page ───────────────────────────────────

/// Filled one after another, a title that reads `{{CONTENT}}` would put the page's markup
/// inside the attributes the title is written to, where its first quote ends the value.
#[test]
fn a_template_slot_named_in_text_is_not_filled() {
    let Some(scratch) = Scratch::new("slots") else {
        return;
    };
    let scratch = scratch
        .file(
            "docs/design/specs/slots.md",
            "# {{DESCRIPTION}}\n\n{{CONTENT}} and {{SCRIPTS}}\n",
        )
        .file(
            "docs/index.yml",
            r#"meta: { title: "{{DESCRIPTION}}", description: "{{OG_TITLE}}", og_title: "{{CONTENT}}", og_description: "{{CONTENT}}" }"#,
        );
    let outcome = scratch.check();
    assert!(outcome.success, "{}", outcome.stderr);

    assert_eq!(
        scratch.page("specs/slots.html"),
        "{{DESCRIPTION}}|{{CONTENT}} and {{SCRIPTS}}|\
         <h1>{{DESCRIPTION}}</h1>\n<p>{{CONTENT}} and {{SCRIPTS}}</p>\n"
    );
    let home = scratch.page("index.html");
    assert!(
        home.starts_with("{{DESCRIPTION}}|{{OG_TITLE}}|{{CONTENT}}|{{CONTENT}}|<div"),
        "{home}"
    );
}

/// The index pages link to documents by file name. The name cannot end the attribute, and the
/// link audit still finds the page behind the escaped link.
#[test]
fn a_file_name_is_escaped_in_links_and_passes_the_audit() {
    let Some(scratch) = Scratch::new("names") else {
        return;
    };
    let scratch = scratch
        .file("docs/design/specs/a&b.md", "# Ampersand\n")
        .file(
            "docs/design/specs/it's \"x\" onclick=\"y.md",
            "# Quotes\n\n[peer](a&b.md)\n",
        )
        .file(
            "docs/design/architecture/diagrams/c&d's\".mermaid",
            "graph TD\n",
        );
    let outcome = scratch.check();
    assert!(outcome.success, "{}", outcome.stderr);

    for (page, link) in [
        ("specs/index.html", r#"<a href="/specs/a&amp;b.html">"#),
        (
            "specs/index.html",
            r#"<a href="/specs/it&#x27;s &quot;x&quot; onclick=&quot;y.html">"#,
        ),
        (
            "specs/it's \"x\" onclick=\"y.html",
            r#"<a href="/specs/a&amp;b.html">"#,
        ),
        (
            "architecture/diagrams/index.html",
            r#"<a href="/architecture/diagrams/c&amp;d&#x27;s&quot;.html">"#,
        ),
    ] {
        let html = scratch.page(page);
        assert!(html.contains(link), "{page} must hold {link}: {html}");
    }
}

#[test]
fn the_audit_still_reports_a_dangling_escaped_link() {
    let Some(scratch) = Scratch::new("dangling") else {
        return;
    };
    let scratch = scratch.file("docs/index.yml", "hero: { lede: '[x](/specs/a&c.html)' }");
    let outcome = scratch.check();
    assert!(!outcome.success, "{}", outcome.stdout);
    assert!(
        outcome.stderr.contains("index.html -> /specs/a&c.html\n"),
        "{}",
        outcome.stderr
    );
}

// ─── ordinary Markdown ──────────────────────────────────────────────────────────

#[test]
fn ordinary_markdown_renders_as_before() {
    let Some(scratch) = Scratch::new("markdown") else {
        return;
    };
    for (markdown, html) in [
        ("**bold**", "<p><strong>bold</strong></p>\n"),
        (
            "[adr](/adr/ \"all\")",
            "<p><a href=\"/adr/\" title=\"all\">adr</a></p>\n",
        ),
        ("a &mdash; b", "<p>a — b</p>\n"),
        (
            "| a |\n|---|\n| b |",
            "<table>\n<thead>\n<tr>\n<th>a</th>\n</tr>\n</thead>\n\
             <tbody>\n<tr>\n<td>b</td>\n</tr>\n</tbody>\n</table>\n",
        ),
        (
            "- [x] done\n- [ ] open",
            "<ul>\n<li class=\"task\"><input type=\"checkbox\" disabled checked> done</li>\n\
             <li class=\"task\"><input type=\"checkbox\" disabled> open</li>\n</ul>\n",
        ),
        (
            "```mermaid\nA --> B\n```",
            "<div class=\"mermaid\">\nA --&gt; B\n</div>\n",
        ),
    ] {
        assert_eq!(scratch.html("render_markdown", &json!(markdown)), html);
    }
    assert_eq!(
        scratch.html("inline", &json!("**bold** &mdash; [adr](/adr/)")),
        "<strong>bold</strong> — <a href=\"/adr/\">adr</a>"
    );
}
