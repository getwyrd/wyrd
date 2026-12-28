//! No workflow pastes a GitHub expression into a shell script (issue #289).
//!
//! GitHub expands `${{ … }}` in a `run:` script before the shell parses it, so a value that
//! holds shell syntax becomes code and quoting does not help. A value must reach the shell
//! as an environment variable instead (AGENTS.md § Workflows).
//!
//! To know what is a script, the check reads YAML: only the `run` of a step counts (in
//! `jobs.<id>.steps` or in a step's own `parallel` list), not an `env:` or `with:` entry of
//! that name, and every line of the script does, shell comments included. `xtask` has no YAML
//! crate (ADR-0003), so [`Reader`] covers the YAML that workflows use. Anything else (an
//! anchor, a tag, a key written as an expression, a step key it does not know) is an error and
//! fails the check: what it cannot read, it must not report as clean.

#![forbid(unsafe_code)]

use std::path::Path;

type Parsed<T> = Result<T, String>;

/// A scalar's characters after unquoting, each with the line it stands on. Line folding is
/// left out: a line end stays a line end.
type Scalar = Vec<(char, usize)>;

enum Node {
    /// An absent value is an empty scalar.
    Scalar(Scalar),
    Map(Vec<(Scalar, Node)>),
    Seq(Vec<Node>),
}

fn text(scalar: &Scalar) -> String {
    scalar.iter().map(|(c, _)| c).collect()
}

fn blank(c: Option<char>) -> bool {
    matches!(c, None | Some(' ' | '\t' | '\n'))
}

/// A position in the file. Copying it is how the reader looks ahead.
#[derive(Clone, Copy)]
struct Reader<'a> {
    chars: &'a [char],
    at: usize,
    line: usize,
    line_start: usize,
}

impl Reader<'_> {
    fn peek(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.at + ahead).copied()
    }

    fn bump(&mut self) {
        let line_ends = self.peek(0) == Some('\n');
        self.at += 1;
        if line_ends {
            self.line += 1;
            self.line_start = self.at;
        }
    }

    fn col(&self) -> usize {
        self.at - self.line_start
    }

    fn fail<T>(&self, what: &str) -> Parsed<T> {
        Err(format!("line {}: {what}", self.line))
    }

    /// `-`, `?` and `:` are syntax only in front of a blank.
    fn indicator(&self, c: char) -> bool {
        self.peek(0) == Some(c) && blank(self.peek(1))
    }

    /// `#` opens a comment only behind a blank.
    fn comment(&self) -> bool {
        self.peek(0) == Some('#') && (self.at == 0 || blank(Some(self.chars[self.at - 1])))
    }

    fn skip_spaces(&mut self) {
        while self.peek(0) == Some(' ') {
            self.bump();
        }
    }

    /// Skips spaces and a comment, up to the end of the line.
    fn skip_line_tail(&mut self) {
        self.skip_spaces();
        if self.comment() {
            while !matches!(self.peek(0), None | Some('\n')) {
                self.bump();
            }
        }
    }

    /// Skips spaces, comments and line ends.
    fn skip_gap(&mut self) {
        self.skip_line_tail();
        while self.peek(0) == Some('\n') {
            self.bump();
            self.skip_line_tail();
        }
    }

    /// The block mapping whose first key is here.
    fn mapping(&mut self) -> Parsed<Node> {
        let col = self.col();
        let mut entries = Vec::new();
        while let Some(key) = self.key()? {
            entries.push((key, self.value(col, false)?));
            if self.peek(0).is_none() || self.col() < col {
                return Ok(Node::Map(entries));
            }
            if self.col() > col {
                return self.fail("indented further than the key above it");
            }
        }
        self.fail("expected a `key:`")
    }

    /// The block sequence whose first `-` is here.
    fn sequence(&mut self) -> Parsed<Node> {
        let col = self.col();
        let mut items = Vec::new();
        while self.col() == col && self.indicator('-') {
            self.bump();
            items.push(self.value(col, true)?);
        }
        if self.peek(0).is_some() && self.col() > col {
            return self.fail("indented further than the `-` above it");
        }
        Ok(Node::Seq(items))
    }

    /// Reads past the `key:` that is here. Without one, the reader stays where it is.
    fn key(&mut self) -> Parsed<Option<Scalar>> {
        let start = *self;
        let key = match self.peek(0) {
            Some('"' | '\'') => self.quoted()?,
            _ if self.plain_starts(false) => self.plain_line(false),
            _ => return Ok(None),
        };
        self.skip_spaces();
        if self.line == start.line && self.indicator(':') {
            self.bump();
            return Ok(Some(key));
        }
        *self = start;
        Ok(None)
    }

    /// The value behind the `:` or `-` of a block collection at column `parent`. Leaves the
    /// reader on the next line's first token.
    fn value(&mut self, parent: usize, after_dash: bool) -> Parsed<Node> {
        let line = self.line;
        self.skip_gap();
        let own_line = self.line != line;
        let dash = self.indicator('-');
        // A key's sequence may stand at the key's own column.
        let inside = self.col() > parent || (self.col() == parent && dash && !after_dash);
        if self.peek(0).is_none() || (own_line && !inside) {
            return Ok(Node::Scalar(Vec::new()));
        }
        if own_line || after_dash {
            if dash {
                return self.sequence();
            }
            let mut ahead = *self;
            if ahead.key()?.is_some() {
                return self.mapping();
            }
        }
        if matches!(self.peek(0), Some('|' | '>')) {
            let scalar = self.block_scalar(parent)?;
            self.skip_gap();
            return Ok(Node::Scalar(scalar));
        }
        let node = self.inline(Some(parent))?;
        let line = self.line;
        self.skip_gap();
        if self.peek(0).is_some() && self.line == line {
            return self.fail("text behind a value");
        }
        Ok(node)
    }

    /// A value that starts on the current line: quoted, plain or `{…}` / `[…]`. `parent` is
    /// the column of the block collection it is in, `None` inside `{…}` / `[…]`.
    fn inline(&mut self, parent: Option<usize>) -> Parsed<Node> {
        match self.peek(0) {
            Some('"' | '\'') => self.quoted().map(Node::Scalar),
            Some('{') => self.flow_mapping(),
            Some('[') => self.flow_sequence(),
            _ => self.plain(parent).map(Node::Scalar),
        }
    }

    fn flow_mapping(&mut self) -> Parsed<Node> {
        let mut entries = Vec::new();
        self.bump();
        while self.flow_item('}', entries.is_empty())? {
            let Node::Scalar(key) = self.inline(None)? else {
                return self.fail("a collection as a key");
            };
            self.skip_gap();
            let mut value = Node::Scalar(Vec::new());
            if self.peek(0) == Some(':') {
                self.bump();
                self.skip_gap();
                if !matches!(self.peek(0), Some(',' | '}')) {
                    value = self.inline(None)?;
                }
            }
            entries.push((key, value));
        }
        Ok(Node::Map(entries))
    }

    fn flow_sequence(&mut self) -> Parsed<Node> {
        let mut items = Vec::new();
        self.bump();
        while self.flow_item(']', items.is_empty())? {
            items.push(self.inline(None)?);
        }
        Ok(Node::Seq(items))
    }

    /// Moves to the next item, past the comma in front of it unless it is the `first`.
    /// False if there is none; `close` is then passed.
    fn flow_item(&mut self, close: char, first: bool) -> Parsed<bool> {
        self.skip_gap();
        if !first && self.peek(0) != Some(close) {
            if self.peek(0) != Some(',') {
                return self.fail("expected `,` or a closing bracket");
            }
            self.bump();
            self.skip_gap();
        }
        let closed = self.peek(0) == Some(close);
        if closed {
            self.bump();
        }
        Ok(!closed)
    }

    fn plain_starts(&self, flow: bool) -> bool {
        let never = |c| "\t,[]{}#&*!|>'\"%@`".contains(c);
        // Inside `{…}`, YAML 1.1 parsers need no blank: `{?run: a}` has the key `run`.
        let key_marker = self.indicator('?') || (flow && self.peek(0) == Some('?'));
        !self.plain_ends(flow)
            && !self.peek(0).is_some_and(never)
            && !self.indicator('-')
            && !key_marker
    }

    fn plain_ends(&self, flow: bool) -> bool {
        let bracket = |c: Option<char>| flow && c.is_some_and(|c| ",[]{}".contains(c));
        matches!(self.peek(0), None | Some('\n'))
            || self.comment()
            || self.indicator(':')
            || (self.peek(0) == Some(':') && bracket(self.peek(1)))
            || bracket(self.peek(0))
    }

    /// The part of an unquoted scalar that is on this line.
    fn plain_line(&mut self, flow: bool) -> Scalar {
        let mut scalar = Vec::new();
        while !self.plain_ends(flow) {
            scalar.extend(self.peek(0).map(|c| (c, self.line)));
            self.bump();
        }
        while scalar.last().is_some_and(|(c, _)| blank(Some(*c))) {
            scalar.pop();
        }
        scalar
    }

    /// An unquoted scalar. It runs on over the lines indented further than `parent`.
    fn plain(&mut self, parent: Option<usize>) -> Parsed<Scalar> {
        let flow = parent.is_none();
        if !self.plain_starts(flow) {
            return self.fail("YAML that this check does not read; write the value out plainly");
        }
        let mut scalar = self.plain_line(flow);
        loop {
            let mut next = *self;
            while matches!(next.peek(0), Some(' ' | '\n')) {
                next.bump();
            }
            let outside = parent.is_some_and(|parent| next.col() <= parent);
            if next.line == self.line || outside || next.plain_ends(flow) {
                return Ok(scalar);
            }
            scalar.push(('\n', self.line));
            *self = next;
            scalar.extend(self.plain_line(flow));
        }
    }

    /// A quoted scalar. Only its closing quote ends it, whatever the indentation.
    fn quoted(&mut self) -> Parsed<Scalar> {
        let start = *self;
        let quote = self.peek(0);
        self.bump();
        let mut scalar = Vec::new();
        loop {
            let line = self.line;
            let c = self.peek(0);
            self.bump();
            match c {
                None => return start.fail("a quote that is never closed"),
                Some('\'') if c == quote && self.peek(0) == quote => {
                    self.bump();
                    scalar.push(('\'', line));
                }
                _ if c == quote => return Ok(scalar),
                Some('\\') if quote == Some('"') => {
                    scalar.extend(self.escape()?.map(|c| (c, line)));
                }
                Some(c) => scalar.push((c, line)),
            }
        }
    }

    /// The character a `\` in double quotes stands for; `None` for an escaped line end,
    /// which joins the two lines.
    fn escape(&mut self) -> Parsed<Option<char>> {
        let Some(c) = self.peek(0) else {
            return Ok(None);
        };
        self.bump();
        let digits = match c {
            '\n' => {
                while matches!(self.peek(0), Some(' ' | '\t')) {
                    self.bump();
                }
                return Ok(None);
            }
            '"' | '/' | '\\' | ' ' | '\t' => return Ok(Some(c)),
            // Control characters and special spaces: which one does not matter here.
            '0' | 'a' | 'b' | 't' | 'n' | 'v' | 'f' | 'r' | 'e' | 'N' | '_' | 'L' | 'P' => {
                return Ok(Some(' '));
            }
            'x' => 2,
            'u' => 4,
            'U' => 8,
            _ => return self.fail("an escape that YAML does not have"),
        };
        let mut code = 0;
        for _ in 0..digits {
            let Some(digit) = self.peek(0).and_then(|c| c.to_digit(16)) else {
                return self.fail("an escape with too few digits");
            };
            self.bump();
            code = code * 16 + digit;
        }
        match char::from_u32(code) {
            Some(c) => Ok(Some(c)),
            None => self.fail("an escape for no character"),
        }
    }

    /// A `|` or `>` scalar. Every line counts, `#` lines included.
    fn block_scalar(&mut self, parent: usize) -> Parsed<Scalar> {
        let mut indent = None;
        let mut chomps = false;
        self.bump();
        while !blank(self.peek(0)) {
            match self.peek(0) {
                Some('+' | '-') if !chomps => chomps = true,
                Some(c @ '1'..='9') if indent.is_none() => {
                    indent = c.to_digit(10).map(|digit| parent + digit as usize);
                }
                _ => return self.fail("a malformed `|` or `>`"),
            }
            self.bump();
        }
        self.skip_line_tail();
        if !matches!(self.peek(0), None | Some('\n')) {
            return self.fail("text behind `|` or `>`");
        }
        self.bump();

        let mut scalar = Vec::new();
        loop {
            let mut content = *self;
            while content.peek(0) == Some(' ') && indent.is_none_or(|to| content.col() < to) {
                content.bump();
            }
            match content.peek(0) {
                None => return Ok(scalar),
                Some('\n') => {}
                // The first line with text sets the indentation.
                Some(_) => {
                    if content.col() < *indent.get_or_insert(content.col().max(parent + 1)) {
                        return Ok(scalar);
                    }
                }
            }
            *self = content;
            let line = self.line;
            while self.line == line && self.peek(0).is_some() {
                scalar.extend(self.peek(0).map(|c| (c, line)));
                self.bump();
            }
        }
    }
}

fn parse(yaml: &str) -> Parsed<Node> {
    let chars: Vec<char> = yaml.replace("\r\n", "\n").chars().collect();
    let mut reader = Reader {
        chars: &chars,
        at: 0,
        line: 1,
        line_start: 0,
    };
    // YAML parsers differ on whether these end a line, and so on where a comment ends.
    let odd = |c: &char| "\r\u{85}\u{2028}\u{2029}\u{feff}".contains(*c);
    if let Some(at) = chars.iter().position(odd) {
        while reader.at < at {
            reader.bump();
        }
        return reader.fail("an unusual line end or a byte order mark");
    }
    reader.skip_gap();
    if chars[reader.at..].starts_with(&['-', '-', '-', '\n']) {
        reader.at += 3;
        reader.skip_gap();
    }
    let root = reader.mapping()?;
    match reader.peek(0) {
        None => Ok(root),
        Some(_) => reader.fail("expected the end of the file"),
    }
}

/// The step keys that hold neither a script nor steps, from GitHub's workflow schema
/// (`workflow-v1.0.json` in `actions/languageservices`).
const OTHER_STEP_KEYS: [&str; 14] = [
    "background",
    "cancel",
    "continue-on-error",
    "env",
    "id",
    "if",
    "name",
    "shell",
    "timeout-minutes",
    "uses",
    "wait",
    "wait-all",
    "with",
    "working-directory",
];

/// Each key of `node`, which must be a mapping, in lower case, with its line and its value.
fn entries(node: &Node) -> Parsed<Vec<(String, usize, &Node)>> {
    let Node::Map(entries) = node else {
        return Err("text or a list where a mapping belongs".into());
    };
    let mut found = Vec::new();
    for (key, value) in entries {
        let line = key.first().map_or(0, |(_, line)| *line);
        let key = text(key);
        // GitHub evaluates a key such as `${{ 'run' }}` and then reads it as `run`.
        if key.contains("${{") || key == "<<" {
            return Err(format!(
                "line {line}: `{key}` hides which key it is; write the key out"
            ));
        }
        found.push((key.to_ascii_lowercase(), line, value));
    }
    Ok(found)
}

/// Adds the lines on which a script in `steps` holds an expression.
fn check_steps(steps: &Node, lines: &mut Vec<usize>) -> Parsed<()> {
    let Node::Seq(steps) = steps else {
        return Err("its steps are not a list".into());
    };
    for step in steps {
        for (key, line, value) in entries(step)? {
            match (key.as_str(), value) {
                ("run", Node::Scalar(script)) => {
                    let opens = script
                        .windows(3)
                        .filter(|w| w.iter().map(|(c, _)| *c).eq("${{".chars()));
                    lines.extend(opens.map(|w| w[0].1));
                }
                ("run", _) => return Err(format!("line {line}: a `run:` that is not text")),
                ("parallel", steps) => check_steps(steps, lines)?,
                (key, _) if OTHER_STEP_KEYS.contains(&key) => {}
                _ => {
                    return Err(format!(
                        "line {line}: `{key}:` is not a step key this check knows; if it holds no \
                         script, add it to OTHER_STEP_KEYS"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The lines on which a step's script holds an expression, or why the file cannot be read.
fn script_expressions(yaml: &str) -> Parsed<Vec<usize>> {
    let mut lines = Vec::new();
    let mut checked = false;
    let root = parse(yaml)?;
    for (_, _, jobs) in entries(&root)?.iter().filter(|(key, ..)| key == "jobs") {
        for (id, line, job) in entries(jobs)? {
            let in_job = |why| format!("job `{id}` (line {line}): {why}");
            let mut runs = false;
            for (key, _, value) in entries(job).map_err(in_job)? {
                runs |= key == "steps" || key == "uses";
                if key == "steps" {
                    check_steps(value, &mut lines).map_err(in_job)?;
                }
            }
            if !runs {
                return Err(in_job("neither `steps:` nor `uses:`".into()));
            }
            checked = true;
        }
    }
    if !checked {
        return Err("no job".into());
    }
    lines.dedup();
    Ok(lines)
}

#[test]
fn no_workflow_script_contains_an_expression() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows");
    let entries = std::fs::read_dir(&dir).expect("read .github/workflows");
    // GitHub loads only these two extensions.
    let mut workflows: Vec<_> = entries
        .map(|entry| entry.expect("read .github/workflows").path())
        .filter(|path| path.extension().is_some_and(|e| e == "yml" || e == "yaml"))
        .collect();
    workflows.sort();
    assert!(!workflows.is_empty(), "no workflow in {}", dir.display());

    let mut problems = Vec::new();
    for path in workflows {
        let name = path.file_name().unwrap_or_default().display();
        let yaml = std::fs::read_to_string(&path).expect("read a workflow");
        match script_expressions(&yaml) {
            Ok(lines) => problems.extend(lines.iter().map(|line| {
                let source = yaml.lines().nth(line - 1).unwrap_or_default();
                format!("{name}:{line}: {}", source.trim())
            })),
            Err(why) => problems.push(format!("{name}: cannot be checked: {why}")),
        }
    }
    assert!(
        problems.is_empty(),
        "GitHub pastes `${{{{ … }}}}` into a `run:` script before the shell parses it. Pass the \
         value through the step's `env:` and use the shell variable (AGENTS.md § Workflows):\n{}",
        problems.join("\n")
    );
}

/// A workflow with `steps` (the text of its list) in one job, starting on line 4.
fn with_steps(steps: &str) -> String {
    let steps: String = steps.lines().map(|l| format!("      {l}\n")).collect();
    format!("jobs:\n  a:\n    steps:\n{steps}")
}

/// Checks the lines reported for each step; the first line of a step is line 1.
fn assert_step_lines(cases: &[(&str, &[usize])]) {
    for (steps, want) in cases {
        let got = script_expressions(&with_steps(steps));
        let want = Ok(want.iter().map(|line| line + 3).collect());
        assert_eq!(got, want, "in:\n{steps}");
    }
}

#[test]
fn an_expression_in_a_script_is_reported() {
    for header in [
        "|", ">", "|-", ">-", "|+", ">+", "|2", ">2-", "|-2", "| # why",
    ] {
        let steps = format!("- run: {header}\n    echo ok\n\n    echo ${{{{ x }}}}\n  id: b");
        assert_step_lines(&[(&steps, &[4])]);
    }
    assert_step_lines(&[
        ("- run: echo ${{ x }}", &[1]),
        ("- name: n\n  run: echo ${{ x }}", &[2]),
        ("- uses: a/b@c\n-\n  run: ${{ x }}", &[3]),
        ("- run: |\n    ${{ x }} ${{ y }}\n    ${{ z }}", &[2, 3]),
        // A shell comment is still script text.
        ("- run: |\n    # ${{ x }}\n    echo ok", &[2]),
        ("- run: |\n    echo ok\n    # ${{ x }}\n  # c", &[3]),
        // Unquoted, over several lines.
        ("- run: echo\n    a#b\n\n    ${{ x }}", &[4]),
        ("- run:\n    echo ${{ x }}", &[2]),
        ("- run:\n    |\n    echo ${{ x }}", &[3]),
        // In quotes `#` opens no comment, and only the closing quote ends the script.
        ("- run: \"echo # ${{ x }}\"", &[1]),
        ("- run: 'it''s # ${{ x }}'", &[1]),
        ("- run: \"echo\n  # ${{ x }}\"\n  id: b", &[2]),
        ("- run: 'echo\n  id: ${{ x }}'", &[2]),
        ("- run: \"\\x24{{ x }}\"", &[1]),
        ("- run: \"$\\\n    {{ x }}\"", &[1]),
        // Other ways to write the key.
        ("- \"run\": echo ${{ x }}", &[1]),
        ("- 'run' : echo ${{ x }}", &[1]),
        ("- \"r\\u0075n\": echo ${{ x }}", &[1]),
        // `{…}` steps.
        ("- {name: n, run: 'echo # ${{ x }}'}", &[1]),
        ("- {\"run\":\"${{ x }}\"}", &[1]),
        (
            "- { # c\n    env: {A: b, C: [d, e]},\n    run: '${{ x }}' }",
            &[3],
        ),
        // Steps inside a step.
        (
            "- parallel:\n    - name: n\n      run: ${{ x }}\n    - run: |\n        # ${{ x }}\n- id: b",
            &[3, 5],
        ),
        ("- parallel:\n  - parallel:\n    - run: ${{ x }}", &[3]),
        ("- parallel: [{id: b}, {run: '${{ x }}'}]", &[1]),
    ]);
    for (yaml, want) in [
        // A list at its key's own column, and a second job.
        (
            "jobs:\n  a:\n    steps:\n    - run: ${{ x }}\n    if: x\n  b:\n    steps:\n    - run: ${{ x }}\n",
            vec![4, 8],
        ),
        ("jobs: {a: {steps: [{id: b}, {run: '${{ x }}'}]}}", vec![1]),
        ("# c\n---\njobs:\r\n  a:\r\n    steps:\r\n      - run: |\r\n          ${{ x }}\r\n", vec![7]),
    ] {
        assert_eq!(script_expressions(yaml), Ok(want), "in:\n{yaml}");
    }
}

#[test]
fn an_expression_outside_a_script_is_allowed() {
    assert_step_lines(&[
        (
            "- name: ${{ x }}\n  if: ${{ x }}\n  env:\n    A: ${{ x }}\n  run: echo \"$A\"",
            &[],
        ),
        ("- run: echo ok\n  with:\n    a: ${{ x }}", &[]),
        ("- run: |\n    echo ok\n  # ${{ x }}\n  id: b", &[]),
        ("- run: echo ok # ${{ x }}", &[]),
        ("- run: echo '{{ x }}' ${x} $ {{ x }}", &[]),
        // A `run` that is no script.
        ("- env:\n    run: ${{ x }}\n  run: echo ok", &[]),
        ("- uses: a/b@c\n  with:\n    run: |\n      ${{ x }}", &[]),
        ("- uses: a/b@c\n  with:\n    a: |\n      run: ${{ x }}", &[]),
        ("- name: \"n\n  run: ${{ x }}\"\n  run: echo ok", &[]),
        ("- name: 'n\n\n    run: ${{ x }}'\n  run: echo ok", &[]),
        ("- name: >-\n    run: ${{ x }}\n  run: echo ok", &[]),
        // `{…}` steps.
        ("- {name: '${{ x }}', run: 'echo ok'}", &[]),
        (
            "- {run: 'echo ok', env: {run: '${{ x }}'}, if: \"${{ x }}\"}",
            &[],
        ),
        // The other kinds of step.
        (
            "- parallel:\n    - name: ${{ x }}\n      env: {run: '${{ x }}'}\n      run: echo ok",
            &[],
        ),
        (
            "- run: echo ok\n  background: true\n- wait: [a, b]\n- wait-all:\n- cancel: a",
            &[],
        ),
    ]);
    let yaml = "\
on: {push: {branches: [main]}}
concurrency:
  group: >-
    ${{ x
    && y }}
defaults:
  run:
    working-directory: ${{ x }}
jobs:
  run:
    uses: ./.github/workflows/a.yml
    with: {run: '${{ x }}'}
  steps:
    env:
      run: ${{ x }}
    steps:
      - run: echo ok
";
    assert_eq!(script_expressions(yaml), Ok(vec![]));
}

#[test]
fn a_workflow_the_check_cannot_read_is_an_error() {
    let steps = [
        // Keys that GitHub evaluates, or that merge other keys in.
        "- ${{ 'run' }}: echo ${{ x }}",
        "- \"${{ 'run' }}\": echo ok",
        "- {\"${{ 'run' }}\": 'echo ${{ x }}'}",
        "- ${{ insert }}: {run: 'echo ${{ x }}'}",
        "- <<: {run: 'echo ${{ x }}'}",
        // YAML outside the subset.
        "- &a\n  run: echo ${{ x }}",
        "- *a",
        "- run: *a",
        "- run: !!str echo ${{ x }}",
        "- ? run\n  : echo ${{ x }}",
        "- {? run : '${{ x }}'}",
        "- {?run: '${{ x }}'}",
        "- {id: a, ?run: '${{ x }}'}",
        "-\trun: echo ${{ x }}",
        // A step key that may hold a script, for all this check knows.
        "- script: echo ${{ x }}",
        "- id: a\n  runs: echo ${{ x }}",
        // Text that is no valid step.
        "- parallel: {run: '${{ x }}'}",
        "- parallel: ${{ x }}",
        "- run: [echo, '${{ x }}']",
        "- run ${{ x }}",
        "- run: \"echo ${{ x }}",
        "- run: \"\\${{ x }}\"",
        "- run: \"\\x+4{{ x }}\"",
        "- run: |x\n    ${{ x }}",
        "- run: | ${{ x }}\n    echo",
        "- run: |\n      echo\n    ${{ x }}",
        "- run: echo # c\n    ${{ x }}",
        "- run: a: ${{ x }}",
        "- run: 'echo' ${{ x }}",
        "- run: echo\n   id: ${{ x }}",
        "- {run: echo ${{ x }}}",
        "- {run: '${{ x }}'",
        "- {id: a {run: '${{ x }}'}}",
        "${{ x }}",
    ];
    let files = [
        "",
        "name: no jobs",
        "jobs: {}",
        "jobs: ${{ x }}",
        "jobs: {a: b}",
        "jobs: {a: {steps: '${{ x }}'}}",
        "jobs: {a: {uses: b, ?steps: [{run: '${{ x }}'}]}}",
        "jobs: {a: {step: [{run: '${{ x }}'}]}}",
        "jobs: {a: {\"${{ 'steps' }}\": [{run: '${{ x }}'}]}}",
        "${{ 'jobs' }}: {a: {steps: [{run: '${{ x }}'}]}}\njobs: {a: {uses: b}}",
        "jobs: {a: {uses: b}} # c\rname: x",
        "\u{feff}jobs: {a: {uses: b}}",
        "jobs: {a: {uses: b}}\n---\njobs: {a: {uses: b}}",
        "  name: x\njobs: {a: {uses: b}}",
    ];
    let files = files.iter().map(|file| file.to_string());
    for yaml in steps.iter().map(|step| with_steps(step)).chain(files) {
        let got = script_expressions(&yaml);
        assert!(got.is_err(), "read as {got:?}:\n{yaml}");
    }
}
