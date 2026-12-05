use super::*;

/// Parse an optional `--<name> <u64>` flag, defaulting when absent.
pub(super) fn parse_u64_flag(
    parsed: &ParsedArgs,
    name: &str,
    default: u64,
) -> Result<u64, BoxError> {
    match parsed.flag(name) {
        Some(s) => s.parse().map_err(|_| {
            format!("d-server: invalid --{name} `{s}` (expected a whole number)").into()
        }),
        None => Ok(default),
    }
}

/// How a command `wyrd mpu abort` prints names the store the abort acted on, so that it acts on
/// that same store from any shell and any working directory ([`store_spelling`]): the backend by
/// name, whether a flag or the environment chose it; for redb the directory, absolute; for a
/// networked backend the environment variables its open reads how to reach the store from, with
/// the values they resolved to, since the environment the abort ran in may have been scoped to
/// that one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StoreSpelling {
    /// The `--metadata-backend` value.
    pub(super) backend: &'static str,
    /// The redb `--data-dir`, absolute; `None` for a networked backend, which takes none.
    pub(super) data_dir: Option<String>,
    /// Each variable a networked backend's open reads, in order, and the value it resolved to;
    /// empty for redb.
    pub(super) environment: Vec<(&'static str, String)>,
}

impl StoreSpelling {
    /// `wyrd <words>` over this store, as one POSIX-shell line: the environment as assignments
    /// scoped to the command, before it, and every value quoted ([`shell_quoted`]).
    pub(super) fn command(&self, words: &str) -> String {
        let mut line = String::new();
        for (variable, value) in &self.environment {
            line.push_str(&format!("{variable}={} ", shell_quoted(value)));
        }
        line.push_str(&format!("wyrd {words} --metadata-backend {}", self.backend));
        if let Some(dir) = &self.data_dir {
            line.push_str(&format!(" --data-dir {}", shell_quoted(dir)));
        }
        line
    }
}

/// The [`StoreSpelling`] of the store an abort over `backend` opens: redb's `data_dir` (already
/// absolute, [`absolute_path`]); TiKV's PD endpoints as [`open_tikv_meta`] parses them; for
/// FoundationDB, the cluster file and the external-client directory ([`path_environment`]).
/// Each is read from an environment this process never changes, as [`reaper_store_name`] reads
/// it, so the store spelled is the store opened. A PD address that does not resolve is spelled as
/// none: the open refuses it before anything is printed. A FoundationDB path that resolves to no
/// UTF-8 spelling is refused here, before the store is opened.
pub(super) fn store_spelling(
    backend: MetadataBackend,
    data_dir: &str,
) -> Result<StoreSpelling, BoxError> {
    let (data_dir, environment) = match backend {
        MetadataBackend::Redb => (Some(data_dir.to_owned()), Vec::new()),
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => (
            None,
            std::env::var(TIKV_PD_ENDPOINTS_ENV)
                .ok()
                .as_deref()
                .map(parse_endpoints)
                .and_then(Result::ok)
                .map(|endpoints| (TIKV_PD_ENDPOINTS_ENV, endpoints.join(",")))
                .into_iter()
                .collect(),
        ),
        // The two paths `connect()` reads, each as the driver resolves it: the cluster file (its
        // default when the variable is unset or blank), and the multi-version client's
        // external-client directory, when one is in effect.
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            use wyrd_metadata_fdb::config;
            let raw = |variable| std::env::var(variable).ok();
            (
                None,
                path_environment(vec![
                    (
                        config::CLUSTER_FILE_ENV,
                        Some(config::cluster_file(raw(config::CLUSTER_FILE_ENV))),
                    ),
                    (
                        config::EXTERNAL_CLIENT_DIR_ENV,
                        config::external_client_dir(raw(config::EXTERNAL_CLIENT_DIR_ENV)),
                    ),
                ])?,
            )
        }
    };
    Ok(StoreSpelling {
        backend: backend.flag_value(),
        data_dir,
        environment,
    })
}

/// The assignments of a printed command for `paths`: each an environment variable and the path
/// it resolved to, `None` where none is in effect, which is left out. Each path is made absolute
/// as the redb directory is ([`absolute_path`]), since a relative one is read against the working
/// directory and the printed command may be run from another, and one with no UTF-8 spelling is
/// refused. Only the `fdb` arm calls it, but it is compiled, and unit-tested, in every build.
#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
pub(super) fn path_environment(
    paths: Vec<(&'static str, Option<String>)>,
) -> Result<Vec<(&'static str, String)>, BoxError> {
    paths
        .into_iter()
        .filter_map(|(variable, path)| path.map(|path| (variable, path)))
        .map(|(variable, path)| Ok((variable, absolute_path(variable, &path)?)))
        .collect()
}

/// `word` as one POSIX-shell word: in single quotes, each `'` in it closed, escaped and reopened.
pub(super) fn shell_quoted(word: &str) -> String {
    format!("'{}'", word.replace('\'', r"'\''"))
}

/// The flags that take **no value** — `--flag`, not `--flag value`.
///
/// An allowlist, deliberately, rather than "a flag whose next token starts with `--` is a
/// boolean": that inference would also make a *dangling* value flag (`wyrd demo --log-level`)
/// silently parse as `true` instead of failing, which is precisely the hole the #531 guard
/// test exists to keep shut. A flag is valueless only if it says so here.
const VALUELESS_FLAGS: &[&str] = [
    "reconcile-after-restore",
    "gc-expired-pending",
    "reap-abandoned-uploads",
]
.as_slice();

/// Positional arguments plus `--flag value` pairs (and the valueless flags above).
pub(super) struct ParsedArgs {
    pub(super) positionals: Vec<String>,
    flags: HashMap<String, String>,
}

impl ParsedArgs {
    pub(super) fn parse(args: &[String]) -> Result<Self, BoxError> {
        let mut positionals = Vec::new();
        let mut flags = HashMap::new();
        let mut i = 0;
        while i < args.len() {
            if let Some(name) = args[i].strip_prefix("--") {
                if VALUELESS_FLAGS.contains(&name) {
                    flags.insert(name.to_string(), "true".to_string());
                    i += 1;
                    continue;
                }
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| format!("flag `--{name}` needs a value"))?;
                flags.insert(name.to_string(), value.clone());
                i += 2;
            } else {
                positionals.push(args[i].clone());
                i += 1;
            }
        }
        Ok(Self { positionals, flags })
    }

    /// [`Self::parse`] for a command that writes to the store and so must not guess at its
    /// command line: every flag is one of `known`, every one of which takes a value, and is given
    /// at most once, followed by its value. A value that is missing, empty or itself spelled as a
    /// flag (`--data-dir --bogus`) is refused rather than taken, so an unknown flag cannot hide as
    /// another flag's value. Read token by token, before anything is opened; positionals are left
    /// for the command to refuse.
    pub(super) fn parse_exact(args: &[String], known: &[&str]) -> Result<Self, BoxError> {
        let mut seen: Vec<&str> = Vec::new();
        let mut tokens = args.iter();
        while let Some(token) = tokens.next() {
            let Some(name) = token.strip_prefix("--") else {
                continue;
            };
            if !known.contains(&name) {
                return Err(format!("unknown flag `--{name}`").into());
            }
            if seen.contains(&name) {
                return Err(format!("`--{name}` is given more than once").into());
            }
            seen.push(name);
            match tokens.next() {
                Some(value) if !value.is_empty() && !value.starts_with("--") => {}
                _ => return Err(format!("flag `--{name}` needs a value").into()),
            }
        }
        Self::parse(args)
    }

    pub(super) fn positional(&self, index: usize) -> Option<&str> {
        self.positionals.get(index).map(String::as_str)
    }

    pub(super) fn flag(&self, name: &str) -> Option<&str> {
        self.flags.get(name).map(String::as_str)
    }
}
