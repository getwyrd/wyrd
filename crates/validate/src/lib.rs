#![forbid(unsafe_code)]
//! `wyrd-validate` — the blackbox validator (proposal 0017,
//! `docs/design/proposals/draft/0017-blackbox-validation-tool.md`).
//!
//! An out-of-process tool that drives a Wyrd deployment through its S3 front door the way a
//! client does, knowing nothing about Wyrd but its address. The binary parses the argument
//! surface, resolves credentials and the deployment's tuning, echoes the resolved
//! configuration, and runs the `smoke` scenario ([`smoke`]): every required operation and
//! every operation the capability matrix ([`matrix`]) declares unsupported, against the live
//! endpoint, each answer judged by the matrix profile the server's version selects, touching
//! only keys it wrote in this run. The library also carries the S3 client every scenario calls
//! through ([`s3`]), the derived object bodies it sends ([`payload`]), and the size classes it
//! sends them at ([`sizes`]).
//!
//! Layering (proposal 0017 §2): everything decision-shaped lives here, pure and tested; the
//! binary (`src/main.rs`) owns only the I/O — the real argv, the real environment, the real
//! stdout/stderr — and hands them to [`run`].
//!
//! The invariant the argument surface holds: **the binary never silently discards an
//! argument it was given.** Every declared flag is either resolved into the echoed
//! configuration or refused by name, and every token the parser does not understand is
//! refused rather than absorbed. The S3 client's invariants are stated in [`s3`].

pub mod access_keys;
pub mod args;
pub mod matrix;
pub mod payload;
pub mod s3;
pub mod sizes;
pub mod smoke;

use std::ffi::OsString;
use std::io::Write;

pub use access_keys::{resolve, CredentialError, CredentialSource, Credentials};
pub use args::{parse, usage, ArgError, Args, FLAGS, OPTIONAL_FLAGS, SCENARIOS, TUNING_FLAGS};
pub use payload::{OutOfRange, Payload, Pieces, BLOCK_BYTES, PIECE_BYTES};
pub use s3::{
    BodyError, Deadlines, ErrorCode, ObjectBody, Phase, PutOutcome, PutSource, ReplyFault,
    S3Client, S3Error,
};
pub use sizes::{
    Boundary, Setting, SizeClass, Source, Tuning, TuningError, TuningFlags, CHUNK_REF_BYTES,
    DEFAULT_CHUNK_SIZE, DEFAULT_MAX_ROOT_VALUE_BYTES, MAX_CHUNK_SIZE, MAX_ROOT_VALUE_BYTES_CAP,
    MIN_CHUNK_SIZE,
};

/// Exit status for a run whose validation passed: every `required` and `unsupported` row of
/// the selected profile was exercised and every exercise passed, over at least `--duration`,
/// and every key the run wrote was proved deleted ([`smoke`]).
pub const EXIT_OK: u8 = 0;
/// Exit status when writing the resolved configuration, or the run's report, to stdout failed.
pub const EXIT_IO: u8 = 1;
/// Exit status for a refused invocation, before anything is written: bad arguments, no usable
/// credentials, credentials the endpoint refuses or a `--bucket` it does not hold or serves
/// elsewhere (the listing before any write answered `AccessDenied`, `InvalidAccessKeyId`,
/// `SignatureDoesNotMatch`, `NoSuchBucket` or `PermanentRedirect`), a run prefix that already
/// holds a key, or a `--bucket` that is the name the run's bucket probes use.
pub const EXIT_USAGE: u8 = 2;
/// Exit status for a run that proved nothing: proposal 0017's vacuity rule makes such a run
/// INCONCLUSIVE — non-zero, never a pass — so a CI job or script reading only the status never
/// takes it as a green validation. A run that cannot start (a `--workers` count `smoke` does
/// not run, no release to select a profile by, a probe bucket that may exist) ends here before
/// any write; one that stops on an answer it cannot judge (no answer at all, a reply that is not
/// HTTP, a body cut short) ends here having left what it wrote in place.
pub const EXIT_INCONCLUSIVE: u8 = 3;
/// Exit status for a run whose answers proved a failure: one of proposal 0017 §7's fatal
/// classes (`integrity`, `oracle`, `unexpected-support`, `protocol`). The run stops at it and
/// leaves every key it wrote and did not prove deleted in place.
pub const EXIT_FAIL: u8 = 4;

/// Everything a run needs, resolved: the ten flags, the credential pair, and the tuning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedConfig {
    pub args: Args,
    pub credentials: Credentials,
    /// The deployment's tuning, each value with where it came from.
    pub tuning: Tuning,
}

impl ResolvedConfig {
    /// The resolved-configuration block: one `--flag = value` line per required flag, one
    /// `--flag = value (source)` line per tuning flag (`given`, `default` or `derived`), the
    /// `--server-version` line (`(given)`, or `(not given)` when the run is to read the
    /// endpoint's `Server` header), what the run derives from them (`--duration` in seconds,
    /// the bucket name its bucket probes use), then the access-key **id** and where it came
    /// from. The secret is never part of it.
    pub fn render(&self) -> String {
        let mut block = String::from("wyrd-validate: resolved configuration\n");
        for (flag, value) in self.args.pairs() {
            block.push_str(&format!("  --{flag} = {value}\n"));
        }
        for (flag, setting) in self.tuning.pairs() {
            block.push_str(&format!(
                "  --{flag} = {} ({})\n",
                setting.value, setting.source
            ));
        }
        match &self.args.server_version {
            Some(version) => block.push_str(&format!("  --server-version = {version} (given)\n")),
            None => block.push_str("  --server-version = (not given)\n"),
        }
        block.push_str(&format!(
            "  duration-seconds = {}\n",
            self.args.duration_seconds
        ));
        block.push_str(&format!(
            "  bucket-probe = {}\n",
            smoke::probe_bucket(&self.args.run_id)
        ));
        block.push_str(&format!(
            "  access-key-id = {}\n",
            self.credentials.access_key_id()
        ));
        block.push_str(&format!(
            "  credential-source = {}\n",
            self.credentials.source()
        ));
        block
    }
}

/// Parse `args` (argv without the program name), resolve the tuning, and resolve credentials
/// over `lookup`. Argument errors are reported first, then tuning errors, then credential
/// errors.
pub fn resolve_config(
    args: &[String],
    lookup: &dyn Fn(&str) -> Option<OsString>,
) -> Result<ResolvedConfig, RunError> {
    let args = parse(args).map_err(RunError::Args)?;
    let tuning = Tuning::resolve(&args.tuning).map_err(RunError::Tuning)?;
    let credentials = resolve(lookup).map_err(RunError::Credentials)?;
    Ok(ResolvedConfig {
        args,
        credentials,
        tuning,
    })
}

/// Why a run was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunError {
    Args(ArgError),
    /// The tuning flags parsed but cannot produce a valid size table.
    Tuning(TuningError),
    Credentials(CredentialError),
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Args(e) => write!(f, "{e}\n{}", usage()),
            Self::Tuning(e) => write!(f, "{e}\n{}", usage()),
            Self::Credentials(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for RunError {}

/// The whole program over injected I/O: resolve, echo the resolved configuration to `out`,
/// run the scenario ([`smoke::run`]), and return the exit status. The scenario's report goes
/// to `out` and its one-line outcome to `err`; a refusal goes to `err`, prefixed
/// `wyrd-validate:`.
///
/// The scenario's requests run on a runtime of their own, on a thread of their own, so `run`
/// may be called from anywhere, an async context included, and blocks until the run ends.
pub fn run(
    args: &[String],
    lookup: &dyn Fn(&str) -> Option<OsString>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    match resolve_config(args, lookup) {
        Ok(config) => {
            // The echo is what the run is judged against, so a write or flush that fails is a
            // failed run before any request, not a run with nothing printed.
            let echoed = out
                .write_all(config.render().as_bytes())
                .and_then(|()| out.flush());
            if let Err(e) = echoed {
                let _ = writeln!(
                    err,
                    "wyrd-validate: cannot write the resolved configuration to stdout: {e}"
                );
                return EXIT_IO;
            }
            smoke::run(&config, out, err)
        }
        Err(e) => {
            let _ = writeln!(err, "wyrd-validate: {e}");
            EXIT_USAGE
        }
    }
}
