//! The argument surface, parsed strictly: ten required flags, three optional tuning flags, and
//! one more optional flag, `--server-version`.
//!
//! Hand-rolled in the shape of `wyrd`'s `ParsedArgs` (`crates/server/src/cli.rs:2533-2570`)
//! so the two binaries read as one product — same `--flag value` pairs, same "needs a value"
//! wording — but **strict** where that parser is lenient. `ParsedArgs::parse` takes the next
//! token as a flag's value verbatim (`cli.rs:2550-2553`), so `--bucket --typo` silently sets
//! the bucket to `"--typo"`, and it accepts any flag name, known or not. Here every token is
//! either resolved into [`Args`] or refused by name: an unknown flag, a flag-shaped token in a
//! value slot, an empty value, a repeated flag, a stray positional, and a missing flag are all
//! errors. None of them is ever absorbed.
//!
//! Two kinds of flag, kept apart. The ten in [`FLAGS`] are **required** and never defaulted:
//! a defaulted `--duration` or `--run-id` is a value the operator did not choose. The three in
//! [`TUNING_FLAGS`] describe the deployment's tuning (proposal 0017 §4) and are **optional**:
//! each absent one takes a default that mirrors today's server value, or is derived from the
//! others ([`crate::sizes::Tuning::resolve`]). That is honest only because the resolved
//! configuration echo prints every tuning value with where it came from — `(given)`,
//! `(default)` or `(derived)` — so a default is recorded, never silent. A tuning value is a
//! positive decimal integer: digits only (no sign, no unit), not zero, and within `u64`.
//!
//! [`OPTIONAL_FLAGS`] holds `--server-version`, the release the endpoint runs, which selects
//! the capability matrix's profile (proposal 0017 §3). Absent, the run reads the release from
//! the endpoint's `Server` header instead; given, it wins over that header. It is read by the
//! matrix's version grammar here ([`crate::matrix::parse_version`]), so a value that names no
//! version is refused before anything is sent.
//!
//! Three of the required flags are typed here too, for `smoke` (#939), each value still echoed
//! as given: `--scenario` must name a scenario this tool has ([`SCENARIOS`]); `--duration` is a
//! positive whole number of seconds, minutes, hours or days ([`Args::duration_seconds`]); and
//! `--workers` is a positive decimal integer ([`Args::worker_count`]). Which counts a scenario
//! can run is the scenario's to say: `smoke` runs one worker.

use std::collections::BTreeMap;
use std::fmt;

use crate::matrix;
use crate::sizes::TuningFlags;

/// Every required flag `wyrd-validate` accepts, in the order the resolved configuration echoes
/// them. All ten are required, with no defaults, because a defaulted `--duration` or
/// `--run-id` is exactly the value an operator did not choose — and proposal 0017 judges a
/// run against its `--duration` (§8) and scopes every delete to its `--run-id` (§5, §15). The
/// optional tuning flags are [`TUNING_FLAGS`].
pub const FLAGS: [&str; 10] = [
    "endpoint",
    "region",
    "bucket",
    "scenario",
    "duration",
    "workers",
    "seed",
    "out",
    "run-id",
    "driver-placement",
];

/// The optional tuning flags, each a positive integer byte count, in the order the resolved
/// configuration echoes them (after [`FLAGS`]). Absent, each is defaulted or derived and the
/// echo says which (see the module docs).
pub const TUNING_FLAGS: [&str; 3] = [
    "chunk-size",
    "max-root-value-bytes",
    "segment-threshold-bytes",
];

/// The optional flags that are not tuning: `--server-version` (see the module docs).
pub const OPTIONAL_FLAGS: [&str; 1] = ["server-version"];

/// The scenarios this tool runs (proposal 0017 §8). `--scenario` naming any other is refused.
pub const SCENARIOS: [&str; 1] = ["smoke"];

/// The units `--duration` takes, each with its length in seconds.
const DURATION_UNITS: [(char, u64); 4] = [('s', 1), ('m', 60), ('h', 60 * 60), ('d', 24 * 60 * 60)];

/// The parsed argument surface: one value per flag in [`FLAGS`], each exactly as given, the
/// tuning flags in [`TUNING_FLAGS`] that were given, and `--server-version` when given.
///
/// Values are kept as the operator typed them, and none is empty: the echo prints each as
/// given. The placement vocabulary of proposal 0017 §10 belongs to the slice that consumes it;
/// this slice's contract is that no value is dropped or invented. The tuning flags are typed
/// here, as byte counts, because the size classes are computed from them ([`crate::sizes`]);
/// `--scenario`, `--duration` and `--workers` are checked here and the last two kept typed as
/// well, beside their text, because `smoke` runs by them (#939).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub scenario: String,
    pub duration: String,
    pub workers: String,
    pub seed: String,
    pub out: String,
    pub run_id: String,
    pub driver_placement: String,
    /// The tuning flags as given; an absent one is `None`, resolved later.
    pub tuning: TuningFlags,
    /// `--server-version` as given, when it was: a version the matrix's grammar reads.
    pub server_version: Option<String>,
    /// `--duration`, in seconds.
    pub duration_seconds: u64,
    /// `--workers`, as a count.
    pub worker_count: u64,
}

impl Args {
    /// `(flag, value)` for every flag, in [`FLAGS`] order.
    pub fn pairs(&self) -> [(&'static str, &str); 10] {
        [
            ("endpoint", &self.endpoint),
            ("region", &self.region),
            ("bucket", &self.bucket),
            ("scenario", &self.scenario),
            ("duration", &self.duration),
            ("workers", &self.workers),
            ("seed", &self.seed),
            ("out", &self.out),
            ("run-id", &self.run_id),
            ("driver-placement", &self.driver_placement),
        ]
    }
}

/// Why an argument list was refused. Every variant names the offending token or flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgError {
    /// A token that is not `--`-prefixed where a flag was expected. `wyrd-validate` takes no
    /// positional arguments.
    Unexpected(String),
    /// A `--`-prefixed token that is not one of [`FLAGS`] or [`TUNING_FLAGS`].
    UnknownFlag(String),
    /// A flag was the last token, with nothing after it.
    NeedsValue(&'static str),
    /// A flag's value slot held a `--`-prefixed token — the likely mistake is a forgotten
    /// value (`--bucket --typo`), so neither token is guessed at.
    FlagInValueSlot { flag: &'static str, token: String },
    /// A flag given an empty value — typically `--run-id "$RUN_ID"` with the variable unset.
    /// That is a missing value, not a chosen one.
    EmptyValue(&'static str),
    /// A flag given twice. Keeping either value would silently discard the other.
    Repeated(&'static str),
    /// Required flags that were never given, in [`FLAGS`] order.
    Missing(Vec<&'static str>),
    /// A tuning flag whose value is not a decimal integer: anything but ASCII digits,
    /// including a sign, a unit suffix or whitespace.
    NotAnInteger { flag: &'static str, value: String },
    /// A tuning flag given 0. No deployment has a zero chunk size, budget or threshold.
    Zero(&'static str),
    /// A tuning flag whose value does not fit in 64 bits.
    TooLarge { flag: &'static str, value: String },
    /// `--scenario` naming no scenario in [`SCENARIOS`].
    UnknownScenario(String),
    /// `--duration` that is not ASCII digits followed by one unit of `s`, `m`, `h` or `d`, is
    /// zero, or is more seconds than 64 bits hold.
    Duration { value: String, reason: &'static str },
    /// `--workers` that is not a positive decimal integer within `u64`.
    Workers(String),
    /// `--server-version` that the matrix's version grammar does not read.
    ServerVersion(matrix::VersionError),
}

impl fmt::Display for ArgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unexpected(token) => write!(
                f,
                "unexpected argument `{token}`: wyrd-validate takes only `--flag value` pairs"
            ),
            Self::UnknownFlag(token) => write!(f, "unrecognised flag `{token}`"),
            Self::NeedsValue(flag) => write!(f, "flag `--{flag}` needs a value"),
            Self::FlagInValueSlot { flag, token } => write!(
                f,
                "flag `--{flag}` needs a value, but the next argument `{token}` is itself a \
                 flag; refusing to take `{token}` as the value of `--{flag}`"
            ),
            Self::EmptyValue(flag) => write!(f, "flag `--{flag}` was given an empty value"),
            Self::Repeated(flag) => write!(
                f,
                "flag `--{flag}` given more than once; refusing to pick one of its values"
            ),
            Self::Missing(flags) => {
                let names: Vec<String> = flags.iter().map(|flag| format!("`--{flag}`")).collect();
                write!(f, "missing required flag(s): {}", names.join(", "))
            }
            Self::NotAnInteger { flag, value } => write!(
                f,
                "flag `--{flag}` needs a positive integer byte count, not `{value}`"
            ),
            Self::Zero(flag) => write!(f, "flag `--{flag}` must be a positive integer, not 0"),
            Self::TooLarge { flag, value } => {
                write!(f, "flag `--{flag}` value `{value}` does not fit in 64 bits")
            }
            Self::UnknownScenario(value) => {
                let names: Vec<String> = SCENARIOS.iter().map(|name| format!("`{name}`")).collect();
                write!(
                    f,
                    "flag `--scenario` names no scenario this tool runs: `{value}`; the scenarios \
                     are {}",
                    names.join(", ")
                )
            }
            Self::Duration { value, reason } => write!(
                f,
                "flag `--duration` needs a positive whole number of seconds, minutes, hours or \
                 days (`90s`, `15m`, `2h`, `7d`), not `{value}`: {reason}"
            ),
            Self::Workers(value) => write!(
                f,
                "flag `--workers` needs a positive integer worker count, not `{value}`"
            ),
            Self::ServerVersion(e) => write!(f, "flag `--server-version`: {e}"),
        }
    }
}

impl std::error::Error for ArgError {}

/// Parse the arguments after the program name. Strict: see the module docs.
pub fn parse(args: &[String]) -> Result<Args, ArgError> {
    let mut given: BTreeMap<&'static str, String> = BTreeMap::new();
    let mut byte_counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    // The typed required flags, each read as it is met, like a tuning value.
    let (mut duration_seconds, mut worker_count) = (0, 0);
    let mut i = 0;
    while i < args.len() {
        let token = &args[i];
        let name = token
            .strip_prefix("--")
            .ok_or_else(|| ArgError::Unexpected(token.clone()))?;
        let flag = FLAGS
            .iter()
            .chain(TUNING_FLAGS.iter())
            .chain(OPTIONAL_FLAGS.iter())
            .copied()
            .find(|known| *known == name)
            .ok_or_else(|| ArgError::UnknownFlag(token.clone()))?;
        let value = args.get(i + 1).ok_or(ArgError::NeedsValue(flag))?;
        if value.starts_with("--") {
            return Err(ArgError::FlagInValueSlot {
                flag,
                token: value.clone(),
            });
        }
        if value.is_empty() {
            return Err(ArgError::EmptyValue(flag));
        }
        let count = if TUNING_FLAGS.contains(&flag) {
            Some(byte_count(flag, value)?)
        } else {
            None
        };
        match flag {
            "scenario" if !SCENARIOS.contains(&value.as_str()) => {
                return Err(ArgError::UnknownScenario(value.clone()));
            }
            "duration" => duration_seconds = duration(value)?,
            "workers" => worker_count = workers(value)?,
            "server-version" => {
                matrix::parse_version(value).map_err(ArgError::ServerVersion)?;
            }
            _ => {}
        }
        if given.insert(flag, value.clone()).is_some() {
            return Err(ArgError::Repeated(flag));
        }
        if let Some(count) = count {
            byte_counts.insert(flag, count);
        }
        i += 2;
    }

    // Each tuning value was parsed as it was read; an absent one stays `None`.
    let tuning = TuningFlags {
        chunk_size: byte_counts.get("chunk-size").copied(),
        max_root_value_bytes: byte_counts.get("max-root-value-bytes").copied(),
        segment_threshold_bytes: byte_counts.get("segment-threshold-bytes").copied(),
    };

    let server_version = given.remove("server-version");

    // A flag that was never given is recorded as missing, and the placeholder it leaves in
    // the struct is discarded with the whole `Args` below — it can never reach a caller.
    let mut missing: Vec<&'static str> = Vec::new();
    let mut take = |flag: &'static str| {
        given.remove(flag).unwrap_or_else(|| {
            missing.push(flag);
            String::new()
        })
    };
    let parsed = Args {
        endpoint: take("endpoint"),
        region: take("region"),
        bucket: take("bucket"),
        scenario: take("scenario"),
        duration: take("duration"),
        workers: take("workers"),
        seed: take("seed"),
        out: take("out"),
        run_id: take("run-id"),
        driver_placement: take("driver-placement"),
        tuning,
        server_version,
        duration_seconds,
        worker_count,
    };
    if !missing.is_empty() {
        return Err(ArgError::Missing(missing));
    }
    Ok(parsed)
}

/// `--duration` in seconds: one or more ASCII digits (no sign, no space, no fraction), then
/// exactly one unit of [`DURATION_UNITS`], not zero, and no more seconds than `u64` holds.
fn duration(value: &str) -> Result<u64, ArgError> {
    let refuse = |reason| ArgError::Duration {
        value: value.to_string(),
        reason,
    };
    let unit = value.chars().last().ok_or(refuse("it is empty"))?;
    let Some(&(_, seconds_per)) = DURATION_UNITS.iter().find(|(name, _)| *name == unit) else {
        return Err(refuse(
            "it does not end in one of the units `s`, `m`, `h`, `d`",
        ));
    };
    // The unit is one ASCII byte, so this slices on a character boundary.
    let digits = &value[..value.len() - 1];
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(refuse("the count before the unit is not decimal digits"));
    }
    let count: u64 = digits
        .parse()
        .map_err(|_| refuse("the count does not fit in 64 bits"))?;
    match count.checked_mul(seconds_per) {
        Some(0) => Err(refuse("a run of no time validates nothing")),
        Some(seconds) => Ok(seconds),
        None => Err(refuse("that many seconds do not fit in 64 bits")),
    }
}

/// `--workers` as a count: ASCII digits only, not zero, within `u64`.
fn workers(value: &str) -> Result<u64, ArgError> {
    let refuse = || ArgError::Workers(value.to_string());
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(refuse());
    }
    match value.parse::<u64>() {
        Ok(0) | Err(_) => Err(refuse()),
        Ok(count) => Ok(count),
    }
}

/// A tuning flag's value as a byte count: ASCII digits only (so no `+`, which
/// `u64::from_str` would accept), not zero, within `u64`.
fn byte_count(flag: &'static str, value: &str) -> Result<u64, ArgError> {
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ArgError::NotAnInteger {
            flag,
            value: value.to_string(),
        });
    }
    // Digits only and non-empty, so the one way left to fail is overflow.
    match value.parse::<u64>() {
        Ok(0) => Err(ArgError::Zero(flag)),
        Ok(count) => Ok(count),
        Err(_) => Err(ArgError::TooLarge {
            flag,
            value: value.to_string(),
        }),
    }
}

/// The usage summary appended to every argument error: the required flags on one line, the
/// optional tuning flags on the next, then the other optional flag and the scenarios.
pub fn usage() -> String {
    let flags: Vec<String> = FLAGS
        .iter()
        .map(|flag| format!("--{flag} <{}>", flag.to_uppercase().replace('-', "_")))
        .collect();
    let tuning: Vec<String> = TUNING_FLAGS
        .iter()
        .map(|flag| format!("[--{flag} <BYTES>]"))
        .collect();
    format!(
        "usage: wyrd-validate {}\n       optional tuning: {}\n       optional: \
         [--server-version <VERSION>]\n       scenarios: {}",
        flags.join(" "),
        tuning.join(" "),
        SCENARIOS.join(", ")
    )
}
