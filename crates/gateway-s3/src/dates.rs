use std::time::SystemTime;

use axum::http::HeaderValue;

/// Parse an HTTP-date into epoch SECONDS — the inverse of the [`http_date`] emitter, sharing
/// [`days_from_civil`] so no date dependency is pulled in. RFC 9110 §5.6.7 defines THREE date
/// formats and requires a recipient to accept **all three**, even though only the preferred
/// IMF-fixdate is ever emitted:
///
/// * IMF-fixdate — `Sun, 06 Nov 1994 08:49:37 GMT` (preferred; the shape `http_date` and stock
///   SDKs send);
/// * RFC-850 (obsolete) — `Sunday, 06-Nov-94 08:49:37 GMT` (a full weekday name, a two-digit year);
/// * asctime (obsolete) — `Sun Nov  6 08:49:37 1994` (a space-padded day, a four-digit year).
///
/// Parsing only IMF-fixdate made a conditional carrying an obsolete date fail OPEN: an
/// `If-Unmodified-Since` with an RFC-850/asctime value went unparsed → ignored → served `200`
/// where `412` is conformant (issue #510 carry-forward item 1). A *genuinely* malformed value
/// (unknown format, impossible calendar date, out-of-range time) still returns `None` so the
/// caller ignores that conditional (RFC 9110 §13.1.3-4). Byte-indexing below assumes ASCII, so a
/// non-ASCII value is rejected up front.
pub(crate) fn parse_http_date(value: &str, now_secs: u64) -> Option<u64> {
    let value = value.trim();
    if !value.is_ascii() {
        return None;
    }
    parse_imf_fixdate(value)
        .or_else(|| parse_rfc850_date(value, now_secs))
        .or_else(|| parse_asctime_date(value))
}

/// The wall clock as epoch seconds — the `now` the RFC-850 two-digit-year rule is relative to
/// ([`parse_rfc850_date`]), and the serving gateway's clock a response's shown modification time
/// is capped at ([`shown_modified`]) and its `Date` is rendered from ([`date_header`], #768). A
/// response reads it once and uses the one value for all three. Kept at the wire edge so the
/// parsers and the cap stay pure over their inputs.
///
/// `None` when the clock cannot be read as a time after the epoch (a host clock before 1970).
/// Such a reading is never shown: the cap then leaves every stored time as stored, no `Date` is
/// written here (hyper's own, RFC 9110 §6.6.1), and the two-digit-year pivot falls back to the
/// epoch as it did before (#619). A `0` in its place would show every object as modified in 1970.
pub(crate) fn epoch_secs_now() -> Option<u64> {
    // wall-clock exempt: the RFC 9110 clock-relative two-digit-year pivot is
    // defined against real wall time, and RFC 9110 §8.8.2.1 caps `Last-Modified`
    // at the origin server's own clock (the one its `Date` reports), so both are
    // the wall clock's lifecycle; kept at the wire edge so the parsers and the
    // cap stay pure (#619, #768).
    #[allow(clippy::disallowed_methods)]
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs())
}

/// The modification time the S3 surface **shows** for a stored `modified` (#768): the earlier of
/// the stored time and the serving gateway's clock `now_secs`, in whole seconds. A response reads
/// the clock once ([`epoch_secs_now`]) and uses that one value for the `Last-Modified` header
/// (`200`, `206` and `304`), each listing row's `<LastModified>`, the `If-Modified-Since` /
/// `If-Unmodified-Since` checks ([`evaluate_conditionals`](crate::object::evaluate_conditionals)) and its own `Date`
/// ([`date_header`]). So a shown time is never later than the `Date` it rides with: RFC 9110
/// §8.8.2.1 says an origin server with a clock MUST NOT send a `Last-Modified` later than its
/// `Date`, and replaces a future one with the `Date`.
///
/// What the store holds is not this. Across overwrites that each record a time a file's stored
/// `modified` strictly increases — an overwrite records
/// `max(publishing clock, prior modified + 1 ms)`, with no cap and no automatic correction, and
/// an overwrite with no time over a version that has one is refused
/// (`wyrd_core::metadata::overwrite_modified`). The store keeps
/// milliseconds; S3 shows whole seconds. So an overwrite inside the same second as the time it
/// replaced can show the **same** one, and which gateway answers can move the shown time by the
/// clock skew between gateways, which #902's clock sync keeps at milliseconds. A client that must
/// see every change compares `ETag`, the content-identity token.
///
/// A stored time in the future (left by a badly wrong clock) is shown as the serving gateway's
/// current time, which moves forward with each request. Until real time passes the stored time,
/// mirrors re-copy the file on each pass, and `If-Unmodified-Since` with an earlier shown time
/// fails. A mirror that has only been shown such times misses no change. The exception: a mirror
/// that already holds a time later than real time, copied while a gateway showed the future stored
/// time (a gateway without this rule, or one whose own clock was that far ahead), sees each later
/// overwrite at an earlier time than its copy; if it copies only newer files, it skips them until
/// an overwrite lands after real time has passed the time it holds. No shown time can fix that
/// without being later than `Date`, so re-sync such a mirror by `ETag` or with a full copy.
///
/// A file with no stored time still shows none (the field is omitted, as before). A stored time
/// past year 9999 is in the future, so it is shown as the response time instead of being omitted;
/// [`http_date`] and [`iso8601`](crate::listing::iso8601) still return `None` past year 9999 for any direct caller. A read
/// never rewrites the stored time.
///
/// `now_secs` is `None` when the clock could not be read ([`epoch_secs_now`]): then nothing is
/// capped and the stored time is shown as stored — never as 1970.
///
/// The value stays in epoch milliseconds so the renderers take it unchanged:
/// `min(stored, now_secs * 1000)` truncates to exactly `min(stored / 1000, now_secs)`, the whole
/// second shown. Pure over its inputs; the clock is read by the caller.
pub(crate) fn shown_modified(stored: Option<u64>, now_secs: Option<u64>) -> Option<u64> {
    stored.map(|stored| now_secs.map_or(stored, |now| stored.min(now.saturating_mul(1_000))))
}

/// The `Date` header of a response that shows a modification time, rendered from the clock
/// reading `now_secs` its shown time was capped at ([`shown_modified`], #768), so its
/// `Last-Modified` is never later than its `Date` by construction (RFC 9110 §8.8.2.1).
///
/// Set here rather than left to hyper because hyper's own `Date` is a per-thread cache refreshed
/// when the connection task is polled (`hyper::proto::h1::dispatch`'s `poll_inner` calls
/// `update_date` before polling the handler), so it can be read before the handler's clock read;
/// across a second boundary hyper's `Date` would then be one second earlier than a `Last-Modified`
/// capped at the handler's clock. hyper writes no `Date` of its own when the response carries one.
/// `None` for a clock that could not be read (nothing was capped, so there is no reading to
/// report) or one past year 9999; both leave the `Date` to hyper (RFC 9110 §6.6.1).
pub(crate) fn date_header(now_secs: Option<u64>) -> Option<HeaderValue> {
    now_secs
        .and_then(|now| http_date(now.saturating_mul(1_000)))
        .and_then(|date| HeaderValue::from_str(&date).ok())
}

/// Parse a fixed-width HTTP-date numeric field that MUST be all ASCII digits, into `T`. Rust's
/// integer parser accepts a leading `+`/`-` (`"+8".parse::<u64>()` == `Ok(8)`, and an `i64` year
/// also takes `-`), even though an HTTP-date component is digit-only — so a signed field like the
/// `+8` in `… 1994 +8:49:37 GMT` would slip through as `08` and fire a spurious precondition
/// instead of the malformed value being IGNORED (RFC 9110 §13.1.4). Reject an empty slice or any
/// non-digit byte (a sign, whitespace, garbage) up front — the same strict-digit contract
/// [`digits_or_empty`](crate::object::digits_or_empty) enforces on a `Range` position (PR #611 review). Callers pass an
/// already-`trim`med slice for the space-padded day columns.
fn parse_date_field<T: std::str::FromStr>(field: &str) -> Option<T> {
    if field.is_empty() || !field.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    field.parse().ok()
}

/// The preferred IMF-fixdate `Www, DD Mmm YYYY HH:MM:SS GMT` — exactly 29 ASCII bytes.
pub(crate) fn parse_imf_fixdate(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() != 29 {
        return None;
    }
    if &value[3..5] != ", " || bytes[7] != b' ' || bytes[11] != b' ' || bytes[16] != b' ' {
        return None;
    }
    if bytes[19] != b':' || bytes[22] != b':' || &value[25..] != " GMT" {
        return None;
    }
    if !is_weekday_abbrev(&value[0..3]) {
        return None;
    }
    let day: u32 = parse_date_field(value[5..7].trim())?;
    let month = month_index(&value[8..11])?;
    let year: i64 = parse_date_field(&value[12..16])?;
    let hour: u64 = parse_date_field(&value[17..19])?;
    let minute: u64 = parse_date_field(&value[20..22])?;
    let second: u64 = parse_date_field(&value[23..25])?;
    ymd_hms_to_epoch(year, month, day, hour, minute, second)
}

/// The obsolete RFC-850 date `Weekday, DD-Mmm-YY HH:MM:SS GMT` — a variable-length weekday name,
/// then a fixed 22-byte `DD-Mmm-YY HH:MM:SS GMT` with a two-digit year. The two-digit year is
/// disambiguated exactly as RFC 9110 §5.6.7 REQUIRES: interpret it in the current century
/// first, then move it back 100 years only when that lands more than 50 years in the future of
/// `now_secs` (compared at year granularity). A fixed pivot (the `httpdate` crate's 70-cutoff,
/// this parser's previous rule) violates that MUST and misreads e.g. `-75` as 1975 while the
/// clock says 2026 — turning an `If-Unmodified-Since` carrying 2075 into a spurious `412`
/// (issue #510 review). The clock dependency is injected (`now_secs`), so the parse stays a
/// pure, testable function of its inputs.
pub(crate) fn parse_rfc850_date(value: &str, now_secs: u64) -> Option<u64> {
    // Split the weekday name (`Monday`..`Sunday`, variable length) off at the ", " and validate it
    // is a recognized full weekday name — an unknown token (`Xxxday, …`) makes the value malformed.
    let (weekday, rest) = value.split_once(", ")?;
    if !is_weekday_full(weekday) {
        return None;
    }
    let bytes = rest.as_bytes();
    if bytes.len() != 22 {
        return None;
    }
    if bytes[2] != b'-' || bytes[6] != b'-' || bytes[9] != b' ' || &rest[18..] != " GMT" {
        return None;
    }
    if bytes[12] != b':' || bytes[15] != b':' {
        return None;
    }
    let day: u32 = parse_date_field(&rest[0..2])?;
    let month = month_index(&rest[3..6])?;
    let yy: i64 = parse_date_field(&rest[7..9])?;
    let hour: u64 = parse_date_field(&rest[10..12])?;
    let minute: u64 = parse_date_field(&rest[13..15])?;
    let second: u64 = parse_date_field(&rest[16..18])?;
    // RFC 9110 §5.6.7: current century first; "more than 50 years in the future" → last
    // century. The cutoff is applied at FULL TIMESTAMP precision, not year precision: at
    // `now = 2026-07-20 09:00`, a candidate `2076-07-20 10:00` is 50 years and one hour ahead
    // and must resolve to 1976, while `2076-07-19` (50 years minus a day) stays 2076. The
    // comparison shifts the CANDIDATE back 50 years and tuple-compares calendar fields
    // against `now` — exact calendar arithmetic with no averaged year length, and no shifted
    // date is ever constructed, so a Feb-29 candidate needs no leap-year special case.
    let (now_year, now_month, now_day) = civil_from_days((now_secs / 86_400) as i64);
    let now_sod = now_secs % 86_400;
    let mut year = now_year - now_year % 100 + yy;
    let candidate_sod = hour * 3_600 + minute * 60 + second;
    if (year - 50, month, day, candidate_sod) > (now_year, now_month, now_day, now_sod) {
        year -= 100;
    }
    ymd_hms_to_epoch(year, month, day, hour, minute, second)
}

/// The obsolete asctime date `Www Mmm _D HH:MM:SS YYYY` — exactly 24 ASCII bytes; the day is
/// space-padded to two columns (`%e`: ` 6` or `16`).
fn parse_asctime_date(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() != 24 {
        return None;
    }
    if bytes[3] != b' ' || bytes[7] != b' ' || bytes[10] != b' ' || bytes[19] != b' ' {
        return None;
    }
    if bytes[13] != b':' || bytes[16] != b':' {
        return None;
    }
    if !is_weekday_abbrev(&value[0..3]) {
        return None;
    }
    let month = month_index(&value[4..7])?;
    let day: u32 = parse_date_field(value[8..10].trim())?;
    let hour: u64 = parse_date_field(&value[11..13])?;
    let minute: u64 = parse_date_field(&value[14..16])?;
    let second: u64 = parse_date_field(&value[17..19])?;
    let year: i64 = parse_date_field(&value[20..24])?;
    ymd_hms_to_epoch(year, month, day, hour, minute, second)
}

/// The 1-based month number for a three-letter English month abbreviation, or `None` for an
/// unknown one — shared by the three [`parse_http_date`] format parsers and symmetric with the
/// [`http_date`] emitter's month table.
fn month_index(name: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    MONTHS.iter().position(|m| *m == name).map(|i| i as u32 + 1)
}

/// Whether `name` is one of the seven English weekday ABBREVIATIONS (`Mon`..`Sun`) — the leading
/// token the IMF-fixdate and asctime formats carry, and the sibling of [`is_weekday_full`]. RFC
/// 9110 §5.6.7 dates open with a weekday token; a value whose weekday is not a recognized name is
/// malformed and must be rejected here, so an unparsable conditional is IGNORED (the object is
/// served) rather than fired as a spurious `304`/`412` (PR #611 review). The parsers otherwise
/// discarded the weekday bytes entirely, accepting `Xxx, 06 Nov 1994 …` as a valid date.
fn is_weekday_abbrev(name: &str) -> bool {
    const DAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    DAYS.contains(&name)
}

/// Whether `name` is one of the seven English weekday FULL names (`Monday`..`Sunday`) — the token
/// the obsolete RFC-850 format carries in place of [`is_weekday_abbrev`]'s three-letter form.
fn is_weekday_full(name: &str) -> bool {
    const DAYS: [&str; 7] = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ];
    DAYS.contains(&name)
}

/// Assemble a validated `(Y, M, D, h, m, s)` into epoch SECONDS, shared by the three
/// [`parse_http_date`] format parsers. Rejects an out-of-range time (`>= 24h`/`>= 60m`/`>= 60s`)
/// or an impossible calendar date (via [`days_from_civil`]). A pre-1970 date is well-formed
/// (RFC 9110 puts no floor on the date) and is CLAMPED to epoch 0 rather than failing the parse:
/// failing would make the caller IGNORE the conditional, and for `If-Unmodified-Since` that
/// INVERTS the answer — an object modified after a pre-epoch instant must FAIL (412), but an
/// ignored IUS serves the object (200). Clamped to 0, every real object (`modified > 0`) compares
/// as "modified after", the correct IUS (412) / IMS (200) verdict for any pre-1970 date.
fn ymd_hms_to_epoch(
    year: i64,
    month: u32,
    day: u32,
    hour: u64,
    minute: u64,
    second: u64,
) -> Option<u64> {
    if hour >= 24 || minute >= 60 || second >= 60 {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let total = days
        .checked_mul(86_400)?
        .checked_add((hour * 3_600 + minute * 60 + second) as i64)?;
    Some(total.max(0) as u64)
}

/// Days since the Unix epoch (1970-01-01) for a proleptic-Gregorian `(year, month, day)` —
/// Howard Hinnant's `days_from_civil`, the exact inverse of [`civil_from_days`]. Returns `None`
/// for an out-of-range month **or a day past the month's real length** (leap-year February
/// included) so an impossible calendar date (`30 Feb`, `31 Apr`) is ignored rather than misparsed:
/// a bare `day <= 31` check silently rolled `30 Feb` over into early March, answering a
/// conditional as if the client had named a real (later) instant. RFC 9110 §13.1.4 requires an
/// invalid date be ignored, so it must fail parsing here, not resolve to a neighbouring day.
fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(day) - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    Some(era * 146_097 + doe - 719_468)
}

/// The number of days in a proleptic-Gregorian month, so [`days_from_civil`] can reject a day
/// past the month's real end (`30 Feb`, `31 Sep`). February is 29 days in a leap year, 28
/// otherwise; `month` is a validated 1..=12 at every callsite.
fn days_in_month(year: i64, month: u32) -> u32 {
    const LEN: [u32; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if month == 2 && is_leap_year(year) {
        29
    } else {
        LEN[(month as usize - 1).min(11)]
    }
}

/// Whether `year` is a Gregorian leap year (divisible by 4, except centuries not divisible by
/// 400) — so leap-day (`29 Feb`) validates in a leap year and is rejected otherwise.
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Render `epoch_millis` as an RFC-7231 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) for
/// the `Last-Modified` header. Implemented in-tree (Howard Hinnant's civil-from-days) so no
/// HTTP-date/chrono dependency is pulled in — a new dependency would be a human-only
/// sign-off item (ADR-0003 audit + `deny.toml`), and the formatter is small.
///
/// **Whole seconds (#767).** IMF-fixdate has one-second resolution, so the stored
/// millisecond part is dropped. A listing's `<LastModified>` ([`iso8601`](crate::listing::iso8601)) truncates the same
/// way and always renders `.000Z`, so the header and the listing name the same instant for
/// every stored `modified` — the rule for every S3 surface that reports an object's
/// modification time, and what S3 itself does.
///
/// Returns `None` past year 9999: IMF-fixdate's year is exactly four digits, so a later
/// timestamp (metadata decoding accepts any `u64` — ADR-0045) has no valid rendering and
/// the caller omits the header, symmetric with `etag_header` on a malformed stored etag.
pub(crate) fn http_date(epoch_millis: u64) -> Option<String> {
    const SECS_PER_DAY: u64 = 86_400;
    let secs = epoch_millis / 1_000;
    let days = (secs / SECS_PER_DAY) as i64;
    let sod = secs % SECS_PER_DAY;
    let (hour, minute, second) = (sod / 3_600, (sod % 3_600) / 60, sod % 60);
    // 1970-01-01 was a Thursday; `days` is non-negative for any epoch time.
    let weekday = (((days % 7) + 4) % 7) as usize;
    let (year, month, day) = civil_from_days(days);
    if year > 9_999 {
        return None;
    }
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    Some(format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        WEEKDAYS[weekday],
        day,
        MONTHS[(month - 1) as usize],
        year,
        hour,
        minute,
        second,
    ))
}

/// Convert a day count since the Unix epoch (1970-01-01) into `(year, month, day)` —
/// Howard Hinnant's `civil_from_days`, exact for the whole `u64`-millis range the wire
/// carries. Used only by [`http_date`].
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    let year = if month <= 2 { year + 1 } else { year };
    (year, month, day)
}
