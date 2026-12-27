//! The one reader of ISO-8601 periods and durations as the PostgreSQL and the Transit wire write them.

#[path = "interval_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval_step;
use interval_step as step;

/// Which spellings of a component a text may use.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    /// Capital designators, no plus sign, and a point before the fraction: an `interval`.
    Interval,
    /// Either case, either sign, and a point or a comma before the fraction: a `Period` or a `Duration` of Java.
    Java,
}

/// Why a text is no period or duration. Each wire gives it its own refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IsoRefusal {
    Malformed(String),
    /// The text is well formed, and its microseconds have no 64-bit count.
    MicrosecondOverflow,
}

impl std::fmt::Display for IsoRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Malformed(message) => message,
            Self::MicrosecondOverflow => "Duration microseconds overflow",
        })
    }
}

type Result<T> = std::result::Result<T, IsoRefusal>;

fn invalid(error: impl std::fmt::Display) -> IsoRefusal { IsoRefusal::Malformed(error.to_string()) }

/// The months, the days and the nanoseconds of an `interval`.
pub fn parse(text: &str) -> Result<(i32, i32, i64)> {
    let (negative, text) = text.strip_prefix('-').map_or((false, text), |text| (true, text));
    let text = text.strip_prefix('P').ok_or_else(|| invalid("Interval requires an ISO-8601 P prefix"))?;
    let (period, time) = text.split_once('T').map_or((text, ""), |parts| parts);
    let (months, days) = period_parts(period, negative, Dialect::Interval)?;
    let months = i32::try_from(months).map_err(invalid)?;
    let (seconds, fraction) = duration_parts(time, 0, negative, Dialect::Interval)?;
    let nanos = duration_nanos(seconds, fraction)?;
    Ok((months, days, nanos))
}

fn period_parts(period: &str, negative: bool, dialect: Dialect) -> Result<(i64, i32)> {
    let (mut years, mut months, mut weeks, mut days) = (0i32, 0i32, 0i32, 0i32);
    let mut remaining = period;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let unit = if dialect == Dialect::Java { unit.to_ascii_uppercase() } else { unit };
        let (index, field) = match unit { b'Y' => (0, &mut years), b'M' => (1, &mut months), b'W' => (2, &mut weeks), b'D' => (3, &mut days), _ => return Err(invalid("Invalid ISO period unit")) };
        ordered(&mut previous, index)?;
        signed_digits(number, dialect)?;
        let value = number.parse::<i32>().map_err(invalid)?;
        *field = step::period_value(value, negative).ok_or_else(|| invalid("Interval period overflow"))?;
    }
    let months = step::month_count(years, months);
    let days = step::day_count(weeks, days).ok_or_else(|| invalid("Interval days overflow"))?;
    Ok((months, days))
}

/// The microseconds of a duration, rounded down.
pub fn duration_micros(text: &str) -> Result<i64> {
    let (seconds, nanos) = duration(text)?;
    step::total_micros(seconds, nanos)
        .ok_or(IsoRefusal::MicrosecondOverflow)
}

/// The nanoseconds of the seconds and the fraction that [`duration`] gives.
pub fn duration_nanos(seconds: i64, fraction: u32) -> Result<i64> {
    i64::try_from(step::total_nanos(seconds, fraction)).map_err(invalid)
}

/// The months and the days of a period.
pub fn period(text: &str) -> Result<(i32, i32)> {
    let (negative, text) = signed_body(text, "Period requires an ISO-8601 P prefix")?;
    if text.is_empty() { return Err(invalid("Period requires a component")); }
    let (months, days) = period_parts(text, negative, Dialect::Java)?;
    Ok((i32::try_from(months).map_err(invalid)?, days))
}

/// Whether the text after one sign and the designator `P` is negated, and that text.
fn signed_body<'a>(text: &'a str, missing: &'static str) -> Result<(bool, &'a str)> {
    let (negative, text) = text.strip_prefix('-').map_or((false, text.strip_prefix('+').unwrap_or(text)), |text| (true, text));
    let text = text.strip_prefix(['P', 'p']).ok_or_else(|| invalid(missing))?;
    Ok((negative, text))
}

/// The seconds of a duration, and the nanoseconds past them.
pub fn duration(text: &str) -> Result<(i64, u32)> {
    let (negative, text) = signed_body(text, "Duration requires an ISO-8601 P prefix")?;
    let (date, time) = text.split_once(['T', 't']).map_or((text, None), |(date, time)| (date, Some(time)));
    if !step::has_component(!date.is_empty(), time.map(|part| !part.is_empty()), text.ends_with('T')) { return Err(invalid("Duration requires a component")); }
    let days = if date.is_empty() { 0 } else {
        let number = date.strip_suffix(['D', 'd']).ok_or_else(|| invalid("Duration date part requires days"))?;
        signed_digits(number, Dialect::Java)?;
        step::day_seconds(number.parse::<i64>().map_err(invalid)?).ok_or_else(|| invalid("Duration days overflow"))?
    };
    duration_parts(time.unwrap_or_default(), days, negative, Dialect::Java)
}

fn duration_parts(time: &str, days: i64, negative: bool, dialect: Dialect) -> Result<(i64, u32)> {
    let (mut hours, mut minutes, mut seconds) = (0i64, 0i64, 0i64);
    let mut fraction = 0i32;
    let mut remaining = time;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let unit = if dialect == Dialect::Java { unit.to_ascii_uppercase() } else { unit };
        let (index, field, multiplier) = match unit { b'H' => (0, &mut hours, 3600), b'M' => (1, &mut minutes, 60), b'S' => (2, &mut seconds, 1), _ => return Err(invalid("Invalid ISO duration unit")) };
        ordered(&mut previous, index)?;
        let (whole, fractional) = seconds_parts(number, unit, dialect);
        signed_digits(whole, dialect)?;
        *field = whole.parse::<i64>().map_err(invalid)?.checked_mul(multiplier).ok_or_else(|| invalid("Interval seconds overflow"))?;
        if let Some(digits) = fractional {
            fraction = parse_fraction(digits, whole.starts_with('-'))?;
        }
    }
    finish_duration(days, hours, minutes, seconds, fraction, negative)
}

fn seconds_parts(number: &str, unit: u8, dialect: Dialect) -> (&str, Option<&str>) {
    let parts = if dialect == Dialect::Java { number.split_once(['.', ',']) } else { number.split_once('.') };
    match parts {
        Some((whole, fractional)) if unit == b'S' => (whole, Some(fractional)),
        _ => (number, None),
    }
}

fn parse_fraction(digits: &str, negative: bool) -> Result<i32> {
    if !step::fraction_fits(digits.len()) || !step::all_digits(digits.as_bytes()) {
        return Err(invalid("Interval seconds allow at most nine fractional digits"));
    }
    let value = digits.bytes().fold(0i32, |value, byte| value * 10 + i32::from(byte - b'0'));
    let magnitude = value * 10i32.pow(9 - digits.len() as u32);
    Ok(step::signed_fraction(magnitude, negative))
}

fn finish_duration(
    days: i64, hours: i64, minutes: i64, seconds: i64, fraction: i32, negative: bool,
) -> Result<(i64, u32)> {
    let seconds = step::add_seconds(minutes, seconds)
        .and_then(|minutes| step::add_seconds(hours, minutes))
        .and_then(|seconds| step::add_seconds(days, seconds))
        .and_then(|seconds| step::add_seconds(seconds, i64::from(fraction.div_euclid(1_000_000_000))))
        .ok_or_else(|| invalid("Duration seconds overflow"))?;
    let fraction = fraction.rem_euclid(1_000_000_000) as u32;
    if !negative { return Ok((seconds, fraction)); }
    let (seconds, fraction) = step::negated(seconds, fraction);
    Ok((i64::try_from(seconds).map_err(invalid)?, fraction))
}

fn component<'a>(remaining: &mut &'a str) -> Result<(&'a str, u8)> {
    let input = *remaining;
    let number = input.trim_start_matches(|character: char| !character.is_ascii_alphabetic());
    let mut rest = number.chars();
    let unit = rest.next().ok_or_else(|| invalid("Unterminated ISO interval component"))?;
    *remaining = rest.as_str();
    Ok((input.split_at(input.len() - number.len()).0, u8::try_from(unit).map_err(invalid)?))
}

fn signed_digits(number: &str, dialect: Dialect) -> Result<()> {
    let digits = number.strip_prefix('-').or_else(|| if dialect == Dialect::Java { number.strip_prefix('+') } else { None }).unwrap_or(number);
    if digits.is_empty() || !step::all_digits(digits.as_bytes()) { return Err(invalid("Invalid ISO interval number")); }
    Ok(())
}

fn ordered(previous: &mut Option<usize>, index: usize) -> Result<()> {
    if !step::interval_component_order_ok(*previous, index) { return Err(invalid("Repeated or out-of-order interval component")); }
    *previous = Some(index);
    Ok(())
}
