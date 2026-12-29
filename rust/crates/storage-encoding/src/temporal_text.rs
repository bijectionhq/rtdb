//! Temporal text rendering and ISO-8601 duration literals under explicit dialects (Pass H D22).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod temporal_text_step;
pub mod iso_interval;
use iso_interval::interval_step;

use std::fmt;
pub use temporal_text_step::DurationLiteral;
use {crate::{
    calendar::{CivilDate, CivilDateTime},
    logical::TimeUnit,
    zone::{FixedOffset, ZoneId},
}, rtdb_value::error::{Anomaly, Result}};

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NANOS_PER_DAY: i128 = crate::calendar::NANOS_PER_DAY as i128;

/// Explicit text dialect for rendering temporal values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextDialect {
    Iso8601,
    SpaceSeparated,
}

/// Converts a tick count in `unit` into whole nanoseconds.
pub fn nanos(value: i64, unit: TimeUnit) -> i128 {
    unit.nanos(value)
}

pub fn date(days: i64) -> Result<String> {
    Ok(CivilDate::from_epoch_day(days)?.to_string())
}

fn fraction(nanos: u32, grouped: bool) -> String {
    if nanos == 0 {
        return String::new();
    }
    let width = temporal_text_step::fraction_width(nanos, grouped);
    let mut value = format!("{nanos:09}");
    value.truncate(width);
    if !grouped {
        while value.ends_with('0') {
            value.pop();
        }
    }
    format!(".{value}")
}

/// Renders a nanosecond time-of-day in ISO 8601 form (omitting `:00` seconds when zero).
pub fn time(nanos: i128) -> Result<String> {
    time_text(nanos, false)
}

/// Renders a nanosecond time-of-day, optionally forcing seconds even when zero (PostgreSQL dialect).
pub fn time_text(value: i128, force_seconds: bool) -> Result<String> {
    if !temporal_text_step::in_day(value) {
        return Err(invalid("Time is outside a day"));
    }
    let seconds = value / NANOS_PER_SECOND;
    let sub = (value % NANOS_PER_SECOND) as u32;
    let mut text = format!("{:02}:{:02}", seconds / 3600, seconds / 60 % 60);
    if temporal_text_step::show_seconds(force_seconds, seconds % 60, sub) {
        text.push_str(&format!(":{:02}{}", seconds % 60, fraction(sub, !force_seconds)));
    }
    Ok(text)
}

fn offset_suffix(offset: i32) -> String {
    let absolute = offset.abs();
    if offset == 0 {
        "Z".into()
    } else {
        format!(
            "{}{:02}:{:02}{}",
            if offset < 0 { '-' } else { '+' },
            absolute / 3600,
            absolute / 60 % 60,
            if absolute % 60 == 0 {
                String::new()
            } else {
                format!(":{:02}", absolute % 60)
            }
        )
    }
}

/// Renders an epoch nanosecond timestamp under the ISO 8601 dialect with an optional zone.
pub fn timestamp(nanos: i128, zone: Option<&str>) -> Result<String> {
    let (offset, suffix) = if let Some(zone) = zone {
        let zone = ZoneId::parse(zone)?;
        let normalized = zone.to_string();
        let offset = zone
            .offset_at(i64::try_from(nanos.div_euclid(NANOS_PER_SECOND)).map_err(|_| overflow())?)?
            .seconds();
        let mut suffix = offset_suffix(offset);
        if temporal_text_step::show_zone(true, normalized == "Z", normalized.starts_with(['+', '-'])) {
            suffix.push('[');
            suffix.push_str(&normalized);
            suffix.push(']');
        }
        (offset, suffix)
    } else {
        (0, String::new())
    };
    let local = nanos + i128::from(offset) * NANOS_PER_SECOND;
    Ok(format!(
        "{}T{}{}",
        date(i64::try_from(local.div_euclid(NANOS_PER_DAY)).map_err(|_| overflow())?)?,
        time(local.rem_euclid(NANOS_PER_DAY))?,
        suffix
    ))
}

fn local_timestamp(local: CivilDateTime, iso: bool) -> Result<String> {
    let second = local.second_of_day();
    Ok(if iso {
        format!("{}T{}", local.date(), time_text(i128::from(local.nano_of_day()), false)?)
    } else {
        format!(
            "{} {:02}:{:02}:{:02}{}",
            local.date(),
            second / 3600,
            second / 60 % 60,
            second % 60,
            fraction(local.nano() / 1000 * 1000, false)
        )
    })
}

/// Renders a unit-scaled timestamp under an explicit `TextDialect`.
pub fn timestamp_with_dialect(
    value: i64,
    unit: TimeUnit,
    timezone: Option<&str>,
    dialect: TextDialect,
) -> Result<String> {
    let iso = dialect == TextDialect::Iso8601;
    let total = nanos(value, unit);
    let seconds = i64::try_from(total.div_euclid(NANOS_PER_SECOND)).map_err(invalid)?;
    let sub = total.rem_euclid(NANOS_PER_SECOND) as u32;
    let offset = timezone
        .map(ZoneId::parse)
        .transpose()?
        .map_or(Ok(FixedOffset::UTC), |zone| zone.offset_at(seconds))?;
    let local = CivilDateTime::from_epoch_second(
        seconds
            .checked_add(i64::from(offset.seconds()))
            .ok_or_else(|| invalid("Timestamp offset overflow"))?,
        sub,
    )?;
    let mut output = local_timestamp(local, iso)?;
    if let Some(zone) = timezone {
        if temporal_text_step::explicit_utc(iso, offset.seconds()) {
            output.push_str("+00:00");
        } else {
            output.push_str(&offset.to_string());
        }
        if temporal_text_step::show_zone(iso, zone == "Z", zone.starts_with(['+', '-'])) {
            output.push('[');
            output.push_str(zone);
            output.push(']');
        }
    }
    Ok(output)
}

pub fn duration(nanos: i128) -> Result<String> {
    let ticks = i64::try_from(nanos).map_err(|_| overflow())?;
    Ok(format_iso_duration(i128::from(ticks)))
}

pub fn interval(months: i32, days: i32, nanos: i64) -> String {
    let mut output = String::from("P");
    if months / 12 != 0 {
        output.push_str(&format!("{}Y", months / 12));
    }
    if months % 12 != 0 {
        output.push_str(&format!("{}M", months % 12));
    }
    if days != 0 {
        output.push_str(&format!("{days}D"));
    }
    if nanos != 0 {
        output.push_str(format_iso_duration(i128::from(nanos)).trim_start_matches('P'));
    }
    output
}

#[cfg(feature = "owned")]
pub fn interval_parts(value: &crate::value::Value) -> Option<(i32, i32, i64)> {
    use crate::value::Value;
    match value {
        Value::IntervalYearMonth(months) => Some((*months, 0, 0)),
        Value::IntervalDayTime { days, milliseconds } => {
            Some((0, *days, i64::from(*milliseconds) * 1_000_000))
        }
        Value::IntervalMonthDayNano { months, days, nanoseconds }
        | Value::IntervalMonthDayMicro { months, days, nanoseconds } => {
            Some((*months, *days, *nanoseconds))
        }
        _ => None,
    }
}

pub fn timestamp_range(lower: i64, upper: i64) -> Result<String> {
    let endpoint = |ticks| {
        timestamp(nanos(ticks, TimeUnit::Microsecond), Some("UTC"))
            .map(|text| format!("#time/zoned-date-time \"{text}\""))
    };
    Ok(format!("[{} {}]", endpoint(lower)?, endpoint(upper)?))
}

impl DurationLiteral {
    /// Maximum bytes of ISO text for a duration in the signed-second range.
    pub const MAX_TEXT_LEN: usize = "PT-2562047788015215H-59M-59.999999999S".len();

    pub fn parse(text: &str) -> std::result::Result<Self, &'static str> {
        let (seconds, fraction) = read_duration(text)?;
        Self::from_parts(seconds, fraction).ok_or("Text cannot be parsed to a Duration: overflow")
    }

    /// Microseconds, or nanoseconds where the text names a part of a microsecond. A whole second decides nothing here.
    pub fn unit(self) -> TimeUnit {
        crate::exact_ticks::exact_count(self.nanoseconds()).1
    }

    /// The exact ticks of [`Self::unit`], or an overflow where 64 bits do not hold them.
    pub fn ticks(self) -> Result<(i64, TimeUnit)> {
        crate::exact_ticks::exact_ticks(self.nanoseconds())
            .ok_or_else(|| Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "Duration exceeds a 64-bit count of its precision"))
    }

    #[allow(clippy::expect_used, reason = "A `String` takes every write, and `write_iso_duration` fails for nothing else.")]
    pub fn to_iso_string(self) -> String {
        let mut text = String::with_capacity(Self::MAX_TEXT_LEN);
        write_iso_duration(&mut text, self.nanoseconds())
            .expect("writing a duration to a String cannot fail");
        text
    }
}

impl TryFrom<(i64, u32)> for DurationLiteral {
    type Error = &'static str;

    fn try_from((seconds, nanosecond): (i64, u32)) -> std::result::Result<Self, Self::Error> {
        Self::from_parts(seconds.into(), nanosecond).ok_or("Invalid duration nanosecond fraction")
    }
}

impl From<DurationLiteral> for (i64, u32) {
    fn from(duration: DurationLiteral) -> Self {
        duration.parts()
    }
}

impl fmt::Display for DurationLiteral {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_iso_duration(formatter, self.nanoseconds())
    }
}

/// Parses `[+-]?P([+-]?[0-9]+D)?(T([+-]?[0-9]+H)?([+-]?[0-9]+M)?([+-]?[0-9]+([.,][0-9]{0,9})?S)?)?`
/// case-insensitively with overflow checking.
pub fn parse_iso_duration_nanos(text: &str) -> std::result::Result<i128, &'static str> {
    DurationLiteral::parse(text).map(DurationLiteral::nanoseconds)
}

fn read_duration(text: &str) -> std::result::Result<(i128, u32), &'static str> {
    const INVALID: &str = "Text cannot be parsed to a Duration";
    const OVERFLOW: &str = "Text cannot be parsed to a Duration: overflow";

    fn signed_digits<'a>(text: &'a str, pos: &mut usize) -> Option<&'a str> {
        let bytes = text.as_bytes();
        let start = *pos;
        if matches!(bytes.get(*pos), Some(b'+' | b'-')) {
            *pos += 1;
        }
        let digit_start = *pos;
        *pos = temporal_text_step::digits_end(bytes, *pos);
        if *pos == digit_start {
            *pos = start;
            return None;
        }
        text.get(start..*pos)
    }

    fn duration_days<'a>(text: &'a str, pos: &mut usize) -> Option<&'a str> {
        let saved = *pos;
        let number = signed_digits(text, pos)?;
        if matches!(text.as_bytes().get(*pos), Some(b'D' | b'd')) {
            *pos += 1;
            Some(number)
        } else {
            *pos = saved;
            None
        }
    }

    struct Clock<'a> {
        hours: Option<&'a str>,
        minutes: Option<&'a str>,
        seconds: Option<&'a str>,
        fraction: Option<&'a str>,
    }

    fn read_fraction<'a>(text: &'a str, pos: &mut usize) -> std::result::Result<&'a str, &'static str> {
        let bytes = text.as_bytes();
        let start = *pos + 1;
        *pos = temporal_text_step::digits_end(bytes, start);
        let frac = text.get(start..*pos).ok_or(INVALID)?;
        if !temporal_text_step::valid_fraction(frac.len(), matches!(bytes.get(*pos), Some(b'S' | b's'))) {
            return Err(INVALID);
        }
        Ok(frac)
    }

    enum ClockUnit { Hours, Minutes, Seconds, Fraction }

    fn clock_unit(marker: u8) -> std::result::Result<(ClockUnit, u8), &'static str> {
        match marker {
            b'H' => Ok((ClockUnit::Hours, 1)),
            b'M' => Ok((ClockUnit::Minutes, 2)),
            b'S' => Ok((ClockUnit::Seconds, 3)),
            b'.' | b',' => Ok((ClockUnit::Fraction, 3)),
            _ => Err(INVALID),
        }
    }

    impl<'a> Clock<'a> {
        fn record(&mut self, text: &'a str, pos: &mut usize, stage: u8, num: &'a str) -> std::result::Result<u8, &'static str> {
            let bytes = text.as_bytes();
            let marker = bytes.get(*pos).ok_or(INVALID)?.to_ascii_uppercase();
            let (unit, next) = clock_unit(marker)?;
            if !temporal_text_step::next_unit(stage, next) { return Err(INVALID); }
            match unit {
                ClockUnit::Hours => self.hours = Some(num),
                ClockUnit::Minutes => self.minutes = Some(num),
                ClockUnit::Seconds => self.seconds = Some(num),
                ClockUnit::Fraction => {
                    self.seconds = Some(num);
                    self.fraction = Some(read_fraction(text, pos)?);
                }
            }
            Ok(next)
        }
    }

    fn read_clock(text: &str, mut pos: usize) -> std::result::Result<Clock<'_>, &'static str> {
        let bytes = text.as_bytes();
        let mut clock = Clock { hours: None, minutes: None, seconds: None, fraction: None };
        let mut stage = 0u8;
        while pos < bytes.len() {
            let num = signed_digits(text, &mut pos).ok_or(INVALID)?;
            stage = clock.record(text, &mut pos, stage, num)?;
            pos += 1;
        }
        Ok(clock)
    }

    fn component(value: Option<&str>, multiplier: i64, error: &'static str) -> std::result::Result<i64, &'static str> {
        value
            .map(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .and_then(|v| interval_step::scaled_seconds(v, multiplier))
                    .ok_or(error)
            })
            .transpose()
            .map(|v| v.unwrap_or_default())
    }

    fn header(bytes: &[u8]) -> std::result::Result<(bool, usize), &'static str> {
        let mut pos = 0;
        let negate_all = match bytes.get(pos) {
            Some(b'-') => {
                pos += 1;
                true
            }
            Some(b'+') => {
                pos += 1;
                false
            }
            _ => false,
        };
        if !matches!(bytes.get(pos), Some(b'P' | b'p')) {
            return Err(INVALID);
        }
        pos += 1;
        Ok((negate_all, pos))
    }

    let bytes = text.as_bytes();
    let (negate_all, mut pos) = header(bytes)?;
    let days = duration_days(text, &mut pos);
    let saw_t = matches!(bytes.get(pos), Some(b'T' | b't'));
    if !saw_t && pos != bytes.len() { return Err(INVALID); }
    let Clock { hours, minutes, seconds, fraction: fraction_str } = read_clock(text, pos + usize::from(saw_t))?;
    if !temporal_text_step::complete_duration(days.is_some(), saw_t, hours.is_some(), minutes.is_some(), seconds.is_some()) {
        return Err(INVALID);
    }

    let day_seconds = component(days, 86_400, "Text cannot be parsed to a Duration: days")?;
    let hour_seconds = component(hours, 3600, "Text cannot be parsed to a Duration: hours")?;
    let minute_seconds = component(minutes, 60, "Text cannot be parsed to a Duration: minutes")?;
    let whole_seconds = component(seconds, 1, "Text cannot be parsed to a Duration: seconds")?;
    let whole_seconds = interval_step::duration_seconds(day_seconds, hour_seconds, minute_seconds, whole_seconds)
        .ok_or(OVERFLOW)?;

    finish_duration(whole_seconds, fraction_str, seconds, negate_all)
}

fn finish_duration(whole_seconds: i64, fraction_str: Option<&str>, seconds: Option<&str>, negate_all: bool) -> std::result::Result<(i128, u32), &'static str> {
    let negative = seconds.is_some_and(|s| s.starts_with('-'));
    let fraction = iso_interval::parse_fraction(fraction_str.unwrap_or_default(), negative)
        .map_err(|_| "Text cannot be parsed to a Duration: fraction")?;
    interval_step::normalized_duration(whole_seconds, fraction, negate_all)
        .ok_or("Text cannot be parsed to a Duration: overflow")
}

#[allow(clippy::expect_used, reason = "A `String` takes every write, and `write_iso_duration` fails for nothing else.")]
pub fn format_iso_duration(nanos: i128) -> String {
    let mut output = String::new();
    write_iso_duration(&mut output, nanos).expect("writing a duration to a String cannot fail");
    output
}

fn write_fraction(output: &mut impl fmt::Write, remainder: i128) -> fmt::Result {
    let mut value = remainder.unsigned_abs();
    let mut digits = [b'0'; 9];
    for digit in digits.iter_mut().rev() {
        *digit += (value % 10) as u8;
        value /= 10;
    }
    let digits = std::str::from_utf8(&digits).map_err(|_| fmt::Error)?;
    output.write_char('.')?;
    output.write_str(digits.trim_end_matches('0'))?;
    Ok(())
}

fn write_iso_duration(output: &mut impl fmt::Write, nanos: i128) -> fmt::Result {
    if nanos == 0 {
        return output.write_str("PT0S");
    }
    let whole_seconds = nanos / NANOS_PER_SECOND;
    let remainder = nanos % NANOS_PER_SECOND;
    let (hours, minutes, seconds) = (
        whole_seconds / 3600,
        whole_seconds / 60 % 60,
        whole_seconds % 60,
    );
    output.write_str("PT")?;
    if hours != 0 {
        write!(output, "{hours}H")?;
    }
    if minutes != 0 {
        write!(output, "{minutes}M")?;
    }
    if temporal_text_step::write_seconds(hours, minutes, seconds, remainder) {
        if temporal_text_step::negative_zero(seconds, remainder) {
            output.write_char('-')?;
        }
        write!(output, "{seconds}")?;
        if remainder != 0 {
            write_fraction(output, remainder)?;
        }
        output.write_char('S')?;
    }
    Ok(())
}

fn invalid(error: impl fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::TEMPORAL_TEXT, error.to_string())
}

fn overflow() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "data exception - overflow error")
}

/// Failure kind returned when parsing an unqualified SQL interval literal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IntervalLiteralError {
    NoMatch,
    Invalid(String),
}

impl IntervalLiteralError {
    pub fn is_overflow(&self) -> bool {
        matches!(self.message(), Some("long overflow" | "integer overflow" | "Text cannot be parsed to a Duration: overflow"))
    }

    pub fn message(&self) -> Option<&str> {
        match self {
            Self::NoMatch => None,
            Self::Invalid(message) => Some(message),
        }
    }
}

/// Parses an ISO-8601 (`P...T...`) or PostgreSQL (`N years ...`) interval literal into a [`crate::value::Value`].
#[cfg(feature = "owned")]
pub fn parse_interval_literal(text: &str) -> std::result::Result<crate::value::Value, IntervalLiteralError> {
    let (months, days, nanoseconds) = parse_interval_parts(text, false)?;
    Ok(if nanoseconds % 1000 != 0 {
        crate::value::Value::IntervalMonthDayNano { months, days, nanoseconds }
    } else if temporal_text_step::has_clock(days, nanoseconds) {
        crate::value::Value::IntervalMonthDayMicro { months, days, nanoseconds }
    } else {
        crate::value::Value::IntervalYearMonth(months)
    })
}

/// Parses interval text used as a fixed duration, with fractional clock units.
pub fn parse_fixed_duration_interval(text: &str) -> std::result::Result<i128, IntervalLiteralError> {
    let (months, days, nanoseconds) = parse_interval_parts(text, true)?;
    if months != 0 {
        return Err(IntervalLiteralError::Invalid("Cannot convert months to a fixed duration".into()));
    }
    Ok(i128::from(days) * 86_400 * NANOS_PER_SECOND + i128::from(nanoseconds))
}

type IntervalParts = (i32, i32, i64);

fn parse_interval_parts(text: &str, fractional_units: bool) -> std::result::Result<IntervalParts, IntervalLiteralError> {
    parse_iso_interval(text)
        .and_then(|value| match value {
            Some(parts) => Ok(Some(parts)),
            None => parse_postgres_interval(text, fractional_units),
        })
        .map_err(IntervalLiteralError::Invalid)?
        .ok_or(IntervalLiteralError::NoMatch)
}

fn interval_prefix(text: &str) -> Option<(bool, &str)> {
    if let Some(rest) = text.strip_prefix("-P") { return Some((true, rest)); }
    text.strip_prefix('P').map(|rest| (false, rest))
}

fn interval_sections(rest: &str) -> Option<(&str, Option<&str>)> {
    let (date_part, time_part) = match rest.split_once('T') {
        Some((d, t)) => (d, Some(t)),
        None => (rest, None),
    };
    if !date_part.bytes().all(temporal_text_step::date_byte) {
        return None;
    }
    if time_part.is_some_and(|part| !part.bytes().all(temporal_text_step::time_byte)) {
        return None;
    }
    Some((date_part, time_part))
}

fn parse_iso_interval(text: &str) -> std::result::Result<Option<IntervalParts>, String> {
    let Some((negative, rest)) = interval_prefix(text) else { return Ok(None); };
    let Some((date_part, time_part)) = interval_sections(rest) else { return Ok(None); };
    let (years, months, days) = if date_part.is_empty() {
        (0, 0, 0)
    } else {
        parse_iso_period(date_part, negative)?
    };
    let nanos = match time_part {
        Some(t) if !t.is_empty() => parse_iso_time_duration(t, negative)?,
        _ => 0,
    };
    let months = i32::try_from(i64::from(years) * 12 + i64::from(months))
        .map_err(|_| String::from("integer overflow"))?;
    let nanos = i64::try_from(nanos).map_err(|_| String::from("long overflow"))?;
    Ok(Some((months, days, nanos)))
}

fn invalid_period_number(num: &str) -> bool {
    num.is_empty() || !num.bytes().all(temporal_text_step::signed_digit)
}

fn parse_iso_period(text: &str, negative: bool) -> std::result::Result<(i32, i32, i32), String> {
    let invalid = || String::from("Text cannot be parsed to a Period");
    let mut rest = text;
    let mut take = |unit: char| -> std::result::Result<i32, String> {
        let Some((num, after)) = rest.split_once(unit) else {
            return Ok(0);
        };
        if invalid_period_number(num) {
            return Err(invalid());
        }
        let value = num.parse::<i32>().map_err(|_| invalid())?;
        rest = after;
        if negative {
            value.checked_neg().ok_or_else(invalid)
        } else {
            Ok(value)
        }
    };
    let years = take('Y')?;
    let months = take('M')?;
    let weeks = take('W')?;
    let days = take('D')?;
    if !rest.is_empty() {
        return Err(invalid());
    }
    let days = weeks
        .checked_mul(7)
        .and_then(|w| days.checked_add(w))
        .ok_or_else(|| String::from("integer overflow"))?;
    Ok((years, months, days))
}

fn interval_fraction(frac_str: Option<&str>, whole_str: &str) -> std::result::Result<i32, String> {
    let invalid = || String::from("Text cannot be parsed to a Duration");
    Ok(match frac_str {
        Some(f) if !f.is_empty() => {
            if f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            let raw = f.parse::<i32>().map_err(|_| invalid())?
                * 10i32.pow(9 - f.len() as u32);
            if whole_str.starts_with('-') { -raw } else { raw }
        }
        Some(_) | None => 0,
    })
}

fn interval_seconds(rest: &str) -> std::result::Result<(i64, i32), String> {
    let invalid = || String::from("Text cannot be parsed to a Duration");
    Ok(if let Some((body, after)) = rest.split_once('S') {
        if !after.is_empty() {
            return Err(invalid());
        }
        let (whole_str, frac_str) = match body.split_once('.') {
            Some((w, f)) => (w, Some(f)),
            None => (body, None),
        };
        if invalid_period_number(whole_str) {
            return Err(invalid());
        }
        let secs = whole_str
            .parse::<i64>()
            .map_err(|_| String::from("Text cannot be parsed to a Duration: seconds"))?;
        (secs, interval_fraction(frac_str, whole_str)?)
    } else {
        if !rest.is_empty() {
            return Err(invalid());
        }
        (0, 0)
    })
}

fn parse_iso_time_duration(text: &str, negative: bool) -> std::result::Result<i128, String> {
    let invalid = || String::from("Text cannot be parsed to a Duration");
    let mut rest = text;
    let mut take_scaled = |unit: char, mult: i64, name: &str| -> std::result::Result<i64, String> {
        let Some((num, after)) = rest.split_once(unit) else {
            return Ok(0);
        };
        if invalid_period_number(num) {
            return Err(invalid());
        }
        rest = after;
        num.parse::<i64>()
            .ok()
            .and_then(|v| v.checked_mul(mult))
            .ok_or_else(|| format!("Text cannot be parsed to a Duration: {name}"))
    };
    let hours = take_scaled('H', 3600, "hours")?;
    let minutes = take_scaled('M', 60, "minutes")?;
    let (seconds, fraction) = interval_seconds(rest)?;
    let total_seconds = minutes
        .checked_add(seconds)
        .and_then(|s| hours.checked_add(s))
        .ok_or_else(|| String::from("Text cannot be parsed to a Duration: overflow"))?;
    let nanos = i128::from(total_seconds) * NANOS_PER_SECOND + i128::from(fraction);
    i64::try_from(nanos.div_euclid(NANOS_PER_SECOND))
        .map_err(|_| String::from("Text cannot be parsed to a Duration: overflow"))?;
    let nanos = if negative { -nanos } else { nanos };
    i64::try_from(nanos.div_euclid(NANOS_PER_SECOND))
        .map_err(|_| String::from("Text cannot be parsed to a Duration: overflow"))?;
    Ok(nanos)
}

fn postgres_number_end(bytes: &[u8], start: usize, fractional_units: bool) -> Option<usize> {
    let digits = start + usize::from(bytes.get(start) == Some(&b'-'));
    let end = temporal_text_step::digits_end(bytes, digits);
    if end == digits { return None; }
    if fractional_units && bytes.get(end) == Some(&b'.') && bytes.get(end + 1).is_some_and(u8::is_ascii_digit) {
        return Some(temporal_text_step::digits_end(bytes, end + 1));
    }
    Some(end)
}

fn clock_amount(unit: &str, num_str: &str) -> std::result::Result<i128, String> {
    let integer = |number: &str| number.parse::<i64>()
        .map_err(|_| format!("For input string: \"{num_str}\""));
    let multiplier = match unit {
        "hour" | "hours" => 3_600_000_000_000,
        "minute" | "minutes" => 60_000_000_000,
        _ => 1_000_000_000,
    };
    let amount = if let Some((whole, fraction)) = num_str.split_once('.') {
        if fraction.len() > 9 {
            return Err(format!("For input string: \"{num_str}\""));
        }
        let fraction_nanos = i128::from(integer(fraction)?) * multiplier
            / 10i128.pow(fraction.len() as u32);
        let integral = i128::from(integer(whole)?) * multiplier;
        integral + if whole.starts_with('-') { -fraction_nanos } else { fraction_nanos }
    } else {
        i128::from(integer(num_str)?) * multiplier
    };
    Ok(amount)
}

fn add_interval_unit(result: &mut IntervalParts, num_str: &str, unit: &str) -> std::result::Result<(), String> {
    let add_period = |target: &mut i32, value: i64, mult: i64| -> std::result::Result<(), String> {
        let v = value.checked_mul(mult).ok_or_else(|| String::from("long overflow"))?;
        let v = i32::try_from(v).map_err(|_| String::from("integer overflow"))?;
        *target = target.checked_add(v).ok_or_else(|| String::from("integer overflow"))?;
        Ok(())
    };
    let integer = |number: &str| number.parse::<i64>()
        .map_err(|_| format!("For input string: \"{num_str}\""));
    let (months, days, nanos) = result;
    match unit {
        "year" | "years" => add_period(months, integer(num_str)?, 12)?,
        "month" | "months" => add_period(months, integer(num_str)?, 1)?,
        "week" | "weeks" => add_period(days, integer(num_str)?, 7)?,
        "day" | "days" => add_period(days, integer(num_str)?, 1)?,
        _ => {
            let amount = clock_amount(unit, num_str)?;
            *nanos = i64::try_from(i128::from(*nanos) + amount).map_err(|_| String::from("long overflow"))?;
        }
    }
    Ok(())
}

fn postgres_unit_bounds(bytes: &[u8], mut i: usize) -> (usize, usize) {
    while bytes.get(i).is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')) {
        i += 1;
    }
    let unit_start = i;
    while bytes.get(i).is_some_and(u8::is_ascii_alphabetic) {
        i += 1;
    }
    (unit_start, i)
}

fn postgres_unit(unit: &str) -> bool {
    matches!(
        unit,
        "year" | "years" | "month" | "months" | "week" | "weeks" | "day" | "days"
            | "hour" | "hours" | "minute" | "minutes" | "second" | "seconds"
    )
}

fn parse_postgres_interval(text: &str, fractional_units: bool) -> std::result::Result<Option<IntervalParts>, String> {
    let misread = || String::from("Interval text is not read at its characters");
    let lower = text.to_lowercase();
    let bytes = lower.as_bytes();
    let mut i = 0;
    let mut result: Option<IntervalParts> = None;
    while i < bytes.len() {
        let num_start = i;
        let Some(end) = postgres_number_end(bytes, i, fractional_units) else {
            i += 1;
            continue;
        };
        i = end;
        let num_str = lower.get(num_start..i).ok_or_else(misread)?;
        let (unit_start, unit_end) = postgres_unit_bounds(bytes, i);
        i = unit_end;
        let unit = lower.get(unit_start..i).ok_or_else(misread)?;
        let matched = postgres_unit(unit);
        if !matched {
            continue;
        }
        add_interval_unit(result.get_or_insert((0, 0, 0)), num_str, unit)?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporal_spelling_supports_iso_and_postgres_dialects() {
        assert_eq!(
            timestamp(1_234_000_000, Some("UTC")).unwrap(),
            "1970-01-01T00:00:01.234Z[UTC]"
        );
        assert_eq!(
            timestamp_with_dialect(1_234_000, TimeUnit::Microsecond, Some("UTC"), TextDialect::Iso8601).unwrap(),
            "1970-01-01T00:00:01.234Z[UTC]"
        );
        assert_eq!(
            timestamp_with_dialect(1_234_000, TimeUnit::Microsecond, Some("UTC"), TextDialect::SpaceSeparated).unwrap(),
            "1970-01-01 00:00:01.234+00:00"
        );
        assert_eq!(time(1_000).unwrap(), "00:00:00.000001");
        assert_eq!(time_text(0, true).unwrap(), "00:00:00");
        assert_eq!(time_text(0, false).unwrap(), "00:00");
        assert_eq!(interval(14, -3, 500_000_000), "P1Y2M-3DT0.5S");
        assert!(duration(i128::from(i64::MAX) + 1).is_err());
    }

    #[test]
    fn duration_readers_agree_on_borrows_negation_and_intermediate_overflow() {
        for (text, expected) in [
            ("PT-9223372036854775808S", (i64::MIN, 0)),
            ("PT9223372036854775807.999999999S", (i64::MAX, 999_999_999)),
            ("-PT-0.1S", (0, 100_000_000)),
            ("PT-0.000000001S", (-1, 999_999_999)),
            ("-PT9223372036854775807.999999999S", (i64::MIN, 1)),
        ] {
            let literal = DurationLiteral::parse(text).unwrap();
            assert_eq!(<(i64, u32)>::from(literal), expected, "{text}");
            assert_eq!(DurationLiteral::try_from(expected).unwrap(), literal);
            assert_eq!(parse_iso_duration_nanos(text).unwrap(), i128::from(expected.0) * NANOS_PER_SECOND + i128::from(expected.1));
            assert_eq!(iso_interval::duration(text).unwrap(), expected, "{text}");
        }
        for text in [
            "PT-9223372036854775808.000000001S",
            "-PT-9223372036854775808S",
            "PT-1H1M9223372036854775807S",
            "PT2562047788015216H-3600S",
        ] {
            assert!(DurationLiteral::parse(text).is_err(), "{text}");
            assert!(iso_interval::duration(text).is_err(), "{text}");
        }
    }

    #[test]
    fn duration_precision_is_known_even_when_the_tick_count_overflows() {
        for seconds in [i64::MIN, i64::MAX] {
            for (fraction, unit) in [(0, TimeUnit::Microsecond), (1_000, TimeUnit::Microsecond), (1, TimeUnit::Nanosecond)] {
                let duration = DurationLiteral::try_from((seconds, fraction)).unwrap();
                assert_eq!(duration.unit(), unit);
                assert!(duration.ticks().is_err());
            }
        }
    }

    #[test]
    fn duration_literals_round_trip_and_refuse_invalid_forms() {
        let duration = DurationLiteral::parse("-PT9223372037.000000001S").unwrap();
        assert_eq!((duration.unit(), duration.ticks().is_err()), (TimeUnit::Nanosecond, true));
        for (text, ticks) in [("-PT0.0000015S", (-1_500, TimeUnit::Nanosecond)), ("-PT0.000001S", (-1, TimeUnit::Microsecond)), ("P1D", (86_400_000_000, TimeUnit::Microsecond))] {
            let duration = DurationLiteral::parse(text).unwrap();
            assert_eq!((duration.unit(), duration.ticks().unwrap()), (ticks.1, ticks), "{text}");
        }
        assert_eq!(duration.nanoseconds(), -9_223_372_037_000_000_001);
        assert_eq!(duration.to_string(), "PT-2562047H-47M-17.000000001S");
        assert_eq!(DurationLiteral::parse("p2dt3h4m5,5s").unwrap().nanoseconds(), ((2 * 86400 + 3 * 3600 + 4 * 60 + 5) as i128) * NANOS_PER_SECOND + 500_000_000);
        let encoded = serde_json::to_value(duration).unwrap();
        assert_eq!(encoded, serde_json::json!([-9_223_372_038i64, 999_999_999]));
        assert_eq!(serde_json::from_value::<DurationLiteral>(encoded).unwrap(), duration);
        assert!(serde_json::from_value::<DurationLiteral>(serde_json::json!([0, 1_000_000_000])).is_err());
        for bad in ["", "P", "PT", "P1DT", "1S", "PT1S2H", "PT0.1234567890S"] {
            assert!(DurationLiteral::parse(bad).is_err(), "{bad}");
        }
    }

    #[cfg(feature = "owned")]
    #[test]
    fn interval_literal_parses_iso_and_postgres_forms() {
        assert_eq!(parse_interval_literal("P1Y2M").unwrap(), crate::value::Value::IntervalYearMonth(14));
        assert_eq!(
            parse_interval_literal("P1DT2H3M4.5S").unwrap(),
            crate::value::Value::IntervalMonthDayMicro { months: 0, days: 1, nanoseconds: 7_384_500_000_000 }
        );
        assert_eq!(
            parse_interval_literal("2 years 3 days 4 hours").unwrap(),
            crate::value::Value::IntervalMonthDayMicro { months: 24, days: 3, nanoseconds: 14_400_000_000_000 }
        );
        assert_eq!(parse_interval_literal("not-an-interval"), Err(IntervalLiteralError::NoMatch));
    }
}
