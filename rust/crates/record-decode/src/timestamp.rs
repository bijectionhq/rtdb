//! Native, locale-free RTDB timestamp grammar evaluated against the binding's pinned tzdb
//! (Pass F §1.4, §3.2, M12, I10-02).
//!
//! Supported native tokens:
//! - `YYYY`: 4-digit year
//! - `MM`: 2-digit month (`01`..=`12`)
//! - `DD`: 2-digit day of month (`01`..=`31`)
//! - `HH`: 2-digit 24-hour (`00`..=`23`)
//! - `mm`: 2-digit minute (`00`..=`59`)
//! - `ss`: 2-digit second (`00`..=`59`)
//! - `SSS`: 3-digit milliseconds (`000`..=`999`)
//! - `SSSSSS`: 6-digit microseconds (`000000`..=`999999`)
//! - `Z` or `XXX`: offset (`Z`, `±HH:MM`, or `±HHMM`)
//! - `'...'`: literal text (`''` for single quote)
//! - Non-ASCII-letter punctuation (e.g. `-`, `:`, `T`, ` `, `/`, `.`) as literal separators.
//!
//! Locale-dependent month/day names, two-digit years, and week-based fields are refused.

use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use chrono_tz::Tz;
use rtdb_source_state::RefusalCode;
use rtdb_value::timestamp::Timestamp;

use crate::{Refusal, admit::admit_epoch_micros};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Year4,
    Month2,
    Day2,
    Hour24,
    Minute2,
    Second2,
    Millis3,
    Micros6,
    Offset,
    Literal(String),
}

/// Compiled native locale-free timestamp format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimestampFormat {
    tokens: Vec<Token>,
}

impl TimestampFormat {
    pub fn parse(pattern: &str) -> Result<Self, Refusal> {
        if pattern.is_empty() {
            return Err(Refusal::new(RefusalCode::InvalidTimestamp, "Empty timestamp format pattern"));
        }
        let bytes = pattern.as_bytes();
        let mut i = 0;
        let mut tokens = Vec::new();
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\'' {
                i += 1;
                let mut lit = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            lit.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = pattern[i..].chars().next().unwrap();
                        lit.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(Refusal::new(RefusalCode::InvalidTimestamp, "Unterminated quote in timestamp format"));
                }
                if !lit.is_empty() {
                    tokens.push(Token::Literal(lit));
                }
                continue;
            }
            if b.is_ascii_alphabetic() {
                // Special case: standalone 'T' between date and time is an ISO literal separator.
                if b == b'T' && (i + 1 >= bytes.len() || !bytes[i + 1].is_ascii_alphabetic()) {
                    tokens.push(Token::Literal("T".into()));
                    i += 1;
                    continue;
                }
                let start = i;
                while i < bytes.len() && bytes[i] == b {
                    i += 1;
                }
                let run = &pattern[start..i];
                let token = match run {
                    "YYYY" => Token::Year4,
                    "MM" => Token::Month2,
                    "DD" => Token::Day2,
                    "HH" => Token::Hour24,
                    "mm" => Token::Minute2,
                    "ss" => Token::Second2,
                    "SSS" => Token::Millis3,
                    "SSSSSS" => Token::Micros6,
                    "Z" | "XXX" => Token::Offset,
                    other => {
                        return Err(Refusal::new(
                            RefusalCode::InvalidTimestamp,
                            format!("Unsupported or locale-dependent timestamp token {other:?}"),
                        ));
                    }
                };
                tokens.push(token);
            } else {
                let ch = pattern[i..].chars().next().unwrap();
                if let Some(Token::Literal(prev)) = tokens.last_mut() {
                    prev.push(ch);
                } else {
                    tokens.push(Token::Literal(ch.to_string()));
                }
                i += ch.len_utf8();
            }
        }
        Ok(Self { tokens })
    }

    /// Parses `input` strictly against this native format and resolves naive timestamps in `tz`.
    pub fn parse_timestamp(&self, input: &str, tz: Tz) -> Result<Timestamp, Refusal> {
        let mut rest = input;
        let mut year: Option<i32> = None;
        let mut month: Option<u32> = None;
        let mut day: Option<u32> = None;
        let mut hour: u32 = 0;
        let mut minute: u32 = 0;
        let mut second: u32 = 0;
        let mut micros: u32 = 0;
        let mut offset: Option<FixedOffset> = None;

        for token in &self.tokens {
            match token {
                Token::Literal(lit) => {
                    rest = rest.strip_prefix(lit.as_str()).ok_or_else(|| {
                        Refusal::new(
                            RefusalCode::InvalidTimestamp,
                            format!("Expected literal {lit:?} in timestamp {input:?}"),
                        )
                    })?;
                }
                Token::Year4 => {
                    let (digits, next) = take_digits(rest, 4, input)?;
                    year = Some(digits as i32);
                    rest = next;
                }
                Token::Month2 => {
                    let (digits, next) = take_digits(rest, 2, input)?;
                    month = Some(digits);
                    rest = next;
                }
                Token::Day2 => {
                    let (digits, next) = take_digits(rest, 2, input)?;
                    day = Some(digits);
                    rest = next;
                }
                Token::Hour24 => {
                    let (digits, next) = take_digits(rest, 2, input)?;
                    hour = digits;
                    rest = next;
                }
                Token::Minute2 => {
                    let (digits, next) = take_digits(rest, 2, input)?;
                    minute = digits;
                    rest = next;
                }
                Token::Second2 => {
                    let (digits, next) = take_digits(rest, 2, input)?;
                    second = digits;
                    rest = next;
                }
                Token::Millis3 => {
                    let (digits, next) = take_digits(rest, 3, input)?;
                    micros = digits * 1_000;
                    rest = next;
                }
                Token::Micros6 => {
                    let (digits, next) = take_digits(rest, 6, input)?;
                    micros = digits;
                    rest = next;
                }
                Token::Offset => {
                    let (parsed, next) = parse_offset(rest, input)?;
                    offset = Some(parsed);
                    rest = next;
                }
            }
        }
        if !rest.is_empty() {
            return Err(Refusal::new(
                RefusalCode::InvalidTimestamp,
                format!("Trailing characters {rest:?} in timestamp {input:?}"),
            ));
        }
        let y = year.ok_or_else(|| Refusal::new(RefusalCode::InvalidTimestamp, "Timestamp pattern omitted year"))?;
        let m = month.ok_or_else(|| Refusal::new(RefusalCode::InvalidTimestamp, "Timestamp pattern omitted month"))?;
        let d = day.ok_or_else(|| Refusal::new(RefusalCode::InvalidTimestamp, "Timestamp pattern omitted day"))?;
        let date = NaiveDate::from_ymd_opt(y, m, d).ok_or_else(|| {
            Refusal::new(RefusalCode::InvalidTimestamp, format!("Invalid calendar date {y:04}-{m:02}-{d:02}"))
        })?;
        let time = NaiveTime::from_hms_micro_opt(hour, minute, second, micros).ok_or_else(|| {
            Refusal::new(RefusalCode::InvalidTimestamp, format!("Invalid wall time {hour:02}:{minute:02}:{second:02}.{micros:06}"))
        })?;
        let naive = NaiveDateTime::new(date, time);
        let utc_micros = if let Some(off) = offset {
            off.from_local_datetime(&naive)
                .single()
                .ok_or_else(|| Refusal::new(RefusalCode::InvalidTimestamp, "Invalid offset datetime"))?
                .timestamp_micros()
        } else {
            tz.from_local_datetime(&naive)
                .earliest()
                .ok_or_else(|| {
                    Refusal::new(
                        RefusalCode::InvalidTimestamp,
                        format!("Local timestamp {naive} does not exist in zone {tz}"),
                    )
                })?
                .timestamp_micros()
        };
        admit_epoch_micros(utc_micros)
    }
}

/// Parses a strict ISO-8601 / RFC 3339 timestamp with offset, or naive ISO-8601 resolved in `tz`.
pub fn parse_iso8601_timestamp(input: &str, tz: Tz) -> Result<Timestamp, Refusal> {
    let trimmed = input.trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        if dt.timestamp_subsec_nanos() % 1_000 != 0 {
            return Err(Refusal::new(
                RefusalCode::PrecisionLoss,
                format!("Timestamp {trimmed:?} has sub-microsecond precision"),
            ));
        }
        return admit_epoch_micros(dt.timestamp_micros());
    }
    for pat in [
        "YYYY-MM-DDTHH:mm:ss.SSSSSS",
        "YYYY-MM-DDTHH:mm:ss.SSS",
        "YYYY-MM-DDTHH:mm:ss",
        "YYYY-MM-DD HH:mm:ss.SSSSSS",
        "YYYY-MM-DD HH:mm:ss.SSS",
        "YYYY-MM-DD HH:mm:ss",
        "YYYY-MM-DD",
    ] {
        let fmt = TimestampFormat::parse(pat)?;
        if let Ok(ts) = fmt.parse_timestamp(trimmed, tz) {
            return Ok(ts);
        }
    }
    Err(Refusal::new(
        RefusalCode::InvalidTimestamp,
        format!("Timestamp {trimmed:?} does not match ISO-8601"),
    ))
}

fn take_digits<'a>(input: &'a str, count: usize, full: &str) -> Result<(u32, &'a str), Refusal> {
    if input.len() < count || !input.as_bytes()[..count].iter().all(u8::is_ascii_digit) {
        return Err(Refusal::new(
            RefusalCode::InvalidTimestamp,
            format!("Expected {count} digits in timestamp {full:?}"),
        ));
    }
    let val = input[..count]
        .parse::<u32>()
        .map_err(|_| Refusal::new(RefusalCode::InvalidTimestamp, format!("Invalid digits in {full:?}")))?;
    Ok((val, &input[count..]))
}

fn parse_offset<'a>(input: &'a str, full: &str) -> Result<(FixedOffset, &'a str), Refusal> {
    if let Some(rest) = input.strip_prefix('Z') {
        return Ok((FixedOffset::east_opt(0).unwrap(), rest));
    }
    let (sign, rest) = if let Some(r) = input.strip_prefix('+') {
        (1i32, r)
    } else if let Some(r) = input.strip_prefix('-') {
        (-1i32, r)
    } else {
        return Err(Refusal::new(
            RefusalCode::InvalidTimestamp,
            format!("Expected timezone offset in timestamp {full:?}"),
        ));
    };
    let (hours, rest) = take_digits(rest, 2, full)?;
    let rest = rest.strip_prefix(':').unwrap_or(rest);
    let (mins, rest) = take_digits(rest, 2, full)?;
    if hours > 23 || mins > 59 {
        return Err(Refusal::new(
            RefusalCode::InvalidTimestamp,
            format!("Timezone offset out of range in {full:?}"),
        ));
    }
    let secs = sign * ((hours as i32) * 3600 + (mins as i32) * 60);
    let offset = FixedOffset::east_opt(secs).ok_or_else(|| {
        Refusal::new(RefusalCode::InvalidTimestamp, format!("Invalid timezone offset in {full:?}"))
    })?;
    Ok((offset, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_grammar_parses_utc_offset_and_pinned_zone_and_refuses_locale_tokens() {
        let fmt = TimestampFormat::parse("YYYY-MM-DDTHH:mm:ss.SSSSSSZ").unwrap();
        let ts = fmt.parse_timestamp("2026-03-15T10:20:30.123456Z", chrono_tz::UTC).unwrap();
        let expected = NaiveDate::from_ymd_opt(2026, 3, 15)
            .unwrap()
            .and_hms_micro_opt(10, 20, 30, 123_456)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(ts, Timestamp(expected));

        // Naive local timestamp resolved against pinned tzdb (never host tz).
        let naive_fmt = TimestampFormat::parse("YYYY-MM-DD HH:mm:ss").unwrap();
        let ny: Tz = "America/New_York".parse().unwrap();
        let winter = naive_fmt.parse_timestamp("2026-01-15 12:00:00", ny).unwrap();
        let utc_winter = NaiveDate::from_ymd_opt(2026, 1, 15)
            .unwrap()
            .and_hms_opt(17, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(winter, Timestamp(utc_winter));

        // DST spring-forward gap rejected cleanly.
        assert_eq!(
            naive_fmt.parse_timestamp("2026-03-08 02:30:00", ny).unwrap_err().code,
            RefusalCode::InvalidTimestamp
        );

        // Locale, 2-digit year, week-based year tokens refused.
        for bad in ["yy-MM-dd", "YYYY-MMM-DD", "EEEE", "GGGG-ww-DD"] {
            assert_eq!(TimestampFormat::parse(bad).unwrap_err().code, RefusalCode::InvalidTimestamp);
        }
    }

    #[test]
    fn iso8601_refuses_sub_microsecond_precision_loss() {
        assert_eq!(
            parse_iso8601_timestamp("2026-03-15T10:20:30.123456789Z", chrono_tz::UTC)
                .unwrap_err()
                .code,
            RefusalCode::PrecisionLoss
        );
        assert!(parse_iso8601_timestamp("2026-03-15T10:20:30.123456000Z", chrono_tz::UTC).is_ok());
    }
}
