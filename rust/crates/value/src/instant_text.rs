use crate::{error::{Anomaly, Result}, exact_ticks::exact_ticks, logical::TimeUnit, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{calendar::{CivilDate, clock_fraction, two_digits}, zone::FixedOffset};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant;
pub use instant::Instant;

#[derive(Serialize, Deserialize)]
struct InstantParts { seconds: i64, nanos: u32 }

impl Instant {
    pub fn new(seconds: i64, nanos: u32) -> Result<Self> {
        if nanos >= 1_000_000_000 {
            return Err(Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second"));
        }
        Ok(Self { seconds, nanos })
    }
    /// This instant as a literal holds it: in microseconds, or in nanoseconds where it names a part of a microsecond.
    pub fn exact_ticks(self) -> Result<(i64, TimeUnit)> {
        exact_ticks(i128::from(self.seconds) * 1_000_000_000 + i128::from(self.nanos)).ok_or_else(|| {
            Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds the range of a 64-bit timestamp of its precision")
        })
    }
    pub fn as_micros(self) -> Result<Timestamp> { Timestamp::from_epoch_parts(self.seconds, self.nanos as i32) }
}

impl TryFrom<InstantParts> for Instant {
    type Error = Anomaly;
    fn try_from(value: InstantParts) -> Result<Self> { Self::new(value.seconds, value.nanos) }
}
impl From<Instant> for InstantParts {
    fn from(value: Instant) -> Self { Self { seconds: value.seconds, nanos: value.nanos } }
}
impl From<Timestamp> for Instant {
    fn from(value: Timestamp) -> Self {
        let (seconds, nanos) = value.epoch_parts();
        Self { seconds, nanos: nanos as u32 }
    }
}

const MIN_SECONDS: i64 = -31_557_014_167_219_200;
const MAX_SECONDS: i64 = 31_556_889_864_403_199;
const DAYS_PER_10000_YEARS: i64 = 3_652_425;
const SECONDS_PER_10000_YEARS: i64 = DAYS_PER_10000_YEARS * 86_400;

fn invalid() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_INSTANT, "Invalid ISO instant or instant outside Java's supported range") }

impl Instant {
    /// Parses `ISO_INSTANT`, requiring seconds and an offset, with up to nine fractional digits.
    /// Exact 24:00 carries into the next date and 23:59:60 resolves to 23:59:59, as in Java's instant parser.
    /// The result must be within Java Instant's inclusive second range, −31,557,014,167,219,200 through +31,556,889,864,403,199.
    pub fn parse_iso(text: &str) -> Result<Self> {
        let (date, clock) = text.split_once(['T', 't']).ok_or_else(invalid)?;
        let mut parts = date.rsplitn(3, '-');
        let day = parts.next().ok_or_else(invalid)?;
        let month = parts.next().ok_or_else(invalid)?;
        let year = parts.next().ok_or_else(invalid)?;
        let digits = year.strip_prefix(['+', '-']).unwrap_or(year);
        if day.len() != 2 || month.len() != 2 || !(4..=10).contains(&digits.len())
            || !day.bytes().chain(month.bytes()).chain(digits.bytes()).all(|byte| byte.is_ascii_digit()) { return Err(invalid()); }
        match year.as_bytes().first() {
            Some(b'+') if digits.len() <= 4 => return Err(invalid()),
            Some(b'-') if digits.bytes().all(|byte| byte == b'0') => return Err(invalid()),
            Some(b'+' | b'-') => (),
            _ if digits.len() != 4 => return Err(invalid()),
            _ => (),
        }
        let year: i64 = year.parse().map_err(|_| invalid())?;
        let date = CivilDate::from_ymd((year as i32) % 10_000, month.parse().map_err(|_| invalid())?, day.parse().map_err(|_| invalid())?).map_err(|_| invalid())?;
        let offset_at = clock.find(['Z', 'z', '+', '-']).ok_or_else(invalid)?;
        let (clock, offset) = clock.split_at(offset_at);
        let offset = match offset {
            "Z" | "z" => FixedOffset::UTC,
            _ if matches!(offset.len(), 6 | 9) && offset.as_bytes().get(3) == Some(&b':') => FixedOffset::parse(offset).map_err(|_| invalid())?,
            _ => return Err(invalid()),
        };
        let &[h1, h2, b':', m1, m2, b':', s1, s2, ref rest @ ..] = clock.as_bytes() else { return Err(invalid()); };
        let pair = |tens, ones| two_digits(tens, ones).map(i64::from).ok_or_else(invalid);
        let (hour, minute, mut second) = (pair(h1, h2)?, pair(m1, m2)?, pair(s1, s2)?);
        let fraction = clock_fraction(rest).ok_or_else(invalid)?;
        let nanos = fraction.iter().fold(0u32, |value, byte| value * 10 + u32::from(byte - b'0')) * 10u32.pow(9 - fraction.len() as u32);
        if hour == 23 && minute == 59 && second == 60 { second = 59; }
        if minute > 59 || second > 59 || hour > 24 || hour == 24 && (minute != 0 || second != 0 || nanos != 0) { return Err(invalid()); }
        // ISO_INSTANT uses 10,000-year cycles independently of LocalDate's year bound (OpenJDK InstantPrinterParser).
        let seconds = date.epoch_day() * 86_400 + hour * 3600 + minute * 60 + second - i64::from(offset.seconds());
        let seconds = seconds.checked_add((year / 10_000).checked_mul(SECONDS_PER_10000_YEARS).ok_or_else(invalid)?).ok_or_else(invalid)?;
        if !(MIN_SECONDS..=MAX_SECONDS).contains(&seconds) { return Err(invalid()); }
        Self::new(seconds, nanos)
    }

    /// Formats `ISO_INSTANT` in UTC with seconds and fractional groups of three, six or nine digits.
    /// Values outside Java Instant's second range return an error; the returned string is caller-owned.
    pub fn to_iso_string(self) -> Result<String> {
        if !(MIN_SECONDS..=MAX_SECONDS).contains(&self.seconds()) { return Err(invalid()); }
        let zero_day = self.seconds().div_euclid(86_400) + 719_528;
        let cycle = zero_day.div_euclid(DAYS_PER_10000_YEARS);
        let date = CivilDate::from_epoch_day(zero_day.rem_euclid(DAYS_PER_10000_YEARS) - 719_528)?;
        let (year, month, day) = date.ymd();
        let year = i64::from(year) + cycle * 10_000;
        let year = if year < 0 { format!("-{:04}", -year) } else if year > 9999 { format!("+{year}") } else { format!("{year:04}") };
        let second = self.seconds().rem_euclid(86_400);
        let mut text = format!("{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}", second / 3600, second / 60 % 60, second % 60);
        if self.nanos() != 0 {
            let nanos = self.nanos();
            let (fraction, digits) = if nanos.is_multiple_of(1_000_000) { (nanos / 1_000_000, 3) }
                else if nanos.is_multiple_of(1000) { (nanos / 1000, 6) }
                else { (nanos, 9) };
            text.push_str(&format!(".{fraction:0digits$}"));
        }
        text.push('Z');
        Ok(text)
    }
}
