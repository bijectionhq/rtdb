use crate::{error::{Anomaly, Result}, exact_ticks::exact_ticks, logical::TimeUnit, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{calendar::{CivilDate, clock_fraction, two_digits}, zone::FixedOffset};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod iso_step;
pub use instant::Instant;
use iso_step::YearForm;

#[derive(Serialize, Deserialize)]
struct InstantParts { seconds: i64, nanos: u32 }

impl Instant {
    pub fn new(seconds: i64, nanos: u32) -> Result<Self> {
        if !iso_step::is_within_second(nanos) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second"));
        }
        Ok(Self { seconds, nanos })
    }
    /// This instant as a literal holds it: in microseconds, or in nanoseconds where it names a part of a microsecond.
    pub fn exact_ticks(self) -> Result<(i64, TimeUnit)> {
        exact_ticks(iso_step::since_epoch(self.seconds, self.nanos)).ok_or_else(|| {
            Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds the range of a 64-bit timestamp of its precision")
        })
    }
    pub fn as_micros(self) -> Result<Timestamp> { Timestamp::from_epoch_parts(self.seconds, iso_step::signed_nanos(self.nanos)) }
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
        Self { seconds, nanos: iso_step::unsigned_nanos(nanos) }
    }
}

fn invalid() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_INSTANT, "Invalid ISO instant or instant outside Java's supported range") }

impl Instant {
    /// Parses `ISO_INSTANT`, requiring seconds and an offset, with up to nine fractional digits.
    /// Exact 24:00 carries into the next date and 23:59:60 resolves to 23:59:59, as in Java's instant parser.
    /// The result must be within Java Instant's inclusive second range, −31,557,014,167,219,200 through +31,556,889,864,403,199.
    pub fn parse_iso(text: &str) -> Result<Self> {
        let (date, clock) = text.split_once(['T', 't']).ok_or_else(invalid)?;
        let (cycles, date) = parse_date(date)?;
        let offset_at = clock.find(['Z', 'z', '+', '-']).ok_or_else(invalid)?;
        let (clock, offset) = clock.split_at(offset_at);
        let offset = parse_offset(offset)?;
        let (second, nanos) = parse_clock(clock.as_bytes())?;
        let local = iso_step::epoch_second(date.epoch_day(), second, offset.seconds());
        Self::new(iso_step::in_cycle(local, cycles).ok_or_else(invalid)?, nanos)
    }

    /// Formats `ISO_INSTANT` in UTC with seconds and fractional groups of three, six or nine digits.
    /// Values outside Java Instant's second range return an error; the returned string is caller-owned.
    pub fn to_iso_string(self) -> Result<String> {
        if !iso_step::is_supported(self.seconds()) { return Err(invalid()); }
        let (cycles, epoch_day, second) = iso_step::civil_parts(self.seconds());
        let (year, month, day) = CivilDate::from_epoch_day(epoch_day)?.ymd();
        let year = iso_step::full_year(year, cycles);
        let year = match iso_step::year_form(year) {
            YearForm::Negative => format!("-{:04}", -year),
            YearForm::Plain => format!("{year:04}"),
            YearForm::Long => format!("+{year}"),
        };
        let (hour, minute, second) = iso_step::time_of_day(second);
        let mut text = format!("{year}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
        if let Some((fraction, digits)) = iso_step::shown_fraction(self.nanos()) {
            text.push_str(&format!(".{fraction:0digits$}"));
        }
        text.push('Z');
        Ok(text)
    }
}

/// The date within its cycle of 10,000 years, behind the count of cycles before it. `ISO_INSTANT` uses these cycles
/// independently of LocalDate's year bound (OpenJDK InstantPrinterParser).
fn parse_date(text: &str) -> Result<(i64, CivilDate)> {
    let mut parts = text.rsplitn(3, '-');
    let (Some(day), Some(month), Some(year)) = (parts.next(), parts.next(), parts.next()) else { return Err(invalid()); };
    if !is_date(day, month, year) { return Err(invalid()); }
    let (cycles, year) = iso_step::year_in_cycle(year.parse().map_err(|_| invalid())?);
    let month: u32 = month.parse().map_err(|_| invalid())?;
    let day: u32 = day.parse().map_err(|_| invalid())?;
    Ok((cycles, CivilDate::from_ymd(year, month, day).map_err(|_| invalid())?))
}

fn is_date(day: &str, month: &str, year: &str) -> bool {
    let digits = year.strip_prefix(['+', '-']).unwrap_or(year);
    let zero = digits.bytes().all(|byte| byte == b'0');
    is_number(day) && is_number(month) && is_number(digits)
        && iso_step::has_date_widths(day.len(), month.len(), digits.len())
        && iso_step::admits_sign(year.bytes().next(), digits.len(), zero)
}

fn is_number(text: &str) -> bool { text.bytes().all(|byte| byte.is_ascii_digit()) }

fn parse_offset(text: &str) -> Result<FixedOffset> {
    match text {
        "Z" | "z" => Ok(FixedOffset::UTC),
        _ if iso_step::is_numeric_offset(text.len(), text.as_bytes().get(3) == Some(&b':')) =>
            FixedOffset::parse(text).map_err(|_| invalid()),
        _ => Err(invalid()),
    }
}

/// The seconds since midnight and the nanoseconds within the last one.
fn parse_clock(clock: &[u8]) -> Result<(u32, u32)> {
    let &[h1, h2, b':', m1, m2, b':', s1, s2, ref rest @ ..] = clock else { return Err(invalid()); };
    let pair = |tens, ones| two_digits(tens, ones).ok_or_else(invalid);
    let (hour, minute, second) = (pair(h1, h2)?, pair(m1, m2)?, pair(s1, s2)?);
    let nanos = fraction_nanos(clock_fraction(rest).ok_or_else(invalid)?);
    let second = iso_step::settled_second(hour, minute, second);
    if !iso_step::is_clock(hour, minute, second, nanos) { return Err(invalid()); }
    Ok((iso_step::second_of_day(hour, minute, second), nanos))
}

/// The nanoseconds that at most nine digits of a fraction name.
fn fraction_nanos(digits: &[u8]) -> u32 {
    digits.iter().fold(0u32, |value, byte| value * 10 + u32::from(byte - b'0')) * 10u32.pow(9 - digits.len() as u32)
}
