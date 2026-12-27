use std::fmt;
use crate::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod age;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod calendar_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod civil_date;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checked;
pub use checked::{CivilDateTime, NANOS_PER_DAY};
pub(crate) use checked::two_digits;
use checked::invalid;
#[cfg(verus_keep_ghost)]
pub use checked::{months_after, months_lead, writes_pair};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod physical;
use calendar_step::YearForm;
#[cfg(verus_keep_ghost)]
pub(crate) use civil_date::{day_in_calendar, day_number, in_calendar, month_days, one_date_a_day, real, within_its_year, year_starts_rise};
pub use civil_date::{CivilDate, MAX_CALENDAR_YEAR, MAX_EPOCH_DAY, MIN_CALENDAR_YEAR, MIN_EPOCH_DAY};

pub use physical::{DateUnit, MILLIS_PER_DAY};

impl CivilDate {
    /// Parses the strict `ISO_LOCAL_DATE` spelling, including signed extended years.
    pub fn parse_iso(text: &str) -> Result<Self> {
        let mut parts = text.rsplitn(3, '-');
        let day = parts.next().and_then(two_digit_part).ok_or_else(invalid)?;
        let month = parts.next().and_then(two_digit_part).ok_or_else(invalid)?;
        let year = parts.next().and_then(written_year).ok_or_else(invalid)?;
        Self::from_ymd(year, month, day)
    }

    pub fn year(self) -> i32 { self.ymd().0 }
    pub fn month(self) -> u32 { self.ymd().1 }
    pub fn day(self) -> u32 { self.ymd().2 }
}

/// The number that a month or a day of two digits writes.
fn two_digit_part(part: &str) -> Option<u32> {
    let &[tens, ones] = part.as_bytes() else { return None; };
    two_digits(tens, ones)
}

/// The year that `text` spells: four digits, or a sign with up to ten.
fn written_year(text: &str) -> Option<i32> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text).as_bytes();
    let sign = calendar_step::sign_of(text.as_bytes().first().copied());
    if !calendar_step::is_year(sign, digits.len(), calendar_step::all_zeros(digits)) || !calendar_step::all_digits(digits) { return None; }
    calendar_step::signed_year(sign, calendar_step::number_of(digits))
}

impl fmt::Display for CivilDate {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (year, month, day) = self.ymd();
        match calendar_step::form_of(i64::from(year)) {
            YearForm::BeforeZero => write!(output, "-{:04}", -i64::from(year))?,
            YearForm::Plain => write!(output, "{year:04}")?,
            YearForm::Extended => write!(output, "+{year}")?,
        }
        write!(output, "-{month:02}-{day:02}")
    }
}

impl serde::Serialize for CivilDate {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> { serializer.collect_str(self) }
}
impl<'de> serde::Deserialize<'de> for CivilDate {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        Self::parse_iso(&text).map_err(serde::de::Error::custom)
    }
}

/// A validated calendar object retaining its requested date unit before physical vector admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct CalendarDate { date: CivilDate, unit: DateUnit }

impl CalendarDate {
    pub fn new(date: CivilDate, unit: DateUnit) -> Self { Self { date, unit } }
    pub fn date(self) -> CivilDate { self.date }
    pub fn unit(self) -> DateUnit { self.unit }

}

impl CivilDateTime {
    pub fn midnight(date: CivilDate) -> Self { Self { date, nano_of_day: 0 } }

    /// Parses `ISO_LOCAL_DATE_TIME`, requiring a date, `T` separator and local clock without an offset.
    pub fn parse_iso(text: &str) -> Result<Self> {
        let (date, time) = text.split_once(['T', 't']).ok_or_else(invalid)?;
        Self::new(CivilDate::parse_iso(date)?, parse_iso_local_time(time)?)
    }

    /// Interprets seconds from the Unix epoch as a local-clock count, with a nanosecond component below one second.
    /// Calendar-range violations return an error.
    pub fn from_epoch_second(seconds: i64, nanos: u32) -> Result<Self> {
        if !calendar_step::within_second(nanos) { return Err(Anomaly::from_code(crate::errors::INVALID_TIME, "Nanoseconds must be within one second")); }
        let date = CivilDate::from_epoch_day(seconds.div_euclid(86_400))?;
        Ok(Self { date, nano_of_day: calendar_step::day_nanos(seconds.rem_euclid(86_400) as u64, nanos) })
    }
    pub fn date(self) -> CivilDate { self.date }
    pub fn nano_of_day(self) -> u64 { self.nano_of_day }
    pub fn nano(self) -> u32 { calendar_step::nano_at(self.nano_of_day) }
    pub fn second_of_day(self) -> u32 { calendar_step::second_at(self.nano_of_day) }
    pub fn epoch_second(self) -> i64 { calendar_step::epoch_second_at(self.date.epoch_day(), self.second_of_day()) }
    pub fn epoch_nanos(self) -> i128 { calendar_step::epoch_nanos_at(self.epoch_second(), self.nano()) }
}

/// The nanoseconds after the seconds field, with an absent fraction denoting zero.
pub(crate) fn clock_fraction(rest: &[u8]) -> Option<u32> {
    match rest {
        [] => Some(0),
        [b'.', digits @ ..] => calendar_step::read_fraction(digits),
        _ => None,
    }
}

/// Parses `ISO_LOCAL_TIME` as nanoseconds since midnight.
/// Hours and minutes have two digits; seconds are optional and may carry up to nine fractional digits.
/// Values outside one day, offsets and leap seconds return an error.
pub fn parse_iso_local_time(text: &str) -> Result<u64> {
    let bad = || Anomaly::from_code(crate::errors::INVALID_TIME, "Invalid ISO local time");
    let (hour, minute, second, nanos) = match text.as_bytes() {
        &[h1, h2, b':', m1, m2] => (two_digits(h1, h2), two_digits(m1, m2), Some(0), 0),
        &[h1, h2, b':', m1, m2, b':', s1, s2, ref rest @ ..] => {
            (two_digits(h1, h2), two_digits(m1, m2), two_digits(s1, s2), clock_fraction(rest).ok_or_else(bad)?)
        }
        _ => return Err(bad()),
    };
    let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else { return Err(bad()); };
    if !calendar_step::is_clock(hour, minute, second) { return Err(bad()); }
    Ok(calendar_step::clock_nanos(hour, minute, second, u64::from(nanos)))
}
