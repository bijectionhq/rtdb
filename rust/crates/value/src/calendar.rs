use std::fmt;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use crate::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod age;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod civil_date;
#[cfg(verus_keep_ghost)]
pub(crate) use civil_date::{day_in_calendar, day_number, in_calendar, month_days, one_date_a_day, outside_the_calendar, real, within_its_year, year_starts_rise};
pub use civil_date::{CivilDate, MAX_CALENDAR_YEAR, MAX_EPOCH_DAY, MIN_CALENDAR_YEAR, MIN_EPOCH_DAY};

pub const MILLIS_PER_DAY: i64 = 86_400_000;
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const NANOS_PER_DAY: u64 = 86_400_000_000_000;

#[cfg(verus_keep_ghost)]
verus! {

/// Two ASCII digits write `n`.
pub open spec fn writes_pair(tens: u8, ones: u8, n: u32) -> bool { n < 100 && tens == 48 + n / 10 && ones == 48 + n % 10 }

/// The year, month and day that lie `months` after a date: its own day of that month, or the month's last day where the
/// month is too short.
pub open spec fn months_after(year: int, month: int, day: int, months: int) -> (int, int, int) {
    let at = 12 * year + month - 1 + months;
    let last = month_days(at / 12, at % 12 + 1);
    (at / 12, at % 12 + 1, if day <= last { day } else { last })
}

/// The day number `to` lies `months` after the day number `from`.
pub open spec fn months_lead(from: int, months: int, to: int) -> bool {
    exists|year: int, month: int, day: int| #![trigger day_number(year, month, day)]
        real(year, month, day) && day_number(year, month, day) == from && ({
            let (y, m, d) = months_after(year, month, day, months);
            to == day_number(y, m, d)
        })
}

impl CivilDateTime {
    pub closed spec fn date_spec(self) -> CivilDate { self.date }

    pub closed spec fn nanos_spec(self) -> int { self.nano_of_day as int }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_DATE)))]
fn invalid() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_DATE, "Date is outside the ISO proleptic Gregorian calendar") }
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::TIME_OVERFLOW)))]
fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Temporal value exceeds its calendar representation") }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CivilDate {
    /// Validates an epoch-day count against the calendar range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        in_calendar(epoch_day as int) ==> (out matches Ok(date) && date.day_spec() == epoch_day),
        !in_calendar(epoch_day as int) ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_DATE)),
    ))]
    pub fn from_epoch_day(epoch_day: i64) -> Result<Self> { Self::on_day(epoch_day, invalid) }

    /// Validates a year, one-based month and one-based day without SMART clamping.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let held = MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR && real(year as int, month as int, day as int);
        &&& held ==> (out matches Ok(date) && in_calendar(date.day_spec())
            && date.day_spec() == day_number(year as int, month as int, day as int))
        &&& !held ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_DATE))
    })))]
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Result<Self> { Self::on_date(year, month, day, invalid) }

    /// Adds calendar days and fails when the resulting date leaves the supported year range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let day = self.day_spec() + days;
        &&& in_calendar(day) ==> (out matches Ok(date) && date.day_spec() == day)
        &&& !in_calendar(day) ==> (out matches Err(refusal) && refusal.raised_by(
            if i64::MIN <= day <= i64::MAX { crate::errors::INVALID_DATE } else { crate::errors::TIME_OVERFLOW }))
    })))]
    pub fn plus_days(self, days: i64) -> Result<Self> {
        let Some(day) = self.epoch_day().checked_add(days) else { return Err(overflow()); };
        Self::from_epoch_day(day)
    }

    /// Adds calendar months, clamping the day to the target month's last day.
    /// Overflow and years outside the supported range return an error.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures
            out matches Ok(date) ==> in_calendar(date.day_spec()) && months_lead(self.day_spec(), months as int, date.day_spec()),
            out is Err ==> forall|to: int| in_calendar(to) ==> !#[trigger] months_lead(self.day_spec(), months as int, to),
    ))]
    pub fn plus_months(self, months: i64) -> Result<Self> {
        let (year, month, day) = self.ymd();
        #[cfg(verus_keep_ghost)]
        proof! {
            let (y, m, d) = months_after(year as int, month as int, day as int, months as int);
            assert(real(y, m, d));
            if !(MIN_CALENDAR_YEAR <= y <= MAX_CALENDAR_YEAR) { outside_the_calendar(y, m, d); }
            assert forall|y: int, m: int, d: int| real(y, m, d) && #[trigger] day_number(y, m, d) == self.day_spec()
                implies y == year && m == month && d == day by { one_date_a_day(y, m, d, year as int, month as int, day as int); }
        }
        let Some(target) = (year as i64 * 12 + month as i64 - 1).checked_add(months) else { return Err(overflow()); };
        let Some(to_year) = target.checked_div_euclid(12) else { return Err(overflow()); };
        if to_year < i32::MIN as i64 || i32::MAX as i64 < to_year { return Err(overflow()); }
        let to_month = (target - to_year * 12) as u32 + 1;
        let last = Self::month_length(to_year as i32, to_month);
        Self::from_ymd(to_year as i32, to_month, if day <= last { day } else { last })
    }
}

impl CivilDate {
    /// Parses the strict `ISO_LOCAL_DATE` spelling, including signed extended years.
    pub fn parse_iso(text: &str) -> Result<Self> {
        let mut parts = text.rsplitn(3, '-');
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
        Self::from_ymd(year.parse().map_err(|_| invalid())?, month.parse().map_err(|_| invalid())?, day.parse().map_err(|_| invalid())?)
    }

    pub fn year(self) -> i32 { self.ymd().0 }
    pub fn month(self) -> u32 { self.ymd().1 }
    pub fn day(self) -> u32 { self.ymd().2 }

    pub fn day_of_year(self) -> u32 {
        let (year, month, day) = self.ymd();
        (1..month).map(|month| Self::month_length(year, month)).sum::<u32>() + day
    }
}

impl fmt::Display for CivilDate {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (year, month, day) = self.ymd();
        if year < 0 { write!(output, "-{:04}", -i64::from(year))?; }
        else if year > 9999 { write!(output, "+{year}")?; }
        else { write!(output, "{year:04}")?; }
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

/// The Arrow date unit selected for a calendar object's eventual vector admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum DateUnit { Day, Millisecond }

/// A validated calendar object retaining its requested date unit before physical vector admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct CalendarDate { date: CivilDate, unit: DateUnit }

impl CalendarDate {
    pub fn new(date: CivilDate, unit: DateUnit) -> Self { Self { date, unit } }
    pub fn date(self) -> CivilDate { self.date }
    pub fn unit(self) -> DateUnit { self.unit }

}

/// A validated local date and nanosecond clock reading, with no timezone or timeline identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CivilDateTime { date: CivilDate, nano_of_day: u64 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CivilDateTime {
    /// Accepts nanoseconds since midnight in `[0, 86_400_000_000_000)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        nano_of_day < NANOS_PER_DAY ==>
            (out matches Ok(local) && local.date_spec() == date && local.nanos_spec() == nano_of_day),
        nano_of_day >= NANOS_PER_DAY ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TIME)),
    ))]
    pub fn new(date: CivilDate, nano_of_day: u64) -> Result<Self> {
        if nano_of_day >= NANOS_PER_DAY { return Err(Anomaly::from_code(crate::errors::INVALID_TIME, "Time is outside a day")); }
        Ok(Self { date, nano_of_day })
    }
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
        if nanos >= 1_000_000_000 { return Err(Anomaly::from_code(crate::errors::INVALID_TIME, "Nanoseconds must be within one second")); }
        let date = CivilDate::from_epoch_day(seconds.div_euclid(86_400))?;
        Ok(Self { date, nano_of_day: seconds.rem_euclid(86_400) as u64 * 1_000_000_000 + u64::from(nanos) })
    }
    pub fn date(self) -> CivilDate { self.date }
    pub fn nano_of_day(self) -> u64 { self.nano_of_day }
    pub fn nano(self) -> u32 { (self.nano_of_day % 1_000_000_000) as u32 }
    pub fn second_of_day(self) -> u32 { (self.nano_of_day / 1_000_000_000) as u32 }
    pub fn epoch_second(self) -> i64 { self.date.epoch_day() * 86_400 + i64::from(self.second_of_day()) }
    pub fn epoch_nanos(self) -> i128 { i128::from(self.epoch_second()) * 1_000_000_000 + i128::from(self.nano()) }
}

/// The number two ASCII digits write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> writes_pair(tens, ones, n),
    out is None ==> forall|n: u32| !writes_pair(tens, ones, n),
))]
pub(crate) fn two_digits(tens: u8, ones: u8) -> Option<u32> {
    if tens < b'0' || b'9' < tens || ones < b'0' || b'9' < ones { return None; }
    Some((tens - b'0') as u32 * 10 + (ones - b'0') as u32)
}

/// The digits of a fraction of a second, at most nine, from what follows the seconds: nothing, or a point and the digits.
pub(crate) fn clock_fraction(rest: &[u8]) -> Option<&[u8]> {
    match rest {
        [] => Some(rest),
        [b'.', digits @ ..] if digits.len() <= 9 && digits.iter().all(u8::is_ascii_digit) => Some(digits),
        _ => None,
    }
}

/// Parses `ISO_LOCAL_TIME` as nanoseconds since midnight.
/// Hours and minutes have two digits; seconds are optional and may carry up to nine fractional digits.
/// Values outside one day, offsets and leap seconds return an error.
pub fn parse_iso_local_time(text: &str) -> Result<u64> {
    let bad = || Anomaly::from_code(crate::errors::INVALID_TIME, "Invalid ISO local time");
    let (hour, minute, second, fraction) = match text.as_bytes() {
        &[h1, h2, b':', m1, m2] => (two_digits(h1, h2), two_digits(m1, m2), Some(0), b"".as_slice()),
        &[h1, h2, b':', m1, m2, b':', s1, s2, ref rest @ ..] => {
            (two_digits(h1, h2), two_digits(m1, m2), two_digits(s1, s2), clock_fraction(rest).ok_or_else(bad)?)
        }
        _ => return Err(bad()),
    };
    let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else { return Err(bad()); };
    if hour > 23 || minute > 59 || second > 59 { return Err(bad()); }
    let nanos = fraction.iter().fold(0u64, |value, byte| value * 10 + u64::from(byte - b'0')) * 10u64.pow(9 - fraction.len() as u32);
    Ok(u64::from(hour * 3600 + minute * 60 + second) * 1_000_000_000 + nanos)
}
