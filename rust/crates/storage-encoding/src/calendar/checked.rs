//! Calendar admission, checked arithmetic and local clock bounds.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::error::{Anomaly, Result};
use super::{calendar_step, civil_date::CivilDate};
#[cfg(verus_keep_ghost)]
use super::civil_date::{
    MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR, day_number, in_calendar, month_days, one_date_a_day, outside_the_calendar, real,
};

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(rtdb_value::errors::INVALID_DATE)))]
pub(super) fn invalid() -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_DATE, "Date is outside the ISO proleptic Gregorian calendar") }
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(rtdb_value::errors::TIME_OVERFLOW)))]
fn overflow() -> Anomaly { Anomaly::from_code(rtdb_value::errors::TIME_OVERFLOW, "Temporal value exceeds its calendar representation") }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CivilDate {
    /// Validates an epoch-day count against the calendar range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        in_calendar(epoch_day as int) ==> (out matches Ok(date) && date.day_spec() == epoch_day),
        !in_calendar(epoch_day as int) ==> (out matches Err(refusal) && refusal.raised_by(rtdb_value::errors::INVALID_DATE)),
    ))]
    pub fn from_epoch_day(epoch_day: i64) -> Result<Self> { Self::on_day(epoch_day, invalid) }

    /// Validates a year, one-based month and one-based day without SMART clamping.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let held = MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR && real(year as int, month as int, day as int);
        &&& held ==> (out matches Ok(date) && in_calendar(date.day_spec())
            && date.day_spec() == day_number(year as int, month as int, day as int))
        &&& !held ==> (out matches Err(refusal) && refusal.raised_by(rtdb_value::errors::INVALID_DATE))
    })))]
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Result<Self> { Self::on_date(year, month, day, invalid) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures exists|m: int, d: int| real(out as int, m, d) && #[trigger] day_number(out as int, m, d) == self.day_spec(),
    ))]
    pub fn year(self) -> i32 { self.ymd().0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures exists|y: int, d: int| real(y, out as int, d) && #[trigger] day_number(y, out as int, d) == self.day_spec(),
    ))]
    pub fn month(self) -> u32 { self.ymd().1 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.day_spec()),
        ensures exists|y: int, m: int| real(y, m, out as int) && #[trigger] day_number(y, m, out as int) == self.day_spec(),
    ))]
    pub fn day(self) -> u32 { self.ymd().2 }

    /// Adds calendar days and fails when the resulting date leaves the supported year range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let day = self.day_spec() + days;
        &&& in_calendar(day) ==> (out matches Ok(date) && date.day_spec() == day)
        &&& !in_calendar(day) ==> (out matches Err(refusal) && refusal.raised_by(
            if i64::MIN <= day <= i64::MAX { rtdb_value::errors::INVALID_DATE } else { rtdb_value::errors::TIME_OVERFLOW }))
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
        if to_year < i32::MIN as i64 || to_year > i32::MAX as i64 { return Err(overflow()); }
        let to_month = (target - to_year * 12) as u32 + 1;
        let last = Self::month_length(to_year as i32, to_month);
        Self::from_ymd(to_year as i32, to_month, if day <= last { day } else { last })
    }
}

/// A validated local date and nanosecond clock reading, with no timezone or timeline identity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CivilDateTime { pub(super) date: CivilDate, pub(super) nano_of_day: u64 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CivilDateTime {
    /// Accepts nanoseconds since midnight in `[0, 86_400_000_000_000)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        nano_of_day < NANOS_PER_DAY ==>
            (out matches Ok(local) && local.date_spec() == date && local.nanos_spec() == nano_of_day),
        nano_of_day >= NANOS_PER_DAY ==> (out matches Err(refusal) && refusal.raised_by(rtdb_value::errors::INVALID_TIME)),
    ))]
    pub fn new(date: CivilDate, nano_of_day: u64) -> Result<Self> {
        if nano_of_day >= NANOS_PER_DAY { return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TIME, "Time is outside a day")); }
        Ok(Self { date, nano_of_day })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.date_spec() == date, out.nanos_spec() == 0))]
    pub fn midnight(date: CivilDate) -> Self { Self { date, nano_of_day: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.date_spec()))]
    pub fn date(self) -> CivilDate {
        self.date
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.nanos_spec()))]
    pub fn nano_of_day(self) -> u64 { self.nano_of_day }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.nanos_spec() % 1_000_000_000))]
    pub fn nano(self) -> u32 { calendar_step::nano_at(self.nano_of_day) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.nanos_spec() < NANOS_PER_DAY,
        ensures out < 86_400, out == self.nanos_spec() / 1_000_000_000,
    ))]
    pub fn second_of_day(self) -> u32 { calendar_step::second_at(self.nano_of_day) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.date_spec().day_spec()), self.nanos_spec() < NANOS_PER_DAY,
        ensures out == self.date_spec().day_spec() * 86_400 + self.nanos_spec() / 1_000_000_000,
    ))]
    pub fn epoch_second(self) -> i64 { calendar_step::epoch_second_at(self.date.epoch_day(), self.second_of_day()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_calendar(self.date_spec().day_spec()), self.nanos_spec() < NANOS_PER_DAY,
        ensures out == self.date_spec().day_spec() * NANOS_PER_DAY + self.nanos_spec(),
    ))]
    pub fn epoch_nanos(self) -> i128 { calendar_step::epoch_nanos_at(self.epoch_second(), self.nano()) }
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
