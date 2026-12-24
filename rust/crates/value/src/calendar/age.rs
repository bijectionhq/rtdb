//! The months, days and nanoseconds between two readings of the calendar.
//!
//! `age` counts a month only once its day and its clock are reached. The start, moved by the months, lands on
//! `landing`; from there the days and the nanoseconds lead to the end exactly (`reaches`). `verification/verus/age`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DAY: i64 = 86_400_000_000_000;

/// How far the end lies from the start in each field of the calendar.
#[derive(Clone, Copy)]
pub struct Apart {
    /// The end's month less the start's, in months.
    pub months: i64,
    pub start_day: i64,
    pub end_day: i64,
    /// The end's nanoseconds since midnight less the start's.
    pub clock: i64,
    /// The days of the month before the end's.
    pub month_before: i64,
    /// The days of the end's month.
    pub end_month: i64,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Age { pub months: i64, pub days: i64, pub nanos: i64 }

#[cfg(verus_keep_ghost)]
verus! {

/// The end is not before the start.
pub open spec fn forward(apart: Apart) -> bool {
    apart.months > 0 || apart.months == 0
        && (apart.end_day > apart.start_day || apart.end_day == apart.start_day && apart.clock >= 0)
}

/// The last month is not reached: its day lies ahead, or it is the day and the clock lies ahead.
pub open spec fn unreached(apart: Apart) -> bool {
    apart.months > 0 && (apart.end_day < apart.start_day || apart.end_day == apart.start_day && apart.clock < 0)
}

/// Backwards, the end's month is not left through the start's day.
pub open spec fn unleft(apart: Apart) -> bool { apart.months < 0 && apart.end_day > apart.start_day }

pub open spec fn whole_months(apart: Apart) -> int {
    if unreached(apart) { apart.months - 1 } else if unleft(apart) { apart.months + 1 } else { apart.months as int }
}

/// The day on which the start lies once it is moved by the months, counted in the end's month: the first is 1, and the
/// last day of the month before is 0. In a shorter month before the end's it is the last day.
pub open spec fn landing(apart: Apart) -> int {
    if unreached(apart) {
        (if apart.start_day <= apart.month_before { apart.start_day } else { apart.month_before }) - apart.month_before
    } else if unleft(apart) {
        apart.end_month + apart.start_day
    } else {
        apart.start_day as int
    }
}

/// The landing, the days and the nanoseconds make the end.
pub open spec fn reaches(apart: Apart, days: int, nanos: int) -> bool {
    (landing(apart) + days - apart.end_day) * DAY + nanos == apart.clock
}

pub open spec fn in_calendar(apart: Apart) -> bool {
    -24_000_000_000 <= apart.months <= 24_000_000_000 && 1 <= apart.start_day <= 31
        && 1 <= apart.end_day <= apart.end_month <= 31 && 28 <= apart.month_before <= 31 && -DAY < apart.clock < DAY
}

}

/// The age of the end over the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires in_calendar(apart),
    ensures
        out.months == whole_months(apart),
        reaches(apart, out.days as int, out.nanos as int),
        -DAY < out.nanos < DAY,
        forward(apart) ==> 0 <= out.months && 0 <= out.days && 0 <= out.nanos,
        !forward(apart) ==> out.months <= 0 && out.nanos <= 0,
))]
pub fn age(apart: Apart) -> Age {
    let Apart { months, start_day, end_day, clock, month_before, end_month } = apart;
    let (whole, days) = if months > 0 && (end_day < start_day || end_day == start_day && clock < 0) {
        let landing = if start_day <= month_before { start_day } else { month_before };
        (months - 1, month_before - landing + end_day)
    } else if months < 0 && end_day > start_day {
        (months + 1, end_day - start_day - end_month)
    } else {
        (months, end_day - start_day)
    };
    let forward = months > 0 || months == 0 && (end_day > start_day || end_day == start_day && clock >= 0);
    // The nanoseconds take the direction of the age, and a day is lent to them.
    if forward && clock < 0 {
        Age { months: whole, days: days - 1, nanos: clock + DAY }
    } else if !forward && clock > 0 {
        Age { months: whole, days: days + 1, nanos: clock - DAY }
    } else {
        Age { months: whole, days, nanos: clock }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_nanoseconds_of_a_negative_age_lead_back_from_the_start() {
        let same_day = Apart { months: 0, start_day: 5, end_day: 5, clock: 1 - DAY, month_before: 31, end_month: 31 };
        assert_eq!(age(same_day), Age { months: 0, days: 0, nanos: 1 - DAY });
        let day_before = Apart { start_day: 6, clock: 1, ..same_day };
        assert_eq!(age(day_before), Age { months: 0, days: 0, nanos: 1 - DAY });
    }

    #[test]
    fn a_month_counts_once_its_day_and_clock_are_reached() {
        let year = Apart { months: 12, start_day: 8, end_day: 8, clock: 0, month_before: 31, end_month: 30 };
        assert_eq!(age(year), Age { months: 12, days: 0, nanos: 0 });
        assert_eq!(age(Apart { clock: -1, ..year }), Age { months: 11, days: 30, nanos: DAY - 1 });
        let from_the_31st = Apart { months: 2, start_day: 31, end_day: 1, clock: 0, month_before: 28, end_month: 31 };
        assert_eq!(age(from_the_31st), Age { months: 1, days: 1, nanos: 0 });
    }
}
