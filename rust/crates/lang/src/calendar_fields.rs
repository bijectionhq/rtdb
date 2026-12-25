//! The fields of a date and of a clock that a calendar only counts: its century, decade and quarter, and the hours, minutes and
//! seconds of a day or of a zone's offset.
//!
//! The rules are those of the documentation of PostgreSQL. The first century is the years 1 to 100, the century before it
//! has the number -1, and there is no century 0. The year 0 is 1 BC. The Verus area is `calendar_fields`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Clock { pub hour: u32, pub minute: u32, pub second: u32 }

#[cfg(verus_keep_ghost)]
verus! {

/// `year` lies in the age `number`, where each has `length` years. They are counted from the year 1 on, and from 1 BC back.
pub open spec fn in_age(year: int, length: int, number: int) -> bool {
    if year > 0 {
        number > 0 && (number - 1) * length < year <= number * length
    } else {
        number < 0 && (-number - 1) * length < 1 - year <= -number * length
    }
}

/// A count without the sign that stands before it.
pub open spec fn without_sign(negative: bool, value: int) -> int { if negative { -value } else { value } }

}

/// The century of a year for a `length` of 100, and its millennium for 1000.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length >= 1,
    ensures in_age(year as int, length as int, out as int),
))]
pub fn age_of(year: i32, length: u32) -> i64 {
    let before = (if year > 0 { year as i64 - 1 } else { -(year as i64) }) as u64;
    let whole = before / length as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (size, step, rest) = (before as int, length as int, before as int % length as int);
        lemma_fundamental_div_mod(size, step);
        lemma_mod_pos_bound(size, step);
        assert(whole <= size && whole * step <= size && size + 1 <= (whole + 1) * step) by (nonlinear_arith)
            requires size == step * whole + rest, 0 <= rest < step, whole >= 0;
    }
    let number = whole as i64 + 1;
    if year > 0 { number } else { -number }
}

/// The year divided by ten, rounded down.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 10 * out <= year < 10 * out + 10))]
pub fn decade_of(year: i32) -> i64 {
    // Ten times 214748365 lies above the size of every year.
    ((year as i64 + 2_147_483_650) as u64 / 10) as i64 - 214_748_365
}

/// The quarter of a month.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= month <= 12,
    ensures 1 <= out <= 4, 3 * (out - 1) < month <= 3 * out,
))]
pub fn quarter_of(month: u32) -> u32 { (month - 1) / 3 + 1 }

/// The first month of the quarter of a month.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= month <= 12,
    ensures out <= month < out + 3, out == 1 || out == 4 || out == 7 || out == 10,
))]
pub fn quarter_start(month: u32) -> u32 { 3 * (quarter_of(month) - 1) + 1 }

/// What a clock shows so many seconds after midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires second_of_day < 86_400,
    ensures
        out.hour < 24, out.minute < 60, out.second < 60,
        3_600 * out.hour + 60 * out.minute + out.second == second_of_day,
))]
pub fn clock_of(second_of_day: u32) -> Clock {
    Clock { hour: second_of_day / 3_600, minute: second_of_day / 60 % 60, second: second_of_day % 60 }
}

/// The hours and the minutes of a zone's offset from UTC, each under the sign of the offset. Its seconds are left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
    let negative = offset < 0;
    let (hours, minutes) = (without_sign(negative, out.0 as int), without_sign(negative, out.1 as int));
    &&& hours >= 0 && 0 <= minutes < 60
    &&& 3_600 * hours + 60 * minutes <= without_sign(negative, offset as int) < 3_600 * hours + 60 * minutes + 60
})))]
pub fn offset_parts(offset: i32) -> (i64, i64) {
    let negative = offset < 0;
    let size = (if negative { -(offset as i64) } else { offset as i64 }) as u64;
    let hours = (size / 3_600) as i64;
    let minutes = (size / 60 % 60) as i64;
    if negative { (-hours, -minutes) } else { (hours, minutes) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_year_lies_in_one_century_and_none_has_the_number_zero() {
        for (year, century, millennium, decade) in [
            (1, 1, 1, 0), (100, 1, 1, 10), (101, 2, 1, 10), (1900, 19, 2, 190), (1901, 20, 2, 190), (2000, 20, 2, 200), (2001, 21, 3, 200),
            (0, -1, -1, 0), (-1, -1, -1, -1), (-99, -1, -1, -10), (-100, -2, -1, -10), (-999, -10, -1, -100), (-1000, -11, -2, -100),
        ] {
            assert_eq!((age_of(year, 100), age_of(year, 1000), decade_of(year)), (century, millennium, decade), "{year}");
        }
        assert_eq!((decade_of(i32::MIN), decade_of(i32::MAX)), (-214_748_365, 214_748_364));
    }

    /// (Unrun.)
    #[test]
    fn a_day_and_an_offset_are_told_in_hours_and_minutes() {
        assert_eq!([1, 3, 4, 12].map(|month| (quarter_of(month), quarter_start(month))), [(1, 1), (1, 1), (2, 4), (4, 10)]);
        assert_eq!(clock_of(86_399), Clock { hour: 23, minute: 59, second: 59 });
        assert_eq!([19_800, -12_600, -1_800, 0].map(offset_parts), [(5, 30), (-3, -30), (0, -30), (0, 0)]);
    }
}
