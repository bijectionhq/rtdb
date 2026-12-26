//! Which fields `ISO_INSTANT` admits, and how they and the seconds of an instant become each other.
//!
//! The calendar repeats every 10,000 years, which are 3,652,425 days or 315,569,520,000 seconds. So a date is read and
//! written within one such cycle, and the cycles are counted apart from it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::calendar::calendar_step;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a year is written.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum YearForm {
    /// With a minus sign, before the year 0.
    Negative,
    /// With four digits and no sign.
    Plain,
    /// With a plus sign, since it has more than four digits.
    Long,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The range of Java's `Instant`.
pub open spec fn supported(seconds: int) -> bool {
    -31_557_014_167_219_200 <= seconds <= 31_556_889_864_403_199
}

/// The second that lies `cycles` cycles after `seconds`.
pub open spec fn cycled(seconds: int, cycles: int) -> int { seconds + cycles * 315_569_520_000 }

/// The seconds from midnight to a time of day.
pub open spec fn since_midnight(hour: int, minute: int, second: int) -> int { hour * 3600 + minute * 60 + second }

/// A time of day, or the midnight that ends the day.
pub open spec fn on_clock(hour: int, minute: int, second: int, nanos: int) -> bool {
    minute <= 59 && second <= 59 && (hour <= 23 || (hour == 24 && minute == 0 && second == 0 && nanos == 0))
}

}

/// Whether so many nanoseconds are a part of one second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nanos < 1_000_000_000))]
pub(super) fn is_within_second(nanos: u32) -> bool {
    nanos < 1_000_000_000
}

/// The nanoseconds within a second, as a signed count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires nanos < 1_000_000_000, ensures out == nanos))]
pub(super) fn signed_nanos(nanos: u32) -> i32 {
    nanos as i32
}

/// The nanoseconds within a second, from a signed count of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires 0 <= nanos, ensures out == nanos))]
pub(super) fn unsigned_nanos(nanos: i32) -> u32 {
    nanos as u32
}

/// The nanoseconds from the Unix epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seconds * 1_000_000_000 + nanos))]
pub(super) fn since_epoch(seconds: i64, nanos: u32) -> i128 {
    seconds as i128 * 1_000_000_000 + nanos as i128
}

/// Whether Java's `Instant` holds a second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> supported(seconds as int)))]
pub(super) fn is_supported(seconds: i64) -> bool {
    -31_557_014_167_219_200 <= seconds && seconds <= 31_556_889_864_403_199
}

/// Whether the fields of a date have the widths of `ISO_INSTANT`. `digits` leaves out the sign of the year.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> day == 2 && month == 2 && 4 <= digits <= 10))]
pub(super) fn has_date_widths(day: usize, month: usize, digits: usize) -> bool {
    day == 2 && month == 2 && 4 <= digits && digits <= 10
}

/// Whether a year may start with the byte `first`: a plus sign (43) only before more than four digits, a minus sign (45)
/// not before zero, and neither only where there are four digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    first == Some(43u8) ==> (out <==> digits > 4),
    first == Some(45u8) ==> (out <==> !zero),
    first != Some(43u8) && first != Some(45u8) ==> (out <==> digits == 4),
))]
pub(super) fn admits_sign(first: Option<u8>, digits: usize, zero: bool) -> bool {
    match first {
        Some(byte) => {
            if byte == 43 { digits > 4 } else if byte == 45 { !zero } else { digits == 4 }
        }
        None => digits == 4,
    }
}

/// The caller removes one leading sign from the year and passes its original first byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> {
    &&& day@.len() == 2 && month@.len() == 2 && 4 <= digits@.len() <= 10
    &&& calendar_step::digits_only(day@) && calendar_step::digits_only(month@)
    &&& calendar_step::digits_only(digits@)
    &&& if first == Some(43u8) {
        digits@.len() > 4
    } else if first == Some(45u8) {
        !(forall|i: int| 0 <= i < digits@.len() ==> #[trigger] digits@[i] == 48)
    } else {
        digits@.len() == 4
    }
}))]
pub(super) fn date_fields(day: &[u8], month: &[u8], first: Option<u8>, digits: &[u8]) -> bool {
    has_date_widths(day.len(), month.len(), digits.len())
        && calendar_step::all_digits(day) && calendar_step::all_digits(month)
        && calendar_step::all_digits(digits)
        && admits_sign(first, digits.len(), calendar_step::all_zeros(digits))
}

/// A year as whole cycles and a year of the same sign within one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 * 10_000 + out.1 == year,
    -10_000 < out.1 < 10_000,
    year >= 0 ==> out.1 >= 0,
    year <= 0 ==> out.1 <= 0,
))]
pub(super) fn year_in_cycle(year: i64) -> (i64, i32) {
    if year >= 0 {
        ((year as u64 / 10_000) as i64, (year as u64 % 10_000) as i32)
    } else {
        // The lowest year has no opposite, so one is added before the sign changes and taken back after it.
        let distance = (-(year + 1)) as u64 + 1;
        (-((distance / 10_000) as i64), -((distance % 10_000) as i32))
    }
}

/// Whether an offset can be a numeric one with hours and minutes, and seconds or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (length == 6 || length == 9) && colon))]
pub(super) fn is_numeric_offset(length: usize, colon: bool) -> bool {
    (length == 6 || length == 9) && colon
}

/// The second that a clock shows. The leap second at the end of a day resolves to the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if hour == 23 && minute == 59 && second == 60 { 59 } else { second },
))]
pub(super) fn settled_second(hour: u32, minute: u32, second: u32) -> u32 {
    if hour == 23 && minute == 59 && second == 60 { 59 } else { second }
}

/// Whether the fields are a time of day, where 24:00 is the end of the day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> on_clock(hour as int, minute as int, second as int, nanos as int),
))]
pub(super) fn is_clock(hour: u32, minute: u32, second: u32, nanos: u32) -> bool {
    minute <= 59 && second <= 59 && (hour <= 23 || (hour == 24 && minute == 0 && second == 0 && nanos == 0))
}

/// The seconds from midnight to a time of day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires hour <= 24, minute <= 59, second <= 59,
    ensures out == since_midnight(hour as int, minute as int, second as int),
))]
pub(super) fn second_of_day(hour: u32, minute: u32, second: u32) -> u32 {
    hour * 3600 + minute * 60 + second
}

/// Only an exact end-of-day midnight carries. Only a terminal leap second is folded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
    let s = if hour == 23 && minute == 59 && second == 60 { 59int } else { second as int };
    &&& (out is Some) == (nanos < 1_000_000_000 && on_clock(hour as int, minute as int, s, nanos as int))
    &&& out matches Some(t) ==> t == since_midnight(hour as int, minute as int, s) && t <= 86_400
    &&& out == Some(86_400u32) <==> (hour == 24 && minute == 0 && second == 0 && nanos == 0)
})))]
pub(super) fn clock_second(hour: u32, minute: u32, second: u32, nanos: u32) -> Option<u32> {
    let settled = settled_second(hour, minute, second);
    if !is_within_second(nanos) || !is_clock(hour, minute, settled, nanos) { return None; }
    Some(second_of_day(hour, minute, settled))
}

/// The seconds from the Unix epoch to a second of a local day whose clock is `offset` seconds east of UTC.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -1_000_000_000_000 <= day <= 1_000_000_000_000,
    ensures out == day * 86_400 + second - offset,
))]
pub(super) fn epoch_second(day: i64, second: u32, offset: i32) -> i64 {
    day * 86_400 + second as i64 - offset as i64
}

/// The second that lies `cycles` cycles after `seconds`, or none where Java's `Instant` does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> at == cycled(seconds as int, cycles as int) && supported(at as int),
    out is None <==> !supported(cycled(seconds as int, cycles as int)),
))]
pub(super) fn in_cycle(seconds: i64, cycles: i64) -> Option<i64> {
    let at = seconds as i128 + cycles as i128 * 315_569_520_000;
    if -31_557_014_167_219_200 <= at && at <= 31_556_889_864_403_199 { Some(at as i64) } else { None }
}

/// A supported second as whole cycles, a day of the cycle that starts with the year 0, and a second of that day.
/// Days count from the Unix epoch, which is day 719,528 of its cycle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires supported(seconds as int),
    ensures
        cycled(out.1 * 86_400 + out.2, out.0 as int) == seconds,
        -719_528 <= out.1 < 3_652_425 - 719_528,
        out.2 < 86_400,
        -100_000 <= out.0 <= 100_000,
))]
pub(super) fn civil_parts(seconds: i64) -> (i64, i64, u32) {
    // The first supported second starts cycle −100,000, so no part is negative before that is taken back.
    let from_first = (seconds + 31_557_014_167_219_200) as u64;
    let in_cycle = from_first % 315_569_520_000;
    (
        (from_first / 315_569_520_000) as i64 - 100_000,
        (in_cycle / 86_400) as i64 - 719_528,
        (in_cycle % 86_400) as u32,
    )
}

/// The year that lies `cycles` cycles after one of the first cycle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -100_000 <= cycles <= 100_000,
    ensures out == cycles * 10_000 + year,
))]
pub(super) fn full_year(year: i32, cycles: i64) -> i64 {
    year as i64 + cycles * 10_000
}

/// How `ISO_INSTANT` writes a year.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Negative <==> year < 0,
    out is Plain <==> 0 <= year <= 9999,
    out is Long <==> year > 9999,
))]
pub(super) fn year_form(year: i64) -> YearForm {
    if year < 0 {
        YearForm::Negative
    } else if year > 9999 {
        YearForm::Long
    } else {
        YearForm::Plain
    }
}

/// The hour, the minute and the second of a second of the day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires second < 86_400,
    ensures
        since_midnight(out.0 as int, out.1 as int, out.2 as int) == second,
        out.0 < 24, out.1 < 60, out.2 < 60,
))]
pub(super) fn time_of_day(second: u32) -> (u32, u32, u32) {
    (second / 3600, second % 3600 / 60, second % 60)
}

/// The shortest fraction of three, six or nine digits that is exactly `nanos`, with its digits. None for a whole second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> nanos == 0,
    out matches Some(shown) ==> {
        ||| shown.1 == 3 && shown.0 * 1_000_000 == nanos
        ||| shown.1 == 6 && shown.0 * 1000 == nanos && nanos % 1_000_000 != 0
        ||| shown.1 == 9 && shown.0 == nanos && nanos % 1000 != 0
    },
))]
pub(super) fn shown_fraction(nanos: u32) -> Option<(u32, usize)> {
    if nanos == 0 {
        None
    } else if nanos % 1_000_000 == 0 {
        Some((nanos / 1_000_000, 3))
    } else if nanos % 1000 == 0 {
        Some((nanos / 1000, 6))
    } else {
        Some((nanos, 9))
    }
}
