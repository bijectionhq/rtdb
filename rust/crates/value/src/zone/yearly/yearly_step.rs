//! The arithmetic of one yearly change: its day of the month, the way back to its weekday and its instant.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The day of a month of `length` days that `day` names, or 0 where the month has no such day before its first.
pub open spec fn named(day: int, length: int) -> int {
    if day >= 0 { day } else if -day <= length { length + 1 + day } else { 0 }
}

/// How many days before a day with the weekday `on` the weekday `weekday` was last.
pub open spec fn since(on: int, weekday: int) -> int { (on - weekday) % 7 }

pub open spec fn instant(day: int, second: int, clock: int) -> int { day * 86_400 + second - clock }
}

/// Whether a rule counts its day from the end of the month.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> day < 0))]
pub(super) fn counts_from_end(day: i8) -> bool {
    day < 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires day < 0,
    ensures out == -(day as int),
))]
pub(super) fn days_from_end(day: i8) -> u32 {
    (-(day as i32)) as u32
}

/// The last day of the month is one day from its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length < u32::MAX,
    ensures out == if back <= length { length + 1 - back } else { 0int },
))]
pub(super) fn day_before_end(length: u32, back: u32) -> u32 {
    let end = length + 1;
    if back < end { end - back } else { 0 }
}

/// A date with the day 0 is refused, so a rule that names a day before the first one has no date.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length < u32::MAX,
    ensures out == named(day as int, length as int),
))]
pub(super) fn month_day(day: i8, length: u32) -> u32 {
    if counts_from_end(day) { day_before_end(length, days_from_end(day)) } else { day as u32 }
}

/// Whether a rule names a date and no weekday.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> weekday == 0))]
pub(super) fn is_dated(weekday: u8) -> bool {
    weekday == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= on <= 7,
    ensures out == since(on as int, weekday as int), out < 7,
))]
pub(super) fn days_since(on: u32, weekday: u8) -> u32 {
    // 259 is 37 weeks, so that nothing falls below zero.
    (on + 259 - weekday as u32) % 7
}

/// The way from a day back to the last such weekday, as days to add.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= on <= 7,
    ensures out == -since(on as int, weekday as int), -7 < out <= 0,
))]
pub(super) fn back_to_weekday(on: u32, weekday: u8) -> i64 {
    -(days_since(on, weekday) as i64)
}

/// The instant at which a clock that is `clock` seconds ahead of UTC shows `second` of an epoch day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -400_000_000_000 <= day <= 400_000_000_000,
    ensures out == instant(day as int, second as int, clock as int),
))]
pub(super) fn instant_of(day: i64, second: u32, clock: i32) -> i64 {
    day * 86_400 + second as i64 - clock as i64
}

/// Whether yearly changes go on after listed ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (listed > 0 && yearly > 0)))]
pub(super) fn goes_on(listed: usize, yearly: usize) -> bool {
    listed != 0 && yearly != 0
}

/// The offset that the last listed change left, or the first one of the zone where none came yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match found { Some(offset) => offset, None => initial },
))]
pub(super) fn offset_or_initial(found: Option<i32>, initial: i32) -> i32 {
    match found { Some(offset) => offset, None => initial }
}
