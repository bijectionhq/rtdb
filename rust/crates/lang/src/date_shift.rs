//! Dates and local times moved by days and by a length of time, and the days between two dates.
//!
//! A day here has 24 hours, as each day has where no zone is. A move by months, and one by days in a zone, is
//! `rtdb_storage_encoding::zone::ZoneId::moved`; only the tick of its result is here ([`tick_of`]).
//! `verification/verus/date_shift` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::TimeUnit;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The nanoseconds of one tick.
pub open spec fn tick(unit: TimeUnit) -> int {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

pub open spec fn day() -> int { 24int * 60 * 60 * 1_000_000_000 }

/// `ticks` is the last tick that is not after the moment `nanos`. It is the moment itself where a tick falls on it.
pub open spec fn last_tick(nanos: int, unit: TimeUnit, ticks: int) -> bool {
    ticks * tick(unit) <= nanos < (ticks + 1) * tick(unit)
}

/// The moment that lies `days` and `length` after `ticks`, or before it.
pub open spec fn moment(ticks: int, unit: TimeUnit, days: int, length: int, length_unit: TimeUnit, back: bool) -> int {
    let by = days * day() + length * tick(length_unit);
    if back { ticks * tick(unit) - by } else { ticks * tick(unit) + by }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tick(unit), 1 <= out <= 1_000_000_000))]
fn tick_nanos(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ticks * tick(unit),
    -0x8000_0000_0000_0000 * 1_000_000_000 <= out < 0x8000_0000_0000_0000 * 1_000_000_000,
))]
fn nanos_of(ticks: i64, unit: TimeUnit) -> i128 {
    let each = tick_nanos(unit);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(-0x8000_0000_0000_0000 * 1_000_000_000 <= ticks * each < 0x8000_0000_0000_0000 * 1_000_000_000) by (nonlinear_arith)
            requires 1 <= each <= 1_000_000_000, -0x8000_0000_0000_0000 <= ticks < 0x8000_0000_0000_0000;
    }
    ticks as i128 * each
}

/// A series must retain the finest precision of both endpoints and the stride.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == start || out == end || out == stride,
    tick(out) <= tick(start) && tick(out) <= tick(end) && tick(out) <= tick(stride),
))]
pub(crate) fn series_unit(start: TimeUnit, end: TimeUnit, stride: TimeUnit) -> TimeUnit {
    let finer = if tick_nanos(end) < tick_nanos(start) { end } else { start };
    if tick_nanos(stride) < tick_nanos(finer) { stride } else { finer }
}

/// Split a series endpoint into the floor second and a nonnegative remainder, even before 1970.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    0 <= out.1 < 1_000_000_000,
    out.0 * 1_000_000_000 + out.1 == ticks * tick(unit),
))]
pub(crate) fn series_point(ticks: i64, unit: TimeUnit) -> (i64, i64) {
    let nanos = nanos_of(ticks, unit);
    // Reflect around the gap between -1 and 0 so even the earliest second fits.
    let distance = if nanos < 0 { (-(nanos + 1)) as u128 } else { nanos as u128 };
    let seconds = (distance / 1_000_000_000) as i64;
    let rest = (distance % 1_000_000_000) as i64;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(distance as int, 1_000_000_000);
    }
    if nanos < 0 { (-1 - seconds, 999_999_999 - rest) } else { (seconds, rest) }
}

/// The whole second must fit the output unit before adding fractional ticks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= point.1 < 1_000_000_000,
    ensures ({
        let base = point.0 * (1_000_000_000int / tick(unit));
        let ticks = base + (point.1 as int) / tick(unit);
        &&& out is Some <==> (i64::MIN <= base <= i64::MAX && i64::MIN <= ticks <= i64::MAX)
        &&& out matches Some(value) ==> value == ticks
    }),
))]
pub(crate) fn series_ticks(point: (i64, i64), unit: TimeUnit) -> Option<i64> {
    let each = tick_nanos(unit) as i64;
    let Some(base) = point.0.checked_mul(1_000_000_000 / each) else { return None };
    base.checked_add(point.1 / each)
}

/// The tick of a moment, or none where 64 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(ticks) ==> last_tick(nanos as int, unit, ticks as int),
    out is None ==> forall|ticks: i64| !#[trigger] last_tick(nanos as int, unit, ticks as int),
))]
pub fn tick_of(nanos: i128, unit: TimeUnit) -> Option<i64> {
    let each = tick_nanos(unit);
    let ticks = match nanos.checked_div_euclid(each) { Some(ticks) => ticks, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: i64| #[trigger] last_tick(nanos as int, unit, other as int) implies other == ticks by {}
    }
    if ticks < i64::MIN as i128 || ticks > i64::MAX as i128 { None } else { Some(ticks as i64) }
}

/// A date or a local time, moved by whole days and by a length of time, in ticks of `output`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(moved) ==>
        last_tick(moment(ticks as int, unit, days as int, length as int, length_unit, back), output, moved as int),
    out is None ==> forall|moved: i64|
        !#[trigger] last_tick(moment(ticks as int, unit, days as int, length as int, length_unit, back), output, moved as int),
))]
pub fn moved(ticks: i64, unit: TimeUnit, days: i32, length: i64, length_unit: TimeUnit, back: bool, output: TimeUnit) -> Option<i64> {
    let by = days as i128 * 86_400_000_000_000 + nanos_of(length, length_unit);
    let from = nanos_of(ticks, unit);
    tick_of(if back { from - by } else { from + by }, output)
}

/// The days from `right` to `left`, or none where an INTEGER does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(days) ==> days == left - right,
    out is None ==> !(i32::MIN <= left - right <= i32::MAX),
))]
pub fn days_between(left: i64, right: i64) -> Option<i32> {
    let days = left as i128 - right as i128;
    if days < i32::MIN as i128 || days > i32::MAX as i128 { None } else { Some(days as i32) }
}

/// (Unrun.)
#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_day_has_24_hours_and_a_tick_before_1970_is_the_last_one() {
    use TimeUnit::{Microsecond, Nanosecond, Second};
    assert_eq!(moved(0, Microsecond, -1, 0, Nanosecond, false, Microsecond), Some(-86_400_000_000));
    assert_eq!(moved(0, Second, 1, 1, Nanosecond, true, Nanosecond), Some(-86_400_000_000_001));
    assert_eq!(moved(i64::MAX, Second, 1, 0, Nanosecond, false, Second), None);
    assert_eq!(tick_of(-1, Second), Some(-1));
    assert_eq!(days_between(i32::MIN.into(), 1), None);
    assert_eq!(days_between(1, 3), Some(-2));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn series_precision_includes_both_endpoints_and_the_stride() {
    use TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
    assert_eq!(series_unit(Nanosecond, Second, Millisecond), Nanosecond);
    assert_eq!(series_unit(Second, Microsecond, Millisecond), Microsecond);
    assert_eq!(series_unit(Millisecond, Second, Nanosecond), Nanosecond);
    assert_eq!(series_point(-1, Microsecond), (-1, 999_999_000));
    assert_eq!(series_point(i64::MIN, Second), (i64::MIN, 0));
    assert_eq!(series_point(i64::MAX, Second), (i64::MAX, 0));
    for unit in [Second, Millisecond, Microsecond, Nanosecond] {
        for ticks in [-1_000_000_001, -1, 0, 1, i64::MAX] {
            assert_eq!(series_ticks(series_point(ticks, unit), unit), Some(ticks));
        }
    }
    assert_eq!(series_ticks((-1, 999_999_999), Millisecond), Some(-1));
    assert_eq!(series_ticks(series_point(i64::MIN, Millisecond), Millisecond), None);
    assert_eq!(series_ticks((9_223_372_036, 854_775_808), Nanosecond), None);
}
