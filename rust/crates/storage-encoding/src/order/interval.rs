//! What the key of an interval may be used for.
//!
//! A sort needs one fixed sequence of its rows, so every interval has a key. The key of an interval without months, or of
//! one of months alone, orders by its length. A month has no fixed number of days, so the key of an interval that mixes
//! them has a fixed place and states no length. No comparison may read an answer from that place: [`length_key`] gives such
//! an interval no length, and a comparison of keys asks `compared::refused`. [`refused`] is what two values are asked
//! before that, because it also tells an interval in microseconds from one in nanoseconds. Verus area `interval_order`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Interval {
    YearMonth(i32),
    DayTime,
    MonthDayMicro { months: i32, days: i32, nanos: i64 },
    MonthDayNano { months: i32, days: i32, nanos: i64 },
}

/// Why two intervals have no comparison.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refused {
    Units,
    DayTime,
    Months,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one_unit(left: Interval, right: Interval) -> bool {
    ||| left is YearMonth && right is YearMonth
    ||| left is DayTime && right is DayTime
    ||| left is MonthDayMicro && right is MonthDayMicro
    ||| left is MonthDayNano && right is MonthDayNano
}

pub open spec fn day_nanos(months: i32, days: i32, nanos: i64) -> Option<int> {
    if months == 0 { Some(days * 86_400_000_000_000 + nanos) } else { None }
}

/// The length in the unit's own measure, and none where a comparison would have to invent one.
pub open spec fn length(interval: Interval) -> Option<int> {
    match interval {
        Interval::YearMonth(months) => Some(months as int),
        Interval::DayTime => None,
        Interval::MonthDayMicro { months, days, nanos } => day_nanos(months, days, nanos),
        Interval::MonthDayNano { months, days, nanos } => day_nanos(months, days, nanos),
    }
}

pub open spec fn refusal(left: Interval, right: Interval) -> Option<Refused> {
    if !one_unit(left, right) {
        Some(Refused::Units)
    } else if left is DayTime {
        Some(Refused::DayTime)
    } else if length(left) is None || length(right) is None {
        Some(Refused::Months)
    } else {
        None
    }
}

} // verus!

/// Why `left` and `right` may not be compared, before any use of their keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refusal(left, right)))]
pub fn refused(left: Interval, right: Interval) -> Option<Refused> {
    match (left, right) {
        (Interval::YearMonth(_), Interval::YearMonth(_)) => None,
        (Interval::DayTime, Interval::DayTime) => Some(Refused::DayTime),
        (Interval::MonthDayMicro { months: a, .. }, Interval::MonthDayMicro { months: b, .. })
        | (Interval::MonthDayNano { months: a, .. }, Interval::MonthDayNano { months: b, .. }) =>
            if a != 0 || b != 0 { Some(Refused::Months) } else { None },
        _ => Some(Refused::Units),
    }
}

/// The nanoseconds that the key of a month-day interval orders by, or none where it has only a fixed place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> day_nanos(months, days, nanos) is Some,
        out is Some ==> out->0 as int == day_nanos(months, days, nanos)->0,
))]
pub fn length_key(months: i32, days: i32, nanos: i64) -> Option<i128> {
    if months == 0 { Some(days as i128 * 86_400_000_000_000 + nanos as i128) } else { None }
}
