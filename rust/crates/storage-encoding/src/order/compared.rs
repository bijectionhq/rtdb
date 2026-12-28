//! Which two keys may be compared as values.
//!
//! A key serves two readers. A sort needs one fixed sequence and may place any two keys. A comparison states which value is
//! greater, so it must be true or refused. [`refused`] is what a comparison asks about each pair of keys that it reads, in
//! the members of a collection as at the top. `OrderKey` has no `Ord`, so there is no third way to order two keys.
//! `verification/verus/interval_order` mounts this file.

#![allow(unexpected_cfgs)]

use super::{interval::{Refused, length_key}, key::OrderKey};
#[cfg(verus_keep_ghost)]
use super::interval::day_nanos;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The unit of an interval: months, days beside milliseconds, or days beside nanoseconds.
pub open spec fn unit_of(key: OrderKey<'_>) -> Option<int> {
    match key {
        OrderKey::IntervalYearMonth(_) => Some(0),
        OrderKey::IntervalDayTime { .. } => Some(1),
        OrderKey::IntervalDayNanos(_) | OrderKey::IntervalMonthDayNano { .. } => Some(2),
        _ => None,
    }
}

/// The length of an interval in its unit, and none where only its place in a sort is fixed.
pub open spec fn length_of(key: OrderKey<'_>) -> Option<int> {
    match key {
        OrderKey::IntervalYearMonth(months) => Some(months as int),
        OrderKey::IntervalDayNanos(nanos) => Some(nanos as int),
        _ => None,
    }
}

pub open spec fn key_refusal(left: OrderKey<'_>, right: OrderKey<'_>) -> Option<Refused> {
    if unit_of(left) is None || unit_of(right) is None {
        None
    } else if unit_of(left) != unit_of(right) {
        Some(Refused::Units)
    } else if left is IntervalDayTime {
        Some(Refused::DayTime)
    } else if length_of(left) is None || length_of(right) is None {
        Some(Refused::Months)
    } else {
        None
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unit_of(*key) is Some)))]
fn is_interval(key: &OrderKey<'_>) -> bool {
    matches!(key, OrderKey::IntervalYearMonth(_) | OrderKey::IntervalDayTime { .. } | OrderKey::IntervalDayNanos(_)
        | OrderKey::IntervalMonthDayNano { .. })
}

/// Why the places of two keys do not say which value is greater.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_refusal(*left, *right)))]
pub(super) fn refused(left: &OrderKey<'_>, right: &OrderKey<'_>) -> Option<Refused> {
    match (left, right) {
        (OrderKey::IntervalYearMonth(_), OrderKey::IntervalYearMonth(_))
        | (OrderKey::IntervalDayNanos(_), OrderKey::IntervalDayNanos(_)) => None,
        (OrderKey::IntervalDayTime { .. }, OrderKey::IntervalDayTime { .. }) => Some(Refused::DayTime),
        (OrderKey::IntervalMonthDayNano { .. }, OrderKey::IntervalMonthDayNano { .. })
        | (OrderKey::IntervalMonthDayNano { .. }, OrderKey::IntervalDayNanos(_))
        | (OrderKey::IntervalDayNanos(_), OrderKey::IntervalMonthDayNano { .. }) => Some(Refused::Months),
        _ => if is_interval(left) && is_interval(right) { Some(Refused::Units) } else { None },
    }
}

/// The key of an interval of months, days and nanoseconds, from a value and from an Arrow cell alike.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures unit_of(out) == Some(2int), length_of(out) == day_nanos(months, days, nanos),
))]
pub(super) fn month_day_key(months: i32, days: i32, nanos: i64) -> OrderKey<'static> {
    match length_key(months, days, nanos) {
        Some(length) => OrderKey::IntervalDayNanos(length),
        None => OrderKey::IntervalMonthDayNano { months, days, nanos },
    }
}
