//! ISO interval components, checked duration arithmetic and fractional seconds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(value: int) -> bool {
    i64::MIN <= value <= i64::MAX
}

pub open spec fn nanos(seconds: int, fraction: int) -> int {
    seconds * 1_000_000_000 + fraction
}

pub open spec fn digits(bytes: Seq<u8>, count: int) -> bool {
    forall|i: int| 0 <= i < count ==> 48 <= #[trigger] bytes[i] <= 57
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !negative { Some(value) }
        else if value == i32::MIN { None } else { Some((-value) as i32) },
))]
pub(crate) fn period_value(value: i32, negative: bool) -> Option<i32> {
    if !negative { Some(value) } else if value == i32::MIN { None } else { Some(-value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == years * 12 + months,
))]
pub(crate) fn month_count(years: i32, months: i32) -> i64 {
    years as i64 * 12 + months as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if i32::MIN <= weeks * 7 <= i32::MAX && i32::MIN <= weeks * 7 + days <= i32::MAX {
        Some((weeks * 7 + days) as i32)
    } else { None },
))]
pub(crate) fn day_count(weeks: i32, days: i32) -> Option<i32> {
    let span = weeks as i64 * 7;
    let total = span + days as i64;
    if span < i32::MIN as i64 || span > i32::MAX as i64
        || total < i32::MIN as i64 || total > i32::MAX as i64 {
        None
    } else {
        Some(total as i32)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == nanos(seconds as int, fraction as int),
))]
pub(crate) fn total_nanos(seconds: i64, fraction: u32) -> i128 {
    seconds as i128 * 1_000_000_000 + fraction as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(seconds * 1_000_000) && fits(seconds * 1_000_000 + fraction / 1000) {
        Some((seconds * 1_000_000 + fraction / 1000) as i64)
    } else { None },
))]
pub(crate) fn total_micros(seconds: i64, fraction: u32) -> Option<i64> {
    let whole = seconds as i128 * 1_000_000;
    let total = whole + (fraction / 1000) as i128;
    if whole < i64::MIN as i128 || total > i64::MAX as i128 { None } else { Some(total as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((date || time == Some(true)) && !(time == Some(false) && ends_upper_t)),
))]
pub(crate) fn has_component(date: bool, time: Option<bool>, ends_upper_t: bool) -> bool {
    match time {
        None => date,
        Some(false) => date && !ends_upper_t,
        Some(true) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(days * 86_400) { Some((days * 86_400) as i64) } else { None },
))]
pub(crate) fn day_seconds(days: i64) -> Option<i64> {
    let seconds = days as i128 * 86_400;
    if seconds < i64::MIN as i128 || seconds > i64::MAX as i128 { None } else { Some(seconds as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(left + right) { Some((left + right) as i64) } else { None },
))]
pub(crate) fn add_seconds(left: i64, right: i64) -> Option<i64> {
    let sum = left as i128 + right as i128;
    if sum < i64::MIN as i128 || sum > i64::MAX as i128 { None } else { Some(sum as i64) }
}

/// A component must fit in seconds before it can cancel a component of opposite sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(value * multiplier) { Some((value * multiplier) as i64) } else { None },
))]
pub(crate) fn scaled_seconds(value: i64, multiplier: i64) -> Option<i64> {
    value.checked_mul(multiplier)
}

/// Accumulate from the smallest unit, rejecting overflow at each intermediate sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits(seconds + minutes)
        && fits(seconds + minutes + hours)
        && fits(seconds + minutes + hours + days) {
        Some((seconds + minutes + hours + days) as i64)
    } else { None },
))]
pub(crate) fn duration_seconds(days: i64, hours: i64, minutes: i64, seconds: i64) -> Option<i64> {
    let through_minutes = add_seconds(seconds, minutes)?;
    let through_hours = add_seconds(through_minutes, hours)?;
    add_seconds(through_hours, days)
}

/// Borrow a second for a negative fraction before applying the sign of the whole literal.
/// Keep the signed result wide so callers can distinguish overflow at negation from overflow at the borrow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -1_000_000_000 < fraction < 1_000_000_000,
    ensures
        out is None <==> (seconds == i64::MIN && fraction < 0),
        out matches Some(pair) ==> {
            &&& pair.1 < 1_000_000_000
            &&& nanos(pair.0 as int, pair.1 as int) == if negative {
                -nanos(seconds as int, fraction as int)
            } else { nanos(seconds as int, fraction as int) }
            &&& (fits(pair.0 as int) <==> !(negative && seconds == i64::MIN && fraction == 0))
        },
))]
pub(crate) fn normalized_duration(seconds: i64, fraction: i32, negative: bool) -> Option<(i128, u32)> {
    let (whole, sub) = if fraction < 0 {
        (add_seconds(seconds, -1)?, (1_000_000_000 + fraction) as u32)
    } else {
        (seconds, fraction as u32)
    };
    if negative { Some(negated(whole, sub)) } else { Some((whole as i128, sub)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= magnitude < 1_000_000_000,
    ensures out == if negative { -magnitude } else { magnitude as int },
))]
pub(crate) fn signed_fraction(magnitude: i32, negative: bool) -> i32 {
    if negative { -magnitude } else { magnitude }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fraction < 1_000_000_000,
    ensures out.1 < 1_000_000_000,
        nanos(out.0 as int, out.1 as int) == -nanos(seconds as int, fraction as int),
))]
pub(crate) fn negated(seconds: i64, fraction: u32) -> (i128, u32) {
    if fraction == 0 { (-(seconds as i128), 0) }
    else { (-(seconds as i128) - 1, 1_000_000_000 - fraction) }
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the digit index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digits(bytes@, bytes@.len() as int),
))]
pub(crate) fn all_digits(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes@.len(), digits(bytes@, at as int),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        let byte = bytes[at];
        if byte < 48 || byte > 57 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!digits(bytes@, bytes@.len() as int)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at + 1 implies 48 <= #[trigger] bytes@[i] <= 57 by {
                if i < at { assert(48 <= bytes@[i] <= 57); }
            }
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= 9,
))]
pub(crate) fn fraction_fits(len: usize) -> bool {
    len <= 9
}

/// Whether an ISO interval component index strictly increases past the previous component index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match previous {
        None => true,
        Some(prev) => prev < index,
    },
))]
pub(crate) fn interval_component_order_ok(previous: Option<usize>, index: usize) -> bool {
    match previous {
        None => true,
        Some(prev) => prev < index,
    }
}
