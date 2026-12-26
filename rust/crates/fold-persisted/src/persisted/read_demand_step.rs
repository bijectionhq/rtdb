//! Scoping, retention and upper-bound search over projected batch numbers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn upper(low: u64, high: u64) -> int { high - (high - low) / 2 }

pub open spec fn accepts(number: u64, requested: u64) -> bool { number <= requested }

pub open spec fn narrowed(low: u64, high: u64, middle: u64, accepted: bool) -> (u64, u64) {
    if accepted { (middle, high) } else { (low, (middle - 1) as u64) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested == current,
))]
pub(crate) fn same_scope(requested: u128, current: u128) -> bool {
    requested == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if time is None && position == head { Some(i64::MIN) } else { time },
))]
pub(crate) fn retained(time: Option<i64>, position: u64, head: u64) -> Option<i64> {
    match time {
        Some(at) => Some(at),
        None => if position == head { Some(i64::MIN) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !accepts(requested, latest),
))]
pub(crate) fn ahead(requested: u64, latest: u64) -> bool {
    requested > latest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low < high,
    ensures low < out <= high, out == upper(low, high),
))]
pub(crate) fn probe(low: u64, high: u64) -> u64 {
    high - (high - low) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> accepts(number, requested),
))]
pub(crate) fn at_most(number: u64, requested: u64) -> bool {
    number <= requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low < middle <= high,
    ensures out == narrowed(low, high, middle, accepted),
        low <= out.0 <= out.1 <= high, out.1 - out.0 < high - low,
))]
pub(crate) fn narrow(low: u64, high: u64, middle: u64, accepted: bool) -> (u64, u64) {
    if accepted { (middle, high) } else { (low, middle - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> number != requested,
))]
pub(crate) fn undone(number: u64, requested: u64) -> bool {
    number != requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> label == Some(true),
))]
pub(crate) fn readable(label: Option<bool>) -> bool {
    match label { Some(allowed) => allowed, None => false }
}
