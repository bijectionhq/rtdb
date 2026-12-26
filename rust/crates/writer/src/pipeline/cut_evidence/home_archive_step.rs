//! Single-window admission and inclusive search bounds for the retained Home stream.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn range(low: u64, high: u64) -> Option<(u64, u64)> {
    if low <= high { Some((low, high)) } else { None }
}

pub open spec fn midpoint(low: u64, high: u64) -> int {
    (high - low) / 2 + low
}

pub open spec fn right(at: u64, high: u64) -> Option<(u64, u64)> {
    if at < high { Some(((at + 1) as u64, high)) } else { None }
}

pub open spec fn left(low: u64, middle: u64) -> Option<(u64, u64)> {
    if low < middle { Some((low, (middle - 1) as u64)) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if windows == 1 && tables == 1 { Some(0usize) } else { None },
))]
pub(crate) fn selected_window(windows: usize, tables: usize) -> Option<usize> {
    if tables == 1 && windows == 1 { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if through <= applied { through } else { applied },
))]
pub(crate) fn applied_top(through: u64, applied: u64) -> u64 {
    if applied < through { applied } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == range(low, high),
))]
pub(crate) fn positions(low: u64, high: u64) -> Option<(u64, u64)> {
    if low > high { None } else { Some((low, high)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low <= high,
    ensures out == midpoint(low, high) && low <= out <= high,
))]
pub(crate) fn middle(low: u64, high: u64) -> u64 {
    low + (high - low) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at < u64::MAX { Some((at + 1) as u64) } else { None },
))]
pub(crate) fn following(at: u64) -> Option<u64> {
    at.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at > 0 { Some((at - 1) as u64) } else { None },
))]
pub(crate) fn previous(at: u64) -> Option<u64> {
    at.checked_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == right(at, high),
))]
pub(crate) fn later(at: u64, high: u64) -> Option<(u64, u64)> {
    match following(at) {
        Some(next) => positions(next, high),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left(low, middle),
))]
pub(crate) fn earlier(low: u64, middle: u64) -> Option<(u64, u64)> {
    match previous(middle) {
        Some(last) => positions(low, last),
        None => None,
    }
}
