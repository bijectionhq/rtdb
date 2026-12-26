//! CPU meter samples, one-second windows and nanosecond charging.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(used: u64, elapsed: u64) -> int {
    if used + elapsed > u64::MAX { u64::MAX as int } else { used + elapsed }
}

pub open spec fn spent(used: int, limit: u64) -> bool {
    limit <= used
}

pub open spec fn difference(start: u64, end: u64) -> Option<u64> {
    if start <= end { Some((end - start) as u64) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seconds >= 1,
))]
pub(crate) fn window_elapsed(seconds: u64) -> bool {
    seconds != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if millis == 0 || millis * 1_000_000 > u64::MAX { None }
        else { Some((millis * 1_000_000) as u64) },
))]
pub(crate) fn allowance_nanos(millis: u64) -> Option<u64> {
    if millis == 0 || millis > u64::MAX / 1_000_000 { None } else { Some(millis * 1_000_000) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 1_000_000 >= used,
        out == 0 || (out - 1) * 1_000_000 < used,
))]
pub(crate) fn recent_millis(used: u64) -> u64 {
    if used == 0 { 0 } else { 1 + (used - 1) / 1_000_000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> spent(used as int, limit),
))]
pub(crate) fn exhausted(used: u64, limit: u64) -> bool {
    used >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(used, elapsed),
))]
pub(crate) fn charge(used: u64, elapsed: u64) -> u64 {
    if elapsed > u64::MAX - used { u64::MAX } else { used + elapsed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if nanos <= u64::MAX { Some(nanos as u64) } else { None },
))]
pub(crate) fn sample_nanos(nanos: u128) -> Option<u64> {
    if nanos > u64::MAX as u128 { None } else { Some(nanos as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == difference(start, end),
))]
pub(crate) fn delta(start: u64, end: u64) -> Option<u64> {
    if end < start { None } else { Some(end - start) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (start, end) {
        (Some(a), Some(b)) => difference(a, b),
        _ => None,
    },
))]
pub(crate) fn elapsed(start: Option<u64>, end: Option<u64>) -> Option<u64> {
    match (start, end) {
        (Some(a), Some(b)) => delta(a, b),
        _ => None,
    }
}
