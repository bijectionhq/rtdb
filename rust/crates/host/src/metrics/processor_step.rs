//! Checked CPU counters and the denominator of a processor usage sample.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn elapsed(old: u64, new: u64) -> int {
    if old >= new { 0 } else { new - old }
}

pub open spec fn measured(old_busy: u64, old_total: u64, busy: u64, total: u64, out: Option<(u64, u64)>) -> bool {
    &&& out is Some <==> total > old_total
    &&& out matches Some(pair) ==> (pair.0 == elapsed(old_busy, busy) && pair.1 == total - old_total && pair.1 > 0)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, out == if count == 0 { 1usize } else { count },
))]
pub(crate) fn processor_count(count: usize) -> usize {
    if count == 0 { 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if value < 0 { 0int } else { value as int },
))]
pub(crate) fn nonnegative(value: i64) -> u64 {
    if value < 0 { 0 } else { value as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> total + ticks <= u64::MAX,
        out matches Some(n) ==> n == total + ticks,
))]
pub(crate) fn add_ticks(total: u64, ticks: u64) -> Option<u64> {
    if ticks > u64::MAX - total { None } else { Some(total + ticks) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match wait {
        None => out == Some(idle),
        Some(w) => (out is Some <==> idle + w <= u64::MAX)
            && (out matches Some(n) ==> n == idle + w),
    },
))]
pub(crate) fn idle_ticks(idle: u64, wait: Option<u64>) -> Option<u64> {
    match wait { Some(w) => add_ticks(idle, w), None => Some(idle) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> idle <= total,
        out matches Some(n) ==> n + idle == total,
))]
pub(crate) fn busy_ticks(total: u64, idle: u64) -> Option<u64> {
    if idle > total { None } else { Some(total - idle) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == elapsed(old, new),
))]
pub(crate) fn busy_delta(old: u64, new: u64) -> u64 {
    if new > old { new - old } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures measured(old_busy, old_total, busy, total, out),
))]
pub(crate) fn usage_interval(old_busy: u64, old_total: u64, busy: u64, total: u64) -> Option<(u64, u64)> {
    if total > old_total {
        Some((busy_delta(old_busy, busy), total - old_total))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (samples == 1 && nonnegative),
))]
pub(crate) fn load_available(samples: i32, nonnegative: bool) -> bool {
    samples == 1 && nonnegative
}
