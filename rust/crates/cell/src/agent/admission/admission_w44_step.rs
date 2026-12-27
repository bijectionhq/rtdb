//! A queued activation revisits its budgets at least every 50 ms, up to its deadline.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn delay(remaining: u128) -> u64 {
    if remaining < 50_000_000 { remaining as u64 } else { 50_000_000 }
}

pub(super) open spec fn wait_for<T>(signal: Option<T>, remaining: u128) -> Option<(T, u64)> {
    match signal {
        Some(target) => if remaining == 0 { None } else { Some((target, delay(remaining))) },
        None => None,
    }
}

}

/// Cap the interval before narrowing the nanosecond count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires remaining > 0,
    ensures
        out == delay(remaining),
        0 < out <= 50_000_000,
        out as int <= remaining as int,
))]
fn tick_nanos(remaining: u128) -> u64 {
    if remaining > 50_000_000 { 50_000_000 } else { remaining as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wait_for(signal, remaining),
))]
pub(super) fn next_wait<T>(signal: Option<T>, remaining: u128) -> Option<(T, u64)> {
    if remaining == 0 { return None; }
    match signal {
        Some(target) => Some((target, tick_nanos(remaining))),
        None => None,
    }
}
