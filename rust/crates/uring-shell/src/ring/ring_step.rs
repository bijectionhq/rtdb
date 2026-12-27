//! The bounds and the virtual clock of a ring: what it accepts, in which order it delivers, and when a wait is over.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn least(one: int, other: int) -> int {
    if one <= other { one } else { other }
}

pub open spec fn before(held: u64, ready: u64, reverse_ties: bool) -> bool {
    held < ready || (!reverse_ties && held == ready)
}

pub open spec fn late(tick: u64, delay: int) -> int {
    least(tick + delay, u64::MAX as int)
}
}

/// A transfer ends at an offset that the system can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (offset + len <= i64::MAX),
))]
pub(super) fn fits_file(offset: u64, len: u64) -> bool {
    offset <= i64::MAX as u64 && len <= i64::MAX as u64 - offset
}

/// A ring of no depth could accept nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (depth > 0),
))]
pub(super) fn is_depth(depth: usize) -> bool {
    depth > 0
}

/// How many of the offered requests the ring takes: a prefix that fits beside what is pending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pending <= depth,
    ensures out == least(offered as int, depth - pending), pending + out <= depth,
))]
pub(super) fn accepted(offered: usize, depth: usize, pending: usize) -> usize {
    let room = depth - pending;
    if offered < room { offered } else { room }
}

/// When a request that is accepted at `tick` may be delivered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == late(tick, delay as int), out >= tick,
))]
pub(super) fn ready_at(tick: u64, delay: u32) -> u64 {
    if delay as u64 <= u64::MAX - tick { tick + delay as u64 } else { u64::MAX }
}

/// Whether a pending completion stays ahead of a new one. Those of one time keep their order, unless ties are reversed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before(held, ready, reverse_ties),
))]
pub(super) fn goes_before(held: u64, ready: u64, reverse_ties: bool) -> bool {
    held < ready || (!reverse_ties && held == ready)
}

/// How many completions one call can deliver: the spare room of the caller, and no more than are pending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires filled <= capacity,
    ensures out == least(capacity - filled, pending as int),
))]
pub(super) fn completion_limit(capacity: usize, filled: usize, pending: usize) -> usize {
    let room = capacity - filled;
    if room < pending { room } else { pending }
}

/// A caller never waits for more than one call can deliver.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least(asked as int, limit as int),
))]
pub(super) fn completion_target(asked: usize, limit: usize) -> usize {
    if asked < limit { asked } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == late(tick, 1), out >= tick,
))]
pub(super) fn next_tick(tick: u64) -> u64 {
    if tick < u64::MAX { tick + 1 } else { tick }
}

/// A delivery moves the clock on to the time of its completion, and never back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= tick, out >= ready, out == tick || out == ready,
))]
pub(super) fn tick_after(tick: u64, ready: u64) -> u64 {
    if tick < ready { ready } else { tick }
}

/// A call ends once it has what it waits for and the next completion is not ready yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (delivered >= target && next is Some && next->Some_0 > tick),
))]
pub(super) fn stops_waiting(delivered: usize, target: usize, next: Option<u64>, tick: u64) -> bool {
    match next {
        Some(ready) => delivered >= target && ready > tick,
        None => false,
    }
}
