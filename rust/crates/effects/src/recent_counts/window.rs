//! Positions in the rolling demand window and the arithmetic shared by recording and observation.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const SECONDS: u64 = 60;
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const KEYS: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: recent_counts = RTDB.System.RecentCounts.live
pub open spec fn live_spec(stamp: int, now: int) -> bool {
    stamp <= now && now < stamp + 60
}

// lean-link: recent_counts = RTDB.System.RecentCounts.total
pub open spec fn add_spec(left: int, right: int) -> int {
    if left + right > 18446744073709551615 { 18446744073709551615 } else { left + right }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.full
pub open spec fn needs_victim_spec(keys: nat) -> bool {
    keys == 64
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == second % 60, out < SECONDS,
))]
pub(super) fn slot(second: u64) -> usize {
    (second % SECONDS) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == live_spec(stamp as int, now as int)))]
pub(super) fn live(stamp: u64, now: u64) -> bool {
    stamp <= now && now - stamp < SECONDS
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == add_spec(left as int, right as int), out >= left, out >= right,
))]
pub(super) fn add(left: u64, right: u64) -> u64 {
    left.saturating_add(right)
}

/// Whether making room for a new key requires dropping one of the retained keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == needs_victim_spec(keys as nat),
    keys <= 64 ==> 1 <= keys + 1 - (if out { 1int } else { 0int }) <= 64,
))]
pub(super) fn needs_victim(keys: usize) -> bool {
    keys == KEYS
}
