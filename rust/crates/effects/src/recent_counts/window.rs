//! Positions in the rolling demand window and the arithmetic shared by recording and observation.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const SECONDS: u64 = 60;
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const KEYS: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: recent_counts = RTDB.System.RecentCounts.slot
pub open spec fn slot_spec(second: nat) -> nat {
    (second % 60) as nat
}

// lean-link: recent_counts = RTDB.System.RecentCounts.live
pub open spec fn live_spec(stamp: int, now: int) -> bool {
    stamp <= now && now < stamp + 60
}

// lean-link: recent_counts = RTDB.System.RecentCounts.total
pub open spec fn add_spec(left: int, right: int) -> int {
    if left + right > 18446744073709551615 { 18446744073709551615 } else { left + right }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.advance
pub open spec fn advance_spec(stamp: nat, second: nat, previous: int, count: int) -> (bool, int) {
    if stamp == second { (false, add_spec(previous, count)) } else { (true, count) }
}

// lean-link: recent_counts = RTDB.System.RecentCounts.full
pub open spec fn needs_victim_spec(keys: nat) -> bool {
    keys == 64
}

// lean-link: recent_counts = RTDB.System.RecentCounts.before
pub open spec fn before_spec(left: nat, right: nat, earlier: bool) -> bool {
    left > right || (left == right && earlier)
}
}

/// Compare demand first. Only equal counts may delegate to the caller's key order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Ordering::Less) == before_spec(left as nat, right as nat, false),
    (out != Ordering::Greater) == before_spec(left as nat, right as nat, true),
    (out == Ordering::Equal) == (left == right),
))]
pub(super) fn demand_order(left: u64, right: u64) -> Ordering {
    if left > right { Ordering::Less }
    else if left < right { Ordering::Greater }
    else { Ordering::Equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == slot_spec(second as nat), out == second % 60, out < SECONDS,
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

/// Whether to clear the retained keys, and the total to install before touching the new key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0, out.1 as int) == advance_spec(stamp as nat, second as nat, previous as int, count as int),
    out.1 >= count,
))]
pub(super) fn advance(stamp: u64, second: u64, previous: u64, count: u64) -> (bool, u64) {
    if stamp != second { (true, count) } else { (false, add(previous, count)) }
}

/// Whether making room for a new key requires dropping one of the retained keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == needs_victim_spec(keys as nat),
    keys <= 64 ==> 1 <= keys + 1 - (if out { 1int } else { 0int }) <= 64,
))]
pub(super) fn needs_victim(keys: usize) -> bool {
    keys == KEYS
}
