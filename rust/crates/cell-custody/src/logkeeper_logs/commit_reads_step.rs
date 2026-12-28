//! Shared read lifetimes, feed-key capacity and keeper roster retention.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Clear before insertion even when the incoming key is already cached.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count >= capacity))]
pub(super) fn clear_feed_keys(count: usize, capacity: usize) -> bool {
    count >= capacity
}

/// A keeper stays on the roster only while another open segment names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> held <= 1,
    out matches Some(left) ==> left > 0 && left + 1 == held,
))]
pub(super) fn remaining_seats(held: usize) -> Option<usize> {
    if held <= 1 { None } else { Some(held - 1) }
}

/// A subscriber or an unreadable head can also mark a database seen in this pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> last_seen < pass))]
pub(super) fn absent_from_pass(last_seen: u64, pass: u64) -> bool {
    last_seen < pass
}

/// Whether a keeper whose log ended at `end` when it was read `age` ago is not asked again for what follows `since`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end == since && age < period))]
pub(super) fn still_ends(end: u64, since: u64, age: u128, period: u128) -> bool {
    if end == since { age < period } else { false }
}

/// The number of the next shared read, which differs from that of the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out != started,
    started < u64::MAX ==> out == started + 1,
))]
pub(super) fn next_flight(started: u64) -> u64 {
    if started == u64::MAX { 0 } else { started + 1 }
}

/// Whether the read `open` under a key is the one that lands. A later read of the same key stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> open == Some(own)))]
pub(super) fn lands(open: Option<u64>, own: u64) -> bool {
    match open {
        None => false,
        Some(id) => id == own,
    }
}
