//! When the desk of a due shard wakes, which dues it looks through again, and which of them it asks about.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `now` moved on by `wait`, held at the first and the last time that there is.
pub(super) open spec fn moved(now: i64, wait: i64) -> int {
    if now + wait > i64::MAX { i64::MAX as int } else if now + wait < i64::MIN { i64::MIN as int } else { now + wait }
}

/// The dues of a cache are looked through again: one can stand too far ahead, or the clock was put back.
pub(super) open spec fn looks(ahead: bool, now: i64, read_at: i64) -> bool { ahead || now < read_at }

}

/// When the desk wakes for its cache, whose first due stands at `first`. `ahead`: one can stand further ahead than its whole
/// wait, so it wakes at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ahead ==> out == Some(0i64),
        !ahead ==> out == first,
))]
pub(super) fn wakes_at(ahead: bool, first: Option<i64>) -> Option<i64> {
    if ahead { Some(0) } else { first }
}

/// Whether the desk looks for dues that a wrong clock set, `read_at` being the time that it read before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> looks(ahead, now, read_at)))]
pub(super) fn looks_ahead(ahead: bool, now: i64, read_at: i64) -> bool {
    ahead || now < read_at
}

/// Whether the cache can hold more of what was just `taken`, at most `most` at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires taken <= most,
    ensures !out <==> taken < most,
))]
pub(super) fn more_may_follow(taken: usize, most: usize) -> bool {
    taken == most
}

/// Whether the cache can hold a due that stands too far ahead, once it holds another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ahead || found))]
pub(super) fn stays_ahead(ahead: bool, found: bool) -> bool {
    ahead || found
}

/// Whether the first due of the cache has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first matches Some(at) && at <= now),
))]
pub(super) fn is_due(first: Option<i64>, now: i64) -> bool {
    match first {
        Some(at) => at <= now,
        None => false,
    }
}

/// The time by which every due that was tried before comes again: `wait` after `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == moved(now, wait)))]
pub(super) fn tried_until(now: i64, wait: i64) -> i64 {
    if wait >= 0 && now > i64::MAX - wait {
        i64::MAX
    } else if wait < 0 && now < i64::MIN - wait {
        i64::MIN
    } else {
        now + wait
    }
}

/// Whether a due at `at` can have been tried before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= until))]
pub(super) fn may_be_tried(at: i64, until: i64) -> bool {
    at <= until
}

/// Whether the desk reads for what time a due was armed. The act of a due that fires now tells that itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row && !fires))]
pub(super) fn learns(row: bool, fires: bool) -> bool {
    row && !fires
}

/// The earliest of the times seen so far and `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(first) && first <= at && (first == at || held == Some(first)),
        held matches Some(before) ==> out->Some_0 <= before,
))]
pub(super) fn earlier(held: Option<i64>, at: i64) -> Option<i64> {
    match held {
        Some(before) => if before <= at { Some(before) } else { Some(at) },
        None => Some(at),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if extra == u32::MAX { u32::MAX as int } else { extra + 1 }))]
pub(super) fn review_intervals(extra: u32) -> u32 {
    if extra == u32::MAX { extra } else { extra + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    scanned ==> out == 0,
    !scanned && (!swept || extra == u32::MAX) ==> out == extra,
    !scanned && swept && extra < u32::MAX ==> out == extra + 1,
))]
pub(super) fn after_acquisition(extra: u32, scanned: bool, swept: bool) -> u32 {
    if scanned { 0 } else if swept { review_intervals(extra) } else { extra }
}
