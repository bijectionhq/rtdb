//! Seat identity, retention of key failures, operator alarms and bounds on each look.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_writer(epoch: u64, segment: u128, other: u64, id: u128) -> bool {
    epoch == other && segment == id
}

pub open spec fn recent(age: Option<u128>, window: u128) -> bool {
    match age { Some(ns) => ns < window, None => false }
}

pub open spec fn remembered(moves: usize, active: bool) -> bool {
    moves > 0 || active
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (segment == other),
))]
pub(crate) fn same_segment(segment: u128, other: u128) -> bool {
    segment == other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_writer(epoch, segment, other, id),
))]
pub(crate) fn same_seat(epoch: u64, segment: u128, other: u64, id: u128) -> bool {
    epoch == other && same_segment(segment, id)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some(failure) } else { None },
))]
pub(crate) fn failure_for<T>(same: bool, failure: T) -> Option<T> {
    if same { Some(failure) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some((true, worked, alike)) } else { None },
))]
pub(crate) fn streak_input(same: bool, worked: bool, alike: u32) -> Option<(bool, bool, u32)> {
    if same { Some((true, worked, alike)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (age < window),
))]
pub(crate) fn within_window(age: u128, window: u128) -> bool {
    age < window
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> recent(age, window),
))]
pub(crate) fn recent_activity(age: Option<u128>, window: u128) -> bool {
    match age {
        Some(ns) => within_window(ns, window),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remembered(moves, active),
))]
pub(crate) fn remember(moves: usize, active: bool) -> bool {
    moves != 0 || active
}

/// Only a question delayed by a previous move has an elapsed wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (delayed_us matches Some(age) && age >= interval_us),
))]
pub(crate) fn delay_alarm_due(delayed_us: Option<u64>, interval_us: u64) -> bool {
    match delayed_us {
        Some(age) => age >= interval_us,
        None => false,
    }
}

/// A second move by this node means the database came back in between.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (moves > 1),
))]
pub(crate) fn repeated_move(moves: usize) -> bool {
    moves >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= due, out <= limit, out == due || out == limit,
))]
pub(crate) fn test_count(due: usize, limit: usize) -> usize {
    if due < limit { due } else { limit }
}
