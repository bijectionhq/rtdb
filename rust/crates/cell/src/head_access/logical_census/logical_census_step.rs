//! Which totals a census may give, up to when they are final, and what a moved head makes of a read.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read of a head has to say to its caller.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadFate {
    Here,
    /// Another pool holds it, whatever else the head says.
    Moved,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No batch before the moment asked for can still follow totals that are final up to `as_of`.
pub(super) open spec fn covers(final_at: Option<i64>, as_of: i64) -> bool {
    match final_at { Some(at) => at <= as_of, None => true }
}

pub(super) open spec fn later(one: i64, other: i64) -> i64 { if one >= other { one } else { other } }

}

/// Whether the head is the one that was asked for. Without a version every head is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (expected is None || expected == Some(version))))]
pub(super) fn is_asked_head(expected: Option<u64>, version: u64) -> bool {
    match expected {
        Some(asked) => asked == version,
        None => true,
    }
}

/// Whether the totals are final up to the moment asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers(final_at, as_of)))]
pub(super) fn is_final(final_at: Option<i64>, as_of: i64) -> bool {
    match final_at {
        Some(at) => at <= as_of,
        None => true,
    }
}

/// Whether the writer is asked for a mark of the time: only for totals that were read and end too early.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read matches Some(as_of) && !covers(final_at, as_of)),
))]
pub(super) fn needs_mark(final_at: Option<i64>, read: Option<i64>) -> bool {
    match (final_at, read) {
        (Some(at), Some(as_of)) => as_of < at,
        _ => false,
    }
}

/// Up to when the totals at `cut` are final, given a mark of the time. A mark above the cut says nothing of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= as_of, cut < marked ==> out == as_of, cut >= marked ==> out == later(as_of, time),
))]
pub(super) fn final_after_mark(cut: u64, marked: u64, as_of: i64, time: i64) -> i64 {
    if cut >= marked && time > as_of { time } else { as_of }
}

/// The time of a read of a recorded head: that of the keepers, and never before the moment of its totals.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(keepers, totals), out >= keepers, out >= totals))]
pub(super) fn read_time(keepers: i64, totals: i64) -> i64 {
    if keepers >= totals { keepers } else { totals }
}

/// Whether the head stood still during a read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before == after))]
pub(super) fn stood_still(before: u64, after: u64) -> bool {
    before == after
}

/// What became of a head. A move is told before an end, since the route of a moved head names its new pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Moved <==> elsewhere, out is Ended <==> !elsewhere && ended, out is Here <==> !elsewhere && !ended,
))]
pub(super) fn head_fate(elsewhere: bool, ended: bool) -> HeadFate {
    if elsewhere {
        HeadFate::Moved
    } else if ended {
        HeadFate::Ended
    } else {
        HeadFate::Here
    }
}
