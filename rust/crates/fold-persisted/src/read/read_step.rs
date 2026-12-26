//! What a read owes the history, the clock and the files of its root before it answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The recorded time that a stored frontier holds.
pub open spec fn recorded(system_time: i64) -> Option<i64> {
    if system_time > i64::MIN { Some(system_time) } else { None }
}

/// The time that a frontier stores for a recorded one.
pub open spec fn stored(recorded: Option<i64>) -> i64 {
    match recorded { Some(at) => at, None => i64::MIN }
}

}

/// Whether a read must show that its cut was not undone. A read over a suffix, or at the head itself, stands on what the head holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !layered && !at_head,
))]
pub(super) fn owes_undone_check(layered: bool, at_head: bool) -> bool {
    !layered && !at_head
}

/// The recorded time that a stored frontier holds. The least time stands for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == recorded(system_time),
))]
pub(super) fn recorded_time(system_time: i64) -> Option<i64> {
    if system_time == i64::MIN { None } else { Some(system_time) }
}

/// The time that a stored frontier holds for data of this recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stored(time),
))]
pub(super) fn frontier_time(time: Option<i64>) -> i64 {
    match time {
        Some(at) => at,
        None => i64::MIN,
    }
}

/// Whether nothing was left behind: no table without its files, or no erase in the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == 0,
))]
pub(super) fn none_left(left: usize) -> bool {
    left == 0
}

/// Whether a floor was raised at all. Only then does the metadata of a bare snapshot need a time to judge it by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floor != i64::MIN,
))]
pub(super) fn floor_raised(floor: i64) -> bool {
    floor > i64::MIN
}
