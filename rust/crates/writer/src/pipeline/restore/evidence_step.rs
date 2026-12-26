//! What the head, the fence and the stored evidence of a restore agree on, and which times and versions stand in where one is missing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Where a cut is read that has this recorded time. One without any is read at the earliest instant.
pub open spec fn read_at(recorded: Option<i64>) -> i64 {
    match recorded { Some(time) => time, None => i64::MIN }
}

}

/// Whether an opening and a receipt name the same restore before this one, or both name none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> opened == recorded,
))]
pub(super) fn follows_same(opened: Option<u64>, recorded: Option<u64>) -> bool {
    match (opened, recorded) {
        (Some(one), Some(other)) => one == other,
        (None, None) => true,
        _ => false,
    }
}

/// Whether the head stands on a birth that nobody woke. `unwoken` is `None` where the head has no birth root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unwoken == Some(true),
))]
pub(super) fn stands_unwoken(unwoken: Option<bool>) -> bool {
    match unwoken {
        Some(stands) => stands,
        None => false,
    }
}

/// Whether the head is still at the version that the restore was judged over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> now == judged,
))]
pub(super) fn unmoved(now: u64, judged: u64) -> bool {
    now == judged
}

/// The time that a cut without a recorded one is read at: the earliest, so nothing after the beginning shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read_at(recorded),
))]
pub(super) fn cap_time(recorded: Option<i64>) -> i64 {
    match recorded {
        Some(time) => time,
        None => i64::MIN,
    }
}
