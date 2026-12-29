//! When a reader can use the recorded epoch, cut and floor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> epoch > 0 || asked > 0,
))]
pub(super) fn before_first_writer(epoch: u64, asked: u64) -> bool {
    epoch == 0 && asked == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> current == parked,
))]
pub(super) fn seal_applies(parked: u64, current: u64) -> bool {
    parked == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> position != expected || time != stamp,
))]
pub(crate) fn same_cut(position: u64, time: Option<i64>, expected: u64, stamp: Option<i64>) -> bool {
    position == expected && match (time, stamp) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 >= pinned, out.0 >= current,
    current <= pinned ==> out == (pinned, time),
    current > pinned ==> out == (current, None),
))]
pub(crate) fn effective_floor(pinned: u64, time: Option<i64>, current: u64) -> (u64, Option<i64>) {
    if current > pinned { (current, None) } else { (pinned, time) }
}
