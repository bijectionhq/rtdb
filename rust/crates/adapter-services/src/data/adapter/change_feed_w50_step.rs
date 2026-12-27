//! A witness invalidation carries the time of its causing commit. Genesis has no commit time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stamped(position: u64, micros: i64, time: Option<i64>) -> bool {
    time == if position == 0 { None } else { Some(micros) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures stamped(position, micros, out),
))]
pub(super) fn cause_time(position: u64, micros: i64) -> Option<i64> {
    if position > 0 { Some(micros) } else { None }
}
