#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (time < previous_time || (time == previous_time && ordinal < previous_ordinal)),
))]
pub(crate) fn precedes(time: i64, ordinal: u64, previous_time: i64, previous_ordinal: u64) -> bool {
    time < previous_time || (time == previous_time && ordinal < previous_ordinal)
}
