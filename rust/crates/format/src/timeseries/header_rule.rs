//! What a time series block's header says about its timestamps.
//!
//! An `RTDBTS03` header carries the block's first and last timestamp. They are its timestamps' bounds: `first <=
//! last`, and both zero for an empty block (`bounds_hold`, checked when the header is read).
//! `verification/verus/ts_header` mounts this file; there is no Lean rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `first` and `last` are the bounds of `row_count` timestamps: in order, and both zero when there are none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= last && (row_count > 0 || (first == 0 && last == 0))),
))]
pub fn bounds_hold(row_count: u32, first: i64, last: i64) -> bool {
    first <= last && (row_count > 0 || (first == 0 && last == 0))
}
