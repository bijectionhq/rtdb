//! What a time series block's header says about its timestamps, and when a read may skip the block.
//!
//! An `RTDBTS03` header carries the block's first and last timestamp. They are its timestamps' bounds: `first <=
//! last`, and both zero for an empty block (`bounds_hold`, checked when the header is read). A read of the inclusive
//! range `[t0, t1]` opens the block only when the two ranges meet (`may_overlap`), and a block it skips holds no
//! timestamp in the range. `verification/verus/ts_header` mounts this file; there is no Lean rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// Whether the timestamp `ts` is within the inclusive `[lo, hi]`.
    pub open spec fn within(ts: int, lo: int, hi: int) -> bool {
        lo <= ts && ts <= hi
    }
}

/// Whether `first` and `last` are the bounds of `row_count` timestamps: in order, and both zero when there are none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= last && (row_count > 0 || (first == 0 && last == 0))),
))]
pub fn bounds_hold(row_count: u32, first: i64, last: i64) -> bool {
    first <= last && (row_count > 0 || (first == 0 && last == 0))
}

/// Whether a block of `row_count` timestamps within `[first, last]` may hold one within the inclusive `[t0, t1]`. When
/// it may not, no timestamp of the block is in the range, so skipping the block loses no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (row_count > 0 && t0 <= t1 && first <= t1 && last >= t0),
        !out ==> row_count == 0
            || forall|ts: int| #[trigger] within(ts, first as int, last as int) ==> !within(ts, t0 as int, t1 as int),
))]
pub fn may_overlap(row_count: u32, first: i64, last: i64, t0: i64, t1: i64) -> bool {
    row_count > 0 && t0 <= t1 && first <= t1 && last >= t0
}
