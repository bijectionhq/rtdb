//! What a hash spill charges and estimates, when its input leaves memory, and how the hash of a key is mixed.
//!
//! An estimate that no `usize` says is the greatest one, so it is above every limit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The greatest number of bytes that the pages of all parts hold before the largest part is written.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MOST_HELD: usize = 2_097_152;

#[cfg(verus_keep_ghost)]
verus! {

/// A count of bytes, or the greatest one where no `usize` says it.
pub(super) open spec fn capped(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}

/// The rows of a batch leave memory: they pass the limit, and they are no short batch that stands alone.
pub(super) open spec fn leaves(estimate: int, limit: int, pages: int, rows: int) -> bool {
    estimate > limit && (pages > 0 || rows >= 128)
}

/// The hash of a key, mixed so that keys of few bits spread over all parts.
pub(super) open spec fn mix(hash: u32) -> u32 {
    let first = (hash ^ (hash >> 16u32)).wrapping_mul(0x7feb_352du32);
    first ^ (first >> 15u32)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(held + more)))]
pub(super) fn sum(held: usize, more: usize) -> usize {
    match held.checked_add(more) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(count * each)))]
pub(super) fn product(count: usize, each: usize) -> usize {
    match count.checked_mul(each) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// A quarter of what a budget has left when the operator opens. A budget that is overdrawn has nothing left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    used >= limit ==> out == 0,
    used < limit ==> 4 * out <= limit - used < 4 * out + 4,
))]
pub(super) fn quarter_left(limit: usize, used: usize) -> usize {
    if used < limit { (limit - used) / 4 } else { 0 }
}

/// What one group takes in the table of a grouping: a fixed part, and the state of each aggregate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(192 + 64 * aggregates)))]
pub(super) fn group_cost(aggregates: usize) -> usize {
    sum(192, product(aggregates, 64))
}

/// What a batch of `rows` rows takes that itself holds `held` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(held + rows * row)))]
pub(super) fn rows_cost(held: usize, rows: usize, row: usize) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows * row >= 0) by (nonlinear_arith) requires rows >= 0, row >= 0; }
    sum(held, product(rows, row))
}

/// Whether the input goes to disk before the next batch of `rows` rows is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaves(estimate as int, limit as int, pages as int, rows as int)))]
pub(super) fn leaves_memory(estimate: usize, limit: usize, pages: usize, rows: usize) -> bool {
    estimate > limit && (pages > 0 || rows >= 128)
}

/// The bytes that the pages of all parts may hold together, from what the operator may take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= MOST_HELD,
    2 * out <= share,
    out < MOST_HELD ==> share < 2 * out + 2,
))]
pub(super) fn held_limit(share: usize) -> usize {
    let half = share / 2;
    if half < MOST_HELD { half } else { MOST_HELD }
}

/// The rows of the window of a batch of `rows` rows that begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < rows, 0 < most,
    ensures 0 < out <= most, start + out <= rows, out < most ==> start + out == rows,
))]
pub(super) fn window_rows(rows: usize, start: usize, most: usize) -> usize {
    if rows - start < most { rows - start } else { most }
}

/// A bijective mix. It spreads keys of few bits over the parts, and equal hashes stay equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mix(hash)))]
pub(super) fn mixed(hash: u32) -> u32 {
    let first = (hash ^ (hash >> 16u32)).wrapping_mul(0x7feb_352du32);
    first ^ (first >> 15u32)
}

/// Whether the rows of a part fill a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows < frame))]
pub(super) fn fills_frame(rows: usize, frame: usize) -> bool {
    rows >= frame
}

/// The most parts that wait at one time: every part of the first pass, and all but one of each later pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < parts <= 65_536, 0 < passes <= 32,
    ensures out == parts + (passes - 1) * (parts - 1),
))]
pub(super) fn waiting_parts(parts: usize, passes: usize) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= (passes - 1) * (parts - 1) <= 31 * 65_535) by (nonlinear_arith)
            requires 0 < parts <= 65_536, 0 < passes <= 32;
    }
    parts + (passes - 1) * (parts - 1)
}
