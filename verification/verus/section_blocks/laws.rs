use crate::blocks::{block_of, clip_first, clip_past, shown};
use vstd::prelude::*;

verus! {

/// What the entries at `lo..hi` add up to, where `value` is what each one adds.
pub open spec fn sum(value: spec_fn(int) -> int, lo: int, hi: int) -> int
    decreases hi - lo,
{
    if hi <= lo { 0 } else { sum(value, lo, hi - 1) + value(hi - 1) }
}

/// What the clips of the blocks `from..to` add up to.
pub open spec fn block_sum(value: spec_fn(int) -> int, first: int, past: int, from: int, to: int) -> int
    decreases to - from,
{
    if to <= from {
        0
    } else {
        block_sum(value, first, past, from, to - 1) + sum(value, clip_first(to - 1, first), clip_past(to - 1, past))
    }
}

proof fn sums_join(value: spec_fn(int) -> int, lo: int, mid: int, hi: int)
    requires lo <= mid <= hi,
    ensures sum(value, lo, mid) + sum(value, mid, hi) == sum(value, lo, hi),
    decreases hi - mid,
{
    if mid < hi { sums_join(value, lo, mid, hi - 1); }
}

proof fn blocks_so_far(value: spec_fn(int) -> int, first: int, past: int, to: int)
    requires 0 <= first < past, block_of(first) < to <= block_of(past - 1) + 1,
    ensures block_sum(value, first, past, block_of(first), to) == sum(value, first, clip_past(to - 1, past)),
    decreases to,
{
    let from = block_of(first);
    if to - 1 == from {
        assert(block_sum(value, first, past, from, from) == 0);
        assert(clip_first(from, first) == first);
    } else {
        blocks_so_far(value, first, past, to - 1);
        assert(clip_past(to - 2, past) == (to - 1) * 128);
        assert(clip_first(to - 1, first) == (to - 1) * 128);
        sums_join(value, first, (to - 1) * 128, clip_past(to - 1, past));
    }
}

// LAW SECTION-BLOCKS-1. Adding a range block by block counts each of its entries once: the clips of its blocks add up to
// the range. A whole clip may take the block's stored sum, because it holds every entry of the block.
pub(crate) proof fn the_blocks_add_up_to_the_range(value: spec_fn(int) -> int, first: int, past: int)
    requires 0 <= first < past,
    ensures block_sum(value, first, past, block_of(first), block_of(past - 1) + 1) == sum(value, first, past),
{
    let to = block_of(past - 1) + 1;
    blocks_so_far(value, first, past, to);
    assert(clip_past(to - 1, past) == past);
}

// LAW SECTION-BLOCKS-2. A block may be skipped by its bounds. Where they show nothing, no slice inside them that expires
// no later is shown.
pub(crate) proof fn a_skipped_block_shows_nothing(
    from: int, to: int, expiry: int, block_from: int, block_to: int, last_expiry: int, window_from: int, window_to: int, now: int,
)
    requires block_from <= from, to <= block_to, expiry <= last_expiry,
    ensures shown(from, to, window_from, window_to, now, expiry) > 0
        ==> shown(block_from, block_to, window_from, window_to, now, last_expiry) > 0,
{}

}
