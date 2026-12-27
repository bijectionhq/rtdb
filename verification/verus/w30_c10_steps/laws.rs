//! Composition laws for the decisions used by the production callers.

use vstd::prelude::*;

verus! {

/// A page never holds more credits than the sweeps of one eviction spend.
proof fn no_page_outlives_the_sweeps(freq: u8)
    ensures pool_step::credit(freq) <= 3,
{
}

/// Small always has a frame, and Main never takes the whole pool.
proof fn small_has_a_frame_of_every_pool(capacity: usize)
    requires 0 < capacity,
    ensures 1 <= pool_step::small_share(capacity) <= capacity,
{
}

/// The ghost ring wraps after its last slot, and no slot lies outside it.
proof fn the_ghost_ring_comes_round(at: usize, len: usize)
    requires at < len,
    ensures
        pool_step::slot_after(at, len) < len,
        at + 1 == len ==> pool_step::slot_after(at, len) == 0,
{
}




/// A segment whose records are all live has no stale byte once it is read through.
proof fn a_live_segment_gives_nothing_back(offset: u64, len: u64)
    requires offset <= len,
    ensures gc_step::live_through(offset, offset, len) == len,
{
}

/// The live bytes never pass what was read, so what is stale is never negative.
proof fn live_bytes_stay_within_what_was_read(live: u64, offset: u64, end: u64)
    requires live <= offset, offset <= end,
    ensures 0 <= gc_step::live_through(live, offset, end) <= end,
{
}

}
