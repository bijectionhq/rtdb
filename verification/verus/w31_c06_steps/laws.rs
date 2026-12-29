//! Join and total pages and writer checkpoint attempts.

use crate::{read_w31_step, writer_w31_step};
use vstd::prelude::*;

verus! {

fn only_moving_totals_keep_the_next_boundary(moving: bool, next: u64) {
    let boundary = read_w31_step::moving_boundary(moving, Some(next));
    assert((boundary == Some(next)) <==> moving);
    assert((boundary is None) <==> !moving);
}

/// A join goes on past a left fact exactly where the right side of that fact is complete.
proof fn a_join_passes_only_a_complete_fact(at: usize)
    requires at < usize::MAX,
    ensures
        read_w31_step::resumed_at(true, at) == at,
        read_w31_step::resumed_at(false, at) == at + 1,
{
}

/// A checkpoint that writes overtake again and again reaches every limit that it is held to.
proof fn an_overtaken_checkpoint_nears_its_limit(attempt: usize, limit: usize)
    requires attempt < limit,
    ensures
        writer_w31_step::counted(attempt) > attempt,
        limit - writer_w31_step::counted(attempt) < limit - attempt,
{
}

}
