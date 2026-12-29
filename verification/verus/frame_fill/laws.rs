//! The writes of a hash spill that holds too much end.

use crate::frame_fill::{held, Fill};
use vstd::prelude::*;

verus! {

pub proof fn one_part_changes_the_sum(parts: Seq<Fill>, part: int, fill: Fill)
    requires 0 <= part < parts.len(),
    ensures held(parts.update(part, fill)) == held(parts) - parts[part].bytes + fill.bytes,
    decreases parts.len(),
{
    reveal(held);
    let changed = parts.update(part, fill);
    if part == parts.len() - 1 {
        assert(changed.drop_last() =~= parts.drop_last());
        assert(changed.last() == fill);
    } else {
        one_part_changes_the_sum(parts.drop_last(), part, fill);
        assert(changed.drop_last() =~= parts.drop_last().update(part, fill));
        assert(changed.last() == parts.last());
    }
}

/// FRAME-FILL-1. A part that `overfull` names has bytes, so writing it leaves fewer in memory, and the writes end.
pub proof fn writing_ends(parts: Seq<Fill>, part: int)
    requires 0 <= part < parts.len(), parts[part].bytes > 0,
    ensures held(parts.update(part, Fill { rows: 0, bytes: 0 })) < held(parts),
{
    one_part_changes_the_sum(parts, part, Fill { rows: 0, bytes: 0 });
}

} // verus!
