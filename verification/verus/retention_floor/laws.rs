// What a projected restorable floor keeps (`rtdb_writer` `RetentionSnapshot::project`).
use crate::floor_step::{kept, lowest};
use vstd::prelude::*;

verus! {

proof fn the_lowest_is_below_each(readable: u64, holds: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= holds.len(),
    ensures lowest(readable, holds, n) <= holds[j], lowest(readable, holds, n) <= readable,
    decreases n,
{
    if j < n - 1 {
        the_lowest_is_below_each(readable, holds, n - 1, j);
    } else if n > 1 {
        the_lowest_is_below_each(readable, holds, n - 1, 0);
    } else {
        reveal_with_fuel(lowest, 2);
    }
}

/// Only the owner's own raise takes away history that a hold still reads.
proof fn only_a_raise_passes_a_hold(readable: u64, holds: Seq<u64>, raised: Option<u64>, j: int)
    requires 0 <= j < holds.len(), kept(readable, holds, raised) > holds[j],
    ensures raised == Some(kept(readable, holds, raised)),
{
    the_lowest_is_below_each(readable, holds, holds.len() as int, j);
}

/// The floor never falls below a raise.
proof fn a_raise_stands(readable: u64, holds: Seq<u64>, raised: u64)
    ensures kept(readable, holds, Some(raised)) >= raised,
{
}

}
