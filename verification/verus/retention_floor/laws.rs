// What a projected restorable floor keeps (`rtdb_writer` `RetentionSnapshot::project`).
use crate::floor_step::{fence_stands, fenced, kept, lane, lowest, stands_over};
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

proof fn a_standing_birth_is_held(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= births.len(), stands_over(decided, births[j]),
    ensures lane(after, decided, births, n) is Some, lane(after, decided, births, n)->0 <= births[j],
    decreases n,
{
    if j < n - 1 {
        a_standing_birth_is_held(after, decided, births, n - 1, j);
    }
}

/// A database that decided nothing after a child's birth cut keeps that cut, so the next child of the split can fork it.
proof fn the_closing_cut_of_a_split_stays(
    readable: u64, holds: Seq<u64>, after: Option<u64>, decided: Option<u64>, births: Seq<u64>, j: int, h: int,
)
    requires
        0 <= j < births.len(),
        stands_over(decided, births[j]),
        0 <= h < holds.len(),
        Some(holds[h]) == lane(after, decided, births, births.len() as int),
    ensures kept(readable, holds, None) <= births[j],
{
    a_standing_birth_is_held(after, decided, births, births.len() as int, j);
    the_lowest_is_below_each(readable, holds, holds.len() as int, h);
}

/// Once the database decides after every birth cut, no child holds anything, however many are linked.
proof fn a_later_decision_ends_every_birth_hold(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int)
    requires 0 <= n <= births.len(), forall|j: int| 0 <= j < births.len() ==> !stands_over(decided, #[trigger] births[j]),
    ensures lane(after, decided, births, n) == after,
    decreases n,
{
    if n > 0 {
        a_later_decision_ends_every_birth_hold(after, decided, births, n - 1);
        assert(!stands_over(decided, births[n - 1]));
    }
}

proof fn the_lane_only_falls(after: Option<u64>, decided: Option<u64>, births: Seq<u64>, n: int)
    requires 0 <= n <= births.len(), after is Some,
    ensures lane(after, decided, births, n) is Some, lane(after, decided, births, n)->0 <= after->0,
    decreases n,
{
    if n > 0 {
        the_lane_only_falls(after, decided, births, n - 1);
    }
}

/// While a suspension stands and no ordered raise passed its fence, the floor stays at or below the fence.
proof fn the_fence_of_a_suspension_stays(
    readable: u64, holds: Seq<u64>, after: Option<u64>, decided: Option<u64>, births: Seq<u64>,
    fence: u64, raised: Option<u64>, h: int,
)
    requires
        fence_stands(fence, raised, false),
        0 <= h < holds.len(),
        Some(holds[h]) == lane(fenced(after, fence, raised, false), decided, births, births.len() as int),
    ensures kept(readable, holds, raised) <= fence,
{
    the_lane_only_falls(fenced(after, fence, raised, false), decided, births, births.len() as int);
    the_lowest_is_below_each(readable, holds, holds.len() as int, h);
}

/// The fence delays no ordered destruction: once the owner raised the floor past it, it holds nothing.
proof fn an_ordered_raise_ends_the_hold_of_a_fence(after: Option<u64>, fence: u64, raised: u64, retired: bool)
    requires raised > fence,
    ensures fenced(after, fence, Some(raised), retired) == after,
{
}

/// The floor never falls below a raise.
proof fn a_raise_stands(readable: u64, holds: Seq<u64>, raised: u64)
    ensures kept(readable, holds, Some(raised)) >= raised,
{
}

}
