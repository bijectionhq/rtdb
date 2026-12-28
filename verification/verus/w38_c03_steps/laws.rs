//! Omitted pool roster entries and erases in an append.

use crate::{append_w38_step, roster_step};
use vstd::prelude::*;

verus! {

/// A listing that leaves a pool out again never loses it again: the first one left no live row.
proof fn a_pool_is_lost_once(live: bool)
    ensures
        roster_step::missed(false, live) != roster_step::Absence::Listed,
        roster_step::missed(false, false) == roster_step::Absence::Kept,
{
}

/// The order in which two erases are counted does not matter, also where a sum stops at its greatest number.
proof fn erases_add_up_in_any_order(held: (usize, usize), one: usize, other: usize)
    ensures ({
        let first = append_w38_step::drawn(held, one);
        let second = append_w38_step::drawn(held, other);
        append_w38_step::drawn((first.0 as usize, first.1 as usize), other)
            == append_w38_step::drawn((second.0 as usize, second.1 as usize), one)
    }),
{
}

/// Erases that are past the bytes of their piece stay past them, whatever is added.
proof fn no_erase_makes_room(held: (usize, usize), bytes: usize, limit: usize)
    requires limit < held.1,
    ensures limit < append_w38_step::drawn(held, bytes).1,
{
}

}
