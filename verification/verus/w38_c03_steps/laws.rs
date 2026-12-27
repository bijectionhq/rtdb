//! Composition laws for the decisions of a roster, an append, the SQL indexes of a transaction and an ancestry.

use crate::{ancestry_step, append_w38_step, roster_step, sql_indexes_step};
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

/// A declaration that nothing holds does not stand, and neither does one whose definition has changed.
proof fn only_the_same_definition_stands(same: Option<bool>)
    ensures
        !sql_indexes_step::stands(None),
        sql_indexes_step::stands(same) ==> same is Some && same->0,
{
}

/// The byte names what took a position, so no two takings give one value under the same key.
proof fn no_two_takings_share_a_byte(one: ancestry_step::Taken, other: ancestry_step::Taken)
    ensures ancestry_step::told(one) == ancestry_step::told(other) ==> one == other,
{
}

}
