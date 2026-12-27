//! Composition laws for the pages of closed dependencies, the refused history floors and the lost pages.

use crate::history_step;
use vstd::prelude::*;

verus! {


/// The floor that a refusal reports does not depend on the order in which the tables are asked.
proof fn the_reported_floor_ignores_the_order_of_tables(held: Option<u64>, one: u64, one_refused: bool, other: u64, other_refused: bool)
    ensures
        history_step::greatest(history_step::greatest(held, one_refused, one), other_refused, other)
            == history_step::greatest(history_step::greatest(held, other_refused, other), one_refused, one),
{
}

/// A read that one table refused stays refused, whatever the later tables say.
proof fn no_refusal_is_forgotten(held: Option<u64>, refused: bool, floor: u64)
    requires held is Some,
    ensures history_step::greatest(held, refused, floor) is Some,
{
}

/// A read that no table refuses reports no floor.
proof fn no_floor_refuses_without_a_table(floor: u64)
    ensures history_step::greatest(None, false, floor) is None,
{
}


}
