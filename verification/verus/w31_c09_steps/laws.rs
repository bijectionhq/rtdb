//! Composition laws for the decisions used by the three production callers.

use crate::{database_scope_w31_step, rows_w31_step};
use vstd::prelude::*;

verus! {

/// One acknowledgement never speaks for two segments.
proof fn an_acknowledgement_names_one_segment(same_database: bool, dropped: u128, one: u128, other: u128)
    requires
        database_scope_w31_step::acknowledged(same_database, dropped, one),
        database_scope_w31_step::acknowledged(same_database, dropped, other),
    ensures one == other,
{
}

/// A handle that moved to a pool of its domain is kept as it is when it is routed there again.
proof fn a_second_route_to_the_same_pool_moves_nothing(same_domain: bool)
    requires database_scope_w31_step::route(same_domain, false) is Moved,
    ensures database_scope_w31_step::route(same_domain, true) is Kept,
{
}



/// A version that a later generation of the table still takes was taken by every earlier one.
proof fn a_current_version_was_current_before(earlier: u64, generation: u64, written: Option<u64>)
    requires earlier <= generation, rows_w31_step::stands(generation, written) is Current,
    ensures rows_w31_step::stands(earlier, written) is Current,
{
}

/// An erase that lies after the head lies after every basis that the head reached.
proof fn an_erase_after_the_head_is_after_the_basis(at: Option<u64>, basis: u64, head: u64)
    requires basis <= head, rows_w31_step::later(at, head),
    ensures rows_w31_step::later(at, basis),
{
}

/// A wider window never lets a guard look back less far.
proof fn a_wider_window_reaches_as_far(one: u128, other: u128)
    requires one <= other,
    ensures 0 <= rows_w31_step::held_micros(one) <= rows_w31_step::held_micros(other) <= i64::MAX,
{
}

}
