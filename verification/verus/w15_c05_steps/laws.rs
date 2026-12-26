//! Composition laws for the decisions used by the six production callers.

use crate::{census_step, replaced_step, segment_step, transact_step, vector_step, window_step};
use replaced_step::DecisionForm;
use vstd::prelude::*;

verus! {

/// The count after a restore leaves out the restore itself, unless no later position exists.
proof fn a_count_goes_on_after_its_restore(restored: u64)
    ensures
        0 < restored < u64::MAX ==> window_step::resumed(restored) > restored,
        window_step::resumed(0) == 0,
{
}

/// The order in which sizes are added does not change their capped total.
proof fn capped_totals_ignore_the_order(one: int, two: int, three: int)
    requires 0 <= one, 0 <= two, 0 <= three,
    ensures
        transact_step::capped(transact_step::capped(one + two) + three)
            == transact_step::capped(one + transact_step::capped(two + three)),
{
}

/// No two gaps after one number state the same number, so an index has one wire form.
proof fn a_gap_states_one_number(previous: Option<u64>, one: u64, other: u64)
    requires segment_step::after(previous, one) == segment_step::after(previous, other),
    ensures one == other,
{
}

/// What a gap states comes after what stood before it.
proof fn stated_numbers_ascend(held: u64, gap: u64)
    ensures segment_step::after(Some(held), gap) > held,
{
}

/// No object space comes after itself, so none is stated twice in a row.
proof fn no_space_follows_itself(space: Seq<u8>)
    ensures !segment_step::ascending(space, space),
{
}

/// The number and the length of a decision tell every two of them apart.
proof fn a_decision_has_one_wire_form(one: DecisionForm, other: DecisionForm)
    requires replaced_step::tag_of(one) == replaced_step::tag_of(other),
    ensures one == other, replaced_step::fields_of(one) + replaced_step::tag_of(one) == 3,
{
}

/// The last end over two losses does not depend on which of them was told first.
proof fn the_last_end_ignores_the_order(held: Option<i64>, one: i64, other: i64)
    ensures
        replaced_step::later_of(Some(replaced_step::later_of(held, one)), other)
            == replaced_step::later_of(Some(replaced_step::later_of(held, other)), one),
{
}

/// A take that accepts two members in a row accepts neither again after them.
proof fn a_take_never_goes_back(first: u128, second: u128)
    requires census_step::follows(Some(first), second),
    ensures !census_step::follows(Some(second), first), !census_step::follows(Some(second), second),
{
}

/// A width that no column stores has no coefficient, and each stored one is an eighth of its bits.
proof fn a_coefficient_fills_its_bits(bits: u16)
    ensures
        vector_step::coefficient_width(bits) != 0 ==> vector_step::coefficient_width(bits) * 8 == bits,
{
}

}
