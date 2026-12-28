//! Composition laws for the decisions used by the production callers.

use crate::{facts_step, overlay_step, page_step, revocation_step::news};
use crate::overlay_step::{Overlay, result_holds};
use vstd::prelude::*;

verus! {

/// A fresh receipt makes the next observation of the same row a replay.
/// A conflict never gets a receipt and remains a conflict on retry.
fn repeating_a_revocation_cannot_add_a_second_receipt(known: Option<bool>) {
    let first = news(known);
    proof {
        match known {
            None => {}
            Some(true) => {}
            Some(false) => {}
        }
    }
    assert(first is New <==> known is None);
    assert(first is Known <==> known == Some(true));
    assert(first is Conflicting <==> known == Some(false));
    let after = match known {
        None => Some(true),
        Some(same) => Some(same),
    };
    let again = news(after);
    assert(again is Known <==> !(first is Conflicting));
    assert(again is Conflicting <==> first is Conflicting);
    assert(!(again is New));
}

/// An intersection does not depend on the order of its operands.
proof fn an_intersection_ignores_the_order(one: bool, other: bool)
    ensures
        overlay_step::result_holds(overlay_step::Overlay::Intersection, one, other)
            == overlay_step::result_holds(overlay_step::Overlay::Intersection, other, one),
{
}

/// Union is commutative and idempotent.
proof fn union_ignores_order_and_repetition(a: bool, b: bool)
    ensures
        result_holds(Overlay::Union, a, b) == result_holds(Overlay::Union, b, a),
        result_holds(Overlay::Union, a, a) == a,
        result_holds(Overlay::Union, a, false) == a,
{
}

/// Exclusive membership partitions the union with its intersection.
/// The two differences here are predicates on one exact arrangement.
proof fn symmetric_difference_is_the_exclusive_part_of_union(a: bool, b: bool)
    ensures
        result_holds(Overlay::SymmetricDifference, a, b) == result_holds(Overlay::SymmetricDifference, b, a),
        !result_holds(Overlay::SymmetricDifference, a, a),
        result_holds(Overlay::SymmetricDifference, a, false) == a,
        result_holds(Overlay::SymmetricDifference, a, b) == result_holds(Overlay::Union,
            result_holds(Overlay::Difference, a, b), result_holds(Overlay::Difference, b, a)),
        result_holds(Overlay::SymmetricDifference, a, b) ==
            (result_holds(Overlay::Union, a, b) && !result_holds(Overlay::Intersection, a, b)),
{
}

/// What the first operand holds lies in the intersection or in the difference, and never in both.
proof fn the_two_overlays_part_the_first_operand(one: bool, other: bool)
    ensures
        one == (overlay_step::result_holds(overlay_step::Overlay::Intersection, one, other)
            || overlay_step::result_holds(overlay_step::Overlay::Difference, one, other)),
        !(overlay_step::result_holds(overlay_step::Overlay::Intersection, one, other)
            && overlay_step::result_holds(overlay_step::Overlay::Difference, one, other)),
{
}

/// A ring that parts two others parts them in either order.
proof fn a_ring_parts_two_in_either_order(holds: Seq<Vec<bool>>, i: int, j: int, k: int)
    ensures overlay_step::unparted(holds, i, j, k) == overlay_step::unparted(holds, j, i, k),
{
}

/// One text spells one key.
proof fn a_text_spells_one_key(text: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires facts_step::spells(text, one), facts_step::spells(text, other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(facts_step::pair_at(text, i) == Some(one[i]));
        assert(facts_step::pair_at(text, i) == Some(other[i]));
    }
    assert(one =~= other);
}

/// Charges that are added one after the other come to the same in each order, also where they stop at the most.
proof fn charges_ignore_their_order(one: int, other: int, third: int)
    requires 0 <= one, 0 <= other, 0 <= third,
    ensures
        page_step::capped(page_step::capped(one + other) + third) == page_step::capped(one + page_step::capped(other + third)),
{
}

}
