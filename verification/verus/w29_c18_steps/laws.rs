//! Spatial operands, measured sums, lowered session writes, pool pressure and point reads.

use crate::{evaluation_w29_step, lower_step, measure_w29_step, point_read_step, pressure_w29_step};
use vstd::prelude::*;

verus! {

/// The operand that contains the other keeps its box always, and the contained one only in a pair of boxes.
/// So both keep theirs exactly where both are boxes.
proof fn a_containment_is_exact_on_both_sides_only_in_a_pair(pair: bool)
    ensures
        evaluation_w29_step::keeps_box(true, pair, false) && evaluation_w29_step::keeps_box(false, pair, true) <==> pair,
{
}

/// The boundary and the direct sum take the exact planar area of the same frames.
proof fn both_sums_are_exact_on_the_same_frames(cartesian: bool, along_meridians: bool)
    ensures
        measure_w29_step::direct_rule(true, cartesian) == measure_w29_step::DirectSum::ExactArea
            <==> measure_w29_step::piece_rule(cartesian, along_meridians) == measure_w29_step::PieceArea::Exact,
{
}

/// Two bounds that lower to the same thing were the same bound.
proof fn lowering_keeps_bounds_apart(one: i64, other: i64, resolved_at: i64)
    requires lower_step::literal(one, resolved_at) == lower_step::literal(other, resolved_at),
    ensures one == other,
{
}

/// A view that shows every axis still does so with better evidence, and a stale one shows none whatever it covers.
proof fn better_evidence_shows_no_less(fresh: bool, complete: bool)
    ensures
        pressure_w29_step::sight_of(fresh, complete) == pressure_w29_step::Sight::Every <==> fresh && complete,
        pressure_w29_step::sight_of(false, complete) == pressure_w29_step::Sight::Nothing,
{
}

/// Two writes of one version stand together only if one source ordered them, so their ordinals differ.
proof fn writes_that_agree_have_one_source(same_log: bool, same_source: bool, same_ordinal: bool)
    requires
        !point_read_step::contradict(point_read_step::Origins::Apart { same_log, same_source, same_ordinal }),
    ensures same_log, same_source, !same_ordinal,
{
}

} // verus!
