//! Composition laws for exact values, recorded positions and bounded charges.

use crate::{admission_step, answer_charge_step, exact_step, number_step, split_history_step, text_room_step};
use vstd::prelude::*;

verus! {

/// Both representations cancel the same power of two for a subnormal.
proof fn subnormal_scale_agrees(trailing: u8)
    ensures
        number_step::fractional(trailing as u64),
        number_step::exponent(trailing as u64) == -exact_step::binary_shift(0, trailing),
{
}

/// At the first normal exponent, the hidden bit changes but the shift does not.
proof fn normal_boundary_preserves_shift(trailing: u8)
    ensures exact_step::binary_shift(1, trailing) == exact_step::binary_shift(0, trailing),
{
}

proof fn another_epoch_cannot_reuse_a_position(a: (u64, u64), b: (u64, u64), stream: bool)
    requires a.0 != b.0,
    ensures !admission_step::identical(admission_step::clock_agrees(a, b), stream),
{
}

/// A pair of fixed-width decimal fields names only one position.
proof fn incident_suffix_is_unique(high: u64, low: u64, other_high: u64, other_low: u64)
    requires
        low < 10000000000, other_low < 10000000000,
        split_history_step::encoded(high, low) == split_history_step::encoded(other_high, other_low),
    ensures high == other_high, low == other_low,
{
}

proof fn a_matching_position_cannot_cross_logs(a: (u128, u128), b: (u128, u128), pos: u64)
    ensures split_history_step::at_position(split_history_step::same_log(a, b), pos, pos) == (a == b),
{
}

proof fn largest_reports_either_excess(left: usize, right: usize, room: usize)
    ensures text_room_step::over(text_room_step::larger(left, right), room)
        == (text_room_step::over(left, room) || text_room_step::over(right, room)),
{
}

/// Overflow of a logical charge also fills a saturated record estimate.
proof fn refused_charge_fills_record(inline: usize, heap: usize, room: usize)
    requires answer_charge_step::bounded(inline + heap) is None, room < usize::MAX,
    ensures text_room_step::over(text_room_step::cap(inline + heap), room),
{
}

proof fn section_cost_is_exact(resume: bool)
    ensures answer_charge_step::bounded(answer_charge_step::section_cost(resume))
        == Some(if resume { 256u64 } else { 0u64 }),
{
}

}
