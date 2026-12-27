//! Composition laws for the decisions used by the six production callers.

use crate::{analytical_pool_step, apply_step, hll_step, publication_step, theta_step};
use vstd::prelude::*;

verus! {

/// Two jobs whose attempts have one id stand at one position.
proof fn an_attempt_id_names_one_position(one: u64, other: u64)
    requires one as u128 == other as u128,
    ensures
        one == other,
        publication_step::position_in(one as u128) == one,
{
}

/// The rows of two spans that follow each other are the rows of one span over both.
proof fn spans_that_meet_are_one(place: int, start: int, middle: int, end: int)
    requires start <= middle <= end,
    ensures
        apply_step::moved(place, start, middle).1 == apply_step::moved(place + (middle - start), middle, end).0,
        apply_step::moved(place + (middle - start), middle, end).1 == apply_step::moved(place, start, end).1,
{
}

/// One page more costs a column the bytes of one vector.
proof fn a_page_adds_one_vector(pages: int, each: int)
    requires 0 <= pages, 0 <= each,
    ensures apply_step::column_bytes(pages + 1, each) == apply_step::column_bytes(pages, each) + each,
{
    assert((pages + 1) * each == pages * each + each) by (nonlinear_arith);
}

/// A moment lies in one day only, so two dates that count one moment are equal.
proof fn a_moment_has_one_day(one: int, other: int, millis: int)
    requires theta_step::day_holds(one, millis), theta_step::day_holds(other, millis),
    ensures one == other,
{
}

/// A later moment never has an earlier day.
proof fn days_keep_the_order_of_moments(early: int, late: int, one: int, other: int)
    requires early <= late, theta_step::day_holds(one, early), theta_step::day_holds(other, late),
    ensures one <= other,
{
}

/// Whether two sides have one kind does not depend on which of them stands left.
proof fn one_kind_ignores_the_sides(left: bool, right: bool, same: bool, numbers: bool)
    ensures theta_step::one_kind(left, right, same, numbers) == theta_step::one_kind(right, left, same, numbers),
{
}

/// Each of the first `count` slices has a reader of its own.
proof fn a_round_gives_no_reader_two_slices(one: int, other: int, count: int)
    requires 0 <= one < count, 0 <= other < count,
        analytical_pool_step::turn(one, count) == analytical_pool_step::turn(other, count),
    ensures one == other,
{
    vstd::arithmetic::div_mod::lemma_small_mod(one as nat, count as nat);
    vstd::arithmetic::div_mod::lemma_small_mod(other as nat, count as nat);
}

/// A range that fits a batch still fits it when both are taken from a larger one.
proof fn a_range_in_a_batch_fits_a_larger_one(start: int, end: int, rows: int, more: int)
    requires hll_step::lie_within(start, end, rows), rows <= more,
    ensures hll_step::lie_within(start, end, more),
{
}

/// Sketches of one length have one number of registers, so their union pairs every register.
proof fn one_length_is_one_register_count(one: int, other: int)
    requires crate::value_hll_step::bytes_of(one) == crate::value_hll_step::bytes_of(other),
    ensures one == other,
{
}

}
