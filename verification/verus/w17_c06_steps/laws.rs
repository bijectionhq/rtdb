//! Composition laws for the decisions used by the production callers.

use crate::{hash_spill_step, intake_step::nonempty_window_spec, numeric_step, retained_step, staging_step, subquery_step};
use vstd::prelude::*;

verus! {

/// A cast to a wider integer type never refuses what a narrower one holds.
proof fn a_wider_integer_holds_what_a_narrower_one_does(value: int)
    ensures
        numeric_step::holds(numeric_step::Held::Byte, value) ==> numeric_step::holds(numeric_step::Held::Short, value),
        numeric_step::holds(numeric_step::Held::Short, value) ==> numeric_step::holds(numeric_step::Held::Int, value),
        numeric_step::holds(numeric_step::Held::Int, value) ==> numeric_step::holds(numeric_step::Held::Long, value),
{
}

/// The byte that gives a number its size is a digit, and never the mark that ends the search for one.
proof fn the_digit_of_a_size_is_no_exponent(byte: u8)
    requires numeric_step::digit_from(byte, 49),
    ensures numeric_step::digit_from(byte, 48), !numeric_step::marks_exponent(byte),
{
}

/// An infinity that was written as one, and a zero that was written as one, are not lost.
proof fn a_number_that_was_meant_is_not_lost(infinite: bool, zero: bool)
    ensures !numeric_step::lost(infinite, false, zero, false),
{
}

/// A sum that is capped at each step is the capped sum, so the order of the charges does not matter.
proof fn a_capped_sum_forgets_its_steps(held: int, more: int, last: int)
    requires 0 <= held, 0 <= more, 0 <= last,
    ensures
        hash_spill_step::capped(hash_spill_step::capped(held + more) + last) == hash_spill_step::capped(held + more + last),
        hash_spill_step::capped(held) <= hash_spill_step::capped(held + more),
{
}

/// Once an input leaves memory, a greater estimate and more pages do not bring it back.
proof fn an_input_that_leaves_memory_stays_out(estimate: int, more: int, limit: int, pages: int, rows: int)
    requires 0 <= more, 0 <= pages, hash_spill_step::leaves(estimate, limit, pages, rows),
    ensures hash_spill_step::leaves(estimate + more, limit, pages + 1, rows),
{
}

/// The receipt that an ending records is one that decodes, exactly where its cut lies before the release.
proof fn a_recorded_ending_stands(ending: staging_step::Ending, position: u64)
    ensures
        ending matches staging_step::Ending::Restored(at) ==>
            staging_step::stands(staging_step::cause_of(ending), Some(at), position) == (at < position),
        !(ending is Restored) ==> staging_step::stands(staging_step::cause_of(ending), None, position),
{
}

/// A receipt with a cut never stands where the same cause stands without one.
proof fn a_cause_takes_a_cut_always_or_never(cause: staging_step::Cause, at: u64, position: u64)
    ensures !(staging_step::stands(cause, Some(at), position) && staging_step::stands(cause, None, position)),
{
}

/// A loss that the cut does not declare refuses the birth, whatever the birth states.
proof fn an_undeclared_loss_refuses_the_path(found: int, stated: bool)
    requires found != 0,
    ensures !retained_step::path_stands(retained_step::Losses::Undeclared, found, stated),
{
}

/// A call without a clause of a function stays a constructor of rows only if nothing changes how its arguments are read.
proof fn one_clause_is_enough_to_refuse_a_row(clauses: subquery_step::Clauses)
    ensures
        subquery_step::as_function(subquery_step::Clauses { over: true, ..clauses }),
        subquery_step::on_arguments(subquery_step::Clauses { distinct: true, ..clauses }),
{
}

/// Normalizing a window twice preserves its capacity and increasing the request never shrinks it.
proof fn a_deeper_log_never_has_fewer_batches(asked: usize, larger: usize)
    requires asked <= larger,
    ensures
        nonempty_window_spec(nonempty_window_spec(asked)) == nonempty_window_spec(asked),
        1 <= nonempty_window_spec(asked) <= nonempty_window_spec(larger),
{
}

/// Dispatch into a free slot keeps the capped charge within the full window's charge.
proof fn the_batches_in_flight_stay_under_the_deepest_charge(in_flight: usize, slots: usize, each: int)
    requires in_flight < nonempty_window_spec(slots), 0 <= each,
    ensures hash_spill_step::capped((in_flight + 1) * each) <= hash_spill_step::capped(nonempty_window_spec(slots) * each),
{
    let depth = nonempty_window_spec(slots) as int;
    assert((in_flight + 1) * each <= depth * each) by (nonlinear_arith)
        requires in_flight + 1 <= depth, 0 <= each;
}

}
