//! Laws over the steps of six callers: what two decisions of one path say together.

use crate::{append_step, generator_step, hold_step, predicates_step};
use vstd::prelude::*;

verus! {

fn only_contention_retries<E>(contended: bool, refusal: E) {
    let failed = hold_step::restore_failure(contended, refusal);
    assert(failed is None <==> contended);
    assert(failed matches Some(reason) ==> reason == refusal);
}

fn a_writing_log_needs_lease_coverage(covered: bool) {
    let writing = hold_step::stream_settles(false, covered);
    let resting = hold_step::stream_settles(true, false);
    assert(writing == covered && resting);
}

/// Two puts of a shared row cost two copies on top of the original frame.
fn repeated_row_charge(
    prior: usize, primary: usize, second: usize, row: usize, per_op: u32, limit: u32,
) -> (out: Option<usize>)
    requires per_op < usize::MAX, limit < usize::MAX,
    ensures
        out is Some <==> (
            primary as int + row <= per_op && second as int + row <= per_op
            && prior as int + row + row <= limit
        ),
        out matches Some(total) ==> total as int == prior as int + row + row,
{
    match append_step::charge_row(prior, primary, row, per_op, limit) {
        None => None,
        Some(next) => append_step::charge_row(next, second, row, per_op, limit),
    }
}

/// On a formed request, separately funded recipe contents and append bytes partition the larger frame.
fn recipes_leave_all_framing(wire: usize, encoded: usize, recipes: usize, limit: usize) -> (out: Option<usize>)
    requires recipes <= encoded,
    ensures
        out is Some <==> recipes <= limit,
        out matches Some(bytes) ==> bytes as int + recipes == (if wire > encoded { wire } else { encoded }),
{
    if !append_step::operation_fits(recipes, limit) { return None; }
    Some(append_step::submission_bytes(wire, encoded, recipes))
}

/// Attempt framing and blinding are both included even when the charge saturates.
fn inline_attempt_is_covered(stable: usize) -> (total: usize)
    ensures
        total as int == append_step::charged(stable as int + 99),
        total >= stable,
{
    append_step::inline_bytes(stable)
}

proof fn a_chart_that_leads_there_leads_back(source: bool, target: bool)
    requires source != target,
    ensures
        generator_step::route(false, source, target) == Some(source),
        generator_step::route(false, target, source) == Some(target),
        generator_step::route(true, source, target) is None,
{
}

proof fn a_rounded_buffer_holds_the_side_it_was_built_for(outer: bool, inner: bool, asked_outer: bool)
    requires
        outer,
        inner,
    ensures
        generator_step::side_held(
            generator_step::kept(outer, true, asked_outer), generator_step::kept(inner, true, !asked_outer),
            if asked_outer { generator_step::Side::Outer } else { generator_step::Side::Inner },
        ),
        generator_step::side_held(false, false, generator_step::Side::Nearest),
        !(generator_step::kept(outer, true, asked_outer) && generator_step::kept(inner, true, !asked_outer)),
{
}

proof fn the_antimeridian_alone_is_no_band(equal: bool, from_west_end: bool, from_east_end: bool, to_west_end: bool)
    requires
        !equal,
        !(from_west_end && from_east_end),
        predicates_step::no_width(equal, from_east_end, to_west_end),
    ensures !predicates_step::turns_round(from_west_end, true),
{
}

proof fn a_place_is_its_own_whatever_its_longitude(polar: bool, whole_turn: bool)
    ensures
        predicates_step::one_place(true, true, polar, whole_turn),
        predicates_step::one_place(false, true, true, whole_turn),
        !predicates_step::one_place(false, false, polar, whole_turn),
{
}

proof fn sixteen_zero_bytes_name_no_event(bytes: Seq<u8>)
    requires forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0,
    ensures !append_step::named_event(bytes),
{
}

}
