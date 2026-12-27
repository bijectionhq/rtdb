//! Composition of the production decisions at their boundary cases.

use crate::{family_points_step, ledger_step, loss_step, scalar_step, scan_step, source_step};
use vstd::prelude::*;

verus! {

proof fn retaining_a_page_cannot_make_an_overfull_cache_fit(held: usize, added: usize, limit: usize)
    requires !source_step::fits(held as int, limit),
    ensures !source_step::fits(source_step::charged(held, added), limit),
{
}

proof fn a_subpath_stays_inside_the_page(id: u128, lo: u128, hi: u128, outer_lo: u128, outer_hi: u128)
    requires source_step::on_branch(id, lo, hi), outer_lo <= lo, hi <= outer_hi,
    ensures source_step::on_branch(id, outer_lo, outer_hi),
{
}

proof fn a_second_projection_replaces_the_first(at: u64, first: u64, second: u64)
    ensures ledger_step::visible(ledger_step::visible(at, Some(first)), Some(second))
        == ledger_step::visible(at, Some(second)),
{
}

proof fn refusal_evidence_and_outcome_agree(decision: Result<bool, u64>)
    ensures (ledger_step::code(decision) is Some) <==>
        (ledger_step::label(decision, 1, 2, 3) == 3),
{
}

proof fn missing_custody_is_distinct_from_explicit_zero(confirmed: bool)
    ensures
        loss_step::suffix(confirmed, None).1 == loss_step::suffix(confirmed, Some(0)).1,
        loss_step::suffix(confirmed, None).0[1] != loss_step::suffix(confirmed, Some(0)).0[1],
{
}

proof fn a_whole_unlisted_point_contributes_its_root(root: u64, whole: bool)
    ensures family_points_step::added(family_points_step::retained((root, false), whole))
        == family_points_step::retained(root, whole),
{
}

proof fn a_present_object_cannot_be_lost_to_missing_error_handling(root: u64, missing: bool)
    ensures family_points_step::fetched::<u64, u64>(Ok(root), missing)
        == Ok(family_points_step::retained(root, true)),
{
}

proof fn a_page_stays_within_the_inclusive_end(start: u64, end: u64, from: u64, count: usize, cap: usize)
    requires scan_step::request(start, end, from, count, cap),
    ensures from + count - 1 <= end, count <= cap, count < cap ==> from + count - 1 == end,
{
}

proof fn the_last_position_is_a_singleton(start: u64, cap: usize)
    requires cap > 0,
    ensures scan_step::request(start, u64::MAX, u64::MAX, 1, cap),
{
}

proof fn a_millisecond_is_already_whole_at_microsecond_precision(value: i32)
    ensures scalar_step::truncated(scalar_step::ticks(value as int, 1_000_000))
        == scalar_step::ticks(value as int, 1_000_000),
{
    let nanos = (value as int) * 1_000_000;
    assert(if nanos < 0 { -((-nanos) / 1000 * 1000) } else { nanos / 1000 * 1000 } == nanos)
        by (nonlinear_arith)
        requires nanos == (value as int) * 1_000_000;
}

proof fn an_unsupported_bound_takes_precedence_over_a_null()
    ensures scalar_step::paired(None, Some(None)) == None, scalar_step::paired(Some(None), None) == None,
{
}

}
