//! Composition laws for compaction, rebuilt files, definition lookup and product pages.

use crate::time::EventOp;
use crate::{cohort_step, cross_step, definition_step, merge_step, resolution_step};
use vstd::prelude::*;

verus! {

proof fn an_erase_needs_resolution_and_hides_later_visits(empty: bool, at: i64, other: bool)
    ensures
        merge_step::exceptional(EventOp::Erase, empty, at),
        cohort_step::route(resolution_step::latched(false, true), other) is Behind,
{
}

proof fn an_erased_entity_never_restarts(held: resolution_step::Cohort, at: i64)
    requires held.erased,
    ensures
        !merge_step::restart(held, at),
        !resolution_step::evidence(held.erased, true, 1).1,
        resolution_step::evidence(held.erased, false, 1).2 == 0,
{
}

/// An owed row still needs an erase witness after extending the cut if the file lacks it.
fn a_claim_survives_a_later_cut<F: FnOnce() -> bool>(at: u64, first: u64, later: u64, lookup: F)
    requires at <= first, first <= later, call_requires(lookup, ()),
{
    let file = crate::rewritten_step::asks_file(at <= later, lookup);
    let asks = crate::rewritten_step::asks_mask(file);
    assert(file is Some);
    assert(call_ensures(lookup, (), !asks));
}

/// The coverage walk normalizes an absent position to zero, including at a zero cut.
fn an_unpositioned_row_is_claimed_at_every_cut<F: FnOnce() -> bool>(cut: u64, lookup: F)
    requires call_requires(lookup, ()),
{
    let at = 0u64;
    let file = crate::rewritten_step::asks_file(at <= cut, lookup);
    let row = crate::rewritten_step::counted_at(at, file, false);
    assert(file is Some && row.0 == 0);
    assert(call_ensures(lookup, (), row.1));
}

/// Once a lookup has reached its first match, extending the search bound preserves its witness.
proof fn a_first_match_survives_more_partitions<F: Fn(usize) -> Option<u32>>(
    lookup: F, count: usize, more: usize, index: usize, value: u32,
)
    requires definition_step::first(lookup, count, index, value), count <= more,
    ensures definition_step::first(lookup, more, index, value),
        definition_step::missed(lookup, index),
{
}

proof fn a_populated_product_has_a_right_witness_and_a_common_stride(right: usize)
    requires right > 0,
    ensures
        cross_step::witnessed(Some(right > 0)),
        cross_step::left_major(right) == (cross_step::Expansion::Each(right), cross_step::Expansion::Page(right)),
{
}

}
