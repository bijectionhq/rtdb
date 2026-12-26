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
