//! Laws that hold between the decisions of the four modules.

use crate::lineage_w29_step::ChangeEnd;
use crate::{judge_w29_step, lineage_w29_step, query_w29_step};
use vstd::prelude::*;

verus! {




/// A larger limit on keys refuses no place that a smaller one admits.
proof fn a_place_that_fits_still_fits_a_larger_limit(bytes: usize, less: usize, more: usize)
    requires
        less <= more,
        judge_w29_step::fitting(bytes, less),
    ensures judge_w29_step::fitting(bytes, more),
{
}

/// The operations that a receipt can name have no gap.
proof fn every_operation_before_a_nameable_one_is_nameable(before: usize, ordinal: usize)
    requires
        before <= ordinal,
        judge_w29_step::nameable(ordinal),
    ensures judge_w29_step::nameable(before),
{
}

/// What was linked is there to be unlinked, until the child is spent.
proof fn a_linked_child_can_be_unlinked(same_parent: bool, joins: bool)
    requires lineage_w29_step::joining(same_parent, joins),
    ensures
        lineage_w29_step::unlinking(false, same_parent),
        !lineage_w29_step::unlinking(true, same_parent),
{
}

/// A link and an unlink part only where the edit was withdrawn, and neither is then answered as applied.
proof fn a_link_and_an_unlink_part_only_when_withdrawn(applied: bool, withdrawn: bool)
    ensures
        lineage_w29_step::ended(true, applied, withdrawn) != lineage_w29_step::ended(false, applied, withdrawn)
            <==> withdrawn && !applied,
        lineage_w29_step::ended(true, applied, withdrawn) is Applied <==> applied,
        lineage_w29_step::ended(false, applied, withdrawn) is Applied <==> applied,
        lineage_w29_step::ended(false, false, true) == ChangeEnd::Held,
{
}

/// An exact replica refuses the proofs that a primary would refuse, and no others.
proof fn a_query_is_refused_a_proof_exactly_when_it_asks_for_one(clear_input: bool, artefacts: bool, ivf: bool)
    ensures query_w29_step::first_refusal(clear_input, artefacts, ivf) is Some
        <==> query_w29_step::asks(clear_input, artefacts, ivf),
{
}

}
