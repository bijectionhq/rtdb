//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;
use crate::{array_step, operator_step, physical_step, score_step};

verus! {

fn replay_cannot_evaluate_a_temporal_bound(stored: bool, plain: bool, predicates: usize, valid: bool, system: bool) {
    let eligible = physical_step::scan_candidate(stored, plain, predicates);
    let source = if eligible {
        physical_step::ReplaySource::CandidateScan { valid_literal: valid, system_literal: system }
    } else {
        physical_step::ReplaySource::Other
    };
    let answer = physical_step::reread::<usize>(source);
    assert(answer == physical_step::Replay::Answer(stored && plain && predicates == 0 && valid && system));
}

/// The server never makes an empty queue and never opens a connection that can call nothing.
proof fn an_admitted_operator_can_be_served()
    ensures operator_step::waiting() > 0, operator_step::open_calls() > 0,
{
}

/// A reader may limit a prefix again and in any order.
proof fn a_prefix_of_a_prefix_is_a_prefix(one: int, other: int, len: int)
    ensures
        array_step::shorter(one, array_step::shorter(other, len)) == array_step::shorter(array_step::shorter(one, other), len),
        array_step::shorter(one, len) <= len,
{
}

/// An index that lies in some array is never taken for one that lies in none.
proof fn an_index_within_an_array_names_a_place(index: int, len: usize)
    requires 0 <= index < len,
    ensures array_step::is_place(index),
{
}




/// Sharing a scorer never costs more than binding it, also where a length does not hold the sum.
proof fn a_shared_scorer_costs_no_more_than_a_new_one(probe: nat)
    ensures
        score_step::within_length(score_step::entry_size(probe as int))
            <= score_step::within_length(score_step::scorer_size(probe as int)),
{
}

/// A longer query never reserves less.
proof fn a_longer_probe_reserves_no_less(probe: int, longer: int)
    requires probe <= longer,
    ensures
        score_step::within_length(score_step::scorer_size(probe)) <= score_step::within_length(score_step::scorer_size(longer)),
{
}

}
