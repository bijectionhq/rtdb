//! Composition laws for witness replay, sealed points and maintenance replies.

use crate::{failure_step, jobs_step};
use vstd::prelude::*;

verus! {

proof fn split_frontier_round_trip(frontier: u64, through: u64)
    ensures
        jobs_step::decoded(jobs_step::encoded(frontier, through), through) == frontier,
        (jobs_step::encoded(frontier, through) is None) <==> (frontier == through),
{}

proof fn invalid_byte_excludes_label(bytes: Seq<u8>, i: int)
    requires 0 <= i < bytes.len(), !failure_step::allowed(bytes[i]),
    ensures !failure_step::label(bytes),
{}

fn job_reply_coordinates(frontier: u64, through: u64, table: bool, named: usize) {
    let wire = jobs_step::write_frontier(frontier, through);
    let restored = jobs_step::read_frontier(wire, through);
    proof { split_frontier_round_trip(frontier, through); }
    assert(restored == frontier);
    let scope = jobs_step::reply_scope(false, table);
    let accepted = jobs_step::successor_matches(scope, true, true, true);
    let specific = failure_step::specific_refusal(named, false);
    let all = jobs_step::refuse_inputs(named, !accepted);
    assert(!accepted && all == !specific);
}

}
