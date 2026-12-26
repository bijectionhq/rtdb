//! Composition laws for witness replay, sealed points, record tags and maintenance replies.

use crate::{commitment_step, failure_step, jobs_step, sealed_frame_step, signed_time_step, time_step};
use vstd::prelude::*;

verus! {

proof fn split_frontier_round_trip(frontier: u64, through: u64)
    ensures
        jobs_step::decoded(jobs_step::encoded(frontier, through), through) == frontier,
        (jobs_step::encoded(frontier, through) is None) <==> (frontier == through),
{}

proof fn surviving_commit(at: u64, commit: u64, head: u64)
    requires sealed_frame_step::covers(at, commit), signed_time_step::survives(commit, head),
    ensures signed_time_step::survives(at, head),
{}

proof fn invalid_byte_excludes_label(bytes: Seq<u8>, i: int)
    requires 0 <= i < bytes.len(), !failure_step::allowed(bytes[i]),
    ensures !failure_step::label(bytes),
{}

proof fn exact_tag_implies_family(bytes: Seq<u8>, tag: Seq<u8>)
    requires
        tag.len() > 0,
        commitment_step::fits(bytes.len() as int, tag.len() as int, tag.len() as int),
        commitment_step::agrees(bytes, tag, tag.len() as int),
    ensures
        commitment_step::fits(bytes.len() as int, tag.len() as int, tag.len() - 1),
        commitment_step::agrees(bytes, tag, tag.len() - 1),
{}

fn persisted_witness_agrees(lower: i64, upper: i64, position: u64, head: u64) {
    let ordered = time_step::interval_ordered(lower, upper);
    let valid = signed_time_step::persisted_interval(lower, upper);
    assert(ordered == valid);
    if valid {
        let wire = signed_time_step::wire_bounds(lower, Some(upper));
        assert(wire == Some((lower, upper)));
        let late = time_step::past_limit(lower, upper, 0);
        assert(!late);
    }
    let kept = signed_time_step::keep_at_head(position, head);
    let covered = sealed_frame_step::commit_covers(position, head);
    assert(kept == covered);
}

fn proof_and_tag_bounds(count: usize, bytes: &[u8], tag: &[u8]) {
    if let Some(depth) = sealed_frame_step::wire_depth(count) {
        let permitted = sealed_frame_step::depth_allowed(depth);
        let width = sealed_frame_step::hash_bytes(depth);
        assert(permitted && width == count * 32);
    }
    if tag.len() > 0 {
        let rep = commitment_step::representation(bytes, tag);
        let family = commitment_step::record_family(bytes, tag);
        if let commitment_step::Representation::Opened = rep {
            proof { exact_tag_implies_family(bytes@, tag@); }
            assert(family);
        }
    }
}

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
