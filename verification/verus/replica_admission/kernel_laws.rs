use crate::{
    kernel::{TermPosition, TermRecord, confirm_barrier, initial_fence},
    term_types::{Term, TermSequence},
};
use vstd::prelude::*;

verus! {

pub fn any_barrier_is_inert(observed: i64) {
    let mut fence = initial_fence();
    let result = fence.admit(TermRecord::Barrier { term: Term(observed) });
    assert(result matches Ok(info) && info.verdict is Discarded);
    assert(fence.observed_highest() == 0 && fence.observed_position() is Voided);
}

pub fn claim_advances_the_fence(epoch: i64)
    requires epoch > 0,
{
    let mut fence = initial_fence();
    let claimed = fence.admit(TermRecord::Claim { term: Term(epoch) });
    assert(claimed matches Ok(info) && info.verdict is Apply);
    assert(fence.observed_position() == TermPosition::Expecting(TermSequence(1)));
    assert(fence.observed_highest() == epoch);
}

pub fn readback_confirms_only_the_assigned_barrier(
    append_at: u64, read_at: u64, exact_frame: bool,
) {
    let covered = confirm_barrier(append_at, read_at, exact_frame);
    assert(covered is Some ==> append_at > 0 && append_at == read_at && exact_frame);
}

pub open spec fn fences_superseded(highest: int, arriving: int) -> bool {
    arriving < highest
}

pub fn a_superseded_record_is_fenced(adopted: i64, arriving: i64, sequence: i64)
    requires adopted > 0, fences_superseded(adopted as int, arriving as int),
{
    let mut fence = initial_fence();
    let claimed = fence.admit(TermRecord::Claim { term: Term(adopted) });
    assert(claimed matches Ok(info) && info.verdict is Apply);
    let stale = fence.admit(TermRecord::Sequenced {
        term: Term(arriving), sequence: TermSequence(sequence),
    });
    assert(stale matches Ok(info) && info.verdict is Fenced);
    assert(fence.observed_highest() == adopted);
    assert(fence.observed_position() == TermPosition::Expecting(TermSequence(1)));
}

pub fn a_gap_voids_a_claimed_term(epoch: i64, sequence: i64)
    requires epoch > 0, sequence > 1,
{
    let mut fence = initial_fence();
    let claimed = fence.admit(TermRecord::Claim { term: Term(epoch) });
    assert(claimed matches Ok(info) && info.verdict is Apply);
    let gap = fence.admit(TermRecord::Sequenced {
        term: Term(epoch), sequence: TermSequence(sequence),
    });
    assert(gap matches Ok(info) && info.verdict is Voided);
    assert(fence.observed_position() is Voided);
}

}
