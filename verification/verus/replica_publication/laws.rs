// What a turn of a followed replica shows (RTDB `Read.ReplicaPublication`) and what a read gets from it
// (RTDB `Read.ReadNode`).
use crate::answer::{Answer, answer};
use crate::publication::{Publication, publication};
use vstd::prelude::*;

verus! {

pub fn an_ended_replica_shows_nothing_new(folded: u64, claimed: u64, stands: bool)
    requires folded != claimed,
{
    let out = publication(folded, claimed, stands, false);
    assert(out is Unchanged);
}

pub fn a_folded_head_is_claimed(folded: u64, claimed: u64, stands: bool, follows: bool) {
    let out = publication(folded, claimed, stands, follows);
    assert(out is Folded ==> folded == claimed);
}

pub fn a_replica_behind_its_cut_answers_nothing(loaded: bool, faulted: bool, lapsed: bool, applied: u64, required: u64)
    requires applied < required,
{
    let out = answer(loaded, faulted, lapsed, applied, required);
    assert(!(out is Head));
}

pub fn a_head_nobody_claims_answers_nothing(loaded: bool, faulted: bool, applied: u64, required: u64) {
    let out = answer(loaded, faulted, true, applied, required);
    assert(!(out is Head));
}

}
