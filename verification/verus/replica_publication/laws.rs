// What a turn of a followed replica shows (RTDB `Read.ReplicaPublication`).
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

}
