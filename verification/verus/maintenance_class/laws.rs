use crate::{NoOp, ReplicaBody, production::is_maintenance};
use vstd::prelude::*;

verus! {

pub open spec fn remaining_checkpoint_records(prepared: bool, announced: bool) -> nat {
    if announced { 0 } else if prepared { 1 } else { 2 }
}

pub fn only_an_empty_unfenced_claim_charges_a_noop(
    body: NoOp, sequence: Option<i64>, fenced: bool,
) -> (maintenance: bool)
    ensures maintenance <==> !fenced && sequence == Some(0) && body.src_msg_id is None
        && body.placed_slot_reservation is None,
{
    is_maintenance(&ReplicaBody::NoOp(body), sequence, fenced, false)
}

pub fn only_a_fenced_terminal_charges_a_resolved_transaction(
    sequence: Option<i64>, fenced: bool, fenced_terminal: bool,
) -> (maintenance: bool)
    ensures maintenance == fenced_terminal,
{
    is_maintenance(&ReplicaBody::ResolvedTx(()), sequence, fenced, fenced_terminal)
}

}
