use crate::evidence_step::*;
use vstd::prelude::*;

verus! {

proof fn collision_cannot_mask_wrong_log(live: bool, local_request: bool, requested_head: bool)
    requires !local_request || !requested_head
    ensures admission_spec(live, same_log_spec(local_request, requested_head), true)
        == (if live { Admission::Regressed } else { Admission::Unavailable })
{}

proof fn installation_advances(head: u64, through: u64, later: bool, predecessor: bool)
    requires can_install_spec(successor_spec(head, through), later, predecessor)
    ensures through > head, head < u64::MAX, later, predecessor
{}

}
