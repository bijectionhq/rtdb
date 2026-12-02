use crate::{ReplicaBody, production::is_maintenance};
use vstd::prelude::*;

verus! {

pub open spec fn checkpoint_frame(body: &ReplicaBody) -> bool {
    match body {
        ReplicaBody::BlockBoundary(_) | ReplicaBody::BlockUploaded(_) => true,
        _ => false,
    }
}

pub open spec fn remaining_checkpoint_records(prepared: bool, announced: bool) -> nat {
    if announced { 0 } else if prepared { 1 } else { 2 }
}

pub open spec fn checkpoint_append_allowed(prepared: bool, announced: bool, body: &ReplicaBody) -> bool {
    match body {
        ReplicaBody::BlockBoundary(_) => !prepared && !announced,
        ReplicaBody::BlockUploaded(_) => prepared && !announced,
        _ => false,
    }
}

pub fn checkpoint_classifier_reserves_the_next_frame(
    body: &ReplicaBody, sequence: Option<i64>, prepared: bool, announced: bool,
)
    requires checkpoint_append_allowed(prepared, announced, body),
{
    let maintenance = is_maintenance(body, sequence, true, false);
    assert(maintenance);
    assert(remaining_checkpoint_records(prepared, announced) > 0);
}

#[verus_spec(maintenance =>
    ensures maintenance == checkpoint_frame(body),
)]
pub fn classifier_refines_checkpoint_class(body: &ReplicaBody, sequence: Option<i64>) -> bool {
    is_maintenance(body, sequence, true, false)
}

}
