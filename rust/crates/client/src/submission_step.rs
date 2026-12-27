//! Decisions that admit a submission to a client turn.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an exact place with no family or registry can narrow a row guard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (places == 1 && !family && !membership),
))]
pub(super) fn single_place(places: usize, family: bool, membership: bool) -> bool {
    places == 1 && !family && !membership
}

/// Neither an unrelated table nor a different payload allows overtaking
/// another submission of the same retry identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_retry || left_global || right_global),
))]
pub(super) fn serial(same_retry: bool, left_global: bool, right_global: bool) -> bool {
    same_retry || left_global || right_global
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (active < limit && !dispatched && behind == 0),
        out ==> active + 1 <= limit,
))]
pub(super) fn may_dispatch(active: usize, limit: usize, dispatched: bool, behind: usize) -> bool {
    active < limit && !dispatched && behind == 0
}
