//! What the gRPC status of an idle-owner call says about asking again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The entire gRPC path must equal the configured Mark path.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds both equal-length paths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> path@ == mark@))]
pub(super) fn mark_path(path: &[u8], mark: &[u8]) -> bool {
    if path.len() != mark.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= path@.len(),
            path@.len() == mark@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] path@[i] == mark@[i],
        decreases path@.len() - at,
    ))]
    while at < path.len() {
        if path[at] != mark[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(path@[at as int] != mark@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(path@ =~= mark@); }
    true
}

/// How a call that ended in a status is told.
pub(super) enum CallFault {
    /// The peer does not let this node ask.
    Forbidden,
    /// The two builds do not agree on the call, and asking again changes nothing.
    Unknown,
    /// Nobody knows whether the peer read it. Asking again may answer.
    Lost,
}

/// The numbers are those of the gRPC status codes: 3 InvalidArgument, 7 PermissionDenied and 12 Unimplemented.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Forbidden) <==> code == 7,
        (out is Unknown) <==> (code == 3 || code == 12),
))]
pub(super) fn call_fault(code: i32) -> CallFault {
    match code {
        7 => CallFault::Forbidden,
        3 | 12 => CallFault::Unknown,
        _ => CallFault::Lost,
    }
}
