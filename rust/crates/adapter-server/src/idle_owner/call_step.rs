//! What the gRPC status of an idle-owner call says about asking again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
