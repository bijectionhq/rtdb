//! Write-point authority, delegation lifetime and refusal priority for a descendant probe.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> ordinal < bindings@.len(),
    out matches Some(binding) ==> *binding == bindings@[ordinal as int],
))]
#[allow(clippy::indexing_slicing, reason = "The ordinal is checked against this slice before indexing.")]
pub(super) fn requested<T>(bindings: &[T], ordinal: usize) -> Option<&T> {
    if ordinal < bindings.len() { Some(&bindings[ordinal]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> descendant == Some(member)))]
pub(super) fn names_member(descendant: Option<u128>, member: u128) -> bool {
    match descendant {
        Some(target) => target == member,
        None => false,
    }
}

/// Check the requested audience and the write label of every binding before any member read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> descendant != Some(member) || forbidden,
))]
pub(super) fn rejects_binding(descendant: Option<u128>, member: u128, forbidden: bool) -> bool {
    !names_member(descendant, member) || forbidden
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at_ordinal && descendant == Some(member)),
))]
pub(super) fn point_allowed(at_ordinal: bool, descendant: Option<u128>, member: u128) -> bool {
    at_ordinal && names_member(descendant, member)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deadline <= expiry { deadline } else { expiry },
))]
pub(super) fn probe_expiry(deadline: i64, expiry: i64) -> i64 {
    if expiry < deadline { expiry } else { deadline }
}

/// Repeating an issuer is malformed even if both versions are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> previous is None))]
pub(super) fn new_issuer<V>(previous: Option<V>) -> bool {
    previous.is_none()
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure {
    Replication,
    Protected,
    Unsupported,
    Incomplete,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (permission || unauthenticated),
))]
pub(super) fn denied(permission: bool, unauthenticated: bool) -> bool {
    permission || unauthenticated
}

/// A typed replication refusal survives the transport's status code.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Replication <==> policy,
        out is Protected <==> !policy && forbidden,
        out is Unsupported <==> !policy && !forbidden && unimplemented,
        out is Incomplete <==> !policy && !forbidden && !unimplemented,
))]
pub(super) fn failure(policy: bool, forbidden: bool, unimplemented: bool) -> Failure {
    if policy { Failure::Replication }
    else if forbidden { Failure::Protected }
    else if unimplemented { Failure::Unsupported }
    else { Failure::Incomplete }
}
