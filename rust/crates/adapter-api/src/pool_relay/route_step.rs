//! Which pool requests stay private to ingress and which a pool can carry for another.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::pool_relay_step as relay;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolRpc {
    OwnerFeed,
    FamilyScan,
    CapabilityProbe,
    MemberExchange,
    Other,
}

/// Match all bytes, including the service and its separator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OwnerFeed <==> path@ == feed@,
        out is FamilyScan <==> path@ != feed@ && path@ == private.0@,
        out is CapabilityProbe <==> path@ != feed@
            && path@ != private.0@ && path@ == private.1@,
        out is MemberExchange <==> path@ != feed@
            && !relay::member(path@, relay::paths(private)) && relay::member(path@, relay::paths(exchanges)),
        out is Other <==> path@ != feed@
            && !relay::member(path@, relay::paths(private)) && !relay::member(path@, relay::paths(exchanges)),
))]
pub(super) fn classify(
    path: &[u8], feed: &[u8], private: (&[u8], &[u8]), exchanges: (&[u8], &[u8]),
) -> PoolRpc {
    if relay::same_path(path, feed) {
        PoolRpc::OwnerFeed
    } else if relay::same_path(path, private.0) {
        PoolRpc::FamilyScan
    } else if relay::same_path(path, private.1) {
        PoolRpc::CapabilityProbe
    } else if relay::contains(path, exchanges) {
        PoolRpc::MemberExchange
    } else {
        PoolRpc::Other
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rpc is OwnerFeed,
))]
pub(super) fn owner_feed(rpc: PoolRpc) -> bool {
    matches!(rpc, PoolRpc::OwnerFeed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rpc is FamilyScan || rpc is CapabilityProbe,
))]
pub(super) fn ingress_only(rpc: PoolRpc) -> bool {
    matches!(rpc, PoolRpc::FamilyScan | PoolRpc::CapabilityProbe)
}

/// No client asks for any of the family exchanges.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> rpc is FamilyScan || rpc is CapabilityProbe || rpc is MemberExchange,
))]
pub(super) fn family_exchange(rpc: PoolRpc) -> bool {
    matches!(rpc, PoolRpc::FamilyScan | PoolRpc::CapabilityProbe | PoolRpc::MemberExchange)
}

/// A capability probe is private yet requires the target to support the family relay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rpc is OwnerFeed ==> out == Some(owner),
        rpc is CapabilityProbe || rpc is MemberExchange ==> out == Some(family),
        out is None <==> rpc is FamilyScan || rpc is Other,
))]
pub(super) fn pool_feature<F>(rpc: PoolRpc, owner: F, family: F) -> Option<F> {
    match rpc {
        PoolRpc::OwnerFeed => Some(owner),
        PoolRpc::CapabilityProbe | PoolRpc::MemberExchange => Some(family),
        PoolRpc::FamilyScan | PoolRpc::Other => None,
    }
}
