//! Which pool requests stay private to ingress and which a pool can carry for another.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
