//! Which request stays between the nodes of a pool and which a pool can carry for another.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::pool_relay_step as relay;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolRpc {
    OwnerFeed,
    MemberProbe,
    Other,
}

/// Match all bytes, including the service and its separator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OwnerFeed <==> path@ == feed@,
        out is MemberProbe <==> path@ != feed@ && path@ == probe@,
        out is Other <==> path@ != feed@ && path@ != probe@,
))]
pub(super) fn classify(path: &[u8], feed: &[u8], probe: &[u8]) -> PoolRpc {
    if relay::same_path(path, feed) {
        PoolRpc::OwnerFeed
    } else if relay::same_path(path, probe) {
        PoolRpc::MemberProbe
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

/// No client asks for the probe of a family member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rpc is MemberProbe,
))]
pub(super) fn member_probe(rpc: PoolRpc) -> bool {
    matches!(rpc, PoolRpc::MemberProbe)
}

/// Only the owner feed crosses pools, and its target must support that.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rpc is OwnerFeed ==> out == Some(owner),
        out is None <==> !(rpc is OwnerFeed),
))]
pub(super) fn pool_feature<F>(rpc: PoolRpc, owner: F) -> Option<F> {
    match rpc {
        PoolRpc::OwnerFeed => Some(owner),
        PoolRpc::MemberProbe | PoolRpc::Other => None,
    }
}
