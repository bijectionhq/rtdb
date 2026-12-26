//! The `rtdb.data.v1.Data` paths one pool may carry for another, and the relay feature a target pool advertises before
//! it serves each.

#[path = "pool_relay_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_step;

use crate::data_paths;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
use route_step::{PoolRpc, ingress_only, owner_feed, pool_feature};

/// The feature a pool advertises to serve an owner-scoped feed routed through a certified home pool.
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";
/// The feature a pool advertises to serve family member exchanges routed through the client's authorized root pool.
pub const FAMILY_RELAY_FEATURE: &str = pool_relay_step::family_feature();

// The allowlists below match literal paths. A collision would grant the earlier arm's authority.
const _: () = {
    let feeds = (data_paths::CHANGES.as_bytes(), data_paths::SEALED_CHANGES.as_bytes());
    let private = (data_paths::FAMILY_SCAN.as_bytes(), data_paths::FAMILY_RELAY_CAPABILITIES.as_bytes());
    let exchanges = (data_paths::FAMILY_MEMBER_PAGE.as_bytes(), data_paths::DESCENDANT_BINDING_PROBE.as_bytes());
    assert!(pool_relay_step::family_paths(private, exchanges));
    assert!(pool_relay_step::owner_paths(feeds, private, exchanges));
    assert!(pool_relay_step::distinct_features(OWNER_RELAY_FEATURE.as_bytes(), FAMILY_RELAY_FEATURE.as_bytes()));
};

fn rpc(path: &str) -> PoolRpc {
    match path {
        data_paths::CHANGES | data_paths::SEALED_CHANGES => PoolRpc::OwnerFeed,
        data_paths::FAMILY_SCAN => PoolRpc::FamilyScan,
        data_paths::FAMILY_RELAY_CAPABILITIES => PoolRpc::CapabilityProbe,
        data_paths::FAMILY_MEMBER_PAGE | data_paths::DESCENDANT_BINDING_PROBE => PoolRpc::MemberExchange,
        _ => PoolRpc::Other,
    }
}

/// The feed RPC paths that can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    owner_feed(rpc(path))
}

/// The paths only a cell ingress connection may drive: a family scan and its capability probe.
pub fn ingress_only_path(path: &str) -> bool {
    ingress_only(rpc(path))
}

/// The finite set of RPCs with target-side cross-pool admission.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    pool_feature(rpc(path), OWNER_RELAY_FEATURE, FAMILY_RELAY_FEATURE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_owner_feeds_and_family_exchanges_cross_pools() {
        for path in [data_paths::CHANGES, data_paths::SEALED_CHANGES] {
            assert!(owner_feed_path(path));
            assert!(!ingress_only_path(path));
            assert_eq!(authorized_pool_feature(path), Some(OWNER_RELAY_FEATURE));
        }
        for path in [data_paths::FAMILY_RELAY_CAPABILITIES, data_paths::FAMILY_MEMBER_PAGE, data_paths::DESCENDANT_BINDING_PROBE] {
            assert_eq!(authorized_pool_feature(path), Some(FAMILY_RELAY_FEATURE));
        }
        for path in [data_paths::FAMILY_SCAN, data_paths::READ, data_paths::SUBMIT] {
            assert_eq!(authorized_pool_feature(path), None, "{path}");
        }
        assert!(ingress_only_path(data_paths::FAMILY_SCAN));
        assert!(ingress_only_path(data_paths::FAMILY_RELAY_CAPABILITIES));
        assert!(!ingress_only_path(data_paths::FAMILY_MEMBER_PAGE));
        assert!(!ingress_only_path(data_paths::DESCENDANT_BINDING_PROBE));
    }

    #[test]
    fn a_method_name_cannot_authorize_another_service_or_a_longer_path() {
        for path in ["", "/other/Changes", "/rtdb.data.v1.Data/SealedChanges/", "/other/FamilyMemberPage",
            "/rtdb.data.v1.Data/FamilyRelayCapabilitiesExtra", "/rtdb.data.v1.Data/FamilyScan/"] {
            assert!(!owner_feed_path(path));
            assert!(!ingress_only_path(path));
            assert_eq!(authorized_pool_feature(path), None);
        }
    }
}
