//! The `rtdb.data.v1.Data` paths one pool may carry for another, and the relay feature a target pool advertises before
//! it serves each.

use crate::data_paths;

/// The feature a pool advertises to serve an owner-scoped feed routed through a certified home pool.
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";
/// The feature a pool advertises to serve family member exchanges routed through the client's authorized root pool.
pub const FAMILY_RELAY_FEATURE: &str = "typed.family-member-relay";

/// The feed RPC paths that can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    matches!(path, data_paths::CHANGES | data_paths::SEALED_CHANGES)
}

/// The paths only a cell ingress connection may drive: a family scan and its capability probe.
pub fn ingress_only_path(path: &str) -> bool {
    matches!(path, data_paths::FAMILY_SCAN | data_paths::FAMILY_RELAY_CAPABILITIES)
}

/// The finite set of RPCs with target-side cross-pool admission.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    if owner_feed_path(path) {
        return Some(OWNER_RELAY_FEATURE);
    }
    match path {
        data_paths::FAMILY_RELAY_CAPABILITIES
        | data_paths::FAMILY_MEMBER_PAGE | data_paths::DESCENDANT_BINDING_PROBE => Some(FAMILY_RELAY_FEATURE),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_owner_feeds_and_family_exchanges_cross_pools() {
        for path in [data_paths::CHANGES, data_paths::SEALED_CHANGES] {
            assert!(owner_feed_path(path));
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
    }
}
