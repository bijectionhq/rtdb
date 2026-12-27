//! The paths one pool may carry for another, the family exchanges that no client may ask for, and the relay feature a target
//! pool advertises before it serves each.

#[path = "pool_relay_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_step;

use crate::{data_paths, family_paths};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
use route_step::{PoolRpc, family_exchange, ingress_only, owner_feed, pool_feature};

/// The feature a pool advertises to serve an owner-scoped feed routed through a certified home pool.
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";
/// The feature a pool advertises to serve family member exchanges routed through the client's authorized root pool.
pub const FAMILY_RELAY_FEATURE: &str = pool_relay_step::family_feature();

const FEED: &[u8] = data_paths::CHANGES.as_bytes();
const PRIVATE: (&[u8], &[u8]) = (family_paths::FAMILY_SCAN.as_bytes(), family_paths::FAMILY_RELAY_CAPABILITIES.as_bytes());
const EXCHANGES: (&[u8], &[u8]) = (family_paths::FAMILY_MEMBER_PAGE.as_bytes(), family_paths::DESCENDANT_BINDING_PROBE.as_bytes());

// A collision would grant the earlier arm's authority.
const _: () = {
    assert!(pool_relay_step::family_paths(PRIVATE, EXCHANGES));
    assert!(pool_relay_step::owner_path(FEED, PRIVATE, EXCHANGES));
    assert!(pool_relay_step::distinct_features(OWNER_RELAY_FEATURE.as_bytes(), FAMILY_RELAY_FEATURE.as_bytes()));
};

fn rpc(path: &str) -> PoolRpc {
    route_step::classify(path.as_bytes(), FEED, PRIVATE, EXCHANGES)
}

/// Whether `path` is the feed RPC, which can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    owner_feed(rpc(path))
}

/// The paths only a cell ingress connection may drive: a family scan and its capability probe.
pub fn ingress_only_path(path: &str) -> bool {
    ingress_only(rpc(path))
}

/// The paths of `rtdb.peer.family.v1.Family`. A cell ingress makes these calls itself and refuses each to its clients.
pub fn family_exchange_path(path: &str) -> bool {
    family_exchange(rpc(path))
}

/// The finite set of RPCs with target-side cross-pool admission.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    pool_feature(rpc(path), OWNER_RELAY_FEATURE, FAMILY_RELAY_FEATURE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_owner_feed_and_family_exchanges_cross_pools() {
        assert!(owner_feed_path(data_paths::CHANGES));
        assert!(!ingress_only_path(data_paths::CHANGES));
        assert_eq!(authorized_pool_feature(data_paths::CHANGES), Some(OWNER_RELAY_FEATURE));
        for path in [family_paths::FAMILY_RELAY_CAPABILITIES, family_paths::FAMILY_MEMBER_PAGE, family_paths::DESCENDANT_BINDING_PROBE] {
            assert_eq!(authorized_pool_feature(path), Some(FAMILY_RELAY_FEATURE));
        }
        for path in [family_paths::FAMILY_SCAN, data_paths::READ, data_paths::SUBMIT] {
            assert_eq!(authorized_pool_feature(path), None, "{path}");
        }
        assert!(ingress_only_path(family_paths::FAMILY_SCAN));
        assert!(ingress_only_path(family_paths::FAMILY_RELAY_CAPABILITIES));
        assert!(!ingress_only_path(family_paths::FAMILY_MEMBER_PAGE));
        assert!(!ingress_only_path(family_paths::DESCENDANT_BINDING_PROBE));
    }

    #[test]
    fn no_client_may_ask_for_a_family_exchange_and_every_data_path_stays_open() {
        for path in [family_paths::FAMILY_SCAN, family_paths::FAMILY_RELAY_CAPABILITIES, family_paths::FAMILY_MEMBER_PAGE,
            family_paths::DESCENDANT_BINDING_PROBE] {
            assert!(family_exchange_path(path), "{path}");
        }
        for path in [data_paths::READ, data_paths::CHANGES, data_paths::SUBMIT, "/rtdb.data.v1.Data/FamilyMemberPage"] {
            assert!(!family_exchange_path(path), "{path}");
        }
    }

    #[test]
    fn a_method_name_cannot_authorize_another_service_or_a_longer_path() {
        for path in ["", "/other/Changes", "/rtdb.data.v1.Data/Changes/", "/other/FamilyMemberPage",
            "/rtdb.peer.family.v1.Family/FamilyRelayCapabilitiesExtra", "/rtdb.peer.family.v1.Family/FamilyScan/", "/rtdb.data.v1.Data/FamilyScan",
            "/rtdb.data.v1.Data/changes", "/rtdb.peer.family.v1.Family/DescendantBindingProbe\0"] {
            assert!(!owner_feed_path(path));
            assert!(!ingress_only_path(path));
            assert_eq!(authorized_pool_feature(path), None);
        }
    }
}
