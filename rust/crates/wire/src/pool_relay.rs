//! Cross-pool feeds, private family probes and the directory reads of the authenticated router.

#[path = "pool_relay_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_w44_step;

use crate::{data_paths, family_paths};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
use route_step::{PoolRpc, member_probe, owner_feed, pool_feature};

/// The feature a pool advertises to serve an owner-scoped feed routed through a certified home pool.
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";

const FEED: &[u8] = data_paths::CHANGES.as_bytes();
const PROBE: &[u8] = family_paths::DESCENDANT_BINDING_PROBE.as_bytes();

// A collision would let a client ask for the probe, or keep it from the feed.
const _: () = assert!(!pool_relay_step::same_path(FEED, PROBE));

fn rpc(path: &str) -> PoolRpc {
    route_step::classify(path.as_bytes(), FEED, PROBE)
}

/// Whether `path` is the feed RPC, which can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    owner_feed(rpc(path))
}

/// The router's directory reads require a transport-authenticated ingress connection.
pub fn ingress_only_path(path: &str) -> bool {
    pool_relay_w44_step::in_directory(&crate::peer_paths::DIRECTORY.map(str::as_bytes), path.as_bytes())
}

/// The path of `rtdb.peer.family.v1.Family`. A cell ingress refuses it to its clients.
pub fn family_exchange_path(path: &str) -> bool {
    member_probe(rpc(path))
}

/// The feature that the target pool of a call from another pool must serve. `None` for a path that crosses no pools.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    pool_feature(rpc(path), OWNER_RELAY_FEATURE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ingress_requires_an_exact_directory_path() {
        for path in crate::peer_paths::DIRECTORY {
            assert!(ingress_only_path(path));
            assert!(!ingress_only_path(&format!("{path}/")));
        }
        for path in ["", "/other/Route", data_paths::CHANGES, family_paths::DESCENDANT_BINDING_PROBE] {
            assert!(!ingress_only_path(path));
        }
    }

    #[test]
    fn only_the_owner_feed_crosses_pools() {
        assert!(owner_feed_path(data_paths::CHANGES));
        assert_eq!(authorized_pool_feature(data_paths::CHANGES), Some(OWNER_RELAY_FEATURE));
        for path in [family_paths::DESCENDANT_BINDING_PROBE, data_paths::READ, data_paths::SUBMIT] {
            assert!(!owner_feed_path(path), "{path}");
            assert_eq!(authorized_pool_feature(path), None, "{path}");
        }
    }

    #[test]
    fn no_client_may_ask_for_the_probe_and_every_data_path_stays_open() {
        assert!(family_exchange_path(family_paths::DESCENDANT_BINDING_PROBE));
        for path in [data_paths::READ, data_paths::CHANGES, data_paths::SUBMIT, "/rtdb.data.v1.Data/DescendantBindingProbe"] {
            assert!(!family_exchange_path(path), "{path}");
        }
    }

    #[test]
    fn a_method_name_cannot_authorize_another_service_or_a_longer_path() {
        for path in ["", "/other/Changes", "/rtdb.data.v1.Data/Changes/", "/rtdb.data.v1.Data/changes",
            "/other/DescendantBindingProbe", "/rtdb.peer.family.v1.Family/DescendantBindingProbe\0"] {
            assert!(!owner_feed_path(path));
            assert!(!family_exchange_path(path));
            assert_eq!(authorized_pool_feature(path), None);
        }
    }
}
