//! Cross-pool  directory reads of the authenticated router.

#[path = "pool_relay_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_relay_w44_step;

use crate::rtdb_paths;

/// The feature a pool advertises to serve an owner-scoped feed routed through a certified home pool.
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";

const FEED: &[u8] = rtdb_paths::CHANGES.as_bytes();
/// Whether `path` is the feed RPC, which can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    pool_relay_step::same_path(path.as_bytes(), FEED)
}

/// The router's directory reads require a transport-authenticated ingress connection.
pub fn ingress_only_path(path: &str) -> bool {
    pool_relay_w44_step::in_directory(&crate::peer_paths::DIRECTORY.map(str::as_bytes), path.as_bytes())
}

/// The feature that the target pool of a call from another pool must serve. `None` for a path that crosses no pools.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    owner_feed_path(path).then_some(OWNER_RELAY_FEATURE)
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
        for path in ["", "/other/Route", rtdb_paths::CHANGES] {
            assert!(!ingress_only_path(path));
        }
    }

    #[test]
    fn only_the_owner_feed_crosses_pools() {
        assert!(owner_feed_path(rtdb_paths::CHANGES));
        assert_eq!(authorized_pool_feature(rtdb_paths::CHANGES), Some(OWNER_RELAY_FEATURE));
        for path in [rtdb_paths::QUERY, rtdb_paths::TRANSACT] {
            assert!(!owner_feed_path(path), "{path}");
            assert_eq!(authorized_pool_feature(path), None, "{path}");
        }
    }

}
