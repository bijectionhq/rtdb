//! RTDB's wiring of Logkeeper's log client: one client per pool of the node's cell ([`LogTier`]), over the keepers its
//! hints place and the transport its node identity presents.
//!
//! Every log type is Logkeeper's own, named at its crate root (`logkeeper_contract`, `logkeeper`, `logkeeper_proto`,
//! `logkeeper_net`); RTDB's database addressing, limits and refusal mapping are `rtdb_log`'s.

pub use directory::KeeperDirectory;
pub use served_only::served_log_only;
pub use tier::{KeeperBoundary, LogTier, MAX_CALL_TIMEOUT, Placement, Scale, TierRefusal, Zones, node_ports};

#[cfg(any(test, feature = "test-fixtures"))]
pub mod faulty;
mod directory;
mod served_only;
mod tier;
