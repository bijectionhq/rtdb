//! RTDB's wiring of Logkeeper's log client: one client per pool of the node's cell ([`LogTier`]), over the keepers its
//! hints place and the transport its node identity presents.
//!
//! Every log type is Logkeeper's own, named at its crate root (`logkeeper_contract`, `logkeeper`, `logkeeper_proto`,
//! `logkeeper_net`); RTDB's database addressing, limits and refusal mapping are `rtdb_log`'s.

use std::io;

pub use tier::{LogTier, Scale, Zones, ca_verifier, connect, keeper_directory, keeper_discovery, renew};

mod tier;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

/// The keepers' transport identity for an identity-lane node identity: its
/// chain and key as they stand now, and the cell's trust anchors.
pub(crate) fn transport_identity(identity: &rtdb_identity::NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(
        identity.chain(),
        identity.private_key(),
        identity.trust().root_store(),
    )
}
