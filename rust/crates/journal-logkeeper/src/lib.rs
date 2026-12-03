//! RTDB's adapter over Logkeeper's virtual logs (SPEC r4).
//!
//! Databases are written through the head register ([`log::Log`], SPEC r4 §2), where authority over a log is the
//! segment a writer's own seal installed. [`journal`] is the error and page vocabulary RTDB's journal readers and
//! writers speak over it.

use std::io;

use signed_logkeeper::stream::transport;

pub use journal_contract::{BoxFuture, CellId, Epoch, JournalId, KeyDigest, Lsn, NodeId, PoolId, Record, StreamId, Tenure};
pub use journal::{JournalError, Page, Result};

pub mod journal;
pub mod log;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

/// The keepers' transport identity for an identity-lane node identity: its
/// chain and key as they stand now, and the cell's trust anchors.
pub(crate) fn transport_identity(identity: &rtdb_identity::NodeIdentity) -> io::Result<transport::NodeIdentity> {
    transport::NodeIdentity::new(
        identity.chain(),
        identity.private_key(),
        identity.trust().root_store(),
    )
}
