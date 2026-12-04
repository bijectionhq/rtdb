//! RTDB's adapter over Logkeeper's virtual logs (SPEC r4).
//!
//! Databases are written through the head register ([`log::Log`], SPEC r4 §2), where authority over a log is the
//! segment a writer's own seal installed. [`db_log`] is the error and page vocabulary RTDB's log readers and
//! writers speak over it.

use std::io;

use signed_logkeeper::stream::transport;

pub use logkeeper_contract::{BoxFuture, CellId, KeyDigest, Lsn, NodeId, PoolId, Record};

/// A database's log stream, as RTDB numbers it: Logkeeper addresses a log by its
/// `DbRef` alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(pub u128);

/// An application log a timed Store append is checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogId(pub u128);

/// A writer's tenure over a database's history: the head version its own seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(pub u64);

/// The role of the session that holds an epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Tenure {
    Writer,
    Custody,
}
pub use db_log::{DbLogError, Page, Result};
pub use log::{SignedWitness, TimeWitness, Witnessed};

pub mod db_log;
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
