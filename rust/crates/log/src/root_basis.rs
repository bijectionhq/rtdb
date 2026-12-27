//! What a root of a database is exact over. Logkeeper stores the digest of a root and nothing of its origin.

#[path = "root_basis_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_basis_step;
use root_basis_step::{self as step, Origin};

use {logkeeper_contract::{Checkpoint, Digest32, EMPTY_CHAIN, Lsn}, logkeeper_proto::{DurablePoint, LossCertificate}};

/// The origin of a root. The root object holds it beside the root's reference bytes.
///
/// A birth stands at position zero of its own log, whatever it inherits: `Empty` and `Fork` alike.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RootBasis {
    /// The birth of a database that inherits nothing.
    Empty,
    /// A parked or flushed root of this database.
    Checkpoint(Box<Checkpoint>),
    /// The birth of a child on the root that `parent` proves. The child's versions follow that root's, and its log is new.
    Fork { parent: Box<Checkpoint> },
    /// The end of a database whose keepers lost the segment above `durable`.
    Lost { durable: DurablePoint, certificate: LossCertificate },
}

impl RootBasis {
    /// The checkpoint of this database's own log at the root's cut.
    pub fn own_checkpoint(&self) -> Option<&Checkpoint> {
        step::own(self.origin())
    }

    /// The checkpoint of the parent that a child was born on.
    pub fn parent(&self) -> Option<&Checkpoint> {
        step::parent(self.origin())
    }

    /// Where a root on this basis stands in the log of its database.
    pub fn cut(&self) -> (Lsn, Digest32) {
        let own = self.own_checkpoint().map(|checkpoint| (checkpoint.through.0, checkpoint.chain));
        let (through, chain) = step::cut(own, EMPTY_CHAIN);
        (Lsn(through), chain)
    }

    fn origin(&self) -> Origin<&Checkpoint> {
        match self {
            Self::Empty => Origin::Empty,
            Self::Checkpoint(checkpoint) => Origin::Own(checkpoint),
            Self::Fork { parent } => Origin::Fork(parent),
            Self::Lost { durable, .. } => Origin::Lost(durable.checkpoint()),
        }
    }
}
