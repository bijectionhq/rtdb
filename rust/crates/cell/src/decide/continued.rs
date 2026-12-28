//! The successor of a declared loss, compared with the point that it was born from. Its fields are private to this module.

use logkeeper_proto::{DurablePoint, Cause};
use rtdb_log::{RootBasis, log_error, proven_root::{ProvenRoot, RootReadBack, RootedCheckpoint}, succession::Successor};
use rtdb_store::register::Db;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;

/// The newest durable point of a lost database: its last checkpoint, whose root was read back, or its birth root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvenPoint {
    basis: RootBasis,
    durable: Option<RootedCheckpoint>,
}

impl ProvenPoint {
    /// `basis` is that of the newest durable root of the lost database. A checkpoint counts only once its root is read back.
    pub async fn read(roots: &dyn RootReadBack, basis: &RootBasis) -> Result<Self> {
        let durable = match basis.own_checkpoint() {
            Some(checkpoint) => {
                let root = ProvenRoot::of_checkpoint(roots, checkpoint).await.map_err(log_error)?;
                Some(root.rooted(checkpoint.clone()).ok_or_else(|| log_error(Cause::Corrupted))?)
            }
            None => None,
        };
        Ok(Self { basis: basis.clone(), durable })
    }
}

/// The durable point of a log whose newest root stands on `basis`. A birth root is no checkpoint of its log.
pub fn point_of(basis: &RootBasis) -> DurablePoint {
    basis.own_checkpoint().map_or(DurablePoint::Empty, |checkpoint| DurablePoint::Checkpoint(Box::new(checkpoint.clone())))
}

/// What continues a declared loss: `successor`, from the lost database's newest durable point, whose checkpoint is
/// `durable` (`None` for its birth). [`Self::of`] alone makes one, once the successor's birth is compared with it.
/// When the segment before the lost one is given up as well, `durable` is that segment's recorded end, without a root and
/// above the point the successor starts at.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct Continued {
    successor: Successor,
    durable: Option<RootedCheckpoint>,
}

impl Continued {
    /// `None` when `successor`, whose own birth root stands on `basis`, does not continue exactly `durable`, the durable point
    /// of `lost`. `given_up` is the recorded end of the segment that the operator gave up with the lost one.
    pub fn of(
        lost: Db, successor: Successor, durable: ProvenPoint, given_up: Option<RootedCheckpoint>, basis: &RootBasis,
    ) -> Option<Self> {
        // Without a checkpoint the durable root is the birth root of `lost`. Only then is its basis compared.
        let lost_birth = &durable.basis;
        if !rtdb_log::seat::matches_loss_basis(DatabaseId::from(lost.0), &point_of(lost_birth), lost_birth, basis) { return None; }
        Some(Self { successor, durable: given_up.or(durable.durable) })
    }

    pub(super) fn into_parts(self) -> (Successor, Option<RootedCheckpoint>) { (self.successor, self.durable) }
}
