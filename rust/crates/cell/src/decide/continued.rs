//! The successor of a declared loss, compared with the point that it was born from. Its fields are private to this module.

use logkeeper_contract::{Checkpoint, DbId, DurablePoint, PoolId, RootBasis};
use rtdb_store::register::Db;
use rtdb_value::coord::DatabaseId;

/// What continues a declared loss: `successor`, from the lost database's newest durable point, whose checkpoint is
/// `durable` (`None` for its birth basis). [`Self::of`] alone makes one, once the successor's birth is compared with it.
/// When the segment before the lost one is given up as well, `durable` is that segment's recorded end, without a root and
/// above the point the successor starts at.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct Continued {
    successor: (PoolId, DbId),
    durable: Option<Checkpoint>,
}

impl Continued {
    /// `None` when `successor`, born on `basis`, does not continue exactly `durable`, the durable point of `lost`.
    /// `given_up` is the recorded end of the segment that the operator gave up with the lost one.
    pub fn of(
        lost: Db, successor: (PoolId, DbId), durable: &DurablePoint, given_up: Option<Checkpoint>, basis: &RootBasis,
    ) -> Option<Self> {
        if !rtdb_log::seat::matches_loss_basis(DatabaseId::from(lost.0), durable, basis) { return None; }
        let durable = match durable {
            DurablePoint::Checkpoint(checkpoint) => Some((**checkpoint).clone()),
            DurablePoint::Empty | DurablePoint::Fork { .. } => None,
        };
        Some(Self { successor, durable: given_up.or(durable) })
    }

    pub(super) fn into_parts(self) -> ((PoolId, DbId), Option<Checkpoint>) { (self.successor, self.durable) }
}
