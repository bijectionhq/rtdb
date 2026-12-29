//! Which ended databases are disposed of, as their standings say.

use rtdb_cell_registers::{
    records::{DropBasis, DropOrder, DropRecord, EndingOrder, StandingRecord},
    standing::{Standing, TerminalDecision},
};
use rtdb_log::{MutationError, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_store::register::Db;
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposable_step;
pub(crate) use disposable_step::Over;

/// A database that its standing gives to disposal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Disposable {
    pub(crate) db: Db,
    pub(crate) over: Over<DropOrder>,
}

impl Disposable {
    /// `None` for a live database, for one whose data another database carries on, and for a lost one.
    pub fn of(db: Db, record: &StandingRecord) -> Result<Option<Self>> {
        use disposable_step::Recorded;
        let recorded = match record.standing()? {
            Standing::Live { .. } => Recorded::Live,
            Standing::Ended(TerminalDecision::Unborn) => Recorded::Unborn,
            Standing::Ended(TerminalDecision::Dropped { end_position }) => Recorded::Dropped(end_position),
            Standing::Ended(TerminalDecision::Sealed { .. }) => Recorded::Sealed,
            Standing::Ended(TerminalDecision::Lost { .. }) => Recorded::Lost,
        };
        let order = match record.end_order() {
            Some(EndingOrder::Drop(order)) => Some(order),
            Some(EndingOrder::Successor(_)) | None => None,
        };
        Ok(disposable_step::eligible(recorded, order).map(|over| Self {
            db,
            over: match over {
                Over::Unborn => Over::Unborn,
                Over::Dropped { end, order } => Over::Dropped { end, order: order.clone() },
            },
        }))
    }

    pub fn database(&self) -> Db { self.db }

    pub(crate) fn drop_record(&self) -> Option<&DropRecord> {
        match &self.over {
            Over::Dropped { order, .. } => Some(&order.record),
            Over::Unborn => None,
        }
    }

    /// The revision that the order was judged over. Only an order that somebody gave accounts for history that is not certified.
    pub(crate) fn ordered_version(&self) -> Option<u64> {
        match self.drop_record()?.basis {
            DropBasis::Ordered { expected_version } => Some(expected_version),
            DropBasis::Unbound => None,
        }
    }
}

/// Removes the log that a birth left under the unborn `db`, if there is one. A birth writes its log first and its record second,
/// and the record was refused.
pub(crate) async fn retire_orphan_log(log: &dyn RtdbLog, db: Db) -> Result<()> {
    let id = DatabaseId::from(db.0);
    if log.state(id).await.map_err(StorageRefusal::anomaly)?.is_none() { return Ok(()); }
    log.admin().retire_log(id).await.map_err(MutationError::anomaly)
}
