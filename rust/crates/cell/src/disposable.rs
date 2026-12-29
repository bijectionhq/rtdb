//! Which ended databases are disposed of, as their standings say.

use rtdb_cell_registers::{
    records::{DropBasis, DropOrder, DropRecord, EndingOrder, StandingRecord},
    standing::{Standing, TerminalDecision},
};
use rtdb_log::{MutationError, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_store::register::Db;
use rtdb_value::error::Result;

/// How a database ended whose data goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Over {
    /// Its last record is at `end`.
    Dropped { end: u64, order: DropOrder },
    /// Nothing was ever born under the id. A birth that lost to the retirement can have left a log.
    Unborn,
}

/// A database that its standing gives to disposal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Disposable {
    pub(crate) db: Db,
    pub(crate) over: Over,
}

impl Disposable {
    /// `None` for a live database, for one whose data another database carries on, and for a lost one.
    pub fn of(db: Db, record: &StandingRecord) -> Result<Option<Self>> {
        let over = match (record.standing()?, record.end_order()) {
            (Standing::Ended(TerminalDecision::Dropped { end_position }), Some(EndingOrder::Drop(order))) =>
                Over::Dropped { end: end_position, order: order.clone() },
            (Standing::Ended(TerminalDecision::Unborn), _) => Over::Unborn,
            (Standing::Ended(_) | Standing::Live { .. }, _) => return Ok(None),
        };
        Ok(Some(Self { db, over }))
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
