//! Whether the cell of this process may still write and answer.
//!
//! The log orders the writers of one region. A region that was replaced has its log to itself, so only the record outside it
//! says that the replacement goes on without this cell. Every append and every answer to a reader asks it here.

use std::sync::Arc;

use rtdb_domain::{
    names::CellName,
    region_answer::{RegionAnswer, RegionServed, admit_region},
    write_fence::{CellWriteFence, RegionCoverage, WriteRefusal},
};
use rtdb_log::{StorageRefusal, errors::{REGION_REPLACED, REGION_UNWITNESSED}};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// The fence of one cell. A process outside every cell has none, and nothing can replace it.
#[derive(Clone)]
pub(crate) struct CellFence {
    cell: CellName,
    fence: Option<Arc<dyn CellWriteFence>>,
}

impl CellFence {
    pub(crate) fn new(cell: CellName, fence: Option<Arc<dyn CellWriteFence>>) -> Self { Self { cell, fence } }

    /// Asks whether the cell may write now. The answer holds for the moment of the question alone.
    pub(crate) async fn admits(&self) -> std::result::Result<(), WriteRefusal> {
        match &self.fence {
            Some(fence) => fence.check(&self.cell).await,
            None => Ok(()),
        }
    }

    /// Refuses every answer of a cell that another region replaced or may have replaced.
    pub(crate) fn require_region(&self) -> Result<RegionServed> {
        admit_region(self.fence.as_ref().and_then(|fence| fence.region())).map_err(|refused| match refused {
            RegionAnswer::Replaced => Anomaly::from_code(
                REGION_REPLACED, "Another region replaced this cell; its databases answer no read here",
            ),
            RegionAnswer::Unwitnessed | RegionAnswer::Served => Anomaly::from_code(
                REGION_UNWITNESSED, "The recovery witness did not answer in time, so this cell may have been replaced",
            ),
        })
    }

    /// What a loss of the region would leave of `database`. `None` where the cell ships no recovery image.
    pub(crate) fn coverage(&self, database: Uuid) -> Option<RegionCoverage> {
        self.fence.as_ref().and_then(|fence| fence.coverage(database))
    }
}

/// The error of a write that the cell may not send.
pub(crate) fn refused(why: WriteRefusal) -> Anomaly {
    match why {
        WriteRefusal::Fenced => StorageRefusal::Fenced.anomaly(),
        WriteRefusal::Unwitnessed => Anomaly::from_code(
            REGION_UNWITNESSED, "No recent observation shows that this cell may write, so nothing was sent",
        ),
    }
}
