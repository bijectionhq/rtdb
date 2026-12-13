use std::sync::Arc;

use crate::HeadPlacement as _;
use rtdb_fold_persisted::{head::HeadState, row_deadlines::RowSelector};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::row_deadline::RowAddress;
use rtdb_tx::typed::placer::{Locator, TypedPlaces};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{cell::CellMask, coord::{Cut, TimedCut, Version}, error::Result, timestamp::Timestamp};

/// The retained image of one owner applying a sharded `Restored` (R60 §3, S2).
/// The image reaches the cut through its own files and any history adopted by reference.
pub struct RowRestore<'a> {
    pub(crate) head: &'a HeadState,
    pub(crate) buffers: &'a Arc<BufferPool>,
    pub(crate) position: Version,
    pub(crate) cap: Timestamp,
    pub(crate) marker: Version,
    pub(crate) shard: ShardId,
    pub(crate) typed_places: TypedPlaces,
}

impl RowRestore<'_> {
    pub(crate) fn cut(&self) -> TimedCut {
        TimedCut {
            basis: Cut::new(self.head.cut().basis.database_id(), self.position.0),
            system_time: self.cap,
        }
    }

    /// State comes from C, while slot custody stays with the placement immediately before the restore marker.
    pub(crate) fn share(&self) -> Result<CellMask> {
        Ok(CellMask::of(self.head.meta.shard_placement().cells_of_at(self.shard, self.marker.0.saturating_sub(1))?))
    }

    pub(crate) fn cell_of(&self) -> crate::BirthCellOf {
        crate::birth_cell_of(&Locator::new(self.head, self.typed_places), self.head)
    }

    pub(crate) fn check_custody<'a>(
        &self, home: uuid::Uuid, rows: impl Iterator<Item = &'a RowAddress>, cell_of: &crate::BirthCellOf, selector: RowSelector<'_>,
    ) -> Result<()> {
        let placement = self.head.meta.shard_placement();
        let roots = self.head.catalog().shard_roots();
        let at = Version(self.marker.0.saturating_sub(1));
        for row in rows.filter(|row| selector.selects(row)) {
            crate::deadline_owner_in_at(placement, roots, home, cell_of(row), at, crate::Unadopted::Refuse)?;
        }
        Ok(())
    }
}
