//! Reads that rebuild census and mask evidence from the persisted rows of an installed head.

mod row_lookup;

use std::sync::Arc;
use rtdb_storage_encoding::coord::{Cut as Basis, TimedCut as Cut};
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::{head::{BirthCensus, HeadState}, history::Restore};

impl HeadState {
    /// The census of the cut a capped birth inherits, `None` where the fold already is this database's own.
    /// The parent's fold counts rows the cap hides and misses rows the parent changed after the cut. A row that the parent
    /// erased after the cut is counted until the record of that mask.
    pub async fn birth_census(
        &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Option<BirthCensus>> {
        let owed = self.meta.census_fold();
        let Some(cut) = owed.deferred_boundary() else { return Ok(None) };
        let mut census = crate::persisted::rebuild_census(self, buffers, memory, cut).await?;
        let mut gone = 0;
        if let Some(parent) = self.meta.ancestors().first() {
            let emptied = crate::persisted::count_rows_erased_after(self, buffers, memory, cut, parent.database_id, &mut census).await?;
            for (table, rows) in emptied {
                if self.counts_ended_rows(buffers, &table).await? { gone += rows; }
            }
        }
        census.start_at(owed.moment_time());
        Ok(Some(BirthCensus { census, gone }))
    }

    pub async fn census_at_restore(
        &self, restore: &Restore, at: Timestamp, buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<crate::census::CensusFold> {
        let restored = self.restored(restore.clone())?;
        let cut = Cut { basis: Basis::new(self.cut().basis.database_id(), restore.position), system_time: restore.cap };
        let mut census = crate::persisted::rebuild_census(&restored, buffers, memory, cut).await?;
        let before = self.meta.census_fold();
        census.succeed(before, at)?;
        Ok(census)
    }
}
