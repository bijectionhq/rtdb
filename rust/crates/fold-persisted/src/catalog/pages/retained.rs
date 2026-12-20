//! Catalog naming and retained image access.

use std::sync::Arc;

use rtdb_value::object::ObjectRef;
use rtdb_domain::cell::CellRange;
use rtdb_value::{coord::SpaceId, error::{Anomaly, Result}, id::TableRef};

use super::BoundedCatalog;
use crate::read::partition_share::covers;

/// The allocation identifies one in-memory split, even across competing copies at equal coordinates.
/// No serialized identity exists and installation never reconstructs a side.
#[derive(Clone, Debug)]
pub(super) enum SplitSide {
    Home(Arc<CellRange>),
    Receiver(Arc<CellRange>),
}

impl BoundedCatalog {
    pub fn require_stationary(&self) -> Result<()> {
        if self.root.split.is_some() || !self.root.merges.is_empty() {
            return Err(super::extension::missing_admission());
        }
        Ok(())
    }

    /// Copy by reference from a single immutable image. Home keeps Home and both residual intervals.
    /// The original remains the only serving image, including while just one copy survives.
    pub fn split_candidate(&self, receiver: SpaceId, range: CellRange) -> Result<(Self, Self)> {
        self.require_stationary()?;
        let parts = CellRange::wide(0, u128::from(range.start)).into_iter()
            .chain([range]).chain(CellRange::wide(range.end_wide(), 1u128 << 64));
        if receiver == self.database_id() || !covers(CellRange::ALL, parts) {
            return Err(Anomaly::from_code(crate::errors::SHARD_PLACES, "A split requires a distinct receiver and an exact cell cover"));
        }
        let moved = Arc::new(range);
        let mut home = self.clone();
        home.root.split = Some(SplitSide::Home(Arc::clone(&moved)));
        let mut copy = self.clone();
        copy.tables.clear_pruning_frontiers();
        copy.root.database_id = receiver;
        copy.root.split = Some(SplitSide::Receiver(moved));
        Ok((home, copy))
    }

    /// Installs a retained catalog through this catalog's store, lineage key and page cache.
    pub async fn install_listed(&self, root: ObjectRef) -> Result<Self> {
        let installed = Self::install(root, Arc::clone(&self.store.objects), self.store.names.clone(), Arc::clone(&self.cache), self.store.codec).await?;
        Ok(installed.with_successors(Arc::clone(&self.successors)))
    }

    /// Excludes an owner-local table's files from a split receiver's copy of this catalog.
    pub(crate) fn without_split_table(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        next.tables.remove(table);
        next
    }
}
