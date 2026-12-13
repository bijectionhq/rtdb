//! Catalog naming and retained image access.

use std::sync::Arc;

use rtdb_value::object::ObjectRef;
use rtdb_format::log_record::scope::PlaceRange;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};

use super::BoundedCatalog;

impl BoundedCatalog {
    /// The places this catalog's shard owns, `None` for all of them, as the catalog of a database of one shard owns.
    pub fn places(&self) -> Option<&[PlaceRange]> { self.root.places.as_deref() }

    /// The catalog recording that its shard owns `places`, `None` for all of them. A shard owns some place, so an
    /// empty list is refused.
    pub fn with_places(&self, places: Option<Vec<PlaceRange>>) -> Result<Self> {
        if places.as_ref().is_some_and(Vec::is_empty) {
            return Err(Anomaly::from_code(crate::errors::SHARD_PLACES, "A shard's catalog owns some place"));
        }
        let mut next = self.clone();
        next.root.places = places;
        Ok(next)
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
