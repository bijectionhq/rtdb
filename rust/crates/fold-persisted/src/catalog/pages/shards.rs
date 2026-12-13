//! Catalog naming and retained image access.

use rtdb_value::coord::HOME_OWNER;
use std::sync::Arc;

use {rtdb_value::object::{ObjectRef}, rtdb_value::coord::SpaceId};
use rtdb_format::log_record::shard::{PlaceRange};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use sha2::{Digest as _, Sha256};

use super::BoundedCatalog;

/// The id the pages and roots of `shard`'s catalog are named under, in the database whose catalog id is `database_id`.
/// Home's is the database's own, so a database of one shard names every page as it did before shards. Every other
/// shard's is derived from the database's and the shard's number, so no two shards of one database, and no shard and
/// another database, name one page alike.
pub fn shard_catalog_id(database_id: SpaceId, shard: u32) -> SpaceId {
    if shard == HOME_OWNER { return database_id; }
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.catalog-shard-id.v1");
    hash.update(database_id.0);
    hash.update(shard.to_be_bytes());
    SpaceId(hash.finalize().into())
}


#[cfg(test)]
mod tests {
    use super::*;


    #[test]
    fn home_keeps_the_database_s_catalog_id_and_every_other_shard_names_its_own() {
        let database = SpaceId([5; 32]);
        assert_eq!(shard_catalog_id(database, HOME_OWNER), database);
        let (one, two) = (shard_catalog_id(database, 1), shard_catalog_id(database, 2));
        assert!(one != database && two != database && one != two);
        assert_ne!(shard_catalog_id(SpaceId([6; 32]), 1), one);
    }



}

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
