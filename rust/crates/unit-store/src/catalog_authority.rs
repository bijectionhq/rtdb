use async_trait::async_trait;
use rtdb_budget::position::CatalogCut;

#[async_trait]
pub trait CatalogAuthority: Send + Sync {
    /// Returns false while the authority expects the caller to retry installation.
    async fn advance_catalog_floor(&self, installed: CatalogCut) -> rtdb_value::error::Result<bool>;
}

pub fn catalog_cut_is_well_formed(cut: CatalogCut) -> bool {
    cut.through.after_offset(cut.replica_epoch) >= 0
        || rtdb_budget::position::ReplicaPosition::from_epoch_offset(cut.replica_epoch, -1).ok() == Some(cut.through)
}

pub fn same_catalog_storage(left: CatalogCut, right: CatalogCut) -> bool {
    left.storage_version == right.storage_version && left.storage_epoch == right.storage_epoch
}

pub fn catalog_cut_covers(reader: CatalogCut, floor: CatalogCut) -> bool {
    catalog_cut_is_well_formed(reader) && same_catalog_storage(reader, floor) && reader.replica_epoch == floor.replica_epoch
        && reader.through >= floor.through
}
