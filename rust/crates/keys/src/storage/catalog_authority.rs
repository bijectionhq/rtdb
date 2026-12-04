use std::sync::Arc;

use async_trait::async_trait;
use rtdb_types::CatalogCut;

use crate::storage::ObjectStore;

/// A store's part in the catalog's lifetime: the custody a read of a captured catalog holds, and the authority that
/// records a retirement before its files are released. A store hands it out from [`ObjectStore::catalog_authority`];
/// one without it grants no custody and releases at once.
#[async_trait]
pub trait CatalogAuthority: Send + Sync {
    /// Bounds SQL execution and transport even if the answer uses only in-memory rows.
    async fn catalog_delivery_lease(&self) -> rtdb_types::Result<Option<Arc<crate::storage::ReadLease>>> {
        Ok(None)
    }
    /// Admits one read of a captured catalog where the storage owner grants per-read custody: a hosted log's
    /// protected snapshot and the erasure custody its plaintext delivery holds. The returned value keeps that custody
    /// while it lives.
    /// Every other store returns `None` and keeps no reader state: a superseded file stays readable for the
    /// garbage-collection window (the newest blocks to keep and the garbage lifetime), and a read of a catalog older than
    /// that window may find its files gone, as in XTDB.
    async fn admit_catalog(
        &self, _cut: Option<rtdb_types::CatalogCut>, _checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        Ok(None)
    }
    /// Admits a catalog captured by the active transaction resolver.
    async fn admit_writer_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        self.admit_catalog(cut, checkpoint).await
    }
    /// Whether physical trie retirement belongs to a coordinated storage authority.
    fn defers_trie_releases(&self) -> bool { false }
    /// Records an installed retirement with its storage authority before its files are released.
    /// Readers never hold it back: the retirement was selected from tries superseded before the garbage-as-of horizon.
    /// Returns false only while the authority cannot record it yet and expects the caller to retry.
    async fn advance_catalog_floor(&self, _installed: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        Ok(true)
    }
}

struct NoCatalogAuthority;

impl CatalogAuthority for NoCatalogAuthority {}

/// The catalog authority `store` hands out, or one that grants no custody and releases at once.
pub fn of(store: &dyn ObjectStore) -> &dyn CatalogAuthority {
    store.catalog_authority().unwrap_or(&NoCatalogAuthority)
}

pub fn catalog_cut_is_well_formed(cut: CatalogCut) -> bool {
    cut.through.after_offset(cut.replica_epoch) >= 0
        || rtdb_types::ReplicaPosition::from_epoch_offset(cut.replica_epoch, -1).ok() == Some(cut.through)
}

pub fn same_catalog_storage(left: CatalogCut, right: CatalogCut) -> bool {
    left.storage_version == right.storage_version && left.storage_epoch == right.storage_epoch
}

pub fn catalog_cut_covers(reader: CatalogCut, floor: CatalogCut) -> bool {
    catalog_cut_is_well_formed(reader) && same_catalog_storage(reader, floor) && reader.replica_epoch == floor.replica_epoch
        && reader.through >= floor.through
}
