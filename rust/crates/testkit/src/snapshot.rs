use std::sync::Arc;

use rtdb_fold_persisted::{HeadState, read::Read, read::read};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
use rtdb_fold_persisted::meta::FoldMeta;

/// A read of `snapshot` alone, under an empty catalog and fold metadata: no floor, definition, cap or revocation of a
/// real database applies beyond what the snapshot carries.
/// Only tests read this way, to scan a snapshot they built by hand through the one read entry.
pub fn over_bare_snapshot(snapshot: Snapshot) -> Read {
    use crate::memory_store::MemoryStore;
    use rtdb_unit_store::{ObjectStore};
    let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
    let catalog = BoundedCatalog::empty(
        rtdb_budget::kernel::DatabaseId([0; 32]), snapshot.table_catalog().clone(), store.clone(), snapshot.lineage_keys().object_names().clone(),
        PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
    );
    let root = HeadState { snapshot, catalog: Arc::new(catalog), meta: Arc::new(FoldMeta::new([0; 16])) };
    read(&root, None, root.cut()).expect("a bare snapshot has no floor to refuse")
}
