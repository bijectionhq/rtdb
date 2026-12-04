use std::{any::{Any, TypeId}, collections::BTreeMap, sync::Arc};

#[derive(Clone)]
struct CatalogRead { permit: Arc<dyn std::any::Any + Send + Sync> }

impl std::fmt::Debug for CatalogRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CatalogRead").finish_non_exhaustive()
    }
}

#[derive(Default)]
pub struct SnapshotMemos(parking_lot::Mutex<BTreeMap<TypeId, Arc<dyn Any + Send + Sync>>>);

impl std::fmt::Debug for SnapshotMemos {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SnapshotMemos").finish_non_exhaustive()
    }
}

/// What a snapshot keeps alive for its readers: the custody its storage owner granted over the catalog, an in-memory
/// serving selection's custody with its deadline, and the certified read.
#[derive(Clone, Debug, Default)]
pub struct ReadHolds {
    catalog: Option<CatalogRead>,
    custody: Option<(CatalogRead, std::time::Instant)>,
    certified: Option<Arc<rtdb_observe::storage_trace::CertifiedRead>>,
}




impl ReadHolds {
    pub fn hold_catalog(&mut self, permit: Arc<dyn Any + Send + Sync>) {
        self.catalog = Some(CatalogRead { permit });
    }

    pub fn hold_custody(&mut self, permit: Arc<dyn Any + Send + Sync>, deadline: std::time::Instant) {
        self.custody = Some((CatalogRead { permit }, deadline));
    }

    pub fn custody_deadline(&self) -> Option<std::time::Instant> {
        self.custody.as_ref().map(|(_, deadline)| *deadline)
    }

    pub fn catalog_permit<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.catalog.as_ref()?.permit).downcast().ok()
    }

    pub fn certify(&mut self, read: Arc<rtdb_observe::storage_trace::CertifiedRead>) {
        self.certified = Some(read);
    }

    pub fn certified_read(&self) -> Option<&Arc<rtdb_observe::storage_trace::CertifiedRead>> {
        self.certified.as_ref()
    }

    pub fn delivery_custody(&self) -> Arc<dyn Any + Send + Sync> {
        Arc::new((
            self.catalog.clone(),
            self.custody.as_ref().map(|(read, _)| read.clone()),
            self.certified.clone(),
        ))
    }
}

impl SnapshotMemos {
    pub fn memo<T: Any + Send + Sync>(&self, create: impl FnOnce() -> T) -> Arc<T> {
        let mut memos = self.0.lock();
        Arc::clone(memos.entry(TypeId::of::<T>()).or_insert_with(|| Arc::new(create())))
            .downcast().expect("memo type matches its key")
    }
}
