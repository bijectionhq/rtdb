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

/// The storage owner’s catalog permit held by this snapshot.
#[derive(Clone, Debug, Default)]
pub struct ReadHolds {
    catalog: Option<CatalogRead>,
}

impl ReadHolds {
    pub fn hold_catalog(&mut self, permit: Arc<dyn Any + Send + Sync>) {
        self.catalog = Some(CatalogRead { permit });
    }

    pub fn delivery_holds(&self) -> Arc<dyn Any + Send + Sync> {
        Arc::new(self.clone())
    }
}

impl SnapshotMemos {
    #[allow(clippy::expect_used, reason = "Each memo is stored under the type id of its own value.")]
    pub fn memo<T: Any + Send + Sync>(&self, create: impl FnOnce() -> T) -> Arc<T> {
        let mut memos = self.0.lock();
        Arc::clone(memos.entry(TypeId::of::<T>()).or_insert_with(|| Arc::new(create())))
            .downcast().expect("memo type matches its key")
    }
}
