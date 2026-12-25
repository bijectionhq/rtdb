use std::{any::{Any, TypeId}, collections::BTreeMap, sync::Arc};

#[derive(Default)]
pub struct SnapshotMemos(parking_lot::Mutex<BTreeMap<TypeId, Arc<dyn Any + Send + Sync>>>);

impl std::fmt::Debug for SnapshotMemos {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SnapshotMemos").finish_non_exhaustive()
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
