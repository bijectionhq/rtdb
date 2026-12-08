use std::sync::Arc;
use async_trait::async_trait;
use rtdb_fold_persisted::catalog::PublishRecord;
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_fold_persisted::catalog::Decision;
use rtdb_value::error::Result;

/// The database's current bounded catalog, which compaction plans over.
pub trait CatalogSource: Send + Sync {
    fn catalog(&self) -> Arc<BoundedCatalog>;
}

#[async_trait]
pub trait CompactionPublisher: Send + Sync {
    /// Submits the job's `Publish{inputs, outputs}` to the writer and returns the catalog's verdict once read back.
    /// `AlreadyApplied`, `InputNotLive` and `ErasedSincePlan` are outcomes, not errors: the outputs become orphans.
    async fn publish(&self, publication: PublishRecord) -> Result<Decision>;
}
