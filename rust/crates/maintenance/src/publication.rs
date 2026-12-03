use std::sync::Arc;
use async_trait::async_trait;
use rtdb_format::log::proto;
use rtdb_index::{PartitionState, PartitionValue, catalog::{BoundedCatalog, Decision}};
use rtdb_types::{Result, TableRef, Timestamp, kernel::ObjectName};
use tokio_util::sync::CancellationToken;

pub trait SnapshotSource: Send + Sync {
    fn snapshot(&self) -> Arc<PartitionValue>;
}

impl SnapshotSource for PartitionState {
    fn snapshot(&self) -> Arc<PartitionValue> { self.value() }
}

/// The database's current bounded catalog, which compaction plans over.
pub trait CatalogSource: Send + Sync {
    fn catalog(&self) -> Arc<BoundedCatalog>;
}

#[async_trait]
pub trait CompactionPublisher: Send + Sync {
    /// Submits the job's `Publish{inputs, outputs}` to the writer and returns the catalog's verdict once read back.
    /// `AlreadyApplied`, `InputNotLive` and `ErasedSincePlan` are outcomes, not errors: the outputs become orphans.
    async fn publish(&self, publication: proto::Publication) -> Result<Decision>;
}

#[async_trait]
pub trait RemovalPublisher: Send + Sync {
    /// Appends `Removed{names}` once the collector's grants for them have committed.
    /// Term teardown must fail both queued and appended requests that have not completed.
    async fn remove(&self, names: Vec<ObjectName>) -> Result<()>;
}

/// Selects the tables of retired relations that collection may now supersede, and publishes their retirement (gc.allium: RetireDueTables).
#[async_trait]
pub trait TableRetirements: Send + Sync {
    /// The tables whose relations' retention has passed and which nothing still reads, with the time they retire at; none when there are no such tables.
    async fn due(&self, cancellation: &CancellationToken) -> Result<Option<(Vec<TableRef>, Timestamp)>>;
    /// Completes once this term's installed replica prefix applies the retirement.
    async fn retire(&self, tables: Vec<TableRef>, as_of: Timestamp) -> Result<()>;
}
