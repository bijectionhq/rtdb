use async_trait::async_trait;
use bytes::Bytes;
use rtdb_format::database::proto::DatabaseConfig;
use rtdb_node::{DatabaseStorage, LogAccess, OpenedLogs, ResourceFactory};
use rtdb_storage::{ObjectKey, ObjectStore, ReadReservation, RetainedBytes, StoredObject};
use rtdb_storage::ReservedReads;
use std::{ops::Range, path::Path, sync::{Arc, atomic::{AtomicU64, Ordering}}};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Reads { bytes: AtomicU64, calls: AtomicU64 }
impl Reads {
    pub fn snapshot(&self) -> (u64, u64) { (self.bytes.load(Ordering::SeqCst), self.calls.load(Ordering::SeqCst)) }
    fn record(&self, bytes: usize) { self.bytes.fetch_add(bytes as u64, Ordering::SeqCst); self.calls.fetch_add(1, Ordering::SeqCst); }
}
pub(super) struct CountingResources { pub inner: Arc<dyn ResourceFactory>, pub reads: Arc<Reads> }
#[async_trait]
impl ResourceFactory for CountingResources {
    fn lineage_secrets(&self) -> rtdb_types::Result<Arc<dyn rtdb_types::LineageSecrets>> { self.inner.lineage_secrets() }
    fn validate(&self, name: &str, configuration: &DatabaseConfig) -> rtdb_types::Result<()> { self.inner.validate(name, configuration) }
    async fn open_storage(&self, name: &str, configuration: &DatabaseConfig) -> rtdb_types::Result<DatabaseStorage> {
        let mut resources = self.inner.open_storage(name, configuration).await?;
        resources.store = Arc::new(CountingStore { inner: resources.store, reads: self.reads.clone() });
        Ok(resources)
    }
    async fn open_logs(&self, name: &str, configuration: &DatabaseConfig, access: LogAccess, cancellation: CancellationToken, storage: &DatabaseStorage) -> rtdb_types::Result<OpenedLogs> { self.inner.open_logs(name, configuration, access, cancellation, storage).await }
    async fn close(&self) -> rtdb_types::Result<()> { self.inner.close().await }
}
struct CountingStore { inner: Arc<dyn ObjectStore>, reads: Arc<Reads> }
#[async_trait]
impl ObjectStore for CountingStore {
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> { self.inner.head(key).await }
    async fn head_fresh(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> { self.inner.head_fresh(key).await }
    async fn get_expecting(&self, key: &ObjectKey, sha256: &[u8; 32]) -> rtdb_storage::Result<Bytes> {
        let bytes = self.inner.get_expecting(key, sha256).await?; self.reads.record(bytes.len()); Ok(bytes)
    }
    async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &rtdb_storage::ExpectedObject) -> rtdb_storage::Result<Bytes> {
        let bytes = self.inner.get_expecting_sealed(key, expected).await?; self.reads.record(bytes.len()); Ok(bytes)
    }
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &rtdb_storage::ExpectedObject) -> rtdb_storage::Result<()> {
        self.inner.prefetch_sealed(key, expected).await
    }
    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        let bytes = self.inner.get(key).await?; self.reads.record(bytes.len()); Ok(bytes)
    }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
        let bytes = self.inner.get_range(key, range).await?; self.reads.record(bytes.len()); Ok(bytes)
    }
    async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_storage::Precondition)
        -> rtdb_storage::Result<Option<rtdb_types::PhysicalObjectPublication>> { self.inner.write(key, bytes, precondition).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> rtdb_storage::Result<()> { self.inner.put_file(key, source).await }
    async fn put_unit(&self, name: &rtdb_storage::UnitName, form: rtdb_storage::ObjectForm, bytes: Bytes) -> rtdb_storage::Result<rtdb_storage::StoredUnit> { self.inner.put_unit(name, form, bytes).await }
    async fn put_unit_file(&self, name: &rtdb_storage::UnitName, form: rtdb_storage::ObjectForm, source: &Path) -> rtdb_storage::Result<rtdb_storage::StoredUnit> { self.inner.put_unit_file(name, form, source).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> { self.inner.delete(key).await }
}

#[async_trait::async_trait]
impl ReservedReads for CountingStore {
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
        let bytes = self.inner.reserved_reads().get_reserved_range(key, range, reservation).await?; self.reads.record(bytes.len()); Ok(bytes)
    }
}
