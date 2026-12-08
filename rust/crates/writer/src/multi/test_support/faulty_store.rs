//! A store that fails a chosen put once, for tests of what a failed publish leaves behind.

use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_store::ObjectStore;
use rtdb_store::memory::MemoryStore;

/// A [`MemoryStore`] behind a fault: [`Self::fail_next_put`] arms it, and the next put of an object whose key contains the
/// armed text fails once, with the store unchanged, as an unreachable provider would. Every other call reaches the
/// memory store as it is.
pub struct FaultyStore {
    inner: Arc<MemoryStore>,
    armed: Mutex<Option<String>>,
    failures: AtomicU64,
}

impl FaultyStore {
    /// `inner` behind a fault that is not armed.
    pub fn over(inner: Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(Self { inner, armed: Mutex::new(None), failures: AtomicU64::new(0) })
    }

    /// Fails the next put of an object whose key contains `key_contains`, once. A put that does not match passes, and
    /// leaves the fault armed.
    pub fn fail_next_put(&self, key_contains: &str) {
        *self.armed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(key_contains.to_owned());
    }

    /// Disarms the fault, if it was not used.
    pub fn disarm(&self) {
        *self.armed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    /// How many puts the fault has failed.
    pub fn failures(&self) -> u64 { self.failures.load(Ordering::SeqCst) }

    fn check(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> {
        let mut armed = self.armed.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if armed.as_deref().is_some_and(|needle| key.as_str().contains(needle)) {
            *armed = None;
            self.failures.fetch_add(1, Ordering::SeqCst);
            return Err(rtdb_blob::error::Error::Remote { key: key.to_string(), message: "The store failed this put once".into() });
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultyStore {
    async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.inner.head(key).await }

    async fn head_fresh(&self, key: &ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.inner.head_fresh(key).await }

    async fn read_object(&self, key: &ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
        self.inner.read_object(key, read).await
    }

    async fn get_tail(&self, key: &ObjectKey, length: u64) -> rtdb_blob::error::Result<(u64, Bytes)> { self.inner.get_tail(key, length).await }

    async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(Bytes, rtdb_store::Tag)>> { self.inner.get_tagged(key).await }

    async fn put_if(
        &self, key: &ObjectKey, bytes: Bytes, condition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>,
    ) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> {
        self.check(key)?;
        self.inner.put_if(key, bytes, condition, staging).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> {
        self.check(key)?;
        self.inner.put_file(key, source, staging).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.inner.list(directory).await }

    async fn list_page(
        &self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize,
    ) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> {
        self.inner.list_page(directory, after, limit).await
    }

    async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> { self.inner.delete(key).await }
}
