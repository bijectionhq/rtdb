use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_columnar::object_keys::PhysicalObjectName;
use rtdb_format::cow_page::{PageDescriptor, RootRef};
use rtdb_store::ObjectRead;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::cow_tree::{AllocatedPageStore, PageReader};

pub struct ObjectPageStore {
    pub store: Arc<dyn ObjectStore>,
    pub storage: Arc<BufferPool>,
    allocation: Uuid,
    next: AtomicU64,
}

impl ObjectPageStore {
    pub fn new(store: Arc<dyn ObjectStore>, storage: Arc<BufferPool>) -> Self {
        Self { store, storage, allocation: Uuid::new_v4(), next: AtomicU64::new(0) }
    }

    async fn read_page(&self, key: ObjectKey, length: u64) -> Result<Bytes> {
        let lease = if self.store.supports_scan_ranges(&key) {
            if self.storage.scan_length(&key).await? != length {
                return Err(Anomaly::fault(
                    "rtdb.storage/cow-page-length",
                    "Directory page length differs from its reference",
                ));
            }
            self.storage.get_scan_range(&key, 0..length).await?
        } else {
            self.storage.get(&key).await?
        };
        Ok(Bytes::from_owner(lease))
    }
}

#[async_trait::async_trait]
impl PageReader for ObjectPageStore {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page.object_key())?, page.length)
            .await
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for ObjectPageStore {
    async fn put_allocated(&self, _: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        let name = PhysicalObjectName {
            database_id: self.allocation,
            sequence: self.next.fetch_add(1, Ordering::Relaxed),
        };
        let key = ObjectKey::new(name.to_string())?;
        self.store.put(&key, bytes).await?;
        Ok(name)
    }
}

pub struct FreshPages<'a> {
    pub store: &'a dyn ObjectStore,
}

impl FreshPages<'_> {
    async fn read_page(&self, key: ObjectKey, length: u64) -> Result<Bytes> {
        let length = usize::try_from(length)
            .map_err(|error| Anomaly::fault("rtdb.storage/cow-page-length", error.to_string()))?;
        Ok(self.store.read_object(&key, ObjectRead::FreshExact(length)).await?)
    }
}

#[async_trait::async_trait]
impl PageReader for FreshPages<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page.object_key())?, page.length)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cow_tree::{self, Edit, NoSummary};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::cow_page::Row;
    use rtdb_testkit::memory_store::MemoryStore;

    #[tokio::test]
    async fn a_published_page_is_read_by_allocation_through_storage() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let pooled = ObjectPageStore::new(
            Arc::clone(&store),
            Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic())),
        );
        let memory = MemoryBudget::new(1 << 20);
        let row = Row {
            key: vec![0],
            value: vec![1],
        };
        let root = cow_tree::apply(
            &pooled,
            None,
            vec![Edit::Put(row.clone())],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap()
        .unwrap();
        let fresh = FreshPages {
            store: pooled.store.as_ref(),
        };
        for pages in [&pooled as &dyn PageReader, &fresh] {
            assert_eq!(
                cow_tree::scan(pages, &root, vec![0]..vec![1], &memory)
                    .await
                    .unwrap(),
                [row.clone()]
            );
        }
    }
}
