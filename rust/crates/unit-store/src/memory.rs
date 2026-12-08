//! The unit-store port over the always-compiled in-memory object store (Pass O §3.2, I14-10).
//!
//! A memory unit is stored as its plain bytes: memory has no provider seal, cache or local file to offer.

use std::path::Path;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::error::{Error, Result};
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_store::{ObjectStore as _, UploadStaging, memory::MemoryStore};

use crate::{ObjectStore, ReservedReads, StoredUnit, unit_name::UnitName};

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let stored = StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }

    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| Error::Task(error.to_string()))??;
        self.put_file(name.key(), source, UploadStaging::Plain).await?;
        Ok(StoredUnit { sha256, length, sealed: None })
    }
}

impl ReservedReads for MemoryStore {
    // The map hands readers owned bytes before the atomic removal.
    fn permits_shared_read_cache(&self) -> bool { true }
}

#[async_trait]
impl<S> ObjectStore for rtdb_store::faulty::Faulty<S>
where
    S: rtdb_store::ObjectStore + 'static,
    Self: rtdb_store::ObjectStore,
{
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let stored = StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }

    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| Error::Task(error.to_string()))??;
        self.put_file(name.key(), source, UploadStaging::Plain).await?;
        Ok(StoredUnit { sha256, length, sealed: None })
    }
}

impl<S> ReservedReads for rtdb_store::faulty::Faulty<S>
where
    S: rtdb_store::ObjectStore + 'static,
    Self: rtdb_store::ObjectStore,
{
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;

    use super::*;

    #[tokio::test]
    async fn a_memory_unit_reads_back_its_plain_bytes_and_digest() {
        let store = MemoryStore::new();
        let name = UnitName::new(rtdb_blob::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = store.put_unit(&name, ObjectForm::Opaque, bytes.clone()).await.unwrap();
        assert_eq!(stored.sha256, rtdb_store::sha256(&bytes));
        assert_eq!(stored.length, bytes.len() as u64);
        assert_eq!(store.read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
        assert!(store.permits_shared_read_cache());
    }
}
