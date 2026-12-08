//! An in-memory object store whose every call is an effect the deterministic scheduler delivers.

use std::path::Path;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_columnar::object_keys::ObjectId;
use rtdb_store::{ExpectedObject, ObjectRead, ObjectStore as _, StoredObject, memory::MemoryStore};
use rtdb_unit_store::{ObjectStore, ReservedReads};

use crate::scheduler::{Effect, Io, Owner};

/// A fresh in-memory store whose reads, writes, lists and deletes each complete only when `io` delivers them.
pub struct ScheduledObjects {
    io: Io,
    store: MemoryStore,
}

impl ScheduledObjects {
    pub fn new(io: Io) -> Self {
        Self { io, store: MemoryStore::default() }
    }

    async fn complete(&self, operation: &str, key: Option<&ObjectKey>) -> rtdb_blob::error::Result<()> {
        let endpoint = key.map_or("objects", |key| {
            let path = key.as_str();
            // An epoch's allocation sequence is stable while its encrypted digest varies by run.
            if path.parse::<ObjectId>().is_ok() {
                path.rsplit_once('/').expect("canonical object path").0
            } else {
                path
            }
        });
        self.io
            .complete(Effect::new(Owner::Rtdb, endpoint, operation))
            .await
            .map_err(|error| StorageError::Task(error.to_string()))
    }
}

#[async_trait]
impl rtdb_store::ObjectStore for ScheduledObjects {

    async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<StoredObject> {
        self.complete("object.head", Some(key)).await?;
        self.store.head(key).await
    }

    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
        match read {
            ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            ObjectRead::Range(range) => {
                self.complete("object.get_range", Some(key)).await?;
                self.store.read_object(key, ObjectRead::Range(range)).await
            }
            read => {
                self.complete("object.get", Some(key)).await?;
                self.store.read_object(key, read).await
            }
        }
    }

    async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        self.complete("object.get", Some(key)).await?;
        self.store.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> {
        self.complete("object.put", Some(key)).await?;
        let written = self.store.put_if(key, bytes, precondition, staging).await?;
        self.complete("object.put.reply", Some(key)).await?;
        Ok(written)
    }

    async fn put_file(&self, _: &ObjectKey, _: &Path, _: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> {
        Err(StorageError::Task(
            "The DST object store accepts only in-memory publications".to_owned(),
        ))
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_blob::error::Result<Vec<StoredObject>> {
        self.complete("object.list", directory).await?;
        self.store.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> {
        self.complete("object.delete", Some(key)).await?;
        self.store.delete(key).await
    }
}

#[async_trait]
impl ObjectStore for ScheduledObjects {

    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        self.complete("object.put", Some(name.key())).await?;
        let stored = self.store.put_unit(name, form, bytes).await?;
        self.complete("object.put.reply", Some(name.key())).await?;
        Ok(stored)
    }
    async fn put_unit_file(&self, _: &rtdb_unit_store::unit_name::UnitName, _: rtdb_columnar::page_layout::ObjectForm, _: &Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        Err(StorageError::Task("The DST object store accepts only in-memory publications".to_owned()))
    }

}

#[async_trait::async_trait]
impl ReservedReads for ScheduledObjects {
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> rtdb_blob::error::Result<()> {
        self.store.prefetch_sealed(key, expected).await
    }
    fn permits_shared_read_cache(&self) -> bool { self.store.permits_shared_read_cache() }
}
