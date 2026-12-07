use std::{collections::BTreeMap, path::Path};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

use crate::{Condition, ObjectRead, ObjectStore, PutOutcome, StoredObject, Tag, UploadStaging};

#[derive(Default)]
pub(super) struct MemoryStore(parking_lot::Mutex<BTreeMap<ObjectKey, Bytes>>);

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        Ok(self.0.lock().get(key).map(|bytes| (bytes.clone(), Tag::content(bytes))))
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition, _: UploadStaging<'_>) -> Result<PutOutcome> {
        let mut objects = self.0.lock();
        match (condition, objects.get(key)) {
            (Condition::Absent | Condition::AbsentOrIdentical, None) => {}
            (Condition::AbsentOrIdentical, Some(current)) if current == &bytes =>
                return Ok(PutOutcome::Applied(Tag::content(current))),
            (Condition::Matches(tag), Some(current)) if tag == Tag::content(current) => {}
            _ => return Ok(PutOutcome::Conflict),
        }
        let tag = Tag::content(&bytes);
        objects.insert(key.clone(), bytes);
        Ok(PutOutcome::Applied(tag))
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let mut objects = self.0.lock();
        if objects.get(key).is_some_and(|bytes| &Tag::content(bytes) != tag) { return Ok(false); }
        objects.remove(key);
        Ok(true)
    }

    async fn head(&self, _: &ObjectKey) -> Result<StoredObject> { unreachable!() }
    async fn read_object(&self, key: &ObjectKey, _: ObjectRead<'_>) -> Result<Bytes> {
        self.get_tagged(key).await?.map(|(bytes, _)| bytes).ok_or_else(|| Error::MissingObject(key.to_string()))
    }
    async fn put_file(&self, _: &ObjectKey, _: &Path, _: UploadStaging<'_>) -> Result<()> { unreachable!() }
    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.0.lock().remove(key);
        Ok(())
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        Ok(self.0.lock().iter().filter(|(key, _)| directory.is_none_or(|directory| key.is_under(directory)))
            .map(|(key, bytes)| StoredObject { key: key.clone(), size: bytes.len() as u64 }).collect())
    }
}
