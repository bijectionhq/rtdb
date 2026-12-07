//! Always-compiled in-memory [`ObjectStore`] implementation with no fault hooks (Pass O §3.2, I14-10).
//!
//! It observes but never alters calls: [`MemoryStore::list_count`] and [`MemoryStore::reads_under`] count the lists
//! and object reads it has answered, so a test asserts that a path lists or reads nothing without arming a fault.

use std::{collections::BTreeMap, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use rtdb_blob::{
    error::{Error, Result},
    key::ObjectKey,
};

use crate::{
    Condition, ObjectRead, ObjectStore, PutOutcome, StoredObject, Tag, UploadStaging,
    digest_mismatch, sha256, wrong_size,
};

/// Ordinary, always-compiled in-memory [`ObjectStore`].
#[derive(Clone, Default)]
pub struct MemoryStore {
    objects: Arc<RwLock<BTreeMap<ObjectKey, Bytes>>>,
    observed: Arc<Observed>,
}

/// What a [`MemoryStore`] has answered: lists per directory and object reads per key.
#[derive(Default)]
struct Observed {
    lists: RwLock<BTreeMap<ObjectKey, u64>>,
    reads: RwLock<BTreeMap<ObjectKey, u64>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> BTreeMap<ObjectKey, Bytes> {
        self.objects.read().clone()
    }

    /// How many times `directory` has been listed.
    pub fn list_count(&self, directory: &ObjectKey) -> u64 {
        self.observed.lists.read().get(directory).copied().unwrap_or_default()
    }

    /// How many object reads have been answered, found or not, for keys under `directory`.
    pub fn reads_under(&self, directory: &ObjectKey) -> u64 {
        self.observed
            .reads
            .read()
            .iter()
            .filter(|(key, _)| key.is_under(directory))
            .map(|(_, count)| count)
            .sum()
    }
}

fn checked_range(key: &ObjectKey, range: Range<u64>, length: u64) -> Result<Range<usize>> {
    if range.start > range.end || range.end > length {
        return Err(Error::CorruptUnit {
            key: key.to_string(),
            reason: format!(
                "byte range {}..{} exceeds object length {length}",
                range.start, range.end
            ),
        });
    }
    let start = usize::try_from(range.start).map_err(|_| Error::CorruptUnit {
        key: key.to_string(),
        reason: "range start exceeds usize".into(),
    })?;
    let end = usize::try_from(range.end).map_err(|_| Error::CorruptUnit {
        key: key.to_string(),
        reason: "range end exceeds usize".into(),
    })?;
    Ok(start..end)
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let objects = self.objects.read();
        let bytes = objects
            .get(key)
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        Ok(StoredObject {
            key: key.clone(),
            size: bytes.len() as u64,
        })
    }

    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        *self.observed.reads.write().entry(key.clone()).or_default() += 1;
        let bytes = self
            .objects
            .read()
            .get(key)
            .cloned()
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => Ok(bytes),
            ObjectRead::Expecting(expected) => {
                if sha256(&bytes) != *expected {
                    return Err(digest_mismatch(key));
                }
                Ok(bytes)
            }
            ObjectRead::FreshExact(length) => {
                if bytes.len() != length {
                    return Err(wrong_size(key, length));
                }
                Ok(bytes)
            }
            ObjectRead::Range(range) => {
                Ok(bytes.slice(checked_range(key, range, bytes.len() as u64)?))
            }
        }
    }

    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        Ok(self
            .objects
            .read()
            .get(key)
            .map(|bytes| (bytes.clone(), Tag::content(bytes))))
    }

    async fn put_if(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
        condition: Condition,
        _: UploadStaging<'_>,
    ) -> Result<PutOutcome> {
        let mut objects = self.objects.write();
        match (objects.get(key), condition) {
            (Some(existing), Condition::AbsentOrIdentical) if existing == &bytes => {
                return Ok(PutOutcome::Applied(Tag::content(existing)));
            }
            (None, Condition::Absent | Condition::AbsentOrIdentical) => {}
            (Some(existing), Condition::Matches(tag)) if Tag::content(existing) == tag => {}
            _ => return Ok(PutOutcome::Conflict),
        }
        let tag = Tag::content(&bytes);
        objects.insert(key.clone(), bytes);
        Ok(PutOutcome::Applied(tag))
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let mut objects = self.objects.write();
        if objects
            .get(key)
            .is_some_and(|bytes| &Tag::content(bytes) != tag)
        {
            return Ok(false);
        }
        objects.remove(key);
        Ok(true)
    }

    async fn put_file(
        &self,
        key: &ObjectKey,
        source: &Path,
        staging: UploadStaging<'_>,
    ) -> Result<()> {
        let bytes = tokio::fs::read(source).await.map_err(|error| Error::Io {
            path: source.to_owned(),
            source: Arc::new(error),
        })?;
        self.put_staged(key, Bytes::from(bytes), staging).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        if let Some(directory) = directory {
            *self.observed.lists.write().entry(directory.clone()).or_default() += 1;
        }
        Ok(self
            .objects
            .read()
            .iter()
            .filter(|(key, _)| directory.is_none_or(|directory| key.is_under(directory)))
            .map(|(key, value)| StoredObject {
                key: key.clone(),
                size: value.len() as u64,
            })
            .collect())
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.objects.write().remove(key);
        Ok(())
    }
}
