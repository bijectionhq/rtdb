//! The directory registers' [`ObjectStore`] over a provider's [`RegisterSpace`] (Pass L §3.1, §3.2).
//!
//! A provider-backed storage domain keeps its tag-CAS registers (reclaim registers, fork staging, the cell's
//! `--registers` store on S3) in the provider's `registers/` prefix, never in its unit space: every write is a
//! create-only `create` or a tag-CAS `replace`, and every removal is a tagged delete.

use std::{path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{
    CreateOutcome, ReadContextSource, RegisterSpace, ReplaceOutcome,
    error::{Error, Result},
    key::ObjectKey,
};

use crate::{Condition, ObjectRead, ObjectStore, PutOutcome, StoredObject, Tag, UploadStaging};

/// An [`ObjectStore`] whose every key is a register in one provider [`RegisterSpace`].
#[derive(Clone)]
pub struct RegisterSpaceStore {
    space: RegisterSpace,
    read: ReadContextSource,
}

impl RegisterSpaceStore {
    pub fn new(space: RegisterSpace) -> Self {
        Self { space, read: ReadContextSource::fixed(rtdb_blob::ReadContext::foreground()) }
    }
}

fn observed(tag: &rtdb_blob::Tag, bytes: &[u8]) -> Tag {
    Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
        .unwrap_or_else(|| Tag::content(bytes))
}

fn expected(tag: &Tag) -> rtdb_blob::Tag {
    rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
        .unwrap_or_else(|| rtdb_blob::Tag::new(""))
}

#[async_trait]
impl ObjectStore for RegisterSpaceStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let Some((bytes, _)) = self.space.get_tagged(key, &self.read.current()).await? else {
            return Err(Error::MissingObject(key.to_string()));
        };
        Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 })
    }

    async fn read_object(&self, key: &ObjectKey, _read: ObjectRead<'_>) -> Result<Bytes> {
        self.space.get_tagged(key, &self.read.current()).await?.map(|(bytes, _)| bytes)
            .ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        Ok(self.space.get_tagged(key, &self.read.current()).await?.map(|(bytes, tag)| {
            let tag = observed(&tag, &bytes);
            (bytes, tag)
        }))
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition, _: UploadStaging<'_>) -> Result<PutOutcome> {
        match condition {
            Condition::Absent => match self.space.create(key, bytes.clone()).await? {
                CreateOutcome::Created(tag) => Ok(PutOutcome::Applied(observed(&tag, &bytes))),
                CreateOutcome::Occupied => Ok(PutOutcome::Conflict),
            },
            // An identical register value is a completed retry of the same create.
            Condition::AbsentOrIdentical => match self.space.create(key, bytes.clone()).await? {
                CreateOutcome::Created(tag) => Ok(PutOutcome::Applied(observed(&tag, &bytes))),
                CreateOutcome::Occupied => match self.space.get_tagged(key, &self.read.current()).await? {
                    Some((existing, tag)) if existing == bytes => Ok(PutOutcome::Applied(observed(&tag, &bytes))),
                    Some(_) | None => Ok(PutOutcome::Conflict),
                },
            },
            Condition::Matches(tag) => match self.space.replace(key, &expected(&tag), bytes.clone()).await? {
                ReplaceOutcome::Replaced(tag) => Ok(PutOutcome::Applied(observed(&tag, &bytes))),
                ReplaceOutcome::Conflict => Ok(PutOutcome::Conflict),
            },
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        self.space.delete_tagged(key, &expected(tag)).await
    }

    /// A register holds a small value written by `put_if`; a file is never a register.
    async fn put_file(&self, key: &ObjectKey, _source: &Path, _: UploadStaging<'_>) -> Result<()> {
        Err(Error::InvalidKey(key.to_string()))
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let mut entries: Vec<StoredObject> = self.space.list_all(directory, &self.read.current()).await?
            .into_iter().map(|meta| StoredObject { key: meta.key, size: meta.size }).collect();
        // `ObjectStore::list` is ordered; a provider listing is not (Pass L §3.1), so the consumer sorts.
        entries.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
        Ok(entries)
    }

    /// Removes the register's current value, or confirms it absent: a value replaced between the read and the
    /// tagged delete stands.
    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        if let Some((_, tag)) = self.space.get_tagged(key, &self.read.current()).await? {
            self.space.delete_tagged(key, &tag).await?;
        }
        Ok(())
    }

    fn bind_read_context(&self, source: &ReadContextSource) -> Option<Arc<dyn ObjectStore>> {
        Some(Arc::new(Self { space: self.space.clone(), read: self.read.overlay(source) }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{fork_upload::{ForkUpload, staging::{ForkStaging, ForkStagingPhase}}, register::{Db, RegisterStore}};
    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
    use uuid::Uuid;

    fn provider_registers() -> RegisterStore {
        let (opened, _) = MemoryBlobStore::new("ns-registers").open_with_retirement(&StorageRoot::root()).unwrap();
        RegisterStore::new(Arc::new(RegisterSpaceStore::new(opened.registers)))
    }

    #[tokio::test]
    async fn a_register_on_a_provider_is_created_swapped_and_removed_only_under_its_observed_tag() {
        let store = RegisterSpaceStore::new(
            MemoryBlobStore::new("ns-cas").open_with_retirement(&StorageRoot::root()).unwrap().0.registers,
        );
        let key = ObjectKey::new("placed-reclaim/domain/reclaim/x").unwrap();
        let PutOutcome::Applied(first) = store.put_if(&key, Bytes::from_static(b"a"), Condition::Absent, UploadStaging::Plain).await.unwrap() else {
            panic!("an absent register is created");
        };
        assert_eq!(store.put_if(&key, Bytes::from_static(b"b"), Condition::Absent, UploadStaging::Plain).await.unwrap(), PutOutcome::Conflict);
        assert!(matches!(store.put_if(&key, Bytes::from_static(b"a"), Condition::AbsentOrIdentical, UploadStaging::Plain).await.unwrap(), PutOutcome::Applied(_)),
            "an identical value is a completed retry");
        let PutOutcome::Applied(second) = store.put_if(&key, Bytes::from_static(b"b"), Condition::Matches(first.clone()), UploadStaging::Plain).await.unwrap() else {
            panic!("a swap under the observed tag lands");
        };
        assert_eq!(store.put_if(&key, Bytes::from_static(b"c"), Condition::Matches(first.clone()), UploadStaging::Plain).await.unwrap(), PutOutcome::Conflict);
        assert!(!store.delete_tagged(&key, &first).await.unwrap(), "a stale tag removes nothing");
        assert!(store.delete_tagged(&key, &second).await.unwrap());
        assert!(store.get_tagged(&key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn fork_staging_registers_live_in_a_providers_register_space() {
        let registers = provider_registers();
        let staging = ForkStaging::new(&registers, "domain", Db(Uuid::from_u128(1))).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt, 50).await.unwrap();
        let writer = staging.start(prepared).await.unwrap();
        let upload = ForkUpload {
            id: Uuid::from_u128(3),
            key: ObjectKey::new("~objects/a/0").unwrap(),
            length: 1,
            digest: [0; 32],
            fence: crate::fork_upload::ForkUploadFence::LocalLock,
        };
        writer.admit(&upload).await.unwrap();
        assert!(staging.has_writers().await.unwrap(), "the open attempt is listed from the register space");
        writer.resolved(&upload).await.unwrap();
        writer.finish().await.unwrap();
        let observed = staging.observe(attempt).await.unwrap().unwrap();
        assert_eq!(observed.value, ForkStagingPhase::Finished);
        staging.settle(attempt, &observed).await.unwrap();
        assert!(staging.observe(attempt).await.unwrap().is_none());
        assert!(!staging.has_writers().await.unwrap());
    }
}
