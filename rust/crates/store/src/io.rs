use std::path::Path;

use async_trait::async_trait;
use bytes::Bytes;

use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

use crate::{ObjectObservation, ObjectRead, ObservedRead, Condition, PutOutcome, Tag, TaggedRead, StoredObject, UploadStaging, digest_mismatch, wrong_size};

/// Writes an opaque publication unit and returns the digest of the bytes as stored.
#[async_trait]
pub trait OpaqueUnitWriter: Send + Sync {
    async fn put_opaque_unit(&self, key: ObjectKey, bytes: Bytes) -> Result<[u8; 32]>;
}

/// The byte operations a store performs on its caller's task.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject>;
    /// Reads current metadata for the key from the backing provider.
    /// The default is suitable when `head` already obtains current provider metadata.
    /// Store wrappers must forward this request to the wrapped store's `head_fresh`.
    /// A missing key returns `Error::MissingObject`.
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> { self.head(key).await }
    /// A fresh metadata read, with a provider version when the store can observe one.
    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> {
        Ok(ObjectObservation { value: self.head_fresh(key).await?, version: None })
    }
    /// Reads an object's bytes as `read` asks; see [`ObjectRead`] for what each variant may be served from.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes>;
    /// Reads bytes with the physical version from the response supplying them, where the store can identify it.
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> {
        unobserved(self, key, read).await
    }
    /// The object's size and its last `length` bytes, or all of it where it is shorter.
    /// A provider that can answer both in one request overrides this; the default asks for the size first.
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let size = self.head(key).await?.size;
        Ok((size, self.read_object(key, ObjectRead::Range(size.saturating_sub(length)..size)).await?))
    }

    /// Fresh bytes and their conditional-write token from the same observation.
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>>;

    /// A provider may skip transferring a body when the reader already holds its tag.
    async fn read_tagged(&self, key: &ObjectKey, known: &Tag) -> Result<TaggedRead> {
        Ok(match self.get_tagged(key).await? {
            None => TaggedRead::Missing,
            Some((_, tag)) if &tag == known => TaggedRead::Unchanged,
            Some((bytes, tag)) => TaggedRead::Changed(bytes, tag),
        })
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition, staging: UploadStaging<'_>) -> Result<PutOutcome>;

    /// Fences the exact fork upload and verifies the payload under its authenticated provider key.
    async fn settle_fork_upload(&self, upload: &crate::fork_upload::ForkUpload) -> Result<crate::fork_upload::UploadOutcome> {
        Err(upload.invalid_provider())
    }

    /// Deletes the tagged object, or confirms it is already absent.
    async fn delete_tagged(&self, _key: &ObjectKey, _tag: &Tag) -> Result<bool> {
        Err(Error::Closed("The store does not support conditional deletion".into()))
    }
    /// Publishes an immutable object, accepting an identical existing object as a completed retry.
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        self.put_staged(key, bytes, UploadStaging::Plain).await
    }
    /// Publishes an immutable object with an explicit fork-staging context.
    async fn put_staged(&self, key: &ObjectKey, bytes: Bytes, staging: UploadStaging<'_>) -> Result<()> {
        self.put_if(key, bytes, Condition::AbsentOrIdentical, staging).await?.publication(key).map(drop)
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<()>;
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<Option<rtdb_value::position::PhysicalObjectPublication>> {
        self.put_file(key, source, staging).await?;
        Ok(None)
    }
    /// Returns the object names reported under a directory, ordered lexicographically.
    /// A listing may observe concurrent writes or deletions while enumerating the names.
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>>;
    /// Lists at most `limit` keys strictly after `after` within `directory`, in key order.
    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> {
        Ok(self.list(Some(directory)).await?.into_iter()
            .filter(|object| after.is_none_or(|after| &object.key > after)).take(limit).collect())
    }
    async fn delete(&self, key: &ObjectKey) -> Result<()>;

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        self.put(destination, self.read_object(source, ObjectRead::Whole).await?).await
    }

    /// Returns a view of this store whose reads run under `source` instead of task-locals
    /// (Pass G §3.2). Stores backed by an [`rtdb_blob::IoRegion`] or [`rtdb_blob::BlobStore`]
    /// override this to propagate the caller's lease, held view, class, cancellation and
    /// retained owners.
    fn bind_read_context(
        &self,
        _source: &rtdb_blob::ReadContextSource,
    ) -> Option<std::sync::Arc<dyn ObjectStore>> {
        None
    }
}

#[async_trait]
impl<S: ObjectStore + ?Sized> ObjectStore for std::sync::Arc<S> {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> { (**self).head(key).await }
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> { (**self).head_fresh(key).await }
    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> { (**self).observe_head(key).await }
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> { (**self).read_object(key, read).await }
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> { (**self).observe_object(key, read).await }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> { (**self).get_tail(key, length).await }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> { (**self).get_tagged(key).await }
    async fn read_tagged(&self, key: &ObjectKey, known: &Tag) -> Result<TaggedRead> { (**self).read_tagged(key, known).await }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition, staging: UploadStaging<'_>) -> Result<PutOutcome> { (**self).put_if(key, bytes, condition, staging).await }
    async fn settle_fork_upload(&self, upload: &crate::fork_upload::ForkUpload) -> Result<crate::fork_upload::UploadOutcome> { (**self).settle_fork_upload(upload).await }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> { (**self).delete_tagged(key, tag).await }
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> { (**self).put(key, bytes).await }
    async fn put_staged(&self, key: &ObjectKey, bytes: Bytes, staging: UploadStaging<'_>) -> Result<()> { (**self).put_staged(key, bytes, staging).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<()> { (**self).put_file(key, source, staging).await }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<Option<rtdb_value::position::PhysicalObjectPublication>> { (**self).put_file_with_publication(key, source, staging).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { (**self).list(directory).await }
    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> { (**self).list_page(directory, after, limit).await }
    async fn delete(&self, key: &ObjectKey) -> Result<()> { (**self).delete(key).await }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { (**self).copy(source, destination).await }
    fn bind_read_context(&self, source: &rtdb_blob::ReadContextSource) -> Option<std::sync::Arc<dyn ObjectStore>> { (**self).bind_read_context(source) }
}

/// [`ObjectRead::Expecting`] for a store whose tiers check no digest: a whole read, checked here.
pub async fn read_expecting<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, sha256: &[u8; 32]) -> Result<Bytes> {
    let bytes = store.read_object(key, ObjectRead::Whole).await?;
    if crate::sha256(&bytes) != *sha256 { return Err(digest_mismatch(key)); }
    Ok(bytes)
}

/// [`ObjectRead::FreshExact`] for a store whose provider cannot check the size in the same response.
pub async fn read_fresh_exact<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, length: usize) -> Result<Bytes> {
    if store.head_fresh(key).await?.size != length as u64 {
        return Err(wrong_size(key, length));
    }
    let bytes = store.read_object(key, ObjectRead::Fresh).await?;
    if bytes.len() != length { return Err(wrong_size(key, length)); }
    Ok(bytes)
}

/// An [`ObservedRead`] for a store that can identify no physical version: the matching [`ObjectRead`], unversioned.
pub async fn unobserved<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> {
    let value = match read {
        ObservedRead::Exact(length) => store.read_object(key, ObjectRead::FreshExact(length)).await?,
        ObservedRead::Range(range) => store.read_object(key, ObjectRead::Range(range)).await?,
    };
    Ok(ObjectObservation { value, version: None })
}
