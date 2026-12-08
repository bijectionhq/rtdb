//! The cell's registers in an S3 bucket: compare-and-set over the provider's register space.

use std::path::Path;
use std::sync::Arc;

use rtdb_blob::{CreateOutcome, ReplaceOutcome, StorageRoot};
use rtdb_effects::Effects;
use rtdb_store::ObjectStore;
use rtdb_value::error::Result;

use crate::deployment::S3Location;

/// The registers under `location`, with conditional puts.
pub(super) async fn s3(location: &S3Location, effects: &Effects) -> Result<Arc<dyn ObjectStore>> {
    let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
    let mut cfg = rtdb_s3::S3Config::new(location.bucket.clone());
    cfg.region = aws.region().map(|r| r.as_ref().to_owned());
    cfg.endpoint = aws.endpoint_url().map(str::to_owned);
    let creds = Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_env_chain(Arc::clone(effects.wall())).await?);
    let storage_root = match location.prefix.as_deref() {
        None | Some("") => StorageRoot::root(),
        Some(prefix) => StorageRoot::parse(prefix)?,
    };
    let opened = cfg.open(creds, rtdb_blob::IoRegion::new(), &storage_root).await?;
    Ok(Arc::new(RegisterSpaceStore(
        opened.registers,
        rtdb_blob::ReadContextSource::fixed(rtdb_blob::ReadContext::foreground()),
    )))
}

struct RegisterSpaceStore(rtdb_blob::RegisterSpace, rtdb_blob::ReadContextSource);

#[async_trait::async_trait]
impl rtdb_store::ObjectStore for RegisterSpaceStore {
    async fn head(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<rtdb_store::StoredObject> {
        let ctx = self.1.current();
        let Some((bytes, _)) = self.0.get_tagged(key, &ctx).await? else {
            return Err(rtdb_blob::Error::MissingObject(key.to_string()));
        };
        Ok(rtdb_store::StoredObject { key: key.clone(), size: bytes.len() as u64 })
    }
    async fn read_object(&self, key: &rtdb_blob::ObjectKey, _read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::Result<bytes::Bytes> {
        let ctx = self.1.current();
        self.0.get_tagged(key, &ctx).await?.map(|(b, _)| b)
            .ok_or_else(|| rtdb_blob::Error::MissingObject(key.to_string()))
    }
    async fn get_tagged(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        let ctx = self.1.current();
        Ok(self.0.get_tagged(key, &ctx).await?.map(|(b, t)| (b, rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&b)))))
    }
    async fn put_if(&self, key: &rtdb_blob::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition, _: rtdb_store::UploadStaging<'_>) -> rtdb_blob::Result<rtdb_store::PutOutcome> {
        match condition {
            rtdb_store::Condition::Absent | rtdb_store::Condition::AbsentOrIdentical => {
                match self.0.create(key, bytes.clone()).await? {
                    CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
            rtdb_store::Condition::Matches(tag) => {
                let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                    .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                match self.0.replace(key, &blob_tag, bytes.clone()).await? {
                    ReplaceOutcome::Replaced(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned)).unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    ReplaceOutcome::Conflict => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
        }
    }
    async fn delete_tagged(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_store::Tag) -> rtdb_blob::Result<bool> {
        let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
            .unwrap_or_else(|| rtdb_blob::Tag::new(""));
        self.0.delete_tagged(key, &blob_tag).await
    }
    async fn put_file(&self, key: &rtdb_blob::ObjectKey, source: &Path, _: rtdb_store::UploadStaging<'_>) -> rtdb_blob::Result<()> {
        let bytes = std::fs::read(source).map_err(|error| rtdb_blob::Error::io(source, error))?;
        let _ = self.0.create(key, bytes::Bytes::from(bytes)).await?;
        Ok(())
    }
    async fn list(&self, directory: Option<&rtdb_blob::ObjectKey>) -> rtdb_blob::Result<Vec<rtdb_store::StoredObject>> {
        let ctx = self.1.current();
        let entries = self.0.list_all(directory, &ctx).await?;
        Ok(entries.into_iter().map(|m| rtdb_store::StoredObject { key: m.key, size: m.size }).collect())
    }
    async fn delete(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<()> {
        let ctx = self.1.current();
        if let Some((_, tag)) = self.0.get_tagged(key, &ctx).await? {
            let _ = self.0.delete_tagged(key, &tag).await?;
        }
        Ok(())
    }
    fn bind_read_context(&self, source: &rtdb_blob::ReadContextSource) -> Option<Arc<dyn rtdb_store::ObjectStore>> {
        Some(Arc::new(RegisterSpaceStore(self.0.clone(), self.1.overlay(source))))
    }
}
