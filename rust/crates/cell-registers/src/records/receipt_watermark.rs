use std::{ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{
    BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
    StagePayload, Tag, UploadToken, memory::MemoryBlobStore,
};
use rtdb_unit_contract::{StorageRoot, error::Result, key::ObjectKey};
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::Pool;

use crate::records::ControlRecords;

pub fn advance_after_write(
    blob: &Arc<MemoryBlobStore>, register: &RegisterKey, pool: Pool, through_millis: i64,
) -> ControlRecords {
    let root = StorageRoot::root();
    let (plain, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
    let trigger = plain.registers.qualify(&ObjectKey::new(register.as_str()).unwrap()).unwrap();
    let (decorated, _) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root, |inner| Arc::new(AdvanceWatermark {
        inner, trigger, records: ControlRecords::new(plain.registers), pool, through_millis,
    })).unwrap();
    ControlRecords::new(decorated.registers)
}

struct AdvanceWatermark {
    inner: Arc<dyn BlobStore>,
    trigger: ObjectKey,
    records: ControlRecords,
    pool: Pool,
    through_millis: i64,
}

impl AdvanceWatermark {
    async fn after_write(&self, key: &ObjectKey) {
        if key == &self.trigger {
            self.records.advance_receipt_watermark(&self.pool, self.through_millis).await.unwrap();
        }
    }
}

#[async_trait]
impl BlobStore for AdvanceWatermark {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let outcome = self.inner.create(key, bytes).await?;
        if matches!(outcome, CreateOutcome::Created(_)) {
            self.after_write(key).await;
        }
        Ok(outcome)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let outcome = self.inner.replace(key, tag, bytes).await?;
        if matches!(outcome, ReplaceOutcome::Replaced(_)) {
            self.after_write(key).await;
        }
        Ok(outcome)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
    async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}
