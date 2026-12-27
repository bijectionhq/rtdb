use rtdb_store::register::RegisterStore;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use bytes::Bytes;
use rtdb_blob::{
    BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
    StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
};

struct CyclicInventory {
    inner: Arc<dyn BlobStore>,
    requests: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl BlobStore for CyclicInventory {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(&self, _: Option<&ObjectKey>, continuation: Option<&ListContinuation>, _: usize, _: &ReadContext) -> BlobResult<ListPage> {
        let index = self.requests.fetch_add(1, Ordering::SeqCst);
        assert_eq!(continuation.map(ListContinuation::as_str), [None, Some("z"), Some("a"), Some("z")][index]);
        Ok(ListPage { entries: Vec::new(), next: ["z", "a", "z"].get(index).map(|token| ListContinuation::new(*token)) })
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

pub(crate) fn cyclic_inventory() -> (RegisterStore, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let blob = MemoryBlobStore::new("cyclic-inventory");
    let (space, _) = blob.open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| Arc::new(CyclicInventory {
        inner, requests: requests.clone(),
    })).unwrap();
    (RegisterStore::new(space.registers), requests)
}

#[tokio::test]
async fn incomplete_scan_cannot_exclude_fork_writers() {
    use rtdb_fork_staging::staging::ForkStaging;
    use rtdb_store::register::Db;
    let (store, requests) = cyclic_inventory();
    let staging = ForkStaging::new(&store, "domain", Db(uuid::Uuid::from_u128(1))).unwrap();
    assert_eq!(staging.has_writers().await.unwrap_err().code, rtdb_fork_staging::errors::FORK_STAGING_PENDING);
    assert_eq!(requests.load(Ordering::SeqCst), 3);
}
