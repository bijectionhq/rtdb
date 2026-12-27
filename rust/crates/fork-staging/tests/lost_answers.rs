//! The settlement of an attempt over a store that loses the answer of a delete.
use std::{collections::VecDeque, ops::Range, sync::Arc};

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId, ObjectKey,
    ReadContext, ReplaceOutcome, StagePayload, StorageRoot, Tag, UploadToken,
    error::{Error, Result},
    memory::MemoryBlobStore,
};
use rtdb_fork_staging::staging::ForkStaging;
use rtdb_store::register::{Db, RegisterStore};
use uuid::Uuid;

#[derive(Clone, Copy)]
enum LostDelete {
    Landed,
    Dropped,
}

struct LostAnswers {
    inner: Arc<dyn BlobStore>,
    deletes: Mutex<VecDeque<LostDelete>>,
    denied_reads: Mutex<usize>,
}

impl LostAnswers {
    fn open() -> (Arc<Self>, RegisterStore) {
        let holder: Mutex<Option<Arc<Self>>> = Mutex::new(None);
        let (opened, _) = MemoryBlobStore::new("lost-answers")
            .open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| {
                let store = Arc::new(Self { inner, deletes: Mutex::default(), denied_reads: Mutex::default() });
                *holder.lock() = Some(Arc::clone(&store));
                store as Arc<dyn BlobStore>
            })
            .unwrap();
        let store = holder.lock().take().unwrap();
        (store, RegisterStore::new(opened.registers))
    }
}

#[async_trait::async_trait]
impl BlobStore for LostAnswers {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        self.inner.replace(key, tag, bytes).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let fault = self.deletes.lock().pop_front();
        match fault {
            None => return self.inner.delete_tagged(key, tag).await,
            Some(LostDelete::Landed) => assert_eq!(self.inner.delete_tagged(key, tag).await?, DeleteOutcome::Deleted),
            Some(LostDelete::Dropped) => {}
        }
        Err(Error::Remote { key: key.to_string(), message: "injected unknown delete outcome".into() })
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.inner.read(key, range, ctx).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        let denied = {
            let mut left = self.denied_reads.lock();
            let denied = *left > 0;
            *left = left.saturating_sub(1);
            denied
        };
        if denied {
            return Err(Error::PermissionDenied { key: key.to_string(), message: "readback denied".into() });
        }
        self.inner.get_tagged(key, ctx).await
    }

    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.inner.abort(token).await }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }

    fn certifies_tagged_absence(&self) -> bool { self.inner.certifies_tagged_absence() }
}

#[tokio::test]
async fn a_lost_delete_settles_by_its_readback_and_stays_unknown_when_the_readback_is_refused() {
    let (store, registers) = LostAnswers::open();
    let staging = ForkStaging::new(&registers, "domain", Db(Uuid::from_u128(1))).unwrap();

    let landed = Uuid::from_u128(11);
    staging.prepare(landed, 50).await.unwrap();
    let observed = staging.observe_identified(landed).await.unwrap().unwrap();
    store.deletes.lock().push_back(LostDelete::Landed);
    staging.settle_identified(&observed).await.unwrap();
    assert!(staging.observe(landed).await.unwrap().is_none());

    let dropped = Uuid::from_u128(12);
    staging.prepare(dropped, 50).await.unwrap();
    let observed = staging.observe_identified(dropped).await.unwrap().unwrap();
    store.deletes.lock().push_back(LostDelete::Dropped);
    *store.denied_reads.lock() = 1;
    let refused = staging.settle_identified(&observed).await.unwrap_err();
    assert_eq!(refused.code, rtdb_store::errors::OUTCOME_UNKNOWN);
}
