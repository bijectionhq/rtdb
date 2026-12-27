//! What a fork leaves of its staging when its caller goes away.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId, ReadContext,
    ReplaceOutcome, StagePayload, StorageRoot, Tag, UploadToken, error::Result, key::ObjectKey, memory::MemoryBlobStore,
};
use crate::maintenance::{due_queue::{DueKind, DueMarker}, due_store::DueStore};
use rtdb_effects::cancel::{Cut, at_every_await};
use rtdb_fork_staging::staging::ForkStaging;
use rtdb_store::register::{Db, NodeId, Pool};
use uuid::Uuid;

use super::fork::{behind_its_timer, cleanup_at};

/// A store that waits before each write lands and before it answers.
struct SlowWrites(Arc<dyn BlobStore>);

async fn slow<T>(write: impl Future<Output = T>) -> T {
    tokio::task::yield_now().await;
    let answer = write.await;
    tokio::task::yield_now().await;
    answer
}

#[async_trait::async_trait]
impl BlobStore for SlowWrites {
    fn namespace(&self) -> &NamespaceId { self.0.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { slow(self.0.create(key, bytes)).await }
    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        slow(self.0.replace(key, tag, bytes)).await
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        slow(self.0.delete_tagged(key, tag)).await
    }
    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.0.read(key, range, ctx).await
    }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.0.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.0.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.0.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.0.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.0.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.0.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

/// Unrun.
#[test]
fn a_wall_clock_that_runs_ahead_does_not_put_a_cleanup_off() {
    let bound = std::time::Duration::from_secs(600);
    let (hi_ms, two_years) = (1_800_000_000_000_i64, 2 * 365 * 86_400_000_i64);
    let at = |wall| cleanup_at(wall, hi_ms * 1_000 + 999, bound);
    assert_eq!(at(hi_ms + two_years), hi_ms + 600_000, "the keepers' upper end holds a clock that runs ahead");
    assert_eq!(at(hi_ms), hi_ms + 600_000);
    assert_eq!(at(hi_ms - two_years), hi_ms - two_years + 600_000, "the node that fires it can have the same clock behind");
    assert_eq!(cleanup_at(i64::MAX, i64::MAX, std::time::Duration::MAX), i64::MAX);
}

#[tokio::test]
async fn a_fork_dropped_at_any_await_leaves_no_staging_row_without_its_timer() {
    let (child, attempt) = (Db(Uuid::from_u128(1)), Uuid::from_u128(2));
    let mut due = DueMarker::of_db(Pool::new("pool"), 300_000, DueKind::ForkStaging, child);
    due.id = format!("{child}.{}", attempt.simple());
    let mut unheard = 0;
    let awaits = at_every_await(
        async || {
            let (opened, _) = MemoryBlobStore::new("ns-fork-staging")
                .open_decorated(rtdb_effects::system::monotonic(), &StorageRoot::root(), |inner| Arc::new(SlowWrites(inner))).unwrap();
            let registers = DueStore::new(opened.registers);
            let stages = ForkStaging::new(registers.directory().shared(), "domain", child).unwrap();
            (registers, stages)
        },
        async |(registers, stages)| {
            behind_its_timer(&registers.timers(), &due, &NodeId::new("node"), stages, attempt, 300_000).await.map(drop)
        },
        async |(registers, stages), cut| {
            let row = stages.observe(attempt).await.unwrap().is_some();
            assert!(!row || registers.timers().armed(&due).await.unwrap(), "nothing would remove this row");
            match cut {
                Cut::Ended(answer) => {
                    answer.unwrap();
                    assert!(row);
                }
                Cut::Dropped => unheard += usize::from(row),
            }
        },
    ).await;
    assert!(awaits >= 4);
    assert_eq!(unheard, 1, "one cut falls between the row and its answer");
}
