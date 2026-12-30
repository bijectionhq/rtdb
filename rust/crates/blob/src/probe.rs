//! Passive test decorator over any [`BlobStore`]: one armed write fault, one armed read fault, one lost reply, a stop of all later writes, one act of
//! another party that a create waits for, and counts of the reads and listings that reached the store. A test opens its provider through [`crate::memory::MemoryBlobStore::open_decorated`] with
//! [`Probe::decorate`], so every space reaches the store through the probe.

use crate::upload::ForkCancellation;
use crate::{Tag, TaggedObject};
use std::{
    collections::BTreeMap,
    ops::Range,
    pin::Pin,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;

use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use crate::{
    io_region::ReadContext, namespace::NamespaceId,
    object::{AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome, EraseOutcome, ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken, ListContinuation, ListPage, ReplaceOutcome, StagePayload, UploadToken},
    store::{BlobRetirement, BlobStore},
};

#[path = "probe_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_step;
use probe_step::{self as step, WriteStep};

/// Whether the stored key of an object contains `needle`.
fn mentions(key: &ObjectKey, needle: &str) -> bool { step::mentions(key.as_str().as_bytes(), needle.as_bytes()) }

/// What another party does while a caller waits for the store.
type Interposed = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What a [`Probe`] has observed, and the one write fault it holds armed. Clones share it.
#[derive(Default)]
pub struct Probe {
    armed: Mutex<Option<String>>,
    unread: Mutex<Option<(String, Error)>>,
    unanswered: Mutex<Option<String>>,
    /// How many writes still pass, where a test stops the store.
    left: Mutex<Option<u64>>,
    before: Mutex<Option<(String, Interposed)>>,
    failures: AtomicU64,
    reads: Mutex<BTreeMap<ObjectKey, u64>>,
    ranges: Mutex<BTreeMap<ObjectKey, Vec<Option<Range<u64>>>>>,
    lists: Mutex<BTreeMap<Option<ObjectKey>, u64>>,
}

impl Probe {
    pub fn new() -> Arc<Self> { Arc::default() }

    /// `inner` behind this probe, as [`crate::memory::MemoryBlobStore::open_decorated`] takes it.
    pub fn decorate(self: &Arc<Self>, inner: Arc<dyn BlobStore>) -> Arc<dyn BlobStore> {
        Arc::new(Probed { inner, probe: Arc::clone(self) })
    }

    /// `inner` behind this probe, for a [`crate::RetirementHandle`]. Each erasure counts as a write.
    pub fn decorate_retirement(self: &Arc<Self>, inner: Arc<dyn BlobRetirement>) -> Arc<dyn BlobRetirement> {
        Arc::new(ProbedRetirement { inner, probe: Arc::clone(self) })
    }

    /// Fails the next write (create, replace, tagged delete, erasure or upload publication) of an object whose stored key contains `key_contains`,
    /// once, with the store unchanged, as an unreachable provider would. A write that does not match passes, and leaves
    /// the fault armed.
    pub fn fail_next_write(&self, key_contains: &str) {
        *self.armed.lock() = Some(key_contains.to_owned());
    }

    /// Answers the next read of an object whose stored key contains `key_contains` with `error`, once.
    pub fn fail_next_read(&self, key_contains: &str, error: Error) {
        *self.unread.lock() = Some((key_contains.to_owned(), error));
    }

    /// Stores the next create of an object whose stored key contains `key_contains`, once, and answers it with the error of an
    /// unreachable provider.
    pub fn lose_next_reply(&self, key_contains: &str) { *self.unanswered.lock() = Some(key_contains.to_owned()); }

    /// Disarms the fault, if it was not used.
    pub fn disarm(&self) { *self.armed.lock() = None; }

    /// Lets `writes` more writes pass and fails every later one with the store unchanged, until [`Self::resume_writes`].
    pub fn stop_writes_after(&self, writes: u64) { *self.left.lock() = Some(writes); }

    /// Ends [`Self::stop_writes_after`].
    pub fn resume_writes(&self) { *self.left.lock() = None; }

    /// Runs `act` once, just before the next create of an object whose stored key contains `key_contains` reaches the
    /// store. The caller of that create waits for it, so what `act` stores follows all that the caller read before.
    pub fn before_next_create(&self, key_contains: &str, act: impl Future<Output = ()> + Send + 'static) {
        *self.before.lock() = Some((key_contains.to_owned(), Box::pin(act)));
    }

    /// Whether an act that [`Self::before_next_create`] left still waits for its create.
    pub fn awaits_create(&self) -> bool { self.before.lock().is_some() }

    /// How many writes the fault has failed.
    pub fn failures(&self) -> u64 { self.failures.load(Ordering::SeqCst) }

    /// How many reads have reached the store, found or not, for stored keys under `directory`.
    pub fn reads_under(&self, directory: &ObjectKey) -> u64 {
        self.reads.lock().iter().fold(0, |total, (key, count)| step::add_under(total, *count, key.is_under(directory)))
    }

    /// The range of every read of the stored key `key` that reached the store, in order; `None` is a whole read.
    pub fn ranges_of(&self, key: &ObjectKey) -> Vec<Option<Range<u64>>> {
        self.ranges.lock().get(key).cloned().unwrap_or_default()
    }

    /// How many listings of exactly `prefix` have started at the store (a listing's later pages are not counted).
    pub fn lists_of(&self, prefix: &ObjectKey) -> u64 {
        step::seen_so_far(self.lists.lock().get(&Some(prefix.clone())).copied())
    }

    fn write(&self, key: &ObjectKey) -> Result<()> {
        let (mut armed, mut left) = (self.armed.lock(), self.left.lock());
        match step::write_step(step::goes_off(armed.as_deref().map(|needle| mentions(key, needle))), *left) {
            WriteStep::Fail => {
                *armed = None;
                Err(self.failed(key, "The store failed this write once"))
            }
            WriteStep::Stop => Err(self.failed(key, "The store takes no more writes")),
            WriteStep::Pass(after) => {
                *left = after;
                Ok(())
            }
        }
    }

    /// Counts a failed write and answers it as an unreachable provider would.
    fn failed(&self, key: &ObjectKey, message: &str) -> Error {
        self.failures.fetch_add(1, Ordering::SeqCst);
        Error::Remote { key: key.to_string(), message: message.into() }
    }

    fn count_read(&self, key: &ObjectKey) {
        let mut reads = self.reads.lock();
        let count = reads.entry(key.clone()).or_default();
        *count = step::add_count(*count, 1);
    }

    /// Counts a listing of `prefix` at its first page. One that `continues` was counted there.
    fn count_listing(&self, prefix: Option<&ObjectKey>, continues: bool) {
        if !step::begins_listing(continues) { return; }
        let mut lists = self.lists.lock();
        let count = lists.entry(prefix.cloned()).or_default();
        *count = step::add_count(*count, 1);
    }

    fn read(&self, key: &ObjectKey) -> Result<()> {
        self.count_read(key);
        match self.unread.lock().take_if(|(needle, _)| mentions(key, needle)) {
            Some((_, error)) => Err(error),
            None => Ok(()),
        }
    }
}

struct ProbedRetirement {
    inner: Arc<dyn BlobRetirement>,
    probe: Arc<Probe>,
}

#[async_trait]
impl BlobRetirement for ProbedRetirement {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        self.probe.write(key)?;
        self.inner.erase(key).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        self.probe.write(key)?;
        self.inner.delete_tagged(key, tag).await
    }
}

struct Probed {
    inner: Arc<dyn BlobStore>,
    probe: Arc<Probe>,
}

#[async_trait]
impl BlobStore for Probed {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

    fn certifies_tagged_absence(&self) -> bool {
        self.inner.certifies_tagged_absence()
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let due = self.probe.before.lock().take_if(|(needle, _)| mentions(key, needle));
        if let Some((_, act)) = due { act.await; }
        self.probe.write(key)?;
        let lost = self.probe.unanswered.lock().take_if(|needle| mentions(key, needle)).is_some();
        let created = self.inner.create(key, bytes).await?;
        if lost { return Err(Error::Remote { key: key.to_string(), message: "The reply to this write was lost".into() }); }
        Ok(created)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        self.probe.write(key)?;
        self.inner.replace(key, tag, bytes).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        self.probe.write(key)?;
        self.inner.delete_tagged(key, tag).await
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.probe.read(key)?;
        self.probe.ranges.lock().entry(key.clone()).or_default().push(range.clone());
        self.inner.read(key, range, ctx).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.probe.read(key)?;
        self.inner.get_tagged(key, ctx).await
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.probe.read(key)?;
        self.inner.get_if_changed(key, known, ctx).await
    }

    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.probe.count_listing(prefix, continuation.is_some());
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        self.probe.count_listing(Some(prefix), request.cursor.is_some());
        self.inner.list_children(prefix, request, ctx).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        self.probe.write(key)?;
        self.inner.stage(key, payload).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        self.probe.write(token.key())?;
        self.inner.complete(token).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.inner.abort(token).await }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        self.probe.write(key)?;
        self.inner.allocate_fork(key, id, size).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        self.probe.write(token.key())?;
        self.inner.transfer_fork(token, payload, expected).await
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        self.inner.cancel_fork(token).await
    }

    async fn completed_fork(
        &self, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        self.inner.completed_fork(token, expected).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_unit_contract::key::StorageRoot;
    use crate::memory::MemoryBlobStore;

    #[tokio::test]
    async fn probe_faults_cover_completion_and_tagged_delete() {
        let leaf = MemoryBlobStore::new("probe-writes");
        let probe = Probe::new();
        let store = probe.decorate(leaf);
        let key = ObjectKey::new("objects/a").unwrap();
        let token = store.stage(&key, StagePayload(Bytes::from_static(b"bytes"))).await.unwrap();

        probe.fail_next_write("objects/");
        assert!(store.complete(&token).await.is_err());
        assert_eq!(store.completed(&token).await.unwrap(), None);
        let CreateOutcome::Created(tag) = store.complete(&token).await.unwrap() else { panic!() };

        probe.fail_next_write("objects/");
        assert!(store.delete_tagged(&key, &tag).await.is_err());
        assert!(store.get_tagged(&key, &ReadContext::foreground()).await.unwrap().is_some());
        assert_eq!(store.delete_tagged(&key, &tag).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(probe.failures(), 2);
    }

    #[tokio::test]
    async fn a_stopped_probe_passes_its_writes_and_fails_the_rest_until_it_resumes() {
        let store_probe = Probe::new();
        let store = store_probe.decorate(MemoryBlobStore::new("probe-stops"));
        let key = |name: &str| ObjectKey::new(name).unwrap();
        store_probe.stop_writes_after(1);
        assert!(store.create(&key("a"), Bytes::from_static(b"a")).await.is_ok());
        for _ in 0..2 { assert!(store.create(&key("b"), Bytes::from_static(b"b")).await.is_err()); }
        assert_eq!(store_probe.failures(), 2);
        store_probe.resume_writes();
        assert!(matches!(store.create(&key("b"), Bytes::from_static(b"b")).await, Ok(CreateOutcome::Created(_))));
    }

    #[tokio::test]
    async fn a_lost_reply_leaves_the_object_stored() {
        let probe = Probe::new();
        let store = probe.decorate(MemoryBlobStore::new("probe-reply"));
        let key = ObjectKey::new("a").unwrap();
        probe.lose_next_reply("a");
        assert!(store.create(&key, Bytes::from_static(b"a")).await.unwrap_err().is_unknown_write());
        assert!(matches!(store.create(&key, Bytes::from_static(b"a")).await, Ok(CreateOutcome::Occupied)));
    }

    #[tokio::test]
    async fn an_erasure_through_a_stopped_probe_leaves_the_object() {
        let (probe, leaf) = (Probe::new(), MemoryBlobStore::new("probe-retires"));
        let retirement = probe.decorate_retirement(leaf.clone());
        let key = ObjectKey::new("a").unwrap();
        leaf.create(&key, Bytes::from_static(b"a")).await.unwrap();
        probe.stop_writes_after(0);
        assert!(retirement.erase(&key).await.is_err());
        assert!(leaf.head(&key, &ReadContext::foreground()).await.is_ok());
        probe.resume_writes();
        assert!(matches!(retirement.erase(&key).await, Ok(EraseOutcome::Settled)));
        assert!(leaf.head(&key, &ReadContext::foreground()).await.is_err());
    }

    #[tokio::test]
    async fn a_probe_fails_the_armed_write_once_and_counts_reads_and_listings_in_every_space() {
        let blob = MemoryBlobStore::new("probed");
        let probe = Probe::new();
        let (opened, _) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |inner| probe.decorate(inner)).unwrap();
        let key = ObjectKey::new("db/x/roots/1").unwrap();
        let ctx = ReadContext::foreground();

        probe.fail_next_write("/roots/");
        assert!(matches!(opened.immutable.create(&key, Bytes::from_static(b"i")).await, Err(Error::Remote { .. })));
        assert_eq!(probe.failures(), 1);
        assert!(matches!(opened.immutable.create(&key, Bytes::from_static(b"i")).await, Ok(CreateOutcome::Created(_))), "the fault fires once");
        assert_eq!(probe.failures(), 1);

        opened.immutable.read(&key, None, &ctx).await.unwrap();
        opened.immutable.read(&key, Some(0..1), &ctx).await.unwrap();
        assert_eq!(probe.reads_under(&ObjectKey::new("immutable/db").unwrap()), 2);
        assert_eq!(probe.ranges_of(&ObjectKey::new("immutable/db/x/roots/1").unwrap()), [None, Some(0..1)]);
        opened.immutable.list_all(Some(&ObjectKey::new("db").unwrap()), &ctx).await.unwrap();
        assert_eq!(probe.lists_of(&ObjectKey::new("immutable/db").unwrap()), 1);
    }
}
