use rtdb_store::{Error, Result};
use crate::{IoClass, IoLane, ReadLease};
use parking_lot::Mutex;
use std::sync::Arc;
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};

tokio::task_local! {
    static RETAINED_OWNER: Arc<dyn Send + Sync>;
    static READ_LEASE: Option<Arc<ReadLease>>;
    static HELD_VIEW: Option<Arc<HeldView>>;
    static READ_CANCELLATION: CancellationToken;
    static IO_CLASS: IoClass;
}

pub trait RootReadAuthority: Send + Sync {
    fn begin_io(&self) -> Result<Arc<dyn Send + Sync>>;
}

/// Keeps captured catalogs and their read authority alive through provider operations.
pub struct HeldView {
    _owners: Arc<[Arc<dyn Send + Sync>]>,
    roots: Arc<[Arc<dyn RootReadAuthority>]>,
}

impl HeldView {
    pub fn new(catalog: Arc<dyn Send + Sync>, admissions: Vec<Arc<dyn Send + Sync>>) -> Self {
        Self {
            _owners: std::iter::once(catalog).chain(admissions).collect(),
            roots: Arc::from([]),
        }
    }

    /// Carries a recovery registration issued by the owner of the opened storage.
    pub fn recovery(registration: Arc<dyn Send + Sync>) -> Arc<Self> {
        Arc::new(Self {
            _owners: Arc::from([registration]),
            roots: Arc::from([]),
        })
    }

    /// The caller pairs the local root with a catalog captured at that root's cut.
    pub fn rooted(owner: Arc<dyn Send + Sync>, root: Arc<dyn RootReadAuthority>) -> Arc<Self> {
        Arc::new(Self {
            _owners: Arc::from([owner]),
            roots: Arc::from([root]),
        })
    }

    fn nested(parent: Arc<Self>, view: Arc<Self>) -> Arc<Self> {
        let mut roots = parent.roots.to_vec();
        for root in view.roots.iter() {
            if !roots.iter().any(|existing| Arc::ptr_eq(existing, root)) {
                roots.push(root.clone());
            }
        }
        Arc::new(Self {
            _owners: Arc::from([parent as Arc<dyn Send + Sync>, view]),
            roots: roots.into(),
        })
    }

    /// Admits the captured catalog with its storage owner before reading files selected from it.
    pub async fn catalog(
        store: &dyn crate::ObjectStore,
        owner: Arc<dyn Send + Sync>,
        cut: Option<rtdb_types::CatalogCut>,
    ) -> rtdb_types::Result<Arc<Self>> {
        Self::catalog_at(store, owner, cut, None).await
    }

    pub async fn catalog_at(
        store: &dyn crate::ObjectStore,
        owner: Arc<dyn Send + Sync>,
        cut: Option<rtdb_types::CatalogCut>,
        checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Arc<Self>> {
        let admission = crate::catalog_authority::of(store).admit_catalog(cut, checkpoint).await?;
        Ok(Arc::new(Self {
            _owners: std::iter::once(owner).chain(admission).collect(),
            roots: Arc::from([]),
        }))
    }
}

pub struct IoRegion {
    closed: Mutex<bool>,
    tasks: TaskTracker,
    parent: Option<Arc<IoRegion>>,
    lifetime: Option<Arc<dyn Send + Sync>>,
    lane: Option<ProviderLane>,
    #[cfg(feature = "remote")]
    publication_log: Option<Arc<dyn crate::remote::PublicationLog>>,
}
#[derive(Clone)]
struct ProviderLane {
    lane: Arc<IoLane>,
    deployment: Option<Arc<str>>,
}

#[derive(Clone)]
pub(crate) struct IoAdmission {
    lifetimes: Vec<Arc<dyn Send + Sync>>,
    tokens: Vec<TaskTrackerToken>,
    lease: Option<Arc<ReadLease>>,
}
impl IoAdmission {
    pub(crate) fn and(mut self, other: Self) -> Self {
        self.tokens.extend(other.tokens);
        self.lifetimes.extend(other.lifetimes);
        self.lease = match (self.lease, other.lease) {
            (Some(mine), Some(theirs)) => Some(mine.earlier(theirs)),
            (mine, theirs) => mine.or(theirs),
        };
        self
    }
}
impl IoRegion {
    pub fn new() -> Arc<Self> {
        Self::region(None, None, None)
    }

    pub fn in_class<F: std::future::Future>(class: IoClass, work: F) -> impl std::future::Future<Output = F::Output> {
        let class = IO_CLASS.try_with(|current| class.max(*current)).unwrap_or(class);
        IO_CLASS.scope(class, work)
    }
    /// Extends the owner's lifetime through provider operations admitted while polling the work.
    /// A nested operation inherits the enclosing owners.
    pub async fn retaining<T>(
        owner: Arc<dyn Send + Sync>, work: impl std::future::Future<Output = T>,
    ) -> T {
        let owner: Arc<dyn Send + Sync> = match RETAINED_OWNER.try_with(Arc::clone) {
            Ok(parent) if !Arc::ptr_eq(&parent, &owner) => Arc::new((parent, owner)),
            _ => owner,
        };
        RETAINED_OWNER.scope(owner, work).await
    }
    /// Carries a held view into both synchronous and provider-backed reads in this execution.
    pub async fn reading<F: std::future::Future>(
        view: Arc<HeldView>,
        work: F,
    ) -> F::Output {
        let view = match Self::current_held_view() {
            Some(parent) if !Arc::ptr_eq(&parent, &view) => HeldView::nested(parent, view),
            _ => view,
        };
        HELD_VIEW.scope(Some(view), work).await
    }

    pub async fn without_read_authority<F: std::future::Future>(work: F) -> F::Output {
        HELD_VIEW.scope(None, READ_LEASE.scope(None, work)).await
    }

    fn current_held_view() -> Option<Arc<HeldView>> {
        HELD_VIEW.try_with(Clone::clone).ok().flatten()
    }

    /// Transfers this read's held authority before spawning work that may admit reads of its own.
    pub fn inherit_reading<F: std::future::Future>(work: F) -> impl std::future::Future<Output = F::Output> {
        let view = Self::current_held_view();
        let work = Self::in_class(IoClass::Foreground, crate::sealing::PlaintextView::inherit(Self::leased(None, work)));
        async move {
            match view {
                Some(view) => Self::reading(view, work).await,
                None => work.await,
            }
        }
    }

    /// Classic recovery selects a checkpoint while holding the storage owner's deletion gate.
    /// Hosted callers supply their directory-issued registration through `reading`.
    pub async fn reading_recovery<T>(
        store: &dyn crate::ObjectStore, work: impl std::future::Future<Output = rtdb_types::Result<T>>,
    ) -> rtdb_types::Result<T> {
        match store.local_maintenance_store().filter(|store| crate::catalog_authority::of(*store).defers_trie_releases()) {
            Some(store) => Self::reading(HeldView::recovery(store.hold_recovery_open().await?), work).await,
            None => work.await,
        }
    }

    /// Checks the lease when each provider operation is admitted while polling the work.
    /// A nested lease narrows the one in scope where `leased` is called.
    /// Returns the work itself or its scoped future, so a lease adds no copy of the work to the caller's future.
    pub fn leased<F: std::future::Future>(lease: Option<Arc<ReadLease>>, work: F) -> impl std::future::Future<Output = F::Output> {
        use tokio_util::either::Either;
        let lease = match (lease, Self::current_read_lease()) {
            (Some(lease), Some(parent)) => lease.earlier(parent),
            (Some(lease), None) => lease,
            (None, Some(parent)) => parent,
            (None, None) => return Either::Right(work),
        };
        Either::Left(READ_LEASE.scope(Some(lease), work))
    }
    pub(crate) fn current_read_lease() -> Option<Arc<ReadLease>> {
        READ_LEASE.try_with(Clone::clone).ok().flatten()
    }

    /// Operations admitted through this child also belong to every ancestor's drain.
    /// Closing a child leaves siblings open; closing an ancestor rejects subsequent admissions through the child.
    /// Idle child handles do not delay any drain.
    pub fn child(self: &Arc<Self>) -> Arc<Self> {
        self.child_holding(None)
    }
    /// Retain a provider lifetime in every admitted task. An unfinished task
    /// keeps its authority witness even if the async region owner is dropped.
    pub fn child_holding(self: &Arc<Self>, lifetime: Option<Arc<dyn Send + Sync>>) -> Arc<Self> {
        Self::region(Some(Arc::clone(self)), lifetime, self.lane.clone())
    }

    pub fn child_in_lane(self: &Arc<Self>, lane: Arc<IoLane>) -> Arc<Self> {
        Self::region(Some(self.clone()), None, Some(ProviderLane { lane, deployment: None }))
    }

    /// Shares a deployment's provider budget with other regions for the same deployment in this lane.
    pub fn child_in_deployment_lane(self: &Arc<Self>, lane: Arc<IoLane>, deployment: Arc<str>) -> Arc<Self> {
        Self::region(Some(self.clone()), None, Some(ProviderLane { lane, deployment: Some(deployment) }))
    }

    #[cfg(feature = "remote")]
    pub(crate) fn has_provider_admission(&self) -> bool { self.lane.is_some() }

    fn region(parent: Option<Arc<IoRegion>>, lifetime: Option<Arc<dyn Send + Sync>>, lane: Option<ProviderLane>) -> Arc<Self> {
        Arc::new(Self {
            closed: Mutex::new(false), tasks: TaskTracker::new(), parent, lifetime, lane,
            #[cfg(feature = "remote")]
            publication_log: None,
        })
    }
    /// Gives an unused region a durable owner for its provider writes.
    #[cfg(feature = "remote")]
    pub fn track_publications(&mut self, db_log: Arc<dyn crate::remote::PublicationLog>) {
        assert!(self.publication_log.is_none(), "a region has one publication log");
        self.publication_log = Some(db_log);
    }
    #[cfg(feature = "remote")]
    pub fn publication_log_owner(&self) -> Option<Arc<dyn crate::remote::PublicationLog>> {
        self.publication_log.clone()
    }
    #[cfg(feature = "remote")]
    pub fn publication_log(&self) -> Option<&dyn crate::remote::PublicationLog> {
        self.publication_log.as_deref()
    }
    pub(crate) fn admit(&self) -> Result<IoAdmission> {
        let closed = self.closed.lock();
        if *closed { return Err(Error::Closed("I/O region is closed".into())); }
        let lease = if self.parent.is_none() { Self::current_read_lease() } else { None };
        if let Some(lease) = &lease {
            lease.check()?;
        }
        let mut admission = match &self.parent {
            Some(parent) => parent.admit()?,
            None => {
                let mut lifetimes: Vec<Arc<dyn Send + Sync>> = RETAINED_OWNER
                    .try_with(Arc::clone)
                    .ok()
                    .into_iter()
                    .collect();
                if let Some(view) = Self::current_held_view() {
                    for root in view.roots.iter() {
                        lifetimes.push(root.begin_io()?);
                    }
                    lifetimes.push(view);
                }
                IoAdmission {
                    tokens: Vec::new(),
                    lifetimes,
                    lease,
                }
            }
        };
        admission.tokens.push(self.tasks.token());
        admission.lifetimes.extend(self.lifetime.iter().cloned());
        Ok(admission)
    }

    pub(crate) async fn admit_scheduled(&self, bytes: u64) -> Result<IoAdmission> {
        let mut operation = self.admit()?;
        if let Some(provider) = &self.lane {
            let class = IO_CLASS.try_with(|class| *class).unwrap_or(IoClass::Foreground);
            let queued = provider.lane.admit(class, bytes, provider.deployment.as_ref());
            let admission = match READ_CANCELLATION.try_with(Clone::clone) {
                Ok(cancellation) => cancellation.run_until_cancelled(queued).await
                    .ok_or_else(|| Error::Closed("provider read has no subscribers".into()))??,
                Err(_) => queued.await?,
            };
            if let Some(lease) = &operation.lease { lease.check()?; }
            operation.lifetimes.push(Arc::new(admission));
        }
        Ok(operation)
    }
    pub(crate) fn close(&self) { let mut closed = self.closed.lock(); *closed = true; self.tasks.close(); }
    pub(crate) async fn wait(&self) { self.tasks.wait().await; }
    /// Rejects new work and joins every admitted operation, including tasks whose callers were cancelled.
    /// The owner awaits this before shutting down the Tokio runtime; dropping an I/O future only drops its waiter.
    pub async fn close_and_wait(&self) { self.close(); self.wait().await; }
    /// Runs blocking work within this region and returns its result to the caller.
    /// A closed region rejects the operation; worker panics return a task error.
    /// Dropping the future cancels only the waiter, so the owner must drain this region before runtime shutdown.
    /// An undelivered result is destroyed before the drain completes; a delivered result belongs to the caller.
    pub async fn run_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        self.run(work).await
    }
    /// The provider admits one raw read under the opened storage and its exact target.
    /// The caller can supply a catalog or recovery view for dependencies between requests.
    pub(crate) async fn read<T, O, A>(
        &self, owner: Arc<O>, target: A, work: impl FnOnce(&O, &A) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        self.read_sized(0, owner, target, work).await
    }

    pub(crate) async fn read_sized<T, O, A>(
        &self, bytes: u64, owner: Arc<O>, target: A, work: impl FnOnce(&O, &A) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        let selection = Arc::new((owner, target));
        let view = HeldView::recovery(selection.clone());
        Self::reading(view, self.run_sized(bytes, move || work(&selection.0, &selection.1))).await
    }

    /// Runs a short read of bytes the page cache already holds on the caller's thread, under the admission and lease
    /// that [`Self::read`] would give it.
    /// A closed region rejects the read, and the drain waits for it, as for blocking work.
    pub(crate) fn read_inline<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let operation = self.admit()?;
        let lease = operation.lease.clone();
        let result = work();
        drop(operation);
        match lease { Some(lease) => lease.classify(result), None => result }
    }

    pub(crate) fn admit_read<O, A>(&self, owner: Arc<O>, target: A) -> Result<IoAdmission>
    where
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        let mut operation = self.admit()?;
        operation.lifetimes.push(HeldView::recovery(Arc::new((owner, target))));
        Ok(operation)
    }

    pub(crate) async fn cancelling_reads<F: std::future::Future>(cancellation: CancellationToken, work: F) -> F::Output {
        READ_CANCELLATION.scope(cancellation, work).await
    }

    /// Admits a provider read of the selected object, range, or prefix.
    #[cfg(feature = "remote")]
    pub async fn read_async<T, O, A, F>(
        &self, owner: Arc<O>, target: A, work: impl FnOnce(Arc<O>, A) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Clone + Send + Sync + 'static,
        F: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        self.read_async_sized(0, owner, target, work).await
    }

    #[cfg(feature = "remote")]
    pub(crate) async fn read_async_sized<T, O, A, F>(
        &self, bytes: u64, owner: Arc<O>, target: A, work: impl FnOnce(Arc<O>, A) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Clone + Send + Sync + 'static,
        F: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        let selection = Arc::new((owner, target));
        let view = HeldView::recovery(selection.clone());
        let cancellation = READ_CANCELLATION.try_with(Clone::clone).ok();
        Self::reading(view, self.run_async_sized(bytes, async move {
            let read = work(selection.0.clone(), selection.1.clone());
            match cancellation {
                Some(cancellation) => cancellation.run_until_cancelled(read).await
                    .ok_or_else(|| Error::Closed("provider read has no subscribers".into()))?,
                None => read.await,
            }
        })).await
    }

    pub(crate) async fn run<T: Send + 'static>(&self, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        self.run_sized(0, work).await
    }

    pub(crate) async fn run_sized<T: Send + 'static>(&self, bytes: u64, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        let operation = self.admit_scheduled(bytes).await?;
        Self::run_admitted(operation, work).await
    }
    pub(crate) async fn run_admitted<T: Send + 'static>(operation: IoAdmission, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        let lease = operation.lease.clone();
        let result = Self::run_admitted_unclassified(operation, work).await;
        match lease { Some(lease) => lease.classify(result), None => result }
    }
    async fn run_admitted_unclassified<T: Send + 'static>(operation: IoAdmission, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let operation = operation;
            drop(sender.send(work()));
            drop(operation);
        }).await.map_err(|error| Error::Task(error.to_string()))?;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }
    #[cfg(any(feature = "remote", test))]
    pub(crate) async fn run_async<T: Send + 'static>(&self, work: impl std::future::Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        self.run_async_sized(0, work).await
    }

    #[cfg(any(feature = "remote", test))]
    pub(crate) async fn run_async_sized<T: Send + 'static>(&self, bytes: u64, work: impl std::future::Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        Self::run_async_admitted(self.admit_scheduled(bytes).await?, work).await
    }
    pub(crate) async fn run_async_admitted<T: Send + 'static>(operation: IoAdmission, work: impl std::future::Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        let lease = operation.lease.clone();
        let result = Self::run_async_admitted_unclassified(operation, work).await;
        match lease { Some(lease) => lease.classify(result), None => result }
    }
    async fn run_async_admitted_unclassified<T: Send + 'static>(operation: IoAdmission, work: impl std::future::Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let work = Self::inherit_reading(work);
        // The worker owns the admission until the provider work drains, even after its caller stops waiting.
        tokio::spawn(async move {
            let operation = operation;
            drop(sender.send(work.await));
            drop(operation);
        }).await.map_err(|error| Error::Task(error.to_string()))?;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;
    use super::*;
    use std::{future::{Future, poll_fn}, task::Poll};

    struct HeldDrop {
        entered: Option<tokio::sync::oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
    }
    impl Drop for HeldDrop {
        fn drop(&mut self) { self.entered.take().unwrap().send(()).unwrap(); self.release.recv().unwrap(); }
    }

    #[tokio::test]
    async fn hosted_io_lane_keeps_a_provider_request_available_during_checkpoint_uploads() {
        let lane = IoLane::cell();
        let owner = IoRegion::new();
        let region = owner.child_in_lane(lane.clone());
        let mut uploads = Vec::new();
        for _ in 0..13 {
            uploads.push(lane.admit(IoClass::Background, 1, None).await.unwrap());
        }
        let mut background = Box::pin(IoRegion::in_class(IoClass::Background, region.run_async_sized(1, async { Ok(7) })));
        assert!(futures::poll!(&mut background).is_pending());
        assert_eq!(region.run_async(async { Ok(5) }).await.unwrap(), 5);
        drop(uploads);
        assert_eq!(background.await.unwrap(), 7);
        owner.close_and_wait().await;
    }

    #[tokio::test]
    async fn separate_provider_regions_for_one_deployment_share_its_request_limit() {
        use crate::{LocalStore, ObjectStore};
        use rtdb_store::ObjectKey;

        let lane = IoLane::cell();
        let owner = IoRegion::new();
        let first = owner.child_in_deployment_lane(lane.clone(), Arc::from("first"));
        let standby = owner.child_in_deployment_lane(lane.clone(), Arc::from("first"));
        let peer = owner.child_in_deployment_lane(lane, Arc::from("second"));
        let mut active = Vec::new();
        for region in [&first, &standby] {
            for _ in 0..4 {
                active.push(region.admit_scheduled(1).await.unwrap());
            }
        }
        let child = first.child();
        let mut waiting = Box::pin(child.admit_scheduled(1));
        assert!(futures::poll!(&mut waiting).is_pending());
        let directory = tempfile::tempdir().unwrap();
        let store = LocalStore::open_in(directory.path(), peer, &rtdb_metrics::ProcessClock).unwrap();
        let key = ObjectKey::new("peer-object").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let bytes = bytes::Bytes::from_static(b"peer data");
            store.put(&key, bytes.clone()).await.unwrap();
            assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), bytes);
        }).await.unwrap();
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(active.pop());
        drop(waiting.await.unwrap());
        drop(active);
        owner.close_and_wait().await;
    }

    #[tokio::test]
    async fn raw_read_retains_its_opened_provider_and_exact_target_after_cancellation() {
        let region = IoRegion::new();
        let owner = Arc::new(String::from("root"));
        let ownership = Arc::downgrade(&owner);
        let key = rtdb_store::ObjectKey::new("blocks/b00.binpb").unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finish, finished) = std::sync::mpsc::channel();
        let read = {
            let region = region.clone();
            tokio::spawn(async move {
                region.read(owner, key, move |root, key| {
                    assert_eq!(root.as_str(), "root");
                    assert_eq!(key.as_str(), "blocks/b00.binpb");
                    entered.send(()).unwrap();
                    finished.recv().unwrap();
                    Ok(())
                }).await
            })
        };
        started.await.unwrap();
        read.abort();
        assert!(read.await.unwrap_err().is_cancelled());
        assert!(ownership.upgrade().is_some());
        finish.send(()).unwrap();
        region.close_and_wait().await;
        assert!(ownership.upgrade().is_none());
    }

    #[tokio::test]
    async fn drain_waits_for_cancelled_result_destruction() {
        let region = IoRegion::new();
        let retained = Arc::new(());
        let owner = Arc::downgrade(&retained);
        let (working, started) = tokio::sync::oneshot::channel();
        let (finish_work, work_release) = std::sync::mpsc::channel();
        let (dropping, drop_started) = tokio::sync::oneshot::channel();
        let (finish_drop, drop_release) = std::sync::mpsc::channel();
        let mut request = Box::pin(IoRegion::retaining(retained, region.run_blocking(move || {
            working.send(()).unwrap(); work_release.recv().unwrap();
            Ok(HeldDrop { entered: Some(dropping), release: drop_release })
        })));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap(); drop(request); finish_work.send(()).unwrap();
        drop_started.await.unwrap();
        assert!(owner.upgrade().is_some());
        let mut close = Box::pin(region.close_and_wait());
        poll_fn(|context| { assert!(close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        finish_drop.send(()).unwrap(); close.await;
        assert!(owner.upgrade().is_none());
    }

    #[tokio::test]
    async fn delivered_result_is_owned_by_the_caller_after_drain() {
        let region = IoRegion::new();
        let result = region.run_blocking(|| Ok(Arc::new(()))).await.unwrap();
        let weak = Arc::downgrade(&result);
        region.close_and_wait().await;
        assert!(weak.upgrade().is_some());
        drop(result); assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn panicking_worker_releases_the_region_and_reports_the_join_failure() {
        let region = IoRegion::new();
        let result: Result<()> = region.run_blocking(|| panic!("injected I/O failure")).await;
        assert!(matches!(result, Err(Error::Task(_))));
        region.close_and_wait().await;
    }

    #[tokio::test]
    async fn cancelled_async_waiter_keeps_admitted_work_until_its_final_effect() {
        let region = IoRegion::new();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let result = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed = Arc::clone(&result);
        let mut request = Box::pin(region.run_async(async move {
            entered.send(()).unwrap();
            finish.await.unwrap();
            completed.store(true, std::sync::atomic::Ordering::Release);
            Ok(())
        }));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap();
        drop(request);
        let mut close = Box::pin(region.close_and_wait());
        poll_fn(|context| { assert!(close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(matches!(region.run_async(async { Ok(()) }).await, Err(Error::Closed(_))));
        assert!(!result.load(std::sync::atomic::Ordering::Acquire));
        release.send(()).unwrap();
        close.await;
        assert!(result.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn panicking_async_operation_releases_admission_and_reports_join_failure() {
        let region = IoRegion::new();
        let result: Result<()> = region.run_async(async { panic!("injected asynchronous I/O failure") }).await;
        assert!(matches!(result, Err(Error::Task(_))));
        region.close_and_wait().await;
    }

    #[tokio::test]
    async fn parent_close_rejects_descendants_without_waiting_for_idle_handles() {
        let parent = IoRegion::new();
        let child = parent.child();
        let grandchild = child.child();
        parent.close_and_wait().await;
        assert!(matches!(child.admit(), Err(Error::Closed(_))));
        assert!(matches!(grandchild.admit(), Err(Error::Closed(_))));
        grandchild.close_and_wait().await;
        child.close_and_wait().await;
    }

    #[tokio::test]
    async fn child_drain_retains_cancelled_work_without_closing_siblings() {
        let parent = IoRegion::new();
        let child = parent.child();
        let sibling = parent.child();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let mut request = Box::pin(child.run_async(async move { entered.send(()).unwrap(); finish.await.unwrap(); Ok(()) }));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap();
        drop(request);
        let mut child_close = Box::pin(child.close_and_wait());
        poll_fn(|context| { assert!(child_close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(matches!(child.admit(), Err(Error::Closed(_))));
        sibling.run_async(async { Ok(()) }).await.unwrap();
        let mut parent_close = Box::pin(parent.close_and_wait());
        poll_fn(|context| { assert!(parent_close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(matches!(sibling.admit(), Err(Error::Closed(_))));
        release.send(()).unwrap();
        child_close.await;
        parent_close.await;
    }

    #[tokio::test]
    async fn combined_admissions_retain_cancelled_result_destruction_in_both_regions() {
        let first = IoRegion::new();
        let second = IoRegion::new();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = std::sync::mpsc::channel();
        let (dropping, drop_started) = tokio::sync::oneshot::channel();
        let (finish_drop, drop_release) = std::sync::mpsc::channel();
        let admission = first.admit().unwrap().and(second.admit().unwrap());
        let mut request = Box::pin(IoRegion::run_admitted(admission, move || {
            entered.send(()).unwrap();
            finish.recv().unwrap();
            Ok(HeldDrop { entered: Some(dropping), release: drop_release })
        }));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap();
        drop(request);
        release.send(()).unwrap();
        drop_started.await.unwrap();
        let mut first_close = Box::pin(first.close_and_wait());
        let mut second_close = Box::pin(second.close_and_wait());
        poll_fn(|context| {
            assert!(first_close.as_mut().poll(context).is_pending());
            assert!(second_close.as_mut().poll(context).is_pending());
            Poll::Ready(())
        }).await;
        finish_drop.send(()).unwrap();
        first_close.await;
        second_close.await;
    }
}
