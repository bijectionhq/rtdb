use std::sync::Arc;

use logkeeper_contract::effects::Monotonic;
use parking_lot::Mutex;
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};

use crate::{
    error::{Error, Result},
    io_lane::{IoClass, IoLane},
    read_lease::ReadLease,
};

/// Explicit per-operation read context replacing the `RETAINED_OWNER`, `READ_LEASE`,
/// `HELD_VIEW`, `READ_CANCELLATION`, and `IO_CLASS` task-locals (Pass G §3.2).
///
/// Intentionally does not implement `Default` so an absent context is a compile error.
#[derive(Clone)]
pub struct ReadContext {
    class: IoClass,
    lease: Option<Arc<ReadLease>>,
    held_view: Option<Arc<HeldView>>,
    cancellations: Vec<CancellationToken>,
    retained_owner: Option<Arc<dyn Send + Sync>>,
}

impl ReadContext {
    pub fn new(class: IoClass) -> Self {
        Self {
            class,
            lease: None,
            held_view: None,
            cancellations: Vec::new(),
            retained_owner: None,
        }
    }

    pub fn foreground() -> Self {
        Self::new(IoClass::Foreground)
    }

    pub fn background() -> Self {
        Self::new(IoClass::Background)
    }

    pub fn replay() -> Self {
        Self::new(IoClass::Replay)
    }

    pub fn class(&self) -> IoClass {
        self.class
    }

    pub fn lease(&self) -> Option<&Arc<ReadLease>> {
        self.lease.as_ref()
    }

    pub fn held_view(&self) -> Option<&Arc<HeldView>> {
        self.held_view.as_ref()
    }

    pub fn retained_owner(&self) -> Option<&Arc<dyn Send + Sync>> {
        self.retained_owner.as_ref()
    }

    pub fn with_class(mut self, class: IoClass) -> Self {
        self.class = self.class.max(class);
        self
    }

    pub fn with_lease(mut self, lease: Option<Arc<ReadLease>>) -> Self {
        self.lease = match (self.lease, lease) {
            (Some(parent), Some(next)) => Some(next.earlier(parent)),
            (Some(parent), None) => Some(parent),
            (None, Some(next)) => Some(next),
            (None, None) => None,
        };
        self
    }

    pub fn with_held_view(mut self, view: Arc<HeldView>) -> Self {
        self.held_view = Some(match self.held_view {
            Some(parent) if !Arc::ptr_eq(&parent, &view) => HeldView::nested(parent, view),
            _ => view,
        });
        self
    }

    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellations.push(cancellation);
        self
    }

    pub fn with_retained_owner(mut self, owner: Arc<dyn Send + Sync>) -> Self {
        self.retained_owner = Some(match self.retained_owner {
            Some(parent) if !Arc::ptr_eq(&parent, &owner) => Arc::new((parent, owner)),
            _ => owner,
        });
        self
    }

    pub fn without_read_authority(mut self) -> Self {
        self.held_view = None;
        self.lease = None;
        self
    }

    /// Combines `self` with `other`: keeps the stricter I/O class, earlier read lease,
    /// nested held views, both retained owners, and all cancellation signals.
    pub fn merged_with(&self, other: &Self) -> Self {
        let mut merged = self.clone().with_class(other.class).with_lease(other.lease.clone());
        if let Some(view) = &other.held_view {
            merged = merged.with_held_view(Arc::clone(view));
        }
        merged.cancellations.extend(other.cancellations.iter().cloned());
        if let Some(owner) = &other.retained_owner {
            merged = merged.with_retained_owner(Arc::clone(owner));
        }
        merged
    }
}

/// Per-execution slot holding the active [`ReadContext`] for a query or operation whose
/// storage handles outlive any individual read turn, without creating reference cycles.
#[derive(Clone)]
pub struct ReadContextSlot {
    state: Arc<Mutex<ReadContextState>>,
}

struct ReadContextState {
    base: ReadContext,
    entries: Vec<(u64, ReadContext)>,
    next_id: u64,
}

impl ReadContextSlot {
    pub fn new(base: ReadContext) -> Self {
        Self { state: Arc::new(Mutex::new(ReadContextState { base, entries: Vec::new(), next_id: 0 })) }
    }

    pub fn current(&self) -> ReadContext {
        let state = self.state.lock();
        state.entries.iter().fold(state.base.clone(), |current, (_, ctx)| current.merged_with(ctx))
    }

    /// Adds `ctx` until this guard is dropped, even if other guards are still live.
    pub fn enter(&self, ctx: ReadContext) -> ReadContextGuard<'_> {
        let mut state = self.state.lock();
        let id = state.next_id;
        state.next_id = id.checked_add(1).expect("read context slot identity exhausted");
        state.entries.push((id, ctx));
        ReadContextGuard { slot: self, id }
    }
}

pub struct ReadContextGuard<'a> {
    slot: &'a ReadContextSlot,
    id: u64,
}

impl Drop for ReadContextGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.slot.state.lock();
        let index = state.entries.iter().position(|(id, _)| *id == self.id)
            .expect("read context guard has an active entry");
        let entry = state.entries.remove(index);
        drop(state);
        drop(entry);
    }
}

/// A fixed context with zero or more live per-execution slots.
#[derive(Clone)]
pub struct ReadContextSource {
    base: ReadContext,
    slots: Vec<ReadContextSlot>,
}

impl ReadContextSource {
    pub fn fixed(base: ReadContext) -> Self {
        Self { base, slots: Vec::new() }
    }

    pub fn dynamic(slot: ReadContextSlot) -> Self {
        Self { base: ReadContext::foreground(), slots: vec![slot] }
    }

    pub fn current(&self) -> ReadContext {
        self.slots.iter().fold(self.base.clone(), |ctx, slot| ctx.merged_with(&slot.current()))
    }

    pub fn overlay(&self, other: &Self) -> Self {
        let mut slots = self.slots.clone();
        for slot in &other.slots {
            if !slots.iter().any(|existing| Arc::ptr_eq(&existing.state, &slot.state)) {
                slots.push(slot.clone());
            }
        }
        Self { base: self.base.merged_with(&other.base), slots }
    }
}

async fn run_until_cancelled<F: std::future::Future>(
    cancellations: &[CancellationToken], work: F,
) -> Result<F::Output> {
    match cancellations {
        [] => Ok(work.await),
        [only] => only.run_until_cancelled(work).await
            .ok_or_else(|| Error::Closed("provider read has no subscribers".into())),
        many => {
            if many.iter().any(CancellationToken::is_cancelled) {
                return Err(Error::Closed("provider read has no subscribers".into()));
            }
            let signal = futures::future::select_all(
                many.iter().map(|token| Box::pin(token.cancelled())),
            );
            tokio::select! {
                biased;
                output = work => Ok(output),
                _ = signal => Err(Error::Closed("provider read has no subscribers".into())),
            }
        }
    }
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
    pub fn new(owner: Arc<dyn Send + Sync>) -> Arc<Self> {
        Arc::new(Self { _owners: Arc::from([owner]), roots: Arc::from([]) })
    }

    pub fn rooted(owner: Arc<dyn Send + Sync>, root: Arc<dyn RootReadAuthority>) -> Arc<Self> {
        Arc::new(Self { _owners: Arc::from([owner]), roots: Arc::from([root]) })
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
}

/// Passive I/O admission region tracking in-flight provider operations, read leases and lanes.
/// Holds no task-local publication log (Pass L §3.3, decision 26).
pub struct IoRegion {
    runtime: Arc<dyn Monotonic>,
    closed: Mutex<bool>,
    tasks: TaskTracker,
    parent: Option<Arc<IoRegion>>,
    lifetime: Option<Arc<dyn Send + Sync>>,
    lane: Option<ProviderLane>,
}

#[derive(Clone)]
struct ProviderLane {
    lane: Arc<IoLane>,
    deployment: Option<Arc<str>>,
}

#[derive(Clone)]
pub struct IoAdmission {
    runtime: Arc<dyn Monotonic>,
    lifetimes: Vec<Arc<dyn Send + Sync>>,
    tokens: Vec<TaskTrackerToken>,
    lease: Option<Arc<ReadLease>>,
}

impl IoAdmission {
    /// The initiating admission owns scheduling. Both regions retain the operation.
    pub fn and(mut self, other: Self) -> Self {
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
    pub fn new(runtime: Arc<dyn Monotonic>) -> Arc<Self> {
        Self::region(runtime, None, None, None)
    }

    pub fn child(self: &Arc<Self>) -> Arc<Self> {
        self.child_holding(None)
    }

    pub fn child_holding(self: &Arc<Self>, lifetime: Option<Arc<dyn Send + Sync>>) -> Arc<Self> {
        Self::region(Arc::clone(&self.runtime), Some(Arc::clone(self)), lifetime, self.lane.clone())
    }

    pub fn child_in_lane(self: &Arc<Self>, lane: Arc<IoLane>) -> Arc<Self> {
        Self::region(Arc::clone(&self.runtime), Some(self.clone()), None, Some(ProviderLane { lane, deployment: None }))
    }

    pub fn child_in_deployment_lane(
        self: &Arc<Self>,
        lane: Arc<IoLane>,
        deployment: Arc<str>,
    ) -> Arc<Self> {
        Self::region(
            Arc::clone(&self.runtime),
            Some(self.clone()),
            None,
            Some(ProviderLane { lane, deployment: Some(deployment) }),
        )
    }

    fn region(
        runtime: Arc<dyn Monotonic>,
        parent: Option<Arc<IoRegion>>,
        lifetime: Option<Arc<dyn Send + Sync>>,
        lane: Option<ProviderLane>,
    ) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            closed: Mutex::new(false),
            tasks: TaskTracker::new(),
            parent,
            lifetime,
            lane,
        })
    }

    pub fn admit(&self, ctx: &ReadContext) -> Result<IoAdmission> {
        let closed = self.closed.lock();
        if *closed {
            return Err(Error::Closed("I/O region is closed".into()));
        }
        let lease = if self.parent.is_none() { ctx.lease.clone() } else { None };
        if let Some(lease) = &lease {
            lease.check()?;
        }
        let mut admission = match &self.parent {
            Some(parent) => parent.admit(ctx)?,
            None => {
                let mut lifetimes: Vec<Arc<dyn Send + Sync>> =
                    ctx.retained_owner.iter().cloned().collect();
                if let Some(view) = &ctx.held_view {
                    for root in view.roots.iter() {
                        lifetimes.push(root.begin_io()?);
                    }
                    lifetimes.push(view.clone());
                }
                IoAdmission { runtime: Arc::clone(&self.runtime), tokens: Vec::new(), lifetimes, lease }
            }
        };
        admission.tokens.push(self.tasks.token());
        admission.lifetimes.extend(self.lifetime.iter().cloned());
        Ok(admission)
    }

    pub async fn admit_scheduled(&self, ctx: &ReadContext, bytes: u64) -> Result<IoAdmission> {
        let mut operation = self.admit(ctx)?;
        if let Some(provider) = &self.lane {
            let queued = provider.lane.admit(ctx.class, bytes, provider.deployment.as_ref());
            let admission = run_until_cancelled(&ctx.cancellations, queued).await??;
            if let Some(lease) = &operation.lease {
                lease.check()?;
            }
            operation.lifetimes.push(Arc::new(admission));
        }
        Ok(operation)
    }

    pub fn close(&self) {
        let mut closed = self.closed.lock();
        *closed = true;
        self.tasks.close();
    }

    pub async fn wait(&self) {
        self.tasks.wait().await;
    }

    pub async fn close_and_wait(&self) {
        self.close();
        self.wait().await;
    }

    pub async fn read<T, O, A>(
        &self,
        ctx: &ReadContext,
        owner: Arc<O>,
        target: A,
        work: impl FnOnce(&O, &A) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        self.read_sized(ctx, 0, owner, target, work).await
    }

    pub async fn read_sized<T, O, A>(
        &self,
        ctx: &ReadContext,
        bytes: u64,
        owner: Arc<O>,
        target: A,
        work: impl FnOnce(&O, &A) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        let selection = Arc::new((owner, target));
        let view = HeldView::new(selection.clone());
        let ctx = ctx.clone().with_held_view(view);
        self.run_sized(&ctx, bytes, move || work(&selection.0, &selection.1)).await
    }

    pub fn read_inline<T>(
        &self,
        ctx: &ReadContext,
        work: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let operation = self.admit(ctx)?;
        let lease = operation.lease.clone();
        let result = work();
        drop(operation);
        match lease {
            Some(lease) => lease.classify(result),
            None => result,
        }
    }

    pub fn admit_read<O, A>(
        &self,
        ctx: &ReadContext,
        owner: Arc<O>,
        target: A,
    ) -> Result<IoAdmission>
    where
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        let mut operation = self.admit(ctx)?;
        operation.lifetimes.push(HeldView::new(Arc::new((owner, target))));
        Ok(operation)
    }

    pub async fn read_async<T, O, A, F>(
        &self,
        ctx: &ReadContext,
        owner: Arc<O>,
        target: A,
        work: impl FnOnce(Arc<O>, A) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Clone + Send + Sync + 'static,
        F: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        self.read_async_sized(ctx, 0, owner, target, work).await
    }

    pub async fn read_async_sized<T, O, A, F>(
        &self,
        ctx: &ReadContext,
        bytes: u64,
        owner: Arc<O>,
        target: A,
        work: impl FnOnce(Arc<O>, A) -> F + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Clone + Send + Sync + 'static,
        F: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        let selection = Arc::new((owner, target));
        let view = HeldView::new(selection.clone());
        let cancellations = ctx.cancellations.clone();
        let ctx = ctx.clone().with_held_view(view);
        self.run_async_sized(&ctx, bytes, async move {
            let read = work(selection.0.clone(), selection.1.clone());
            run_until_cancelled(&cancellations, read).await?
        })
        .await
    }

    pub async fn run<T: Send + 'static>(
        &self,
        ctx: &ReadContext,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run_sized(ctx, 0, work).await
    }

    pub async fn run_sized<T: Send + 'static>(
        &self,
        ctx: &ReadContext,
        bytes: u64,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let operation = self.admit_scheduled(ctx, bytes).await?;
        Self::run_admitted(operation, work).await
    }

    pub async fn run_admitted<T: Send + 'static>(
        operation: IoAdmission,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let lease = operation.lease.clone();
        let result = Self::run_admitted_unclassified(operation, work).await;
        match lease {
            Some(lease) => lease.classify(result),
            None => result,
        }
    }

    async fn run_admitted_unclassified<T: Send + 'static>(
        operation: IoAdmission,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let runtime = Arc::clone(&operation.runtime);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        runtime.offload(Box::new(move || {
            // Cancellation drops the receiver. Destroy an undeliverable result while
            // the admission still owns every lease, retained view and lane token.
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                .unwrap_or_else(|_| Err(Error::Task("I/O worker panicked".into())));
            drop(sender.send(result));
            drop(operation);
        })).await;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }

    pub async fn run_async<T: Send + 'static>(
        &self,
        ctx: &ReadContext,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.run_async_sized(ctx, 0, work).await
    }

    pub async fn run_async_sized<T: Send + 'static>(
        &self,
        ctx: &ReadContext,
        bytes: u64,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        Self::run_async_admitted(self.admit_scheduled(ctx, bytes).await?, work).await
    }

    pub async fn run_async_admitted<T: Send + 'static>(
        operation: IoAdmission,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let lease = operation.lease.clone();
        let result = Self::run_async_admitted_unclassified(operation, work).await;
        match lease {
            Some(lease) => lease.classify(result),
            None => result,
        }
    }

    async fn run_async_admitted_unclassified<T: Send + 'static>(
        operation: IoAdmission,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let operation = operation;
            drop(sender.send(work.await));
            drop(operation);
        })
        .await
        .map_err(|error| Error::Task(rtdb_effects::task_stopped(&error).into()))?;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }
}

#[cfg(test)]
mod tests {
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
        let owner = IoRegion::new(rtdb_effects::system::monotonic());
        let region = owner.child_in_lane(lane.clone());
        let mut uploads = Vec::new();
        for _ in 0..13 {
            uploads.push(lane.admit(IoClass::Background, 1, None).await.unwrap());
        }
        let bg = ReadContext::background();
        let fg = ReadContext::foreground();
        let mut background = Box::pin(region.run_async_sized(&bg, 1, async { Ok(7) }));
        assert!(futures::poll!(&mut background).is_pending());
        assert_eq!(region.run_async(&fg, async { Ok(5) }).await.unwrap(), 5);
        drop(uploads);
        assert_eq!(background.await.unwrap(), 7);
        owner.close_and_wait().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raw_read_retains_its_opened_provider_and_exact_target_after_cancellation() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let owner = Arc::new(String::from("root"));
        let ownership = Arc::downgrade(&owner);
        let key = crate::key::ObjectKey::new("blocks/b00.binpb").unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finish, finished) = std::sync::mpsc::channel();
        let read = {
            let region = region.clone();
            tokio::spawn(async move {
                let ctx = ReadContext::foreground();
                region.read(&ctx, owner, key, move |root, key| {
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_waits_for_cancelled_result_destruction() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let retained = Arc::new(());
        let owner = Arc::downgrade(&retained);
        let (working, started) = tokio::sync::oneshot::channel();
        let (finish_work, work_release) = std::sync::mpsc::channel();
        let (dropping, drop_started) = tokio::sync::oneshot::channel();
        let (finish_drop, drop_release) = std::sync::mpsc::channel();
        let ctx = ReadContext::foreground().with_retained_owner(retained);
        let mut request = Box::pin(region.run(&ctx, move || {
            working.send(()).unwrap(); work_release.recv().unwrap();
            Ok(HeldDrop { entered: Some(dropping), release: drop_release })
        }));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap(); drop(request); drop(ctx); finish_work.send(()).unwrap();
        drop_started.await.unwrap();
        assert!(owner.upgrade().is_some());
        let mut close = Box::pin(region.close_and_wait());
        poll_fn(|context| { assert!(close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        finish_drop.send(()).unwrap(); close.await;
        assert!(owner.upgrade().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn child_io_obeys_the_injected_inline_port_even_on_a_parallel_executor() {
        // Construct outside the executor so the port has no parallel owner.
        let inline = std::thread::spawn(rtdb_effects::system::monotonic).join().unwrap();
        assert!(!inline.parallel());
        let root = IoRegion::new(inline);
        let caller = std::thread::current().id();
        let actual = root.child().run(&ReadContext::foreground(), || Ok(std::thread::current().id())).await.unwrap();
        assert_eq!(actual, caller);
        root.close_and_wait().await;
    }

    #[tokio::test]
    async fn delivered_result_is_owned_by_the_caller_after_drain() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let ctx = ReadContext::foreground();
        let result = region.run(&ctx, || Ok(Arc::new(()))).await.unwrap();
        let weak = Arc::downgrade(&result);
        region.close_and_wait().await;
        assert!(weak.upgrade().is_some());
        drop(result); assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn panicking_worker_releases_the_region_and_reports_the_join_failure() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let ctx = ReadContext::foreground();
        let result: Result<()> = region.run(&ctx, || panic!("injected I/O failure")).await;
        assert!(matches!(result, Err(Error::Task(_))));
        region.close_and_wait().await;
    }

    #[tokio::test]
    async fn cancelled_async_waiter_keeps_admitted_work_until_its_final_effect() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let ctx = ReadContext::foreground();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let result = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed = Arc::clone(&result);
        let mut request = Box::pin(region.run_async(&ctx, async move {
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
        assert!(matches!(region.run_async(&ctx, async { Ok(()) }).await, Err(Error::Closed(_))));
        assert!(!result.load(std::sync::atomic::Ordering::Acquire));
        release.send(()).unwrap();
        close.await;
        assert!(result.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn panicking_async_operation_releases_admission_and_reports_join_failure() {
        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let ctx = ReadContext::foreground();
        let result: Result<()> = region.run_async(&ctx, async { panic!("injected asynchronous I/O failure") }).await;
        assert!(matches!(result, Err(Error::Task(_))));
        region.close_and_wait().await;
    }

    #[tokio::test]
    async fn parent_close_rejects_descendants_without_waiting_for_idle_handles() {
        let parent = IoRegion::new(rtdb_effects::system::monotonic());
        let child = parent.child();
        let grandchild = child.child();
        let ctx = ReadContext::foreground();
        parent.close_and_wait().await;
        assert!(matches!(child.admit(&ctx), Err(Error::Closed(_))));
        assert!(matches!(grandchild.admit(&ctx), Err(Error::Closed(_))));
        grandchild.close_and_wait().await;
        child.close_and_wait().await;
    }

    #[tokio::test]
    async fn child_drain_retains_cancelled_work_without_closing_siblings() {
        let parent = IoRegion::new(rtdb_effects::system::monotonic());
        let child = parent.child();
        let sibling = parent.child();
        let ctx = ReadContext::foreground();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = tokio::sync::oneshot::channel();
        let mut request = Box::pin(child.run_async(&ctx, async move { entered.send(()).unwrap(); finish.await.unwrap(); Ok(()) }));
        poll_fn(|context| { assert!(request.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        started.await.unwrap();
        drop(request);
        let mut child_close = Box::pin(child.close_and_wait());
        poll_fn(|context| { assert!(child_close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(matches!(child.admit(&ctx), Err(Error::Closed(_))));
        sibling.run_async(&ctx, async { Ok(()) }).await.unwrap();
        let mut parent_close = Box::pin(parent.close_and_wait());
        poll_fn(|context| { assert!(parent_close.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(matches!(sibling.admit(&ctx), Err(Error::Closed(_))));
        release.send(()).unwrap();
        child_close.await;
        parent_close.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn combined_admissions_retain_cancelled_result_destruction_in_both_regions() {
        let first = IoRegion::new(rtdb_effects::system::monotonic());
        let second = IoRegion::new(rtdb_effects::system::monotonic());
        let ctx = ReadContext::foreground();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = std::sync::mpsc::channel();
        let (dropping, drop_started) = tokio::sync::oneshot::channel();
        let (finish_drop, drop_release) = std::sync::mpsc::channel();
        let admission = first.admit(&ctx).unwrap().and(second.admit(&ctx).unwrap());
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

    #[tokio::test]
    async fn explicit_read_context_enforces_lease_cancellation_and_slot_release() {
        use std::sync::atomic::{AtomicI64, Ordering};

        let region = IoRegion::new(rtdb_effects::system::monotonic());
        let now = Arc::new(AtomicI64::new(0));
        let clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::Relaxed))
        };
        let lease = Arc::new(ReadLease::new(10, clock));
        let owner: Arc<dyn Send + Sync> = Arc::new(());
        let weak = Arc::downgrade(&owner);
        let slot = ReadContextSlot::new(ReadContext::foreground());
        {
            let _guard = slot.enter(
                ReadContext::foreground()
                    .with_lease(Some(Arc::clone(&lease)))
                    .with_held_view(HeldView::new(Arc::clone(&owner)))
                    .with_retained_owner(Arc::clone(&owner)),
            );
            let active = slot.current();
            let admission = region.admit(&active).unwrap();
            drop(owner);
            assert!(weak.upgrade().is_some());
            drop(admission);
        }
        assert!(weak.upgrade().is_none(), "dropping the slot guard releases the retained owner");
        now.store(10, Ordering::Relaxed);
        let expired = ReadContext::foreground().with_lease(Some(lease));
        assert!(matches!(region.admit(&expired), Err(Error::ReadLeaseExpired { .. })));

        let lane = IoLane::cell();
        let lane_region = region.child_in_lane(lane.clone());
        let mut uploads = Vec::new();
        for _ in 0..13 {
            uploads.push(lane.admit(IoClass::Background, 1, None).await.unwrap());
        }
        let cancel = CancellationToken::new();
        cancel.cancel();
        let cancelled = ReadContext::background().with_cancellation(cancel);
        assert!(matches!(
            lane_region.admit_scheduled(&cancelled, 1).await,
            Err(Error::Closed(_))
        ));
        drop(uploads);
        region.close_and_wait().await;
    }
}

#[cfg(test)]
mod overlay_tests {
    use super::*;

    #[tokio::test]
    async fn either_cancellation_signal_can_stop_the_operation() {
        for cancel_parent in [true, false] {
            let parent = CancellationToken::new();
            let child = CancellationToken::new();
            let ctx = ReadContext::foreground().with_cancellation(parent.clone()).merged_with(
                &ReadContext::foreground().with_cancellation(child.clone()),
            );
            let work = run_until_cancelled(&ctx.cancellations, std::future::pending::<()>());
            tokio::pin!(work);
            assert!(futures::poll!(&mut work).is_pending());
            if cancel_parent { parent.cancel(); } else { child.cancel(); }
            assert!(matches!(work.await, Err(Error::Closed(_))));
        }
    }

    #[test]
    fn dropping_guards_out_of_order_removes_only_their_own_context() {
        let left = ReadContextSlot::new(ReadContext::foreground());
        let right = ReadContextSlot::new(ReadContext::foreground());
        let source = ReadContextSource::dynamic(left.clone()).overlay(&ReadContextSource::dynamic(right.clone()));
        let older = left.enter(ReadContext::background());
        let newer = left.enter(ReadContext::replay());
        let right_signal = CancellationToken::new();
        let right_guard = right.enter(ReadContext::foreground().with_cancellation(right_signal.clone()));
        assert_eq!(source.current().class(), IoClass::Background);
        drop(older);
        assert_eq!(source.current().class(), IoClass::Replay);
        right_signal.cancel();
        assert!(source.current().cancellations[0].is_cancelled());
        drop(newer);
        drop(right_guard);
        assert_eq!(source.current().class(), IoClass::Foreground);
        assert!(source.current().cancellations.is_empty());
    }
}
