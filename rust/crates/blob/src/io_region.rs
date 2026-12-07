use std::sync::Arc;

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
    lifetimes: Vec<Arc<dyn Send + Sync>>,
    tokens: Vec<TaskTrackerToken>,
    lease: Option<Arc<ReadLease>>,
}

impl IoAdmission {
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
    pub fn new() -> Arc<Self> {
        Self::region(None, None, None)
    }

    pub fn in_class<F: std::future::Future>(
        class: IoClass,
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        let class = IO_CLASS.try_with(|current| class.max(*current)).unwrap_or(class);
        IO_CLASS.scope(class, work)
    }

    pub async fn retaining<T>(
        owner: Arc<dyn Send + Sync>,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        let owner: Arc<dyn Send + Sync> = match RETAINED_OWNER.try_with(Arc::clone) {
            Ok(parent) if !Arc::ptr_eq(&parent, &owner) => Arc::new((parent, owner)),
            _ => owner,
        };
        RETAINED_OWNER.scope(owner, work).await
    }

    pub async fn reading<F: std::future::Future>(view: Arc<HeldView>, work: F) -> F::Output {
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

    pub fn inherit_reading<F: std::future::Future>(
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        let view = Self::current_held_view();
        let work = Self::in_class(IoClass::Foreground, Self::leased(None, work));
        async move {
            match view {
                Some(view) => Self::reading(view, work).await,
                None => work.await,
            }
        }
    }

    pub fn leased<F: std::future::Future>(
        lease: Option<Arc<ReadLease>>,
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        use tokio_util::either::Either;
        let lease = match (lease, Self::current_read_lease()) {
            (Some(lease), Some(parent)) => lease.earlier(parent),
            (Some(lease), None) => lease,
            (None, Some(parent)) => parent,
            (None, None) => return Either::Right(work),
        };
        Either::Left(READ_LEASE.scope(Some(lease), work))
    }

    pub fn current_read_lease() -> Option<Arc<ReadLease>> {
        READ_LEASE.try_with(Clone::clone).ok().flatten()
    }

    pub fn child(self: &Arc<Self>) -> Arc<Self> {
        self.child_holding(None)
    }

    pub fn child_holding(self: &Arc<Self>, lifetime: Option<Arc<dyn Send + Sync>>) -> Arc<Self> {
        Self::region(Some(Arc::clone(self)), lifetime, self.lane.clone())
    }

    pub fn child_in_lane(self: &Arc<Self>, lane: Arc<IoLane>) -> Arc<Self> {
        Self::region(Some(self.clone()), None, Some(ProviderLane { lane, deployment: None }))
    }

    pub fn child_in_deployment_lane(
        self: &Arc<Self>,
        lane: Arc<IoLane>,
        deployment: Arc<str>,
    ) -> Arc<Self> {
        Self::region(
            Some(self.clone()),
            None,
            Some(ProviderLane { lane, deployment: Some(deployment) }),
        )
    }

    fn region(
        parent: Option<Arc<IoRegion>>,
        lifetime: Option<Arc<dyn Send + Sync>>,
        lane: Option<ProviderLane>,
    ) -> Arc<Self> {
        Arc::new(Self {
            closed: Mutex::new(false),
            tasks: TaskTracker::new(),
            parent,
            lifetime,
            lane,
        })
    }

    pub fn admit(&self) -> Result<IoAdmission> {
        let closed = self.closed.lock();
        if *closed {
            return Err(Error::Closed("I/O region is closed".into()));
        }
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
                IoAdmission { tokens: Vec::new(), lifetimes, lease }
            }
        };
        admission.tokens.push(self.tasks.token());
        admission.lifetimes.extend(self.lifetime.iter().cloned());
        Ok(admission)
    }

    pub async fn admit_scheduled(&self, bytes: u64) -> Result<IoAdmission> {
        let mut operation = self.admit()?;
        if let Some(provider) = &self.lane {
            let class = IO_CLASS.try_with(|class| *class).unwrap_or(IoClass::Foreground);
            let queued = provider.lane.admit(class, bytes, provider.deployment.as_ref());
            let admission = match READ_CANCELLATION.try_with(Clone::clone) {
                Ok(cancellation) => cancellation
                    .run_until_cancelled(queued)
                    .await
                    .ok_or_else(|| Error::Closed("provider read has no subscribers".into()))??,
                Err(_) => queued.await?,
            };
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

    pub async fn run_blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run(work).await
    }

    pub async fn read<T, O, A>(
        &self,
        owner: Arc<O>,
        target: A,
        work: impl FnOnce(&O, &A) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        self.read_sized(0, owner, target, work).await
    }

    pub async fn read_sized<T, O, A>(
        &self,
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
        Self::reading(view, self.run_sized(bytes, move || work(&selection.0, &selection.1))).await
    }

    pub fn read_inline<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let operation = self.admit()?;
        let lease = operation.lease.clone();
        let result = work();
        drop(operation);
        match lease {
            Some(lease) => lease.classify(result),
            None => result,
        }
    }

    pub fn admit_read<O, A>(&self, owner: Arc<O>, target: A) -> Result<IoAdmission>
    where
        O: Send + Sync + ?Sized + 'static,
        A: Send + Sync + 'static,
    {
        let mut operation = self.admit()?;
        operation.lifetimes.push(HeldView::new(Arc::new((owner, target))));
        Ok(operation)
    }

    pub async fn cancelling_reads<F: std::future::Future>(
        cancellation: CancellationToken,
        work: F,
    ) -> F::Output {
        READ_CANCELLATION.scope(cancellation, work).await
    }

    pub async fn read_async<T, O, A, F>(
        &self,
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
        self.read_async_sized(0, owner, target, work).await
    }

    pub async fn read_async_sized<T, O, A, F>(
        &self,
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
        let cancellation = READ_CANCELLATION.try_with(Clone::clone).ok();
        Self::reading(
            view,
            self.run_async_sized(bytes, async move {
                let read = work(selection.0.clone(), selection.1.clone());
                match cancellation {
                    Some(cancellation) => cancellation
                        .run_until_cancelled(read)
                        .await
                        .ok_or_else(|| Error::Closed("provider read has no subscribers".into()))?,
                    None => read.await,
                }
            }),
        )
        .await
    }

    pub async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run_sized(0, work).await
    }

    pub async fn run_sized<T: Send + 'static>(
        &self,
        bytes: u64,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let operation = self.admit_scheduled(bytes).await?;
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
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let operation = operation;
            drop(sender.send(work()));
            drop(operation);
        })
        .await
        .map_err(|error| Error::Task(error.to_string()))?;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }

    pub async fn run_async<T: Send + 'static>(
        &self,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.run_async_sized(0, work).await
    }

    pub async fn run_async_sized<T: Send + 'static>(
        &self,
        bytes: u64,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        Self::run_async_admitted(self.admit_scheduled(bytes).await?, work).await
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
        let work = Self::inherit_reading(work);
        tokio::spawn(async move {
            let operation = operation;
            drop(sender.send(work.await));
            drop(operation);
        })
        .await
        .map_err(|error| Error::Task(error.to_string()))?;
        receiver.await.map_err(|error| Error::Task(error.to_string()))?
    }
}
