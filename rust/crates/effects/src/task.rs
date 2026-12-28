//! Where a task starts. `clippy.toml` and `tools/crate-graph/purity.py` refuse `tokio::spawn` below the process roots, so
//! every task of a library starts here.

use std::future::Future;

pub use tokio::task::JoinHandle;

/// Starts `future` on the runtime of the caller. The task goes on when the handle is dropped, so an owner keeps it in an
/// `AbortOnDropHandle`, or joins it.
#[allow(clippy::disallowed_methods, reason = "This is the one place that starts a task.")]
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(future)
}

#[tokio::test]
async fn dropping_a_join_handle_does_not_cancel_its_task() {
    let (release, wait) = tokio::sync::oneshot::channel();
    let (done, answer) = tokio::sync::oneshot::channel();
    let task = spawn(async move { done.send(wait.await.unwrap()).unwrap(); });
    drop(task);
    release.send(7).unwrap();
    assert_eq!(answer.await.unwrap(), 7);
}

/// The runtime that must receive a release even when the owner is dropped on a different thread.
#[derive(Clone)]
pub struct Executor(tokio::runtime::Handle);

impl Executor {
    pub fn capture() -> Option<Self> { tokio::runtime::Handle::try_current().ok().map(Self) }

    pub fn start<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let _entered = self.0.enter();
        spawn(future)
    }
}

/// The runtime opening a resource also drives its background work, including
/// when a caller later submits work from a thread outside that runtime.
/// Dropping the group aborts all its tasks. Tasks must not own the group.
pub struct TaskGroup {
    executor: Executor,
    tasks: std::sync::Mutex<tokio::task::JoinSet<()>>,
}

impl TaskGroup {
    pub fn capture() -> Option<Self> {
        let executor = Executor::capture()?;
        Some(Self { executor, tasks: std::sync::Mutex::new(tokio::task::JoinSet::new()) })
    }

    pub fn start(&self, work: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while tasks.try_join_next().is_some() {}
        tasks.spawn_on(work, &self.executor.0);
    }
}

#[test]
fn capture_without_a_runtime_returns_none() {
    assert!(Executor::capture().is_none());
    assert!(TaskGroup::capture().is_none());
}

#[tokio::test]
async fn a_request_from_outside_the_single_thread_executor_runs_on_the_opening_runtime() {
    let group = TaskGroup::capture().unwrap();
    let (done, answer) = tokio::sync::oneshot::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| group.start(async move { done.send(7).unwrap(); }));
    });
    assert_eq!(answer.await.unwrap(), 7);
}

#[tokio::test]
async fn dropping_a_group_cancels_even_unpolled_work() {
    let group = TaskGroup::capture().unwrap();
    let (done, answer) = tokio::sync::oneshot::channel();
    group.start(async move { done.send(7).unwrap(); });
    drop(group);
    assert!(answer.await.is_err());
}
