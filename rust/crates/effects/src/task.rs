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

/// Work owned by one resource. The executor comes from the resource's host,
/// even when a caller submits work from a thread outside the executor.
/// Dropping the group cancels outstanding work. Tasks must not own the group.
#[derive(Default)]
pub struct TaskGroup(std::sync::Mutex<Vec<(std::sync::Weak<()>, logkeeper_effects::Spawned)>>);

impl TaskGroup {
    /// Refusal drops the future immediately, just like cancellation.
    pub fn start(&self, executor: &dyn logkeeper_effects::Monotonic, work: logkeeper_effects::Task) {
        let running = std::sync::Arc::new(());
        let live = std::sync::Arc::downgrade(&running);
        let Ok(handle) = executor.spawn(Box::pin(async move {
            let _running = running;
            work.await;
        })) else { return };
        let mut tasks = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        tasks.retain(|(live, _)| live.strong_count() != 0);
        tasks.push((live, handle));
    }
}
