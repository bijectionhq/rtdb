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
