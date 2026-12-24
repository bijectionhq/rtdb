//! The acts of this node that run to their end although their caller is gone.

use std::cell::Cell;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_value::error::Result;
use tokio::sync::{Semaphore, oneshot};
use tokio_util::task::TaskTracker;
use tracing::Instrument as _;

use super::dispatch_unavailable;

/// How many acts of callers run on a node at once. An act that runs on after its caller left keeps its place, so callers that
/// ask and leave cannot pile up more. Of the acts on one database, its turn lets one at a time change anything.
const CALLERS_ACTS_AT_ONCE: usize = 256;

tokio::task_local! {
    /// Whether the act that this task runs for a caller has taken the turn of a database.
    static BEGUN: Cell<bool>;
}

/// The act that this task runs for a caller has taken the turn of a database. From here on it runs to its end.
pub(crate) fn begun() { let _ = BEGUN.try_with(|begun| begun.set(true)); }

/// Every act that was started here and may outlive its caller. [`super::acts::LifecycleActs`] holds the only one of a node,
/// and the drain waits on it before it moves the databases.
pub(crate) struct StartedActs {
    running: TaskTracker,
    places: Arc<Semaphore>,
}

impl Default for StartedActs {
    fn default() -> Self {
        Self { running: TaskTracker::default(), places: Arc::new(Semaphore::new(CALLERS_ACTS_AT_ONCE)) }
    }
}

impl StartedActs {
    /// Runs `act` to its end, whether or not its caller still waits. A caller dropped after the head seal would otherwise
    /// leave a head that nobody goes on with. An answer that nobody takes, with any use it holds, is dropped inside the
    /// act. Nothing starts once the node drains.
    pub(crate) async fn to_its_end<T: Send + 'static>(&self, act: impl Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        self.run(|tell| async move { drop(tell.send(act.await)); }).await
    }

    /// Runs `act` for a caller that may leave and whose right to order it ends with `right`.
    ///
    /// Until the act has the turn of its database it goes with its caller, and with that right. An act that waited past
    /// either changes nothing under a turn. Once it has the turn it runs to its end, because what it seated or sealed is
    /// given back only there. Each of its steps still judges what it judged before, and giving back needs no caller's right.
    ///
    /// The refusal of a node that drains comes before the act and says that nothing was done, so another node can be asked. An
    /// act that stopped on its way says that it may have been done.
    pub(crate) async fn for_caller<T: Send + 'static>(
        &self, right: Option<&DispatchBudget>, act: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let place = Arc::clone(&self.places).acquire_owned();
        let place = match right {
            Some(right) => right.run(place).await.ok_or_else(dispatch_unavailable)?,
            None => place.await,
        }.map_err(|_| dispatch_unavailable())?;
        let right = right.cloned();
        self.run(|mut tell| async move {
            let _place = place;
            let ended = {
                let over = async {
                    match &right {
                        Some(right) => right.elapsed().await,
                        None => std::future::pending().await,
                    }
                };
                let left = async {
                    tokio::select! {
                        () = tell.closed() => {}
                        () = over => {}
                    }
                };
                BEGUN.scope(Cell::new(false), unless_left(act, left)).await
            };
            drop(tell.send(ended));
        }).await
    }

    async fn run<T: Send + 'static, F: Future<Output = ()> + Send + 'static>(
        &self, act: impl FnOnce(oneshot::Sender<Result<T>>) -> F,
    ) -> Result<T> {
        let (running, told) = {
            // Counted before the question, so that `finish` waits for an act or the act does not start.
            let _counted = self.running.token();
            if self.running.is_closed() { return Err(dispatch_unavailable()); }
            let (tell, told) = oneshot::channel();
            (self.running.spawn(act(tell).in_current_span()), told)
        };
        if let Ok(answer) = told.await { return answer; }
        match running.await {
            Err(stopped) if stopped.is_panic() => std::panic::resume_unwind(stopped.into_panic()),
            // The runtime stopped the act on its way.
            _ => Err(dispatch_unavailable().with_prior_use_unknown()),
        }
    }

    /// Starts no further act and waits for those that run.
    pub(crate) async fn finish(&self) {
        self.running.close();
        self.running.wait().await;
    }
}

/// `act`, or a refusal of unknown effect if `left` ends before the act has [`begun`].
async fn unless_left<T>(act: impl Future<Output = Result<T>>, left: impl Future<Output = ()>) -> Result<T> {
    let (mut act, mut left) = (pin!(act), pin!(left));
    std::future::poll_fn(|cx| {
        // First, so that a turn which comes free after the right has ended is not taken.
        if !BEGUN.with(Cell::get) && left.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(dispatch_unavailable().with_prior_use_unknown()));
        }
        act.as_mut().poll(cx)
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_act_goes_on_without_its_caller_and_the_drain_waits_for_it() {
        let acts = Arc::new(StartedActs::default());
        let (proceed, held) = oneshot::channel::<()>();
        let (ended, mut end) = oneshot::channel::<()>();
        {
            let act = acts.to_its_end(async move {
                let _ = held.await;
                let _ = ended.send(());
                Ok(())
            });
            tokio::pin!(act);
            assert!(futures::poll!(&mut act).is_pending());
        }
        let finishing = acts.finish();
        tokio::pin!(finishing);
        assert!(futures::poll!(&mut finishing).is_pending());
        assert!(end.try_recv().is_err());
        proceed.send(()).unwrap();
        finishing.await;
        end.try_recv().unwrap();
        assert_eq!(acts.to_its_end(async { Ok(()) }).await.unwrap_err().code, dispatch_unavailable().code);
    }

    #[tokio::test]
    async fn an_answer_that_nobody_takes_is_dropped_before_the_drain_goes_on() {
        let acts = StartedActs::default();
        let answer = Arc::new(());
        let (proceed, held) = oneshot::channel::<()>();
        {
            let kept = Arc::clone(&answer);
            let act = acts.to_its_end(async move { let _ = held.await; Ok(kept) });
            tokio::pin!(act);
            assert!(futures::poll!(&mut act).is_pending());
        }
        proceed.send(()).unwrap();
        acts.finish().await;
        assert_eq!(Arc::strong_count(&answer), 1);
    }
}
