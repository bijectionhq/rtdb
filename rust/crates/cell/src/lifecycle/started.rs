//! The acts of this node that run to their end although their caller is gone.

use rtdb_value::error::Result;
use tokio::sync::oneshot;
use tokio_util::task::TaskTracker;
use tracing::Instrument as _;

use super::dispatch_unavailable;

/// Every act that was started here and may outlive its caller. [`super::acts::LifecycleActs`] holds the only one of a node,
/// and the drain waits on it before it moves the databases.
#[derive(Default)]
pub(crate) struct StartedActs {
    running: TaskTracker,
}

impl StartedActs {
    /// Runs `act` to its end, whether or not its caller still waits. A caller dropped after the head seal would otherwise
    /// leave a head that nobody goes on with. An answer that nobody takes, with any use it holds, is dropped inside the
    /// act. Nothing starts once the node drains.
    pub(crate) async fn to_its_end<T: Send + 'static>(&self, act: impl Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        let (running, told) = {
            // Counted before the question, so that `finish` waits for an act or the act does not start.
            let _counted = self.running.token();
            if self.running.is_closed() { return Err(dispatch_unavailable()); }
            let (tell, told) = oneshot::channel();
            (self.running.spawn(async move { drop(tell.send(act.await)); }.in_current_span()), told)
        };
        if let Ok(answer) = told.await { return answer; }
        match running.await {
            Err(stopped) if stopped.is_panic() => std::panic::resume_unwind(stopped.into_panic()),
            _ => Err(dispatch_unavailable()),
        }
    }

    /// Starts no further act and waits for those that run.
    pub(crate) async fn finish(&self) {
        self.running.close();
        self.running.wait().await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
