//! Whether the writer is asked to leave, for an append that waits until the log has room for it.
//!
//! The log sets no limit on that wait, and a full node is the one that an operator moves databases away from.

#[path = "leave_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leave_step;

use std::sync::Arc;

use tokio::sync::watch;

/// How long a writer that is asked to leave waits for an append to land.
const LANDING_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// The commands that end this writer and did not run yet. A handle and every append of the writer share it.
#[derive(Clone)]
pub(in crate::pipeline) struct LeaveAsks(Arc<watch::Sender<usize>>);

impl Default for LeaveAsks {
    fn default() -> Self { Self(Arc::new(watch::channel(leave_step::initial()).0)) }
}

impl LeaveAsks {
    /// Raised before the command is sent, so a writer that waits for room comes to its commands.
    pub(super) fn ask(&self) -> Leaving {
        self.0.send_modify(|asks| {
            #[allow(clippy::expect_used, reason = "Each outstanding ask owns a distinct strong reference to this sender.")]
            let next = leave_step::begin(*asks).expect("a live sender has room for another guard");
            *asks = next;
        });
        Leaving(self.clone())
    }

    /// Resolves once the writer has been asked to leave for [`LANDING_WAIT`]. An append on its way lands well within that
    /// time, so what is still out then waits for room in the log.
    pub(super) fn overdue(&self, clock: Arc<dyn bijection_effects::Monotonic>) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut asks = self.0.subscribe();
        async move {
            loop {
                if asks.wait_for(|asks| *asks > 0).await.is_err() { std::future::pending::<()>().await; }
                let due = clock.now().saturating_add(LANDING_WAIT);
                tokio::select! {
                    () = clock.sleep_until(due) => return,
                    stays = asks.wait_for(|asks| *asks == 0) => {
                        let closed = stays.is_err();
                        drop(stays);
                        if closed { std::future::pending::<()>().await; }
                    }
                }
            }
        }
    }

    /// Resolves once the writer is asked to leave, and at once if it already is.
    pub(super) fn asked(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut asks = self.0.subscribe();
        async move {
            // No command can come once every sender is gone.
            if asks.wait_for(|asks| *asks > 0).await.is_err() { std::future::pending::<()>().await; }
        }
    }
}

/// One command that ends the writer. It travels with the command and ends with it, so a writer that stays, because the
/// move was refused or the caller went away before the command was sent, waits for room again.
pub(super) struct Leaving(LeaveAsks);

impl Drop for Leaving {
    fn drop(&mut self) {
        self.0.0.send_modify(|asks| {
            #[allow(clippy::expect_used, reason = "Only ask creates a guard and each guard is dropped once.")]
            let next = leave_step::finish(*asks).expect("a leaving guard owns one ask");
            *asks = next;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_append_is_left_behind_only_once_the_writer_was_asked_to_leave_for_the_whole_wait() {
        let asks = LeaveAsks::default();
        let clock: Arc<dyn bijection_effects::Monotonic> = Arc::new(bijection_effects::SystemMonotonic);
        let mut overdue = Box::pin(asks.overdue(Arc::clone(&clock)));
        let first = asks.ask();
        tokio::select! { () = &mut overdue => panic!("it lands meanwhile"), () = tokio::time::sleep(LANDING_WAIT / 2) => {} }
        drop(first);
        tokio::select! { () = &mut overdue => panic!("the writer stays"), () = tokio::time::sleep(2 * LANDING_WAIT) => {} }
        let _second = asks.ask();
        overdue.await;
    }
}
