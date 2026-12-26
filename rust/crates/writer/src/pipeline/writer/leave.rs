//! Whether the writer is asked to leave, for an append that waits until the node has room for it.
//!
//! Logkeeper sets no limit on that wait, and a full node is the one that an operator moves databases away from.

#[path = "leave_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leave_step;

use std::sync::Arc;

use tokio::sync::watch;

use super::{AttemptError, submission::withdrawn};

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

    /// Waits until `room` ends. It gives up if the writer is asked to leave while there is none: nothing was sent, so the
    /// caller is told that its write was withdrawn. An append that finds room goes on.
    pub(super) async fn room(&self, room: impl Future<Output = ()>) -> Result<(), AttemptError> {
        tokio::select! {
            biased;
            () = room => Ok(()),
            () = self.asked() => Err(AttemptError::BeforeAppend(withdrawn())),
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

    #[tokio::test]
    async fn a_wait_for_room_ends_while_the_writer_is_asked_to_leave_and_only_then() {
        let asks = LeaveAsks::default();
        let mut wait = Box::pin(asks.room(std::future::pending()));
        assert!(futures::poll!(&mut wait).is_pending());
        let (first, second) = (asks.ask(), asks.ask());
        let Err(AttemptError::BeforeAppend(refused)) = wait.await else { panic!("the wait gives up") };
        assert_eq!(refused.code, withdrawn().code);
        assert!(asks.room(std::future::ready(())).await.is_ok(), "an append that finds room goes on");
        drop(first);
        assert!(asks.room(std::future::pending()).await.is_err());
        drop(second);
        assert!(futures::poll!(Box::pin(asks.room(std::future::pending()))).is_pending(), "the writer stays");
    }
}
