//! The due items that a node holds a claim on.

use tokio_util::{sync::CancellationToken, task::{TaskTracker, task_tracker::TaskTrackerToken}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claims_step;

/// The claims of one node's due runner. The node closes it when it begins to drain, and it is the one answer to whether the
/// node drains. A claim that is still held then ends with its act, or goes back when the drain asks for it.
#[derive(Default)]
pub struct DueClaims {
    held: TaskTracker,
    back: CancellationToken,
}

impl DueClaims {
    /// The node takes no further due item. What it holds goes on.
    pub fn close(&self) { self.held.close(); }

    pub fn closed(&self) -> bool { self.held.is_closed() }

    /// Counts a claim from before it is written until its item is settled, or `None` once the node drains.
    pub(super) fn take(&self) -> Option<TaskTrackerToken> {
        // Counted before the question, so that `ended` waits for the claim or the claim is not written.
        let counted = self.held.token();
        claims_step::may_claim(self.held.is_closed()).then_some(counted)
    }

    /// Ends once the drain wants the claims back.
    pub(super) async fn asked_back(&self) { self.back.cancelled().await; }

    /// Waits until the node is closed and holds no claim.
    pub async fn ended(&self) { self.held.wait().await; }

    /// Stops the acts that run under a claim without waiting for settlement.
    pub fn ask_back(&self) {
        self.close();
        self.back.cancel();
    }

    /// Stops the acts that run under a claim, and waits until their items are free for another node.
    pub async fn give_back(&self) {
        self.ask_back();
        self.ended().await;
    }
}
