//! The node's member record (`member/<pool>/<ring>/<node>`, SPEC r4 §5.1). It is a hint for `rank`: readers filter on
//! `draining` and on `expires_at` by their own clock, so a node that stops refreshing drops out of every candidate list
//! without anyone marking it dead.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::Agent;

impl Agent {
    /// Writes the member record and refreshes its `expires_at` every third of the TTL. A failed write only lets the
    /// record expire sooner; it never stops serving (R4).
    pub(crate) async fn run_member(self: Arc<Self>, cancellation: CancellationToken) {
        let refresh = (self.options.member_ttl / 3).max(Duration::from_millis(100));
        loop {
            // A draining node's record is written by the drain and then withdrawn; refreshing it would resurrect it.
            if self.exit.is_cancelled() || self.is_draining() { return; }
            if let Err(error) = self.registers.advertise_member(&self.pool, &self.member, &self.member_record()).await {
                tracing::warn!(code = %error.code, "Could not refresh the member record");
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(refresh) => {}
            }
        }
    }
}
