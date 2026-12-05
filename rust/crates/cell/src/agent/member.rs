//! The node's member record (`member/<pool>/<ring>/<node>`, SPEC r4 §5.1). It is a hint for `rank`: readers filter on
//! `draining` and on `expires_at` by their own clock, so a node that stops refreshing drops out of every candidate list
//! without anyone marking it dead.

use std::sync::Arc;
use std::time::Duration;

use rtdb_store::directory::Domain;
use rtdb_types::AnomalyCategory;
use tokio_util::sync::CancellationToken;

use super::Agent;

impl Agent {
    pub(super) async fn refresh_membership(&self) -> rtdb_types::Result<()> {
        let heartbeat = (self.options.member_ttl / 3).max(Duration::from_millis(100));
        self.membership.publish(&self.registers, &self.pool, &self.member, self.clock, heartbeat).await
    }


    /// Writes the member record and refreshes its `expires_at` every third of the TTL. A failed write only lets the
    /// record expire sooner; it never stops serving (R4).
    /// The node first binds its pool to the storage domain it serves, and advertises only once it has: a node whose
    /// pool another domain's nodes bound first exits rather than join it.
    pub(crate) async fn run_member(self: Arc<Self>, cancellation: CancellationToken) {
        let refresh = (self.options.member_ttl / 3).max(Duration::from_millis(100));
        let domain = Domain::new(self.databases.storage().domain().as_str());
        let mut bound = false;
        loop {
            // A draining node's record is written by the drain and then withdrawn; refreshing it would resurrect it.
            if self.exit.is_cancelled() || self.is_draining() { return; }
            if !bound {
                match self.registers.shared().pool_domains().bind_pool_domain(&self.pool, &domain).await {
                    Ok(()) => bound = true,
                    Err(error) if error.category == AnomalyCategory::Incorrect => {
                        tracing::error!(code = %error.code, message = ?error.message, "This node serves another storage domain than its pool; exiting");
                        self.exit.cancel();
                        return;
                    }
                    Err(error) => tracing::warn!(code = %error.code, "Could not bind the pool to its storage domain"),
                }
            }
            if bound {
                match self.registers.members().advertise_member(&self.pool, &self.member, &self.member_record()).await {
                    Ok(_) => {
                        if let Err(error) = self.refresh_membership().await {
                            tracing::warn!(code = %error.code, "Could not refresh pool membership");
                        }
                    }
                    Err(error) => tracing::warn!(code = %error.code, "Could not refresh the member record"),
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(refresh) => {}
            }
        }
    }
}
