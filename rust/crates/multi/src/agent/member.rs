//! The node's member record (`member/<pool>/<ring>/<node>`, SPEC r4 §5.1) and, during the cutover, its P4 member item.
//! It is a hint for `rank`: readers filter on `Serving` and on `expires_at` by their own clock, so a node that stops
//! refreshing drops out of every candidate list without anyone marking it dead.

use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{MemberItem, MemberState};
use tokio_util::sync::CancellationToken;

use super::{Agent, ENGINE_VERSION};
use crate::candidates::now_ms;

impl Agent {
    pub(crate) fn member_item(&self) -> MemberItem {
        let held = self.holdings.lock().len();
        let utilization = self.options.max_holdings.map_or(0.0, |max| (held as f64 / max.max(1) as f64).min(1.0));
        MemberItem {
            role: crate::candidates::member_role(self.identity.role()),
            zone: self.options.zone.clone(),
            addr: self.addr.clone(),
            revision: ENGINE_VERSION.into(),
            reads_up_to: rtdb_db::FormatFloor::READ.v as u32,
            state: if self.is_draining() { MemberState::Draining } else { MemberState::Serving },
            utilization,
            expires_at: now_ms() + self.options.member_ttl.as_millis() as i64,
            cache: self.options.cache.clone(),
            peer_cache: self.options.peer_cache.clone(),
        }
    }

    /// Writes the member item and refreshes its `expires_at` every third of the TTL. A failed write only lets the item
    /// expire sooner; it never stops serving (R4).
    pub(crate) async fn run_member(self: Arc<Self>, cancellation: CancellationToken) {
        let refresh = (self.options.member_ttl / 3).max(Duration::from_millis(100));
        loop {
            // A draining node's item is written by the drain and then withdrawn; refreshing it would resurrect it.
            if self.exit.is_cancelled() || self.is_draining() { return; }
            // The member record on the registers: what `rank`, redirects and the format gate read.
            if let Err(error) = self.registers.advertise_member(&self.pool, &self.member, &self.member_record()).await {
                tracing::warn!(code = %error.code, "Could not refresh the member record");
            }
            // The P4 member item, while the pre-draft-4 ingress and worker roster still read it.
            if let Err(error) = self.table.advertise_member(&self.pool, &self.member, self.member_item()).await {
                tracing::debug!(code = %error.code, "Could not refresh the table's member item");
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(refresh) => {}
            }
        }
    }
}
