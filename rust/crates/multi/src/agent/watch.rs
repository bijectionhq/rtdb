//! Node-local timers. None decides authority: the head register does.
//!
//! * Idle parking: a database nobody used for `park_after` parks (`Hot{me} → Cold`).
//! * The certificate's renewal standing (SPEC P6): at `Release` every database moves to its `rank` successor and no
//!   wake is made until the standing returns to `Serving`; at `Expired` the node exits, since keepers refuse its key.

use std::sync::Arc;
use std::time::Duration;

use rtdb_identity::Standing;
use tokio_util::sync::CancellationToken;

use super::Agent;
use crate::peer::Inc;

impl Agent {
    pub(crate) async fn run_idle(self: Arc<Self>, cancellation: CancellationToken) {
        let Some(park_after) = self.options.park_after else { return };
        let interval = (park_after / 4).max(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(interval) => {}
            }
            let idle: Vec<Inc> = self.holdings.lock().iter()
                .filter(|(_, tenancy)| tenancy.in_use == 0 && tenancy.last_used.elapsed() >= park_after)
                .map(|(inc, _)| *inc).collect();
            for inc in idle {
                if let Err(error) = self.park(inc).await {
                    tracing::warn!(%inc, code = %error.code, "Parking failed; the holding keeps serving");
                }
            }
        }
    }

    /// Follows the identity's renewal standing. `activate_verdict` refuses claims while the standing may not hold.
    pub(crate) async fn run_standing(self: Arc<Self>, cancellation: CancellationToken) {
        let mut standing = self.standing.clone();
        loop {
            let current = *standing.borrow_and_update();
            match current {
                Standing::Serving { .. } | Standing::Overdue { .. } => {}
                Standing::Release { .. } => {
                    tracing::error!("The node certificate is due to expire unrenewed; releasing every holding");
                    self.move_all().await;
                }
                Standing::Expired => {
                    tracing::error!("The node certificate expired; the node exits");
                    self.exit.cancel();
                    return;
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                changed = standing.changed() => if changed.is_err() { return },
            }
        }
    }
}
