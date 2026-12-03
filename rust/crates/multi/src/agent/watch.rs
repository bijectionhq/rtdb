//! Holder-local timers. None decides authority; each ends a holding through the release order.
//!
//! * The serving watchdog `w_serve` (SPEC §4.3): a holding that cannot confirm its tenure at the keepers for `w_serve`
//!   closes its view and releases. When every holding of a pass fired, the node exits: a gray-failed node stops instead
//!   of holding databases it cannot serve.
//! * Idle parking (SPEC §5.6): a holding nobody used for `park_after` parks.
//! * The certificate's renewal standing (SPEC P6): at `Release` every holding is released in order and no claim is made
//!   until the standing returns to `Serving`; at `Expired` the node exits, since keepers refuse its connections.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rtdb_identity::Standing;
use rtdb_journal_logkeeper::Epoch;
use tokio_util::sync::CancellationToken;

use super::Agent;
use crate::peer::Inc;

impl Agent {
    pub(crate) async fn run_watchdog(self: Arc<Self>, cancellation: CancellationToken) {
        let interval = (self.options.w_serve / 3).max(Duration::from_millis(100));
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(interval) => {}
            }
            let probes: Vec<_> = self.holdings.lock().iter()
                .map(|(inc, tenancy)| (*inc, tenancy.log.clone(), tenancy.epoch, tenancy.confirmed)).collect();
            if probes.is_empty() { continue; }
            let mut fired = 0;
            for (inc, log, epoch, confirmed) in &probes {
                match tokio::time::timeout(self.options.w_serve, log.head_lin()).await {
                    Ok(Ok(head)) if head.holds(*epoch) && !head.released => {
                        if let Some(tenancy) = self.holdings.lock().get_mut(inc).filter(|tenancy| tenancy.epoch == *epoch) {
                            tenancy.confirmed = Instant::now();
                        }
                    }
                    Ok(Ok(_)) => self.fenced(*inc, *epoch).await,
                    _ if confirmed.elapsed() >= self.options.w_serve => {
                        fired += 1;
                        tracing::warn!(%inc, "The serving watchdog fired; releasing");
                        if let Err(error) = self.release(*inc, None).await {
                            tracing::warn!(%inc, code = %error.code, "The watchdog release failed; the holding fails over after q_W");
                        }
                    }
                    _ => {}
                }
            }
            if fired == probes.len() {
                tracing::error!(holdings = fired, "Every holding's serving watchdog fired; the node exits");
                self.exit.cancel();
                return;
            }
        }
    }

    /// The keepers name a newer tenure, a release or an end: this holding is over. Its view closes and nothing is sent,
    /// because the tenure is no longer this node's to release.
    async fn fenced(&self, inc: Inc, epoch: Epoch) {
        let turn = self.turn(inc);
        let _turn = turn.lock().await;
        let removed = {
            let mut holdings = self.holdings.lock();
            match holdings.get(&inc) {
                Some(tenancy) if tenancy.epoch == epoch => holdings.remove(&inc),
                _ => None,
            }
        };
        if let Some(tenancy) = removed {
            tracing::info!(%inc, "The keepers fenced this holding; closing its view");
            self.close_view(inc).await;
            self.shutdown_writer(inc, &tenancy.serving).await;
            drop(tenancy);
        }
    }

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
                    self.release_all().await;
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
