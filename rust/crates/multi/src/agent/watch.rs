//! Node-local timers. None decides authority: the head register does.
//!
//! * Idle parking: a database nobody used for `park_after`, and whose source committed nothing in it, parks
//!   (`Hot{me} → Cold`); its `source` timer then polls upstream.
//! * The writer tick: a written database whose segment a member fenced, or whose member was lost, self-seals onto
//!   fresh members (`CellLifecycle::reseal`), most unflushed bytes first (§9 Q7); then an idle written database whose
//!   keeper witness has waited β appends a `Beacon` that folds it (`CellLifecycle::witness_beacons`), and one whose
//!   writer failed to destroy a revoked custody group's key runs a reclaim pass (`CellLifecycle::reclaims`), and one
//!   whose fold owes a Store closure scan advances it (`CellLifecycle::closure_scans`).
//! * The certificate's renewal standing (SPEC P6): at `Expiring` every database moves to its `rank` successor and no
//!   wake is made until the standing returns to `Serving`; at `Expired` the node exits, since keepers refuse its key.

use std::sync::Arc;
use std::time::Duration;

use rtdb_identity::Standing;
use tokio_util::sync::CancellationToken;

use super::Agent;
use rtdb_cell::peer::LineageDbId;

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
            let idle: Vec<LineageDbId> = self.holdings.lock().iter()
                .filter(|(_, tenancy)| {
                    tenancy.in_use == 0 && tenancy.last_used.elapsed() >= park_after && tenancy.serving.source_quiet_for(park_after)
                })
                .map(|(db_id, _)| *db_id).collect();
            for db_id in idle {
                if let Err(error) = self.park(db_id).await {
                    tracing::warn!(%db_id, code = %error.code, "Parking failed; the holding keeps serving");
                }
            }
        }
    }

    /// The writer tick: every `reseal_every` (or β, when shorter), each database this node writes self-seals if
    /// storage says it must (`MultiDatabase::needs_reseal`); an append error checks at once ([`super::InUse`]), this
    /// catches the rest. Then each written database whose pending witness has waited β beacons. A beacon's error is
    /// logged and never fails the tick: a `Fenced` one leaves `needs_reseal` set, and the next tick reseals.
    ///
    /// An append the log refused `Expired` (`Log::roll_wanted`) wakes the tick at once, and it then runs at its fastest
    /// for [`URGENT_TICKS`] rounds: a writer busy under its lock reads as not needing a reseal, so one round may miss it.
    pub(crate) async fn run_reseal(self: Arc<Self>, cancellation: CancellationToken) {
        let beta = self.options.witness_beacon_every;
        let interval = writer_tick(self.options.reseal_every, beta);
        let mut urgent: u32 = 0;
        loop {
            let next = if urgent > 0 { MIN_TICK } else { interval };
            urgent = tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                _ = tokio::time::sleep(next) => urgent.saturating_sub(1),
                _ = self.cell.log().roll_wanted() => URGENT_TICKS,
            };
            for db in self.cell.storm_order() {
                if self.cell.writer(db).is_some_and(|writer| writer.needs_reseal()) {
                    self.reseal(db).await;
                }
            }
            self.cell.witness_beacons(beta).await;
            self.cell.reclaims().await;
            self.cell.closure_scans().await;
        }
    }

    /// Follows the identity's renewal standing. `wake_verdict`, `take_over` and `seal_handoff` refuse to seal while the standing may not hold.
    pub(crate) async fn run_standing(self: Arc<Self>, cancellation: CancellationToken) {
        let mut standing = self.standing.clone();
        loop {
            let current = *standing.borrow_and_update();
            match current {
                Standing::Serving { .. } | Standing::Overdue { .. } => {}
                Standing::Expiring { .. } => {
                    tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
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

/// The writer tick's period: `reseal_every`, or β when shorter, so a due witness beacons within β; never under 100 ms.
fn writer_tick(reseal_every: Duration, beta: Duration) -> Duration { reseal_every.min(beta).max(MIN_TICK) }

const MIN_TICK: Duration = Duration::from_millis(100);

/// The fastest rounds the writer tick runs after an `Expired` append: a second's worth.
const URGENT_TICKS: u32 = 10;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_writer_tick_runs_at_least_every_beta() {
        let second = Duration::from_secs(1);
        assert_eq!(writer_tick(second, second), second);
        assert_eq!(writer_tick(second, Duration::from_millis(250)), Duration::from_millis(250));
        assert_eq!(writer_tick(Duration::from_millis(200), second), Duration::from_millis(200));
        assert_eq!(writer_tick(second, Duration::ZERO), Duration::from_millis(100));
    }
}
