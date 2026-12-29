//! A watch of the position that one database has applied.

use bijection_effects::{Monotonic, Tick};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use std::sync::Arc;
use tokio::sync::watch;

#[path = "applied_watch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod applied_watch_step;
use applied_watch_step as step;

/// Wakes for what this handle of the database applied. It asks the log nothing, so on a handle that only reads it wakes when
/// that handle refreshes.
#[derive(Clone)]
pub struct AppliedWatch {
    clock: Arc<dyn Monotonic>,
    applied: watch::Receiver<Lsn>,
}

fn closed(_: watch::error::RecvError) -> Anomaly { Anomaly::from_code(rtdb_log::errors::DATABASE_CLOSED, "The database closed") }

impl AppliedWatch {
    pub(crate) fn new(clock: Arc<dyn Monotonic>, applied: watch::Receiver<Lsn>) -> Self { Self { clock, applied } }

    pub fn position(&self) -> Lsn { *self.applied.borrow() }

    pub fn mark_seen(&mut self) { drop(self.applied.borrow_and_update()); }

    /// Returns at `until`, or once the database applied a position that was not marked seen.
    pub async fn changed(&mut self, until: Tick) -> Result<()> {
        tokio::select! {
            biased;
            changed = self.applied.changed() => changed.map_err(closed),
            () = self.clock.sleep_until(until) => Ok(()),
        }
    }

    pub async fn local_changed(&mut self) -> Result<()> { self.applied.changed().await.map_err(closed) }

    /// Waits until the database has applied `target`.
    pub async fn reaches(&mut self, target: Lsn) -> Result<()> {
        self.applied.wait_for(|applied| step::reached(applied.0, target.0)).await.map(drop).map_err(closed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unchanged_position_waits_for_the_injected_deadline() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = DeterministicEffects::new(Seed(29), FaultPlan::empty()).unwrap();
        let clock = runtime.effects().monotonic().clone();
        runtime.block_on(async {
            let (_sender, receiver) = watch::channel(Lsn(0));
            let mut applied = AppliedWatch::new(clock.clone(), receiver);
            let until = clock.now().saturating_add(std::time::Duration::from_secs(3));
            applied.changed(until).await.unwrap();
            assert!(clock.now() >= until);
        });
    }

    #[tokio::test]
    async fn closure_wins_over_an_elapsed_deadline() {
        let (sender, receiver) = watch::channel(Lsn(0));
        let mut applied = AppliedWatch::new(rtdb_effects::system::monotonic(), receiver);
        drop(sender);
        let error = applied.changed(applied.clock.now()).await.unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::DATABASE_CLOSED);
    }
}
