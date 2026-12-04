use std::time::Duration;

use logkeeper_contract::Head;
use rtdb_directory::{Db, now_ms};
use rtdb_directory::registers::due::DueKind;
use rtdb_types::{Anomaly, Result};

use crate::decide::{self, Outcome, Place};
use crate::timers::{awake_marker, disposal_marker};

use super::{CellLifecycle, ended};

impl CellLifecycle {
    /// Drop: `dispose` timer, then `seal(End)`, then the name `Dropped`. Disposal follows from the timer.
    pub async fn drop_name(&self, name: &str) -> Result<Outcome> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        match self.end(db).await? {
            Outcome::Done => {}
            other => return Ok(other),
        }
        // Step 3: a request that finds `End` before this answers `Gone`.
        self.unbind(name, db).await?;
        Ok(Outcome::Done)
    }

    /// Drop steps 1 and 2 for `db`, whatever names it: the `dispose` timer, then `seal(End)`, then the `dispose` timer
    /// again under a new key, and the first one goes.
    ///
    /// The first marker covers a crash right after the seal (timer before decision), but it can fire before the seal, or
    /// after a drop that never seals (a redirect to the writer, a refusal, a client that gave up). A timer never seals,
    /// so the runner clears a `dispose` marker whose head is not yet `End` without acting. The marker armed after the
    /// seal is what drives disposal: a drop is acknowledged only after it is durable, and a drop that crashed between
    /// its seal and that arm is not acknowledged, and its retry arms again (the name still binds the database).
    pub async fn end(&self, db: Db) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        // Step 1: before the decision.
        let before = self.timer(DueKind::Dispose, db, Duration::ZERO);
        self.arm(&before, None).await?;
        // Step 2: End first.
        // No head: nothing a checked `End` backs, so nothing to dispose. The runner clears the marker.
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Done) };
        match decide::place(&current, self.options.me) {
            // A `seal_terminal` decision's `End` is disposed of only after its drop: its terminal register moves
            // `Sealed → Dropped` here, which `LogEnded::read` then admits. A drop's own `End` needs nothing more.
            Place::Ended { moved: None } if matches!(&current.value, Head::End { cause: logkeeper_contract::EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()) => {
                self.registers.terminals().drop_terminal(&self.options.cell, db).await?;
            }
            Place::Ended { .. } => {}
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
            Place::Here => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Every `End`'s basis is a checkpoint (IDEAL §0.2), so a `Hot` head ends from a root exact at its
                // recovered end: park first (storage's `park_cold` and `seal_parked`), then end the parked head
                // terminally at that root's `through`, as a pool move does.
                let parked = self.park_locked(db).await?;
                let Head::Cold { through, .. } = parked.value else {
                    return Err(Anomaly::fault("rtdb.multi/drop", "A park installed a head that is not Cold"));
                };
                ended(self.seal(db, parked.version, decide::end(through)).await?)?;
            }
            Place::Parked { version, .. } => {
                // A backstop before the decision: a parked database has no `awake` marker (the park cleared them), so
                // nothing would read the `End` if this crashed between the seal and the disposal marker below and the
                // drop were never retried. An `awake` marker on a `Cold` head settles without waking it, and on the
                // `End` runs the disposal backstop (`Runner::backstop_disposal`). If the drop never seals and the
                // database is woken later, it is one more cover of that writer, under the wake's own window key.
                self.arm(&awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake), None).await?;
                ended(self.seal(db, version, decide::end(current.value.recorded())).await?)?;
            }
        }
        // After the decision: the database's disposal marker, of its own key, which a runner that read the head before
        // the seal cannot clear. Then the first goes, so one marker drives disposal.
        self.arm(&disposal_marker(&self.options.pool, db), None).await?;
        self.clear(&before).await;
        Ok(Outcome::Done)
    }
}
