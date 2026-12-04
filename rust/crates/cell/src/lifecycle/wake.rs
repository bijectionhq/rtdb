use std::sync::Arc;

use rtdb_directory::{Db, now_ms};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place, Reseal, Wake, WakeRefused, loss_undeclared};
use crate::timers::awake_marker;

use super::{CellLifecycle, log_error};

impl CellLifecycle {
    /// Wake (`Cold → Hot{me}`), or, with `failover`, take over from a writer silent for `q` (`Hot → Hot{me}`).
    ///
    /// The `awake` timer is created before the CAS (timer before decision): if this node dies after winning, the timer
    /// finds the database `Hot` with a silent writer and fails it over. A losing CAS leaves only that timer, which
    /// finds another writer or a parked head and settles.
    pub async fn wake(&self, db: Db, failover: bool) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.wake_locked(db, failover).await
    }

    pub(super) async fn wake_locked(&self, db: Db, failover: bool) -> Result<Outcome> {
        if let Some(writer) = self.writer(db) {
            if decide::keeps_writer(failover, writer.withdrawn()) {
                return Ok(Outcome::Writing { db });
            }
            self.drop_writer(db).await;
        }
        for _ in 0..4 {
            let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
            let place = decide::place(&current, self.options.me);
            if let Wake::Answer(outcome) = decide::wake(&place, failover) {
                return Ok(outcome);
            }
            if let Place::Parked { root, .. } = &place
                && !self.storage.may_serve(db, root).await?
            {
                return Err(loss_undeclared(db));
            }
            match self.seal_me(db, &current).await? {
                Ok(won) => return self.install(db, won, current.head).await,
                Err(error) => match decide::wake_refused(&error, &place, self.options.me) {
                    WakeRefused::Again => continue,
                    WakeRefused::Answer(outcome) => return Ok(outcome),
                    WakeRefused::Fail => return Err(log_error(error)),
                },
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/wake-contended", format!("{db}'s head kept moving; retry")))
    }

    /// Self-seal (SPEC r4 §3.3, keeper loss; storage's `MultiDatabase::needs_reseal`): when a member fenced this node's
    /// segment of `db` (a failed fencer's partial fence, an append refused `Fenced`) or was lost, the writer seals onto
    /// fresh members with itself as writer and keeps serving:
    /// 1. withdraw the writer of the old segment;
    /// 2. `Won::reseal(log, store, db)`: fence the segment as its writer, recover, and CAS `Hot{S, me} → Hot{S′, me}`;
    /// 3. open a fresh writer on the returned `Won` (`open_writer`), and re-arm what its fold owes.
    ///
    /// Checked on every writer tick and after an append error. Returns whether it resealed. A failure after step 1
    /// leaves the head `Hot{me}` with no writer here, which the next request self-seals through a wake, or the `awake`
    /// timer fails over.
    pub async fn reseal(&self, db: Db) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.reseal_locked(db).await
    }

    /// [`Self::reseal`], calling `reopening` under the turn once it will reseal a writer it keeps here, and holding what
    /// that returns until the reseal ends: the agent's reopen of the database's serving attachment.
    pub async fn reseal_reopening<G>(&self, db: Db, reopening: impl FnOnce() -> G) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let _reopen = self.writer(db)
            .is_some_and(|writer| decide::reseal(writer.needs_reseal(), writer.withdrawn()) == Reseal::Reseal)
            .then(reopening);
        self.reseal_locked(db).await
    }

    pub(super) async fn reseal_locked(&self, db: Db) -> Result<bool> {
        let Some(writer) = self.writer(db) else { return Ok(false) };
        match decide::reseal(writer.needs_reseal(), writer.withdrawn()) {
            Reseal::Keep => return Ok(false),
            Reseal::Drop => {
                self.drop_writer(db).await;
                return Ok(false);
            }
            Reseal::Reseal => {}
        }
        // Timer before decision: the reseal's CAS installs a segment of this node.
        let awake = awake_marker(&self.options.pool, db, now_ms(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        self.drop_writer(db).await;
        let (version, writer) = self.storage.reseal_writer(db, Arc::clone(&self.own)).await?;
        self.adopt_writer(db, version, writer).await?;
        Ok(true)
    }
}
