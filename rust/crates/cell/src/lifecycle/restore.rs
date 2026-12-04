
use rtdb_store::directory::Db;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place};
use crate::seam::{ChildWindow, ForkAt, RestoreMark};

use super::{CellLifecycle, unknown};

impl CellLifecycle {
    /// Restore in place to `as_of_micros` (SPEC r4 §3.3). With `keep_as`, the head is first forked to a database
    /// bound to `keep_as` in the same request; a taken name refuses before the restore begins. Hot: an append of
    /// `Restored` under the writer, no seal. Cold: one CAS to a catalog-only root.
    /// Answers the outcome, the kept fork, and the restore's marker (`None` when the restore changed nothing).
    pub async fn restore(&self, name: &str, as_of_micros: i64, keep_as: Option<&str>) -> Result<(Outcome, Option<Db>, Option<RestoreMark>)> {
        self.restore_as(name, as_of_micros, keep_as, None).await
    }

    /// [`CellLifecycle::restore`] whose kept fork is the database `kept`, when the caller chose its id before acting
    /// ([`CellLifecycle::fork_as`]). A repeat finds the kept fork bound and the restore landed (the writer's
    /// `restore_to` is idempotent at the same time), and answers the same marker.
    pub async fn restore_as(&self, name: &str, as_of_micros: i64, keep_as: Option<&str>, kept: Option<Db>) -> Result<(Outcome, Option<Db>, Option<RestoreMark>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None, None)),
        };
        // Step 0: keep the undone head as a fork, name included.
        let kept = match keep_as {
            // The kept fork's route carries the restored name's tier (the control process writes it so), and its window
            // is the restored name's, capped by that tier.
            Some(keep_as) => {
                let window = ChildWindow { asked: None, cap: self.tier(name).await?.max_history_window() };
                match self.fork_as(name, keep_as, ForkAt::Head, window, kept).await? {
                    Outcome::Created { db } => Some(db),
                    other => return Ok((other, None, None)),
                }
            }
            None => None,
        };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(name)) };
        // After the head, as a wake reads it: a suspend's park after this read moves the version a cold restore's CAS expects.
        self.require_unsuspended(db).await?;
        let mark = match decide::place(&current, self.options.me) {
            Place::Ended { .. } => return Ok((Outcome::Gone, kept, None)),
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, kept, None)),
            Place::Here => {
                if !self.held.lock().contains_key(&db) { self.wake_locked(db, false).await?; }
                let writer = self.writer(db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/restore", "The writer is not here"))?;
                writer.restore_to(as_of_micros).await?
            }
            // One CAS to a catalog-only root, done by storage on an opened database with no writer (step 1c).
            Place::Parked { version, .. } => self.storage.cold_restore(db, self.db_log(db), as_of_micros, version).await?,
        };
        Ok((Outcome::Done, kept, mark))
    }
}
