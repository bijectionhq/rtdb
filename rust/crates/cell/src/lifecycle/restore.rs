use rtdb_fold::meta::{Restore, RestoreScopeChange};
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_store::directory::registers::suspension::ScopeRef;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place};
use crate::seam::{ChildWindow, ForkAt, RestoreCheck, RestoreMark};
use crate::wire::{RestoreReceipt, RestoredCut, ServingScope};

use super::{CellLifecycle, checked};

impl CellLifecycle {
    pub async fn restore(&self, name: &str, as_of_micros: i64, keep_as: Option<&str>) -> Result<(Outcome, Option<Db>, Option<RestoreMark>)> {
        let (outcome, kept, receipt) = self.restore_scoped(name, None, as_of_micros, keep_as, None, None).await?;
        Ok((outcome, kept, receipt.and_then(|receipt| receipt.restored.map(|restored| restored.mark))))
    }

    pub(crate) async fn restore_scoped(
        &self, name: &str, database: Option<Db>, as_of_micros: i64, keep_as: Option<&str>, kept: Option<Db>,
        retry_digest: Option<[u8; 32]>,
    ) -> Result<(Outcome, Option<Db>, Option<RestoreReceipt>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None, None)),
        };
        if database.is_some_and(|expected| expected != db) {
            return Ok((Outcome::Gone, None, None));
        }
        let kept = match keep_as {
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
        let log = self.db_log(db);
        let (current, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
        checked(&log, &current.value)?;
        self.require_unsuspended(db).await?;
        let predecessor = self.scope_at(db, epoch);
        let version = match decide::place(&current, self.options.me) {
            Place::Ended { .. } => return Ok((Outcome::Gone, kept, None)),
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, kept, None)),
            Place::Here => {
                if self.writer(db).is_none() {
                    let outcome = self.wake_locked(db, false).await?;
                    if !matches!(outcome, Outcome::Writing { .. }) { return Ok((outcome, kept, None)); }
                }
                let writer = self.writer(db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/restore", "The writer is not here"))?;
                match writer.check_restore(as_of_micros, retry_digest).await? {
                    RestoreCheck::Recorded(restore) => return Ok((Outcome::Done, kept, Some(receipt(db, restore)?))),
                    RestoreCheck::AtHead => {
                        let scope = self.serving_scope(db).await?;
                        return Ok((Outcome::Done, kept, Some(unchanged(scope))));
                    }
                    RestoreCheck::Rewind => {}
                }
                self.park_locked(db).await?.version
            }
            Place::Parked { version, .. } => version,
        };
        // A suspend that raced the park can have claimed its Cold head.
        self.require_unsuspended(db).await?;
        let successor_epoch = version.0.checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/restore-epoch", "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            retry_digest, predecessor_epoch: predecessor.r#ref.writer_epoch, successor_epoch,
            pool: predecessor.pool.to_string(), cell: predecessor.cell.to_string(), cut_time_micros: None, exact_cut: None,
        };
        let restored = self.storage.cold_restore(db, log, as_of_micros, version, scope_change).await?;
        let receipt = match restored {
            Some(restored) => receipt(db, restored)?,
            None => unchanged(self.scope_at(db, version.0)),
        };
        Ok((Outcome::Done, kept, Some(receipt)))
    }
}

fn unchanged(scope: ServingScope) -> RestoreReceipt {
    RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None }
}

fn receipt(db: Db, restore: Restore) -> Result<RestoreReceipt> {
    let scope = restore.scope_change.ok_or_else(|| Anomaly::fault("rtdb.multi/restore-scope", "The recorded restore has no scope transition"))?;
    let at = |writer_epoch| ServingScope {
        r#ref: ScopeRef { database_id: db, writer_epoch }, pool: Pool::new(&scope.pool), cell: Cell::new(&scope.cell),
    };
    Ok(RestoreReceipt {
        predecessor: at(scope.predecessor_epoch),
        successor: at(scope.successor_epoch),
        restored: Some(RestoredCut {
            mark: RestoreMark { cap: restore.position, at: restore.at, cap_time_micros: scope.cut_time_micros },
            source_through: restore.through,
            source_root: restore.root,
            exact: scope.exact_cut,
        }),
    })
}
