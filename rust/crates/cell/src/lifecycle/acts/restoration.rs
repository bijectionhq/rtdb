//! Restoration to a confirmed point on the database history.

use rtdb_store::register::Db;
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use super::*;
use rtdb_cell_due::due::Disposition;
use rtdb_cell_records::records::{LifecycleOutcome, RestoreReceipt, ScopeRef, ServingScope};
use rtdb_cell_records::standing::Standing;
use super::verbs::{ended, quarantined_during};

impl LifecycleActs {
    /// Restore: when `keep_as` is named, first forks the current state to it; then restores `db`
    /// to the target, bracketed by both reports (restore leaves `Cold` with no writer seated),
    /// and carries the recorded [`RestoreReceipt`] (with cut proof and marker seal) in the outcome.
    /// A restore or a Resume left pending by an earlier call is ended first. When the restore was this order's, its receipt
    /// answers.
    /// The order is judged under the turn, before anything is written: what it says of the legal holds must fit the head
    /// it would undo, and a hosted caller must have begun the suspension that it ends ([`RestoreStatement::admit`]).
    pub async fn restore(&self, db: Db, order: RestoreOrder) -> Result<LifecycleOutcome> {
        if order.keep_as.as_ref().is_some_and(|(_, child)| *child == db) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK, "A preserved pre-restore fork requires a distinct child database"));
        }
        let restored = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.settle_left(db, &tenancy).await?;
            self.restore_locked(&tenancy, db, order).await
        };
        restored
    }

    /// Ends a restore that hides the head of `db`, for a caller that does not hold the database's turn. It takes the turn
    /// only when a restore is pending, because a turn is not re-entrant and a wake can hold it for long.
    pub(crate) async fn settle_hidden_restore(&self, db: Db) -> Result<()> {
        match self.heads.read_standing(db).await {
            Err(error) if error.code == rtdb_log::errors::REFUSED_BUSY => {
                let tenancy = self.residency.tenancy(db);
                let _turn = tenancy.lock_turn().await;
                self.heads.settle_standing_restore(db).await
            }
            _ => Ok(()),
        }
    }

    /// The restore that the order `retry_digest` made, if the head shows it. A pending restore is finished first, so a
    /// repeat of an order whose reply was lost learns what became of it. This starts no restore.
    pub(super) async fn replay_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<LifecycleOutcome>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.settle_standing_restore(db).await?;
        self.restored_by(db, retry_digest).await
    }

    async fn restored_by(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<LifecycleOutcome>> {
        let Some((kept, receipt)) = self.heads.recorded_restore(db, retry_digest).await? else { return Ok(None) };
        let marker_position = receipt.restored.as_ref().map(rtdb_cell_records::records::RestoredCut::marker_lsn)
            .transpose()?.or(receipt.marker_home_lsn).ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::RESTORE_SCOPE, "The recorded Restore has no original marker position")
            })?.0;
        let writer_epoch = receipt.successor.r#ref.writer_epoch;
        Ok(Some(LifecycleOutcome::Restored { database: db, writer_epoch, kept, marker_position, receipt: Some(Box::new(receipt)) }))
    }

    async fn restore_locked(&self, tenancy: &Tenancy, db: Db, order: RestoreOrder) -> Result<LifecycleOutcome> {
        let RestoreOrder { target, statement, sender, keep_as, window, retry_digest, custody_edep } = order;
        let target_position = Version(target.position);
        if let Some(mut done) = self.restored_by(db, retry_digest).await? {
            if let LifecycleOutcome::Restored { kept: kept @ None, .. } = &mut done {
                *kept = keep_as.map(|(_, kept)| kept);
            }
            return Ok(done);
        }
        let HeadView { version, position: lsn, writer_epoch: head_epoch, standing: current, .. } =
            self.heads.head_view(db).await?.ok_or_else(rtdb_log::no_head)?;
        if let Standing::Ended(_) = current {
            return Err(ended(db));
        }
        current.require_not_resuming()?;
        let source = self.records.require_rebuildable(&self.cell, db).await?;
        let recorded = self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(version)).await?;
        let RestoreFrontier { version: frontier, writer_epoch, last_commit } = recorded;
        let admitted = statement.admit(&ServingScope {
            r#ref: ScopeRef { database_id: db, writer_epoch: head_epoch }, pool: self.pool.clone(), cell: self.cell.clone(),
        }, &current, last_commit, &sender)?;
        if target_position > frontier {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::RESTORE_TARGET, format!("{db} cannot restore to version {target_position}, past its head at {frontier}")));
        }
        // A stamp would move the head and undo nothing, so no restored head would end the suspension.
        if target_position == frontier && custody_edep.is_some() && admitted.ends_suspension() {
            return Err(Anomaly::from_code(STANDING_STATE, format!("{db} is suspended at the cut to restore; resume it")));
        }
        let kept = match keep_as {
            Some((name, kept)) => {
                self.fork_kept_by(db, kept, &name, frontier.0, None, window, None, Some(admitted)).await?;
                Some(kept)
            }
            None => None,
        };
        if target_position == frontier && custody_edep.is_none() {
            if kept.is_some() {
                let (now_version, now_lsn, now_standing) = self.heads.read_standing(db).await?;
                if now_version != version || now_lsn != lsn || now_standing != current {
                    return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved during pre-restore fork")));
                }
                if self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(now_version)).await? != recorded {
                    return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s restore frontier changed during pre-restore fork")));
                }
            }
            let epoch = writer_epoch.0;
            let scope = ServingScope {
                r#ref: ScopeRef { database_id: db, writer_epoch: epoch },
                pool: self.pool.clone(),
                cell: self.cell.clone(),
            };
            let receipt = RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None, marker_home_lsn: None, };
            return Ok(LifecycleOutcome::Restored {
                database: db,
                writer_epoch: epoch,
                kept,
                marker_position: lsn,
                receipt: Some(Box::new(receipt)),
            });
        }
        let standing = self.heads.derive(db, self.standing_disposition(db)).await?;
        let after = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan {
            cover: Some(standing.join(&after)),
            seal: SealOp::Restore {
                expected_version: version, target_position, target_time: target.time_micros, admitted, retry_digest, kept, custody_edep, source,
            },
            exact: after,
            successor_version: version + 1,
        };
        match self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { writer_epoch, lsn: marker_position, .. } => {
                let recorded = self.heads.recorded_restore(db, retry_digest).await?;
                let (kept, receipt, marker_position, writer_epoch) = match recorded {
                    Some((recorded_kept, receipt)) => {
                        let pos = receipt.restored.as_ref().map(rtdb_cell_records::records::RestoredCut::marker_lsn)
                            .transpose()?.or(receipt.marker_home_lsn).map_or(marker_position, |at| at.0);
                        let epoch = receipt.successor.r#ref.writer_epoch;
                        (recorded_kept.or(kept), Some(Box::new(receipt)), pos, epoch)
                    }
                    None => (kept, None, marker_position, writer_epoch),
                };
                Ok(LifecycleOutcome::Restored { database: db, writer_epoch, kept, marker_position, receipt })
            }
            SealOutcome::Equivocated(_) => Err(quarantined_during("restore")),
        }
    }
}
