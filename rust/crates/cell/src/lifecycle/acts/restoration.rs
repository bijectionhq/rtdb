//! Restoration to a confirmed point on the database history.

use std::time::Duration;
use rtdb_store::register::Db;
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use super::*;
use rtdb_cell_due::due::Disposition;
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::records::{LifecycleOutcome, RestoreReceipt, ScopeRef, ServingScope};
use rtdb_cell_records::standing::{Service, Standing};
use super::verbs::{ended, quarantined_during};

impl LifecycleActs {
    /// Restore: when `keep_as` is named, first forks the current state to it; then restores `db`
    /// to `target_position`, bracketed by both reports (restore leaves `Cold` with no writer seated),
    /// and carries the recorded [`RestoreReceipt`] (with cut proof and marker seal) in the outcome.
    /// A restore left pending by an earlier call is ended first. When that was this order's, its receipt answers.
    pub async fn restore(
        &self,
        db: Db,
        target_position: Version,
        keep_as: Option<(DatabaseName, Db)>,
        window: Duration,
        retry_digest: [u8; 32],
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        if keep_as.as_ref().is_some_and(|(_, child)| *child == db) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK, "A preserved pre-restore fork requires a distinct child database"));
        }
        let restored = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            self.heads.settle_standing_restore(db).await?;
            self.restore_locked(&tenancy, db, target_position, keep_as, window, retry_digest, custody_edep).await
        };
        restored
    }

    async fn restore_locked(
        &self,
        tenancy: &Tenancy,
        db: Db,
        target_position: Version,
        keep_as: Option<(DatabaseName, Db)>,
        window: Duration,
        retry_digest: [u8; 32],
        custody_edep: Option<u64>,
    ) -> Result<LifecycleOutcome> {
        if let Some((recorded_kept, receipt)) = self.heads.recorded_restore(db, retry_digest).await? {
            let marker_position = receipt.restored.as_ref().map(rtdb_cell_records::records::RestoredCut::marker_lsn)
                .transpose()?.or(receipt.marker_home_lsn).ok_or_else(|| {
                    Anomaly::from_code(rtdb_cell_records::errors::RESTORE_SCOPE, "The recorded Restore has no original marker position")
                })?.0;
            let writer_epoch = receipt.successor.r#ref.writer_epoch;
            return Ok(LifecycleOutcome::Restored {
                database: db,
                writer_epoch,
                kept: recorded_kept.or_else(|| keep_as.map(|(_, k)| k)),
                marker_position,
                receipt: Some(Box::new(receipt)),
            });
        }
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        if let Standing::Ended(_) = current {
            return Err(ended(db));
        }
        current.require_not_resuming()?;
        let source = self.records.require_rebuildable(&self.cell, db).await?;
        if let Standing::Live { service: Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, .. } = &current {
            return Err(Anomaly::suspended(
                *identity.database_id.as_bytes(), identity.writer_epoch, Some((cut.head_position, cut.time_micros)),
            ).with_context("pool", self.pool.as_str().into()).with_context("cell", self.cell.as_str().into()));
        }
        let (frontier, writer_epoch) = self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(version)).await?;
        if target_position > frontier {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::RESTORE_TARGET, format!("{db} cannot restore to version {target_position}, past its head at {frontier}")));
        }
        let kept = match keep_as {
            Some((name, kept)) => {
                self.fork(db, kept, &name, frontier.0, None, window, None).await?;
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
                let (now_frontier, now_epoch) = self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(now_version)).await?;
                if now_frontier != frontier || now_epoch != writer_epoch {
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
            seal: SealOp::Restore { expected_version: version, target_position, next_standing: current, retry_digest, kept, custody_edep, source },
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
