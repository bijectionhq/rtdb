use rtdb_log::scoped_head::RestoreTurn;
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_writer::RecordedRestore;
use sha2::{Digest, Sha256};
use rtdb_store::register::{Cell, Db, Pool};
use crate::records::ScopeRef;
use rtdb_store::directory::registers::terminal::TerminalCut;
use rtdb_value::error::{Anomaly, Result};

use crate::decide::{self, Outcome, Place};
use crate::seam::{ChildWindow, ForkAt, RestoreCheck};
use crate::lifecycle::restore_points::RestoreMark;
use crate::wire::{RestoreReceipt, RestoredCut, ServingScope};

use super::{CellLifecycle, checked};

impl CellLifecycle {
    pub(crate) async fn resolve_restore_time(
        &self, name: &str, as_of_micros: i64,
    ) -> Result<(Outcome, Option<(ServingScope, TerminalCut)>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let log = self.db_log(db);
        let pending = match &log.scoped_heads {
            Some(registers) => registers.restore_time_basis(&log.db).await.map_err(rtdb_log::log_error)?,
            None => None,
        };
        let (head, epoch) = match pending {
            Some(basis) => basis,
            None => log.head_with_epoch().await.map_err(rtdb_log::log_error)?,
        };
        checked(&log, &head.value)?;
        match decide::place(&head, self.options.me) {
            Place::Ended { .. } => return Ok((Outcome::Gone, None)),
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Here | Place::Parked { .. } => {}
        }
        self.require_unsuspended(db).await?;
        let cut = self.storage.restore.resolve_restore_time(log, head, as_of_micros).await?;
        Ok((Outcome::Done, Some((self.scope_at(db, epoch), cut))))
    }

    pub async fn restore(
        &self, name: &str, scope: ScopeRef, to: TerminalCut, keep_as: Option<&str>, planned: Option<Db>,
        retry_digest: Option<[u8; 32]>,
    ) -> Result<(Outcome, Option<Db>, Option<RestoreReceipt>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None, None)),
        };
        if scope.database_id != db {
            return Ok((Outcome::Gone, None, None));
        }
        self.registers.control_records().require_rebuildable(self.cell(), db).await?;
        let turn = self.turn(db);
        let mut guard = turn.lock().await;
        let mut kept = None;
        let log = self.db_log(db);
        let retry = retry_digest.unwrap_or_else(|| {
            let time = to.time_micros.map(i64::to_be_bytes);
            let mut digest = Sha256::new().chain_update(b"rtdb.restore/admin")
                .chain_update(db.0.as_bytes()).chain_update(scope.writer_epoch.to_be_bytes())
                .chain_update(to.position.to_be_bytes());
            if let Some(time) = time { digest.update(time); }
            digest.chain_update([0]).chain_update(keep_as.unwrap_or_default().as_bytes()).finalize().into()
        });
        let saved = self.storage.restore.recorded_restore(db, retry).await?;
        let pending = match &log.scoped_heads {
            Some(registers) => registers.restore_state(&log.db, retry, scope.writer_epoch).await.map_err(rtdb_log::log_error)?,
            None => None,
        };
        let predecessor = self.scope_at(db, scope.writer_epoch);
        if let Some((base, _)) = pending {
            kept = match (planned, keep_as) {
                (Some(kept), _) => Some(kept),
                (None, Some(name)) => self.bound(name).await?.ok().map(|(db, _)| db),
                _ => None,
            };
            return self.finish_restore(db, log, to, base.version, predecessor, kept, retry).await;
        }
        if saved.is_some() {
            self.reconcile_restored_row_deadlines(db).await?;
        }
        if let Some(saved) = saved { return recorded_receipt(saved); }
        let version = loop {
            let (current, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
            checked(&log, &current.value)?;
            if epoch > scope.writer_epoch
                && let Some(saved) = self.storage.restore.recorded_restore(db, retry).await?
            {
                self.reconcile_restored_row_deadlines(db).await?;
                return recorded_receipt(saved);
            }
            let place = decide::place(&current, self.options.me);
            match place {
                Place::Ended { .. } => return Ok((Outcome::Gone, kept, None)),
                Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, kept, None)),
                Place::Here | Place::Parked { .. } => {}
            }
            self.admission(db).await?.require_scope(&log.db, epoch, scope.writer_epoch)?;
            self.require_unsuspended(db).await?;
            let check = self.storage.restore.check_restore(log.clone(), current, to).await?;
            if let Some(keep_as) = keep_as.filter(|_| kept.is_none()) {
                drop(guard);
                let window = ChildWindow { asked: None, cap: self.history_policy().max_window };
                match self.fork_routed_as(name, keep_as, ForkAt::Head, window, planned, true).await? {
                    Outcome::Created { db } => kept = Some(db),
                    other => return Ok((other, None, None)),
                }
                guard = turn.lock().await;
                continue;
            }
            if matches!(check, RestoreCheck::AtHead) {
                return Ok((Outcome::Done, kept, Some(unchanged(predecessor))));
            }
            let version = match place {
                Place::Here => {
                    if self.writer(db).is_none() {
                        let outcome = self.wake_locked(db, false).await?;
                        if !matches!(outcome, Outcome::Writing { .. }) { return Ok((outcome, kept, None)); }
                    }
                    let _restoring = log.scoped_heads.as_ref().map(|registers| {
                        registers.scope_restore(RestoreTurn { db: log.db.clone(), retry, predecessor_epoch: scope.writer_epoch, parking: true })
                    });
                    self.park_locked(db).await?.version
                }
                Place::Parked { version, .. } => version,
                _ => unreachable!("The head is local and live"),
            };
            break version;
        };
        self.finish_restore(db, log, to, version, predecessor, kept, retry).await
    }

    async fn finish_restore(
        &self, db: Db, log: rtdb_log::DatabaseLog, to: TerminalCut, version: logkeeper_contract::HeadVersion,
        predecessor: ServingScope, kept: Option<Db>, retry: [u8; 32],
    ) -> Result<(Outcome, Option<Db>, Option<RestoreReceipt>)> {
        let successor_epoch = version.0.checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/restore-epoch", "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            database: db.0.into_bytes(), retry_digest: retry, predecessor_epoch: predecessor.r#ref.writer_epoch, successor_epoch,
            pool: predecessor.pool.to_string(), cell: predecessor.cell.to_string(), cut_time_micros: None, proof: None,
            kept_database: kept.map(|kept| kept.0.into_bytes()),
        };
        let restored = self.storage.restore.cold_restore(db, log, to, version, scope_change).await?;
        match restored {
            Some(restored) => {
                self.reconcile_restored_row_deadlines(db).await?;
                recorded_receipt(restored)
            }
            None => Ok((Outcome::Done, kept, Some(unchanged(predecessor)))),
        }
    }

    async fn reconcile_restored_row_deadlines(&self, db: Db) -> Result<()> {
        let log = self.db_log(db);
        let Ok(head) = log.head().await else { return Ok(()); };
        if let Ok(rtdb_log::deadline::RowDeadlineHead::Open(roots)) = log.read_row_deadline_head(&head).await {
            crate::due_runner::row_deadlines::reconcile_restored(
                &self.registers, self.pool(), db, roots, self.options.node.as_str(),
            ).await?;
        }
        Ok(())
    }
}

fn unchanged(scope: ServingScope) -> RestoreReceipt {
    RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None }
}

fn recorded_receipt(recorded: RecordedRestore) -> Result<(Outcome, Option<Db>, Option<RestoreReceipt>)> {
    let restore = recorded.restore;
    let scope = restore.scope_change.ok_or_else(|| Anomaly::fault("rtdb.multi/restore-scope", "The recorded restore has no scope transition"))?;
    let db = Db(uuid::Uuid::from_bytes(scope.database));
    let at = |writer_epoch| ServingScope {
        r#ref: ScopeRef { database_id: db, writer_epoch }, pool: Pool::new(&scope.pool), cell: Cell::new(&scope.cell),
    };
    let receipt = RestoreReceipt {
        predecessor: at(scope.predecessor_epoch),
        successor: at(scope.successor_epoch),
        restored: Some(RestoredCut {
            mark: RestoreMark { cap: restore.position, at: restore.at, cap_time_micros: scope.cut_time_micros },
            source_through: restore.through,
            source_root: restore.root,
            proof: scope.proof.ok_or_else(|| Anomaly::fault("rtdb.multi/restore-scope", "The recorded restore has no cut evidence"))?,
            marker: recorded.marker,
        }),
    };
    Ok((Outcome::Done, scope.kept_database.map(|db| Db(uuid::Uuid::from_bytes(db))), Some(receipt)))
}
