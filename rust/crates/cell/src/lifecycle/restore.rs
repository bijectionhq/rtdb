use rtdb_fold::meta::{Restore, RestoreScopeChange};
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_store::directory::registers::suspension::ScopeRef;
use rtdb_store::directory::registers::terminal::TerminalCut;
use rtdb_types::{Anomaly, Result};

use crate::decide::{self, Outcome, Place};
use crate::seam::{ChildWindow, ForkAt, RestoreCheck, RestoreMark};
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
        let (head, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
        checked(&log, &head.value)?;
        match decide::place(&head, self.options.me) {
            Place::Ended { .. } => return Ok((Outcome::Gone, None)),
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Here | Place::Parked { .. } => {}
        }
        self.require_unsuspended(db).await?;
        let cut = self.storage.resolve_restore_time(log, head, as_of_micros).await?;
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
        let turn = self.turn(db);
        let mut guard = turn.lock().await;
        let mut kept = None;
        let log = self.db_log(db);
        let (version, predecessor) = loop {
            let (current, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
            checked(&log, &current.value)?;
            let place = decide::place(&current, self.options.me);
            match place {
                Place::Ended { .. } => return Ok((Outcome::Gone, kept, None)),
                Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, kept, None)),
                Place::Here | Place::Parked { .. } => {}
            }
            let admitted = self.admission(db).await?.require_scope(&log.db, epoch, scope.writer_epoch);
            let check = self.storage.check_restore(log.clone(), current, admitted.is_ok().then_some(to), retry_digest).await;
            if let Ok(Some(RestoreCheck::Recorded(recorded))) = &check {
                if let Place::Parked { version, .. } = place
                    && let Some(scope_change) = &recorded.scope_change
                {
                    self.storage.cold_restore(db, log.clone(), to, version, scope_change.clone()).await?;
                }
                return Ok((Outcome::Done, kept.or(planned), Some(receipt(db, recorded.clone())?)));
            }
            admitted?;
            let check = check?.ok_or_else(|| Anomaly::fault("rtdb.multi/restore-cut", "The restore cut was not checked"))?;
            if let Some(keep_as) = keep_as.filter(|_| kept.is_none()) {
                drop(guard);
                let window = ChildWindow { asked: None, cap: self.tier(name).await?.max_history_window() };
                match self.fork_as(name, keep_as, ForkAt::Head, window, planned).await? {
                    Outcome::Created { db } => kept = Some(db),
                    other => return Ok((other, None, None)),
                }
                guard = turn.lock().await;
                continue;
            }
            let predecessor = self.scope_at(db, epoch);
            if matches!(check, RestoreCheck::AtHead) {
                return Ok((Outcome::Done, kept, Some(unchanged(predecessor))));
            }
            let version = match place {
                Place::Here => {
                    if self.writer(db).is_none() {
                        let outcome = self.wake_locked(db, false).await?;
                        if !matches!(outcome, Outcome::Writing { .. }) { return Ok((outcome, kept, None)); }
                    }
                    self.park_locked(db).await?.version
                }
                Place::Parked { version, .. } => version,
                _ => unreachable!("The head is local and live"),
            };
            break (version, predecessor);
        };
        self.require_unsuspended(db).await?;
        let successor_epoch = version.0.checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/restore-epoch", "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            retry_digest, predecessor_epoch: predecessor.r#ref.writer_epoch, successor_epoch,
            pool: predecessor.pool.to_string(), cell: predecessor.cell.to_string(), cut_time_micros: None, exact_cut: None,
        };
        let restored = self.storage.cold_restore(db, log, to, version, scope_change).await?;
        let receipt = match restored {
            Some(restored) => receipt(db, restored)?,
            None => unchanged(predecessor),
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
