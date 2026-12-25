//! Lifecycle authority for handing a database between pools.

use rtdb_store::register::{Db, Pool};
use rtdb_value::counter::next_u64;
use rtdb_value::error::{Anomaly, Result};
use super::*;
use rtdb_cell_due::due::Disposition;
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::records::{LifecycleOutcome, MoveAuthority, MoveGuard, MovePhase};
use super::verbs::quarantined_during;

impl LifecycleActs {
    /// Parks the source at a complete checkpoint before the destination pulls its head. A restore that another caller left
    /// pending is ended first: only the pool that parked the database can end it.
    pub async fn move_out(&self, db: Db, to_pool: Pool, authority: &MoveAuthority) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, &to_pool, authority, MovePhase::Adopt,
        ).check().await?;
        self.heads.settle_standing_restore(db).await?;
        match self.heads.apply_seal(db, SealOp::PrepareMove { to_pool: to_pool.clone(), authority: authority.clone() }).await.map_err(Anomaly::from) {
            Ok(SealOutcome::Sealed { lsn, .. }) => Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: lsn }),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("pool move")),
            Err(refused) => {
                if matches!(authority, MoveAuthority::PreparedFork(_)) && crate::lifecycle::aside(self.end_unplaceable_fork_locked(db, &tenancy)).await? {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED,
                        format!("The prepared fork {db} was quarantined before it reached its pool, and it ended; fork again")));
                }
                Err(refused)
            }
        }
    }

    /// The destination pulls the parked head, arms its dues and binds its name before route publication.
    pub async fn adopt(
        &self, db: Db, name: Option<&DatabaseName>, from_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let source_version = self.heads.prepared_move_version(db, &from_pool, authority).await?;
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, &from_pool, &self.pool, authority, MovePhase::Adopt,
        );
        guard.check().await?;
        let version = next_u64(source_version, || rtdb_log::log_error(logkeeper_contract::Refusal::Corrupted))?;
        let after = self.heads.derive(db, Disposition::Parked).await?;
        // No cover: the route still names the source, so a report before the seal would arm in its queue. The selected move
        // in the head stands for the dues until the adoption armed them here.
        let plan = SealPlan::unbracketed(
            SealOp::Adopt { expected_version: source_version, from_pool: from_pool.clone(), authority: authority.clone() },
            after,
            version,
        );
        let records = name.map(|name| PostSealRecord::Name(NameWrite::Adopt {
            name: name.clone(), db, from: from_pool, authority: authority.clone(),
        }))
            .into_iter().collect();
        match self.execute_seal_plan(db, plan, records).await? {
            SealOutcome::Sealed { lsn, .. } => {
                Ok(LifecycleOutcome::Moved { database: db, to_pool: self.pool.clone(), end_position: lsn })
            }
            SealOutcome::Equivocated(_) => Err(quarantined_during("pool adopt")),
        }
    }

    /// Refuses an admitted move for good, or fails while the move can still be made or was made. The desk releases the route
    /// only after this answers, and it answers only once the refusal stands on the head.
    pub async fn refuse_move(&self, db: Db, to_pool: Pool, authority: &MoveAuthority) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        match self.heads.apply_seal(db, SealOp::RefuseMove { to_pool, authority: authority.clone() }).await? {
            SealOutcome::Sealed { .. } => Ok(LifecycleOutcome::Refused {
                code: rtdb_cell_records::errors::MOVE_CONFLICT.name.to_owned(),
                message: format!("The source of {db} refused the Move for good before the destination adopted it. \
                    Unless the database ended, it stays in its pool, and a new Move can be ordered"),
            }),
            SealOutcome::Equivocated(_) => Err(quarantined_during("move refusal")),
        }
    }

    /// Pool move, source side, last step: once the route names `to_pool`, `name`'s
    /// `Bound{db} → Moved{db, to_pool}` here. Only the placement confirmed by the head is marked.
    pub async fn mark_moved(
        &self, db: Db, name: Option<&DatabaseName>, to_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, &to_pool, authority, MovePhase::MarkSource,
        );
        guard.check().await?;
        crate::lifecycle::begun();
        crate::lifecycle::may_stand();
        if let Some(name) = name {
            self.records.mark_name_moved(name.as_str(), &guard).await?;
        }
        self.heads.retire_moved_dues(&guard).await?;
        Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
    }
}
