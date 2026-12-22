//! Lifecycle authority for handing a database between pools.

use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use super::*;
use rtdb_cell_due::due::{Disposition, DueSet};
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
        match self.heads.apply_seal(db, SealOp::PrepareMove { to_pool: to_pool.clone(), authority: authority.clone() }).await {
            Ok(SealOutcome::Sealed { lsn, .. }) => Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: lsn }),
            Ok(SealOutcome::Equivocated(_)) => Err(quarantined_during("pool move")),
            Err(refused) => {
                if matches!(authority, MoveAuthority::PreparedFork(_)) && self.end_unplaceable_fork_locked(db, &tenancy).await? {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_DISCARD_SELECTED,
                        format!("The prepared fork {db} was quarantined before it reached its pool, and it ended; fork again")));
                }
                Err(refused)
            }
        }
    }

    /// The destination stages its deadlines, pulls the parked head and binds its name before route publication.
    pub async fn adopt(
        &self, db: Db, name: Option<&DatabaseName>, from_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let source_version = self.heads.prepared_move_version(db, &from_pool, authority).await?;
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, &from_pool, &self.pool, authority, MovePhase::Adopt,
        );
        guard.check().await?;
        let version = source_version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Corrupted))?;
        let after = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan::bracketed(
            &DueSet::empty(),
            after,
            SealOp::Adopt { expected_version: source_version, from_pool: from_pool.clone(), authority: authority.clone() },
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

    /// Pool move, source side, last step: once the route names `to_pool`, `name`'s
    /// `Bound{db} → Moved{db, to_pool}` here. Only the placement confirmed by the head is marked.
    pub async fn mark_moved(
        &self, db: Db, name: Option<&DatabaseName>, to_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, &to_pool, authority, MovePhase::MarkSource,
        );
        guard.check().await?;
        if let Some(name) = name {
            self.records.mark_name_moved(name.as_str(), &guard).await?;
        }
        self.heads.retire_moved_dues(&guard).await?;
        Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
    }
}
