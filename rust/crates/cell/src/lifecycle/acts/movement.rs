//! Lifecycle authority for handing a database between pools.

#[path = "movement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement_step;

use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use super::*;
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::{LifecycleOutcome, MoveAuthority, MoveGuard, MovePhase};
use super::verbs::quarantined_during;

fn quarantine(action: movement_step::Quarantine) -> Anomaly {
    quarantined_during(movement_step::quarantine_verb(action))
}

impl LifecycleActs {
    /// Parks the source at a complete checkpoint before the destination pulls its head. A restore that another caller left
    /// unfinished is ended first: only the pool that parked the database can end it.
    pub async fn move_out(&self, db: Db, to_pool: Pool, authority: &MoveAuthority) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, &to_pool, authority, MovePhase::Adopt,
        ).check().await?;
        self.heads.settle_standing_restore(db).await?;
        let op = SealOp::PrepareMove { to_pool: to_pool.clone(), authority: authority.clone() };
        let position = match self.heads.apply_seal(db, op).await.map_err(Anomaly::from)? {
            SealOutcome::Sealed { lsn, .. } => Some(lsn),
            SealOutcome::Equivocated(_) => None,
        };
        let (to_pool, end_position) = movement_step::preparation_result(to_pool, position).map_err(quarantine)?;
        Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position })
    }

    /// The destination pulls the parked head, arms its dues and binds its name before route publication.
    pub async fn adopt(
        &self, db: Db, name: Option<&DatabaseName>, from_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let source_version = self.heads.prepared_move_version(db, &from_pool, authority).await?;
        let (source, destination) = movement_step::adoption_pools(&self.pool, &from_pool);
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, source, destination, authority, MovePhase::Adopt,
        );
        guard.check().await?;
        let records = movement_step::name_record(name, from_pool.clone()).map(|(name, from)| PostSealRecord::Name(NameWrite::Adopt {
            name: name.clone(), db, from, authority: authority.clone(),
        }))
            .into_iter().collect();
        let op = SealOp::Adopt { expected_version: source_version, from_pool, authority: authority.clone() };
        let position = self.seal_adoption(db, op, records).await?;
        let end_position = movement_step::adoption_result(position).map_err(quarantine)?;
        Ok(LifecycleOutcome::Moved { database: db, to_pool: self.pool.clone(), end_position })
    }

    /// Carries out the adoption `op`, and then reports what the database owes in this pool. This pool reads the log only once it
    /// has it, so the dues are derived after the seal. No cover comes before it: the route still names the source, and the move on
    /// record stands for the dues until they are armed here.
    async fn seal_adoption(&self, db: Db, op: SealOp, records: Vec<PostSealRecord>) -> Result<Option<u64>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let effects = op.effects();
        let (version, lsn, writer_epoch) = match self.heads.apply_seal(db, op).await? {
            SealOutcome::Sealed { version, lsn, writer_epoch } => (version, lsn, writer_epoch),
            SealOutcome::Equivocated(incident) => {
                self.record_incident(&tenancy, &incident).await?;
                return Ok(None);
            }
        };
        // The seal was sent. No failure from here on may tell the caller that its order did nothing.
        let finished: AfterApply<()> = async {
            let owed = self.heads.derive(db, Disposition::Parked).await?;
            self.finish_seal(db, ReportPosition::sealed(writer_epoch, version, Lsn(lsn)), effects, records, &owed).await
        }.await;
        finished?;
        Ok(Some(lsn))
    }

    /// Refuses an admitted move for good, or fails while the move can still be made or was made. The desk releases the route
    /// only after this answers, and it answers only once the refusal stands on the head.
    pub async fn refuse_move(&self, db: Db, to_pool: Pool, authority: &MoveAuthority) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let sealed = match self.heads.apply_seal(db, SealOp::RefuseMove { to_pool, authority: authority.clone() }).await? {
            SealOutcome::Sealed { .. } => true,
            SealOutcome::Equivocated(_) => false,
        };
        movement_step::refusal_result(sealed).map_err(quarantine)?;
        Ok(LifecycleOutcome::Refused {
            code: rtdb_cell_registers::errors::MOVE_CONFLICT.name.to_owned(),
            message: format!("The source of {db} refused the Move for good before the destination adopted it. \
                    Unless the database ended, it stays in its pool, and a new Move can be ordered"),
        })
    }

    /// Pool move, source side, last step: once the route names `to_pool`, `name`'s
    /// `Bound{db} → Moved{db, to_pool}` here. Only the placement confirmed by the head is marked.
    pub async fn mark_moved(
        &self, db: Db, name: Option<&DatabaseName>, to_pool: Pool, authority: &MoveAuthority,
    ) -> Result<LifecycleOutcome> {
        let (source, destination) = movement_step::marking_pools(&self.pool, &to_pool);
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, source, destination, authority, MovePhase::MarkSource,
        );
        guard.check().await?;
        crate::act_begun::begun();
        crate::lifecycle::may_stand();
        if let Some(name) = name {
            self.records.mark_name_moved(name.as_str(), &guard).await?;
        }
        self.heads.retire_moved_dues(&guard).await?;
        Ok(LifecycleOutcome::MoveMarked { database: db, to_pool })
    }
}
