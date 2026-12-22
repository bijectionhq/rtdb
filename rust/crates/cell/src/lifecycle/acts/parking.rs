//! Brackets a park with its due reports under the writer turn.

use rtdb_store::register::Db;
use rtdb_value::error::Result;
use super::*;
use rtdb_cell_due::due::Disposition;
use crate::residency::Tenancy;
use rtdb_cell_records::standing::Standing;
use super::verbs::{ended, quarantined_during};

impl LifecycleActs {
    /// Idle park of a held database: the plan writes both cover and exact (its cover equals its
    /// exact set) after the serving region ended, and releases the tenancy once the seal lands.
    pub async fn park(&self, db: Db) -> Result<SealOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.park_locked(db, &tenancy).await
    }

    /// Idle park of `expected` under the database turn: returns `Ok(None)` without touching a
    /// replacement tenure if `expected` was already released or replaced (`A -> B -> A`).
    pub async fn park_seat(&self, db: Db, expected: &std::sync::Arc<crate::seat::Seat>) -> Result<Option<SealOutcome>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        if !tenancy.held().is_some_and(|seated| std::sync::Arc::ptr_eq(&seated.seat, expected)) {
            return Ok(None);
        }
        self.park_locked(db, &tenancy).await.map(Some)
    }

    /// [`Self::park`] for a caller that already holds `tenancy`'s turn.
    pub(super) async fn park_locked(&self, db: Db, tenancy: &Tenancy) -> Result<SealOutcome> {
        if self.settle_incident(db, tenancy).await? {
            return Err(quarantined_during("park"));
        }
        let (version, _, current) = self.heads.read_standing(db).await?;
        if let Standing::Ended(_) = current {
            return Err(ended(db));
        }
        current.require_not_resuming()?;
        let parked = self.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan::for_park(parked, SealOp::Park { expected_version: version, standing: current }, version + 1);
        self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await
    }
}
