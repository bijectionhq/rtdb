//! Brackets a park with its due reports under the writer turn.

use rtdb_store::register::Db;
use rtdb_value::error::{Result, behind_what_stands};
use super::*;
use rtdb_cell_due::due::Disposition;
use crate::residency::Tenancy;
use rtdb_cell_records::standing::Standing;
use super::verbs::{ended, quarantined_during};

impl LifecycleActs {
    /// Idle park of a held database: the plan writes both cover and exact (its cover equals its
    /// exact set) after the serving region ended, and releases the tenancy once the seal lands.
    ///
    /// A failure says that the park may have been done where the writer's segment may be closed. The writer says that itself.
    pub async fn park(&self, db: Db) -> Result<SealOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let held = tenancy.held();
        let parked = self.park_locked(db, &tenancy).await;
        let closed = held.is_some_and(|seated| seated.seat.writer().status().may_be_fenced());
        behind_what_stands(closed, parked)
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

    /// Parks `db` if its writer here has no serving region, and gives the writer up if the park fails.
    pub(crate) async fn park_unserved(&self, db: Db) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.park_unserved_locked(db, &tenancy).await
    }

    /// Parks the writer of `db` that an act left here ([`Tenancy::is_left`]). One that somebody took up since stays.
    ///
    /// It judges and parks under the turn. A wake seats its writer under the turn and keeps its handle until the writer is
    /// served, also between the two turns, so its writer is never a left one. A handle taken after the judgement waits for
    /// the turn and finds the database parked.
    pub(crate) async fn park_left(&self, db: Db) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        if !tenancy.is_left() { return Ok(()); }
        self.park_unserved_locked(db, &tenancy).await
    }

    pub(super) async fn park_unserved_locked(&self, db: Db, tenancy: &Tenancy) -> Result<()> {
        if !self.residency.has_unserved_seat(db) { return Ok(()); }
        let parked = self.park_locked(db, tenancy).await;
        if parked.is_err() && self.residency.has_unserved_seat(db) { self.release_locked(db, tenancy).await; }
        parked.map(drop)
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
