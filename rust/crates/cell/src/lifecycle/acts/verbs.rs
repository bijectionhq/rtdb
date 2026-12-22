//! Every lifecycle verb [`LifecycleActs`] executes on the holding node (Pass C §3.2, §3.3).
//!
//! Each verb reads the committed head, steps `Standing` purely, plans one [`SealPlan`] and runs it
//! under the database's single [`Tenancy`](crate::residency::Tenancy) turn in the fixed order
//! cover report → seal → record writes → exact report → hygiene. A verb whose seal already stands
//! (a retry after a crash between the seal and its exact report) runs only the post-seal steps and
//! answers the outcome the head records, so the exact report lands before the request's receipt.

use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_store::register::Db;
use rtdb_value::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use super::{ActDispatch, LifecycleActs, PostSealRecord, PreparedFork, TerminalSeal};
use rtdb_cell_due::due::{Disposition, DueSet};
use crate::lifecycle::desk::LifecycleAct;
use rtdb_cell_records::records::LifecycleOutcome;
use crate::residency::{Tenancy, TenancyState};
use rtdb_cell_records::standing::quarantined;

pub(super) fn quarantined_during(verb: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Writer equivocated during {verb}; database quarantined"))
}

pub(super) fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

impl LifecycleActs {
    /// Runs one admitted [`LifecycleAct`] on the local desk's authority.
    pub async fn act(&self, act: LifecycleAct) -> Result<LifecycleOutcome> {
        match self.dispatch_act(act).await? {
            ActDispatch::Completed(outcome) => Ok(outcome),
            ActDispatch::SealTerminal(seal) => self.seal_terminal(seal.db, seal.evidence).await,
        }
    }

    /// Returns terminal work to the dispatcher before any part of that seal runs.
    pub(crate) async fn dispatch_act(&self, act: LifecycleAct) -> Result<ActDispatch> {
        let outcome = match act {
            LifecycleAct::RetirePool { .. } => {
                Err(Anomaly::from_code(rtdb_cell_records::errors::CONTROL_POOL, "Only the control lifecycle desk retires a pool"))
            }
            LifecycleAct::Create { name, db, window, class, census, access, statement, claim, custody_edep } => {
                self.create(db, &name, super::Created { window, class, census, access, statement, claim, custody_edep }).await
            }
            LifecycleAct::Fork { child, db, parent, cut_position, filter, window, custody_edep } => {
                self.fork(parent, db, &child, cut_position, filter, window, custody_edep).await
            }
            LifecycleAct::PrepareFork { parent, child, cut, evidence, filter, feed_key, window, expires_at, custody_edep, statement, audience, purpose } => {
                let terms = match self.fork_terms(parent, statement, audience).await {
                    Ok(terms) => terms,
                    Err(refused) => return Err(self.refused_fork(child, parent, refused).await),
                };
                self.prepare_fork(child, PreparedFork {
                    parent, cut, evidence, filter, feed_key, window, expires_at, custody_edep, terms, purpose,
                }).await
            }
            LifecycleAct::Attach { name, db } => self.attach(db, name.as_ref()).await,
            LifecycleAct::DiscardFork { child, order, target } => self.discard_fork(child, order, target).await,
            LifecycleAct::Drop { name, db, record, scope } => self.drop_database(db, &name, record, scope).await,
            LifecycleAct::Restore { db, target, statement, sender, keep_as, window, retry_digest, custody_edep } => {
                self.restore(db, super::RestoreOrder { target, statement, sender, keep_as, window, retry_digest, custody_edep }).await
            }
            LifecycleAct::Suspend { db, identity } => {
                // The dues are those of the head that the act seals over. A pending restore still changes them.
                self.settle_hidden_restore(db).await?;
                let parked = self.heads.derive(db, Disposition::Parked).await?;
                self.suspend(db, identity, parked).await
            }
            LifecycleAct::Resume { db, suspension, expected_cut, order } => {
                self.settle_hidden_restore(db).await?;
                let serving = self.heads.derive(db, Disposition::Serving).await?;
                self.resume(db, &suspension, expected_cut, order, serving).await
            }
            LifecycleAct::MovePool { db, to_pool, authority } => self.move_out(db, to_pool, &authority).await,
            LifecycleAct::Adopt { name, db, from_pool, authority } => self.adopt(db, name.as_ref(), from_pool, &authority).await,
            LifecycleAct::RefuseMove { db, to_pool, authority } => self.refuse_move(db, to_pool, &authority).await,
            LifecycleAct::MarkMoved { name, db, to_pool, authority } => self.mark_moved(db, name.as_ref(), to_pool, &authority).await,
            LifecycleAct::EditHistoryWindow { db, window, .. } => self.edit_history_window(db, window).await,
            LifecycleAct::EditCensusRegister { db, declaration, .. } => self.edit_census_register(db, declaration).await,
            LifecycleAct::Extension { .. } => Err(rtdb_cell_records::extension::unsupported()),
            LifecycleAct::ClearQuarantine { db, seal, .. } => self.clear_quarantine(db, &seal).await,
            LifecycleAct::SealTerminal { db, evidence, .. } => return Ok(ActDispatch::SealTerminal(TerminalSeal { db, evidence })),
            LifecycleAct::DeclareLost { name, db, successor, expected_version, window, evidence, custody_edep } => {
                self.declare_lost(db, &name, successor, expected_version, window, evidence, custody_edep).await
            }
        }?;
        Ok(ActDispatch::Completed(outcome))
    }

    /// The disposition `db` stands in on this node: `Serving` while a seat is held, else `Parked`.
    pub(super) fn standing_disposition(&self, db: Db) -> Disposition {
        match self.residency.get(db).map(|tenancy| tenancy.state()) {
            Some(TenancyState::Held(_)) => Disposition::Serving,
            _ => Disposition::Parked,
        }
    }

    /// Runs the post-seal steps of a seal that already stands (a retried plan): record writes,
    /// the exact report at the standing version, and hygiene.
    pub(super) async fn finish_standing_seal(
        &self,
        db: Db,
        version: u64,
        lsn: u64,
        exact: &DueSet,
        records: Vec<PostSealRecord>,
    ) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.finish_standing_seal_locked(&tenancy, version, lsn, exact, records).await
    }

    /// Completes an already selected seal under the caller's held tenancy turn.
    pub(super) async fn finish_standing_seal_locked(
        &self,
        tenancy: &Tenancy,
        version: u64,
        lsn: u64,
        exact: &DueSet,
        records: Vec<PostSealRecord>,
    ) -> Result<()> {
        let db = tenancy.db();
        self.release_sealed_tenancy(tenancy).await;

        self.write_post_seal_records(db, records).await?;
        self.due_reporter.report(db.0, rtdb_cell_due::due::ReportPosition::sealed(version, Lsn(lsn)), exact).await?;
        self.heads.run_hygiene(db).await
    }
}
