//! Every lifecycle verb [`LifecycleActs`] executes on the holding node (Pass C §3.2, §3.3).
//!
//! Each verb reads the committed head, steps `Standing` purely, plans one [`SealPlan`] and runs it
//! under the database's single [`Tenancy`](crate::residency::Tenancy) turn in the fixed order
//! cover report → seal → record writes → exact report → hygiene. A verb whose seal already stands
//! (a retry after a crash between the seal and its exact report) runs only the post-seal steps and
//! answers the outcome the head records, so the exact report lands before the request's receipt.

#[path = "verbs_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verbs_step;
use verbs_step::{Call, End, Refusal, Seat};

use std::sync::Arc;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_store::register::Db;
use rtdb_value::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use super::{ActDispatch, LifecycleActs, PostSealRecord, PreparedFork, TerminalSeal};
use rtdb_cell_due::due::{Disposition, DueSet};
use crate::lifecycle::desk::LifecycleAct;
use rtdb_cell_records::records::{ForkSource, LifecycleOutcome};
use crate::residency::{Tenancy, TenancyState};
use rtdb_cell_records::standing::{Standing, TerminalDecision, quarantined};

pub(super) fn quarantined_during(verb: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Writer equivocated during {verb}; database quarantined"))
}

pub(super) fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

/// What a caller hears of a database that `decision` ended. A drop, a seal and a split are final. A lost database goes on in its
/// successor, which this answer does not name, so it decides nothing for the caller.
pub(super) fn over(db: Db, decision: &TerminalDecision) -> Anomaly {
    refusal_error(db, verbs_step::refusal(terminal_kind(decision)))
}

fn terminal_kind(decision: &TerminalDecision) -> End {
    match decision {
        TerminalDecision::Lost { .. } => End::Lost,
        TerminalDecision::Dropped { .. } => End::Dropped,
        TerminalDecision::Sealed { .. } => End::Sealed,
        TerminalDecision::Split { .. } => End::Split,
    }
}

fn refusal_error(db: Db, refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::Lost => ended(db),
        Refusal::Final => Anomaly::ended(),
    }
}

/// Refuses a database that has ended.
pub(super) fn require_live(db: Db, standing: &Standing) -> Result<()> {
    let end = match standing {
        Standing::Ended(decision) => Some(terminal_kind(decision)),
        Standing::Live { .. } => None,
    };
    verbs_step::admission(end).map_err(|why| refusal_error(db, why))
}

impl LifecycleActs {
    /// Runs one admitted [`LifecycleAct`] on the local desk's authority.
    pub async fn act(self: &Arc<Self>, act: LifecycleAct) -> Result<LifecycleOutcome> { self.act_within(act, None).await }

    /// [`Self::act`] for a caller whose right to order it ends with `right`.
    pub(crate) async fn act_within(self: &Arc<Self>, act: LifecycleAct, right: Option<&DispatchBudget>) -> Result<LifecycleOutcome> {
        let call = match self.dispatch_for_caller(act, right).await? {
            ActDispatch::Completed(outcome) => Call::Answer(outcome),
            ActDispatch::SealTerminal(seal) => Call::Seal(seal),
        };
        match verbs_step::for_caller(call, right) {
            Call::Answer(outcome) => Ok(outcome),
            Call::Seal(order) => self.seal_terminal_for_caller(order.seal, order.right).await,
        }
    }

    /// [`Self::dispatch_act`] for a caller that may leave ([`StartedActs::for_caller`]). An act can seat a writer that only its
    /// own last step parks, and a Resume leaves a head that admits nothing else between its first write and its last.
    ///
    /// [`StartedActs::for_caller`]: crate::lifecycle::started::StartedActs::for_caller
    pub(crate) async fn dispatch_for_caller(
        self: &Arc<Self>, act: LifecycleAct, right: Option<&DispatchBudget>,
    ) -> Result<ActDispatch> {
        let acts = Arc::clone(self);
        self.started.for_caller(right, async move { acts.dispatch_act(act).await }).await
    }

    /// Returns terminal work to the dispatcher before any part of that seal runs.
    pub(crate) async fn dispatch_act(&self, act: LifecycleAct) -> Result<ActDispatch> {
        let outcome = match act {
            LifecycleAct::RetirePool { .. } => {
                Err(Anomaly::from_code(rtdb_cell_records::errors::CONTROL_POOL, "Only the control lifecycle desk retires a pool"))
            }
            LifecycleAct::Create { name, db, window, custody, class, census, access, statement, claim, custody_edep } => {
                self.create(db, &name, super::Created { window, custody, class, census, access, statement, claim, custody_edep }).await
            }
            LifecycleAct::Fork { child, db, parent, cut_position, filter, window, custody_edep } => {
                self.fork(parent, db, &child, cut_position, filter, window, custody_edep).await
            }
            LifecycleAct::PrepareFork { retry_digest, reservation, parent, child, cut, evidence, filter, feed_key, window, expires_at, custody_edep, statement, audience, purpose } => {
                let (admitted, seed) = match self.fork_terms(parent, child, statement, audience).await {
                    Ok(terms) => terms,
                    Err(refused) => return Err(self.refused_fork(child, ForkSource { parent, cut }, refused).await),
                };
                self.prepare_fork(child, PreparedFork {
                    retry_digest, reservation, parent, cut, evidence, filter, feed_key, window, expires_at, custody_edep, admitted, seed, purpose,
                }).await
            }
            LifecycleAct::Attach { name, db } => self.attach(db, name.as_ref()).await,
            LifecycleAct::DiscardFork { child, order, target } => self.discard_fork(child, order, target).await,
            LifecycleAct::Drop { name, db, record, scope, lost } => self.drop_database(db, &name, record, scope, lost).await,
            LifecycleAct::Restore { db, target, statement, sender, keep_as, window, retry_digest, custody_edep } => {
                self.restore(db, super::RestoreOrder { target, statement, sender, keep_as, window, retry_digest, custody_edep }).await
            }
            LifecycleAct::Suspend { db, identity } => self.suspend(db, identity).await,
            LifecycleAct::Resume { db, suspension, expected_cut, order } => self.resume(db, &suspension, expected_cut, order).await,
            LifecycleAct::MovePool { db, to_pool, authority } => self.move_out(db, to_pool, &authority).await,
            LifecycleAct::Adopt { name, db, from_pool, authority } => self.adopt(db, name.as_ref(), from_pool, &authority).await,
            LifecycleAct::RefuseMove { db, to_pool, authority } => self.refuse_move(db, to_pool, &authority).await,
            LifecycleAct::MarkMoved { name, db, to_pool, authority } => self.mark_moved(db, name.as_ref(), to_pool, &authority).await,
            LifecycleAct::EditHistoryWindow { db, window, .. } => self.edit_history_window(db, window).await,
            LifecycleAct::EditCensusRegister { db, declaration, .. } => self.edit_census_register(db, declaration).await,
            LifecycleAct::DecideLossHolds { loss, decision } => {
                let db = rtdb_store::register::Db(loss.database);
                let custody = self.records.custody(&self.cell, db).await?;
                let admitted = loss.admit(custody, decision).ok_or_else(|| Anomaly::from_code(
                    rtdb_cell_records::errors::LOSS_EVIDENCE,
                    format!("{db} requires its custodian's decision before disposal of loss remains"),
                ))?;
                crate::lifecycle::begun();
                self.heads.decide_loss_holds(admitted).await.map(LifecycleOutcome::LossHolds)
            }
            LifecycleAct::Extension { .. } => Err(rtdb_cell_records::extension::unsupported()),
            LifecycleAct::ClearQuarantine { db, seal, .. } => self.clear_quarantine(db, &seal).await,
            LifecycleAct::SealTerminal { db, evidence, .. } => return Ok(ActDispatch::SealTerminal(TerminalSeal { db, evidence })),
            LifecycleAct::DeclareLost { name, db, successor, expected_version, window, evidence, stated, custody_edep } => {
                self.declare_lost(db, &name, successor, expected_version, window, evidence, stated, custody_edep).await
            }
        }?;
        Ok(ActDispatch::Completed(outcome))
    }

    /// The disposition `db` stands in on this node: `Serving` while a seat is held, else `Parked`.
    pub(super) fn standing_disposition(&self, db: Db) -> Disposition {
        let seat = self.residency.get(db).map(|tenancy| match tenancy.state() {
            TenancyState::Waking { .. } => Seat::Waking,
            TenancyState::Held(_) => Seat::Held,
            TenancyState::Parking { .. } => Seat::Parking,
            TenancyState::Released => Seat::Released,
        });
        if verbs_step::serving(seat) { Disposition::Serving } else { Disposition::Parked }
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
        let point = verbs_step::seal_point(version, lsn);
        self.finish_standing_seal_locked(&tenancy, point.version, point.lsn, exact, records).await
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
        // The order is done already.
        crate::lifecycle::may_stand();
        let db = tenancy.db();
        self.release_sealed_tenancy(tenancy).await;

        self.write_post_seal_records(db, records).await?;
        self.due_reporter.report(db.0, rtdb_cell_due::due::ReportPosition::sealed(version, Lsn(lsn)), exact).await?;
        self.heads.run_hygiene(db).await
    }
}
