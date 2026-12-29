//! Every lifecycle verb [`LifecycleActs`] executes on the holding node (Pass C §3.2, §3.3).
//!
//! Each verb reads the committed head, steps `Standing` purely, plans one [`SealPlan`] and runs it
//! under the database's single [`Tenancy`](crate::residency::Tenancy) turn in the fixed order
//! cover report → seal → record writes → exact report → hygiene. A verb whose seal already stands
//! (a retry after a crash between the seal and its exact report) runs only the post-seal steps and
//! answers the outcome the head records, so the exact report lands before the request's receipt.

#[path = "verbs_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verbs_w50_step;

#[path = "verbs_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verbs_step;
use verbs_step::{Call, End, Refusal, Seat};

use std::sync::Arc;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_store::register::{Db, Pool};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use super::{ActDispatch, LifecycleActs, PostSealRecord, TerminalSeal};
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_history::attachment::due::DueSet;
use crate::lifecycle::desk::LifecycleAct;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::{LifecycleOutcome, MoveAuthority};
use crate::residency::{Tenancy, TenancyState};
use rtdb_cell_registers::standing::{Standing, TerminalDecision, quarantined};

type PoolTransfer = verbs_w50_step::Transfer<
    (Db, Pool, MoveAuthority),
    (Db, Option<DatabaseName>, Pool, MoveAuthority),
>;

pub(super) fn quarantined_during(verb: &str) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("The writer met a fault in the log during {verb}; database quarantined"))
}

pub(super) fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

/// What a caller hears of a database that `decision` ended. A drop, a seal and an id retired unborn are final. A lost database goes on in its
/// successor, which this answer does not name, so it decides nothing for the caller.
pub(super) fn over(db: Db, decision: &TerminalDecision) -> Anomaly {
    refusal_error(db, verbs_step::refusal(terminal_kind(decision)))
}

fn terminal_kind(decision: &TerminalDecision) -> End {
    match decision {
        TerminalDecision::Lost { .. } => End::Lost,
        TerminalDecision::Unborn => End::Unborn,
        TerminalDecision::Dropped { .. } => End::Dropped,
        TerminalDecision::Sealed { .. } => End::Sealed,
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
            LifecycleAct::SealTerminal { db, evidence, .. } => return Ok(ActDispatch::SealTerminal(TerminalSeal { db, evidence })),
            LifecycleAct::Extension { .. } => Err(rtdb_cell_registers::extension::unsupported()),
            LifecycleAct::Suspend { db, identity } => self.suspend(db, identity).await,
            LifecycleAct::Resume { db, suspension, expected_cut, order } => self.resume(db, &suspension, expected_cut, order).await,
            LifecycleAct::EditHistoryWindow { db, window, .. } => self.edit_history_window(db, window).await,
            LifecycleAct::ClearQuarantine { db, quarantine_digest, .. } => self.clear_quarantine(db, quarantine_digest).await,
            LifecycleAct::Create { .. } | LifecycleAct::Fork { .. } | LifecycleAct::Drop { .. }
            | LifecycleAct::Restore { .. } | LifecycleAct::DeclareLost { .. } | LifecycleAct::RetirePool { .. }
            | LifecycleAct::MovePool { .. } | LifecycleAct::Adopt { .. } | LifecycleAct::MarkMoved { .. }
            | LifecycleAct::RefuseMove { .. } => self.dispatch_change(act).await,
        }?;
        Ok(ActDispatch::Completed(outcome))
    }

    async fn dispatch_change(&self, act: LifecycleAct) -> Result<LifecycleOutcome> {
        match act {
            LifecycleAct::Create { name, db, window, access, statement, claim } => {
                self.create(db, &name, super::Created { window, access, statement, claim }).await
            }
            LifecycleAct::Fork { child, db, parent, cut_position, window } => {
                self.fork(parent, db, &child, cut_position, window).await
            }
            LifecycleAct::Drop { name, db, record, scope } => self.drop_database(db, &name, record, scope).await,
            LifecycleAct::Restore { db, target, statement, sender, retry_digest } => {
                self.restore(db, super::RestoreOrder { target, statement, sender, retry_digest }).await
            }
            LifecycleAct::DeclareLost { name, db, successor, expected_version, window, evidence, stated } => {
                self.declare_lost(db, &name, successor, expected_version, window, evidence, stated).await
            }
            pool => self.dispatch_pool(pool).await,
        }
    }

    async fn dispatch_pool(&self, act: LifecycleAct) -> Result<LifecycleOutcome> {
        use verbs_w50_step::PoolOrder;
        let order = match act {
            LifecycleAct::MovePool { db, to_pool, authority } => PoolOrder::Move((db, to_pool, authority)),
            LifecycleAct::RefuseMove { db, to_pool, authority } => PoolOrder::Refuse((db, to_pool, authority)),
            LifecycleAct::Adopt { name, db, from_pool, authority } => PoolOrder::Adopt((db, name, from_pool, authority)),
            LifecycleAct::MarkMoved { name, db, to_pool, authority } => PoolOrder::Mark((db, name, to_pool, authority)),
            _ => PoolOrder::Retire,
        };
        let transfer = verbs_w50_step::transfer(order).map_err(|()| Anomaly::from_code(
            rtdb_cell_registers::errors::CONTROL_POOL, "Only the control lifecycle desk retires a pool",
        ))?;
        self.dispatch_transfer(transfer).await
    }

    async fn dispatch_transfer(&self, transfer: PoolTransfer) -> Result<LifecycleOutcome> {
        use verbs_w50_step::Transfer;
        match transfer {
            Transfer::Move((db, to_pool, authority)) => self.move_out(db, to_pool, &authority).await,
            Transfer::Refuse((db, to_pool, authority)) => self.refuse_move(db, to_pool, &authority).await,
            Transfer::Adopt((db, name, from_pool, authority)) => self.adopt(db, name.as_ref(), from_pool, &authority).await,
            Transfer::Mark((db, name, to_pool, authority)) => self.mark_moved(db, name.as_ref(), to_pool, &authority).await,
        }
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
        let writer_epoch = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?.writer_epoch;
        self.due_reporter.report(db.0, rtdb_history::attachment::due::ReportPosition::sealed(writer_epoch, version, Lsn(lsn)), exact).await?;
        self.heads.run_hygiene(db).await
    }
}
