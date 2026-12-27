//! Restoration to a confirmed point on the database history.

#[path = "restoration_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restoration_step;
use restoration_step as step;

use rtdb_store::register::Db;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::error::{Anomaly, Remedy, Result};
use super::*;
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_cell_registers::records::{LifecycleOutcome, RestoreReceipt, RestoreRefusal, ScopeRef, ServingScope};
use super::verbs::{quarantined_during, require_live};

mod restore_run;

use restore_run::{Answer, Ask, Reason, Refusal, Told};
use rtdb_effects::plan::{drive, lent};
use std::convert::Infallible;

/// The head that an order was admitted over.
struct Judged {
    version: u64,
    position: Lsn,
    standing: Standing,
    recorded: RestoreFrontier,
    admitted: AdmittedRestore,
    source: Rebuildable,
}

/// The epoch and the marker's position of a head that the writer restored.
type Restored = (u64, u64);

/// Acts for [`restore_run`] on one order, under the database's turn.
struct OrderPort<'a> {
    acts: &'a LifecycleActs,
    db: Db,
    tenancy: &'a Tenancy,
    order: RestoreOrder,
    judged: Option<Judged>,
    /// The marker's position, once the writer sealed it.
    marker: Option<u64>,
}

impl OrderPort<'_> {
    fn judged(&self) -> Result<&Judged> { self.judged.as_ref().ok_or_else(astray) }

    async fn answer(&mut self, ask: Ask) -> Result<Told<LifecycleOutcome, Restored, Anomaly>> {
        let Self { acts, db, tenancy, .. } = *self;
        let retry_digest = self.order.retry_digest;
        Ok(match ask {
            Ask::Settle => {
                acts.settle_left(db, tenancy).await?;
                Told::Done
            }
            Ask::Recorded | Ask::Reread => Told::Receipt(acts.restored_by(db, retry_digest, self.marker).await?),
            Ask::Judge => self.judge().await?,
            Ask::Keep => self.keep_copy().await?,
            Ask::Again => Told::Same(self.same_frontier().await?),
            Ask::Seal => self.seal().await?,
            Ask::Weigh(reason) => self.weigh(reason),
            Ask::GiveUp => self.give_up().await,
        })
    }

    async fn keep_copy(&self) -> Result<Told<LifecycleOutcome, Restored, Anomaly>> {
        let Self { acts, db, .. } = *self;
        let Judged { recorded: RestoreFrontier { version: frontier, .. }, admitted, .. } = *self.judged()?;
        let (name, kept) = self.order.keep_as.as_ref().ok_or_else(astray)?;
        acts.fork_kept_by(db, *kept, name, frontier.0, None, self.order.window, None, Some(admitted)).await
            .map_err(|error| other_copy(db, *kept, frontier, error))?;
        Ok(Told::Done)
    }

    async fn same_frontier(&self) -> Result<bool> {
        let Self { acts, db, .. } = *self;
        let judged = self.judged()?;
        let (now_version, now_lsn, now_standing) = acts.heads.read_standing(db).await?;
        if !step::reread_frontier(now_version, judged.version, now_lsn, judged.position.0, now_standing == judged.standing) {
            return Ok(false);
        }
        Ok(acts.heads.restore_frontier(db, logkeeper_contract::HeadVersion(now_version)).await? == judged.recorded)
    }

    fn weigh(&self, reason: Reason) -> Told<LifecycleOutcome, Restored, Anomaly> {
        let refusal = match reason {
            Reason::OtherDatabase => RestoreRefusal::OtherDatabase,
            Reason::PastHead => RestoreRefusal::PastHead,
            Reason::AtHead => RestoreRefusal::AtHead,
            Reason::NoCut => RestoreRefusal::NoCut,
        };
        Told::Final(self.order.statement.refused_for_good(self.order.keep_as.is_some(), refusal))
    }

    async fn give_up(&self) -> Told<LifecycleOutcome, Restored, Anomaly> {
        let released = self.acts.give_up_refused(self.db, self.order.retry_digest).await;
        if step::restore_abandoned(released, self.order.keep_as.is_some()) {
            crate::lifecycle::nothing_stands();
        }
        Told::Done
    }

    async fn judge(&mut self) -> Result<Told<LifecycleOutcome, Restored, Anomaly>> {
        let Self { acts, db, .. } = *self;
        let (statement, sender) = (&self.order.statement, &self.order.sender);
        let HeadView { version, position, writer_epoch: head_epoch, standing: current, .. } =
            acts.heads.head_view(db).await?.ok_or_else(rtdb_log::no_head)?;
        require_live(db, &current)?;
        current.require_not_resuming()?;
        let source = acts.records.require_rebuildable(&acts.cell, db).await?;
        let recorded = acts.heads.restore_frontier(db, logkeeper_contract::HeadVersion(version)).await?;
        let RestoreFrontier { version: frontier, last_commit, .. } = recorded;
        let custody = acts.records.custody(&acts.cell, db).await?;
        let admitted = match statement.admit(custody, &ServingScope {
            r#ref: ScopeRef { database_id: db, writer_epoch: head_epoch }, pool: acts.pool.clone(), cell: acts.cell.clone(),
        }, &current, last_commit, sender) {
            Ok(admitted) => admitted,
            Err(error) if error.code == rtdb_cell_registers::errors::RESTORE_STATEMENT => {
                return Ok(Told::Refused(Reason::OtherDatabase, error));
            }
            Err(error) => return Err(error),
        };
        self.judged = Some(Judged { version, position, standing: current, recorded, admitted, source });
        Ok(Told::Admitted { frontier: frontier.0, ends_suspension: admitted.ends_suspension() })
    }

    async fn seal(&mut self) -> Result<Told<LifecycleOutcome, Restored, Anomaly>> {
        let Self { acts, db, tenancy, .. } = *self;
        let Judged { version, recorded, admitted, source, .. } = self.judged.take().ok_or_else(astray)?;
        let RestoreOrder { target, retry_digest, custody_edep, ref keep_as, .. } = self.order;
        let standing = acts.heads.derive(db, acts.standing_disposition(db)).await?;
        let after = acts.heads.derive(db, Disposition::Parked).await?;
        let plan = SealPlan {
            cover: Some(standing.join(&after)),
            seal: SealOp::Restore {
                expected_version: version, target_position: Version(target.position), target_time: target.time_micros, admitted,
                retry_digest, kept: keep_as.as_ref().map(|(_, kept)| KeptCopy { database: *kept, through: recorded.version }), custody_edep, source,
            },
            exact: after,
            successor_version: version + 1,
        };
        Ok(match acts.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await {
            Ok(SealOutcome::Sealed { writer_epoch, lsn: marker_position, .. }) => {
                self.marker = Some(marker_position);
                Told::Sealed((writer_epoch, marker_position))
            }
            Ok(SealOutcome::Equivocated(_)) => Told::Quarantined,
            // The seal reads the cut.
            Err(error) if [rtdb_writer::errors::CUT_UNSEALABLE, rtdb_fold_persisted::errors::CUT_RETIRED, rtdb_writer::errors::RESTORE_CUT]
                .contains(&error.code) => Told::Refused(Reason::NoCut, error),
            Err(error) => Told::Failed(error),
        })
    }
}

/// An earlier attempt can have left a copy at another version under the id. Nothing removes that copy here, so the state of now
/// is kept only under another id.
fn other_copy(db: Db, kept: Db, frontier: Version, refused: Anomaly) -> Anomaly {
    if step::preserve_error(refused.code == rtdb_cell_registers::errors::CLAIMED_ID_BOUND) { return refused; }
    Anomaly::from_code(refused.code, format!(
        "{kept} is another database than the copy of {db} at version {frontier}. It can be the copy that an earlier attempt made at \
         another version. It stays as it is, and nothing was undone. Restore under a new key, with another id for the copy",
    ))
}

/// A step of an order met another step's answer. The contract of [`restore_run`] rules it out.
fn astray() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The restore order lost its place; repeat it under its key")
}

impl LifecycleActs {
    /// Restore: when `keep_as` is named, first forks the current state to it; then restores `db`
    /// to the target, bracketed by both reports (restore leaves `Sealed` with no writer seated),
    /// and carries the recorded [`RestoreReceipt`] (with cut proof and marker seal) in the outcome.
    /// A restore or a Resume left pending by an earlier call is ended first. When the restore was this order's, its receipt
    /// answers.
    /// The order is judged under the turn, before anything is written: the last commit or the suspension it names must be that of
    /// the head it would undo, and a hosted caller must have begun the suspension that it ends ([`RestoreStatement::admit`]).
    /// A refusal that no later attempt can escape is recorded under the order's key before it is answered
    /// ([`RestoreStatement::refused_for_good`]), so that a repeat hears for certain that nothing was undone.
    pub async fn restore(&self, db: Db, order: RestoreOrder) -> Result<LifecycleOutcome> {
        let kept = order.keep_as.as_ref().map(|(_, kept)| *kept);
        let child = kept.map(|id| id.0.as_u128());
        let Some((custody, keeps)) = step::admit_order(db.0.as_u128(), child, order.custody_edep) else {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A preserved pre-restore fork requires a distinct child database"));
        };
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let target = order.target.position;
        let wanted = restore_run::Order { target, custody, keeps };
        let port = OrderPort { acts: self, db, tenancy: &tenancy, order, judged: None, marker: None };
        let Ok((end, port)) = drive(lent(restore_run::begin(wanted), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        let answer = end.map_err(|refusal| restore_error(db, target, refusal))?;
        self.restore_answer(db, kept, &port, answer)
    }

    fn restore_answer(
        &self, db: Db, kept: Option<Db>, port: &OrderPort<'_>, answer: Answer<LifecycleOutcome, Restored>,
    ) -> Result<LifecycleOutcome> {
        Ok(match answer {
            Answer::Recorded(mut done) | Answer::Restored(_, Some(mut done)) => {
                if let LifecycleOutcome::Restored { kept: recorded, .. } = &mut done
                    && step::fill_copy(recorded.is_some(), kept.is_some())
                {
                    *recorded = kept;
                }
                done
            }
            Answer::Restored((writer_epoch, marker_position), None) => {
                LifecycleOutcome::Restored { database: db, writer_epoch, kept, marker_position, receipt: None }
            }
            Answer::Unchanged => {
                let Judged { position: Lsn(marker_position), recorded: RestoreFrontier { writer_epoch, .. }, .. } = *port.judged()?;
                let scope = ServingScope {
                    r#ref: ScopeRef { database_id: db, writer_epoch: writer_epoch.0 },
                    pool: self.pool.clone(),
                    cell: self.cell.clone(),
                };
                let receipt = RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None, marker_home_lsn: None };
                LifecycleOutcome::Restored {
                    database: db, writer_epoch: writer_epoch.0, kept, marker_position, receipt: Some(Box::new(receipt)),
                }
            }
        })
    }

    /// Whether the word is stored that the restore was given up. One that cannot be stored leaves the order open, and the next
    /// repeat tries again.
    async fn give_up_refused(&self, db: Db, retry_digest: [u8; 32]) -> bool {
        let written = match self.heads.give_up_refused_restore(db, retry_digest).await {
            Ok(done) => Some(done),
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "Could not record that a refused restore is over");
                None
            }
        };
        step::refusal_recorded(written)
    }

    /// Ends a restore that hides the head of `db`, for a caller that does not hold the database's turn. It takes the turn
    /// only when a restore is pending, because a turn is not re-entrant and a wake can hold it for long.
    pub(crate) async fn settle_hidden_restore(&self, db: Db) -> Result<()> {
        let busy = self.heads.read_standing(db).await.err().map(|error| error.code == rtdb_log::errors::REFUSED_BUSY);
        if !step::settle_hidden(busy) { return Ok(()); }
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.settle_standing_restore(db).await
    }

    /// The restore that the order `retry_digest` made, if the head shows it. A pending restore is finished first, so a
    /// repeat of an order whose reply was lost learns what became of it. This starts no restore.
    pub(super) async fn replay_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<LifecycleOutcome>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.settle_standing_restore(db).await?;
        self.restored_by(db, retry_digest, None).await
    }

    /// `sealed` is the marker's position that the writer answered with, for a receipt that names none.
    async fn restored_by(&self, db: Db, retry_digest: [u8; 32], sealed: Option<u64>) -> Result<Option<LifecycleOutcome>> {
        let Some((kept, receipt)) = self.heads.recorded_restore(db, retry_digest).await? else { return Ok(None) };
        let marker_position = receipt.restored.as_ref().map(rtdb_cell_registers::records::RestoredCut::marker_lsn)
            .transpose()?.or(receipt.marker_home_lsn).map(|at| at.0).or(sealed).ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The recorded Restore has no original marker position")
            })?;
        let writer_epoch = receipt.successor.r#ref.writer_epoch;
        Ok(Some(LifecycleOutcome::Restored { database: db, writer_epoch, kept, marker_position, receipt: Some(Box::new(receipt)) }))
    }
}

fn restore_error(db: Db, target: u64, refusal: Refusal<Anomaly>) -> Anomaly {
    match refusal {
        Refusal::Failed(error) | Refusal::Refused(error) => error,
        Refusal::PastHead { greatest, frontier } => Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_TARGET, format!(
            "{db} cannot restore to version {}, past its head at {}", Version(target), Version(frontier),
        )).with_remedy(Remedy::RestorePastHead { greatest }),
        Refusal::Suspended => Anomaly::from_code(STANDING_STATE, format!("{db} is suspended at the cut to restore; resume it")),
        Refusal::Moved => Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved during pre-restore fork")),
        Refusal::Quarantined => quarantined_during("restore"),
        Refusal::Stray => astray(),
    }
}
