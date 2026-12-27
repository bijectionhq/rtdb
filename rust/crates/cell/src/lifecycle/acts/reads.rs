//! The lifecycle reads [`LifecycleActs`] answers on the holding node (Pass C §3.2): no receipt and no seal. The two reads
//! that follow a Restore whose reply was lost settle a pending restore first. A read that needs the folded head (restore
//! points) or a head this node may seal (a restore's time) runs under the turn.

use std::convert::Infallible;
use std::sync::Arc;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_effects::plan::drive;
use rtdb_store::register::Db;
use rtdb_value::coord::{TerminalCut, Version};
use rtdb_value::error::{Anomaly, Result};

use super::LifecycleActs;
use super::replay_run::{self, Act, Heard, Told, Unheard};
use crate::lifecycle::dispatch_unavailable;
use super::verbs::over;
use crate::lifecycle::desk::{ForkEntry, ForkState, ForksView, LifecycleRead, LifecycleReadAnswer, SealedView, TerminalReplay};
use crate::lifecycle::fork_list_step::{self, ParentStands};
use rtdb_cell_registers::records::DatabaseEnd;
use rtdb_cell_registers::standing::{Service, Standing, TerminalDecision};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_w41_step;

use reads_step::{Ending, Trace};
use reads_w41_step::Course;

/// Each entry of a page reads one head.
const FORKS_PAGE: usize = 64;

fn parent_stands(standing: &Standing) -> ParentStands {
    match standing {
        Standing::Live { service: Service::Suspended { .. }, .. } => ParentStands::Suspended,
        // A begun suspension is not committed as one, and a decided resume makes the database serve.
        Standing::Live { service: Service::Serving { .. } | Service::Suspending { .. } | Service::Resuming { .. }, .. } => ParentStands::Serving,
        Standing::Ended(TerminalDecision::Dropped { .. }) => ParentStands::Dropped,
        Standing::Ended(TerminalDecision::Lost { .. }) => ParentStands::Lost,
        Standing::Ended(TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. }) => ParentStands::Retained,
    }
}

fn ending(decision: &TerminalDecision) -> Ending {
    match decision {
        TerminalDecision::Dropped { .. } => Ending::Dropped,
        TerminalDecision::Sealed { .. } => Ending::Sealed,
        TerminalDecision::Split { .. } => Ending::Split,
        TerminalDecision::Lost { .. } => Ending::Lost,
    }
}

fn replay_unheard(child: Db, unheard: Unheard<Anomaly>) -> Anomaly {
    match unheard {
        Unheard::Failed(error) => error,
        Unheard::Odd => Anomaly::from_code(
            rtdb_cell_registers::errors::ACT_ANSWER, format!("{child}: a read of its replay was answered as another one"),
        ),
    }
}

/// How a fork with this standing is listed.
fn fork_state(standing: &Standing) -> ForkState {
    match standing {
        Standing::Live { .. } => ForkState::Living,
        Standing::Ended(TerminalDecision::Lost { successor, .. }) => ForkState::Lost { successor: Db(*successor) },
        Standing::Ended(_) => ForkState::Ended,
    }
}

impl LifecycleActs {
    /// [`Self::read`] for a caller that may leave and whose right to ask ends with `right`. The restore points can seat a writer,
    /// which is parked again although nobody hears the answer. No other read seats one.
    pub(crate) async fn read_for_caller(self: &Arc<Self>, read: LifecycleRead, right: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        match reads_w41_step::course(matches!(read, LifecycleRead::RestorePoints { .. })) {
            Course::Direct => right.run(self.read(read)).await.ok_or_else(dispatch_unavailable)?,
            Course::Started => {
                let acts = Arc::clone(self);
                right.run(self.started.for_caller(Some(right), async move { acts.read(read).await })).await.ok_or_else(dispatch_unavailable)?
            }
        }
    }

    /// Answers one [`LifecycleRead`] dispatched by the control process's `LifecycleDesk`.
    pub async fn read(&self, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        Ok(match read {
            LifecycleRead::Head { db } => LifecycleReadAnswer::Head(self.heads.head_view(db).await?),
            LifecycleRead::Basis { db } => LifecycleReadAnswer::Head(self.heads.basis_view(db).await?),
            LifecycleRead::RestorePoints { db } => LifecycleReadAnswer::RestorePoints(self.restore_points(db).await?),
            LifecycleRead::ForkBirth { child, log_cut } => self.replay_fork(child, log_cut.as_ref()).await?,
            LifecycleRead::ForkTime { minimum } => {
                let witness = self.heads.fork_time(minimum).await?;
                LifecycleReadAnswer::ForkTime {
                    lo_micros: witness.lo_micros(),
                    hi_micros: witness.hi_micros(),
                    policy_floor: witness.policy_floor(),
                    effective_bounds: witness.effective_bounds(),
                }
            }
            LifecycleRead::RestoreTime { db, as_of_micros } => {
                let (writer_epoch, cut) = self.restore_time(db, as_of_micros).await?;
                LifecycleReadAnswer::RestoreTime { writer_epoch, cut }
            }
            LifecycleRead::ForkPoint { db } => LifecycleReadAnswer::ForkPoint(self.fork_point(db).await?),
            LifecycleRead::ReplayTerminal { db } => LifecycleReadAnswer::Terminal(self.replay_terminal(db).await?),
            LifecycleRead::ReplayRestore { db, retry_digest } => {
                LifecycleReadAnswer::Restore(self.replay_restore(db, retry_digest).await?.map(Box::new))
            }
            LifecycleRead::Suspension { db } => {
                self.settle_hidden_restore(db).await?;
                LifecycleReadAnswer::Suspension(self.sealed_view(db).await?)
            }
            LifecycleRead::Forks { db, after } => {
                self.settle_hidden_restore(db).await?;
                LifecycleReadAnswer::Forks(self.forks(db, after).await?)
            }
            LifecycleRead::LostErases { db } => LifecycleReadAnswer::LostErases(self.heads.lost_erases(db).await?),
        })
    }

    /// What a replay hears of the fork `child`. `log_cut` names the parent and a cut of its log ([`replay_run`]).
    async fn replay_fork(&self, child: Db, log_cut: Option<&(Db, TerminalCut, Vec<u8>)>) -> Result<LifecycleReadAnswer> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.replay_act(child, log_cut, act).await.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(replay_run::begin(log_cut.is_some()), port).await;
        match end {
            Ok(Heard::Ended { end, birth, unread }) => Ok(LifecycleReadAnswer::ForkEnded { end, birth, unread }),
            Ok(Heard::Spent) => Err(super::birth::fork_id_spent(child)),
            Ok(Heard::Born(birth)) => Ok(LifecycleReadAnswer::ForkBirth(Some(birth))),
            Ok(Heard::Unsettled) => Ok(LifecycleReadAnswer::ForkUnsettled),
            Ok(Heard::Unborn) => Ok(LifecycleReadAnswer::ForkBirth(None)),
            Err(unheard) => Err(replay_unheard(child, unheard)),
        }
    }

    async fn replay_act(
        &self, child: Db, log_cut: Option<&(Db, TerminalCut, Vec<u8>)>, act: Act,
    ) -> Result<Told<Vec<u8>, DatabaseEnd, Anomaly>> {
        Ok(match (act, log_cut) {
            (Act::ReadBirth, _) => match self.heads.fork_birth(child).await {
                Ok(birth) => Told::Birth(birth),
                Err(error) => Told::Unread(error),
            },
            (Act::ReadEnd, _) => Told::End(self.fork_end(child).await?),
            (Act::ReadSpent, _) => Told::Spent(self.heads.fork_id_spent(child).await?),
            (Act::JudgeOrigin, Some((parent, ..))) => {
                self.require_fork_of(child, *parent).await?;
                Told::OfParent
            }
            (Act::JudgeCut, Some((parent, cut, seal))) => {
                self.heads.verify_fork_log_cut(*parent, *cut, seal).await?;
                Told::CutHeld
            }
            (Act::ReadTraces, Some((parent, ..))) => Told::Traces(self.fork_told(child, *parent).await?),
            (Act::JudgeOrigin | Act::JudgeCut | Act::ReadTraces, None) => Told::Odd,
        })
    }

    /// Whether anything tells of a fork of `parent` as `child`: its birth record in the cell, its disposition in this pool, or a
    /// lineage register. The register is read last, because it keeps what the other two lose with a disposal
    /// ([`reads_step::next_trace`]).
    async fn fork_told(&self, child: Db, parent: Db) -> Result<bool> {
        let (mut last, mut told) = (None, false);
        while let Some(trace) = reads_step::next_trace(last, told) {
            told = match trace {
                Trace::Birth => self.records.named(&self.cell, child).await?.is_some(),
                Trace::Disposition => self.records.fork_disposition(&self.pool, child).await?.is_some(),
                Trace::Register => self.heads.names_fork(parent, child).await?,
            };
            last = Some(trace);
        }
        Ok(told)
    }

    /// How the fork `child` ended. A loss says what its successor shares, also before anybody recorded that.
    async fn fork_end(&self, child: Db) -> Result<Option<DatabaseEnd>> {
        Ok(match self.heads.database_end(child).await? {
            Some(DatabaseEnd::Lost(mut loss)) => {
                if loss.surviving.is_none() { loss.surviving = self.heads.surviving_cut(loss.successor).await?; }
                Some(DatabaseEnd::Lost(loss))
            }
            end @ (Some(DatabaseEnd::Dropped | DatabaseEnd::Ended) | None) => end,
        })
    }

    /// The committed head of `db` with the seal of its suspension fence. A seal that is missing or altered fails the read.
    async fn sealed_view(&self, db: Db) -> Result<Option<SealedView>> {
        let Some(view) = self.heads.head_view(db).await? else { return Ok(None) };
        let fence_seal = self.heads.kept_seal(db, view.standing.fence_sealed()).await?;
        SealedView::of(view, fence_seal).map(Some)
    }

    /// One page of the databases born of `parent`, in the order of their ids. The head is read before the lineage register
    /// ([`fork_list_step`]). `None` before the parent's birth.
    async fn forks(&self, parent: Db, after: Option<Db>) -> Result<Option<ForksView>> {
        let Some(head) = self.sealed_view(parent).await? else { return Ok(None) };
        let recorded = self.heads.recorded_forks(parent).await?;
        let growth = fork_list_step::growth(parent_stands(&head.view().standing), recorded.closed);
        let after = after.map(|after| after.0.as_u128());
        let mut page: Vec<_> = recorded.forks.into_iter().map(|(child, birth)| (Db(child), birth))
            .filter(|(child, _)| reads_step::is_after(child.0.as_u128(), after))
            .take(reads_step::looked_at(FORKS_PAGE)).collect();
        let next = reads_step::last_listed(page.len(), FORKS_PAGE).and_then(|last| page.get(last)).map(|(child, _)| *child);
        page.truncate(reads_step::listed(page.len(), FORKS_PAGE));
        let forks = futures::future::join_all(page.into_iter().map(|(child, birth)| async move {
            ForkEntry { child, birth, state: self.listed_state(parent, child).await }
        })).await;
        Ok(Some(ForksView { head, growth, forks, next }))
    }

    /// A fork whose own head cannot be read, or that another pool serves, stays on the list of its parent.
    async fn listed_state(&self, parent: Db, child: Db) -> ForkState {
        match self.heads.basis_view(child).await {
            Ok(None) => ForkState::BirthUnderWay,
            Ok(Some(view)) => fork_state(&view.standing),
            Err(error) => {
                tracing::warn!(%parent, %child, code = %error.code.name, "A fork is listed without its state");
                ForkState::Unread
            }
        }
    }

    /// Replays whatever terminal decision stands for `db` without mutating any state or writing a receipt.
    async fn replay_terminal(&self, db: Db) -> Result<TerminalReplay> {
        let Some(view) = self.heads.head_view(db).await? else {
            return Ok(TerminalReplay::Gone);
        };
        match view.standing {
            Standing::Live { .. } => Ok(TerminalReplay::NoDecision),
            Standing::Ended(decision @ TerminalDecision::Sealed { evidence_digest, .. }) => {
                let evidence = self.read_verified_terminal_evidence(db, view.version, evidence_digest).await?;
                Ok(TerminalReplay::Sealed { decision, evidence })
            }
            Standing::Ended(decision @ TerminalDecision::Split { evidence_digest, .. }) => {
                let evidence = self.read_verified_terminal_evidence(db, view.version, evidence_digest).await?;
                Ok(TerminalReplay::Split { decision, evidence })
            }
            Standing::Ended(decision) => Ok(TerminalReplay::Ended(decision)),
        }
    }

    async fn read_verified_terminal_evidence(
        &self,
        db: Db,
        end_version: u64,
        expected_digest: [u8; 32],
    ) -> Result<rtdb_cell_registers::records::TerminalSealEvidenceRecord> {
        let evidence = self.records.read_terminal_evidence(&self.cell, db, end_version).await?;
        if evidence.digest() != expected_digest {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_SEAL, "The terminal decision's kept evidence does not match the head's digest"));
        }
        Ok(evidence)
    }

    /// Where a fork of `db` at its head is cut. A sealed database answers for as long as its forks are retained, which the fork judges.
    async fn fork_point(&self, db: Db) -> Result<Option<Version>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let Some(head) = self.heads.head_view(db).await? else { return Ok(None) };
        if let Standing::Ended(decision) = &head.standing && !reads_step::end_can_be_forked(ending(decision)) {
            return Err(over(db, decision));
        }
        Ok(Some(self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(head.version)).await?.version))
    }

    /// The cut `db` restores to as of `as_of_micros`, under the turn. A suspended database answers too, since a restore can
    /// name its suspension. An ended one has nothing to restore.
    async fn restore_time(
        &self,
        db: Db,
        as_of_micros: i64,
    ) -> Result<(u64, rtdb_value::coord::TerminalCut)> {
        let tenancy = self.residency.tenancy(db);
        let resolved = {
            let _turn = tenancy.lock_turn().await;
            match self.heads.basis_view(db).await?.ok_or_else(rtdb_log::no_head)?.standing {
                Standing::Ended(decision) => Err(over(db, &decision)),
                Standing::Live { .. } => self.heads.resolve_restore_time(db, as_of_micros).await,
            }
        };

        resolved
    }
}
