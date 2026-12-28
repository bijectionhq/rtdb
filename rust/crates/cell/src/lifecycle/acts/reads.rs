//! The lifecycle reads [`LifecycleActs`] answers on the holding node (Pass C §3.2): no receipt and no seal. The two reads
//! that follow a Restore whose reply was lost settle a pending restore first. A read that needs the folded head (restore
//! points) or a head this node may seal (a restore's time) runs under the turn.

#[path = "reads_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_w50_step;

use std::convert::Infallible;
use std::sync::Arc;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_effects::plan::drive;
use rtdb_store::register::Db;
use rtdb_storage_encoding::coord::{TerminalCut, Version};
use rtdb_value::error::{Anomaly, Result};

use super::LifecycleActs;
use super::replay_run::{self, Act, Heard, Told, Unheard};
use crate::lifecycle::dispatch_unavailable;
use super::verbs::over;
use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer, SealedView, TerminalReplay};
use rtdb_cell_registers::records::DatabaseEnd;
use rtdb_cell_registers::standing::{Service, Standing, TerminalDecision};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_w41_step;

use reads_step::{Ending, Trace};
use reads_w41_step::Course;


fn ending(decision: &TerminalDecision) -> Ending {
    match decision {
        TerminalDecision::Dropped { .. } => Ending::Dropped,
        TerminalDecision::Sealed { .. } => Ending::Sealed,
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
            LifecycleRead::ReplayRestore { db, retry_digest } => {
                LifecycleReadAnswer::Restore(self.replay_restore(db, retry_digest).await?.map(Box::new))
            }
            LifecycleRead::Head { db } | LifecycleRead::Basis { db } | LifecycleRead::Suspension { db }
            | LifecycleRead::RestorePoints { db } | LifecycleRead::ForkPoint { db }
            | LifecycleRead::ReplayTerminal { db } | LifecycleRead::LostErases { db } => self.read_database(db, &read).await?,
        })
    }

    async fn read_database(&self, db: Db, read: &LifecycleRead) -> Result<LifecycleReadAnswer> {
        Ok(match read {
            LifecycleRead::RestorePoints { .. } => LifecycleReadAnswer::RestorePoints(self.restore_points(db).await?),
            LifecycleRead::ForkPoint { .. } => LifecycleReadAnswer::ForkPoint(self.fork_point(db).await?),
            LifecycleRead::ReplayTerminal { .. } => LifecycleReadAnswer::Terminal(self.replay_terminal(db).await?),
            LifecycleRead::LostErases { .. } => LifecycleReadAnswer::LostErases(self.heads.lost_erases(db).await?),
            head => self.read_head(db, reads_w50_step::head(
                matches!(head, LifecycleRead::Basis { .. }), matches!(head, LifecycleRead::Suspension { .. }),
            )).await?,
        })
    }

    async fn read_head(&self, db: Db, head: reads_w50_step::Head) -> Result<LifecycleReadAnswer> {
        use reads_w50_step::Head;
        Ok(match head {
            Head::Current => LifecycleReadAnswer::Head(self.heads.head_view(db).await?),
            Head::Basis => LifecycleReadAnswer::Head(self.heads.basis_view(db).await?),
            Head::SettleSuspension => {
                self.settle_hidden_restore(db).await?;
                LifecycleReadAnswer::Suspension(self.sealed_view(db).await?)
            }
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
                Trace::Disposition => self.heads.birth_began(child).await?,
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
    ) -> Result<(u64, rtdb_storage_encoding::coord::TerminalCut)> {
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
