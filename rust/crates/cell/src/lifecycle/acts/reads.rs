//! The lifecycle reads [`LifecycleActs`] answers on the holding node (Pass C §3.2): no receipt and no seal. The two reads
//! that follow a Restore whose reply was lost settle a pending restore first. A read that needs the folded head (restore
//! points) or a head this node may seal (a restore's time) runs under the turn.

use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};

use super::LifecycleActs;
use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer, TerminalReplay};
use rtdb_cell_records::standing::{Standing, TerminalDecision};

impl LifecycleActs {
    /// Answers one [`LifecycleRead`] dispatched by the control process's `LifecycleDesk`.
    pub async fn read(&self, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        Ok(match read {
            LifecycleRead::Head { db } => LifecycleReadAnswer::Head(self.heads.head_view(db).await?),
            LifecycleRead::Basis { db } => LifecycleReadAnswer::Head(self.heads.basis_view(db).await?),
            LifecycleRead::RestorePoints { db } => LifecycleReadAnswer::RestorePoints(self.restore_points(db).await?),
            LifecycleRead::ForkBirth { child, log_cut } => {
                let birth = self.heads.fork_birth(child).await;
                if !matches!(birth, Ok(Some(_))) && self.heads.fork_id_spent(child).await? {
                    return Err(super::birth::fork_id_spent(child));
                }
                let birth = birth?;
                if birth.is_some() && let Some((parent, cut, seal)) = log_cut {
                    self.heads.verify_fork_log_cut(parent, cut, &seal).await?;
                }
                LifecycleReadAnswer::ForkBirth(birth)
            }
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
            LifecycleRead::ReplayTerminal { db } => LifecycleReadAnswer::Terminal(self.replay_terminal(db).await?),
            LifecycleRead::ReplayRestore { db, retry_digest } => {
                LifecycleReadAnswer::Restore(self.replay_restore(db, retry_digest).await?.map(Box::new))
            }
            LifecycleRead::Suspension { db } => {
                self.settle_hidden_restore(db).await?;
                LifecycleReadAnswer::Head(self.heads.head_view(db).await?)
            }
            LifecycleRead::LostErases { db } => LifecycleReadAnswer::LostErases(self.heads.lost_erases(db).await?),
        })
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
    ) -> Result<rtdb_cell_records::records::TerminalSealEvidenceRecord> {
        let evidence = self.records.read_terminal_evidence(&self.cell, db, end_version).await?;
        if evidence.digest() != expected_digest {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_SEAL, "The terminal decision's kept evidence does not match the head's digest"));
        }
        Ok(evidence)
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
                Standing::Ended(_) => Err(Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))),
                Standing::Live { .. } => self.heads.resolve_restore_time(db, as_of_micros).await,
            }
        };

        resolved
    }
}
