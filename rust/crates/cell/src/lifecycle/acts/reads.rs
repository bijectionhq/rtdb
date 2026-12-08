//! The lifecycle reads [`LifecycleActs`] answers on the holding node (Pass C §3.2): no receipt, no seal; a read
//! that needs the folded head (restore points) or a head this node may seal (a restore's time) runs under the turn.

use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use super::LifecycleActs;
use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer, TerminalReplay};
use crate::lifecycle::pool_heads::TERMINAL_EVIDENCE_UNSETTLED;
use crate::records::ControlFamily;
use crate::standing::{Service, Standing, TerminalDecision};

impl LifecycleActs {
    /// Answers one [`LifecycleRead`] dispatched by the control process's `LifecycleDesk`.
    pub async fn read(&self, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        Ok(match read {
            LifecycleRead::Head { db } => LifecycleReadAnswer::Head(self.heads.head_view(db).await?),
            LifecycleRead::RestorePoints { db } => LifecycleReadAnswer::RestorePoints(self.restore_points(db).await?),
            LifecycleRead::ForkBirth { child } => LifecycleReadAnswer::ForkBirth(self.heads.fork_birth(child).await?),
            LifecycleRead::ForkTime => {
                let (lo_micros, hi_micros) = self.heads.fork_time().await?;
                LifecycleReadAnswer::ForkTime { lo_micros, hi_micros }
            }
            LifecycleRead::RestoreTime { db, as_of_micros } => {
                let (writer_epoch, cut) = self.restore_time(db, as_of_micros).await?;
                LifecycleReadAnswer::RestoreTime { writer_epoch, cut }
            }
            LifecycleRead::ReplayTerminal { db } => LifecycleReadAnswer::Terminal(self.replay_terminal(db).await?),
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
                let evidence = self.read_verified_terminal_evidence(db, evidence_digest).await?;
                Ok(TerminalReplay::Sealed { decision, evidence })
            }
            Standing::Ended(decision @ TerminalDecision::Split { evidence_digest, .. }) => {
                let evidence = self.read_verified_terminal_evidence(db, evidence_digest).await?;
                Ok(TerminalReplay::Split { decision, evidence })
            }
            Standing::Ended(decision) => Ok(TerminalReplay::Ended(decision)),
        }
    }

    async fn read_verified_terminal_evidence(
        &self,
        db: Db,
        expected_digest: [u8; 32],
    ) -> Result<crate::records::TerminalSealEvidenceRecord> {
        let key = ControlFamily::TerminalSealEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
        let evidence = self
            .records
            .terminal_evidence()
            .read(&key)
            .await?
            .map(|tagged| tagged.value)
            .ok_or_else(|| {
                Anomaly::new(
                    AnomalyCategory::Unavailable,
                    TERMINAL_EVIDENCE_UNSETTLED,
                    "The terminal decision's evidence is not readable yet; retry",
                )
            })?;
        if evidence.digest() != expected_digest {
            return Err(Anomaly::fault(
                "rtdb/terminal-seal",
                "The terminal decision's kept evidence does not match the head's digest",
            ));
        }
        Ok(evidence)
    }

    /// The cut `db` restores to as of `as_of_micros`, under the turn: a suspended database restores nothing, and
    /// an ended one has nothing to restore.
    async fn restore_time(
        &self,
        db: Db,
        as_of_micros: i64,
    ) -> Result<(u64, rtdb_store::directory::registers::terminal::TerminalCut)> {
        let tenancy = self.residency.tenancy(db);
        let resolved = {
            let _turn = tenancy.lock_turn().await;
            let (_, _, standing) = self.heads.read_standing(db).await?;
            match standing {
                Standing::Ended(_) => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/standing-state", format!("{db} has ended"))),
                Standing::Live { service: Service::Suspending { .. } | Service::Suspended { .. }, .. } => Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    rtdb_value::error::SUSPENDED,
                    format!("{db} is suspended; it restores nothing until it resumes"),
                )),
                Standing::Live { .. } => self.heads.resolve_restore_time(db, as_of_micros).await,
            }
        };
        self.residency.prune_if_released(db);
        resolved
    }
}
