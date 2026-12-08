//! The lifecycle reads [`LifecycleActs`] answers on the holding node (Pass C §3.2): no receipt, no seal; a read
//! that needs the folded head (restore points) or a head this node may seal (a restore's time) runs under the turn.

use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use super::LifecycleActs;
use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer};
use crate::standing::{Service, Standing};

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
        })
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
