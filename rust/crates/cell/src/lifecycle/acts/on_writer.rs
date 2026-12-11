//! The acts a database's own writer runs (Pass C §3.2, §3.3): a history-window or census-register edit, a source
//! binding and its removal, and the restore points read on the writer.
//!
//! Each runs under the database's single turn. A database this node serves runs the act on its serving writer and
//! stays served: the writer reports at commit. A parked one is seated for the act (the wake's seal and seat
//! report), and parked again through the park plan right after it, so the park's cover and exact report carry
//! whatever the act changed, such as the watch of a source bound while parked. A transient seat runs no serving
//! region, so no source supervisor runs while the park's cover is written.

use std::future::Future;
use std::time::Duration;

use rtdb_format::census::CensusRegister;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};

use super::{BindSource, LifecycleActs, SealOutcome, WriterSeat};
use crate::decide::Outcome;
use crate::lifecycle::restore_points::RestorePoints;
use crate::lifecycle::shard_topology::ShardSplit;
use crate::lifecycle::seats::SeatKind;
use crate::records::LifecycleOutcome;
use crate::residency::Tenancy;
use crate::standing::Standing;

/// Why an act on the writer did not run here: the wake answered something other than this node's writer.
fn not_writing_here(db: Db, outcome: Outcome) -> Anomaly {
    match outcome {
        Outcome::Redirect { .. } => Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer acts on it")),
        Outcome::Elsewhere { pool } => Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db} lives in pool {pool}; a node of that pool acts on it")),
        Outcome::Gone => {
            Anomaly::from_code(crate::errors::STANDING_STATE, format!("{db} has ended"))
        }
        Outcome::Done | Outcome::Created { .. } | Outcome::Writing { .. } => {
            Anomaly::from_code(crate::errors::WAKE_ANSWER, format!("{db}: a wake answered no writer and no route"))
        }
    }
}

impl LifecycleActs {
    /// An admitted history-window edit: pass B's `Record::HistoryWindow` appended on the writer.
    pub async fn edit_history_window(&self, db: Db, window: Duration) -> Result<LifecycleOutcome> {
        self.on_writer(db, |_| self.heads.append_history_window(db, window)).await?;
        Ok(LifecycleOutcome::HistoryWindowEdited { database: db, window_secs: window.as_secs() })
    }

    /// An admitted census-register edit, on the writer.
    pub async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<LifecycleOutcome> {
        self.on_writer(db, |_| self.heads.edit_census_register(db, declaration)).await?;
        Ok(LifecycleOutcome::CensusRegisterEdited { database: db })
    }

    /// An admitted operator split (SHARD-v2 R4), on the writer: the `Place` that gives the receiver its ranges and seats its
    /// writer. Repeated by the desk's due-driven retry, it answers the `Place` it made.
    pub async fn split_shards(&self, db: Db, split: ShardSplit) -> Result<LifecycleOutcome> {
        let receiver = split.receiver;
        let (place, epoch) = self.on_writer(db, |_| self.heads.split_shards(db, &split)).await?;
        Ok(LifecycleOutcome::ShardSplit { database: db, receiver, place, epoch })
    }

    /// An admitted operator merge, on the writer: the shard's places go back to home by one `Place`.
    pub async fn merge_shard(&self, db: Db, shard: u32) -> Result<LifecycleOutcome> {
        let place = self.on_writer(db, |_| self.heads.merge_shard(db, shard)).await?;
        Ok(LifecycleOutcome::ShardMerged { database: db, shard, place })
    }

    /// An admitted declared loss of the owner `shard` of `db` while home survives (SHARD-v2 R60 §2, S4), on home's writer: the
    /// lost shard database's head is sealed `End{Lost{successor}}`, and the whole database restores in place to the loss's cut. Its
    /// outcome is a restore's, whose receipt names the cut, the undone interval with the owners that had a write in it, and every
    /// cause (S7). The writer keeps its epoch, so the scopes before and after are the same. Repeated by the desk's due-driven retry,
    /// it finishes a procedure a failure left standing.
    pub async fn declare_owner_lost(&self, db: Db, shard: u32, successor: Db, evidence: crate::decide::LossEvidence) -> Result<LifecycleOutcome> {
        let (writer_epoch, restored) = self.on_writer(db, |_| self.heads.declare_owner_lost(db, shard, successor, &evidence)).await?;
        Ok(self.restored_in_place(db, writer_epoch, restored))
    }

    /// The Rewind of `db` to `version` where this node serves it as a database of shards (SHARD-v2 R60 §4, S7): in place on home's
    /// line, under the database's turn, on its serving writer, which keeps its epoch; the receipt names the version, the undone
    /// interval with the owners that had a write in it, the cause, and the committed marker's home LSN. `None` where this node
    /// serves no writer of `db`, or its writer runs one shard: the rewind is then the cold restore of its log.
    pub(super) async fn rewind_served_shards(&self, db: Db, version: u64) -> Result<Option<LifecycleOutcome>> {
        let tenancy = self.residency.tenancy(db);
        let rewound = {
            let _turn = tenancy.lock_turn().await;
            match tenancy.held() {
                Some(_) => self.heads.restore_shards(db, version).await,
                None => Ok(None),
            }
        };
        self.residency.prune_if_released(db);
        Ok(rewound?.map(|(writer_epoch, restored)| self.restored_in_place(db, writer_epoch, restored)))
    }

    /// The outcome of a restore in place of a database of shards (SHARD-v2 R60 §4, S7): the scopes before and after are the writer's
    /// one epoch; the cut, the undone interval and the causes on the version line, and the committed marker's home LSN beside them.
    fn restored_in_place(&self, db: Db, writer_epoch: u64, restored: rtdb_shard::RestoredShards) -> LifecycleOutcome {
        let scope = crate::records::ServingScope {
            r#ref: crate::records::ScopeRef { database_id: db, writer_epoch },
            pool: self.pool.clone(),
            cell: self.cell.clone(),
        };
        let receipt = crate::records::RestoreReceipt {
            predecessor: scope.clone(),
            successor: scope,
            restored: None,
            cut: restored.cut.map(|(cut, time)| crate::records::LossCut { version: cut.0, time_micros: Some(time.0) }),
            undone: restored.undone.map(|(after, through, owners)| crate::records::UndoneInterval { after: after.0, through: through.0, owners }),
            cause: restored.causes,
            marker_home_lsn: restored.marker.map(|marker| rtdb_value::coord::Lsn(marker.0)),
            certificate: restored.certificate,
        };
        LifecycleOutcome::Restored {
            database: db,
            writer_epoch,
            kept: None,
            marker_position: restored.marker.map_or(restored.restored.at, |marker| marker.0),
            receipt: Some(Box::new(receipt)),
        }
    }

    /// Binds `db`'s external source: the writer's own `BindSource`, answering the position that bound it.
    pub async fn bind_source(&self, db: Db, bind: BindSource) -> Result<LifecycleOutcome> {
        let bound_at = self.on_writer(db, |seat| self.heads.bind_source(db, bind, seat)).await?;
        Ok(LifecycleOutcome::SourceBound { database: db, bound_at })
    }

    /// Stops `db`'s external source: the writer's own `UnbindSource`.
    pub async fn unbind_source(&self, db: Db, retry_key: Vec<u8>) -> Result<LifecycleOutcome> {
        self.on_writer(db, |_| self.heads.unbind_source(db, retry_key)).await?;
        Ok(LifecycleOutcome::SourceUnbound { database: db })
    }

    /// `db`'s readable floor and restorable range: the range needs the folded head and its batch times, which
    /// only an open database reads, so a parked one is seated to answer.
    pub async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        self.on_writer(db, |_| self.heads.restore_points(db)).await
    }

    /// Runs `act` on `db`'s writer under the turn, seating a parked database for it and parking it again after.
    async fn on_writer<T, F, Fut>(&self, db: Db, act: F) -> Result<T>
    where
        F: FnOnce(WriterSeat) -> Fut + Send,
        Fut: Future<Output = Result<T>> + Send,
        T: Send,
    {
        let tenancy = self.residency.tenancy(db);
        let acted = {
            let _turn = tenancy.lock_turn().await;
            self.on_writer_locked(db, &tenancy, act).await
        };
        self.residency.prune_if_released(db);
        acted
    }

    pub(super) async fn on_writer_locked<T, F, Fut>(&self, db: Db, tenancy: &Tenancy, act: F) -> Result<T>
    where
        F: FnOnce(WriterSeat) -> Fut + Send,
        Fut: Future<Output = Result<T>> + Send,
        T: Send,
    {
        if tenancy.held().is_some() {
            return act(WriterSeat::Serving).await;
        }
        let (_, _, standing) = self.heads.read_standing(db).await?;
        if let Standing::Ended(_) = standing {
            return Err(not_writing_here(db, Outcome::Gone));
        }
        let _permit = self.residency.admit_wake(db)?;
        match self.wake_locked(db, tenancy, false, SeatKind::Serving, None).await? {
            Outcome::Writing { .. } => {}
            other => return Err(not_writing_here(db, other)),
        }
        let acted = act(WriterSeat::Transient).await;
        let parked = self.park_locked(db, tenancy).await;
        let value = acted?;
        match parked? {
            SealOutcome::Sealed { .. } => Ok(value),
            SealOutcome::Equivocated(_) => Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("{db}'s writer equivocated while parking after an act on it; database quarantined"))),
        }
    }
}
