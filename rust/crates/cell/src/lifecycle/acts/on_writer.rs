//! The acts a database's own writer runs (Pass C §3.2, §3.3): a history-window or census-register edit, and the restore points read on the writer.
//!
//! Each runs under the database's single turn. A database this node serves runs the act on its serving writer and
//! stays served: the writer reports at commit. A parked one is seated for the act (the wake's seal and seat
//! report), and parked again through the park plan right after it, so the park's cover and exact report carry
//! whatever the act changed. A transient seat has no attached serving region.

use std::future::Future;
use std::time::Duration;

use rtdb_format::census::CensusRegister;
use rtdb_store::register::Db;
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};

use super::{LifecycleActs, SealOutcome, WriterSeat};
use crate::decide::Outcome;
use crate::lifecycle::restore_points::RestorePoints;
use crate::lifecycle::extension::{ExtensionPayload, ExtensionWriter, unsupported};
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

    /// Opens the admitted order before waking its database and runs it under the writer turn.
    pub(super) async fn execute_extension(&self, db: Db, payload: &ExtensionPayload) -> Result<LifecycleOutcome> {
        let (extension, seats) = self.extension.as_ref().ok_or_else(unsupported)?;
        let order = extension.open(payload)?;
        order.validate()?;
        if let Some(rebuilt) = order.rebuilds(db) {
            self.records.require_rebuildable(&self.cell, rebuilt).await?;
        }
        let answer = self.on_writer(db, |_| async move {
            order.execute(ExtensionWriter::seated(db, seats)?).await
        }).await?;
        Ok(LifecycleOutcome::Extension(answer))
    }

    /// The Rewind of `db` to `version` where this node serves it as a database of shards (SHARD-v2 R60 §4, S7): in place on home's
    /// line, under the database's turn, on its serving writer, which keeps its epoch; the receipt names the version, the undone
    /// interval with the owners that had a write in it, the cause, and the committed marker's home LSN. `None` where this node
    /// serves no writer of `db`, or its writer runs one shard: the rewind is then the cold restore of its log.
    pub(super) async fn rewind_served_shards(&self, db: Db, version: Version, retry_digest: [u8; 32], custody_edep: Option<u64>) -> Result<Option<LifecycleOutcome>> {
        let tenancy = self.residency.tenancy(db);
        let rewound = {
            let _turn = tenancy.lock_turn().await;
            match tenancy.held() {
                Some(_) => self.heads.restore_shards(db, version, retry_digest, custody_edep).await,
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
        let (receipt, marker_position) = crate::records::RestoreReceipt::from_in_place(scope, restored);
        LifecycleOutcome::Restored {
            database: db,
            writer_epoch,
            kept: None,
            marker_position,
            receipt: Some(Box::new(receipt)),
        }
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
