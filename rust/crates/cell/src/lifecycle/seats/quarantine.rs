//! Reads the log of a quarantined database back to its end, so that an operator can accept the history that it holds.

use rtdb_log::{MutationError, StorageRefusal, no_head};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};

use super::Seats;
use crate::lifecycle::OwnWrite;
use crate::observed::LogPlace;
use rtdb_cell_registers::{records::QuarantineEvidenceRecord, standing::{Quarantine, Standing}};

#[path = "quarantine_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quarantine_step;
use quarantine_step::{Bound, bound};

impl Seats {
    /// The last position of `db`, which is quarantined over `incident`, once its whole log was read back without a fault.
    ///
    /// The log is taken over first, so the writer that met the fault commits nothing any more and the answer stays the end. The
    /// writer that took it is dropped without a seat, and the wake after the quarantine clears opens another one.
    pub async fn verify_quarantine_bound(&self, db: Db, incident: &QuarantineEvidenceRecord) -> Result<u64> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let marked = match &observed.standing {
            Standing::Live { quarantine: Some(Quarantine { evidence_digest, .. }), .. } => Some(*evidence_digest == incident.digest()),
            Standing::Live { quarantine: None, .. } | Standing::Ended(_) => None,
        };
        let open = matches!(observed.log, LogPlace::Writing(_) | LogPlace::Returning);
        match bound(incident.database == db, marked == Some(true), observed.is_parked(), open) {
            Bound::Refused => return Err(Anomaly::from_code(rtdb_cell_registers::errors::QUARANTINE_EVIDENCE, "The incident is not the one that the database is quarantined over")),
            Bound::Unreadable => return Err(outside_bound(db, "this pool does not have its log")),
            Bound::Take => {
                self.databases.opener().admit_write().await?;
                super::take_log(&self.own, &observed).ours().await.map_err(MutationError::anomaly)?;
            }
            Bound::Read => {}
        }
        let id = DatabaseId::from(db.0);
        let through = self.own.log.tip(id).await.map_err(StorageRefusal::anomaly)?;
        let applied = self.databases.opener().latest_reader(db.0).await?.applied_frontier().await?;
        quarantine_step::verified_bound_step(applied.cut.basis.position(), through.0)
            .ok_or_else(|| outside_bound(db, "its log was not read to the end"))
    }
}

fn outside_bound(db: Db, why: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::QUARANTINE_OUTSIDE_BOUND, format!("The history of {db} cannot be accepted: {why}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_store::register::{Cell, NodeId, Pool};
    use uuid::Uuid;

    use super::*;
    use super::super::{SeatsParts, loss::tests::acknowledge, movement::tests::TestDatabases};
    use crate::{maintenance::due_store::DueStore, residency::Residency, test_support::hosted_cell::HostedCell};

    #[tokio::test]
    async fn the_bound_of_a_quarantined_database_is_the_end_of_the_log_that_its_writer_lost() {
        let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
        let db = Db(Uuid::from_u128(0x70a));
        cell.create(db.0).await;
        let writer = cell.writer(db.0, 1).await;
        acknowledge(&writer).await;
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"), pool: Pool::new("pool"), node: NodeId::new("node-2"), me: [2; 32],
            own: cell.logs().observer_pool(), databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(), residency: Arc::new(Residency::new(8, 4)),
        });
        let incident = |epoch| QuarantineEvidenceRecord { database: db, writer_epoch: epoch, fault: "rtdb/log-corrupted".into() };
        let standing = Standing::Live {
            service: Default::default(), quarantine: Some(Quarantine { evidence_digest: incident(1).digest(), verified_through: None }),
            retired_move: None, unbound: false,
        };
        seats.records.create_standing(&seats.cell, db, &standing).await.unwrap().applied().unwrap();

        let refused = seats.verify_quarantine_bound(db, &incident(2)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_registers::errors::QUARANTINE_EVIDENCE);
        let end = seats.own.log.tip(DatabaseId::from(db.0)).await.unwrap().0;
        assert!(end > 0);
        assert_eq!(seats.verify_quarantine_bound(db, &incident(1)).await.unwrap(), end);
        assert_eq!(seats.verify_quarantine_bound(db, &incident(1)).await.unwrap(), end, "a repeated Clear reads the same end");
        assert!(writer.flush_now(None).await.is_err(), "the writer that met the fault lost the log");
    }
}
