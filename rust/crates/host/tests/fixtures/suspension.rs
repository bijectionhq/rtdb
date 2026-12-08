//! Successor, suspension and erase-ledger fixtures over a [`PlacedCell`], so a protocol test drives a database's
//! writer seat and control records without naming the store's registers, the writer's seat grants or the
//! fold's ledger.

use rtdb_value::coord::TerminalCut;

use rtdb_cell::{
    database_handle::maintenance::DatabaseMaintenance,
    records::{Resume, ScopeRef, Suspension, SuspensionRecord},
    registers::Registers,
};
use rtdb_fold_persisted::ledger::erase_ledger::{self, Entry};
use rtdb_store::{
    PutOutcome,
    register::{Cell, Db},
};
use rtdb_writer::{Narrowing, SeatGrant, WriterAdmission, WriterHandle};
use uuid::Uuid;

use super::placed_cell::PlacedCell;

/// Node `node`'s writer of `database`, seated as the successor that retires every epoch through `retired_through`.
pub async fn successor(cell: &PlacedCell, database: Uuid, node: u8, retired_through: u64) -> WriterHandle {
    cell.writer_with_grant(database, node, SeatGrant::Serving { retired_through }).await
}

/// Node `node`'s writer of `database`, seated suspended at writer epoch 1 behind a fence at log position `fence`.
pub async fn suspended(cell: &PlacedCell, database: Uuid, node: u8, fence: u64) -> WriterHandle {
    let admission = WriterAdmission::Suspended {
        scope: rtdb_writer::ScopeRef { database_id: Db(database), writer_epoch: 1 },
        fence: Some(TerminalCut { position: fence, time_micros: None }),
        retired_through: 0,
    };
    cell.writer_with_grant(database, node, SeatGrant::from_admission(admission)).await
}

/// Records `database`'s writer epoch `epoch` as suspending in the cell's control records, then narrows the
/// writer to erasure only, as the cell's suspend does.
pub async fn suspend(registers: &Registers, writer: DatabaseMaintenance<'_>, database: Uuid, epoch: u64) {
    let suspending = SuspensionRecord::Suspending {
        scope: ScopeRef { database_id: Db(database), writer_epoch: epoch }, retry_key: vec![1; 16], retired_through: 0,
    };
    record(registers, database, &suspending).await;
    writer.restrict(Narrowing::ToErasureOnly).await.unwrap();
}

/// Records `database`'s writer epoch `epoch` as resumed by `successor_epoch` in the cell's control records, then
/// narrows the retired writer to erasure only.
pub async fn resume(registers: &Registers, writer: DatabaseMaintenance<'_>, database: Uuid, epoch: u64, successor_epoch: u64) {
    let cut = TerminalCut { position: 0, time_micros: None };
    let suspension = Suspension {
        scope: ScopeRef { database_id: Db(database), writer_epoch: epoch }, retry_key: vec![1; 16],
        fence: cut, fence_head_version: epoch, frame_digest: None, sealed: None,
    };
    let resumed = SuspensionRecord::Resumed {
        resume: Resume { suspension, retry_key: vec![2; 16], resumed: cut, sealed: None },
        successor_epoch, retired_through: epoch,
    };
    record(registers, database, &resumed).await;
    writer.restrict(Narrowing::ToErasureOnly).await.unwrap();
}

async fn record(registers: &Registers, database: Uuid, record: &SuspensionRecord) {
    let written = registers.control_records().put_suspension(&Cell::new("cell"), Db(database), None, record).await.unwrap();
    assert!(matches!(written, PutOutcome::Applied(_)), "the suspension record applies over an empty register");
}

/// The erase ledger's entry for the erase `database` committed at log position `position`, in `domain`.
pub async fn erase_ledger_entry(cell: &PlacedCell, domain: &str, database: Uuid, position: u64) -> Entry {
    erase_ledger::entry(cell.storage().units(), domain, database, position).await.unwrap()
}
