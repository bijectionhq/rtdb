//! Successor, suspension and erase-ledger fixtures over a [`HostedCell`], so a protocol test drives a database's
//! writer seat and control records without naming the store's registers, the writer's seat grants or the
//! fold's ledger.

use rtdb_storage_encoding::coord::{Lsn, SuspensionFence, Version};

use rtdb_cell::seat::maintenance::DatabaseMaintenance;
use rtdb_erase_ledger::erase_ledger::{self, Entry};
use rtdb_store::register::Db;
use rtdb_writer::{Narrowing, SeatGrant, WriterAdmission, WriterHandle};
use uuid::Uuid;

use super::hosted_cell::HostedCell;

/// Node `node`'s writer of `database`, seated as the successor that retires every epoch through `retired_through`.
pub async fn successor(cell: &HostedCell, database: Uuid, node: u8, retired_through: u64) -> WriterHandle {
    cell.writer_with_grant(database, node, SeatGrant::Serving { retired_through }).await
}

/// Node `node`'s writer of `database`, seated suspended behind a fence at log position `fence`, which its last writer committed.
pub async fn suspended(cell: &HostedCell, database: Uuid, node: u8, fence: u64) -> WriterHandle {
    let writer_epoch = cell.logs().standing(database).await.unwrap().value.last_epoch();
    let admission = WriterAdmission::Suspended {
        scope: rtdb_store::register::ScopeRef { database_id: Db(database), writer_epoch },
        fence: Some(SuspensionFence { at: Lsn(fence), version: Version(fence), time_micros: None }),
        retired_through: 0,
    };
    cell.writer_with_grant(database, node, SeatGrant::from_admission(admission)).await
}

/// Narrows an attached writer to exercise the grant check at its transport boundary.
pub async fn restrict_to_erasure(writer: DatabaseMaintenance<'_>) {
    writer.restrict(Narrowing::ToErasureOnly).await.unwrap();
}

/// The erase ledger's entry for the erase `database` committed at log position `position`, in `domain`.
pub async fn erase_ledger_entry(cell: &HostedCell, domain: &str, database: Uuid, position: u64) -> Entry {
    erase_ledger::entry(cell.storage().units(), domain, database, position).await.unwrap()
}
