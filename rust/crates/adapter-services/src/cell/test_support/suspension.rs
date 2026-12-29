//! Successor and suspension fixtures over a [`HostedCell`], so a race test fences or narrows a database's writer
//! without naming the store's registers or the writer's seat grants.

use rtdb_cell::{seat::maintenance::DatabaseMaintenance, test_support::hosted_cell::HostedCell};
use rtdb_writer::{Narrowing, SeatGrant, WriterHandle};
use uuid::Uuid;

/// Node `node`'s writer of `database`, seated as the successor that retires every epoch through `retired_through`.
pub async fn successor(cell: &HostedCell, database: Uuid, node: u8, retired_through: u64) -> WriterHandle {
    cell.writer_with_grant(database, node, SeatGrant::Serving { retired_through }).await
}

/// Narrows an attached writer to exercise the grant check at its transport boundary.
pub async fn restrict_to_erasure(writer: DatabaseMaintenance<'_>) {
    writer.restrict(Narrowing::ToErasureOnly).await.unwrap();
}
