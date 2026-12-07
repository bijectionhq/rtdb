use std::sync::Arc;

use rtdb_store::hold::StoreWatchReceiver;
use {
    rtdb_budget::memory::MemoryReservation,
    rtdb_log::selection::At,
    rtdb_store::{hold::{StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest}, read::KeyRange, writer::StoreWriterClaim},
    rtdb_value::{error::Result, position::WireBasis as Basis},
};

use super::DatabaseHandle;
use super::{history::StoreReadTurn, timed_store::{TimedStoreReceipt, TimedStoreRequest}};

impl DatabaseHandle {
    pub async fn admits_timed_append(&self) -> bool {
        self.writes.supports_timed_store_append().await.unwrap_or(false)
    }

    pub async fn append_timed_store(&self, request: TimedStoreRequest) -> Result<TimedStoreReceipt> {
        request.append(&self.writes).await
    }

    pub async fn store_version_hold(&self, reader: [u8; 32], request: StoreVersionHoldRequest) -> Result<StoreVersionHoldReply> {
        self.writes.store_version_hold(reader, request).await
    }

    pub async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>,
        writer: StoreWriterClaim, memory: Arc<MemoryReservation>,
    ) -> Result<()> {
        self.writes.publish_store_purge_floor(since, keep_from, retention_micros, reads, Some(writer), memory).await
    }

    pub async fn require_store_basis_retained(&self, basis: Basis) -> Result<()> {
        self.writes.require_store_basis_retained(basis).await
    }

    pub async fn check_local_store_basis(&self, basis: Basis, ranges: &[KeyRange], turn: Option<&StoreReadTurn>) -> Result<()> {
        self.writes.check_local_store_basis(basis, ranges, turn.map(StoreReadTurn::writer)).await
    }

    pub async fn enter_local_store_read(&self, at: At) -> Result<StoreReadTurn> {
        self.writes.enter_local_store_read(at).await.map(StoreReadTurn::from_writer)
    }

    pub async fn enter_local_store_watch(&self, after: Basis) -> Result<StoreReadTurn> {
        self.writes.enter_local_store_watch(after).await.map(StoreReadTurn::from_writer)
    }

    pub async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        self.writes.enter_held_store_read(at, retention_window, reader, hold, receiver).await.map(StoreReadTurn::from_writer)
    }

    pub async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        self.writes.enter_held_store_watch(after, reader, hold, receiver).await.map(StoreReadTurn::from_writer)
    }
}
