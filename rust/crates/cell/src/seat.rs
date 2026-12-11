//! Cell authority over one placed writer and the tasks it supervises.

pub mod maintenance;

use std::{sync::Arc, time::Duration};

use rtdb_maintenance::jobs::{JobDispatcher, JobPacing};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{Role, WriterHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_database::DatabaseHandle;
use self::maintenance::DatabaseMaintenance;

/// A placed writer's supervision and administrative operations.
pub struct Seat {
    handle: Arc<DatabaseHandle>,
    writes: Arc<WriterHandle>,
}

impl Seat {
    pub fn new(writes: WriterHandle) -> Self {
        let writes = Arc::new(writes);
        let handle = Arc::new(DatabaseHandle::open(Arc::clone(&writes)));
        Self { handle, writes }
    }

    pub fn handle(&self) -> &Arc<DatabaseHandle> { &self.handle }

    pub(crate) fn writer(&self) -> &WriterHandle { &self.writes }

    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    pub async fn shutdown(&self) -> Result<()> {
        self.handle.stop_tasks();
        self.writes.shutdown().await
    }

    pub(crate) async fn fence_for_move(&self) -> Result<logkeeper_contract::Lsn> {
        self.handle.stop_tasks();
        self.writes.fence_for_move().await
    }

    /// Plans and dispatches this writer's jobs now, then on each notification of `demand`, paced by `pacing`
    /// (`JobDispatcher::run`), until the writer shuts down or parks. A later call replaces the running loop.
    pub async fn run_jobs(&self, dispatcher: Arc<JobDispatcher>, pacing: JobPacing, demand: Arc<tokio::sync::Notify>) -> Result<()> {
        if !matches!(self.writes.status().role, Role::Writer(_)) {
            return Err(no_writer());
        }
        let cancellation = CancellationToken::new();
        let (writes, db_id, token) = (Arc::clone(&self.writes), Uuid::from_bytes(self.handle.database_id()), cancellation.clone());
        tokio::spawn(async move { dispatcher.run(db_id, writes.as_ref(), pacing, &demand, token).await });
        self.handle.bind_jobs(cancellation);
        Ok(())
    }

    pub(crate) async fn park_cold(&self) -> Result<rtdb_writer::ColdParked> {
        self.handle.stop_tasks();
        self.writes.park_cold().await
    }

}

fn no_writer() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::NO_WRITER, "This node has no active writer epoch")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::placed_cell::PlacedCell;
    use rtdb_value::timestamp::Timestamp;

    #[tokio::test]
    async fn dropping_the_last_handle_cancels_the_seats_bound_tasks() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(1);
        cell.create(db).await;
        let seat = Seat::new(cell.writer(db, 1).await);
        let serving = Arc::clone(seat.handle());
        let jobs = CancellationToken::new();
        serving.bind_jobs(jobs.clone());

        drop(seat);
        assert!(!jobs.is_cancelled());
        drop(serving);
        assert!(jobs.is_cancelled());
    }

    #[tokio::test]
    async fn parking_the_seat_cancels_bound_tasks_before_awaiting_the_writer() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(1);
        cell.create(db).await;
        let seat = Seat::new(cell.writer(db, 1).await);
        let jobs = CancellationToken::new();
        seat.handle().bind_jobs(jobs.clone());

        let mut park = std::pin::pin!(seat.park_cold());
        let first = futures::poll!(park.as_mut());
        assert!(jobs.is_cancelled());
        match first {
            std::task::Poll::Ready(result) => { result.unwrap(); }
            std::task::Poll::Pending => { park.await.unwrap(); }
        }
    }
}
