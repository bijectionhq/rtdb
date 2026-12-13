//! Cell authority over one placed writer and the tasks it supervises.

pub mod maintenance;

use std::{num::NonZeroU64, sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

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
    issuer_epoch_checked: AtomicU64,
}

impl Seat {
    pub fn new(writes: WriterHandle) -> Self {
        let writes = Arc::new(writes);
        let handle = Arc::new(DatabaseHandle::open(Arc::clone(&writes)));
        Self { handle, writes, issuer_epoch_checked: AtomicU64::new(0) }
    }

    pub fn handle(&self) -> &Arc<DatabaseHandle> { &self.handle }

    pub(crate) fn writer(&self) -> &WriterHandle { &self.writes }

    pub(crate) fn issuer_epoch_checked(&self, epoch: NonZeroU64) -> bool {
        self.issuer_epoch_checked.load(Ordering::Relaxed) == epoch.get()
    }

    pub(crate) fn mark_issuer_epoch_checked(&self, epoch: NonZeroU64) {
        self.issuer_epoch_checked.fetch_max(epoch.get(), Ordering::Relaxed);
    }

    /// Asks the installed writer for a checkpointed Beacon for an admitted owner read.
    pub async fn advance_idle_owner_time(
        &self, after: rtdb_value::coord::Version, through: rtdb_value::coord::Version,
    ) -> Result<Option<rtdb_value::coord::Version>> {
        self.writes.advance_idle_owner_time(after, through).await
    }

    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    pub async fn shutdown(&self) -> Result<()> {
        self.handle.stop_tasks();
        self.writes.shutdown().await
    }

    pub(crate) async fn fence_for_move(&self) -> Result<logkeeper_contract::Lsn> {
        self.handle.stop_tasks();
        self.writes.fence_for_move().await
    }

    pub(crate) fn bind_maintenance(&self) -> Result<CancellationToken> {
        if !matches!(self.writes.status().role, Role::Writer(_)) {
            return Err(no_writer());
        }
        let cancellation = CancellationToken::new();
        self.handle.bind_jobs(cancellation.clone());
        Ok(cancellation)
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
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_value::timestamp::Timestamp;

    #[tokio::test]
    async fn a_scratch_database_refuses_maintenance_admission() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(1);
        cell.create(db).await;
        let seat = Seat::new(cell.reader(db).await);
        assert_eq!(seat.bind_maintenance().unwrap_err().code.name, "rtdb/no-writer");
    }

    #[tokio::test]
    async fn dropping_the_last_handle_cancels_the_seats_bound_tasks() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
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
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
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
