//! Cell authority over one placed writer and the tasks it supervises.

#[path = "seat_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_step;
use seat_step as step;

pub mod maintenance;

use std::{sync::Arc, time::Duration};

use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{
    Role, WriterHandle,
    runtime::{BaseCapabilities, RuntimeBundle, RuntimeSlot},
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_database::DatabaseHandle;
use self::maintenance::DatabaseMaintenance;

/// What a seat is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeatKind {
    /// An ordinary serving seat.
    Serving,
    /// A transient erase-only seat, for one ordered erase while suspended (Amendment 8).
    Erasure,
}

/// A placed writer's supervision and administrative operations.
pub struct Seat {
    handle: Arc<DatabaseHandle>,
    writes: Arc<WriterHandle>,
    runtime: Mutex<RuntimeSlot>,
    pub(crate) planning: rtdb_maintenance::jobs::PlanningTurns,
}

impl Seat {
    pub fn new(writes: WriterHandle) -> Self {
        let writes = Arc::new(writes);
        let runtime = Mutex::default();
        let handle = Arc::new(DatabaseHandle::open(Arc::clone(&writes)));
        Self { handle, writes, runtime, planning: Default::default() }
    }

    pub fn handle(&self) -> &Arc<DatabaseHandle> { &self.handle }

    pub(crate) fn writer(&self) -> &WriterHandle { &self.writes }

    pub(crate) async fn runtime(&self) -> Result<RuntimeBundle> {
        let mut runtime = self.runtime.lock().await;
        let base = BaseCapabilities::authenticated(self.writes.clone()).await?;
        runtime.open(base)
    }

    /// Asks the installed writer for a checkpointed Beacon for an admitted owner read.
    pub async fn advance_idle_owner_time(
        &self, after: rtdb_storage_encoding::coord::Version, through: rtdb_storage_encoding::coord::Version,
    ) -> Result<Option<rtdb_writer::writer::IdleMark>> {
        self.writes.advance_idle_owner_time(after, through).await
    }

    /// Advances keeper-witnessed `witnessed_lo` for a quiet database whose bounded receipts reached `horizon`.
    pub async fn advance_receipt_witness(
        &self, horizon: rtdb_value::timestamp::Timestamp,
    ) -> Result<rtdb_writer::writer::ReceiptWitness> {
        self.writes.advance_receipt_witness(horizon).await
    }

    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    fn apply_jobs(&self, action: step::Jobs) {
        if step::must_stop(action) { self.handle.stop_tasks(); }
    }

    async fn close(&self, (jobs, operation): (step::Jobs, step::Close)) -> Result<()> {
        self.apply_jobs(jobs);
        match operation {
            step::Close::Shutdown => self.writes.shutdown().await,
            step::Close::End => self.writes.end().await,
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.close(step::shutdown()).await
    }

    /// Shuts the writer down and drops its database from memory ([`rtdb_writer::WriterHandle::end`]).
    pub(crate) async fn end(&self) -> Result<()> {
        self.close(step::end()).await
    }

    /// The seat's own jobs stop with its writer, and go on when the writer stays.
    pub(crate) async fn fence_for_move(&self, basis: rtdb_writer::MoveBasis) -> Result<rtdb_writer::FencedForMove> {
        let fenced = self.writes.fence_for_move(basis).await;
        use rtdb_writer::FencedForMove;
        let reply = match &fenced {
            Ok(FencedForMove::Fenced(_)) => Some(step::Fence::Confirmed),
            Ok(FencedForMove::NotFenced(_)) => Some(step::Fence::NotSent),
            Ok(FencedForMove::Unknown(_)) => Some(step::Fence::Unknown),
            Err(_) => None,
        };
        self.apply_jobs(step::after_move(reply));
        fenced
    }

    pub(crate) fn bind_maintenance(&self) -> Result<CancellationToken> {
        let admission = step::maintenance(matches!(self.writes.status().role, Role::Writer(_)));
        step::binding(admission).ok_or_else(no_writer)?;
        let cancellation = CancellationToken::new();
        self.handle.bind_jobs(cancellation.clone());
        Ok(cancellation)
    }

    pub(crate) async fn park_cold(
        &self, certify: Option<Arc<dyn rtdb_writer::CertifyPark>>,
    ) -> Result<rtdb_writer::ColdParked> {
        self.apply_jobs(step::before_park());
        self.writes.park_cold_with(certify).await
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

        let mut park = std::pin::pin!(seat.park_cold(None));
        let first = futures::poll!(park.as_mut());
        assert!(jobs.is_cancelled());
        match first {
            std::task::Poll::Ready(result) => { result.unwrap(); }
            std::task::Poll::Pending => { park.await.unwrap(); }
        }
    }
}
