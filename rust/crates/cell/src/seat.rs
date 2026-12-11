//! Cell authority over one placed writer and the tasks it supervises.

pub mod maintenance;

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use rtdb_maintenance::jobs::{JobDispatcher, JobPacing};
use rtdb_tx::{
    ingest::{SourceRunHandle, SourceRuntime},
    transact::Receipt,
    transaction_api::settlement::Outcome,
};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{BindSourceRequest, Role, WriterHandle, start_source_ingest};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_database::DatabaseHandle;
use self::maintenance::DatabaseMaintenance;

/// A placed writer's supervision and administrative operations.
pub struct Seat {
    handle: Arc<DatabaseHandle>,
    writes: Arc<WriterHandle>,
    source: Mutex<Option<SourceRunHandle>>,
}

impl Seat {
    pub fn new(writes: WriterHandle) -> Self {
        let writes = Arc::new(writes);
        let handle = Arc::new(DatabaseHandle::open(Arc::clone(&writes)));
        Self { handle, writes, source: Mutex::default() }
    }

    pub fn handle(&self) -> &Arc<DatabaseHandle> { &self.handle }

    pub(crate) fn writer(&self) -> &WriterHandle { &self.writes }

    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { DatabaseMaintenance(self) }

    pub async fn shutdown(&self) -> Result<()> {
        self.stop_tasks();
        self.writes.shutdown().await
    }

    pub(crate) async fn fence_for_move(&self) -> Result<logkeeper_contract::Lsn> {
        self.stop_tasks();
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

    /// Starts supervising the database's running source, if it runs one, via the root-injected
    /// [`SourceRuntime`]. A later call replaces the running supervisor.
    pub(crate) async fn run_source(&self, runtime: &Arc<dyn SourceRuntime>) -> Result<bool> {
        let Some((binding, start)) = self.writes.writer_source_start().await? else {
            self.stop_source();
            return Ok(false);
        };
        let cancellation = CancellationToken::new();
        let handle = start_source_ingest(
            self.handle.database_id(),
            runtime,
            binding,
            start.cursor,
            Arc::clone(&self.writes),
            cancellation.clone(),
        );
        let mut source = self.source.lock();
        self.handle.bind_source(cancellation);
        *source = Some(handle);
        Ok(true)
    }

    /// Whether the database's source committed no batch in the last `after`; true when it runs none.
    /// Idle parking waits for it, so a database parks only once upstream has gone quiet.
    pub(crate) fn source_quiet_for(&self, after: Duration) -> bool {
        self.source
            .lock()
            .as_ref()
            .is_none_or(|running| running.status.quiet_for(after))
    }

    pub(crate) fn has_source(&self) -> bool {
        self.source.lock().is_some()
    }

    /// Validates the binding's kind, secret-free settings, and mapper via `runtime`, folds it
    /// through `Request::Source`, and starts supervising it.
    pub(crate) async fn bind_source(
        &self, runtime: &Arc<dyn SourceRuntime>, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<u64> {
        let bound_at = self.record_source_binding(runtime, retry_key, request).await?;
        self.run_source(runtime).await?;
        Ok(bound_at)
    }

    /// Validates the binding via `runtime` and folds it through `Request::Source`, starting no supervisor: a
    /// writer seated only for the binding parks next, and the park's report carries the source's watch.
    pub(crate) async fn record_source_binding(
        &self, runtime: &Arc<dyn SourceRuntime>, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<u64> {
        runtime.validate(request.kind, &request.settings, &request.mapper)?;
        let receipt = self.writes.bind_source(retry_key, request).await?;
        source_settled(&receipt)?;
        Ok(receipt.basis.position())
    }

    /// Stops the database's external source and its ingest; a refused command is the error.
    pub(crate) async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<()> {
        let receipt = self.writes.unbind_source(retry_key).await?;
        source_settled(&receipt)?;
        self.stop_source();
        Ok(())
    }

    pub(crate) async fn park_cold(&self) -> Result<rtdb_writer::ColdParked> {
        self.stop_tasks();
        self.writes.park_cold().await
    }

    fn stop_source(&self) {
        let mut source = self.source.lock();
        self.handle.stop_source();
        *source = None;
    }

    fn stop_tasks(&self) {
        let mut source = self.source.lock();
        self.handle.stop_tasks();
        *source = None;
    }
}

/// A source command's receipt: refused when the writer refused the command.
fn source_settled(receipt: &Receipt) -> Result<()> {
    match &receipt.outcome {
        Outcome::Then => Ok(()),
        Outcome::Refused { error } => Err(error.clone()),
        other => Err(Anomaly::from_code(crate::errors::SOURCE_COMMAND, format!("A source command settled {other:?}"))),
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
        let source = CancellationToken::new();
        serving.bind_jobs(jobs.clone());
        serving.bind_source(source.clone());

        drop(seat);
        assert!(!jobs.is_cancelled());
        assert!(!source.is_cancelled());
        drop(serving);
        assert!(jobs.is_cancelled());
        assert!(source.is_cancelled());
    }

    #[tokio::test]
    async fn parking_the_seat_cancels_bound_tasks_before_awaiting_the_writer() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(1);
        cell.create(db).await;
        let seat = Seat::new(cell.writer(db, 1).await);
        let jobs = CancellationToken::new();
        let source = CancellationToken::new();
        seat.handle().bind_jobs(jobs.clone());
        seat.handle().bind_source(source.clone());

        let mut park = std::pin::pin!(seat.park_cold());
        let first = futures::poll!(park.as_mut());
        assert!(jobs.is_cancelled());
        assert!(source.is_cancelled());
        match first {
            std::task::Poll::Ready(result) => { result.unwrap(); }
            std::task::Poll::Pending => { park.await.unwrap(); }
        }
    }
}
