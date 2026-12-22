use std::time::Duration;

use logkeeper_contract::{Head, Lsn, Versioned};
#[cfg(any(test, feature = "test-support"))]
use rtdb_fold_persisted::HeadState;
use rtdb_catalog::Decision;
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_writer::due::{Disposition, DueSet, ReportPosition};
use rtdb_value::{coord::DatabaseId, error::Result, timestamp::Timestamp};
use rtdb_writer::{Drained, Narrowing, Restored};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::Seat;

pub struct DatabaseMaintenance<'a>(pub(super) &'a Seat);

impl DatabaseMaintenance<'_> {
    #[cfg(any(test, feature = "test-support"))]
    pub async fn applied_head(&self) -> Result<HeadState> {
        self.0.writes.applied_head().await
    }

    pub async fn instant_block_counts(&self, table: &rtdb_value::id::TableRef) -> Result<(rtdb_value::coord::Version, usize, usize)> {
        self.0.writes.instant_block_counts(table).await
    }

    pub async fn flush(&self) -> Result<Option<Lsn>> {
        self.0.writes.flush().await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        self.0.writes.retained_root(at).await
    }

    pub async fn set_history_window(&self, window: Duration) -> Result<()> {
        self.0.writes.set_history_window(window).await
    }

    pub async fn history_floor(&self) -> Result<Timestamp> {
        self.0.writes.history_floor().await
    }

    pub async fn fork_at(&self, child: DatabaseId, at: u64) -> Result<(u64, [u8; 32])> {
        self.0.writes.fork_at(child, at).await
    }

    pub async fn park_cold(&self) -> Result<Versioned<Head>> {
        let parked = self.0.park_cold(None).await?;
        self.0.writes.seal_parked(parked).await
    }

    pub async fn restore_to(&self, time: Timestamp) -> Result<Restored> {
        self.0.writes.restore_to(time).await
    }

    pub async fn due_report(&self, disposition: Disposition) -> Result<(ReportPosition, DueSet)> {
        self.0.writes.due_report(disposition).await
    }

    pub async fn job_root(&self) -> Result<Option<JobRoot>> {
        self.0.writes.job_root().await
    }

    pub async fn accept_job(&self, request: JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        self.0.writes.accept_job(request, reply).await
    }

    pub async fn compact_once(&self, worker: &rtdb_maintenance::jobs::DomainJobs) -> Result<()> {
        let Some(root) = self.job_root().await? else { return Ok(()) };
        let cancellation = CancellationToken::new();
        let db_id = Uuid::from_bytes(self.0.handle.database_id());
        let writer = self.0.writer();
        worker.retire_artefacts(db_id, root, &writer, &cancellation).await?;
        let Some(root) = self.job_root().await? else { return Ok(()) };
        let requests = worker.compaction_requests(db_id, self.0.planning.compaction(root)).await?;
        let decisions = worker.publish_local(requests, &cancellation, writer).await?;
        let Some(after) = self.job_root().await? else { return Ok(()) };
        if after == root && decisions.contains(&Decision::Applied) { return Ok(()); }
        let sections = worker.section_requests(db_id, self.0.planning.sections(after)).await?.complete()?;
        worker.publish_local(sections, &cancellation, writer).await?;
        Ok(())
    }

    pub async fn restrict(&self, narrowing: Narrowing) -> Result<Drained> {
        self.0.writes.restrict(narrowing).await
    }
}
