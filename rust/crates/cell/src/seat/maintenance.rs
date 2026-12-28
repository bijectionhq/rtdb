#[path = "maintenance_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintenance_step;

use std::time::Duration;

use {logkeeper_proto::{Head, Versioned}, rtdb_storage_encoding::coord::Lsn};
#[cfg(any(test, feature = "test-support"))]
use rtdb_fold_persisted::HeadState;
use rtdb_catalog::Decision;
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_history::attachment::due::{DueSet, ReportPosition};
use rtdb_value::{error::Result, timestamp::Timestamp};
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

    pub async fn instant_block_counts(&self, table: &rtdb_storage_encoding::id::TableRef) -> Result<(rtdb_storage_encoding::coord::Version, usize, usize)> {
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
        use maintenance_step::Work;
        let mut work = maintenance_step::start(self.job_root().await?);
        if matches!(work, Work::Done) { return Ok(()); }
        let cancellation = CancellationToken::new();
        let db_id = Uuid::from_bytes(self.0.handle.database_id());
        let writer = self.0.writer();
        loop {
            work = match work {
                Work::Retire(root) => {
                    worker.retire_artefacts(db_id, root, &writer, &cancellation).await?;
                    maintenance_step::retired(self.job_root().await?)
                }
                Work::Compact(root) => self.compact_root(worker, db_id, root, &cancellation).await?,
                Work::Sections(root) => {
                    let sections = worker.section_requests(db_id, self.0.planning.sections(root)).await?.complete()?;
                    worker.publish_local(sections, &cancellation, writer).await?;
                    return Ok(());
                }
                Work::Done => return Ok(()),
            };
        }
    }

    async fn compact_root(
        &self, worker: &rtdb_maintenance::jobs::DomainJobs, db_id: Uuid, root: JobRoot, cancellation: &CancellationToken,
    ) -> Result<maintenance_step::Work<JobRoot>> {
        let requests = worker.compaction_requests(db_id, self.0.planning.compaction(root)).await?;
        let decisions = worker.publish_local(requests, cancellation, self.0.writer()).await?;
        let after = self.job_root().await?;
        Ok(maintenance_step::compacted(after, after == Some(root), decisions.contains(&Decision::Applied)))
    }

    pub async fn restrict(&self, narrowing: Narrowing) -> Result<Drained> {
        self.0.writes.restrict(narrowing).await
    }
}

#[cfg(test)]
mod tests {
    use super::maintenance_step::{Work, compacted, retired, start};

    #[test]
    fn a_pass_replans_sections_at_the_refreshed_root() {
        assert!(matches!(start(Some(1)), Work::Retire(1)));
        assert!(matches!(retired(Some(2)), Work::Compact(2)));
        assert!(matches!(compacted(Some(3), false, true), Work::Sections(3)));
        assert!(matches!(compacted(Some(2), true, false), Work::Sections(2)));
        assert!(matches!(compacted(Some(2), true, true), Work::Done));
        assert!(matches!(compacted(None::<u64>, false, false), Work::Done));
    }
}
