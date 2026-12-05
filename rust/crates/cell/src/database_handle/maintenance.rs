use std::time::Duration;

use logkeeper_contract::{Head, Lsn, Versioned};
use rtdb_fold_persisted::{HeadState, meta::HeldPin, table_catalog::Decision};
use rtdb_maintenance::jobs::{JobBuilder, JobReply, JobRequest, JobRoot};
use rtdb_store::directory::{obligations::ObligationSet, registers::suspension::WriterAdmission};
use rtdb_value::{error::Result, timestamp::Timestamp, lineage::{Digest, LineageDbId}};
use rtdb_writer::{DomainStorage, Restored};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::DatabaseHandle;

pub struct DatabaseMaintenance<'a>(pub(super) &'a DatabaseHandle);

impl DatabaseMaintenance<'_> {
    pub async fn applied_head(&self) -> Result<HeadState> {
        self.0.writes.applied_head().await
    }

    pub async fn flush(&self) -> Result<Option<Lsn>> {
        self.0.writes.flush().await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, Digest)> {
        self.0.writes.retained_root(at).await
    }

    pub async fn set_history_window(&self, window: Duration) -> Result<()> {
        self.0.writes.set_history_window(window).await
    }

    pub async fn history_floor(&self) -> Result<Timestamp> {
        self.0.writes.history_floor().await
    }

    pub async fn fork_at(&self, child: LineageDbId, at: u64) -> Result<(u64, Digest)> {
        self.0.writes.fork_at(child, at).await
    }

    pub async fn park_cold(&self) -> Result<Versioned<Head>> {
        self.0.stop_source();
        self.0.stop_jobs();
        let parked = self.0.writes.park_cold().await?;
        self.0.writes.seal_parked(parked).await
    }

    pub async fn restore_to(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.0.writes.restore_to(time, keep_undone).await
    }

    pub async fn pin_time(&self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HeldPin> {
        self.0.writes.pin_time(name, time, expires).await
    }

    pub async fn release_pin(&self, name: &str) -> Result<()> {
        self.0.writes.release_pin(name).await
    }

    pub async fn obligations(&self) -> Result<ObligationSet> {
        self.0.writes.obligations().await
    }

    pub async fn job_root(&self) -> Option<JobRoot> {
        self.0.writes.job_root().await
    }

    pub async fn accept_job(&self, request: JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        self.0.writes.accept_job(request, reply).await
    }

    pub async fn compact_once(&self, storage: &DomainStorage) -> Result<()> {
        let Some(root) = self.job_root().await else { return Ok(()) };
        let worker = storage.job_builder();
        let cancellation = CancellationToken::new();
        let db_id = Uuid::from_bytes(self.0.database_id());
        for request in storage.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                self.accept_job(request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    pub async fn witness_beacon(&self) -> Result<()> {
        self.0.writes.witness_beacon().await
    }

    pub async fn admit_writes(&self, admission: WriterAdmission) -> Result<()> {
        self.0.writes.admit_writes(admission).await
    }
}
