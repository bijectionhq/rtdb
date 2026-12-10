//! Job fixtures for tests above the cell: a dispatcher with no remote workers and a pacing, so a test runs a
//! database's jobs without naming the writer's job types.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_value::{error::Result, names::NodeId};
use rtdb_maintenance::jobs::{JobDispatcher, JobPacing, JobWorkers};
use rtdb_maintenance::jobs::DomainJobs;
use rtdb_unit_store::crypt::StorageDomain;

struct NoWorkers;

#[async_trait]
impl JobWorkers for NoWorkers {
    async fn workers(&self, _: &StorageDomain) -> Result<Vec<NodeId>> {
        Ok(Vec::new())
    }
    async fn request(&self, _: NodeId, _: &rtdb_maintenance::jobs::JobRequest) -> Result<rtdb_maintenance::jobs::JobReply> {
        panic!("No remote job workers")
    }

}

/// A dispatcher over `jobs` with no remote worker, so every job it dispatches runs in this process.
pub fn without_workers(jobs: &Arc<DomainJobs>) -> JobDispatcher {
    JobDispatcher::new(Arc::clone(jobs), Arc::new(NoWorkers))
}

/// A pacing that runs a database's jobs every 30 seconds, with a 10-minute backstop.
pub fn pacing() -> JobPacing {
    JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) }
}
