//! A dispatcher that builds jobs locally in tests above the cell.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_value::{error::Result};
use rtdb_domain::{names::NodeId};
use rtdb_maintenance::jobs::{JobDispatcher, JobWorkers};
use rtdb_maintenance::jobs::DomainJobs;
use rtdb_domain::storage_domain::StorageDomain;

struct NoWorkers;

#[async_trait]
impl JobWorkers for NoWorkers {
    async fn workers(&self, _: &StorageDomain) -> Result<Vec<NodeId>> {
        Ok(Vec::new())
    }
    async fn request(&self, _: NodeId, _: &rtdb_maintenance::jobs::JobRequest, _: &mut rtdb_maintenance::jobs::Renewals<'_>, _: &tokio_util::sync::CancellationToken) -> Result<rtdb_maintenance::jobs::JobReply> {
        panic!("No remote job workers")
    }

}

/// A dispatcher over `jobs` with no remote worker, so every job it dispatches runs in this process.
pub fn without_workers(jobs: &Arc<DomainJobs>) -> JobDispatcher {
    JobDispatcher::new(Arc::clone(jobs), Arc::new(NoWorkers))
}
