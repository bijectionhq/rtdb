//! Job fixtures for tests above the cell: a dispatcher with no remote workers and a pacing, so a test runs a
//! database's jobs without naming the writer's job types.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_value::{error::Result, names::NodeId};
use rtdb_maintenance::jobs::{JobDispatcher, JobPacing, WorkerDirectory};
use rtdb_maintenance::jobs::DomainJobs;
use rtdb_unit_store::crypt::StorageDomain;

struct NoWorkers;

#[async_trait]
impl WorkerDirectory for NoWorkers {
    async fn workers(&self, _: &StorageDomain) -> Result<Vec<(NodeId, std::net::SocketAddr)>> {
        Ok(Vec::new())
    }
}

/// A dispatcher over `jobs` with no remote worker, so every job it dispatches runs in this process.
pub fn without_workers(jobs: &Arc<DomainJobs>) -> JobDispatcher {
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
    JobDispatcher::new(Arc::clone(jobs), Arc::new(NoWorkers), Arc::new(tls))
}

/// A pacing that runs a database's jobs every 30 seconds, with a 10-minute backstop.
pub fn pacing() -> JobPacing {
    JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) }
}
