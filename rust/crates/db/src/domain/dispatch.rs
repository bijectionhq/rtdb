//! The writer's side of the job protocol: which worker builds each job, and what becomes of its result.
//!
//! A job goes to the domain's workers in rendezvous order of its affinity (its database and table, or its pass's kind),
//! so one table's jobs keep landing on one worker while it lives, and to the next one when it does not answer.
//! A domain with no workers builds in the writer's own process, under the same lease, so a single node still compacts.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use rtdb_identity::NodeId;
use rtdb_index::catalog::Decision;
use rtdb_maintenance::jobs::{JobBuilder, JobReply, JobRequest, request_job};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainId, DomainJobs, DomainStorage};
use crate::WritePipeline;

/// How long a writer waits to reach a worker before it tries the next.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The workers serving a domain's jobs, and where each listens.
#[async_trait::async_trait]
pub trait WorkerDirectory: Send + Sync {
    async fn workers(&self, domain: &DomainId) -> Result<Vec<(NodeId, SocketAddr)>>;
}

/// Passive: sends a writer's jobs to the domain's workers.
pub struct JobDispatcher {
    storage: DomainStorage,
    directory: Arc<dyn WorkerDirectory>,
    tls: Arc<rustls::ClientConfig>,
}

impl JobDispatcher {
    /// `tls` presents the writer's identity and admits the domain's workers.
    pub fn new(storage: DomainStorage, directory: Arc<dyn WorkerDirectory>, tls: Arc<rustls::ClientConfig>) -> Self {
        Self { storage, directory, tls }
    }

    /// Builds `request` on the first worker in its rendezvous order that answers, or in this process when the domain
    /// has no workers. `None` when no worker could be reached: the job is planned again on the next pass.
    pub async fn dispatch(&self, request: JobRequest) -> Result<Option<JobReply>> {
        let workers = self.directory.workers(&self.storage.domain()).await?;
        if workers.is_empty() {
            let built = DomainJobs(&self.storage).build(&request, &CancellationToken::new()).await?;
            return Ok(Some(built.map_or(JobReply::NotOffered, JobReply::Built)));
        }
        for (node, address) in ranked(&request.affinity(), workers) {
            match self.request_from(address, &request).await {
                Ok(reply) => return Ok(Some(reply)),
                Err(error) if error.category == AnomalyCategory::Unavailable => {
                    tracing::warn!(%node, %address, code = %error.code, "A worker did not take a job; trying the next");
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    async fn request_from(&self, address: SocketAddr, request: &JobRequest) -> Result<JobReply> {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address)).await
            .map_err(|_| unreachable(format!("Connecting to {address} timed out")))?
            .map_err(unreachable)?;
        let mut stream = tokio_rustls::TlsConnector::from(Arc::clone(&self.tls))
            .connect(rustls::pki_types::ServerName::from(address.ip()), stream).await
            .map_err(unreachable)?;
        request_job(&mut stream, request).await
    }

    /// One pass over `db_id`'s jobs at its writer's newest root: its retirements, then each compaction and artefact job
    /// it offers, dispatched and decided in turn. Reports the decision on each built job.
    pub async fn pass(&self, db_id: Uuid, db_writer: &WritePipeline, cancellation: &CancellationToken) -> Result<Vec<Decision>> {
        let Some(root) = db_writer.job_root().await else { return Ok(Vec::new()) };
        if let Err(error) = self.storage.retire_artefacts(db_id, root, db_writer, cancellation).await {
            tracing::warn!(code = %error.code, "Retiring derived files failed; the next pass retries");
        }
        let mut requests = self.storage.compaction_requests(db_id, root).await?;
        requests.extend(self.storage.artefact_requests(db_id, root, cancellation).await?);
        let mut decisions = Vec::new();
        for request in requests {
            if cancellation.is_cancelled() { break; }
            match self.dispatch(request.clone()).await {
                // A job planned before an entry some erase ledger of the chain now holds is refused, and planned again.
                Ok(Some(JobReply::Built(record))) => match db_writer.publish_job(record, request.ledger.clone()).await {
                    Err(error) if error.code == super::erase_ledger::OVERTAKEN => {}
                    decided => decisions.push(decided?),
                },
                Ok(Some(JobReply::NotOffered) | None) => {}
                Err(error) => tracing::warn!(code = %error.code, "A job failed; the next pass plans it again"),
            }
        }
        Ok(decisions)
    }

    /// Runs a pass every `every` until `cancellation`.
    pub async fn run(&self, db_id: Uuid, db_writer: &WritePipeline, every: Duration, cancellation: CancellationToken) {
        loop {
            if let Err(error) = self.pass(db_id, db_writer, &cancellation).await {
                tracing::warn!(code = %error.code, "A job pass failed");
            }
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(every) => {}
            }
        }
    }
}

/// `workers` in descending rendezvous score for `affinity`.
fn ranked(affinity: &[u8], mut workers: Vec<(NodeId, SocketAddr)>) -> Vec<(NodeId, SocketAddr)> {
    workers.sort_by_cached_key(|(node, _)| std::cmp::Reverse(<[u8; 32]>::from(Sha256::new().chain_update(affinity).chain_update(node.0.as_bytes()).finalize())));
    workers
}

fn unreachable(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.jobs/worker-unreachable", message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rendezvous_order_is_stable_and_losing_a_worker_keeps_the_others_in_order() {
        let workers = (1..=5u128).map(|id| (NodeId(Uuid::from_u128(id)), SocketAddr::from(([127, 0, 0, 1], id as u16)))).collect::<Vec<_>>();
        let order = ranked(b"db_id/docs", workers.clone());
        let mut shuffled = workers.clone();
        shuffled.reverse();
        assert_eq!(ranked(b"db_id/docs", shuffled), order);
        let without_first = ranked(b"db_id/docs", workers.into_iter().filter(|worker| *worker != order[0]).collect());
        assert_eq!(without_first, order[1..]);
    }
}
