//! The writer's side of the job protocol: which worker builds each job, and what becomes of its result.
//!
//! A job goes to the domain's workers in rendezvous order of its affinity (its database and table, or its pass's kind),
//! so one table's jobs keep landing on one worker while it lives, and to the next one when it does not answer.
//! A domain with no workers builds in the writer's own process, under the same lease, so a single node still compacts.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use rtdb_fold_persisted::catalog::Decision;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_value::error::{Anomaly, AnomalyCategory, ConflictKind, Kind, Result};
use rtdb_value::names::NodeId;
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainJobs, JobBuilder, JobReply, JobRequest, JobWriter, request_job};

/// How long a writer waits to reach a worker before it tries the next.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The workers serving a domain's jobs, and where each listens.
#[async_trait::async_trait]
pub trait WorkerDirectory: Send + Sync {
    async fn workers(&self, domain: &StorageDomain) -> Result<Vec<(NodeId, SocketAddr)>>;
}

/// Passive: sends a writer's jobs to the domain's workers.
pub struct JobDispatcher {
    jobs: Arc<DomainJobs>,
    directory: Arc<dyn WorkerDirectory>,
    tls: Arc<rustls::ClientConfig>,
}

impl JobDispatcher {
    /// `jobs` plans each pass and builds in this process when the domain has no workers; `tls` presents the writer's
    /// identity and admits the domain's workers.
    pub fn new(jobs: Arc<DomainJobs>, directory: Arc<dyn WorkerDirectory>, tls: Arc<rustls::ClientConfig>) -> Self {
        Self { jobs, directory, tls }
    }

    /// Builds `request` on the first worker in its rendezvous order that answers, or in this process when the domain
    /// has no workers. `None` when no worker could be reached: the job is planned again on the next pass.
    pub async fn dispatch(&self, request: JobRequest) -> Result<Option<JobReply>> {
        let workers = self.directory.workers(self.jobs.domain()).await?;
        if workers.is_empty() {
            let built = self.jobs.build(&request, &CancellationToken::new()).await?;
            return Ok(Some(built.map_or(JobReply::NotOffered, JobReply::Built)));
        }
        for (node, address) in ranked(&request.affinity(), workers) {
            match self.request_from(address, &request).await {
                Ok(reply) => return Ok(Some(reply)),
                Err(error) if error.category() == AnomalyCategory::Unavailable => {
                    tracing::warn!(%node, %address, code = %error.code.name, "A worker did not take a job; trying the next");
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
    pub async fn pass(&self, db_id: Uuid, db_writer: &dyn JobWriter, cancellation: &CancellationToken) -> Result<Vec<Decision>> {
        let Some(root) = db_writer.job_root().await else {
            db_writer.maintain_routers(cancellation).await?;
            return Ok(Vec::new());
        };
        if let Err(error) = self.jobs.retire_artefacts(db_id, root, db_writer, cancellation).await {
            tracing::warn!(code = %error.code.name, "Retiring derived files failed; the next pass retries");
        }
        let mut requests = self.jobs.compaction_requests(db_id, root).await?;
        requests.extend(self.jobs.artefact_requests(db_id, root, cancellation).await?);
        requests.extend(self.jobs.section_requests(db_id, root).await?);
        let decisions = self.publish_requests(db_writer, requests, cancellation).await?;
        db_writer.maintain_routers(cancellation).await?;
        Ok(decisions)
    }

    /// Drives the complete-table rewrites owed by an explicit floor raise.
    pub async fn prune_history(&self, db_id: Uuid, writer: &dyn JobWriter, cancellation: &CancellationToken) -> Result<()> {
        let Some(root) = writer.job_root().await else { return Ok(()) };
        let requests = self.jobs.pruning_requests(db_id, root).await?;
        self.publish_requests(writer, requests, cancellation).await.map(drop)
    }

    async fn publish_requests(
        &self, db_writer: &dyn JobWriter, requests: Vec<JobRequest>, cancellation: &CancellationToken,
    ) -> Result<Vec<Decision>> {
        let mut decisions = Vec::new();
        for request in requests {
            if cancellation.is_cancelled() { break; }
            match self.dispatch(request.clone()).await {
                // A job planned before an entry some erase ledger of the chain now holds is refused, and planned again.
                Ok(Some(JobReply::Built(record))) => match db_writer.publish_job(record, request.ledger.clone()).await {
                    Err(error) if error.is(&Kind::Conflict(ConflictKind::LedgerOvertaken)) => {}
                    decided => decisions.push(decided?),
                },
                Ok(Some(JobReply::NotOffered) | None) => {}
                Err(error) => tracing::warn!(code = %error.code.name, "A job failed; the next pass plans it again"),
            }
        }
        Ok(decisions)
    }

    /// Runs a pass now, then one each time `demand` is notified, at most one per `pacing.every`, and one
    /// `pacing.backstop` after the last when nothing asked, until `cancellation`. A demand during a pass or its spacing is
    /// kept, so the next pass covers it.
    pub async fn run(&self, db_id: Uuid, db_writer: &dyn JobWriter, pacing: JobPacing, demand: &Notify, cancellation: CancellationToken) {
        let cancellation = &cancellation;
        paced(pacing, demand, cancellation, || async move {
            if let Err(error) = self.pass(db_id, db_writer, cancellation).await {
                tracing::warn!(code = %error.code.name, "A job pass failed");
            }
        }).await;
    }
}

/// The job loop's schedule ([`JobDispatcher::run`]): `pass` now, then after each demand or backstop, never two within
/// `pacing.every`.
async fn paced<F: std::future::Future<Output = ()>>(
    pacing: JobPacing, demand: &Notify, cancellation: &CancellationToken, mut pass: impl FnMut() -> F,
) {
    loop {
        pass().await;
        tokio::select! {
            () = cancellation.cancelled() => return,
            () = tokio::time::sleep(pacing.every) => {}
        }
        tokio::select! {
            () = cancellation.cancelled() => return,
            () = demand.notified() => {}
            () = tokio::time::sleep(pacing.backstop.saturating_sub(pacing.every)) => {}
        }
    }
}

/// When a writer's job loop plans: on demand, a flushed root that may offer work, at most one pass per `every`, and
/// `backstop` after the last pass when nothing asked, which retries a pass a worker or a failure left short.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobPacing {
    pub every: Duration,
    pub backstop: Duration,
}

/// `workers` in descending rendezvous score for `affinity`.
fn ranked(affinity: &[u8], mut workers: Vec<(NodeId, SocketAddr)>) -> Vec<(NodeId, SocketAddr)> {
    workers.sort_by_cached_key(|(node, _)| std::cmp::Reverse(<[u8; 32]>::from(Sha256::new().chain_update(affinity).chain_update(node.as_uuid().as_bytes()).finalize())));
    workers
}

fn unreachable(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::WORKER_UNREACHABLE, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[test]
    fn a_started_job_loop_plans_on_demand_or_at_the_backstop() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let pacing = JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) };
            let demand = Arc::new(Notify::new());
            let passes = Arc::new(AtomicUsize::new(0));
            let cancellation = CancellationToken::new();
            let task = tokio::spawn({
                let (demand, passes, cancellation) = (Arc::clone(&demand), Arc::clone(&passes), cancellation.clone());
                async move { paced(pacing, &demand, &cancellation, || { passes.fetch_add(1, SeqCst); async {} }).await }
            });
            monotonic.sleep(Duration::from_secs(599)).await;
            assert_eq!(passes.load(SeqCst), 1, "the loop plans on start and waits for demand or the backstop");
            demand.notify_one();
            monotonic.sleep(Duration::from_secs(1)).await;
            assert_eq!(passes.load(SeqCst), 2, "a flushed root is planned at once once the spacing has passed");
            demand.notify_one();
            demand.notify_one();
            monotonic.sleep(Duration::from_secs(28)).await;
            assert_eq!(passes.load(SeqCst), 2, "no two passes within the spacing");
            monotonic.sleep(Duration::from_secs(2)).await;
            assert_eq!(passes.load(SeqCst), 3, "the demands during the spacing make one pass after it");
            monotonic.sleep(Duration::from_secs(600)).await;
            assert_eq!(passes.load(SeqCst), 4, "the backstop retries once nothing asked");
            cancellation.cancel();
            task.await.unwrap();
        });
    }


    #[test]
    fn rendezvous_order_is_stable_and_losing_a_worker_keeps_the_others_in_order() {
        let workers = (1..=5u128).map(|id| (NodeId::new(Uuid::from_u128(id)).unwrap(), SocketAddr::from(([127, 0, 0, 1], id as u16)))).collect::<Vec<_>>();
        let order = ranked(b"db_id/docs", workers.clone());
        let mut shuffled = workers.clone();
        shuffled.reverse();
        assert_eq!(ranked(b"db_id/docs", shuffled), order);
        let without_first = ranked(b"db_id/docs", workers.into_iter().filter(|worker| *worker != order[0]).collect());
        assert_eq!(without_first, order[1..]);
    }
}
