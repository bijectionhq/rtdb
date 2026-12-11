//! The writer's side of the job protocol: which worker builds each job, and what becomes of its result.
//!
//! A job goes to the domain's workers in rendezvous order of its affinity (its database and table, or its pass's kind),
//! so one table's jobs keep landing on one worker while it lives, and to the next one when it does not answer.
//! A domain with no workers builds in the writer's own process, under the same lease, so a single node still compacts.

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::catalog::Decision;
use rtdb_keys::StorageDomain;
use rtdb_value::error::{AnomalyCategory, ConflictKind, Kind, Result};
use rtdb_value::names::NodeId;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{DomainJobs, JobBuilder, JobKind, JobReply, JobRequest, JobRoot, JobWriter};

/// Workers available to a writer, and the ability to ask one to build a job.
#[async_trait::async_trait]
pub trait JobWorkers: Send + Sync {
    async fn workers(&self, domain: &StorageDomain) -> Result<Vec<NodeId>>;
    async fn request(&self, worker: NodeId, request: &JobRequest) -> Result<JobReply>;
}

/// Passive: sends a writer's jobs to the domain's workers.
pub struct JobDispatcher {
    jobs: Arc<DomainJobs>,
    workers: Arc<dyn JobWorkers>,
}

impl JobDispatcher {
    pub fn new(jobs: Arc<DomainJobs>, workers: Arc<dyn JobWorkers>) -> Self {
        Self { jobs, workers }
    }

    /// Builds `request` on the first worker in its rendezvous order that answers, or in this process when the domain
    /// has no workers. `None` when no worker could be reached: the job is planned again on the next pass.
    pub async fn dispatch(&self, request: JobRequest) -> Result<Option<JobReply>> {
        self.dispatch_with_cancellation(&request, &CancellationToken::new()).await
    }

    async fn dispatch_with_cancellation(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<JobReply>> {
        let workers = self.workers.workers(self.jobs.domain()).await?;
        if workers.is_empty() {
            let built = self.jobs.build(request, cancellation).await?;
            return Ok(Some(built.map_or(JobReply::NotOffered, JobReply::Built)));
        }
        dispatch_remote(self.workers.as_ref(), workers, request).await
    }

    /// One pass over `db_id`'s retirements, compactions, missing sections and artefacts: at home's root, then at the newest root
    /// of each shard whose writer runs under `db_writer`, each shard's jobs planned over its own catalog and published into it by
    /// its own writer (SHARD-v2 §2, §5.1 K11). Returns whether any observed work needs another pass.
    async fn pass(&self, db_id: Uuid, db_writer: &dyn JobWriter, cancellation: &CancellationToken) -> Result<bool> {
        let mut replan = false;
        if let Some(root) = db_writer.job_root().await? {
            replan = self.pass_at(db_id, db_writer, root, cancellation).await?;
            for owned in db_writer.owner_roots().await? {
                if cancellation.is_cancelled() { break; }
                match self.pass_at(db_id, db_writer, owned, cancellation).await {
                    Ok(owed) => replan |= owed,
                    Err(error) => {
                        replan = true;
                        tracing::warn!(shard = owned.owner().0, code = %error.code.name, "A shard's job pass failed");
                    }
                }
            }
        }
        let router_work = db_writer.maintain_routers(cancellation).await?;
        Ok(replan || router_work)
    }

    /// The newest root of the catalog `root` lies in: home's, or that of the shard `root` names.
    async fn current_root(db_writer: &dyn JobWriter, root: &JobRoot) -> Result<Option<JobRoot>> {
        match root.owner {
            None => db_writer.job_root().await,
            Some(owner) => Ok(db_writer.owner_roots().await?.into_iter().find(|current| current.owner == Some(owner))),
        }
    }

    /// One pass over the catalog `root` lies in.
    async fn pass_at(&self, db_id: Uuid, db_writer: &dyn JobWriter, root: JobRoot, cancellation: &CancellationToken) -> Result<bool> {
        let mut replan = self.jobs.retire_artefacts(db_id, root, db_writer, cancellation).await
            .unwrap_or_else(|error| {
                tracing::warn!(code = %error.code.name, "Retiring derived files failed; the next pass retries");
                true
            });
        let requests = self.jobs.compaction_requests(db_id, root).await.unwrap_or_else(|error| {
            replan = true;
            tracing::warn!(code = %error.code.name, "Could not plan compaction");
            Vec::new()
        });
        replan |= !requests.is_empty();
        let decisions = self.publish_requests(db_writer, requests, cancellation).await?;
        // A writer with an unflushed tail can defer publishing the root of an applied compaction.
        if let Some(after) = Self::current_root(db_writer, &root).await?
            && (after.through != root.through || after.digest != root.digest || !decisions.contains(&Decision::Applied))
        {
            let sections = self.jobs.section_requests(db_id, after).await?;
            replan |= !sections.requests.is_empty() || !sections.unreadable.is_empty();
            for (table, error) in sections.unreadable {
                tracing::warn!(%table, code = %error.code.name, "Could not plan sections for a table");
            }
            self.publish_requests(db_writer, sections.requests, cancellation).await?;
        }
        if let Some(root) = Self::current_root(db_writer, &root).await? {
            let requests = self.jobs.artefact_requests(db_id, root, cancellation).await?;
            replan |= !requests.is_empty();
            self.publish_requests(db_writer, requests, cancellation).await?;
        }
        Ok(replan)
    }

    /// Drives the complete-table rewrites owed by an explicit floor raise.
    pub async fn prune_history(&self, db_id: Uuid, writer: &dyn JobWriter, cancellation: &CancellationToken) -> Result<()> {
        let Some(root) = writer.job_root().await? else { return Ok(()) };
        let requests = self.jobs.pruning_requests(db_id, root).await?;
        self.publish_requests(writer, requests, cancellation).await.map(drop)
    }

    async fn publish_requests(
        &self, db_writer: &dyn JobWriter, requests: Vec<JobRequest>, cancellation: &CancellationToken,
    ) -> Result<Vec<Decision>> {
        let mut decisions = Vec::new();
        for request in requests {
            if cancellation.is_cancelled() { break; }
            match self.dispatch_with_cancellation(&request, cancellation).await {
                // A job planned before an entry some erase ledger of the chain now holds is refused, and planned again.
                Ok(Some(JobReply::Built(record))) => match db_writer.publish_job(&request.root, record, request.ledger.clone()).await {
                    Err(error) if error.is(&Kind::Conflict(ConflictKind::LedgerOvertaken)) => {}
                    Err(error) if matches!(&request.job, JobKind::Sections { .. }) => {
                        tracing::warn!(job = ?request.job, code = %error.code.name, "Publishing a file's index section failed");
                    }
                    decided => decisions.push(decided?),
                },
                Ok(Some(JobReply::NotOffered) | None) => {}
                Err(error) => tracing::warn!(job = ?request.job, code = %error.code.name, "A job failed; the next pass plans it again"),
            }
        }
        Ok(decisions)
    }

    /// Runs a pass now and on demand. Only a pass that found work or failed to decide it arms a retry.
    pub async fn run(&self, db_id: Uuid, db_writer: &dyn JobWriter, pacing: JobPacing, demand: &Notify, cancellation: CancellationToken) {
        let cancellation = &cancellation;
        paced(pacing, demand, cancellation, || async move {
            self.pass(db_id, db_writer, cancellation).await.unwrap_or_else(|error| {
                tracing::warn!(code = %error.code.name, "A job pass failed");
                true
            })
        }).await;
    }
}

/// A clean pass parks until demand. A demand received during a pass or its spacing is retained by `Notify`.
async fn paced<F: std::future::Future<Output = bool>>(
    pacing: JobPacing, demand: &Notify, cancellation: &CancellationToken, mut pass: impl FnMut() -> F,
) {
    loop {
        let replan = pass().await;
        let since = tokio::time::Instant::now();
        tokio::select! {
            () = cancellation.cancelled() => return,
            () = demand.notified() => {}
            () = tokio::time::sleep_until(since + pacing.retry), if replan => {}
        }
        tokio::select! {
            () = cancellation.cancelled() => return,
            () = tokio::time::sleep_until(since + pacing.every) => {}
        }
    }
}

/// The spacing of admitted passes and the retry delay for an outstanding pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobPacing {
    pub every: Duration,
    pub retry: Duration,
}

async fn dispatch_remote(workers: &dyn JobWorkers, candidates: Vec<NodeId>, request: &JobRequest) -> Result<Option<JobReply>> {
    for node in ranked(&request.affinity(), candidates) {
        match workers.request(node.clone(), request).await {
            Ok(reply) => return Ok(Some(reply)),
            Err(error) if error.category() == AnomalyCategory::Unavailable => {
                tracing::warn!(%node, code = %error.code.name, "A worker did not take a job; trying the next");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

/// `workers` in descending rendezvous score for `affinity`.
fn ranked(affinity: &[u8], mut workers: Vec<NodeId>) -> Vec<NodeId> {
    workers.sort_by_cached_key(|node| std::cmp::Reverse(<[u8; 32]>::from(Sha256::new().chain_update(affinity).chain_update(node.as_uuid().as_bytes()).finalize())));
    workers
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[test]
    fn quiet_passes_park_and_only_outstanding_passes_retry() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let pacing = JobPacing { every: Duration::from_secs(30), retry: Duration::from_secs(600) };
            let demand = Arc::new(Notify::new());
            let passes = Arc::new(AtomicUsize::new(0));
            let cancellation = CancellationToken::new();
            let task = tokio::spawn({
                let (demand, passes, cancellation) = (Arc::clone(&demand), Arc::clone(&passes), cancellation.clone());
                async move {
                    paced(pacing, &demand, &cancellation, || {
                        let pass = passes.fetch_add(1, SeqCst);
                        async move { pass == 1 }
                    }).await
                }
            });
            monotonic.sleep(Duration::from_secs(601)).await;
            assert_eq!(passes.load(SeqCst), 1);
            demand.notify_one();
            monotonic.sleep(Duration::from_secs(1)).await;
            assert_eq!(passes.load(SeqCst), 2);
            monotonic.sleep(Duration::from_secs(600)).await;
            assert_eq!(passes.load(SeqCst), 3);
            monotonic.sleep(Duration::from_secs(601)).await;
            assert_eq!(passes.load(SeqCst), 3);
            demand.notify_one();
            monotonic.sleep(Duration::from_secs(1)).await;
            demand.notify_one();
            demand.notify_one();
            monotonic.sleep(Duration::from_secs(28)).await;
            assert_eq!(passes.load(SeqCst), 4);
            monotonic.sleep(Duration::from_secs(2)).await;
            assert_eq!(passes.load(SeqCst), 5);
            cancellation.cancel();
            task.await.unwrap();
        });
    }


    #[test]
    fn rendezvous_order_is_stable_and_losing_a_worker_keeps_the_others_in_order() {
        let workers = (1..=5u128).map(|id| NodeId::new(Uuid::from_u128(id)).unwrap()).collect::<Vec<_>>();
        let order = ranked(b"db_id/docs", workers.clone());
        let mut shuffled = workers.clone();
        shuffled.reverse();
        assert_eq!(ranked(b"db_id/docs", shuffled), order);
        let without_first = ranked(b"db_id/docs", workers.into_iter().filter(|worker| worker != &order[0]).collect());
        assert_eq!(without_first, order[1..]);
    }
    struct Script {
        seen: std::sync::Mutex<Vec<NodeId>>,
        first_error: rtdb_value::error::Kind,
    }

    #[async_trait::async_trait]
    impl JobWorkers for Script {
        async fn workers(&self, _: &StorageDomain) -> Result<Vec<NodeId>> {
            panic!("The caller supplies the candidates")
        }

        async fn request(&self, worker: NodeId, _: &JobRequest) -> Result<JobReply> {
            let mut seen = self.seen.lock().unwrap();
            seen.push(worker);
            if seen.len() == 1 {
                Err(rtdb_value::error::Anomaly::from_code(self.first_error.code(), "Scripted refusal"))
            } else {
                Ok(JobReply::NotOffered)
            }
        }
    }

    #[tokio::test]
    async fn a_job_advances_to_the_next_worker_only_on_unavailable() {
        use crate::jobs::{JobKind, JobRoot};
        use rtdb_value::{error::{IncorrectKind, UnavailableKind}, id::TableRef, timestamp::Timestamp};
        let candidates = (1..=3).map(|id| NodeId::new(Uuid::from_u128(id)).unwrap()).collect::<Vec<_>>();
        let request = JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let order = ranked(&request.affinity(), candidates.clone());
        let unavailable = Script { seen: Default::default(), first_error: Kind::Unavailable(UnavailableKind::Unavailable) };
        assert!(matches!(dispatch_remote(&unavailable, candidates.clone(), &request).await.unwrap(), Some(JobReply::NotOffered)));
        assert_eq!(&*unavailable.seen.lock().unwrap(), &order[..2]);
        let invalid = Script { seen: Default::default(), first_error: Kind::Incorrect(IncorrectKind::Invalid) };
        assert!(dispatch_remote(&invalid, candidates, &request).await.is_err());
        assert_eq!(&*invalid.seen.lock().unwrap(), &order[..1]);
    }

}
