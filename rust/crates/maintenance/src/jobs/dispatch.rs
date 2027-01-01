//! The writer's side of the job protocol: which worker builds each job, and what becomes of its result.
//!
//! A job goes to the domain's workers in rendezvous order of its affinity (its database and table, or its pass's kind),
//! so one table's jobs keep landing on one worker while it lives, and to the next one when it does not answer.
//! A domain with no workers builds in the writer's own process, under the same lease, so a single node still compacts.

#[path = "dispatch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dispatch_step;
use rtdb_value::error::public;
use dispatch_step::{Attempt, Failure, RecordFailure};

use std::{collections::BTreeSet, sync::Arc};

use futures::{StreamExt, stream::FuturesUnordered};

use rtdb_catalog::Decision;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_value::error::{Anomaly, AnomalyCategory, Kind, Result};
use rtdb_domain::names::NodeId;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::walk::unless_failed;
use super::{RetirementOwner, DomainJobs, JobKind, JobPlan, JobReply, JobRequest, JobRoot, JobWriter, Renewals, UntakenJobs, renewal::build_held};

/// Workers available to a writer, and the ability to ask one to build a job.
#[async_trait::async_trait]
pub trait JobWorkers: Send + Sync {
    async fn workers(&self, domain: &StorageDomain) -> Result<Vec<NodeId>>;
    /// Has `worker` build `request`, and sends it the `renewals` of the job's upload claims meanwhile.
    async fn request(
        &self, worker: NodeId, request: &JobRequest, renewals: &mut Renewals<'_>, cancellation: &CancellationToken,
    ) -> Result<JobReply>;
}

/// Maximum concurrent tables in one writer pass.
const TABLE_CONCURRENCY: usize = 4;

/// Passive: sends a writer's jobs to the domain's workers.
pub struct JobDispatcher {
    jobs: Arc<DomainJobs>,
    workers: Arc<dyn JobWorkers>,
    untaken: Arc<UntakenJobs>,
}

impl JobDispatcher {
    pub fn new(jobs: Arc<DomainJobs>, workers: Arc<dyn JobWorkers>) -> Self {
        Self { jobs, workers, untaken: Arc::default() }
    }

    /// The jobs of this dispatcher that no worker took.
    pub fn untaken(&self) -> &Arc<UntakenJobs> { &self.untaken }

    /// Builds `request` on the first worker in its rendezvous order that answers, or in this process when the domain
    /// has no workers. `None` when no worker could be reached: the job is planned again on the next pass.
    pub async fn dispatch(&self, request: JobRequest) -> Result<Option<JobReply>> {
        self.dispatch_held(&request, &mut Renewals::none(self.jobs.monotonic()), &CancellationToken::new()).await
    }

    async fn dispatch_held(
        &self, request: &JobRequest, renewals: &mut Renewals<'_>, cancellation: &CancellationToken,
    ) -> Result<Option<JobReply>> {
        crate::unless_closed(cancellation)?;
        let workers = self.workers.workers(self.jobs.domain()).await?;
        if dispatch_step::local_build(workers.len()) {
            return build_held(self.jobs.as_ref(), request, renewals, cancellation).await.map(Some);
        }
        dispatch_remote(self.workers.as_ref(), workers, request, renewals, &self.untaken, cancellation).await
    }

    /// One pass over the newest Home catalog and its router maintenance. The routers are maintained whatever failed before, and
    /// the first failure is given at the end.
    pub async fn pass(&self, db_id: Uuid, db_writer: impl JobWriter, turns: &super::PlanningTurns, cancellation: &CancellationToken) -> Result<bool> {
        let mut passed = Ok(false);
        if let Some(root) = db_writer.job_root().await? {
            passed = self.pass_at(db_id, &db_writer, root, turns, cancellation).await;
        }
        if cancellation.is_cancelled() { return passed.map(|_| true); }
        let router_work = db_writer.maintain_routers(cancellation).await;
        let replan = passed?;
        Ok(router_work? || replan)
    }

    /// Settles the detached sections where each catalog is written.
    pub async fn retire_index_stage(
        &self, db_id: Uuid, writer: impl JobWriter, table: &rtdb_storage_encoding::id::TableRef,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let mut owed = false;
        for (visited, owner) in writer.retirement_owners().await?.into_iter().enumerate() {
            if cancellation.is_cancelled() || (dispatch_step::may_yield(visited) && rtdb_effects::act::stops()) { return Ok(true); }
            let result = self.retire_owner(db_id, owner, table, &writer).await;
            owed = retirement_result(db_id, owed, result);
        }
        Ok(owed)
    }

    /// Retires the detached sections in the catalog of `owner`, and answers whether it still owes some.
    async fn retire_owner(
        &self, db_id: Uuid, owner: RetirementOwner, table: &rtdb_storage_encoding::id::TableRef, writer: &dyn JobWriter,
    ) -> Result<bool> {
        match owner {
            RetirementOwner::Local(root) => self.jobs.retire_stage_sections(db_id, root, table, writer).await,
            RetirementOwner::Unavailable(shard) => {
                tracing::debug!(%db_id, shard, "A catalog owner or root is not available for retirement");
                Ok(true)
            }
        }
    }

    pub fn domain_jobs(&self) -> &Arc<DomainJobs> { &self.jobs }

    /// One pass over the catalog `root` lies in.
    async fn pass_at(&self, db_id: Uuid, db_writer: &dyn JobWriter, root: JobRoot, turns: &super::PlanningTurns, cancellation: &CancellationToken) -> Result<bool> {
        let mut replan = self.retire_files(db_id, root, db_writer, cancellation).await;
        let requests = offered("compaction", self.jobs.compaction_plan(db_id, turns.compaction(root)).await, &mut replan);
        let decisions = self.publish_requests(db_writer, requests, cancellation).await;
        let mut failure = decisions.as_ref().err().cloned();
        if cancellation.is_cancelled() { return dispatch_step::finish(true, failure); }
        // A writer with an unflushed tail can defer publishing the root of an applied compaction.
        if let Some(after) = db_writer.job_root().await?
            && dispatch_step::plan_sections(after.through != root.through, after.digest != root.digest, applied(&decisions))
        {
            let sections = self.jobs.section_requests(db_id, turns.sections(after)).await;
            self.note_unplanned_sections(db_id, &sections);
            failure = dispatch_step::first_error(failure, self.publish_plan(db_writer, "sections", sections, &mut replan, cancellation).await);
        }
        self.pass_files(db_id, db_writer, turns, cancellation, replan, failure).await
    }

    /// The tables whose sections could not be planned count as unbuilt.
    fn note_unplanned_sections(&self, db_id: Uuid, sections: &Result<JobPlan>) {
        for (table, error) in sections.iter().flat_map(|plan| &plan.unreadable) {
            self.jobs.note_unbuilt(db_id, table, None, error.code.name);
        }
    }

    /// Publishes what `plan` offers of one kind of `work`, and gives the first failure.
    async fn publish_plan(
        &self, db_writer: &dyn JobWriter, work: &str, plan: Result<JobPlan>, replan: &mut bool, cancellation: &CancellationToken,
    ) -> Option<Anomaly> {
        self.publish_requests(db_writer, offered(work, plan, replan), cancellation).await.err()
    }

    async fn retire_files(
        &self, db_id: Uuid, root: JobRoot, db_writer: &dyn JobWriter, cancellation: &CancellationToken,
    ) -> bool {
        self.jobs.retire_artefacts(db_id, root, db_writer, cancellation).await
            .unwrap_or_else(|error| {
                tracing::warn!(code = error.code.name, "Retiring derived files failed; the next pass retries");
                true
            })
    }

    async fn pass_files(
        &self, db_id: Uuid, db_writer: &dyn JobWriter, turns: &super::PlanningTurns, cancellation: &CancellationToken,
        mut replan: bool, mut failure: Option<rtdb_value::error::Anomaly>,
    ) -> Result<bool> {
        if cancellation.is_cancelled() { return dispatch_step::finish(true, failure); }
        if let Some(root) = db_writer.job_root().await? {
            failure = dispatch_step::first_error(failure, self.publish_artefacts(db_id, db_writer, root, &mut replan, cancellation).await);
        }
        if cancellation.is_cancelled() { return dispatch_step::finish(true, failure); }
        if let Some(root) = db_writer.job_root().await? {
            failure = dispatch_step::first_error(failure, self.publish_offloads(db_id, db_writer, turns.offload(root), &mut replan, cancellation).await);
        }
        // A refused file is reported and tried again by a later pass, and a table apart is merged again, so an idle database is still owed one.
        dispatch_step::finish(dispatch_step::replan_after(replan, self.jobs.refuses(db_id)), failure)
    }

    async fn publish_artefacts(
        &self, db_id: Uuid, db_writer: &dyn JobWriter, root: JobRoot, replan: &mut bool, cancellation: &CancellationToken,
    ) -> Option<Anomaly> {
        let plan = self.jobs.artefact_plan(db_id, root).await;
        self.publish_plan(db_writer, "derived files", plan, replan, cancellation).await
    }

    async fn publish_offloads(
        &self, db_id: Uuid, db_writer: &dyn JobWriter, root: JobRoot, replan: &mut bool, cancellation: &CancellationToken,
    ) -> Option<Anomaly> {
        let plan = self.jobs.cold_offload_plan(db_id, root).await;
        self.publish_plan(db_writer, "cold offload", plan, replan, cancellation).await
    }

    /// Drives the complete-table rewrites owed by an explicit floor raise. A table that cannot be planned holds back no other, and
    /// its failure is given once they are through.
    pub async fn prune_history(&self, db_id: Uuid, writer: impl JobWriter, cancellation: &CancellationToken) -> Result<()> {
        let Some(root) = writer.job_root().await? else { return Ok(()) };
        let plan = self.jobs.pruning_plan(db_id, root).await?;
        self.publish_requests(&writer, plan.requests, cancellation).await?;
        unless_failed((), plan.unreadable)
    }

    async fn publish_requests(
        &self, db_writer: &dyn JobWriter, requests: Vec<JobRequest>, cancellation: &CancellationToken,
    ) -> Result<Vec<Decision>> {
        run_requests(self.jobs.askable(requests), cancellation, move |request, token| async move {
            self.publish_request(db_writer, &request, &token).await
        }).await
    }

    async fn publish_request(
        &self, db_writer: &dyn JobWriter, request: &JobRequest, cancellation: &CancellationToken,
    ) -> Result<Option<Decision>> {
        let mut renewals = Renewals::of(db_writer, self.jobs.monotonic());
        let reply = self.dispatch_held(request, &mut renewals, cancellation).await
            .and_then(|reply| reply.map(|reply| reply.answering(request)).transpose());
        if cancellation.is_cancelled() { return Ok(None); }
        let request = &renewals.held(request);
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => return self.publication_error(request, Attempt::Build, error),
        };
        let Some((attempt, result)) = publish_reply(db_writer, request, reply).await else { return Ok(None) };
        result.map(Some).or_else(|error| self.publication_error(request, attempt, error))
    }

    fn publication_error(&self, request: &JobRequest, attempt: Attempt, error: Anomaly) -> Result<Option<Decision>> {
        let overtaken = error.has_detail(public::LEDGER_OVERTAKEN);
        match dispatch_step::remote_failure(attempt, overtaken, error.code == crate::errors::JOB_LATE) {
            Failure::Superseded => {}
            Failure::ReportBuild => self.report_build_failure(request, &error),
            Failure::RefuseLate => self.jobs.note_refusal(request, &error),
            Failure::InspectRecord => self.record_error(request, error)?,
            Failure::Propagate => return Err(error),
        }
        Ok(None)
    }

    fn record_error(&self, request: &JobRequest, error: Anomaly) -> Result<()> {
        match record_failure(&request.job, &error) {
            RecordFailure::RefuseFiles => self.jobs.note_refusal(request, &error),
            RecordFailure::Replan => {
                tracing::warn!(job = ?request.job, code = error.code.name, "Publishing a cold manifest successor or an index section failed; the next pass plans it again");
            }
            RecordFailure::Propagate => return Err(error),
        }
        Ok(())
    }

    fn report_build_failure(&self, request: &JobRequest, error: &Anomaly) {
        self.jobs.note_refusal(request, error);
        if let JobKind::Compaction { table, output } = &request.job
            && let Ok(trie) = output.parse()
        {
            self.jobs.observer().failed(&crate::CompactionFailure::new(table, &trie, error));
        } else {
            tracing::warn!(job = ?request.job, code = error.code.name, "A job failed; the next pass plans it again");
        }
    }
}

impl DomainJobs {
    /// Local passes hold the same per-table slot through build, preparation and ordered publication as remote passes.
    pub async fn publish_local(
        &self, requests: Vec<JobRequest>, cancellation: &CancellationToken, writer: impl JobWriter,
    ) -> Result<Vec<Decision>> {
        let writer = &writer;
        run_requests(self.askable(requests), cancellation, move |request, token| async move {
            self.publish_built(writer, request, token).await
        }).await
    }

    async fn publish_built(
        &self, writer: &dyn JobWriter, request: JobRequest, token: CancellationToken,
    ) -> Result<Option<Decision>> {
        let (request, reply) = self.build_for(writer, &request, &token).await;
        let Some(reply) = self.unless_overtaken(&request, reply)? else { return Ok(None) };
        if token.is_cancelled() { return Ok(None); }
        let reply = reply.answering(&request).inspect_err(|error| self.note_refusal(&request, error))?;
        let Some((_, published)) = publish_reply(writer, &request, Some(reply)).await else { return Ok(None) };
        self.unless_overtaken(&request, published)
    }

    /// What came of `request`, or `None` where an erase overtook it. Any other failure is noted.
    fn unless_overtaken<T>(&self, request: &JobRequest, result: Result<T>) -> Result<Option<T>> {
        match result {
            Err(error) if error.has_detail(public::LEDGER_OVERTAKEN) => Ok(None),
            result => result.inspect_err(|error| self.note_refusal(request, error)).map(Some),
        }
    }

    /// Builds `request` in this process for `writer`, which renews the claims of its uploads. Gives the request under the end
    /// that they are held to, which the reply is published under.
    pub async fn build_for(
        &self, writer: &dyn JobWriter, request: &JobRequest, cancellation: &CancellationToken,
    ) -> (JobRequest, Result<JobReply>) {
        let mut renewals = Renewals::of(writer, self.monotonic());
        let reply = build_held(self, request, &mut renewals, cancellation).await;
        (renewals.held(request), reply)
    }
}

/// Hands what `reply` holds to the writer. `None` where there is nothing to publish.
async fn publish_reply(
    db_writer: &dyn JobWriter, request: &JobRequest, reply: Option<JobReply>,
) -> Option<(Attempt, Result<Decision>)> {
    match reply {
        Some(JobReply::Built(record)) => Some((
            Attempt::PublishRecord, db_writer.publish_job(&request.root, record, request.ledger.clone()).await,
        )),
        Some(JobReply::ColdOffloaded(offload)) => Some((
            Attempt::PublishOffload, db_writer.publish_cold_offload(&request.root, offload, request.ledger.clone()).await,
        )),
        Some(JobReply::NotOffered) | None => None,
    }
}

/// Whether a compaction was applied, where none of them failed.
fn applied(decisions: &Result<Vec<Decision>>) -> Option<bool> {
    decisions.as_ref().ok().map(|done| done.contains(&Decision::Applied))
}

/// What follows from the refusal `error` of the record of `job`.
fn record_failure(job: &JobKind, error: &Anomaly) -> RecordFailure {
    dispatch_step::record_failure(
        !crate::UnaccountedFile::refused_by(error).is_empty(),
        matches!(job, JobKind::Sections { .. }),
        matches!(job, JobKind::ColdSections { .. }),
        matches!(job, JobKind::ColdErasure { .. }),
    )
}

fn retirement_result(db_id: Uuid, owed: bool, result: Result<bool>) -> bool {
    let retry = match result {
        Ok(retry) => Some(retry),
        Err(error) => {
            tracing::warn!(%db_id, code = error.code.name, "A catalog owner's index stage retirement will retry");
            None
        }
    };
    dispatch_step::retirement_due(owed, retry)
}

/// The requests of `plan`, for one kind of `work`. What could not be planned is told by name and planned again by the next pass.
fn offered(work: &str, plan: Result<JobPlan>, replan: &mut bool) -> Vec<JobRequest> {
    let plan = plan.unwrap_or_else(|error| {
        *replan = true;
        tracing::warn!(work, code = error.code.name, "Could not plan the jobs of a database");
        JobPlan::default()
    });
    for (table, error) in &plan.unreadable {
        tracing::warn!(work, %table, code = error.code.name, "Could not plan the jobs of a table");
    }
    *replan = dispatch_step::revisit(*replan, plan.requests.len(), plan.unreadable.len());
    plan.requests
}

/// What came of the jobs of one pass: each decision, and the first failure.
#[derive(Default)]
struct Outcomes {
    decisions: Vec<Decision>,
    failure: Option<Anomaly>,
}

impl Outcomes {
    fn add(&mut self, result: Result<Option<Decision>>) {
        match result {
            Ok(decision) => self.decisions.extend(decision),
            Err(error) => self.failure = dispatch_step::first_error(self.failure.take(), Some(error)),
        }
    }

    fn finish(self) -> Result<Vec<Decision>> { dispatch_step::finish(self.decisions, self.failure) }
}

async fn run_requests<F>(
    requests: Vec<JobRequest>, cancellation: &CancellationToken,
    publish: impl Fn(JobRequest, CancellationToken) -> F,
) -> Result<Vec<Decision>>
where F: std::future::Future<Output = Result<Option<Decision>>> + Send {
    // A failed publication has no authority over independent queued requests.
    // Drain the finite plan while its owner still grants execution.
    let mut queued = std::collections::VecDeque::from(requests);
    let mut active = BTreeSet::new();
    let mut running = FuturesUnordered::new();
    let mut outcomes = Outcomes::default();
    let mut worked = false;
    loop {
        while dispatch_step::room(cancellation.is_cancelled(), running.len(), TABLE_CONCURRENCY) {
            // A pass that was asked to stop begins no further job once one of these is through, and ends those that run: a job
            // that was cut off would begin again from its start. What is queued is planned again.
            let Some(request) = next_request(&mut queued, &active, worked) else { break };
            let table = request.job.table().clone();
            active.insert(table.clone());
            let publication = publish(request, cancellation.child_token());
            running.push(async move { (table, publication.await) });
        }
        let Some((table, result)) = running.next().await else { break; };
        active.remove(&table);
        worked = true;
        outcomes.add(result);
    }
    outcomes.finish()
}

fn next_request(
    queued: &mut std::collections::VecDeque<JobRequest>, active: &BTreeSet<rtdb_storage_encoding::id::TableRef>, worked: bool,
) -> Option<JobRequest> {
    if dispatch_step::check_stop(worked, queued.len()) && rtdb_effects::act::stops() { return None; }
    let index = queued.iter().position(|request| !active.contains(request.job.table()))?;
    queued.remove(index)
}

async fn dispatch_remote(
    workers: &dyn JobWorkers, candidates: Vec<NodeId>, request: &JobRequest, renewals: &mut Renewals<'_>, untaken: &UntakenJobs,
    cancellation: &CancellationToken,
) -> Result<Option<JobReply>> {
    let mut unusable = None;
    for node in ranked(&request.affinity(), candidates) {
        crate::unless_closed(cancellation)?;
        let started = renewals.begin(request).await?;
        match workers.request(node.clone(), &started, renewals, cancellation).await {
            Ok(reply) => return Ok(Some(reply)),
            Err(error) => worker_failure(&node, request, error, &mut unusable)?,
        }
    }
    if let Some(error) = unusable { return Err(error); }
    untaken.count(&request.job);
    Ok(None)
}

fn worker_failure(node: &NodeId, request: &JobRequest, error: Anomaly, unusable: &mut Option<Anomaly>) -> Result<()> {
    match dispatch_step::retry_worker(
        error.category() == AnomalyCategory::Unavailable, error.code == crate::errors::UNUSABLE_REPLY,
    ) {
        dispatch_step::Retry::Away => {
            tracing::warn!(%node, code = error.code.name, "A worker did not take a job; trying the next");
        }
        // The next worker may have a different build.
        dispatch_step::Retry::Invalid => {
            tracing::error!(%node, job = ?request.job, code = error.code.name, "A worker gave an unusable reply; trying the next");
            *unusable = Some(error);
        }
        dispatch_step::Retry::Stop => return Err(error),
    }
    Ok(())
}

/// `workers` in descending rendezvous score for `affinity`.
fn ranked(affinity: &[u8], mut workers: Vec<NodeId>) -> Vec<NodeId> {
    workers.sort_by_cached_key(|node| std::cmp::Reverse(<[u8; 32]>::from(Sha256::new().chain_update(affinity).chain_update(node.as_uuid().as_bytes()).finalize())));
    workers
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn unrenewed() -> Renewals<'static> { Renewals::none(rtdb_effects::system::monotonic()) }

    struct Script {
        seen: std::sync::Mutex<Vec<NodeId>>,
        first_error: rtdb_value::error::Code,
    }

    #[async_trait::async_trait]
    impl JobWorkers for Script {
        async fn workers(&self, _: &StorageDomain) -> Result<Vec<NodeId>> {
            panic!("The caller supplies the candidates")
        }

        async fn request(&self, worker: NodeId, _: &JobRequest, _: &mut Renewals<'_>, _: &CancellationToken) -> Result<JobReply> {
            let mut seen = self.seen.lock().unwrap();
            seen.push(worker);
            if seen.len() == 1 {
                Err(rtdb_value::error::Anomaly::from_code(self.first_error.clone(), "Scripted refusal"))
            } else {
                Ok(JobReply::NotOffered)
            }
        }
    }

    #[tokio::test]
    async fn dispatch_overlaps_independent_tables_but_never_overtakes_a_job_of_the_same_table() {
        use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

        let request = |table, output| JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            held: Default::default(),
            job: JobKind::Compaction { table: TableRef::new("public", table), output: String::from(output) },
        };
        let requests = vec![request("left", "first"), request("left", "second"), request("right", "independent")];
        let first = tokio::sync::Semaphore::new(0);
        let independent = tokio::sync::Semaphore::new(0);
        let started = std::sync::Mutex::new(Vec::new());
        let cancellation = CancellationToken::new();
        let (first, independent, started) = (&first, &independent, &started);
        let mut dispatch = Box::pin(run_requests(requests, &cancellation, move |request, _| async move {
            let JobKind::Compaction { output, .. } = &request.job else { unreachable!() };
            started.lock().unwrap().push(output.clone());
            match output.as_str() {
                "first" => first.acquire().await.unwrap().forget(),
                "independent" => independent.acquire().await.unwrap().forget(),
                _ => {}
            }
            Ok(Some(Decision::Applied))
        }));
        assert!(futures::poll!(dispatch.as_mut()).is_pending());
        assert_eq!(&*started.lock().unwrap(), &["first", "independent"]);
        first.add_permits(1);
        assert!(futures::poll!(dispatch.as_mut()).is_pending());
        assert_eq!(&*started.lock().unwrap(), &["first", "independent", "second"]);
        independent.add_permits(1);
        assert_eq!(dispatch.await.unwrap(), vec![Decision::Applied; 3]);
    }

    #[tokio::test]
    async fn a_full_pass_admits_no_more_tables_until_publication_finishes() {
        let requests = (0..=TABLE_CONCURRENCY).map(|id| JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], rtdb_value::timestamp::Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            held: Default::default(),
            job: JobKind::Compaction {
                table: rtdb_storage_encoding::id::TableRef::new("public", format!("table_{id}")),
                output: id.to_string(),
            },
        }).collect();
        let cancellation = CancellationToken::new();
        let started = tokio::sync::Semaphore::new(0);
        let release = tokio::sync::Semaphore::new(0);
        let mut pass = Box::pin(run_requests(requests, &cancellation, |_, _| async {
            started.add_permits(1);
            release.acquire().await.unwrap().forget();
            Ok(Some(Decision::Applied))
        }));
        assert!(futures::poll!(pass.as_mut()).is_pending());
        assert_eq!(started.available_permits(), TABLE_CONCURRENCY);
        release.add_permits(1);
        assert!(futures::poll!(pass.as_mut()).is_pending());
        assert_eq!(started.available_permits(), TABLE_CONCURRENCY + 1);
        release.add_permits(TABLE_CONCURRENCY);
        assert_eq!(pass.await.unwrap(), vec![Decision::Applied; TABLE_CONCURRENCY + 1]);
    }

    #[tokio::test]
    async fn a_refusal_returns_after_later_requests_have_started() {
        let root = JobRoot::covering(1, 1, [0; 32], rtdb_value::timestamp::Timestamp::MIN, 1);
        let requests = (0..=TABLE_CONCURRENCY).map(|_| JobRequest::cold_offload(
            [1; 16], root, rtdb_fold_core::erasure::LedgerMark::empty(),
            rtdb_storage_encoding::id::TableRef::new("public", "same_table"),
        )).collect();
        let starts = std::sync::atomic::AtomicUsize::new(0);
        let starts = &starts;
        let result = run_requests(requests, &CancellationToken::new(), |_, token| async move {
            assert!(!token.is_cancelled());
            starts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(crate::closed())
        }).await;
        assert!(result.is_err());
        assert_eq!(starts.load(std::sync::atomic::Ordering::Relaxed), TABLE_CONCURRENCY + 1);
    }

    #[tokio::test]
    async fn a_job_advances_to_the_next_worker_only_past_one_that_is_away_or_gives_no_usable_reply() {
        use crate::jobs::{JobKind, JobRoot};
        use {rtdb_value::{error::{IncorrectKind, UnavailableKind}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
        let candidates = (1..=3).map(|id| NodeId::new(Uuid::from_u128(id)).unwrap()).collect::<Vec<_>>();
        let request = JobRequest {
            database_id: [1; 16],
            root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
            ledger: rtdb_fold_core::erasure::LedgerMark::empty(),
            held: Default::default(),
            job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: "unplanned".into() },
        };
        let order = ranked(&request.affinity(), candidates.clone());
        let untaken = UntakenJobs::default();
        let unavailable = Script { seen: Default::default(), first_error: Kind::Unavailable(UnavailableKind::Unavailable).code() };
        assert!(matches!(dispatch_remote(&unavailable, candidates.clone(), &request, &mut unrenewed(), &untaken, &CancellationToken::new()).await.unwrap(), Some(JobReply::NotOffered)));
        assert_eq!(&*unavailable.seen.lock().unwrap(), &order[..2]);
        let unusable = Script { seen: Default::default(), first_error: crate::errors::UNUSABLE_REPLY };
        assert!(matches!(dispatch_remote(&unusable, candidates.clone(), &request, &mut unrenewed(), &untaken, &CancellationToken::new()).await.unwrap(), Some(JobReply::NotOffered)));
        assert_eq!(&*unusable.seen.lock().unwrap(), &order[..2], "another build may give a record that can be used");
        let alone = Script { seen: Default::default(), first_error: crate::errors::UNUSABLE_REPLY };
        let refused = dispatch_remote(&alone, candidates[..1].to_vec(), &request, &mut unrenewed(), &untaken, &CancellationToken::new()).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::UNUSABLE_REPLY, "the planner is told, so that it does not ask for the same at once");
        let invalid = Script { seen: Default::default(), first_error: Kind::Incorrect(IncorrectKind::Invalid).code() };
        assert!(dispatch_remote(&invalid, candidates, &request, &mut unrenewed(), &untaken, &CancellationToken::new()).await.is_err());
        assert_eq!(&*invalid.seen.lock().unwrap(), &order[..1]);
        assert!(untaken.totals().iter().all(|(_, count)| *count == 0), "each job had a worker that answered");
    }

    #[tokio::test]
    async fn a_job_that_no_worker_takes_counts_for_its_kind_alone() {
        use {rtdb_value::{error::UnavailableKind, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
        let worker = NodeId::new(Uuid::from_u128(1)).unwrap();
        let root = JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1);
        let ledger = rtdb_fold_core::erasure::LedgerMark::empty();
        let table = TableRef::new("public", "docs");
        let offload = JobRequest::cold_offload([1; 16], root, ledger.clone(), table.clone());
        let erasure = JobRequest::cold_erasure([1; 16], root, ledger, table, "manifest".into());
        let untaken = UntakenJobs::default();
        for request in [&erasure, &offload, &erasure] {
            let away = Script { seen: Default::default(), first_error: Kind::Unavailable(UnavailableKind::Unavailable).code() };
            assert!(dispatch_remote(&away, vec![worker.clone()], request, &mut unrenewed(), &untaken, &CancellationToken::new()).await.unwrap().is_none());
        }
        assert_eq!(untaken.totals(), [
            ("compaction", 0), ("artefact", 0), ("sections", 0), ("cold_offload", 1), ("cold_sections", 0), ("cold_erasure", 2),
        ]);
    }

    #[tokio::test]
    async fn cold_offload_requests_serialize_per_table_with_compaction_jobs() {
        use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

        let root = JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1);
        let ledger = rtdb_fold_core::erasure::LedgerMark::empty();
        let table_a = TableRef::new("public", "alpha");
        let table_b = TableRef::new("public", "beta");
        let requests = vec![
            JobRequest {
                database_id: [1; 16], root, ledger: ledger.clone(), held: Default::default(),
                job: JobKind::Compaction { table: table_a.clone(), output: "l01-r20260101-b01".into() },
            },
            JobRequest::cold_offload([1; 16], root, ledger.clone(), table_a),
            JobRequest::cold_offload([1; 16], root, ledger, table_b),
        ];
        let gate = tokio::sync::Semaphore::new(0);
        let started = std::sync::Mutex::new(Vec::new());
        let cancellation = CancellationToken::new();
        let (gate, started) = (&gate, &started);
        let mut dispatch = Box::pin(run_requests(requests, &cancellation, move |request, _| async move {
            let label = match &request.job {
                JobKind::Compaction { table, .. } => format!("compact:{}", table.table),
                JobKind::ColdOffload { table } => format!("offload:{}", table.table),
                _ => unreachable!(),
            };
            started.lock().unwrap().push(label.clone());
            if label == "compact:alpha" {
                gate.acquire().await.unwrap().forget();
            }
            Ok(Some(Decision::Applied))
        }));
        assert!(futures::poll!(dispatch.as_mut()).is_pending());
        assert_eq!(&*started.lock().unwrap(), &["compact:alpha", "offload:beta"]);
        gate.add_permits(1);
        assert_eq!(dispatch.await.unwrap(), vec![Decision::Applied; 3]);
        assert_eq!(&*started.lock().unwrap(), &["compact:alpha", "offload:beta", "offload:alpha"]);
    }

}
