//! The seated side of a shard (SHARD-v2 R4): the writer of a shard that placement seats on a node other than its database's
//! home, which runs on that node over the shard's own Logkeeper database and reaches home through a [`HomeSide`] (the
//! peer front's `rtdb.shard.v1.ShardPort`).
//!
//! Seating is level-triggered. Home's placement, written by the `Place` that gave the shard its ranges (or the failover's
//! after it) under the seat fence, is the one durable truth: [`assigned`] reads which shards it assigns to a node at which
//! epoch, and [`ShardNode::reconcile`] compares that with the writers the node runs ([`plan`]) and starts or stops the
//! difference. Nothing else starts or stops a seated writer. It is called on node start, on a wake, on every placement
//! change the node observes, and by a nudge that follows a split, merge or transfer, which is an optimisation only: a nudge
//! that is lost is made up by the next pass.
//!
//! A stop does not have to arrive for a transfer to be safe. The new seat's [`ShardDatabases::take_over`] fences the old
//! writer's segment, and home's grant under the new epoch refuses its old one (V9): the old writer's batches are refused
//! `stale` or fail on the fenced log whether or not its node ever hears of the transfer.
//!
//! The start rule is [`starts_on`](crate::multi::sharded::starts_on) as home's wake applies it to the shards it runs in
//! process: a node starts exactly the shards seated on it, and an unseated shard starts on no node but home's, which seats
//! it first. At N = 1 no placement exists, so nothing is assigned and nothing runs.

use std::{collections::{BTreeMap, VecDeque}, future::Future, pin::Pin, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::{Limits, UnpublishedBudget, roots::{Catalogs, empty}, shard_catalog_id},
    head::HeadState,
    history::ShardPlacement,
};
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_tx::transact::{GuardedWrite, Receipt, TransactState};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Lsn, Version}, error::{Anomaly, ConflictKind, Kind, Result}, timestamp::Timestamp};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::catalog_flush::CatalogFlush;
use super::home_side::HomeSide;
use crate::multi::own::own_log::{OwnLogPort, ShardDatabases, own_tail};
use crate::CommittedFrame;
use crate::multi::remote::peers::{DatabaseHeads, HomeView, ParticipantHead, ParticipantHeads};
use crate::multi::remote::topology::{adopt_over, adopt_over_lost, received_handoff};
use crate::multi::sharded::{clears_named_floor, starts_on, trim_due};
use crate::multi::topology::{StreamTail, global_records, invalid, split_receiver_base};
use crate::{Bound, ClaimOpener, FamilyClosure, JobsReport, ScopeJobs, ShardFlush, ShardPort, ShardRoot, ShardWriter, ShardWriterParts, TokenClaims, UnpublishedGate};
use rtdb_writer::due::OwedScope;
use rtdb_writer::{WriterCore, flush::Publications};

/// How long a seated writer waits before it asks home again after a refused or lost call.
const HOME_RETRY: Duration = Duration::from_millis(250);

/// Backstop for a seated owner's durable scope work.
const SCOPE_RETRY: Duration = Duration::from_secs(5);

/// What placement assigns a node for one shard: the epoch it holds it under and the database its stream lives in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Assigned {
    pub epoch: u64,
    pub database: Uuid,
}

/// Every shard `placement` assigns to `node`: a placed shard other than home, with places, whose seat is `node` and whose
/// stream lives in a database of its own. The start rule is [`starts_on`], the one home's wake applies.
pub fn assigned(placement: &ShardPlacement, node: &str) -> BTreeMap<ShardId, Assigned> {
    placement.shards()
        .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty())
        .filter(|shard| starts_on(Some(node), placement.seat_of(*shard)))
        .filter_map(|shard| {
            let epoch = placement.epoch(shard)?;
            let database = placement.stream_of(shard)?.database();
            Some((shard, Assigned { epoch, database }))
        })
        .collect()
}

/// What one reconcile pass does: the shards to start (a shard whose epoch changed starts again under the new one) and the
/// shards to stop.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub start: Vec<(ShardId, Assigned)>,
    pub stop: Vec<ShardId>,
}

/// The difference between what is `assigned` and what `running` holds, by shard and epoch.
pub fn plan(assigned: &BTreeMap<ShardId, Assigned>, running: &BTreeMap<ShardId, u64>) -> Plan {
    let stop = running.iter().filter(|(shard, epoch)| assigned.get(*shard).is_none_or(|seat| seat.epoch != **epoch)).map(|(shard, _)| *shard).collect();
    let start = assigned.iter().filter(|(shard, seat)| running.get(*shard) != Some(&seat.epoch)).map(|(shard, seat)| (*shard, *seat)).collect();
    Plan { start, stop }
}

use crate::{multi::erase_runs::{self, Admission, Authority, EraseRuns}, owner::{reply::Reply as WriteReply, writer::{ParkedWrite, RENEW_EVERY, ShardRequest, WriteOutcome}}};

type WriterJob = Box<dyn for<'a> FnOnce(&'a mut ShardWriter) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Send>;

enum Command {
    RetireIndexStage {
        epoch: u64,
        through: Version,
        table: rtdb_value::id::TableRef,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
        answer: oneshot::Sender<Result<bool>>,
    },
    Transact { work: Vec<(GuardedWrite, WriteReply)>, answered: oneshot::Sender<()> },
    With(WriterJob),
}

/// `job` as a [`WriterJob`], which fixes the lifetime of the writer it borrows for its closure.
fn writer_job<F>(job: F) -> WriterJob
where
    F: for<'a> FnOnce(&'a mut ShardWriter) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Send + 'static,
{
    Box::new(job)
}

fn gone() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_WRITER_TASK, "The seated shard writer stopped".to_owned())
}

/// The way to a running seated writer, which outlives the lock the node's table is held under.
#[derive(Clone)]
pub struct ShardHandle {
    commands: mpsc::UnboundedSender<Command>,
    coordinator: ShardId,
    erase_runs: Arc<EraseRuns>,
}

impl ShardHandle {
    /// Runs `requests` on the shard writer and answers each, in order.
    pub async fn transact(&self, requests: Vec<GuardedWrite>) -> Result<Vec<Result<Receipt>>> {
        let empty = requests.is_empty();
        let mut work = Vec::with_capacity(requests.len());
        let mut answers = Vec::with_capacity(requests.len());
        for request in requests {
            let (reply, answer) = oneshot::channel();
            answers.push(answer);
            let reply = match erase_runs::scoped_run(self.coordinator, &request) {
                Some(key) => match self.erase_runs.admit(key, &request, Authority::Plain, reply) {
                    Admission::Join => continue,
                    Admission::Start(run) => WriteReply::Tracked(Box::new(run)),
                    Admission::Separate(reply) => WriteReply::Receipt(reply),
                },
                None => WriteReply::Receipt(reply),
            };
            work.push((request, reply));
        }
        if empty || !work.is_empty() {
            let (answered, completion) = oneshot::channel();
            self.commands.send(Command::Transact { work, answered }).map_err(|_| gone())?;
            completion.await.map_err(|_| gone())?;
        }
        futures::future::try_join_all(answers).await.map_err(|_| gone())
    }

    /// Dispatches a lease operation on the current seated writer's task.
    pub async fn owner_lease(&self, epoch: u64, action: crate::OwnerLeaseAction) -> Result<crate::OwnerLeaseAnswer> {
        self.with_writer(move |writer| Box::pin(async move { writer.owner_lease(epoch, action).await })).await?
    }

    pub async fn retire_index_stage(
        &self, epoch: u64, through: Version, table: rtdb_value::id::TableRef,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    ) -> Result<bool> {
        let (answer, received) = oneshot::channel();
        self.commands.send(Command::RetireIndexStage { epoch, through, table, jobs, answer }).map_err(|_| gone())?;
        received.await.map_err(|_| gone())?
    }

    /// Runs `job` over the shard writer between two of its batches and answers what it returns: the one way the node's
    /// host reaches the writer it owns (a router witness report reads the writer's state).
    pub async fn with_writer<R: Send + 'static>(
        &self, job: impl for<'a> FnOnce(&'a mut ShardWriter) -> Pin<Box<dyn Future<Output = R> + Send + 'a>> + Send + 'static,
    ) -> Result<R> {
        let (reply, answer) = oneshot::channel();
        let job = writer_job(move |writer| Box::pin(async move {
            let _ = reply.send(job(writer).await);
        }));
        self.commands.send(Command::With(job)).map_err(|_| gone())?;
        answer.await.map_err(|_| gone())
    }
}

/// A shard writer running on its seat: its own task, which folds what home forwards and answers the requests sent to it.
/// Dropping it stops intake and withdraws parked erases; the new seat's takeover fences it.
pub struct RunningShard {
    epoch: u64,
    database: Uuid,
    handle: ShardHandle,
    stop: CancellationToken,
    _task: tokio::task::JoinHandle<()>,
}

impl RunningShard {
    /// Runs `writer`, whose port reaches `home`, as its own task.
    pub fn spawn(writer: ShardWriter, home: Arc<dyn HomeSide>, database: Uuid) -> Self { Self::spawn_flushing(writer, home, database, None, None) }

    /// [`Self::spawn`] whose task flushes the shard when its own frames above its root exceed `U` (SHARD-v2 §2, V10) and
    /// publishes the root to home through `flushing`.
    pub(crate) fn spawn_flushing(
        writer: ShardWriter, home: Arc<dyn HomeSide>, database: Uuid, flushing: Option<Flushing>, scope: Option<ScopeJobs>,
    ) -> Self {
        let (commands, queue) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let epoch = writer.epoch();
        let coordinator = writer.shard();
        let task = tokio::spawn(drive(writer, home, queue, stop.clone(), flushing, scope));
        Self { epoch, database, handle: ShardHandle { commands, coordinator, erase_runs: Arc::new(EraseRuns::default()) }, stop, _task: task }
    }

    /// The epoch this writer holds its shard under.
    pub fn epoch(&self) -> u64 { self.epoch }

    /// The database the shard's stream lives in.
    pub fn database(&self) -> Uuid { self.database }

    /// The way to the writer's task.
    pub fn handle(&self) -> ShardHandle { self.handle.clone() }

    /// Stops the task between two batches.
    pub fn halt(&self) { self.stop.cancel(); }

    /// Whether the task has ended.
    pub fn ended(&self) -> bool { self.handle.commands.is_closed() }
}

impl Drop for RunningShard {
    fn drop(&mut self) { self.halt(); }
}

/// The task of a seated writer: it takes what home pushes it (the global records and the frames home appends on its
/// behalf) as the lane of an in-process shard does, and runs the requests it is sent, one batch at a time.
async fn drive(
    mut writer: ShardWriter, home: Arc<dyn HomeSide>, mut queue: mpsc::UnboundedReceiver<Command>, stop: CancellationToken,
    flushing: Option<Flushing>, scope: Option<ScopeJobs>,
) {
    let mut seen = home.pushed().await.unwrap_or(0);
    let mut obligation_due = true;
    let mut obligation_retry = tokio::time::interval(HOME_RETRY);
    obligation_retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut scope_timer = tokio::time::interval(SCOPE_RETRY);
    scope_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The flush home owes the seat (SHARD-v2 R60 S3) is pulled likewise, where the seat flushes its own root.
    let mut flush_due = flushing.is_some();
    let mut adoption_due = flushing.is_some();
    // The named history holds home's floor mail hands every owner (R76), pulled on start, so a seat that took over keeps what its
    // predecessor's stream holds and takes what it missed, and at every wake; a pull that failed is asked again after `HOME_RETRY`.
    let mut floors_due = true;
    let mut parked: VecDeque<(ShardRequest, WriteReply, ParkedWrite)> = VecDeque::new();
    let erase_wake = tokio::time::sleep(RENEW_EVERY);
    tokio::pin!(erase_wake);
    let mut quota_restatements = crate::owner::writer::quota_restatement_timer();
    // What home owes the seat is pulled on start (an edit a predecessor appended and never acknowledged is redelivered) and at
    // every wake; one that failed is asked again after `HOME_RETRY`.
    let mut staging_due = true;
    loop {
        if let (true, Some(flushing)) = (adoption_due, flushing.as_ref()) {
            adoption_due = match flushing.finish_flushed_adoption(&mut writer).await {
                Ok(()) => false,
                Err(error) => {
                    tracing::warn!(code = %error.code, "The seated receiver will retry its flushed adoption");
                    true
                }
            };
        }
        if staging_due {
            staging_due = deliver_staging(&mut writer, home.as_ref()).await.is_err();
        }
        if let (true, Some(flushing)) = (flush_due, flushing.as_ref()) {
            flush_due = deliver_flush(&mut writer, home.as_ref(), flushing).await.is_err();
        }
        if floors_due {
            floors_due = deliver_floors(&mut writer, home.as_ref()).await.is_err();
        }
        let quota_parent = writer.quota_parent_owner();
        let expiry = writer.row_expiry_delay();
        let has_parked = !parked.is_empty();
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            _ = obligation_retry.tick(), if obligation_due => {
                obligation_due = match writer.catch_up().await {
                    Ok(()) => false,
                    Err(error) => {
                        tracing::debug!(code = %error.code, shard = writer.shard().0, "A seated owner will retry its Xact obligations");
                        true
                    }
                };
            }
            closed = futures::future::poll_fn(|cx| {
                parked.iter_mut().position(|(_, reply, _)| reply.poll_closed(cx).is_ready())
                    .map_or(std::task::Poll::Pending, std::task::Poll::Ready)
            }), if has_parked => {
                let (_, _, pending) = parked.remove(closed).expect("a cancelled erase");
                writer.abandon_scoped(pending).await;
            }
            () = &mut erase_wake, if has_parked => {
                erase_wake.set(tokio::time::sleep(RENEW_EVERY));
                for _ in 0..parked.len() {
                    let (request, reply, pending) = parked.pop_front().expect("a queued erase");
                    if reply.is_closed() {
                        writer.abandon_scoped(pending).await;
                        continue;
                    }
                    match writer.resume_scoped(&request, pending).await {
                        WriteOutcome::Parked(pending) => parked.push_back((request, reply, pending)),
                        WriteOutcome::Answered(result) => reply.send(result),
                    }
                }
                after_writer_batch(&mut writer, flushing.as_ref()).await;
            }
            _ = quota_restatements.tick(), if quota_parent.is_some() => {
                if let Some(parent) = quota_parent {
                    match writer.restate_requested_quota(parent).await {
                        Ok(true) => {
                            if let Some(flushing) = &flushing {
                                flushing.enforce(&mut writer).await;
                            }
                        }
                        Ok(false) => {}
                        Err(error) => tracing::debug!(code = %error.code, shard = writer.shard().0, "The volatile holder will retry its restatement"),
                    }
                }
            }
            _ = scope_timer.tick(), if scope.is_some() => {
                if let Some(jobs) = &scope
                    && let Err(error) = run_owner_scope_jobs(&mut writer, jobs, flushing.as_ref()).await
                {
                    tracing::debug!(code = %error.code, shard = writer.shard().0, "The seated owner will retry its scope jobs");
                }
            }
            () = tokio::time::sleep(HOME_RETRY), if staging_due || flush_due || adoption_due => {}
            () = tokio::time::sleep(HOME_RETRY), if floors_due => {}
            () = async { tokio::time::sleep(expiry.expect("an armed expiry")).await }, if expiry.is_some() => {
                match writer.sweep_row_expiry_page().await {
                    Ok(true) => {
                        if let Some(flushing) = &flushing {
                            flushing.enforce(&mut writer).await;
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "The seated owner's row expiry sweep will retry");
                        writer.defer_row_expiry();
                    }
                }
            }
            pushed = home.pushed_after(seen) => match pushed {
                Ok(next) => {
                    seen = next;
                    staging_due = true;
                    flush_due = flushing.is_some();
                    adoption_due = flushing.is_some();
                    floors_due = true;
                    if let Err(error) = writer.catch_up().await {
                        obligation_due = true;
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard writer did not fold what home forwarded");
                    } else {
                        obligation_due = false;
                    }
                    // SHARD-v2 R60 §3: a `Restored` home shipped leaves this owner's escrow fold due; a failure leaves it due.
                    if let Err(error) = writer.fold_after_restore().await {
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard writer did not fold its headroom after a restore");
                    }
                    calibrate(&mut writer).await;
                    if has_parked {
                        erase_wake.set(tokio::time::sleep(Duration::ZERO));
                    }
                }
                Err(error) => {
                    tracing::debug!(code = %error.code, shard = writer.shard().0, "Home did not answer a seated shard writer; it asks again");
                    tokio::time::sleep(HOME_RETRY).await;
                }
            },
            command = queue.recv() => match command {
                Some(Command::Transact { work, answered }) => {
                    let (requests, replies): (Vec<_>, Vec<_>) = work.into_iter().map(|(request, reply)| (ShardRequest::Plain(request), reply)).unzip();
                    let outcomes = writer.run_queued(&requests).await;
                    for ((request, reply), outcome) in requests.into_iter().zip(replies).zip(outcomes) {
                        match outcome {
                            WriteOutcome::Parked(pending) => parked.push_back((request, reply, pending)),
                            WriteOutcome::Answered(answer) => reply.send(answer),
                        }
                    }
                    let _ = answered.send(());
                    after_writer_batch(&mut writer, flushing.as_ref()).await;
                }
                Some(Command::RetireIndexStage { epoch, through, table, jobs, answer }) => {
                    let result = async {
                        let flushing = flushing.as_ref().ok_or_else(gone)?;
                        if writer.epoch() != epoch {
                            return Err(crate::stale("A different tenure holds the catalog"));
                        }
                        if home.mark(through, None).await? < through {
                            return Err(crate::stale("Home's mark does not cover the ordered expiry"));
                        }
                        writer.catch_up().await?;
                        if writer.fenced() {
                            return Err(crate::stale("Home fenced this catalog owner"));
                        }
                        let owed = writer.retire_index_sections(&jobs, &table).await?;
                        flushing.publish(&mut writer).await?;
                        Ok(owed)
                    }.await;
                    let _ = answer.send(result);
                }
                Some(Command::With(job)) => {
                    job(&mut writer).await;
                    calibrate(&mut writer).await;
                    // R60 RE5(a): a purge completion the node's report logged is witnessed only from a durable root that records
                    // it, so the seat writes its root; one that fails is asked again after the next command.
                    if let Some(flushing) = &flushing && writer.purge_root_owed()
                        && let Err(error) = flushing.publish(&mut writer).await
                    {
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard did not root its logged purge; the next command asks again");
                    }
                }
                None => break,
            },
        }
    }
    for (_, reply, pending) in parked {
        writer.abandon_scoped(pending).await;
        reply.send(Err(gone()));
    }
}

async fn after_writer_batch(writer: &mut ShardWriter, flushing: Option<&Flushing>) {
    if let Err(error) = writer.fold_after_restore().await {
        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard writer did not fold its headroom after a restore");
    }
    if let Some(flushing) = flushing {
        flushing.enforce(writer).await;
    }
    calibrate(writer).await;
}

/// Appends to `writer`'s own stream the staging-root edits home owes its seat and acknowledges them (SHARD-v2 R37, R57 §7).
///
/// Home built each edit on its own ground from this owner's durable head and posted it ([`crate::Home::post_staging`]); the seat pulls it
/// with `StagingWork`, orders it as a control entry of its stream ([`ShardWriter::commit_staging_edit`]) and only then acknowledges
/// it with `StagingDone`, so the verb that posted it answers once the part is durable at its owner. Delivery is idempotent by
/// edit: one whose result this root already is lands nothing and is acknowledged (a seat that crashed after its append and before
/// its acknowledgement, or a reply lost), and one that no longer applies because the root moved is acknowledged without an append
/// (the verb reads the owner's head and refuses retryably). Any other failure acknowledges what was done and leaves the rest owed.
pub(crate) async fn deliver_staging(writer: &mut ShardWriter, home: &dyn HomeSide) -> Result<usize> {
    let (shard, epoch) = (writer.shard(), writer.epoch());
    let work = home.staging_work(shard, epoch).await?;
    let mut settled = Vec::with_capacity(work.len());
    let mut failure = None;
    for delivery in work {
        let outcome = match delivery.edit() {
            Ok(edit) => writer.commit_staging_edit(edit, delivery.lease_cutoff).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(()) => settled.push(delivery.id),
            Err(error) if error.is(&Kind::Conflict(ConflictKind::PublicationMoved)) => settled.push(delivery.id),
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let delivered = settled.len();
    if !settled.is_empty() {
        home.staging_done(shard, epoch, settled).await?;
    }
    match failure {
        Some(error) => {
            tracing::warn!(code = %error.code, shard = shard.0, "A seated shard did not append a staging edit home owes it; it asks again");
            Err(error)
        }
        None => Ok(delivered),
    }
}

/// Keeps in `writer`'s own stream the named history holds home's floor mail hands every owner (R76) and acknowledges them.
///
/// The seat pulls the whole set with `FloorWork`, appends what its head lacks and the releases of what the set no longer names as one
/// control entry of its stream ([`ShardWriter::take_named_floors`]), and only then answers the set's stamp with `FloorDone`, so the hold
/// that posted it is admitted, or the release done, once this owner's floor is durable. Idempotent: a head that keeps the set appends
/// nothing, so a repeat after a lost reply or a crash before the acknowledgement lands once. A failure acknowledges nothing and is
/// asked again.
pub(crate) async fn deliver_floors(writer: &mut ShardWriter, home: &dyn HomeSide) -> Result<()> {
    let (shard, epoch) = (writer.shard(), writer.epoch());
    let floors = home.floor_work(shard, epoch).await?;
    if let Err(error) = writer.take_named_floors(&floors).await {
        tracing::warn!(code = %error.code, shard = shard.0, "A seated shard did not take the named history holds home owes it; it asks again");
        return Err(error);
    }
    home.floor_done(shard, epoch, floors.through).await
}

/// Answers the flush home owes `writer`'s seat (SHARD-v2 R60 S3): the seat folds what home appended on its behalf, flushes its
/// writer and publishes the root to home's root of roots ([`Flushing::publish`]), which is the answer: home settles the due once
/// its root of roots lists a root that covers it. A seat whose listed root already holds everything its writer applied publishes
/// that root again rather than write an equal one: home's root of roots may not list it yet (a home that took over). Answers the
/// due it pulled, `None` where home owes none. A flush that fails leaves the due posted, and the seat asks again.
pub(crate) async fn deliver_flush(writer: &mut ShardWriter, home: &dyn HomeSide, flushing: &Flushing) -> Result<Option<Version>> {
    let (shard, epoch) = (writer.shard(), writer.epoch());
    let Some(through) = home.flush_work(shard, epoch, None).await?.through else { return Ok(None) };
    if let Err(error) = flush_seat(writer, home, flushing).await {
        tracing::warn!(code = %error.code, shard = shard.0, through = through.0,
            "A seated shard did not flush through the version home owes it; it asks again");
        return Err(error);
    }
    Ok(Some(through))
}

/// Folds what home appended on the seat's behalf, then publishes a new root of `writer`, or the listed one where it holds
/// everything the writer applied.
async fn flush_seat(writer: &mut ShardWriter, home: &dyn HomeSide, flushing: &Flushing) -> Result<()> {
    let (shard, epoch) = (writer.shard(), writer.epoch());
    writer.catch_up().await?;
    let reach = writer.last_frame().map_or(writer.applied_through(), |(version, _)| version.max(writer.applied_through()));
    match flushing.flush.listed.at(epoch).filter(|root| root.frontier >= reach) {
        Some(root) => home.publish_shard_root(shard, epoch, root).await.map(drop),
        None => flushing.publish(writer).await,
    }
}

/// Replays the owner's durable work at seat start and on its retry timer.
async fn run_owner_scope_jobs(writer: &mut ShardWriter, jobs: &ScopeJobs, flushing: Option<&Flushing>) -> Result<()> {
    writer.catch_up().await?;
    for due in writer.scheduled_scope_jobs(jobs).await? {
        let report = writer.run_scope_job(&due, jobs).await?;
        if due.job == OwedScope::Compaction && !report.waiting {
            rerooted(writer, flushing, Version(due.erase), report).await?;
        }
    }
    Ok(())
}

/// A seat reroots only when Home's durable listing still holds this erase's older rows.
async fn rerooted(writer: &mut ShardWriter, flushing: Option<&Flushing>, erase: Version, report: JobsReport) -> Result<JobsReport> {
    use crate::{CompactionDebt, owner::writer::listed_compaction_debt};
    let Some(flushing) = flushing else { return Ok(JobsReport { waiting: true, ..report }) };
    let (home, _) = flushing.trim.view.view().await?;
    let debt = listed_compaction_debt(&home, writer.head(), writer.shard(), erase).await?;
    if debt == CompactionDebt::Reroot {
        flushing.publish(writer).await?;
        let listed = flushing.flush.listed.at(writer.epoch());
        if listed.is_none() {
            return Ok(JobsReport { waiting: true, ..report });
        }
        let (home, _) = flushing.trim.view.view().await?;
        let debt = listed_compaction_debt(&home, writer.head(), writer.shard(), erase).await?;
        return Ok(JobsReport { waiting: report.waiting || debt != CompactionDebt::Clean, ..report });
    }
    Ok(JobsReport { waiting: report.waiting || debt != CompactionDebt::Clean, ..report })
}

/// One pass of the seated owner's exact-cosine calibration (SHARD-v2 ix-routers): the shard's own node measures and publishes the
/// generations of the places it owns, through its own router port under its own seat epoch, as a shard of home's process does. It
/// costs nothing while no activation or adoption made one due. A pass that fails is asked again at the next command.
async fn calibrate(writer: &mut ShardWriter) {
    if let Err(error) = writer.calibrate_routers(&|| false).await {
        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard's router calibration did not finish; the next command asks it again");
    }
}

/// What a seated shard's task flushes with: its flush and its `U` account (SHARD-v2 §2, V10).
pub(crate) struct Flushing {
    pub(crate) flush: Arc<SeatedFlush>,
    pub(crate) gate: Arc<UnpublishedGate>,
    /// The version of the shard's `Stream`: a root above it covers frames of its own log.
    pub(crate) since: Version,
    /// The trim of the shard's own log below the root home lists.
    pub(crate) trim: SeatedTrim,
}

impl Flushing {
    async fn finish_flushed_adoption(&self, writer: &mut ShardWriter) -> Result<()> {
        writer.catch_up().await?;
        let Some((place, givers)) = writer.pending_flushed_adoption() else { return Ok(()) };
        let home_log = self.trim.databases.reader(self.flush.database).await?;
        let epoch = self.flush.home.home_epoch().await?;
        writer.supply_staging(Some((self.flush.staging)(epoch, Lsn(home_log.next().0))));
        let carried = writer.stage_flushed_adoption(self.trim.databases.as_ref(), self.flush.database, place, &givers).await;
        writer.supply_staging(None);
        if carried? {
            self.publish(writer).await?;
        }
        writer.append_flushed_adoption(place, givers).await?;
        self.publish(writer).await
    }

    /// Flushes `writer` and publishes its root when its own frames above its root exceed `U`. A flush that fails is asked
    /// again after the next batch, as a shard of home's process asks it again.
    async fn enforce(&self, writer: &mut ShardWriter) {
        if !self.gate.must_flush() {
            return;
        }
        if let Err(error) = self.publish(writer).await {
            tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard's flush did not finish; the next batch asks it again");
        }
    }

    /// Flushes `writer` and publishes its root, then trims the shard's own log below the root home lists: what a flush the
    /// `U` account made due does, and what a compaction does whose root still holds a purged unit's older anchor row
    /// (SHARD-v2 §5.1 §2).
    async fn publish(&self, writer: &mut ShardWriter) -> Result<()> {
        let through = writer.applied_through();
        let root = self.flush.flush(writer, through).await?;
        if root.frontier > self.since {
            self.gate.rooted(&root);
        }
        self.trim(writer).await;
        Ok(())
    }
}

impl Flushing {
    /// Trims the shard's own log below the root home lists, if one is ([`SeatedTrim::after`]).
    async fn trim(&self, writer: &ShardWriter) {
        self.trim.after(&self.flush.listed, writer, self.flush.home.as_ref()).await;
    }
}

/// The root home's root of roots lists for a seated shard, with the seat epoch it was published at: set only by the flush that
/// saw `PublishShardRoot` answer that home lists it, and read back only for that seat's epoch.
#[derive(Default)]
pub(crate) struct ListedRoot(std::sync::Mutex<Option<(u64, ShardRoot)>>);

impl ListedRoot {
    /// Records that home lists `root`, published at `epoch`.
    pub(crate) fn record(&self, epoch: u64, root: &ShardRoot) {
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = Some((epoch, root.clone()));
    }

    /// The listed root, if it was published at `epoch`, the seat's: what a trim of the shard's own log relies on.
    pub(crate) fn at(&self, epoch: u64) -> Option<ShardRoot> {
        self.0.lock().unwrap_or_else(|error| error.into_inner()).as_ref().filter(|(held, _)| *held == epoch).map(|(_, root)| root.clone())
    }
}

/// The trim of a seated shard's own log (SHARD-v2 R1, SHARD-v1 §8 "Trim, stage 2"): the shard's own database, which only the
/// holder of the seat trims, below the root home lists, through the database's one journalled drop
/// ([`ShardDatabases::trim`], `drop_journalled_segment`), so the settled extents tile the log and the collection evidence the
/// shard's history floor receipt waits for advances, as it does for a shard home runs.
pub(crate) struct SeatedTrim {
    view: Arc<dyn HomeView>,
    pub(crate) databases: Arc<dyn ShardDatabases>,
    pub(crate) database: Uuid,
    /// The version of the shard's `Stream`: a root at or below it covers none of the shard's own log.
    pub(crate) since: Version,
    /// The `through` of the last trim, so a root is trimmed below once.
    pub(crate) trimmed: std::sync::Mutex<Option<Lsn>>,
}

impl SeatedTrim {
    pub(crate) fn new(databases: Arc<dyn ShardDatabases>, view: Arc<dyn HomeView>, database: Uuid, since: Version) -> Self {
        Self { view, databases, database, since, trimmed: std::sync::Mutex::new(None) }
    }

    /// Trims below the root `listed` holds for `writer`'s epoch.
    ///
    /// - It trims below a **listed** root only: `listed` holds the root once `PublishShardRoot` answered that home's durable
    ///   root of roots lists it, and nothing before.
    /// - It trims only for the seat that listed it: the root is held with the epoch it was published at, and a writer of any
    ///   other epoch trims nothing. After a transfer the new seat's takeover fences the database's old segments as well.
    /// - The floors are home's trim's ([`trim_due`](crate::multi::sharded::trim_due)): a reader pinned on the shard, the shard's `Stream`
    ///   and the last trim, and the X9 bound: while the shard coordinates a transaction whose participants' copies are not
    ///   all durable, the coordinator holds the root's trim until the participant streams or published roots cover the transaction.
    ///   Unavailable evidence prevents trimming. The history floor and the compaction horizon
    ///   the root records already stand below the pins (`reader_lease_floor`).
    ///
    /// A trim that fails drops nothing and fails nothing: the next flush tries again.
    pub(crate) async fn after(&self, listed: &ListedRoot, writer: &ShardWriter, home: &dyn HomeSide) {
        let Some(root) = listed.at(writer.epoch()) else { return };
        let last = *self.trimmed.lock().unwrap_or_else(|error| error.into_inner());
        if !trim_due(&root, self.since, last, false, None) {
            return;
        }
        let (head, open) = match self.trim_evidence(home, writer.shard(), root.frontier).await {
            Ok(Some(evidence)) => evidence,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(code = %error.code, shard = writer.shard().0,
                    "The shard could not read trim evidence; the next flush tries again");
                return;
            }
        };
        let reader = writer.reader();
        let mut trim_floor = reader.lock_trim().await;
        let Ok(now) = trim_floor.trim_instant() else { return };
        if !trim_due(&root, self.since, last, reader.pinned(), open) {
            return;
        }
        // An admitted named history hold is this owner's own durable floor (R76), read from its own head, not from home's leases: no
        // trim drops a frame it keeps, however long ago it was taken.
        if !clears_named_floor(&root, writer.named_floor()) {
            return;
        }
        if let Err(error) = home.begin_trim(writer.shard(), writer.epoch(), root.frontier).await {
            tracing::debug!(code = %error.code, shard = writer.shard().0, "Home deferred the shard's trim");
            return;
        }
        if let Err(error) = trim_floor.begin_trim(root.frontier, now) {
            tracing::debug!(code = %error.code, shard = writer.shard().0, "The owner deferred the shard's trim");
            return;
        }
        match self.databases.trim(self.database, &root, &head).await {
            Ok(()) => *self.trimmed.lock().unwrap_or_else(|error| error.into_inner()) = Some(root.through),
            Err(error) => tracing::warn!(code = %error.code, shard = writer.shard().0,
                "A seated shard's own log was not trimmed below its root; the next flush tries again"),
        }
    }

    async fn trim_evidence(&self, home: &dyn HomeSide, shard: ShardId, through: Version) -> Result<Option<(HeadState, Option<Version>)>> {
        if home.handoff_trim_blocked(shard).await? {
            return Ok(None);
        }
        let log = self.databases.reader(self.database).await?;
        let decisions = own_tail(log.as_ref(), shard, self.since, through).await?;
        let (head, tail) = self.view.view().await?;
        let floor = crate::multi::trim::local_xact_floor(shard, &decisions, self.databases.as_ref(), &head, tail.as_ref()).await?;
        Ok(Some((head, floor)))
    }
}

/// How many times a seated shard asks home whether its published root is listed before it gives up for this pass.
const LISTED_ATTEMPTS: usize = 40;

/// The flush of a shard seated on this node (SHARD-v2 R4): it flushes the shard's own catalog like a shard of home's process
/// ([`CatalogFlush`]), then publishes the root to home through `rtdb.shard.v1.PublishShardRoot`, keyed by the root and
/// accepted only at the shard's current seat epoch, and returns once home's root of roots, durable, lists it. A root that is
/// not listed after [`LISTED_ATTEMPTS`] asks is refused [`SHARD_ROOT_UNLISTED`](crate::errors::SHARD_ROOT_UNLISTED), Busy, and
/// the flush is repeated: the publication is idempotent.
type HandoffStaging = dyn Fn(rtdb_value::coord::WriterEpoch, Lsn) -> rtdb_writer::publication::StagingGround + Send + Sync;

pub(crate) struct SeatedFlush {
    database: Uuid,
    factory: Arc<dyn Fn(rtdb_value::coord::WriterEpoch) -> Publications + Send + Sync>,
    staging: Arc<HandoffStaging>,
    memory: Arc<MemoryBudget>,
    erasures: Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader>,
    /// The family whose committed mask every flush of the shard is fenced against (SHARD-v2 R52, R53).
    family: Arc<FamilyClosure>,
    home: Arc<dyn HomeSide>,
    shard: ShardId,
    epoch: u64,
    /// The root home's root of roots lists, with the seat epoch it was published at.
    listed: ListedRoot,
    /// The flush of the home epoch last seen: its publications are sealed under that epoch.
    current: tokio::sync::Mutex<Option<(rtdb_value::coord::WriterEpoch, Arc<CatalogFlush>)>>,
}

impl SeatedFlush {
    fn new(factory: &SeatedFactory, home: Arc<dyn HomeSide>, shard: ShardId, epoch: u64) -> Self {
        Self {
            database: factory.database, factory: Arc::clone(&factory.publications), staging: Arc::clone(&factory.staging), memory: Arc::clone(&factory.memory),
            erasures: Arc::clone(&factory.erasure_reader), family: Arc::clone(&factory.family), home, shard, epoch, listed: ListedRoot::default(),
            current: tokio::sync::Mutex::new(None),
        }
    }

    /// The catalog flush under the home epoch now, masked under the erase ledgers as last read.
    async fn flush_now(&self) -> Result<Arc<CatalogFlush>> {
        let home_epoch = self.home.home_epoch().await?;
        let mut current = self.current.lock().await;
        let flush = match current.as_ref() {
            Some((epoch, flush)) if *epoch == home_epoch => Arc::clone(flush),
            _ => {
                let flush = Arc::new(CatalogFlush::seated(self.database, (self.factory)(home_epoch), Arc::clone(&self.memory)));
                *current = Some((home_epoch, Arc::clone(&flush)));
                flush
            }
        };
        flush.erasures(self.erasures.current(), self.erasures.read_mark());
        flush.fence_family(Arc::clone(&self.family));
        Ok(flush)
    }
}

#[async_trait::async_trait]
impl ShardFlush for SeatedFlush {
    async fn flush(&self, writer: &mut ShardWriter, _through: Version) -> Result<ShardRoot> {
        if writer.shard() != self.shard || writer.epoch() != self.epoch {
            return Err(crate::stale("This flush publishes the root of another shard or epoch"));
        }
        let flush = self.flush_now().await?;
        let through = writer.last_frame().map_or(logkeeper_contract::Lsn(0), |(_, through)| through);
        let first_open = self.home.flush_work(self.shard, self.epoch, Some(through)).await?.first_open_fold;
        let root = flush.flush_shard(writer, first_open).await?;
        for _ in 0..LISTED_ATTEMPTS {
            if self.home.publish_shard_root(self.shard, self.epoch, root.clone()).await? {
                self.listed.record(self.epoch, &root);
                return Ok(root);
            }
            tokio::time::sleep(HOME_RETRY).await;
        }
        Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "Home's root of roots does not list the shard's published root yet"))
    }
}

/// What a writer of a shard seated on this node is built from, taken from a core of the shard's database: the buffer pool,
/// the claim keys, the family closure and the catalogs its writer shares with home's. A node that runs no home of the
/// database builds it from a reader core ([`crate::DatabaseOpener::seated_factory`]).
pub struct SeatedFactory {
    database: Uuid,
    buffers: Arc<BufferPool>,
    claims: Arc<dyn ClaimOpener>,
    family: Arc<FamilyClosure>,
    catalogs: Catalogs,
    memory: Arc<MemoryBudget>,
    limits: Limits,
    arming: rtdb_writer::expiry::ArmingClock,
    /// Where the publications of a shard's flush seal their objects, under the home epoch they are asked for.
    publications: Arc<dyn Fn(rtdb_value::coord::WriterEpoch) -> Publications + Send + Sync>,
    staging: Arc<HandoffStaging>,
    /// The lineage chain's erase ledgers, which every flush masks its files under.
    erasure_reader: Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader>,
    /// `domainStorage.legalErasureBound`, which every shard writer's decisions stamp an erase's deadline with.
    legal_erasure_bound: std::time::Duration,
    scope_dues: Option<crate::ScopeDues>,
    /// The seat's family capture (§2.10-H.15.9): built over this node's reader core of the database, it resolves each member's
    /// record protection on demand and opens each member's readers per capture.
    hold_capture: Arc<dyn crate::HoldCapturePort>,
}

/// What a writer of a shard that runs on another node is built from.
#[async_trait::async_trait]
pub trait SeatedCore: Send + Sync {
    /// What a writer of a shard of this database that runs on another node than its home is built from.
    fn seated_factory(&self) -> SeatedFactory;
}

#[async_trait::async_trait]
impl SeatedCore for WriterCore {
    fn seated_factory(&self) -> SeatedFactory {
        let (units, store, database) = (self.options().units.clone(), Arc::clone(self.unit_store()), self.options().database);
        let publisher_units = units.clone();
        let publisher_store = Arc::clone(&store);
        let publications = Arc::new(move |epoch: rtdb_value::coord::WriterEpoch| Publications::sealed(
            publisher_units.clone(), rtdb_unit_store::publication::UploadTag::writer(
                Arc::clone(&publisher_store), database, rtdb_unit_store::publication::WriterEpoch::new(epoch.0),
            ),
        ));
        let staging_publications = Arc::clone(&publications);
        let staging_memory = Arc::clone(&self.options().memory);
        let staging_limit = self.options().staging_stock_bytes;
        let staging = Arc::new(move |epoch: rtdb_value::coord::WriterEpoch, next: Lsn| WriterCore::handoff_staging_ground(
            Arc::clone(&store), staging_publications(epoch).publication(), database, epoch.0, units.lineage(), logkeeper_contract::Lsn(next.0),
            Arc::clone(&staging_memory), staging_limit,
        ));
        SeatedFactory {
            database: self.options().database,
            buffers: self.buffers(),
            claims: Arc::new(TokenClaims { database_id: self.options().database, keys: self.token_keys() }),
            family: FamilyClosure::over(
                Arc::clone(self.erasure_reader()), Arc::clone(&self.options().domain_objects), self.options().database, self.options().erase_ledger_bytes,
            ),
            catalogs: self.catalogs().clone(),
            memory: Arc::clone(&self.options().memory),
            limits: self.options().limits,
            arming: self.arming_clock(),
            publications,
            staging,
            erasure_reader: Arc::clone(self.erasure_reader()),
            legal_erasure_bound: self.options().legal_erasure_bound,
            scope_dues: self.options().due_reporter.clone().map(|reporter| crate::ScopeDues::new(reporter, database)),
            hold_capture: Arc::new(self.family_capture()),
        }
    }
}

impl SeatedFactory {
    /// The state of `shard` at its listed root in `home`'s head, or an empty catalog under the shard's own id where home lists
    /// none yet, and the root's frontier.
    async fn durable(&self, home: &HeadState, shard: ShardId) -> Result<(TransactState, Option<rtdb_fold_persisted::catalog::ShardRoot>)> {
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard).cloned();
        let head = match &listed {
            Some(root) => home.shard_root_head(root).await?,
            None => {
                let blank = empty(self.database, &self.catalogs);
                let catalog = blank.catalog().with_catalog_id(shard_catalog_id(home.catalog().database_id(), shard));
                blank.with_catalog(Arc::new(catalog))
            }
        };
        Ok((TransactState::new(head, Arc::clone(&self.memory)), listed))
    }

    fn parts(
        &self, shard: ShardId, epoch: u64, home_epoch: rtdb_value::coord::WriterEpoch, durable: TransactState, globals_through: Version,
        port: Arc<dyn ShardPort>,
    ) -> Result<(ShardWriterParts, Arc<UnpublishedGate>)> {
        let gate = Arc::new(UnpublishedGate::new(port, self.limits.unpublished_bytes));
        let durable = durable.with_legal_erasure_bound(self.legal_erasure_bound);
        let parts = ShardWriterParts {
            shard, epoch, home_epoch, durable,
            unpublished: UnpublishedBudget::new(self.limits)?,
            buffers: Arc::clone(&self.buffers),
            port: Arc::clone(&gate) as Arc<dyn ShardPort>,
            claims: Arc::clone(&self.claims),
            // Production grants take their time from keeper-witnessed bounds at home, never from this node's clock.
            clock: Arc::new(|| Timestamp::MIN),
            globals_through,
            family: Arc::clone(&self.family),
        };
        Ok((parts, gate))
    }

    /// The parts of a transient seat's writer of `shard` (SHARD-v2 R60 §2 H2) over `durable`, submitting through `port`, which
    /// grants nothing: the seat of a lost home's survivor replays its stream to the successor's cut and flushes, and serves nothing.
    pub(crate) fn transient_parts(
        &self, shard: ShardId, epoch: u64, home_epoch: rtdb_value::coord::WriterEpoch, durable: TransactState, globals_through: Version,
        port: Arc<dyn ShardPort>,
    ) -> Result<ShardWriterParts> {
        self.parts(shard, epoch, home_epoch, durable, globals_through, port).map(|(parts, _)| parts)
    }

    /// The flush of a transient seat's writer (SHARD-v2 R60 §2 H2): a shard's flush into its own catalog with no home to publish
    /// to, its publications sealed under `home_epoch`, the lost home's last, and its files masked under the lineage chain's
    /// erase ledgers and fenced against the family's committed mask, as every seated flush is.
    pub(crate) fn transient_flush(&self, home_epoch: rtdb_value::coord::WriterEpoch) -> CatalogFlush {
        let flush = CatalogFlush::seated(self.database, (self.publications)(home_epoch), Arc::clone(&self.memory));
        flush.erasures(self.erasure_reader.current(), self.erasure_reader.read_mark());
        let family = Arc::clone(&self.family);
        flush.fence_family(family);
        flush
    }

    /// The memory a transient seat's state charges.
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
}

/// Starts the writer of `shard` on this node under `seat` (SHARD-v2 R4): the seated side of home's wake, for one shard
/// whose home is elsewhere.
///
/// - The shard's database is taken over, which fences the seat of the writer that ran before: nothing it appended lands
///   after this, so what the log holds is final.
/// - The shard replays from the root home's followed head lists for it, or from an empty catalog under its own id, plus its
///   stream's frames above that root's frontier, read from its own database by version, interleaved with home's global
///   records over the same versions.
/// - A shard whose `Place` it has not adopted adopts it before anything is served ([`adopt_received`]): the giver's tail, moved
///   slots, carries and epoch sets, then `Adopted`, run again from the same durable inputs by a start that crashed in between.
/// - The port registers the shard with home before it asks a grant (SHARD-v2 §7), and the writer takes what home forwards.
///
/// Refused `stale` where placement no longer names `seat`'s epoch: the next pass reads the new placement.
pub async fn start_seated(
    factory: &SeatedFactory, home: Arc<dyn HomeSide>, databases: Arc<dyn ShardDatabases>, view: Arc<dyn HomeView>, shard: ShardId, seat: Assigned,
    scope: Option<ScopeJobs>,
) -> Result<RunningShard> {
    let (home_head, home_tail) = view.view().await?;
    if home_head.meta.shard_placement().epoch(shard) != Some(seat.epoch) {
        return Err(crate::stale("Home's placement no longer seats the shard under this epoch"));
    }
    if home_head.meta.shard_placement().has_fence_intent(shard, seat.epoch) {
        return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "Home has barred this owner epoch"));
    }
    let (durable, listed) = factory.durable(&home_head, shard).await?;
    let mut frontier = listed.as_ref().map_or(Version(0), |root| root.frontier);
    // A shard whose own root home lists starts from it, which holds the base it adopted. One that has none starts from the
    // base the `Place` that gave it its places gives it (SHARD-v1 §9 step 6, SHARD-v2 §2): the giver's flushed image, its
    // files taken over by reference under the shard's catalog id with no copy, as the in-process split builds it. The base
    // is read again from the same durable inputs at every start, so a start that crashed after the `Adopted` and before home
    // listed the shard's root finds the same base, and the receiver holds nothing before its `Place` (f6a9889b83).
    let handoff = if listed.is_none() {
        received_handoff(home_head.meta.shard_placement(), home_tail.as_ref(), shard).await?
    } else {
        None
    };
    let base = match &handoff {
        Some(handoff) => adopted_base(&home_head, handoff, shard).await?,
        None => None,
    };
    if let Some(base) = &base {
        frontier = base.catalog().frontier();
    }
    let head = base.as_ref().unwrap_or_else(|| durable.head());
    let head = rtdb_tx::typed::derive::TypedProjections.restore_owner_total_clearance(
        head, &factory.buffers, &factory.memory, shard,
    ).await?;
    let durable = TransactState::new(head, Arc::clone(&factory.memory));
    let globals_through = home_head.cut().basis.version();
    let log = databases.take_over(seat.database).await?;
    let trim_floor = databases.retained_floor(seat.database).await?;
    let frames = own_tail(log.as_ref(), shard, listed.as_ref().map_or(Version(0), |root| root.frontier), Version(u64::MAX)).await?;
    let globals = global_records(home_tail.as_ref(), frontier, globals_through).await?;
    let readers = Arc::clone(&databases);
    // R79 §3.2: the port's segment registrations name the seat the `Place` that seated this writer recorded.
    let recorded_seat = home_head.meta.shard_placement().seat_of(shard).map(str::to_owned);
    let port = Arc::new(OwnLogPort::over(shard, Arc::clone(&home), databases, seat.database, log).await?.at_seat(recorded_seat));
    let home_epoch = home.home_epoch().await?;
    let (parts, gate) = factory.parts(shard, seat.epoch, home_epoch, durable, frontier, Arc::clone(&port) as Arc<dyn ShardPort>)?;
    let mut writer = ShardWriter::new(parts)?.with_scope_dues(factory.scope_dues.clone());
    // A coordinator seated here captures a legal hold's family through this node's reader (§2.10-H.15.9).
    writer.capture_holds(Some(Arc::clone(&factory.hold_capture)));
    writer.reader().install_retention(trim_floor, port.log().installed_epoch()).await;
    if base.is_some() {
        writer.adopt_base();
    }
    let flush = Arc::new(SeatedFlush::new(factory, Arc::clone(&home), shard, seat.epoch));
    let since = home_head.meta.shard_placement().stream_of(shard).map_or(Version(0), |stream| Version(stream.since));
    if let Some(root) = &listed
        && writer.note_listed_root(root, since)
    {
        gate.rooted(root);
    }
    // The `Place` that gave the shard its places is adopted before the shard serves anything (SHARD-v2 §2, SHARD-v1 §9): the
    // writer is not yet handed to a task, so no request reaches a moved place until its `Adopted` is durable, and a start
    // that fails here leaves the node answering `Moved` for the shard, which the next pass starts again.
    let giver_heads = GiverHeads {
        home: home_head.clone(),
        inner: DatabaseHeads::new(
            Arc::clone(&readers), Arc::new(Followed { head: home_head.clone(), tail: Arc::clone(&home_tail) }),
            Arc::clone(&factory.memory), Arc::clone(&factory.buffers),
        ),
    };
    let received = Received {
        home: home.as_ref(), home_tail: home_tail.as_ref(), placement: home_head.meta.shard_placement(), databases: readers.as_ref(),
        home_database: factory.database, heads: &giver_heads, unpublished: factory.limits.unpublished_bytes, flush: flush.as_ref(),
    };
    adopt_received(&received, &mut writer, &frames, listed.as_ref(), frontier).await?;
    // Frames at or below the base's frontier are the base's own.
    let above: Vec<CommittedFrame> = frames.iter().filter(|frame| frame.version > frontier).cloned().collect();
    writer.replay_stream(&above, globals, globals_through).await?;
    writer.catch_up().await?;
    writer.arm_folded_scope_jobs().await?;
    // A base no root of the shard's own lists yet (an `Adopted` a start found, whose root never reached home) is published
    // now, so the files it references are reachable through the shard's root before the giver can be disposed of.
    if writer.take_unrooted_base() {
        let through = writer.applied_through();
        flush.flush(&mut writer, through).await?;
    }
    let writer = writer.with_arming_clock(Arc::clone(&factory.arming));
    Ok(RunningShard::spawn_flushing(writer, home, seat.database, Some(Flushing {
        flush, gate, since, trim: SeatedTrim::new(Arc::clone(&readers), view, seat.database, since),
    }), scope))
}

/// Home's followed head and log as one read, which [`DatabaseHeads`] reads the giver's root and tail through.
struct Followed {
    head: HeadState,
    tail: Arc<dyn StreamTail>,
}

#[async_trait::async_trait]
impl HomeView for Followed {
    async fn view(&self) -> Result<(HeadState, Arc<dyn StreamTail>)> { Ok((self.head.clone(), Arc::clone(&self.tail))) }
}

/// The giver's state as a follower reads it: a shard with a database of its own through [`DatabaseHeads`] (its listed root and
/// the frames of its stream above it), and home through its followed head, which holds everything home applied through the
/// `Place` that the shard's start already saw folded.
struct GiverHeads {
    home: HeadState,
    inner: DatabaseHeads,
}

#[async_trait::async_trait]
impl ParticipantHeads for GiverHeads {
    async fn durable_head(&self, shard: ShardId) -> Result<ParticipantHead> {
        if shard != ShardId::HOME {
            return self.inner.durable_head(shard).await;
        }
        Ok(ParticipantHead { head: self.home.clone(), applied: self.home.cut().basis.version(), epoch: 0, adoption: Default::default() })
    }
}

/// What a seated node reads to adopt the `Place` that gave its shard its places (SHARD-v2 §2, R4).
pub(crate) struct Received<'a> {
    pub home: &'a dyn HomeSide,
    pub home_tail: &'a dyn StreamTail,
    /// Home's followed placement map, which the shard's `Place` is in.
    pub placement: &'a ShardPlacement,
    pub databases: &'a dyn ShardDatabases,
    /// Home's own database, where a giver that is home keeps its stream.
    pub home_database: Uuid,
    /// The giver's head, read as remote peer reads do.
    pub heads: &'a dyn ParticipantHeads,
    /// `U`: the most a copied tail carries.
    pub unpublished: u64,
    /// The node's flush: it publishes the receiver's root into home's root of roots before the `Adopted`.
    pub flush: &'a dyn ShardFlush,
}

/// Adopts, for `writer`, the `Place` that gave its shard its places, unless it did already (SHARD-v2 §2, SHARD-v1 §9 steps 2
/// and 5): [`adopt_over`] over the giver's database and head, with the node's flush, so the giver's tail (at most `U`), its
/// moved deadline slots, its kept-total carries and its text epochs reach the shard, carries published, before its
/// `Adopted`. `writer` is built over its root (or an empty catalog) and has applied none of the globals above `frontier`.
///
/// Idempotent, keyed by the `Place`'s version: an `Adopted` among `frames`, the shard's own stream, or a root listed above
/// the `Place`, is an adoption done, and one that crashed before its `Adopted` is run again from the same durable inputs.
/// Answers the `Adopted`'s bound, `None` where there was nothing to do.
pub(crate) async fn adopt_received(
    received: &Received<'_>, writer: &mut ShardWriter, frames: &[CommittedFrame], listed: Option<&rtdb_fold_persisted::catalog::ShardRoot>,
    frontier: Version,
) -> Result<Option<Bound>> {
    // Every adoption the durable stream or the listed root shows is told to the shard's readers, which answer a deadline
    // holder for the place only once it is (SHARD-v2 R63).
    for frame in frames {
        if let Record::Shard(ShardRecord::Adopted { place, .. }) = &frame.record {
            writer.note_adopted(Version(*place));
        }
    }
    if let Some(root) = listed {
        writer.note_rooted(root.frontier);
    }
    if frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Adopted { .. }))) {
        return Ok(None);
    }
    let Some(handoff) = received_handoff(received.placement, received.home_tail, writer.shard()).await? else {
        return Ok(None);
    };
    if writer.adopted(handoff.place) || listed.is_some_and(|root| root.frontier > handoff.place) {
        return Ok(None);
    }
    let giver_head = received.heads.durable_head(handoff.giver).await?.head;
    // L8 (SHARD-v2 R60): a giver declared lost after the `Place` left no tail above its durable root, which the base holds; the
    // receiver adopts with none, and the loss's cut undoes every version above that root.
    if crate::multi::own::own_log::giver_lost(received.placement, &handoff) {
        return adopt_over_lost(received.home, received.home_tail, &giver_head, &handoff, writer, frontier, Some(received.flush)).await;
    }
    // The giver's tail lies in the database that held its stream at the `Place`.
    let database = if handoff.giver == ShardId::HOME {
        received.home_database
    } else {
        received.placement.database_at(handoff.giver, handoff.place.0)
            .ok_or_else(|| invalid("The giver's stream lives in a database of its own"))?
    };
    let giver_log = received.databases.reader(database).await?;
    adopt_over(
        received.home, received.home_tail, giver_log.as_ref(), &giver_head, &handoff, writer, frontier, received.unpublished,
        Some(received.flush),
    ).await
}

/// The base a receiver of the `Place` `handoff` starts from, when no root of its own is listed (SHARD-v1 §9 step 6, SHARD-v2
/// §2): the giver's flushed image at `home`, taken over by reference ([`split_receiver_base`]). The giver's newest root, as
/// home's root of roots lists it (the giver's own catalog where it runs elsewhere, which its publication put there), or
/// home's own image where home is the giver. `None` where the giver never flushed: its whole stream is then the tail the
/// adoption copies. Read from durable inputs only, so a repeat builds the same base.
pub(crate) async fn adopted_base(
    home: &HeadState, handoff: &crate::multi::topology::Handoff, receiver: ShardId,
) -> Result<Option<HeadState>> {
    let image = if handoff.giver == ShardId::HOME {
        home.flushed_image()?
    } else {
        match home.catalog().shard_roots().iter().find(|root| root.shard == handoff.giver) {
            Some(root) => Some(home.shard_root_head(root).await?),
            None => None,
        }
    };
    image.map(|image| split_receiver_base(&image, shard_catalog_id(home.catalog().database_id(), receiver), handoff.places.clone())).transpose()
}

/// How a node starts the writer of a seated shard and what it does for one that runs: the node's host implements it over
/// its opener, its dial to home and its followed copy of home's head.
#[async_trait::async_trait]
pub trait SeatedHost: Send + Sync {
    /// Starts `shard`'s writer of `database` under `seat` ([`start_seated`]).
    async fn start(&self, database: Uuid, shard: ShardId, seat: Assigned) -> Result<RunningShard>;

    /// What a running writer owes the pool on every pass: the router witnesses of the erases it folded, which only the
    /// node that runs the shard can report (SHARD-v2 ix-routers). Idempotent and read from the ledger and the progress
    /// records, never from what one process happened to fold, so a restart reports on its first pass.
    async fn settle(&self, database: Uuid, shard: ShardId, running: &RunningShard) -> Result<()>;
}

/// What a reconcile pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reconciled {
    pub started: Vec<ShardId>,
    pub stopped: Vec<ShardId>,
}

/// The shard writers a node runs for databases whose home is elsewhere, and the one reconciler that starts and stops them.
pub struct ShardNode {
    node: String,
    host: Arc<dyn SeatedHost>,
    running: tokio::sync::Mutex<BTreeMap<(Uuid, ShardId), RunningShard>>,
}

impl ShardNode {
    pub fn new(node: String, host: Arc<dyn SeatedHost>) -> Self {
        Self { node, host, running: tokio::sync::Mutex::new(BTreeMap::new()) }
    }

    /// Brings the writers this node runs for `database` to what `placement` assigns it: stops the ones it no longer
    /// assigns or assigns under another epoch, starts the ones it assigns and does not run, and settles what every running
    /// writer owes. A shard that does not start is left for the next pass; the first error is the pass's.
    pub async fn reconcile(&self, database: Uuid, placement: &ShardPlacement) -> Result<Reconciled> {
        let assigned = assigned(placement, &self.node);
        let mut running = self.running.lock().await;
        let held: BTreeMap<ShardId, u64> = running.iter()
            .filter(|((db, _), shard)| *db == database && !shard.ended())
            .map(|((_, shard), writer)| (*shard, writer.epoch())).collect();
        let Plan { start, stop } = plan(&assigned, &held);
        let mut done = Reconciled::default();
        let mut first = None;
        for shard in stop {
            running.remove(&(database, shard));
            done.stopped.push(shard);
        }
        for (shard, seat) in start {
            match self.host.start(database, shard, seat).await {
                Ok(writer) => {
                    running.insert((database, shard), writer);
                    done.started.push(shard);
                }
                Err(error) => { first.get_or_insert(error); }
            }
        }
        for ((db, shard), writer) in running.iter() {
            if *db == database && let Err(error) = self.host.settle(database, *shard, writer).await {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(done), Err)
    }

    /// Stops every writer this node runs for `database`: it is no longer sharded here, or dropped.
    pub async fn release(&self, database: Uuid) {
        self.running.lock().await.retain(|(db, _), _| *db != database);
    }

    /// The shards this node runs for `database`, with the epoch each holds.
    pub async fn running(&self, database: Uuid) -> BTreeMap<ShardId, u64> {
        self.running.lock().await.iter().filter(|((db, _), _)| *db == database).map(|((_, shard), writer)| (*shard, writer.epoch())).collect()
    }

    /// The way to the running writer of `shard` of `database`, for the requests routed to it.
    pub async fn handle(&self, database: Uuid, shard: ShardId) -> Option<ShardHandle> {
        self.running.lock().await.get(&(database, shard)).map(RunningShard::handle)
    }
}
