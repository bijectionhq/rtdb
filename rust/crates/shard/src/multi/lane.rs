//! The shard writers' tasks (SHARD-v1 §3, requirement 4): each shard writer runs as its own task, with its own pipeline
//! of speculative staged writes, its own `U`, and its own prefetch, resolve and seal path, so N shards decide N batches
//! at once and home commits their frames together.
//!
//! - [`Routes`] is the router: it sends each request to the queue of the shard that owns its anchor place by home's
//!   placement map, home's for `HOME` and for every operation only home runs.
//! - A [`Lane`] is one writer's task: it drains its queue into batches of up to the pipeline's speculative suffix, runs
//!   each to its acknowledgement, and answers every request. A request its writer answers `Moved` is routed again once
//!   the writer has caught up on the placement map, at most [`REROUTES`] times.
//! - [`Lane::rest`] stops the task between two batches and hands the writer and its queue back, so a flush, a split, a
//!   merge, a failover, a fork, a restore or a park runs over writers at rest. The queue keeps the requests not yet
//!   taken, and the next lane over it answers them.
//! - An idle lane writes no completeness frame. Completeness reaches a follower through home's Mark (SHARD-v2 §3).

use std::{collections::{BTreeMap, VecDeque}, sync::{Arc, Mutex, OnceLock, Weak}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::Receipt;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::owner::{
    reply::{Reply, TrackedReply},
    writer::{BATCH, ParkedWrite, RENEW_EVERY, ShardRequest, WriteOutcome, binding_incomplete, home_only, quota_restatement_timer},
};
use crate::{DatabaseHeads, Home, HomeView, PeerReads, RemotePeers, ShardReader, ShardWriter, UnpublishedGate};
use crate::multi::{home::span::SpanTurn, own::own_log::ShardDatabases, topology::StreamTail};

/// How many times a request a writer answered `Moved` is routed again: once for the move it raced, once more for a
/// second move landing meanwhile.
pub const REROUTES: usize = 2;

/// A request on its way to the writer of the shard that owns it, and where its answer goes.
pub(crate) struct Job {
    pub(crate) request: Work,
    /// How many times a writer answered it `Moved` and it was routed again.
    pub(crate) hops: usize,
    pub(crate) reply: Reply,
}

/// What a lane's writer runs for a job.
pub(crate) enum Work {
    /// A transaction, batched with the others its lane takes.
    Request(ShardRequest),
    /// K12, coordinated by home.
    Resolve(rtdb_tx::request::FamilyResolution),
    /// A change of the anchor table a protected Stage orders before its part lands (SHARD-v2 §5.1 K2, K3, R37): the writer of
    /// the shard owning `at`, the part's custodian cell, coordinates it alone or as one `Xact` with the anchors' and the
    /// cells' owners ([`ShardWriter::commit_anchors`]). It runs while every other lane runs, so each participant answers its
    /// hold.
    Anchors { at: rtdb_value::cell::Cell, commit: rtdb_tx::anchors::AnchorCommit },
}

impl From<ShardRequest> for Work {
    fn from(request: ShardRequest) -> Self { Self::Request(request) }
}

/// Keeps the background SPAN admission alive while the writer owns the reply.
struct SpanReply {
    reply: Reply,
    _turn: Arc<SpanTurn>,
}

impl TrackedReply for SpanReply {
    fn is_closed(&self) -> bool { self.reply.is_closed() }
    fn poll_closed(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> { self.reply.poll_closed(cx) }
    fn send(self: Box<Self>, answer: Result<Receipt>) { self.reply.send(answer); }
}

/// The requests routed to one shard and not yet taken by its writer.
pub(crate) type Queue = mpsc::UnboundedReceiver<Job>;

/// Each shard's queue, and home, whose placement map routes into them, and each running writer's read side, which the
/// others read it through in a cross-shard transaction (SHARD-v1 §6.3 step 3).
pub(crate) struct Routes {
    home: Arc<Home>,
    queues: Mutex<BTreeMap<ShardId, mpsc::UnboundedSender<Job>>>,
    readers: Mutex<BTreeMap<ShardId, ShardReader>>,
    remote: OnceLock<RemotePeers>,
}

#[async_trait::async_trait]
impl PeerReads for Routes {
    fn peer(&self, shard: ShardId) -> Option<ShardReader> {
        self.local_peer(shard).or_else(|| self.remote.get()?.peer(shard))
    }

    async fn refresh_binding_peer(&self, shard: ShardId) -> Result<()> {
        if self.local_peer(shard).is_none() {
            let remote = self.remote.get().ok_or_else(binding_incomplete)?;
            remote.refresh(shard).await?;
        }
        Ok(())
    }
}

/// The current home reader and log, without keeping the lanes alive.
struct RunningHome {
    routes: Weak<Routes>,
    tail: Arc<dyn StreamTail>,
}

#[async_trait::async_trait]
impl HomeView for RunningHome {
    async fn view(&self) -> Result<(rtdb_fold_persisted::head::HeadState, Arc<dyn StreamTail>)> {
        let home = self.routes.upgrade().and_then(|routes| routes.local_peer(ShardId::HOME)).and_then(|reader| reader.head())
            .ok_or_else(binding_incomplete)?;
        Ok((home, Arc::clone(&self.tail)))
    }
}

impl Routes {
    pub(crate) fn new(home: Arc<Home>) -> Self {
        Self { home, queues: Mutex::new(BTreeMap::new()), readers: Mutex::new(BTreeMap::new()), remote: OnceLock::new() }
    }

    pub(crate) fn read_seated(
        self: &Arc<Self>, databases: Arc<dyn ShardDatabases>, tail: Arc<dyn StreamTail>,
        memory: Arc<rtdb_budget::memory::MemoryBudget>, buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    ) {
        let view = Arc::new(RunningHome { routes: Arc::downgrade(self), tail });
        let heads = DatabaseHeads::new(databases, view, memory, buffers);
        self.remote.get_or_init(|| RemotePeers::new(self.home.home_epoch(), self.home.clone(), Arc::new(heads)));
    }

    pub(crate) fn local_peer(&self, shard: ShardId) -> Option<ShardReader> {
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).cloned()
    }

    /// Records `reader` as its shard's running writer's read side, which replaces any earlier writer's.
    pub(crate) fn register(&self, reader: ShardReader) {
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).insert(reader.shard(), reader);
    }

    /// Home, whose placement map routes into the queues.
    pub(crate) fn home(&self) -> &Arc<Home> { &self.home }

    /// The shard whose writer runs `request` (SHARD-v1 §3 step 1): home for `HOME` and for every operation only home
    /// runs, otherwise the owner of its anchor place by home's committed placement map.
    pub(crate) fn owner(&self, request: &Work) -> ShardId {
        match request {
            Work::Request(request) => {
                let transact = request.transact();
                if let Some(settlement) = transact.owner_counter_settlement() {
                    return ShardId(settlement.serving_owner);
                }
                if home_only(transact) { ShardId::HOME } else { self.home.route(transact.anchor).shard }
            }
            Work::Resolve(_) => ShardId::HOME,
            Work::Anchors { at, .. } => self.home.placement().owner(*at).shard,
        }
    }

    /// A new queue for `shard`, which its writer's lane drains; requests routed to `shard` go to it from now on.
    pub(crate) fn open(&self, shard: ShardId) -> Queue {
        let (sender, queue) = mpsc::unbounded_channel();
        self.lock().insert(shard, sender);
        queue
    }

    /// Forgets `shard`'s queue: a request routed to `shard` from now on is answered `Moved`.
    pub(crate) fn close(&self, shard: ShardId) {
        self.lock().remove(&shard);
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).remove(&shard);
    }

    /// Background turns wait on home before joining any owner queue.
    pub(crate) fn enqueue(self: &Arc<Self>, job: Job) {
        let Work::Request(request) = &job.request else { return self.dispatch(job) };
        let Some(principal) = request.transact().span_waiter() else { return self.dispatch(job) };
        let Job { request: Work::Request(mut request), hops, reply } = job else { unreachable!() };
        let turn = match self.home.admit_span(principal) {
            Ok(turn) => turn,
            Err(error) => return reply.send(Err(error)),
        };
        request.admit_span(turn.grant());
        let reply = Reply::Tracked(Box::new(SpanReply { reply, _turn: turn }));
        self.dispatch(Job { request: Work::Request(request), hops, reply });
    }

    /// Sends `job` to the queue of the shard that owns it, or answers it `Moved` when no writer of that shard runs here.
    pub(crate) fn dispatch(&self, job: Job) {
        let shard = self.owner(&job.request);
        let sender = self.lock().get(&shard).cloned();
        let unrouted = match sender {
            Some(sender) => sender.send(job).err().map(|mpsc::error::SendError(job)| job),
            None => Some(job),
        };
        if let Some(job) = unrouted {
            job.reply.send(Err(Anomaly::from_code(crate::errors::SHARD_MOVED_UNROUTED,
                format!("Shard {} owns the request's place, and no writer of it runs here", shard.0)).with_prior_use_unknown()));
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<ShardId, mpsc::UnboundedSender<Job>>> {
        self.queues.lock().unwrap_or_else(|error| error.into_inner())
    }
}

/// One shard writer running as its own task over its queue.
pub(crate) struct Lane {
    /// The writer's read side, taken when the task started: fresh reads on its places while it runs.
    reader: ShardReader,
    intake: CancellationToken,
    take: CancellationToken,
    quiesced: Option<oneshot::Receiver<()>>,
    task: AbortOnDropHandle<(ShardWriter, Queue)>,
}

impl Lane {
    /// Runs `writer` as its own task, answering the requests of `queue`. After each batch it signals `due` when the
    /// shard is over `U`, which asks a flush that only writers at rest can run.
    pub(crate) fn spawn(
        mut writer: ShardWriter, queue: Queue, routes: Arc<Routes>, trim: Arc<UnpublishedGate>, due: Arc<Notify>,
        hold_capture: Option<Arc<dyn crate::HoldCapturePort>>,
    ) -> Self {
        let reader = writer.reader();
        // Every running writer reads the others at the version below a decision's, and is read by them (SHARD-v1 §6).
        routes.register(reader.clone());
        writer.read_peers(Arc::clone(&routes) as Arc<dyn PeerReads>);
        // A scoped coordinator captures a legal hold's family through the same process's reader (§2.10-H.2.1).
        writer.capture_holds(hold_capture);
        let intake = CancellationToken::new();
        let take = CancellationToken::new();
        let (ready, quiesced) = oneshot::channel();
        let stop = Quiesce { intake: intake.clone(), take: take.clone(), ready: Some(ready) };
        let task = AbortOnDropHandle::new(tokio::spawn(drive(writer, queue, routes, trim, due, stop)));
        Self { reader, intake, take, quiesced: Some(quiesced), task }
    }

    /// The running writer's read side (SHARD-v1 §4).
    pub(crate) fn reader(&self) -> ShardReader { self.reader.clone() }

    /// Stops client intake after the batch in flight, leaving obligations enabled.
    pub(crate) fn halt(&self) { self.intake.cancel(); }

    pub(crate) async fn quiesce(&mut self) {
        self.halt();
        if let Some(quiesced) = self.quiesced.as_mut() {
            let _ = quiesced.await;
            self.quiesced = None;
        }
    }

    /// Stops the task once its batch in flight is answered, and hands back the writer and its queue, which keeps the
    /// requests not yet taken.
    pub(crate) async fn rest(mut self) -> Result<(ShardWriter, Queue)> {
        self.quiesce().await;
        self.take.cancel();
        self.task.await.map_err(|error| Anomaly::from_code(crate::errors::SHARD_WRITER_TASK, format!("A shard writer's task ended early: {error}")))
    }
}

/// Queue intake and custody of the writer have independent stop conditions.
struct Quiesce {
    intake: CancellationToken,
    take: CancellationToken,
    ready: Option<oneshot::Sender<()>>,
}

/// A lane's task: one batch at a time, each of every request queued when it starts, up to the pipeline's speculative
/// suffix. After intake stops, the writer remains available for obligations until its owner takes it back.
async fn drive(
    mut writer: ShardWriter, mut queue: Queue, routes: Arc<Routes>, trim: Arc<UnpublishedGate>, due: Arc<Notify>, mut stop: Quiesce,
) -> (ShardWriter, Queue) {
    // Home appends a cross-shard copy on a participant's behalf (SHARD-v2 §4 X4); an idle writer folds
    // them at once, so its fresh reads and the coordinators reading it see its stream's head.
    let mut pushed = routes.home().pushed();
    let mut retry_obligation = tokio::time::Instant::now();
    let mut parked: VecDeque<(Work, usize, Reply, ParkedWrite)> = VecDeque::new();
    let erase_wake = tokio::time::sleep(RENEW_EVERY);
    tokio::pin!(erase_wake);
    let mut quota_restatements = quota_restatement_timer();
    loop {
        let quota_parent = writer.quota_parent_owner();
        // This owner's next automatic expiry, armed from its own index's minimum (SHARD-v2 R11, R69): a timer, never a decision input.
        let expiry = writer.row_expiry_delay();
        let has_parked = !parked.is_empty();
        let accepting = stop.ready.is_some();
        let owes_xact = routes.home().owes(writer.shard());
        let hold_gate = writer.hold_gate();
        let hold_idle = match &hold_gate {
            Some(gate) => gate.idle_deadline().await,
            None => None,
        };
        let first = tokio::select! {
            biased;
            () = stop.take.cancelled() => break,
            () = stop.intake.cancelled(), if accepting => {
                if let Some(ready) = stop.ready.take() {
                    let _ = ready.send(());
                }
                continue;
            }
            () = tokio::time::sleep_until(retry_obligation), if owes_xact => {
                retry_obligation = tokio::time::Instant::now() + RENEW_EVERY;
                if let Err(error) = writer.catch_up().await {
                    tracing::debug!(code = %error.code, shard = writer.shard().0, "An owner will retry its Xact obligations");
                }
                continue;
            }
            changed = pushed.changed() => {
                if changed.is_err() {
                    break;
                }
                if has_parked {
                    erase_wake.as_mut().reset(tokio::time::Instant::now());
                }
                let shard = writer.shard();
                let owed = routes.home().owes_globals(shard);
                if (owed || routes.home().stream_head(shard).is_some_and(|head| head > writer.stream_through()))
                    && let Err(error) = writer.catch_up().await
                {
                    tracing::warn!(code = %error.code, shard = shard.0, "A shard writer did not fold the frames home appended on its behalf");
                }
                continue;
            }
            // §2.10-H.1.2: an idle owner stream ends its family hold lease once its sent extent settled.
            () = async { tokio::time::sleep_until(hold_idle.expect("armed hold lease")).await }, if hold_idle.is_some() => {
                if let Err(error) = hold_gate.as_ref().expect("armed hold gate").end_idle().await {
                    tracing::warn!(code = %error.code, shard = writer.shard().0, "Could not end the idle family hold lease");
                }
                continue;
            }
            () = async { tokio::time::sleep(expiry.expect("an armed expiry")).await }, if accepting && expiry.is_some() => {
                match writer.sweep_row_expiry_page().await {
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "The shard's row expiry sweep will retry");
                        writer.defer_row_expiry();
                    }
                }
                if trim.must_flush() {
                    due.notify_one();
                }
                continue;
            }
            closed = futures::future::poll_fn(|cx| {
                parked.iter_mut().position(|(_, _, reply, _)| reply.poll_closed(cx).is_ready())
                    .map_or(std::task::Poll::Pending, std::task::Poll::Ready)
            }), if has_parked => {
                let (_, _, _, pending) = parked.remove(closed).expect("a cancelled erase");
                writer.abandon_scoped(pending).await;
                continue;
            }
            () = &mut erase_wake, if accepting && has_parked => {
                erase_wake.set(tokio::time::sleep(RENEW_EVERY));
                for _ in 0..parked.len() {
                    let (request, hops, reply, pending) = parked.pop_front().expect("a queued erase");
                    if reply.is_closed() {
                        writer.abandon_scoped(pending).await;
                        continue;
                    }
                    if matches!(pending, ParkedWrite::Take) {
                        routes.dispatch(Job { request, hops, reply });
                        continue;
                    }
                    let outcome = match &request {
                        Work::Request(request) => writer.resume_scoped(request, pending).await,
                        Work::Resolve(resolution) => writer.poll_derived(resolution, Some(pending)).await,
                        Work::Anchors { commit, .. } => WriteOutcome::from_grant_result(writer.commit_anchors(commit.clone()).await),
                    };
                    match outcome {
                        WriteOutcome::Parked(pending) => parked.push_back((request, hops, reply, pending)),
                        WriteOutcome::Answered(Err(error)) if error.code == crate::errors::SHARD_MOVED && hops < REROUTES => {
                            match writer.catch_up().await {
                                Ok(()) => routes.dispatch(Job { request, hops: hops + 1, reply }),
                                Err(error) => reply.send(Err(error)),
                            }
                        }
                        WriteOutcome::Answered(result) => reply.send(result),
                    }
                }
                if trim.must_flush() {
                    due.notify_one();
                }
                continue;
            }
            _ = quota_restatements.tick(), if accepting && quota_parent.is_some() => {
                if let Some(parent) = quota_parent {
                    match writer.restate_requested_quota(parent).await {
                        Ok(true) if trim.must_flush() => due.notify_one(),
                        Ok(_) => {}
                        Err(error) => tracing::debug!(code = %error.code, shard = writer.shard().0, "The volatile holder will retry its restatement"),
                    }
                }
                continue;
            }
            job = queue.recv(), if accepting => match job {
                Some(job) => job,
                None => break,
            },
        };
        let mut jobs = vec![first];
        while jobs.len() < BATCH {
            match queue.try_recv() {
                Ok(job) => jobs.push(job),
                Err(_) => break,
            }
        }
        let mut requests = Vec::with_capacity(jobs.len());
        let mut waiting = Vec::with_capacity(jobs.len());
        let mut anchors = Vec::new();
        let mut resolutions = Vec::new();
        for Job { request, hops, reply } in jobs {
            match request {
                Work::Request(request) => {
                    requests.push(request);
                    waiting.push((hops, reply));
                }
                Work::Anchors { at, commit } => anchors.push((at, commit, hops, reply)),
                Work::Resolve(resolution) => resolutions.push((resolution, reply)),
            }
        }
        let replies = if requests.is_empty() { Vec::new() } else { writer.run_queued(&requests).await };
        let mut moved = Vec::new();
        for ((request, (hops, reply)), result) in requests.into_iter().zip(waiting).zip(replies) {
            match result {
                WriteOutcome::Answered(Err(error)) if error.code == crate::errors::SHARD_MOVED && hops < REROUTES => {
                    moved.push(Job { request: Work::Request(request), hops: hops + 1, reply });
                }
                WriteOutcome::Answered(result) => reply.send(result),
                WriteOutcome::Parked(pending) => parked.push_back((Work::Request(request), hops, reply, pending)),
            }
        }
        for (resolution, reply) in resolutions {
            if reply.is_closed() {
                continue;
            }
            match writer.poll_derived(&resolution, None).await {
                WriteOutcome::Parked(pending) => parked.push_back((Work::Resolve(resolution), 0, reply, pending)),
                WriteOutcome::Answered(answer) => reply.send(answer),
            }
        }
        // A protected Stage's anchor change runs after the batch, as its own `Xact` (SHARD-v2 §5.1 K3, R37).
        for (at, commit, hops, reply) in anchors {
            if commit.is_first_split_scan() && reply.is_closed() {
                continue;
            }
            match WriteOutcome::from_grant_result(writer.commit_anchors(commit.clone()).await) {
                WriteOutcome::Answered(Err(error)) if error.code == crate::errors::SHARD_MOVED && hops < REROUTES => {
                    moved.push(Job { request: Work::Anchors { at, commit }, hops: hops + 1, reply });
                }
                WriteOutcome::Parked(pending) => parked.push_back((Work::Anchors { at, commit }, hops, reply, pending)),
                WriteOutcome::Answered(result) => reply.send(result),
            }
        }
        if !moved.is_empty() {
            // The writer takes the placement map that moved the places, so a request routed back here is not moved again
            // for the same move.
            match writer.catch_up().await {
                Ok(()) => moved.into_iter().for_each(|job| routes.dispatch(job)),
                Err(error) => moved.into_iter().for_each(|job| job.reply.send(Err(error.clone()))),
            }
        }
        if trim.must_flush() {
            due.notify_one();
        }
    }
    for (request, hops, reply, pending) in parked {
        writer.abandon_scoped(pending).await;
        if !reply.is_closed() {
            routes.dispatch(Job { request, hops, reply });
        }
    }
    (writer, queue)
}
