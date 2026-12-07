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
//! - A lane whose writer has waited idle for [`IDLE_MARK`] has it cover its stream ([`ShardWriter::mark_idle`]): V5
//!   makes a shard complete through `v` iff its stream holds a frame at or above `v`, or `last_grant` is in it or voided
//!   by a fence, and a follower sees only the log, so an idle shard's marker is how its completeness reaches a follower
//!   within a bounded delay.

use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::{Receipt, workload};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use super::writer::{BATCH, ShardRequest, home_only};
use super::{Home, PeerReads, SHARD_MOVED, ShardReader, ShardWriter, TrimGate};

/// How many times a request a writer answered `Moved` is routed again: once for the move it raced, once more for a
/// second move landing meanwhile.
pub const REROUTES: usize = 2;

/// How long a lane's writer waits without covering its stream (V5): once this passes with no batch of its own, a
/// writer whose stream lies below a frame home appended since writes a marker frame. It bounds how long a follower,
/// which proves completeness from the log alone, waits on an idle shard before reading at a later version.
pub const IDLE_MARK: Duration = Duration::from_millis(100);

/// A request on its way to the writer of the shard that owns it, and where its answer goes.
pub(crate) struct Job {
    pub(crate) request: ShardRequest,
    /// How many times a writer answered it `Moved` and it was routed again.
    pub(crate) hops: usize,
    pub(crate) reply: Reply,
}

/// Where a request's answer goes: a transaction's receipt, or a workload request's answer.
pub(crate) enum Reply {
    Receipt(oneshot::Sender<Result<Receipt>>),
    Workload(oneshot::Sender<Result<workload::Reply>>),
}

impl Reply {
    pub(crate) fn send(self, answer: Result<workload::Reply>) {
        match self {
            Self::Receipt(sender) => drop(sender.send(answer.and_then(|answer| match answer {
                workload::Reply::Receipt(receipt) => Ok(receipt),
                _ => Err(Anomaly::fault("rtdb/transaction-order", "A transaction is answered by its receipt")),
            }))),
            Self::Workload(sender) => drop(sender.send(answer)),
        }
    }
}

/// The requests routed to one shard and not yet taken by its writer.
pub(crate) type Queue = mpsc::UnboundedReceiver<Job>;

/// Each shard's queue, and home, whose placement map routes into them, and each running writer's read side, which the
/// others read it through in a cross-shard transaction (SHARD-v1 §6.3 step 3).
pub(crate) struct Routes {
    home: Arc<Home>,
    queues: Mutex<BTreeMap<ShardId, mpsc::UnboundedSender<Job>>>,
    readers: Mutex<BTreeMap<ShardId, ShardReader>>,
}

impl PeerReads for Routes {
    fn peer(&self, shard: ShardId) -> Option<ShardReader> {
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).cloned()
    }
}

impl Routes {
    pub(crate) fn new(home: Arc<Home>) -> Self {
        Self { home, queues: Mutex::new(BTreeMap::new()), readers: Mutex::new(BTreeMap::new()) }
    }

    /// Records `reader` as its shard's running writer's read side, which replaces any earlier writer's.
    pub(crate) fn register(&self, reader: ShardReader) {
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).insert(reader.shard(), reader);
    }

    /// Home, whose placement map routes into the queues.
    pub(crate) fn home(&self) -> &Arc<Home> { &self.home }

    /// The shard whose writer runs `request` (SHARD-v1 §3 step 1): home for `HOME`, for every operation only home
    /// runs and for a workload request, otherwise the owner of its anchor place by home's committed placement map.
    pub(crate) fn owner(&self, request: &ShardRequest) -> ShardId {
        match request.transact() {
            Some(transact) if !home_only(transact) => self.home.route(transact.anchor).shard,
            _ => ShardId::HOME,
        }
    }

    /// A new queue for `shard`, which its writer's lane drains; requests routed to `shard` go to it from now on.
    pub(crate) fn open(&self, shard: ShardId) -> Queue {
        let (sender, queue) = mpsc::unbounded_channel();
        self.lock().insert(shard, sender);
        queue
    }

    /// Forgets `shard`'s queue: a request routed to `shard` from now on is answered `Moved`.
    pub(crate) fn close(&self, shard: ShardId) { self.lock().remove(&shard); }

    /// Sends `job` to the queue of the shard that owns it, or answers it `Moved` when no writer of that shard runs here.
    pub(crate) fn dispatch(&self, job: Job) {
        let shard = self.owner(&job.request);
        let sender = self.lock().get(&shard).cloned();
        let unrouted = match sender {
            Some(sender) => sender.send(job).err().map(|mpsc::error::SendError(job)| job),
            None => Some(job),
        };
        if let Some(job) = unrouted {
            job.reply.send(Err(Anomaly::new(AnomalyCategory::Busy, SHARD_MOVED,
                format!("Shard {} owns the request's place, and no writer of it runs here", shard.0))));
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
    stop: CancellationToken,
    task: AbortOnDropHandle<(ShardWriter, Queue)>,
}

impl Lane {
    /// Runs `writer` as its own task, answering the requests of `queue`. After each batch it signals `due` when the
    /// trim gate asks a flush, which only writers at rest can run.
    pub(crate) fn spawn(mut writer: ShardWriter, queue: Queue, routes: Arc<Routes>, trim: Arc<TrimGate>, due: Arc<Notify>) -> Self {
        let reader = writer.reader();
        // Every running writer reads the others at the version below a decision's, and is read by them (SHARD-v1 §6).
        routes.register(reader.clone());
        writer.read_peers(Arc::clone(&routes) as Arc<dyn PeerReads>);
        let stop = CancellationToken::new();
        let task = AbortOnDropHandle::new(tokio::spawn(drive(writer, queue, routes, trim, due, stop.clone())));
        Self { reader, stop, task }
    }

    /// The running writer's read side (SHARD-v1 §4).
    pub(crate) fn reader(&self) -> ShardReader { self.reader.clone() }

    /// Asks the task to stop once its batch in flight is answered; [`Lane::rest`] waits for it.
    pub(crate) fn halt(&self) { self.stop.cancel(); }

    /// Stops the task once its batch in flight is answered, and hands back the writer and its queue, which keeps the
    /// requests not yet taken.
    pub(crate) async fn rest(self) -> Result<(ShardWriter, Queue)> {
        self.stop.cancel();
        self.task.await.map_err(|error| Anomaly::fault("rtdb/shard-writer-task", format!("A shard writer's task ended early: {error}")))
    }
}

/// A lane's task: one batch at a time, each of every request queued when it starts, up to the pipeline's speculative
/// suffix. A stop is taken only between two batches, so every request a batch took is answered.
async fn drive(
    mut writer: ShardWriter, mut queue: Queue, routes: Arc<Routes>, trim: Arc<TrimGate>, due: Arc<Notify>, stop: CancellationToken,
) -> (ShardWriter, Queue) {
    // The period paces the cover on the runtime's timer, which tests and the simulator pause, with no clock read here.
    let mut cover_due = tokio::time::interval(IDLE_MARK);
    cover_due.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    cover_due.reset();
    // Home appends a cross-shard Slot and its ending on a participant's behalf (SHARD-v1 §6.8); an idle writer folds
    // them at once, so its fresh reads and the coordinators reading it see its stream's head.
    let mut pushed = routes.home().pushed();
    loop {
        let first = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            job = queue.recv() => match job {
                Some(job) => job,
                None => break,
            },
            _ = cover_due.tick() => {
                cover(&mut writer).await;
                continue;
            }
            changed = pushed.changed() => {
                if changed.is_err() {
                    break;
                }
                let shard = writer.shard();
                // Stage 2: home owes a shard writing its own log the frames it appends there, which its port appends
                // as the writer catches up (`OwnLogPort::forwarded`).
                let owed = routes.home().owes(shard);
                if (owed || routes.home().stream_head(shard).is_some_and(|head| head > writer.stream_through()))
                    && let Err(error) = writer.catch_up().await
                {
                    tracing::warn!(code = %error.code, shard = shard.0, "A shard writer did not fold the frames home appended on its behalf");
                }
                continue;
            }
        };
        let mut jobs = vec![first];
        while jobs.len() < BATCH {
            match queue.try_recv() {
                Ok(job) => jobs.push(job),
                Err(_) => break,
            }
        }
        let (requests, waiting): (Vec<ShardRequest>, Vec<(usize, Reply)>) =
            jobs.into_iter().map(|Job { request, hops, reply }| (request, (hops, reply))).unzip();
        let replies = writer.run(&requests).await;
        let mut moved = Vec::new();
        for ((request, (hops, reply)), result) in requests.into_iter().zip(waiting).zip(replies) {
            match result {
                Err(error) if error.code == SHARD_MOVED && hops < REROUTES => moved.push(Job { request, hops: hops + 1, reply }),
                result => reply.send(result),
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
        if !trim.must_flush().is_empty() {
            due.notify_one();
        }
        // A writer kept busy by requests that append nothing covers its stream on the same period.
        if futures::FutureExt::now_or_never(cover_due.tick()).is_some() {
            cover(&mut writer).await;
        }
    }
    (writer, queue)
}

/// Has `writer` cover its stream with a marker frame where it lags (V5, [`ShardWriter::mark_idle`]). A failed marker
/// changes nothing a reader relies on: the next period, or the writer's next batch, covers the stream instead.
async fn cover(writer: &mut ShardWriter) {
    if let Err(error) = writer.mark_idle().await {
        tracing::debug!(%error, shard = writer.shard().0, "An idle shard writer's marker frame failed");
    }
}
