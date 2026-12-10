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
//! The start rule is [`starts_on`](super::sharded::starts_on) as home's wake applies it to the shards it runs in
//! process: a node starts exactly the shards seated on it, and an unseated shard starts on no node but home's, which seats
//! it first. At N = 1 no placement exists, so nothing is assigned and nothing runs.

use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::{Limits, UnpublishedBudget, roots::{Catalogs, empty}, shard_catalog_id},
    head::HeadState,
    history::ShardPlacement,
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::{GuardedWrite, Receipt, TransactState};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::sync::{mpsc, oneshot};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use super::home_side::HomeSide;
use super::own_log::{OwnLogPort, ShardDatabases, own_tail};
use super::remote_peers::HomeView;
use super::sharded::starts_on;
use super::topology::global_records;
use super::{ClaimOpener, FamilyClosure, ShardPort, ShardWriter, ShardWriterParts, TokenClaims, UnpublishedGate};
use crate::multi::WriterCore;

/// How long a seated writer waits before it asks home again after a refused or lost call.
const HOME_RETRY: Duration = Duration::from_millis(250);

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

type WriterJob = Box<dyn for<'a> FnOnce(&'a mut ShardWriter) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> + Send>;

enum Command {
    Transact { requests: Vec<GuardedWrite>, reply: oneshot::Sender<Vec<Result<Receipt>>> },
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
    Anomaly::from_code(crate::multi::shard::errors::SHARD_WRITER_TASK, "The seated shard writer stopped".to_owned())
}

/// The way to a running seated writer, which outlives the lock the node's table is held under.
#[derive(Clone)]
pub struct ShardHandle {
    commands: mpsc::UnboundedSender<Command>,
}

impl ShardHandle {
    /// Runs `requests` on the shard writer and answers each, in order.
    pub async fn transact(&self, requests: Vec<GuardedWrite>) -> Result<Vec<Result<Receipt>>> {
        let (reply, answer) = oneshot::channel();
        self.commands.send(Command::Transact { requests, reply }).map_err(|_| gone())?;
        answer.await.map_err(|_| gone())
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
/// Dropping it aborts the task; the new seat's takeover is what fences it.
pub struct RunningShard {
    epoch: u64,
    database: Uuid,
    handle: ShardHandle,
    stop: CancellationToken,
    _task: AbortOnDropHandle<()>,
}

impl RunningShard {
    /// Runs `writer`, whose port reaches `home`, as its own task.
    pub fn spawn(writer: ShardWriter, home: Arc<dyn HomeSide>, database: Uuid) -> Self {
        let (commands, queue) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let epoch = writer.epoch();
        let task = AbortOnDropHandle::new(tokio::spawn(drive(writer, home, queue, stop.clone())));
        Self { epoch, database, handle: ShardHandle { commands }, stop, _task: task }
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

/// The task of a seated writer: it takes what home pushes it (the global records and the frames home appends on its
/// behalf) as the lane of an in-process shard does, and runs the requests it is sent, one batch at a time.
async fn drive(mut writer: ShardWriter, home: Arc<dyn HomeSide>, mut queue: mpsc::UnboundedReceiver<Command>, stop: CancellationToken) {
    let mut seen = home.pushed().await.unwrap_or(0);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            command = queue.recv() => match command {
                Some(Command::Transact { requests, reply }) => { let _ = reply.send(writer.transact(&requests).await); }
                Some(Command::With(job)) => job(&mut writer).await,
                None => break,
            },
            pushed = home.pushed_after(seen) => match pushed {
                Ok(next) => {
                    seen = next;
                    if let Err(error) = writer.catch_up().await {
                        tracing::warn!(code = %error.code, shard = writer.shard().0, "A seated shard writer did not fold what home forwarded");
                    }
                }
                Err(error) => {
                    tracing::debug!(code = %error.code, shard = writer.shard().0, "Home did not answer a seated shard writer; it asks again");
                    tokio::time::sleep(HOME_RETRY).await;
                }
            },
        }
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
}

impl WriterCore {
    /// What a writer of a shard of this database that runs on another node than its home is built from.
    pub(crate) fn seated_factory(&self) -> SeatedFactory {
        SeatedFactory {
            database: self.options.database,
            buffers: Arc::clone(&self.buffers),
            claims: Arc::new(TokenClaims { database_id: self.options.database, keys: Arc::clone(&self.tokens) }),
            family: FamilyClosure::over(
                Arc::clone(&self.erasure_reader), Arc::clone(&self.options.domain_objects), self.options.database, self.options.erase_ledger_bytes,
            ),
            catalogs: self.catalogs.clone(),
            memory: Arc::clone(&self.options.memory),
            limits: self.options.limits,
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
}

/// Starts the writer of `shard` on this node under `seat` (SHARD-v2 R4): the seated side of home's wake, for one shard
/// whose home is elsewhere.
///
/// - The shard's database is taken over, which fences the seat of the writer that ran before: nothing it appended lands
///   after this, so what the log holds is final.
/// - The shard replays from the root home's followed head lists for it, or from an empty catalog under its own id, plus its
///   stream's frames above that root's frontier, read from its own database by version, interleaved with home's global
///   records over the same versions.
/// - The port registers the shard with home before it asks a grant (SHARD-v2 §7), and the writer takes what home forwards.
///
/// Refused `stale` where placement no longer names `seat`'s epoch: the next pass reads the new placement.
pub async fn start_seated(
    factory: &SeatedFactory, home: Arc<dyn HomeSide>, databases: Arc<dyn ShardDatabases>, view: &dyn HomeView, shard: ShardId, seat: Assigned,
) -> Result<RunningShard> {
    let (home_head, home_tail) = view.view().await?;
    if home_head.meta.shard_placement().epoch(shard) != Some(seat.epoch) {
        return Err(super::port::stale("Home's placement no longer seats the shard under this epoch"));
    }
    let (durable, listed) = factory.durable(&home_head, shard).await?;
    let frontier = listed.as_ref().map_or(Version(0), |root| root.frontier);
    let globals_through = Version(home_head.cut().basis.position());
    let log = databases.take_over(seat.database).await?;
    let frames = own_tail(log.as_ref(), shard, frontier, Version(u64::MAX)).await?;
    let globals = global_records(home_tail.as_ref(), frontier, globals_through).await?;
    let port = Arc::new(OwnLogPort::over(shard, Arc::clone(&home), databases, seat.database, log).await?);
    let home_epoch = home.home_epoch().await?;
    let (parts, gate) = factory.parts(shard, seat.epoch, home_epoch, durable, frontier, port as Arc<dyn ShardPort>)?;
    let mut writer = ShardWriter::new(parts)?;
    if let Some(root) = &listed {
        // Its next root resumes no earlier than this one.
        writer.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
        // A root above the shard's `Stream` covers frames of its own log; one at or below it names a position of home's log.
        let since = home_head.meta.shard_placement().stream_of(shard).map_or(0, |stream| stream.since);
        if root.frontier.0 > since {
            gate.rooted(root);
        }
    }
    writer.replay_stream(&frames, globals, globals_through).await?;
    writer.catch_up().await?;
    Ok(RunningShard::spawn(writer, home, seat.database))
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
