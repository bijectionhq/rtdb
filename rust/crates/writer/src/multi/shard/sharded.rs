//! The stage-1 runtime a [`WriterCore`] of more than one shard runs (SHARD-v1 §0, §3, §8, §9): home, every shard
//! writer in this process, the flush of each into its own catalog, and the trim gate over home's log.
//!
//! - [`WriterCore::start_shards`] builds it when the database's writer is seated with `MultiOptions::shards` above 1:
//!   from the seated writer's state at a first start, or, at the wake of a database that ran shards, home from its
//!   multiplexed log and every other shard from the root home's root of roots lists for it plus its stream's suffix.
//! - Each shard writer runs as its own task ([`Lane`]), with its own pipeline, `U`, prefetch, resolve and seal path, so
//!   the shards decide their batches at once and home commits their frames together (requirement 4).
//! - The pipeline is a router ([`Sharded::dispatch`]): it sends each transaction to the queue of the writer that owns
//!   its anchor place, home's for `HOME` and for every operation only home runs, and goes on to the next command; the
//!   writer answers the request itself. A writer that answers `Moved` catches up and the request is routed again, at
//!   most [`REROUTES`](super::REROUTES) times.
//! - A flush flushes every shard into its own catalog and home publishes the root of roots listing them; the trim
//!   gate records each root, and a shard whose own frames exceed `U` is flushed once a lane signals it.
//! - Split, merge, failover, park, fork and restore run the topology's functions over the writers at rest: each first
//!   stops every lane between two batches ([`Sharded::rest`]), and the next dispatch, or the pipeline's next turn,
//!   starts them again over the queues they left ([`Sharded::resume`]).
//!
//! A shard's grant waits on home, never on the pipeline or on another shard's task, so nothing here waits on itself. At
//! N = 1 nothing here is built.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use tokio::sync::{Notify, oneshot};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, Limits, ShardRoot, UnpublishedBudget, catalog_id, shard_catalog_id, write_census_snapshot},
    census::CensusFold,
    history::{PlacedRange, ShardPlacement},
    sections::{CensusRegisterEdit, CensusSnapshot, LineageMask, PersistedCensus, Punctured},
};
use rtdb_format::{log_record::shard::{PlaceRange, ShardId}, schema::Framed};
use rtdb_tx::{replay::{Committed, ReplayError}, transact::{Receipt, GuardedWrite, TransactState}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::{DatabaseId, Lsn, Version}, timestamp::Timestamp};

use super::super::{Parked, WriterCore, flush::Publications};
use super::lane::{Job, Lane, Queue, Reply, Routes};
use super::runtime::ShardFactory;
use super::{
    Bound, CatalogFlush, FailedOver, Handoff, Home, HomeLog, Merged, OwnLogPort, SHARD_UNSUPPORTED, SegmentHomeLog, ShardDatabases, ShardFlush,
    ShardPort, ShardReads, ShardRequest, ShardWriter, ShardWriterParts, TOPOLOGY_INVALID, TrimGate, TrimLedger, adopt, adopt_own, child_catalog,
    dispose_prepared, fail_over, fail_over_own, merge_for_park, merge_into_home, merge_own_into_home, move_to_own, restore, roots_for_fork, split,
    tail_across,
};

/// Chooses the splits a database of shards makes (SHARD-v1 §9 step 1). Stage 1 runs it only when asked
/// ([`WriterCore::apply_placement_policy`]).
// TODO(SHARD-v1 §9): automatic, rate-based splitting, which watches each shard's write rate and calls the policy on its
// own, is not built (VERIFY-DEBT).
pub trait PlacementPolicy: Send + Sync {
    /// The split to make now under `placement`, or `None`.
    fn propose(&self, placement: &ShardPlacement) -> Option<ProposedSplit>;
}

/// A split a [`PlacementPolicy`] proposes: `places`, which `giver` owns, go to the new shard `receiver`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProposedSplit {
    pub giver: ShardId,
    pub receiver: ShardId,
    pub places: Vec<PlaceRange>,
}

/// The runtime of a database of more than one shard.
pub struct Sharded {
    database: uuid::Uuid,
    home: Arc<Home>,
    log: Arc<SegmentHomeLog>,
    factory: ShardFactory,
    trim: Arc<TrimGate>,
    flush: CatalogFlush,
    /// Every writer at rest, home's included: a writer is here or in `lanes`, never both.
    writers: BTreeMap<ShardId, ShardWriter>,
    /// The queue each writer at rest left, with the requests its lane did not take; a shard with a writer at rest and no
    /// queue here has never run as a task.
    queues: BTreeMap<ShardId, Queue>,
    /// Every writer running as its own task.
    lanes: BTreeMap<ShardId, Lane>,
    /// The router into the lanes' queues.
    routes: Arc<Routes>,
    /// Signalled by a lane after a batch that left the trim gate asking a flush.
    due: Arc<Notify>,
    /// The newest root of each shard other than home, which home's next root lists.
    roots: BTreeMap<ShardId, ShardRoot>,
    /// The `Place` version of each receiver split off here: the change feed takes from it only the versions above.
    born: BTreeMap<ShardId, Version>,
    policy: Option<Box<dyn PlacementPolicy>>,
    memory: Arc<MemoryBudget>,
    limits: Limits,
    /// Stage 2, once the database opted in ([`Sharded::opt_into_stage_2`]): where its shards' own databases are created.
    own: Option<Arc<dyn ShardDatabases>>,
    /// Each shard whose stream lives in its own database: its port, and the trim gate of its own log in front of it,
    /// which keeps the shard's own frames above its root within `U` (SHARD-v1 §8 "Trim, stage 2"). Empty in stage 1.
    own_ports: BTreeMap<ShardId, (Arc<OwnLogPort>, Arc<TrimGate>)>,
}

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect(TOPOLOGY_INVALID, message.to_owned()) }

fn replay_failure(error: ReplayError) -> Anomaly {
    match error {
        ReplayError::Regressed(error) | ReplayError::Failed { error, .. } => error,
    }
}

impl Sharded {
    async fn commit_census_snapshots(
        &mut self, folds: Vec<(ShardId, CensusFold)>, publication: &super::super::flush::Publication,
        names: &rtdb_keys::lineage::ObjectNameKey, store: &Arc<dyn rtdb_unit_store::ObjectStore>,
        sections: impl FnOnce(Vec<PersistedCensus>) -> Result<rtdb_history::Entry>,
    ) -> Result<()> {
        let mut census = Vec::with_capacity(folds.len());
        let mut keys = Vec::new();
        for (shard, fold) in folds {
            let (digest, written) = write_census_snapshot(self.database, &fold, names, &publication.store).await?;
            keys.extend(written);
            census.push(PersistedCensus { shard, digest });
        }
        publication.keys.publish().await?;
        let pending = self.home.begin_global_sections(sections(census)?)?;
        rtdb_unit_store::collection::CollectionRecords::new(store.as_ref()).claim_log_tail(self.database, pending.version().0, &keys).await?;
        pending.commit().await?;
        Ok(())
    }

    /// The shards running here, home included, at rest or as tasks.
    pub fn shards(&self) -> BTreeSet<ShardId> { self.writers.keys().chain(self.lanes.keys()).copied().collect() }

    /// Home, which grants, sequences and appends for every shard.
    pub fn home(&self) -> &Arc<Home> { &self.home }

    /// The writer of `shard`, while it runs here and is at rest: after a topology operation, a flush or
    /// [`Sharded::transact`], and before the next dispatch.
    pub fn writer(&self, shard: ShardId) -> Option<&ShardWriter> { self.writers.get(&shard) }

    /// Home's state: its writer's at rest, else the state its running lane last published.
    pub fn home_head(&self) -> Option<rtdb_fold_persisted::head::HeadState> {
        self.writers.get(&ShardId::HOME).map(|writer| writer.head().clone())
            .or_else(|| self.lanes.get(&ShardId::HOME).and_then(|lane| lane.reader().head()))
    }

    /// What a lane signals after a batch that left the trim gate asking a flush: the pipeline then runs
    /// [`Sharded::enforce_trim`].
    pub(crate) fn trim_due(&self) -> Arc<Notify> { Arc::clone(&self.due) }

    /// The newest root of each shard other than home, as home's next root lists them.
    pub fn roots(&self) -> Vec<ShardRoot> { self.roots.values().cloned().collect() }

    /// The trim gate over home's log.
    pub fn trim(&self) -> &TrimGate { &self.trim }

    /// Masks every later flush's files under `erased`, the lineage chain's erasures read at `mark` (SHARD-v1 §8).
    pub(crate) fn erasures(&self, erased: Arc<rtdb_fold_core::erasure::LineageErasures>, mark: Option<rtdb_fold_core::erasure::LedgerMark>) {
        self.flush.erasures(erased, mark);
    }

    /// Whether a shard's catalog, at rest, must drop sketches before a root names it, under the lineage chain's
    /// erasures as the database last read them: an erase entry overtook the roots just written.
    /// A shard that owns no place publishes no root of its own, so it is not looked at.
    pub(crate) fn roots_overtaken(&self) -> bool {
        self.writers.iter()
            .filter(|(shard, writer)| **shard == ShardId::HOME || !writer.places().is_empty())
            .any(|(_, writer)| self.flush.drops_sketches(writer.head().catalog()))
    }

    /// Takes the earliest mark the shards' files written since the last take were masked under.
    pub(crate) fn take_unrooted(&self) -> Option<rtdb_fold_core::erasure::LedgerMark> { self.flush.take_unrooted() }

    /// Appends `sections`, a Pass B control entry of home's own stream such as `Punctured`, through home's writer at rest.
    pub(crate) async fn append_home_sections(&mut self, sections: rtdb_history::Entry) -> Result<()> {
        self.rest().await?;
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        home_writer.append_control_sections(sections).await
    }

    /// What the serving layer reads this database through (SHARD-v1 §4): every running writer's reader, home's
    /// placement map, and each split receiver's birth version.
    pub fn reads(&self) -> ShardReads {
        ShardReads {
            readers: self.writers.iter().map(|(shard, writer)| (*shard, writer.reader()))
                .chain(self.lanes.iter().map(|(shard, lane)| (*shard, lane.reader())))
                .collect(),
            placement: self.home.placement(),
            born: self.born.clone(),
        }
    }

    /// The parts of a new writer of `shard` under `epoch` over `durable`, sending its frames through the trim gate.
    fn parts(&self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version) -> Result<ShardWriterParts> {
        let parts = self.factory.writer_parts(shard, epoch, durable, UnpublishedBudget::new(self.limits)?, globals_through)?;
        Ok(ShardWriterParts { port: Arc::clone(&self.trim) as Arc<dyn ShardPort>, ..parts })
    }

    /// The parts of a new writer of `shard`, whose stream lives in its own database, sending its frames through `port`
    /// behind a trim gate of its own log (SHARD-v1 §8 "Trim, stage 2"): the shard flushes once its own frames above its
    /// root exceed `U`, as in stage 1, and never waits on another shard's flush, since no other stream shares its log.
    fn own_parts(
        &self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version, port: &Arc<OwnLogPort>,
    ) -> Result<(ShardWriterParts, Arc<TrimGate>)> {
        let gate = Arc::new(TrimGate::new(Arc::clone(port) as Arc<dyn ShardPort>, TrimLedger::new(self.limits.unpublished_bytes, Lsn(1))));
        let parts = self.factory.writer_parts(shard, epoch, durable, UnpublishedBudget::new(self.limits)?, globals_through)?;
        Ok((ShardWriterParts { port: Arc::clone(&gate) as Arc<dyn ShardPort>, ..parts }, gate))
    }

    /// The trim gate `shard`'s writer submits through: its own log's in stage 2, home's otherwise.
    fn gate_of(&self, shard: ShardId) -> Arc<TrimGate> {
        self.own_ports.get(&shard).map_or_else(|| Arc::clone(&self.trim), |(_, gate)| Arc::clone(gate))
    }

    /// Opts this database into stage 2 (SHARD-v1 §9 "Moving a shard to stage 2"): its shards' own databases are created
    /// in `databases`. Nothing moves by itself: a shard moves by [`Sharded::move_to_own`] or is split off into its own
    /// database by [`Sharded::split_to_own`]. A database that never opts in stays in stage 1, and N = 1 builds no
    /// runtime at all.
    pub fn opt_into_stage_2(&mut self, databases: Arc<dyn ShardDatabases>) { self.own = Some(databases); }

    fn own_databases(&self) -> Result<Arc<dyn ShardDatabases>> {
        self.own.clone().ok_or_else(|| Anomaly::unsupported(SHARD_UNSUPPORTED, "The database has not opted into stage 2"))
    }

    /// The port of `shard`, whose stream lives in its own database; `None` in stage 1.
    pub fn own_port(&self, shard: ShardId) -> Option<Arc<OwnLogPort>> { self.own_ports.get(&shard).map(|(port, _)| Arc::clone(port)) }

    /// The trim gate of `shard`'s own log; `None` in stage 1.
    pub fn own_gate(&self, shard: ShardId) -> Option<Arc<TrimGate>> { self.own_ports.get(&shard).map(|(_, gate)| Arc::clone(gate)) }

    /// Moves `shard`'s stream into a new database of its own (SHARD-v1 §9 "Moving a shard to stage 2", [`move_to_own`])
    /// over the writers at rest, and reopens its writer on the port that appends there, from the state it had committed.
    /// Answers the new database.
    pub async fn move_to_own(&mut self, shard: ShardId) -> Result<uuid::Uuid> {
        if shard == ShardId::HOME {
            return Err(invalid("Home's stream is its own database's log"));
        }
        let databases = self.own_databases()?;
        self.rest().await?;
        if !self.writers.contains_key(&shard) {
            return Err(invalid("No writer of that shard runs here"));
        }
        let database = uuid::Uuid::new_v4();
        let port = Arc::new(move_to_own(&self.home, shard, databases, database).await?);
        let old = self.writers.remove(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let (epoch, globals_through) = (old.epoch(), old.globals_through());
        let (parts, gate) = self.own_parts(shard, epoch, old.end(), globals_through, &port)?;
        let writer = ShardWriter::open(parts).await?;
        self.writers.insert(shard, writer);
        self.own_ports.insert(shard, (port, gate));
        Ok(database)
    }

    /// Splits `places`, which `giver` owns, off to the new shard `receiver` in a database of its own (SHARD-v1 §9, stage
    /// 2): the giver flushes, home appends `Prepare`, creates the receiver's database born empty and names it in
    /// `Stream` (step 1), then appends the `Place`; the receiver is built over the giver's state at its root, adopts
    /// the giver's tail through the `Place` into its own log as a copied `Adopted` of at most `U` bytes ([`adopt_own`]),
    /// and flushes; the giver flushes again, and home publishes the root of roots listing both. Answers the handoff
    /// and the receiver's database.
    pub async fn split_to_own(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<(Handoff, uuid::Uuid)> {
        let databases = self.own_databases()?;
        self.rest().await?;
        if receiver == ShardId::HOME || receiver.0 >= self.factory.shards().get() || self.writers.contains_key(&receiver) {
            return Err(invalid("A split gives places to a configured shard that runs no writer yet"));
        }
        if !self.writers.contains_key(&giver) {
            return Err(invalid("No writer of that shard runs here"));
        }
        let frontier = if giver == ShardId::HOME { self.publish().await?.frontier } else { self.flush_shard(giver).await?.frontier };
        let database = uuid::Uuid::new_v4();
        let port = Arc::new(super::own_log::stream_to_own(&self.home, receiver, databases, database).await?);
        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let base = giving.head().clone();
        let handoff = split(&self.home, giving, receiver, places.clone()).await?;
        let ranges = places.iter().map(PlacedRange::from).collect::<Vec<_>>();
        let base = base.census_for_split_receiver(|place| ranges.iter().any(|range| range.holds(place)))?;
        let catalog = base.catalog().with_catalog_id(catalog_id(self.database, receiver))
            .with_places(Some(places))?
            .with_shard_roots(Vec::new())?;
        let base = base.with_catalog(Arc::new(catalog));
        let durable = TransactState::new(base, Arc::clone(&self.memory));
        let (parts, gate) = self.own_parts(receiver, handoff.epoch, durable, frontier, &port)?;
        let mut writer = ShardWriter::new(parts)?;
        // A giver writing its own log hands over its tail read across home's log and its own.
        let giver_log = self.own_ports.get(&giver).map(|(own, _)| own.log())
            .zip(self.home.placement().stream_of(giver).map(|own| Version(own.since)));
        let giver_log = giver_log.as_ref().map(|(log, since)| (log.as_ref(), *since));
        adopt_own(&self.home, self.log.as_ref(), giver_log, &handoff, &mut writer, frontier, self.limits.unpublished_bytes).await?;
        self.writers.insert(receiver, writer);
        self.own_ports.insert(receiver, (port, gate));
        self.born.insert(receiver, handoff.place);
        self.flush_shard(receiver).await?;
        if giver != ShardId::HOME {
            self.flush_shard(giver).await?;
        }
        self.publish().await?;
        Ok((handoff, database))
    }

    /// Routes `request` by its anchor place (SHARD-v1 §3 step 1) to the queue of the writer that owns it, home's for
    /// `HOME` and for every operation only home runs, starting every writer at rest first; the writer answers on
    /// `reply`. A writer that answers `Moved` catches up on the placement map and the request is routed again; past
    /// [`REROUTES`](super::REROUTES) the `Moved` is the answer. Waits on nothing: the pipeline goes on at once.
    pub(crate) fn dispatch(&mut self, request: ShardRequest, reply: Reply) {
        self.resume();
        self.routes.dispatch(Job { request, hops: 0, reply });
    }

    /// Answers `request` as [`Sharded::dispatch`] routes it, then brings every writer to rest and flushes each shard
    /// the trim gate asks: the serial entry point, after which every writer can be looked at ([`Sharded::writer`]).
    pub async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.dispatch(ShardRequest::Plain(request.clone()), Reply::Receipt(reply));
        let reply = answer.await
            .unwrap_or_else(|_| Err(Anomaly::fault("rtdb/transaction-order", "A shard writer answers every request")));
        self.rest().await?;
        self.enforce_trim().await?;
        reply
    }

    /// Starts every writer at rest as its own task over the queue it left, or a new one, and routes again the requests
    /// left in the queue of a shard that runs no writer any more, a merged one, to the shard that owns them now.
    pub(crate) fn resume(&mut self) {
        for (shard, writer) in std::mem::take(&mut self.writers) {
            let queue = self.queues.remove(&shard).unwrap_or_else(|| self.routes.open(shard));
            let lane = Lane::spawn(writer, queue, Arc::clone(&self.routes), self.gate_of(shard), Arc::clone(&self.due));
            self.lanes.insert(shard, lane);
        }
        for (shard, mut queue) in std::mem::take(&mut self.queues) {
            self.routes.close(shard);
            while let Ok(job) = queue.try_recv() {
                self.routes.dispatch(job);
            }
        }
    }

    /// Stops every lane between two batches, each once its batch in flight is answered, and takes its writer and queue
    /// back: the operation that follows runs over writers at rest. A lane whose task ended early loses its writer and
    /// its queue, and the error is the answer once every other lane is at rest.
    pub async fn rest(&mut self) -> Result<()> {
        for lane in self.lanes.values() {
            lane.halt();
        }
        let mut failed = None;
        for (shard, lane) in std::mem::take(&mut self.lanes) {
            match lane.rest().await {
                Ok((writer, queue)) => {
                    self.writers.insert(shard, writer);
                    self.queues.insert(shard, queue);
                }
                Err(error) => {
                    self.routes.close(shard);
                    failed = Some(error);
                }
            }
        }
        self.fold_pushed().await;
        failed.map_or(Ok(()), Err)
    }

    /// Has every writer at rest fold what home appended on its behalf since it last caught up, as a running lane does
    /// on home's push: a cross-shard participant's `Apply` or `Void` (SHARD-v1 §6.3 step 6). A lane halted before it
    /// took the push leaves its writer's head below its stream, and a writer at rest folds nothing until it runs again,
    /// so a fresh read on it would wait for a fold no one makes (§4). A writer that fails to fold keeps its head, and a
    /// fresh read on it refuses `fresh-behind` after its patience; the operation that brought it to rest is not failed
    /// for it.
    async fn fold_pushed(&mut self) {
        let home = Arc::clone(&self.home);
        for (shard, writer) in &mut self.writers {
            let behind = home.owes(*shard) || home.stream_head(*shard).is_some_and(|head| head > writer.stream_through());
            if behind && let Err(error) = writer.catch_up().await {
                tracing::warn!(code = %error.code, shard = shard.0, "A shard writer at rest did not fold the frames home appended on its behalf");
            }
        }
    }

    /// Whether the trim gate asks a shard's flush ([`Sharded::enforce_trim`]).
    /// A closed gate asks a trim round too, flush or none: only a trim reopens it ([`TrimLedger::closed`]).
    pub(crate) fn trim_pending(&self) -> bool { !self.must_flush().is_empty() || self.trim.closed() }

    /// The shards to flush: those home's trim gate asks (§8 "Trim, stage 1"), and each writing its own log whose own
    /// frames above its root exceed `U` (§8 "Trim, stage 2").
    pub(crate) fn must_flush(&self) -> Vec<ShardId> {
        let mut due = self.trim.must_flush();
        if self.trim.control_due() && !due.contains(&ShardId::HOME) {
            due.push(ShardId::HOME);
        }
        for (shard, (_, gate)) in &self.own_ports {
            // A closed own gate asks its shard's flush too: only a root of the own log and the trim after it reopens it.
            if (!gate.must_flush().is_empty() || gate.closed()) && !due.contains(shard) {
                due.push(*shard);
            }
        }
        due
    }

    /// Whether `root`'s `through` names a position of `shard`'s own log, its frontier above the shard's `Stream`, as
    /// opposed to one of home's log, whose frames home's ledger counts and home's bound holds. An own gate takes only a
    /// root of its own log: a root at or below `Stream` recorded there would put a home-log position among the own
    /// log's, and cover (or fail to cover) frames the own log does not hold.
    fn root_in_own_log(&self, shard: ShardId, root: &ShardRoot) -> bool {
        self.home.placement().stream_of(shard).is_some_and(|stream| root.frontier > Version(stream.since))
    }

    /// Flushes each shard whose own frames above its root exceed `U` (SHARD-v1 §8 "Trim, stage 1"), over writers at
    /// rest, and publishes the root of roots listing the new roots. Returns home's entry of the root it published.
    pub(crate) async fn enforce_trim(&mut self) -> Result<Option<ShardRoot>> {
        let due = self.must_flush();
        if due.is_empty() {
            return Ok(None);
        }
        self.rest().await?;
        for shard in due.into_iter().filter(|shard| *shard != ShardId::HOME) {
            self.flush_shard(shard).await?;
        }
        self.publish().await.map(Some)
    }

    /// Flushes `shard`, other than home, into its own catalog, and records its root for home's next root.
    async fn flush_shard(&mut self, shard: ShardId) -> Result<ShardRoot> {
        let writer = self.writers.get_mut(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let through = writer.applied_through();
        let root = self.flush.flush(writer, through).await?;
        match self.own_ports.get(&shard) {
            // Stage 2: the root's `through` is a position of the shard's own log, which its own gate keeps; it covers
            // every frame of the shard home's log holds, all below its `Stream`, so home's log keeps none for it.
            Some((_, gate)) => {
                // An own gate counts only frames its own log holds: a root naming home's log is home's ledger's.
                if self.root_in_own_log(shard, &root) {
                    gate.rooted(&root);
                }
                self.trim.rooted_at(shard, Lsn(HomeLog::next(self.log.as_ref()).0.saturating_sub(1)));
            }
            None => self.trim.rooted(&root),
        }
        self.roots.insert(shard, root.clone());
        Ok(root)
    }

    /// Flushes home and publishes its root, the root of roots, listing every other shard's newest root.
    async fn publish(&mut self) -> Result<ShardRoot> {
        let roots = self.roots.values().cloned().collect();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let root = self.flush.publish_roots(home_writer, roots).await?;
        self.trim.rooted_at(ShardId::HOME, root.through);
        self.trim_own().await;
        Ok(root)
    }

    /// Trims each own log below its shard's root that the root of roots just published lists (SHARD-v1 §8 "Trim, stage
    /// 2"), under stage 1's rules applied to the shard's own trim gate: the log goes below the minimum `replay_start`,
    /// which must lie above the root's `through`, so the shard's replay resumes after what is dropped. A root that
    /// covers no frame of the shard's own log, one at or below its `Stream`, names a position of home's log, and trims
    /// nothing. A trim that fails drops nothing and fails nothing: the next root of roots tries again, as today's flush
    /// retries a drop.
    async fn trim_own(&self) {
        let Some(databases) = self.own.as_ref() else { return };
        let placement = self.home.placement();
        for (shard, (port, gate)) in &self.own_ports {
            let (Some(root), Some(stream)) = (self.roots.get(shard), placement.stream_of(*shard)) else { continue };
            // The own gate's trim ends its round and reopens it, whether or not the own log has a drop to make.
            let point = gate.begin_trim();
            if root.frontier <= Version(stream.since) || root.through.0 == 0 || point.0 <= root.through.0 {
                // No drop is made below the point, so the ledger's trim point stays where it is.
                continue;
            }
            match databases.trim(port.database(), root).await {
                Ok(()) => gate.commit_trim(point),
                Err(error) => tracing::warn!(code = %error.code, database = %port.database(), shard = shard.0,
                    "A shard's own log was not trimmed below its root; the next root of roots tries again"),
            }
        }
    }

    /// Flushes every shard into its own catalog and publishes the root of roots listing them (SHARD-v1 §8 "Flush").
    /// Returns home's entry: the log position of the `RootPublish` is one past its `through`.
    pub async fn flush_all(&mut self) -> Result<ShardRoot> {
        self.rest().await?;
        let shards: Vec<ShardId> = self.writers.iter()
            .filter(|(shard, writer)| **shard != ShardId::HOME && !writer.places().is_empty())
            .map(|(shard, _)| *shard).collect();
        for shard in shards {
            self.flush_shard(shard).await?;
        }
        self.publish().await
    }

    /// Splits `places`, which `giver` owns, off to the new shard `receiver` (SHARD-v1 §9): the giver flushes, so the
    /// receiver opens from its root, home appends the `Place`, the receiver is built over the giver's state at that
    /// root under its own catalog id and the moved places, adopts the giver's tail through the `Place`, and flushes;
    /// the giver flushes again so its root names the places it kept, and home publishes the root of roots listing both.
    ///
    /// The receiver's catalog takes over every file of the giver's, as a fork's does: the moved places' rows are among
    /// them, and its reads never reach the others, which it does not own.
    pub async fn split(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
        self.rest().await?;
        if receiver == ShardId::HOME || receiver.0 >= self.factory.shards().get() || self.writers.contains_key(&receiver) {
            return Err(invalid("A split gives places to a configured shard that runs no writer yet"));
        }
        let frontier = if giver == ShardId::HOME { self.publish().await?.frontier } else { self.flush_shard(giver).await?.frontier };
        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let base = giving.head().clone();
        let handoff = split(&self.home, giving, receiver, places.clone()).await?;
        let ranges = places.iter().map(PlacedRange::from).collect::<Vec<_>>();
        let base = base.census_for_split_receiver(|place| ranges.iter().any(|range| range.holds(place)))?;
        let catalog = base.catalog().with_catalog_id(catalog_id(self.database, receiver))
            .with_places(Some(places))?
            .with_shard_roots(Vec::new())?;
        let base = base.with_catalog(Arc::new(catalog));
        let durable = TransactState::new(base, Arc::clone(&self.memory));
        let mut writer = ShardWriter::new(self.parts(receiver, handoff.epoch, durable, frontier)?)?;
        adopt(&self.home, self.log.as_ref(), &handoff, &mut writer, frontier).await?;
        self.writers.insert(receiver, writer);
        self.born.insert(receiver, handoff.place);
        self.flush_shard(receiver).await?;
        if giver != ShardId::HOME {
            self.flush_shard(giver).await?;
        }
        self.publish().await?;
        Ok(handoff)
    }

    /// Merges `shard` into home (SHARD-v1 §8) and publishes the root of roots without it. A merge refused partway ends
    /// the giver's writer here; its places' committed frames stay in home's log, and a failover reopens it.
    pub async fn merge(&mut self, shard: ShardId) -> Result<Merged> {
        if shard == ShardId::HOME {
            return Err(invalid("Home never merges into another shard"));
        }
        self.rest().await?;
        let giver = self.writers.remove(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let root = self.roots.remove(&shard);
        self.born.remove(&shard);
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let merged = match self.own_ports.remove(&shard) {
            // Stage 2: the giver's stream goes back to home's log, its tail copied, and its database is disposed of.
            Some((port, _)) => {
                let databases = self.own.clone()
                    .ok_or_else(|| Anomaly::unsupported(SHARD_UNSUPPORTED, "The database has not opted into stage 2"))?;
                let unpublished = self.limits.unpublished_bytes;
                merge_own_into_home(&self.home, self.log.as_ref(), &port, databases.as_ref(), giver, home_writer, root, unpublished).await?
            }
            None => merge_into_home(&self.home, self.log.as_ref(), &self.flush, giver, home_writer, root).await?,
        };
        self.publish().await?;
        Ok(merged)
    }

    /// Fails over `shard`, whose writer on `failed` died (SHARD-v1 §9, stage 1): home fences its epoch, and, every shard
    /// running in this process in stage 1, its successor opens here under the new epoch, from the state the old writer
    /// had committed, catching up on the frames home committed for it.
    pub async fn fail_over(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
        if shard == ShardId::HOME {
            return Err(invalid("Home fails over by its writer epoch, not by a Place"));
        }
        self.rest().await?;
        if self.own_ports.contains_key(&shard) {
            return self.fail_over_own(shard, nodes, failed).await;
        }
        let failed_over = fail_over(&self.home, self.database, shard, nodes, failed).await?;
        if let Some(old) = self.writers.remove(&shard) {
            // The global records the old writer's state applied, which its successor goes on from (V6).
            let globals_through = old.globals_through();
            let durable = old.end();
            let successor = ShardWriter::open(self.parts(shard, failed_over.epoch, durable, globals_through)?).await?;
            self.writers.insert(shard, successor);
        }
        Ok(failed_over)
    }

    /// Fails over `shard`, whose stream lives in its own database (SHARD-v1 §9 stage 2, [`fail_over_own`]): the takeover
    /// of its database fences the dead writer's seat, home's fence bumps its epoch and every append the dead writer lost
    /// is resolved from the log whose end they fixed; the successor opens here on the new port under the new epoch.
    async fn fail_over_own(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
        let databases = self.own_databases()?;
        let database = self.home.placement().stream_of(shard).map(|own| own.database())
            .ok_or_else(|| invalid("The shard's stream lives in home's log"))?;
        let (failed_over, port) = fail_over_own(&self.home, databases, database, shard, nodes, failed).await?;
        let port = Arc::new(port);
        let old = self.writers.remove(&shard);
        let (_, gate) = self.own_ports.remove(&shard).ok_or_else(|| invalid("The shard's stream lives in home's log"))?;
        if let Some(old) = old {
            let globals_through = old.globals_through();
            let (parts, gate) = self.own_parts(shard, failed_over.epoch, old.end(), globals_through, &port)?;
            let successor = ShardWriter::open(parts).await?;
            self.writers.insert(shard, successor);
            self.own_ports.insert(shard, (port, gate));
        } else {
            self.own_ports.insert(shard, (port, gate));
        }
        Ok(failed_over)
    }

    /// Merges every shard into home so the database parks as one shard (SHARD-v1 §8 "Park"), and publishes home's
    /// root listing none. Home's writer is all that runs afterwards. A shard writing its own log merges first, its
    /// stream back into home's log and its database disposed of.
    pub async fn merge_for_park(&mut self) -> Result<Vec<Merged>> {
        self.rest().await?;
        let mut merged_own = Vec::new();
        for shard in self.own_ports.keys().copied().collect::<Vec<_>>() {
            merged_own.push(self.merge(shard).await?);
        }
        let shards: Vec<ShardId> = self.writers.keys().copied().filter(|shard| *shard != ShardId::HOME).collect();
        // A giver whose frames above its root home's head has passed cannot hand them back as its tail; it flushes
        // first, while it still owns its places, and home's root of roots lists that root before the merge's
        // `Adopted` names it (SHARD-v1 §8 step 2). A shard that owns no place has no root, and is merged as it stands.
        let unflushed: Vec<ShardId> = shards.iter().copied().filter(|shard| self.writers.get(shard).is_some_and(|writer| {
            !writer.places().is_empty() && writer.head().catalog().frontier() < writer.applied_through()
        })).collect();
        for shard in &unflushed {
            self.flush_shard(*shard).await?;
        }
        if !unflushed.is_empty() {
            self.publish().await?;
        }
        let givers: Vec<ShardWriter> = shards.iter().filter_map(|shard| self.writers.remove(shard)).collect();
        let roots: Vec<ShardRoot> = std::mem::take(&mut self.roots).into_values().collect();
        self.born.clear();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let merged = merge_for_park(&self.home, self.log.as_ref(), &self.flush, home_writer, givers, &roots).await?;
        self.publish().await?;
        merged_own.extend(merged);
        Ok(merged_own)
    }

    /// Every placed shard's root a fork at `c` lists (SHARD-v1 §8 "Fork at c"), flushing the shards whose newest root
    /// falls short; home publishes the root of roots listing them, so the parent's root reaches every one.
    pub async fn fork_roots(&mut self, c: Version) -> Result<Vec<ShardRoot>> {
        self.rest().await?;
        let placement = self.home.placement();
        let listed = self.roots();
        let shards: Vec<ShardId> = self.writers.keys().copied().filter(|shard| *shard != ShardId::HOME).collect();
        let mut writers: Vec<ShardWriter> = shards.iter().filter_map(|shard| self.writers.remove(shard)).collect();
        let roots = roots_for_fork(&placement, &self.flush, &mut writers, &listed, c).await;
        for writer in writers {
            self.writers.insert(writer.shard(), writer);
        }
        let roots = roots?;
        for root in &roots {
            self.trim.rooted(root);
            self.roots.insert(root.shard, root.clone());
        }
        self.publish().await?;
        Ok(roots)
    }

    /// The fork child's catalog from home's image, listing `roots` ([`child_catalog`]), while home's writer is at rest, as
    /// [`Sharded::fork_roots`] leaves it.
    pub fn fork_catalog(&self, roots: Vec<ShardRoot>) -> Result<BoundedCatalog> {
        let home_writer = self.writers.get(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        child_catalog(home_writer.head().catalog(), roots)
    }

    /// Restores the database by home's global `sections`, carrying a Pass B `Restored` section (SHARD-v1 §8 "Restore"),
    /// across every writer here.
    pub async fn restore(&mut self, sections: rtdb_history::Entry) -> Result<Bound> {
        self.rest().await?;
        let mut writers: Vec<ShardWriter> = std::mem::take(&mut self.writers).into_values().collect();
        let bound = restore(&self.home, &self.flush, &mut writers, sections).await;
        for writer in writers {
            self.writers.insert(writer.shard(), writer);
        }
        bound
    }

    /// Sets the policy [`WriterCore::apply_placement_policy`] asks.
    pub fn set_placement_policy(&mut self, policy: Box<dyn PlacementPolicy>) { self.policy = Some(policy); }

    /// Makes the split the placement policy proposes, if any.
    pub async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>> {
        let Some(proposed) = self.policy.as_ref().and_then(|policy| policy.propose(&self.home.placement())) else { return Ok(None) };
        self.split(proposed.giver, proposed.receiver, proposed.places).await.map(Some)
    }
}

impl WriterCore {
    pub(in crate::multi) async fn edit_sharded_census(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        let epoch = self.authority()?;
        let buffers = Arc::clone(&self.buffers);
        let memory = Arc::clone(&self.options.memory);
        let publication = self.flush_read().publications_under(epoch).publication();
        let names = self.catalogs.lineage_keys.object_names().clone();
        let store = Arc::clone(&self.store);
        let time = self.commit_time().await?;
        let sharded = self.sharded_or_refuse()?;
        sharded.rest().await?;
        let time = sharded.writers.values().fold(time, |time, writer| time.max(writer.head().meta.census_fold().moment_time()));
        let home = sharded.writer(ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        if home.head().meta.census_register() != &declaration {
            let previous = home.head().meta.census_register().version();
            let mut rebuilt = Vec::with_capacity(sharded.writers.len());
            for (&shard, writer) in &sharded.writers {
                let fold = writer.head().rebuild_census_register(previous, declaration.clone(), time, &buffers, &memory, Some(shard)).await?;
                rebuilt.push((shard, fold));
            }
            sharded.commit_census_snapshots(rebuilt, &publication, &names, &store, |entries| {
                let edit = Framed::encode(&CensusRegisterEdit { previous, declaration })?.into_untyped();
                let snapshot = Framed::encode(&CensusSnapshot { entries })?.into_untyped();
                rtdb_history::Entry::new(vec![edit, snapshot])
            }).await?;
            sharded.home.raise_commit_ts(time);
        }
        for writer in sharded.writers.values_mut() { writer.catch_up().await?; }
        sharded.flush_all().await?;
        Ok(())
    }

    pub(in crate::multi) async fn apply_sharded_lineage_mask(
        &mut self, erases: Vec<([u8; 16], u64)>, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<()> {
        let epoch = self.authority()?;
        let publication = self.flush_read().publications_under(epoch).publication();
        let names = self.catalogs.lineage_keys.object_names().clone();
        let store = Arc::clone(&self.store);
        let time = self.commit_time().await?;
        let sharded = self.sharded_or_refuse()?;
        sharded.rest().await?;
        let time = sharded.writers.values().fold(time, |time, writer| time.max(writer.head().meta.census_fold().moment_time()));
        let mut folded = Vec::with_capacity(sharded.writers.len());
        for (&shard, writer) in &sharded.writers {
            folded.push((shard, writer.head().census_for_lineage_masks(time, masks)?));
        }
        sharded.commit_census_snapshots(folded, &publication, &names, &store, |entries| {
            let mask = Framed::encode(&LineageMask {
                erases: erases.into_iter().map(|(id, pos)| (DatabaseId(id), Version(pos))).collect(),
            })?.into_untyped();
            let snapshot = Framed::encode(&CensusSnapshot { entries })?.into_untyped();
            rtdb_history::Entry::new(vec![mask, snapshot])
        }).await?;
        sharded.home.raise_commit_ts(time);
        for writer in sharded.writers.values_mut() { writer.catch_up().await?; }
        sharded.flush_all().await?;
        Ok(())
    }

    pub async fn recorded_census(
        &self, time: Option<rtdb_value::timestamp::Timestamp>,
    ) -> Result<rtdb_fold_persisted::census::Aggregate> {
        self.recorded_census_at(time).await.map(|(aggregate, _)| aggregate)
    }

    pub async fn recorded_census_at(
        &self, time: Option<rtdb_value::timestamp::Timestamp>,
    ) -> Result<(rtdb_fold_persisted::census::Aggregate, rtdb_value::timestamp::Timestamp)> {
        use rtdb_fold_persisted::census::Aggregate;

        let state = self.state();
        let home = state.transactions.head();
        let placement = home.meta.shard_placement();
        let mut shard_heads = vec![home.clone()];
        let through = state.stream.version(state.head)?;
        for shard in placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()) {
            let head = if let Some(stream) = placement.stream_of(shard) {
                let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard && root.frontier <= through)
                    .ok_or_else(|| Anomaly::fault(super::SHARD_EXACT_ROOT_MISSING, "The recorded cut has no root for a placed shard"))?;
                let head = home.shard_root_head(listed).await?;
                let databases = self.shard_databases()?;
                let log = databases.reader(stream.database()).await?;
                let epoch = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.epoch;
                let source = SegmentHomeLog::new(self.db_log.clone(), epoch, state.head)?;
                let frames = tail_across(&source, log.as_ref(), shard, Version(stream.since), listed.frontier, through).await?;
                let globals = super::topology::global_records(&source, listed.frontier, through).await?;
                let mut shard_state = TransactState::new(head, Arc::clone(&self.options.memory));
                super::fold_exact(&mut shard_state, &frames, &globals, through, shard).await?;
                shard_state.head().clone()
            } else {
                Committed::open_shard(&self.db_log, &self.catalogs, self.options.adapter_receipt_retention, state.head, home, shard)
                    .await.map_err(replay_failure)?.transactions.head().clone()
            };
            shard_heads.push(head);
        }
        let time = time.unwrap_or_else(|| shard_heads.iter().map(|head| head.meta.census_fold().time()).max().unwrap_or(Timestamp::MIN));
        let moment_time = shard_heads.iter().map(|head| head.meta.census_fold().moment_time()).max().unwrap_or(Timestamp::MIN);
        let mut aggregate = Aggregate::empty(home.meta.census_register().clone());
        let masks = self.erasure_reader.current();
        for head in shard_heads {
            let mut fold = head.meta.census_fold().clone();
            fold.advance_at(time, moment_time)?;
            let catalog = head.snapshot().table_catalog();
            let totals = fold.aggregate_with_erases(head.snapshot().lineage_keys(), catalog.entries().map(|entry| &entry.table), &masks)?;
            aggregate.merge(&totals)?;
        }
        Ok((aggregate, moment_time))
    }

    /// Builds the stage-1 shard runtime of this seated writer (SHARD-v1 §0): [`WriterCore::shard_runtime`] hands the
    /// log to home, and every shard other than home that home's root of roots lists, or whose stream the log holds,
    /// opens from its listed root plus its stream's suffix ([`Committed::open_shard`]), under its epoch in the placement
    /// map. A shard that owns no place runs no writer. A shard whose stream lives in its own database opens from that
    /// database instead ([`WriterCore::wake_own_shards`]); a database in stage 1 has none. Refused at N = 1 as
    /// `shard_runtime` refuses it.
    pub async fn start_shards(&mut self) -> Result<()> {
        if self.sharded.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, TOPOLOGY_INVALID, "The shard runtime is running already"));
        }
        let end = self.state().head;
        let tail = Lsn(end.0 + 1);
        let home_head = self.state().transactions.head().clone();
        let listed: Vec<ShardRoot> = home_head.catalog().shard_roots().to_vec();
        let mut opened: BTreeSet<ShardId> = listed.iter().map(|root| root.shard).collect();
        if self.state().multiplexed() {
            opened.extend(self.state().streams.heads().map(|(ordinal, _)| ShardId(ordinal)));
        }
        opened.remove(&ShardId::HOME);
        let publications: Publications = self.flush_read().publications()?;
        let chain = self.flush_read().chain_from();
        let retention = self.options.adapter_receipt_retention;
        let runtime = self.shard_runtime()?;
        let (home, log, mut home_writer, factory) = runtime.into_parts();
        let trim = Arc::new(TrimGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, TrimLedger::new(self.options.limits.unpublished_bytes, tail)));
        // Home's own frames count toward the log above the trim point too (SHARD-v1 §8): its data batches are checked like any
        // shard's, and only its control frames are never refused.
        home_writer.submit_through(Arc::clone(&trim) as Arc<dyn ShardPort>);
        let flush = CatalogFlush::new(self.options.database, Arc::clone(&home), publications, Arc::clone(&self.options.memory), chain);
        let mut sharded = Sharded {
            database: self.options.database, home: Arc::clone(&home), log, factory, trim, flush,
            writers: BTreeMap::from([(ShardId::HOME, home_writer)]), queues: BTreeMap::new(), lanes: BTreeMap::new(),
            routes: Arc::new(Routes::new(Arc::clone(&home))), due: Arc::new(Notify::new()),
            roots: BTreeMap::new(), born: BTreeMap::new(), policy: None,
            memory: Arc::clone(&self.options.memory), limits: self.options.limits,
            own: None, own_ports: BTreeMap::new(),
        };
        // The shards' flushes mask under the ledgers as last read; every later refresh hands them the new reading.
        sharded.erasures(self.erasure_reader.current(), self.erasure_reader.read_mark());
        let placement = home.placement();
        let globals_through = home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        for shard in opened {
            let Some(epoch) = placement.epoch(shard).filter(|_| !placement.ranges_of(shard).is_empty()) else { continue };
            // Stage 2: a shard whose stream lives in its own database opens from its own log below.
            if placement.stream_of(shard).is_some() {
                continue;
            }
            let committed = Committed::open_shard(&self.db_log, &self.catalogs, retention, end, &home_head, shard).await
                .map_err(replay_failure)?;
            let mut writer = ShardWriter::open(sharded.parts(shard, epoch, committed.transactions, globals_through)?).await?;
            // Home resumes above the log's maximum time, which this shard's stream may hold (SHARD-v1 §5).
            home.raise_time(writer.head().cut().system_time);
            home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
            if let Some(root) = listed.iter().find(|root| root.shard == shard) {
                // Its next root resumes no earlier than this one; frames above it the replay skips at or below the frontier.
                writer.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
                sharded.trim.rooted(root);
                // The root's own image, exactly: the base its next root's page delta is written against.
                sharded.flush.rooted(shard, Arc::clone(home_head.shard_root_head(root).await?.catalog()));
                sharded.roots.insert(shard, root.clone());
            }
            sharded.writers.insert(shard, writer);
        }
        if placement.own_streams().next().is_some() {
            self.wake_own_shards(&mut sharded, &home_head, end).await?;
        }
        self.sharded = Some(Box::new(sharded));
        Ok(())
    }

    /// The wake of a database in stage 2 (SHARD-v1 §8, §9 stage 2, V5, V7): every placed shard whose stream home's log
    /// names in a `Stream` opens from its own Logkeeper database ([`WriterCore::shard_databases`]), and the runtime
    /// runs in stage 2 from then on, as the database opted in before it slept.
    ///
    /// - The database is taken over, which fences the seat of the writer that ran before: nothing it appended lands
    ///   after this, so what the log holds is final.
    /// - The shard replays from the root home's root of roots lists for it, or from an empty catalog under its own id,
    ///   plus its stream's frames above that root's frontier, read by version across the logs it lived in: home's
    ///   through its `Stream` and its own above ([`tail_across`]), interleaved with home's global records over the
    ///   same versions ([`ShardWriter::replay_stream`]). A root names a position of the log its last frame lies in, so
    ///   the replay goes by versions alone.
    /// - Home learns the stream's head ([`Home::resumed_own`]) and the shard's last time. Home resumed above both bounds
    ///   of the newest version lease its log holds and takes no such shard as complete through the old lease
    ///   ([`Home::resuming`]); it writes a lease of its own and owes each such shard a beacon ([`Home::beacon`]), which
    ///   its port appends to its own log before anything else, so every version of the old lease its stream does not
    ///   hold is a hole (V7). A shard that never appends it is failed over (V9).
    /// - A root that covers frames of the shard's own log is recorded in the shard's own trim gate, which trims that log
    ///   below it once home's next root of roots lists it, and home's trim gate keeps none of its frames; a root at or
    ///   below its `Stream` is home's log's, which keeps the frames above it. A database home prepared and never named
    ///   in a `Stream` is disposed of.
    async fn wake_own_shards(&self, sharded: &mut Sharded, home_head: &rtdb_fold_persisted::head::HeadState, end: logkeeper_contract::Lsn) -> Result<()> {
        let databases: Arc<dyn ShardDatabases> = self.shard_databases()?;
        sharded.opt_into_stage_2(Arc::clone(&databases));
        let home = Arc::clone(&sharded.home);
        let placement = home.placement();
        let globals_through = home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        let own: Vec<(ShardId, uuid::Uuid, Version)> = placement.own_streams()
            .map(|(shard, stream)| (shard, stream.database(), Version(stream.since))).collect();
        for (shard, database, since) in own {
            let Some(epoch) = placement.epoch(shard).filter(|_| !placement.ranges_of(shard).is_empty()) else { continue };
            let listed = home_head.catalog().shard_roots().iter().find(|root| root.shard == shard).cloned();
            let head = match &listed {
                Some(root) => home_head.shard_root_head(root).await?,
                None => {
                    let empty = rtdb_fold_persisted::catalog::roots::empty(self.options.database, &self.catalogs);
                    let catalog = empty.catalog().with_catalog_id(shard_catalog_id(home_head.catalog().database_id(), shard));
                    empty.with_catalog(Arc::new(catalog))
                }
            };
            let image = Arc::clone(head.catalog());
            let frontier = listed.as_ref().map_or(Version(0), |root| root.frontier);
            let log = databases.take_over(database).await?;
            let frames = tail_across(sharded.log.as_ref(), log.as_ref(), shard, since, frontier, Version(u64::MAX)).await?;
            let globals = super::topology::global_records(sharded.log.as_ref(), frontier, globals_through).await?;
            let port = Arc::new(OwnLogPort::new(shard, Arc::clone(&home), Arc::clone(&databases), database, log));
            let durable = TransactState::new(head, Arc::clone(&self.options.memory));
            let (parts, gate) = sharded.own_parts(shard, epoch, durable, frontier, &port)?;
            let mut writer = ShardWriter::new(parts)?;
            if let Some(root) = &listed {
                // Its next root resumes no earlier than this one.
                writer.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
            }
            writer.replay_stream(&frames, globals, globals_through).await?;
            home.raise_time(writer.head().cut().system_time);
            home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
            home.resumed_own(shard, writer.stream_through());
            match &listed {
                // A root above the shard's `Stream` covers frames of its own log, through a position of that log.
                Some(root) if root.frontier > since => {
                    gate.rooted(root);
                    sharded.trim.rooted_at(shard, Lsn(end.0));
                }
                // A root at or below it names a position of home's log, which keeps the frames above it.
                Some(root) => sharded.trim.rooted(root),
                None => {}
            }
            if let Some(root) = listed {
                // The root's own image, exactly: the base its next root's page delta is written against.
                sharded.flush.rooted(shard, image);
                sharded.roots.insert(shard, root);
            }
            sharded.writers.insert(shard, writer);
            sharded.own_ports.insert(shard, (port, gate));
        }
        if let Err(error) = dispose_prepared(&home, databases.as_ref()).await {
            tracing::warn!(code = %error.code, database = %self.options.database,
                "A shard database home prepared and never placed was not disposed of; the next wake tries again");
        }
        home.beacon().await
    }

    /// The stage-1 shard runtime, while the database runs more than one shard.
    pub fn sharded(&self) -> Option<&Sharded> { self.sharded.as_deref() }

    /// What the serving layer reads a database of shards through ([`Sharded::reads`]); `None` while it runs one shard.
    pub fn shard_reads(&self) -> Option<ShardReads> { self.sharded().map(Sharded::reads) }

    fn sharded_or_refuse(&mut self) -> Result<&mut Sharded> {
        self.sharded.as_deref_mut()
            .ok_or_else(|| Anomaly::unsupported(SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running"))
    }

    /// Answers `request` through the shard writer that owns its anchor place ([`Sharded::transact`]).
    pub async fn shard_transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.sharded_or_refuse()?.transact(request).await
    }

    /// Routes `request` to the queue of the shard writer that owns its anchor place ([`Sharded::dispatch`]), which
    /// answers on `reply`; at N = 1 it is refused, as no shard runtime runs.
    pub(crate) fn shard_dispatch(&mut self, request: ShardRequest, reply: Reply) {
        match self.sharded.as_deref_mut() {
            Some(sharded) => sharded.dispatch(request, reply),
            None => reply.send(Err(Anomaly::unsupported(SHARD_UNSUPPORTED,
                "The database runs one shard: no shard runtime is running"))),
        }
    }

    /// Home's writer epoch, under which home appends for every shard: the epoch a grant names at N > 1.
    fn home_writer_epoch(&self) -> Result<u64> {
        self.sharded.as_deref().map(|sharded| sharded.home().home_epoch().0)
            .ok_or_else(|| Anomaly::unsupported(SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running"))
    }

    /// A granted serving write's grant at N > 1: it names home's writer epoch, the suspension register admits it, and
    /// it has not expired. No shard decision reads a wall clock. The expiry is judged conservatively on the keepers'
    /// witnessed time, so the grant is refused once the witnessed upper bound reaches it. A grant is never honoured past
    /// its expiry, even where the witnessed interval only straddles it.
    pub(crate) async fn shard_granted(
        &self, epoch: u64, expiry: rtdb_value::timestamp::Timestamp, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()> {
        self.home_writer_epoch()?;
        self.require_scope_admitting(epoch, None, kind).await?;
        if self.keeper_time().await?.upper() >= expiry {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant expired before the writer decision"));
        }
        Ok(())
    }

    /// An adapter submission at N > 1, which home runs: one that anchors its receipt at a place is refused
    /// `rtdb.place/anchor-unsupported`, a granted one is checked as [`Self::shard_granted`], and any other must name
    /// home's writer epoch, or it is refused [`ADAPTER_FENCED`](rtdb_value::error::ADAPTER_FENCED) as today's writer
    /// refuses an epoch it no longer holds.
    pub(crate) async fn shard_adapter(
        &self, epoch: u64, transact: GuardedWrite, grant: Option<rtdb_tx::adapter_request::SubmitGrant>,
    ) -> Result<ShardRequest> {
        match grant {
            Some(grant) => {
                let kind = super::super::writer::granted_kind(&transact, grant.erases);
                self.shard_granted(epoch, grant.expiry, kind).await?;
                Ok(ShardRequest::Granted { transact, expiry: grant.expiry })
            }
            None => {
                let home_epoch = self.home_writer_epoch()?;
                if epoch != home_epoch {
                    return Err(super::super::adapter_submit::fenced(Some(home_epoch)));
                }
                Ok(ShardRequest::Plain(transact))
            }
        }
    }

    /// Brings the database's merged view of home's log through the frame at `position`, which home has appended: a
    /// read of that frame's evidence (an adapter submission's Exact seal) finds it at the position its stream map
    /// gives. A view that maps it already reads nothing.
    pub(crate) async fn applied_through(&mut self, position: u64) -> Result<()> {
        if self.state().streams.lsn(Version(position)).is_some() || !self.state().multiplexed() {
            return Ok(());
        }
        self.refresh().await
    }

    /// Flushes every shard and publishes the root of roots ([`Sharded::flush_all`]); answers where the `RootPublish`
    /// landed in home's log.
    pub async fn shard_flush(&mut self) -> Result<Option<logkeeper_contract::Lsn>> {
        self.sharded_or_refuse()?;
        // A flush re-reads the lineage chain's ledgers, as today's cut does, so no version an entry written before it
        // erases reaches the shards' files; the refresh hands them to the flush.
        self.erasure_work().refresh_ledgers_now().await?;
        let mut root = self.sharded_or_refuse()?.flush_all().await?;
        root = self.cut_overtaken_roots(root).await?;
        self.shards_rooted().await;
        self.trim_home_log().await;
        Ok(Some(logkeeper_contract::Lsn(root.through.0 + 1)))
    }

    /// The flush the trim gate asks (SHARD-v1 §8 "Trim, stage 1"), as [`Self::shard_flush`] runs one: it re-reads
    /// the lineage chain's ledgers first, as today's cut does, so no version an entry written before it erases reaches
    /// a shard's file, and runs what a root runs once home's root of roots is appended. Nothing is read while the gate
    /// asks no flush.
    pub(crate) async fn shard_enforce_trim(&mut self) -> Result<()> {
        if !self.sharded_or_refuse()?.trim_pending() {
            return Ok(());
        }
        self.erasure_work().refresh_ledgers_now().await?;
        if let Some(root) = self.sharded_or_refuse()?.enforce_trim().await? {
            self.cut_overtaken_roots(root).await?;
            self.shards_rooted().await;
            self.trim_home_log().await;
        } else if self.sharded_or_refuse()?.trim().closed() {
            // Nothing was due to flush, but the gate is closed and every root already stands: the trim reopens it.
            self.trim_home_log().await;
        }
        Ok(())
    }

    /// Trims home's shared log below the stage-1 trim point after a flush round (SHARD-v1 §8 "Trim, stage 1"): the
    /// log drops each rolled segment that ends below the minimum `replay_start` over shards ([`TrimGate::begin_trim`]) and
    /// that home's newest root covers, as a root's flush drops them at one shard, and the ledger forgets every frame below
    /// it once the drop succeeded ([`TrimGate::commit_trim`]). A trim that fails drops nothing and fails nothing, and
    /// leaves the ledger's trim point where it was: the trim point is derived from the roots, so the next flush round
    /// tries again.
    async fn trim_home_log(&mut self) {
        let point = match self.sharded_or_refuse() {
            Ok(sharded) => sharded.trim().begin_trim(),
            Err(_) => return,
        };
        if point.0 <= 1 {
            return;
        }
        let ceiling = logkeeper_contract::Lsn(point.0 - 1);
        let result = match self.authority() {
            Ok(epoch) => match self.publish_home_checkpoint(epoch).await {
                Ok(()) => self.flush_writer().drop_covered_segments_through(epoch, ceiling).await,
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        match result {
            // The ledger's trim point advances only now that the drop below it succeeded.
            Ok(()) => {
                if let Ok(sharded) = self.sharded_or_refuse() {
                    sharded.trim().commit_trim(point);
                }
            }
            Err(error) => tracing::warn!(code = %error.code, database = %self.options.database, trim_point = point.0,
                "Home's shared log was not trimmed below the stage-1 trim point, and the ledger's trim point stays; the next flush round tries again"),
        }
    }

    /// Writes the root object of home's newest `RootPublish` on the log's checkpoint at its root group's committed batch
    /// end, the `RootPublish`'s own position ([`FlushRead::put_root_object_at`]), unless a root object's checkpoint
    /// already covers it. Home's shard-path flush appends its root group whole, so the checkpoint is taken once the
    /// group is durable, and a checkpoint describes a committed batch end, not the beacon at `through`; a
    /// drop of home's log needs the checkpoint to cover what it drops (`newest_checkpoint`), and without it drops nothing.
    async fn publish_home_checkpoint(&mut self, epoch: super::super::AppendAuthority) -> Result<()> {
        self.refresh().await?;
        let Some((_, newest)) = self.state().root_publishes.clone() else { return Ok(()) };
        let covered = rtdb_fold_persisted::placed_roots::newest_checkpoint(self.store.as_ref(), self.options.database).await?
            .is_some_and(|checkpoint| checkpoint.through >= newest.at);
        if covered {
            return Ok(());
        }
        let depth = self.state().transactions.head().meta.fork_depth();
        self.flush_read().put_root_object_at(epoch, newest.root_publish.clone(), depth, newest.at).await
    }

    /// Re-reads the ledgers once the roots are written, as today's root does after its root object is written: where
    /// an erase entry landed meanwhile that a shard's catalog must drop sketches for, every shard is flushed again,
    /// dropping them, and home publishes a newer root of roots, up to today's attempts. Returns home's newest entry.
    async fn cut_overtaken_roots(&mut self, root: ShardRoot) -> Result<ShardRoot> {
        let mut root = root;
        for _ in 0..super::super::flush::DROP_ATTEMPTS {
            self.erasure_work().refresh_ledgers_now().await?;
            if !self.sharded_or_refuse()?.roots_overtaken() {
                return Ok(root);
            }
            root = self.sharded_or_refuse()?.flush_all().await?;
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/root-overtaken",
            "Erase ledger entries kept landing while the shards' roots were written; the roots are cut again later"))
    }

    /// What today's publish runs once its root is appended, run once home's root of roots is: every erase newer than
    /// what the shards' files were masked under is run for the new root, and the chain's punctures not yet in home's
    /// log are appended on home's stream. Neither fails the flush: a failure is retried at the next root.
    async fn shards_rooted(&mut self) {
        if let Some(mark) = self.sharded.as_deref().and_then(Sharded::take_unrooted) {
            self.erasure_work().masked_under(&mark);
        }
        if let Err(error) = self.erasure_work().cover_unrooted().await {
            tracing::error!(code = %error.code, database = %self.options.database,
                "An erase newer than the versions a root holds could not be run for it");
        }
        if let Err(error) = self.shard_punctures().await {
            tracing::warn!(code = %error.code, database = %self.options.database,
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
    }

    /// Today's `log_punctures` on home's stream: a masking `Punctured` for each erase of the lineage chain whose job's
    /// keyring swap punctured and which home's log does not yet carry, appended through home's writer.
    async fn shard_punctures(&mut self) -> Result<()> {
        let ancestors = self.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.options.domain_storage.chain_of(self.options.database, ancestors).await?;
        let (store, domain, database) = (Arc::clone(&self.store), self.options.domain.clone(), self.options.database);
        for issuer in chain {
            for erase in rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, database).await? {
                let section = Framed::encode(&Punctured {
                    issuer: issuer.into(), erase: Version(erase),
                })?.into_untyped();
                self.sharded_or_refuse()?.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;
                let publication = self.flush_read().publications()?.publication();
                rtdb_fold_persisted::ledger::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, database).await?;
                publication.keys.publish().await?;
            }
        }
        Ok(())
    }

    /// Splits `places` off `giver` to the new shard `receiver` ([`Sharded::split`]).
    pub async fn split_shard(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
        self.sharded_or_refuse()?.split(giver, receiver, places).await
    }

    /// Opts this database into stage 2 (SHARD-v1 §9): its shards' own databases are created on Logkeeper, as siblings
    /// of its own database sealed under its record protection ([`WriterCore::shard_databases`]). Refused at N = 1,
    /// which runs no shard runtime; a database that never opts in stays in stage 1.
    pub fn opt_into_stage_2(&mut self) -> Result<()> {
        let databases: Arc<dyn ShardDatabases> = self.shard_databases()?;
        self.sharded_or_refuse()?.opt_into_stage_2(databases);
        Ok(())
    }

    /// Moves `shard`'s stream into a database of its own ([`Sharded::move_to_own`]).
    pub async fn move_shard_to_own(&mut self, shard: ShardId) -> Result<uuid::Uuid> {
        self.sharded_or_refuse()?.move_to_own(shard).await
    }

    /// Splits `places` off `giver` to the new shard `receiver` in a database of its own ([`Sharded::split_to_own`]).
    pub async fn split_shard_to_own(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<(Handoff, uuid::Uuid)> {
        self.sharded_or_refuse()?.split_to_own(giver, receiver, places).await
    }

    /// Merges `shard` into home ([`Sharded::merge`]).
    pub async fn merge_shard(&mut self, shard: ShardId) -> Result<Merged> {
        self.sharded_or_refuse()?.merge(shard).await
    }

    /// Fails over `shard`, whose writer on `failed` died ([`Sharded::fail_over`]).
    pub async fn fail_over_shard(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
        self.sharded_or_refuse()?.fail_over(shard, nodes, failed).await
    }

    /// The roots a fork at `c` lists ([`Sharded::fork_roots`]).
    pub async fn shard_fork_roots(&mut self, c: Version) -> Result<Vec<ShardRoot>> {
        self.sharded_or_refuse()?.fork_roots(c).await
    }

    /// Restores every shard by home's Pass B `Restored` entry ([`Sharded::restore`]).
    pub async fn restore_shards(&mut self, sections: rtdb_history::Entry) -> Result<Bound> {
        self.sharded_or_refuse()?.restore(sections).await
    }

    /// Makes the split the placement policy proposes, if any ([`Sharded::apply_placement_policy`]).
    pub async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>> {
        self.sharded_or_refuse()?.apply_placement_policy().await
    }

    /// Parks a database of more than one shard (SHARD-v1 §8 "Park"): every shard merges into home and home publishes
    /// its root listing none, the runtime is dropped and the database's own writer takes the log back over the merged
    /// head, at N = 1, and parks today's way. Its next wake is at N = 1 too, with the stream offset its last frame names.
    pub async fn park_shards(&mut self) -> Result<Parked> {
        let writer_epoch = self.seat.epoch.ok_or_else(rtdb_log::no_writer)?;
        let mut sharded = self.sharded.take()
            .ok_or_else(|| Anomaly::unsupported(SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running"))?;
        sharded.merge_for_park().await?;
        drop(sharded);
        self.refresh().await?;
        self.writes().install_writer(writer_epoch)?;
        self.flush_writer().park().await
    }
}
