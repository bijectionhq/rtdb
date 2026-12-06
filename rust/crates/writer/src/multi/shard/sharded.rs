//! The stage-1 runtime a [`MultiDatabase`] of more than one shard runs (SHARD-v1 §0, §3, §8, §9): home, every shard
//! writer in this process, the flush of each into its own catalog, and the trim gate over home's log.
//!
//! - [`MultiDatabase::start_shards`] builds it when the database's writer is seated with `MultiOptions::shards` above 1:
//!   from the seated writer's state at a first start, or, at the wake of a database that ran shards, home from its
//!   multiplexed log and every other shard from the root home's root of roots lists for it plus its stream's suffix.
//! - The pipeline routes a transaction by its anchor place to the writer that owns it ([`Sharded::transact`]): `HOME`
//!   and every operation only home runs go to home's writer. A writer that answers `Moved` catches up and the request
//!   is routed again, at most [`REROUTES`] times.
//! - A flush flushes every shard into its own catalog and home publishes the root of roots listing them; the trim
//!   gate records each root, and a shard whose own frames exceed `U` is flushed after the transaction that crossed it.
//! - Split, merge, failover, park, fork and restore run the topology's functions over the writers held here.
//!
//! In stage 1 the writers run one request at a time, in the order the pipeline takes them: a shard's grant waits on
//! home, never on the pipeline, so nothing here waits on itself. At N = 1 nothing here is built.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    meta::ShardPlacement,
    pages::{BoundedCatalog, ShardRoot, catalog_id},
    table_catalog::{Limits, UnpublishedBudget},
};
use rtdb_format::log_record::{Record, shard::{PlaceRange, ShardId}};
use rtdb_tx::{replay::{Committed, ReplayError}, transact::{Receipt, Transact, TransactState}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::{Lsn, Version}};

use super::super::{MultiDatabase, Parked, flush::Publications};
use super::runtime::ShardFactory;
use super::writer::home_only;
use super::{
    Bound, CatalogFlush, FailedOver, Handoff, Home, Merged, SHARD_MOVED, SHARD_UNSUPPORTED, SegmentHomeLog, ShardFlush, ShardPort,
    ShardReads, ShardWriter, ShardWriterParts, TOPOLOGY_INVALID, TrimGate, TrimLedger, adopt, child_catalog, fail_over, merge_for_park,
    merge_into_home, restore, roots_for_fork, split,
};

/// How many times a request a writer answered `Moved` is routed again: once for the move it raced, once more for a
/// second move landing meanwhile.
pub const REROUTES: usize = 2;

/// Chooses the splits a database of shards makes (SHARD-v1 §9 step 1). Stage 1 runs it only when asked
/// ([`MultiDatabase::apply_placement_policy`]).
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
    /// Every running writer, home's included.
    writers: BTreeMap<ShardId, ShardWriter>,
    /// The newest root of each shard other than home, which home's next root lists.
    roots: BTreeMap<ShardId, ShardRoot>,
    /// The `Place` version of each receiver split off here: the change feed takes from it only the versions above.
    born: BTreeMap<ShardId, Version>,
    policy: Option<Box<dyn PlacementPolicy>>,
    memory: Arc<MemoryBudget>,
    limits: Limits,
}

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect(TOPOLOGY_INVALID, message.to_owned()) }

fn replay_failure(error: ReplayError) -> Anomaly {
    match error {
        ReplayError::Regressed(error) | ReplayError::Failed { error, .. } => error,
    }
}

impl Sharded {
    /// The shards running here, home included.
    pub fn shards(&self) -> BTreeSet<ShardId> { self.writers.keys().copied().collect() }

    /// Home, which grants, sequences and appends for every shard.
    pub fn home(&self) -> &Arc<Home> { &self.home }

    /// The writer of `shard`, while it runs here.
    pub fn writer(&self, shard: ShardId) -> Option<&ShardWriter> { self.writers.get(&shard) }

    /// The newest root of each shard other than home, as home's next root lists them.
    pub fn roots(&self) -> Vec<ShardRoot> { self.roots.values().cloned().collect() }

    /// The trim gate over home's log.
    pub fn trim(&self) -> &TrimGate { &self.trim }

    /// What the serving layer reads this database through (SHARD-v1 §4): every running writer's reader, home's
    /// placement map, and each split receiver's birth version.
    pub fn reads(&self) -> ShardReads {
        ShardReads {
            readers: self.writers.iter().map(|(shard, writer)| (*shard, writer.reader())).collect(),
            placement: self.home.placement(),
            born: self.born.clone(),
        }
    }

    /// The parts of a new writer of `shard` under `epoch` over `durable`, sending its frames through the trim gate.
    fn parts(&self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version) -> Result<ShardWriterParts> {
        let parts = self.factory.writer_parts(shard, epoch, durable, UnpublishedBudget::new(self.limits)?, globals_through)?;
        Ok(ShardWriterParts { port: Arc::clone(&self.trim) as Arc<dyn ShardPort>, ..parts })
    }

    /// Routes `request` by its anchor place (SHARD-v1 §3 step 1) to the writer that owns it, home's for `HOME` and for
    /// every operation only home runs, and answers it. A writer that answers `Moved` catches up on the placement map
    /// and the request is routed again; past [`REROUTES`] the `Moved` is the answer.
    pub async fn transact(&mut self, request: &Transact) -> Result<Receipt> {
        let mut hops = 0;
        loop {
            let shard = if home_only(request) { ShardId::HOME } else { self.home.route(request.anchor).shard };
            let Some(writer) = self.writers.get_mut(&shard) else {
                return Err(Anomaly::new(AnomalyCategory::Busy, SHARD_MOVED,
                    format!("Shard {} owns the request's place, and no writer of it runs here", shard.0)));
            };
            let reply = writer.transact(std::slice::from_ref(request)).await.pop()
                .unwrap_or_else(|| Err(Anomaly::fault("rtdb/transaction-order", "A shard writer answers every request")));
            match reply {
                Err(error) if error.code == SHARD_MOVED && hops < REROUTES => {
                    hops += 1;
                    writer.catch_up().await?;
                }
                reply => {
                    self.enforce_trim().await?;
                    return reply;
                }
            }
        }
    }

    /// Flushes each shard whose own frames above its root exceed `U` (SHARD-v1 §8 "Trim, stage 1"), and publishes the
    /// root of roots listing the new roots.
    async fn enforce_trim(&mut self) -> Result<()> {
        let due = self.trim.must_flush();
        if due.is_empty() {
            return Ok(());
        }
        for shard in due.into_iter().filter(|shard| *shard != ShardId::HOME) {
            self.flush_shard(shard).await?;
        }
        self.publish().await.map(drop)
    }

    /// Flushes `shard`, other than home, into its own catalog, and records its root for home's next root.
    async fn flush_shard(&mut self, shard: ShardId) -> Result<ShardRoot> {
        let writer = self.writers.get_mut(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let through = writer.applied_through();
        let root = self.flush.flush(writer, through).await?;
        self.trim.rooted(&root);
        self.roots.insert(shard, root.clone());
        Ok(root)
    }

    /// Flushes home and publishes its root, the root of roots, listing every other shard's newest root.
    async fn publish(&mut self) -> Result<ShardRoot> {
        let roots = self.roots.values().cloned().collect();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let root = self.flush.publish_roots(home_writer, roots).await?;
        self.trim.rooted_at(ShardId::HOME, root.through);
        Ok(root)
    }

    /// Flushes every shard into its own catalog and publishes the root of roots listing them (SHARD-v1 §8 "Flush").
    /// Returns home's entry: the log position of the `RootPublish` is one past its `through`.
    pub async fn flush_all(&mut self) -> Result<ShardRoot> {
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
        if receiver == ShardId::HOME || receiver.0 >= self.factory.shards().get() || self.writers.contains_key(&receiver) {
            return Err(invalid("A split gives places to a configured shard that runs no writer yet"));
        }
        let frontier = if giver == ShardId::HOME { self.publish().await?.frontier } else { self.flush_shard(giver).await?.frontier };
        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let base = giving.head().clone();
        let handoff = split(&self.home, giving, receiver, places.clone()).await?;
        let catalog = base.catalog.with_catalog_id(catalog_id(self.database, receiver))
            .with_places(Some(places))?
            .with_shard_roots(Vec::new())?;
        let base = rtdb_fold_persisted::head::HeadState { catalog: Arc::new(catalog), ..base };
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
        let giver = self.writers.remove(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let root = self.roots.remove(&shard);
        self.born.remove(&shard);
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let merged = merge_into_home(&self.home, self.log.as_ref(), &self.flush, giver, home_writer, root).await?;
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

    /// Merges every shard into home so the database parks as one shard (SHARD-v1 §8 "Park"), and publishes home's
    /// root listing none. Home's writer is all that runs afterwards.
    pub async fn merge_for_park(&mut self) -> Result<Vec<Merged>> {
        let shards: Vec<ShardId> = self.writers.keys().copied().filter(|shard| *shard != ShardId::HOME).collect();
        let givers: Vec<ShardWriter> = shards.iter().filter_map(|shard| self.writers.remove(shard)).collect();
        let roots: Vec<ShardRoot> = std::mem::take(&mut self.roots).into_values().collect();
        self.born.clear();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let merged = merge_for_park(&self.home, self.log.as_ref(), &self.flush, home_writer, givers, &roots).await?;
        self.publish().await?;
        Ok(merged)
    }

    /// Every placed shard's root a fork at `c` lists (SHARD-v1 §8 "Fork at c"), flushing the shards whose newest root
    /// falls short; home publishes the root of roots listing them, so the parent's root reaches every one.
    pub async fn fork_roots(&mut self, c: Version) -> Result<Vec<ShardRoot>> {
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

    /// The fork child's catalog from home's image, listing `roots` ([`child_catalog`]).
    pub fn fork_catalog(&self, roots: Vec<ShardRoot>) -> Result<BoundedCatalog> {
        let home_writer = self.writers.get(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        child_catalog(&home_writer.head().catalog, roots)
    }

    /// Restores the database by home's global `record`, a `Restored` (SHARD-v1 §8 "Restore"), across every writer here.
    pub async fn restore(&mut self, record: Record) -> Result<Bound> {
        let mut writers: Vec<ShardWriter> = std::mem::take(&mut self.writers).into_values().collect();
        let bound = restore(&self.home, &self.flush, &mut writers, record).await;
        for writer in writers {
            self.writers.insert(writer.shard(), writer);
        }
        bound
    }

    /// Sets the policy [`MultiDatabase::apply_placement_policy`] asks.
    pub fn set_placement_policy(&mut self, policy: Box<dyn PlacementPolicy>) { self.policy = Some(policy); }

    /// Makes the split the placement policy proposes, if any.
    pub async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>> {
        let Some(proposed) = self.policy.as_ref().and_then(|policy| policy.propose(&self.home.placement())) else { return Ok(None) };
        self.split(proposed.giver, proposed.receiver, proposed.places).await.map(Some)
    }
}

impl MultiDatabase {
    /// Builds the stage-1 shard runtime of this seated writer (SHARD-v1 §0): [`MultiDatabase::shard_runtime`] hands the
    /// log to home, and every shard other than home that home's root of roots lists, or whose stream the log holds,
    /// opens from its listed root plus its stream's suffix ([`Committed::open_shard`]), under its epoch in the placement
    /// map. A shard that owns no place runs no writer. Refused at N = 1 as `shard_runtime` refuses it.
    pub async fn start_shards(&mut self) -> Result<()> {
        if self.sharded.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, TOPOLOGY_INVALID, "The shard runtime is running already"));
        }
        let end = self.state().head;
        let tail = Lsn(end.0 + 1);
        let home_head = self.state().transactions.head().clone();
        let listed: Vec<ShardRoot> = home_head.catalog.shard_roots().to_vec();
        let mut opened: BTreeSet<ShardId> = listed.iter().map(|root| root.shard).collect();
        if self.state().multiplexed() {
            opened.extend(self.state().streams.heads().map(|(ordinal, _)| ShardId(ordinal)));
        }
        opened.remove(&ShardId::HOME);
        let publications: Publications = self.flush_read().publications();
        let retention = self.options.adapter_receipt_retention;
        let runtime = self.shard_runtime()?;
        let (home, log, home_writer, factory) = runtime.into_parts();
        let trim = Arc::new(TrimGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, TrimLedger::new(self.options.limits.unpublished_bytes, tail)));
        let flush = CatalogFlush::new(self.options.database, Arc::clone(&home), publications, Arc::clone(&self.options.memory));
        let mut sharded = Sharded {
            database: self.options.database, home: Arc::clone(&home), log, factory, trim, flush,
            writers: BTreeMap::from([(ShardId::HOME, home_writer)]), roots: BTreeMap::new(), born: BTreeMap::new(), policy: None,
            memory: Arc::clone(&self.options.memory), limits: self.options.limits,
        };
        let placement = home.placement();
        let globals_through = home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        for shard in opened {
            let Some(epoch) = placement.epoch(shard).filter(|_| !placement.ranges_of(shard).is_empty()) else { continue };
            let committed = Committed::open_shard(&self.db_log, &self.catalogs, retention, end, &home_head, shard).await
                .map_err(replay_failure)?;
            let mut writer = ShardWriter::open(sharded.parts(shard, epoch, committed.transactions, globals_through)?).await?;
            // Home resumes above the log's maximum time, which this shard's stream may hold (SHARD-v1 §5).
            home.raise_time(writer.head().cut().system_time);
            if let Some(root) = listed.iter().find(|root| root.shard == shard) {
                // Its next root resumes no earlier than this one; frames above it the replay skips at or below the frontier.
                writer.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
                sharded.trim.rooted(root);
                // The root's own image, exactly: the base its next root's page delta is written against.
                sharded.flush.rooted(shard, home_head.shard_root_head(root).await?.catalog);
                sharded.roots.insert(shard, root.clone());
            }
            sharded.writers.insert(shard, writer);
        }
        self.sharded = Some(Box::new(sharded));
        Ok(())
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
    pub async fn shard_transact(&mut self, request: &Transact) -> Result<Receipt> {
        self.sharded_or_refuse()?.transact(request).await
    }

    /// Flushes every shard and publishes the root of roots ([`Sharded::flush_all`]); answers where the `RootPublish`
    /// landed in home's log.
    pub async fn shard_flush(&mut self) -> Result<Option<logkeeper_contract::Lsn>> {
        let root = self.sharded_or_refuse()?.flush_all().await?;
        Ok(Some(logkeeper_contract::Lsn(root.through.0 + 1)))
    }

    /// Splits `places` off `giver` to the new shard `receiver` ([`Sharded::split`]).
    pub async fn split_shard(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
        self.sharded_or_refuse()?.split(giver, receiver, places).await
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

    /// Restores every shard by home's `Restored` ([`Sharded::restore`]).
    pub async fn restore_shards(&mut self, record: Record) -> Result<Bound> {
        self.sharded_or_refuse()?.restore(record).await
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
