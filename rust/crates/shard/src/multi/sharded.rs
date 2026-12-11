//! The stage-1 runtime a [`WriterCore`] of more than one shard runs (SHARD-v1 §0, §3, §8, §9): home, every shard
//! writer in this process, and the flush of each into its own catalog.
//!
//! - [`WriterCore::start_shards`] builds it when the database's writer is seated with `MultiOptions::shards` above 1:
//!   from the seated writer's state at a first start, or, at the wake of a database that ran shards, home from its
//!   multiplexed log and every other shard from the root home's root of roots lists for it plus its stream's suffix.
//! - Each shard writer runs as its own task ([`Lane`]), with its own pipeline, `U`, prefetch, resolve and seal path, so
//!   the shards decide their batches at once and home commits their frames together (requirement 4).
//! - The pipeline is a router ([`Sharded::dispatch`]): it sends each transaction to the queue of the writer that owns
//!   its anchor place, home's for `HOME` and for every operation only home runs, and goes on to the next command; the
//!   writer answers the request itself. A writer that answers `Moved` catches up and the request is routed again, at
//!   most [`REROUTES`](crate::REROUTES) times.
//! - A flush flushes every shard into its own catalog and home publishes the root of roots listing them; the trim
//!   gate of each shard records its roots, and a shard whose own frames exceed `U` is flushed once a lane signals it.
//! - Split, merge, failover, park, fork and restore run the topology's functions over the writers at rest: each first
//!   stops every lane between two batches ([`Sharded::rest`]), and the next dispatch, or the pipeline's next turn,
//!   starts them again over the queues they left ([`Sharded::resume`]).
//!
//! A shard's grant waits on home, never on the pipeline or on another shard's task, so nothing here waits on itself. At
//! N = 1 nothing here is built.

use rtdb_unit_store::{reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use tokio::sync::{Notify, oneshot};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    catalog::{Limits, ShardRoot, UnpublishedBudget, catalog_id, shard_catalog_id, write_census_snapshot},
    census::CensusFold,
    history::ShardPlacement,
    sections::{CensusRegisterEdit, CensusSnapshot, LineageMask, PersistedCensus, Punctured},
};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::schema::Framed;
use rtdb_tx::transact::{Receipt, GuardedWrite, TransactState};
use rtdb_value::{error::{Anomaly, Result}, coord::{DatabaseId, Lsn, Version}, timestamp::Timestamp};

use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_writer::{ComposedChild, ShardedPoint, WriterCore, flush::Publications};
use crate::owner::lane::{Job, Lane, Queue, Reply, Routes, Work};
use crate::multi::first_split::{HeldScanRoot, RunningScan, ScanWait, ScanWork};
use crate::multi::own::own_log::stage_adoption;
use crate::owner::runtime::{RuntimeCore as _, ShardFactory};
use crate::multi::own::own_db::OwnDbCore as _;
use crate::{
    Bound, CatalogFlush, FailedOver, Handoff, Home, HomeLog, Merged, OwnLogPort, SegmentHomeLog, ShardDatabases, ShardFlush,
    ShardPort, ShardReads, ShardRequest, ShardWriter, ShardWriterParts, UnpublishedGate, birth_head, birth_listings,
    birth_owner_databases, child_catalog,
    appended_split, merged_at, dispose_prepared, fail_over_own, merge_own_into_home, own_tail, parks_as_one, prepare_own,
    roots_for_fork, split_remote, split_seated, merge_remote, DatabaseHeads, HomeView, StreamTail,
};

#[path = "../owner/owner_jobs.rs"]
pub(crate) mod owner_jobs;
mod publication;
pub(crate) use publication::GuardKeys;
pub(crate) mod restore;
mod retention;
mod custody;
mod loss;

pub use loss::OwnerLoss;
pub use restore::RestoredShards;
#[cfg(test)]
pub(crate) use restore::line_batch_at;
pub(crate) use restore::line_cut;

/// Whether a runtime on `node` starts the shard seated on `seat` (SHARD-v2 R4): a node starts exactly the shards seated on
/// it. A shard no `Place` seated starts only in the in-process configuration, which names no node; a production node seats
/// it on itself first ([`Sharded::seat_unseated`]), so no two nodes start it.
pub(crate) fn starts_on(node: Option<&str>, seat: Option<&str>) -> bool {
    match (node, seat) {
        (Some(node), Some(seat)) => node == seat,
        (Some(_), None) => false,
        (None, _) => true,
    }
}

/// Home as the merge of a shard on another node reads it: its writer's head at rest and the log it appends.
pub(super) struct AtRestHome {
    pub(super) head: rtdb_fold_persisted::head::HeadState,
    pub(super) tail: Arc<dyn StreamTail>,
}

#[async_trait::async_trait]
impl HomeView for AtRestHome {
    async fn view(&self) -> Result<(rtdb_fold_persisted::head::HeadState, Arc<dyn StreamTail>)> {
        Ok((self.head.clone(), Arc::clone(&self.tail)))
    }
}

/// Chooses the splits a database of shards makes on an explicit request
/// ([`WriterCore::apply_placement_policy`]).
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

/// Where a scoped-erase job ran (SHARD-v2 §5.1 R56): on a writer here, with what it did, or posted to the scope mail of the
/// owner's seat on another node, whose report the caller waits for at `home` without holding this writer.
pub(crate) enum ScopeRun {
    Ran(crate::JobsReport),
    Mailed(Arc<Home>),
}

/// The runtime of a database of more than one shard.
pub struct Sharded {
    database: uuid::Uuid,
    home: Arc<Home>,
    log: Arc<SegmentHomeLog>,
    factory: ShardFactory,
    /// Each running shard's `U` account over its own log, which its writer submits through.
    gates: Mutex<BTreeMap<ShardId, Arc<UnpublishedGate>>>,
    flush: CatalogFlush,
    /// Every writer at rest, home's included: a writer is here or in `lanes`, never both.
    writers: BTreeMap<ShardId, ShardWriter>,
    /// The staging ground the writer supplied for the operation running now, which its writers carry staged parts on (SHARD-v2
    /// R37, R57 §7); replaced at each operation that edits staged parts.
    staging: Option<rtdb_writer::publication::StagingGround>,
    first_split_scan: Option<RunningScan>,
    first_split_catalog: Option<(ShardRoot, rtdb_fold_persisted::head::HeadState)>,
    /// The queue each writer at rest left, with the requests its lane did not take; a shard with a writer at rest and no
    /// queue here has never run as a task.
    queues: BTreeMap<ShardId, Queue>,
    /// Every writer running as its own task.
    lanes: BTreeMap<ShardId, Lane>,
    /// The router into the lanes' queues.
    routes: Arc<Routes>,
    /// Signalled by a lane after a batch that left its shard over `U`.
    due: Arc<Notify>,
    /// The newest root of each shard other than home, which home's next root lists.
    roots: BTreeMap<ShardId, ShardRoot>,
    /// The `Place` version of each receiver split off here: the change feed takes from it only the versions above.
    born: BTreeMap<ShardId, Version>,
    policy: Option<Box<dyn PlacementPolicy>>,
    memory: Arc<MemoryBudget>,
    /// The clock each shard's expiry sweep arms its timer on (SHARD-v2 R11).
    arming: rtdb_writer::expiry::ArmingClock,
    /// Where each shard's writer arms the dues of the scoped-erase jobs it owes or orders (SHARD-v2 §5.1 R56): the pool's due
    /// reporter under this database. `None` where the writer has none.
    scope_dues: Option<crate::ScopeDues>,
    limits: Limits,
    /// The domain's collection and erase passes, which hold each database's standing against its removal deadlines (SHARD-v2 §5.1
    /// K11, X20): a shard's writer admits its writes behind the standing of the database its stream lives in, which the removal
    /// pass over the shard's own catalog judges.
    reclaim: Arc<dyn rtdb_writer::reclaim::WriterReclaim>,
    /// Where its shards' own databases are created: every shard, home included, owns a Logkeeper database (SHARD-v2 §2).
    own: Arc<dyn ShardDatabases>,
    /// Each shard whose stream lives in its own database: its port. The shard's `U` account of its own log is in
    /// `gates`.
    own_ports: BTreeMap<ShardId, Arc<OwnLogPort>>,
    /// The `through` of the root each own log was last trimmed below, so a root is trimmed once.
    trimmed: BTreeMap<ShardId, Lsn>,
    /// The newest `Place` whose carries home logged folded (SHARD-v2 R60 P1 K-a, [`Sharded::fold_settled_carries`]); a repeat after a
    /// restart logs the newest one again, which folds nothing more.
    carries_folded: Version,
    /// Home's endpoint for shard writers and followers on other machines (SHARD-v2 R4): built when this writer opens the
    /// node's front for a shard seated elsewhere ([`Sharded::serve_seated_elsewhere`]), never by a database whose shards all
    /// run here, and never at N = 1, which builds no `Sharded` at all.
    endpoint: std::sync::OnceLock<Arc<crate::HomeEndpoint>>,
    /// The node this runtime runs on (SHARD-v2 R4): the seat a shard it runs in this process is recorded under, and the
    /// bound between the shards it runs and the ones other nodes run. `None` runs every shard here, seatless.
    node: Option<String>,
    /// The node's shard peer front, if it has one (SHARD-v2 R4), and the lease that keeps it open for this database while
    /// this runtime lives ([`Sharded::serve_seated_elsewhere`]).
    serving: Option<Arc<dyn crate::ShardServing>>,
    front: Option<crate::multi::remote::serving::FrontLease>,
    /// The node's private seat journal: the intent of a seat on another node is appended here before its `Place`.
    seat_intents: Option<Arc<dyn crate::SeatIntents>>,
    /// The pool's live data-plane nodes, which a failed shard is re-seated on (SHARD-v2 §7).
    seat_candidates: Option<Arc<dyn crate::SeatCandidates>>,
    /// The timer that fails over a silent or unregistered seat (SHARD-v2 §4 X9, §7), which lives as long as this runtime and
    /// runs only where the node names itself ([`crate::multi::failover::driver`]).
    _failover: Option<tokio_util::task::AbortOnDropHandle<()>>,
    _fence_open: Option<tokio_util::task::AbortOnDropHandle<()>>,
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, message.to_owned()) }

impl Sharded {
    /// The shards this runtime is configured for, home included.
    pub fn shard_count(&self) -> std::num::NonZeroU32 { self.factory.shards() }

    /// The placement map home holds.
    pub fn placement(&self) -> ShardPlacement { self.home.placement() }

    /// Whether `placement` seats `shard`'s writer on a node other than this one. A runtime that names no node is the
    /// in-process test configuration and runs every shard here; one that names a node runs only the shards seated on it,
    /// so a shard no `Place` seated is not started here before [`Sharded::seat_unseated`] seats it (SHARD-v2 R4).
    fn runs_elsewhere(&self, placement: &rtdb_fold_persisted::history::ShardPlacement, shard: ShardId) -> bool {
        !starts_on(self.node.as_deref(), placement.seat_of(shard))
    }

    /// Whether `placement` seats `shard`'s writer on a node other than this one, one that names a node: the shard a merge
    /// drives from home ([`merge_remote`]) instead of folding in process.
    pub(crate) fn seated_elsewhere(&self, shard: ShardId) -> bool {
        match (&self.node, self.home.placement().seat_of(shard)) {
            (Some(node), Some(seat)) => node != seat,
            _ => false,
        }
    }

    /// Seats every placed shard no `Place` seated on this node, the one that wakes home's writer, so exactly one node
    /// starts it: a legacy placement, or any production path that placed a shard seatless. A runtime that names no node
    /// seats nothing. Returns the placement as it stands after.
    async fn seat_unseated(&self) -> Result<rtdb_fold_persisted::history::ShardPlacement> {
        if let Some(node) = &self.node {
            let placement = self.home.placement();
            for shard in placement.shards().filter(|shard| placement.seat_of(*shard).is_none() && !placement.ranges_of(*shard).is_empty()) {
                self.home.seat_unseated(shard, node).await?;
            }
        }
        Ok(self.home.placement())
    }

    /// Whether placement seats the writer of any shard that owns places on a node other than this one.
    fn any_seated_elsewhere(&self) -> bool {
        let placement = self.home.placement();
        placement.shards().any(|shard| !placement.ranges_of(shard).is_empty() && self.seated_elsewhere(shard))
    }

    /// Opens the node's shard peer front for this database when a shard is seated on another node and the front is not
    /// open yet (SHARD-v2 R4). Eager: called as this writer wakes and after a split that seats a shard elsewhere, never
    /// when a peer dials. The lease it keeps closes the front when this runtime is dropped, on a park or a dropped writer.
    pub(crate) fn serve_seated_elsewhere(&mut self) {
        let Some(serving) = self.serving.clone() else { return };
        if self.front.is_none() && self.any_seated_elsewhere() {
            self.front = Some(crate::multi::remote::serving::FrontLease::open(serving, self.database, self.endpoint()));
        }
    }

    /// Whether the node's front serves this database's home.
    pub fn serves_front(&self) -> bool { self.front.is_some() }

    /// Home's endpoint for peers that run a shard of this database on another machine, or a follower that holds no
    /// writer of it: the one [`HomeEndpoint`](crate::HomeEndpoint) over this home and the shards' databases, whose memo
    /// and mail ledger every peer connection shares.
    pub fn endpoint(&self) -> Arc<crate::HomeEndpoint> {
        Arc::clone(self.endpoint.get_or_init(|| Arc::new(crate::HomeEndpoint::new(Arc::clone(&self.home), Arc::clone(&self.own)))))
    }

    async fn commit_census_snapshots(
        &mut self, folds: Vec<(ShardId, CensusFold)>, publication: &rtdb_writer::flush::Publication,
        names: &rtdb_keys::lineage::ObjectNameKey, store: &Arc<UnitStore>,
        sections: impl FnOnce(Vec<PersistedCensus>) -> Result<rtdb_history::Entry>,
    ) -> Result<Version> {
        let mut census = Vec::with_capacity(folds.len());
        let mut keys = Vec::new();
        for (shard, fold) in folds {
            let (digest, written) = write_census_snapshot(self.database, &fold, names, &publication.store).await?;
            keys.extend(written);
            census.push(PersistedCensus { shard, digest });
        }
        publication.keys.publish().await?;
        let pending = self.home.begin_global_sections(sections(census)?).await?;
        let version = pending.version();
        CollectionRecords::new(store.as_ref()).claim_log_tail(self.database, version.0, &keys).await?;
        pending.commit().await?;
        Ok(version)
    }

    /// Whether a pinned reader holds `shard`'s retention ([`crate::ShardProgress::pin`]), or a live read lease does
    /// ([`Home::read_floor`]: a cut whose reader runs on another node or follows the shard): its trim waits while one does.
    pub fn pinned(&self, shard: ShardId) -> bool {
        self.writers.get(&shard).map(|writer| writer.reader())
            .or_else(|| self.lanes.get(&shard).map(|lane| lane.reader()))
            .is_some_and(|reader| reader.pinned())
            || self.home.read_floor(shard).is_some()
    }

    /// The lowest cursor a named history hold `shard` keeps in its own stream holds (R76, [`ShardWriter::named_floor`]): read from its
    /// writer at rest or from the head its lane last published. A shard whose head is not to be read holds its whole log, as if every
    /// version were held.
    pub fn named_floor(&self, shard: ShardId) -> Option<Version> {
        let head = self.writers.get(&shard).map(|writer| writer.head().clone())
            .or_else(|| self.lanes.get(&shard).and_then(|lane| lane.reader().head()));
        match head {
            Some(head) => crate::multi::floors::named_floor::named_floor_of(&head.meta),
            None => Some(Version(0)),
        }
    }

    /// The lowest system time a pinned reader holds on `shard`, `None` while none does ([`crate::ShardProgress::pinned_floor_time`]).
    pub fn pinned_floor_time(&self, shard: ShardId) -> Option<rtdb_value::timestamp::Timestamp> {
        self.writers.get(&shard).map(|writer| writer.reader())
            .or_else(|| self.lanes.get(&shard).map(|lane| lane.reader()))
            .and_then(|reader| reader.pinned_floor_time())
    }

    /// The lowest version a pinned reader holds on each shard other than home that has one (SHARD-v2 A21, ix-interface 2):
    /// the cut a history floor raise is clamped to on that shard. Every shard counts on home's one version line, so no
    /// mapping is needed: a pin names the global version it reads at.
    ///
    /// A cut over an owner this process cannot pin in memory holds a read lease at home ([`Home::read_floors`]): its floor is
    /// clamped to as a local pin's is, on every shard, home's included.
    pub(crate) fn shard_pins(&self) -> Vec<(ShardId, Version)> {
        let mut pins = self.home.read_floors();
        for shard in self.shards().into_iter().filter(|shard| *shard != ShardId::HOME) {
            let local = self.writers.get(&shard).map(|writer| writer.reader().pinned_floor())
                .or_else(|| self.lanes.get(&shard).map(|lane| lane.reader().pinned_floor())).flatten();
            if let Some(floor) = local {
                let held = pins.entry(shard).or_insert(floor);
                *held = (*held).min(floor);
            }
        }
        pins.into_iter().collect()
    }

    /// Has every owner of the database keep `floors`, the whole set of its live named history holds home's writer just recorded, as a
    /// durable floor of its own (R76), and answers once each one did. Home posts the set and wakes the seats, which pull it, keep it in
    /// their own streams and acknowledge it ([`crate::multi::remote::seated`]); every writer home's process runs takes it here, at rest, on the
    /// writer's task. Then the call waits, at most [`crate::FLOOR_WAIT`], for every owner the placement covers to have acknowledged
    /// the set's stamp, and refuses Busy [`FLOOR_UNTAKEN`](crate::errors::FLOOR_UNTAKEN) naming one that did not: the set stays
    /// posted, and a repeat of the verb finishes it.
    pub(crate) async fn spread_named_floors(&mut self, floors: rtdb_writer::plane::NamedFloors) -> Result<()> {
        let through = self.home.post_named_floors(floors);
        let floors = self.home.named_floors();
        self.rest().await?;
        for (shard, writer) in self.writers.iter_mut().filter(|(shard, _)| **shard != ShardId::HOME) {
            writer.take_named_floors(&floors).await?;
            self.home.floors_taken(*shard, through);
        }
        self.home.await_floors(through, crate::FLOOR_WAIT).await
    }

    /// Logs the global `sections`, a history floor raise, on home's stream as a visible-class record, which gates every
    /// other shard's grants (SHARD-v2 §5, A13), and returns once home and every shard acknowledged folding it
    /// ([`Sharded::acknowledge_globals`]). Returns the version it landed at.
    pub(crate) async fn raise_floor_global(&mut self, sections: rtdb_history::Entry) -> Result<Version> {
        self.rest().await?;
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let version = home_writer.append_global_sections(sections).await?;
        self.acknowledge_globals().await?;
        Ok(version)
    }

    /// Has every writer here other than home fold the global records home holds, which acknowledges them to home
    /// ([`ShardWriter::catch_up`]), then waits for every shard home places, those running on other nodes included, to
    /// have acknowledged them, at most one detection interval ([`Home::await_globals_applied`], A13). A repeat of an
    /// interrupted raise finishes here.
    pub(crate) async fn acknowledge_globals(&mut self) -> Result<()> {
        self.rest().await?;
        for (shard, writer) in &mut self.writers {
            if *shard != ShardId::HOME {
                writer.catch_up().await?;
            }
        }
        self.home.await_globals_applied(self.home.last_global(), crate::owner::reads::fresh::READ_PATIENCE).await
    }

    /// Raises each shard database's restorable floor to the first frame of its own stream at or above `raised_to`
    /// (SHARD-v2 R1 at N > 1): a shard keeps the frames from the raised batch on, and its next trim root records the
    /// floor as its `writer_history_floor`. A shard whose stream holds no frame at or above `raised_to` has nothing to
    /// retire in its own log yet and keeps its floor. Returns whether any floor rose, in which case the shard's next
    /// trim is due again.
    pub(crate) async fn raise_shard_floors(&mut self, raised_to: Version) -> Result<bool> {
        let mut rose = false;
        for (shard, port) in &self.own_ports {
            // No owner's floor rises past a frame an admitted named hold it keeps reads (R76): its own durable floor bounds the raise.
            let keep_from = self.named_floor(*shard).map_or(raised_to, |named| raised_to.min(Version(named.0.saturating_add(1))));
            let log = port.log();
            let frames = log.stream_end(*shard, Version(keep_from.0.saturating_sub(1))).await?;
            let Some(first) = frames.iter().find(|frame| frame.version >= keep_from) else { continue };
            if log.raise_restorable_floor(first.lsn).await? {
                rose = true;
                self.trimmed.remove(shard);
            }
        }
        Ok(rose)
    }

    /// The shards running here, home included, at rest or as tasks.
    pub fn shards(&self) -> BTreeSet<ShardId> { self.writers.keys().chain(self.lanes.keys()).copied().collect() }

    /// Home, which grants, sequences and appends for every shard.
    pub fn home(&self) -> &Arc<Home> { &self.home }

    /// Home's own log, which holds home's stream and every global record (SHARD-v2 §2).
    pub(crate) fn home_log(&self) -> &Arc<SegmentHomeLog> { &self.log }

    /// The writer of `shard`, while it runs here and is at rest: after a topology operation, a flush or
    /// [`Sharded::transact`], and before the next dispatch.
    pub fn writer(&self, shard: ShardId) -> Option<&ShardWriter> { self.writers.get(&shard) }

    /// Home's state: its writer's at rest, else the state its running lane last published.
    pub fn home_head(&self) -> Option<rtdb_fold_persisted::head::HeadState> {
        self.writers.get(&ShardId::HOME).map(|writer| writer.head().clone())
            .or_else(|| self.lanes.get(&ShardId::HOME).and_then(|lane| lane.reader().head()))
    }

    /// What a lane signals after a batch that left its shard over `U`: the pipeline then runs
    /// [`Sharded::enforce_flush`].
    pub(crate) fn flush_due(&self) -> Arc<Notify> { Arc::clone(&self.due) }

    /// The newest root of each shard other than home, as home's next root lists them: those of the shards that run here,
    /// and the newest root each shard seated on another node published ([`Home::publish_shard_root`]) or home's root
    /// of roots already lists for it (SHARD-v2 R4).
    pub fn roots(&self) -> Vec<ShardRoot> {
        let mut roots: BTreeMap<ShardId, ShardRoot> = BTreeMap::new();
        let elsewhere = |shard: ShardId| !self.writers.contains_key(&shard) && !self.lanes.contains_key(&shard);
        let held = self.writers.get(&ShardId::HOME).map(|home| home.head().catalog().shard_roots().to_vec())
            .or_else(|| self.lanes.get(&ShardId::HOME).and_then(|lane| lane.reader().head()).map(|head| head.catalog().shard_roots().to_vec()))
            .unwrap_or_default();
        for root in held.into_iter().chain(self.home.published_roots()).filter(|root| elsewhere(root.shard)) {
            if roots.get(&root.shard).is_none_or(|known| (known.frontier, known.through) < (root.frontier, root.through)) {
                roots.insert(root.shard, root);
            }
        }
        roots.extend(self.roots.iter().map(|(shard, root)| (*shard, root.clone())));
        roots.into_values().collect()
    }

    /// `shard`'s `U` account over its own log.
    pub fn gate(&self, shard: ShardId) -> Option<Arc<UnpublishedGate>> { self.gates().get(&shard).cloned() }

    fn gates(&self) -> std::sync::MutexGuard<'_, BTreeMap<ShardId, Arc<UnpublishedGate>>> {
        self.gates.lock().unwrap_or_else(|error| error.into_inner())
    }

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
    /// placement map, each split receiver's birth version, and the family closure every owner read is admitted under (SHARD-v2 R52).
    pub fn reads(&self) -> ShardReads {
        ShardReads {
            readers: self.writers.iter().map(|(shard, writer)| (*shard, writer.reader()))
                .chain(self.lanes.iter().map(|(shard, lane)| (*shard, lane.reader())))
                .collect(),
            placement: self.home.placement(),
            born: self.born.clone(),
            certificate_logs: Some(Arc::new(crate::multi::reads::certificate::LogCertificateFrames(Arc::clone(&self.own)))),
            family: Arc::clone(self.factory.family()),
        }
    }

    /// Authenticates a lifecycle cut over the full placement at the cut.
    async fn lifecycle_certificate(
        &self, cut: Version, after: Version,
    ) -> Result<Option<Box<rtdb_history::certificate::Certificate>>> {
        let placed_from = self.home.placement().mark_fold_state().placed_from();
        if placed_from == 0 || cut.0 < placed_from { return Ok(None); }
        self.home.mark_through(after.max(cut)).await?;
        let reads = self.reads();
        let selection = rtdb_history::certificate::Selection {
            tables: Vec::new(), windows: vec![rtdb_value::cell::CellRange::ALL],
        };
        let incarnation = reads.placement.mark_fold_state().incarnation().marker_lsn;
        reads.authenticated_cut(self.database, cut, &selection, &rtdb_history::certificate::ReadKind::Coverage, incarnation)
            .await.map(Box::new).map(Some)
    }

    async fn certify_restore(&self, restored: &mut RestoredShards) -> Result<()> {
        if let Some((cut, marker, _)) = &restored.undone {
            restored.certificate = self.lifecycle_certificate(*cut, *marker).await?;
        }
        Ok(())
    }

    async fn certify_first_placement(&self, place: Version) -> Result<()> {
        if self.home.placement().mark_fold_state().placed_from() == place.0 {
            self.home.mark_through(place).await?;
        }
        Ok(())
    }

    /// The parts of a new writer of `shard`, whose stream lives in its own database, sending its frames through `port`
    /// behind the account of its own log: the shard flushes once its own frames above its root exceed `U`, as at N = 1,
    /// and never waits on another shard's flush, since no other stream shares its log.
    fn own_parts(
        &self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version, port: &Arc<OwnLogPort>,
    ) -> Result<ShardWriterParts> {
        self.parts_over(shard, epoch, durable, globals_through, Arc::clone(port) as Arc<dyn ShardPort>, port.database())
    }

    /// The parts of a new writer of `shard` submitting through `port` behind a fresh account of its own frames, which
    /// replaces the account of the writer it follows, and behind the removal standing of `database`, the database its stream
    /// lives in (SHARD-v2 §5.1 K11, X20): only that shard's writes are throttled while its own files are behind their deadlines.
    fn parts_over(
        &self, shard: ShardId, epoch: u64, durable: TransactState, globals_through: Version, port: Arc<dyn ShardPort>, database: uuid::Uuid,
    ) -> Result<ShardWriterParts> {
        let gate = Arc::new(UnpublishedGate::new(port, self.limits.unpublished_bytes));
        let budget = UnpublishedBudget::behind(self.limits, self.reclaim.erasure_behind(database))?;
        let parts = self.factory.writer_parts(shard, epoch, durable, budget, globals_through)?;
        self.gates().insert(shard, Arc::clone(&gate));
        Ok(ShardWriterParts { port: gate as Arc<dyn ShardPort>, ..parts })
    }

    /// The gate `shard`'s writer submits through.
    fn gate_of(&self, shard: ShardId) -> Arc<UnpublishedGate> {
        self.gate(shard).unwrap_or_else(|| {
            let gate = Arc::new(UnpublishedGate::new(Arc::clone(&self.home) as Arc<dyn ShardPort>, self.limits.unpublished_bytes));
            self.gates().insert(shard, Arc::clone(&gate));
            gate
        })
    }

    /// The port of `shard`, whose stream lives in its own database; `None` for home, whose stream is its own database's log.
    pub fn own_port(&self, shard: ShardId) -> Option<Arc<OwnLogPort>> { self.own_ports.get(&shard).map(Arc::clone) }

    /// Splits `places`, which `giver` owns, off to the new shard `receiver`, which gets a database of its own (SHARD-v2 §2,
    /// SHARD-v1 §9): the giver flushes, home appends `Prepare`, creates the receiver's database born empty and names it in
    /// `Stream` (step 1), at the database's first split scans home's rows and staged parts to register them
    /// ([`Sharded::first_split_scan`]), then appends the `Place`; the receiver is built over the giver's state at its
    /// root, adopts
    /// the giver's tail through the `Place` into its own log as a copied `Adopted` of at most `U` bytes ([`stage_adoption`]),
    /// and flushes; the giver flushes again, and home publishes the root of roots listing both. Answers the handoff;
    /// the receiver's database is its port's ([`Sharded::own_port`]).
    pub async fn split(&mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
        while let Some(scan) = self.first_split_scan(giver, receiver, &places).await? {
            scan.finished().await?;
        }
        let databases = Arc::clone(&self.own);
        self.rest().await?;
        // A repeat of a split that ran answers the handoff its `Place` made (an act is repeated after a lost reply).
        if let Some(done) = appended_split(&self.home.placement(), giver, receiver, &places)
            && self.writers.contains_key(&receiver)
        {
            self.certify_first_placement(done.place).await?;
            return Ok(done);
        }
        if receiver == ShardId::HOME || receiver.0 >= self.factory.shards().get() || self.writers.contains_key(&receiver) {
            return Err(invalid("A split gives places to a configured shard that runs no writer yet"));
        }
        if !self.writers.contains_key(&giver) {
            return Err(invalid("No writer of that shard runs here"));
        }
        let frontier = if giver == ShardId::HOME { self.publish().await?.frontier } else { self.flush_shard(giver).await?.frontier };
        let database = uuid::Uuid::new_v4();
        // A split that crashed after its `Stream` and before its `Place` left the receiver's empty database named: home
        // gives the stream back, which retires the database for its disposal to be driven (SHARD-v2 §2), and this split
        // starts over with a database of its own.
        if self.home.placement().epoch(receiver).is_none() && self.home.placement().stream_of(receiver).is_some() {
            use rtdb_format::log_record::{Record, shard::ShardRecord};
            self.home.begin_global(Record::Shard(ShardRecord::Stream { shard: receiver, database: uuid::Uuid::nil() }))?.commit().await?;
        }
        let port = Arc::new(crate::multi::own::own_log::stream_to_own(&self.home, receiver, databases, database).await?);
        // The receiver's base lists the giver's files by reference: its reference to the giver's own database stands before the
        // `Place` (SHARD-v2 R60 P1 §6).
        crate::multi::own::own_log::refer_to_giver(&self.home, self.own.as_ref(), giver, Some(database)).await?;
        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let base = giving.head().clone();
        let handoff = split_seated(&self.home, giving, receiver, places.clone(), self.node.clone()).await?;
        let base = super::topology::split_receiver_base(&base, catalog_id(self.database, receiver), places)?;
        let durable = TransactState::new(base, Arc::clone(&self.memory));
        let parts = self.own_parts(receiver, handoff.epoch, durable, frontier, &port)?;
        let mut writer = ShardWriter::new(parts)?;
        // The staged parts of the moved cells reach the receiver on the ground the writer supplied for this split (SHARD-v2 R57 §7).
        writer.supply_staging(self.staging.clone());
        // The giver hands over its tail read from the log its stream lives in: its own database's, or home's where home gives.
        let giver_log: Arc<dyn HomeLog> = match self.own_ports.get(&giver) {
            Some(own) => own.log(),
            None if giver == ShardId::HOME => Arc::clone(&self.log) as Arc<dyn HomeLog>,
            None => return Err(invalid("No database of its own holds the giver's stream")),
        };
        // The receiver keeps every named history hold of the database before its `Adopted` (R76).
        let floors = self.home.named_floors();
        // The giver's carries come from its head, root and tail alike (SHARD-v2 ix-guard, R28).
        let giver_head = self.writers.get(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?.head().clone();
        let complete = self.home.complete_through(handoff.giver, handoff.place);
        let (tail, carried) = stage_adoption(
            complete, self.log.as_ref(), giver_log.as_ref(), &giver_head, &handoff, &mut writer, frontier, self.limits.unpublished_bytes,
            &floors,
        ).await?;
        self.writers.insert(receiver, writer);
        self.own_ports.insert(receiver, port);
        self.born.insert(receiver, handoff.place);
        if carried {
            // The receiver's root, listed in the root of roots, holds the carries before its `Adopted` is appended: an `Adopted`
            // a replay finds is one whose carries it finds too, however far the giver's log or head has moved since
            // (SHARD-v2 ix-guard, R28).
            self.flush_shard(receiver).await?;
            self.publish().await?;
        }
        let writer = self.writers.get_mut(&receiver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        writer.append_adopted(handoff.place, handoff.giver, None, tail).await?;
        self.flush_shard(receiver).await?;
        // The giver retires the staged parts that moved, now that the receiver durably holds them and has adopted the cells
        // (SHARD-v2 R57 §7 step 7); a part across the boundary stays with it until its publication settles.
        if let Some(giving) = self.writers.get_mut(&giver) {
            giving.supply_staging(self.staging.clone());
            giving.retire_staged_parts(&handoff.places).await?;
        }
        if giver != ShardId::HOME {
            self.flush_shard(giver).await?;
        }
        self.publish().await?;
        self.certify_first_placement(handoff.place).await?;
        self.due.notify_one();
        Ok(handoff)
    }

    /// Starts or joins the registration scan. The at-rest Prepare enables registration for new writes.
    /// The scan holds the published catalog in home's collection register and orders its batches through the running lanes.
    pub(crate) async fn first_split_scan(&mut self, giver: ShardId, receiver: ShardId, places: &[PlaceRange]) -> Result<Option<ScanWait>> {
        let placement = self.home.placement();
        if giver != ShardId::HOME && placement.scopes_erasure() {
            return Ok(None);
        }
        if giver != ShardId::HOME || receiver == ShardId::HOME || receiver.0 >= self.factory.shards().get() {
            return Err(Anomaly::from_code(crate::errors::FIRST_SPLIT_UNSCANNED,
                "A database's first split gives home's places to a configured receiver"));
        }
        let places = placement.first_split_unscanned(places)?;
        if places.is_empty() {
            return Ok(None);
        }
        let staged = !placement.scopes_erasure();
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let incarnation = home_head.meta.incarnation_at(home_head.cut().basis.position());
        if let Some(scan) = self.first_split_scan.as_ref().filter(|scan| scan.incarnation == incarnation && scan.places == places) {
            match scan.completion.result() {
                None => return Ok(Some(scan.completion.clone())),
                Some(_) => {}
            }
        }
        self.start_scan(ScanWork { places, staged }, Some(receiver)).await.map(Some)
    }

    async fn start_scan(&mut self, work: ScanWork, receiver: Option<ShardId>) -> Result<ScanWait> {
        self.stop_first_split_scan().await;
        let (snapshot, head) = self.scan_catalog(receiver).await?;
        let staging = self.staging.clone();
        let records = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.flush.units());
        let epoch = self.home.home_epoch().0;
        let root = (snapshot.through.0, snapshot.root.digest);
        records.hold_first_split_root(self.database, epoch, root).await?;
        let units = self.flush.units().clone();
        let files = crate::HomeFiles::new(Arc::clone(self.factory.buffers()), Arc::clone(&self.memory), &work.places);
        let held = HeldScanRoot { database: self.database, epoch, root };
        self.resume();
        let scan = RunningScan::spawn(head, files, units, staging, Arc::clone(&self.routes), held, work, Arc::clone(&self.due));
        let completion = scan.completion.clone();
        self.first_split_scan = Some(scan);
        Ok(completion)
    }

    async fn scan_catalog(&mut self, receiver: Option<ShardId>) -> Result<(ShardRoot, rtdb_fold_persisted::head::HeadState)> {
        if let Some(catalog) = self.first_split_catalog.clone() {
            return Ok(catalog);
        }
        self.rest().await?;
        let snapshot = self.publish().await?;
        if !self.home.placement().registers_units() && let Some(receiver) = receiver {
            self.home.admit_shard_schemas().await?;
            let (prepare, database) = self.home.begin_prepare(receiver, self.database)?;
            crate::multi::remote::topology::refuse_disposed(&self.home, self.own.as_ref(), database).await?;
            prepare.commit().await?;
        }
        let home = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        home.catch_up().await?;
        let head = home.head().clone();
        self.resume();
        self.first_split_catalog = Some((snapshot.clone(), head.clone()));
        Ok((snapshot, head))
    }

    async fn scan_unmoved_cells(&mut self) -> Result<()> {
        let placement = self.home.placement();
        if !placement.scopes_erasure() || !placement.first_split_incomplete()
            || self.first_split_scan.as_ref().is_some_and(|scan| scan.completion.result().is_none())
        {
            return Ok(());
        }
        let places = placement.first_split_unscanned(&[PlaceRange::Home, PlaceRange::Cells { start: [0; 8], end: None }])?;
        if !places.is_empty() {
            self.start_scan(ScanWork { places, staged: false }, None).await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn scan_wait(&self) -> Option<ScanWait> {
        self.first_split_scan.as_ref().map(|scan| scan.completion.clone())
    }

    pub(crate) async fn invalidate_first_split_scan(&mut self) {
        self.first_split_catalog = None;
        self.stop_first_split_scan().await;
    }

    async fn stop_first_split_scan(&mut self) {
        if let Some(scan) = self.first_split_scan.take() {
            scan.stop().await;
        }
    }

    /// Splits `places`, which `giver` owns, off to the new shard `receiver` whose writer runs on `node`, another machine
    /// (SHARD-v2 §2, R4): home's side of the receiver's birth ([`prepare_own`]: its `Prepare`, which names the receiver's
    /// database by its version, and its `Stream`), then the `Place` that gives the ranges and seats the writer on `node` in one record ([`split_remote`]).
    /// The giver applies the `Place` here; the receiver's node adopts the giver's tail ([`crate::adopt_over`]) when it
    /// starts from the placement. Each step is skipped once done, so a repeat after a lost reply answers the `Place` made.
    pub async fn split_to_node(
        &mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: &str,
    ) -> Result<Handoff> {
        self.split_to_pool(giver, receiver, places, node, None).await
    }

    async fn split_to_pool(
        &mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: &str,
        pool: Option<&rtdb_store::register::Pool>,
    ) -> Result<Handoff> {
        while let Some(scan) = self.first_split_scan(giver, receiver, &places).await? {
            scan.finished().await?;
        }
        self.rest().await?;
        if receiver.0 >= self.factory.shards().get() || self.writers.contains_key(&receiver) {
            return Err(invalid("A split gives places to a configured shard that runs no writer here"));
        }
        if !self.writers.contains_key(&giver) {
            return Err(invalid("No writer of that shard runs here"));
        }
        // The giver's tail the receiver adopts stays at most `U`: it flushes first, as a split here does.
        if giver == ShardId::HOME { self.publish().await?; } else { self.flush_shard(giver).await?; }
        let database = prepare_own(&self.home, receiver, self.own.as_ref(), self.database).await?;
        // The receiver's base lists the giver's files by reference: its reference to the giver's own database stands before the
        // `Place` (SHARD-v2 R60 P1 §6).
        crate::multi::own::own_log::refer_to_giver(&self.home, self.own.as_ref(), giver, Some(database)).await?;
        let seating = self.seat_intents.as_deref().map(|intents| crate::Seating { intents, database: self.database, pool });
        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let handoff = split_remote(&self.home, self.log.as_ref(), giving, receiver, places, node, seating).await?;
        giving.catch_up().await?;
        self.publish().await?;
        self.serve_seated_elsewhere();
        self.due.notify_one();
        self.certify_first_placement(handoff.place).await?;
        Ok(handoff)
    }

    /// Routes `request` by its anchor place (SHARD-v1 §3 step 1) to the queue of the writer that owns it, home's for
    /// `HOME` and for every operation only home runs, starting every writer at rest first; the writer answers on
    /// `reply`. A writer that answers `Moved` catches up on the placement map and the request is routed again; past
    /// [`REROUTES`](crate::REROUTES) the `Moved` is the answer. Waits on nothing: the pipeline goes on at once.
    pub(crate) fn dispatch(&mut self, request: ShardRequest, reply: Reply) {
        self.resume();
        self.routes.enqueue(Job { request: Work::Request(request), hops: 0, reply });
    }

    /// Orders `commit`, a change of the anchor table, at the writer of the shard owning the cell `at` with every lane running,
    /// so the `Xact` it may be holds its participants (SHARD-v2 §5.1 K3, R37), then brings every writer to rest again and
    /// answers its receipt.
    pub(crate) async fn commit_anchors(&mut self, at: rtdb_value::cell::Cell, commit: rtdb_tx::anchors::AnchorCommit) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.resume();
        self.routes.dispatch(Job { request: Work::Anchors { at, commit }, hops: 0, reply: Reply::Receipt(reply) });
        let receipt = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every anchor change")));
        self.rest().await?;
        receipt
    }

    /// Answers `request` as [`Sharded::dispatch`] routes it, then brings every writer to rest and flushes each shard
    /// a shard over `U` asks: the serial entry point, after which every writer can be looked at ([`Sharded::writer`]).
    pub async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.dispatch(ShardRequest::Plain(request.clone()), Reply::Receipt(reply));
        let reply = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every request")));
        self.rest().await?;
        // The anchors of the places several shards own sample them on the tick that follows every serial commit, as an unsplit
        // place advances at its own commit (SHARD-v2 R57 §3.1). A tick that cannot sample yet retries at the next one.
        self.sample_text().await?;
        self.enforce_flush().await?;
        reply
    }

    /// One tick of the anchors' sampling (SHARD-v2 R57 §3.1), over writers at rest: each shard that owns the anchor cell of a
    /// place it holds a published history of pins the owners of the place complete at its own applied version, sums their exact
    /// partials there, and, if the sum drifted from the history's live counts or an owner's signed correction is owed, appends
    /// the sample as a record of its own stream ([`ShardWriter::publish_text_record`]). A place whose owners are not all complete
    /// at the cut yet is left to the next tick, never sampled from a partial sum. A database none of whose places is shared
    /// holds no history and appends nothing: at N = 1 this is inert. Returns the number of samples appended.
    pub async fn sample_text(&mut self) -> Result<usize> {
        self.rest().await?;
        if self.writers.values().all(|writer| {
            writer.head().meta.text_history_places().is_empty() && writer.head().meta.text_partial_places().is_empty()
        }) {
            return Ok(0);
        }
        // A place born split holds no set and no history until its anchor's first sample, and its anchor may own none of its rows:
        // the owners' partials name it, and the shard that owns its anchor cell starts its history (SHARD-v2 R57 §3.1).
        let mut born: BTreeMap<ShardId, BTreeMap<(rtdb_index::section::SectionKey, Vec<u8>), rtdb_value::id::Place>> = BTreeMap::new();
        for writer in self.writers.values() {
            for (key, name, place, anchor) in writer.shared_text_places()? {
                if self.writers.get(&anchor).is_some_and(|anchored| anchored.head().meta.text_epochs(&key, &name).is_none()) {
                    born.entry(anchor).or_default().insert((key, name), place);
                }
            }
        }
        let reads = self.reads();
        let mut sampled = 0;
        for (shard, writer) in self.writers.iter_mut() {
            let mut places = writer.anchored_text_places()?;
            places.extend(born.remove(shard).into_iter().flatten().map(|((key, name), place)| (key, name, place)));
            for (key, name, place) in places {
                let at = writer.applied_through();
                if writer.head().meta.text_epochs(&key, &name).is_some_and(|history| history.through() >= at) {
                    continue;
                }
                let cut = match reads.pin_cut_for(&BTreeSet::from([place]), at).await {
                    Ok(cut) => cut,
                    Err(error) if error.code.name == rtdb_writer::errors::INCOMPLETE.name => continue,
                    Err(error) => return Err(error),
                };
                let Some(time) = self.home.cut_time(at) else { continue };
                let sample = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(writer.head().cut().basis.database_id(), at.0), system_time: time };
                let record = match crate::anchor_sample(&reads.placement, *shard, &cut, sample, &writer.head().meta, &key, &name, place) {
                    Ok(record) => record,
                    Err(error) if error.code.name == rtdb_writer::errors::INCOMPLETE.name => continue,
                    Err(error) => return Err(error),
                };
                if crate::sample_due(&writer.head().meta, &record) {
                    writer.publish_text_record(&record).await?;
                    sampled += 1;
                }
            }
        }
        Ok(sampled)
    }

    /// Resolves a fork family member's erase on home's writer, with every writer at rest, then has every shard fold the
    /// record (SHARD-v2 R5c). The lanes run once first so each shard's read side is registered, which the decision's unit
    /// seek reads every shard through ([`PeerReads`](crate::PeerReads)).
    pub(crate) async fn resolve_family(&mut self, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt> {
        self.resume();
        self.rest().await?;
        let home = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let receipt = home.resolve_family(resolution).await?;
        for writer in self.writers.values_mut() {
            writer.catch_up().await?;
        }
        Ok(receipt)
    }

    /// One calibration pass of every shard writer that runs here, home's included (SHARD-v2 ix-routers): each owner calibrates the
    /// active generations of the places it owns, from its own head, and publishes through its own router port under its own
    /// epoch ([`ShardWriter::calibrate_routers`]). A shard seated on another node runs the same pass there. Answers how many
    /// calibrations were published.
    pub(crate) async fn calibrate_routers(&mut self, cancelled: &(dyn Fn() -> bool + Sync)) -> Result<usize> {
        self.resume();
        self.rest().await?;
        let mut published = 0;
        for writer in self.writers.values_mut() {
            if writer.calibrate_routers(cancelled).await? {
                published += 1;
            }
        }
        Ok(published)
    }

    /// Orders `request`, a change of a router generation (SHARD-v2 ix-routers, R57 §3), fenced by each owner's epoch and seat and by
    /// the erase ledgers `planned` was read from ([`ShardWriter::commit_router`]). A change planned at another basis than an
    /// owner's head is refused by its decision, and is planned again.
    ///
    /// - A place one shard owns, and a retirement (which ends one owner's own copy), is ordered on that owner's stream, with
    ///   every writer at rest, as before.
    /// - A stage, an activation or a taint of a place several shards own is **one `Xact` over every owner of the place**: the
    ///   first owner whose writer runs here coordinates it, and only its lane rests, so the other owners' lanes acknowledge
    ///   the hold (X1) and fold their copy (X4). Every owner then holds the same generation at the `Xact`'s version, or none
    ///   does, so a read never routes through an activation some owners hold and others do not.
    pub(crate) async fn commit_router(
        &mut self, planned: rtdb_fold_core::erasure::LedgerMark, request: rtdb_tx::typed::routers::RouterCommit,
    ) -> Result<Receipt> {
        use rtdb_tx::typed::routers::RouterChange;
        self.resume();
        self.rest().await?;
        let (table, place) = match &request.change {
            RouterChange::Stage { scope, .. } => (scope.table.clone(), scope.place.clone()),
            RouterChange::Activate { id, .. } | RouterChange::Taint { id } | RouterChange::Retire { id, .. } => {
                (id.scope.table.clone(), id.scope.place.clone())
            }
        };
        let located = self.writers.get(&ShardId::HOME)
            .ok_or_else(|| invalid("Home's writer runs while shards do"))?.typed_place(&table, &place);
        let owners = self.home.placement().owner_shards(located);
        let unrun = |shard: ShardId| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "No writer of a shard that owns a cell of the router's place runs here").with_context("shard", shard.0.into());
        if owners.len() < 2 || matches!(request.change, RouterChange::Retire { .. }) {
            let mut receipts = Vec::new();
            for owner in owners {
                let writer = self.writers.get_mut(&owner).ok_or_else(|| unrun(owner))?;
                receipts.push(writer.commit_router(planned.clone(), request.clone()).await?);
            }
            return receipts.into_iter().next().ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "No shard owns a cell of the router's place"));
        }
        let coordinator = owners.iter().copied().find(|owner| self.writers.contains_key(owner))
            .ok_or_else(|| unrun(*owners.first().expect("several owners")))?;
        self.resume();
        let lane = self.lanes.remove(&coordinator).ok_or_else(|| unrun(coordinator))?;
        let (mut writer, queue) = match lane.rest().await {
            Ok(rested) => rested,
            Err(error) => {
                self.routes.close(coordinator);
                return Err(error);
            }
        };
        let receipt = writer.commit_router(planned, request).await;
        self.writers.insert(coordinator, writer);
        self.queues.insert(coordinator, queue);
        self.resume();
        receipt
    }

    /// Retires, on every shard that holds a copy, the router generations of the `models` an erase at `erased_at` names
    /// (SHARD-v2 ix-routers), and answers one witness per database of `members` and model: the database the shard's
    /// stream lives in, or home's for a shard of stage 1, at the version its last shard retired the model at. A
    /// `member` no shard runs on any more, a shard merged away whose copy was disposed of with its database, is
    /// witnessed at home's version. A shard another node runs is skipped, and so is its database: that node reports for it.
    pub(crate) async fn retire_routers(
        &mut self, erased_at: Version, home: uuid::Uuid, members: &BTreeSet<uuid::Uuid>, models: &BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<rtdb_index::generation::RouterRetirement>> {
        use rtdb_index::generation::RouterRetirement;
        self.resume();
        self.rest().await?;
        let placement = self.home.placement();
        let mut shards: BTreeSet<ShardId> = placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()).collect();
        shards.insert(ShardId::HOME);
        let mut databases: BTreeMap<uuid::Uuid, BTreeMap<rtdb_value::id::Iid, Version>> = BTreeMap::new();
        let mut remote: BTreeSet<uuid::Uuid> = BTreeSet::new();
        for shard in shards {
            let database = placement.stream_of(shard).map_or(home, |own| own.database());
            // A shard another node runs retires in its own stream on its own node and records its witness there
            // ([`ShardWriter::router_witnesses`]); this node neither orders it nor witnesses its database for it.
            if shard != ShardId::HOME && self.runs_elsewhere(&placement, shard) {
                remote.insert(database);
                continue;
            }
            let writer = self.writers.get_mut(&shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "No writer of a shard that may hold a router copy runs here").with_context("shard", shard.0.into()))?;
            let retired = writer.retire_routers(erased_at, models).await?;
            let entry = databases.entry(database).or_default();
            for (model, at) in retired {
                entry.entry(model).and_modify(|held| *held = (*held).max(at)).or_insert(at);
            }
        }
        let home_retired = databases.get(&home).cloned().unwrap_or_default();
        for member in members {
            if !databases.contains_key(member) && !remote.contains(member) {
                databases.insert(*member, home_retired.clone());
            }
        }
        Ok(databases.into_iter().flat_map(|(database, retired)| retired.into_iter().map(move |(model, retired_at)| {
            RouterRetirement { database: *database.as_bytes(), model, retired_at }
        })).collect())
    }

    /// Confirms, on every shard whose writer runs here, the totals an erase at `erased_at` kept (SHARD-v2 ix-guard, R28):
    /// each shard database of `members` that holds the payload-free counts of the places it owns names `carried` under
    /// its own database ([`ShardWriter::kept_total_witnesses`]), once its writer applied the erase. A `member` no shard
    /// runs on any more, a shard merged away whose places and carries went to home with them, is confirmed by home once
    /// home applied the erase. A shard another node runs is skipped, and so is its database: that node reports for it.
    pub(crate) async fn confirm_kept_totals(
        &mut self, erased_at: Version, home: uuid::Uuid, members: &BTreeSet<uuid::Uuid>,
        carried: &BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    ) -> Result<BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>> {
        use rtdb_index::kept_total::KeptTotalIdentity;
        self.resume();
        self.rest().await?;
        let placement = self.home.placement();
        let mut confirmed = BTreeSet::new();
        let mut seen: BTreeSet<uuid::Uuid> = BTreeSet::new();
        for shard in placement.shards().filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()) {
            let database = placement.stream_of(shard).map_or(home, |own| own.database());
            if database == home { continue; }
            seen.insert(database);
            // A shard another node runs confirms in its own stream on its own node ([`ShardWriter::kept_total_witnesses`]).
            if self.runs_elsewhere(&placement, shard) { continue; }
            let writer = self.writers.get_mut(&shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "No writer of a shard that may hold a carry runs here").with_context("shard", shard.0.into()))?;
            confirmed.extend(writer.kept_total_witnesses(database, erased_at, carried).await?);
        }
        let merged: Vec<uuid::Uuid> = members.iter().copied().filter(|member| *member != home && !seen.contains(member)).collect();
        if !merged.is_empty() {
            let writer = self.writers.get_mut(&ShardId::HOME)
                .ok_or_else(|| invalid("Home's writer runs while shards do"))?;
            writer.kept_total_witnesses(home, erased_at, carried).await?;
            for member in merged {
                confirmed.extend(carried.iter().map(|total| KeptTotalIdentity { database: *member.as_bytes(), ..total.clone() }));
            }
        }
        Ok(confirmed)
    }

    /// Runs `job`, a scoped-erase job the shard `due` names owes (SHARD-v2 §5.1 R56), over `jobs`, on that shard's writer at rest.
    /// A writer first folds what home appended on its behalf, so a job judges its work over every anchor change ordered before
    /// it fired.
    ///
    /// A shard another node runs runs the job there, on its own writer over its own node's grounds: home posts it to that seat's
    /// scope mail ([`Home::post_scope_job`]), which the seat pulls (`rtdb.shard.v1` is seat-to-home only), and answers
    /// [`ScopeRun::Mailed`], whose caller waits for the seat's report outside this writer. A report the seat answered after an
    /// earlier fire stopped waiting is taken here, and the job is not posted again.
    pub(crate) async fn run_scope_job(
        &mut self, due: &rtdb_writer::due::ScopeJobDue, jobs: &crate::ScopeJobs,
    ) -> Result<ScopeRun> {
        let Some(shard) = due.shard() else { return Ok(ScopeRun::Ran(crate::JobsReport::default())) };
        self.resume();
        self.rest().await?;
        let placement = self.home.placement();
        let elsewhere = shard != ShardId::HOME && self.runs_elsewhere(&placement, shard);
        if elsewhere {
            if let Some(report) = self.home.take_scope_report(shard, due) {
                return Ok(ScopeRun::Ran(crate::JobsReport { elsewhere: true, ..report }));
            }
            self.home.post_scope_job(shard, *due);
            return Ok(ScopeRun::Mailed(Arc::clone(&self.home)));
        }
        let writer = self.writers.get_mut(&shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "No writer of the shard that owes a scoped-erase job runs here").with_context("shard", shard.0.into()))?;
        writer.catch_up().await?;
        let report = writer.run_scope_job(due.job, jobs).await?;
        if due.job != rtdb_writer::due::OwedScope::Compaction || !writer.root_holds_purged_rows() {
            return Ok(ScopeRun::Ran(report));
        }
        // The compacted live rows are folded, but the root the owner last wrote still holds a purged unit's older anchor row
        // (SHARD-v2 §5.1 §2): the owner writes its root now, whose anchor table holds the tombstone alone, and the root of roots
        // lists it, so the job is done only once the owner's current root holds no such row.
        if shard != ShardId::HOME {
            self.flush_shard(shard).await?;
        }
        self.publish().await?;
        let left = self.writers.get(&shard).is_some_and(|writer| writer.root_holds_purged_rows());
        Ok(ScopeRun::Ran(crate::JobsReport { waiting: report.waiting || left, ..report }))
    }

    /// Fences, on every shard whose writer runs here, the writes and flush of each shard database of `members` against the
    /// committed family mask of the erase by unit at `erased_at` (SHARD-v2 R52, R53): each names its witness
    /// ([`ShardWriter::owner_fence_witness`]) once its writer applied the erase. A `member` no shard runs on any more, a shard
    /// merged away whose rows went to home with it, is witnessed by home once home fenced. A shard another node runs is
    /// skipped, and so is its database: that node reports for it.
    pub(crate) async fn fence_owners(
        &mut self, erased_at: Version, home: uuid::Uuid, members: &BTreeSet<uuid::Uuid>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> {
        use rtdb_fold_persisted::ledger::erase_ledger::OwnerFence;
        self.resume();
        self.rest().await?;
        let placement = self.home.placement();
        let mut fenced = BTreeSet::new();
        let mut seen: BTreeSet<uuid::Uuid> = BTreeSet::new();
        for shard in placement.shards().filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()) {
            let database = placement.stream_of(shard).map_or(home, |own| own.database());
            if database == home { continue; }
            seen.insert(database);
            if self.runs_elsewhere(&placement, shard) { continue; }
            let writer = self.writers.get_mut(&shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "No writer of a shard that may hold the erased rows runs here").with_context("shard", shard.0.into()))?;
            fenced.insert(writer.owner_fence_witness(database, erased_at).await?);
        }
        let merged: Vec<uuid::Uuid> = members.iter().copied().filter(|member| *member != home && !seen.contains(member)).collect();
        if !merged.is_empty() {
            let writer = self.writers.get_mut(&ShardId::HOME)
                .ok_or_else(|| invalid("Home's writer runs while shards do"))?;
            writer.owner_fence_witness(home, erased_at).await?;
            fenced.extend(merged.into_iter().map(|member| OwnerFence { database: *member.as_bytes(), erased_at: erased_at.0 }));
        }
        Ok(fenced)
    }

    /// Logs, on every shard that runs here, the K11 completions `owed` names (R60 RE5(a)): for each owner database, home's
    /// own `home` or a shard stream's, the purge passes of the erase at `erased_at` whose claims named it among the placed
    /// owners that await a checkpoint, whose work landed and whose completion it has not logged. Each owner's writer logs them
    /// into its own head ([`ShardWriter::log_purge_completions`]), and the database then flushes every shard and publishes the
    /// root of roots, so a durable root of each owner records the purge frontier the erase job witnesses. A shard another
    /// node runs logs for itself. Answers one mark per (owner, pass) logged.
    pub(crate) async fn log_purges(
        &mut self, erased_at: Version, home: uuid::Uuid, units: &BTreeSet<[u8; 32]>,
        owed: &BTreeMap<uuid::Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> {
        self.resume();
        self.rest().await?;
        let placement = self.home.placement();
        let mut logged = BTreeSet::new();
        let shards: Vec<ShardId> = std::iter::once(ShardId::HOME).chain(placement.shards().filter(|shard| *shard != ShardId::HOME)).collect();
        for shard in shards {
            let database = if shard == ShardId::HOME { home } else {
                let Some(own) = placement.stream_of(shard) else { continue };
                own.database()
            };
            let Some(passes) = owed.get(&database).filter(|passes| !passes.is_empty()) else { continue };
            // A shard another node runs logs for itself, from its seat's settle pass.
            if self.runs_elsewhere(&placement, shard) && shard != ShardId::HOME { continue; }
            let writer = self.writers.get_mut(&shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "No writer of a shard that owes a purge log runs here").with_context("shard", shard.0.into()))?;
            logged.extend(writer.log_purge_completions(database, home, erased_at, units.clone(), passes).await?);
        }
        if !logged.is_empty() {
            self.flush_all().await?;
        }
        Ok(logged)
    }

    /// Starts every writer at rest as its own task over the queue it left, or a new one, and routes again the requests
    /// left in the queue of a shard that runs no writer any more, a merged one, to the shard that owns them now.
    pub(crate) fn resume(&mut self) {
        if self.first_split_scan.is_none() {
            let placement = self.home.placement();
            if placement.scopes_erasure() && placement.first_split_incomplete() {
                self.due.notify_one();
            }
        }
        for (shard, writer) in std::mem::take(&mut self.writers) {
            let queue = self.queues.remove(&shard).unwrap_or_else(|| self.routes.open(shard));
            let lane = Lane::spawn(writer.with_arming_clock(Arc::clone(&self.arming)).with_scope_dues(self.scope_dues.clone()), queue, Arc::clone(&self.routes), self.gate_of(shard), Arc::clone(&self.due));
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
    /// on home's push: a cross-shard participant's copy (SHARD-v2 §4 X4). A lane halted before it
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

    /// Whether a shard's own frames above its root exceed `U`, or home owes a shard that runs here a flush, so a flush is due
    /// ([`Sharded::enforce_flush`]).
    pub(crate) fn flush_pending(&self) -> bool {
        !self.must_flush().is_empty() || self.home.roots_unlisted() || !self.flushes_owed_here().is_empty()
    }

    /// The shards whose writers run in this process and that home owes a flush no listed root covers (SHARD-v2 R60 S3): a
    /// `FlushThrough` of a restore, a fork, a declared loss or the age-bounded flush. Home's own is among them.
    fn flushes_owed_here(&self) -> Vec<ShardId> {
        self.home.flushes_owed().into_iter().map(|(shard, _)| shard)
            .filter(|shard| self.writers.contains_key(shard) || self.lanes.contains_key(shard)).collect()
    }

    /// Whether `shard`'s writer, at rest, applied anything its newest root does not hold: a flush owed then writes a new root,
    /// and one whose root holds it all lists that root again instead.
    fn unrooted(&self, shard: ShardId) -> bool {
        let Some(writer) = self.writers.get(&shard) else { return false };
        let reach = writer.last_frame().map_or(writer.applied_through(), |(version, _)| version.max(writer.applied_through()));
        self.roots.get(&shard).is_none_or(|root| root.frontier < reach)
    }

    /// The shards to flush: each whose own frames above its root exceed `U` (SHARD-v2 §2, V10).
    pub(crate) fn must_flush(&self) -> Vec<ShardId> {
        self.gates().iter().filter(|(_, gate)| gate.must_flush()).map(|(shard, _)| *shard).collect()
    }

    /// Whether `root`'s `through` names a position of `shard`'s own log, its frontier above the shard's `Stream`, as
    /// opposed to one of home's log. An own account takes only a root of its own log: a root at or below `Stream`
    /// recorded there would put a home-log position among the own log's.
    fn root_in_own_log(&self, shard: ShardId, root: &ShardRoot) -> bool {
        self.home.placement().stream_of(shard).is_some_and(|stream| root.frontier > Version(stream.since))
    }

    /// Flushes each shard whose own frames above its root exceed `U`, and each that runs here and that home owes a flush
    /// (SHARD-v2 R60 S3) whose writer applied anything its root does not hold, over writers at rest, and publishes the root of
    /// roots listing the new roots, which answers the flushes owed. Returns home's entry of the root it published.
    pub(crate) async fn enforce_flush(&mut self) -> Result<Option<ShardRoot>> {
        let mut due = self.must_flush();
        let owed = self.flushes_owed_here();
        if due.is_empty() && owed.is_empty() && !self.home.roots_unlisted() {
            return Ok(None);
        }
        self.rest().await?;
        for shard in owed {
            if !due.contains(&shard) && self.unrooted(shard) {
                due.push(shard);
            }
        }
        for shard in due.into_iter().filter(|shard| *shard != ShardId::HOME) {
            self.flush_shard(shard).await?;
        }
        let root = self.publish().await?;
        // Home's own root, durable now, answers a flush home owes itself (SHARD-v2 R60 S3).
        self.home.roots_listed(std::slice::from_ref(&root));
        Ok(Some(root))
    }

    /// Flushes `shard`, other than home, into its own catalog, and records its root for home's next root.
    async fn flush_shard(&mut self, shard: ShardId) -> Result<ShardRoot> {
        let writer = self.writers.get_mut(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let through = writer.applied_through();
        let root = self.flush.flush(writer, through).await?;
        if !self.own_ports.contains_key(&shard) || self.root_in_own_log(shard, &root) {
            self.gate_of(shard).rooted(&root);
        }
        self.roots.insert(shard, root.clone());
        Ok(root)
    }

    /// Flushes home and publishes its root, the root of roots, listing every other shard's newest root.
    async fn publish(&mut self) -> Result<ShardRoot> {
        let roots = self.roots();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let root = self.flush.publish_roots(home_writer, roots.clone()).await?;
        let placement = self.home.placement();
        if placement.registers_units() && (!placement.scopes_erasure() || placement.first_split_incomplete()) {
            self.first_split_catalog = Some((root.clone(), home_writer.head().clone()));
        } else {
            self.first_split_catalog = None;
        }
        // The root of roots is durable: the shards seated elsewhere whose roots it lists can be told so.
        self.home.roots_listed(&roots);
        self.gate_of(ShardId::HOME).rooted_at(root.through);
        self.trim_own().await;
        Ok(root)
    }

    /// Trims each own log below its shard's root that the root of roots just published lists (SHARD-v1 §8 "Trim, stage
    /// 2"): every record at or below the root's `through` goes, since the shard's replay resumes after it. A root that
    /// covers no frame of the shard's own log, one at or below its `Stream`, names a position of home's log, and trims
    /// nothing. A trim that fails drops nothing and fails nothing: the next root of roots tries again, as today's flush
    /// retries a drop.
    async fn trim_own(&mut self) {
        if self.home.handoff_trim_blocked() {
            return;
        }
        let Some(home_head) = self.home_head() else { return };
        let databases = Arc::clone(&self.own);
        let placement = self.home.placement();
        let due: Vec<_> = self.own_ports.iter().filter_map(|(shard, port)| {
            let (root, stream) = (self.roots.get(shard)?, placement.stream_of(*shard)?);
            let since = Version(stream.since);
            let last = self.trimmed.get(shard).copied();
            let pinned = self.pinned(*shard);
            (trim_due(root, since, last, pinned, None) && clears_named_floor(root, self.named_floor(*shard)))
                .then(|| (*shard, Arc::clone(port), root.clone(), since, last, pinned))
        }).collect();
        for (shard, port, root, since, last, pinned) in due {
            let database = port.database();
            let evidence = async {
                let decisions = own_tail(port.log().as_ref(), shard, since, root.frontier).await?;
                crate::multi::trim::local_xact_floor(shard, &decisions, databases.as_ref(), &home_head, self.log.as_ref()).await
            }.await;
            let open = match evidence {
                Ok(open) => open,
                Err(error) => {
                    tracing::warn!(code = %error.code, shard = shard.0, "The coordinator could not read trim evidence");
                    continue;
                }
            };
            if !trim_due(&root, since, last, pinned, open) {
                continue;
            }
            match databases.trim(database, &root).await {
                Ok(()) => { self.trimmed.insert(shard, root.through); }
                Err(error) => tracing::warn!(code = %error.code, database = %database, shard = shard.0,
                    "A shard's own log was not trimmed below its root; the next root of roots tries again"),
            }
        }
    }

    async fn check_home_xact_trim(&self) -> Result<()> {
        let home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let decisions = self.log.tail(ShardId::HOME, Version(0), Version(u64::MAX)).await?;
        let open = crate::multi::trim::local_xact_floor(
            ShardId::HOME, &decisions, self.own.as_ref(), &home, self.log.as_ref(),
        ).await?;
        if open.is_some() {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "A participant still needs its coordinator's Xact"));
        }
        Ok(())
    }

    /// The lowest durable root among the owners whose listed root does not cover `requested` (SHARD-v2 R60 RC5): a history floor
    /// raise goes no higher, since a declared loss of that owner may cut the database back to its root. An owner whose writer runs
    /// here and lags is flushed first, so only an owner seated on another node holds a raise back; it is posted the flush that
    /// lifts the hold. Home and every owner writing its own database count; a shard whose stream is in home's log is home's
    /// history. `None` where every owner's root covers `requested`.
    pub(crate) async fn owner_root_floor(&mut self, requested: Version) -> Result<Option<(ShardId, Version)>> {
        let placement = self.home.placement();
        let owners: Vec<ShardId> = placement.own_streams().map(|(shard, _)| shard)
            .filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME]).collect();
        if owners.iter().any(|shard| self.writers.contains_key(shard) && !self.home.root_covers(*shard, requested)) {
            let root = self.flush_all().await?;
            self.home.roots_listed(std::slice::from_ref(&root));
        }
        let mut floor: Option<(ShardId, Version)> = None;
        for shard in owners.into_iter().filter(|shard| !self.home.root_covers(*shard, requested)) {
            self.home.flush_through(shard, requested);
            let at = self.home.listed_frontier(shard).unwrap_or(Version(0));
            if floor.is_none_or(|(_, held)| at < held) {
                floor = Some((shard, at));
            }
        }
        Ok(floor)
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

    /// Merges `shard` into home (SHARD-v1 §8, SHARD-v2 R60 P1 §3) and publishes the root of roots without it. The giver
    /// flushes first where its catalog is behind its head, and home publishes the root of roots listing its root, so the
    /// merge's `Adopted` names a listed root at or above the giver's last adopted `Place` (M0) and composes from it. A merge
    /// refused partway after its `Place` ends the giver's writer here; its committed frames stay in its own database, and a
    /// failover reopens it, and the merge asked again rolls forward.
    pub async fn merge(&mut self, shard: ShardId) -> Result<Merged> {
        if shard == ShardId::HOME {
            return Err(invalid("Home never merges into another shard"));
        }
        self.rest().await?;
        self.root_for_merge(shard).await?;
        let giver = self.writers.remove(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let root = self.roots.remove(&shard);
        self.born.remove(&shard);
        self.gates().remove(&shard);
        self.trimmed.remove(&shard);
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        // The giver's staged parts come back to home on the ground the writer supplied for this merge (SHARD-v2 R57 §7).
        home_writer.supply_staging(self.staging.clone());
        // The giver's places fold into home's by `Place`, its tail copied, and its database is retired, disposed of once P2′ holds.
        let port = self.own_ports.remove(&shard).ok_or_else(|| invalid("No database of its own holds the shard's stream"))?;
        let unpublished = self.limits.unpublished_bytes;
        let merged = merge_own_into_home(&self.home, &port, self.own.as_ref(), giver, home_writer, root, unpublished, Some(&self.flush)).await?;
        self.publish().await?;
        Ok(merged)
    }

    /// Fails over `shard`, whose writer on `failed` died (SHARD-v1 §9, [`fail_over_own`]): the takeover of its database
    /// fences the dead writer's seat, home's fence bumps its epoch and every append the dead writer lost is resolved from
    /// the log whose end they fixed; the successor opens here on the new port under the new epoch.
    pub async fn fail_over(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
        if shard == ShardId::HOME {
            return Err(invalid("Home fails over by its writer epoch, not by a Place"));
        }
        self.rest().await?;
        let databases = Arc::clone(&self.own);
        let database = self.home.placement().stream_of(shard).map(|own| own.database())
            .ok_or_else(|| invalid("The shard has no database of its own"))?;
        let (failed_over, port) = fail_over_own(&self.home, databases, database, shard, nodes, failed).await?;
        let port = Arc::new(port);
        let old = self.writers.remove(&shard);
        self.own_ports.remove(&shard).ok_or_else(|| invalid("No database of its own holds the shard's stream"))?;
        if let Some(old) = old {
            let globals_through = old.globals_through();
            let parts = self.own_parts(shard, failed_over.epoch, old.end(), globals_through, &port)?;
            let successor = ShardWriter::open(parts).await?;
            self.writers.insert(shard, successor);
        }
        self.own_ports.insert(shard, port);
        Ok(failed_over)
    }

    /// Merges every shard into home so the database parks as one shard (SHARD-v1 §8 "Park"), and publishes home's
    /// root listing none. Home's writer is all that runs afterwards. Each shard whose tail above its root is unflushed
    /// flushes first, so the tail home copies is short, and home's root of roots lists that root before the merge's
    /// `Adopted` names it and composes from it (§8 step 2, R60 P1 §3); each shard's own database then folds into home's by
    /// its `Place` and is retired, disposed of once P2′ holds ([`merge_own_into_home`]).
    pub async fn merge_for_park(&mut self) -> Result<Vec<Merged>> {
        self.invalidate_first_split_scan().await;
        self.rest().await?;
        let shards: Vec<ShardId> = self.own_ports.keys().copied().collect();
        let mut merged = Vec::with_capacity(shards.len());
        for shard in shards {
            merged.push(self.merge(shard).await?);
        }
        let home_writer = self.writers.get(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        parks_as_one(&self.home, home_writer)?;
        Ok(merged)
    }

    /// Readies `shard`'s root for its merge (SHARD-v2 R60 P1 §3, M0): the shard flushes where its catalog is behind its head
    /// and home publishes the root of roots where it does not list the shard's newest root, so the root the merge's
    /// `Adopted` names is listed and lies at or above the shard's last adopted `Place`. A shard with no writer here is left
    /// to [`Sharded::merge`]'s own refusal.
    async fn root_for_merge(&mut self, shard: ShardId) -> Result<()> {
        let Some(giver) = self.writers.get(&shard) else { return Ok(()) };
        let unflushed = giver.head().catalog().frontier() < giver.applied_through();
        if unflushed || !self.roots.contains_key(&shard) {
            self.flush_shard(shard).await?;
        }
        let listed = self.writers.get(&ShardId::HOME)
            .and_then(|home| home.head().catalog().shard_roots().iter().find(|root| root.shard == shard).cloned());
        if listed.as_ref() != self.roots.get(&shard) {
            self.publish().await?;
        }
        Ok(())
    }

    /// Flushes every placed shard whose newest root falls short of what a fork at `c` composes (SHARD-v2 R60 P1 §4,
    /// [`crate::fork_frontier`]), then publishes home's root of roots listing every one, so the parent's root reaches each, and
    /// answers that root of roots.
    pub async fn fork_roots(&mut self, c: Version) -> Result<ShardRoot> {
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
            self.gate_of(root.shard).rooted(root);
            self.roots.insert(root.shard, root.clone());
        }
        self.publish().await
    }

    /// The fork point at `from` (SHARD-v2 R60 S1, P1 §4): every owner's rows into files and home's root of roots published listing
    /// them ([`Sharded::flush_owners`]); the cut `from` resolved on the version line over every owner's head ([`restore::line_cut`]);
    /// every `P*` owner's root flushed to [`crate::fork_frontier`] ([`Sharded::fork_roots`]), which republishes the root of roots;
    /// and home's head at rest at that root. What a retained root, a fork point, a fork root and a fork's birth read at N > 1.
    pub async fn fork_point(&mut self, from: ForkFrom, buffers: &Arc<rtdb_unit_store::cache::BufferPool>) -> Result<ShardedPoint> {
        self.rest().await?;
        let placement = self.home.placement();
        let owners: BTreeSet<ShardId> = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).collect();
        let (_, heads) = self.flush_owners(&owners).await?;
        let cut = restore::line_cut(self.database, from, &heads, buffers).await?;
        // The line's time at the root: every owner's head is in its root once flushed, so a cap below it reads under the root.
        let through = heads.iter().map(|(_, head)| head.cut().system_time).max().unwrap_or(cut.system_time);
        let home_root = self.fork_roots(Version(cut.basis.position())).await?;
        let home = self.writers.get(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?.head().clone();
        Ok(ShardedPoint { at: home_root.through.0, root: home_root.root.digest, cut, through, home })
    }

    /// The birth of the fork child `child` at `from` (SHARD-v2 R60 P1 §4, `u = w`, the current placement version): the fork point
    /// ([`Sharded::fork_point`]), then the child's head composed from home's image and every owner's root at its share
    /// ([`child_catalog`], [`birth_head`]), and every owner database of the parent, which the child references before its catalog is
    /// durable (§6).
    pub async fn fork_birth(
        &mut self, child: uuid::Uuid, from: ForkFrom, buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
        limits: rtdb_fold_persisted::meta::HeadLimits,
    ) -> Result<ComposedChild> {
        let point = self.fork_point(from, buffers).await?;
        let placement = self.home.placement();
        let home_writer = self.writers.get(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let locator = home_writer.locator();
        let home_head = point.home.clone();
        let (at, position, cut) = (Version(point.at), Version(point.cut.basis.position()), point.cut);
        let listings = birth_listings(&home_head, &self.roots(), &placement, position).await?;
        let composed = child_catalog(home_head.catalog(), &listings, rtdb_fold_persisted::catalog::database_id(child), at).await?;
        let capped = crate::multi::fork::root_frontier(&home_head, &listings, at);
        let birth = crate::multi::fork::BirthPoint { parent: self.database, at, root: point.root, cut, capped };
        let head = birth_head(&home_head, &listings, composed, &placement, &locator, birth, child, limits)?;
        Ok(ComposedChild { at: at.0, root: point.root, cut, head, owners: birth_owner_databases(&placement) })
    }

    /// Sets the policy [`WriterCore::apply_placement_policy`] asks.
    pub fn set_placement_policy(&mut self, policy: Box<dyn PlacementPolicy>) { self.policy = Some(policy); }

    /// Makes the split the placement policy proposes, if any.
    pub async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>> {
        let Some(proposed) = self.policy.as_ref().and_then(|policy| policy.propose(&self.home.placement())) else { return Ok(None) };
        self.split(proposed.giver, proposed.receiver, proposed.places).await.map(Some)
    }
}

/// What participant `owner`'s copy of a scoped erase erased (SHARD-v2 §5.1 K6, K7): its share's exact versions, and the kept
/// totals its erases counted under `owner`, the database of the participant's own stream, at the table generations `meta`
/// holds. A typed erase by unit erases exact versions alone, so no whole subject is named.
///
/// R80: also the exact protection generations the committed arm purged, read off this authenticated durable copy itself, so
/// the family ledger entry home publishes under the mark carries them to every already-born descendant. A copy whose receipt
/// applied no erasure carries none, so a database that never purges a generation publishes exactly what it did before.
fn scoped_evidence(
    share: &rtdb_tx::transact::ResolvedTransact, meta: &rtdb_fold_persisted::history::DbHead, owner: uuid::Uuid,
) -> Result<rtdb_writer::erasure::scoped::ScopedEraseEvidence> {
    let mut evidence = rtdb_writer::erasure::scoped::ScopedEraseEvidence {
        purged_generations: share.purged_generations()?, ..Default::default()
    };
    for effect in share.effects() {
        if let rtdb_tx::transact::Effect::EraseVersions { table, iid, versions, kept_counts, .. } = effect {
            evidence.versions.extend(versions.iter().map(|version| (table.clone(), *iid, *version)));
            let generation = meta.table(table).map_or(0, |definition| definition.generation);
            evidence.kept_totals.extend(kept_counts.iter().map(|count| rtdb_index::kept_total::KeptTotalIdentity {
                database: *owner.as_bytes(), table: table.clone(), index: count.index.clone(), generation, projection: count.projection,
            }));
        }
    }
    Ok(evidence)
}

/// What a seated writer that runs shards does through the shard runtime ([`Sharded`]), as the writer's [`Plane`](rtdb_writer::plane::Plane) calls it.
#[async_trait::async_trait]
pub trait ShardedCore: Send + Sync {
    /// The runtime, while the database runs more than one shard.
    fn sharded(&self) -> Option<&Sharded>;
    async fn edit_sharded_census(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()>;
    /// Resolves the family erase `resolution` names on home's writer (SHARD-v2 R5c): a global record of home's stream at
    /// a version of its own, decided over every shard's rows, which every shard then folds. Answers its receipt.
    ///
    /// Every writer is brought to rest around it ([`Sharded::resolve_family`]), and the database's merged view of home's
    /// log reads through the record, so the member's owed ledger entry derives from it.
    async fn resolve_sharded_family(&mut self, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt>;
    async fn apply_sharded_lineage_mask(
        &mut self, erases: Vec<([u8; 16], u64)>, masks: &rtdb_fold_core::erasure::LineageErasures,
        subjects: rtdb_fold_persisted::history::MaskedTextSubjects,
    ) -> Result<()>;
    /// `shard`'s state at the cut `through` of home's log, which ends at `end`, `home` being home's head there
    /// (SHARD-v2 §2): its newest root listed at or below `through`, plus the frames of its own database through `through`,
    /// read through a reader seat on it ([`ShardDatabases::reader`]), with home's global records over the same versions
    /// ([`fold_exact`](crate::fold_exact)). Also the last version of its own stream the cut holds, its root's frontier
    /// where it holds none above it: by V5 the shard is complete through it.
    async fn shard_head_through(
        &self, home: &rtdb_fold_persisted::head::HeadState, end: logkeeper_contract::Lsn, shard: ShardId, through: Version,
    ) -> Result<(rtdb_fold_persisted::head::HeadState, Version)>;
    /// Builds the shard runtime of this seated writer (SHARD-v1 §0, SHARD-v2 §2): [`WriterCore::shard_runtime`] hands the
    /// log to home, which is the one stream of its own database's log, and every shard other than home opens from the
    /// database named in its `Stream` ([`WriterCore::wake_own_shards`]): from the root home's root of roots lists for it
    /// plus its stream's suffix. A shard that owns no place runs no writer. Refused at N = 1 as `shard_runtime` refuses it.
    async fn start_shards(&mut self, config: &crate::plane::ShardPlane) -> Result<()>;
    /// The wake of a database of shards (SHARD-v1 §8, §9, V5, V7, SHARD-v2 §2): every placed shard whose stream home's
    /// log names in a `Stream` opens from its own Logkeeper database ([`WriterCore::shard_databases`]).
    ///
    /// - The database is taken over, which fences the seat of the writer that ran before: nothing it appended lands
    ///   after this, so what the log holds is final.
    /// - The shard replays from the root home's root of roots lists for it, or from an empty catalog under its own id,
    ///   plus its stream's frames above that root's frontier, read from its own database by version ([`own_tail`]),
    ///   interleaved with home's global records over the same versions ([`ShardWriter::replay_stream`]). A root names a
    ///   position of the log its last frame lies in, so the replay goes by versions alone.
    /// - Home learns the stream's head ([`Home::resumed_own`]) and the shard's last time. Home resumed above both bounds
    ///   of the newest version lease its log holds and takes no such shard as complete through the old lease
    ///   ([`Home::resuming`]); it writes a lease of its own and owes each such shard a beacon ([`Home::beacon`]), which
    ///   its port appends to its own log before anything else, so every version of the old lease its stream does not
    ///   hold is a hole (V7). A shard that never appends it is failed over (V9).
    /// - A root that covers frames of the shard's own log is recorded in the shard's `U` account, and that log is trimmed
    ///   below it once home's next root of roots lists it; a root at or below its `Stream` is home's log's. A database home prepared and never named
    ///   in a `Stream` is disposed of.
    async fn wake_own_shards(&self, sharded: &mut Sharded, home_head: &rtdb_fold_persisted::head::HeadState) -> Result<()>;
    fn sharded_or_refuse(&mut self) -> Result<&mut Sharded>;
    /// Answers `request` through the shard writer that owns its anchor place ([`Sharded::transact`]).
    async fn shard_transact(&mut self, request: &GuardedWrite) -> Result<Receipt>;
    /// Brings home's view through a durable typed receipt before opening the original seal of its batch.
    async fn shard_seal(&mut self, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>;
    /// Routes `request` to the queue of the shard writer that owns its anchor place ([`Sharded::dispatch`]), which
    /// answers on `reply`; at N = 1 it is refused, as no shard runtime runs.
    fn shard_dispatch(&mut self, request: ShardRequest, reply: Reply);
    /// Home's writer epoch, under which home appends for every shard: the epoch a grant names at N > 1.
    fn home_writer_epoch(&self) -> Result<u64>;
    /// A granted serving write's grant at N > 1: it names home's writer epoch, the suspension register admits it, and
    /// it has not expired. No shard decision reads a wall clock. The expiry is judged conservatively on the keepers'
    /// witnessed time, so the grant is refused once the witnessed upper bound reaches it. A grant is never honoured past
    /// its expiry, even where the witnessed interval only straddles it.
    async fn shard_granted(
        &self, epoch: u64, expiry: rtdb_value::timestamp::Timestamp, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()>;
    /// An adapter submission at N > 1: one over tables no `place_by` places is home's, a granted one is checked as
    /// [`Self::shard_granted`], and any other must name home's writer epoch, or it is refused
    /// [`ADAPTER_FENCED`](rtdb_value::error::ADAPTER_FENCED) as today's writer refuses an epoch it no longer holds. One over
    /// placed tables is anchored at the place of its single owner ([`Self::anchor_typed`]) and so routed to that owner.
    async fn shard_adapter(
        &self, epoch: u64, transact: GuardedWrite, grant: Option<rtdb_typed::submit::SubmitGrant>,
    ) -> Result<ShardRequest>;
    /// A typed submission over placed tables (SHARD-v2), anchored at the place `Reach::anchor` names, so it routes to the
    /// owner that coordinates it: its receipt lies at the anchor, a placement move that takes the anchor's place away
    /// answers it `Moved`, and a submission that writes places other shards own is a cross-shard transaction its
    /// coordinator runs (SHARD-v2 §4). The anchor is the least place it writes that is not `Home`, the same for a retry.
    /// A submission over no placed table keeps its `Home` anchor, and a definition, a drop and an erase are global
    /// records (V6') that stay at `Home`: one that also writes another shard's place is refused
    /// [`GLOBAL_MIXED`](rtdb_tx::errors::GLOBAL_MIXED) (§5).
    fn anchor_typed(&self, transact: GuardedWrite) -> Result<GuardedWrite>;
    /// Writes the ledger entry the erase by unit `receipt` acknowledges, arms its family-resolution due from the entry
    /// and raises the issuer's masking mark (SHARD-v2 R5c), as the unsharded writer does before it answers an erase, so
    /// every family member's resolution is driven by the due and not only by its next batch or flush. Home folds the
    /// record first, so the owed notice the entry derives from is in the merged view.
    async fn ledger_sharded_erase(&mut self, receipt: Receipt) -> Result<Receipt>;
    /// SHARD-v2 §5.1 K7, K8 (R56): writes the ledger entry of every scoped erase home owes through `receipt`'s version, in
    /// version order, from home's owed map: each `ScopedGrant` decided by its `Xact` (or voided by its coordinator's installed
    /// end), a committed one's entry assembled from every participant's share, the participants' reports of what their
    /// copies erased. It waits until every grant at or below the erase is decided, raises the masking mark past each entry
    /// before the next, and answers `receipt` only once the mark is at or above its version.
    async fn ledger_scoped_erase(&mut self, receipt: Receipt) -> Result<Receipt>;
    /// Flushes every shard and publishes the root of roots ([`Sharded::flush_all`]); answers where the `RootPublish`
    /// landed in home's log.
    async fn shard_flush(&mut self) -> Result<Option<logkeeper_contract::Lsn>>;
    /// Resolves every fork family erase the database owes before a flush freezes any shard's rows, as the unsharded cut
    /// does (`resolve_flush_erasures`): the member's owed erase entry is finished, home resolves each unresolved family
    /// erase as a gating global over every shard (SHARD-v2 R5c, [`Sharded::resolve_family`]), every shard folds it, and
    /// the flush is refused retryably if one stays unresolved. A resolution is a record of home's stream, so the frozen
    /// rows of every shard are the rows after it: none a family erase closes reaches a shard's file. A database whose
    /// chain issued no erase by unit owes nothing, and nothing runs at N = 1.
    async fn resolve_family_before_flush(&mut self) -> Result<()>;
    /// The flush a shard over `U` asks (SHARD-v2 §2), as [`Self::shard_flush`] runs one: it re-reads the lineage chain's
    /// ledgers first, as today's cut does, so no version an entry written before it erases reaches a shard's file, and
    /// runs what a root runs once home's root of roots is appended. Nothing is read while no shard is over `U`.
    async fn shard_enforce_flush(&mut self) -> Result<()>;
    /// Trims home's own log below its newest root, as every shard's own log is trimmed below its root and as N = 1's
    /// flush drops the segments its root covers (SHARD-v2 §2): home's log holds no other stream, so nothing holds the
    /// drop back. A trim that fails drops nothing and fails nothing: the next flush round tries again.
    async fn trim_home(&mut self);
    /// Writes the root object of home's newest `RootPublish` on the log's checkpoint at its root group's committed batch
    /// end, the `RootPublish`'s own position ([`FlushRead::put_root_object_at`]), unless a root object's checkpoint
    /// already covers it. Home's shard-path flush appends its root group whole, so the checkpoint is taken once the
    /// group is durable; a drop of home's log needs the checkpoint to cover what it drops (`newest_checkpoint`), and
    /// without it drops nothing.
    async fn publish_home_checkpoint(&mut self, epoch: rtdb_writer::AppendAuthority) -> Result<()>;
    /// Re-reads the ledgers once the roots are written, as today's root does after its root object is written: where
    /// an erase entry landed meanwhile that a shard's catalog must drop sketches for, every shard is flushed again,
    /// dropping them, and home publishes a newer root of roots, up to today's attempts. Returns home's newest entry.
    async fn cut_overtaken_roots(&mut self, root: ShardRoot) -> Result<ShardRoot>;
    /// What today's publish runs once its root is appended, run once home's root of roots is: every erase newer than
    /// what the shards' files were masked under is run for the new root, and the chain's punctures not yet in home's
    /// log are appended on home's stream. Neither fails the flush: a failure is retried at the next root.
    async fn shards_rooted(&mut self);
    /// Today's `log_punctures` on home's stream: a masking `Punctured` for each erase of the lineage chain whose job's
    /// keyring swap punctured and which home's log does not yet carry, appended through home's writer.
    async fn shard_punctures(&mut self) -> Result<()>;
    /// Starts a first-split scan and returns a wait which the split caller drives outside the writer task.
    async fn split_scan_wait(
        &mut self, giver: ShardId, receiver: ShardId, places: &[PlaceRange],
    ) -> Result<Option<std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>>>;
    /// Splits `places` off `giver` to the new shard `receiver`, which gets a database of its own. A receiver whose writer
    /// runs on `node`, another node, is seated there by the `Place` ([`Sharded::split_to_node`]);
    /// any other runs here ([`Sharded::split`]). Asked again after it ran, it answers its handoff.
    async fn split_shard(
        &mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>,
    ) -> Result<Handoff>;
    /// Merges `shard` into home ([`Sharded::merge`]).
    async fn merge_shard(&mut self, shard: ShardId) -> Result<Merged>;
    /// The version of the `Place` that gave `shard`'s places back to home, merging it first if it still holds some. A shard
    /// merged already answers that `Place` (an act is repeated after a lost reply).
    async fn merge_shard_back(&mut self, shard: ShardId) -> Result<Version>;
    /// Merges `shard`, whose writer is seated on another node, into home ([`merge_remote`], SHARD-v2 §2): home gives the
    /// places back, waits for the giver to be complete through the `Place`, fences it by taking its database over, adopts
    /// its tail and retires its database (disposed of once P2′ holds, R60 P1 §4). Answers the `Place`'s version. Each step is skipped once done, so a repeat after a lost
    /// reply or a restart finishes what is left and answers the same `Place`.
    async fn merge_shard_remote(&mut self, shard: ShardId) -> Result<Version>;
    /// Fails over `shard`, whose writer on `failed` died ([`Sharded::fail_over`]).
    async fn fail_over_shard(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver>;
    /// The birth of the fork child `child` at `from`, composed at one `u = w` ([`Sharded::fork_birth`], SHARD-v2 R60 P1 §4), its root
    /// of roots' object written on its checkpoint ([`Self::publish_home_checkpoint`]), which the child's basis names.
    async fn shard_fork_birth(&mut self, child: uuid::Uuid, from: ForkFrom) -> Result<ComposedChild>;
    /// The fork point at `from` ([`Sharded::fork_point`], SHARD-v2 R60 S1), its root of roots' object written on its checkpoint
    /// ([`Self::publish_home_checkpoint`]), which a child's basis names.
    async fn shard_fork_point(&mut self, from: ForkFrom) -> Result<ShardedPoint>;
    /// Pins `pinned`, a root of roots home published, for its child ([`Sharded::pin_fork`], SHARD-v2 R60 S1, P1 §6).
    async fn shard_pin_fork(&mut self, pinned: rtdb_history::lineage::ForkPinned) -> Result<()>;
    /// The cut at `from` on the line of the root this writer holds, loaded with no shard runtime (SHARD-v2 R60 P1 §8):
    /// [`crate::multi::fork::listed_cut`].
    async fn shard_listed_cut(&self, from: ForkFrom) -> Result<rtdb_value::coord::TimedCut>;
    /// The birth of `child` at `from` composed from the root this writer holds, published at `root`, loaded with no shard runtime
    /// (SHARD-v2 R60 P1 §4, §8): [`crate::multi::fork::compose_listed`].
    async fn shard_compose_listed(&mut self, child: uuid::Uuid, from: ForkFrom, root: (u64, [u8; 32])) -> Result<ComposedChild>;
    /// Restores the database of shards in place to `time` (SHARD-v2 R60 §4, [`Sharded::restore_to_time`]): what
    /// [`rtdb_writer::Forks::restore_to`] answers at N = 1.
    async fn restore_shards(&mut self, time: rtdb_value::timestamp::Timestamp, keep_undone: Option<String>) -> Result<rtdb_writer::Restored>;
    /// Declares `losses`, owners whose databases' keepers are gone, lost while home survives, and restores the database of shards
    /// in place to their cut (SHARD-v2 R60 §2 L1–L6, [`Sharded::lose_owners`]); then publishes the restore marker. Answers the
    /// receipt's cut, undone interval and causes (S7).
    async fn declare_owners_lost(&mut self, losses: Vec<OwnerLoss>) -> Result<RestoredShards>;
    /// Rewinds the database of shards in place to `version` of home's line (SHARD-v2 R60 §4, [`Sharded::restore_to_version`]); then
    /// publishes the restore marker. Answers the receipt's cut, undone interval, causes and the marker's home LSN.
    async fn restore_shards_to(&mut self, version: Version) -> Result<RestoredShards>;
    /// Makes the split the placement policy proposes, if any ([`Sharded::apply_placement_policy`]).
    async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>>;
    /// Ends the shard runtime for either park (SHARD-v1 §8, SHARD-v2 §2).
    /// Home merges every shard and publishes its root listing none before the single writer takes the log back.
    async fn merge_shards_for_park(&mut self) -> Result<()>;
}

/// What a restore of the database of shards reads off its writer before it takes the runtime (SHARD-v2 R60 §4).
async fn restore_context(core: &mut WriterCore) -> Result<restore::RestoreContext> {
    let epoch = core.authority()?;
    let publication = core.flush_read().publications_under(epoch).publication();
    let predecessor = restore_predecessor(core, &publication).await?;
    Ok(restore::RestoreContext {
        database: core.options().database,
        buffers: core.buffers(),
        memory: Arc::clone(&core.options().memory),
        publication,
        names: core.catalogs().lineage_keys.object_names().clone(),
        store: Arc::clone(core.unit_store()),
        commit_time: core.commit_time().await?,
        predecessor,
    })
}

/// The predecessor home's next `Restored` names (SHARD-v2 R60 §4, L6, engine audit A9): the version of the newest restore home's
/// head folded, a version of home's line and never the log position its frame lies at. It stands only where a reader of the restore
/// chain can follow it: through the retained restore index to the signed opening of a `Restored` at its own home LSN, or as the
/// first mark of a successor's birth ([`DbHead::birth_succession`]), which the signed `SucceedsLoss` birth authenticates and no frame
/// holds. A marker a failure left unpublished, its record committed and its publication not, is published again from home's own
/// frame at that version before it is named. Any other is refused [`RESTORE_PREDECESSOR`](crate::errors::RESTORE_PREDECESSOR).
///
/// [`DbHead::birth_succession`]: rtdb_fold_persisted::history::DbHead::birth_succession
async fn restore_predecessor(core: &mut WriterCore, publication: &rtdb_writer::flush::Publication) -> Result<Option<Version>> {
    let head = core.sharded().and_then(Sharded::home_head).ok_or_else(rtdb_log::no_writer)?;
    let Some(marker) = head.meta.last_restore_marker() else { return Ok(None) };
    if head.meta.birth_succession() == Some(marker) {
        return Ok(Some(marker));
    }
    let db = core.segment_log().seat().ok_or_else(rtdb_log::no_writer)?.log.db.clone();
    let domain = core.options().domain.clone();
    let store = Arc::clone(&publication.store);
    if rtdb_unit_store::receipt_seals::restore_marker(store.as_ref(), &domain, &db, marker).await?.is_some() {
        return Ok(Some(marker));
    }
    let log = Arc::clone(core.sharded_or_refuse()?.home_log());
    let mut lsn = None;
    for frame in own_tail(log.as_ref(), ShardId::HOME, Version(marker.0.saturating_sub(1)), marker).await? {
        if frame.version == marker && frame.sections.decode_section::<rtdb_history::lineage::Restored>()?.is_some() {
            lsn = Some(frame.lsn);
        }
    }
    let unresolved = || Anomaly::from_code(crate::errors::RESTORE_PREDECESSOR,
        "The newest restore home folded resolves to no authenticated Restored opening at its own home LSN")
        .with_context("marker", marker.0.into());
    let lsn = lsn.ok_or_else(unresolved)?;
    core.forks().publish_restore_marker(lsn).await?;
    match rtdb_unit_store::receipt_seals::restore_marker(store.as_ref(), &domain, &db, marker).await? {
        Some(_) => Ok(Some(marker)),
        None => Err(unresolved()),
    }
}

/// Publishes the restore marker of home's `Restored` frame, as the restore of one log publishes its own (round 54): the low word of
/// the database's named incarnation generation advances through it. A restore that undid nothing appended no frame and publishes none.
async fn publish_marker(core: &mut WriterCore, restored: &RestoredShards) -> Result<()> {
    match restored.marker {
        Some(at) => core.forks().publish_restore_marker(at).await,
        None => Ok(()),
    }
}

#[async_trait::async_trait]
impl ShardedCore for WriterCore {
    fn sharded(&self) -> Option<&Sharded> { self.plane_state().and_then(|state| state.downcast_ref::<Sharded>()) }

    async fn edit_sharded_census(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        let epoch = self.authority()?;
        let buffers = self.buffers();
        let memory = Arc::clone(&self.options().memory);
        let publication = self.flush_read().publications_under(epoch).publication();
        let names = self.catalogs().lineage_keys.object_names().clone();
        let store = Arc::clone(self.unit_store());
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

    async fn resolve_sharded_family(&mut self, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt> {
        let receipt = self.sharded_or_refuse()?.resolve_family(resolution).await?;
        // SHARD-v2 §5.1 K12: a derived erase's entry is the member's scoped entry, written in version order before it answers.
        let receipt = if self.sharded().is_some_and(|sharded| sharded.home.placement().scopes_erasure()) {
            self.ledger_scoped_erase(receipt).await?
        } else {
            receipt
        };
        self.applied_through(receipt.basis.position()).await?;
        Ok(receipt)
    }

    async fn apply_sharded_lineage_mask(
        &mut self, erases: Vec<([u8; 16], u64)>, masks: &rtdb_fold_core::erasure::LineageErasures,
        subjects: rtdb_fold_persisted::history::MaskedTextSubjects,
    ) -> Result<()> {
        let epoch = self.authority()?;
        let publication = self.flush_read().publications_under(epoch).publication();
        let names = self.catalogs().lineage_keys.object_names().clone();
        let store = Arc::clone(self.unit_store());
        let buffers = self.buffers();
        let time = self.commit_time().await?;
        let sharded = self.sharded_or_refuse()?;
        sharded.rest().await?;
        let time = sharded.writers.values().fold(time, |time, writer| time.max(writer.head().meta.census_fold().moment_time()));
        let mut folded = Vec::with_capacity(sharded.writers.len());
        // SHARD-v2 R44: the counted rows the mask ends, captured payload-free from every shard's head BEFORE the mask applies and
        // carried in its record. Each shard folds the record and settles the rows it owns once ([`crate::settle_masked_rows`]).
        let mut captured = std::collections::BTreeSet::new();
        // SHARD-v2 R73: every visible row the mask ends, counted or not, read in the same pass; each owner's reaction interests
        // whose selection holds one observe the mask at its version, its handler reading the rows' address-only entries.
        let mut erased = BTreeMap::new();
        for (&shard, writer) in &sharded.writers {
            let mask = writer.head().capture_mask(&buffers, masks, &rtdb_tx::typed::cells::StoredGroups).await?;
            captured.extend(mask.counted);
            erased.insert(shard, mask.erased);
            folded.push((shard, writer.head().census_for_lineage_masks(time, masks)?));
        }
        let rows: Vec<_> = captured.into_iter().collect();
        let version = sharded.commit_census_snapshots(folded, &publication, &names, &store, |entries| {
            let mask = Framed::encode(&LineageMask {
                erases: erases.into_iter().map(|(id, pos)| (DatabaseId(id), Version(pos))).collect(),
                rows, subjects,
            })?.into_untyped();
            let snapshot = Framed::encode(&CensusSnapshot { entries })?.into_untyped();
            rtdb_history::Entry::new(vec![mask, snapshot])
        }).await?;
        sharded.home.raise_commit_ts(time);
        // Each owner folds the record as it catches up, and publishes the rows it ended to its reaction custody before it decides
        // above it.
        for (shard, writer) in &mut sharded.writers {
            writer.note_erased(version, erased.remove(shard).unwrap_or_default());
            writer.catch_up().await?;
        }
        sharded.flush_all().await?;
        Ok(())
    }



    async fn shard_head_through(
        &self, home: &rtdb_fold_persisted::head::HeadState, end: logkeeper_contract::Lsn, shard: ShardId, through: Version,
    ) -> Result<(rtdb_fold_persisted::head::HeadState, Version)> {
        let stream = home.meta.shard_placement().stream_of(shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A placed shard's stream lives in a database of its own"))?;
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard && root.frontier <= through)
            .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_EXACT_ROOT_MISSING, "The cut has no root for a placed shard"))?;
        let head = home.shard_root_head(listed).await?;
        let databases = self.shard_databases()?;
        let log = databases.reader(stream.database()).await?;
        // Home's log read through a seat that appends nothing.
        let source = SegmentHomeLog::new(self.segment_log().clone(), rtdb_value::coord::WriterEpoch(0), end)?;
        let frames = own_tail(log.as_ref(), shard, listed.frontier, through).await?;
        let globals = super::topology::global_records(&source, listed.frontier, through).await?;
        let mut state = TransactState::new(head, Arc::clone(&self.options().memory));
        crate::fold_exact(&mut state, &self.buffers(), &frames, &globals, through, shard).await?;
        let last = frames.last().map_or(listed.frontier, |frame| frame.version.max(listed.frontier));
        Ok((state.head().clone(), last))
    }

    async fn start_shards(&mut self, config: &crate::plane::ShardPlane) -> Result<()> {
        if self.is_sharded() {
            return Err(Anomaly::from_code(crate::errors::RUNTIME_RUNNING, "The shard runtime is running already"));
        }
        let home_head = self.state().transactions.head().clone();
        let databases: Arc<dyn ShardDatabases> = self.shard_databases()?;
        let publications: Publications = self.flush_read().publications()?;
        let chain = self.flush_read().chain_from();
        let runtime = self.shard_runtime()?;
        let (home, log, mut home_writer, factory) = runtime.into_parts();
        // Home charges every grant against the deployment's live policy, read as the single-log writer reads it (SHARD-v2 R40).
        home.set_reservation_policy(self.reservation_limits_source());
        // What home's durable root of roots lists of each shard: a flush home owes is covered by it (SHARD-v2 R60 S3), and a seat
        // that publishes a root no newer is told it is listed.
        home.roots_listed(home_head.catalog().shard_roots());
        let family = Arc::clone(factory.family());
        let fence_open = self.options().fence_registers.clone().zip(self.segment_log().seat()).map(|(registers, seat)| {
            let cell = rtdb_store::register::Cell::new(seat.log.scope().cell.as_str());
            crate::multi::home::FenceOpener::spawn(Arc::clone(&home), cell, registers, home_writer.reader())
        });
        // Home's own frames count toward its own `U` like any shard's (SHARD-v2 §2).
        let home_gate = Arc::new(UnpublishedGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, self.options().limits.unpublished_bytes));
        home_writer.submit_through(Arc::clone(&home_gate) as Arc<dyn ShardPort>);
        let flush = CatalogFlush::new(self.options().database, Arc::clone(&home), publications, Arc::clone(&self.options().memory), chain);
        let mut sharded = Sharded {
            database: self.options().database, home: Arc::clone(&home), log, factory, gates: Mutex::new(BTreeMap::from([(ShardId::HOME, home_gate)])), flush,
            writers: BTreeMap::from([(ShardId::HOME, home_writer)]), staging: None, first_split_scan: None, first_split_catalog: None,
            queues: BTreeMap::new(), lanes: BTreeMap::new(),
            routes: Arc::new(Routes::new(Arc::clone(&home))), due: home.roots_due(),
            roots: BTreeMap::new(), born: BTreeMap::new(), policy: None,
            memory: Arc::clone(&self.options().memory), arming: self.arming_clock(), limits: self.options().limits,
            reclaim: Arc::clone(&self.options().reclaim),
            scope_dues: self.options().due_reporter.clone().map(|reporter| crate::ScopeDues::new(reporter, self.options().database)),
            own: databases, own_ports: BTreeMap::new(), trimmed: BTreeMap::new(), carries_folded: Version(0), endpoint: std::sync::OnceLock::new(),
            node: config.node.clone(), serving: config.serving.clone(), front: None,
            seat_intents: config.seat_intents.clone(), seat_candidates: config.seat_candidates.clone(), _failover: None,
            _fence_open: fence_open,
        };
        // The shards' flushes mask under the ledgers as last read; every later refresh hands them the new reading.
        sharded.erasures(self.erasure_reader().current(), self.erasure_reader().read_mark());
        sharded.flush.fence_family(family);
        // A crash can land home's Restored before its writer applies the slot rewind.
        // No later row write can land before that apply, though home can publish a Mark.
        if let Some(restore) = home_head.meta.restores().last().filter(|restore| home_head.cut().basis.position() <= restore.at) {
            sharded.writers[&ShardId::HOME].restore_row_deadlines(Version(restore.position), restore.cap, Version(restore.at)).await?;
        }
        let placement = home.placement();
        if placement.registers_units() {
            home.admit_shard_schemas().await?;
        }
        if placement.own_streams().next().is_some() {
            self.wake_own_shards(&mut sharded, &home_head).await?;
        }
        // A fork's child and a declared loss inherit escrow rows listing owners this placement does not name (SHARD-v2 R59): home folds
        // them into its own before it serves, so no block stays listed for a shard that does not exist here.
        if let Some(home_writer) = sharded.writers.get_mut(&ShardId::HOME) {
            home_writer.fold_absent_owners().await?;
        }
        // SHARD-v2 §4 X9, §7: home's writer drives the failover of a seat that stays silent or unregistered. Only above one
        // shard, which is the only place a runtime exists, and only where a node is named and the pool's live nodes are known
        // to seat a successor on.
        sharded._failover = sharded.node.clone().zip(sharded.seat_candidates.clone()).map(|(node, candidates)| {
            crate::multi::failover::driver::FailoverDriver::of_node(
                Arc::clone(&sharded.home), Arc::clone(&sharded.own), sharded.seat_intents.clone(), candidates, sharded.database, node,
            ).spawn()
        });
        // SHARD-v2 R4: a wake with a shard seated on another node serves it at once; the writer owns the front.
        sharded.serve_seated_elsewhere();
        self.install_plane(Box::new(sharded));
        Ok(())
    }

    async fn wake_own_shards(&self, sharded: &mut Sharded, home_head: &rtdb_fold_persisted::head::HeadState) -> Result<()> {
        let databases = Arc::clone(&sharded.own);
        let home = Arc::clone(&sharded.home);
        let placement = sharded.seat_unseated().await?;
        let globals_through = home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        let own: Vec<(ShardId, uuid::Uuid, Version)> = placement.own_streams()
            .map(|(shard, stream)| (shard, stream.database(), Version(stream.since))).collect();
        for (shard, database, since) in own {
            let Some(epoch) = placement.epoch(shard).filter(|_| !placement.ranges_of(shard).is_empty()) else { continue };
            // A shard placement seats on another node runs there (SHARD-v2 R4): this node starts only the shards it is
            // seated for; an unseated one was seated here above, and runs in process only where no node is named.
            if sharded.runs_elsewhere(&placement, shard) {
                continue;
            }
            let listed = home_head.catalog().shard_roots().iter().find(|root| root.shard == shard).cloned();
            let head = match &listed {
                Some(root) => home_head.shard_root_head(root).await?,
                None => {
                    let empty = rtdb_fold_persisted::catalog::roots::empty(self.options().database, self.catalogs());
                    let catalog = empty.catalog().with_catalog_id(shard_catalog_id(home_head.catalog().database_id(), shard));
                    empty.with_catalog(Arc::new(catalog))
                }
            };
            let image = Arc::clone(head.catalog());
            // SHARD-v2 R85: the owner's Total clearance image is installed from its admitted root before its tail replays, so
            // every owner edit the replay folds advances the exact image at the root's placement, which each `Place` of the
            // tail then re-seats (`TransactState::fold_place`).
            let head = rtdb_tx::typed::derive::TypedProjections.restore_owner_total_clearance(&head, &self.buffers(), &self.options().memory, shard).await?;
            let frontier = listed.as_ref().map_or(Version(0), |root| root.frontier);
            let log = databases.take_over(database).await?;
            let frames = own_tail(log.as_ref(), shard, frontier, Version(u64::MAX)).await?;
            let globals = super::topology::global_records(sharded.log.as_ref(), frontier, globals_through).await?;
            let port = Arc::new(OwnLogPort::new(shard, Arc::clone(&home), Arc::clone(&databases), database, log));
            let durable = TransactState::new(head, Arc::clone(&self.options().memory));
            let parts = sharded.own_parts(shard, epoch, durable, frontier, &port)?;
            let mut writer = ShardWriter::new(parts)?;
            if let Some(root) = &listed {
                // Its next root resumes no earlier than this one.
                writer.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
                // Every `Place` below the root's frontier was adopted before the root was written (SHARD-v2 R63).
                writer.note_rooted(root.frontier);
            }
            writer.replay_stream(&frames, globals, globals_through).await?;
            home.raise_time(writer.head().cut().system_time);
            home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
            home.resumed_own(shard, writer.stream_through());
            // A root above the shard's `Stream` covers frames of its own log, through a position of that log; one at or below
            // it names a position of home's log, which the own log's account does not count.
            if let Some(root) = listed.as_ref().filter(|root| root.frontier > since) {
                sharded.gate_of(shard).rooted(root);
            }
            if let Some(root) = listed {
                // The root's own image, exactly: the base its next root's page delta is written against.
                sharded.flush.rooted(shard, root.root, image);
                sharded.roots.insert(shard, root);
            }
            // The shard's database was taken over and its writer opened under this home's epoch: it registered (SHARD-v2 §7).
            home.registered(shard);
            sharded.writers.insert(shard, writer);
            sharded.own_ports.insert(shard, port);
        }
        if let Err(error) = dispose_prepared(&home, databases.as_ref()).await {
            tracing::warn!(code = %error.code, database = %self.options().database,
                "A shard database home prepared and never placed was not disposed of; the next wake tries again");
        }
        home.beacon().await
    }





    fn sharded_or_refuse(&mut self) -> Result<&mut Sharded> {
        self.plane_state_mut().and_then(|state| state.downcast_mut::<Sharded>())
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running"))
    }

    async fn shard_transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.sharded_or_refuse()?.transact(request).await
    }

    async fn shard_seal(&mut self, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.applied_through(receipt.basis.position()).await?;
        let seal = match self.sharded().map(Sharded::reads) {
            Some(reads) if matches!(receipt.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. }))
                && reads.placement.mark_fold_state().placed_from() > 0
                && receipt.basis.position() >= reads.placement.mark_fold_state().placed_from() =>
            {
                reads.exact_applied_frame(self.options().database, &receipt).await?
            }
            _ => self.write_view().adapter_exact_seal(&receipt).await?,
        };
        Ok((receipt, seal))
    }

    fn shard_dispatch(&mut self, request: ShardRequest, reply: Reply) {
        match self.plane_state_mut().and_then(|state| state.downcast_mut::<Sharded>()) {
            Some(sharded) => sharded.dispatch(request, reply),
            None => reply.send(Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                "The database runs one shard: no shard runtime is running"))),
        }
    }

    fn home_writer_epoch(&self) -> Result<u64> {
        self.sharded().map(|sharded| sharded.home().home_epoch().0)
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running"))
    }

    async fn shard_granted(
        &self, epoch: u64, expiry: rtdb_value::timestamp::Timestamp, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()> {
        self.home_writer_epoch()?;
        self.require_scope_admitting(epoch, None, kind).await?;
        if self.keeper_time().await?.upper() >= expiry {
            return Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision"));
        }
        Ok(())
    }

    async fn shard_adapter(
        &self, epoch: u64, transact: GuardedWrite, grant: Option<rtdb_typed::submit::SubmitGrant>,
    ) -> Result<ShardRequest> {
        let transact = self.erasure().admit_erase_ancestry(&self.anchor_typed(transact)?).await?;
        match &grant {
            Some(grant) => {
                let kind = rtdb_writer::writer::granted_kind(&transact, grant.erases);
                self.shard_granted(epoch, grant.expiry, kind).await?;
            }
            None => {
                let home_epoch = self.home_writer_epoch()?;
                if epoch != home_epoch {
                    return Err(rtdb_writer::adapter_submit::fenced(Some(home_epoch)));
                }
            }
        }
        let transact = if transact.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
            let home = self.sharded().and_then(Sharded::home_head)
                .ok_or_else(|| invalid("Home's writer runs while shards do"))?;
            self.authorize_fence_writes(transact, &home.meta).await?
        } else {
            transact
        };
        Ok(match grant {
            Some(grant) => ShardRequest::Granted { transact, expiry: grant.expiry },
            None => ShardRequest::Plain(transact),
        })
    }

    fn anchor_typed(&self, mut transact: GuardedWrite) -> Result<GuardedWrite> {
        let Some((_, submit)) = transact.adapter_submit() else { return Ok(transact) };
        if submit.sweep_entries().is_some() {
            return Ok(transact);
        }
        let head = self.state().transactions.head();
        let reach = rtdb_tx::typed::spread::reach(head.snapshot(), submit);
        if reach.is_home() {
            return Ok(transact);
        }
        transact.anchor = reach.anchor(head.meta.shard_placement()).ok_or_else(crate::owner::writer::typed_global_mixed)?;
        Ok(transact)
    }


    async fn ledger_sharded_erase(&mut self, receipt: Receipt) -> Result<Receipt> {
        // SHARD-v2 §5.1 K7, K8: a database that scopes its erases writes each erase's entry from its `Xact`, home's owed map,
        // in version order, and acknowledges once the mark passed it.
        if self.sharded().is_some_and(|sharded| sharded.home.placement().scopes_erasure()) {
            return self.ledger_scoped_erase(receipt).await;
        }
        self.applied_through(receipt.basis.position()).await?;
        self.erasure_work().finish_owed_erasure().await?;
        self.erasure().report_due().await;
        Ok(receipt)
    }

    async fn ledger_scoped_erase(&mut self, receipt: Receipt) -> Result<Receipt> {
        let through = Version(receipt.basis.position());
        let home = Arc::clone(&self.sharded_or_refuse()?.home);
        // K8: every scoped grant at or below the erase is decided first: its `Xact` landed, or its coordinator's installed end
        // voided it; never a timeout.
        let owed = home.await_scoped_owed(through).await?;
        if owed.is_empty() {
            return Ok(receipt);
        }
        // K6: each committed erase discards, at every owner, the staged parts that carry its units, with the closure its copies
        // folded, before the acknowledgement; a Publish's settlements did so already, and a repeat finds none.
        let closed: BTreeSet<rtdb_value::unit_digest::UnitDigest> = owed.iter().filter(|erase| erase.end == crate::XactEnd::Commit)
            .flat_map(|erase| erase.scope.units.iter().map(|unit| unit.digest())).collect();
        if !closed.is_empty() {
            let ground = self.staging_ground()?;
            let buffers = self.buffers();
            self.sharded_or_refuse()?.discard_closed_staged(&ground, &buffers, &closed).await?;
        }
        let placement = home.placement();
        let meta = self.state().transactions.head().meta.clone();
        let shards: BTreeMap<ShardId, uuid::Uuid> = placement.own_streams().map(|(shard, stream)| (shard, stream.database())).collect();
        let database = self.options().database;
        let mut grants = Vec::with_capacity(owed.len());
        let mut evidence = Vec::new();
        for erase in &owed {
            let Some(durable) = placement.unit_scopes().grants().get(&erase.v.0).cloned() else { continue };
            // t_e is the erase's granted time, every share's receipt time.
            let mut time = Timestamp(0);
            for share in &erase.writes {
                let Some(rtdb_tx::transact::TransactionRecord::Tx(tx)) = rtdb_tx::transact::TransactionRecord::decode(&share.payload).ok() else {
                    continue;
                };
                time = tx.receipt().system_time;
                let owner = shards.get(&share.shard).copied().unwrap_or(database);
                evidence.push((erase.v, share.shard, scoped_evidence(&tx, &meta, owner)?));
            }
            grants.push(rtdb_writer::erasure::scoped::ScopedEraseGrant {
                version: erase.v, time, erase_by: rtdb_history::erasure_time::legal_erase_by(time),
                inflight: self.options().erase_inflight, durable, shards: shards.clone(),
            });
        }
        let mut ledger = self.erasure().recover_scoped_erases(grants).await?;
        for erase in &owed {
            match erase.end {
                crate::XactEnd::Commit => {}
                crate::XactEnd::Refuse => ledger.observe_outcome(erase.v, rtdb_writer::erasure::scoped::ScopedEraseOutcome::Refuse)?,
                crate::XactEnd::Void => ledger.observe_outcome(erase.v, rtdb_writer::erasure::scoped::ScopedEraseOutcome::Void)?,
            }
        }
        // The participants' reports: each one's share of the `Xact`, the copy it folds at `v`, names what it erased (K6, K7).
        for (v, participant, report) in evidence {
            let scope = owed.iter().find(|erase| erase.v == v).map(|erase| erase.scope.clone())
                .ok_or_else(|| invalid("A scoped erase's report names no owed erase"))?;
            ledger.report_commit(v, participant, scope, report)?;
        }
        let marked = self.erasure().publish_scoped_erases(&mut ledger).await?;
        // K8: the acknowledgement waits until the mark passed every committed erase through this one.
        let last = owed.iter().filter(|erase| erase.end == crate::XactEnd::Commit).map(|erase| erase.v).max();
        if last.is_some_and(|last| marked.is_none_or(|marked| marked < last)) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A scoped erase's entry is not published past its version yet"));
        }
        home.scoped_marked(through, last);
        Ok(receipt)
    }

    async fn shard_flush(&mut self) -> Result<Option<logkeeper_contract::Lsn>> {
        self.sharded_or_refuse()?;
        // A flush re-reads the lineage chain's ledgers, as today's cut does, so no version an entry written before it
        // erases reaches the shards' files; the refresh hands them to the flush.
        self.erasure_work().refresh_ledgers_now().await?;
        self.resolve_family_before_flush().await?;
        let mut root = self.sharded_or_refuse()?.flush_all().await?;
        root = self.cut_overtaken_roots(root).await?;
        self.shards_rooted().await;
        self.trim_home().await;
        // SHARD-v2 R60 P1 K-a: once P2′ holds past a `Place`, every owner folds its carries. A failure folds nothing and the next flush
        // round tries again.
        let checkpoint = rtdb_fold_persisted::placed_roots::newest_checkpointed_frontier(self.unit_store().as_ref(), self.options().database).await;
        let folded = match checkpoint {
            Ok(checkpoint) => self.sharded_or_refuse()?.fold_settled_carries(checkpoint).await,
            Err(error) => Err(error),
        };
        if let Err(error) = folded {
            tracing::warn!(code = %error.code.name, database = %self.options().database, "The settled carries were not folded; the next flush round tries again");
        }
        Ok(Some(logkeeper_contract::Lsn(root.through.0 + 1)))
    }

    async fn resolve_family_before_flush(&mut self) -> Result<()> {
        // SHARD-v2 R52, §5.1 K12: no flush waits on a member's resolution; a scoped member's derived erase is driven by the
        // erase's due. The owed entry is finished, as today's cut finishes it.
        self.erasure_work().finish_owed_erasure().await
    }

    async fn shard_enforce_flush(&mut self) -> Result<()> {
        self.sharded_or_refuse()?.scan_unmoved_cells().await?;
        if !self.sharded_or_refuse()?.flush_pending() {
            return Ok(());
        }
        self.erasure_work().refresh_ledgers_now().await?;
        self.resolve_family_before_flush().await?;
        if let Some(root) = self.sharded_or_refuse()?.enforce_flush().await? {
            self.cut_overtaken_roots(root).await?;
            self.shards_rooted().await;
            self.trim_home().await;
        }
        Ok(())
    }

    async fn trim_home(&mut self) {
        // A reader pinned on home (SHARD-v2 ix-interface 2) holds its log: the next flush round trims it.
        if self.sharded().is_some_and(|sharded| sharded.pinned(ShardId::HOME)) {
            return;
        }
        // X9 (SHARD-v2 §4): home's log holds the `Xact` of every transaction home coordinates, kept until every
        // participant's copy is durable. The drop is by the newest checkpoint, so it waits for the last such transaction.
        if let Some(sharded) = self.sharded()
            && let Err(error) = sharded.check_home_xact_trim().await
        {
            tracing::debug!(code = %error.code, "The home coordinator cannot trim its retained decisions yet");
            return;
        }
        let result = match self.authority() {
            Ok(epoch) => match self.publish_home_checkpoint(epoch).await {
                Ok(()) => self.flush_writer().drop_covered_segments(epoch).await,
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            tracing::warn!(code = %error.code, database = %self.options().database,
                "Home's log was not trimmed below its root; the next flush round tries again");
        }
    }

    async fn publish_home_checkpoint(&mut self, epoch: rtdb_writer::AppendAuthority) -> Result<()> {
        self.refresh().await?;
        let Some((_, newest)) = self.state().root_publishes.clone() else { return Ok(()) };
        let covered = rtdb_fold_persisted::placed_roots::newest_checkpoint(self.unit_store().as_ref(), self.options().database).await?
            .is_some_and(|checkpoint| checkpoint.through >= newest.at);
        if covered {
            return Ok(());
        }
        let depth = self.state().transactions.head().meta.fork_depth();
        self.flush_read().put_root_object_at(epoch, newest.root_publish.clone(), depth, newest.at).await
    }

    async fn cut_overtaken_roots(&mut self, root: ShardRoot) -> Result<ShardRoot> {
        let mut root = root;
        for _ in 0..rtdb_writer::flush::DROP_ATTEMPTS {
            self.erasure_work().refresh_ledgers_now().await?;
            if !self.sharded_or_refuse()?.roots_overtaken() {
                return Ok(root);
            }
            root = self.sharded_or_refuse()?.flush_all().await?;
        }
        Err(Anomaly::from_code(rtdb_writer::errors::ROOT_OVERTAKEN,
            "Erase ledger entries kept landing while the shards' roots were written; the roots are cut again later"))
    }

    async fn shards_rooted(&mut self) {
        if let Some(mark) = self.sharded().and_then(Sharded::take_unrooted) {
            self.erasure_work().masked_under(&mark);
        }
        if let Err(error) = self.erasure_work().cover_unrooted().await {
            tracing::error!(code = %error.code, database = %self.options().database,
                "An erase newer than the versions a root holds could not be run for it");
        }
        if let Err(error) = self.shard_punctures().await {
            tracing::warn!(code = %error.code, database = %self.options().database,
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
    }

    async fn shard_punctures(&mut self) -> Result<()> {
        let ancestors = self.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.chain_of(ancestors).await?;
        let (store, domain, database) = (Arc::clone(self.unit_store()), self.options().domain.clone(), self.options().database);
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

    async fn split_scan_wait(
        &mut self, giver: ShardId, receiver: ShardId, places: &[PlaceRange],
    ) -> Result<Option<std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>>> {
        let staging = self.staging_ground().ok();
        let sharded = self.sharded_or_refuse()?;
        sharded.staging = staging;
        match sharded.first_split_scan(giver, receiver, places).await? {
            Some(wait) => Ok(Some(Box::pin(wait.finished()))),
            None => Ok(None),
        }
    }

    async fn split_shard(
        &mut self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>,
    ) -> Result<Handoff> {
        // A split carries the staged parts of the cells it moves on a ground this writer supplies for it (SHARD-v2 R57 §7).
        let ground = self.staging_ground().ok();
        let sharded = self.sharded_or_refuse()?;
        sharded.staging = ground;
        if let Some(recorded) = sharded.placement().seat_of(receiver).map(str::to_owned) {
            if node.as_ref().is_some_and(|requested| *requested != recorded) {
                return Err(invalid("A repeated split names the seat its Place recorded"));
            }
            if sharded.node.as_deref() == Some(recorded.as_str()) {
                return sharded.split(giver, receiver, places).await;
            }
            return sharded.split_to_node(giver, receiver, places, &recorded).await;
        }
        if let Some(intents) = &sharded.seat_intents
            && let Some(pending) = intents.split_receiver(sharded.database, receiver).await?
        {
            if node.as_deref().is_some_and(|requested| requested != pending.node) {
                return Err(invalid("The split already recorded another receiver seat"));
            }
            return sharded.split_to_pool(giver, receiver, places, &pending.node, Some(&pending.pool)).await;
        }
        if let Some(candidates_port) = &sharded.seat_candidates {
            let mut candidates = candidates_port.split_receivers().await?;
            candidates.retain(|candidate| node.as_deref().is_none_or(|requested| candidate.node == requested));
            let key = format!("{}/{}", sharded.database, receiver.0);
            let selected = rtdb_value::rendezvous::rank(b"rtdb.shard.split-seat.v1", &key, &candidates, |candidate| candidate.node.as_str()).into_iter().next()
                .ok_or_else(|| match node {
                    Some(_) => Anomaly::from_code(rtdb_log::errors::LOG_SCOPE,
                        "The requested seat is not a live node in an open pool of the source class and storage domain"),
                    None => Anomaly::from_code(crate::errors::SEAT_NO_CANDIDATE,
                        "No live node in an open pool of the source class and storage domain can seat the split receiver"),
                })?;
            if selected.pool == candidates_port.source_pool() && sharded.node.as_deref() == Some(selected.node.as_str()) {
                return sharded.split(giver, receiver, places).await;
            }
            return sharded.split_to_pool(giver, receiver, places, &selected.node, Some(&selected.pool)).await;
        }
        match node.filter(|node| sharded.node.as_deref() != Some(node.as_str())) {
            Some(node) => sharded.split_to_node(giver, receiver, places, &node).await,
            None => sharded.split(giver, receiver, places).await,
        }
    }

    async fn merge_shard(&mut self, shard: ShardId) -> Result<Merged> {
        self.sharded_or_refuse()?.merge(shard).await
    }

    async fn merge_shard_back(&mut self, shard: ShardId) -> Result<Version> {
        let placement = self.sharded_or_refuse()?.placement();
        if let Some(done) = merged_at(&placement, shard) {
            return Ok(done);
        }
        let pending = placement.stream_of(shard).and_then(|stream| placement.merged_stream(stream.database()))
            .is_some_and(|merge| merge.ended().is_none());
        // A merge brings the giver's staged parts back to home on a ground this writer supplies for it (SHARD-v2 R57 §7).
        let ground = self.staging_ground().ok();
        self.sharded_or_refuse()?.staging = ground;
        // A pending merge reopens the giver's durable stream even when its old writer used to run here.
        if pending || self.sharded_or_refuse()?.seated_elsewhere(shard) {
            return self.merge_shard_remote(shard).await;
        }
        self.merge_shard(shard).await.map(|merged| merged.handoff.place)
    }

    async fn merge_shard_remote(&mut self, shard: ShardId) -> Result<Version> {
        let memory = Arc::clone(&self.options().memory);
        let buffers = self.buffers();
        let sharded = self.sharded_or_refuse()?;
        if shard == ShardId::HOME || sharded.writers.contains_key(&shard) || sharded.lanes.contains_key(&shard) {
            return Err(invalid("A merge driven from home is of a shard whose writer runs on another node"));
        }
        sharded.rest().await?;
        let database = sharded.home.placement().stream_of(shard).map(|own| own.database())
            .ok_or_else(|| invalid("The shard has no database of its own"))?;
        let home_head = sharded.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let tail: Arc<dyn StreamTail> = Arc::clone(&sharded.log) as Arc<dyn StreamTail>;
        let view = Arc::new(AtRestHome { head: home_head, tail }) as Arc<dyn HomeView>;
        let heads = DatabaseHeads::new(Arc::clone(&sharded.own), view, memory, buffers);
        let (home, log, own, unpublished) = (Arc::clone(&sharded.home), Arc::clone(&sharded.log), Arc::clone(&sharded.own), sharded.limits.unpublished_bytes);
        let home_writer = sharded.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        home_writer.supply_staging(sharded.staging.clone());
        let merged = merge_remote(&home, log.as_ref(), home_writer, own.as_ref(), &heads, shard, database, unpublished, Some(&sharded.flush)).await?;
        sharded.roots.remove(&shard);
        sharded.born.remove(&shard);
        sharded.gates().remove(&shard);
        sharded.trimmed.remove(&shard);
        sharded.publish().await?;
        Ok(merged.handoff.place)
    }

    async fn fail_over_shard(&mut self, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
        self.sharded_or_refuse()?.fail_over(shard, nodes, failed).await
    }

    async fn shard_fork_birth(&mut self, child: uuid::Uuid, from: ForkFrom) -> Result<ComposedChild> {
        let buffers = self.buffers();
        let limits = self.catalogs().fold_meta_limits;
        let composed = self.sharded_or_refuse()?.fork_birth(child, from, &buffers, limits).await?;
        let epoch = self.authority()?;
        self.publish_home_checkpoint(epoch).await?;
        Ok(composed)
    }

    async fn shard_fork_point(&mut self, from: ForkFrom) -> Result<ShardedPoint> {
        let buffers = self.buffers();
        let point = self.sharded_or_refuse()?.fork_point(from, &buffers).await?;
        let epoch = self.authority()?;
        self.publish_home_checkpoint(epoch).await?;
        Ok(point)
    }

    async fn shard_pin_fork(&mut self, pinned: rtdb_history::lineage::ForkPinned) -> Result<()> {
        let store = Arc::clone(self.unit_store());
        let now = self.commit_time().await?.0;
        self.sharded_or_refuse()?.pin_fork(store.as_ref(), now, pinned).await
    }

    async fn shard_listed_cut(&self, from: ForkFrom) -> Result<rtdb_value::coord::TimedCut> {
        let home = self.state().transactions.head().clone();
        crate::multi::fork::listed_cut(&home, self.options().database, from, &self.buffers()).await
    }

    async fn shard_compose_listed(&mut self, child: uuid::Uuid, from: ForkFrom, root: (u64, [u8; 32])) -> Result<ComposedChild> {
        let home = self.state().transactions.head().clone();
        let limits = self.catalogs().fold_meta_limits;
        crate::multi::fork::compose_listed(&home, self.options().database, child, from, root, &self.buffers(), limits).await
    }

    async fn restore_shards(&mut self, time: rtdb_value::timestamp::Timestamp, keep_undone: Option<String>) -> Result<rtdb_writer::Restored> {
        let context = restore_context(self).await?;
        let restored = self.sharded_or_refuse()?.restore_to_time(context, time, keep_undone).await?;
        publish_marker(self, &restored).await?;
        Ok(restored.restored)
    }

    async fn declare_owners_lost(&mut self, losses: Vec<OwnerLoss>) -> Result<RestoredShards> {
        let context = restore_context(self).await?;
        let mut restored = self.sharded_or_refuse()?.lose_owners(context, losses, None).await?;
        publish_marker(self, &restored).await?;
        self.sharded_or_refuse()?.certify_restore(&mut restored).await?;
        Ok(restored)
    }

    async fn restore_shards_to(&mut self, version: Version) -> Result<RestoredShards> {
        let context = restore_context(self).await?;
        let mut restored = self.sharded_or_refuse()?.restore_to_version(context, version).await?;
        publish_marker(self, &restored).await?;
        self.sharded_or_refuse()?.certify_restore(&mut restored).await?;
        Ok(restored)
    }

    async fn apply_placement_policy(&mut self) -> Result<Option<Handoff>> {
        self.sharded_or_refuse()?.apply_placement_policy().await
    }

    async fn merge_shards_for_park(&mut self) -> Result<()> {
        let writer_epoch = self.seated_authority().ok_or_else(rtdb_log::no_writer)?;
        // Once the runtime is dropped, the single writer cannot resolve an owed shard erasure.
        self.erasure_work().refresh_ledgers_now().await?;
        self.resolve_family_before_flush().await?;

        let staging = self.staging_ground().ok();
        let sharded = self.sharded_or_refuse()?;
        sharded.staging = staging;
        let remote: Vec<ShardId> = sharded.placement().own_streams()
            .map(|(shard, _)| shard)
            .filter(|&shard| sharded.seated_elsewhere(shard))
            .collect();
        for shard in remote {
            self.merge_shard_remote(shard).await?;
        }
        self.sharded_or_refuse()?.merge_for_park().await?;
        drop(self.take_plane());
        self.refresh().await?;
        self.writes().install_writer(writer_epoch)
    }
}

/// Whether the own log of a shard is due a trim below `root` (SHARD-v1 §8 "Trim, stage 2"), the one floor computation home's
/// trim of the shards it runs ([`Sharded::trim_own`]) and a seated node's trim of its shard ([`crate::multi::remote::seated`], SHARD-v2 R1)
/// both take. A reader pinned on the shard (SHARD-v2 ix-interface 2) holds its log; a root at or below the shard's `Stream`
/// (`since`) names a position of home's log and covers none of its own; a root no newer than the last trim trims nothing.
///
/// The X9 bound (SHARD-v2 §4): the shard coordinates `Xact(v)`, at `v + 1` of its own stream, for each `v` at or above
/// `open`, the oldest transaction whose participants' copies are not all durable ([`crate::multi::trim::local_xact_floor`]). A participant
/// that crashes before its copy lands, and a successor reading the coordinator's stream through its installed end (X6),
/// find the decision there, so no trim drops a segment holding it: a root whose `frontier` reaches `open + 1` waits until
/// the transaction closes, and the next root of roots tries again.
pub(crate) fn trim_due(root: &ShardRoot, since: Version, trimmed: Option<Lsn>, pinned: bool, open: Option<Version>) -> bool {
    !pinned && root.frontier > since && root.through.0 > 0 && trimmed.is_none_or(|through| through < root.through)
        && open.is_none_or(|v| root.frontier <= v)
}

/// Whether a trim of an owner's own log below `root` leaves every frame an admitted named history hold the owner keeps reads (R76):
/// `named` is the lowest cursor such a hold keeps ([`ShardWriter::named_floor`]), and the trim drops the frames through the root's
/// `frontier`, so it waits while the frontier lies above it. A hold is the owner's own durable floor, read from its own head: it binds a
/// seated owner as it binds one home's process runs, past any read lease's 600 s, until the owner takes its release.
pub(crate) fn clears_named_floor(root: &ShardRoot, named: Option<Version>) -> bool {
    named.is_none_or(|floor| root.frontier <= floor)
}
