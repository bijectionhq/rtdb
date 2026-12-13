//! The node's seated shards (SHARD-v2 R4): a node that placement seats for shard `S` of a database whose home runs elsewhere
//! runs `S`'s writer over `S`'s own Logkeeper database, reaching home through the peer front.
//!
//! Seating is level-triggered. Home's placement, written under the seat fence, is the durable truth, and [`NodeShards`] is
//! the one reconciler per node: each pass reads the placement of the databases the node may be seated for through
//! [`SeatSource`] and brings the writers it runs to what placement assigns it ([`rtdb_shard::ShardNode::reconcile`]).
//! The private route view supplies candidate databases on start and wakes the pass when the level changes.
//! Home's applied placement also wakes a pass if an intent arrived before its placement.
//! Writer exit and nudges also wake reconciliation. Only failed observations or obligations retry on a deadline.
//! Claimed after-erase dues reach the specific seated writer through the peer front.

use rtdb_shard::CapturedPlacement as _;
use rtdb_shard::PlacementView;
use std::{collections::BTreeSet, sync::{Arc, Mutex}, time::Duration};

use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_fold_persisted::{head::HeadState, history::PlacedRange};
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_value::id::Place;
use rtdb_value::{coord::DatabaseId, error::Result};
use rtdb_writer::DatabaseOpener;
use rtdb_shard::{SeatCandidate, SeatCandidates, SeatIntents, Assigned, HomeSide, HomeView, ReadTail, RunningShard, SeatedHost, ShardDatabases, ShardNode, StreamTail, assigned, start_seated};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_effects::WallClock;

use crate::membership::Membership;
use crate::pool_reads::{FollowerHome, HomeRoute, ensure_home_port, open_adapter_reader};
use crate::followers::Followers;
use crate::head_access::{SeatSnapshot, SeatView};
use crate::records::{ControlRecords, SeatHint};
use crate::routing::seats::{ForwardedSeat, SeatReply};

pub mod forwarded;

/// Retry delay for an unfinished placement reconciliation.
const PLACEMENT_RETRY: Duration = Duration::from_secs(5);

struct SeatObservation {
    placement: PlacementView,
    changed: BoxFuture<'static, ()>,
}

/// Where a node reads the placement of a database it may be seated for.
#[async_trait::async_trait]
trait SeatSource: Send + Sync {
    /// The current local level and a wake for the next private journal change.
    fn seat_hints_for_node(&self) -> watch::Receiver<SeatSnapshot>;
    /// Home's followed placement and an armed wake for a later placement.
    async fn observe_placement(&self, database: Uuid) -> Result<SeatObservation>;
    async fn compact(&self, hint: &SeatHint, placement: &PlacementView) -> Result<()>;
    fn receives(&self, hint: &SeatHint) -> bool;
}

/// The one reconciler of the shards seated on a node.
pub struct NodeShards {
    node: String,
    shards: ShardNode,
    source: Arc<dyn SeatSource>,
    /// Nudged and reconciled databases, retained until placement assigns this node no writer and no writer remains here.
    roll: Mutex<BTreeSet<Uuid>>,
    nudged: Notify,
}

impl NodeShards {
    pub fn new(node: String, host: Arc<dyn SeatedHost>, source: Arc<SeatedFollowers>) -> Arc<Self> {
        Self::with_source(node, host, source)
    }

    fn with_source(node: String, host: Arc<dyn SeatedHost>, source: Arc<dyn SeatSource>) -> Arc<Self> {
        Arc::new(Self { shards: ShardNode::new(node.clone(), host), node, source, roll: Mutex::new(BTreeSet::new()), nudged: Notify::new() })
    }

    /// Asks for a pass over `database` now. The private journal makes a nudge optional.
    pub fn nudge(&self, database: Uuid) {
        self.roll.lock().unwrap_or_else(|error| error.into_inner()).insert(database);
        self.nudged.notify_one();
    }

    async fn pass(
        &self, hints: &SeatSnapshot, only: Option<&BTreeSet<Uuid>>,
    ) -> (FuturesUnordered<BoxFuture<'static, ()>>, BTreeSet<Uuid>) {
        let candidates;
        let databases = if let Some(retry) = only {
            retry
        } else {
            let roll = self.roll.lock().unwrap_or_else(|error| error.into_inner());
            candidates = roll.iter().copied().chain(hints.values().flat_map(|pool| pool.iter())
                .filter(|(_, intents)| intents.iter().any(|hint| hint.node.as_str() == self.node && self.source.receives(hint)))
                .map(|(db, _)| db.0)).collect();
            &candidates
        };
        let wakes = FuturesUnordered::new();
        let mut retry = BTreeSet::new();
        for &database in databases {
            let SeatObservation { placement, changed } = match self.source.observe_placement(database).await {
                Ok(observed) => observed,
                Err(error) => {
                    tracing::debug!(code = %error.code, %database, "A seated shard's placement is not readable yet");
                    retry.insert(database);
                    continue;
                }
            };
            let mut corroborated = false;
            for pool in hints.values() {
                let Some(seats) = pool.get(&Db(database)) else { continue };
                for hint in seats.iter().filter(|hint| hint.node.as_str() == self.node && self.source.receives(hint)) {
                    corroborated |= hint.matches_placement(&placement);
                    if let Err(error) = self.source.compact(hint, &placement).await {
                        tracing::warn!(code = %error.code, %database, "Could not compact a superseded shard seat hint");
                        retry.insert(database);
                    }
                }
            }
            let tracked = self.roll.lock().unwrap_or_else(|error| error.into_inner()).contains(&database);
            if corroborated || tracked {
                let has_seat = !assigned(&placement, &self.node).is_empty();
                if has_seat {
                    self.roll.lock().unwrap_or_else(|error| error.into_inner()).insert(database);
                }
                if let Err(error) = self.shards.reconcile(database, &placement).await {
                    tracing::warn!(code = %error.code, %database, "A seated shard did not reconcile");
                    retry.insert(database);
                } else if !has_seat {
                    self.roll.lock().unwrap_or_else(|error| error.into_inner()).remove(&database);
                }
            }
            if !retry.contains(&database) {
                if let Some(ended) = self.shards.watch_end(database).await {
                    wakes.push(ended);
                }
                wakes.push(changed);
            }
        }
        (wakes, retry)
    }

    /// Reconciles at startup and on evidence of change, retrying only unfinished reconciliations.
    pub async fn run(&self, monotonic: Arc<dyn rtdb_effects::Monotonic>, cancellation: CancellationToken) {
        let mut hints = self.source.seat_hints_for_node();
        loop {
            let observed = Arc::clone(&hints.borrow_and_update());
            let (mut wakes, mut retry) = self.pass(&observed, None).await;
            loop {
                tokio::select! {
                    biased;
                    () = cancellation.cancelled() => return,
                    result = hints.changed() => {
                        if result.is_err() { return; }
                        break;
                    }
                    _ = wakes.next(), if !wakes.is_empty() => break,
                    () = self.nudged.notified() => break,
                    () = async { monotonic.sleep(PLACEMENT_RETRY).await }, if !retry.is_empty() => {
                        let (changed, failed) = self.pass(&observed, Some(&retry)).await;
                        wakes.extend(changed);
                        retry = failed;
                    }
                }
            }
        }
    }

    /// Admits a request a node forwarded by seat hint (SHARD-v2 R4), before any shard writer or read sees it: the seated node
    /// checks that this node runs the hinted shard at the hinted seat epoch and that home's placement, as it follows it,
    /// still gives the first cell of `place` (the request's anchor, [`Place::anchor_cell`]) to that shard at that epoch and seats it here. Anything else is answered
    /// [`SeatReply::Moved`] with the placement the sender needs for its one redirect, which this node never follows itself.
    /// The same check fronts the shard's writes and its reads.
    pub async fn admit_forwarded(&self, database: Uuid, seat: ForwardedSeat, place: Place) -> Result<SeatReply<()>> {
        let SeatObservation { placement, .. } = self.source.observe_placement(database).await?;
        let running = self.shards.running(database).await.get(&seat.shard) == Some(&seat.seat_epoch);
        Ok(match seat.check_placement(&NodeId::new(self.node.as_str()), place.anchor_cell(), &placement) {
            SeatReply::Answered(()) if running => SeatReply::Answered(()),
            SeatReply::Answered(()) => SeatReply::Moved { placement: Box::new(placement) },
            moved => moved,
        })
    }

    /// The shards this node runs for `database`, with the epoch each holds.
    pub async fn running(&self, database: Uuid) -> std::collections::BTreeMap<ShardId, u64> { self.shards.running(database).await }
}

/// A pool's private seat journal as a writer's topology acts append their intents to it (SHARD-v2 R4).
pub struct PoolSeatIntents {
    records: ControlRecords,
    cell: Cell,
    pool: Pool,
}

impl PoolSeatIntents {
    pub fn new(records: ControlRecords, cell: Cell, pool: Pool) -> Arc<Self> { Arc::new(Self { records, cell, pool }) }
}

#[async_trait::async_trait]
impl SeatIntents for PoolSeatIntents {
    async fn split_receiver(&self, database: Uuid, shard: ShardId) -> Result<Option<SeatCandidate>> {
        Ok(self.records.seat_routes().seat_intent(&self.pool, Db(database), shard, 1).await?.map(|hint| SeatCandidate {
            pool: hint.destination.unwrap_or_else(|| self.pool.clone()), node: hint.node.to_string(),
        }))
    }

    async fn record(&self, database: Uuid, shard: ShardId, places: Vec<PlacedRange>, node: &str, seat_epoch: u64, pool: Option<&Pool>) -> Result<()> {
        let destination = pool.filter(|pool| *pool != &self.pool).cloned();
        let hint = SeatHint { database: Db(database), shard, places, node: NodeId::new(node), seat_epoch, destination };
        let routes = self.records.seat_routes();
        let mirror = if let Some(destination) = &hint.destination {
            if !self.records.same_shard_scope(&self.pool, destination).await? {
                return Err(rtdb_value::error::Anomaly::from_code(rtdb_log::errors::LOG_SCOPE,
                    "The receiving seat lies outside the source class or storage domain"));
            }
            self.records.require_open_route_pool(&self.cell, destination).await?;
            let domain = self.records.pool_domain(&self.pool).await?.ok_or_else(||
                rtdb_value::error::Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "A remote seat requires a recorded storage domain"))?;
            Some((domain, destination))
        } else {
            None
        };
        routes.record_seat_hint(&self.pool, &hint).await?;
        if let Some((domain, destination)) = mirror {
            routes.mirror_seat_hint(&domain, destination, &hint).await?;
        }
        Ok(())
    }
}

/// The pool's live data-plane nodes as seat failover's candidates (SHARD-v2 §7): the node's followed [`Membership`] view of its
/// pool, read at each round through [`PoolView::seat_candidates`]. A pool whose view is not loaded yet has no candidate, and
/// no failover happens until it does.
pub struct PoolSeatCandidates {
    membership: Arc<Membership>,
    records: ControlRecords,
    cell: Cell,
    pool: Pool,
    wall: Arc<dyn WallClock>,
}

impl PoolSeatCandidates {
    pub fn new(membership: Arc<Membership>, records: ControlRecords, cell: Cell, pool: Pool, wall: Arc<dyn WallClock>) -> Arc<Self> {
        Arc::new(Self { membership, records, cell, pool, wall })
    }

    async fn open_receivers(&self, pools: Vec<Pool>) -> Result<Vec<SeatCandidate>> {
        let domain = self.records.pool_domain(&self.pool).await?;
        let class = self.records.pool_class(&self.pool).await?;
        let now = crate::wall_millis(self.wall.as_ref());
        let mut candidates = Vec::new();
        for pool in pools {
            if pool != self.pool {
                let (Some(domain), Some(class)) = (&domain, &class) else { continue };
                if self.records.pool_domain(&pool).await?.as_ref() != Some(domain)
                    || self.records.pool_class(&pool).await?.as_ref() != Some(class)
                {
                    continue;
                }
            }
            match self.records.require_open_route_pool(&self.cell, &pool).await {
                Ok(()) => {}
                Err(error) if error.code == crate::errors::POOL_CLOSED => continue,
                Err(error) => return Err(error),
            }
            if let Some(view) = Membership::published(&self.records, &pool).await? {
                candidates.extend(view.seat_candidates(now).into_iter()
                    .map(|node| SeatCandidate { pool: pool.clone(), node: node.to_string() }));
            }
        }
        Ok(candidates)
    }
}

#[async_trait::async_trait]
impl SeatCandidates for PoolSeatCandidates {
    fn live(&self) -> Vec<String> {
        let Some(view) = self.membership.pool(&self.pool) else { return Vec::new() };
        view.seat_candidates(crate::wall_millis(self.wall.as_ref())).iter().map(|node| node.as_str().to_owned()).collect()
    }

    fn source_pool(&self) -> Pool { self.pool.clone() }

    async fn split_receivers(&self) -> Result<Vec<SeatCandidate>> {
        let mut pools: BTreeSet<_> = self.records.membership_pools().await?.into_iter().collect();
        pools.insert(self.pool.clone());
        let mut candidates = self.open_receivers(pools.into_iter().collect()).await?;
        let mut seen = BTreeSet::new();
        let mut ambiguous = BTreeSet::new();
        for candidate in &candidates {
            if !seen.insert(candidate.node.clone()) {
                ambiguous.insert(candidate.node.clone());
            }
        }
        candidates.retain(|candidate| !ambiguous.contains(&candidate.node));
        Ok(candidates)
    }
}

/// The dial of a shard writer's node to the home of a database: re-resolved at each dial, since home moves.
pub trait HomeDial: Send + Sync {
    /// The home of `database` as `shard`'s writer reaches it, behind the resending that makes a lost call safe to repeat.
    fn home_of(&self, database: Uuid, shard: ShardId) -> Arc<dyn HomeSide>;
}

/// Home's followed head and its log, as a node that runs a shard of it reads them.
struct FollowedHome {
    handle: Arc<rtdb_database::DatabaseHandle>,
    tail: Arc<dyn StreamTail>,
}

#[async_trait::async_trait]
impl HomeView for FollowedHome {
    async fn view(&self) -> Result<(HeadState, Arc<dyn StreamTail>)> {
        Ok((self.handle.current_head().await?.state().clone(), Arc::clone(&self.tail)))
    }
}

/// The node's followed copies of the databases it is seated for, which [`SeatSource`] and [`NodeSeatedHost`] read home's head
/// from.
pub struct SeatedFollowers {
    pool: Pool,
    route: Arc<HomeRoute>,
    opener: DatabaseOpener,
    followers: Followers,
    records: ControlRecords,
    seats: SeatView,
    /// How these followed handles reach home: the node dials it as a pool member naming no shard, which home serves the follower
    /// calls alone (SHARD-v2 ix-interface 2).
    home: Option<Arc<dyn FollowerHome>>,
}

impl SeatedFollowers {
    pub fn new(
        pool: Pool, route: Arc<HomeRoute>, opener: DatabaseOpener, records: ControlRecords, seats: SeatView, home: Option<Arc<dyn FollowerHome>>,
    ) -> Arc<Self> {
        Arc::new(Self { pool, route, opener, records, seats, home, followers: Followers::new(64) })
    }

    pub fn home_route(&self) -> &Arc<HomeRoute> { &self.route }

    async fn followed(&self, database: Uuid) -> Result<Arc<rtdb_database::DatabaseHandle>> {
        let db_id = DatabaseId::from_uuid(database);
        let handle = self.followers.follow(db_id, || async {
            let (pool, logs) = self.route.address_of(db_id).await?;
            open_adapter_reader(&pool, &logs, &self.opener, db_id, self.home.as_ref()).await
        }).await?;
        // A handle opened before the database was sharded gains its port to home here, without being reopened.
        handle.ensure_follower_runtime()?;
        ensure_home_port(&handle, db_id, self.home.as_ref());
        Ok(handle)
    }
}

#[async_trait::async_trait]
impl SeatSource for SeatedFollowers {
    fn receives(&self, hint: &SeatHint) -> bool {
        hint.destination.as_ref().is_none_or(|pool| pool == &self.pool)
    }

    fn seat_hints_for_node(&self) -> watch::Receiver<SeatSnapshot> { self.seats.subscribe() }

    async fn observe_placement(&self, database: Uuid) -> Result<SeatObservation> {
        let home = self.followed(database).await?;
        let mut applied = home.watch_applied().await;
        let placement = home.current_head().await?.placement_view().clone();
        let baseline = placement.version();
        let changed = Box::pin(async move {
            while applied.local_changed().await.is_ok() {
                match home.current_head().await {
                    Ok(head) if head.placement_view().version() == baseline => continue,
                    _ => return,
                }
            }
        });
        Ok(SeatObservation { placement, changed })
    }

    async fn compact(&self, hint: &SeatHint, placement: &PlacementView) -> Result<()> {
        let routes = self.records.seat_routes();
        if hint.destination.is_some() && let Some(domain) = self.records.pool_domain(&self.pool).await? {
            routes.compact_domain_seat_hint(&domain, &self.pool, hint, placement).await?;
        }
        routes.compact_seat_hint(&self.pool, hint, placement).await
    }
}

/// The node-level acts of a seated shard, over the node's opener (SHARD-v2 R4).
pub struct NodeSeatedHost {
    followers: Arc<SeatedFollowers>,
    dial: Arc<dyn HomeDial>,
}

impl NodeSeatedHost {
    pub fn new(followers: Arc<SeatedFollowers>, dial: Arc<dyn HomeDial>) -> Self { Self { followers, dial } }
}

#[async_trait::async_trait]
impl SeatedHost for NodeSeatedHost {
    async fn start(&self, database: Uuid, shard: ShardId, seat: Assigned) -> Result<RunningShard> {
        let opener = &self.followers.opener;
        let factory = rtdb_shard::seated_factory(opener, database).await?;
        let (_, logs) = self.followers.route.address_of(DatabaseId::from_uuid(database)).await?;
        let databases = rtdb_shard::shard_databases(opener, database, logs.database(database)).await?;
        let tail: Arc<dyn StreamTail> = Arc::new(ReadTail(databases.reader(database).await?));
        let view = FollowedHome { handle: self.followers.followed(database).await?, tail };
        let scope = Some(rtdb_shard::ScopeJobs {
            receipts: Arc::new(crate::due_runner::scope_ground::LedgerReceipts::for_issuer(opener.clone(), database)),
        });
        start_seated(&factory, self.dial.home_of(database, shard), databases as Arc<dyn ShardDatabases>, Arc::new(view), shard, seat, scope).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_fold_persisted::history::PlacedRange;
    use rtdb_store::register::NodeId;
    use rtdb_value::error::Anomaly;

    use super::*;

    #[tokio::test]
    async fn r88_split_candidates_include_open_same_domain_pools_and_exclude_other_pools() {
        use rtdb_effects::system::SystemEffects;
        use rtdb_store::register::Domain;
        use crate::{pool_envelope::PoolClass, records::{CensusCoverage, MemberRecord, MemberRole, MembershipSummaryRecord}};

        let registers = crate::registers::Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell");
        let source = Pool::new("source");
        let target = Pool::new("target");
        let foreign = Pool::new("foreign");
        let wrong_class = Pool::new("wrong-class");
        let draining = Pool::new("draining");
        let wall = Arc::new(SystemEffects::new());
        let now = crate::wall_millis(wall.as_ref());
        for (pool, domain, class) in [
            (&source, "d1", "class-a"), (&target, "d1", "class-a"), (&foreign, "d2", "class-a"),
            (&wrong_class, "d1", "class-b"), (&draining, "d1", "class-a"),
        ] {
            records.bind_pool_domain(pool, &Domain::new(domain)).await.unwrap();
            records.bind_pool_class(pool, &PoolClass::parse(class).unwrap()).await.unwrap();
            let member = MemberRecord {
                node: NodeId::new(format!("{pool}-node")), instance: Uuid::new_v4(), zone: "z".to_owned(),
                role: MemberRole::Node { writer_key: [1; 32], addr: "node:1000".to_owned(), cache: None, peer_cache: None,
                    schemas: Default::default(), draining: false },
                expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None,
            };
            records.write_membership_view(pool, 1, [member.advert()]).await.unwrap();
            records.put_membership_summary(pool, None, &MembershipSummaryRecord {
                version: 1, coverage: CensusCoverage::Enumerated(0), through: 1, checkpoint: 1, log_floor: 1, updated_at_millis: now,
                refresh_by_millis: now + 60_000, leases: vec![member.lease()],
            }).await.unwrap();
        }
        records.drain_route_pool(&cell, &draining).await.unwrap();
        let available = PoolSeatCandidates::new(Arc::new(Membership::default()), records, cell, source.clone(), wall);
        let actual: BTreeSet<_> = available.split_receivers().await.unwrap().into_iter()
            .map(|candidate| (candidate.pool, candidate.node)).collect();
        assert_eq!(actual, [(source, "source-node".to_owned()), (target, "target-node".to_owned())].into());
    }

    #[tokio::test]
    async fn r88_foreign_seat_intent_survives_before_the_place_and_is_discovered_in_the_receiving_pool() {
        use rtdb_store::register::Domain;
        use crate::pool_envelope::PoolClass;

        let registers = crate::registers::Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell");
        let source = Pool::new("source");
        let target = Pool::new("target");
        let domain = Domain::new("shared");
        let class = PoolClass::parse("class-a").unwrap();
        for pool in [&source, &target] {
            records.bind_pool_domain(pool, &domain).await.unwrap();
            records.bind_pool_class(pool, &class).await.unwrap();
        }
        let database = Uuid::from_u128(7);
        let shard = ShardId(1);
        let places = vec![PlacedRange::Prefixes { start: 5, end: None }];
        let intents = PoolSeatIntents::new(records.clone(), cell.clone(), source.clone());
        intents.record(database, shard, places.clone(), "other", 1, Some(&target)).await.unwrap();
        drop(intents);

        let restarted = PoolSeatIntents::new(records.clone(), cell, source.clone());
        let pending = restarted.split_receiver(database, shard).await.unwrap().unwrap();
        assert_eq!((pending.pool, pending.node), (target.clone(), "other".to_owned()));
        restarted.record(database, shard, places, "other", 1, Some(&target)).await.unwrap();
        let routes = records.seat_routes();
        let observed = routes.domain_seat_hints(&domain, &target).await.unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(routes.seat_destination(&source, Db(database), shard, 1, "other").await.unwrap(), Some(target));
        assert!(!observed[0].matches_placement(&PlacementView::default()));
    }

    /// A host that starts nothing: placement the tests hand out assigns this node no shard.
    struct Idle;

    #[async_trait::async_trait]
    impl SeatedHost for Idle {
        async fn start(&self, _database: Uuid, _shard: ShardId, _seat: Assigned) -> Result<RunningShard> {
            panic!("placement assigns this node no shard");
        }
    }

    /// Placement as a test sets it: readable, or not yet.
    struct Source {
        readable: Mutex<bool>,
        reads: AtomicUsize,
        map: Mutex<PlacementView>,
        hints: watch::Sender<SeatSnapshot>,
        placement: watch::Sender<()>,
    }

    #[async_trait::async_trait]
    impl SeatSource for Source {
        fn receives(&self, _hint: &SeatHint) -> bool { true }

        fn seat_hints_for_node(&self) -> watch::Receiver<SeatSnapshot> { self.hints.subscribe() }

        async fn observe_placement(&self, _database: Uuid) -> Result<SeatObservation> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if *self.readable.lock().unwrap() {
                let mut placement = self.placement.subscribe();
                Ok(SeatObservation { placement: self.map.lock().unwrap().clone(), changed: Box::pin(async move {
                    let _ = placement.changed().await;
                }) })
            } else {
                Err(Anomaly::from_code(crate::errors::PEER_CACHE, "not followed yet".to_owned()))
            }
        }

        async fn compact(&self, _hint: &SeatHint, _placement: &PlacementView) -> Result<()> { Ok(()) }
    }

    fn node(readable: bool) -> (Arc<NodeShards>, Arc<Source>) {
        let source = Arc::new(Source { readable: Mutex::new(readable), reads: AtomicUsize::new(0), map: Mutex::new(PlacementView::default()),
            hints: watch::channel(Arc::default()).0, placement: watch::channel(()).0 });
        (NodeShards::with_source("node-b".to_owned(), Arc::new(Idle), Arc::clone(&source) as Arc<dyn SeatSource>), source)
    }

    #[tokio::test]
    async fn a_pass_reads_only_the_databases_the_node_may_be_seated_for_and_n_equals_one_reads_none() {
        let (node, source) = node(true);
        let hints = Arc::default();
        node.pass(&hints, None).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 0, "a node nobody nudged reads no placement: nothing is seated");
        node.nudge(Uuid::from_u128(1));
        node.pass(&hints, None).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);
        node.pass(&hints, None).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 1, "placement assigns the node nothing there: the database leaves the roll");
    }

    #[tokio::test]
    async fn only_unreadable_placements_are_retried() {
        let (node, source) = node(false);
        let hints = Arc::default();
        let database = Uuid::from_u128(1);
        node.nudge(database);
        let (_, retry) = node.pass(&hints, None).await;
        assert_eq!(retry, BTreeSet::from([database]));
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);

        *source.readable.lock().unwrap() = true;
        let (_, retry) = node.pass(&hints, Some(&retry)).await;
        assert!(retry.is_empty());
        node.pass(&hints, Some(&retry)).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 2);
    }

    fn seat_hint(database: Db, node: &str, seat_epoch: u64) -> SeatHint {
        SeatHint { database, shard: ShardId(1), places: vec![PlacedRange::Prefixes { start: 5, end: None }], node: NodeId::new(node), seat_epoch, destination: None }
    }

    #[tokio::test]
    async fn a_hint_without_placement_is_ignored_and_never_joins_the_roll() {
        let (node, source) = node(true);
        let database = Db(Uuid::from_u128(1));
        let hints = Arc::new(BTreeMap::from([(Pool::new("one"), BTreeMap::from([(database, vec![seat_hint(database, "node-b", 1)])]))]));
        for _ in 0..2 {
            node.pass(&hints, None).await;
        }
        assert_eq!(source.reads.load(Ordering::SeqCst), 2, "each pass verifies the hint against placement");
        assert!(node.running(database.0).await.is_empty(), "no placement, so no writer starts (the idle host would panic)");
        assert!(node.roll.lock().unwrap().is_empty());
    }

    fn placed_on(node: &str, epoch: u64) -> PlacementView {
        use rtdb_format::log_record::shard::PlaceRange;
        rtdb_shard::record_fixtures::place_view(&PlacementView::default(), 1, ShardId(1), vec![
            PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: None },
        ], epoch, Some(node))
    }

    #[tokio::test]
    async fn a_request_forwarded_by_a_stale_hint_is_answered_moved_with_the_placement() {
        let (node, source) = node(true);
        let place = Place::At(9u32.to_be_bytes());
        *source.map.lock().unwrap() = placed_on("node-c", 2);
        let stale = ForwardedSeat { shard: ShardId(1), seat_epoch: 1 };
        let SeatReply::Moved { placement } = node.admit_forwarded(Uuid::from_u128(1), stale, place).await.unwrap() else {
            panic!("a seat that placement gave to another node and epoch answers Moved");
        };
        assert_eq!(placement.seat_of(ShardId(1)), Some("node-c"), "the redirect carries the placement that names the owner");
        assert_eq!(placement.epoch(ShardId(1)), Some(2));
    }

    #[tokio::test]
    async fn a_seat_placement_names_here_is_not_admitted_until_its_writer_runs_at_that_epoch() {
        let (node, source) = node(true);
        let place = Place::At(9u32.to_be_bytes());
        *source.map.lock().unwrap() = placed_on("node-b", 1);
        let current = ForwardedSeat { shard: ShardId(1), seat_epoch: 1 };
        assert!(matches!(node.admit_forwarded(Uuid::from_u128(1), current, place).await.unwrap(), SeatReply::Moved { .. }),
            "placement seats this node but no writer runs here yet");
        assert!(matches!(current.check_placement(&NodeId::new("node-b"), place.anchor_cell(), &placed_on("node-b", 1)), SeatReply::Answered(())));
    }

    struct SeatExtension(forwarded::SeatedRequests, [u8; 32]);

    #[async_trait::async_trait]
    impl crate::peer::ExtensionProtocol for SeatExtension {
        fn alpn(&self) -> &'static str { crate::peer::seat::ALPN }

        async fn serve(
            &self, own: &rtdb_identity::PoolAddress, peer: &rtdb_identity::Certified,
            mut stream: rtdb_net::NetStream, clock: &dyn rtdb_effects::Monotonic,
        ) -> Result<()> {
            assert!(crate::peer::seat::admits(own, peer));
            let request: crate::peer::seat::ForwardSeat = crate::peer::read_open(&mut stream, self.alpn(), clock).await?;
            assert!(matches!(&request.action, crate::peer::seat::SeatAction::Status { namespace, .. } if namespace == &self.1));
            self.0.serve(request, &mut stream).await
        }
    }

    struct PeerSeat([Arc<dyn crate::peer::ExtensionProtocol>; 1]);

    #[async_trait::async_trait]
    impl crate::peer::Handler for PeerSeat {
        fn extension_protocols(&self) -> &[Arc<dyn crate::peer::ExtensionProtocol>] { &self.0 }

        async fn handle(&self, _: rtdb_identity::Certified, _: crate::peer::Request, _: rtdb_net::NetStream) {
            panic!("expected the seat ALPN");
        }
    }

    #[tokio::test]
    async fn a_forwarded_hold_close_is_definitely_refused_before_owner_placement() {
        use crate::due::{HoldFenceClose, ScopeJobDue};
        use rtdb_value::error::{OutcomeEffect, Retry};

        let (node, source) = node(false);
        let clock = rtdb_effects::system::monotonic();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, clock.clone()));
        let seated = forwarded::SeatedRequests::new(node, buffers, budget, clock);
        let database = Db(Uuid::from_u128(1));
        let seat = ForwardedSeat { shard: ShardId(1), seat_epoch: 1 };
        let due = ScopeJobDue::HoldFenceClose(HoldFenceClose(database.0));

        let error = seated.run_scope_job(database, seat, due).await.unwrap_err();
        assert_eq!(error.code, crate::errors::DUE_KEY);
        assert_eq!(error.retry(), Retry::Never);
        assert_eq!(error.effect(), OutcomeEffect::NotApplied);
        assert_eq!(source.reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_anchored_peer_receipt_call_returns_moved_before_reaching_a_writer() {
        use crate::{peer::{Dialer, serve}, rank::Candidate, records::{MemberRecord, MemberRole}};
        use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
        use rtdb_net::{MemoryNetwork, NetAddress, Network};
        use rtdb_value::coord::DatabaseId;

        let (node, source) = node(true);
        *source.map.lock().unwrap() = placed_on("node-c", 2);
        let clock = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let within = Duration::from_secs(10);
        let authority = LocalAuthority::new(wall.clone(), within, UrnSubjectCodec::rtdb()).unwrap();
        let scope = PoolAddress::new("cell-a", "pool-a").unwrap();
        let subject = || NodeSubject::member(rtdb_value::names::NodeId::new(Uuid::new_v4()).unwrap(), scope.clone());
        let now = wall.now().to_system_time().unwrap();
        let receiver = NodeIdentity::obtain(&authority.caller(subject()), authority.trust(), now).await.unwrap();
        let sender = NodeIdentity::obtain(&authority.caller(subject()), authority.trust(), now).await.unwrap();
        let network = Arc::new(MemoryNetwork::new(clock.clone()));
        let bound = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let member = Candidate::of(MemberRecord {
            node: NodeId::new(receiver.node().to_string()), instance: Uuid::new_v4(), zone: "zone".into(),
            role: MemberRole::Node { writer_key: receiver.key().digest(), addr: bound.local_addr().to_string(),
                cache: None, peer_cache: None, schemas: Default::default(), draining: false },
            expires_at_millis: i64::MAX, utilization: 0.0, writer_append_capacity: None, placement_load: None,
        });
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, clock.clone()));
        let namespace = [3; 32];
        let seat = SeatExtension(forwarded::SeatedRequests::new(node, buffers, budget.clone(), clock.clone()), namespace);
        let handler = PeerSeat([Arc::new(seat)]);
        let cancel = CancellationToken::new();
        let server = tokio::spawn(serve(bound, clock, receiver, wall.clone(), Arc::new(handler), cancel.clone()));
        let request = rtdb_database::transaction::AnchoredRequest::Status { key: vec![1; 16], namespace };
        let dial = Dialer::new(network, sender, within, wall).unwrap();
        let reply = dial.forward_seat(&Pool::new(dial.identity().scope().pool()), &member, DatabaseId::from_log_number(1), ForwardedSeat { shard: ShardId(1), seat_epoch: 1 },
            Place::At(9u32.to_be_bytes()), &request, &budget, &rtdb_format::log_record::AlignedRecordFacts).await.unwrap();
        let SeatReply::Moved { placement } = reply else { panic!("no stale seat can answer a receipt"); };
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);
        assert_eq!(placement.seat_of(ShardId(1)), Some("node-c"));
        assert_eq!(placement.epoch(ShardId(1)), Some(2));
        cancel.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn the_seated_status_read_opens_only_the_forwarded_principals_anchor() {
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_tx::transact::{Cell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_value::{id::{EntityId, TableRef}, labels::DecisionVisibility, timestamp::Timestamp, value::Value};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let database = Uuid::from_u128(1);
        cell.create(database).await;
        let writer = cell.writer(database, 1).await;
        let place = Place::At(9u32.to_be_bytes());
        let key = vec![1; 16];
        let request = GuardedWrite {
            key: key.clone(), require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects {
                catalog: vec![],
                rows: vec![RowEffect::Put { table: TableRef::new("public", "seated_receipts"), if_absent: false,
                    rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: [("n".into(), Cell::Value(Value::I64(1)))].into() }],
                }],
            },
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None, anchor: place,
        };
        let namespace = [3; 32];
        let other = [4; 32];
        let empty = writer.transact(request.clone()).await.unwrap();
        let head = writer.applied_head().await.unwrap();
        for absent in [namespace, other] {
            let error = forwarded::read_anchored_status(head.clone(), place, &key, absent, &cell.buffers, &cell.memory).await.unwrap_err();
            assert_eq!(error.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);
        }
        let admitted = writer.transact_admitted(request, DecisionVisibility::unrestricted(), Some(namespace)).await.unwrap();
        assert_ne!(admitted.basis, empty.basis);
        let head = writer.applied_head().await.unwrap();
        let answer = forwarded::read_anchored_status(head.clone(), place, &key, namespace, &cell.buffers, &cell.memory).await.unwrap();
        assert!(answer.replayed);
        assert_eq!((answer.basis, answer.system_time), (admitted.basis, admitted.system_time));
        let error = forwarded::read_anchored_status(head, place, &key, other, &cell.buffers, &cell.memory).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx::errors::UNKNOWN_TRANSACTION);
    }

    #[tokio::test]
    async fn a_pool_view_hint_for_a_different_node_does_not_open_a_followed_head() {
        let (node, source) = node(true);
        let database = Db(Uuid::from_u128(1));
        let hints = Arc::new(BTreeMap::from([(Pool::new("one"),
            BTreeMap::from([(database, vec![seat_hint(database, "node-c", 1)])]))]));
        node.pass(&hints, None).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn restart_reads_a_preexisting_intent_and_waits_for_matching_placement() {
        let (node, source) = node(true);
        let database = Db(Uuid::from_u128(1));
        let hint = SeatHint { database, shard: ShardId(1), places: vec![PlacedRange::Prefixes { start: 5, end: None }],
            node: NodeId::new("node-b"), seat_epoch: 1, destination: None };
        source.hints.send_replace(Arc::new(BTreeMap::from([(Pool::new("one"), BTreeMap::from([(database, vec![hint])]))])));
        let hints = Arc::clone(&source.seat_hints_for_node().borrow());
        let (mut changed, retry) = node.pass(&hints, None).await;
        assert!(retry.is_empty());
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);
        assert!(node.running(database.0).await.is_empty());
        assert!(futures::poll!(changed.next()).is_pending());
        source.placement.send_replace(());
        assert_eq!(changed.next().await, Some(()));
        node.pass(&hints, None).await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 2);
    }
}
