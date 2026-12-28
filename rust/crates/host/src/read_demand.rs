//! The read demand a pool scales its followers on.
//!
//! Every client read a pool node routes reaches [`PoolAdapter::reader`](crate::process) once, after
//! [`ReadConsistency::of`](rtdb_history::attachment::read_bound::ReadConsistency::of) has decided it is bounded and minted its
//! [`ReplicaRead`](rtdb_history::attachment::read_bound::ReplicaRead). There, before the node chooses between its pool's follower and its own followed replica, it counts
//! the read ([`PoolReadDemand::place`]), so a read relayed to a follower and one served here count alike.
//! A head read is counted once at the node that certifies it ([`PoolReadDemand::place_certified`]).
//! Both contribute to pool demand, and a certified read also widens its database's own follower placement.
//!
//! Each node publishes the count as the pool's shared series [`POOL_BOUNDED_READS`], tagged with its cell and pool only,
//! so the metric store sums the pool's nodes' points into the pool's demand. Nodes always run, so the series exists
//! while the pool has no follower, and the follower service scales from zero on it (`rtdb-pool`).

#[path = "read_demand_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_demand_step;

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};
use std::sync::atomic::{AtomicU64, Ordering};

use rtdb_adapter_services::data::adapter::FollowerFanout;
use rtdb_cell_registers::records::{DatabaseLoadCounts, ReadPlacementLoad};
use bijection_effects::Tick;
use rtdb_effects::recent_counts::RecentCounts;
use rtdb_grpc::origin::RequestOrigin;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::Result;
use rtdb_storage_encoding::coord::DatabaseId;

/// The series a pool's nodes publish its read demand as: a counter of the bounded reads they route, published per
/// metric step (CloudWatch `rtdb.pool.bounded_reads.count`, unit Count) and tagged `cell` and `pool` only.
pub(crate) const POOL_BOUNDED_READS: &str = "rtdb.pool.bounded_reads";

/// Where a node may serve a bounded read, once [`PoolReadDemand::place`] has counted it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadPlace {
    /// A client's read: on the follower its pool places the database's reads on, or here when none accepts it.
    Pool,
    /// A read a pool member relayed: here, on this node's followed replica.
    Here,
}

/// Passive Object: the bounded reads this node routed for its clients, the read demand its pool's follower service
/// scales on. The counts are advice, so their locks go on after a panic.
#[derive(Debug)]
pub(crate) struct PoolReadDemand {
    total: AtomicU64,
    started: Tick,
    reads_per_minute: u64,
    tracked_databases: usize,
    certified: Mutex<BTreeMap<DatabaseId, ReadMinute>>,
    placement: Mutex<RecentCounts<DatabaseId>>,
}

#[derive(Debug)]
struct ReadMinute {
    minute: u64,
    count: u64,
    previous: u64,
    ticket: u64,
}

impl ReadMinute {
    fn starting(minute: u64) -> Self { Self { minute, count: 0, previous: 0, ticket: 0 } }

    /// Counts one read in `minute`, and says its ticket.
    fn record(&mut self, minute: u64) -> u64 {
        let (minute, previous, count) = read_demand_step::roll((self.minute, self.previous, self.count), minute);
        let ticket = self.ticket;
        *self = Self {
            minute, previous, count: read_demand_step::counted(count), ticket: read_demand_step::next_ticket(ticket),
        };
        ticket
    }

    /// The followers that the busier one of its two minutes asks for.
    fn width(&self, reads_per_minute: u64) -> NonZeroU32 {
        let reads = read_demand_step::busier(self.count, self.previous);
        NonZeroU32::new(read_demand_step::follower_width(reads, reads_per_minute)).unwrap_or(NonZeroU32::MIN)
    }
}

/// Forgets the database whose last certified read is the oldest.
fn forget_oldest(databases: &mut BTreeMap<DatabaseId, ReadMinute>) {
    if let Some(oldest) = databases.iter().min_by_key(|(_, reads)| reads.minute).map(|(&id, _)| id) {
        databases.remove(&oldest);
    }
}

impl PoolReadDemand {
    pub(crate) fn new(started: Tick, target: NonZeroU32, tracked_databases: usize) -> Self {
        Self {
            total: AtomicU64::default(), started, reads_per_minute: read_demand_step::minute_target(target.get()),
            tracked_databases: read_demand_step::tracked(tracked_databases), certified: Mutex::default(),
            placement: Mutex::default(),
        }
    }

    /// Counts `read` if a client sent it to this node, and says where it may be served.
    pub(crate) fn place(&self, origin: &RequestOrigin, database: DatabaseId, now: Tick) -> ReadPlace {
        if !read_demand_step::counts_here(origin.relayed) {
            return ReadPlace::Here;
        }
        self.count(database, now);
        ReadPlace::Pool
    }

    /// Counts a head read once at its certifying writer, including when its pool has no follower yet.
    /// The current and previous minute keep the width stable across the reporting boundary.
    pub(crate) fn place_certified(&self, database: DatabaseId, now: Tick) -> FollowerFanout {
        self.count(database, now);
        let minute = read_demand_step::minute_of(now.saturating_duration_since(self.started).as_secs());
        let mut databases = self.certified.lock().unwrap_or_else(PoisonError::into_inner);
        if read_demand_step::needs_room(databases.len(), self.tracked_databases, databases.contains_key(&database)) {
            forget_oldest(&mut databases);
        }
        let reads = databases.entry(database).or_insert(ReadMinute::starting(minute));
        let ticket = reads.record(minute);
        FollowerFanout { width: reads.width(self.reads_per_minute), ticket }
    }

    fn count(&self, database: DatabaseId, now: Tick) {
        self.total.fetch_add(1, Ordering::Relaxed);
        let second = now.saturating_duration_since(self.started).as_secs();
        self.placement.lock().unwrap_or_else(PoisonError::into_inner).record(second, database, 1);
    }

    pub(crate) fn placement(&self, now: Tick) -> ReadPlacementLoad {
        let second = now.saturating_duration_since(self.started).as_secs();
        let observed = self.placement.lock().unwrap_or_else(PoisonError::into_inner).observe(second);
        ReadPlacementLoad {
            reads: DatabaseLoadCounts {
                total: observed.total,
                heaviest: observed.heaviest.into_iter().map(|(db, count)| (Db(uuid::Uuid::from_bytes(db.0)), count)).collect(),
            },
            follower_target_per_minute: self.reads_per_minute,
        }
    }

    fn total(&self) -> u64 { self.total.load(Ordering::Relaxed) }
}

/// Publishes `demand` as [`POOL_BOUNDED_READS`] of `cell` and `pool`: a series every node of the pool shares, so it
/// carries no node id.
pub(crate) fn register_pool_read_demand(
    registry: &rtdb_telemetry::metrics::Registry, cell: &Cell, pool: &Pool, demand: Arc<PoolReadDemand>,
) -> Result<rtdb_observe::registry::MetricRegistration> {
    registry.register_observed_counters(
        vec![rtdb_observe::registry::ObservedSeries {
            name: POOL_BOUNDED_READS,
            tags: BTreeMap::from([("cell".into(), cell.as_str().to_owned()), ("pool".into(), pool.as_str().to_owned())]),
        }],
        Arc::new(move || vec![demand.total()]),
        rtdb_observe::registry::MetricScope::Shared,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::attachment::read_bound::ReadConsistency;
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    fn origin(relayed: bool) -> RequestOrigin {
        RequestOrigin { relayed, ..RequestOrigin::default() }
    }

    fn published(registry: &rtdb_telemetry::metrics::Registry) -> Vec<(BTreeMap<String, String>, f64)> {
        registry.metrics().unwrap().rows().iter().filter_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == POOL_BOUNDED_READS => Some((tags.clone(), *count)),
            _ => None,
        }).collect()
    }

    #[test]
    fn a_node_counts_caller_bounded_reads_once_at_ingress() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(13),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let registry = rtdb_telemetry::metrics::Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let demand = Arc::new(PoolReadDemand::new(det.effects().monotonic().now(), NonZeroU32::new(200).unwrap(), 10));
        let _registration = register_pool_read_demand(&registry, &Cell::new("cell-a"), &Pool::new("app"), Arc::clone(&demand)).unwrap();

        let shapes = [(None, None, Some(7)), (None, Some(5), None), (None, None, None), (Some(3), None, Some(7)), (Some(3), Some(5), None)];
        let reads: Vec<_> = shapes.into_iter().filter_map(|(epoch, at, min_cut)| match ReadConsistency::of(epoch, at, min_cut) {
            ReadConsistency::Bounded(read) => Some(read),
            ReadConsistency::Linearizable => None,
        }).collect();
        assert_eq!(reads.len(), 2, "only a read naming its own cut and no writer epoch is bounded");

        // The first client read goes on to a follower, the second is served here: the count precedes that choice.
        let now = det.effects().monotonic().now();
        let (to_follower, served_here) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
        assert_eq!(demand.place(&origin(false), to_follower, now), ReadPlace::Pool);
        assert_eq!(demand.place(&origin(false), served_here, now), ReadPlace::Pool);
        assert_eq!(demand.place(&origin(true), to_follower, now), ReadPlace::Here, "a member-relayed read is served here");
        assert_eq!(demand.placement(now).reads.heaviest, [(Db(uuid::Uuid::from_bytes(to_follower.0)), 1), (Db(uuid::Uuid::from_bytes(served_here.0)), 1)]);

        let expected = BTreeMap::from([("cell".to_owned(), "cell-a".to_owned()), ("pool".to_owned(), "app".to_owned())]);
        assert_eq!(published(&registry), vec![(expected, 2.0)], "two caller-bounded reads at ingress");
    }

    #[test]
    fn certified_demand_grows_and_shrinks_one_databases_follower_set_and_counts_once() {
        let start = Tick::from_std(std::time::Instant::now());
        let demand = PoolReadDemand::new(start, NonZeroU32::MIN, 2);
        let hot = DatabaseId([1; 16]);
        let cold = DatabaseId([2; 16]);
        for ticket in 0..60 {
            let fanout = demand.place_certified(hot, start);
            assert_eq!((fanout.width.get(), fanout.ticket), (1, ticket));
        }
        assert_eq!(demand.place_certified(hot, start).width.get(), 2);
        assert_eq!(demand.place_certified(cold, start).width.get(), 1);
        assert_eq!(demand.place_certified(hot, start + std::time::Duration::from_secs(60)).width.get(), 2);
        assert_eq!(demand.place_certified(hot, start + std::time::Duration::from_secs(180)).width.get(), 1);
        assert_eq!(demand.total(), 64);
    }
}
