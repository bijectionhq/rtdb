//! A pool's read demand (Bijection R13b): the bounded reads its nodes route, which its read followers scale on.
//!
//! Every client read a pool node routes reaches [`PoolAdapter::reader`](crate::process) once, after
//! [`ReadConsistency::of`](rtdb_cell::database_handle::ReadConsistency::of) has decided it is bounded and minted its
//! [`ReplicaRead`]. There, before the node chooses between its pool's follower and its own followed replica, it counts
//! the read ([`PoolReadDemand::place`]), so a read relayed to a follower and one served here count alike. A linearizable
//! read has no [`ReplicaRead`], goes to the writer, and never counts. A read a pool member relayed here was counted by
//! the node that relayed it, and is served here uncounted.
//!
//! Each node publishes the count as the pool's shared series [`POOL_BOUNDED_READS`], tagged with its cell and pool only,
//! so the metric store sums the pool's nodes' points into the pool's demand. Nodes always run, so the series exists
//! while the pool has no follower, and the follower service scales from zero on it (`rtdb-pool`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rtdb_cell::database_handle::ReplicaRead;
use rtdb_session::admission::origin::RequestOrigin;
use rtdb_store::register::{Cell, Pool};
use rtdb_value::error::Result;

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
/// scales on.
#[derive(Debug, Default)]
pub(crate) struct PoolReadDemand(AtomicU64);

impl PoolReadDemand {
    /// Counts `read` if a client sent it to this node, and says where it may be served.
    pub(crate) fn place(&self, origin: &RequestOrigin, _read: &ReplicaRead) -> ReadPlace {
        if origin.relayed {
            return ReadPlace::Here;
        }
        self.0.fetch_add(1, Ordering::Relaxed);
        ReadPlace::Pool
    }

    fn total(&self) -> u64 { self.0.load(Ordering::Relaxed) }
}

/// Publishes `demand` as [`POOL_BOUNDED_READS`] of `cell` and `pool`: a series every node of the pool shares, so it
/// carries no node id.
pub(crate) fn register_pool_read_demand(
    registry: &rtdb_metrics::Registry, cell: &Cell, pool: &Pool, demand: Arc<PoolReadDemand>,
) -> Result<rtdb_metrics::MetricRegistration> {
    registry.register_observed_counters(
        vec![rtdb_metrics::ObservedSeries {
            name: POOL_BOUNDED_READS,
            tags: BTreeMap::from([("cell".into(), cell.as_str().to_owned()), ("pool".into(), pool.as_str().to_owned())]),
        }],
        Arc::new(move || vec![demand.total()]),
        rtdb_metrics::MetricScope::Shared,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_cell::database_handle::ReadConsistency;
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    fn origin(relayed: bool) -> RequestOrigin {
        RequestOrigin { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None, relayed }
    }

    fn published(registry: &rtdb_metrics::Registry) -> Vec<(BTreeMap<String, String>, f64)> {
        registry.metrics().unwrap().rows().iter().filter_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == POOL_BOUNDED_READS => Some((tags.clone(), *count)),
            _ => None,
        }).collect()
    }

    #[test]
    fn a_node_counts_every_client_bounded_read_it_routes_to_a_follower_or_serves_itself_and_never_a_linearizable_one() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(13),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let registry = rtdb_metrics::Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let demand = Arc::new(PoolReadDemand::default());
        let _registration = register_pool_read_demand(&registry, &Cell::new("cell-a"), &Pool::new("app"), Arc::clone(&demand)).unwrap();

        let shapes = [(None, None, Some(7)), (None, Some(5), None), (None, None, None), (Some(3), None, Some(7)), (Some(3), Some(5), None)];
        let reads: Vec<_> = shapes.into_iter().filter_map(|(epoch, at, min_cut)| match ReadConsistency::of(epoch, at, min_cut) {
            ReadConsistency::Bounded(read) => Some(read),
            ReadConsistency::Linearizable => None,
        }).collect();
        assert_eq!(reads.len(), 2, "only a read naming its own cut and no writer epoch is bounded");

        // The first client read goes on to a follower, the second is served here: the count precedes that choice.
        let (to_follower, served_here) = (&reads[0], &reads[1]);
        assert_eq!(demand.place(&origin(false), to_follower), ReadPlace::Pool);
        assert_eq!(demand.place(&origin(false), served_here), ReadPlace::Pool);
        assert_eq!(demand.place(&origin(true), to_follower), ReadPlace::Here, "a member-relayed read is served here");

        let expected = BTreeMap::from([("cell".to_owned(), "cell-a".to_owned()), ("pool".to_owned(), "app".to_owned())]);
        assert_eq!(published(&registry), vec![(expected, 2.0)], "two client bounded reads; the relayed one and the linearizable ones do not count");
    }
}
