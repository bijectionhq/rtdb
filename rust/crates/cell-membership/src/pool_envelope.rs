//! A pool's envelope (round 28 converged item 3): its limits, headroom and writer capacity estimate in one record.
//!
//! The limits come from the pool root's rendered node configuration.
//! Headroom and writer capacity come from the leases, load and writer capacity in a complete published [`PoolView`].
//! The node answers from memory through the summary's refresh deadline and refuses when census coverage is incomplete.

use std::num::NonZeroU32;
use std::sync::Arc;

use bijection_effects::WallClock;
use rtdb_store::register::{Db, Millis, Pool};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use rtdb_cell_registers::records::CensusCoverage;
use crate::membership::{Membership, PoolView};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope_step;

/// What the log of each database of the cell may hold, as every node of its pools is configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogLimits {
    /// The retained bytes of one database.
    pub quota_bytes: u64,
    pub max_record_bytes: usize,
}

/// Log capacity of each database in a memory-backed pool.
pub const DEFAULT_POOL_LIMITS: LogLimits = LogLimits { quota_bytes: 1 << 30, max_record_bytes: 1 << 20 };

/// Protects room for rising load while distributing births across the eligible pools.
const ADMISSION_FREE_SHARE: f64 = 0.15;

/// A member advertises its submits for each batch in thousandths.
const SUBMITS_PER_BATCH_SCALE: u64 = 1_000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum PlacementCapacity {
    Available(f64),
    Insufficient,
    Unknown,
}

impl PoolHeadroom {
    /// Whether a fresh view holds a live node that is not draining, however full the pool is.
    fn has_placeable_node(&self, now: Millis) -> bool {
        envelope_step::shows_placeable(now, self.refresh_by_millis, self.live_nodes, self.draining_nodes)
    }

    fn placement_capacity(&self, now: Millis) -> PlacementCapacity {
        if now >= self.refresh_by_millis { return PlacementCapacity::Unknown; }
        let CensusCoverage::Enumerated(unreadable) = self.coverage else { return PlacementCapacity::Unknown; };
        self.enumerated_capacity(unreadable)
    }

    fn enumerated_capacity(&self, unreadable: u64) -> PlacementCapacity {
        let nodes = envelope_step::placeable_nodes(self.live_nodes, self.draining_nodes);
        let saturated_bound = f64::from(nodes) + unreadable as f64;
        match envelope_step::placement(nodes, self.free_node_capacity >= saturated_bound * ADMISSION_FREE_SHARE, unreadable) {
            Some(true) => PlacementCapacity::Available(self.free_node_capacity),
            Some(false) => PlacementCapacity::Insufficient,
            None => PlacementCapacity::Unknown,
        }
    }
}

impl Membership {
    pub fn placement_capacity(&self, pool: &Pool, now: Millis) -> PlacementCapacity {
        self.pool(pool).map_or(PlacementCapacity::Unknown, |view| view.headroom(now).placement_capacity(now))
    }

    pub fn has_placeable_node(&self, pool: &Pool, now: Millis) -> bool {
        self.pool(pool).is_some_and(|view| view.headroom(now).has_placeable_node(now))
    }
}

pub fn placement_pool(database: Db, pools: Vec<(Pool, f64)>) -> Option<Pool> {
    let id = database.to_string();
    pools.into_iter().min_by(|(a, aw), (b, bw)| {
        let rank = |pool: &Pool, weight: f64| {
            let hash = rtdb_domain::rendezvous::score(b"rtdb.cell.pool-placement.v1\0", &id, pool.as_str());
            let unit = envelope_step::unit_place(crate::rank::leading_bits(&hash)) as f64 / ((1u64 << 53) as f64);
            -libm::log(unit) / weight
        };
        rank(a, *aw).total_cmp(&rank(b, *bw)).then_with(|| a.cmp(b))
    }).map(|(pool, _)| pool)
}

/// What a pool is configured to hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolLimits {
    /// The most nodes the pool scales to; `None` in a cell that bounds none (a local cell).
    pub max_nodes: Option<NonZeroU32>,
    /// The most databases one node holds awake.
    pub max_open_per_node: u32,
    /// The retained bytes one database may hold.
    pub quota_bytes: u64,
    /// The largest record a database appends.
    pub max_record_bytes: u64,
}

/// What a pool can still take, from one membership summary.
#[derive(Clone, Debug, PartialEq)]
pub struct PoolHeadroom {
    /// The summary's publish version: an envelope replaces another of its pool only at a higher one.
    pub summary_version: u64,
    pub updated_at_millis: Millis,
    /// At this instant the summary becomes stale.
    pub refresh_by_millis: Millis,
    /// Nodes whose lease is live.
    pub live_nodes: u32,
    /// Live nodes that are draining, which take no placement.
    pub draining_nodes: u32,
    pub(crate) coverage: CensusCoverage,
    /// The free share of the live nodes that take placement, in nodes: the sum of `1 - utilization`.
    pub free_node_capacity: f64,
}

/// A pool's limits, headroom and writer capacity estimate.
#[derive(Clone, Debug, PartialEq)]
pub struct PoolEnvelope {
    pub pool: Pool,
    pub limits: PoolLimits,
    pub headroom: PoolHeadroom,
    pub writer_capacity: Option<PoolWriterCapacity>,
}

/// The lowest fresh append capacity and grouping estimates for one writer among the pool's live, undrained nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolWriterCapacity {
    pub appends_per_second: u64,
    pub submits_per_batch_milli: Option<u64>,
}

impl PoolWriterCapacity {
    /// Capacity at the observed grouping, in whole submits per second for one writer.
    pub fn submits_per_second(&self) -> Option<u64> {
        Some(envelope_step::submits_per_second(self.appends_per_second, self.submits_per_batch_milli?, SUBMITS_PER_BATCH_SCALE))
    }
}

impl PoolView {
    pub fn writer_capacity(&self, now: Millis) -> Option<PoolWriterCapacity> {
        if !envelope_step::states_capacity(self.coverage().is_complete(), self.is_fresh(now)) {
            return None;
        }
        self.live_nodes(now)
            .filter_map(|candidate| candidate.record.writer_append_capacity
                .filter(|sample| envelope_step::counts_sample(candidate.record.draining(), sample.valid_until_millis, now)))
            .map(|sample| PoolWriterCapacity {
                appends_per_second: sample.appends_per_second,
                submits_per_batch_milli: envelope_step::live_grouping(
                    sample.grouping.map(|grouping| (grouping.valid_until_millis, grouping.submits_per_batch_milli)), now,
                ),
            })
            .reduce(|left, right| PoolWriterCapacity {
                appends_per_second: envelope_step::lower_rate(left.appends_per_second, right.appends_per_second),
                submits_per_batch_milli: envelope_step::lower_grouping(left.submits_per_batch_milli, right.submits_per_batch_milli),
            })
    }

    /// Observed headroom at `now`. Free capacity is a lower bound when the view is incomplete.
    pub(crate) fn headroom(&self, now: Millis) -> PoolHeadroom {
        let (mut live_nodes, mut draining_nodes, mut free_node_capacity) = (0u32, 0u32, 0.0f64);
        for candidate in self.live_nodes(now) {
            live_nodes = envelope_step::counted(live_nodes);
            if candidate.record.draining() {
                draining_nodes = envelope_step::counted(draining_nodes);
            } else {
                free_node_capacity += 1.0 - candidate.record.utilization().clamp(0.0, 1.0);
            }
        }
        PoolHeadroom {
            summary_version: self.version,
            updated_at_millis: self.updated_at(),
            refresh_by_millis: self.refresh_by(),
            live_nodes,
            draining_nodes,
            coverage: self.coverage(),
            free_node_capacity,
        }
    }
}

/// This node's pool's envelope, read from its limits and its published membership. A Passive Object.
pub struct PoolEnvelopeSource {
    pool: Pool,
    limits: PoolLimits,
    membership: Arc<Membership>,
    wall: Arc<dyn WallClock>,
}

impl PoolEnvelopeSource {
    pub fn new(pool: Pool, limits: PoolLimits, membership: Arc<Membership>, wall: Arc<dyn WallClock>) -> Self {
        Self { pool, limits, membership, wall }
    }

    /// The pool's envelope from a fresh, complete publication.
    pub fn read(&self) -> Option<PoolEnvelope> {
        let view = self.membership.pool(&self.pool)?;
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if !view.is_fresh(now) || !view.coverage().is_complete() {
            return None;
        }
        Some(PoolEnvelope {
            pool: self.pool.clone(),
            limits: self.limits,
            headroom: view.headroom(now),
            writer_capacity: view.writer_capacity(now),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_registers::records::{MemberRecord, MemberRole, WriterAppendCapacity, WriterSubmitGrouping};
    use rtdb_store::register::NodeId;

    #[test]
    fn placement_excludes_stale_and_saturated_views_and_weights_the_rest_by_free_capacity() {
        let pool_a = Pool::new("a");
        let pool_b = Pool::new("b");
        let now = 1_000;
        let share = |free, refresh_by| PoolHeadroom {
            summary_version: 1, updated_at_millis: 900, refresh_by_millis: refresh_by,
            live_nodes: 4, draining_nodes: 0, coverage: CensusCoverage::Enumerated(0), free_node_capacity: free,
        };
        use PlacementCapacity::{Available, Insufficient, Unknown};

        assert_eq!(share(2.0, now).placement_capacity(now), Unknown);
        assert_eq!(share(0.5, now + 1).placement_capacity(now), Insufficient);
        assert_eq!(share(0.75, now + 1).placement_capacity(now), Available(0.75));
        assert!(share(0.0, now + 1).has_placeable_node(now), "a full pool has nodes");
        assert!(!share(0.0, now).has_placeable_node(now));
        assert!(!PoolHeadroom { draining_nodes: 4, ..share(0.0, now + 1) }.has_placeable_node(now));
        let partial = PoolHeadroom { coverage: CensusCoverage::Enumerated(2), ..share(0.75, now + 1) };
        assert_eq!(partial.placement_capacity(now), Unknown);
        let covered_bound = PoolHeadroom { free_node_capacity: 1.0, ..partial };
        assert_eq!(covered_bound.placement_capacity(now), Available(1.0));
        let incomplete = PoolHeadroom { coverage: CensusCoverage::Incomplete, ..covered_bound };
        assert_eq!(incomplete.placement_capacity(now), Unknown);
        let (narrow, wide) = (0.75, 3.0);
        assert_eq!(share(wide, now + 1).placement_capacity(now), Available(wide));
        let mut wide_wins = 0;
        for id in 1..=128 {
            let database = Db(uuid::Uuid::from_u128(id));
            let ordered = placement_pool(database, vec![(pool_a.clone(), narrow), (pool_b.clone(), wide)]);
            assert_eq!(ordered, placement_pool(database, vec![(pool_b.clone(), wide), (pool_a.clone(), narrow)]));
            wide_wins += usize::from(ordered == Some(pool_b.clone()));
        }
        assert!(wide_wins > 64);
    }

    fn node(name: &str, expires_at_millis: Millis, utilization: f64, draining: bool) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(name),
            instance: uuid::Uuid::nil(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0; 32], addr: format!("{name}:1"), client: None, serves_cache: false, cache: None,
                schemas: Default::default(), draining,
            },
            expires_at_millis,
            utilization,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        }
    }

    #[test]
    fn headroom_counts_live_nodes_and_the_free_share_of_those_taking_placement() {
        let now = 1_000;
        let view = PoolView::published(&Pool::new("pool"), 7, now - 10, now + 500, vec![
            node("a", now + 100, 0.25, false),
            node("b", now + 100, 1.5, false),
            node("c", now + 100, 0.0, true),
            node("expired", now - 1, 0.0, false),
        ]);
        let headroom = view.headroom(now);
        assert_eq!(headroom, PoolHeadroom {
            summary_version: 7, updated_at_millis: now - 10, refresh_by_millis: now + 500,
            live_nodes: 3, draining_nodes: 1, coverage: CensusCoverage::Enumerated(0), free_node_capacity: 0.75,
        });
    }

    #[test]
    fn writer_capacity_uses_the_lowest_fresh_rate_and_grouping_from_live_undrained_nodes() {
        let now = 1_000;
        let measured = |mut record: MemberRecord, appends_per_second, valid_until_millis, grouping| {
            record.writer_append_capacity = Some(WriterAppendCapacity { appends_per_second, valid_until_millis, grouping });
            record
        };
        let grouping = |submits_per_batch_milli, valid_until_millis| {
            Some(WriterSubmitGrouping { submits_per_batch_milli, valid_until_millis })
        };
        let view = PoolView::published(&Pool::new("pool"), 7, now - 10, now + 50, vec![
            measured(node("faster", now + 100, 0.0, false), 600, now + 60, grouping(1_333, now + 20)),
            measured(node("slower", now + 100, 0.0, false), 450, now + 10, grouping(8_000, now + 8)),
            node("idle", now + 100, 0.0, false),
            measured(node("draining", now + 100, 0.0, true), 1, now + 60, grouping(1_000, now + 60)),
            measured(node("expired-lease", now, 0.0, false), 2, now + 60, grouping(1_000, now + 60)),
            measured(node("expired-sample", now + 100, 0.0, false), 3, now, grouping(1_000, now)),
            measured(node("expired-grouping", now + 100, 0.0, false), 700, now + 40, grouping(1_000, now)),
        ]);
        let capacity = view.writer_capacity(now).unwrap();
        assert_eq!(capacity, PoolWriterCapacity { appends_per_second: 450, submits_per_batch_milli: Some(1_333) });
        assert_eq!(capacity.submits_per_second(), Some(599));
        let capacity = view.writer_capacity(now + 10).unwrap();
        assert_eq!(capacity, PoolWriterCapacity { appends_per_second: 600, submits_per_batch_milli: Some(1_333) });
        assert_eq!(capacity.submits_per_second(), Some(799));
        let capacity = view.writer_capacity(now + 20).unwrap();
        assert_eq!(capacity, PoolWriterCapacity { appends_per_second: 600, submits_per_batch_milli: None });
        assert_eq!(capacity.submits_per_second(), None);
        assert_eq!(view.writer_capacity(now + 50), None);
    }

    #[test]
    fn writer_submit_capacity_keeps_observed_zero_and_saturates_large_products() {
        let capacity = PoolWriterCapacity { appends_per_second: 0, submits_per_batch_milli: Some(2_500) };
        assert_eq!(capacity.submits_per_second(), Some(0));
        let capacity = PoolWriterCapacity { appends_per_second: u64::MAX, ..capacity };
        assert_eq!(capacity.submits_per_second(), Some(u64::MAX));
    }

    #[test]
    fn the_envelope_is_unavailable_at_refresh_equality_until_the_next_publication() {
        use std::sync::atomic::{AtomicI64, Ordering};

        let micros = Arc::new(AtomicI64::new(49_000));
        let wall = rtdb_effects::manual::SharedWall::over(micros.clone());
        let pool = Pool::new("p1");
        let membership = Arc::new(Membership::default());
        let limits = PoolLimits {
            max_nodes: NonZeroU32::new(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20,
        };
        let source = PoolEnvelopeSource::new(pool.clone(), limits, membership.clone(), wall);
        let members = vec![node("a", 100, 0.5, false)];
        membership.replace(&pool, None, Some(PoolView::published(&pool, 3, 10, 50, members.clone())));
        assert_eq!(source.read().unwrap().headroom.summary_version, 3);

        micros.store(50_000, Ordering::SeqCst);
        assert_eq!(source.read(), None);
        micros.store(51_000, Ordering::SeqCst);
        assert_eq!(source.read(), None);

        let previous = membership.pool(&pool).unwrap();
        membership.replace(&pool, Some(previous.as_ref()), Some(PoolView::published(&pool, 4, 51, 70, members)));
        assert_eq!(source.read().unwrap().headroom.summary_version, 4);
    }

    #[test]
    fn the_envelope_is_published_once_the_pool_membership_is_and_carries_the_configured_limits() {
        let pool = Pool::new("p1");
        let membership = Arc::new(Membership::default());
        let wall = rtdb_effects::system::wall();
        let limits = PoolLimits { max_nodes: NonZeroU32::new(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20 };
        let source = PoolEnvelopeSource::new(pool.clone(), limits, Arc::clone(&membership), Arc::clone(&wall));
        assert_eq!(source.read(), None);

        let now = rtdb_cell_registers::timing::wall_millis(wall.as_ref());
        membership.replace(&pool, None, Some(PoolView::published(&pool, 3, now, now + 60_000, vec![node("a", now + 60_000, 0.5, false)])));
        let envelope = source.read().unwrap();
        assert_eq!(envelope.pool, pool);
        assert_eq!(envelope.limits, limits);
        assert_eq!(envelope.writer_capacity, None);
        assert_eq!((envelope.headroom.summary_version, envelope.headroom.live_nodes), (3, 1));
        assert_eq!(envelope.headroom.free_node_capacity, 0.5);
    }
}
