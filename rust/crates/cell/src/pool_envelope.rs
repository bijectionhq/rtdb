//! A pool's envelope (round 28 converged item 3): its limits, headroom and writer capacity estimate in one record.
//!
//! The sources of truth are the pool's own: its limits are the pool root's rendered node configuration, which every
//! node of the pool runs under; its headroom is the pool's membership summary (`membership-summary`), every live
//! member's lease, load and writer capacity, which this node already holds as its published [`PoolView`]. A read is answered from memory,
//! with no register read, in time linear in the pool's members, and is as fresh as the summary's refresh deadline.

use std::num::NonZeroU32;
use std::sync::Arc;

use rtdb_effects::WallClock;
use rtdb_store::register::{Millis, Pool};

use crate::membership::{Membership, PoolView};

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
    /// Past this the summary is stale and its pool's nodes are refreshing it.
    pub refresh_by_millis: Millis,
    /// Nodes whose lease is live.
    pub live_nodes: u32,
    /// Live nodes that are draining, which take no placement.
    pub draining_nodes: u32,
    /// The free share of the live nodes that take placement, in nodes: the sum of `1 - utilization`.
    pub free_node_capacity: f64,
}

/// A pool's limits, headroom and writer capacity estimate.
#[derive(Clone, Debug, PartialEq)]
pub struct PoolEnvelope {
    pub pool: Pool,
    pub limits: PoolLimits,
    pub headroom: PoolHeadroom,
    /// The lowest fresh estimate from a live, undrained node, in Logkeeper batches per second for one writer.
    pub writer_appends_per_second: Option<u64>,
}

impl PoolView {
    fn writer_appends_per_second(&self, now: Millis) -> Option<u64> {
        if now >= self.refresh_by() {
            return None;
        }
        self.live_nodes(now)
            .filter(|candidate| !candidate.record.draining())
            .filter_map(|candidate| candidate.record.writer_append_capacity)
            .filter(|estimate| estimate.valid_until_millis > now)
            .map(|estimate| estimate.appends_per_second)
            .min()
    }

    /// The headroom this view's summary describes at `now`.
    pub fn headroom(&self, now: Millis) -> PoolHeadroom {
        let (mut live_nodes, mut draining_nodes, mut free_node_capacity) = (0u32, 0u32, 0.0f64);
        for candidate in self.live_nodes(now) {
            live_nodes = live_nodes.saturating_add(1);
            if candidate.record.draining() {
                draining_nodes = draining_nodes.saturating_add(1);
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

    /// The pool's envelope, or `None` before this node has published or read its pool's membership.
    pub fn read(&self) -> Option<PoolEnvelope> {
        let view = self.membership.pool(&self.pool)?;
        let now = crate::wall_millis(self.wall.as_ref());
        Some(PoolEnvelope {
            pool: self.pool.clone(),
            limits: self.limits,
            headroom: view.headroom(now),
            writer_appends_per_second: view.writer_appends_per_second(now),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::{MemberRecord, MemberRole, WriterAppendCapacity};
    use rtdb_store::register::NodeId;

    fn node(name: &str, expires_at_millis: Millis, utilization: f64, draining: bool) -> MemberRecord {
        MemberRecord {
            node: NodeId::new(name),
            instance: uuid::Uuid::nil(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0; 32], addr: format!("{name}:1"), peer_cache: None, cache: None,
                schemas: Default::default(), draining,
            },
            expires_at_millis,
            utilization,
            writer_append_capacity: None,
        }
    }

    #[test]
    fn headroom_counts_live_nodes_and_the_free_share_of_those_taking_placement() {
        let now = 1_000;
        let view = PoolView::published(7, now - 10, now + 500, vec![
            node("a", now + 100, 0.25, false),
            node("b", now + 100, 1.5, false),
            node("c", now + 100, 0.0, true),
            node("expired", now - 1, 0.0, false),
        ]);
        let headroom = view.headroom(now);
        assert_eq!(headroom, PoolHeadroom {
            summary_version: 7, updated_at_millis: now - 10, refresh_by_millis: now + 500,
            live_nodes: 3, draining_nodes: 1, free_node_capacity: 0.75,
        });
    }

    #[test]
    fn writer_capacity_uses_the_lowest_fresh_rate_from_a_live_undrained_writer_node() {
        let now = 1_000;
        let measured = |mut record: MemberRecord, appends_per_second, valid_until_millis| {
            record.writer_append_capacity = Some(WriterAppendCapacity { appends_per_second, valid_until_millis });
            record
        };
        let view = PoolView::published(7, now - 10, now + 50, vec![
            measured(node("faster", now + 100, 0.0, false), 600, now + 60),
            measured(node("slower", now + 100, 0.0, false), 450, now + 10),
            node("idle", now + 100, 0.0, false),
            measured(node("draining", now + 100, 0.0, true), 1, now + 60),
            measured(node("expired-lease", now, 0.0, false), 2, now + 60),
            measured(node("expired-sample", now + 100, 0.0, false), 3, now),
        ]);
        assert_eq!(view.writer_appends_per_second(now), Some(450));
        assert_eq!(view.writer_appends_per_second(now + 10), Some(600));
        assert_eq!(view.writer_appends_per_second(now + 50), None);
    }

    #[test]
    fn the_envelope_is_published_once_the_pool_membership_is_and_carries_the_configured_limits() {
        let pool = Pool::new("p1");
        let membership = Arc::new(Membership::default());
        let wall = rtdb_effects::system::wall();
        let limits = PoolLimits { max_nodes: NonZeroU32::new(12), max_open_per_node: 400, quota_bytes: 1 << 30, max_record_bytes: 1 << 20 };
        let source = PoolEnvelopeSource::new(pool.clone(), limits, Arc::clone(&membership), Arc::clone(&wall));
        assert_eq!(source.read(), None);

        let now = crate::wall_millis(wall.as_ref());
        membership.replace(&pool, None, Some(PoolView::published(3, now, now + 60_000, vec![node("a", now + 60_000, 0.5, false)])));
        let envelope = source.read().unwrap();
        assert_eq!(envelope.pool, pool);
        assert_eq!(envelope.limits, limits);
        assert_eq!(envelope.writer_appends_per_second, None);
        assert_eq!((envelope.headroom.summary_version, envelope.headroom.live_nodes), (3, 1));
        assert_eq!(envelope.headroom.free_node_capacity, 0.5);
    }
}
