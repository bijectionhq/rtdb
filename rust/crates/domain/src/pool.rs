//! Pool observations shared by remote clients and operators. Membership
//! owns the live census. This module holds a published snapshot and its
//! validity rules. Nothing here confers authority over the pool.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::names::PoolName;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lifecycle;
pub mod need;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_w38_step;
pub mod roster;

use pool_w38_step::{Retention, Room};

/// A cached route hint for a database.
/// RTDB's registers are the authority; the hint only saves a route read.
/// It is written at Create or Fork with the database's pool and corrected
/// by a `Moved{pool}` answer, a Cell.Route answer or a route-feed event,
/// each stamped with RTDB's route generation: only a newer generation
/// replaces it, so a late answer never undoes a later move.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolHint {
    pub pool: String,
    /// RTDB's route generation the hint was learned at; zero for the
    /// birth receipt, which precedes every move.
    pub route_generation: u64,
}

impl PoolHint {
    /// The hint Create or Fork writes for the pool the database was placed in.
    pub fn placed(pool: &str) -> Self {
        Self { pool: pool.to_owned(), route_generation: envelope_step::birth_generation() }
    }

    /// A hint names one RTDB pool label.
    pub fn valid(&self) -> bool {
        PoolName::accepts(&self.pool)
    }

    /// The hint after RTDB answered that the database is served in `pool`
    /// at `route_generation`; `None` when the answer is not newer.
    pub fn corrected(&self, pool: &str, route_generation: u64) -> Option<Self> {
        let next = Self { pool: pool.to_owned(), route_generation };
        envelope_step::corrects(self.route_generation, route_generation, next.valid()).then_some(next)
    }
}

/// A pool's limits as RTDB publishes them (`rtdb.admin.observation.v1` PoolEnvelope).
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolLimits {
    /// The most nodes the pool scales to; `None` in a cell that bounds none.
    pub max_nodes: Option<u32>,
    pub max_open_per_node: u32,
    pub quota_bytes: u64,
    pub max_record_bytes: u64,
    /// Estimated whole Logkeeper batches per second for one writer over RTDB's 60-second window.
    pub writer_appends_per_second: Option<u64>,
    /// Mean submits per Logkeeper batch, in thousandths, over the same window.
    pub writer_submits_per_batch: Option<u64>,
    /// Whole submits per second at the observed grouping, absent without a fresh estimate.
    pub writer_submits_per_second: Option<u64>,
}

/// A pool's headroom as RTDB publishes it: its membership summary.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolHeadroom {
    /// A newer summary replaces an older one, never the reverse.
    pub summary_version: u64,
    /// The first instant at which the summary is stale.
    pub refresh_by_millis: i64,
    pub live_nodes: u32,
    pub draining_nodes: u32,
    /// The free share of the live nodes that take placement, in nodes.
    pub free_node_capacity: f64,
}

/// One pool's published envelope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolEnvelope {
    pub pool: String,
    pub limits: PoolLimits,
    pub headroom: PoolHeadroom,
}

impl PoolEnvelope {
    /// Whether the envelope names a pool and states figures a decision can use.
    pub fn valid(&self) -> bool {
        envelope_step::envelope_usable(
            PoolName::accepts(&self.pool), self.headroom.free_node_capacity.is_finite(), self.limits.max_nodes,
        )
    }

    /// The refresh deadline is exclusive, matching the placement census.
    pub fn fresh(&self, now_millis: i64) -> bool {
        envelope_step::summary_usable(now_millis, self.headroom.refresh_by_millis, self.headroom.free_node_capacity.is_finite())
    }

    /// Keep a newer summary even if a concurrent read came back late. Never
    /// return capacity from a stale or differently named pool.
    pub fn retain_fresh(held: &mut Option<Self>, offered: Self, now_millis: i64) -> Option<&Self> {
        let prior = held.as_ref().map(|prior| (prior.pool == offered.pool, offered.newer_than(prior)));
        match pool_w38_step::retention(prior) {
            Retention::Refuse => return None,
            Retention::Replace => *held = Some(offered),
            Retention::Keep => {}
        }
        held.as_ref().filter(|envelope| envelope.fresh(now_millis))
    }

    /// The pool's headroom in nodes at `now_millis`: the free share of its
    /// placing nodes plus the nodes it may still grow by. `None` when the
    /// summary is stale, so a pool is never chosen on an old figure.
    pub fn free_nodes(&self, now_millis: i64) -> Option<f64> {
        let PoolHeadroom { live_nodes, free_node_capacity, .. } = self.headroom;
        let growth = match pool_w38_step::room(self.fresh(now_millis), envelope_step::growth(self.limits.max_nodes, live_nodes)) {
            Room::Stale => return None,
            Room::Bounded(nodes) => f64::from(nodes),
            Room::Unbounded => f64::INFINITY,
        };
        Some(free_node_capacity.max(0.0) + growth)
    }

    /// Whether this envelope may replace `prior` for the same pool.
    pub fn newer_than(&self, prior: &Self) -> bool {
        envelope_step::replaces(self.pool == prior.pool, self.headroom.summary_version, prior.headroom.summary_version)
    }
}

/// A position in the Store's own record of one pool. It orders what the Store
/// reports of that pool and compares with no other pool's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PoolPosition(pub u64);

/// The latest permanent mark of a pool, and where the Store recorded it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolStanding {
    Draining(PoolPosition),
    Closed(PoolPosition),
}

/// Whether a pool is marked at one position of its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolView {
    pub standing: Option<PoolStanding>,
    pub position: PoolPosition,
}

/// What a pool's record gained after an earlier view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolNews {
    pub view: PoolView,
    /// The pools that a database left. A departure can stand in the record of
    /// the pool that took the database.
    pub departures: BTreeSet<String>,
}

/// Whether some database is still served in a pool, at `view`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolOccupancy {
    pub view: PoolView,
    /// A hint: only the atomic retirement operation decides that a pool is empty.
    pub empty: bool,
}

/// The Store's answer to retiring a pool (R15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolRetired {
    /// The pool is retired, or already was.
    Retired { position: PoolPosition },
    /// A route entry still names the pool; nothing changed.
    NotEmpty,
}

#[cfg(test)]
mod tests {
    use super::lifecycle::{self, CloseTurn, PoolState, Progress, Report, RetireTurn, Row};

    #[test]
    fn only_a_matching_closed_or_missing_row_can_request_atomic_retirement() {
        let row = |same_pool, state| Some(Row { same_pool, state });
        assert!(matches!(lifecycle::retire_turn(None), RetireTurn::Ask));
        assert!(matches!(lifecycle::retire_turn(row(false, PoolState::Closed)), RetireTurn::Malformed));
        assert!(matches!(lifecycle::retire_turn(row(true, PoolState::Open)), RetireTurn::Refused));
        assert!(matches!(lifecycle::retire_turn(row(true, PoolState::Closed)), RetireTurn::Ask));
        assert!(matches!(lifecycle::close_turn(None, true, true), CloseTurn::Reconcile));
        assert!(matches!(lifecycle::close_turn(None, false, true), CloseTurn::Routes));
    }

    #[test]
    fn a_mark_fences_capacity_and_repair_precedes_retirement() {
        assert!(matches!(lifecycle::report(PoolState::Open, true, false), Report::Reconcile));
        assert!(matches!(lifecycle::report(PoolState::Closed, true, false), Report::Drain));
        assert!(matches!(lifecycle::progress(false, false, true, true), Progress::Reconcile));
        assert!(matches!(lifecycle::progress(true, true, true, true), Progress::Reconcile));
        assert!(matches!(lifecycle::progress(true, false, true, false), Progress::Wait));
        assert!(matches!(lifecycle::progress(true, false, true, true), Progress::Retire));
        assert!(!lifecycle::may_retire(true, true, false));
    }
}
