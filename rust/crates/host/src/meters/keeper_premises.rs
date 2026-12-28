#[path = "keeper_premises_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_premises_step;
use keeper_premises_step as step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

use crate::keeper_time::KeeperTime;

const WALL_BEHIND_SECONDS: &str = "rtdb_host_wall_behind_seconds";
const WALL_AHEAD_SECONDS: &str = "rtdb_host_wall_ahead_seconds";

struct WallGapMetrics {
    time: Arc<KeeperTime>,
    memory: Arc<MemoryBudget>,
}

/// Exports how far this host's wall clock is certainly from the keepers' time (premise X-19). Nothing is exported before the
/// first round.
pub(crate) fn register_wall_gap(
    metrics: &rtdb_telemetry::metrics::Registry, time: Arc<KeeperTime>,
) -> Result<rtdb_observe::registry::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(WallGapMetrics { time, memory }), rtdb_observe::registry::MetricScope::Process)
}

impl CatalogMetrics for WallGapMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(step::gauge_budget())?;
        let sample = self.time.wall_error().map(|error| (error.behind_us, error.ahead_us));
        let gauges = step::wall_gauges((WALL_BEHIND_SECONDS, WALL_AHEAD_SECONDS), sample);
        let gauge = |(name, micros): (&str, i64)| CatalogMetric::Gauge {
            name: name.into(), tags: BTreeMap::new(), unit: None,
            value: micros as f64 / f64::from(step::micros_per_second()),
        };
        let rows = match gauges {
            None => Vec::new(),
            Some((behind, ahead)) => vec![gauge(behind), gauge(ahead)],
        };
        Ok(CatalogRows::new(rows, reservation))
    }
}
