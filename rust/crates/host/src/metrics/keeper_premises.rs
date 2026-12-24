use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_log::wall_gap::WallGap;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

const DESTROYED_STORE_ANSWERED_TOTAL: &str = "rtdb_destroyed_store_answered_total";
const WALL_BEHIND_SECONDS: &str = "rtdb_host_wall_behind_seconds";
const WALL_AHEAD_SECONDS: &str = "rtdb_host_wall_ahead_seconds";
const TIME_BEYOND_REACH_TOTAL: &str = "rtdb_keeper_time_beyond_reach_total";
const NODE_CLOCK_BEHIND_TOTAL: &str = "rtdb_node_clock_behind_total";

/// Exports how often a keeper store that is recorded as destroyed answered this process (premise X-4).
pub(crate) fn register_destroyed_store_answers(metrics: &crate::metrics::Registry) -> Result<crate::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        vec![crate::metrics::ObservedSeries { name: DESTROYED_STORE_ANSWERED_TOTAL, tags: Default::default() }],
        Arc::new(|| vec![rtdb_cell::destroyed_store_answers()]),
        crate::metrics::MetricScope::Process,
    )
}

struct WallGapMetrics {
    gap: Arc<WallGap>,
    memory: Arc<MemoryBudget>,
}

/// Exports the two incidents of time, a time beyond reach and a node clock far behind, and how far this host's wall clock is certainly from the keepers' time (premise X-19). Nothing is exported before
/// the first round.
pub(crate) fn register_wall_gap(
    metrics: &crate::metrics::Registry, gap: Arc<WallGap>,
) -> Result<[crate::metrics::MetricRegistration; 2]> {
    let memory = Arc::clone(metrics.memory());
    let counted = Arc::clone(&gap);
    let incidents = metrics.register_observed_counters(
        [TIME_BEYOND_REACH_TOTAL, NODE_CLOCK_BEHIND_TOTAL]
            .map(|name| crate::metrics::ObservedSeries { name, tags: Default::default() }).into(),
        Arc::new(move || vec![counted.beyond_reach(), counted.clock_behind()]),
        crate::metrics::MetricScope::Process,
    )?;
    let gauges = metrics.register_provider(Arc::new(WallGapMetrics { gap, memory }), crate::metrics::MetricScope::Process)?;
    Ok([gauges, incidents])
}

impl CatalogMetrics for WallGapMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let gauge = |name: &str, micros: i64| CatalogMetric::Gauge {
            name: name.into(), tags: BTreeMap::new(), unit: None, value: micros as f64 / 1_000_000.0,
        };
        Ok(CatalogRows::new(self.gap.reading().map_or_else(Vec::new, |error| vec![
            gauge(WALL_BEHIND_SECONDS, error.behind_us), gauge(WALL_AHEAD_SECONDS, error.ahead_us),
        ]), reservation))
    }
}
