#[path = "keeper_premises_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_premises_step;
use keeper_premises_step as step;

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
pub(crate) fn register_destroyed_store_answers(metrics: &rtdb_telemetry::metrics::Registry) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        step::single(rtdb_telemetry::metrics::ObservedSeries { name: DESTROYED_STORE_ANSWERED_TOTAL, tags: Default::default() }),
        Arc::new(|| step::single(rtdb_cell::destroyed_store_answers())),
        rtdb_telemetry::metrics::MetricScope::Process,
    )
}

struct WallGapMetrics {
    gap: Arc<WallGap>,
    memory: Arc<MemoryBudget>,
}

/// Exports the two incidents of time, a time beyond reach and a node clock far behind, and how far this host's wall clock is certainly from the keepers' time (premise X-19). Nothing is exported before
/// the first round.
pub(crate) fn register_wall_gap(
    metrics: &rtdb_telemetry::metrics::Registry, gap: Arc<WallGap>,
) -> Result<[rtdb_telemetry::metrics::MetricRegistration; 2]> {
    let memory = Arc::clone(metrics.memory());
    let counted = Arc::clone(&gap);
    let incidents = metrics.register_observed_counters(
        [TIME_BEYOND_REACH_TOTAL, NODE_CLOCK_BEHIND_TOTAL]
            .map(|name| rtdb_telemetry::metrics::ObservedSeries { name, tags: Default::default() }).into(),
        Arc::new(move || step::incident_totals(counted.beyond_reach(), counted.clock_behind())),
        rtdb_telemetry::metrics::MetricScope::Process,
    )?;
    let gauges = metrics.register_provider(Arc::new(WallGapMetrics { gap, memory }), rtdb_telemetry::metrics::MetricScope::Process)?;
    Ok([gauges, incidents])
}

impl CatalogMetrics for WallGapMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(step::gauge_budget())?;
        let sample = self.gap.reading().map(|error| (error.behind_us, error.ahead_us));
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
