use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_due::due_runner::{DueRunner, late::RowDueReading, limits::longest_steps};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

#[path = "row_dues_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_dues_step;

struct RowDueMetrics {
    runner: Arc<DueRunner>,
    memory: Arc<MemoryBudget>,
}

/// Exports how late the oldest row due of this node's shards is, and for how long nothing worked on a shard. Also the
/// longest step of an act that was asked to stop, by kind. No series names a
/// database.
pub(crate) fn register_row_dues(
    metrics: &rtdb_telemetry::metrics::Registry, runner: Arc<DueRunner>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(RowDueMetrics { runner, memory }), rtdb_telemetry::metrics::MetricScope::Process)
}

impl CatalogMetrics for RowDueMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(row_dues_step::scrape_bytes())?;
        let mut rows = gauges(self.runner.row_dues());
        rows.extend(longest_steps().map(|(kind, millis)| CatalogMetric::Gauge {
            name: row_dues_step::longest_name().into(),
            tags: BTreeMap::from([(row_dues_step::kind_key().into(), kind.into())]), unit: None,
            value: millis as f64 / f64::from(row_dues_step::millis_per_second()),
        }));
        Ok(CatalogRows::new(rows, reservation))
    }
}

fn gauges(reading: RowDueReading) -> Vec<CatalogMetric> {
    let gauge = |name: &str, tags: BTreeMap<String, String>, millis: i64| {
        CatalogMetric::Gauge { name: name.into(), tags, unit: None, value: millis as f64 / f64::from(row_dues_step::millis_per_second()) }
    };
    let mut gauges = vec![gauge(row_dues_step::idle_name(), BTreeMap::new(), reading.idle_millis)];
    if let Some(late) = reading.late {
        for (waits, age) in row_dues_step::late_samples(late.oldest_age_millis, late.oldest_waiting_age_millis) {
            let tags = BTreeMap::from([(row_dues_step::waits_key().into(), row_dues_step::waits_label(waits).into())]);
            gauges.push(gauge(row_dues_step::late_name(), tags, age));
        }
    }
    gauges
}

#[cfg(test)]
#[test]
fn an_age_that_the_keepers_have_not_confirmed_is_not_exported_as_zero() {
    use rtdb_cell_due::due_runner::late::LateRowDues;
    assert_eq!(gauges(RowDueReading { late: None, idle_millis: 5 }).len(), 1);
    let late = Some(LateRowDues { oldest_age_millis: 1_000, oldest_waiting_age_millis: 0 });
    assert_eq!(gauges(RowDueReading { late, idle_millis: 5 }).len(), 3);
}
