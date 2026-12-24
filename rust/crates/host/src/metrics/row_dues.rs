use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_due::due_runner::{DueRunner, late::RowDueReading, limits::longest_steps};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

/// `monitoring/rtdb-alerts.yml` names both series and the label `waits`.
const LATE_AGE_SECONDS: &str = "rtdb_row_due_late_oldest_age_seconds";
const IDLE_SECONDS: &str = "rtdb_due_shards_idle_seconds";
const LONGEST_STEP_SECONDS: &str = "rtdb_due_longest_step_seconds";

struct RowDueMetrics {
    runner: Arc<DueRunner>,
    memory: Arc<MemoryBudget>,
}

/// Exports how late the oldest row due of this node's shards is, and for how long nothing worked on a shard. Also the
/// longest step of an act that was asked to stop, by kind. No series names a
/// database.
pub(crate) fn register_row_dues(
    metrics: &crate::metrics::Registry, runner: Arc<DueRunner>,
) -> Result<crate::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(RowDueMetrics { runner, memory }), crate::metrics::MetricScope::Process)
}

impl CatalogMetrics for RowDueMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(8192)?;
        let mut rows = gauges(self.runner.row_dues());
        rows.extend(longest_steps().map(|(kind, millis)| CatalogMetric::Gauge {
            name: LONGEST_STEP_SECONDS.into(), tags: BTreeMap::from([("kind".into(), kind.into())]), unit: None,
            value: millis as f64 / 1_000.0,
        }));
        Ok(CatalogRows::new(rows, reservation))
    }
}

fn gauges(reading: RowDueReading) -> Vec<CatalogMetric> {
    let gauge = |name: &str, tags: BTreeMap<String, String>, millis: i64| {
        CatalogMetric::Gauge { name: name.into(), tags, unit: None, value: millis as f64 / 1_000.0 }
    };
    let mut gauges = vec![gauge(IDLE_SECONDS, BTreeMap::new(), reading.idle_millis)];
    if let Some(late) = reading.late {
        for (waits, age) in [("false", late.oldest_age_millis), ("true", late.oldest_waiting_age_millis)] {
            gauges.push(gauge(LATE_AGE_SECONDS, BTreeMap::from([("waits".into(), waits.into())]), age));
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
