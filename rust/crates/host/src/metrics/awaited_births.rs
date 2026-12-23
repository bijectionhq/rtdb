use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::lifecycle::awaited_births::AwaitedBirths;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

const BIRTHS_AWAITED: &str = "rtdb_births_awaited";
const OLDEST_AGE_SECONDS: &str = "rtdb_births_awaited_oldest_age_seconds";

struct AwaitedBirthMetrics {
    births: Arc<AwaitedBirths>,
    memory: Arc<MemoryBudget>,
}

/// Exports how many unborn births wait for their callers on this node and the age of the oldest. No series names a database.
pub(crate) fn register_awaited_births(
    metrics: &crate::metrics::Registry, births: Arc<AwaitedBirths>,
) -> Result<crate::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(AwaitedBirthMetrics { births, memory }), crate::metrics::MetricScope::Process)
}

impl CatalogMetrics for AwaitedBirthMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let reading = self.births.reading();
        let gauge = |name: &str, value: f64| CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: None, value };
        Ok(CatalogRows::new(vec![
            gauge(BIRTHS_AWAITED, reading.births as f64),
            gauge(OLDEST_AGE_SECONDS, reading.oldest_age_millis as f64 / 1_000.0),
        ], reservation))
    }
}
