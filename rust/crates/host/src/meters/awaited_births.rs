use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::lifecycle::awaited_births::AwaitedBirths;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

#[path = "awaited_births_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod awaited_births_step;
use awaited_births_step as step;

const BIRTHS_AWAITED: &str = "rtdb_births_awaited";
const OLDEST_AGE_SECONDS: &str = "rtdb_births_awaited_oldest_age_seconds";

struct AwaitedBirthMetrics {
    births: Arc<AwaitedBirths>,
    memory: Arc<MemoryBudget>,
}

/// Exports how many unborn births wait for their callers on this node and the age of the oldest. No series names a database.
pub(crate) fn register_awaited_births(
    metrics: &rtdb_telemetry::metrics::Registry, births: Arc<AwaitedBirths>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(AwaitedBirthMetrics { births, memory }), rtdb_telemetry::metrics::MetricScope::Process)
}

impl CatalogMetrics for AwaitedBirthMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let reading = self.births.reading();
        Ok(CatalogRows::new(step::shown().into_iter().map(|gauge| {
            let (amount, parts) = step::measure(gauge, reading.births, reading.oldest_age_millis);
            CatalogMetric::Gauge {
                name: step::name_of(gauge, BIRTHS_AWAITED, OLDEST_AGE_SECONDS).into(),
                tags: BTreeMap::new(),
                unit: None,
                value: amount as f64 / f64::from(parts),
            }
        }).collect(), reservation))
    }
}
