use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_erasure::PendingRetirements;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

#[path = "pending_retirements_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_retirements_step;

struct PendingRetirementMetrics {
    pending: Arc<PendingRetirements>,
    memory: Arc<MemoryBudget>,
}

/// Exports how many databases of this node keep an erase in the ledger past its time, and the age of the oldest. No series
/// names a database.
pub(crate) fn register_pending_retirements(
    metrics: &rtdb_telemetry::metrics::Registry, pending: Arc<PendingRetirements>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(PendingRetirementMetrics { pending, memory }), rtdb_telemetry::metrics::MetricScope::Process)
}

impl CatalogMetrics for PendingRetirementMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(pending_retirements_step::scrape_bytes())?;
        let reading = self.pending.reading();
        let gauge = |name: &str, value: f64| CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: None, value };
        Ok(CatalogRows::new(vec![
            gauge(pending_retirements_step::pending_name(), reading.databases as f64),
            gauge(pending_retirements_step::oldest_age_name(), reading.oldest_age.as_secs_f64()),
        ], reservation))
    }
}
