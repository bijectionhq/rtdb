use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_erasure::PendingRetirements;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

const PENDING: &str = "rtdb_erase_retirement_pending";
/// `monitoring/rtdb-alerts.yml` names this series.
const OLDEST_AGE_SECONDS: &str = "rtdb_erase_retirement_pending_oldest_age_seconds";

struct PendingRetirementMetrics {
    pending: Arc<PendingRetirements>,
    memory: Arc<MemoryBudget>,
}

/// Exports how many databases of this node keep an erase in the ledger past its time, and the age of the oldest. No series
/// names a database.
pub(crate) fn register_pending_retirements(
    metrics: &crate::metrics::Registry, pending: Arc<PendingRetirements>,
) -> Result<crate::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(PendingRetirementMetrics { pending, memory }), crate::metrics::MetricScope::Process)
}

impl CatalogMetrics for PendingRetirementMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let reading = self.pending.reading();
        let gauge = |name: &str, value: f64| CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: None, value };
        Ok(CatalogRows::new(vec![
            gauge(PENDING, reading.databases as f64),
            gauge(OLDEST_AGE_SECONDS, reading.oldest_age.as_secs_f64()),
        ], reservation))
    }
}
