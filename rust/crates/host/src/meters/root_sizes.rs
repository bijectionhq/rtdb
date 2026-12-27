use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::catalog::RootSection;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;
use rtdb_writer::root_sizes::RootSizes;

const SECTION_BYTES: &str = "rtdb_root_section_bytes";

struct RootSizeMetrics {
    sizes: Arc<RootSizes>,
    memory: Arc<MemoryBudget>,
}

/// Exports how large each section is in the root of this node where it is largest. No series names a database or a table.
pub(crate) fn register_root_sizes(
    metrics: &rtdb_telemetry::metrics::Registry, sizes: Arc<RootSizes>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    let memory = Arc::clone(metrics.memory());
    metrics.register_provider(Arc::new(RootSizeMetrics { sizes, memory }), rtdb_telemetry::metrics::MetricScope::Process)
}

impl CatalogMetrics for RootSizeMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(4096)?;
        Ok(CatalogRows::new(RootSection::ALL.into_iter().map(|section| CatalogMetric::Gauge {
            name: SECTION_BYTES.into(),
            tags: BTreeMap::from([("section".into(), section.name().into())]),
            unit: None,
            value: self.sizes.largest(section) as f64,
        }).collect(), reservation))
    }
}
