//! The control plane's counters, published through the node's metrics registry (`rtdb_metrics::Registry`), which the
//! server's `/metrics` endpoint renders as Prometheus text. Each total is a process-wide atomic its owner accumulates;
//! the registry reads them when it samples.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_metrics::{MetricRegistration, ObservedSeries, Registry};
use rtdb_types::Result;

/// Floor signatures an `awake` timer attempted and the log refused (`cell::timers::seal_floor_failures`). Rendered as
/// `rtdb_multi_seal_floor_failures_total`.
pub const SEAL_FLOOR_FAILURES: &str = "rtdb.multi.seal_floor_failures";

/// Registers every control-plane counter on `registry`. The returned registration unregisters them when dropped, so
/// the node keeps it for its lifetime.
pub fn register(registry: &Registry) -> Result<MetricRegistration> {
    let series = vec![ObservedSeries { name: SEAL_FLOOR_FAILURES, tags: BTreeMap::new() }];
    registry.register_observed_counters(series, Arc::new(|| vec![crate::cell::timers::seal_floor_failures()]))
}

#[cfg(test)]
mod tests {
    use rtdb_columnar::MemoryBudget;
    use rtdb_plan::CatalogMetrics;

    use super::*;

    #[test]
    fn the_registry_exposes_seal_floor_failures() {
        let registry = Registry::new("node", MemoryBudget::new(1 << 22)).expect("registry");
        let registration = register(&registry).expect("register");
        let rows = registry.metrics().expect("metrics");
        assert!(rows.rows().iter().any(|metric| metric.name() == SEAL_FLOOR_FAILURES), "the counter is published");
        drop(registration);
        assert!(!registry.metrics().expect("metrics").rows().iter().any(|metric| metric.name() == SEAL_FLOOR_FAILURES));
    }
}
