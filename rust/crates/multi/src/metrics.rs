//! The control plane's counters, published through the node's metrics registry (`rtdb_metrics::Registry`), which the
//! server's `/metrics` endpoint renders as Prometheus text. Each total is a process-wide atomic its owner accumulates;
//! the registry reads them when it samples.

use std::sync::Arc;

use rtdb_metrics::{MetricRegistration, Registry};
use rtdb_types::Result;

/// Registers every control-plane counter on `registry`. The returned registration unregisters them when dropped, so
/// the node keeps it for its lifetime.
// TODO(lk04-s0): the floor-signature counter went with the keepers' floors (IDEAL §0.1); none is left to publish.
pub fn register(registry: &Registry) -> Result<MetricRegistration> {
    registry.register_observed_counters(Vec::new(), Arc::new(Vec::new))
}
