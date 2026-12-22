use std::sync::Arc;
use rtdb_value::error::Result;

const RIVAL_BATCHES_TOTAL: &str = "logkeeper_writer_key_rival_batches_total";

/// Exports how often a repair met another batch that the same writer key signed. The key is then in other hands. The
/// takeover can still succeed, so this count is the only thing that an operator can be alerted on.
pub(crate) fn register_writer_key(
    metrics: &crate::metrics::Registry, log: Arc<logkeeper::Log>,
) -> Result<crate::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        vec![crate::metrics::ObservedSeries { name: RIVAL_BATCHES_TOTAL, tags: Default::default() }],
        Arc::new(move || vec![log.rival_batches()]),
        crate::metrics::MetricScope::Process,
    )
}
