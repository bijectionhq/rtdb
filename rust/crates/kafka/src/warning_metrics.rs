use std::collections::BTreeMap;
use std::sync::Arc;
use parking_lot::Mutex;
use rtdb_columnar::MemoryBudget;
use rtdb_metrics::{MetricRegistration, Registry, step::Counter, wall_time_millis};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_types::Result;
use crate::{KafkaObserver, KafkaWarning};

const REASONS: [&str; 5] = ["acknowledgements_overridden", "idempotence_disabled", "insufficient_replicas", "unclean_election", "configuration_unavailable"];

/// The Kafka log's `rtdb.kafka.warning` counters, one per reason, published through the node's metric registry.
pub struct KafkaWarningMetrics { memory: Arc<MemoryBudget>, counters: Mutex<[Counter; 5]> }
impl KafkaWarningMetrics {
    /// Keep the returned guard for as long as the counters should be published.
    pub fn publish(registry: &Registry) -> Result<(Arc<Self>, MetricRegistration)> {
        let metrics = Arc::new(Self { memory: Arc::clone(registry.memory()), counters: Mutex::new([Counter::new(wall_time_millis()); 5]) });
        let registration = registry.register_provider(metrics.clone())?;
        Ok((metrics, registration))
    }
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(REASONS.len() * 2048)?;
        let now = wall_time_millis();
        let mut counters = self.counters.lock();
        let rows = REASONS.into_iter().zip(counters.iter_mut())
            .map(|(reason, count)| CatalogMetric::Counter { name: "rtdb.kafka.warning".into(), tags: BTreeMap::from([("reason".into(), reason.into())]), count: count.value(now, step) })
            .collect();
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for KafkaWarningMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) { for counter in self.counters.lock().iter_mut() { counter.poll(now_ms, closing); } }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
impl KafkaObserver for KafkaWarningMetrics {
    fn warning(&self, warning: KafkaWarning) {
        let index = match &warning { KafkaWarning::AcknowledgementsOverridden { .. } => 0, KafkaWarning::IdempotenceDisabled => 1,
            KafkaWarning::InsufficientReplicas { .. } => 2, KafkaWarning::UncleanElection { .. } => 3, KafkaWarning::ConfigurationUnavailable { .. } => 4 };
        self.counters.lock()[index].add(1);
        tracing::warn!("Kafka configuration warning: {warning:?}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn each_warning_reason_is_its_own_counter_tagged_with_the_node() {
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22)).unwrap();
        let (warnings, _publication) = KafkaWarningMetrics::publish(&registry).unwrap();
        warnings.warning(KafkaWarning::IdempotenceDisabled);
        warnings.warning(KafkaWarning::IdempotenceDisabled);
        let rows = registry.metrics().unwrap();
        let count = |reason: &str| rows.rows().iter().find_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == "rtdb.kafka.warning" && tags.get("reason").map(String::as_str) == Some(reason) && tags.get("node-id").map(String::as_str) == Some("node-1") => Some(*count),
            _ => None });
        assert_eq!(count("idempotence_disabled"), Some(2.0));
        assert_eq!(count("unclean_election"), Some(0.0));
    }
}
