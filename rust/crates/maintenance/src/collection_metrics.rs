use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use parking_lot::Mutex;
use rtdb_columnar::MemoryBudget;
use rtdb_metrics::{MetricRegistration, Registry, step::{Counter, ObservedCounter}, wall_time_millis};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows, ExecutionObserver, ExecutionTimer};
use rtdb_index::artefact::refusals;
use rtdb_types::{Anomaly, Result, TableRef};
use crate::{CollectionObserver, gc::{erasure_incidents, writer_incidents}, storage_requests};

struct Counters { collection_errors: Counter, ledger_lists: ObservedCounter, erasure_incidents: [ObservedCounter; erasure_incidents::COUNTERS.len()], ordered_rebuild_refusals: ObservedCounter, writer_equivocations: ObservedCounter, suspension_non_erase_records: ObservedCounter }

/// The collector's meters: `rtdb.gc.error`, the erase-ledger list requests, the erasure incident counters and the refused ordered-index rebuilds, published through the node's metric registry.
/// Trie deletes go to the registry's `xtdb.gc.tries.delete.timer`.
pub struct CollectionMetrics { registry: Weak<Registry>, memory: Arc<MemoryBudget>, counters: Mutex<Counters> }
impl CollectionMetrics {
    /// Keep the returned guard for as long as the counters should be published.
    pub fn publish(registry: &Arc<Registry>) -> Result<(Arc<Self>, MetricRegistration)> {
        let now = wall_time_millis();
        let counters = Counters { collection_errors: Counter::new(now), ledger_lists: ObservedCounter::new(now), erasure_incidents: [ObservedCounter::new(now); erasure_incidents::COUNTERS.len()], ordered_rebuild_refusals: ObservedCounter::new(now), writer_equivocations: ObservedCounter::new(now), suspension_non_erase_records: ObservedCounter::new(now) };
        let metrics = Arc::new(Self { registry: Arc::downgrade(registry), memory: Arc::clone(registry.memory()), counters: Mutex::new(counters) });
        let registration = registry.register_provider(metrics.clone())?;
        Ok((metrics, registration))
    }
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve((5 + erasure_incidents::COUNTERS.len()) * 2048)?;
        let now = wall_time_millis();
        let mut counters = self.counters.lock();
        let counter = |name: &str, count: f64| CatalogMetric::Counter { name: name.into(), tags: BTreeMap::new(), count };
        let mut rows = Vec::with_capacity(5 + erasure_incidents::COUNTERS.len());
        rows.push(counter("rtdb.gc.error", counters.collection_errors.value(now, step)));
        counters.ledger_lists.observe(storage_requests::ledger_lists());
        rows.push(counter(storage_requests::LEDGER_LISTS_TOTAL, counters.ledger_lists.value(now, step)));
        for ((name, total), observed) in erasure_incidents::COUNTERS.into_iter().zip(&mut counters.erasure_incidents) {
            observed.observe(total());
            rows.push(counter(name, observed.value(now, step)));
        }
        counters.ordered_rebuild_refusals.observe(refusals::ordered_index_rebuild_refused());
        rows.push(counter(refusals::ORDERED_INDEX_REBUILD_REFUSED_TOTAL, counters.ordered_rebuild_refusals.value(now, step)));
        counters.writer_equivocations.observe(writer_incidents::writer_equivocated());
        rows.push(counter(writer_incidents::WRITER_EQUIVOCATED_TOTAL, counters.writer_equivocations.value(now, step)));
        counters.suspension_non_erase_records.observe(writer_incidents::suspension_non_erase_record());
        rows.push(counter(writer_incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL, counters.suspension_non_erase_records.value(now, step)));
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for CollectionMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        let mut counters = self.counters.lock();
        counters.collection_errors.poll(now_ms, closing);
        counters.ledger_lists.poll(now_ms, closing);
        for counter in &mut counters.erasure_incidents { counter.poll(now_ms, closing); }
        counters.ordered_rebuild_refusals.poll(now_ms, closing);
        counters.writer_equivocations.poll(now_ms, closing);
        counters.suspension_non_erase_records.poll(now_ms, closing);
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
impl CollectionObserver for CollectionMetrics {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly) {
        self.counters.lock().collection_errors.add(1);
        match table {
            Some(table) => tracing::error!(target: "rtdb_maintenance::gc", table = %table.schema_and_table(), "Garbage collection failed: {error}"),
            None => tracing::error!(target: "rtdb_maintenance::gc", "Garbage collection failed: {error}"),
        }
    }
    fn trie_deleted(&self, elapsed: Duration) {
        if let Some(registry) = self.registry.upgrade() { registry.record_duration(ExecutionTimer::TrieDelete, elapsed); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn registry() -> Arc<Registry> { Registry::new("node-1", MemoryBudget::new(1 << 22)).unwrap() }
    fn counted(rows: &CatalogRows<CatalogMetric>, expected: &str) -> Option<f64> {
        rows.rows().iter().find_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == expected && tags.get("node-id").map(String::as_str) == Some("node-1") => Some(*count),
            _ => None })
    }
    #[test]
    fn collection_failures_are_a_counter_tagged_with_the_node() {
        let registry = registry();
        let (collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        collection.table_failed(None, &crate::closed());
        assert_eq!(counted(&registry.metrics().unwrap(), "rtdb.gc.error"), Some(1.0));
    }
    #[test]
    fn erase_ledger_lists_are_a_counter() {
        let registry = registry();
        let (_collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        assert!(counted(&registry.metrics().unwrap(), storage_requests::LEDGER_LISTS_TOTAL).is_some());
    }
    #[test]
    fn erasure_incidents_are_counters() {
        let registry = registry();
        let (_collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        erasure_incidents::record_puncture_late();
        let rows = registry.metrics().unwrap();
        for incident in [
            erasure_incidents::PUNCTURE_LATE_TOTAL, erasure_incidents::PUNCTURE_UNJUDGED_TOTAL, erasure_incidents::REACHED_PAST_DEADLINE_TOTAL,
            erasure_incidents::LOST_PAGE_TOTAL, erasure_incidents::UNSEALED_TOTAL, erasure_incidents::ISSUER_UNRESOLVED_TOTAL,
            erasure_incidents::DISPOSAL_UNRESOLVED_TOTAL, erasure_incidents::DISPOSAL_AWAITS_DESTROY_TOTAL,
            erasure_incidents::PASS_CONTENDED_TOTAL,
            erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, erasure_incidents::PREDICATE_SPENT_TOTAL,
            erasure_incidents::DROP_UNREADABLE_LATE_TOTAL, erasure_incidents::SUSPENDED_SEGMENT_UNREAD_TOTAL,
        ] {
            assert!(counted(&rows, incident).is_some(), "{incident}");
        }
    }
    #[test]
    fn records_past_a_suspension_fence_that_are_not_erasure_are_a_counter() {
        let registry = registry();
        let (_collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        let before = counted(&registry.metrics().unwrap(), writer_incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL).expect("the counter is published");
        writer_incidents::record_suspension_non_erase_record();
        let after = counted(&registry.metrics().unwrap(), writer_incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL).expect("the counter is published");
        assert!(after >= before + 1.0, "{before} -> {after}");
    }

    #[test]
    fn refused_ordered_index_rebuilds_are_a_counter() {
        let registry = registry();
        let (_collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        let before = counted(&registry.metrics().unwrap(), refusals::ORDERED_INDEX_REBUILD_REFUSED_TOTAL).expect("the counter is published");
        refusals::record_ordered_index_rebuild_refused();
        let after = counted(&registry.metrics().unwrap(), refusals::ORDERED_INDEX_REBUILD_REFUSED_TOTAL).expect("the counter is published");
        assert!(after >= before + 1.0, "{before} -> {after}");
    }
    #[test]
    fn trie_deletes_reach_the_registry_timer() {
        let registry = registry();
        let (collection, _publication) = CollectionMetrics::publish(&registry).unwrap();
        collection.trie_deleted(Duration::from_nanos(10));
        let rows = registry.metrics().unwrap();
        assert!(rows.rows().iter().any(|row| matches!(row, CatalogMetric::Timer { name, count: 1, .. } if name == "xtdb.gc.tries.delete.timer")));
    }
}
