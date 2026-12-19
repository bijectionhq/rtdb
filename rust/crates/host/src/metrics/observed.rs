use std::{collections::BTreeMap, sync::Arc};
use parking_lot::Mutex;
use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};
use crate::metrics::{MetricRegistration, MetricScope, Registry, overflow, step::ObservedCounter};

/// Reads the current process-wide totals, one per series, in registration order.
pub(crate) type ObservedTotals = Arc<dyn Fn() -> Vec<u64> + Send + Sync>;

/// One counter series published from a total its owner accumulates elsewhere.
#[derive(Clone, Debug)]
pub(crate) struct ObservedSeries { pub(crate) name: &'static str, pub(crate) tags: BTreeMap<String, String> }

struct ObservedMetrics {
    series: Vec<ObservedSeries>,
    totals: ObservedTotals,
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    counters: Mutex<Vec<ObservedCounter>>,
    memory: Arc<MemoryBudget>,
    _reservation: Arc<MemoryReservation>,
}
impl Registry {
    /// Publishes counters over totals that `totals` reads, such as process-wide atomics owned by another crate.
    /// `totals` must return one value per series, in the order of `series`, and must not block.
    /// `scope` says whether the series are this process's own or shared by its group ([`MetricScope`]).
    pub(crate) fn register_observed_counters(&self, series: Vec<ObservedSeries>, totals: ObservedTotals, scope: MetricScope) -> Result<MetricRegistration> {
        let bytes = series.iter().flat_map(|series| series.tags.iter().map(|(key, value)| key.len().saturating_add(value.len())).chain([series.name.len().saturating_add(64)]))
            .try_fold(512usize, |bytes, more| bytes.checked_add(more)).ok_or_else(overflow)?;
        let reservation = self.memory.reserve(bytes)?;
        let now = self.now_ms();
        let counters = Mutex::new(vec![ObservedCounter::new(now); series.len()]);
        self.register_provider(Arc::new(ObservedMetrics {
            series,
            totals,
            monotonic: Arc::clone(self.monotonic()),
            origin: self.origin(),
            counters,
            memory: Arc::clone(&self.memory),
            _reservation: reservation,
        }), scope)
    }
}
impl ObservedMetrics {
    fn now_ms(&self) -> i64 {
        self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64
    }
    fn observe(&self, counters: &mut [ObservedCounter]) {
        for (counter, total) in counters.iter_mut().zip((self.totals)()) { counter.observe(total); }
    }
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(self.series.len().checked_mul(512).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?)?;
        let now = self.now_ms();
        let mut counters = self.counters.lock();
        self.observe(&mut counters);
        let rows = self.series.iter().zip(counters.iter_mut())
            .map(|(series, counter)| CatalogMetric::Counter { name: series.name.into(), tags: series.tags.clone(), count: counter.value(now, step) })
            .collect();
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for ObservedMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        let mut counters = self.counters.lock();
        self.observe(&mut counters);
        for counter in counters.iter_mut() { counter.poll(now_ms, closing); }
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    #[test]
    fn observed_counters_publish_the_owner_totals_and_unregister_on_drop() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = Registry::new("node", memory, monotonic).unwrap();
            let total = Arc::new(AtomicU64::new(2));
            let read = Arc::clone(&total);
            let registration = registry.register_observed_counters(
                vec![ObservedSeries { name: "rtdb.test.observed", tags: BTreeMap::from([("code".into(), "a".into())]) }],
                Arc::new(move || vec![read.load(Ordering::Relaxed)]),
                MetricScope::Process,
            ).unwrap();
            total.store(5, Ordering::Relaxed);
            let rows = registry.sample().await.unwrap();
            assert!(rows.rows().iter().any(|metric| matches!(metric, CatalogMetric::Counter { name, tags, count } if name == "rtdb.test.observed" && tags["code"] == "a" && *count == 5.0)));
            drop(registration);
            assert!(!registry.metrics().unwrap().rows().iter().any(|metric| metric.name() == "rtdb.test.observed"));
        });
    }
}
