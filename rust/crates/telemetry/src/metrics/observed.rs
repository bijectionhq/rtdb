#[path = "observed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observed_step;

use std::{collections::BTreeMap, sync::Arc};
use parking_lot::Mutex;
use logkeeper_effects::{Monotonic, Tick};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};
use crate::metrics::{MetricRegistration, MetricScope, Registry, overflow, registry_step::clock_ms, step::ObservedCounter};

/// Reads the current process-wide totals, one per series, in registration order.
pub type ObservedTotals = Arc<dyn Fn() -> Vec<u64> + Send + Sync>;

/// Counter series, and the reader of the total of each.
pub struct ObservedCounters { pub series: Vec<ObservedSeries>, pub totals: ObservedTotals }

/// One counter series published from a total its owner accumulates elsewhere.
#[derive(Clone, Debug)]
pub struct ObservedSeries { pub name: &'static str, pub tags: BTreeMap<String, String> }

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
    pub fn register_observed_counters(&self, series: Vec<ObservedSeries>, totals: ObservedTotals, scope: MetricScope) -> Result<MetricRegistration> {
        let reservation = self.memory.reserve(series.iter().try_fold(512, with_series).ok_or_else(overflow)?)?;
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
/// The bytes of a provider with one more series.
fn with_series(bytes: usize, series: &ObservedSeries) -> Option<usize> {
    let tagged = series.tags.iter().try_fold(bytes, |bytes, (key, value)| observed_step::with_tag(bytes, key.len(), value.len()))?;
    observed_step::with_series(tagged, series.name.len())
}
impl ObservedMetrics {
    fn now_ms(&self) -> i64 {
        clock_ms(self.monotonic.now().saturating_duration_since(self.origin).as_millis())
    }
    fn observe(&self, counters: &mut [ObservedCounter]) {
        for (counter, total) in counters.iter_mut().zip((self.totals)()) { counter.observe(total); }
    }
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(observed_step::reading_bytes(self.series.len()).ok_or_else(overflow)?)?;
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
