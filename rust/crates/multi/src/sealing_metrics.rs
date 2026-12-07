use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use rtdb_effects::{Monotonic, Tick};
use rtdb_metrics::{MetricRegistration, Registry, step::ObservedCounter};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};

use rtdb_unit_store::sealing_metrics::refused_retries;

struct RefusedRetryMetrics { memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>, origin: Tick, counters: Mutex<[ObservedCounter; 2]>, _reservation: Arc<MemoryReservation> }
/// Publishes [`refused_retries::NAME`], tagged by incident, for every sealing store in the process.
pub fn register_refused_retries(registry: &Registry) -> Result<MetricRegistration> {
    let reservation = registry.memory().reserve(512)?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(RefusedRetryMetrics { memory: Arc::clone(registry.memory()), monotonic: Arc::clone(registry.monotonic()), origin: registry.origin(), counters: Mutex::new([ObservedCounter::new(now); 2]), _reservation: reservation }))
}
impl RefusedRetryMetrics {
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let now = self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64;
        let mut counters = self.counters.lock();
        let rows: Vec<_> = refused_retries::totals().into_iter().zip(counters.iter_mut()).map(|((incident, total), counter)| {
            counter.observe(total);
            CatalogMetric::Counter { name: refused_retries::NAME.into(), tags: BTreeMap::from([("incident".into(), incident.into())]), count: counter.value(now, step) }
        }).collect();
        Ok(CatalogRows::new(rows, reservation))
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for RefusedRetryMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        let totals = refused_retries::totals();
        for (counter, (_, total)) in self.counters.lock().iter_mut().zip(totals) {
            counter.observe(total);
            counter.poll(now_ms, closing);
        }
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
