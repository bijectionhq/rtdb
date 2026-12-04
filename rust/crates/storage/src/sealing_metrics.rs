use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use rtdb_metrics::{MetricRegistration, Registry, step::ObservedCounter, wall_time_millis};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_types::{MemoryBudget, MemoryReservation, Result};

/// Process-wide counts of the retried writes a sealing store refused rather than skip, by incident.
pub mod refused_retries {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// The counter's name; its `incident` tag is [`UNSEALED`] or [`KEYRING_RETIRED`].
    pub const NAME: &str = "rtdb.storage.refused_retry";
    /// The existing object was stored unsealed, or does not open under the store's keys.
    pub const UNSEALED: &str = "unsealed";
    /// The existing object is sealed under keys retired or destroyed.
    pub const KEYRING_RETIRED: &str = "keyring_retired";

    static UNSEALED_TOTAL: AtomicU64 = AtomicU64::new(0);
    static KEYRING_RETIRED_TOTAL: AtomicU64 = AtomicU64::new(0);

    pub fn unsealed() -> u64 { UNSEALED_TOTAL.load(Ordering::Relaxed) }
    pub fn keyring_retired() -> u64 { KEYRING_RETIRED_TOTAL.load(Ordering::Relaxed) }
    pub(crate) fn record_unsealed() { UNSEALED_TOTAL.fetch_add(1, Ordering::Relaxed); }
    pub(crate) fn record_keyring_retired() { KEYRING_RETIRED_TOTAL.fetch_add(1, Ordering::Relaxed); }

    /// Every incident with its count, in the order the provider publishes them.
    pub(super) fn totals() -> [(&'static str, u64); 2] { [(UNSEALED, unsealed()), (KEYRING_RETIRED, keyring_retired())] }
}

struct RefusedRetryMetrics { memory: Arc<MemoryBudget>, counters: Mutex<[ObservedCounter; 2]>, _reservation: Arc<MemoryReservation> }
/// Publishes [`refused_retries::NAME`], tagged by incident, for every sealing store in the process.
pub fn register_refused_retries(registry: &Registry) -> Result<MetricRegistration> {
    let reservation = registry.memory().reserve(512)?;
    let now = wall_time_millis();
    registry.register_provider(Arc::new(RefusedRetryMetrics { memory: Arc::clone(registry.memory()), counters: Mutex::new([ObservedCounter::new(now); 2]), _reservation: reservation }))
}
impl RefusedRetryMetrics {
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let now = wall_time_millis();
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
