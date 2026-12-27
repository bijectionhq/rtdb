//! Registration of process metrics independent of the sampler and exporter.

use std::{collections::BTreeMap, sync::Arc};
use rtdb_value::error::Result;
use crate::CatalogMetrics;

/// Whose series a provider's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricScope {
    /// This process's own series: the registry tags each row with its `node-id`.
    Process,
    /// A series every process of a group publishes alike, such as a pool's read followers' bounded read load: its rows
    /// carry the provider's own tags only, so a metric store aggregates the group's points into one series.
    Shared,
}

/// Reads the current process-wide totals, one per series, in registration order.
pub type ObservedTotals = Arc<dyn Fn() -> Vec<u64> + Send + Sync>;

/// Counter series, and the reader of the total of each.
pub struct ObservedCounters { pub series: Vec<ObservedSeries>, pub totals: ObservedTotals }

/// One counter series published from a total its owner accumulates elsewhere.
#[derive(Clone, Debug)]
pub struct ObservedSeries { pub name: &'static str, pub tags: BTreeMap<String, String> }

/// Keeps the provider registered until its owner goes away.
#[must_use]
pub struct MetricRegistration(Option<Box<dyn FnOnce() + Send + Sync>>);

impl MetricRegistration {
    pub fn new(remove: impl FnOnce() + Send + Sync + 'static) -> Self { Self(Some(Box::new(remove))) }
}

impl Drop for MetricRegistration {
    fn drop(&mut self) {
        if let Some(remove) = self.0.take() { remove(); }
    }
}

pub trait Registry: Send + Sync {
    fn register_provider(&self, provider: Arc<dyn CatalogMetrics>, scope: MetricScope) -> Result<MetricRegistration>;
    fn register_observed_counters(
        &self, series: Vec<ObservedSeries>, totals: ObservedTotals, scope: MetricScope,
    ) -> Result<MetricRegistration>;
}

#[test]
fn dropping_the_registration_removes_its_provider_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let removed = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&removed);
    let registration = MetricRegistration::new(move || { count.fetch_add(1, Ordering::SeqCst); });
    assert_eq!(removed.load(Ordering::SeqCst), 0);
    drop(registration);
    assert_eq!(removed.load(Ordering::SeqCst), 1);
}
