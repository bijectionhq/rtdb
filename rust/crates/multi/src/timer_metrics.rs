use std::{collections::BTreeMap, sync::Arc};

use parking_lot::Mutex;
use rtdb_cell::agent::timer_host::{TIMER_FAILURE_SERIES, timer_failure_totals};
use rtdb_effects::{Monotonic, Tick};
use rtdb_metrics::{MetricRegistration, Registry, step::ObservedCounter};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};

struct TimerMetrics {
    memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    counters: Mutex<[ObservedCounter; TIMER_FAILURE_SERIES]>,
    _reservation: Arc<MemoryReservation>,
}

pub(crate) fn register(registry: &Registry) -> Result<MetricRegistration> {
    let memory = Arc::clone(registry.memory());
    let reservation = memory.reserve(4096)?;
    let now = registry.now_ms();
    registry.register_provider(Arc::new(TimerMetrics {
        memory,
        monotonic: Arc::clone(registry.monotonic()),
        origin: registry.origin(),
        counters: Mutex::new([ObservedCounter::new(now); TIMER_FAILURE_SERIES]),
        _reservation: reservation,
    }))
}

impl TimerMetrics {
    fn rows(&self, step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(TIMER_FAILURE_SERIES * 512)?;
        let mut counters = self.counters.lock();
        let now = self.monotonic.now().saturating_duration_since(self.origin).as_millis().min(i64::MAX as u128) as i64;
        let rows = timer_failure_totals().zip(counters.iter_mut()).map(|((kind, phase, total), counter)| {
            counter.observe(total);
            CatalogMetric::Counter {
                name: "rtdb.timer.failures".into(),
                tags: BTreeMap::from([("kind".into(), kind.into()), ("phase".into(), phase.into())]),
                count: counter.value(now, step),
            }
        }).collect();
        Ok(CatalogRows::new(rows, reservation))
    }
}

#[async_trait::async_trait]
impl CatalogMetrics for TimerMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(false) }

    fn roll_step(&self, now_ms: i64, closing: bool) {
        for ((_, _, total), counter) in timer_failure_totals().zip(self.counters.lock().iter_mut()) {
            counter.observe(total);
            counter.poll(now_ms, closing);
        }
    }

    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { self.rows(true) }
}
