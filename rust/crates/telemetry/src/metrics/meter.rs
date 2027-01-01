//! The registry's [`MeterProvider`]: typed instruments a component registers once, records on without taking the
//! registry's locks, and deregisters by dropping its handle.
//!
//! Each instrument retains its own charge on the registry's budget for as long as it is registered, and every
//! scrape lists it as this process's series, tagged with its `node-id`.

#[path = "meter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod meter_step;
use meter_step as step;

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use parking_lot::Mutex;
use rtdb_budget::memory::MemoryReservation;
use bijection_effects::{Monotonic, Tick};
use rtdb_observe::{
    CatalogMetric, CounterCell, CounterHandle, GaugeCell, GaugeHandle, InstrumentDescriptor, MeterProvider, TimerCell,
    TimerHandle,
};
use rtdb_value::error::{Anomaly, Result};

use crate::metrics::{Registry, histogram, overflow, step::ObservedCounter, timer_metric};

/// What one registered instrument exports.
enum Meter {
    /// The handle adds to `total`; `step` follows it into sixty-second steps at each scrape and rollover.
    Counter { total: Arc<AtomicU64>, step: ObservedCounter },
    Gauge { value: Arc<AtomicI64> },
    Timer { timer: Arc<Mutex<histogram::Timer>> },
}

struct Instrument {
    descriptor: InstrumentDescriptor,
    meter: Meter,
    _reservation: Arc<MemoryReservation>,
}

fn descriptor_size(descriptor: &InstrumentDescriptor) -> Option<usize> {
    descriptor.labels.iter().try_fold(descriptor.name.as_str().len(), |bytes, (key, value)| {
        step::with_label(bytes, key.len(), value.len())
    })
}

/// The instruments registered through [`MeterProvider`], by registration.
#[derive(Default)]
pub(crate) struct Meters {
    next: u64,
    entries: BTreeMap<u64, Instrument>,
}

fn read_timer(timer: &mut histogram::Timer, now_ms: i64, step: bool) -> histogram::Snapshot {
    let read = step::timer_reader::<fn(&mut histogram::Timer, i64) -> histogram::Snapshot>(
        step, histogram::Timer::step_snapshot, histogram::Timer::snapshot,
    );
    read(timer, now_ms)
}

impl Meters {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The name and label bytes every registered instrument's row copies.
    pub(crate) fn label_bytes(&self) -> Result<usize> {
        self.entries
            .values()
            .try_fold(0usize, |bytes, instrument| step::scrape_bytes(bytes, descriptor_size(&instrument.descriptor)))
            .ok_or_else(overflow)
    }

    /// Appends one row per instrument, its labels joined by `tags`.
    pub(crate) fn rows(&mut self, now_ms: i64, step: bool, tags: &BTreeMap<String, String>, rows: &mut Vec<CatalogMetric>) {
        for instrument in self.entries.values_mut() {
            let name = instrument.descriptor.name.as_str().to_owned();
            let mut labels = instrument.descriptor.labels.clone();
            labels.extend(tags.iter().map(|(key, value)| (key.clone(), value.clone())));
            rows.push(match &mut instrument.meter {
                Meter::Counter { total, step: counter } => {
                    counter.observe(total.load(Ordering::Relaxed));
                    CatalogMetric::Counter { name, tags: labels, count: counter.value(now_ms, step) }
                }
                Meter::Gauge { value } => CatalogMetric::Gauge {
                    name, tags: labels, unit: None, value: value.load(Ordering::Relaxed) as f64,
                },
                Meter::Timer { timer } => {
                    let snapshot = read_timer(&mut timer.lock(), now_ms, step);
                    timer_metric(name, labels, snapshot)
                }
            });
        }
    }

    /// Advances every counter and timer step; gauges have none.
    pub(crate) fn roll_step(&mut self, now_ms: i64, closing: bool) {
        for instrument in self.entries.values_mut() {
            match &mut instrument.meter {
                Meter::Counter { total, step } => {
                    step.observe(total.load(Ordering::Relaxed));
                    step.poll(now_ms, closing);
                }
                Meter::Gauge { .. } => {}
                Meter::Timer { timer } => timer.lock().roll_step(now_ms, closing),
            }
        }
    }
}

/// One instrument's place in its registry; deregistering after the registry is gone does nothing.
struct Registration {
    meters: Weak<Mutex<Meters>>,
    id: u64,
}

impl Registration {
    fn deregister(&self) {
        let Some(meters) = self.meters.upgrade() else { return };
        let removed = meters.lock().entries.remove(&self.id);
        drop(removed);
    }
}

struct Counter {
    total: Arc<AtomicU64>,
    registration: Registration,
}

impl CounterCell for Counter {
    fn add(&self, delta: u64) {
        self.total.fetch_add(delta, Ordering::Relaxed);
    }

    fn deregister(&self) {
        self.registration.deregister();
    }
}

struct Gauge {
    value: Arc<AtomicI64>,
    registration: Registration,
}

impl GaugeCell for Gauge {
    fn set(&self, value: i64) {
        self.value.store(value, Ordering::Relaxed);
    }

    fn deregister(&self) {
        self.registration.deregister();
    }
}

struct Timer {
    timer: Arc<Mutex<histogram::Timer>>,
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    registration: Registration,
}

impl TimerCell for Timer {
    fn record(&self, elapsed: Duration) {
        let now_ms = step::timer_ms(self.monotonic.now().saturating_duration_since(self.origin).as_millis());
        self.timer.lock().record(elapsed, now_ms);
    }

    fn deregister(&self) {
        self.registration.deregister();
    }
}

impl Registry {
    /// Charges the instrument's descriptor and `retained` bytes, then builds and lists its meter.
    /// A descriptor already registered is refused, so one series never has two writers.
    fn register_meter<T>(
        &self,
        descriptor: InstrumentDescriptor,
        retained: usize,
        build: impl FnOnce(i64) -> (Meter, T),
    ) -> Result<(T, Registration)> {
        let bytes = descriptor_size(&descriptor)
            .and_then(|labels| step::registration_bytes(labels, retained))
            .ok_or_else(overflow)?;
        let reservation = self.memory().reserve(bytes)?;
        let (meter, cell) = build(self.now_ms());
        let mut meters = self.meters.lock();
        if meters.entries.values().any(|instrument| instrument.descriptor == descriptor) {
            return Err(Anomaly::from_code(
                crate::metrics::errors::DUPLICATE_INSTRUMENT,
                format!("Instrument {} is already registered with labels {:?}", descriptor.name.as_str(), descriptor.labels),
            ));
        }
        let id = meters.next;
        meters.next = step::next_registration(id).ok_or_else(overflow)?;
        meters.entries.insert(id, Instrument { descriptor, meter, _reservation: reservation });
        Ok((cell, Registration { meters: Arc::downgrade(&self.meters), id }))
    }
}

impl MeterProvider for Registry {
    fn register_counter(&self, descriptor: InstrumentDescriptor) -> Result<CounterHandle> {
        let (total, registration) = self.register_meter(descriptor, 0, |now_ms| {
            let total = Arc::new(AtomicU64::new(0));
            (Meter::Counter { total: Arc::clone(&total), step: ObservedCounter::new(now_ms) }, total)
        })?;
        Ok(CounterHandle::new(Arc::new(Counter { total, registration })))
    }

    fn register_gauge(&self, descriptor: InstrumentDescriptor) -> Result<GaugeHandle> {
        let (value, registration) = self.register_meter(descriptor, 0, |_| {
            let value = Arc::new(AtomicI64::new(0));
            (Meter::Gauge { value: Arc::clone(&value) }, value)
        })?;
        Ok(GaugeHandle::new(Arc::new(Gauge { value, registration })))
    }

    fn register_timer(&self, descriptor: InstrumentDescriptor) -> Result<TimerHandle> {
        let (timer, registration) = self.register_meter(descriptor, histogram::Timer::RETAINED_BYTES, |now_ms| {
            let timer = Arc::new(Mutex::new(histogram::Timer::new(now_ms)));
            (Meter::Timer { timer: Arc::clone(&timer) }, timer)
        })?;
        Ok(TimerHandle::new(Arc::new(Timer {
            timer,
            monotonic: Arc::clone(self.monotonic()),
            origin: self.origin(),
            registration,
        })))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_observe::{CatalogMetrics, MetricName, ReplicaFamilyTimers};

    use super::*;

    fn descriptor(name: &str) -> InstrumentDescriptor {
        InstrumentDescriptor::new(MetricName::parse(name).unwrap())
    }

    fn row<'a>(rows: &'a [CatalogMetric], name: &str) -> Option<&'a CatalogMetric> {
        rows.iter().find(|row| row.name() == name)
    }

    #[test]
    fn registered_instruments_are_listed_with_their_labels_and_node_id() {
        let det = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
        let registry = Registry::new("node", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let counter = registry.register_counter(descriptor("rtdb.test.requests").with_label("route", "read")).unwrap();
        let gauge = registry.register_gauge(descriptor("rtdb.test.depth")).unwrap();
        let timer = registry.register_timer(descriptor("rtdb.test.latency")).unwrap();
        counter.increment();
        counter.add(4);
        gauge.set(-3);
        timer.record(Duration::from_micros(250));
        let rows = registry.metrics().unwrap();
        let Some(CatalogMetric::Counter { tags, count, .. }) = row(rows.rows(), "rtdb.test.requests") else { panic!("counter row") };
        assert_eq!((tags["route"].as_str(), tags["node-id"].as_str(), *count), ("read", "node", 5.0));
        assert!(matches!(row(rows.rows(), "rtdb.test.depth"), Some(CatalogMetric::Gauge { value, unit: None, .. }) if *value == -3.0));
        assert!(matches!(row(rows.rows(), "rtdb.test.latency"), Some(CatalogMetric::Timer { count: 1, total_ns, .. }) if *total_ns == 250_000.0));
    }

    #[test]
    fn counters_and_timers_step_by_the_minute_and_keep_their_totals() {
        let det = DeterministicEffects::new(Seed(6), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let registry = Registry::new("node", MemoryBudget::new(1 << 22), Arc::clone(&monotonic)).unwrap();
            let counter = registry.register_counter(descriptor("rtdb.test.requests")).unwrap();
            let timer = registry.register_timer(descriptor("rtdb.test.latency")).unwrap();
            counter.add(3);
            timer.record(Duration::from_nanos(500));
            monotonic.sleep(Duration::from_secs(61)).await;
            registry.roll_step(registry.now_ms(), false);
            counter.add(2);
            let step = registry.sample_step().await.unwrap();
            assert!(matches!(row(step.rows(), "rtdb.test.requests"), Some(CatalogMetric::Counter { count, .. }) if *count == 3.0));
            assert!(matches!(row(step.rows(), "rtdb.test.latency"), Some(CatalogMetric::Timer { count: 1, .. })));
            let totals = registry.sample().await.unwrap();
            assert!(matches!(row(totals.rows(), "rtdb.test.requests"), Some(CatalogMetric::Counter { count, .. }) if *count == 5.0));
            registry.roll_step(registry.now_ms(), true);
            let closing = registry.sample_step().await.unwrap();
            assert!(matches!(row(closing.rows(), "rtdb.test.requests"), Some(CatalogMetric::Counter { count, .. }) if *count == 2.0));
            assert!(matches!(row(closing.rows(), "rtdb.test.latency"), Some(CatalogMetric::Timer { count: 0, .. })));
        });
    }

    #[test]
    fn dropping_a_handle_deregisters_its_series_and_releases_its_charge() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let baseline = memory.used_bytes();
        let timer = registry.register_timer(descriptor("rtdb.test.latency")).unwrap();
        let gauge = registry.register_gauge(descriptor("rtdb.test.depth")).unwrap();
        assert!(memory.used_bytes() >= baseline + histogram::Timer::RETAINED_BYTES);
        drop(timer);
        drop(gauge);
        assert_eq!(memory.used_bytes(), baseline);
        let rows = registry.metrics().unwrap();
        assert!(row(rows.rows(), "rtdb.test.latency").is_none());
        assert!(row(rows.rows(), "rtdb.test.depth").is_none());
        drop(rows);
        let outliving = registry.register_counter(descriptor("rtdb.test.requests")).unwrap();
        drop(registry);
        outliving.increment();
        drop(outliving);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_duplicate_descriptor_is_refused_until_the_first_handle_drops() {
        let det = DeterministicEffects::new(Seed(8), FaultPlan::empty()).unwrap();
        let registry = Registry::new("node", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let first = registry.register_counter(descriptor("rtdb.test.requests").with_label("route", "read")).unwrap();
        let error = registry.register_counter(descriptor("rtdb.test.requests").with_label("route", "read")).err().expect("duplicate refused");
        assert_eq!(error.code, crate::metrics::errors::DUPLICATE_INSTRUMENT);
        let _other_route = registry.register_counter(descriptor("rtdb.test.requests").with_label("route", "write")).unwrap();
        drop(first);
        let _again = registry.register_counter(descriptor("rtdb.test.requests").with_label("route", "read")).unwrap();
    }

    #[test]
    fn registration_beyond_the_budget_is_refused_and_lists_nothing() {
        let det = DeterministicEffects::new(Seed(9), FaultPlan::empty()).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let _ballast = memory.reserve(memory.available_bytes() - 1024).unwrap();
        assert!(registry.register_timer(descriptor("rtdb.test.latency")).is_err());
        drop(_ballast);
        assert!(row(registry.metrics().unwrap().rows(), "rtdb.test.latency").is_none());
    }

    #[test]
    fn replica_family_timers_record_one_labelled_series_per_family() {
        let det = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        let registry = Registry::new("node", MemoryBudget::new(1 << 24), Arc::clone(det.effects().monotonic())).unwrap();
        let timers = ReplicaFamilyTimers::register(&*registry, "db1", &["rtdb.history.v1.Data", "rtdb.history.v1.Catalog"]).unwrap();
        timers.record("rtdb.history.v1.Data", Duration::from_millis(3));
        timers.record("rtdb.history.v1.Unknown", Duration::from_millis(3));
        let rows = registry.metrics().unwrap();
        let families: BTreeMap<_, _> = rows.rows().iter().filter_map(|row| match row {
            CatalogMetric::Timer { name, tags, count, .. } if name == "rtdb.replica.family.process" => {
                assert_eq!((tags["database"].as_str(), tags["node-id"].as_str()), ("db1", "node"));
                Some((tags["family"].clone(), *count))
            }
            _ => None,
        }).collect();
        assert_eq!(families, BTreeMap::from([("rtdb.history.v1.Catalog".to_owned(), 0), ("rtdb.history.v1.Data".to_owned(), 1)]));
        drop(rows);
        drop(timers);
        assert!(row(registry.metrics().unwrap().rows(), "rtdb.replica.family.process").is_none());
    }
}
