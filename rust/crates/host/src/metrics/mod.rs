//! Runtime metrics and trace recordings.

pub(crate) mod histogram;
mod accept;
mod awaited_births;
pub(crate) use awaited_births::register_awaited_births;
mod due_failures;
pub(crate) use due_failures::register_due_failures;
mod pending_retirements;
pub(crate) use pending_retirements::register_pending_retirements;
mod root_sizes;
pub(crate) use root_sizes::register_root_sizes;
mod row_dues;
pub(crate) use row_dues::register_row_dues;
mod untaken_jobs;
pub(crate) use untaken_jobs::register_untaken_jobs;
mod key_home;
pub(crate) use key_home::{register_key_home, register_second_key_bucket};
mod keeper_premises;
pub(crate) use keeper_premises::{register_destroyed_store_answers, register_wall_gap};
mod writer_key;
pub(crate) use writer_key::register_writer_key;
mod incidents;
mod meter;
pub(crate) mod trace;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;
pub(crate) mod step;
mod processor;
mod observed;
pub(crate) mod errors;
pub(crate) use incidents::UNREGISTERED_INCIDENT_TOTAL;
pub(crate) use observed::{ObservedSeries, ObservedTotals};
pub(crate) use trace::{
    OTLP_PROTOBUF_CONTENT_TYPE, OtlpAnyValue, OtlpExportTracePartialSuccess, OtlpExportTraceRequest,
    OtlpExportTraceResponse, OtlpInstrumentationScope, OtlpKeyValue, OtlpResource, OtlpResourceSpans,
    OtlpScopeSpans, OtlpSpan, OtlpValue, TraceReceiver, TraceRecord, TraceRecorder,
    TraceStats, decode_trace_response,
};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use trace::{decode_trace_request, encode_trace_response};

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use parking_lot::Mutex;
use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows, ConnectionEvent, ExecutionError, ExecutionObserver, ExecutionTimer};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

struct Counters { query_errors: step::Counter, query_warnings: step::Counter, transaction_errors: step::Counter, durable_commit_clock_invalid: step::Counter, staged_commit_clock_invalid: step::Counter, connections: [step::Counter; 3], memory_refused: step::ObservedCounter }
impl Counters {
    /// `memory_refused` is the root budget's refusal total at `now`.
    fn roll(&mut self, now: i64, closing: bool, memory_refused: u64) {
        self.memory_refused.observe(memory_refused);
        self.memory_refused.poll(now, closing);
        for counter in [&mut self.query_errors, &mut self.query_warnings, &mut self.transaction_errors, &mut self.durable_commit_clock_invalid, &mut self.staged_commit_clock_invalid].into_iter().chain(self.connections.iter_mut()) { counter.poll(now, closing); }
    }
}
const SAMPLE_SHARDS: usize = 16;
const SHARD_SAMPLES: usize = 256;
#[derive(Clone, Copy)]
struct Sample { timer: usize, elapsed: Duration, now_ms: i64 }
/// Durations recorded on the threads sharing this shard and not yet applied to the timers.
#[repr(align(128))]
struct Shard(Mutex<Vec<Sample>>);
static NEXT_SHARD: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
fn shard_index() -> usize {
    thread_local! { static SHARD: usize = registry_step::shard_of(NEXT_SHARD.fetch_add(1, std::sync::atomic::Ordering::Relaxed), SAMPLE_SHARDS); }
    SHARD.with(|shard| *shard)
}
struct State { timers: Vec<histogram::Timer>, counters: Counters, pending: Vec<Sample> }
impl State {
    /// Applies every shard's samples in the order of their clock readings, as a lock taken per sample would have.
    #[allow(clippy::indexing_slicing, reason = "There is a timer for every `ExecutionTimer`, and a sample holds the index of one.")]
    fn absorb(&mut self, shards: &[Shard]) {
        for shard in shards { self.pending.extend(shard.0.lock().drain(..)); }
        self.pending.sort_unstable_by_key(|sample| sample.now_ms);
        for sample in self.pending.drain(..) { self.timers[sample.timer].record(sample.elapsed, sample.now_ms); }
    }
}
/// Whose series a provider's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetricScope {
    /// This process's own series: the registry tags each row with its `node-id`.
    Process,
    /// A series every process of a group publishes alike, such as a pool's read followers' bounded read load: its rows
    /// carry the provider's own tags only, so a metric store aggregates the group's points into one series.
    Shared,
}
struct Provider { value: Arc<dyn CatalogMetrics>, scope: MetricScope, _reservation: Arc<MemoryReservation> }
#[derive(Default)]
struct Providers { next: u64, entries: BTreeMap<u64, Provider> }

pub(crate) struct MetricRegistration { providers: Arc<Mutex<Providers>>, id: u64 }
impl Drop for MetricRegistration { fn drop(&mut self) { self.providers.lock().entries.remove(&self.id); } }

pub(crate) struct Registry {
    node_id: String,
    memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    state: Mutex<State>,
    shards: Box<[Shard]>,
    processor: Mutex<processor::CpuSampler>,
    _reservation: Arc<MemoryReservation>,
    providers: Arc<Mutex<Providers>>,
    meters: Arc<Mutex<meter::Meters>>,
}
impl Registry {
    /// Registry allocations and returned catalog snapshots share the supplied execution budget.
    /// Step windows roll on the injected [`Monotonic`] timeline.
    /// Callbacks allocate no metric names or labels; source registrations retain their own charges until removed.
    pub(crate) fn new(node_id: &str, memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>) -> Result<Arc<Self>> {
        let samples = registry_step::sample_bytes(SAMPLE_SHARDS * SHARD_SAMPLES, std::mem::size_of::<Sample>(), SAMPLE_SHARDS, std::mem::size_of::<Shard>()).ok_or_else(overflow)?;
        let reservation = memory.reserve(registry_step::registry_bytes(std::mem::size_of::<Self>(), ExecutionTimer::ALL.len(), histogram::Timer::RETAINED_BYTES, node_id.len(), samples).ok_or_else(overflow)?)?;
        let origin = monotonic.now();
        let now = 0i64;
        Ok(Arc::new(Self { node_id: node_id.to_owned(), memory, monotonic, origin,
            state: Mutex::new(State { timers: ExecutionTimer::ALL.iter().map(|_| histogram::Timer::new(now)).collect(), counters: Counters { query_errors: step::Counter::new(now), query_warnings: step::Counter::new(now), transaction_errors: step::Counter::new(now), durable_commit_clock_invalid: step::Counter::new(now), staged_commit_clock_invalid: step::Counter::new(now), connections: [step::Counter::new(now); 3], memory_refused: step::ObservedCounter::new(now) }, pending: Vec::with_capacity(SAMPLE_SHARDS * SHARD_SAMPLES) }),
            shards: (0..SAMPLE_SHARDS).map(|_| Shard(Mutex::new(Vec::with_capacity(SHARD_SAMPLES)))).collect(), processor: Mutex::new(processor::CpuSampler::new(origin)), _reservation: reservation, providers: Arc::new(Mutex::new(Providers::default())), meters: Arc::new(Mutex::new(meter::Meters::default())),
        }))
    }
    /// Elapsed milliseconds since this registry was created, measured on its [`Monotonic`] port.
    pub(crate) fn now_ms(&self) -> i64 {
        registry_step::clock_ms(self.monotonic.now().saturating_duration_since(self.origin).as_millis())
    }
    pub(crate) fn monotonic(&self) -> &Arc<dyn Monotonic> { &self.monotonic }
    pub(crate) fn origin(&self) -> Tick { self.origin }
    /// The budget every provider registered here charges its rows and registrations to.
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub(crate) fn node_id(&self) -> &str { &self.node_id }
    fn tags(&self) -> BTreeMap<String, String> { BTreeMap::from([("node-id".into(), self.node_id.clone())]) }
    fn counter(&self, name: &str, count: f64) -> CatalogMetric { CatalogMetric::Counter { name: name.into(), tags: self.tags(), count } }
    fn gauge(&self, name: &str, value: f64) -> CatalogMetric { CatalogMetric::Gauge { name: name.into(), tags: self.tags(), unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value } }
    /// The provider must not sample or roll this registry recursively, mutate its registrations during rollover, or retain its node through a strong ownership cycle.
    /// Keep the returned guard for the provider's region; dropping it unregisters future observations.
    /// `scope` says whether its rows are this process's series or a series its group shares.
    pub(crate) fn register_provider(&self, provider: Arc<dyn CatalogMetrics>, scope: MetricScope) -> Result<MetricRegistration> {
        let reservation = self.memory.reserve(512)?;
        let mut providers = self.providers.lock();
        let id = providers.next; providers.next = registry_step::next_registration(id).ok_or_else(overflow)?;
        providers.entries.insert(id, Provider { value: provider, scope, _reservation: reservation });
        Ok(MetricRegistration { providers: Arc::clone(&self.providers), id })
    }
}
impl ExecutionObserver for Registry {
    fn start_timer(self: Arc<Self>, timer: ExecutionTimer) -> Option<Box<dyn Send + Sync>> {
        struct Sample { registry: Arc<Registry>, timer: ExecutionTimer, started: Tick }
        impl Drop for Sample {
            fn drop(&mut self) {
                let elapsed = self.registry.monotonic.now().saturating_duration_since(self.started);
                self.registry.record_duration(self.timer, elapsed);
            }
        }
        let started = self.monotonic.now();
        Some(Box::new(Sample { registry: self, timer, started }))
    }

    fn record_duration(&self, timer: ExecutionTimer, elapsed: Duration) {
        let sample = Sample { timer: timer.index(), elapsed, now_ms: self.now_ms() };
        #[allow(clippy::indexing_slicing, reason = "There are `SAMPLE_SHARDS` shards, and the index stays below that.")]
        let shard = &self.shards[shard_index()];
        loop {
            let mut pending = shard.0.lock();
            if registry_step::has_room(pending.len(), SHARD_SAMPLES) { pending.push(sample); return; }
            drop(pending);
            self.state.lock().absorb(&self.shards);
        }
    }
    fn record_error(&self, error: ExecutionError) {
        let mut state = self.state.lock();
        let count = match error { ExecutionError::Query => &mut state.counters.query_errors, ExecutionError::Transaction => &mut state.counters.transaction_errors };
        count.add(1);
    }
    fn record_query_warning(&self) { self.state.lock().counters.query_warnings.add(1); }
    fn connection_event(&self, event: ConnectionEvent) {
        let mut state = self.state.lock();
        let [opened, cancelled, refused] = &mut state.counters.connections;
        let counter = match event { ConnectionEvent::Opened => opened, ConnectionEvent::Cancelled => cancelled, ConnectionEvent::Refused => refused };
        counter.add(1);
    }
    fn record_durable_commit_lag(&self, lag: Option<Duration>) {
        match lag {
            Some(lag) => self.record_duration(ExecutionTimer::DurableCommitLag, lag),
            None => self.state.lock().counters.durable_commit_clock_invalid.add(1),
        }
    }
    fn record_staged_commit_lag(&self, lag: Option<Duration>) {
        match lag {
            Some(lag) => self.record_duration(ExecutionTimer::StagedCommitLag, lag),
            None => self.state.lock().counters.staged_commit_clock_invalid.add(1),
        }
    }
}

impl Registry {
    fn provider_snapshot(&self) -> Result<(Vec<(Arc<dyn CatalogMetrics>, MetricScope)>, Arc<MemoryReservation>)> {
        let providers = self.providers.lock();
        let reservation = self.memory.reserve(registry_step::snapshot_bytes(providers.entries.len()).ok_or_else(overflow)?)?;
        Ok((providers.entries.values().map(|provider| (Arc::clone(&provider.value), provider.scope)).collect(), reservation))
    }
    fn metric_rows(&self, provided: &[(CatalogRows<CatalogMetric>, MetricScope)], step: bool) -> Result<CatalogRows<CatalogMetric>> {
        let provided_size = provided_size(provided)?;
        let mut meters = self.meters.lock();
        let (count, reservation) = self.reserve_rows(provided_size, &meters)?;
        let allocated = self.memory.used_bytes();
        let peak = self.memory.peak_bytes();
        let mut rows = Vec::with_capacity(count);
        let now = self.execution_rows(step, &mut rows);
        meters.rows(now, step, &self.tags(), &mut rows);
        drop(meters);
        self.memory_rows(allocated, peak, &mut rows);
        self.processor_rows(&mut rows);
        self.provided_rows(provided, &mut rows);
        retain_first_series(&mut rows);
        Ok(CatalogRows::new(rows, reservation))
    }
    /// Reserves the rows of one snapshot before any is allocated, and answers how many there are at most.
    fn reserve_rows(&self, (provided_count, provided_bytes): (usize, usize), meters: &meter::Meters) -> Result<(usize, Arc<MemoryReservation>)> {
        let count = registry_step::row_count(ExecutionTimer::ALL.len(), meters.len(), provided_count).ok_or_else(overflow)?;
        let bound = registry_step::rows_bytes(count, self.node_id.len(), provided_bytes, meters.label_bytes()?).ok_or_else(overflow)?;
        Ok((count, self.memory.reserve(bound)?))
    }
    /// The timers and counters of the execution state, read under one lock at the time that is answered.
    fn execution_rows(&self, step: bool, rows: &mut Vec<CatalogMetric>) -> i64 {
        let mut state = self.state.lock();
        state.absorb(&self.shards);
        let now = self.now_ms();
        for (timer, value) in ExecutionTimer::ALL.into_iter().zip(&mut state.timers) {
            let snapshot = if step { value.step_snapshot(now) } else { value.snapshot(now) };
            rows.push(timer_metric(timer.name().into(), self.tags(), snapshot));
        }
        self.counter_rows(&mut state.counters, now, step, rows);
        now
    }
    fn counter_rows(&self, counters: &mut Counters, now: i64, step: bool, rows: &mut Vec<CatalogMetric>) {
        rows.push(self.counter("query.error", counters.query_errors.value(now, step)));
        rows.push(self.counter("query.warning", counters.query_warnings.value(now, step)));
        rows.push(self.counter("tx.error", counters.transaction_errors.value(now, step)));
        rows.push(self.counter("rtdb.replica.commit.clock_invalid", counters.durable_commit_clock_invalid.value(now, step)));
        rows.push(self.counter("rtdb.replica.commit.staged_clock_invalid", counters.staged_commit_clock_invalid.value(now, step)));
        for (name, count) in ["pgwire.total_connections", "pgwire.cancelled_connections", "pgwire.connections_refused"].into_iter().zip(&mut counters.connections) { rows.push(self.counter(name, count.value(now, step))); }
        counters.memory_refused.observe(self.memory.refused_count());
        rows.push(self.counter("rtdb.allocator.root.memory.refused", counters.memory_refused.value(now, step)));
    }
    fn memory_rows(&self, allocated: usize, peak: usize, rows: &mut Vec<CatalogMetric>) {
        rows.push(self.gauge("rtdb.allocator.root.memory.allocated", allocated as f64));
        rows.push(self.gauge("rtdb.allocator.root.memory.peak", peak as f64));
        rows.push(self.gauge("rtdb.allocator.root.memory.limit", self.memory.limit_bytes() as f64));
    }
    fn processor_rows(&self, rows: &mut Vec<CatalogMetric>) {
        let processors = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        rows.push(CatalogMetric::Gauge { name: "system.cpu.count".into(), tags: self.tags(), unit: None, value: processors as f64 });
        let reading = self.processor.lock().read(self.monotonic.now(), processors);
        for (name, value) in [("system.cpu.usage", reading.system_cpu_usage), ("process.cpu.usage", reading.process_cpu_usage), ("system.load.average.1m", reading.load_average)] {
            rows.push(CatalogMetric::Gauge { name: name.into(), tags: self.tags(), unit: None, value: value.unwrap_or(f64::NAN) });
        }
    }
    /// The rows of the providers, each tagged as its scope says.
    fn provided_rows(&self, provided: &[(CatalogRows<CatalogMetric>, MetricScope)], rows: &mut Vec<CatalogMetric>) {
        for (metric, scope) in provided.iter().flat_map(|(rows, scope)| rows.rows().iter().map(move |row| (row, *scope))) {
            let mut metric = metric.clone();
            let tags = match &mut metric { CatalogMetric::Timer { tags, .. } | CatalogMetric::DistributionSummary { tags, .. } | CatalogMetric::Gauge { tags, .. } | CatalogMetric::Counter { tags, .. } => tags };
            match scope {
                MetricScope::Process => { tags.insert("node-id".into(), self.node_id.clone()); }
                MetricScope::Shared => {}
            }
            rows.push(metric);
        }
    }
}
#[async_trait::async_trait]
impl CatalogMetrics for Registry {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let (providers, _provider_charge) = self.provider_snapshot()?;
        let provided = providers.iter().map(|(provider, scope)| Ok((provider.metrics()?, *scope))).collect::<Result<Vec<_>>>()?;
        self.metric_rows(&provided, false)
    }
    async fn sample(&self) -> Result<CatalogRows<CatalogMetric>> {
        let (providers, _provider_charge) = self.provider_snapshot()?;
        let mut provided = Vec::with_capacity(providers.len());
        for (provider, scope) in providers { provided.push((provider.sample().await?, scope)); }
        self.metric_rows(&provided, false)
    }
    fn roll_step(&self, now_ms: i64, closing: bool) {
        { let mut state = self.state.lock(); state.absorb(&self.shards); for timer in &mut state.timers { timer.roll_step(now_ms, closing); } state.counters.roll(now_ms, closing, self.memory.refused_count()); }
        self.meters.lock().roll_step(now_ms, closing);
        for provider in self.providers.lock().entries.values() { provider.value.roll_step(now_ms, closing); }
    }
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> {
        let (providers, _provider_charge) = self.provider_snapshot()?;
        let mut provided = Vec::with_capacity(providers.len());
        for (provider, scope) in providers { provided.push((provider.sample_step().await?, scope)); }
        self.metric_rows(&provided, true)
    }
}
fn timer_metric(name: String, tags: BTreeMap<String, String>, snapshot: histogram::Snapshot) -> CatalogMetric {
    CatalogMetric::Timer { name, tags, cumulative_buckets: snapshot.buckets, count: snapshot.count, total_ns: snapshot.total, percentiles_ns: snapshot.percentiles,
        mean_ns: Some(snapshot.mean), max_ns: Some(snapshot.maximum), p75_ns: Some(snapshot.percentiles[0] as i64), p95_ns: Some(snapshot.percentiles[2] as i64),
        p99_ns: Some(snapshot.percentiles[4] as i64), p999_ns: Some(snapshot.percentiles[5] as i64) }
}
/// Keeps the first row of each series (name and tags), so a provider never shadows a series listed before it.
/// One pass over borrowed keys, with no name or tag copies.
fn retain_first_series(rows: &mut Vec<CatalogMetric>) {
    let mut seen = HashSet::with_capacity(rows.len());
    let first: Vec<bool> = rows.iter().map(|row| seen.insert((row.name(), row.tags()))).collect();
    drop(seen);
    let mut first = first.into_iter();
    rows.retain(|_| first.next().unwrap_or(false));
}
fn metric_bytes(metric: &CatalogMetric) -> Result<usize> {
    let named = registry_step::named_row_bytes(metric.name().len()).ok_or_else(overflow)?;
    metric.tags().iter().try_fold(named, |bytes, (key, value)| registry_step::tagged_row_bytes(bytes, key.len(), value.len()).ok_or_else(overflow))
}
/// How many rows the providers gave, and their bytes.
fn provided_size(provided: &[(CatalogRows<CatalogMetric>, MetricScope)]) -> Result<(usize, usize)> {
    let count = provided.iter().try_fold(0usize, |count, (rows, _)| registry_step::with_part(count, rows.rows().len()).ok_or_else(overflow))?;
    let bytes = provided.iter().flat_map(|(rows, _)| rows.rows()).try_fold(0usize, |bytes, row| registry_step::with_part(bytes, metric_bytes(row)?).ok_or_else(overflow))?;
    Ok((count, bytes))
}
pub(crate) fn overflow() -> Anomaly { Anomaly::from_code(crate::metrics::errors::ALLOCATION_OVERFLOW, "Metric allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    fn test_effects() -> DeterministicEffects {
        DeterministicEffects::new(Seed(42), FaultPlan::empty()).unwrap()
    }

    #[test]
    fn registry_initialization_and_sampling_fit_a_small_worker_stack() {
        let det = test_effects();
        let monotonic = Arc::clone(det.effects().monotonic());
        std::thread::Builder::new().stack_size(128 << 10).spawn(move || {
            let memory = MemoryBudget::new(1 << 22);
            let registry = Registry::new("embedded", Arc::clone(&memory), monotonic).unwrap();
            registry.record_duration(ExecutionTimer::Query, Duration::from_millis(1));
            assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Timer { count: 1, .. })));
            drop(registry);
            assert_eq!(memory.used_bytes(), 0);
        }).unwrap().join().unwrap();
    }
    #[test]
    fn durations_recorded_across_threads_report_as_one_serial_timer() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 24), Arc::clone(det.effects().monotonic())).unwrap();
        let now = registry.now_ms();
        let mut serial = histogram::Timer::new(now);
        let durations: Vec<_> = (0..4 * SAMPLE_SHARDS * SHARD_SAMPLES).map(|index| Duration::from_nanos(1024 + (index as u64 * 37) % 1024)).collect();
        for elapsed in &durations { serial.record(*elapsed, now); }
        std::thread::scope(|scope| {
            for chunk in durations.chunks(durations.len() / 24 + 1) {
                let registry = &registry;
                scope.spawn(move || for elapsed in chunk { registry.record_duration(ExecutionTimer::Query, *elapsed); });
            }
        });
        let expected = serial.snapshot(registry.now_ms());
        let rows = registry.metrics().unwrap();
        let Some(CatalogMetric::Timer { count, total_ns, percentiles_ns, max_ns, mean_ns, .. }) = rows.rows().iter().find(|row| row.name() == "query.timer") else { panic!("query timer"); };
        assert_eq!((*count, *total_ns, *max_ns, *mean_ns), (expected.count, expected.total, Some(expected.maximum), Some(expected.mean)));
        assert_eq!(percentiles_ns.as_slice(), expected.percentiles.as_slice());
        assert!(registry.shards.iter().all(|shard| { let pending = shard.0.lock(); pending.is_empty() && pending.capacity() == SHARD_SAMPLES }));
    }
    #[test]
    fn query_warnings_are_counted_from_zero() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let warnings = |registry: &Registry| registry.metrics().unwrap().rows().iter().find_map(|row| match row { CatalogMetric::Counter { name, count, .. } if name == "query.warning" => Some(*count), _ => None });
        assert_eq!(warnings(&registry), Some(0.0));
        registry.record_query_warning();
        registry.record_query_warning();
        assert_eq!(warnings(&registry), Some(2.0));
    }
    #[test]
    fn the_processor_count_is_a_gauge() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Gauge { name, value, .. } if name == "system.cpu.count" && *value >= 1.0)));
    }
    #[test]
    fn processor_gauges_are_listed_with_micrometer_names() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let rows = registry.metrics().unwrap();
        for expected in ["system.cpu.usage", "process.cpu.usage", "system.load.average.1m"] {
            assert!(rows.rows().iter().any(|row| matches!(row, CatalogMetric::Gauge { name, unit: None, .. } if name == expected)), "{expected}");
        }
    }
    #[test]
    fn reference_timers_are_listed_before_their_first_observation() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        let rows = registry.metrics().unwrap();
        for expected in ["query.timer", "tx.op.timer", "compactor.job.timer", "block.upload.timer"] {
            assert!(rows.rows().iter().any(|row| matches!(row, CatalogMetric::Timer { name, count: 0, .. } if name == expected)), "{expected}");
        }
        drop(rows);
        registry.record_duration(ExecutionTimer::CompactorJob, Duration::from_nanos(10));
        assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Timer { name, count: 1, .. } if name == "compactor.job.timer")));
    }
    #[test]
    fn the_collector_timers_are_listed_before_their_first_observation() {
        let det = test_effects();
        let registry = Registry::new("node-1", MemoryBudget::new(1 << 22), Arc::clone(det.effects().monotonic())).unwrap();
        for expected in ["rtdb.gc.tries.delete.timer", "rtdb.gc.block_files.delete.timer", "rtdb.gc.table_block_files.delete.timer", "rtdb.gc.offloaded_payloads.delete.timer"] {
            assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Timer { name, count: 0, .. } if name == expected)), "{expected}");
        }
    }
    #[test]
    fn closing_step_preserves_cumulative_catalog_totals_and_timer_percentiles() {
        let det = test_effects();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = Registry::new("fixture", memory, monotonic).unwrap();
            registry.record_error(ExecutionError::Transaction);
            registry.record_duration(ExecutionTimer::Query, Duration::from_nanos(500));
            registry.roll_step(registry.now_ms(), true);
            let step = registry.sample_step().await.unwrap();
            assert!(step.rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "tx.error" && *count == 1.0)));
            assert!(step.rows().iter().any(|row| matches!(row, CatalogMetric::Timer { name, count: 1, total_ns: 500.0, percentiles_ns, .. } if name == "query.timer" && percentiles_ns[0] > 0.0)));
            registry.record_error(ExecutionError::Transaction);
            assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "tx.error" && *count == 2.0)));
            assert!(registry.sample_step().await.unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "tx.error" && *count == 1.0)));
        });
    }
    #[test]
    fn connection_metrics_share_counters_and_snapshot_retains_charge() {
        let det = test_effects();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node-1", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        registry.record_duration(ExecutionTimer::Query, Duration::from_nanos(25));
        registry.record_error(ExecutionError::Transaction); registry.record_error(ExecutionError::Transaction);
        let baseline = memory.used_bytes();
        let rows = registry.metrics().unwrap();
        assert!(rows.rows().iter().any(|metric| matches!(metric, CatalogMetric::Counter { name, count, .. } if name == "tx.error" && *count == 2.0)));
        assert!(rows.rows().iter().any(|metric| matches!(metric, CatalogMetric::Timer { name, count: 1, mean_ns: Some(25), .. } if name == "query.timer")));
        let clone = rows.clone(); drop(rows); assert!(memory.used_bytes() > baseline); drop(clone); assert_eq!(memory.used_bytes(), baseline);
        drop(registry); assert_eq!(memory.used_bytes(), 0);
    }
    struct Fixed { memory: Arc<MemoryBudget> }
    impl CatalogMetrics for Fixed {
        fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
            let reservation = self.memory.reserve(1024)?;
            Ok(CatalogRows::new(vec![CatalogMetric::Gauge { name: "fixture.live".into(), tags: BTreeMap::new(), unit: None, value: 7.0 }], reservation))
        }
    }
    #[test]
    fn provider_registration_is_scoped_and_snapshots_keep_common_tags() {
        let det = test_effects();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let guard = registry.register_provider(Arc::new(Fixed { memory }), MetricScope::Process).unwrap();
        let duplicate = registry.register_provider(Arc::new(Fixed { memory: Arc::clone(&registry.memory) }), MetricScope::Process).unwrap();
        let snapshot = registry.metrics().unwrap();
        assert_eq!(snapshot.rows().iter().filter(|metric| metric.name() == "fixture.live").count(), 1);
        assert!(snapshot.rows().iter().all(|metric| metric.tags().get("node-id").is_some_and(|value| value == "node")));
        drop(guard); drop(duplicate);
        assert!(!registry.metrics().unwrap().rows().iter().any(|metric| metric.name() == "fixture.live"));
        assert!(snapshot.rows().iter().any(|metric| metric.name() == "fixture.live"));
        registry.connection_event(ConnectionEvent::Opened); registry.connection_event(ConnectionEvent::Cancelled); registry.connection_event(ConnectionEvent::Refused);
        assert_eq!(registry.metrics().unwrap().rows().iter().filter(|metric| matches!(metric, CatalogMetric::Counter { name, count, .. } if name.starts_with("pgwire.") && *count == 1.0)).count(), 3);
    }
    #[test]
    fn root_memory_lists_its_peak_and_counts_refusals() {
        let det = test_effects();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        assert!(memory.reserve(1 << 23).is_err());
        let rows = registry.metrics().unwrap();
        let gauge = |expected: &str| rows.rows().iter().find_map(|row| match row { CatalogMetric::Gauge { name, unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value, .. } if name == expected => Some(*value), _ => None }).unwrap();
        assert!(gauge("rtdb.allocator.root.memory.peak") >= gauge("rtdb.allocator.root.memory.allocated"));
        assert!(rows.rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "rtdb.allocator.root.memory.refused" && *count == 1.0)));
    }
    struct Shadowing { memory: Arc<MemoryBudget> }
    impl CatalogMetrics for Shadowing {
        fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
            let reservation = self.memory.reserve(2048)?;
            Ok(CatalogRows::new(vec![
                CatalogMetric::Counter { name: "query.warning".into(), tags: BTreeMap::new(), count: 99.0 },
                CatalogMetric::Gauge { name: "fixture.tagged".into(), tags: BTreeMap::from([("shard".into(), "a".into())]), unit: None, value: 1.0 },
                CatalogMetric::Gauge { name: "fixture.tagged".into(), tags: BTreeMap::from([("shard".into(), "b".into())]), unit: None, value: 2.0 },
                CatalogMetric::Gauge { name: "fixture.tagged".into(), tags: BTreeMap::from([("shard".into(), "a".into())]), unit: None, value: 3.0 },
            ], reservation))
        }
    }
    #[test]
    fn a_provider_never_shadows_an_earlier_series_and_distinct_tags_stay_distinct() {
        let det = test_effects();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let _registration = registry.register_provider(Arc::new(Shadowing { memory }), MetricScope::Process).unwrap();
        let rows = registry.metrics().unwrap();
        let warnings: Vec<_> = rows.rows().iter().filter_map(|row| match row { CatalogMetric::Counter { name, count, .. } if name == "query.warning" => Some(*count), _ => None }).collect();
        assert_eq!(warnings, [0.0]);
        let tagged: Vec<_> = rows.rows().iter().filter_map(|row| match row { CatalogMetric::Gauge { name, tags, value, .. } if name == "fixture.tagged" => Some((tags["shard"].clone(), *value)), _ => None }).collect();
        assert_eq!(tagged, [("a".to_owned(), 1.0), ("b".to_owned(), 2.0)]);
    }
    #[test]
    fn a_shared_providers_rows_carry_its_own_tags_and_no_node_id() {
        let det = test_effects();
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let _shared = registry.register_provider(Arc::new(Fixed { memory: Arc::clone(&memory) }), MetricScope::Shared).unwrap();
        let rows = registry.metrics().unwrap();
        let shared = rows.rows().iter().find(|metric| metric.name() == "fixture.live").expect("shared row");
        assert!(shared.tags().get("node-id").is_none());
        assert!(rows.rows().iter().filter(|metric| metric.name() != "fixture.live").all(|metric| metric.tags().get("node-id").is_some_and(|value| value == "node")));
    }
    struct PendingProvider { memory: Arc<MemoryBudget>, dropped: Arc<std::sync::atomic::AtomicUsize> }
    struct SampleGuard(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for SampleGuard { fn drop(&mut self) { self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst); } }
    #[async_trait::async_trait]
    impl CatalogMetrics for PendingProvider {
        fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), self.memory.reserve(0)?)) }
        async fn sample(&self) -> Result<CatalogRows<CatalogMetric>> {
            let _guard = SampleGuard(Arc::clone(&self.dropped));
            std::future::pending().await
        }
    }
    #[test]
    fn cancelled_registry_sample_drops_provider_io_and_all_temporary_charges() {
        let det = test_effects();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = Registry::new("node", Arc::clone(&memory), monotonic).unwrap();
            let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let registration = registry.register_provider(Arc::new(PendingProvider { memory: Arc::clone(&memory), dropped: Arc::clone(&dropped) }), MetricScope::Process).unwrap();
            let baseline = memory.used_bytes();
            let mut sample = Box::pin(registry.sample());
            tokio::select! { biased; _ = &mut sample => panic!("pending provider completed"), _ = std::future::ready(()) => {} }
            assert!(memory.used_bytes() > baseline);
            drop(sample);
            assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(memory.used_bytes(), baseline);
            drop(registration);
        });
    }
}
