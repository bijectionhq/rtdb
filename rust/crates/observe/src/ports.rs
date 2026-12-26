//! Root-built observation ports (`Observe`), typed RTDB-named instrument handles (`MeterProvider`,
//! `CounterHandle`, `GaugeHandle`, `TimerHandle`), typed incidents (`IncidentSink`, `Incident`), and W3C trace
//! propagation.
//!
//! `rtdb-observe` carries no clock, no `Tick`, and no edge to `rtdb-effects` or `rtdb-budget`.
//! Every observation method is synchronous and returns `()` or a registration `Result`.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use rtdb_value::error::{Anomaly, Result};

use crate::{SpanContext, TraceSpan, TraceValue, Tracer};

/// Validated RTDB-owned metric name following `rtdb.<owner>.<metric>`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MetricName(String);

impl MetricName {
    pub fn parse(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let mut segments = name.split('.');
        let is_rtdb = segments.next() == Some("rtdb");
        let owner_valid = segments.next().is_some_and(valid_metric_segment);
        let rest: Vec<&str> = segments.collect();
        let rest_valid = rest.iter().copied().all(valid_metric_segment);
        if !crate::observe_step::metric_name_parts_valid(is_rtdb, owner_valid, rest.len(), rest_valid) {
            return Err(Anomaly::from_code(crate::errors::INVALID_METRIC_NAME, format!("Metric name must follow rtdb.<owner>.<metric>: {name}")));
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn valid_metric_segment(seg: &str) -> bool {
    seg.as_bytes().first().copied().is_some_and(crate::observe_step::metric_segment_first_byte_valid)
        && seg.bytes().all(crate::observe_step::metric_segment_byte_valid)
}

/// Descriptor for registering a typed instrument with a [`MeterProvider`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstrumentDescriptor {
    pub name: MetricName,
    pub labels: BTreeMap<String, String>,
}

impl InstrumentDescriptor {
    pub fn new(name: MetricName) -> Self {
        Self {
            name,
            labels: BTreeMap::new(),
        }
    }

    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }
}

/// Registry-owned backing cell for a counter; dropping the handle deregisters it.
pub trait CounterCell: Send + Sync {
    fn add(&self, delta: u64);
    fn deregister(&self);
}

/// Registry-owned backing cell for a gauge; dropping the handle deregisters it.
pub trait GaugeCell: Send + Sync {
    fn set(&self, value: i64);
    fn deregister(&self);
}

/// Registry-owned backing cell for a duration timer; dropping the handle deregisters it.
pub trait TimerCell: Send + Sync {
    fn record(&self, elapsed: Duration);
    fn deregister(&self);
}

/// Owned handle to a registered counter. Recording is infallible; dropping deregisters.
pub struct CounterHandle {
    cell: Arc<dyn CounterCell>,
}

impl CounterHandle {
    pub fn new(cell: Arc<dyn CounterCell>) -> Self {
        Self { cell }
    }

    pub fn increment(&self) {
        self.cell.add(1);
    }

    pub fn add(&self, delta: u64) {
        self.cell.add(delta);
    }
}

impl Drop for CounterHandle {
    fn drop(&mut self) {
        self.cell.deregister();
    }
}

/// Owned handle to a registered gauge. Recording is infallible; dropping deregisters.
pub struct GaugeHandle {
    cell: Arc<dyn GaugeCell>,
}

impl GaugeHandle {
    pub fn new(cell: Arc<dyn GaugeCell>) -> Self {
        Self { cell }
    }

    pub fn set(&self, value: i64) {
        self.cell.set(value);
    }
}

impl Drop for GaugeHandle {
    fn drop(&mut self) {
        self.cell.deregister();
    }
}

/// Owned handle to a registered duration timer. Recording is infallible; dropping deregisters.
pub struct TimerHandle {
    cell: Arc<dyn TimerCell>,
}

impl TimerHandle {
    pub fn new(cell: Arc<dyn TimerCell>) -> Self {
        Self { cell }
    }

    pub fn record(&self, elapsed: Duration) {
        self.cell.record(elapsed);
    }
}

impl Drop for TimerHandle {
    fn drop(&mut self) {
        self.cell.deregister();
    }
}

/// Passive registration port owned by the metrics registry.
/// Registration is fallible (may refuse on budget/capacity); recording on returned handles is infallible.
pub trait MeterProvider: Send + Sync {
    fn register_counter(&self, descriptor: InstrumentDescriptor) -> Result<CounterHandle>;
    fn register_gauge(&self, descriptor: InstrumentDescriptor) -> Result<GaugeHandle>;
    fn register_timer(&self, descriptor: InstrumentDescriptor) -> Result<TimerHandle>;
}

/// A typed operational anomaly counted through the registry and logged through `tracing` in one call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Incident {
    pub kind: &'static str,
    pub code: &'static str,
    pub database: Option<String>,
    pub detail: String,
}

impl Incident {
    pub fn new(kind: &'static str, code: &'static str, detail: impl rtdb_value::error::Wording) -> Self {
        Self {
            kind,
            code,
            database: None,
            detail: detail.worded(),
        }
    }

    pub fn with_database(mut self, database: impl rtdb_value::error::Wording) -> Self {
        self.database = Some(database.worded());
        self
    }
}

/// Passive synchronous incident sink.
pub trait IncidentSink: Send + Sync {
    fn record(&self, incident: Incident);
}

/// Formats a [`SpanContext`] as a W3C `traceparent` header (`00-<trace_id>-<span_id>-01`).
pub fn format_traceparent(context: SpanContext) -> String {
    let mut out = String::with_capacity(55);
    out.push_str("00-");
    for byte in context.trace_id {
        out.push_str(&format!("{byte:02x}"));
    }
    out.push('-');
    for byte in context.span_id {
        out.push_str(&format!("{byte:02x}"));
    }
    out.push_str("-01");
    out
}

/// Parses a W3C `traceparent` header (`<version>-<32-hex>-<16-hex>-<2-hex>`).
pub fn parse_traceparent(header: &str) -> Option<SpanContext> {
    let mut parts = header.trim().split('-');
    let version = decode_hex::<1>(parts.next()?).map(|[byte]| byte);
    let trace_hex = parts.next()?;
    let span_hex = parts.next()?;
    let flags = decode_hex::<1>(parts.next()?).map(|[byte]| byte);
    if !crate::observe_step::traceparent_header_valid(version, flags, parts.next().is_some()) {
        return None;
    }
    let trace_id = decode_hex::<16>(trace_hex)?;
    let span_id = decode_hex::<8>(span_hex)?;
    if !crate::observe_step::traceparent_ids_nonzero(trace_id != [0; 16], span_id != [0; 8]) {
        return None;
    }
    Some(SpanContext { trace_id, span_id })
}

fn decode_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let (pairs, []) = text.as_bytes().as_chunks::<2>() else { return None };
    if pairs.len() != N {
        return None;
    }
    let mut out = [0u8; N];
    for (byte, [hi, lo]) in out.iter_mut().zip(pairs) {
        *byte = crate::observe_step::hex_byte(*hi, *lo)?;
    }
    Some(out)
}

/// Per-family replica observation set registered at construction from the host's closed family list
/// Each measurement is labelled by its section family name.
pub struct ReplicaFamilyTimers {
    timers: BTreeMap<String, TimerHandle>,
}

impl ReplicaFamilyTimers {
    pub fn register(
        meters: &dyn MeterProvider,
        database: &str,
        families: &[&'static str],
    ) -> Result<Self> {
        let mut timers = BTreeMap::new();
        for family in families {
            let descriptor = InstrumentDescriptor::new(MetricName::parse("rtdb.replica.family.process")?)
                .with_label("database", database)
                .with_label("family", *family);
            timers.insert((*family).to_owned(), meters.register_timer(descriptor)?);
        }
        Ok(Self { timers })
    }

    pub fn record(&self, family: &str, elapsed: Duration) {
        if let Some(handle) = self.timers.get(family) {
            handle.record(elapsed);
        }
    }
}

/// Root-assembled observation value, separate from `rtdb_effects::Effects`.
#[derive(Clone)]
pub struct Observe {
    tracer: Arc<dyn Tracer>,
    incidents: Arc<dyn IncidentSink>,
    meters: Arc<dyn MeterProvider>,
}

impl Observe {
    pub fn new(
        tracer: Arc<dyn Tracer>,
        incidents: Arc<dyn IncidentSink>,
        meters: Arc<dyn MeterProvider>,
    ) -> Self {
        Self {
            tracer,
            incidents,
            meters,
        }
    }

    pub fn noop() -> Self {
        Self {
            tracer: Arc::new(NoopTracer),
            incidents: Arc::new(NoopIncidents),
            meters: Arc::new(NoopMeters),
        }
    }

    pub fn tracer(&self) -> &Arc<dyn Tracer> {
        &self.tracer
    }

    pub fn incidents(&self) -> &Arc<dyn IncidentSink> {
        &self.incidents
    }

    pub fn meters(&self) -> &Arc<dyn MeterProvider> {
        &self.meters
    }
}

struct NoopTracer;

impl Tracer for NoopTracer {
    fn query_enabled(&self) -> bool {
        false
    }

    fn transaction_enabled(&self) -> bool {
        false
    }

    fn start(
        &self,
        _parent: Option<SpanContext>,
        _name: &str,
        _attributes: &[(&str, TraceValue<'_>)],
    ) -> Option<Box<dyn TraceSpan>> {
        None
    }
}

struct NoopIncidents;

impl IncidentSink for NoopIncidents {
    fn record(&self, _incident: Incident) {}
}

struct NoopCell {
    counter: AtomicU64,
    gauge: AtomicI64,
    deregistered: AtomicBool,
}

impl NoopCell {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            counter: AtomicU64::new(0),
            gauge: AtomicI64::new(0),
            deregistered: AtomicBool::new(false),
        })
    }
}

impl CounterCell for NoopCell {
    fn add(&self, delta: u64) {
        self.counter.fetch_add(delta, Ordering::Relaxed);
    }

    fn deregister(&self) {
        self.deregistered.store(true, Ordering::Relaxed);
    }
}

impl GaugeCell for NoopCell {
    fn set(&self, value: i64) {
        self.gauge.store(value, Ordering::Relaxed);
    }

    fn deregister(&self) {
        self.deregistered.store(true, Ordering::Relaxed);
    }
}

impl TimerCell for NoopCell {
    fn record(&self, _elapsed: Duration) {}

    fn deregister(&self) {
        self.deregistered.store(true, Ordering::Relaxed);
    }
}

struct NoopMeters;

impl MeterProvider for NoopMeters {
    fn register_counter(&self, _descriptor: InstrumentDescriptor) -> Result<CounterHandle> {
        Ok(CounterHandle::new(NoopCell::new()))
    }

    fn register_gauge(&self, _descriptor: InstrumentDescriptor) -> Result<GaugeHandle> {
        Ok(GaugeHandle::new(NoopCell::new()))
    }

    fn register_timer(&self, _descriptor: InstrumentDescriptor) -> Result<TimerHandle> {
        Ok(TimerHandle::new(NoopCell::new()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_name_requires_rtdb_owner_metric_convention() {
        assert_eq!(
            MetricName::parse("rtdb.writer.commit_total").unwrap().as_str(),
            "rtdb.writer.commit_total"
        );
        assert!(MetricName::parse("xtdb.gc.tries").is_err());
        assert!(MetricName::parse("rtdb.only_two").is_err());
        assert!(MetricName::parse("rtdb.Writer.Bad").is_err());
        assert!(MetricName::parse("rtdb..empty").is_err());
    }

    #[test]
    fn w3c_traceparent_round_trips_and_rejects_zero_ids() {
        let ctx = SpanContext {
            trace_id: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
            span_id: [1, 2, 3, 4, 5, 6, 7, 8],
        };
        let encoded = format_traceparent(ctx);
        assert_eq!(parse_traceparent(&encoded), Some(ctx));
        let fields = |version: &str, flags: &str| {
            parse_traceparent(&format!("{version}-0102030405060708090a0b0c0d0e0f10-0102030405060708-{flags}"))
        };
        assert_eq!(fields("fe", "ff"), Some(ctx));
        for malformed in ["", "0", "000", "zz", "0g", "é"] {
            assert!(fields(malformed, "01").is_none());
            assert!(fields("00", malformed).is_none());
        }
        assert!(fields("Ff", "01").is_none());
        assert!(fields("00", "01-extra").is_none());
        assert!(parse_traceparent("00-0102030405060708090a0b0c0d0e0f10-0000000000000000-01").is_none());
        assert!(parse_traceparent("00-00000000000000000000000000000000-0102030405060708-01").is_none());
        assert!(parse_traceparent("ff-0102030405060708090a0b0c0d0e0f10-0102030405060708-01").is_none());
    }

    #[test]
    fn instrument_handle_deregisters_on_drop_and_replica_family_timers_record() {
        let cell = NoopCell::new();
        let handle = CounterHandle::new(Arc::clone(&cell) as Arc<dyn CounterCell>);
        handle.increment();
        handle.add(4);
        assert_eq!(cell.counter.load(Ordering::Relaxed), 5);
        assert!(!cell.deregistered.load(Ordering::Relaxed));
        drop(handle);
        assert!(cell.deregistered.load(Ordering::Relaxed));

        let observe = Observe::noop();
        let timers = ReplicaFamilyTimers::register(
            observe.meters().as_ref(),
            "db1",
            &["rtdb.history.v1.Data", "rtdb.history.v1.Catalog"],
        )
        .unwrap();
        timers.record("rtdb.history.v1.Data", Duration::from_millis(3));
        observe.incidents().record(
            Incident::new("keeper_unwitnessed", "rtdb.clock/unwitnessed", "quorum unreachable")
                .with_database("db1"),
        );
    }
}
