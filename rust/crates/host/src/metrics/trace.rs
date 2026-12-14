use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use parking_lot::Mutex;
use prost::Message;
use rtdb_effects::{Entropy, Monotonic, Tick, WallClock, WallTime};
use rtdb_observe::{SpanContext, TraceSpan, TraceValue, Tracer};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};
use tokio::sync::Notify;

/// Content-Type for OTLP/HTTP protobuf trace requests and responses, matching upstream `OtlpHttpSpanExporter`.
pub(crate) const OTLP_PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";

/// `opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpExportTraceRequest {
    #[prost(message, repeated, tag = "1")]
    pub(crate) resource_spans: Vec<OtlpResourceSpans>,
}

/// `opentelemetry.proto.trace.v1.ResourceSpans`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpResourceSpans {
    #[prost(message, optional, tag = "1")]
    pub(crate) resource: Option<OtlpResource>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) scope_spans: Vec<OtlpScopeSpans>,
}

/// `opentelemetry.proto.resource.v1.Resource`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpResource {
    #[prost(message, repeated, tag = "1")]
    pub(crate) attributes: Vec<OtlpKeyValue>,
}

/// `opentelemetry.proto.trace.v1.ScopeSpans`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpScopeSpans {
    #[prost(message, optional, tag = "1")]
    pub(crate) scope: Option<OtlpInstrumentationScope>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) spans: Vec<OtlpSpan>,
}

/// `opentelemetry.proto.common.v1.InstrumentationScope`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpInstrumentationScope {
    #[prost(string, tag = "1")]
    pub(crate) name: String,
}

/// `opentelemetry.proto.trace.v1.Span`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpSpan {
    #[prost(bytes = "vec", tag = "1")]
    pub(crate) trace_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub(crate) span_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    pub(crate) parent_span_id: Vec<u8>,
    #[prost(string, tag = "5")]
    pub(crate) name: String,
    #[prost(int32, tag = "6")]
    pub(crate) kind: i32,
    #[prost(fixed64, tag = "7")]
    pub(crate) start_time_unix_nano: u64,
    #[prost(fixed64, tag = "8")]
    pub(crate) end_time_unix_nano: u64,
    #[prost(message, repeated, tag = "9")]
    pub(crate) attributes: Vec<OtlpKeyValue>,
    #[prost(uint32, tag = "10")]
    pub(crate) dropped_attributes_count: u32,
    #[prost(fixed32, tag = "16")]
    pub(crate) flags: u32,
}

/// `opentelemetry.proto.common.v1.KeyValue`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpKeyValue {
    #[prost(string, tag = "1")]
    pub(crate) key: String,
    #[prost(message, optional, tag = "2")]
    pub(crate) value: Option<OtlpAnyValue>,
}

/// `opentelemetry.proto.common.v1.AnyValue`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpAnyValue {
    #[prost(oneof = "OtlpValue", tags = "1, 2, 3")]
    pub(crate) value: Option<OtlpValue>,
}

/// Supported scalar legs of `opentelemetry.proto.common.v1.AnyValue`.
#[derive(Clone, PartialEq, prost::Oneof)]
pub(crate) enum OtlpValue {
    #[prost(string, tag = "1")]
    StringValue(String),
    #[prost(bool, tag = "2")]
    BoolValue(bool),
    #[prost(int64, tag = "3")]
    IntValue(i64),
}

/// `opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpExportTraceResponse {
    #[prost(message, optional, tag = "1")]
    pub(crate) partial_success: Option<OtlpExportTracePartialSuccess>,
}

/// `opentelemetry.proto.collector.trace.v1.ExportTracePartialSuccess`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct OtlpExportTracePartialSuccess {
    #[prost(int64, tag = "1")]
    pub(crate) rejected_spans: i64,
    #[prost(string, tag = "2")]
    pub(crate) error_message: String,
}

/// Decodes an OTLP/HTTP protobuf `ExportTraceServiceRequest`.
pub(crate) fn decode_trace_request(bytes: &[u8]) -> Result<OtlpExportTraceRequest> {
    OtlpExportTraceRequest::decode(bytes).map_err(|error| Anomaly::from_code(crate::metrics::errors::DECODE, error.to_string()))
}

/// Decodes an OTLP/HTTP protobuf `ExportTraceServiceResponse`.
pub(crate) fn decode_trace_response(bytes: &[u8]) -> Result<OtlpExportTraceResponse> {
    OtlpExportTraceResponse::decode(bytes).map_err(|error| Anomaly::from_code(crate::metrics::errors::DECODE, error.to_string()))
}

/// Encodes an OTLP/HTTP protobuf `ExportTraceServiceResponse`.
pub(crate) fn encode_trace_response(response: &OtlpExportTraceResponse) -> Vec<u8> {
    response.encode_to_vec()
}

fn string_attribute(key: &str, value: &str) -> OtlpKeyValue {
    OtlpKeyValue { key: key.into(), value: Some(OtlpAnyValue { value: Some(OtlpValue::StringValue(value.into())) }) }
}

const ATTRIBUTES: usize = 128;
struct Attribute { name: String, value: AttributeValue, _reservation: Arc<MemoryReservation> }

enum AttributeValue { Text(String), Integer(i64, String), Boolean(bool) }

impl AttributeValue {
    fn text(&self) -> &str {
        match self {
            Self::Text(value) | Self::Integer(_, value) => value,
            Self::Boolean(true) => "true",
            Self::Boolean(false) => "false",
        }
    }

    fn otlp(&self) -> OtlpAnyValue {
        let value = match self {
            Self::Text(value) => OtlpValue::StringValue(value.clone()),
            Self::Integer(value, _) => OtlpValue::IntValue(*value),
            Self::Boolean(value) => OtlpValue::BoolValue(*value),
        };
        OtlpAnyValue { value: Some(value) }
    }
}
pub(crate) struct TraceRecord {
    pub(crate) context: SpanContext,
    pub(crate) parent: Option<SpanContext>,
    pub(crate) name: String,
    pub(crate) started: WallTime,
    pub(crate) ended: WallTime,
    attributes: Vec<Attribute>,
    dropped_attributes: u32,
    _reservation: Arc<MemoryReservation>,
}
impl TraceRecord {
    pub(crate) fn attributes(&self) -> impl Iterator<Item = (&str, &str)> { self.attributes.iter().map(|attribute| (attribute.name.as_str(), attribute.value.text())) }
    /// Encodes one span as an OTLP/HTTP protobuf `ExportTraceServiceRequest`, retaining the complete payload allocation.
    pub(crate) fn encode(&self, service: &str, memory: &Arc<MemoryBudget>) -> Result<TracePayload> {
        let bytes = self.attributes.iter().try_fold(size(size(self.name.len(), service.len())?, 8192)?, |bytes, attribute| size(bytes, size(attribute.name.len(), attribute.value.text().len())?))?;
        let reservation = memory.reserve(bytes.checked_mul(16).ok_or_else(overflow)?)?;
        let request = OtlpExportTraceRequest {
            resource_spans: vec![OtlpResourceSpans {
                resource: Some(OtlpResource {
                    attributes: vec![
                        string_attribute("service.name", service),
                        string_attribute("telemetry.sdk.language", "rust"),
                        string_attribute("telemetry.sdk.name", "rtdb"),
                        string_attribute("telemetry.sdk.version", env!("CARGO_PKG_VERSION")),
                    ],
                }),
                scope_spans: vec![OtlpScopeSpans {
                    scope: Some(OtlpInstrumentationScope { name: "rtdb".into() }),
                    spans: vec![OtlpSpan {
                        trace_id: self.context.trace_id.to_vec(),
                        span_id: self.context.span_id.to_vec(),
                        parent_span_id: self.parent.map_or_else(Vec::new, |parent| parent.span_id.to_vec()),
                        name: self.name.clone(),
                        kind: 1,
                        start_time_unix_nano: nanos(self.started),
                        end_time_unix_nano: nanos(self.ended),
                        attributes: self.attributes.iter().map(|attribute| OtlpKeyValue {
                            key: attribute.name.clone(),
                            value: Some(attribute.value.otlp()),
                        }).collect(),
                        dropped_attributes_count: self.dropped_attributes,
                        flags: 1,
                    }],
                }],
            }],
        };
        let bytes = request.encode_to_vec();
        Ok(TracePayload { bytes, _reservation: reservation })
    }
}
pub(crate) struct TracePayload { bytes: Vec<u8>, _reservation: Arc<MemoryReservation> }
impl AsRef<[u8]> for TracePayload { fn as_ref(&self) -> &[u8] { &self.bytes } }
impl TracePayload { pub(crate) fn into_bytes(self) -> bytes::Bytes { bytes::Bytes::from_owner(self) } }

struct Queue { closed: bool, records: VecDeque<TraceRecord> }
struct Shared {
    queue: Mutex<Queue>, ready: Notify, capacity: usize, memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, entropy: Arc<dyn Entropy>,
    dropped: AtomicU64, exported: AtomicU64, failed: AtomicU64, _reservation: Arc<MemoryReservation>,
}
pub(crate) struct TraceRecorder { shared: Arc<Shared>, query: bool, transaction: bool }
pub(crate) struct TraceReceiver { shared: Arc<Shared> }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TraceStats { pub(crate) dropped: u64, pub(crate) exported: u64, pub(crate) failed: u64 }
impl TraceRecorder {
    /// Capacity bounds completed spans; active spans and their attribute copies charge the shared budget.
    /// Span start timestamps come from `wall`, durations from `monotonic`, and trace/span IDs from `entropy`.
    /// Keep the receiver with its exporter owner; closing it discards subsequent completed spans.
    pub(crate) fn new(
        memory: Arc<MemoryBudget>,
        capacity: usize,
        query: bool,
        transaction: bool,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        entropy: Arc<dyn Entropy>,
    ) -> Result<(Arc<Self>, TraceReceiver)> {
        if capacity == 0 { return Err(Anomaly::from_code(crate::metrics::errors::CAPACITY, "Trace capacity must be positive")); }
        let reservation = memory.reserve(capacity.checked_mul(std::mem::size_of::<TraceRecord>()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?)?;
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue { closed: false, records: VecDeque::with_capacity(capacity) }),
            ready: Notify::new(), capacity, memory, monotonic, wall, entropy,
            dropped: AtomicU64::new(0), exported: AtomicU64::new(0), failed: AtomicU64::new(0), _reservation: reservation,
        });
        Ok((Arc::new(Self { shared: Arc::clone(&shared), query, transaction }), TraceReceiver { shared }))
    }
    /// Closes admission to the queue; its receiver drains records already admitted.
    pub(crate) fn close(&self) { self.shared.queue.lock().closed = true; self.shared.ready.notify_waiters(); }
    pub(crate) fn stats(&self) -> TraceStats { TraceStats { dropped: self.shared.dropped.load(Ordering::Relaxed), exported: self.shared.exported.load(Ordering::Relaxed), failed: self.shared.failed.load(Ordering::Relaxed) } }
}
impl Tracer for TraceRecorder {
    fn query_enabled(&self) -> bool { self.query }
    fn transaction_enabled(&self) -> bool { self.transaction }
    fn start(&self, parent: Option<SpanContext>, name: &str, attributes: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn TraceSpan>> {
        if self.shared.queue.lock().closed { return None; }
        let bytes = name.len().checked_add(4096 + ATTRIBUTES * std::mem::size_of::<Attribute>())?;
        let reservation = match self.shared.memory.reserve(bytes) { Ok(reservation) => reservation, Err(_) => { self.shared.dropped.fetch_add(1, Ordering::Relaxed); return None; } };
        let trace_id = match parent {
            Some(parent) => parent.trace_id,
            None => {
                let mut id = [0u8; 16];
                if self.shared.entropy.fill_bytes(&mut id).is_err() {
                    self.shared.dropped.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                id
            }
        };
        let mut span_id = [0u8; 8];
        if self.shared.entropy.fill_bytes(&mut span_id).is_err() {
            self.shared.dropped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let started = self.shared.wall.now();
        let started_tick = self.shared.monotonic.now();
        let mut span = RecordedSpan {
            shared: Arc::clone(&self.shared),
            started_tick,
            record: Some(TraceRecord { context: SpanContext { trace_id, span_id }, parent, name: name.into(), started, ended: started, attributes: Vec::with_capacity(ATTRIBUTES), dropped_attributes: 0, _reservation: reservation }),
        };
        for (name, value) in attributes { span.attribute(name, *value); }
        Some(Box::new(span))
    }
}
struct RecordedSpan { shared: Arc<Shared>, started_tick: Tick, record: Option<TraceRecord> }
impl TraceSpan for RecordedSpan {
    fn context(&self) -> SpanContext { self.record.as_ref().expect("live span owns its record").context }
    fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
        let record = self.record.as_mut().expect("live span owns its record");
        let existing = record.attributes.iter().position(|attribute| attribute.name == name);
        if existing.is_none() && record.attributes.len() == ATTRIBUTES { record.dropped_attributes = record.dropped_attributes.saturating_add(1); return; }
        let length = match value { TraceValue::Text(value) => value.len(), _ => 32 };
        let reservation = name.len().checked_add(length).and_then(|bytes| bytes.checked_add(256)).and_then(|bytes| self.shared.memory.reserve(bytes).ok());
        let Some(reservation) = reservation else { record.dropped_attributes = record.dropped_attributes.saturating_add(1); return; };
        let value = match value {
            TraceValue::Text(value) => AttributeValue::Text(value.to_owned()),
            TraceValue::Integer(value) => AttributeValue::Integer(value, value.to_string()),
            TraceValue::Unsigned(value) => {
                let clamped = value.min(i64::MAX as u64) as i64;
                AttributeValue::Integer(clamped, clamped.to_string())
            }
            TraceValue::Boolean(value) => AttributeValue::Boolean(value),
        };
        let attribute = Attribute { name: name.into(), value, _reservation: reservation };
        if let Some(index) = existing { record.attributes[index] = attribute; } else { record.attributes.push(attribute); }
    }
}
impl Drop for RecordedSpan {
    fn drop(&mut self) {
        let Some(mut record) = self.record.take() else { return; };
        let elapsed = self.shared.monotonic.now().saturating_duration_since(self.started_tick);
        record.ended = record.started.saturating_add(elapsed);
        let mut queue = self.shared.queue.lock();
        if queue.closed || queue.records.len() == self.shared.capacity { self.shared.dropped.fetch_add(1, Ordering::Relaxed); return; }
        queue.records.push_back(record); drop(queue); self.shared.ready.notify_one();
    }
}
impl TraceReceiver {
    /// One exporter owns the receiver; cancellation leaves the next queued record available to it.
    pub(crate) async fn next(&mut self) -> Option<TraceRecord> {
        loop {
            let ready = self.shared.ready.notified();
            tokio::pin!(ready); ready.as_mut().enable();
            { let mut queue = self.shared.queue.lock(); if let Some(record) = queue.records.pop_front() { return Some(record); } if queue.closed { return None; } }
            ready.await;
        }
    }
    pub(crate) fn exported(&self) { self.shared.exported.fetch_add(1, Ordering::Relaxed); }
    pub(crate) fn failed(&self) { self.shared.failed.fetch_add(1, Ordering::Relaxed); }
}
impl Drop for TraceReceiver {
    fn drop(&mut self) { let mut queue = self.shared.queue.lock(); queue.closed = true; self.shared.dropped.fetch_add(queue.records.len() as u64, Ordering::Relaxed); queue.records.clear(); drop(queue); self.shared.ready.notify_waiters(); }
}
impl crate::metrics::Registry {
    /// Publishes `recorder`'s dropped, exported and failed span totals for as long as the registration is kept.
    pub(crate) fn register_trace_stats(&self, recorder: Arc<TraceRecorder>) -> Result<crate::metrics::MetricRegistration> {
        let series = ["rtdb.trace.dropped", "rtdb.trace.exported", "rtdb.trace.failed"].into_iter()
            .map(|name| crate::metrics::ObservedSeries { name, tags: BTreeMap::new() })
            .collect();
        let totals = move || { let stats = recorder.stats(); vec![stats.dropped, stats.exported, stats.failed] };
        self.register_observed_counters(series, Arc::new(totals), crate::metrics::MetricScope::Process)
    }
}
fn nanos(time: WallTime) -> u64 {
    u64::try_from(time.as_micros().max(0)).unwrap_or(0).saturating_mul(1_000)
}
fn size(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(overflow) }
fn overflow() -> Anomaly { Anomaly::from_code(crate::metrics::errors::SIZE, "Trace allocation size overflow") }

#[cfg(test)]
mod tests {
    use rtdb_observe::{CatalogMetric, CatalogMetrics};

    use super::*;

    #[test]
    fn trace_totals_are_published_through_the_registry() {
        let memory = MemoryBudget::new(1 << 22);
        let registry = crate::metrics::Registry::new("node", Arc::clone(&memory), rtdb_effects::system::monotonic()).unwrap();
        let (recorder, receiver) = TraceRecorder::new(
            Arc::clone(&memory), 1, true, false,
            rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), rtdb_effects::system::entropy(),
        ).unwrap();
        let _registration = registry.register_trace_stats(Arc::clone(&recorder)).unwrap();
        drop(recorder.start(None, "kept", &[]));
        drop(recorder.start(None, "dropped", &[]));
        receiver.exported();
        receiver.failed();
        let rows = registry.metrics().unwrap();
        let count = |expected: &str| rows.rows().iter().find_map(|row| match row {
            CatalogMetric::Counter { name, count, .. } if name == expected => Some(*count),
            _ => None,
        });
        assert_eq!((count("rtdb.trace.dropped"), count("rtdb.trace.exported"), count("rtdb.trace.failed")), (Some(1.0), Some(1.0), Some(1.0)));
    }
}
